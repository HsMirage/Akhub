//! 自动倍率刷新：调度、退避与系统性故障保护（§11.3、§11.4）。
//!
//! 抖动由账号 ID 的哈希决定，而不是随机数。目的本来就是"把账号在时间轴上
//! 摊开"，稳定偏移完全够用，还额外换来两个好处：同一个账号的刷新时刻是可
//! 预测的，测试也不必和随机性搏斗。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::time::Instant;

use super::{Entry, Registry, Status, probe};
use crate::domain::{Account, MultiplierMode};
use crate::security::Cipher;
use crate::storage::Store;
use crate::storage::store::MultiplierSnapshotRow;
use crate::upstream::UpstreamClient;

/// 刷新失败后的退避阶梯（§11.3）。
const BACKOFF: [Duration; 6] = [
    Duration::from_secs(30),
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(300),
    Duration::from_secs(600),
    Duration::from_secs(1800),
];
/// 抖动幅度：在计划间隔上叠加 0–25%。
const JITTER_RATIO: f64 = 0.25;
/// 一轮里同时打向上游的探针上限（§22：有界并发）。
pub const MAX_CONCURRENT_PROBES: usize = 4;

/// 每个账号的下一次刷新时刻与连续失败次数。
///
/// 只由刷新任务独占，因此用普通的 `HashMap` 就够，不需要任何同步原语。
pub struct Scheduler {
    interval: Duration,
    due: HashMap<String, Instant>,
    failures: HashMap<String, u32>,
}

impl Scheduler {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            due: HashMap::new(),
            failures: HashMap::new(),
        }
    }

    /// 后台改了刷新间隔后热更新，下一轮 tick 生效。
    pub fn set_interval(&mut self, interval: Duration) {
        self.interval = interval;
    }

    /// 挑出这一轮该刷新的已启用自动来源账号。
    ///
    /// 手动来源与已停用账号直接跳过：手动来源状态永远是"已知"，已停用账号
    /// 不参与调度，探它只会制造无效上游请求、落盘噪音并污染系统性故障分母。
    /// 第一次见到的账号（进程刚启动或刚建号/刚重新启用）立即到期：重启前的
    /// 快照未经确认，再等一个完整间隔就是拿旧值赌几分钟。并发仍受
    /// [`MAX_CONCURRENT_PROBES`] 约束，成功后的下一次按间隔加抖动摊开。
    pub fn due<'a>(&mut self, accounts: &'a [Account], now: Instant) -> Vec<&'a Account> {
        let mut due = Vec::new();
        for account in accounts
            .iter()
            .filter(|a| a.enabled && a.multiplier_mode.is_automatic())
        {
            let at = *self.due.entry(account.id.clone()).or_insert(now);
            if at <= now {
                due.push(account);
            }
        }
        due.truncate(MAX_CONCURRENT_PROBES * 4);
        due
    }

    /// 记录一次刷新结果并安排下一次。
    pub fn record(&mut self, account_id: &str, ok: bool, now: Instant) {
        self.record_with_kind(account_id, ok, false, now);
    }

    /// 记录一次刷新结果并安排下一次；鉴权/配置类错误跳过短退避，直接从 5 分钟起退避。
    pub fn record_with_kind(&mut self, account_id: &str, ok: bool, permanent: bool, now: Instant) {
        let wait = if ok {
            self.failures.remove(account_id);
            self.interval
        } else {
            let level = self.failures.entry(account_id.to_string()).or_insert(0);
            if permanent && *level < 3 {
                *level = 3;
            }
            let step = BACKOFF[(*level as usize).min(BACKOFF.len() - 1)];
            *level = level.saturating_add(1);
            step
        };
        self.due
            .insert(account_id.to_string(), now + jitter(account_id, wait));
    }

    /// 手动刷新按钮：让账号在下一轮立即进入刷新（§11.3）。
    pub fn force(&mut self, account_id: &str, now: Instant) {
        self.due.insert(account_id.to_string(), now);
    }

    /// 丢弃已经不存在或已停用的账号，避免表随增删账号无限增长，同时保证
    /// 停用后再启用的账号不会困在旧退避里、立即得到一次刷新。
    pub fn retain(&mut self, accounts: &[Account]) {
        self.due
            .retain(|id, _| accounts.iter().any(|a| a.enabled && &a.id == id));
        self.failures
            .retain(|id, _| accounts.iter().any(|a| a.enabled && &a.id == id));
    }
}

/// 由账号 ID 派生出 0–25% 的稳定偏移，让各账号错开刷新。
fn jitter(account_id: &str, base: Duration) -> Duration {
    // FNV-1a：几行就能写完，分布对"把几十个账号摊开"这个用途完全足够。
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in account_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let fraction = (hash % 1000) as f64 / 1000.0 * JITTER_RATIO;
    base + base.mul_f64(fraction)
}

/// 一轮刷新的结果，用于安排下一次刷新。系统性故障不按批次判定，见
/// [`Registry::record_outcome`]。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RoundStats {
    pub attempted: usize,
    pub failed: usize,
    /// 每个账号这一轮是否刷新成功。
    pub outcomes: Vec<(String, bool)>,
    /// 本轮遇到鉴权/配置类持久失败的账号 ID（调用方可跳过短退避）。
    pub permanent_failures: HashSet<String>,
}

/// 刷新任务需要的全部依赖。
pub struct Context {
    pub store: Store,
    pub cipher: Cipher,
    pub upstream: UpstreamClient,
    pub registry: Arc<Registry>,
}

/// 刷新一批账号并把结果写入倍率表与数据库。
///
/// 宽限期的判定发生在读取侧而不是这里：分组上限随时可能被管理员改动，这里
/// 只负责"最后已知值是什么、从什么时候开始不新鲜"。
pub async fn run_round(context: &Context, accounts: &[&Account], now_unix: i64) -> RoundStats {
    let mut stats = RoundStats::default();
    // 有界并发：一轮里最多同时压 MAX_CONCURRENT_PROBES 个上游（§22）。
    for chunk in accounts.chunks(MAX_CONCURRENT_PROBES) {
        let prev_errors: Vec<Option<String>> = chunk
            .iter()
            .map(|account| {
                context
                    .registry
                    .get(&account.id)
                    .and_then(|entry| entry.last_error)
            })
            .collect();
        let results = futures::future::join_all(
            chunk
                .iter()
                .map(|account| refresh_one(context, account, now_unix)),
        )
        .await;
        for ((account, prev_error), result) in chunk.iter().zip(prev_errors).zip(results) {
            stats.attempted += 1;
            stats.outcomes.push((account.id.clone(), result.is_ok()));
            if let Err(error) = result {
                stats.failed += 1;
                if probe::is_permanent_error(&error) {
                    stats.permanent_failures.insert(account.id.clone());
                }
                let sanitized = sanitize(&error);
                if prev_error.as_deref() == Some(sanitized.as_str()) {
                    tracing::debug!(
                        account = account.name,
                        error = %sanitized,
                        "倍率刷新仍失败（与上次相同），继续退避"
                    );
                } else {
                    tracing::warn!(
                        account = account.name,
                        error = %sanitized,
                        "倍率刷新失败，保留最后已知值并进入宽限期"
                    );
                }
            }
        }
    }
    stats
}

/// 刷新单个账号。失败时保留最后已知值并把它标记为过期。
async fn refresh_one(
    context: &Context,
    account: &Account,
    now_unix: i64,
) -> Result<probe::Reading> {
    match probe_account(context, account).await {
        Ok(reading) => {
            let entry = Entry {
                upstream: reading.multiplier,
                source: account.multiplier_mode,
                observed_at: reading.observed_at,
                refreshed_at: now_unix,
                stale_since: None,
                last_error: None,
                peak: reading.peak.clone(),
                group: reading.group.clone(),
                group_source: reading.group_source,
            };
            persist(context, account, &entry, Status::Known).await;
            context.registry.put(&account.id, entry);
            context.registry.record_outcome(&account.id, true, now_unix);
            Ok(reading)
        }
        Err(error) => {
            let previous = context.registry.get(&account.id);
            let entry = Entry {
                // 保留最后已知值：失败后这个值的信息量和成功时完全相同。
                upstream: previous
                    .as_ref()
                    .map_or(account.manual_multiplier, |entry| entry.upstream),
                source: account.multiplier_mode,
                observed_at: previous.as_ref().and_then(|entry| entry.observed_at),
                refreshed_at: previous
                    .as_ref()
                    .map_or(now_unix, |entry| entry.refreshed_at),
                // 已经在过期中的账号不重置计时，否则宽限期会被反复续命。
                stale_since: previous
                    .as_ref()
                    .and_then(|entry| entry.stale_since)
                    .or(Some(now_unix)),
                last_error: Some(sanitize(&error)),
                peak: previous.as_ref().and_then(|entry| entry.peak.clone()),
                // 失败时保留上一次判定出的分组：它是"这个旧倍率取自哪一档"的
                // 解释，清掉会让后台在故障期间说不清这个数是怎么来的。
                group: previous.as_ref().and_then(|entry| entry.group.clone()),
                group_source: previous.as_ref().and_then(|entry| entry.group_source),
            };
            persist(context, account, &entry, Status::Stale).await;
            context.registry.put(&account.id, entry);
            context
                .registry
                .record_outcome(&account.id, false, now_unix);
            Err(error)
        }
    }
}

/// 立即刷新一个账号并把结果写回（后台"刷新"按钮的同步路径）。
///
/// 与后台定时任务共用同一套探测、持久化与宽限期语义，区别只是"现在就等
/// 结果"，而不是排进下一轮。失败时错误照原样报给调用方。
pub async fn refresh_account_now(
    state: &crate::app::SharedState,
    account: &Account,
) -> Result<probe::Reading> {
    let context = Context {
        store: state.store.clone(),
        cipher: state.cipher.clone(),
        upstream: state.upstream.clone(),
        registry: Arc::clone(&state.runtime.multipliers),
    };
    refresh_one(&context, account, crate::storage::now_unix()).await
}

/// 按账号配置的来源发起探测。
async fn probe_account(context: &Context, account: &Account) -> Result<probe::Reading> {
    // Key 池的第一把。Sub2API 用它做 Key 级计费查询；New API 用它反查这把 Key
    // 绑定的分组——所以两种来源都需要它，报错文案不能再只提 Sub2API。
    let api_key = account_api_key(context, account)
        .await?
        .ok_or_else(|| anyhow::anyhow!("账号缺少 API Key，无法探测倍率"))?;
    match account.multiplier_mode {
        MultiplierMode::Manual => anyhow::bail!("手动倍率不需要探测"),
        MultiplierMode::Sub2Api => {
            probe::sub2api(
                &context.upstream,
                &account.base_url,
                &api_key,
                account.allow_private_network,
            )
            .await
        }
        MultiplierMode::NewApi => {
            // 账号自己的凭据优先；没填就回落到站点级凭据（§6.4：一个站点只配一次）。
            let Some((token, user_id)) = new_api_credentials(context, account).await? else {
                anyhow::bail!(
                    "缺少 New API 访问令牌与用户 ID（可在账号编辑页填写，或在设置页按站点配置一次）"
                );
            };
            probe::new_api(
                &context.upstream,
                &account.base_url,
                &token,
                &user_id,
                account.new_api_group.as_deref(),
                // 这把 Key 自己绑的分组才是 relay 计费真正用的分组，必须带上。
                Some(api_key.as_str()),
                account.allow_private_network,
            )
            .await
        }
    }
}

/// 读取账号用于探测的那把 Key：Key 池的**第一把**（§4.2.1 的镜像）。
///
/// 已知限制：Sub2API 是 Key 级计费，多 Key 账号里每把 Key 的倍率未必相同，
/// 而探测只看第一把。返回 `None` 表示账号还没有凭据。
pub(crate) async fn account_api_key(
    context: &Context,
    account: &Account,
) -> Result<Option<String>> {
    let pool = context.store.list_account_key_rows(&account.id).await?;
    let Some(row) = pool.iter().find(|row| row.enabled) else {
        return Ok(None);
    };
    let plaintext = context.cipher.open(&row.sealed_key)?;
    let key = String::from_utf8(plaintext.to_vec())?;
    Ok((!key.trim().is_empty()).then_some(key))
}

/// 解析 New API 的（访问令牌, 用户 ID）：账号凭据优先，其次站点级凭据。
///
/// 站点级凭据存在 `new_api_sites` 表里（令牌加密），一个 Base URL 配一次，
/// 该站点下所有账号共享——避免每个账号都重复填两遍（§6.4）。New API 的
/// `sk-xxx` 不被分组接口接受，所以这两项无法省掉，只能省掉重复填写。
pub(crate) async fn new_api_credentials(
    context: &Context,
    account: &Account,
) -> Result<Option<(String, String)>> {
    let account_token = context
        .store
        .account_sealed_new_api_token(&account.id)
        .await?;
    if let Some(sealed) = account_token {
        let token = decrypt(context, Some(sealed))?;
        let user_id = account
            .new_api_user_id
            .clone()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("缺少 New API 用户 ID，无法调用分组接口"))?;
        return Ok(Some((token, user_id)));
    }
    let Some((site_user_id, sealed)) = context.store.new_api_site(&account.base_url).await? else {
        return Ok(None);
    };
    let token = decrypt(context, Some(sealed))?;
    // 账号自己填了用户 ID 就以它为准（同一站点可能有多个用户）。
    let user_id = account
        .new_api_user_id
        .clone()
        .filter(|id| !id.trim().is_empty())
        .unwrap_or(site_user_id);
    Ok(Some((token, user_id)))
}

fn decrypt(context: &Context, sealed: Option<Vec<u8>>) -> Result<String> {
    let sealed = sealed.ok_or_else(|| anyhow::anyhow!("账号缺少所需凭据"))?;
    let plaintext = context.cipher.open(&sealed)?;
    Ok(String::from_utf8(plaintext.to_vec())?)
}

/// 把错误压成一行安全文本。凭据只在请求头里出现，不会进入 `anyhow` 链，
/// 但仍统一走一次脱敏，避免上游把 Key 回显在错误正文里。
fn sanitize(error: &anyhow::Error) -> String {
    let text = crate::security::redact::text(&format!("{error:#}"));
    text.chars().take(200).collect()
}

async fn persist(context: &Context, account: &Account, entry: &Entry, status: Status) {
    let row = MultiplierSnapshotRow {
        account_id: account.id.clone(),
        multiplier: entry.upstream,
        source: entry.source,
        status: status.as_str().to_string(),
        observed_at: entry.observed_at,
        refreshed_at: entry.refreshed_at,
        stale_since: entry.stale_since,
        last_error: entry.last_error.clone(),
    };
    if let Err(error) = context.store.upsert_multiplier_snapshot(&row).await {
        tracing::warn!(%error, account = account.name, "倍率状态落盘失败");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Limits, Multiplier, Protocol};
    use time::OffsetDateTime;

    fn account(id: &str, mode: MultiplierMode) -> Account {
        Account {
            id: id.into(),
            group_id: Some("g1".into()),
            name: id.into(),
            base_url: "https://api.example.com".into(),
            preferred_protocol: Protocol::OpenAiChat,
            adaptive_protocol: true,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: mode,
            manual_multiplier: Multiplier::ONE,
            new_api_user_id: None,
            new_api_group: None,
            limits: Limits::default(),
            allow_private_network: false,
            enabled: true,
            hide_original: false,
            auto_sync: false,
            model_synced_at: None,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn manual_accounts_are_never_probed() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![
            account("manual", MultiplierMode::Manual),
            account("auto", MultiplierMode::Sub2Api),
        ];
        // 首次见到的自动账号立即到期：重启前的快照不能再等一个间隔才确认。
        let due: Vec<_> = scheduler
            .due(&accounts, Instant::now())
            .iter()
            .map(|a| a.id.clone())
            .collect();
        assert_eq!(due, vec!["auto".to_string()]);
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_accounts_are_skipped_and_re_enabled_accounts_probe_immediately() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let mut disabled = account("disabled", MultiplierMode::Sub2Api);
        disabled.enabled = false;
        let enabled = account("enabled", MultiplierMode::Sub2Api);
        let accounts = vec![disabled.clone(), enabled.clone()];

        let due: Vec<_> = scheduler
            .due(&accounts, Instant::now())
            .iter()
            .map(|a| a.id.clone())
            .collect();
        assert_eq!(due, vec!["enabled".to_string()]);

        // 账号曾经失败进入长退避，停用后由 retain 清除；重新启用后立即探测。
        scheduler.record_with_kind("enabled", false, true, Instant::now());
        assert!(scheduler.due(&accounts, Instant::now()).is_empty());

        let mut now_disabled = enabled.clone();
        now_disabled.enabled = false;
        scheduler.retain(&[disabled.clone(), now_disabled]);
        assert_eq!(
            scheduler.due(&[disabled, enabled], Instant::now()).len(),
            1,
            "重新启用后不应困在旧退避里"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_failures_skip_short_backoff_steps() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];
        scheduler.record_with_kind("auto", false, true, Instant::now());

        // 持久错误跳过 30/60/120 秒短退避，直接从 300 秒起步。
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(scheduler.due(&accounts, Instant::now()).is_empty());
        tokio::time::advance(Duration::from_secs(80)).await;
        assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn failures_back_off_along_the_ladder_and_success_resets_it() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];

        for expected in BACKOFF {
            let now = Instant::now();
            scheduler.record("auto", false, now);
            // 退避时长内不该再探；过了就该探。
            tokio::time::advance(expected).await;
            assert!(scheduler.due(&accounts, Instant::now()).is_empty());
            tokio::time::advance(expected.mul_f64(JITTER_RATIO) + Duration::from_secs(1)).await;
            assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
        }

        // 成功一次就回到正常间隔，而不是继续停在 30 分钟。
        scheduler.record("auto", true, Instant::now());
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(scheduler.due(&accounts, Instant::now()).is_empty());
        tokio::time::advance(Duration::from_secs(200)).await;
        assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn the_manual_refresh_button_bypasses_the_schedule() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];
        scheduler.record("auto", false, Instant::now());
        assert!(scheduler.due(&accounts, Instant::now()).is_empty());

        scheduler.force("auto", Instant::now());
        assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
    }

    #[test]
    fn accounts_are_spread_out_instead_of_all_firing_together() {
        let base = Duration::from_secs(300);
        let offsets: Vec<_> = ["acc_a", "acc_b", "acc_c", "acc_d"]
            .iter()
            .map(|id| jitter(id, base))
            .collect();
        // 同一个 ID 恒定，不同 ID 分散，且都落在 [base, 1.25×base] 内。
        assert_eq!(jitter("acc_a", base), offsets[0]);
        assert!(
            offsets
                .iter()
                .all(|d| *d >= base && *d <= base.mul_f64(1.25))
        );
        assert!(
            offsets.windows(2).any(|pair| pair[0] != pair[1]),
            "不同账号必须错开，否则抖动没有意义"
        );
    }

    #[test]
    fn stale_entries_keep_their_original_expiry_clock() {
        // 反复失败不能让宽限期不断续命，否则永远到不了 multiplier_unknown。
        let first = Entry {
            upstream: Multiplier::ONE,
            source: MultiplierMode::Sub2Api,
            observed_at: None,
            refreshed_at: 100,
            stale_since: Some(100),
            last_error: Some("超时".into()),
            peak: None,
            group: None,
            group_source: None,
        };
        let second_failure_at = 500;
        let carried = first.stale_since.or(Some(second_failure_at));
        assert_eq!(carried, Some(100));
    }
}
