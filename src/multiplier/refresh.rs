//! 自动倍率刷新：调度、退避与系统性故障保护（§11.3、§11.4）。
//!
//! 抖动由账号 ID 的哈希决定，而不是随机数。目的本来就是"把账号在时间轴上
//! 摊开"，稳定偏移完全够用，还额外换来两个好处：同一个账号的刷新时刻是可
//! 预测的，测试也不必和随机性搏斗。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use tokio::time::Instant;

use super::{Entry, Registry, Status, probe};
use crate::domain::{Account, MultiplierMode};
use crate::security::Cipher;
use crate::storage::store::{AccountKeyRow, MultiplierSnapshotRow};
use crate::storage::{ConfigTx, Store};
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
/// 一轮里同时打向上游的探针上限（§22：有界并发；单站点仍严格 ≤ 1）。
pub const MAX_CONCURRENT_PROBES: usize = 8;

/// 每个账号的下一次刷新时刻与连续失败次数。
///
/// 只由刷新任务独占，因此用普通的 `HashMap` 就够，不需要任何同步原语。
pub struct Scheduler {
    interval: Duration,
    due: HashMap<String, Instant>,
    failures: HashMap<String, u32>,
    force_gen: HashMap<String, u64>,
}

impl Scheduler {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            due: HashMap::new(),
            failures: HashMap::new(),
            force_gen: HashMap::new(),
        }
    }

    /// 返回该账号当前的 `force()` 代际号，用于区分领取任务后是否发生过新的强制刷新。
    pub fn force_generation(&self, account_id: &str) -> u64 {
        self.force_gen.get(account_id).copied().unwrap_or(0)
    }

    /// 后台改了刷新间隔后热更新；若间隔被缩短，立即收紧所有非退避账号的下次到期时刻，
    /// 避免仍按旧的大间隔空等。
    pub fn set_interval(&mut self, interval: Duration, now: Instant) {
        let shortened = interval < self.interval;
        self.interval = interval;
        if shortened {
            for (account_id, due_at) in &mut self.due {
                if self.failures.contains_key(account_id) {
                    continue;
                }
                let cap = now + jitter(account_id, interval);
                if *due_at > cap {
                    *due_at = cap;
                }
            }
        }
    }

    /// 检查是否仍有已到期、等待下一批刷新的自动来源账号。
    pub fn has_due(&self, accounts: &[Account], now: Instant) -> bool {
        accounts
            .iter()
            .filter(|a| a.enabled && a.multiplier_mode.is_automatic())
            .any(|a| self.due.get(&a.id).is_none_or(|at| *at <= now))
    }

    /// 挑出这一轮该刷新的已启用自动来源账号。
    ///
    /// 手动来源与已停用账号直接跳过：手动来源状态永远是"已知"，已停用账号
    /// 不参与调度，探它只会制造无效上游请求、落盘噪音并污染系统性故障分母。
    /// 第一次见到的账号（进程刚启动或刚建号/刚重新启用）立即到期：重启前的
    /// 快照未经确认，再等一个完整间隔就是拿旧值赌几分钟。并发仍受
    /// [`MAX_CONCURRENT_PROBES`] 约束，成功后的下一次按间隔加抖动摊开。
    pub fn due<'a>(&mut self, accounts: &'a [Account], now: Instant) -> Vec<&'a Account> {
        let mut ready: Vec<(Instant, &'a Account)> = Vec::new();
        for account in accounts
            .iter()
            .filter(|a| a.enabled && a.multiplier_mode.is_automatic())
        {
            let at = *self.due.entry(account.id.clone()).or_insert(now);
            if at <= now {
                ready.push((at, account));
            }
        }
        // 按到期时刻升序 + 跨站点轮询交错选出本轮批次，防止单个大站点（数十个账号）
        // 霸占前 16 个槽位导致其他站点饥饿，并最大化跨站点并行度。
        ready.sort_by_key(|(at, _)| *at);
        let ordered: Vec<&'a Account> = ready.into_iter().map(|(_, a)| a).collect();
        interleave_by_site(&ordered, MAX_CONCURRENT_PROBES * 4)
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
            // 网络超时后按正常刷新周期封顶，避免站点恢复仍要等半个小时。
            if permanent {
                step
            } else {
                step.min(self.interval.max(BACKOFF[0]))
            }
        };
        self.due
            .insert(account_id.to_string(), now + jitter(account_id, wait));
    }

    /// 记录一次后台轮次的刷新结果：若探针在途期间管理员触发了 `force()`（代际号推进或 `due > round_started`），
    /// 说明账号配置/凭据刚刚更新，丢弃旧在途结果以免覆盖插队排期或误增失败退避。
    pub fn record_round_outcome(
        &mut self,
        account_id: &str,
        ok: bool,
        permanent: bool,
        claimed_force_gen: u64,
        round_started: Instant,
        now: Instant,
    ) {
        if self.force_generation(account_id) != claimed_force_gen
            || self
                .due
                .get(account_id)
                .is_some_and(|existing| *existing > round_started)
        {
            return;
        }
        self.record_with_kind(account_id, ok, permanent, now);
    }

    /// 手动刷新 / 编辑保存后插队：清除旧失败退避、推进代际号并让账号立即进入刷新（§11.3）。
    pub fn force(&mut self, account_id: &str, now: Instant) {
        self.failures.remove(account_id);
        let generation = self.force_gen.entry(account_id.to_string()).or_insert(0);
        *generation = generation.wrapping_add(1);
        self.due.insert(account_id.to_string(), now);
    }

    /// 丢弃已经不存在或已停用的账号，避免表随增删账号无限增长，同时保证
    /// 停用后再启用的账号不会困在旧退避里、立即得到一次刷新。
    pub fn retain(&mut self, accounts: &[Account]) {
        self.due
            .retain(|id, _| accounts.iter().any(|a| a.enabled && &a.id == id));
        self.failures
            .retain(|id, _| accounts.iter().any(|a| a.enabled && &a.id == id));
        self.force_gen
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

#[derive(Default)]
pub(super) struct RefreshOrder {
    started: AtomicU64,
    published: tokio::sync::Mutex<u64>,
}

#[derive(Debug, thiserror::Error)]
#[error("已有更新的倍率刷新结果，已丢弃本次旧结果")]
pub(crate) struct Superseded;

#[derive(Debug, thiserror::Error)]
#[error("刷新授权已失效，已丢弃探测结果")]
pub(crate) struct AuthorizationChanged;

impl Registry {
    fn refresh_order(&self, account_id: &str) -> Arc<RefreshOrder> {
        let mut orders = crate::sync::lock(&self.refresh_orders);
        if let Some(order) = orders.get(account_id).and_then(std::sync::Weak::upgrade) {
            return order;
        }
        orders.retain(|_, slot| slot.strong_count() > 0);
        let order = Arc::new(RefreshOrder::default());
        orders.insert(account_id.to_owned(), Arc::downgrade(&order));
        order
    }
}

/// 规范化上游站点标识（`scheme://host:port`），用于后台探测按站点限流与错峰。
pub(crate) fn site_key(base_url: &str) -> String {
    if let Ok(parsed) = reqwest::Url::parse(base_url.trim())
        && let Some(host) = parsed.host_str()
    {
        let scheme = parsed.scheme().to_ascii_lowercase();
        let host = host.to_ascii_lowercase();
        return match parsed.port() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        };
    }
    base_url.trim().to_ascii_lowercase()
}

/// 按站点轮询交错选取至多 `limit` 个账号（保持每个站点内部的原有顺序）。
pub(crate) fn interleave_by_site<'a>(accounts: &[&'a Account], limit: usize) -> Vec<&'a Account> {
    if accounts.is_empty() || limit == 0 {
        return Vec::new();
    }
    let mut queues = group_by_site(accounts);
    let mut out = Vec::with_capacity(accounts.len().min(limit));
    while out.len() < limit {
        let mut progressed = false;
        for queue in &mut queues {
            if out.len() >= limit {
                break;
            }
            if let Some(account) = queue.pop_front() {
                out.push(account);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    out
}

/// 将账号切分为若干并发波次：每波最多 `max_batch` 个，且**同一波内不含相同站点**，
/// 同时通过轮转游标保证超过 `max_batch` 个站点时公平轮询，避免尾部站点饥饿。
#[allow(dead_code)]
pub(crate) fn partition_host_disjoint_batches<'a>(
    accounts: &[&'a Account],
    max_batch: usize,
) -> Vec<Vec<&'a Account>> {
    let cap = max_batch.max(1);
    let mut queues = group_by_site(accounts);
    let n = queues.len();
    if n == 0 {
        return Vec::new();
    }
    let mut batches = Vec::new();
    let mut cursor = 0usize;
    loop {
        let mut batch = Vec::with_capacity(cap.min(n));
        let mut last_idx = cursor;
        for offset in 0..n {
            if batch.len() >= cap {
                break;
            }
            let idx = (cursor + offset) % n;
            if let Some(account) = queues[idx].pop_front() {
                batch.push(account);
                last_idx = idx;
            }
        }
        if batch.is_empty() {
            break;
        }
        cursor = (last_idx + 1) % n;
        batches.push(batch);
    }
    batches
}

fn group_by_site<'a>(accounts: &[&'a Account]) -> Vec<VecDeque<&'a Account>> {
    let mut index_by_site: HashMap<String, usize> = HashMap::new();
    let mut queues: Vec<VecDeque<&'a Account>> = Vec::new();
    for &account in accounts {
        let key = site_key(account.management_url());
        let idx = *index_by_site.entry(key).or_insert_with(|| {
            let idx = queues.len();
            queues.push(VecDeque::new());
            idx
        });
        queues[idx].push_back(account);
    }
    queues
}

/// 跨后台任务（倍率刷新 + 模型同步）共享的上游探测并发闸门。
///
/// 同时约束：
/// - 全局在途后台上游请求总数 ≤ `max_global`（默认 [`MAX_CONCURRENT_PROBES`] = 4）；
/// - 同一规范化站点（`scheme://host:port`）同一时刻在途请求数 ≤ 1。
///
/// 加锁顺序严格为「先单站点信号量，再全局信号量」，避免同一站点的排队任务占着全局名额
/// 饿死其他站点，也杜绝循环等待死锁。
pub(crate) struct ProbeGate {
    global: Arc<tokio::sync::Semaphore>,
    per_site: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>>,
}

pub(crate) struct ProbePermit {
    _global: tokio::sync::OwnedSemaphorePermit,
    sites: Vec<(String, tokio::sync::OwnedSemaphorePermit)>,
}

impl ProbePermit {
    pub(crate) fn covers(&self, url: &str) -> bool {
        let key = site_key(url);
        self.sites.iter().any(|(held, _)| *held == key)
    }
}

impl ProbeGate {
    pub(crate) fn new(max_global: usize) -> Self {
        Self {
            global: Arc::new(tokio::sync::Semaphore::new(max_global.max(1))),
            per_site: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// 复用同一套站点互斥表，但分配独立的全局并发配额（例如隔离后台定时维护与按需补价，
    /// 既防止按需请求饿死维护任务，又保证同一站点在任意时刻仍严格 ≤ 1）。
    pub(crate) fn with_shared_sites(&self, max_global: usize) -> Self {
        Self {
            global: Arc::new(tokio::sync::Semaphore::new(max_global.max(1))),
            per_site: Arc::clone(&self.per_site),
        }
    }

    pub(crate) async fn acquire(&self, base_url: &str) -> ProbePermit {
        self.acquire_sites(vec![site_key(base_url)]).await
    }

    /// API、管理地址、公开价格主域和会话别名解析出的面板可能各不相同。
    /// 先收齐并排序，避免同站点重入或站点互相引用造成循环等待。
    pub(crate) async fn acquire_catalog(
        &self,
        account: &Account,
        panel: Option<&str>,
    ) -> ProbePermit {
        let mut keys = vec![
            site_key(&account.base_url),
            site_key(account.management_url()),
        ];
        if let Some(origin) = probe::derive_apex_origin(account.management_url()) {
            keys.push(site_key(&origin));
        }
        if let Some(url) = panel {
            keys.push(site_key(url));
        }
        keys.sort_unstable();
        keys.dedup();
        self.acquire_sites(keys).await
    }

    async fn acquire_sites(&self, keys: Vec<String>) -> ProbePermit {
        let mut permits = Vec::with_capacity(keys.len());
        for key in keys {
            let site = {
                let mut sites = crate::sync::lock(&self.per_site);
                if sites.len() > 128 {
                    sites.retain(|_, sem| {
                        Arc::strong_count(sem) > 1 || sem.available_permits() == 0
                    });
                }
                Arc::clone(
                    sites
                        .entry(key.clone())
                        .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1))),
                )
            };
            let permit = site
                .acquire_owned()
                .await
                .expect("站点探测信号量不会被关闭");
            permits.push((key, permit));
        }
        let global = Arc::clone(&self.global)
            .acquire_owned()
            .await
            .expect("全局探测信号量不会被关闭");
        ProbePermit {
            _global: global,
            sites: permits,
        }
    }
}

/// 刷新一批账号并把结果写入倍率表与数据库。
///
/// 宽限期的判定发生在读取侧而不是这里：分组上限随时可能被管理员改动，这里
/// 只负责"最后已知值是什么、从什么时候开始不新鲜"。
pub async fn run_round(context: &Context, accounts: &[&Account], now_unix: i64) -> RoundStats {
    let gate = ProbeGate::new(MAX_CONCURRENT_PROBES);
    run_round_with_gate(context, accounts, now_unix, &gate).await
}

/// 按站点互斥并发刷新一批账号（通过 `ProbeGate` 严格遵守「全局 ≤ MAX_CONCURRENT_PROBES、
/// 单站点 ≤ 1」），采用无队头阻塞的流式并发池，避免单个慢站点拖慢其余所有站点。
pub(crate) async fn run_round_with_gate<'a>(
    context: &Context,
    accounts: &[&'a Account],
    now_unix: i64,
    gate: &ProbeGate,
) -> RoundStats {
    use futures::stream::{FuturesUnordered, StreamExt as _};

    let mut stats = RoundStats::default();
    if accounts.is_empty() {
        return stats;
    }
    let round_started = Instant::now();
    // 先按站点轮询交错排布，再通过滑动窗口放入 `FuturesUnordered`（由 ProbeGate 真正限流为
    // 全局 ≤ MAX_CONCURRENT_PROBES、单站点 ≤ 1），既最大化跨站点并行度，又彻底消除
    // 波次级 `join_all` 队头阻塞。
    let interleaved = interleave_by_site(accounts, accounts.len());
    let window = interleaved.len().clamp(1, MAX_CONCURRENT_PROBES * 4);
    let mut pending = interleaved.into_iter();
    let mut in_flight = FuturesUnordered::new();
    let enqueue = |account: &'a Account| async move {
        let prev_error = context
            .registry
            .get(&account.id)
            .and_then(|entry| entry.last_error);
        let _permit = gate.acquire(account.management_url()).await;
        let result = refresh_one(context, account, now_unix, round_started, async |_| true).await;
        (account, prev_error, result)
    };
    for account in pending.by_ref().take(window) {
        in_flight.push(enqueue(account));
    }

    while let Some((account, prev_error, result)) = in_flight.next().await {
        if let Some(next_account) = pending.next() {
            in_flight.push(enqueue(next_account));
        }
        stats.attempted += 1;
        if result.as_ref().is_err_and(|error| error.is::<Superseded>()) {
            continue;
        }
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
                    "倍率刷新失败，已按上游拒绝原因和风险余量更新可用状态"
                );
            }
        }
    }
    stats
}

/// 刷新单个账号。失败时保留最后已知值并把它标记为过期。
///
/// 实际完成时刻按 `base_unix + round_started.elapsed()` 推进：多波次同站串行执行时，
/// 靠后波次的账号仍能按自身完成时刻记录 `refreshed_at` / 首次 `stale_since`，
/// 避免整轮耗时拉长导致高水位快照重启后被误判过期。
async fn refresh_one(
    context: &Context,
    account: &Account,
    base_unix: i64,
    round_started: Instant,
    can_commit: impl AsyncFnOnce(&mut ConfigTx) -> bool,
) -> Result<probe::Reading> {
    let order = context.registry.refresh_order(&account.id);
    let sequence = order.started.fetch_add(1, Ordering::Relaxed) + 1;
    let source_keys = context.store.list_account_key_rows(&account.id).await?;
    let probed = probe_account(context, account, &source_keys).await;
    let finished_unix = base_unix.saturating_add(round_started.elapsed().as_secs() as i64);
    // 网络等待不占锁，换密后的新请求可以先完成。从读取旧状态直到落库和发布必须串行。
    let mut published = order.published.lock().await;
    if sequence <= *published {
        return Err(Superseded.into());
    }
    let result = match probed {
        Ok(reading) => {
            let entry = Entry {
                source_url: account.management_url().into(),
                upstream: reading.multiplier,
                source: account.multiplier_mode,
                observed_at: reading.observed_at,
                refreshed_at: finished_unix,
                stale_since: None,
                rejected: false,
                last_error: None,
                peak: reading.peak.clone(),
                group: reading.group.clone(),
                group_source: reading.group_source,
            };
            persist(
                context,
                account,
                &source_keys,
                &entry,
                Status::Known,
                can_commit,
            )
            .await?;
            context.registry.put(&account.id, entry);
            context
                .registry
                .record_outcome(&account.id, true, finished_unix);
            Ok(reading)
        }
        Err(error) => {
            let previous = context.registry.get(&account.id).filter(|entry| {
                entry.source_url == account.management_url()
                    && entry.source == account.multiplier_mode
            });
            let rejected = error.is::<probe::BillingRejected>();
            let mut message = sanitize(&error);
            // 未收到新报价时，后续瞬时故障不能抹掉仍然生效的明确拒绝码。
            if !rejected
                && let Some(title) = previous
                    .as_ref()
                    .filter(|e| e.billing_rejection_code().is_some())
                    .and_then(|e| e.last_error.as_deref())
                    .and_then(|s| s.split(": ").next())
            {
                message = format!("{title}: 后续刷新失败，{message}")
                    .chars()
                    .take(200)
                    .collect();
            }
            let entry = Entry {
                source_url: account.management_url().into(),
                // 保留最后已知值：失败后这个值的信息量和成功时完全相同。
                upstream: previous
                    .as_ref()
                    .map_or(account.manual_multiplier, |entry| entry.upstream),
                source: account.multiplier_mode,
                observed_at: previous.as_ref().and_then(|entry| entry.observed_at),
                refreshed_at: previous
                    .as_ref()
                    .map_or(finished_unix, |entry| entry.refreshed_at),
                // 已经在过期中的账号不重置计时，否则宽限期会被反复续命。
                stale_since: previous
                    .as_ref()
                    .and_then(|entry| entry.stale_since)
                    .or(Some(finished_unix)),
                rejected: rejected || previous.as_ref().is_some_and(|entry| entry.rejected),
                last_error: Some(message),
                peak: previous.as_ref().and_then(|entry| entry.peak.clone()),
                // 失败时保留上一次判定出的分组：它是"这个旧倍率取自哪一档"的
                // 解释，清掉会让后台在故障期间说不清这个数是怎么来的。
                group: previous.as_ref().and_then(|entry| entry.group.clone()),
                group_source: previous.as_ref().and_then(|entry| entry.group_source),
            };
            let status = if entry.rejected {
                Status::Unknown
            } else {
                Status::Stale
            };
            persist(context, account, &source_keys, &entry, status, can_commit).await?;
            context.registry.put(&account.id, entry);
            context
                .registry
                .record_outcome(&account.id, false, finished_unix);
            Err(error)
        }
    };
    *published = sequence;
    result
}

/// 立即刷新一个账号并把结果写回（后台"刷新"按钮的同步路径）。
///
/// 与后台定时任务共用同一套探测、持久化与宽限期语义，区别只是"现在就等
/// 结果"，而不是排进下一轮。失败时错误照原样报给调用方。
pub async fn refresh_account_now(
    state: &crate::app::SharedState,
    account: &Account,
) -> Result<probe::Reading> {
    refresh_account_checked(state, account, async |_| true).await
}

/// 受限客户端在发起外部请求时和持久化结果前分别鉴权，网络请求期间不持有写锁。
pub(crate) async fn refresh_account_checked(
    state: &crate::app::SharedState,
    account: &Account,
    can_commit: impl AsyncFnOnce(&mut ConfigTx) -> bool,
) -> Result<probe::Reading> {
    let context = Context {
        store: state.store.clone(),
        cipher: state.cipher.clone(),
        upstream: state.upstream.clone(),
        registry: Arc::clone(&state.runtime.multipliers),
    };
    refresh_one(
        &context,
        account,
        crate::storage::now_unix(),
        Instant::now(),
        can_commit,
    )
    .await
}

/// 按账号配置的来源发起探测。
///
/// 对瞬态网络/超时/5xx 错误做一次 1.5 秒同轮重试，避免偶发抖动直接把高水位账号打进
/// `multiplier_unknown`；对多 Key Sub2API 账号，若首把 Key 返回 401/403 则自动回退尝试
/// 池内其余启用 Key，避免一把失效 Key 拖死整号倍率探测。
async fn probe_account(
    context: &Context,
    account: &Account,
    source_keys: &[AccountKeyRow],
) -> Result<probe::Reading> {
    let keys = account_api_keys(context, source_keys)?;
    let first_key = keys
        .first()
        .ok_or_else(|| anyhow::anyhow!("账号缺少 API Key，无法探测倍率"))?;
    match account.multiplier_mode {
        MultiplierMode::Manual => anyhow::bail!("手动倍率不需要探测"),
        MultiplierMode::Sub2Api => {
            let mut last_err = None;
            let mut unconfirmed = None;
            for (index, api_key) in keys.iter().enumerate() {
                match probe_with_transient_retry(|| {
                    probe::sub2api(
                        &context.upstream,
                        account.management_url(),
                        api_key,
                        account.allow_private_network,
                    )
                })
                .await
                {
                    Ok(reading) => return Ok(reading),
                    Err(err) => {
                        let auth_rejected = probe::is_permanent_error(&err);
                        // 只有所有启用凭据都明确受到拒绝才跳过宽限期。
                        if err.is::<probe::BillingRejected>() {
                            last_err = Some(err);
                        } else {
                            unconfirmed = Some(err);
                        }
                        if !auth_rejected || index + 1 >= keys.len() {
                            break;
                        }
                    }
                }
            }
            Err(unconfirmed
                .or(last_err)
                .unwrap_or_else(|| anyhow::anyhow!("Sub2API 倍率探测失败")))
        }
        MultiplierMode::NewApi => {
            let Some((token, user_id)) = new_api_credentials(context, account).await? else {
                anyhow::bail!(
                    "缺少 New API 访问令牌与用户 ID（可在账号编辑页填写，或在设置页按站点配置一次）"
                );
            };
            probe_with_transient_retry(|| {
                probe::new_api(
                    &context.upstream,
                    account.management_url(),
                    &token,
                    &user_id,
                    Some(first_key.as_str()),
                    account.allow_private_network,
                )
            })
            .await
        }
    }
}

async fn probe_with_transient_retry<F, Fut>(mut run: F) -> Result<probe::Reading>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<probe::Reading>>,
{
    match run().await {
        Ok(reading) => Ok(reading),
        Err(first_err) if !probe::is_permanent_error(&first_err) => {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            // 第二次可能已拿到明确的业务拒绝，不能用之前的超时覆盖。
            run().await
        }
        Err(err) => Err(err),
    }
}

/// 读取账号全部启用中的非空 Key，按池顺序返回。
fn account_api_keys(context: &Context, pool: &[AccountKeyRow]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for row in pool.iter().filter(|row| row.enabled) {
        let plaintext = context.cipher.open(&row.sealed_key)?;
        let key = String::from_utf8(plaintext.to_vec())?;
        if !key.trim().is_empty() {
            out.push(key);
        }
    }
    Ok(out)
}

/// 读取账号用于探测的那把 Key：Key 池的**第一把**（§4.2.1 的镜像）。
pub(crate) async fn account_api_key(
    context: &Context,
    account: &Account,
) -> Result<Option<String>> {
    let rows = context.store.list_account_key_rows(&account.id).await?;
    Ok(account_api_keys(context, &rows)?.into_iter().next())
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
    let Some((site_user_id, sealed)) = context.store.new_api_site(account.management_url()).await?
    else {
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

async fn persist(
    context: &Context,
    account: &Account,
    source_keys: &[AccountKeyRow],
    entry: &Entry,
    status: Status,
    can_commit: impl AsyncFnOnce(&mut ConfigTx) -> bool,
) -> Result<()> {
    let mut tx = context.store.begin_config().await?;
    let current = tx.account(&account.id).await?;
    if !current.as_ref().is_some_and(|current| {
        current.same_pricing_source(account)
            && current.enabled == account.enabled
            && current.group_id == account.group_id
    }) || !tx.enabled_keys_match(&account.id, source_keys).await?
    {
        anyhow::bail!("倍率来源、账号状态或凭据已改变，已丢弃旧探测结果");
    }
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
    // 探测成功与失败都会写倍率状态，必须在同一写事务中复核授权。
    if !can_commit(&mut tx).await {
        return Err(AuthorizationChanged.into());
    }
    tx.upsert_multiplier_snapshot(&row).await?;
    tx.commit().await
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
            management_url: None,
            preferred_protocol: Protocol::OpenAiChat,
            adaptive_protocol: true,
            media_capabilities: None,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: mode,
            manual_multiplier: Multiplier::ONE,
            new_api_user_id: None,
            new_api_group: None,
            limits: Limits::default(),
            allow_private_network: false,
            enabled: true,
            is_backup: false,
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
    async fn temporary_outages_never_wait_longer_than_a_normal_cycle() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let now = Instant::now();
        for _ in 0..8 {
            scheduler.record_with_kind("network", false, false, now);
            scheduler.record_with_kind("denied", false, true, now);
        }
        assert!(scheduler.due["network"] <= now + Duration::from_secs(375));
        assert!(scheduler.due["denied"] >= now + Duration::from_secs(1800));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_reports_the_latest_error() {
        let mut messages = ["timeout", "final refusal"].into_iter();
        let err = probe_with_transient_retry(|| {
            let msg = messages.next().unwrap();
            async move { anyhow::bail!(msg) }
        })
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "final refusal");
    }

    #[tokio::test(start_paused = true)]
    async fn failures_back_off_along_the_ladder_and_success_resets_it() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];

        for expected in BACKOFF.map(|d| d.min(Duration::from_secs(300))) {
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
            source_url: "https://api.example.com".into(),
            upstream: Multiplier::ONE,
            source: MultiplierMode::Sub2Api,
            observed_at: None,
            refreshed_at: 100,
            stale_since: Some(100),
            rejected: false,
            last_error: Some("超时".into()),
            peak: None,
            group: None,
            group_source: None,
        };
        let second_failure_at = 500;
        let carried = first.stale_since.or(Some(second_failure_at));
        assert_eq!(carried, Some(100));
    }

    #[test]
    fn host_disjoint_batches_never_probe_same_site_concurrently() {
        let make = |id: &str, url: &str| {
            let mut acc = account(id, MultiplierMode::Sub2Api);
            acc.base_url = url.into();
            acc
        };
        let accounts = [
            make("k1", "https://kedaya.ai"),
            make("k2", "https://kedaya.ai/v1"),
            make("k3", "https://KEDAYA.AI"),
            make("m1", "https://vip.mdkj.lol"),
            make("m2", "https://vip.mdkj.lol"),
            make("s1", "https://supeai.top"),
        ];
        let refs: Vec<&Account> = accounts.iter().collect();
        let batches = partition_host_disjoint_batches(&refs, 4);

        // 3 个波次：[k1, m1, s1]、[k2, m2]、[k3]，单波内绝不重复出现同一站点。
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].len(), 3);
        assert_eq!(batches[1].len(), 2);
        assert_eq!(batches[2].len(), 1);
        for batch in &batches {
            let mut seen = HashSet::new();
            for acc in batch {
                assert!(
                    seen.insert(site_key(&acc.base_url)),
                    "同一并发波次不得出现相同站点：{:?}",
                    batch.iter().map(|a| &a.id).collect::<Vec<_>>()
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn due_interleaves_across_sites_so_large_site_cannot_starve_others() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let mut accounts = Vec::new();
        for i in 0..(MAX_CONCURRENT_PROBES * 4 + 4) {
            let mut acc = account(&format!("k{i}"), MultiplierMode::Sub2Api);
            acc.base_url = "https://kedaya.ai".into();
            accounts.push(acc);
        }
        let mut other = account("other", MultiplierMode::Sub2Api);
        other.base_url = "https://other.example".into();
        accounts.push(other);

        let due = scheduler.due(&accounts, Instant::now());
        assert_eq!(due.len(), MAX_CONCURRENT_PROBES * 4);
        assert!(
            due.iter().any(|a| a.id == "other"),
            "其他站点的到期账号必须被交错排入首轮，不得被大站点 20 个账号挤出"
        );
    }

    #[test]
    fn host_disjoint_batches_rotate_fairly_when_sites_exceed_max_batch() {
        let make = |id: &str, url: &str| {
            let mut acc = account(id, MultiplierMode::Sub2Api);
            acc.base_url = url.into();
            acc
        };
        let accounts = [
            make("a1", "https://a.example"),
            make("a2", "https://a.example"),
            make("b1", "https://b.example"),
            make("b2", "https://b.example"),
            make("c1", "https://c.example"),
            make("c2", "https://c.example"),
            make("d1", "https://d.example"),
            make("d2", "https://d.example"),
            make("e1", "https://e.example"),
            make("e2", "https://e.example"),
        ];
        let refs: Vec<&Account> = accounts.iter().collect();
        let batches = partition_host_disjoint_batches(&refs, 4);

        assert_eq!(batches.len(), 3);
        assert_eq!(
            batches[1].first().map(|a| a.id.as_str()),
            Some("e1"),
            "第 5 个站点必须紧跟在第二波首位执行，不得等到前 4 个站点全部耗尽"
        );
        for batch in &batches {
            let mut seen = HashSet::new();
            for acc in batch {
                assert!(seen.insert(site_key(&acc.base_url)));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_gate_covers_both_origins_and_releases_cancelled_waiters() {
        use tokio::time::timeout;

        let gate = ProbeGate::new(2);
        let on_demand = gate.with_shared_sites(2);
        let mut a = account("a", MultiplierMode::Manual);
        a.base_url = "https://a.example.com/v1".into();
        let b = "https://b.example.com/api";
        a.management_url = Some(b.into());
        let deadline = Duration::from_secs(2);
        let hold = gate.acquire(b).await;
        // 先拿 A、等 B 时取消，必须把已经取得的 A 站许可一并归还。
        assert!(
            timeout(deadline, on_demand.acquire_catalog(&a, None))
                .await
                .is_err()
        );
        drop(timeout(deadline, gate.acquire(&a.base_url)).await.unwrap());
        drop(hold);
        let both = gate
            .acquire_catalog(&a, Some("https://panel.example.net/access"))
            .await;
        assert!(both.covers("https://PANEL.EXAMPLE.NET:443/api"));
        assert!(both.covers("https://example.com/api/v1/model-plaza"));
        assert!(!both.covers("https://panel.example.net:444/"));
        assert!(
            timeout(deadline, on_demand.acquire("https://panel.example.net"))
                .await
                .is_err()
        );
        assert!(timeout(deadline, on_demand.acquire(b)).await.is_err());
        assert!(
            timeout(deadline, on_demand.acquire(&a.base_url))
                .await
                .is_err()
        );
        drop(
            timeout(deadline, gate.acquire("https://c.example.com"))
                .await
                .unwrap(),
        );
        drop(both);
        // 仅路径、大小写和默认端口不同，不能自己等待自己。
        a.management_url = Some("https://A.EXAMPLE.com:443/".into());
        drop(
            timeout(deadline, gate.acquire_catalog(&a, None))
                .await
                .unwrap(),
        );
    }

    #[tokio::test]
    async fn probe_gate_enforces_global_and_per_site_limits_across_tasks() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let gate = Arc::new(ProbeGate::new(2));
        let global_active = Arc::new(AtomicUsize::new(0));
        let global_peak = Arc::new(AtomicUsize::new(0));
        let site_a_active = Arc::new(AtomicUsize::new(0));
        let site_a_peak = Arc::new(AtomicUsize::new(0));

        let urls = [
            "https://kedaya.ai/v1",
            "https://KEDAYA.AI",
            "https://kedaya.ai/models",
            "https://vip.mdkj.lol",
            "https://supeai.top",
            "https://other.example",
        ];
        let mut handles = Vec::new();
        for url in urls {
            let gate = Arc::clone(&gate);
            let global_active = Arc::clone(&global_active);
            let global_peak = Arc::clone(&global_peak);
            let site_a_active = Arc::clone(&site_a_active);
            let site_a_peak = Arc::clone(&site_a_peak);
            handles.push(tokio::spawn(async move {
                let _permit = gate.acquire(url).await;
                let g = global_active.fetch_add(1, Ordering::SeqCst) + 1;
                global_peak.fetch_max(g, Ordering::SeqCst);
                let is_a = site_key(url) == "https://kedaya.ai";
                if is_a {
                    let s = site_a_active.fetch_add(1, Ordering::SeqCst) + 1;
                    site_a_peak.fetch_max(s, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                if is_a {
                    site_a_active.fetch_sub(1, Ordering::SeqCst);
                }
                global_active.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert!(
            global_peak.load(Ordering::SeqCst) <= 2,
            "全局并发不得超过闸门上限"
        );
        assert_eq!(
            site_a_peak.load(Ordering::SeqCst),
            1,
            "同一规范化站点并发峰值必须严格为 1"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shortening_interval_clamps_existing_due_times_immediately() {
        let mut scheduler = Scheduler::new(Duration::from_secs(600));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];
        let start = Instant::now();
        scheduler.record("auto", true, start);
        assert!(scheduler.due(&accounts, Instant::now()).is_empty());

        // 把刷新间隔从 600s 缩短到 30s：已有排期必须立刻收紧，不再傻等 600s。
        scheduler.set_interval(Duration::from_secs(30), Instant::now());
        tokio::time::advance(Duration::from_secs(40)).await;
        assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn force_clears_previous_backoff_level() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];
        // 连续永久失败推到长退避档。
        for _ in 0..4 {
            scheduler.record_with_kind("auto", false, true, Instant::now());
        }
        // force 之后再遇到一次普通瞬态失败，应回到最短 30s 退避而不是留在 1800s。
        scheduler.force("auto", Instant::now());
        assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
        scheduler.record("auto", false, Instant::now());
        tokio::time::advance(Duration::from_secs(40)).await;
        assert_eq!(scheduler.due(&accounts, Instant::now()).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn force_on_same_instant_prevents_stale_round_outcome_overwrite() {
        let mut scheduler = Scheduler::new(Duration::from_secs(300));
        let accounts = vec![account("auto", MultiplierMode::Sub2Api)];
        let round_started = Instant::now();
        let claimed_gen = scheduler.force_generation("auto");
        assert_eq!(scheduler.due(&accounts, round_started).len(), 1);

        // 在同一时钟刻度内（round_started == force_at）管理员保存了新凭据并 force()。
        scheduler.force("auto", round_started);
        // 旧在途探测结果返回失败或成功，均不得覆盖刚才的插队排期。
        scheduler.record_round_outcome(
            "auto",
            false,
            true,
            claimed_gen,
            round_started,
            round_started,
        );
        assert_eq!(
            scheduler.due(&accounts, round_started).len(),
            1,
            "同一时钟刻度内的 force 不得被旧在途结果覆盖"
        );
    }
}
