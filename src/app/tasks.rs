//! 后台任务（§22）。
//!
//! 每个任务只持有 [`Weak`] 引用：进程关闭或测试用完 `AppState` 后，任务在下
//! 一个 tick 自行退出，不会把状态钉在内存里。
//!
//! 所有任务都遵守同一组纪律：有界并发、独立超时、不发送模拟对话去探测模型
//! 能力或账号恢复。

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::time::Instant;

use super::supervisor::supervise;
use super::{AppState, SharedState};
use crate::multiplier::refresh;

/// 快照落盘周期（§20.1）。
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(60);
/// 倍率刷新任务的检查周期。真正的刷新时刻由每个账号自己的调度决定。
const REFRESH_TICK: Duration = Duration::from_secs(10);
/// 清理任务周期。
const CLEANUP_INTERVAL: Duration = Duration::from_secs(600);
/// 模型自动同步的检查周期。真正的同步时刻由每个账号自己的间隔决定（§16.2）。
const MODEL_SYNC_TICK: Duration = Duration::from_secs(30);
/// 一轮模型自动同步同时请求上游的并发上限（单站点仍严格 ≤ 1）。
pub(crate) const MAX_CONCURRENT_MODEL_SYNCS: usize = 6;
/// 性能快照的保鲜期：超过就宁可丢弃（§20.1）。
const SNAPSHOT_HORIZON: i64 = 24 * 3600;
/// 单次清理的删除批量，避免长事务阻塞写入。
const PRUNE_BATCH: i64 = 5_000;
/// 每轮清理最多归还多少个空闲页（4 KiB 一页，约 40 MB）。
const VACUUM_PAGES: i64 = 10_000;
/// 模型同步遇到瞬态故障（429/5xx/超时）时的短退避阶梯，避免一次偶发抖动空等半小时以上。
const TRANSIENT_MODEL_SYNC_BACKOFF: [Duration; 4] = [
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(300),
    Duration::from_secs(600),
];
/// 模型同步遇到持久鉴权/配置错误（401/403/404/缺 Key）时的退避阶梯（最长 2 小时）。
const PERSISTENT_MODEL_SYNC_BACKOFF: [Duration; 5] = [
    Duration::from_secs(300),
    Duration::from_secs(900),
    Duration::from_secs(1800),
    Duration::from_secs(3600),
    Duration::from_secs(7200),
];
/// 手动倍率 + 非托管账号遇到上游未提供自动定价接口时的超长退避阶梯（1h → 6h → 24h）。
const UNSUPPORTED_PRICING_BACKOFF: [Duration; 3] = [
    Duration::from_secs(3600),
    Duration::from_secs(21_600),
    Duration::from_secs(86_400),
];

/// 手动刷新 / 编辑保存后唤醒倍率刷新任务的句柄（§11.3）。
#[derive(Clone, Default)]
pub struct RefreshHandle {
    scheduler: Arc<Mutex<Option<Arc<Mutex<refresh::Scheduler>>>>>,
    wake: Arc<tokio::sync::Notify>,
}

impl RefreshHandle {
    /// 把账号插队到下一轮并立刻唤醒刷新循环。任务尚未启动时静默忽略。
    pub fn force(&self, account_id: &str) {
        if let Ok(slot) = self.scheduler.lock()
            && let Some(scheduler) = slot.as_ref()
            && let Ok(mut scheduler) = scheduler.lock()
        {
            scheduler.force(account_id, Instant::now());
        }
        self.wake.notify_one();
    }

    /// 同步一次外部（手动单号/批量）倍率刷新结果，避免后台调度仍困在旧失败退避里。
    pub fn record_external(&self, account_id: &str, ok: bool, permanent: bool) {
        if let Ok(slot) = self.scheduler.lock()
            && let Some(scheduler) = slot.as_ref()
            && let Ok(mut scheduler) = scheduler.lock()
        {
            scheduler.record_with_kind(account_id, ok, permanent, Instant::now());
        }
    }

    /// 系统设置里的倍率刷新间隔变更后立即收紧调度表并唤醒任务。
    pub fn notify_settings_changed(&self, interval: Duration) {
        if let Ok(slot) = self.scheduler.lock()
            && let Some(scheduler) = slot.as_ref()
            && let Ok(mut scheduler) = scheduler.lock()
        {
            scheduler.set_interval(interval, Instant::now());
        }
        self.wake.notify_one();
    }
}

/// 最近一轮后台同步的失败信息。只保留网关识别出的分类，绝不保存原始报错。
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct ModelSyncFailure {
    #[serde(skip)]
    managed: bool,
    code: &'static str,
    upstream_status: Option<u16>,
    consecutive_failures: u32,
    failed_at: i64,
    retry_at: i64,
}

impl ModelSyncFailure {
    fn new(
        error: &anyhow::Error,
        managed: bool,
        consecutive_failures: u32,
        delay: Duration,
    ) -> Self {
        use crate::discovery::CatalogError;
        use crate::upstream::UpstreamError;

        let (code, upstream_status) = match error.downcast_ref::<UpstreamError>() {
            Some(UpstreamError::BadStatus(status)) => ("upstream_http", Some(*status)),
            Some(UpstreamError::Transport(_)) => ("transport", None),
            Some(UpstreamError::InvalidCredential | UpstreamError::InvalidBaseUrl(_)) => {
                ("invalid_config", None)
            }
            Some(
                UpstreamError::BadResponse(_) | UpstreamError::TooLarge | UpstreamError::NotJson(_),
            ) => ("invalid_response", None),
            None => match error.downcast_ref::<CatalogError>() {
                Some(CatalogError::Empty) => ("empty_catalog", None),
                Some(CatalogError::NoKey) => ("no_key", None),
                None => ("sync_failed", None),
            },
        };
        let failed_at = crate::storage::now_unix();
        Self {
            managed,
            code,
            upstream_status,
            consecutive_failures,
            failed_at,
            retry_at: failed_at + delay.as_secs_f64().ceil() as i64,
        }
    }
}

#[derive(Default)]
struct ModelSyncSchedule {
    /// 每个账号的下一次同步时刻；不在这里的账号表示尚未排期。
    next_run: HashMap<String, Instant>,
    /// 退避和展示共用同一轮结果，切换托管方式或恢复后清除。
    failures: HashMap<String, ModelSyncFailure>,
    /// 记录账号上一次观察时的 `auto_sync` 开关，检测从关闭切到开启并立刻同步。
    was_auto_sync: HashMap<String, bool>,
    /// 单调递增的强制同步代际号，确保在途旧任务完成后不会覆盖同刻度发生的 `force()`。
    force_gen: HashMap<String, u64>,
    /// 最近生效的同步间隔，用于在设置缩短间隔时立即收紧已有排期。
    last_interval: Option<Duration>,
}

impl ModelSyncSchedule {
    fn reset(&mut self, id: &str, due: Instant) {
        self.failures.remove(id);
        let generation = self.force_gen.entry(id.to_string()).or_default();
        *generation = generation.wrapping_add(1);
        self.next_run.insert(id.to_string(), due);
    }

    fn clamp_if_shortened(&mut self, interval: Duration, now: Instant) {
        let shortened = self.last_interval.is_some_and(|old| interval < old);
        self.last_interval = Some(interval);
        if shortened {
            for (account_id, due_at) in &mut self.next_run {
                if self.failures.contains_key(account_id) {
                    continue;
                }
                let cap = now + jitter(interval);
                if *due_at > cap {
                    *due_at = cap;
                }
            }
        }
    }
}

/// 后台模型同步任务的唤醒与排期同步句柄（§16.2）。
#[derive(Clone, Default)]
pub struct ModelSyncHandle {
    schedule: Arc<Mutex<ModelSyncSchedule>>,
    wake: Arc<tokio::sync::Notify>,
}

impl ModelSyncHandle {
    /// 清除失败退避、推进代际号、把账号排期提前到现在并立即唤醒模型同步循环。
    pub fn force(&self, account_id: &str) {
        if let Ok(mut schedule) = self.schedule.lock() {
            schedule.reset(account_id, Instant::now());
        }
        self.wake.notify_one();
    }

    /// 手动同步成功后重排，并使尚未回报的旧一轮任务失效。
    pub(crate) fn record_success(&self, account_id: &str, interval: Duration) {
        if let Ok(mut schedule) = self.schedule.lock() {
            schedule.reset(account_id, Instant::now() + jitter(interval));
        }
    }

    /// 手动选模账号的后台任务只补价格，不能将其失败当成模型目录故障。
    pub(crate) fn catalog_failure(
        &self,
        account: &crate::domain::Account,
    ) -> Option<ModelSyncFailure> {
        if !account.enabled || !account.auto_sync {
            return None;
        }
        self.schedule
            .lock()
            .ok()?
            .failures
            .get(&account.id)
            .filter(|f| f.managed)
            .copied()
    }

    /// 系统设置里的模型同步间隔变更后，若间隔缩短则立即收紧非退避排期并唤醒任务。
    pub fn notify_settings_changed(&self, interval: Duration) {
        if let Ok(mut schedule) = self.schedule.lock() {
            schedule.clamp_if_shortened(interval, Instant::now());
        }
        self.wake.notify_one();
    }
}

/// 拉起全部后台任务。
///
/// 句柄取自 `state.refresh` / `state.model_sync`：后台接口拿到的是同一个对象，
/// 因此编辑保存、改配置间隔与手动刷新按钮都能立即唤醒或同步后台排期。
///
/// 周期任务都在 [`supervise`] 下运行：一次 panic 只会让它稍后重启，不会让
/// 清理、快照或刷新从此停掉。
pub fn spawn(state: &SharedState) {
    let weak = Arc::downgrade(state);
    // 倍率刷新（轻量单请求）与模型同步（可能含分页 + 模型广场下载）各自拥有独立的
    // 按站点互斥闸门，既保证单站点不被同类任务并发冲击，又防止重量级模型同步阻塞倍率更新。
    let multiplier_gate = Arc::new(refresh::ProbeGate::new(refresh::MAX_CONCURRENT_PROBES));
    supervise("快照落盘", {
        let weak = weak.clone();
        move || snapshots(weak.clone())
    });
    supervise("倍率刷新", {
        let weak = weak.clone();
        let handle = state.refresh.clone();
        let gate = Arc::clone(&multiplier_gate);
        move || multiplier_refresh(weak.clone(), handle.clone(), Arc::clone(&gate))
    });
    supervise("模型同步", {
        let weak = weak.clone();
        let handle = state.model_sync.clone();
        move || model_sync(weak.clone(), handle.clone())
    });
    supervise("下游定价同步", {
        let weak = weak.clone();
        let handle = state.downstream_refresh.clone();
        move || downstream_pricing_refresh(weak.clone(), handle.clone())
    });
    supervise("官方价格同步", {
        let weak = weak.clone();
        move || official_pricing_refresh(weak.clone())
    });
    supervise("上游余额刷新", {
        let weak = weak.clone();
        move || balance_refresh(weak.clone())
    });
    supervise("过期清理", move || cleanup(weak.clone()));
}

/// 每 60 秒把粘性绑定与性能 EWMA 批量写盘。
///
/// 内存仍是唯一真相，写盘只是备份：写失败只记一条日志，绝不影响热路径。
async fn snapshots(state: Weak<AppState>) {
    let mut ticker = tokio::time::interval(SNAPSHOT_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let Some(state) = state.upgrade() else {
            return;
        };
        flush_snapshots(&state).await;
    }
}

/// 立即把自上次落盘以来发生变更的脏快照写一次盘。关闭前也会调用一次，避免丢掉最后一分钟的数据。
pub async fn flush_snapshots(state: &AppState) {
    let _guard = state.runtime.snapshot_lock.lock().await;
    let now = crate::storage::now_unix();

    let (bindings, sticky_tokens) = state.runtime.sticky.export_dirty();
    if !bindings.is_empty() {
        match state.store.save_sticky_bindings(&bindings).await {
            Ok(()) => state.runtime.sticky.mark_flushed(&sticky_tokens),
            Err(error) => tracing::warn!(%error, "粘性绑定落盘失败"),
        }
    }
    let (perf, perf_tokens) = state.runtime.perf.export_dirty(now);
    if !perf.is_empty() {
        match state.store.save_perf_snapshots(&perf).await {
            Ok(()) => state.runtime.perf.mark_flushed(&perf_tokens),
            Err(error) => tracing::warn!(%error, "性能快照落盘失败"),
        }
    }
}

/// 自动倍率刷新与宽限期计时（§11.3）。
async fn multiplier_refresh(
    state: Weak<AppState>,
    handle: RefreshHandle,
    probe_gate: Arc<refresh::ProbeGate>,
) {
    let Some(first) = state.upgrade() else {
        return;
    };
    let scheduler = Arc::new(Mutex::new(refresh::Scheduler::new(
        first.settings.get().multiplier_refresh,
    )));
    if let Ok(mut slot) = handle.scheduler.lock() {
        *slot = Some(Arc::clone(&scheduler));
    }
    drop(first);

    let mut ticker = tokio::time::interval(REFRESH_TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut drain_immediately = false;
    loop {
        if !drain_immediately {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = handle.wake.notified() => {}
            }
        }
        drain_immediately = false;
        let Some(state) = state.upgrade() else {
            return;
        };
        let accounts = match state.store.list_accounts().await {
            Ok(accounts) => accounts,
            Err(error) => {
                tracing::warn!(%error, "读取账号列表失败，本轮跳过倍率刷新");
                continue;
            }
        };
        // 后台可能刚改过刷新间隔：每一轮都取最新值，若缩短间隔立即收紧已有排期。
        let interval = state.settings.get().multiplier_refresh;

        let now = Instant::now();
        let (due, claimed_force_gens): (Vec<_>, HashMap<String, u64>) = {
            let Ok(mut scheduler) = scheduler.lock() else {
                return;
            };
            scheduler.set_interval(interval, now);
            state.runtime.multipliers.set_refresh_interval(interval);
            scheduler.retain(&accounts);
            let due_list: Vec<_> = scheduler.due(&accounts, now).into_iter().cloned().collect();
            let gens = due_list
                .iter()
                .map(|acc| (acc.id.clone(), scheduler.force_generation(&acc.id)))
                .collect();
            (due_list, gens)
        };
        if due.is_empty() {
            continue;
        }

        let context = refresh::Context {
            store: state.store.clone(),
            cipher: state.cipher.clone(),
            upstream: state.upstream.clone(),
            registry: Arc::clone(&state.runtime.multipliers),
        };
        let borrowed: Vec<&_> = due.iter().collect();
        let stats = refresh::run_round_with_gate(
            &context,
            &borrowed,
            crate::storage::now_unix(),
            &probe_gate,
        )
        .await;
        tracing::debug!(
            attempted = stats.attempted,
            failed = stats.failed,
            "完成一轮倍率刷新"
        );

        if let Ok(mut scheduler) = scheduler.lock() {
            let done = Instant::now();
            for (account_id, ok) in &stats.outcomes {
                let permanent = !ok && stats.permanent_failures.contains(account_id);
                let claimed_gen = claimed_force_gens.get(account_id).copied().unwrap_or(0);
                scheduler.record_round_outcome(account_id, *ok, permanent, claimed_gen, now, done);
            }
            // 若还有超出单批上限的已到期账号，立刻续跑下一批，不必白等 10 秒 tick。
            drain_immediately = scheduler.has_due(&accounts, done);
        }
    }
}

/// 判定一次模型同步失败是否属于持久鉴权/配置错误（401/403/404/缺 Key）。
///
/// 瞬态故障（429/5xx/超时/连接抖动）走短退避（1–10 分钟），持久错误走长退避
/// （5 分钟–2 小时），避免单次偶发 429/503 把模型同步拖延半小时到数小时。
fn is_persistent_sync_error(error: &anyhow::Error) -> bool {
    let text = format!("{error:#}");
    text.contains("状态码 401")
        || text.contains("状态码 403")
        || text.contains("状态码 404")
        || text.contains("还没有启用的 API Key")
        || text.contains("缺少 API Key")
        || text.contains("缺少 New API")
        || text.contains("环回、内网或云元数据网段")
}

pub(crate) fn is_unsupported_pricing_error(error: &anyhow::Error) -> bool {
    format!("{error:#}").contains("未能从上游自动获取按次价格")
}

fn unsupported_pricing_backoff(streak: u32) -> Duration {
    let idx = streak.saturating_sub(1) as usize;
    UNSUPPORTED_PRICING_BACKOFF[idx.min(UNSUPPORTED_PRICING_BACKOFF.len() - 1)]
}

fn model_sync_backoff(streak: u32, persistent: bool, interval: Duration) -> Duration {
    let idx = streak.saturating_sub(1) as usize;
    if persistent {
        let step = PERSISTENT_MODEL_SYNC_BACKOFF[idx.min(PERSISTENT_MODEL_SYNC_BACKOFF.len() - 1)];
        step.max(interval.min(Duration::from_secs(300)))
    } else {
        let step = TRANSIENT_MODEL_SYNC_BACKOFF[idx.min(TRANSIENT_MODEL_SYNC_BACKOFF.len() - 1)];
        step.min(interval.min(Duration::from_secs(900)))
    }
}

/// 模型自动同步（§16.2）。
///
/// 开了 `auto_sync` 的账号按各自的同步间隔全量托管上游模型，间隔带抖动，
/// 避免所有账号在同一时刻打上游的模型列表接口。刚打开开关、改密或缩短间隔的
/// 账号会通过 `ModelSyncHandle` 立即唤醒执行，不再空等旧周期或旧退避。
async fn model_sync(state: Weak<AppState>, handle: ModelSyncHandle) {
    use futures::stream::{self, StreamExt as _};

    let mut ticker = tokio::time::interval(MODEL_SYNC_TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = handle.wake.notified() => {}
        }
        let Some(state) = state.upgrade() else {
            return;
        };
        let accounts = match state.store.list_accounts().await {
            Ok(accounts) => accounts,
            Err(error) => {
                tracing::warn!(%error, "读取账号列表失败，本轮跳过模型同步");
                continue;
            }
        };

        let accounts_with_models = match state.store.account_ids_with_models().await {
            Ok(ids) => ids,
            Err(error) => {
                tracing::warn!(%error, "读取已有模型目录的账号集合失败，本轮仅同步托管与自动倍率账号");
                std::collections::HashSet::new()
            }
        };

        let now = Instant::now();
        let now_unix = crate::storage::now_unix();
        let sync_interval = state.settings.get().model_sync;
        let sync_secs = sync_interval.as_secs() as i64;
        let should_sync = |a: &crate::domain::Account| {
            a.enabled
                && (a.auto_sync
                    || a.multiplier_mode.is_automatic()
                    || accounts_with_models.contains(&a.id))
        };
        let (due_accounts, claimed_force_gens): (Vec<_>, HashMap<String, u64>) = {
            let Ok(mut schedule) = handle.schedule.lock() else {
                return;
            };
            schedule.clamp_if_shortened(sync_interval, now);
            let mut due_list = Vec::new();
            let mut claimed_gens = HashMap::new();
            for account in accounts.iter().filter(|a| should_sync(a)) {
                // 从价格同步切到目录托管，或反向切换时，不沿用上一种任务的退避。
                let changed_mode = schedule
                    .was_auto_sync
                    .insert(account.id.clone(), account.auto_sync)
                    .is_some_and(|old| old != account.auto_sync);
                if changed_mode {
                    schedule.reset(&account.id, now);
                }

                let due = *schedule
                    .next_run
                    .entry(account.id.clone())
                    .or_insert_with(|| {
                        if !account.auto_sync {
                            // 非托管的自动来源/已有上游报价账号：启动后错峰 45 秒再做首轮价格同步，
                            // 避开启动瞬间与倍率探针争抢上游连接。
                            return now + jitter(Duration::from_secs(45));
                        }
                        // 重启后若上次同步仍在间隔内，顺延剩余时间（加抖动），避免
                        // 上百个账号在启动瞬间同时打上游模型列表。
                        if let Some(synced_at) = account.model_synced_at
                            && synced_at <= now_unix
                        {
                            let elapsed = now_unix - synced_at;
                            if elapsed < sync_secs {
                                let remaining = Duration::from_secs((sync_secs - elapsed) as u64);
                                return now + jitter(remaining);
                            }
                        }
                        now
                    });
                if due <= now {
                    claimed_gens.insert(
                        account.id.clone(),
                        schedule.force_gen.get(&account.id).copied().unwrap_or(0),
                    );
                    due_list.push(account.clone());
                }
            }
            // 已删除、已停用或无需同步的账号不再保留调度项。
            let active: std::collections::HashSet<_> = accounts
                .iter()
                .filter(|a| should_sync(a))
                .map(|a| a.id.as_str())
                .collect();
            schedule
                .next_run
                .retain(|id, _| active.contains(id.as_str()));
            schedule
                .failures
                .retain(|id, _| active.contains(id.as_str()));
            schedule
                .was_auto_sync
                .retain(|id, _| active.contains(id.as_str()));
            schedule
                .force_gen
                .retain(|id, _| active.contains(id.as_str()));
            (due_list, claimed_gens)
        };
        if due_accounts.is_empty() {
            continue;
        }

        // 按站点交错排布并通过流式并发池执行（由共享闸门保证跨站点 ≤ MAX_CONCURRENT_MODEL_SYNCS、
        // 单站点 ≤ 1，且仅在网络拉取期持锁、写库前释放），彻底消除波次级队头阻塞。
        let borrowed_due: Vec<&crate::domain::Account> = due_accounts.iter().collect();
        let interleaved: Vec<crate::domain::Account> =
            refresh::interleave_by_site(&borrowed_due, borrowed_due.len())
                .into_iter()
                .cloned()
                .collect();
        let window = interleaved.len().clamp(1, MAX_CONCURRENT_MODEL_SYNCS * 4);
        let mut results_stream = stream::iter(interleaved.into_iter().map(|account| {
            let state = Arc::clone(&state);
            async move {
                let result = if account.auto_sync {
                    crate::discovery::sync_managed(&state, &account).await
                } else {
                    // 手动选模的自动来源账号：仅当目录已有模型时后台同步上游按次单价，不增删选模。
                    match state.store.list_account_models(&account.id).await {
                        Ok(rows) if rows.is_empty() => Ok(0),
                        Ok(_) => crate::discovery::refresh_call_prices(
                            &state,
                            &account,
                            crate::config::Revision::Background,
                        )
                        .await
                        .map(|report| report.priced_models),
                        Err(err) => Err(err),
                    }
                };
                let had_any_price = if result.as_ref().is_err_and(|error| {
                    !account.auto_sync
                        && account.multiplier_mode == crate::domain::MultiplierMode::Manual
                        && is_unsupported_pricing_error(error)
                }) {
                    state
                        .store
                        .account_ids_with_upstream_prices()
                        .await
                        .is_ok_and(|ids| ids.contains(&account.id))
                } else {
                    false
                };
                (account, result, had_any_price)
            }
        }))
        .buffer_unordered(window);

        while let Some((account, result, had_any_price)) = results_stream.next().await {
            let done = Instant::now();
            let interval = state.settings.get().model_sync;
            let Ok(mut schedule) = handle.schedule.lock() else {
                return;
            };
            // 若本轮在途期间管理员再次触发了 force()（如刚更换 Key 或保存站点会话），
            // 无论是否落在同一时钟刻度内，均丢弃旧请求结果并立刻唤醒循环复跑新凭据。
            let current_gen = schedule.force_gen.get(&account.id).copied().unwrap_or(0);
            let claimed_gen = claimed_force_gens.get(&account.id).copied().unwrap_or(0);
            if current_gen != claimed_gen
                || schedule
                    .next_run
                    .get(&account.id)
                    .is_some_and(|existing| *existing > now)
            {
                handle.wake.notify_one();
                continue;
            }
            let wait = match result {
                Ok(count) => {
                    let recovered = schedule.failures.remove(&account.id).is_some();
                    if recovered {
                        tracing::info!(
                            account = %account.name,
                            account_id = %account.id,
                            managed = count,
                            "模型自动同步已恢复"
                        );
                    } else {
                        tracing::debug!(
                            account = %account.name,
                            account_id = %account.id,
                            managed = count,
                            "完成一轮模型同步"
                        );
                    }
                    jitter(interval)
                }
                Err(error) => {
                    let streak = schedule
                        .failures
                        .get(&account.id)
                        .filter(|last| last.managed == account.auto_sync)
                        .map_or(1, |last| last.consecutive_failures.saturating_add(1));
                    let unsupported_manual = !account.auto_sync
                        && account.multiplier_mode == crate::domain::MultiplierMode::Manual
                        && is_unsupported_pricing_error(&error);
                    let wait = if unsupported_manual {
                        let backoff = jitter(unsupported_pricing_backoff(streak));
                        if streak == 1 && had_any_price {
                            tracing::warn!(
                                account = %account.name,
                                account_id = %account.id,
                                next_retry_secs = backoff.as_secs(),
                                error = %format!("{error:#}"),
                                "上游价格自动同步失败（暂未探测到自动定价接口）"
                            );
                        } else {
                            tracing::debug!(
                                account = %account.name,
                                account_id = %account.id,
                                streak,
                                next_retry_secs = backoff.as_secs(),
                                error = %format!("{error:#}"),
                                "手动倍率账号未提供自动定价接口，按长周期退避"
                            );
                        }
                        backoff
                    } else {
                        let persistent = is_persistent_sync_error(&error);
                        let backoff = jitter(model_sync_backoff(streak, persistent, interval));
                        if streak == 1 {
                            tracing::warn!(
                                account = %account.name,
                                account_id = %account.id,
                                persistent,
                                next_retry_secs = backoff.as_secs(),
                                error = %format!("{error:#}"),
                                "模型自动同步失败"
                            );
                        } else {
                            tracing::debug!(
                                account = %account.name,
                                account_id = %account.id,
                                streak,
                                persistent,
                                next_retry_secs = backoff.as_secs(),
                                error = %format!("{error:#}"),
                                "模型自动同步持续失败，继续退避"
                            );
                        }
                        backoff
                    };
                    schedule.failures.insert(
                        account.id.clone(),
                        ModelSyncFailure::new(&error, account.auto_sync, streak, wait),
                    );
                    wait
                }
            };
            schedule.next_run.insert(account.id.clone(), done + wait);
        }
    }
}

/// 同步间隔加 ±10% 的抖动（§16.2）。
fn jitter(base: Duration) -> Duration {
    let secs = base.as_secs_f64();
    // 0..256 → 0.9..1.1：抖动只需要数量级正确的随机性，不值得为此引入
    // 浮点随机库；操作系统熵源已在进程内其它路径使用。
    let mut byte = [0u8; 1];
    let _ = getrandom::fill(&mut byte);
    let factor = 0.9 + f64::from(byte[0]) / 255.0 * 0.2;
    Duration::from_secs_f64((secs * factor).max(1.0))
}

/// 单轮清理达到批次上限仍有积压时的短间隔续跑等待，确保高写入吞吐下不会越积越多，
/// 同时保留批间与轮间写锁窗口，不饿死热路径落盘。
const CLEANUP_CATCHUP_INTERVAL: Duration = Duration::from_secs(5);

/// 过期清理：请求记录保留期、粘性绑定与性能快照（§24.2、§22）。
/// 周期性同步下游 Sub2API 分组倍率与模型价格快照。
async fn downstream_pricing_refresh(
    state: Weak<AppState>,
    handle: crate::downstream::RefreshHandle,
) {
    let mut next_run = Instant::now();
    loop {
        let wait = next_run.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = handle.notified() => {}
            }
        }
        let Some(state) = state.upgrade() else {
            return;
        };
        let _forced = handle.take_force();
        let start_gen = state.runtime.downstream.generation();
        let (cfg, _) = match crate::downstream::load_config(&state.store, &state.cipher).await {
            Ok(pair) => pair,
            Err(error) => {
                tracing::warn!(%error, "读取下游定价配置失败");
                next_run = Instant::now() + Duration::from_secs(60);
                continue;
            }
        };
        if !cfg.enabled {
            let _ = state
                .runtime
                .downstream
                .replace_disabled_if_gen(start_gen, &cfg);
            next_run = Instant::now() + Duration::from_secs(cfg.refresh_secs.clamp(30, 3600));
            continue;
        }
        match crate::downstream::refresh_once(
            &state.store,
            &state.cipher,
            &state.upstream,
            &state.runtime.downstream,
        )
        .await
        {
            Ok(groups) => {
                let synced =
                    crate::downstream::sync_group_multipliers_from_downstream(&state).await;
                tracing::debug!(groups, synced, "下游 Sub2API 定价快照刷新完成");
            }
            Err(error) => {
                // 即使本次网络拉取失败，只要内存中保留的快照尚未过期，也应重算当前峰谷时段倍率。
                let synced =
                    crate::downstream::sync_group_multipliers_from_downstream(&state).await;
                tracing::warn!(%error, synced, "刷新下游 Sub2API 定价快照失败，继续保留上一份快照");
            }
        }
        let mut next_secs = cfg.refresh_secs.clamp(30, 3600);
        if state.runtime.downstream.view().snapshot().has_peak_groups() {
            next_secs = next_secs.min(60);
        }
        next_run = Instant::now() + Duration::from_secs(next_secs);
    }
}

async fn cleanup(state: Weak<AppState>) {
    loop {
        let Some(state) = state.upgrade() else {
            return;
        };
        let has_backlog = cleanup_once(&state, crate::storage::now_unix()).await;
        drop(state);
        let wait = if has_backlog {
            CLEANUP_CATCHUP_INTERVAL
        } else {
            CLEANUP_INTERVAL
        };
        tokio::time::sleep(wait).await;
    }
}

/// 一轮清理。每类过期数据都**分批**删到删完：单轮最多删 `MAX_PRUNE_BATCHES_PER_CYCLE` 批，
/// 批间让出写锁；若达到上限且仍有积压则返回 `true`，由调度循环按短间隔续跑直至清空。
pub(crate) async fn cleanup_once(state: &AppState, now: i64) -> bool {
    // 保留期为 0 表示"不保留历史明细"：记录器已经不再落库，但调成 0 之前
    // 攒下的历史也必须清掉，而不是永远留在库里（§24.2）。
    let retention_days = state.settings.get().retention_days;
    let history_cutoff = now - i64::from(retention_days) * 86_400;

    let store = &state.store;
    let mut has_backlog = false;
    has_backlog |= prune_all("过期请求记录", || {
        store.prune_request_records(history_cutoff, PRUNE_BATCH)
    })
    .await;

    state.sessions.purge_expired();
    state
        .runtime
        .evidence
        .prune_expired(std::time::Instant::now());

    let config = state.config.current();
    let (_, targets) = config.live_ids();
    state.runtime.sticky.prune(&targets, now);
    drop(config);

    let sticky_cutoff = now - crate::routing::sticky::TTL.as_secs() as i64;
    if let Err(error) = store.prune_sticky_bindings(sticky_cutoff).await {
        tracing::warn!(%error, "清理粘性绑定失败");
    }
    if let Err(error) = store.prune_perf_snapshots(now - SNAPSHOT_HORIZON).await {
        tracing::warn!(%error, "清理性能快照失败");
    }
    // 审计日志保留 90 天，防止 admin_audit_log 无限增长。
    let audit_cutoff = now - 90 * 86_400;
    has_backlog |= prune_all("过期审计日志", || {
        store.prune_audit_log(audit_cutoff, PRUNE_BATCH)
    })
    .await;
    has_backlog |= prune_all("过期 Responses 状态", || {
        store.prune_response_states(now, PRUNE_BATCH)
    })
    .await;
    // 生图任务的定位记录按自己的到期时间清理（§14.9）：它不是保留期
    // 概念，而是"这个任务 ID 还能不能问"。
    has_backlog |= prune_all("过期异步生图任务定位", || {
        store.prune_image_tasks(now, PRUNE_BATCH)
    })
    .await;
    has_backlog |= prune_all("过期上游资源定位", || {
        store.prune_expired_upstream_resources(now, PRUNE_BATCH)
    })
    .await;
    // 托管后台任务与响应状态共用保留期（计划 §29.1）。
    has_backlog |= prune_all("过期托管后台任务", || {
        store.prune_background_tasks(now, PRUNE_BATCH)
    })
    .await;

    match store.incremental_vacuum(VACUUM_PAGES).await {
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "增量回收空闲页失败"),
    }
    if let Err(error) = store.wal_checkpoint_passive().await {
        tracing::warn!(%error, "定期 WAL checkpoint 失败");
    }
    if let Err(error) = store.optimize().await {
        tracing::warn!(%error, "定期 PRAGMA optimize 失败");
    }
    has_backlog
}

/// 每轮清理每类表最多执行的批次数（40 × 5,000 = 20 万行），单轮到上限后先完成
/// 本轮维护并由外层循环短间隔续跑，避免长时间连续占用写锁。
const MAX_PRUNE_BATCHES_PER_CYCLE: usize = 40;

/// 反复执行一批删除，直到某一批不满或达到单轮上限。批与批之间短暂休眠 50ms，
/// 给请求落盘与配置写入留出充足的写锁窗口；返回 `true` 表示达到单轮上限仍有积压。
async fn prune_all<F, Fut>(what: &str, mut batch: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<u64>>,
{
    let mut total = 0u64;
    let mut hit_cap = false;
    for batch_idx in 0..MAX_PRUNE_BATCHES_PER_CYCLE {
        match batch().await {
            Ok(removed) => {
                total += removed;
                if removed < PRUNE_BATCH as u64 {
                    break;
                }
                if batch_idx + 1 == MAX_PRUNE_BATCHES_PER_CYCLE {
                    hit_cap = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => {
                tracing::warn!(%error, "清理{what}失败");
                break;
            }
        }
    }
    if total > 0 {
        tracing::info!(removed = total, has_backlog = hit_cap, "已清理{what}");
    }
    hit_cap
}

/// 定期刷新已启用上游账号余额（每 10 分钟，并发上限 6，非阻塞）。
async fn balance_refresh(state: Weak<AppState>) {
    tokio::time::sleep(Duration::from_secs(5)).await;
    loop {
        let Some(state) = state.upgrade() else {
            return;
        };
        let cny_per_usd = crate::balance::current_cny_per_usd(&state).await;
        match crate::balance::refresh_all_enabled(
            &state,
            crate::balance::DEFAULT_BALANCE_THRESHOLD_USD,
            cny_per_usd,
            false,
            None,
        )
        .await
        {
            Ok(result) => {
                tracing::debug!(accounts = result.balances.len(), "完成一轮上游账号余额刷新");
            }
            Err(error) => {
                tracing::warn!(%error, "本轮上游账号余额刷新失败");
            }
        }
        drop(state);
        tokio::time::sleep(crate::balance::BALANCE_REFRESH_INTERVAL).await;
    }
}

/// 定期同步 `models.dev` 官方基准价目录（失败保留旧快照与内置兜底）。
async fn official_pricing_refresh(state: Weak<AppState>) {
    let raw_url = std::env::var("AKHUB_OFFICIAL_PRICING_URL").unwrap_or_default();
    let trimmed = raw_url.trim();
    if matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "off" | "disabled" | "none"
    ) {
        return;
    }
    let url = if trimmed.is_empty() {
        crate::official_pricing::DEFAULT_MODELS_DEV_URL.to_string()
    } else {
        trimmed.to_string()
    };

    tokio::time::sleep(Duration::from_secs(2)).await;
    loop {
        let Some(state) = state.upgrade() else {
            return;
        };
        let wait = match state
            .runtime
            .official_pricing
            .fetch_and_update(&state.upstream, &url)
            .await
        {
            Ok(count) => {
                tracing::info!(models = count, "已同步官方基准价目录");
                Duration::from_secs(6 * 3600)
            }
            Err(error) => {
                tracing::warn!(%error, "同步官方基准价目录失败，保留现有缓存与内置兜底");
                Duration::from_secs(15 * 60)
            }
        };
        drop(state);
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::Settings;

    async fn state() -> SharedState {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::bootstrap(dir.path(), Settings::default())
            .await
            .unwrap();
        // 目录在返回后被删除，但 SQLite 已经打开了文件句柄，够测试用完。
        std::mem::forget(dir);
        state
    }

    #[tokio::test]
    async fn snapshots_flush_without_a_running_ticker() {
        let state = state().await;
        state.runtime.perf.observe(
            "tgt",
            crate::routing::score::Dimension {
                protocol: crate::domain::Protocol::OpenAiChat,
                streaming: false,
            },
            &crate::routing::score::Sample {
                // 后台自身的探针不进入目标质量判断（§9.3）。
                kind: crate::routing::score::SampleKind::Excluded,
                success: true,
                first_token: None,
                total: Duration::from_millis(1200),
                output_tokens: Some(100),
                cache_hit: None,
                sticky_kept: false,
            },
            crate::storage::now_unix(),
        );

        flush_snapshots(&state).await;
        // 目标不在 dispatch_targets 里，读取时会被外键式过滤掉——写入本身
        // 仍必须成功，否则热路径会被一条无关的清理规则拖累。
        assert!(state.store.load_perf_snapshots(0).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn background_tasks_exit_once_the_state_is_dropped() {
        let state = state().await;
        let weak = Arc::downgrade(&state);
        spawn(&state);
        drop(state);
        // 任务只持有弱引用，因此 AppState 立刻可以被释放。
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn cleanup_removes_expired_response_states_but_keeps_live_ones() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::bootstrap(dir.path(), Settings::default())
            .await
            .unwrap();
        let now = crate::storage::now_unix();
        for (id, expires_at) in [("expired", now - 1), ("live", now + 3600)] {
            state
                .store
                .upsert_response_state(&crate::storage::store::ResponseStateRow {
                    gateway_id: id.into(),
                    group_id: "g".into(),
                    logical_model: "m".into(),
                    account_id: None,
                    target_id: None,
                    key_id: None,
                    endpoint: None,
                    upstream_id: None,
                    sealed_body: None,
                    protocol: None,
                    created_at: now - 60,
                    expires_at,
                })
                .await
                .unwrap();
        }
        let task = tokio::spawn(cleanup(Arc::downgrade(&state)));
        let removed = tokio::time::timeout(Duration::from_secs(2), async {
            while state
                .store
                .response_state("expired", "g")
                .await
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        task.abort();
        let _ = task.await;
        assert!(removed.is_ok(), "后台清理必须移除过期状态");
        assert!(
            state
                .store
                .response_state("live", "g")
                .await
                .unwrap()
                .is_some()
        );
    }

    /// 保留期设成 0 之后，之前攒下的请求明细也要清掉（§24.2）。
    #[tokio::test]
    async fn zero_retention_still_purges_existing_history() {
        let state = state().await;
        let mut settings = (*state.settings.get()).clone();
        settings.retention_days = 0;
        state.settings.replace(settings);
        let now = crate::storage::now_unix();
        let mut old = crate::app::recorder::tests::record("old");
        old.started_at = now - 3600;
        state.store.insert_request_records(&[old]).await.unwrap();
        cleanup_once(&state, now).await;
        assert!(
            state
                .store
                .list_request_records(10, 0)
                .await
                .unwrap()
                .is_empty(),
            "保留期 0 时历史明细必须被清掉"
        );
    }

    #[tokio::test]
    async fn the_refresh_handle_is_safe_before_the_task_starts() {
        // 后台任务还没来得及注册 scheduler 时按下刷新按钮不能 panic。
        RefreshHandle::default().force("acc");
    }

    #[test]
    fn model_sync_backoff_distinguishes_transient_and_persistent_errors() {
        let interval = Duration::from_secs(1800);
        let transient = anyhow::anyhow!("上游模型列表请求失败: 上游返回状态码 429");
        let persistent = anyhow::anyhow!("上游模型列表请求失败: 上游返回状态码 403");
        assert!(!is_persistent_sync_error(&transient));
        assert!(is_persistent_sync_error(&persistent));

        // 瞬态 429 首次只退避 60s，绝不等满 1800s；持久 403 从 300s 起步，上限 2 小时。
        assert_eq!(
            model_sync_backoff(1, false, interval),
            Duration::from_secs(60)
        );
        assert_eq!(
            model_sync_backoff(2, false, interval),
            Duration::from_secs(120)
        );
        assert_eq!(
            model_sync_backoff(5, false, interval),
            Duration::from_secs(600)
        );
        assert_eq!(
            model_sync_backoff(1, true, interval),
            Duration::from_secs(300)
        );
        assert_eq!(
            model_sync_backoff(9, true, interval),
            Duration::from_secs(7200)
        );
    }

    #[test]
    fn catalog_failures_only_expose_typed_diagnostics() {
        use crate::upstream::UpstreamError;
        for (error, expected_code, status) in [
            (
                anyhow::Error::new(UpstreamError::BadStatus(403)).context("private"),
                "upstream_http",
                Some(403),
            ),
            (
                anyhow::Error::new(UpstreamError::Transport("private".into())),
                "transport",
                None,
            ),
            (
                anyhow::Error::new(UpstreamError::NotJson("private".into())),
                "invalid_response",
                None,
            ),
            (
                anyhow::anyhow!("private 403 GROUP_DELETED"),
                "sync_failed",
                None,
            ),
            (
                anyhow::Error::new(crate::discovery::CatalogError::NoKey),
                "no_key",
                None,
            ),
        ] {
            let failure = ModelSyncFailure::new(&error, true, 3, Duration::from_millis(1500));
            assert_eq!(failure.code, expected_code);
            assert_eq!(failure.upstream_status, status);
            assert_eq!(failure.retry_at - failure.failed_at, 2);
            assert_eq!(failure.consecutive_failures, 3);
            let public = serde_json::to_string(&failure).unwrap();
            assert!(!public.contains("private") && !public.contains("GROUP_DELETED"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn model_sync_handle_clears_backoff_and_clamps_shortened_interval() {
        let handle = ModelSyncHandle::default();
        let now = Instant::now();
        {
            let mut sched = handle.schedule.lock().unwrap();
            sched.last_interval = Some(Duration::from_secs(1800));
            sched
                .next_run
                .insert("healthy".into(), now + Duration::from_secs(1800));
            sched
                .next_run
                .insert("broken".into(), now + Duration::from_secs(7200));
            sched.failures.insert(
                "broken".into(),
                ModelSyncFailure::new(
                    &anyhow::anyhow!("failure"),
                    true,
                    5,
                    Duration::from_secs(7200),
                ),
            );
        }

        // 缩短同步间隔到 60s：健康账号立即收紧排期，退避账号不受误影响。
        handle.notify_settings_changed(Duration::from_secs(60));
        {
            let sched = handle.schedule.lock().unwrap();
            assert!(
                sched.next_run["healthy"] <= now + Duration::from_secs(70),
                "健康账号排期应被立刻收紧"
            );
            assert!(
                sched.next_run["broken"] > now + Duration::from_secs(3600),
                "失败退避中的账号不应被缩短间隔误重置"
            );
        }

        // force 必须立即清掉失败退避、推进代际号并把排期拉回当前时刻（同一时钟刻度内也成立）。
        let gen_before = handle
            .schedule
            .lock()
            .unwrap()
            .force_gen
            .get("broken")
            .copied()
            .unwrap_or(0);
        handle.force("broken");
        {
            let sched = handle.schedule.lock().unwrap();
            assert!(!sched.failures.contains_key("broken"));
            assert!(sched.next_run["broken"] <= Instant::now());
            assert_eq!(
                sched.force_gen.get("broken").copied().unwrap_or(0),
                gen_before + 1
            );
        }
    }
}
