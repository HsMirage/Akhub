//! 真实调用触发的按需价格同步协调器（单飞合并 + 短冷却防抖 + 取消安全）。
//!
//! 当已启用的逻辑模型在真实推理请求进入路由时命中上游或下游缺价（`BlockKind::MissingPrice`），
//! 本模块负责立刻、有界地并发触发对应的下游 Sub2API 广场刷新与上游账号定价同步，避免：
//! 1. **并发风暴**：同一时刻的多个请求共享同一个在途同步任务（单飞合并），绝不重复打爆上游或下游；
//! 2. **负面循环抖动**：对确实无价或探针失败的对象施加短冷却，防止高频请求反复探测；
//! 3. **请求取消破坏持久化**：同步任务在独立 `tokio::spawn` 中运行并通过 RAII 守卫释放槽位，
//!    客户端断连或等待超时不会中途打断正在进行的凭据续期或 SQLite 写盘。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::app::SharedState;
use crate::config::Revision;
use crate::routing::MissingPriceSyncNeeds;

/// 下游 Sub2API 广场按需同步默认冷却时间（单次拉取覆盖全站所有分组与模型）。
pub const DEFAULT_DOWNSTREAM_COOLDOWN: Duration = Duration::from_secs(15);
/// 上游单个账号按需价格同步默认冷却时间（单次拉取覆盖该账号全部模型报价）。
pub const DEFAULT_UPSTREAM_COOLDOWN: Duration = Duration::from_secs(30);
/// 其他目标已能接单时，连续补价无变化的账号最多每 5 分钟探测一次。
const BACKGROUND_COOLDOWN_CAP: Duration = Duration::from_secs(300);
/// 单次推理请求在热路径上同步等待按需补价的上限时长。
pub const DEFAULT_WAIT_CAP: Duration = Duration::from_secs(10);
/// 单次请求最多并发触发按需补价的上游候选账号数量（已按正常号优先 + 优先级升序排列）。
pub const MAX_UPSTREAM_ACCOUNTS_PER_CALL: usize = 4;
/// 按需上游补价专用并发闸门的全局并发上限（与后台定时 `model_sync_gate` 隔离，防止饿死维护任务）。
const MAX_CONCURRENT_ON_DEMAND_UPSTREAM: usize = 2;
/// 进程内同时在途的按需上游补价任务总数上限。
const MAX_IN_FLIGHT_UPSTREAM_SYNCS: usize = 16;
/// 独立按需同步任务的硬超时，防止下游响应体卡死或闸门争用导致 `in_flight` 槽位永不释放。
const SYNC_TASK_HARD_TIMEOUT: Duration = Duration::from_secs(45);
/// 上游冷却表清理阈值，避免长期增删账号后残留历史键。
const MAX_UPSTREAM_SLOTS: usize = 256;

#[derive(Default)]
struct SyncSlot {
    in_flight: Option<watch::Receiver<bool>>,
    last_finished: Option<Instant>,
    clear_gen: u64,
    unchanged_streak: u32,
}

impl SyncSlot {
    fn background_cooldown(&self, base: Duration) -> Duration {
        // 第一次仍用短冷却。后续按 30、60、120、240、300 秒退避。
        let exponent = self.unchanged_streak.saturating_sub(1).min(31);
        base.saturating_mul(1 << exponent)
            .min(BACKGROUND_COOLDOWN_CAP.max(base))
    }

    fn clear_cooldown(&mut self) {
        self.last_finished = None;
        self.unchanged_streak = 0;
    }
}

#[derive(Default)]
struct UpstreamSlots {
    slots: HashMap<String, SyncSlot>,
    global_clear_gen: u64,
}

/// 一次按需价格同步的等待结果。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OnDemandSyncOutcome {
    /// 是否启动或并入了下游同步且已在等待预算内完成。
    pub downstream_completed: bool,
    /// 启动或并入且已在等待预算内完成的上游账号同步个数。
    pub upstream_completed: usize,
    /// 实际启动或并入了同步任务的上游账号 ID（不含因冷却或总量上限跳过的账号）。
    pub attempted_upstream_ids: Vec<String>,
}

impl OnDemandSyncOutcome {
    /// 是否至少有一项按需同步完成了（值得重载快照并重算路由）。
    pub fn any_progressed(&self) -> bool {
        self.downstream_completed || self.upstream_completed > 0
    }
}

/// 进程级按需价格同步协调器。
pub struct Coordinator {
    downstream: Arc<Mutex<SyncSlot>>,
    upstream: Arc<Mutex<UpstreamSlots>>,
    downstream_cooldown: Mutex<Duration>,
    upstream_cooldown: Mutex<Duration>,
    /// 按需上游补价专用并发闸门（全局 ≤ 2、单站点 ≤ 1），不与后台定时 `model_sync` 争抢。
    on_demand_gate: Arc<crate::multiplier::refresh::ProbeGate>,
}

impl Default for Coordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl Coordinator {
    pub fn new() -> Self {
        Self::build(Arc::new(crate::multiplier::refresh::ProbeGate::new(
            MAX_CONCURRENT_ON_DEMAND_UPSTREAM,
        )))
    }

    /// 与后台定时 `model_sync_gate` 共享单站点互斥表、隔离全局并发配额（防维护饿死且保同站点 ≤ 1）。
    pub(crate) fn new_with_site_gate(site_gate: &crate::multiplier::refresh::ProbeGate) -> Self {
        Self::build(Arc::new(
            site_gate.with_shared_sites(MAX_CONCURRENT_ON_DEMAND_UPSTREAM),
        ))
    }

    fn build(on_demand_gate: Arc<crate::multiplier::refresh::ProbeGate>) -> Self {
        Self {
            downstream: Arc::new(Mutex::new(SyncSlot::default())),
            upstream: Arc::new(Mutex::new(UpstreamSlots::default())),
            downstream_cooldown: Mutex::new(DEFAULT_DOWNSTREAM_COOLDOWN),
            upstream_cooldown: Mutex::new(DEFAULT_UPSTREAM_COOLDOWN),
            on_demand_gate,
        }
    }

    /// 调整冷却时长（供测试缩短等待窗口）。
    pub fn set_cooldowns(&self, downstream: Duration, upstream: Duration) {
        *crate::sync::lock(&self.downstream_cooldown) = downstream;
        *crate::sync::lock(&self.upstream_cooldown) = upstream;
    }

    /// 清空下游冷却（管理台保存下游配置或手动刷新后调用；保留在途槽位并推进代次，防止旧任务退出时重新挂回冷却）。
    pub fn clear_downstream_cooldown(&self) {
        let mut slot = crate::sync::lock(&self.downstream);
        slot.clear_gen = slot.clear_gen.wrapping_add(1);
        slot.clear_cooldown();
    }

    /// 清空指定账号的上游冷却（管理台手动同步/编辑账号后调用；保留在途槽位并推进代次）。
    pub fn clear_upstream_cooldown(&self, account_id: &str) {
        let mut state = crate::sync::lock(&self.upstream);
        if let Some(slot) = state.slots.get_mut(account_id) {
            slot.clear_gen = slot.clear_gen.wrapping_add(1);
            slot.clear_cooldown();
        }
    }

    /// 清空全部上游账号冷却（管理台更新站点会话或全局凭据后调用；保留在途槽位并推进全局代次）。
    pub fn clear_all_upstream_cooldowns(&self) {
        let mut state = crate::sync::lock(&self.upstream);
        state.global_clear_gen = state.global_clear_gen.wrapping_add(1);
        for slot in state.slots.values_mut() {
            slot.clear_cooldown();
        }
    }

    /// 同步等待缺失的下游/上游价格刷新（带单飞合并、短冷却、关闭感知与有界超时）。
    pub async fn sync_missing(
        &self,
        state: &SharedState,
        needs: &MissingPriceSyncNeeds,
        wait_budget: Duration,
    ) -> OnDemandSyncOutcome {
        if state.runtime.is_shutting_down() {
            return OnDemandSyncOutcome::default();
        }
        let mut downstream_rx = needs
            .need_downstream
            .then(|| self.ensure_downstream(state))
            .flatten();
        // 先跳过处于冷却/无法入队的账号，再限制每次最多并发启动或等待 MAX_UPSTREAM_ACCOUNTS_PER_CALL 个。
        let mut upstream_entries: Vec<(String, watch::Receiver<bool>)> = needs
            .upstream_account_ids
            .iter()
            .filter_map(|account_id| {
                self.ensure_upstream(state, account_id, false)
                    .map(|rx| (account_id.clone(), rx))
            })
            .take(MAX_UPSTREAM_ACCOUNTS_PER_CALL)
            .collect();

        if downstream_rx.is_none() && upstream_entries.is_empty() {
            return OnDemandSyncOutcome::default();
        }

        let cap = wait_budget.min(DEFAULT_WAIT_CAP);
        if !cap.is_zero() {
            let mut shutdown = state.runtime.subscribe_shutdown();
            let wait_all = async {
                let down_fut = async {
                    if let Some(rx) = downstream_rx.as_mut() {
                        let _ = rx.wait_for(|&done| done).await;
                    }
                };
                let up_fut = async {
                    let futs = upstream_entries.iter_mut().map(|(_, rx)| async move {
                        let _ = rx.wait_for(|&done| done).await;
                    });
                    futures::future::join_all(futs).await;
                };
                tokio::join!(down_fut, up_fut);
            };
            tokio::select! {
                _ = tokio::time::timeout(cap, wait_all) => {}
                _ = shutdown.changed() => {}
            }
        }

        let downstream_completed = downstream_rx.as_ref().is_some_and(|rx| *rx.borrow());
        let upstream_completed = upstream_entries
            .iter()
            .filter(|(_, rx)| *rx.borrow())
            .count();
        let attempted_upstream_ids = upstream_entries.into_iter().map(|(id, _)| id).collect();
        OnDemandSyncOutcome {
            downstream_completed,
            upstream_completed,
            attempted_upstream_ids,
        }
    }

    /// 已有可用目标，非阻塞地为其他目标补价。
    pub fn trigger_background(&self, state: &SharedState, needs: &MissingPriceSyncNeeds) {
        if state.runtime.is_shutting_down() {
            return;
        }
        if needs.need_downstream {
            let _ = self.ensure_downstream(state);
        }
        let _started = needs
            .upstream_account_ids
            .iter()
            .filter_map(|account_id| self.ensure_upstream(state, account_id, true))
            .take(MAX_UPSTREAM_ACCOUNTS_PER_CALL)
            .count();
    }

    fn ensure_downstream(&self, state: &SharedState) -> Option<watch::Receiver<bool>> {
        let cooldown = *crate::sync::lock(&self.downstream_cooldown);
        let (done_tx, rx, started_gen) = {
            let mut slot = crate::sync::lock(&self.downstream);
            if let Some(rx) = &slot.in_flight {
                return Some(rx.clone());
            }
            if slot.last_finished.is_some_and(|at| at.elapsed() < cooldown) {
                return None;
            }
            let (tx, rx) = watch::channel(false);
            slot.in_flight = Some(rx.clone());
            (tx, rx, slot.clear_gen)
        };

        let slot = Arc::clone(&self.downstream);
        let state = Arc::clone(state);
        tokio::spawn(async move {
            let _guard = DownstreamSlotGuard {
                slot,
                done_tx,
                started_gen,
            };
            let task = async {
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
                        tracing::info!(
                            groups,
                            synced,
                            "真实调用触发按需刷新下游 Sub2API 定价快照完成"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(%error, "真实调用触发按需刷新下游 Sub2API 定价快照失败");
                    }
                }
            };
            if tokio::time::timeout(SYNC_TASK_HARD_TIMEOUT, task)
                .await
                .is_err()
            {
                tracing::warn!(
                    timeout_secs = SYNC_TASK_HARD_TIMEOUT.as_secs(),
                    "按需刷新下游 Sub2API 定价快照超时，已释放槽位"
                );
            }
        });
        Some(rx)
    }

    fn ensure_upstream(
        &self,
        state: &SharedState,
        account_id: &str,
        background: bool,
    ) -> Option<watch::Receiver<bool>> {
        let cooldown = *crate::sync::lock(&self.upstream_cooldown);
        // 至少保留两个最长冷却周期，让刚恢复探测资格的账号还能累积退避。
        let history_ttl = BACKGROUND_COOLDOWN_CAP.max(cooldown).saturating_mul(2);
        let (done_tx, rx, started_gen, started_global_gen) = {
            let mut up = crate::sync::lock(&self.upstream);
            // 仅新增账号时批量清理，避免在大账号池的每个热请求上扫描整张表。
            if up.slots.len() >= MAX_UPSTREAM_SLOTS && !up.slots.contains_key(account_id) {
                up.slots.retain(|_, slot| {
                    slot.in_flight.is_some()
                        || slot
                            .last_finished
                            .is_some_and(|at| at.elapsed() < history_ttl)
                });
            }
            if let Some(existing) = up.slots.get_mut(account_id) {
                if let Some(rx) = &existing.in_flight {
                    return Some(rx.clone());
                }
                // 小账号池也遵循相同的历史有效期。
                if existing
                    .last_finished
                    .is_some_and(|at| at.elapsed() >= history_ttl)
                {
                    existing.clear_cooldown();
                }
                // 只剩缺价目标时仍按原来的短冷却尝试，不能被后台退避挡住。
                let wait = if background {
                    existing.background_cooldown(cooldown)
                } else {
                    cooldown
                };
                if existing.last_finished.is_some_and(|at| at.elapsed() < wait) {
                    return None;
                }
            }
            let in_flight_count = up.slots.values().filter(|s| s.in_flight.is_some()).count();
            if in_flight_count >= MAX_IN_FLIGHT_UPSTREAM_SYNCS {
                return None;
            }
            let global_gen = up.global_clear_gen;
            let slot = up.slots.entry(account_id.to_string()).or_default();
            let (tx, rx) = watch::channel(false);
            slot.in_flight = Some(rx.clone());
            (tx, rx, slot.clear_gen, global_gen)
        };

        let upstream = Arc::clone(&self.upstream);
        let gate = Arc::clone(&self.on_demand_gate);
        let account_id = account_id.to_string();
        let state = Arc::clone(state);
        tokio::spawn(async move {
            let mut guard = UpstreamSlotGuard {
                upstream,
                account_id: account_id.clone(),
                done_tx,
                started_gen,
                started_global_gen,
                updated: false,
            };
            let account = match state.store.account(&account_id).await {
                Ok(Some(account)) if account.enabled => account,
                Ok(_) => return,
                Err(error) => {
                    tracing::warn!(account_id = %account_id, %error, "按需补价读取账号失败");
                    return;
                }
            };
            // 仅对闸门排队等待加超时：拿到许可后不强杀正在进行的 Sub2API refresh_token 轮换，
            // 各底层 HTTP 请求均自带 reqwest timeout，保证轮换结果与 PendingRotation 完整落库后再释放槽位。
            let permit = match tokio::time::timeout(
                SYNC_TASK_HARD_TIMEOUT,
                crate::discovery::catalog_permit(&state, &account, &gate),
            )
            .await
            {
                Ok(Ok(permit)) => permit,
                Ok(Err(error)) => {
                    tracing::warn!(account_id = %account_id, %error, "按需补价解析站点失败");
                    return;
                }
                Err(_) => {
                    tracing::warn!(
                        account_id = %account.id,
                        timeout_secs = SYNC_TASK_HARD_TIMEOUT.as_secs(),
                        "按需同步上游账号等待站点闸门超时，已释放槽位"
                    );
                    return;
                }
            };
            // 拿到站点许可后复查账号状态与站点地址，避免等待期间被禁用或换址后仍探测旧地址。
            let account = match state.store.account(&account_id).await {
                Ok(Some(fresh))
                    if fresh.enabled
                        && fresh.base_url == account.base_url
                        && fresh.same_pricing_source(&account) =>
                {
                    fresh
                }
                Ok(_) => return,
                Err(error) => {
                    tracing::warn!(account_id = %account_id, %error, "按需补价复查账号失败");
                    return;
                }
            };
            match crate::discovery::refresh_call_prices_with_permit(
                &state,
                &account,
                Revision::Background,
                permit,
            )
            .await
            {
                Ok(report) => {
                    // priced_models 不含按 Token 计价的模型，必须用实际写入数判断进展。
                    guard.updated = report.updated_models > 0;
                    tracing::info!(
                        account = %account.name,
                        account_id = %account.id,
                        source = report.source,
                        updated = report.updated_models,
                        priced_call_or_video = report.priced_models,
                        "真实调用触发按需同步上游账号价格完成"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        account = %account.name,
                        account_id = %account.id,
                        %error,
                        "真实调用触发按需同步上游账号价格失败"
                    );
                }
            }
        });
        Some(rx)
    }
}

struct DownstreamSlotGuard {
    slot: Arc<Mutex<SyncSlot>>,
    done_tx: watch::Sender<bool>,
    started_gen: u64,
}

impl Drop for DownstreamSlotGuard {
    fn drop(&mut self) {
        {
            let mut slot = crate::sync::lock(&self.slot);
            slot.in_flight = None;
            if slot.clear_gen == self.started_gen {
                slot.last_finished = Some(Instant::now());
            }
        }
        let _ = self.done_tx.send(true);
    }
}

struct UpstreamSlotGuard {
    upstream: Arc<Mutex<UpstreamSlots>>,
    account_id: String,
    done_tx: watch::Sender<bool>,
    started_gen: u64,
    started_global_gen: u64,
    updated: bool,
}

impl Drop for UpstreamSlotGuard {
    fn drop(&mut self) {
        {
            let mut up = crate::sync::lock(&self.upstream);
            let global_match = up.global_clear_gen == self.started_global_gen;
            let slot = up.slots.entry(self.account_id.clone()).or_default();
            slot.in_flight = None;
            if global_match && slot.clear_gen == self.started_gen {
                slot.last_finished = Some(Instant::now());
                slot.unchanged_streak = if self.updated {
                    0
                } else {
                    slot.unchanged_streak.saturating_add(1)
                };
            }
        }
        let _ = self.done_tx.send(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clearing_cooldown_while_in_flight_prevents_old_guard_from_restoring_cooldown() {
        let coord = Coordinator::new();

        // 下游：模拟在途任务启动 -> 管理员清空冷却 -> 旧任务完成退出。
        let (down_tx, down_rx) = watch::channel(false);
        let down_started_gen = {
            let mut slot = crate::sync::lock(&coord.downstream);
            slot.in_flight = Some(down_rx);
            slot.clear_gen
        };
        let down_guard = DownstreamSlotGuard {
            slot: Arc::clone(&coord.downstream),
            done_tx: down_tx,
            started_gen: down_started_gen,
        };
        coord.clear_downstream_cooldown();
        assert!(
            crate::sync::lock(&coord.downstream).in_flight.is_some(),
            "清空冷却必须保留在途槽位避免重复并发"
        );
        drop(down_guard);
        {
            let slot = crate::sync::lock(&coord.downstream);
            assert!(slot.in_flight.is_none());
            assert!(
                slot.last_finished.is_none(),
                "旧任务退出不得重新挂回已被清除的下游冷却"
            );
        }

        // 上游（单账号清理与全局清理）。
        for (acc, clear_all) in [("acc-a", false), ("acc-b", true)] {
            let (tx, rx) = watch::channel(false);
            let (started_gen, started_global_gen) = {
                let mut up = crate::sync::lock(&coord.upstream);
                let ggen = up.global_clear_gen;
                let slot = up.slots.entry(acc.to_string()).or_default();
                slot.in_flight = Some(rx);
                (slot.clear_gen, ggen)
            };
            let guard = UpstreamSlotGuard {
                upstream: Arc::clone(&coord.upstream),
                account_id: acc.to_string(),
                done_tx: tx,
                started_gen,
                started_global_gen,
                updated: false,
            };
            if clear_all {
                coord.clear_all_upstream_cooldowns();
            } else {
                coord.clear_upstream_cooldown(acc);
            }
            assert!(
                crate::sync::lock(&coord.upstream)
                    .slots
                    .get(acc)
                    .and_then(|s| s.in_flight.as_ref())
                    .is_some()
            );
            drop(guard);
            let up = crate::sync::lock(&coord.upstream);
            let slot = up.slots.get(acc).expect("槽位应存在");
            assert!(slot.in_flight.is_none());
            assert_eq!(slot.unchanged_streak, 0);
            assert!(
                slot.last_finished.is_none(),
                "旧任务退出不得重新挂回已被清除的上游冷却: {acc}"
            );
        }
    }

    #[tokio::test]
    async fn unchanged_prices_back_off_only_optional_refreshes() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();
        let coord = &state.price_sync;
        let id = "unchanged";
        let finish = |updated| {
            let (done_tx, _) = watch::channel(false);
            drop(UpstreamSlotGuard {
                upstream: Arc::clone(&coord.upstream),
                account_id: id.into(),
                done_tx,
                started_gen: 0,
                started_global_gen: 0,
                updated,
            });
        };
        let background_secs = || {
            crate::sync::lock(&coord.upstream).slots[id]
                .background_cooldown(DEFAULT_UPSTREAM_COOLDOWN)
                .as_secs()
        };
        for expected in [30, 60, 120, 240, 300, 300] {
            finish(false);
            assert_eq!(background_secs(), expected);
        }
        finish(true);
        assert_eq!(background_secs(), 30);
        finish(false);
        finish(false);
        assert_eq!(background_secs(), 60);

        tokio::time::pause();
        assert!(coord.ensure_upstream(&state, id, false).is_none());
        tokio::time::advance(DEFAULT_UPSTREAM_COOLDOWN).await;
        assert!(coord.ensure_upstream(&state, id, true).is_none());
        // 需要立刻补价的请求可在 30 秒后发起。此时后台也能加入同一在途任务。
        let rx = coord.ensure_upstream(&state, id, false).unwrap();
        let joined = coord.ensure_upstream(&state, id, true).unwrap();
        assert!(rx.same_channel(&joined));
        coord.clear_upstream_cooldown(id);
        assert_eq!(background_secs(), 30);
    }

    #[tokio::test]
    async fn slot_cleanup_keeps_recent_backoff_past_the_first_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();
        let coord = &state.price_sync;
        tokio::time::pause();
        {
            let mut up = crate::sync::lock(&coord.upstream);
            for i in 0..=MAX_UPSTREAM_SLOTS {
                up.slots.insert(
                    format!("recent-{i}"),
                    SyncSlot {
                        last_finished: Some(Instant::now()),
                        unchanged_streak: 1,
                        ..Default::default()
                    },
                );
            }
        }
        tokio::time::advance(DEFAULT_UPSTREAM_COOLDOWN).await;
        // 新账号触发清理。旧账号可以再次同步，但历史仍用于计算下一轮退避。
        let _new = coord.ensure_upstream(&state, "new", true).unwrap();
        let _next = coord.ensure_upstream(&state, "recent-0", true).unwrap();
        assert_eq!(
            crate::sync::lock(&coord.upstream).slots["recent-0"].unchanged_streak,
            1
        );
        tokio::time::advance(BACKGROUND_COOLDOWN_CAP * 2).await;
        let _later = coord.ensure_upstream(&state, "later", true).unwrap();
        let up = crate::sync::lock(&coord.upstream);
        assert!(!up.slots.contains_key("recent-1"), "过期历史应被回收");
        assert!(up.slots.contains_key("later"));
    }

    #[tokio::test]
    async fn cooldown_accounts_do_not_starve_fifth_upstream_account() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();
        state
            .price_sync
            .set_cooldowns(Duration::from_secs(60), Duration::from_secs(60));

        // 预置前 4 个账号为冷却态，第 5 个账号可用。
        {
            let mut up = crate::sync::lock(&state.price_sync.upstream);
            for i in 0..4 {
                up.slots.insert(
                    format!("acc-{i}"),
                    SyncSlot {
                        last_finished: Some(Instant::now()),
                        ..Default::default()
                    },
                );
            }
        }
        let needs = MissingPriceSyncNeeds {
            need_downstream: false,
            upstream_account_ids: (0..5).map(|i| format!("acc-{i}")).collect(),
        };
        let outcome = state
            .price_sync
            .sync_missing(&state, &needs, Duration::from_secs(2))
            .await;
        assert_eq!(outcome.attempted_upstream_ids, vec!["acc-4".to_string()]);
        assert_eq!(outcome.upstream_completed, 1);
    }
}
