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
use std::time::{Duration, Instant};

use tokio::sync::watch;

use crate::app::SharedState;
use crate::config::Revision;
use crate::routing::MissingPriceSyncNeeds;

/// 下游 Sub2API 广场按需同步默认冷却时间（单次拉取覆盖全站所有分组与模型）。
pub const DEFAULT_DOWNSTREAM_COOLDOWN: Duration = Duration::from_secs(15);
/// 上游单个账号按需价格同步默认冷却时间（单次拉取覆盖该账号全部模型报价）。
pub const DEFAULT_UPSTREAM_COOLDOWN: Duration = Duration::from_secs(30);
/// 单次推理请求在热路径上同步等待按需补价的上限时长。
pub const DEFAULT_WAIT_CAP: Duration = Duration::from_secs(10);
/// 单次请求最多并发触发按需补价的上游候选账号数量（已按正常号优先 + 优先级升序排列）。
pub const MAX_UPSTREAM_ACCOUNTS_PER_CALL: usize = 4;
/// 上游冷却表清理阈值，避免长期增删账号后残留历史键。
const MAX_UPSTREAM_SLOTS: usize = 256;

#[derive(Default)]
struct SyncSlot {
    in_flight: Option<watch::Receiver<bool>>,
    last_finished: Option<Instant>,
}

/// 一次按需价格同步的等待结果。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OnDemandSyncOutcome {
    /// 是否启动或并入了下游同步且已在等待预算内完成。
    pub downstream_completed: bool,
    /// 启动或并入且已在等待预算内完成的上游账号同步个数。
    pub upstream_completed: usize,
}

impl OnDemandSyncOutcome {
    /// 是否至少有一项按需同步完成了（值得重载快照并重算路由）。
    pub fn any_progressed(self) -> bool {
        self.downstream_completed || self.upstream_completed > 0
    }
}

/// 进程级按需价格同步协调器。
pub struct Coordinator {
    downstream: Arc<Mutex<SyncSlot>>,
    upstream: Arc<Mutex<HashMap<String, SyncSlot>>>,
    downstream_cooldown: Mutex<Duration>,
    upstream_cooldown: Mutex<Duration>,
}

impl Default for Coordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl Coordinator {
    pub fn new() -> Self {
        Self {
            downstream: Arc::new(Mutex::new(SyncSlot::default())),
            upstream: Arc::new(Mutex::new(HashMap::new())),
            downstream_cooldown: Mutex::new(DEFAULT_DOWNSTREAM_COOLDOWN),
            upstream_cooldown: Mutex::new(DEFAULT_UPSTREAM_COOLDOWN),
        }
    }

    /// 调整冷却时长（供测试缩短等待窗口）。
    pub fn set_cooldowns(&self, downstream: Duration, upstream: Duration) {
        *crate::sync::lock(&self.downstream_cooldown) = downstream;
        *crate::sync::lock(&self.upstream_cooldown) = upstream;
    }

    /// 清空下游冷却（管理台保存下游配置或手动刷新后调用）。
    pub fn clear_downstream_cooldown(&self) {
        crate::sync::lock(&self.downstream).last_finished = None;
    }

    /// 清空指定账号的上游冷却（管理台手动同步/编辑账号后调用）。
    pub fn clear_upstream_cooldown(&self, account_id: &str) {
        if let Some(slot) = crate::sync::lock(&self.upstream).get_mut(account_id) {
            slot.last_finished = None;
        }
    }

    /// 清空全部上游账号冷却（管理台更新站点会话或全局凭据后调用）。
    pub fn clear_all_upstream_cooldowns(&self) {
        for slot in crate::sync::lock(&self.upstream).values_mut() {
            slot.last_finished = None;
        }
    }

    /// 同步等待缺失的下游/上游价格刷新（带单飞合并、短冷却与有界超时）。
    pub async fn sync_missing(
        &self,
        state: &SharedState,
        needs: &MissingPriceSyncNeeds,
        wait_budget: Duration,
    ) -> OnDemandSyncOutcome {
        let mut downstream_rx = needs
            .need_downstream
            .then(|| self.ensure_downstream(state))
            .flatten();
        let mut upstream_rxs: Vec<watch::Receiver<bool>> = needs
            .upstream_account_ids
            .iter()
            .take(MAX_UPSTREAM_ACCOUNTS_PER_CALL)
            .filter_map(|account_id| self.ensure_upstream(state, account_id))
            .collect();

        if downstream_rx.is_none() && upstream_rxs.is_empty() {
            return OnDemandSyncOutcome::default();
        }

        let cap = wait_budget.min(DEFAULT_WAIT_CAP);
        if !cap.is_zero() {
            let wait_all = async {
                let down_fut = async {
                    if let Some(rx) = downstream_rx.as_mut() {
                        let _ = rx.wait_for(|&done| done).await;
                    }
                };
                let up_fut = async {
                    let futs = upstream_rxs
                        .iter_mut()
                        .map(|rx| async move {
                            let _ = rx.wait_for(|&done| done).await;
                        });
                    futures::future::join_all(futs).await;
                };
                tokio::join!(down_fut, up_fut);
            };
            let _ = tokio::time::timeout(cap, wait_all).await;
        }

        let downstream_completed = downstream_rx
            .as_ref()
            .is_some_and(|rx| *rx.borrow());
        let upstream_completed = upstream_rxs.iter().filter(|rx| *rx.borrow()).count();
        OnDemandSyncOutcome {
            downstream_completed,
            upstream_completed,
        }
    }

    /// 非阻塞触发后台按需补价（例如备用目标已接管本次请求，同时顺手补齐缺价的主目标）。
    pub fn trigger_background(&self, state: &SharedState, needs: &MissingPriceSyncNeeds) {
        if needs.need_downstream {
            let _ = self.ensure_downstream(state);
        }
        for account_id in needs
            .upstream_account_ids
            .iter()
            .take(MAX_UPSTREAM_ACCOUNTS_PER_CALL)
        {
            let _ = self.ensure_upstream(state, account_id);
        }
    }

    fn ensure_downstream(&self, state: &SharedState) -> Option<watch::Receiver<bool>> {
        let cooldown = *crate::sync::lock(&self.downstream_cooldown);
        let (done_tx, rx) = {
            let mut slot = crate::sync::lock(&self.downstream);
            if let Some(rx) = &slot.in_flight {
                return Some(rx.clone());
            }
            if slot
                .last_finished
                .is_some_and(|at| at.elapsed() < cooldown)
            {
                return None;
            }
            let (tx, rx) = watch::channel(false);
            slot.in_flight = Some(rx.clone());
            (tx, rx)
        };

        let slot = Arc::clone(&self.downstream);
        let state = Arc::clone(state);
        tokio::spawn(async move {
            let _guard = DownstreamSlotGuard { slot, done_tx };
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
        });
        Some(rx)
    }

    fn ensure_upstream(
        &self,
        state: &SharedState,
        account_id: &str,
    ) -> Option<watch::Receiver<bool>> {
        let cooldown = *crate::sync::lock(&self.upstream_cooldown);
        let (done_tx, rx) = {
            let mut map = crate::sync::lock(&self.upstream);
            if map.len() > MAX_UPSTREAM_SLOTS {
                map.retain(|_, slot| {
                    slot.in_flight.is_some()
                        || slot
                            .last_finished
                            .is_some_and(|at| at.elapsed() < cooldown)
                });
            }
            let slot = map.entry(account_id.to_string()).or_default();
            if let Some(rx) = &slot.in_flight {
                return Some(rx.clone());
            }
            if slot
                .last_finished
                .is_some_and(|at| at.elapsed() < cooldown)
            {
                return None;
            }
            let (tx, rx) = watch::channel(false);
            slot.in_flight = Some(rx.clone());
            (tx, rx)
        };

        let upstream = Arc::clone(&self.upstream);
        let account_id = account_id.to_string();
        let state = Arc::clone(state);
        tokio::spawn(async move {
            let _guard = UpstreamSlotGuard {
                upstream,
                account_id: account_id.clone(),
                done_tx,
            };
            let account = match state.store.account(&account_id).await {
                Ok(Some(account)) if account.enabled => account,
                Ok(_) => return,
                Err(error) => {
                    tracing::warn!(account_id = %account_id, %error, "按需补价读取账号失败");
                    return;
                }
            };
            match crate::discovery::refresh_call_prices_with_gate(
                &state,
                &account,
                Revision::Background,
                &state.model_sync_gate,
            )
            .await
            {
                Ok(report) => {
                    tracing::info!(
                        account = %account.name,
                        account_id = %account.id,
                        source = report.source,
                        updated = report.updated_models,
                        priced = report.priced_models,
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
}

impl Drop for DownstreamSlotGuard {
    fn drop(&mut self) {
        {
            let mut slot = crate::sync::lock(&self.slot);
            slot.in_flight = None;
            slot.last_finished = Some(Instant::now());
        }
        let _ = self.done_tx.send(true);
    }
}

struct UpstreamSlotGuard {
    upstream: Arc<Mutex<HashMap<String, SyncSlot>>>,
    account_id: String,
    done_tx: watch::Sender<bool>,
}

impl Drop for UpstreamSlotGuard {
    fn drop(&mut self) {
        {
            let mut map = crate::sync::lock(&self.upstream);
            let slot = map.entry(self.account_id.clone()).or_default();
            slot.in_flight = None;
            slot.last_finished = Some(Instant::now());
        }
        let _ = self.done_tx.send(true);
    }
}
