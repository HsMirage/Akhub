//! 网关托管的后台任务（计划 §29.1）。
//!
//! 第一期的口径是"只代理原生后台，上游不支持就明确拒绝"。这里补上第二期的
//! 自托管路径，并且明确修掉参考实现（LiteLLM `polling_via_cache`）的三处缺陷：
//!
//! 1. **取消是真的**：按分组和现有状态写入 `cancelled`，写入成功后通过
//!    已登记的句柄中止上游连接。取消失败不会意外中断任务。
//! 2. **重启不骗人**：状态与执行者都在 SQLite。启动时扫描 `queued`/`running`
//!    的遗留任务，统一标记 `interrupted` 并写明原因；客户端拿到的是明确失败，
//!    绝不会看到永远的 `in_progress`。
//! 3. **不依赖 Redis**：单实例 + SQLite 即可工作。
//!
//! 触发条件由分组开关 `allow_managed_background` 控制：默认关闭，只有管理员
//! 明确打开、且目标上游确实不支持原生后台时，才会走这里。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::gateway::error::ErrorCode;

use crate::storage::store::{BackgroundFinish, BackgroundTaskRow, ResponseStateRow};

/// 任务 ID 前缀：与原生代理的 `resp_akh_*` 明确区分（计划 §29.1）。
pub const BACKGROUND_PREFIX: &str = "bg_akh_";

/// 任务状态。
pub mod status {
    pub const QUEUED: &str = "queued";
    pub const RUNNING: &str = "running";
    pub const COMPLETED: &str = "completed";
    pub const FAILED: &str = "failed";
    pub const CANCELLED: &str = "cancelled";
    /// 网关重启导致的中断：客户端据此知道任务不会再有进展。
    pub const INTERRUPTED: &str = "interrupted";
}

/// 生成一个托管任务 ID。
pub fn new_id() -> String {
    format!("{BACKGROUND_PREFIX}{}", ulid::Ulid::generate())
}

/// 判断一个 ID 是不是网关托管的任务。
pub fn is_managed(id: &str) -> bool {
    id.starts_with(BACKGROUND_PREFIX)
}

/// 在跑任务的取消句柄表。
///
/// 只保存"能中断上游连接"的句柄；任务结束时移除。进程重启后这张表是空的，
/// 这正是为什么重启时必须把遗留任务标成 `interrupted`——没有任何东西能恢复
/// 一个已经不在进程里的连接。
pub struct RunningTasks {
    handles: Arc<Mutex<HashMap<String, tokio::task::AbortHandle>>>,
    /// 同时运行的托管任务名额。超出即 `queue_full`，不无界堆积（§28）。
    slots: Arc<tokio::sync::Semaphore>,
}

/// 全局最多同时运行多少个托管后台任务。
pub const MAX_RUNNING_MANAGED_TASKS: usize = 64;

impl Default for RunningTasks {
    fn default() -> Self {
        Self {
            handles: Arc::default(),
            slots: Arc::new(tokio::sync::Semaphore::new(MAX_RUNNING_MANAGED_TASKS)),
        }
    }
}

impl RunningTasks {
    pub fn new() -> Self {
        Self::default()
    }

    /// 从预留名额到任务收尾都算在内，覆盖句柄登记前的短窗口。
    pub(crate) fn active(&self) -> usize {
        MAX_RUNNING_MANAGED_TASKS - self.slots.available_permits()
    }

    /// 占一个运行名额；名额随任务结束归还。满了返回 `None`。
    pub fn try_reserve(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.slots).try_acquire_owned().ok()
    }

    /// 创建和登记共用一把短锁，中间没有等待点。即使任务立即结束，
    /// 也要等登记完成才能移除自己的句柄。锁内不执行上游请求。
    pub fn spawn(&self, id: &str, task: impl Future<Output = ()> + Send + 'static) {
        let mut running = self.handles.lock().expect("后台任务表锁");
        // 正常结束与取消都会移除登记，另回收异常退出后残留的句柄。
        running.retain(|_, handle| !handle.is_finished());
        let registry = Arc::clone(&self.handles);
        let key = id.to_owned();
        let worker = tokio::spawn(async move {
            task.await;
            let mut running = registry.lock().expect("后台任务表锁");
            if running
                .get(&key)
                .is_some_and(|h| h.id() == tokio::task::id())
            {
                running.remove(&key);
            }
        });
        if let Some(previous) = running.insert(id.to_owned(), worker.abort_handle()) {
            previous.abort();
        }
    }

    /// 中止还在执行的任务，释放其上游连接。
    pub fn cancel(&self, id: &str) -> bool {
        let handle = self.handles.lock().expect("后台任务表锁").remove(id);
        if let Some(handle) = handle
            && !handle.is_finished()
        {
            handle.abort();
            return true;
        }
        false
    }

    /// 当前已登记的句柄数，活动任务数另以名额为准。
    pub fn len(&self) -> usize {
        self.handles.lock().expect("后台任务表锁").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// 启动时处理遗留任务（计划 §29.1 的"重启不骗人"）。
///
/// 返回被标记为 `interrupted` 的任务数。判定依据是心跳：超过
/// `stale_after` 没有心跳的 `queued`/`running` 任务不可能是活的。
///
/// **启动时请用 [`recover_all_at_startup`]。** 这个带心跳宽限期的版本留给
/// 「进程里可能还有别的执行者」的场景；启动那一刻进程里一个执行者都没有，任何
/// `queued`/`running` 都已经是死的，宽限期只会漏掉最近 30 秒内创建的任务。
///
/// 只依赖 `Store`，所以可以在 `AppState` 组装完成之前调用。
pub async fn recover_stale(
    store: &crate::storage::Store,
    stale_after: Duration,
) -> anyhow::Result<u64> {
    recover(store, stale_after.as_secs() as i64).await
}

/// 启动时把所有遗留的托管任务标记为 `interrupted`，不设心跳宽限期。
///
/// 进程刚起来，内存里的执行者表是空的，磁盘上任何 `queued`/`running` 都不可能
/// 再有人推进。留宽限期会漏掉"进程在任务创建后 30 秒内被杀"的那一批：它们此后
/// 不会被任何清理路径改写（`prune_background_tasks` 只按 `expires_at` 删，不动
/// 状态），客户端轮询永远拿到 `queued`，既不变 `interrupted` 也不变 `failed`，
/// 最长挂到保留期。
pub async fn recover_all_at_startup(store: &crate::storage::Store) -> anyhow::Result<u64> {
    recover(store, 0).await
}

async fn recover(store: &crate::storage::Store, stale_secs: i64) -> anyhow::Result<u64> {
    let now = crate::storage::now_unix();
    let stale_before = now - stale_secs;
    let affected = store.stall_background_tasks(stale_before, now).await?;
    if affected > 0 {
        tracing::warn!(
            count = affected,
            "发现上次进程遗留的托管后台任务，已标记为 interrupted（不会再有进展）"
        );
    }
    Ok(affected)
}

/// 托管任务对外可见的状态（OpenAI Response 风格）。
pub fn public_status(status: &str) -> &'static str {
    match status {
        status::QUEUED => "queued",
        status::RUNNING => "in_progress",
        status::COMPLETED => "completed",
        status::CANCELLED => "cancelled",
        // 失败与中断对客户端都表现为 failed，但 error_code 区分原因。
        _ => "failed",
    }
}

/// 把一条任务记录转成客户端可见的响应对象。
///
/// 只暴露网关自己的 ID；输出正文在 `sealed_output` 里（加密），由调用方解密
/// 后填入 `output`。取消过的任务带上"上游可能已计费"的提示（计划 §29.1）。
pub fn public_object(task: &BackgroundTaskRow, gateway_url_id: &str) -> serde_json::Value {
    let mut object = serde_json::json!({
        "id": gateway_url_id,
        "object": "response",
        "model": task.logical_model,
        "status": public_status(&task.status),
        "created_at": task.created_at,
        "background": true,
        "output": [],
    });
    if let Some(map) = object.as_object_mut() {
        if let Some(code) = task.error_code.as_deref() {
            let (code, message) = match code {
                "upstream_timeout" => {
                    (code, "托管请求处理超时。请先核对任务和用量，避免重复提交。")
                }
                "task_start_failed" => (code, "托管任务未能启动，请求尚未发送到上游。"),
                "task_result_failed" | "output_too_large" | "output_seal_failed" => (
                    code,
                    "上游调用已结束，但结果未能保存。请先核对用量，避免重复提交。",
                ),
                "storage_disabled" => (
                    code,
                    "正文保存已关闭，无法保存托管结果。请先检查任务和用量。",
                ),
                "gateway_restart" => (code, "服务重启中断了托管任务。请先检查任务和用量。"),
                _ => {
                    let code = ErrorCode::ALL
                        .iter()
                        .find(|entry| entry.as_str() == code)
                        .map_or("task_execution_failed", |entry| entry.as_str());
                    (code, "托管任务未能完成，请提供任务编号供管理员核查。")
                }
            };
            map.insert(
                "error".into(),
                serde_json::json!({"code": code,"message":message}),
            );
        }
        if task.status == status::CANCELLED {
            map.insert(
                "cancellation_note".into(),
                serde_json::json!("任务已取消，取消前上游可能已经产生费用。"),
            );
        }
    }
    object
}

/// 托管任务的执行器：拿到一个已登记的任务后跑到底。
///
/// 入口和测试共用这一套状态推进、超时和结果保存逻辑。
pub struct TaskRunner {
    pub state: Arc<crate::app::AppState>,
}

impl TaskRunner {
    pub fn new(state: Arc<crate::app::AppState>) -> Self {
        Self { state }
    }

    /// 把任务推进到终态并落库；被取消时 `AbortHandle::abort` 会打断这个 future。
    ///
    /// `fetch_output` 由调用方注入，返回未落盘的内部响应状态与
    /// 输出 JSON。结果只在任务仍有效时提交。
    pub async fn run<F, Fut>(
        &self,
        task_id: &str,
        group_id: &str,
        fetch_output: F,
    ) -> anyhow::Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(ResponseStateRow, serde_json::Value), ErrorCode>>,
    {
        match self
            .state
            .store
            .start_background_task(task_id, group_id)
            .await
        {
            // 取消、删除、过期或另一执行器已领取时，不再发出请求。
            Ok(false) => return Ok(()),
            Ok(true) => {}
            Err(error) => {
                drop(fetch_output);
                self.mark_failed(task_id, group_id, "task_start_failed")
                    .await?;
                return Err(error);
            }
        }
        if self.state.settings.get().response_state_days == 0 {
            drop(fetch_output);
            return self
                .mark_failed(task_id, group_id, "storage_disabled")
                .await;
        }
        let timeout = self.state.settings.get().request_timeout;
        let result = tokio::time::timeout(timeout, fetch_output())
            .await
            .unwrap_or(Err(ErrorCode::UpstreamTimeout));
        let (mut response, output) = match result {
            Ok(value) => value,
            Err(code) => {
                self.mark_failed(task_id, group_id, code.as_str()).await?;
                tracing::warn!(task=%task_id,code=code.as_str(),"托管调用未完成");
                return Ok(());
            }
        };
        let cipher = self.state.cipher.clone();
        let sealed = tokio::task::spawn_blocking(move || {
            crate::gateway::responses::seal_task_output(&cipher, &output)
        })
        .await
        .unwrap_or(Err("output_seal_failed"));
        if self.state.settings.get().response_state_days == 0 {
            drop((response, sealed));
            return self
                .mark_failed(task_id, group_id, "storage_disabled")
                .await;
        }
        let bytes = match sealed {
            Ok(bytes) => bytes,
            Err(code) => {
                drop(response);
                return self.mark_failed(task_id, group_id, code).await;
            }
        };
        let result = BackgroundFinish::Completed {
            response: &mut response,
            output: &bytes,
        };
        if let Err(error) = self
            .state
            .store
            .finish_background_task(task_id, group_id, result)
            .await
        {
            drop((response, bytes));
            self.mark_failed(task_id, group_id, "task_result_failed")
                .await?;
            return Err(error);
        }
        Ok(())
    }

    /// 接单后若状态写入失败，只重试记录失败结果。保留执行器直到记录可见、
    /// 任务已被终止或服务关闭，绝不再次执行计费请求。
    async fn mark_failed(&self, id: &str, group_id: &str, reason: &str) -> anyhow::Result<()> {
        let mut shutdown = self.state.runtime.subscribe_shutdown();
        let mut delay = Duration::from_millis(250);
        loop {
            let Err(error) = self
                .state
                .store
                .finish_background_task(id, group_id, BackgroundFinish::Failed(reason))
                .await
            else {
                return Ok(());
            };
            if *shutdown.borrow() {
                return Err(error);
            }
            tracing::warn!(task=%id, %error, "托管任务失败状态暂未写入，稍后重试");
            tokio::select! {
                _ = shutdown.changed() => return Err(error),
                _ = tokio::time::sleep(delay) => {}
            }
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    }

    /// 将后台调用交给与同步请求相同的路由、限额和结算逻辑。
    pub async fn execute(&self, request: ManagedRequest) {
        let task_id = request.task_id.clone();
        let group_id = request.group.group.id.clone();
        let result = self
            .run(&task_id, &group_id, || async move {
                let mut chain = request.chain;
                let task_response = Arc::new(std::sync::OnceLock::new());
                chain.task_response = Some(Arc::clone(&task_response));
                let mut body = Arc::unwrap_or_clone(request.body);
                let remove_async_flags = |v: &mut serde_json::Value| {
                    if let Some(object) = v.as_object_mut() {
                        object.remove("background");
                        object.remove("stream");
                        object.remove("stream_options");
                    }
                };
                remove_async_flags(&mut body);
                if let Some(merged) = chain.merged.as_mut() {
                    remove_async_flags(Arc::make_mut(merged));
                }
                // 用不走托管分流的入口：类型上切断 `forward → 托管 → spawn` 的
                // Send 推断环，同时避免任务内部再进一次分流。
                let response = crate::gateway::passthrough::forward_no_managed(
                    crate::gateway::passthrough::Forward {
                        state: request.state,
                        group: request.group,
                        endpoint: crate::upstream::Endpoint::Responses,
                        request_id: request.request_id,
                        downstream_headers: request.downstream_headers,
                        body: std::sync::Arc::new(body),
                        raw: request.raw,
                        logical_model: request.logical_model,
                        requested_alias: request.requested_alias,
                        request_bytes: request.request_bytes,
                        started_at: request.started_at,
                        started_unix: request.started_unix,
                        // 托管任务沿用原请求进入时的版本：它就是"哪个配置生出了这个任务"。
                        config_version: request.config_version,
                        chain,
                    },
                )
                .await;
                let status = response.status();
                let payload = axum::body::to_bytes(response.into_body(), 64 * 1024 * 1024)
                    .await
                    .map_err(|_| ErrorCode::UpstreamProtocolError)?;
                let value: serde_json::Value = serde_json::from_slice(&payload)
                    .map_err(|_| ErrorCode::UpstreamProtocolError)?;
                if !status.is_success() {
                    // 不把上游错误消息存进错误码或直接返回给轮询客户端。
                    let code = value
                        .pointer("/error/code")
                        .and_then(serde_json::Value::as_str);
                    return Err(ErrorCode::ALL
                        .iter()
                        .copied()
                        .find(|e| Some(e.as_str()) == code)
                        .unwrap_or(ErrorCode::UpstreamProtocolError));
                }
                let record = Arc::unwrap_or_clone(task_response)
                    .into_inner()
                    .ok_or(ErrorCode::InternalError)?;
                if value.get("id").and_then(serde_json::Value::as_str)
                    != Some(record.gateway_id.as_str())
                {
                    return Err(ErrorCode::InternalError);
                }
                Ok((record, value))
            })
            .await;
        if let Err(error) = result {
            tracing::warn!(task=%task_id, %error, "托管后台任务失败");
        }
    }
}

/// 查询一条托管任务，按客户端可见的形状返回（计划 §29.1）。
///
/// 找不到或不属于这个分组时返回 `None`，由调用方决定错误形状。
pub async fn lookup(
    state: &crate::app::SharedState,
    group_id: &str,
    id: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let Some(task) = state.store.background_task(id, group_id).await? else {
        return Ok(None);
    };
    let mut object = public_object(&task, id);
    if task.status == status::COMPLETED {
        // 结果损坏时由接口返回服务错误。不能拿空答案冒充成功，也不能误报任务过期。
        let sealed = task
            .sealed_output
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("托管任务缺少结果"))?;
        let plaintext = crate::gateway::responses::open_response_body(&state.cipher, sealed)?;
        let saved: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(&plaintext)?;
        // 托管执行结束不代表回答没有被截断。保留上游的终态与截断原因，
        // 公开 ID、后台标记和任务自身的取消/失败状态仍由网关负责。
        if saved.get("status").is_some_and(|s| s == "incomplete") {
            object["status"] = serde_json::json!("incomplete");
        }
        for (key, value) in saved {
            if !matches!(key.as_str(), "id" | "status" | "background") {
                object[key] = value;
            }
        }
    }
    Ok(Some(object))
}

/// 先按分组及当前状态确认取消。已经结束的任务保留原结果。
pub async fn cancel(
    state: &crate::app::SharedState,
    group_id: &str,
    id: &str,
) -> anyhow::Result<Option<(serde_json::Value, bool)>> {
    let changed = state
        .store
        .finish_background_task(id, group_id, BackgroundFinish::Cancelled)
        .await?;
    let aborted = changed && state.runtime.background.cancel(id);
    // 取消晚到时返回查询所见的原有结果，包括输出被截断的终态。
    Ok(lookup(state, group_id, id)
        .await?
        .map(|object| (object, aborted)))
}

/// 仅当所属分组的记录删除成功，才中断执行者。并发到达的结果无法重新创建记录。
pub async fn destroy(
    state: &crate::app::SharedState,
    group_id: &str,
    id: &str,
) -> anyhow::Result<bool> {
    let deleted = state.store.delete_background_task(id, group_id).await?;
    if deleted {
        state.runtime.background.cancel(id);
    }
    Ok(deleted)
}

// ------------------------------------------------------------------ 接入转发路径

/// 一次托管请求在后台执行所需的全部**拥有所有权**的输入。
///
/// `passthrough::Forward` 借用调用方的数据，没法直接丢进 `tokio::spawn`；
/// 这里把要用的字段复制一份，任务内部再借用它构造 `Forward`。
pub struct ManagedRequest {
    pub task_id: String,
    pub state: crate::app::SharedState,
    pub group: Arc<crate::config::GroupView>,
    pub request_id: String,
    pub downstream_headers: axum::http::HeaderMap,
    pub body: std::sync::Arc<serde_json::Value>,
    pub raw: Option<crate::gateway::passthrough::RawBody>,
    pub logical_model: String,
    pub requested_alias: Option<String>,
    pub request_bytes: usize,
    pub started_at: std::time::Instant,
    pub started_unix: i64,
    /// 原请求进入网关时的配置版本：托管任务跑在"生出它的那份配置"下。
    pub config_version: i64,
    pub chain: crate::gateway::responses::ChainPlan,
}

/// 判断这次请求要不要走网关托管后台；要的话登记任务并立刻返回任务对象。
///
/// 三个条件同时满足才托管（计划 §29.1）：
/// 1. 入口是 Responses 且请求带 `background: true`；
/// 2. 分组显式打开了 `allow_managed_background`（默认关闭）；
/// 3. 上游**不支持**原生后台——支持的话第一期就走原生代理，不该抢过来。
///
/// 返回 `None` 表示照常走同步转发。
pub async fn maybe_start_managed(
    forward: &crate::gateway::passthrough::Forward,
) -> Option<axum::response::Response> {
    if forward.endpoint != crate::upstream::Endpoint::Responses {
        return None;
    }
    if !forward
        .body
        .get("background")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    if !forward.group.group.allow_managed_background {
        return None;
    }
    // 原生支持后台就不托管：那条路保真度更高，也让上游自己管生命周期。
    if native_background_available(forward) {
        return None;
    }

    // 托管任务必须在网关保存结果才能供客户端稍后查询。
    // 只在确定需要本地托管后校验，原生后台仍由对应上游处理。
    let retention_days = forward.state.settings.get().response_state_days;
    if !crate::gateway::responses::should_store(&forward.body, retention_days) {
        return Some(axum::response::IntoResponse::into_response(
            crate::gateway::error::GatewayError::new(
                crate::gateway::error::ErrorCode::UnsupportedParameter,
                "本地托管后台任务需要保存结果，当前不允许保存。请使用同步请求或支持原生后台的线路",
            )
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        ));
    }

    let Some(slot) = forward.state.runtime.background.try_reserve() else {
        return Some(axum::response::IntoResponse::into_response(
            crate::gateway::error::GatewayError::new(
                crate::gateway::error::ErrorCode::QueueFull,
                "托管后台任务已达并发上限，请稍后重试",
            )
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        ));
    };

    let task_id = new_id();
    let now = crate::storage::now_unix();
    let task = BackgroundTaskRow {
        id: task_id.clone(),
        group_id: forward.group.group.id.clone(),
        logical_model: forward.logical_model.clone(),
        account_id: None,
        target_id: None,
        status: status::QUEUED.to_string(),
        upstream_id: None,
        created_at: now,
        heartbeat_at: now,
        finished_at: None,
        error_code: None,
        sealed_output: None,
        expires_at: now + i64::from(retention_days) * 86_400,
    };
    if let Err(error) = forward.state.store.insert_background_task(&task).await {
        tracing::warn!(%error, "登记托管后台任务失败，未投递");
        return Some(axum::response::IntoResponse::into_response(
            crate::gateway::error::GatewayError::new(
                crate::gateway::error::ErrorCode::InternalError,
                "托管任务登记失败",
            )
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        ));
    }

    let request = ManagedRequest {
        task_id: task_id.clone(),
        state: Arc::clone(&forward.state),
        group: Arc::clone(&forward.group),
        request_id: forward.request_id.to_string(),
        downstream_headers: forward.downstream_headers.clone(),
        body: std::sync::Arc::clone(&forward.body),
        raw: forward.raw.clone(),
        logical_model: forward.logical_model.clone(),
        requested_alias: forward.requested_alias.clone(),
        request_bytes: forward.request_bytes,
        started_at: forward.started_at,
        started_unix: forward.started_unix,
        config_version: forward.config_version,
        chain: forward.chain.clone(),
    };

    let runner = TaskRunner::new(Arc::clone(&forward.state));
    let runtime = &forward.state.runtime;
    runtime.background.spawn(
        &task_id,
        runtime.settlements.track_future(async move {
            let _slot = slot;
            runner.execute(request).await;
        }),
    );

    let object = public_object(&task, &task_id);
    Some(axum::response::IntoResponse::into_response(axum::Json(
        object,
    )))
}

/// 这次请求的目标里有没有上游原生支持 Responses 后台。
///
/// 直接复用 `routing::plan` 的静态门禁、动态健康与正常/备用分池顺序，
/// 避免此处另写一套过滤口径导致与实际转发脱节（计划 §29.1）。
fn native_background_available(forward: &crate::gateway::passthrough::Forward) -> bool {
    if forward.chain.pinned.is_some() {
        return true;
    }
    let multipliers = forward.state.runtime.multipliers.view();
    let credentials = forward.state.runtime.credentials.current();
    let translation = crate::protocol::translate::Translation::new(
        forward.endpoint.protocol(),
        forward.chain.body_for_translation(&forward.body),
    );
    let streaming = forward
        .body
        .get("stream")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let downstream = forward.state.runtime.downstream.view();
    let pricing_hint = crate::downstream::RequestPricingHint::from_request_body(&forward.body);
    let context = crate::routing::Context {
        health: &forward.state.runtime.health,
        perf: &forward.state.runtime.perf,
        multipliers: &multipliers,
        downstream: Some(&downstream),
        logical_model: Some(&forward.logical_model),
        pricing_hint: Some(&pricing_hint),
        credentials: &credentials,
        evidence: &forward.state.runtime.evidence,
        translation: &translation,
        endpoint: forward.endpoint,
        allow_degrade: forward.group.group.allow_degrade,
        protocol: forward.endpoint.protocol(),
        streaming,
        now_unix: forward.started_unix,
        now: std::time::Instant::now(),
        bound_credential: None,
        request_bytes: forward.request_bytes,
    };
    let mut draw = || 0.5;
    let Ok(plan) = crate::routing::plan(
        &forward.group,
        &forward.logical_model,
        &context,
        None,
        &mut draw,
    ) else {
        return false;
    };
    let has_normal_layer = plan.layers.iter().any(|layer| !layer.is_backup);
    plan.layers
        .iter()
        .filter(|layer| !has_normal_layer || !layer.is_backup)
        .flat_map(|layer| layer.candidates.iter())
        .any(|candidate| {
            candidate.target.account.preferred_protocol == crate::domain::Protocol::OpenAiResponses
        })
}
