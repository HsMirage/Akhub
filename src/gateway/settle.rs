//! 流式响应的统一结算（§13.4、§19.4、§26.3）。
//!
//! 流式请求在 HTTP 头发出之后还没有结束：吞吐、可靠性、TPM 回补与 Responses
//! 状态链都必须等到**流真正结束**才算得准。这里把结算绑定到响应体的生命周期，
//! 正常结束、流内错误与客户端断开三种结局都恰好结算一次。
//!
//! 结算内容与依据：
//!
//! - 健康与熔断：流完好走 `Success`，流内错误走 `Fault`，客户端断开走
//!   `Neutral`（不是上游的错）。
//! - TPM：只在字节流里真的带回了完整 usage 时按实际值回补；拿不到就保持
//!   保守预留，绝不估算（§17.2）。
//! - 性能：首字延迟取提交时刻，总耗时取流结束时刻——首段提交时记的"总耗时"
//!   只是首字时间，用它喂 EWMA 会系统性高估吞吐。客户端断开不进性能样本。
//! - 请求记录：流结束才落库，错误流的 `error_code` 不再伪装成成功；客户端
//!   断开记 `client_gone`，与"上游没上报用量"区分开，记录页才说得清这一次
//!   为什么没有输入/输出。
//! - Responses：完成后用 `response.completed` 的最终对象补写输出项；流失败
//!   或客户端中断时删除状态链，让后续引用得到明确的 `response_state_expired`，
//!   而不是拿到缺失历史后静默继续（§15.2）。

use std::time::{Duration, Instant};

use axum::body::Body;
use axum::response::Response;
use futures::StreamExt as _;
use serde_json::Value;

use crate::app::SharedState;
use crate::domain::Protocol;
use crate::gateway::responses::{self, ChainPlan, PendingState};
use crate::gateway::stream::StreamAccounting;
use crate::health;
use crate::routing::score;
use crate::storage::store::RequestRecord;

/// 上游真实活动时间戳（无锁共享）：供早提交心跳路径在等待首个语义事件期间，
/// 收到上游真实字节（含注释/心跳帧）时刷新结算器的空闲计时器，避免假超时；
/// 网关自己合成的 `: keep-alive\n\n` 绝不调用 `touch()`。
pub struct UpstreamActivity {
    origin: tokio::time::Instant,
    last_ms: std::sync::atomic::AtomicU64,
}

impl UpstreamActivity {
    pub fn new() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
            last_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn touch(&self) {
        let elapsed = self.origin.elapsed().as_millis().min(u64::MAX as u128) as u64;
        self.last_ms
            .fetch_max(elapsed, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn last_instant(&self) -> tokio::time::Instant {
        let ms = self.last_ms.load(std::sync::atomic::Ordering::Relaxed);
        self.origin + Duration::from_millis(ms)
    }
}

impl Default for UpstreamActivity {
    fn default() -> Self {
        Self::new()
    }
}

/// 流式请求在结束时才结算的一切。
pub struct StreamSettlement {
    pub state: SharedState,
    /// 下游协议：决定怎么从字节流里读 usage 与最终响应对象。
    pub protocol: Protocol,
    /// 推理流的无数据超时；图片流沿用它自己的总时长限制。
    pub idle_timeout: Option<Duration>,
    /// 流中 SSE 保活心跳间隔；上游静默超过该间隔且尚未收到收尾/错误时向下游补发
    /// `: keep-alive\n\n`（绝不刷新空闲超时时钟，也不切入未收全的 SSE 帧）。
    /// 非 SSE / 二进制原始流（`settle_raw_stream`）必须传 `None`。
    pub keep_alive_interval: Option<Duration>,
    pub target_id: String,
    pub dimension: score::Dimension,
    /// 本次目标尝试的开始时间。性能统计包含目标内的重发。
    pub target_started: Instant,
    /// 最后一次投递的开始时间，避免重试延迟在多行明细中重复计算。
    pub step_started: Instant,
    /// 请求开始时间，用于请求记录里的端到端耗时。
    pub request_started: Instant,
    /// 首个语义块时间（首字延迟）。
    pub first_token: Option<Duration>,
    /// 心跳路径下首个语义事件的时钟（§13.4 修订）。
    ///
    /// 走心跳的尝试里 `first_byte` 量到的是第一个注释帧，不能当首字延迟。
    /// 响应体看到真正的语义内容时把时刻写进来，结算优先用它。
    pub first_content: Option<crate::gateway::stream::FirstContentClock>,
    /// 从末次投递发出到收到上游响应头和首个语义块的时间（§6.6、§9.3）。
    ///
    /// 一个字节都没送出去（客户端在首个事件前就断开）时为空——那种情况下
    /// "首字延迟 0 毫秒"是一句谎话，而记录页正是靠这一项解释流为什么没有用量。
    pub first_byte: Option<Duration>,
    /// 提交那一刻生成的记录，流结束后才真正落库。
    pub record: RequestRecord,
    /// 健康与限额准入；流结束时释放。
    pub admission: Option<health::Admission>,
    /// Responses 入口才有的状态链补写计划。
    pub responses: Option<ResponsesCompletion>,
    /// 早提交心跳路径共享的上游真实活动时钟（收到上游注释/心跳帧时由 `responses_ready` 刷新）。
    pub upstream_activity: Option<std::sync::Arc<UpstreamActivity>>,
    /// 转换时才分配，包含降级明细和可能未送达的停止帧用量。
    pub translation_report: Option<crate::gateway::translate::TranslationReport>,
    /// 客户端断开后继续读完上游的时间上限；0 表示立刻放弃（§26.3 修订）。
    pub drain_budget: Duration,
    /// 异常结束（EOF / 客户端断开）时补发终止帧所需的请求上下文。
    ///
    /// 上游 newapi 流没正常收尾也会补一帧 usage 再结束，下游据此记账；akhub
    /// 此前只发错误事件就断流，sub2api 拿不到用量整条丢弃。这里带上请求体与
    /// 端点，结算时按上游口径（缓存并入输入）补出终止帧，让下游正常计费。
    /// 本次流式请求绑定的主粘性键：流中途因上游异常失败时自动解绑（仅当仍指向本目标），
    /// 避免用户立刻点击重试时再次被粘性钉死在刚刚中断的同一故障目标上。
    pub sticky_key: Option<crate::routing::sticky::Key>,
    /// 本次流式请求关联的项目级软亲和键：流中途因上游异常失败时同步按目标条件解绑，
    /// 防止 60 秒活跃防抖窗口阻止同项目其他会话切换到健康目标。
    pub project_key: Option<crate::routing::sticky::Key>,
    pub billing: Option<BillingContext>,
    /// 流式创建的 Gemini Interaction 等有状态资源：收到 `interaction.created` 帧时
    /// 在向客户端转发该帧之前写入 `upstream_resources`，避免客户端拿到 ID 后查询 404。
    pub pending_resource: Option<PendingStreamResource>,
}

/// 流式响应中途从事件提取 ID 后写入 `upstream_resources` 所需的上下文。
pub struct PendingStreamResource {
    pub state: SharedState,
    pub group_id: String,
    pub kind: crate::upstream::ResourceKind,
    pub account_id: String,
    pub target_id: String,
    pub key_digest: String,
    pub logical_model: String,
    pub upstream_model: String,
    pub protocol: Protocol,
    pub endpoint: crate::upstream::Endpoint,
    pub request_id: String,
}

/// 异常结束时补发计费终止帧所需的请求上下文。
pub struct BillingContext {
    pub endpoint: crate::upstream::Endpoint,
    pub request_bytes: usize,
    pub body: std::sync::Arc<Value>,
    pub raw: Option<crate::gateway::passthrough::RawBody>,
    /// Responses 入口的网关 ID。错误前补发的用量事件也必须用它，
    /// 客户端引用的地址从第一个事件起就固定是网关 ID（§15.1）。
    pub responses_id: Option<String>,
}

/// Responses 流完成后的状态链补写计划（§15.2）。
pub struct ResponsesCompletion {
    pub state: SharedState,
    pub chain: ChainPlan,
    pub pending: PendingState,
    /// 宽限期早提交时 `response.created` 尚未到达，后续由 `responses_ready` 延迟捕获的上游响应 ID。
    pub delayed_upstream_id: Option<std::sync::Arc<std::sync::Mutex<Option<String>>>>,
    pub entry_body: std::sync::Arc<Value>,
    pub retention_days: u32,
}

/// 流的结局。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// 上游正常结束，且没有出现错误事件。
    Completed,
    /// 传输中断或流内错误事件。
    Failed(&'static str),
    /// 客户端断开，流被丢弃。
    ///
    /// 这不是上游的故障，重试也救不回来：响应头早就发出去了，正文可能已经
    /// 推了一半，而放弃连接的就是客户端自己。把它与"上游没上报用量"分成两种
    /// 结局，记录页才回答得了"这次为什么没有输入/输出"。
    Aborted,
}

impl Ending {
    /// 落进请求记录 `error_code` 的稳定标识。
    ///
    /// `client_gone` 与 New API / sub2api 的同名字段同义：**下游客户端断开**。
    /// 有了它，记录页不会再把它显示成绿色的 200 成功（§18.1）。
    fn error_code(self) -> Option<&'static str> {
        match self {
            Self::Completed => None,
            Self::Failed(code) => Some(code),
            Self::Aborted => Some(crate::gateway::error::CLIENT_GONE),
        }
    }
}

/// 从最后一次向上游发送请求到首个有效内容的时间（§6.6、§9.3）。
///
/// - **普通路径**使用 `first_byte`，包含等待响应头的时间。
/// - **心跳路径**：`first_byte` 量到的是第一个注释帧——那是网关自己发的，
///   不是上游的内容。此时优先用响应体记下的首个**语义**事件时刻；
///   那个时刻还没出现（客户端在真内容之前就断了）时留空，
///   不把心跳的时间冒充首字。
fn observed_first_content(settlement: &StreamSettlement) -> Option<Duration> {
    if let Some(clock) = settlement.first_content.as_ref()
        && let Some(observed) = crate::gateway::stream::first_content(clock)
    {
        return Some(observed);
    }
    if settlement.first_content.is_some() {
        // 心跳路径但真内容一直没来：不知道就是不知道。
        return None;
    }
    settlement.first_byte
}

/// 把结算绑定到响应体的完整生命周期。
///
/// `strip_unrequested_usage` 为真时，把「客户端没有索取的 usage 收尾块」挡在
/// 下发之前。网关为了自己算输出速度与归还 TPM 会向所有上游索取 usage，但下游
/// 没写 `stream_options.include_usage` 时不该平白多收一帧 `choices: []`。
///
/// 顺序是**先喂 accounting、再过滤**：那一帧正是网关要的用量来源，先丢就
/// 等于白问上游一句。要变的是「网关知不知道用量」，不是「客户端看到什么」。
pub fn settle_stream(
    response: Response,
    mut settlement: StreamSettlement,
    strip_unrequested_usage: bool,
) -> Response {
    let (parts, body) = response.into_parts();
    let protocol = settlement.protocol;
    let idle_timeout = settlement.idle_timeout;
    let keep_alive_interval = settlement.keep_alive_interval;
    let upstream_activity = settlement.upstream_activity.clone();
    let request_id = settlement.record.request_id.clone();
    let drain_budget = settlement.drain_budget;
    let pending_resource = settlement.pending_resource.take();
    let is_image_endpoint = settlement
        .billing
        .as_ref()
        .is_some_and(|ctx| ctx.endpoint.is_image());
    let is_media_or_gemini = protocol == Protocol::Gemini
        || settlement.billing.as_ref().is_some_and(|ctx| {
            ctx.endpoint.is_image() || ctx.endpoint.is_video() || ctx.endpoint.is_gemini()
        });
    let billing = settlement.billing.as_ref().map(|ctx| {
        let input_estimate = crate::gateway::passthrough::estimate_input_tokens(
            ctx.endpoint,
            ctx.request_bytes,
            &ctx.body,
            ctx.raw.as_ref(),
        );
        (ctx.responses_id.clone(), input_estimate)
    });
    let settlements = settlement.state.runtime.settlements.clone();
    let guard = SettlementGuard {
        settlement: Some(settlement),
        accounting: StreamAccounting::for_endpoint(protocol, is_media_or_gemini),
        billing,
        unfinished_at_disconnect: false,
    };

    // **读取、累计与结算都在独立任务里，响应体只转发字节。**
    //
    // 客户端断开时 axum 会直接丢弃响应体；若上游读取写在 body 里，它会跟着被丢掉，
    // 而上游这时往往还在正常生成，那部分真实用量我们永远读不到（现场：New API 记
    // 49,517/178，我们只记「未知 / 未知」）。放进独立任务后，断开只是不再往 channel
    // 写，任务继续把上游读完再按 client_gone 结算落库（§26.3 修订）。
    let (sender, receiver) = tokio::sync::mpsc::channel::<UpstreamChunk>(16);
    // 下游是否已经走了。响应体被丢弃时由 Drop 置位，pump 用它区分「客户端断开」
    // 与「上游正常写完」——两者都可能读到完整 usage，但记录页要给不同的结论。
    let client_gone = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    settlements.spawn(pump_upstream(UpstreamPump {
        guard,
        upstream: Box::pin(body.into_data_stream()),
        sender,
        idle_timeout,
        keep_alive_interval,
        upstream_activity,
        drain_budget,
        client_gone: std::sync::Arc::clone(&client_gone),
        request_id: request_id.clone(),
        is_image: is_image_endpoint,
        protocol,
        pending_resource,
    }));

    let stream = downstream_stream(receiver, strip_unrequested_usage, client_gone);
    Response::from_parts(parts, Body::from_stream(stream))
}

/// 上游 → 下游之间传的一件东西。
enum UpstreamChunk {
    Data(axum::body::Bytes),
    /// 上游把整条流发完了（字节已经全部转发完）。
    End,
}

/// 读取上游、累计用量并负责结算的那一半。
struct UpstreamPump {
    guard: SettlementGuard,
    upstream: TokioUpstream,
    sender: tokio::sync::mpsc::Sender<UpstreamChunk>,
    idle_timeout: Option<Duration>,
    /// 流中 SSE 保活心跳间隔（`None` 或零表示禁用流中保活）。
    keep_alive_interval: Option<Duration>,
    /// 早提交心跳等待阶段的上游真实活动时钟。
    upstream_activity: Option<std::sync::Arc<UpstreamActivity>>,
    /// 客户端断开后继续读上游的墙钟上限（`client_gone_drain`）。
    drain_budget: Duration,
    /// 下游已经走了（响应体被丢弃）。
    client_gone: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// 请求 ID：断流时写进流内错误帧（§18.2）。
    request_id: String,
    /// 图片端点：它的 usage 就挂在 `image_generation.completed` 上，不补终止帧。
    is_image: bool,
    /// 下游协议：补发的终止帧/错误帧要长成它认的样子。
    protocol: Protocol,
    /// 流式创建有状态资源（如 Gemini Interactions）的延迟登记上下文。
    pending_resource: Option<PendingStreamResource>,
}

/// 收到上游错误帧但尚未拿到真实用量时，短暂等待上游补发尾帧 `usage` 的上限。
///
/// 正常上游发完错误帧立刻关连接（0ms 结束）；若上游在紧随其后的 TCP 分块里补发真实
/// `usage`，这段短暂窗口能让「错误帧之前注入的用量帧」拿到真实用量而非估算，消除结果对
/// TCP 分块边界的依赖。超时后立刻按纯输入估算下发错误并收尾，绝不长期占用准入名额。
const POST_ERROR_USAGE_WAIT: Duration = Duration::from_millis(500);

/// 跑完整条上游流：边读边转发、边累计用量，读完后按结局结算（§26.3）。
async fn pump_upstream(pump: UpstreamPump) {
    let UpstreamPump {
        mut guard,
        mut upstream,
        sender,
        idle_timeout,
        keep_alive_interval,
        upstream_activity,
        drain_budget,
        client_gone,
        request_id,
        is_image,
        protocol,
        mut pending_resource,
    } = pump;
    let mut bytes_read = 0usize;
    let mut saw_error_frame = false;
    let usage_then_error = crate::protocol::needs_error_after_usage(protocol);
    let mut upstream_broken = false;
    let mut usage_injected = false;
    let mut mid_oversized_frame = false;
    let mut frame_buf = Vec::<u8>::new();
    // 暂存尚未拿到真实用量的错误帧及其等待截止时刻（及其后到达的尾帧），保证
    // 错误帧之前的用量帧不受 TCP 分块边界影响。
    let mut pending_error: Option<(axum::body::Bytes, tokio::time::Instant)> = None;
    let mut pending_after_error = Vec::<axum::body::Bytes>::new();
    // 下游走掉之后继续读的起点（None = 下游还在）。
    let mut gone_at: Option<tokio::time::Instant> = None;
    let mut last_real_activity = tokio::time::Instant::now();
    let mut last_downstream_write = tokio::time::Instant::now();
    let keep_alive_bytes = crate::gateway::stream::keep_alive_frame();
    'pump: loop {
        if gone_at.is_none() && client_gone.load(std::sync::atomic::Ordering::Relaxed) {
            gone_at = Some(tokio::time::Instant::now());
        }
        if let Some(start) = gone_at
            && (drain_budget.is_zero() || start.elapsed() >= drain_budget)
        {
            // 配置关闭了 drain，或已经读够久：按已读到的用量结算。
            break;
        }
        // 等待上限按阶段计算：
        //  * drain 阶段——断开后的剩余墙钟预算（默认 60 秒）；
        //  * 错误帧暂存等待尾帧 usage 阶段——最多等 POST_ERROR_USAGE_WAIT（500ms）；
        //  * 正常阶段——从"上次收到真实上游字节"起算的空闲超时（合成 `: keep-alive`
        //    心跳帧不刷新该时钟，彻底消除心跳抵消空闲超时造成的僵尸流）；
        //  * 图片流（idle_timeout == None）——客户端在线时不按 drain_budget 强切，
        //    防止 client_gone_drain=0 时首块即超时。
        let limit = match gone_at {
            Some(start) => Some(drain_budget.saturating_sub(start.elapsed())),
            None => match pending_error.as_ref() {
                Some((_, deadline)) => {
                    Some(deadline.saturating_duration_since(tokio::time::Instant::now()))
                }
                None => idle_timeout.map(|idle| {
                    let effective_last = upstream_activity
                        .as_ref()
                        .map(|a| last_real_activity.max(a.last_instant()))
                        .unwrap_or(last_real_activity);
                    idle.saturating_sub(effective_last.elapsed())
                }),
            },
        };
        // 首字前的早提交心跳阶段仍由上游包装流（`keep_alive_until_ready` /
        // `passthrough_stream_with_keepalive`）自行发送 `: keep-alive\n\n`；
        // 避免两个相同间隔的定时器竞争发出重复心跳。一旦首个语义事件到达
        // （或未走早提交路径），由这里接管流中静默期的 SSE 保活。
        let pre_content_keepalive_active = guard.settlement.as_ref().is_some_and(|s| {
            s.first_content
                .as_ref()
                .is_some_and(|clock| crate::gateway::stream::first_content(clock).is_none())
        });
        // 流中保活只在下游在线、无待发错误、未收尾、且不处于超长半帧直刷中间时生效；
        // 且必须严格早于 `limit`（空闲超时永远优先，绝不被心跳推迟）。
        let keepalive_wait = if gone_at.is_none()
            && pending_error.is_none()
            && !saw_error_frame
            && !mid_oversized_frame
            && !pre_content_keepalive_active
            && !guard.accounting.answer_completed()
        {
            keep_alive_interval
                .filter(|d| !d.is_zero())
                .map(|interval| interval.saturating_sub(last_downstream_write.elapsed()))
                .filter(|hb| limit.is_none_or(|idle| *hb < idle))
        } else {
            None
        };
        // 同时等「上游下一块」、「下游断开」和「流中保活」。三者都只等待、不消费数据，
        // 断开或保活分支胜出时不会吃掉任何上游字节。
        let next = tokio::select! {
            // biased：断开检测优先。上游一直返回"还没数据"时，普通 select 每次都
            // 随机挑分支，"断开"可能长时间轮不到——现场就是记录一直不落库。
            biased;
            _ = sender.closed(), if gone_at.is_none() => {
                gone_at = Some(tokio::time::Instant::now());
                // 断开这一刻上游写完了没有？写完了就是"下游读完才走"（正常完成），
                // 没写完才是真的 client_gone。
                guard.unfinished_at_disconnect = !guard.accounting.answer_completed();
                // 上游还没送出任何语义内容（没字节，或只有网关自己的心跳）：drain
                // 等不到用量，立刻结算（现场：首字百秒级的慢回答，客户端先放弃）。
                //
                // 判据不看 usage 有没有到：上游常常先把正文吐完、最后才补 usage——
                // 那正是要 drain 的情形。
                let heartbeat_only = guard.settlement.as_ref().is_some_and(|s| {
                    s.first_content
                        .as_ref()
                        .is_some_and(|clock| crate::gateway::stream::first_content(clock).is_none())
                });
                let nothing_coming = bytes_read == 0 || heartbeat_only;
                // 注意：这里是 select! 的分支体，`break` 只会跳出 select 内部块，
                // 必须用显式标志退出外层循环。
                if nothing_coming || settled_usage(&guard.accounting) {
                    break 'pump;
                }
                // 下游走了：剩下的只读不发，继续累计用量直到上游收尾或超时。
                continue 'pump;
            }
            next = async {
                match limit {
                    Some(wait) => tokio::time::timeout(wait, upstream.next()).await,
                    None => Ok(upstream.next().await),
                }
            } => match next {
                Ok(next) => next,
                Err(_) => {
                    // 已有明确的成功或失败结果时，连接迟迟不关不能改判超时。
                    // 仍在短暂等待尾帧用量的错误也由下方统一收尾。
                    if gone_at.is_none()
                        && (saw_error_frame
                            || (protocol == Protocol::OpenAiResponses && guard.accounting.answer_completed()))
                    {
                        break 'pump;
                    }
                    // 等待超时：正常阶段是上游卡住（upstream_timeout）；drain 阶段
                    // 是客户端早就走了、上游也安静了——那是 client_gone，不是超时。
                    guard.accounting.finish();
                    let ending = if gone_at.is_some() {
                        Ending::Aborted
                    } else {
                        Ending::Failed("upstream_timeout")
                    };
                    let frames = guard.settle(ending);
                    // Responses、Gemini 先交付用量，再报告超时。已转发的显式错误无需重复。
                    if gone_at.is_none() {
                        let send_timeout = usage_then_error || is_image || frames.is_empty();
                        if !is_image {
                            for frame in frames {
                                let _ = sender.send(UpstreamChunk::Data(frame)).await;
                            }
                        }
                        if send_timeout {
                            let _ = sender
                                .send(UpstreamChunk::Data(crate::protocol::stream_error(
                                    protocol,
                                    crate::gateway::error::ErrorCode::UpstreamTimeout,
                                    "上游流式响应长时间未返回数据，请重试",
                                    Some(&request_id),
                                )))
                                .await;
                        }
                    }
                    let _ = sender.send(UpstreamChunk::End).await;
                    return;
                }
            },
            _ = async {
                if let Some(wait) = keepalive_wait {
                    tokio::time::sleep(wait).await;
                }
            }, if keepalive_wait.is_some() => {
                // 直接向 `sender` 写入独立注释帧：绕过 `frame_buf`（即使里面正攒着
                // 半截未收全的 SSE 帧也不会被切开），且不刷新 `last_real_activity`
                // 与 `bytes_read`（绝不抵消 `stream_idle_timeout`，也不影响用量结算）。
                push(
                    &sender,
                    UpstreamChunk::Data(keep_alive_bytes.clone()),
                    &mut gone_at,
                    &mut last_downstream_write,
                )
                .await;
                continue 'pump;
            }
        };
        match next {
            Some(Ok(chunk)) => {
                // 空块（hyper 在等待上游时会吐）不算进展：否则 drain 会被无限
                // 续命，记录永远落不了库。
                if chunk.is_empty() {
                    continue 'pump;
                }
                // 只有真实上游字节才刷新空闲计时器；网关合成的 `: keep-alive\n\n`
                // 仅保活 CDN/下游连接，绝不给假死上游续命。
                if chunk != keep_alive_bytes {
                    last_real_activity = tokio::time::Instant::now();
                }
                bytes_read += chunk.len();
                guard.accounting.push(&chunk);
                // 下游走掉就转入 drain：剩下的字节照样读、照样累计，只是不再下发。
                if gone_at.is_none() && client_gone.load(std::sync::atomic::Ordering::Relaxed) {
                    gone_at = Some(tokio::time::Instant::now());
                }
                if gone_at.is_some() {
                    frame_buf.clear();
                    pending_error = None;
                    pending_after_error.clear();
                    // drain 只为拿用量：收尾与用量都到了就不再等上游关流。
                    if settled_usage(&guard.accounting) {
                        break;
                    }
                    continue;
                }
                // 错误帧之前先补一帧「只有 usage、没有终止信号」的用量帧：下游读到
                // 错误就停止解析后续帧，顺序反了用量永远进不了它的计费统计。
                //
                // 按完整 SSE 帧边界缓冲后再判定并转发：避免半帧提前下发，导致错误帧
                // 跨块到达时把用量帧插进半截 JSON 里破坏 SSE 格式；且遇到尚无真实
                // 用量的错误帧时先暂存等待短暂尾帧窗口，消除对 TCP 分块边界的依赖。
                for segment in chunk.split_inclusive(|b| *b == b'\n') {
                    if frame_buf.len().saturating_add(segment.len()) > 64 * 1024 * 1024 {
                        let flushed = std::mem::take(&mut frame_buf);
                        mid_oversized_frame = true;
                        push(
                            &sender,
                            UpstreamChunk::Data(axum::body::Bytes::from(flushed)),
                            &mut gone_at,
                            &mut last_downstream_write,
                        )
                        .await;
                    }
                    frame_buf.extend_from_slice(segment);
                    if crate::protocol::sse::find_frame_end(
                        &frame_buf,
                        frame_buf.len().saturating_sub(4),
                    )
                    .is_some()
                    {
                        mid_oversized_frame = false;
                        let raw_frame = axum::body::Bytes::from(std::mem::take(&mut frame_buf));
                        if pending_error.is_some() {
                            pending_after_error.push(raw_frame);
                            continue;
                        }
                        let parsed =
                            crate::protocol::sse::parse_frame(&String::from_utf8_lossy(&raw_frame));
                        if is_empty_responses_terminal(protocol, &guard.accounting, &parsed) {
                            // 这个空结果已按失败结算。不能先转发完成，再向客户端报错。
                            break 'pump;
                        }
                        if pending_resource.is_some()
                            && let Some(resource_id) =
                                crate::gateway::stream::extract_gemini_interaction_id(&parsed)
                            && let Some(pending) = pending_resource.take()
                        {
                            register_stream_resource(pending, resource_id).await;
                        }
                        if is_error_frame(&parsed) {
                            saw_error_frame = true;
                            let has_real_input =
                                guard.accounting.input_tokens().is_some_and(|n| n > 0);
                            if !usage_injected && !has_real_input {
                                pending_error = Some((
                                    raw_frame,
                                    tokio::time::Instant::now() + POST_ERROR_USAGE_WAIT,
                                ));
                                continue;
                            }
                            if !usage_injected && let Some(usage_frame) = guard.usage_only_frame() {
                                push(
                                    &sender,
                                    UpstreamChunk::Data(usage_frame),
                                    &mut gone_at,
                                    &mut last_downstream_write,
                                )
                                .await;
                                usage_injected = true;
                            }
                        }
                        push(
                            &sender,
                            UpstreamChunk::Data(raw_frame),
                            &mut gone_at,
                            &mut last_downstream_write,
                        )
                        .await;
                    }
                }
                // 暂存错误帧期间一旦收到了尾帧真实用量，立刻按「用量 → 错误 → 尾帧」刷出。
                if pending_error.is_some()
                    && guard.accounting.input_tokens().is_some_and(|n| n > 0)
                    && let Some((err_frame, _)) = pending_error.take()
                {
                    if !usage_injected && let Some(usage_frame) = guard.usage_only_frame() {
                        push(
                            &sender,
                            UpstreamChunk::Data(usage_frame),
                            &mut gone_at,
                            &mut last_downstream_write,
                        )
                        .await;
                        usage_injected = true;
                    }
                    push(
                        &sender,
                        UpstreamChunk::Data(err_frame),
                        &mut gone_at,
                        &mut last_downstream_write,
                    )
                    .await;
                    for trailing in pending_after_error.drain(..) {
                        push(
                            &sender,
                            UpstreamChunk::Data(trailing),
                            &mut gone_at,
                            &mut last_downstream_write,
                        )
                        .await;
                    }
                }
                // Responses 的终态已经带齐输入输出时，本批数据全部交付后即可结束。
                // 不等上游关连接。尚缺用量、正在补错误或仍有半帧时继续读。
                if protocol == Protocol::OpenAiResponses
                    && !saw_error_frame
                    && !mid_oversized_frame
                    && frame_buf.is_empty()
                    && guard.accounting.has_final_response_usage()
                {
                    break 'pump;
                }
            }
            // 上游断流与正常读完都走统一收尾：结算后先补计费/终止帧，最后才发
            // End。在这里直接发 End 会让下游提前收尾，把后面那些帧全吞掉。
            Some(Err(_)) => {
                upstream_broken = true;
                break;
            }
            None => break,
        }
    }
    // 末帧没有空行时，也要先得到完整的用量与结束状态，再决定是否下发。
    guard.accounting.finish();
    if !frame_buf.is_empty() {
        let raw_frame = axum::body::Bytes::from(std::mem::take(&mut frame_buf));
        if pending_error.is_some() {
            pending_after_error.push(raw_frame);
        } else {
            let parsed = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(&raw_frame));
            if pending_resource.is_some()
                && let Some(resource_id) =
                    crate::gateway::stream::extract_gemini_interaction_id(&parsed)
                && let Some(pending) = pending_resource.take()
            {
                register_stream_resource(pending, resource_id).await;
            }
            if is_error_frame(&parsed) {
                saw_error_frame = true;
                if gone_at.is_none()
                    && !usage_injected
                    && let Some(usage_frame) = guard.usage_only_frame()
                {
                    push(
                        &sender,
                        UpstreamChunk::Data(usage_frame),
                        &mut gone_at,
                        &mut last_downstream_write,
                    )
                    .await;
                    usage_injected = true;
                }
            }
            if gone_at.is_none()
                && !is_empty_responses_terminal(protocol, &guard.accounting, &parsed)
            {
                push(
                    &sender,
                    UpstreamChunk::Data(raw_frame),
                    &mut gone_at,
                    &mut last_downstream_write,
                )
                .await;
            }
        }
    }
    // 上游刚读完那一刻下游可能才断开：收尾前再看一眼，别把 client_gone 记成成功。
    if gone_at.is_none() && client_gone.load(std::sync::atomic::Ordering::Relaxed) {
        gone_at = Some(tokio::time::Instant::now());
    }
    // 若暂存了错误帧（尾帧未到或流在等待期内结束），在结算前按最终观测用量（或估算）刷出。
    if let Some((err_frame, _)) = pending_error.take()
        && gone_at.is_none()
    {
        if !usage_injected && let Some(usage_frame) = guard.usage_only_frame() {
            push(
                &sender,
                UpstreamChunk::Data(usage_frame),
                &mut gone_at,
                &mut last_downstream_write,
            )
            .await;
        }
        push(
            &sender,
            UpstreamChunk::Data(err_frame),
            &mut gone_at,
            &mut last_downstream_write,
        )
        .await;
        for trailing in pending_after_error.drain(..) {
            push(
                &sender,
                UpstreamChunk::Data(trailing),
                &mut gone_at,
                &mut last_downstream_write,
            )
            .await;
        }
    }

    // 结局：错误帧 > 客户端断开 > 上游错误 > 完整写完 > 其余断流。
    //
    // 客户端断开必须排在"写完"之前：这次回答在上游那边确实写完了，但驱动它的
    // 那个客户端已经走了，记录页要如实说这是一次 client_gone（§18.1），
    // 而不是绿色成功——否则「断开后 drain 回来的用量」会被误读成正常完成。
    let stream_code = guard
        .accounting
        .error_code()
        .unwrap_or(crate::gateway::error::ErrorCode::UpstreamProtocolError)
        .as_str();
    let ending = if saw_error_frame {
        Ending::Failed(stream_code)
    } else if gone_at.is_some() {
        Ending::Aborted
    } else if guard.accounting.error().is_some() || guard.accounting.is_empty_completion() {
        Ending::Failed(stream_code)
    } else if guard.accounting.answer_completed() {
        Ending::Completed
    } else {
        Ending::Failed("upstream_exhausted")
    };
    let frames = guard.settle(ending);
    // 客户端还在：仅在流未正常完成时（包括未完成的图片流）发出错误帧；
    // 已在显式错误前补过用量时，不再追加第二次计数或伪造成功事件。
    if gone_at.is_none() && saw_error_frame && protocol == Protocol::AnthropicMessages {
        // Messages 约定错误后仍需关闭消息，只发封尾标记。不得追加 end_turn 或重复用量。
        if !guard.accounting.answer_completed() {
            let stop = crate::protocol::anthropic::close_failed_message();
            let _ = sender.send(UpstreamChunk::Data(stop)).await;
        }
    } else if gone_at.is_none() && (!saw_error_frame || protocol == Protocol::OpenAiChat) {
        if usage_then_error && matches!(ending, Ending::Failed(_)) {
            let failure = if protocol == Protocol::OpenAiResponses
                && guard.accounting.is_empty_completion()
            {
                crate::gateway::error::ErrorCode::UpstreamProtocolError
            } else {
                crate::gateway::error::ErrorCode::UpstreamExhausted
            };
            for frame in frames {
                let _ = sender.send(UpstreamChunk::Data(frame)).await;
            }
            let _ = sender
                .send(UpstreamChunk::Data(crate::protocol::stream_error(
                    protocol,
                    failure,
                    "上游流式响应中断",
                    Some(&request_id),
                )))
                .await;
        } else {
            let needs_error_frame = (upstream_broken || is_image)
                && !saw_error_frame
                && !matches!(ending, Ending::Completed);
            if needs_error_frame {
                let _ = sender
                    .send(UpstreamChunk::Data(crate::protocol::stream_error(
                        protocol,
                        crate::gateway::error::ErrorCode::UpstreamExhausted,
                        "上游流式响应中断",
                        Some(&request_id),
                    )))
                    .await;
            }
            // **图片端点不补 Chat 形状终止帧**：图片流的 usage 就挂在 `image_generation.completed`
            // / `image_edit.completed` 事件上，再补一帧 Chat 形状的用量/收尾只会污染下游事件序列。
            if !is_image {
                for frame in frames {
                    let _ = sender.send(UpstreamChunk::Data(frame)).await;
                }
            }
        }
    }
    let _ = sender.send(UpstreamChunk::End).await;
}

/// 将流式事件中提取出的有状态资源 ID 持久化到 `upstream_resources`（失败仅记警告）。
async fn register_stream_resource(pending: PendingStreamResource, resource_id: String) {
    let now = crate::storage::now_unix();
    let row = crate::storage::store::UpstreamResourceRow {
        group_id: pending.group_id,
        kind: pending.kind.as_str().to_string(),
        resource_id: resource_id.clone(),
        account_id: pending.account_id,
        target_id: pending.target_id,
        key_digest: pending.key_digest,
        logical_model: pending.logical_model,
        upstream_model: pending.upstream_model,
        protocol: pending.protocol.as_str().to_string(),
        endpoint: pending.endpoint.as_str().to_string(),
        meta_json: None,
        created_at: now,
        expires_at: now.saturating_add(pending.kind.default_ttl_secs()),
    };
    if let Err(error) = pending.state.store.upsert_upstream_resource(&row).await {
        tracing::warn!(
            %error,
            request_id = pending.request_id,
            kind = pending.kind.as_str(),
            resource_id,
            "流式写入上游资源定位记录失败"
        );
    }
}

/// 收尾信号与输出用量都已到手：drain 再读也不会多出可计费的东西。
///
/// 只看收尾不够：Chat 的 `finish_reason` 在 usage 块之前。三个协议的最终输出
/// 用量都在收尾那一帧或其后（Anthropic 开场的 `output_tokens: 1` 早于收尾，
/// 那时 `answer_completed` 还是假）。
fn settled_usage(accounting: &StreamAccounting) -> bool {
    accounting.answer_completed() && accounting.output_tokens().is_some()
}

/// 同一个网络块可能包含多条事件，只拦截已经确认为空完成的那一帧。
fn is_empty_responses_terminal(
    protocol: Protocol,
    accounting: &StreamAccounting,
    frame: &crate::protocol::sse::Frame,
) -> bool {
    if protocol != Protocol::OpenAiResponses || !accounting.is_empty_completion() {
        return false;
    }
    match frame.event.as_deref() {
        Some(name) => name == "response.completed",
        None => serde_json::from_str::<Value>(&frame.data)
            .is_ok_and(|v| v["type"] == "response.completed"),
    }
}

/// 错误帧：裸 error 事件，或 Responses 的 `response.failed` / `response.error` /
/// `response.status == "failed"`（错误在 `response.error` 里，`frame_error` 认不出来）。
/// 后者漏判时用量帧就补不到错误之前，下游计 0。
fn is_error_frame(frame: &crate::protocol::sse::Frame) -> bool {
    crate::protocol::frame_error(frame).is_some()
        || matches!(
            frame.event.as_deref(),
            Some("response.failed" | "response.error")
        )
        || serde_json::from_str::<serde_json::Value>(&frame.data)
            .ok()
            .is_some_and(|v| {
                matches!(
                    v.get("type").and_then(|t| t.as_str()),
                    Some("response.failed" | "response.error")
                ) || v.pointer("/response/status").and_then(|t| t.as_str()) == Some("failed")
            })
}

/// 把一帧交给下游；发送失败说明下游已经走了，记下这个时刻。
///
/// 用**发送失败**而不是 channel 的 `is_closed()`：后者要等发送端真去写才发现，
/// 而上游还没吐新字节时我们根本不会写——断开就会被漏掉，结果 client_gone 被误记
/// 成成功。
async fn push(
    sender: &tokio::sync::mpsc::Sender<UpstreamChunk>,
    item: UpstreamChunk,
    gone_at: &mut Option<tokio::time::Instant>,
    last_write: &mut tokio::time::Instant,
) {
    if sender.send(item).await.is_err() {
        if gone_at.is_none() {
            *gone_at = Some(tokio::time::Instant::now());
        }
    } else {
        *last_write = tokio::time::Instant::now();
    }
}

/// 下游那一半：把 pump 送来的字节转出去，必要时剥掉没索取的 usage 帧。
fn downstream_stream(
    mut receiver: tokio::sync::mpsc::Receiver<UpstreamChunk>,
    strip_unrequested_usage: bool,
    client_gone: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> impl futures::Stream<Item = Result<axum::body::Bytes, axum::Error>> {
    async_stream::stream! {
        // 这个生成器被丢弃 = 客户端断开。置位后 pump 会继续读完上游（drain），
        // 再把这次请求记成 client_gone。
        let _gone = ClientGoneOnDrop(client_gone);
        let mut filter = crate::gateway::translate::UnrequestedUsageFilter::new(strip_unrequested_usage);
        while let Some(item) = receiver.recv().await {
            match item {
                UpstreamChunk::Data(chunk) => {
                    if strip_unrequested_usage {
                        let bytes = filter.push(&chunk);
                        if !bytes.is_empty() {
                            yield Ok::<_, axum::Error>(bytes);
                        }
                    } else {
                        yield Ok::<_, axum::Error>(chunk);
                    }
                }
                UpstreamChunk::End => break,

            }
        }
        if let Some(tail) = filter.finish() {
            yield Ok::<_, axum::Error>(tail);
        }
    }
}

/// 响应体被丢弃时把「客户端已断开」置位。
struct ClientGoneOnDrop(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for ClientGoneOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// 上游响应体的数据流类型。
type TokioUpstream =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Send>>;

/// 结算守卫：正常结束显式结算，客户端断开由 `Drop` 兜底。
struct SettlementGuard {
    settlement: Option<StreamSettlement>,
    accounting: StreamAccounting,
    /// 异常结束时补发终止帧用的（Responses 网关 ID、输入估算）。
    billing: Option<(Option<String>, u64)>,
    /// 下游断开时，上游的终止信号**还没**到（回答没写完）。
    ///
    /// 用来区分两种长得一样的流：上游写完、下游才走（正常完成，需求证）；
    /// 下游先走、我们替它把上游读完（client_gone，不能记成绿色成功）。
    unfinished_at_disconnect: bool,
}

impl SettlementGuard {
    fn recover_chat_finish_usage(&mut self) {
        let Some(settlement) = self.settlement.as_ref() else {
            return;
        };
        if matches!(
            settlement.protocol,
            Protocol::AnthropicMessages | Protocol::OpenAiResponses
        ) && !self.accounting.answer_completed()
            && let Some(report) = settlement.translation_report.as_ref()
            && let Ok(notes) = report.lock()
            && let Some(usage) = notes.chat_finish_usage
        {
            self.accounting.recover_chat_finish_usage(usage);
        }
    }

    /// 异常结束时交给下游计费的用量（上游 newapi 口径：缓存并入输入、不带缓存细分）。
    ///
    /// 上游没报输入时退回请求体估算（与 TPM 预留同一口径）；拿不到任何输入时
    /// 返回 None——没有可计费的量，补 0 反而是伪造。
    fn billed_usage(&self) -> Option<crate::protocol::canonical::Usage> {
        let (_, input_estimate) = self.billing.as_ref()?;
        let breakdown = crate::gateway::stream::billing_usage(
            self.accounting.usage_breakdown(),
            *input_estimate,
        );
        Some(crate::protocol::canonical::Usage {
            input: breakdown.input,
            output: breakdown.output,
            cache_read: None,
            cache_write: None,
            reasoning: breakdown.reasoning,
        })
        .filter(|usage| !usage.is_empty())
    }

    /// 错误帧之前补的一帧「只有 usage、没有终止信号」的用量帧。
    ///
    /// sub2api / newapi 读到错误事件就停止解析后续帧，但对任何带 usage 的帧都会
    /// 先累计用量。所以这帧不能带 finish_reason / message_stop / response.completed
    /// 之类的终止信号（否则下游提前收尾、看不到后面的错误），只带用量本身。
    fn usage_only_frame(&mut self) -> Option<axum::body::Bytes> {
        let prior = self.accounting.usage_breakdown();
        self.recover_chat_finish_usage();
        let settlement = self.settlement.as_ref()?;
        let (responses_id, _) = self.billing.as_ref()?;
        let mut usage = self.billed_usage()?;
        if self.accounting.message_started() {
            // 增量会沿用旧字段。异常结算已经把缓存并入总输入，必须撤销开场时
            // 单列的缓存，避免下游重复相加。未上报的字段仍留空。
            if usage.input.is_some() {
                usage.cache_read = prior.cache_read.map(|_| 0);
                usage.cache_write = prior.cache_write.map(|_| 0);
            }
            return Some(crate::protocol::anthropic::usage_update(&usage));
        }
        crate::protocol::usage_only_frame(settlement.protocol, usage, responses_id.clone())
    }

    /// 结算并返回异常结束时要补发给下游的计费帧（正常结束返回空）。
    ///
    /// 异常时下游可能按缺失用量估算。补帧沿用合并缓存与普通输入的计费口径。
    /// Responses 和 Gemini 的用量帧不附加成功信号，错误与正常完成不能同时出现。
    fn settle(&mut self, ending: Ending) -> Vec<axum::body::Bytes> {
        self.recover_chat_finish_usage();
        let Some(settlement) = self.settlement.take() else {
            return Vec::new();
        };
        self.accounting.finish();
        let empty_completion = self.accounting.is_empty_completion();
        let stream_code = self
            .accounting
            .error_code()
            .unwrap_or(crate::gateway::error::ErrorCode::UpstreamProtocolError)
            .as_str();
        // 上游把错误写进流里时，生成器是"正常结束"的；语义上必须算失败。
        let ending = match ending {
            Ending::Completed if self.accounting.error().is_some() || empty_completion => {
                Ending::Failed(stream_code)
            }
            // 客户端在收到伪 200 空完结帧后断开：不得升级为成功，统一按协议异常结算。
            Ending::Aborted if empty_completion && !self.unfinished_at_disconnect => {
                Ending::Failed("upstream_protocol_error")
            }
            // 客户端断开，但上游确认整轮回答已经写完：这次不是"掉线"。
            //
            // 判据是**断开那一刻**就已经收到了终止信号（`answer_completed`）。
            // 断开之后才由 drain 补收到的收尾不算——那种情况下驱动这次请求的客户端
            // 早就走了，记录页必须如实说 client_gone，否则「drain 回来的用量」会被
            // 误读成一次正常完成。
            Ending::Aborted
                if self.accounting.error().is_none()
                    && self.accounting.answer_completed()
                    && !self.unfinished_at_disconnect =>
            {
                Ending::Completed
            }
            other => other,
        };
        // 协议与网关 ID 先取出来：settlement 马上要被 move 进 settle_one。
        let protocol = settlement.protocol;
        let responses_id = self.billing.as_ref().and_then(|(id, _)| id.clone());
        let usage = self.billed_usage();
        let input_estimate = self.billing.as_ref().map(|(_, estimate)| *estimate);
        settle_one(settlement, ending, &self.accounting, input_estimate);
        // 空完结流上游已发出终止帧且输出为 0，不再补发重复的正常终止/用量帧。
        if empty_completion {
            return Vec::new();
        }
        // 正常收尾的流上游已经发过 usage，不重复补发。
        match (ending, usage) {
            (Ending::Completed, _) | (_, None) => Vec::new(),
            (Ending::Failed(_) | Ending::Aborted, Some(usage)) => {
                crate::protocol::failure_usage_frames(protocol, usage, responses_id)
            }
        }
    }
}

impl Drop for SettlementGuard {
    fn drop(&mut self) {
        // 客户端断开或任务被取消：不是上游的错，但状态链必须处理。
        // 连接已经没了，补发的终止帧无处可送，丢弃即可（结算照常落库）。
        let _ = self.settle(Ending::Aborted);
    }
}

fn settle_one(
    settlement: StreamSettlement,
    ending: Ending,
    accounting: &StreamAccounting,
    input_estimate: Option<u64>,
) {
    let finished = Instant::now();
    let attempt_elapsed = finished.saturating_duration_since(settlement.target_started);
    // 先把"用户等到内容"的时刻取出来：后面 settlement 会被部分移动，借不到字段。
    let observed = observed_first_content(&settlement);
    let usage = accounting.usage_tokens();
    let (outcome, diag_code) = match ending {
        Ending::Completed => (health::Outcome::Success, None),
        Ending::Failed("upstream_timeout") => (health::Outcome::Timeout, Some("upstream_timeout")),
        Ending::Failed("rate_limited") => (
            health::Outcome::RateLimited { retry_after: None },
            Some("rate_limited"),
        ),
        Ending::Failed(
            code @ ("cyber_policy"
            | "content_filtered"
            | "context_length_exceeded"
            | "session_unroutable"),
        ) => (health::Outcome::Neutral, Some(code)),
        Ending::Failed(code) => (health::Outcome::Fault, Some(code)),
        Ending::Aborted => (health::Outcome::Neutral, None),
    };
    if let Some(admission) = settlement.admission {
        admission.settle_with_diag(outcome, usage, diag_code, None);
    }
    // 流中途失败时解绑对话级粘性（仅当仍指向本目标），让客户立即重试时能够切到其他健康目标；
    // 若同时关联项目级软亲和键且仍指向该故障目标，也一并解除，避免 60 秒防抖窗口阻挡健康目标接管。
    // `context_length_exceeded` 属于输入自身超长，换目标不会解决，保留粘性。
    if matches!(ending, Ending::Failed(_)) && ending != Ending::Failed("context_length_exceeded") {
        if let Some(key) = &settlement.sticky_key
            && settlement
                .state
                .runtime
                .sticky
                .clear_if_target(key, &settlement.target_id)
        {
            tracing::info!(
                target = %settlement.target_id,
                error_code = ?ending.error_code(),
                "流中途异常结束，已自动解除该对话粘性绑定以便重试切号"
            );
        }
        if let Some(project_key) = &settlement.project_key {
            settlement
                .state
                .runtime
                .sticky
                .clear_if_target(project_key, &settlement.target_id);
        }
    }

    // 写完才断开的已在 `SettlementGuard::settle` 归为 Completed（§9.3 修订）；
    // 下游先走但 drain 拿到了完整收尾与输出用量的，不动可靠性（不是上游的错），
    // 仍以 `TimingOnly` 计入性能与缓存样本；真正中途断流的走 `Excluded`。
    let kind = match ending {
        Ending::Aborted
            if accounting.answer_completed() && accounting.output_tokens().is_some() =>
        {
            score::SampleKind::TimingOnly
        }
        Ending::Aborted => score::SampleKind::Excluded,
        Ending::Failed(
            "cyber_policy" | "content_filtered" | "context_length_exceeded" | "session_unroutable",
        ) => score::SampleKind::Excluded,
        Ending::Completed | Ending::Failed(_) => score::SampleKind::Rated,
    };
    if settlement.record.logical_model.is_some() {
        settlement.state.runtime.perf.observe(
            &settlement.target_id,
            settlement.dimension,
            &score::Sample {
                kind,
                success: kind != score::SampleKind::Rated || ending == Ending::Completed,
                // 目标总时长包含同目标的端点回退和档位重试。把这些时间
                // 归到该目标的首字等待，避免在计算生成速度时再次计入。
                first_token: observed.map(|wait| {
                    settlement
                        .step_started
                        .saturating_duration_since(settlement.target_started)
                        .saturating_add(wait)
                }),
                // 现在才是真正的"流结束时间"，不是首段提交时间。
                total: attempt_elapsed,
                output_tokens: accounting.output_tokens(),
                // 这次请求的缓存命中率：喂给评分，让"缓存亲和"成为可被选择的证据。
                // 字段缺失时是 `None`（上游没上报），绝不拿 0 冒充"没命中"。
                cache_hit: crate::gateway::stream::cache_hit_rate(accounting.usage_breakdown()),
                sticky_kept: settlement.record.sticky_kept == Some(true),
            },
            crate::storage::now_unix(),
        );
    }

    let mut record = settlement.record;
    let total_elapsed = finished.saturating_duration_since(settlement.request_started);
    record.duration_ms = total_elapsed.as_millis() as i64;
    // 记录保留末次投递的首字口径。计算持续速度时要配同一次投递的时长，
    // 不能从含排队和先前失败的完整请求耗时直接相减。
    //
    // 一个字节都没发出去时留空：不把"没等到"写成 0 毫秒（§6.6 的口径
    // 与用量一致——不知道就是不知道，绝不编造）。
    record.first_token_ms = observed.map(|value| value.as_millis() as i64);
    record.input_tokens = accounting.input_tokens().map(|value| value as i64);
    record.output_tokens = accounting.output_tokens().map(|value| value as i64);
    // 流式输出速度与非流式保持同一口径（output_tokens / 端到端总耗时），
    // 此前流式落库恒为 NULL，补齐后记录页与 SQL 审计可统一比对。
    record.output_tps = accounting.output_tokens().and_then(|tokens| {
        let secs = total_elapsed.as_secs_f64();
        (tokens > 0 && secs > 0.0).then_some(tokens as f64 / secs)
    });
    // Token 细分同样只有流结束才拿得到（§11.6）。
    let breakdown = accounting.usage_breakdown();
    record.cache_read_tokens = breakdown.cache_read.map(|value| value as i64);
    record.cache_write_tokens = breakdown.cache_write.map(|value| value as i64);
    record.reasoning_tokens = breakdown.reasoning.map(|value| value as i64);
    // 异常结束且上游没报用量时，记录页显示的是**下发给下游计费的那一份**估算：
    // 否则控制台永远是「未知 / 未知」，与下游实际扣费的用量对不上。正常结束或
    // 上游报了量时保持原样（绝不拿估算覆盖真实观测）。
    if matches!(ending, Ending::Failed(_))
        && record.input_tokens.is_none()
        && let Some(input_estimate) = input_estimate
    {
        let billed = crate::gateway::stream::billing_usage(breakdown, input_estimate);
        record.input_tokens = billed.input.map(|value| value as i64);
        record.output_tokens = billed.output.map(|value| value as i64);
    }
    // 结局写进 `error_code`：客户端断开记 `client_gone`，不再伪装成 200 成功
    // （§18.1、§24.1）。这是"这次为什么没有输入/输出"的第一手答案。
    if let Some(code) = ending.error_code() {
        record.error_code = Some(code.to_string());
    }
    // 收到首段时先记了一条 ok，流结束后才知道最后一次尝试的真实耗时和结局。
    // 保留上游已经发送的 HTTP 状态码、之前的重试和预算记录。
    if let Some(attempt) = record.attempts_detail.last_mut()
        && attempt.outcome == "ok"
        && attempt.target_id == record.target_id
    {
        attempt.duration_ms = finished
            .saturating_duration_since(settlement.step_started)
            .as_millis() as i64;
        if let Some(code) = ending.error_code() {
            attempt.outcome = match ending {
                Ending::Aborted => crate::gateway::error::CLIENT_GONE,
                _ => "failed",
            }
            .to_string();
            attempt.error_code = Some(code.to_string());
        }
    }
    // 把流中途记下的能力降级并进请求记录（§14.8）。去重后与发射阶段的
    // 降级合并，避免同一项出现两次。
    if let Some(report) = settlement.translation_report
        && let Ok(notes) = report.lock()
    {
        for capability in &notes.degraded {
            let already = record
                .degraded
                .as_deref()
                .is_some_and(|existing| existing.split(',').any(|item| item == capability));
            if already {
                continue;
            }
            record.degraded = Some(match record.degraded.take() {
                Some(existing) => format!("{existing},{capability}"),
                None => capability.clone(),
            });
        }
    }
    settlement.state.recorder.record(record);

    let Some(mut completion) = settlement.responses else {
        return;
    };
    if completion.pending.upstream_id.is_none()
        && let Some(slot) = &completion.delayed_upstream_id
        && let Ok(guard) = slot.lock()
        && let Some(id) = guard.as_ref()
    {
        completion.pending.upstream_id = Some(id.clone());
    }
    // 客户端断开要分两种：上游的最终对象已经完整送达（正文早就吐完，只是
    // 下游没等到收尾就关了连接），这次回答其实是完整的——删掉状态链会让
    // 用户下一次引用凭空得到 `response_state_expired`。只有真的没有最终对象
    // 时才删除：宁可由后续引用报过期，也不能保存残缺历史（§15.2）。
    let finished = match ending {
        Ending::Failed(_) => None,
        Ending::Completed | Ending::Aborted => accounting.finished_response(),
    };
    match finished {
        Some(finished) => {
            responses::record_state(
                &completion.state,
                &completion.chain,
                completion.pending,
                &completion.entry_body,
                Some(finished),
                completion.retention_days,
                responses::Durability::FinishStream,
            );
        }
        // 流失败、或者断开时连最终对象都没等到：删除骨架状态，后续引用会得到
        // 明确的过期错误，而不是缺了助手轮次却继续发送（§15.2）。
        None => delete_state(completion),
    }
}

/// 原始/二进制/非 SSE 流式响应的统一结算（MP4/MP3/JSONL/非 SSE Gemini JSON 数组流）。
///
/// 与 [`settle_stream`] 的核心区别：
/// - **零 JSON 解析、零 SSE 切帧、零合成错误帧注入**，确保二进制视频/音频/JSONL/JSON 数组字节原样直通；
/// - 仍按块施加可选 `idle_timeout`、记录首字节时间（TTFB），并在正常 EOF、传输错误、超时或客户端提前
///   断开（Drop）时恰好结算一次健康度、准入释放、性能观测与请求记录。
pub fn settle_raw_stream(response: Response, settlement: StreamSettlement) -> Response {
    let (parts, body) = response.into_parts();
    let idle_timeout = settlement.idle_timeout;
    let sniff_gemini_json_usage = settlement.protocol == Protocol::Gemini;
    let expected_len = parts
        .headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok());
    let mut guard = RawSettlementGuard {
        settlement: Some(settlement),
        expected_len,
        bytes_sent: 0,
        gemini_usage: sniff_gemini_json_usage.then(GeminiJsonArrayUsageSniffer::new),
    };
    let stream = async_stream::stream! {
        let mut input = body.into_data_stream();
        let mut last_progress = tokio::time::Instant::now();
        loop {
            let next = match idle_timeout {
                Some(wait) => match tokio::time::timeout(
                    wait.saturating_sub(last_progress.elapsed()),
                    input.next(),
                )
                .await
                {
                    Ok(item) => item,
                    Err(_) => {
                        guard.settle(Ending::Failed("upstream_timeout"));
                        yield Err::<axum::body::Bytes, axum::Error>(axum::Error::new(
                            std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "upstream raw stream idle timeout",
                            ),
                        ));
                        return;
                    }
                },
                None => input.next().await,
            };
            match next {
                Some(Ok(chunk)) => {
                    if !chunk.is_empty() {
                        last_progress = tokio::time::Instant::now();
                        guard.mark_first_byte();
                        guard.record_bytes(chunk.len() as u64);
                        guard.observe_chunk(&chunk);
                    }
                    yield Ok(chunk);
                }
                Some(Err(err)) => {
                    guard.settle(Ending::Failed("upstream_exhausted"));
                    yield Err(err);
                    return;
                }
                None => {
                    guard.settle(Ending::Completed);
                    return;
                }
            }
        }
    };
    Response::from_parts(parts, Body::from_stream(stream))
}

struct RawSettlementGuard {
    settlement: Option<StreamSettlement>,
    expected_len: Option<u64>,
    bytes_sent: u64,
    gemini_usage: Option<GeminiJsonArrayUsageSniffer>,
}

impl RawSettlementGuard {
    fn mark_first_byte(&mut self) {
        if let Some(settlement) = self.settlement.as_mut()
            && settlement.first_byte.is_none()
        {
            settlement.first_byte = Some(settlement.step_started.elapsed());
        }
    }

    fn record_bytes(&mut self, len: u64) {
        self.bytes_sent = self.bytes_sent.saturating_add(len);
    }

    fn observe_chunk(&mut self, chunk: &[u8]) {
        if let Some(sniffer) = self.gemini_usage.as_mut() {
            sniffer.push(chunk);
        }
    }

    fn settle(&mut self, ending: Ending) {
        let Some(settlement) = self.settlement.take() else {
            return;
        };
        let input_estimate = settlement.billing.as_ref().map(|ctx| {
            crate::gateway::passthrough::estimate_input_tokens(
                ctx.endpoint,
                ctx.request_bytes,
                &ctx.body,
                ctx.raw.as_ref(),
            )
        });
        let mut accounting = StreamAccounting::new(settlement.protocol);
        if let Some(mut sniffer) = self.gemini_usage.take() {
            sniffer.finish_into(&mut accounting);
        }
        settle_one(settlement, ending, &accounting, input_estimate);
    }
}

/// 面向非 SSE Gemini JSON 数组流（无 `alt=sse` 的 `:streamGenerateContent`）的有界用量提取器。
///
/// 不改动任何转发字节，仅在最多 64 KiB 的滑动尾窗里增量提取 `"usageMetadata": {...}` 对象，
/// 实时合入 [`StreamAccounting`]（O(1) 内存，不堆积历史快照），兼容任意分块切分。
struct GeminiJsonArrayUsageSniffer {
    window: Vec<u8>,
    accounting: StreamAccounting,
}

impl GeminiJsonArrayUsageSniffer {
    const MAX_WINDOW_BYTES: usize = 64 * 1024;
    const NEEDLE: &'static [u8] = b"\"usageMetadata\"";

    fn new() -> Self {
        Self {
            window: Vec::new(),
            accounting: StreamAccounting::new(Protocol::Gemini),
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        self.window.extend_from_slice(chunk);
        self.drain_complete_objects();
        if self.window.len() > Self::MAX_WINDOW_BYTES {
            let keep = Self::MAX_WINDOW_BYTES;
            let drop_len = self.window.len() - keep;
            self.window.drain(..drop_len);
        }
    }

    fn drain_complete_objects(&mut self) {
        let mut cursor = 0usize;
        while let Some(rel) = find_bytes(&self.window[cursor..], Self::NEEDLE) {
            let key_start = cursor + rel;
            let mut pos = key_start + Self::NEEDLE.len();
            while pos < self.window.len() && self.window[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos >= self.window.len() {
                if key_start > 0 {
                    self.window.drain(..key_start);
                }
                return;
            }
            if self.window[pos] != b':' {
                cursor = pos;
                continue;
            }
            pos += 1;
            while pos < self.window.len() && self.window[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos >= self.window.len() {
                if key_start > 0 {
                    self.window.drain(..key_start);
                }
                return;
            }
            if self.window[pos] != b'{' {
                cursor = pos + 1;
                continue;
            }
            let Some(obj_end) = find_balanced_json_object(&self.window, pos) else {
                // 该对象尚未收完，保留从 key_start 开始的后缀等下一块到达。
                if key_start > 0 {
                    self.window.drain(..key_start);
                }
                return;
            };
            if let Ok(meta) =
                serde_json::from_slice::<serde_json::Value>(&self.window[pos..obj_end])
            {
                self.accounting.absorb_gemini_usage_metadata(&meta);
            }
            cursor = obj_end;
        }
        if cursor > 0 {
            self.window.drain(..cursor);
        } else if self.window.len() > Self::NEEDLE.len() * 2 {
            // 没有命中 key 时只需保留尾部一小段防止 `"usageMetadata"` 跨块被切开。
            let keep = Self::NEEDLE.len();
            let drop_len = self.window.len() - keep;
            self.window.drain(..drop_len);
        }
    }

    fn finish_into(&mut self, accounting: &mut StreamAccounting) {
        self.drain_complete_objects();
        *accounting = std::mem::replace(
            &mut self.accounting,
            StreamAccounting::new(Protocol::Gemini),
        );
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn find_balanced_json_object(buf: &[u8], start: usize) -> Option<usize> {
    if buf.get(start) != Some(&b'{') {
        return None;
    }
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for (offset, &b) in buf[start..].iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' => depth += 1,
            b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(start + offset + 1);
                }
            }
            _ => {}
        }
    }
    None
}

impl Drop for RawSettlementGuard {
    fn drop(&mut self) {
        // 携带 Content-Length 时，hyper 发完最后一个字节后会立刻丢弃 Body 流而不再
        // 多 poll 一次 None；已足额送完预期字节时应按正常完成结算，而非误记 client_gone。
        let ending = if self
            .expected_len
            .is_some_and(|expected| self.bytes_sent >= expected)
        {
            Ending::Completed
        } else {
            Ending::Aborted
        };
        self.settle(ending);
    }
}

/// 删除一条不再可信的状态链记录；失败只记日志。
fn delete_state(completion: ResponsesCompletion) {
    let state = completion.state.clone();
    let gateway_id = completion.pending.gateway_id.clone();
    let group_id = completion.chain.group_id.clone();
    responses::forget_pending(&group_id, &gateway_id);
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        if let Err(error) = state
            .store
            .delete_response_state(&gateway_id, &group_id)
            .await
        {
            tracing::warn!(%error, "删除失效的 Responses 状态失败");
        }
    });
}
