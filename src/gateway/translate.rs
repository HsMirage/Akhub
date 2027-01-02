//! 跨协议的响应转换与流式转发（§14.5、§13.4）。
//!
//! 同协议路径不经过这里：那条路上字节原样转发，一次都不重新编码。只有上游
//! 端点与下游协议不同时，才需要把上游的事件流解析成中间事件、再按下游协议
//! 重新发射。
//!
//! **切换边界的判据换成了中间事件**：`message_start`、`response.created`、
//! 只有 role 的首块都不是语义内容，此时上游还没产生成本，明确的错误仍可换
//! 目标；一旦出现文本、思考或工具参数增量就禁止拼接第二个上游。

use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use futures::StreamExt as _;

use crate::domain::Protocol;
use crate::gateway::error::ErrorCode;
use crate::gateway::stream;
use crate::protocol::{self, sse};

/// 放弃嗅探前最多缓冲多少字节。
///
/// 触顶后直接提交：宁可失去切换机会，也不能让一个只发注释的代理吃光内存。
/// 与 [`stream::MAX_SNIFF_BYTES`] 保持一致，避免跨协议 Responses 大前缀在
/// `response.failed` 到达前提前提交。
const MAX_BUFFER_BYTES: usize = 512 * 1024;

/// 完整 Responses 事件可能包含最终输出，但未结束的帧不能无限占用内存。
const MAX_RESPONSE_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// 一次已提交的流式响应。
pub struct Committed {
    pub body: Body,
    /// 首个语义事件的延迟，用于评分；已计量但未产出语义内容即失败时为 `None`。
    pub first_token: Option<Duration>,
}

/// 转换失败的原因，由调用方决定是否切换目标。
#[derive(Debug)]
pub struct Failure {
    pub code: ErrorCode,
    pub message: String,
    /// 提交前 SSE 错误帧的原始 `data` 字节，供上层按完整消息重新分类。
    pub raw_error_data: Option<Vec<u8>>,
    /// 提交前 SSE 错误帧提取出的错误摘要文案（不含账号前缀）。
    pub raw_message: Option<String>,
}

impl Failure {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            raw_error_data: None,
            raw_message: None,
        }
    }
}

/// 按真实上游字节计时。协议转换可能暂存并行参数，不能用下游多久没有
/// 收到转换结果判断空闲。空字节和网关合成的保活均不能重置期限。
async fn read_upstream_chunk(
    response: &mut reqwest::Response,
    idle_timeout: Option<Duration>,
) -> Result<Option<Bytes>, ErrorCode> {
    let read = async {
        loop {
            match response.chunk().await {
                Ok(Some(bytes)) if bytes.is_empty() => continue,
                result => return result,
            }
        }
    };
    let next = match idle_timeout {
        Some(idle) => tokio::time::timeout(idle, read)
            .await
            .map_err(|_| ErrorCode::UpstreamTimeout)?,
        None => read.await,
    };
    next.map_err(|e| {
        if e.is_timeout() {
            ErrorCode::UpstreamTimeout
        } else {
            ErrorCode::UpstreamExhausted
        }
    })
}

/// 读取上游流，转换成下游协议后提交。
///
/// 在第一个语义事件之前返回 `Err` 表示"还没花钱，可以换目标"；一旦提交，
/// 后续错误只能按下游协议发一个终止错误事件（§13.4）。
pub async fn commit_stream(request: StreamRequest<'_>) -> Result<Committed, Failure> {
    let StreamRequest {
        upstream,
        downstream,
        include_usage,
        account,
        mut response,
        responses_id,
        request_id,
        report,
        redactor,
        idle_timeout,
    } = request;
    let started = Instant::now();
    let mut reader = sse::FrameReader::new();
    let mut parser = protocol::StreamParser::new(upstream);
    let metered_responses_id = responses_id.clone();
    let mut emitter = protocol::StreamEmitter::new(downstream, include_usage, responses_id);
    let mut prefix: Vec<Bytes> = Vec::new();
    let mut deferred_non_semantic: Vec<Bytes> = Vec::new();
    let mut buffered = 0usize;
    let mut response_started = false;
    let mut anthropic_started = false;
    let mut seen_usage = protocol::canonical::Usage::default();
    let mut seen_total: Option<u64> = None;
    let owned_request_id = request_id.to_string();

    loop {
        let chunk = match read_upstream_chunk(&mut response, idle_timeout).await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => {
                // EOF 前先解析未以空行结尾的残留末帧，避免漏判已计量失败或丢掉合法终态。
                if let Some(last) = reader.finish() {
                    if upstream == Protocol::OpenAiResponses {
                        observe_responses_frame(
                            &last,
                            &mut response_started,
                            &mut seen_usage,
                            &mut seen_total,
                        );
                    }
                    if let Some((code, message)) = frame_error_classified(&last) {
                        if response_started {
                            return Ok(Committed {
                                first_token: None,
                                body: metered_failure_body(MeteredFailureStream {
                                    downstream,
                                    responses_id: metered_responses_id,
                                    anthropic_started,
                                    prefix,
                                    seen_usage,
                                    seen_total,
                                    code,
                                    message: format!("上游流式响应报错：{message}"),
                                    request_id: owned_request_id,
                                    trailing: None,
                                }),
                            });
                        }
                        return Err(Failure {
                            code,
                            message: format!("账号「{account}」的流式响应报错：{message}"),
                            raw_error_data: (!last.data.is_empty()).then(|| last.data.into_bytes()),
                            raw_message: Some(message),
                        });
                    }
                    if !last.is_done_marker() {
                        let mut committed = false;
                        let mut saw_done = false;
                        for event in parse_recorded(&mut parser, &last, &report) {
                            if !committed && is_commit_event(&event) {
                                committed = true;
                                ensure_anthropic_started(
                                    downstream,
                                    &mut anthropic_started,
                                    &mut emitter,
                                    &mut prefix,
                                    &deferred_non_semantic,
                                );
                                for emitted in deferred_non_semantic.drain(..) {
                                    if emitted.starts_with(b"event: message_start") {
                                        anthropic_started = true;
                                    }
                                    prefix.push(emitted);
                                }
                            }
                            if matches!(event, protocol::canonical::Event::Done) {
                                saw_done = true;
                            }
                            let defer = !committed
                                && matches!(
                                    event,
                                    protocol::canonical::Event::Usage(_)
                                        | protocol::canonical::Event::Finish { .. }
                                        | protocol::canonical::Event::Done
                                );
                            for emitted in emitter.push(&event) {
                                if defer {
                                    deferred_non_semantic.push(emitted);
                                } else {
                                    if emitted.starts_with(b"event: message_start") {
                                        anthropic_started = true;
                                    }
                                    prefix.push(emitted);
                                }
                            }
                        }
                        if committed {
                            return Ok(Committed {
                                first_token: Some(started.elapsed()),
                                body: continue_stream(StreamPlumbing {
                                    prefix,
                                    report,
                                    pending: Vec::new(),
                                    already_done: saw_done,
                                    idle_timeout,
                                    reader,
                                    parser,
                                    emitter,
                                    response,
                                    account,
                                    request_id,
                                    redactor,
                                }),
                            });
                        }
                    }
                }
                let message = format!("账号「{account}」的流式响应在产生内容前就结束");
                if response_started {
                    return Ok(Committed {
                        first_token: None,
                        body: metered_failure_body(MeteredFailureStream {
                            downstream,
                            responses_id: metered_responses_id,
                            anthropic_started,
                            prefix,
                            seen_usage,
                            seen_total,
                            code: ErrorCode::UpstreamProtocolError,
                            message: "上游流式响应在产生内容前就结束".into(),
                            request_id: owned_request_id,
                            trailing: None,
                        }),
                    });
                }
                return Err(Failure::new(ErrorCode::UpstreamProtocolError, message));
            }
            Err(code) => {
                let reason = if code == ErrorCode::UpstreamTimeout {
                    "在首个语义内容前空闲超时"
                } else {
                    "中断"
                };
                if response_started {
                    return Ok(Committed {
                        first_token: None,
                        body: metered_failure_body(MeteredFailureStream {
                            downstream,
                            responses_id: metered_responses_id,
                            anthropic_started,
                            prefix,
                            seen_usage,
                            seen_total,
                            code,
                            message: format!("上游流式响应{reason}"),
                            request_id: owned_request_id,
                            trailing: None,
                        }),
                    });
                }
                return Err(Failure::new(
                    code,
                    format!("账号「{account}」的流式响应{reason}"),
                ));
            }
        };

        buffered += chunk.len();
        // 单帧超限说明上游不是在发 SSE。提交之前发现就还能换目标（§13.2）。
        if let Some(reason) = reader.overflow() {
            if response_started {
                return Ok(Committed {
                    first_token: None,
                    body: metered_failure_body(MeteredFailureStream {
                        downstream,
                        responses_id: metered_responses_id,
                        anthropic_started,
                        prefix,
                        seen_usage,
                        seen_total,
                        code: ErrorCode::UpstreamProtocolError,
                        message: reason.to_string(),
                        request_id: owned_request_id,
                        trailing: None,
                    }),
                });
            }
            return Err(Failure::new(ErrorCode::UpstreamProtocolError, reason));
        }
        let mut frames = reader.push(&chunk).into_iter();
        while let Some(frame) = frames.next() {
            if upstream == Protocol::OpenAiResponses {
                observe_responses_frame(
                    &frame,
                    &mut response_started,
                    &mut seen_usage,
                    &mut seen_total,
                );
            }
            if let Some((code, message)) = frame_error_classified(&frame) {
                let pending: Vec<sse::Frame> = frames.collect();
                if upstream == Protocol::OpenAiResponses {
                    for tail in &pending {
                        observe_responses_frame(
                            tail,
                            &mut response_started,
                            &mut seen_usage,
                            &mut seen_total,
                        );
                    }
                    // 仅在尚未发现进度时消费残留尾帧；若已发现进度则保留分片缓冲供尾随等待续读。
                    if !response_started && let Some(tail) = reader.finish() {
                        observe_responses_frame(
                            &tail,
                            &mut response_started,
                            &mut seen_usage,
                            &mut seen_total,
                        );
                    }
                }
                if response_started {
                    let trailing_pending = if upstream == Protocol::OpenAiResponses {
                        Vec::new()
                    } else {
                        pending
                    };
                    return Ok(Committed {
                        first_token: None,
                        body: metered_failure_body(MeteredFailureStream {
                            downstream,
                            responses_id: metered_responses_id,
                            anthropic_started,
                            prefix,
                            seen_usage,
                            seen_total,
                            code,
                            message: format!("上游流式响应报错：{message}"),
                            request_id: owned_request_id,
                            trailing: Some((reader, response, trailing_pending)),
                        }),
                    });
                }
                return Err(Failure {
                    code,
                    message: format!("账号「{account}」的流式响应报错：{message}"),
                    raw_error_data: (!frame.data.is_empty()).then(|| frame.data.into_bytes()),
                    raw_message: Some(message),
                });
            }
            let mut committed = false;
            let mut saw_done = false;
            for event in parse_recorded(&mut parser, &frame, &report) {
                if !committed && is_commit_event(&event) {
                    committed = true;
                    ensure_anthropic_started(
                        downstream,
                        &mut anthropic_started,
                        &mut emitter,
                        &mut prefix,
                        &deferred_non_semantic,
                    );
                    // 在发射提交事件之前先排空已暂存的开场/用量帧，保持事件顺序合法。
                    for emitted in deferred_non_semantic.drain(..) {
                        if emitted.starts_with(b"event: message_start") {
                            anthropic_started = true;
                        }
                        prefix.push(emitted);
                    }
                }
                if matches!(event, protocol::canonical::Event::Done) {
                    saw_done = true;
                }
                // 未确认语义提交前暂存 Usage/Finish/Done，防止空完成响应把成功终态放进失败前缀。
                let defer = !committed
                    && matches!(
                        event,
                        protocol::canonical::Event::Usage(_)
                            | protocol::canonical::Event::Finish { .. }
                            | protocol::canonical::Event::Done
                    );
                for emitted in emitter.push(&event) {
                    if defer {
                        deferred_non_semantic.push(emitted);
                    } else {
                        if emitted.starts_with(b"event: message_start") {
                            anthropic_started = true;
                        }
                        prefix.push(emitted);
                    }
                }
            }
            if committed {
                // 同一块里还没处理的帧必须一起交出去，否则它们连同上游已经
                // 生成的内容一起消失。
                let pending: Vec<sse::Frame> = frames.collect();
                return Ok(Committed {
                    first_token: Some(started.elapsed()),
                    body: continue_stream(StreamPlumbing {
                        prefix,
                        report,
                        pending,
                        already_done: saw_done,
                        idle_timeout,
                        reader,
                        parser,
                        emitter,
                        response,
                        account,
                        request_id,
                        redactor,
                    }),
                });
            }
            if saw_done {
                if upstream == Protocol::OpenAiResponses {
                    // 返回前先扫描同块剩余帧及残留尾帧，防止非标准顺序补报的正用量被当成未计量失败重试。
                    for tail in frames {
                        observe_responses_frame(
                            &tail,
                            &mut response_started,
                            &mut seen_usage,
                            &mut seen_total,
                        );
                    }
                    if let Some(tail) = reader.finish() {
                        observe_responses_frame(
                            &tail,
                            &mut response_started,
                            &mut seen_usage,
                            &mut seen_total,
                        );
                    }
                }
                if response_started {
                    return Ok(Committed {
                        first_token: None,
                        body: metered_failure_body(MeteredFailureStream {
                            downstream,
                            responses_id: metered_responses_id,
                            anthropic_started,
                            prefix,
                            seen_usage,
                            seen_total,
                            code: ErrorCode::UpstreamProtocolError,
                            message: "上游流式响应在产生内容前就结束".into(),
                            request_id: owned_request_id,
                            trailing: None,
                        }),
                    });
                }
                return Err(Failure::new(
                    ErrorCode::UpstreamProtocolError,
                    format!("账号「{account}」的流式响应在产生内容前就结束"),
                ));
            }
        }

        if buffered >= MAX_BUFFER_BYTES {
            for emitted in deferred_non_semantic.drain(..) {
                prefix.push(emitted);
            }
            return Ok(Committed {
                first_token: Some(started.elapsed()),
                body: continue_stream(StreamPlumbing {
                    prefix,
                    report,
                    pending: Vec::new(),
                    already_done: false,
                    idle_timeout,
                    reader,
                    parser,
                    emitter,
                    response,
                    account,
                    request_id,
                    redactor,
                }),
            });
        }
    }
}

struct MeteredFailureStream {
    downstream: Protocol,
    responses_id: Option<String>,
    anthropic_started: bool,
    prefix: Vec<Bytes>,
    seen_usage: protocol::canonical::Usage,
    seen_total: Option<u64>,
    code: ErrorCode,
    message: String,
    request_id: String,
    trailing: Option<(sse::FrameReader, reqwest::Response, Vec<sse::Frame>)>,
}

/// Anthropic 下游在尚未发出 `message_start` 时先补发一次最小起始事件，确保完整帧与 EOF 路径顺序合法。
fn ensure_anthropic_started(
    downstream: Protocol,
    anthropic_started: &mut bool,
    emitter: &mut protocol::StreamEmitter,
    prefix: &mut Vec<Bytes>,
    deferred: &[Bytes],
) {
    if downstream == Protocol::AnthropicMessages
        && !*anthropic_started
        && !deferred
            .iter()
            .any(|bytes| bytes.starts_with(b"event: message_start"))
    {
        for start_bytes in emitter.push(&protocol::canonical::Event::Start {
            id: String::new(),
            model: String::new(),
        }) {
            prefix.push(start_bytes);
        }
        *anthropic_started = true;
    }
}

/// 语义内容或合法空终态均可直接向客户端提交，避免被误判为损坏流或换线重试。
fn is_commit_event(event: &protocol::canonical::Event) -> bool {
    event.is_semantic()
        || matches!(
            event,
            protocol::canonical::Event::Finish {
                stop: protocol::canonical::StopReason::Refusal
                    | protocol::canonical::StopReason::MaxTokens
                    | protocol::canonical::StopReason::ContentFilter,
                ..
            }
        )
}

fn observe_responses_frame(
    frame: &sse::Frame,
    response_started: &mut bool,
    seen_usage: &mut protocol::canonical::Usage,
    seen_total: &mut Option<u64>,
) {
    if !frame.data.is_empty()
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(&frame.data)
    {
        if stream::response_frame_has_progress(&value) {
            *response_started = true;
        }
        merge_responses_usage(seen_usage, &value);
        *seen_total = extract_responses_total_tokens(&value).or(*seen_total);
    }
}

/// 按顶层 → 嵌套非空顺序合并 Responses 用量，跳过 `null` / `{}` / 无有效计数占位。
fn merge_responses_usage(target: &mut protocol::canonical::Usage, value: &serde_json::Value) {
    for candidate in [value.get("usage"), value.pointer("/response/usage")]
        .into_iter()
        .flatten()
    {
        if !candidate.is_object() {
            continue;
        }
        let parsed = protocol::openai_chat::parse_usage(Some(candidate));
        let reports_cache = protocol::reports_cache_read(candidate);
        if parsed.input.is_none()
            && parsed.output.is_none()
            && parsed.cache_read.is_none()
            && parsed.reasoning.is_none()
            && !reports_cache
        {
            continue;
        }
        target.input = parsed.input.or(target.input);
        target.output = parsed.output.or(target.output);
        if reports_cache {
            target.cache_read = parsed.cache_read;
        }
        target.cache_read = protocol::checked_cache_read(target.input, target.cache_read);
        target.reasoning = parsed.reasoning.or(target.reasoning);
    }
}

/// 按下游协议构造仅含 `total_tokens` 的用量帧，绝不据此推算输入或输出分项。
/// Messages 下游尚未开始时先补发最小 `message_start`（`usage: {}`），确保事件顺序合法。
fn total_tokens_only_frames(
    downstream: Protocol,
    total: u64,
    responses_id: Option<&str>,
    anthropic_started: &mut bool,
) -> Vec<Bytes> {
    match downstream {
        Protocol::OpenAiChat => {
            let value = serde_json::json!({
                "id": "",
                "object": "chat.completion.chunk",
                "created": 0,
                "model": "",
                "choices": [],
                "usage": { "total_tokens": total },
            });
            vec![sse::format_frame(None, &value.to_string())]
        }
        Protocol::AnthropicMessages => {
            let mut frames = Vec::new();
            if !*anthropic_started {
                let start = serde_json::json!({
                    "type": "message_start",
                    "message": {
                        "id": "",
                        "type": "message",
                        "role": "assistant",
                        "model": "",
                        "content": [],
                        "stop_reason": serde_json::Value::Null,
                        "usage": {},
                    },
                });
                frames.push(sse::format_frame(Some("message_start"), &start.to_string()));
                *anthropic_started = true;
            }
            let delta = serde_json::json!({
                "type": "message_delta",
                "delta": { "stop_reason": null, "stop_sequence": null },
                "usage": { "total_tokens": total },
            });
            frames.push(sse::format_frame(Some("message_delta"), &delta.to_string()));
            frames
        }
        Protocol::OpenAiResponses => {
            let value = serde_json::json!({
                "type": "response.in_progress",
                "response": {
                    "id": responses_id.unwrap_or_default(),
                    "object": "response",
                    "status": "in_progress",
                    "output": [],
                    "usage": { "total_tokens": total },
                },
            });
            vec![sse::format_frame(
                Some("response.in_progress"),
                &value.to_string(),
            )]
        }
        Protocol::Gemini => {
            let value = serde_json::json!({
                "candidates": [],
                "usageMetadata": { "totalTokenCount": total },
            });
            vec![sse::format_frame(None, &value.to_string())]
        }
    }
}

/// 跨协议转换提交前上游已计量或已产生成本时，限时读取尾随用量再输出用量明细与错误帧。
fn metered_failure_body(state: MeteredFailureStream) -> Body {
    let MeteredFailureStream {
        downstream,
        responses_id,
        mut anthropic_started,
        prefix,
        mut seen_usage,
        mut seen_total,
        code,
        message,
        request_id,
        trailing,
    } = state;
    let stream = async_stream::stream! {
        for chunk in prefix {
            yield Ok::<Bytes, std::io::Error>(chunk);
        }
        let mut emitted_usage = protocol::canonical::Usage::default();
        let mut emitted_total: Option<u64> = None;
        if let Some((mut reader, mut resp, pending)) = trailing {
            for frame in pending {
                if !frame.data.is_empty()
                    && let Ok(value) = serde_json::from_str::<serde_json::Value>(&frame.data)
                {
                    merge_responses_usage(&mut seen_usage, &value);
                    seen_total = extract_responses_total_tokens(&value).or(seen_total);
                }
            }
            // 在进入尾随用量等待前先下发已知用量，避免客户端在窗口内断开时结算器丢失计数。
            if !seen_usage.is_empty() {
                for frame in protocol::usage_detail_frames(
                    downstream,
                    &seen_usage,
                    responses_id.as_deref(),
                    anthropic_started,
                    false,
                ) {
                    if downstream == Protocol::AnthropicMessages {
                        anthropic_started = true;
                    }
                    yield Ok(frame);
                }
                emitted_usage = seen_usage;
            }
            let has_emitted_total = seen_usage.input.is_some() && seen_usage.output.is_some();
            if let Some(total) = seen_total
                && !has_emitted_total
            {
                for frame in total_tokens_only_frames(
                    downstream,
                    total,
                    responses_id.as_deref(),
                    &mut anthropic_started,
                ) {
                    yield Ok(frame);
                }
                emitted_total = Some(total);
            }
            let deadline = tokio::time::Instant::now() + stream::TRAILING_USAGE_WAIT;
            while !(seen_usage.input.is_some() && seen_usage.output.is_some()) {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match read_upstream_chunk(&mut resp, Some(remaining)).await {
                    Ok(Some(chunk)) => {
                        if reader.overflow().is_some() {
                            break;
                        }
                        for frame in reader.push(&chunk) {
                            if !frame.data.is_empty()
                                && let Ok(value) =
                                    serde_json::from_str::<serde_json::Value>(&frame.data)
                            {
                                merge_responses_usage(&mut seen_usage, &value);
                                seen_total = extract_responses_total_tokens(&value).or(seen_total);
                            }
                        }
                    }
                    Ok(None) => {
                        if let Some(frame) = reader.finish()
                            && !frame.data.is_empty()
                            && let Ok(value) =
                                serde_json::from_str::<serde_json::Value>(&frame.data)
                        {
                            merge_responses_usage(&mut seen_usage, &value);
                            seen_total = extract_responses_total_tokens(&value).or(seen_total);
                        }
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
        let revoke_cache_read =
            emitted_usage.cache_read.is_some() && seen_usage.cache_read.is_none();
        if (!seen_usage.is_empty() || revoke_cache_read) && seen_usage != emitted_usage {
            for frame in protocol::usage_detail_frames(
                downstream,
                &seen_usage,
                responses_id.as_deref(),
                anthropic_started,
                revoke_cache_read,
            ) {
                if downstream == Protocol::AnthropicMessages {
                    anthropic_started = true;
                }
                yield Ok(frame);
            }
        }
        let has_emitted_total = seen_usage.input.is_some() && seen_usage.output.is_some();
        if let Some(total) = seen_total
            && !has_emitted_total
            && emitted_total != Some(total)
        {
            for frame in total_tokens_only_frames(
                downstream,
                total,
                responses_id.as_deref(),
                &mut anthropic_started,
            ) {
                yield Ok(frame);
            }
        }
        yield Ok(protocol::stream_error(
            downstream,
            code,
            &message,
            Some(&request_id),
        ));
    };
    Body::from_stream(stream)
}

/// 继续消费上游所需要的全部管道对象。
///
/// 打包成一个结构体而不是八个参数：这些字段总是一起传递，散开之后既容易
/// 传错位置，也超出函数参数个数的合理范围。
struct StreamPlumbing<'a> {
    redactor: crate::security::redact::ErrorRedactor,
    prefix: Vec<Bytes>,
    report: TranslationReport,
    /// 提交那一刻还留在同一块字节里、尚未处理的帧。
    pending: Vec<sse::Frame>,
    /// 提交帧本身是否已消费终止信号，避免续流继续等待对端关闭或超时。
    already_done: bool,
    idle_timeout: Option<Duration>,
    reader: sse::FrameReader,
    parser: protocol::StreamParser,
    emitter: protocol::StreamEmitter,
    response: reqwest::Response,
    account: &'a str,
    request_id: &'a str,
}

/// 一次跨协议流式转换的全部输入。
///
/// 打包成结构体而不是八个参数：这些字段总是一起传递，散开之后既容易传错位置，
/// 也超出函数参数个数的合理范围。
pub struct StreamRequest<'a> {
    pub(crate) redactor: crate::security::redact::ErrorRedactor,
    /// 上游协议：决定怎么解析帧。
    pub upstream: Protocol,
    /// 下游协议：决定怎么发射帧。
    pub downstream: Protocol,
    /// 下游是否要求 usage 事件。
    pub include_usage: bool,
    /// 账号名，只用于日志与错误文案。
    pub account: &'a str,
    /// 上游响应体。
    pub response: reqwest::Response,
    /// Responses 入口的网关 ID；决定要不要重写响应 ID。
    pub responses_id: Option<String>,
    /// 网关请求 ID，写进流内错误帧（§18.2）。
    pub request_id: &'a str,
    /// 将转换期间的降级及停止帧用量交给结算。
    pub report: TranslationReport,
    /// 逐块读取上游的空闲期限。提交前超时可以换线，交付内容后只发错误。
    pub idle_timeout: Option<Duration>,
}

/// 转换与结算共享的少量元数据，不保存响应正文。
#[derive(Debug, Default)]
pub struct StreamNotes {
    pub(super) degraded: Vec<String>,
    pub(super) chat_finish_usage: Option<protocol::canonical::Usage>,
    pub(super) legitimate_empty_stop: bool,
}

pub type TranslationReport = std::sync::Arc<std::sync::Mutex<StreamNotes>>;

/// 从跨协议转换帧里识别错误（含通用 error 事件与 Responses `response.failed` /
/// `response.error` / `response.status == "failed"`），并按完整 JSON payload 分类错误码。
fn frame_error_classified(frame: &sse::Frame) -> Option<(ErrorCode, String)> {
    let payload = serde_json::from_str::<serde_json::Value>(&frame.data).ok();
    let message = protocol::frame_error(frame).or_else(|| {
        let is_responses_failure = matches!(
            frame.event.as_deref(),
            Some("response.failed" | "response.error")
        ) || payload.as_ref().is_some_and(|v| {
            matches!(
                v.get("type").and_then(serde_json::Value::as_str),
                Some("response.failed" | "response.error")
            ) || v
                .pointer("/response/status")
                .and_then(serde_json::Value::as_str)
                == Some("failed")
        });
        if !is_responses_failure {
            return None;
        }
        let text = payload
            .as_ref()
            .and_then(|v| {
                v.pointer("/response/error/message")
                    .or_else(|| v.get("message"))
                    .and_then(serde_json::Value::as_str)
            })
            .unwrap_or("上游返回了失败响应");
        Some(text.chars().take(200).collect())
    })?;
    let code = crate::gateway::error::classify_stream_error(payload.as_ref(), &message);
    Some((code, message))
}

/// 在向下游交付内容前保存结算依据，避免中途断开时丢失已解析的元数据。
/// 只有发生降级、Chat 正文已停止或出现合法空终态时才加锁。
fn parse_recorded(
    parser: &mut protocol::StreamParser,
    frame: &sse::Frame,
    report: &TranslationReport,
) -> Vec<protocol::canonical::Event> {
    let events = parser.push(frame);
    let taken = parser.take_degraded();
    let usage = parser.chat_finish_usage();
    let legitimate_stop = events.iter().any(|event| {
        matches!(
            event,
            protocol::canonical::Event::Finish {
                stop: protocol::canonical::StopReason::Refusal
                    | protocol::canonical::StopReason::MaxTokens
                    | protocol::canonical::StopReason::ContentFilter,
                ..
            }
        )
    });
    if taken.is_empty() && usage.is_none() && !legitimate_stop {
        return events;
    }
    if let Ok(mut notes) = report.lock() {
        for capability in taken {
            let name = capability.to_string();
            if !notes.degraded.contains(&name) {
                notes.degraded.push(name);
            }
        }
        if let Some(actual) = usage {
            // 允许后来的无效计数撤销旧值。未上报用量时继续使用原来的结算依据。
            notes.chat_finish_usage = (!actual.is_empty()).then_some(actual);
        }
        if legitimate_stop {
            notes.legitimate_empty_stop = true;
        }
    }
    events
}

/// 提交之后继续消费上游，把剩余事件转换给下游。
fn continue_stream(plumbing: StreamPlumbing<'_>) -> Body {
    let StreamPlumbing {
        prefix,
        report,
        pending,
        already_done,
        idle_timeout,
        mut reader,
        mut parser,
        mut emitter,
        response,
        account,
        request_id,
        redactor,
    } = plumbing;
    let account = account.to_string();
    let request_id = request_id.to_string();
    let mut response = response;
    let stream = async_stream::stream! {
        for bytes in prefix {
            yield Ok::<Bytes, std::io::Error>(bytes);
        }
        if already_done {
            for bytes in emitter.done() {
                yield Ok(bytes);
            }
            return;
        }
        let mut frames = pending;
        let mut eof = false;
        let mut chat_done_deadline = None;
        let failure = 'read: loop {
            for frame in frames {
                // [DONE] 和连接正常关闭都表示传输结束，不能替代工具调用的停止原因。
                if frame.is_done_marker() {
                    if parser.awaiting_chat_usage() {
                        chat_done_deadline.get_or_insert_with(|| {
                            tokio::time::Instant::now() + stream::TRAILING_USAGE_WAIT
                        });
                        continue;
                    }
                    break 'read None;
                }
                if let Some((code, message)) = frame_error_classified(&frame) {
                    break 'read Some(emitter.error_public(
                        code,
                        &redactor.message(&message),
                        Some(&request_id),
                    ));
                }
                for event in parse_recorded(&mut parser, &frame, &report) {
                    for bytes in emitter.push(&event) {
                        yield Ok(bytes);
                    }
                    // 终态一旦交付，不能因为对端保持连接而补发第二个结局。
                    if matches!(event, protocol::canonical::Event::Done) {
                        for bytes in emitter.done() {
                            yield Ok(bytes);
                        }
                        return;
                    }
                }
            }
            if let Some(reason) = reader.overflow() {
                break Some(emitter.error(
                    ErrorCode::UpstreamProtocolError,
                    reason,
                    Some(&request_id),
                ));
            }
            // 先检查本批剩余的错误帧。若提前到达的 [DONE] 已等到最终用量，
            // 不再读取下一块，避免把回答结束后的连接故障算到本次请求上。
            if eof || (chat_done_deadline.is_some() && !parser.awaiting_chat_usage()) {
                break None;
            }
            // 与原生 Chat 共用同一结束规则。重复的标记和心跳不能延长期限。
            let read = read_upstream_chunk(&mut response, idle_timeout);
            let next = if let Some(deadline) = chat_done_deadline {
                if tokio::time::Instant::now() >= deadline {
                    break None;
                }
                match tokio::time::timeout_at(deadline, read).await {
                    Ok(next) => next,
                    Err(_) => break None,
                }
            } else {
                read.await
            };
            match next {
                Ok(Some(chunk)) => frames = reader.push(&chunk),
                Ok(None) => {
                    // 末帧可以没有空行，错误识别与普通帧一致。
                    eof = true;
                    frames = reader.finish().into_iter().collect();
                }
                Err(code) => {
                    break Some(emitter.error(
                        code,
                        &format!("账号「{account}」的上游流式响应中断"),
                        Some(&request_id),
                    ));
                }
            }
        };
        let unfinished_tools = parser.has_unfinished_chat_tools();
        if failure.is_none() && !unfinished_tools {
            for event in parser.finish() {
                for bytes in emitter.push(&event) {
                    yield Ok(bytes);
                }
            }
        }
        // 显式错误、连接异常或结束时仍有暂存的并行参数，均先交付已收到的内容。
        // 只要还有暂存块，就不能把没有终态的响应视为正常结束。
        let interrupted = emitter.flush_interrupted();
        if failure.is_some() || unfinished_tools || !interrupted.is_empty() {
            for bytes in interrupted {
                yield Ok(bytes);
            }
            yield Ok(failure.unwrap_or_else(|| emitter.error(
                ErrorCode::UpstreamExhausted, "上游流式响应中断", Some(&request_id),
            )));
            return;
        }
        for bytes in emitter.done() {
            yield Ok(bytes);
        }
    };
    Body::from_stream(stream)
}

/// 同协议路径的流式转发：字节原样送出，但中断时补一个下游协议的错误事件。
///
/// 不伪造正常完成事件掩盖上游中断（§13.4）。
pub fn passthrough_stream(
    prefix: Bytes,
    response: reqwest::Response,
    downstream: Protocol,
    request_id: &str,
) -> Body {
    let request_id = request_id.to_string();
    let stream = async_stream::stream! {
        yield Ok::<Bytes, std::io::Error>(prefix);
        let mut upstream = response.bytes_stream();
        while let Some(item) = upstream.next().await {
            match item {
                Ok(chunk) => yield Ok(chunk),
                Err(_) => {
                    // 流已经开始，稳定错误码与请求 ID 只能写进事件体（§18.2）。
                    yield Ok(protocol::stream_error(
                        downstream,
                        ErrorCode::UpstreamExhausted,
                        "上游流式响应中断",
                        Some(&request_id),
                    ));
                    return;
                }
            }
        }
    };
    Body::from_stream(stream)
}

/// 心跳转发的三个时间参数（凑成一个结构，免得函数签名长到读不懂）。
pub struct KeepAlive {
    /// 首字时钟：响应体看到真正的语义内容时写入（§6.6）。
    pub clock: stream::FirstContentClock,
    /// 首字之前发注释帧的间隔。
    pub interval: Duration,
    /// 上游响应头到达之前已经等掉的时间。首字延迟要从**请求发出**起算，
    /// 不是从响应体开始转发起算（§6.6、§9.3）。
    pub elapsed_before: Duration,
}

/// 首个语义事件到达前的带心跳转发（§13.4 修订）。
///
/// **解决什么问题。** 网关在嗅探到语义事件之前不构造响应头，下游这段时间
/// 收到的是零字节。上游首字延迟动辄几十秒到几分钟，中间的 CDN 会把它判成
/// 源站无响应：Cloudflare 约 100 秒后回 524；EdgeOne 虽不超时，但长挂连接
/// 会推高回源建连压力，放大 522。
///
/// **怎么做。** 边等上游边每隔 `KeepAlive::interval` 发一个 SSE 注释帧，
/// 同时**继续嗅探**：
///
/// - 等到语义事件 → 照常转发，此后不再发心跳（真内容已经在跑，不需要替身）；
/// - 等到明确错误 → 心跳已经让响应头发出去了，只能按流内错误收尾，
///   不能再换目标；
/// - 上游断流 → 同样按流内错误收尾。
///
/// **代价。** 一旦心跳下发，这次尝试就不能再切换目标了。绝大多数可切换失败
/// （连接失败、明确的 4xx/5xx、立即到达的错误帧）都发生在心跳之前，不受影响。
///
/// **帧边界。** 心跳是独立的 SSE 注释帧，只能落在帧边界上：调用方交进来的
/// `prefix` 只含**收全的帧**，被切开的尾帧走 `carry` 留在嗅探器里当上下文。
/// 否则心跳会插进半个帧的中间，把它的 `data` 行截断成坏 JSON。
///
/// 注释帧是 SSE 规范的一部分，三个协议的客户端都会忽略它；网关自己的嗅探器
/// 也把注释行归入 `Verdict::Pending`，所以切换边界不受影响。
pub fn passthrough_stream_with_keepalive(
    // 已经收全、可以立刻交给下游的帧。
    prefix: Bytes,
    // 被切开、还没收全的尾帧：先不发，喂进嗅探器当上下文，等后半段到齐。
    carry: Bytes,
    response: reqwest::Response,
    downstream: Protocol,
    request_id: &str,
    keep_alive: KeepAlive,
) -> Body {
    let request_id = request_id.to_string();
    let KeepAlive {
        clock,
        interval,
        elapsed_before,
    } = keep_alive;
    let stream = async_stream::stream! {
        let mut upstream = response.bytes_stream();
        // 尾帧喂回嗅探器，把**帧边界上下文**接上：上游按 TCP 分片，切在哪
        // 由不得我们。丢掉它，那个帧的尾巴就永远拼不回来，语义内容会被当成
        // 噪声，最后还补一个假的"上游在产生内容前就结束"。
        let mut sniffer = stream::Sniffer::new(downstream);
        let seeded = if carry.is_empty() {
            stream::Verdict::Pending
        } else {
            sniffer.push(&carry)
        };
        let started = Instant::now();
        // 已经交给下游的字节数：前缀（完整帧）马上要发，尾帧还没发，
        // 所以游标从 0 起算，flush_* 负责把尾帧及其后续补发出去。
        let mut emitted = 0usize;
        let mut committed = false;
        // 完整帧先发，再按嗅探结论决定怎么接。
        yield Ok::<Bytes, std::io::Error>(prefix);
        match seeded {
            // 尾帧里就已经出现语义内容（上游几乎不会这么切，但不能不认）：
            // 把它补发出去，然后进入纯透传，别再扣在缓冲区里。
            stream::Verdict::Semantic => {
                stream::mark_first_content(&clock, elapsed_before);
                let buffered = sniffer.flush_unemitted(&mut emitted);
                if !buffered.is_empty() {
                    yield Ok(buffered);
                }
                committed = true;
            }
            // 前缀里就是一个错误事件：如实转达，不必再等心跳。
            stream::Verdict::Error(message) => {
                let payload = sniffer
                    .last_error_data()
                    .and_then(|raw| serde_json::from_slice::<serde_json::Value>(raw).ok());
                let code =
                    crate::gateway::error::classify_stream_error(payload.as_ref(), &message);
                yield Ok(protocol::stream_error(
                    downstream,
                    code,
                    &format!("上游流式响应报错：{message}"),
                    Some(&request_id),
                ));
                return;
            }
            stream::Verdict::Pending => {}
        }
        loop {
            let next = if committed {
                upstream.next().await
            } else {
                match tokio::time::timeout(interval, upstream.next()).await {
                    Ok(next) => next,
                    Err(_) => {
                        // 还没等到语义内容：先把**已经收全的帧**交给下游
                        // （如 message_start 与 ping），再补一个注释帧。
                        // 顺序很重要：心跳只能落在帧边界上，插进一个没收全的
                        // 帧里会把它的 data 行截断，客户端拿到的 JSON 就是坏的。
                        let ready = sniffer.flush_complete_frames(&mut emitted);
                        if !ready.is_empty() {
                            yield Ok(ready);
                        }
                        yield Ok(stream::keep_alive_frame());
                        continue;
                    }
                }
            };
            let Some(item) = next else {
                if committed {
                    return;
                }
                // 语义内容出现前就断流：这是损坏响应（§13.2）。
                yield Ok(protocol::stream_error(
                    downstream,
                    ErrorCode::UpstreamProtocolError,
                    "上游流式响应在产生内容前就结束",
                    Some(&request_id),
                ));
                return;
            };
            match item {
                Ok(chunk) => {
                    if committed {
                        yield Ok(chunk);
                        continue;
                    }
                    // 心跳已经发出，嗅探必须继续：语义事件到了就记时并停止心跳。
                    match sniffer.push(&chunk) {
                        stream::Verdict::Pending => {
                            // 收全的帧立刻往下送（心跳路径下"还没有语义内容"
                            // 不等于"什么都不该发"：message_start 这类开场
                            // 本来就在首字之前）。
                            let ready = sniffer.flush_complete_frames(&mut emitted);
                            if !ready.is_empty() {
                                yield Ok(ready);
                            }
                            continue;
                        }
                        stream::Verdict::Semantic => {
                            stream::mark_first_content(
                                &clock,
                                elapsed_before + started.elapsed(),
                            );
                            // push 已经把这块并进缓冲区了：flush_unemitted 补发
                            // 的就是"还没交给下游的字节"，不能再单独发一次。
                            // 这里改用全量版本：语义内容到了，不再发心跳，
                            // 不完整的尾帧可以原样往下送、由客户端侧拼回。
                            let buffered = sniffer.flush_unemitted(&mut emitted);
                            if !buffered.is_empty() {
                                yield Ok(buffered);
                            }
                            committed = true;
                        }
                        stream::Verdict::Error(message) => {
                            let payload = sniffer
                                .last_error_data()
                                .and_then(|raw| {
                                    serde_json::from_slice::<serde_json::Value>(raw).ok()
                                });
                            let code = crate::gateway::error::classify_stream_error(
                                payload.as_ref(),
                                &message,
                            );
                            yield Ok(protocol::stream_error(
                                downstream,
                                code,
                                &format!("上游流式响应报错：{message}"),
                                Some(&request_id),
                            ));
                            return;
                        }
                    }
                }
                Err(_) => {
                    // 流已经开始，稳定错误码与请求 ID 只能写进事件体（§18.2）。
                    yield Ok(protocol::stream_error(
                        downstream,
                        ErrorCode::UpstreamExhausted,
                        "上游流式响应中断",
                        Some(&request_id),
                    ));
                    return;
                }
            }
        }
    };
    Body::from_stream(stream)
}

/// 丢弃「下游没有索取的 usage 收尾块」，其余字节逐字透传。
///
/// reqwest 的 chunk 边界不等于 SSE 帧边界，所以和 `ResponseIdRewriter` 一样
/// 必须先把帧攒齐再判断。只认**确定性**的丢弃条件：这一帧带 `usage`，且
/// `choices` 缺失或为空数组。上游把 usage 挂在带正文的帧上（非标准写法）时
/// 一律放行——宁可让客户端多看一眼，也不能吃掉内容。
pub struct UnrequestedUsageFilter {
    buffer: Vec<u8>,
    enabled: bool,
}

impl UnrequestedUsageFilter {
    pub fn new(enabled: bool) -> Self {
        Self {
            buffer: Vec::new(),
            enabled,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Bytes {
        if !self.enabled {
            return Bytes::copy_from_slice(chunk);
        }
        let mut output = Vec::new();
        for segment in chunk.split_inclusive(|byte| *byte == b'\n') {
            if self.buffer.len().saturating_add(segment.len()) > MAX_RESPONSE_FRAME_BYTES {
                // 超限说明这不是正常的 SSE：放弃过滤，原样放行，让下游自己
                // 看到真实字节（这里不是报错路径，报错交给调用方）。
                output.append(&mut self.buffer);
                output.extend_from_slice(segment);
                continue;
            }
            self.buffer.extend_from_slice(segment);
            let from = self.buffer.len().saturating_sub(4);
            if let Some(end) = sse::find_frame_end(&self.buffer, from) {
                let frame: Vec<u8> = self.buffer.drain(..end).collect();
                if !is_unrequested_usage_frame(&frame) {
                    output.extend_from_slice(&frame);
                }
            }
        }
        Bytes::from(output)
    }

    pub fn finish(&mut self) -> Option<Bytes> {
        if self.buffer.is_empty() {
            return None;
        }
        let rest = std::mem::take(&mut self.buffer);
        (!is_unrequested_usage_frame(&rest)).then(|| Bytes::from(rest))
    }
}

/// 这一帧是不是 OpenAI Chat 的 usage 收尾块。
///
/// 只有 **Chat 分块**才谈得上"网关照例多要来的收尾块"。图片生成的事件流
/// （image_generation.completed）同样带 usage，但那一帧就是**生成结果本身**：
/// 按 usage 丢掉它等于把用户要的图扔了。带 type（事件型载荷）或 data 的一律放行。
fn is_unrequested_usage_frame(raw: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(raw) else {
        return false;
    };
    let frame = sse::parse_frame(text);
    if frame.is_done_marker() || frame.data.is_empty() {
        return false;
    }
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(&frame.data) else {
        return false;
    };
    if payload.get("usage").is_none() {
        return false;
    }
    if payload.get("type").is_some() || payload.get("data").is_some() {
        return false;
    }
    match payload.get("choices").and_then(serde_json::Value::as_array) {
        // 带正文的帧一律放行：usage 挂在正文块上是非标准写法，绝不能吃掉。
        Some(choices) => choices.is_empty(),
        None => true,
    }
}

/// 切出前缀中的全部完整帧；末尾无空行但 JSON 完整的尾帧保留，截断尾帧直接丢弃。
fn complete_sse_frames(raw: &[u8]) -> Vec<&[u8]> {
    let mut frames = Vec::new();
    let mut start = 0;
    while let Some(end) = sse::find_frame_end(raw, start) {
        frames.push(&raw[start..end]);
        start = end;
    }
    let tail = &raw[start..];
    if !tail.iter().all(u8::is_ascii_whitespace)
        && let Ok(text) = std::str::from_utf8(tail)
    {
        let parsed = sse::parse_frame(text);
        if parsed.is_done_marker()
            || (!parsed.data.is_empty()
                && serde_json::from_str::<serde_json::Value>(&parsed.data).is_ok())
        {
            frames.push(tail);
        }
    }
    frames
}

fn push_framed(out: &mut Vec<u8>, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    out.extend_from_slice(bytes);
    if !bytes.ends_with(b"\n\n") && !bytes.ends_with(b"\r\n\r\n") {
        if bytes.ends_with(b"\n") {
            out.push(b'\n');
        } else {
            out.extend_from_slice(b"\n\n");
        }
    }
}

/// 重写已缓冲的 Responses 前缀中所有完整事件的 `response.id`；丢弃截断尾帧并确保分隔空行。
pub(crate) fn rewrite_responses_prefix(prefix: &[u8], gateway_id: &str) -> Bytes {
    let mut out = Vec::with_capacity(prefix.len() + 16);
    for frame in complete_sse_frames(prefix) {
        let rewritten = rewrite_frame(frame, gateway_id);
        push_framed(&mut out, &rewritten);
    }
    Bytes::from(out)
}

/// 单独提取有效的正 `total_tokens`（绝不据此推算输入或输出分项）。
fn extract_responses_total_tokens(value: &serde_json::Value) -> Option<u64> {
    ["/response/usage/total_tokens", "/usage/total_tokens"]
        .into_iter()
        .find_map(|path| {
            value
                .pointer(path)
                .and_then(serde_json::Value::as_u64)
                .filter(|n| *n > 0)
        })
}

/// 已计量但无明确错误事件的 Responses 失败（如空 `output` 的 `response.completed` / `[DONE]` / EOF）：
/// 剥离成功终态、保留其中的有效用量并转为 `response.in_progress`，丢弃截断尾帧，再追加独立错误帧。
pub(crate) fn sanitize_metered_responses_error_prefix(
    prefix: &[u8],
    gateway_id: &str,
    request_id: &str,
    code: ErrorCode,
    fallback_message: &str,
) -> Bytes {
    let mut out = Vec::with_capacity(prefix.len() + 128);
    let mut prefix_usage = protocol::canonical::Usage::default();
    let mut hidden_usage = protocol::canonical::Usage::default();
    let mut hidden_total: Option<u64> = None;
    let mut saw_stripped_usage = false;
    for raw in complete_sse_frames(prefix) {
        if let Ok(text) = std::str::from_utf8(raw) {
            let parsed = sse::parse_frame(text);
            if parsed.is_done_marker() {
                continue;
            }
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&parsed.data) {
                let kind = parsed
                    .event
                    .as_deref()
                    .or_else(|| value.get("type").and_then(serde_json::Value::as_str));
                if kind == Some("response.completed") {
                    let before = hidden_usage;
                    merge_responses_usage(&mut hidden_usage, &value);
                    if hidden_usage != before {
                        saw_stripped_usage = true;
                    }
                    hidden_total = extract_responses_total_tokens(&value).or(hidden_total);
                    continue;
                }
                merge_responses_usage(&mut prefix_usage, &value);
                merge_responses_usage(&mut hidden_usage, &value);
            }
        }
        let rewritten = rewrite_frame(raw, gateway_id);
        push_framed(&mut out, &rewritten);
    }
    let revoke_cache_read = prefix_usage.cache_read.is_some() && hidden_usage.cache_read.is_none();
    let has_emitted_total = hidden_usage.input.is_some() && hidden_usage.output.is_some();
    if saw_stripped_usage && (!hidden_usage.is_empty() || revoke_cache_read) {
        for frame in protocol::usage_detail_frames(
            Protocol::OpenAiResponses,
            &hidden_usage,
            Some(gateway_id),
            false,
            revoke_cache_read,
        ) {
            out.extend_from_slice(&frame);
        }
    }
    if let Some(total) = hidden_total
        && !has_emitted_total
    {
        let mut unused_started = false;
        for frame in total_tokens_only_frames(
            Protocol::OpenAiResponses,
            total,
            Some(gateway_id),
            &mut unused_started,
        ) {
            out.extend_from_slice(&frame);
        }
    }
    let err_frame = protocol::stream_error(
        Protocol::OpenAiResponses,
        code,
        fallback_message,
        Some(request_id),
    );
    out.extend_from_slice(&err_frame);
    Bytes::from(out)
}

/// 同协议 Responses 流式转发：把上游响应 ID 替换为网关 ID。
///
/// 只重写 `response.created` / `response.in_progress` / `response.completed` /
/// `response.incomplete` 事件里 `response.id` 字段；其余字节原样转发。ID 的
/// 绝不出现两次：客户端引用的地址从第一个事件起就固定是网关 ID（§15.1）。
pub fn passthrough_responses_stream(
    prefix: Bytes,
    response: reqwest::Response,
    gateway_id: &str,
    request_id: &str,
) -> Body {
    let gateway_id = gateway_id.to_string();
    let request_id = request_id.to_string();
    let stream = async_stream::stream! {
        let mut rewriter = ResponseIdRewriter::new(&gateway_id);
        match rewriter.push(&prefix) {
            Ok(Some(bytes)) => yield Ok::<Bytes, std::io::Error>(bytes),
            Ok(None) => {},
            Err(message) => {
                yield Ok(protocol::stream_error(
                    Protocol::OpenAiResponses,
                    ErrorCode::UpstreamProtocolError,
                    message,
                    Some(&request_id),
                ));
                return;
            }
        }
        let mut upstream = response.bytes_stream();
        while let Some(item) = upstream.next().await {
            match item {
                Ok(chunk) => {
                    match rewriter.push(&chunk) {
                        Ok(Some(bytes)) => yield Ok(bytes),
                        Ok(None) => {},
                        Err(message) => {
                            yield Ok(protocol::stream_error(
                                Protocol::OpenAiResponses,
                                ErrorCode::UpstreamProtocolError,
                                message,
                                Some(&request_id),
                            ));
                            return;
                        }
                    }
                }
                Err(_) => {
                    yield Ok(protocol::stream_error(
                        Protocol::OpenAiResponses,
                        ErrorCode::UpstreamExhausted,
                        "上游流式响应中断",
                        Some(&request_id),
                    ));
                    return;
                }
            }
        }
        if let Some(bytes) = rewriter.finish() {
            yield Ok(bytes);
        }
    };
    Body::from_stream(stream)
}

/// 跨网络分块重组 SSE 帧，再替换 Responses 事件中的 `response.id`。
///
/// reqwest 的 chunk 边界不等于 SSE 帧边界。必须把未完成的帧留到下一块，
/// 否则上游 ID 可能在恰好被分块的位置泄漏给客户端。
struct ResponseIdRewriter {
    buffer: Vec<u8>,
    gateway_id: String,
}

impl ResponseIdRewriter {
    fn new(gateway_id: &str) -> Self {
        Self {
            buffer: Vec::with_capacity(4096),
            gateway_id: gateway_id.to_string(),
        }
    }

    fn push(&mut self, chunk: &[u8]) -> Result<Option<Bytes>, &'static str> {
        let mut output = Vec::new();
        for segment in chunk.split_inclusive(|byte| *byte == b'\n') {
            if self.buffer.len().saturating_add(segment.len()) > MAX_RESPONSE_FRAME_BYTES {
                self.buffer.clear();
                return Err("上游 Responses 事件超过 8 MiB 上限");
            }
            self.buffer.extend_from_slice(segment);
            // 每个分段最多追加一行，只需检查末尾，避免碎片输入反复扫描整帧。
            let from = self.buffer.len().saturating_sub(4);
            if sse::find_frame_end(&self.buffer, from).is_some() {
                output.extend_from_slice(&rewrite_frame(&self.buffer, &self.gateway_id));
                self.buffer.clear();
            }
        }
        Ok((!output.is_empty()).then(|| Bytes::from(output)))
    }

    fn finish(&mut self) -> Option<Bytes> {
        let rest = std::mem::take(&mut self.buffer);
        if rest.iter().all(u8::is_ascii_whitespace) {
            return None;
        }
        Some(rewrite_frame(&rest, &self.gateway_id))
    }
}

fn rewrite_frame(raw: &[u8], gateway_id: &str) -> Bytes {
    let Ok(text) = std::str::from_utf8(raw) else {
        return Bytes::copy_from_slice(raw);
    };
    let frame = sse::parse_frame(text);
    let Ok(mut payload) = serde_json::from_str::<serde_json::Value>(&frame.data) else {
        return Bytes::copy_from_slice(raw);
    };
    let kind = frame
        .event
        .as_deref()
        .or_else(|| payload.get("type")?.as_str());
    if !kind.is_some_and(|event| event.starts_with("response.")) {
        return Bytes::copy_from_slice(raw);
    }
    let Some(object) = payload
        .get_mut("response")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return Bytes::copy_from_slice(raw);
    };
    if !object.contains_key("id") {
        return Bytes::copy_from_slice(raw);
    }
    object.insert("id".into(), serde_json::json!(gateway_id));
    let mut out = String::with_capacity(text.len() + 16);
    let mut wrote_data = false;
    for line in text.lines().filter(|line| !line.is_empty()) {
        if line.starts_with("data:") {
            if !wrote_data {
                out.push_str("data: ");
                out.push_str(&payload.to_string());
                out.push('\n');
                wrote_data = true;
            }
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push('\n');
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    /// 过滤器默认关：一个字节都不该动。
    #[test]
    fn the_usage_filter_is_a_no_op_when_disabled() {
        let mut filter = UnrequestedUsageFilter::new(false);
        let chunk = b"data: {\"choices\":[],\"usage\":{\"total_tokens\":3}}\n\n";
        assert_eq!(filter.push(chunk), Bytes::copy_from_slice(chunk));
        assert!(filter.finish().is_none());
    }

    /// 只丢 `choices` 为空（或缺失）且带 usage 的帧，其余逐字保留。
    #[test]
    fn only_the_unrequested_usage_frame_is_dropped() {
        let mut filter = UnrequestedUsageFilter::new(true);
        let body = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"total_tokens\":3}}\n\n",
            "data: [DONE]\n\n",
        );
        let out = text_of_raw(filter.push(body.as_bytes()));
        let tail = filter.finish().map(text_of_raw).unwrap_or_default();
        let all = format!("{out}{tail}");

        assert!(all.contains("你好"), "正文必须保留：{all}");
        assert!(all.contains("finish_reason"), "正常事件必须保留：{all}");
        assert!(all.contains("[DONE]"), "终止标记必须保留：{all}");
        assert!(!all.contains("usage"), "usage 收尾块必须被丢掉：{all}");
    }

    /// 帧被拆到两个 chunk 里也必须认得出来（TCP 不保证边界）。
    #[test]
    fn a_usage_frame_split_across_chunks_is_still_dropped() {
        let mut filter = UnrequestedUsageFilter::new(true);
        let head = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"choices\":[],\"usa";
        let rest = b"ge\":{\"total_tokens\":3}}\n\n";
        let first = text_of_raw(filter.push(head));
        let second = text_of_raw(filter.push(rest));
        let all = format!("{first}{second}");
        assert!(all.contains("hi"), "{all}");
        assert!(!all.contains("usage"), "跨块的 usage 帧也必须被丢掉：{all}");
    }

    /// 图片生成的事件流也带 usage，但它是内容本身，不能按收尾块丢掉。
    #[test]
    fn image_generation_frames_survive_the_usage_filter() {
        let mut filter = UnrequestedUsageFilter::new(true);
        let body = concat!(
            "event: image_generation.partial_image\n",
            "data: {\"type\":\"image_generation.partial_image\",\"partial_image_index\":0,\"b64_json\":\"QUJD\"}\n\n",
            "event: image_generation.completed\n",
            "data: {\"type\":\"image_generation.completed\",\"b64_json\":\"QUJDRA==\",\"usage\":{\"input_tokens\":12,\"output_tokens\":1056,\"total_tokens\":1068}}\n\n",
            "data: [DONE]\n\n",
        );
        let out = text_of_raw(filter.push(body.as_bytes()));
        let tail = filter.finish().map(text_of_raw).unwrap_or_default();
        let all = format!("{out}{tail}");

        assert!(
            all.contains("image_generation.completed"),
            "最终图片事件必须保留：{all}"
        );
        assert!(all.contains("QUJDRA=="), "图片数据必须保留：{all}");
        assert!(all.contains("[DONE]"), "终止标记必须保留：{all}");

        // 真正的 Chat 收尾块仍然照丢：两件事不能互相带偏。
        let mut chat = UnrequestedUsageFilter::new(true);
        let dropped =
            text_of_raw(chat.push(b"data: {\"choices\":[],\"usage\":{\"total_tokens\":3}}\n\n"));
        assert!(dropped.is_empty(), "Chat 的 usage 收尾块必须继续被丢掉");
    }

    /// 非标准写法：usage 挂在带正文的帧上时绝不能吃掉内容。
    #[test]
    fn a_frame_with_content_and_usage_is_always_forwarded() {
        let mut filter = UnrequestedUsageFilter::new(true);
        let frame = "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}],\"usage\":{\"total_tokens\":3}}\n\n";
        let out = text_of_raw(filter.push(frame.as_bytes()));
        assert!(out.contains("你好") && out.contains("usage"), "{out}");
    }

    fn text_of_raw(bytes: Bytes) -> String {
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// 起一台只吐固定 SSE 的假上游，返回它的 `reqwest::Response`。
    async fn upstream(frames: &'static str) -> reqwest::Response {
        let app = axum::Router::new().route(
            "/",
            axum::routing::get(move || async move {
                ([("content-type", "text/event-stream")], frames).into_response()
            }),
        );
        use axum::response::IntoResponse as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        reqwest::get(format!("http://{addr}/")).await.unwrap()
    }

    async fn text_of(body: Body) -> String {
        String::from_utf8(to_bytes(body, 1 << 20).await.unwrap().to_vec()).unwrap()
    }

    #[tokio::test]
    async fn a_chat_stream_becomes_a_messages_stream() {
        let response = upstream(
            "data: {\"id\":\"1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n\
             data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n\
             data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
             data: [DONE]\n\n",
        )
        .await;

        let committed = commit_stream(StreamRequest {
            upstream: Protocol::OpenAiChat,
            downstream: Protocol::AnthropicMessages,
            include_usage: true,
            account: "账号A",
            redactor: crate::security::redact::ErrorRedactor::new("账号A", "", ""),
            response,
            responses_id: None,
            request_id: "req_test",
            report: Default::default(),
            idle_timeout: None,
        })
        .await
        .unwrap();
        let text = text_of(committed.body).await;

        assert!(text.contains("event: message_start"));
        assert!(text.contains("你好"));
        assert!(text.contains("event: message_stop"));
    }

    #[tokio::test]
    async fn an_error_before_any_content_is_switchable() {
        let response = upstream(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\"}}\n\n\
             event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"overloaded\"}}\n\n",
        )
        .await;

        let failure = commit_stream(StreamRequest {
            upstream: Protocol::AnthropicMessages,
            downstream: Protocol::OpenAiChat,
            include_usage: false,
            account: "账号A",
            redactor: crate::security::redact::ErrorRedactor::new("账号A", "", ""),
            response,
            responses_id: None,
            request_id: "req_test",
            report: Default::default(),
            idle_timeout: None,
        })
        .await
        .err()
        .expect("语义内容之前的错误必须可切换");
        assert_eq!(failure.code, ErrorCode::UpstreamProtocolError);
        assert!(failure.message.contains("overloaded"));
    }

    #[tokio::test]
    async fn a_stream_that_produces_nothing_is_a_broken_response() {
        let response =
            upstream("event: message_start\ndata: {\"type\":\"message_start\"}\n\n").await;
        let failure = commit_stream(StreamRequest {
            upstream: Protocol::AnthropicMessages,
            downstream: Protocol::OpenAiChat,
            include_usage: false,
            account: "账号A",
            redactor: crate::security::redact::ErrorRedactor::new("账号A", "", ""),
            response,
            responses_id: None,
            request_id: "req_test",
            report: Default::default(),
            idle_timeout: None,
        })
        .await
        .err()
        .expect("一个字都没产出属于损坏响应");
        assert_eq!(failure.code, ErrorCode::UpstreamProtocolError);
    }

    #[tokio::test]
    async fn an_error_after_content_terminates_the_stream_without_faking_completion() {
        let response = upstream(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\"}}\n\n\
             event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\"}}\n\n\
             event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"半\"}}\n\n\
             event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"boom\"}}\n\n",
        )
        .await;

        let committed = commit_stream(StreamRequest {
            upstream: Protocol::AnthropicMessages,
            downstream: Protocol::OpenAiChat,
            include_usage: false,
            account: "账号A",
            redactor: crate::security::redact::ErrorRedactor::new("账号A", "", ""),
            response,
            responses_id: None,
            request_id: "req_test",
            report: Default::default(),
            idle_timeout: None,
        })
        .await
        .unwrap();
        let text = text_of(committed.body).await;
        assert!(text.contains("半"), "已经发出的内容必须送达");
        assert!(
            text.contains("upstream_protocol_error"),
            "提交后只能在流内报错"
        );
        assert!(text.contains("boom"), "业务原因必须保留");
        assert!(!text.contains("[DONE]"), "不得伪造正常完成");
    }

    #[test]
    fn responses_ids_are_rewritten_across_chunk_and_crlf_boundaries() {
        let mut rewriter = ResponseIdRewriter::new("resp_akh_gateway");
        let chunks = [
            b"event: response.created\r\ndata: {\"response\":{\"id\":\"resp_".as_slice(),
            b"upstream\"}}\r\n\r\n",
            b"event: response.completed\ndata: {\"response\":{\"id\":\"resp_upstream\"}}\n\n",
        ];
        let mut output = String::new();
        for chunk in chunks {
            if let Some(bytes) = rewriter.push(chunk).unwrap() {
                output.push_str(std::str::from_utf8(&bytes).unwrap());
            }
        }
        if let Some(bytes) = rewriter.finish() {
            output.push_str(std::str::from_utf8(&bytes).unwrap());
        }

        assert_eq!(output.matches("resp_akh_gateway").count(), 2);
        assert!(!output.contains("resp_upstream"));
    }

    #[test]
    fn response_id_rewriting_preserves_utf8_for_every_byte_split() {
        let frame = "event: response.completed\r\ndata: {\"response\":{\"id\":\"resp_upstream\",\"text\":\"中文\"}}\r\n\r\n";
        for split in 0..=frame.len() {
            let mut rewriter = ResponseIdRewriter::new("resp_akh_gateway");
            let mut output = Vec::new();
            for chunk in [&frame.as_bytes()[..split], &frame.as_bytes()[split..]] {
                if let Some(bytes) = rewriter.push(chunk).unwrap() {
                    output.extend_from_slice(&bytes);
                }
            }
            let text = String::from_utf8(output).unwrap();
            assert!(text.contains("中文"), "split={split}");
            assert!(text.contains("resp_akh_gateway"), "split={split}");
            assert!(!text.contains("resp_upstream"), "split={split}");
        }
    }

    #[test]
    fn response_id_rewriting_bounds_unterminated_frames() {
        let mut rewriter = ResponseIdRewriter::new("resp_akh_gateway");
        assert!(
            rewriter
                .push(&vec![b'x'; MAX_RESPONSE_FRAME_BYTES])
                .unwrap()
                .is_none()
        );
        assert!(rewriter.push(b"x").is_err());
        assert!(rewriter.buffer.is_empty());
    }

    #[test]
    fn response_id_rewriting_handles_multiline_data_and_final_frames() {
        let mut rewriter = ResponseIdRewriter::new("resp_akh_gateway");
        assert!(
            rewriter
                .push(
                    b"data: {\"type\":\"response.completed\",\n\
            data: \"response\":{\"id\":\"resp_upstream\"}}"
                )
                .unwrap()
                .is_none()
        );
        let bytes = rewriter.finish().unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        let frame = sse::parse_frame(text);
        let value: serde_json::Value = serde_json::from_str(&frame.data).unwrap();
        assert_eq!(value["response"]["id"], "resp_akh_gateway");
        assert!(!text.contains("resp_upstream"));
    }
}
