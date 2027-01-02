//! 稳定网关错误码、HTTP 状态码映射与按下游协议的错误体（§18）。
//!
//! 状态码不是装饰：它直接决定客户端是否重试，而客户端重试是"调用不中断"
//! 的最后一道防线（§18.3）。

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::domain::Protocol;
use crate::security::redact::{ErrorRedactor, PublicMessage};

/// 保留 HTTP 状态与已脱敏的具体原因，不透传供应商的其它字段。
pub(crate) fn upstream_response(
    status: StatusCode,
    protocol: Protocol,
    request_id: &str,
    detail: PublicMessage,
) -> Response {
    let code = if status.is_server_error() {
        ErrorCode::UpstreamProtocolError
    } else {
        ErrorCode::UnsupportedParameter
    };
    let mut response = GatewayError::new(code, "请求未被接受，请检查模型、接口及请求参数")
        .with_public_message(detail)
        .with_protocol(protocol)
        .with_request_id(request_id)
        .into_response();
    *response.status_mut() = status;
    response
}

/// 首个错误帧之后最多继续读取的尾帧数量与墙钟上限，防止异常上游在错误后无限
/// 挂住响应流与准入名额。
const MAX_POST_ERROR_FRAMES: usize = 8;
const POST_ERROR_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// 完整错误帧不能透传；正常帧逐字保留，跨网络分块的半帧有界缓冲。
///
/// 遇到错误帧并脱敏后不再立刻掐断上游：某些兼容上游会在错误事件之后补发一帧
/// 真实 `usage`，在有界帧数与超时内继续读取并只提取白名单数值用量，避免结算退回
/// 估算；拿到尾帧用量或触顶后立即收口，错误之后的其余未知文本/调试帧一律丢弃，
/// 绝不向客户端透传未脱敏内容。
pub(crate) fn private_stream(
    body: axum::body::Body,
    protocol: Protocol,
    request_id: &str,
    redactor: ErrorRedactor,
) -> axum::body::Body {
    use futures::StreamExt as _;
    let request_id = request_id.to_owned();
    axum::body::Body::from_stream(async_stream::stream! {
        let mut input = body.into_data_stream();
        let mut buffer = Vec::new();
        let mut saw_error = false;
        let mut post_error_deadline: Option<tokio::time::Instant> = None;
        let mut post_error_frames = 0usize;
        let mut seen_input_usage = false;
        let mut seen_output_usage = false;
        loop {
            let next = match post_error_deadline {
                Some(deadline) => match tokio::time::timeout_at(deadline, input.next()).await {
                    Ok(item) => item,
                    Err(_) => return,
                },
                None => input.next().await,
            };
            let Some(chunk) = next else {
                break;
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(_) => {
                    if !saw_error {
                        yield Ok::<_, std::io::Error>(crate::protocol::stream_error(protocol,
                            ErrorCode::UpstreamProtocolError, "", Some(&request_id)));
                    }
                    return;
                }
            };
            for segment in chunk.split_inclusive(|b| *b == b'\n') {
                if buffer.len().saturating_add(segment.len()) > 64 * 1024 * 1024 {
                    if !saw_error {
                        yield Ok(crate::protocol::stream_error(protocol,
                            ErrorCode::UpstreamProtocolError, "", Some(&request_id)));
                    }
                    return;
                }
                buffer.extend_from_slice(segment);
                if crate::protocol::sse::find_frame_end(&buffer, buffer.len().saturating_sub(4)).is_some() {
                    let raw = std::mem::take(&mut buffer);
                    if saw_error {
                        post_error_frames += 1;
                        if let Some((usage_frame, has_in, has_out)) =
                            trailing_safe_usage_frame(&raw, protocol)
                        {
                            seen_input_usage |= has_in;
                            seen_output_usage |= has_out;
                            yield Ok(usage_frame);
                            if seen_input_usage && seen_output_usage {
                                return;
                            }
                        }
                        if post_error_frames >= MAX_POST_ERROR_FRAMES {
                            return;
                        }
                        continue;
                    }
                    if is_error_frame(&raw) {
                        tracing::warn!(request_id, "供应商流式错误已脱敏");
                        let redacted = private_error_frame(&raw, protocol, &request_id, &redactor);
                        let (has_in, has_out) = raw_frame_usage_flags(&raw);
                        seen_input_usage |= has_in;
                        seen_output_usage |= has_out;
                        yield Ok(redacted);
                        if seen_input_usage && seen_output_usage {
                            return;
                        }
                        saw_error = true;
                        post_error_deadline = Some(tokio::time::Instant::now() + POST_ERROR_DRAIN_TIMEOUT);
                        continue;
                    }
                    yield Ok(axum::body::Bytes::from(raw));
                }
            }
        }
        if !buffer.is_empty() {
            if saw_error {
                if let Some((usage_frame, _, _)) = trailing_safe_usage_frame(&buffer, protocol) {
                    yield Ok(usage_frame);
                }
            } else if is_error_frame(&buffer) {
                tracing::warn!(request_id, "供应商流式错误已脱敏");
                yield Ok(private_error_frame(&buffer, protocol, &request_id, &redactor));
            } else {
                yield Ok(axum::body::Bytes::from(buffer));
            }
        }
    })
}

fn is_error_frame(raw: &[u8]) -> bool {
    let frame = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(raw));
    let payload = serde_json::from_str::<serde_json::Value>(&frame.data).ok();
    if frame.event.as_deref() == Some("error")
        || payload.as_ref().is_some_and(|p| {
            p.get("type").and_then(|v| v.as_str()) == Some("error")
                || p.get("error").is_some_and(|e| !e.is_null())
                || p.as_array().is_some_and(|arr| {
                    arr.first()
                        .and_then(|item| item.get("error"))
                        .is_some_and(|e| !e.is_null())
                })
        })
    {
        return true;
    }
    matches!(
        frame.event.as_deref(),
        Some("response.failed" | "response.error")
    ) || payload.as_ref().is_some_and(|p| {
        matches!(
            p.get("type").and_then(|v| v.as_str()),
            Some("response.failed" | "response.error")
        ) || p.pointer("/response/status").and_then(|v| v.as_str()) == Some("failed")
    })
}

fn private_error_frame(
    raw: &[u8],
    protocol: Protocol,
    request_id: &str,
    redactor: &ErrorRedactor,
) -> axum::body::Bytes {
    let frame = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(raw));
    let payload = serde_json::from_str::<serde_json::Value>(&frame.data).ok();
    let safe_usage = payload.as_ref().and_then(extract_safe_usage);
    let detail = redactor.payload(payload.as_ref().unwrap_or(&serde_json::Value::Null));
    tracing::warn!(request_id, detail = %detail.as_str(), "上游流式错误原因（已脱敏）");
    let code = classify_stream_error(payload.as_ref(), detail.as_str());
    if protocol == Protocol::OpenAiResponses
        && let Some(mut response) =
            payload.and_then(|mut p| p.get_mut("response").map(serde_json::Value::take))
        && sanitize_failure_with_code(&mut response, redactor, code)
    {
        if let Some(usage) = safe_usage {
            response["usage"] = usage;
        }
        return crate::protocol::sse::format_frame(
            Some("response.failed"),
            &json!({"type":"response.failed", "response":response, "request_id":request_id})
                .to_string(),
        );
    }
    let mut frame = crate::protocol::stream_error_public(protocol, code, &detail, Some(request_id));
    if code == ErrorCode::CyberPolicy {
        frame = with_cyber_code(&frame);
    }
    if let Some(usage) = safe_usage {
        frame = with_safe_usage(&frame, protocol, usage);
    }
    frame
}

/// 判断清洗后的 `usage` 对象里是否已经分别包含输入用量与输出用量。
fn usage_completeness(usage: &serde_json::Value) -> (bool, bool) {
    let has_in = usage.get("input_tokens").is_some()
        || usage.get("prompt_tokens").is_some()
        || usage.get("promptTokenCount").is_some();
    // Gemini `thoughtsTokenCount` 仅代表思考用量，不能单独代表完整输出用量
    // （候选正文 `candidatesTokenCount` 可能在下一帧到达）。
    let has_out = usage.get("output_tokens").is_some()
        || usage.get("completion_tokens").is_some()
        || usage.get("candidatesTokenCount").is_some();
    (has_in, has_out)
}

/// 原始错误帧里已经带了哪些白名单数值用量（输入 / 输出）。
fn raw_frame_usage_flags(raw: &[u8]) -> (bool, bool) {
    let parsed = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(raw));
    serde_json::from_str::<serde_json::Value>(&parsed.data)
        .ok()
        .and_then(|payload| extract_safe_usage(&payload))
        .map(|usage| usage_completeness(&usage))
        .unwrap_or((false, false))
}

/// 从上游 JSON 帧中按优先级逐个候选提取白名单纯数值 `usage`（绝不携带任何字符串或供应商字段）。
///
/// 逐个对候选调用 `sanitize_usage`，避免 `response.usage: null` 或空对象阻断回退到顶层 `usage`。
fn extract_safe_usage(payload: &serde_json::Value) -> Option<serde_json::Value> {
    let root = payload
        .as_array()
        .and_then(|arr| arr.first())
        .unwrap_or(payload);
    [
        "/response/usage",
        "/message/usage",
        "/usage",
        "/usageMetadata",
    ]
    .into_iter()
    .find_map(|path| root.pointer(path).and_then(sanitize_usage))
}

/// 清洗 `usage` 对象：仅保留各协议标准 Token 整数字段及显式白名单的 `*_tokens_details` 整数字段
/// 与 Gemini `usageMetadata` 标准字段（含白名单枚举模态的 `*TokensDetails` 数组）。
fn sanitize_usage(raw: &serde_json::Value) -> Option<serde_json::Value> {
    const INPUT_DETAIL_KEYS: &[&str] = &[
        "cached_tokens",
        "audio_tokens",
        "text_tokens",
        "image_tokens",
    ];
    const OUTPUT_DETAIL_KEYS: &[&str] = &[
        "reasoning_tokens",
        "audio_tokens",
        "text_tokens",
        "image_tokens",
        "accepted_prediction_tokens",
        "rejected_prediction_tokens",
    ];
    const GEMINI_MODALITIES: &[&str] = &[
        "TEXT",
        "IMAGE",
        "AUDIO",
        "VIDEO",
        "DOCUMENT",
        "MODALITY_UNSPECIFIED",
    ];
    let obj = raw.as_object()?;
    let mut clean = serde_json::Map::new();
    for key in [
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "input_tokens",
        "output_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
        "promptTokenCount",
        "candidatesTokenCount",
        "thoughtsTokenCount",
        "cachedContentTokenCount",
        "toolUsePromptTokenCount",
        "totalTokenCount",
    ] {
        if let Some(n) = obj.get(key).and_then(serde_json::Value::as_u64) {
            clean.insert(key.into(), json!(n));
        }
    }
    for (detail_key, allowed) in [
        ("prompt_tokens_details", INPUT_DETAIL_KEYS),
        ("input_tokens_details", INPUT_DETAIL_KEYS),
        ("completion_tokens_details", OUTPUT_DETAIL_KEYS),
        ("output_tokens_details", OUTPUT_DETAIL_KEYS),
    ] {
        if let Some(sub) = obj.get(detail_key).and_then(serde_json::Value::as_object) {
            let mut sub_clean = serde_json::Map::new();
            for &k in allowed {
                if let Some(n) = sub.get(k).and_then(serde_json::Value::as_u64) {
                    sub_clean.insert(k.into(), json!(n));
                }
            }
            if !sub_clean.is_empty() {
                clean.insert(detail_key.into(), serde_json::Value::Object(sub_clean));
            }
        }
    }
    for array_key in [
        "promptTokensDetails",
        "candidatesTokensDetails",
        "cacheTokensDetails",
    ] {
        if let Some(items) = obj.get(array_key).and_then(serde_json::Value::as_array) {
            let mut clean_items = Vec::new();
            for item in items {
                let Some(item_obj) = item.as_object() else {
                    continue;
                };
                let Some(token_count) = item_obj
                    .get("tokenCount")
                    .and_then(serde_json::Value::as_u64)
                else {
                    continue;
                };
                let mut entry = serde_json::Map::new();
                if let Some(modality) = item_obj
                    .get("modality")
                    .and_then(serde_json::Value::as_str)
                    .filter(|m| GEMINI_MODALITIES.contains(m))
                {
                    entry.insert("modality".into(), json!(modality));
                }
                entry.insert("tokenCount".into(), json!(token_count));
                clean_items.push(serde_json::Value::Object(entry));
            }
            if !clean_items.is_empty() {
                clean.insert(array_key.into(), serde_json::Value::Array(clean_items));
            }
        }
    }
    (!clean.is_empty()).then_some(serde_json::Value::Object(clean))
}

/// 把已清洗的纯数值 `usage` 附加到网关构造的错误帧顶层，供外层结算吸收真实用量。
fn with_safe_usage(
    frame: &axum::body::Bytes,
    protocol: Protocol,
    usage: serde_json::Value,
) -> axum::body::Bytes {
    let parsed = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(frame));
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&parsed.data) else {
        return frame.clone();
    };
    if let Some(obj) = value.as_object_mut() {
        let field = if protocol == Protocol::Gemini {
            "usageMetadata"
        } else {
            "usage"
        };
        obj.insert(field.into(), usage);
        return crate::protocol::sse::format_frame(parsed.event.as_deref(), &value.to_string());
    }
    frame.clone()
}

/// 错误帧之后若上游补发了携带真实 `usage` 的尾帧，提取并重编码为仅含白名单数值用量的
/// 安全帧交给外层结算吸收，同时返回是否包含输入/输出用量；其余非用量尾帧一律丢弃，
/// 防止泄漏上游调试信息。
fn trailing_safe_usage_frame(
    raw: &[u8],
    protocol: Protocol,
) -> Option<(axum::body::Bytes, bool, bool)> {
    let parsed = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(raw));
    if parsed.is_done_marker() || parsed.data.is_empty() {
        return None;
    }
    let payload = serde_json::from_str::<serde_json::Value>(&parsed.data).ok()?;
    let usage = extract_safe_usage(&payload)?;
    let (has_in, has_out) = usage_completeness(&usage);
    let frame = match protocol {
        Protocol::OpenAiChat => crate::protocol::sse::format_frame(
            None,
            &json!({"choices": [], "usage": usage}).to_string(),
        ),
        Protocol::AnthropicMessages => crate::protocol::sse::format_frame(
            Some("message_delta"),
            &json!({"type": "message_delta", "delta": {}, "usage": usage}).to_string(),
        ),
        Protocol::OpenAiResponses => crate::protocol::sse::format_frame(
            Some("response.in_progress"),
            &json!({
                "type": "response.in_progress",
                "response": {"object": "response", "status": "in_progress", "output": [], "usage": usage}
            })
            .to_string(),
        ),
        Protocol::Gemini => crate::protocol::sse::format_frame(
            None,
            &json!({"candidates": [], "usageMetadata": usage}).to_string(),
        ),
    };
    Some((frame, has_in, has_out))
}

const CYBER_POLICY: &str = "cyber_policy";

/// 把网关错误帧的错误码换成 cyber_policy；没有 `error` 对象的形状（Responses 的
/// 裸 error 事件）补一个，下游按 `error.code` 识别。
fn with_cyber_code(frame: &axum::body::Bytes) -> axum::body::Bytes {
    let frame = crate::protocol::sse::parse_frame(&String::from_utf8_lossy(frame));
    let mut value: serde_json::Value = serde_json::from_str(&frame.data).unwrap_or_default();
    if value.get("code").is_some() {
        value["code"] = json!(CYBER_POLICY);
    }
    match value
        .get_mut("error")
        .and_then(serde_json::Value::as_object_mut)
    {
        Some(error) => {
            error.insert("code".into(), json!(CYBER_POLICY));
        }
        None => {
            let message = value.get("message").cloned().unwrap_or_default();
            value["error"] = json!({"code": CYBER_POLICY, "message": message});
        }
    }
    crate::protocol::sse::format_frame(frame.event.as_deref(), &value.to_string())
}

/// HTTP 与流式错误都要求同一个字段明确说明无法校验并要求重建会话。
pub(super) fn requires_client_context_rebuild(message: &str) -> bool {
    let lower = message.trim().to_ascii_lowercase();
    let text = lower.strip_prefix("the ").unwrap_or(&lower);
    let Some((subject, instruction)) = text
        .strip_prefix("upstream could not validate ")
        .and_then(|reason| reason.split_once(". "))
    else {
        return false;
    };
    let instruction = instruction.strip_prefix("please ").unwrap_or(instruction);
    (subject.ends_with(" context") || subject.ends_with(" conversation"))
        && subject
            .bytes()
            .all(|b| b.is_ascii_alphabetic() || b == b' ')
        && instruction.strip_suffix('.').unwrap_or(instruction)
            == "rebuild the conversation context in the client"
}

/// 将流内/SSE 上游错误帧归类为稳定的网关错误码（不泄漏供应商自定义错误码）。
///
/// 仅匹配明确公开的标准错误码与错误文案；未知供应商错误码一律兜底为
/// [`ErrorCode::UpstreamProtocolError`]。
pub(crate) fn classify_stream_error(
    payload: Option<&serde_json::Value>,
    message: &str,
) -> ErrorCode {
    let root = payload.map(|p| p.as_array().and_then(|arr| arr.first()).unwrap_or(p));
    let codes: Vec<String> = root
        .into_iter()
        .flat_map(|r| {
            [
                "/error/code",
                "/response/error/code",
                "/code",
                "/akhub_error_code",
                "/error/akhub_error_code",
            ]
            .into_iter()
            .filter_map(|ptr| r.pointer(ptr).and_then(serde_json::Value::as_str))
            .map(str::to_ascii_lowercase)
        })
        .collect();
    let types: Vec<String> = root
        .into_iter()
        .flat_map(|r| {
            ["/error/type", "/response/error/type"]
                .into_iter()
                .filter_map(|ptr| r.pointer(ptr).and_then(serde_json::Value::as_str))
                .map(str::to_ascii_lowercase)
        })
        .collect();
    let status = root
        .and_then(|r| r.pointer("/error/status"))
        .and_then(serde_json::Value::as_str);
    // 调用方（如 Sniffer）可能已将展示用的 `message` 截断到 200 字符；
    // 优先合并原始 JSON payload 里的完整消息再做关键词匹配，避免长文案漏判。
    let raw_messages = ["/error/message", "/response/error/message", "/message"].map(|path| {
        root.and_then(|r| r.pointer(path))
            .and_then(serde_json::Value::as_str)
    });
    let mut full_message = message.to_string();
    for text in raw_messages.iter().flatten().copied() {
        if !text.is_empty() && !full_message.contains(text) {
            if !full_message.is_empty() {
                full_message.push(' ');
            }
            full_message.push_str(text);
        }
    }
    let lower = full_message.to_ascii_lowercase();

    // 1. CyberPolicy（优先于泛化内容审核：sub2api 依赖 error.code == "cyber_policy" 按量计费）。
    if codes.iter().any(|c| c == CYBER_POLICY)
        || [
            "cybersecurity risk",
            "cyber policy",
            "cyber_policy",
            "daybreak access",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return ErrorCode::CyberPolicy;
    }

    // 2. ContextLengthExceeded
    if codes.iter().any(|c| c == "context_length_exceeded")
        || [
            "context_length_exceeded",
            "exceeds the context window",
            "maximum context length",
            "prompt is too long",
            "input is too long",
            "exceeds the maximum number of tokens",
            "token count exceeds",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
        || (lower.contains("context window")
            && (lower.contains("exceed") || lower.contains("too long") || lower.contains("limit")))
        || (full_message.contains("上下文")
            && (full_message.contains("超长")
                || full_message.contains("超出")
                || full_message.contains("超过")))
    {
        return ErrorCode::ContextLengthExceeded;
    }

    // 3. ContentFiltered（排除可归因的参数错误措辞）。
    let has_content_filter_code = codes.iter().any(|c| {
        matches!(
            c.as_str(),
            "content_filtered"
                | "content_filter"
                | "content_policy_violation"
                | "content_policy"
                | "moderation_blocked"
        )
    });
    let has_content_filter_text = [
        "content filtering",
        "content filter",
        "content_filter",
        "content_policy",
        "content policy",
        "safety system",
        "blocked by upstream",
        "responsible ai",
        "prohibited_content",
        "harm_category_",
        "内容审核",
        "敏感词",
        "内容安全",
        "违规内容",
    ]
    .iter()
    .any(|needle| lower.contains(needle));
    let attributable_param_error = [
        "content_type",
        "invalid",
        "must be",
        "required",
        "missing",
        "unsupported",
        "not supported",
        "parameter",
    ]
    .iter()
    .any(|needle| lower.contains(needle));
    if has_content_filter_code || (has_content_filter_text && !attributable_param_error) {
        return ErrorCode::ContentFiltered;
    }

    // 4. SessionUnroutable
    if codes.iter().any(|c| c == "session_unroutable")
        || [
            "can no longer be routed",
            "routed to its original account",
            "start a new claude code session",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
        || (lower.contains("encrypted")
            && [
                "could not be decrypted",
                "could not be verified",
                "decryption failed",
                "verification failed",
            ]
            .iter()
            .any(|needle| lower.contains(needle)))
    {
        return ErrorCode::SessionUnroutable;
    }

    // 5. RateLimited
    if codes.iter().chain(types.iter()).any(|s| {
        matches!(
            s.as_str(),
            "rate_limited" | "rate_limit_exceeded" | "rate_limit_error"
        )
    }) || status == Some("RESOURCE_EXHAUSTED")
        || lower.contains("rate limit exceeded")
        || lower.contains("too many requests")
    {
        return ErrorCode::RateLimited;
    }

    // 6. UpstreamTimeout
    if codes.iter().any(|c| c == "upstream_timeout") || status == Some("DEADLINE_EXCEEDED") {
        return ErrorCode::UpstreamTimeout;
    }

    // 7. UpstreamExhausted
    if codes.iter().any(|c| c == "upstream_exhausted") {
        return ErrorCode::UpstreamExhausted;
    }

    // 跨协议转换已按完整数据分类。输出帧的消息是展示用摘要，不能据此改写原判定。
    if codes.iter().any(|code| code == "upstream_protocol_error") {
        return ErrorCode::UpstreamProtocolError;
    }

    // 上游能先回 200 再发送明确的拒绝或断流事件。仅认明确的上游标记，
    // 不把普通的 permission_error、内容审核或客户端鉴权失败当成上游账号停用。
    // 展示文本可能已经截断或脱敏。只有完全没有原始消息时才用它识别原因。
    let mut originals = raw_messages
        .into_iter()
        .flatten()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .peekable();
    let fallback = originals.peek().is_none().then_some(message.trim());
    let mut reasons = originals.chain(fallback);
    let has_reason = |matches: fn(&str) -> bool| {
        reasons
            .clone()
            .any(|reason| matches(&reason.to_ascii_lowercase()))
    };
    if codes.iter().any(|c| c == "upstream_access_denied")
        || has_reason(|reason| {
            reason == "upstream access forbidden"
                || reason.starts_with("upstream access forbidden, please contact administrator")
        })
    {
        return ErrorCode::UpstreamAccessDenied;
    }
    if codes.iter().any(|c| {
        matches!(
            c.as_str(),
            "upstream_connection_aborted"
                | "upstream_stream_read_error"
                | "upstream_stream_truncated"
        )
    }) || has_reason(|reason| {
        reason == "upstream http/2 stream failed"
            || reason.starts_with("upstream stream interrupted, please resend the request")
    }) || reasons.clone().all(|reason| {
        reason.eq_ignore_ascii_case("upstream response stream was interrupted")
            || reason.eq_ignore_ascii_case("upstream response stream ended before completion")
    }) {
        return ErrorCode::UpstreamConnectionAborted;
    }

    // 有些上游在排队时已发送流式响应头，随后才报告并发已满。
    // 明确的并发错误沿用限流处理，不从任意“请重试”或截断的展示文本推断。
    if codes.iter().any(|code| code == "gateway_concurrency_limit")
        || reasons.clone().all(|reason| {
            reason.eq_ignore_ascii_case("Concurrency limit exceeded for user, please retry later")
                || reason.eq_ignore_ascii_case(
                    "Concurrency limit exceeded for account, please retry later",
                )
        })
    {
        return ErrorCode::RateLimited;
    }

    // 完整字段之间有矛盾时不按单条提示推断，保留未知错误分类。
    if reasons.clone().all(requires_client_context_rebuild) {
        return ErrorCode::SessionUnroutable;
    }
    if reasons.all(|reason| {
        matches!(
            reason.to_ascii_lowercase().as_str(),
            "the service is temporarily unavailable."
                | "the service is temporarily unavailable. please retry later."
        )
    }) {
        return ErrorCode::UpstreamExhausted;
    }

    // 8. 兜底为协议错误（绝不透传供应商自定义错误码）。
    ErrorCode::UpstreamProtocolError
}

/// HTTP 200 的异步失败只保留安全任务字段和脱敏原因。
pub(crate) fn sanitize_failure(value: &mut serde_json::Value, redactor: &ErrorRedactor) -> bool {
    sanitize_failure_with_code(value, redactor, ErrorCode::UpstreamProtocolError)
}

fn sanitize_failure_with_code(
    value: &mut serde_json::Value,
    redactor: &ErrorRedactor,
    code: ErrorCode,
) -> bool {
    let detail = redactor.payload(value);
    let failed = matches!(
        value.get("status").and_then(|v| v.as_str()),
        Some("failed" | "error" | "blocked")
    ) || value.get("error").is_some_and(|v| !v.is_null());
    if failed && let Some(object) = value.as_object_mut() {
        object.retain(|key, _| {
            matches!(
                key.as_str(),
                "id" | "task_id"
                    | "object"
                    | "status"
                    | "created_at"
                    | "expires_at"
                    | "completed_at"
                    | "usage"
            )
        });
        if let Some(usage) = object.get("usage").and_then(sanitize_usage) {
            object.insert("usage".into(), usage);
        } else {
            object.remove("usage");
        }
        object.insert(
            "error".into(),
            json!({"code": code.as_str(), "message": detail.as_str()}),
        );
    }
    failed
}

/// 第一期定义的全部网关错误码（§18.1）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    AuthInvalid,
    ModelNotFound,
    /// 请求的路径不存在。
    RouteNotFound,
    /// 异步资源/任务/文件/批次不存在、已过期，或不属于当前分组。
    ResourceNotFound,
    /// 异步生图任务不存在、已过期，或不属于当前分组（§14.9）。
    ImageTaskNotFound,
    NoEligibleTarget,
    MultiplierUnknown,
    MultiplierExceeded,
    QueueFull,
    QueueTimeout,
    RequestTooLarge,
    UnsupportedParameter,
    UpstreamTimeout,
    UpstreamExhausted,
    ResponseStateExpired,
    RateLimited,
    UpstreamProtocolError,
    UpstreamAccessDenied,
    UpstreamConnectionAborted,
    /// 中转站的内容审核拒绝了这份输入（§13.3）。
    ///
    /// 现场（2026-10-23）：`Request was blocked by upstream content filtering`。
    /// 这句话没说是哪个参数不对，也不是客户端能把请求改对的错误——它是**这个
    /// 账号自己的**审核策略，同一份请求在别的账号上是能过的。所以它与
    /// `unsupported_parameter` 必须分开：前者要换渠道、且要让用户知道被拦在哪，
    /// 后者换到哪都是同一个结果。
    /// 上游网络安全策略拦截（如 OpenAI Daybreak / `cyber_policy` 风控）。
    CyberPolicy,
    /// 输入超出上游模型的上下文窗口上限。
    ContextLengthExceeded,
    ContentFiltered,
    /// 上游已经把这个会话**钉在某个账号/渠道**上了，换账号就路由不过去（§13.3）。
    ///
    /// 现场（2026-10-25，ccmax / opus-5-5 / wishtoapp）：
    /// `This conversation can no longer be routed to its original account.`
    /// `Start a new Claude Code session.`
    ///
    /// 即上游保存了会话的加密上下文状态，只有当初接单的那个渠道解得开。
    /// 与 `ContentFiltered` 一样是"换个账号可能就过"，所以也该换渠道重试；
    /// 但它**不是**账号故障，罚分会把健康账号冷却掉，而且冷却了也没用。
    SessionUnroutable,
    InternalError,
}

/// 客户端在流结束前断开连接（§18.1、§24.1）。
///
/// 与 New API / sub2api 的 `end_reason=client_gone` 同义。它只会写进请求记录，
/// 不会作为响应返回给任何客户端——下游已经走了，没有收件人。
pub const CLIENT_GONE: &str = "client_gone";

impl ErrorCode {
    /// 未经过账号上下文脱敏的内部诊断使用通用提示；业务原因走 PublicMessage。
    pub fn public_message(self, detail: &str) -> &str {
        match self {
            Self::UpstreamTimeout => "请求处理超时，请稍后重试",
            Self::UpstreamExhausted | Self::NoEligibleTarget => "服务暂时不可用，请稍后重试",
            Self::UpstreamProtocolError => "服务响应异常，请稍后重试",
            Self::UpstreamAccessDenied => "上游暂时拒绝访问，请联系管理员并提供请求编号",
            Self::UpstreamConnectionAborted => "上游响应中断，请稍后重试",
            Self::InternalError => "服务内部错误，请联系管理员并提供请求编号",
            Self::RateLimited => "请求频率超限，请稍后重试",
            Self::QueueFull => "请求队列已满，请稍后重试",
            Self::QueueTimeout => "请求排队超时，请稍后重试",
            Self::MultiplierUnknown | Self::MultiplierExceeded => "当前模型暂不可用，请联系管理员",
            // 内容审核是唯一一种"换个账号可能就过"的拒绝：如实说，别让客户端
            // 以为自己的参数写错了（§13.3）。
            Self::CyberPolicy => "请求内容触发上游安全策略拦截，请调整表述后重试",
            Self::ContextLengthExceeded => {
                "输入内容超出模型上下文窗口上限，请精简上下文或开启新会话后重试"
            }
            Self::ContentFiltered => "请求内容被上游内容审核拒绝，换用其它渠道或调整输入后重试",
            // 上游把会话钉在某个渠道上了：换个渠道可能就过，但客户端多半要新开会话。
            Self::SessionUnroutable => {
                "上游无法继续当前会话。请在客户端开启新会话并补充必要的背景信息。"
            }
            _ => detail,
        }
    }
    /// 全部稳定错误码。
    ///
    /// 后台按它校验请求记录的 `error_code` 筛选参数：有了这份清单，填错一个码
    /// 会拿到明确的 400 与可选值列表，而不是一个看起来"就是没有记录"的空列表。
    pub const ALL: &'static [Self] = &[
        Self::AuthInvalid,
        Self::ModelNotFound,
        Self::RouteNotFound,
        Self::ResourceNotFound,
        Self::ImageTaskNotFound,
        Self::NoEligibleTarget,
        Self::MultiplierUnknown,
        Self::MultiplierExceeded,
        Self::QueueFull,
        Self::QueueTimeout,
        Self::RequestTooLarge,
        Self::UnsupportedParameter,
        Self::UpstreamTimeout,
        Self::UpstreamExhausted,
        Self::ResponseStateExpired,
        Self::RateLimited,
        Self::UpstreamProtocolError,
        Self::UpstreamAccessDenied,
        Self::UpstreamConnectionAborted,
        Self::CyberPolicy,
        Self::ContextLengthExceeded,
        Self::ContentFiltered,
        Self::SessionUnroutable,
        Self::InternalError,
    ];

    /// 只会出现在请求记录里、不会作为响应返回的结局标识（§24.1）。
    pub const RECORD_ONLY: &'static [&'static str] = &[CLIENT_GONE];

    /// 请求记录 `error_code` 列的全部合法取值（稳定错误码 + 只进记录的标识）。
    pub fn record_codes() -> Vec<&'static str> {
        ErrorCode::ALL
            .iter()
            .map(|code| code.as_str())
            .chain(ErrorCode::RECORD_ONLY.iter().copied())
            .collect()
    }

    /// 这个字符串是不是一个合法的记录错误码。
    pub fn is_record_code(code: &str) -> bool {
        ErrorCode::record_codes().contains(&code)
    }

    /// 对外稳定的错误码字符串。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AuthInvalid => "auth_invalid",
            Self::ModelNotFound => "model_not_found",
            Self::RouteNotFound => "route_not_found",
            Self::ResourceNotFound => "resource_not_found",
            Self::ImageTaskNotFound => "image_task_not_found",
            Self::NoEligibleTarget => "no_eligible_target",
            Self::MultiplierUnknown => "multiplier_unknown",
            Self::MultiplierExceeded => "multiplier_exceeded",
            Self::QueueFull => "queue_full",
            Self::QueueTimeout => "queue_timeout",
            Self::RequestTooLarge => "request_too_large",
            Self::UnsupportedParameter => "unsupported_parameter",
            Self::UpstreamTimeout => "upstream_timeout",
            Self::UpstreamExhausted => "upstream_exhausted",
            Self::ResponseStateExpired => "response_state_expired",
            Self::RateLimited => "rate_limited",
            Self::UpstreamProtocolError => "upstream_protocol_error",
            Self::UpstreamAccessDenied => "upstream_access_denied",
            Self::UpstreamConnectionAborted => "upstream_connection_aborted",
            Self::CyberPolicy => "cyber_policy",
            Self::ContextLengthExceeded => "context_length_exceeded",
            Self::ContentFiltered => "content_filtered",
            Self::SessionUnroutable => "session_unroutable",
            Self::InternalError => "internal_error",
        }
    }

    /// §18.3 的映射表。可重试类返回 429/5xx，其余快速失败。
    pub fn status(self) -> StatusCode {
        match self {
            Self::QueueFull | Self::QueueTimeout | Self::RateLimited => {
                StatusCode::TOO_MANY_REQUESTS
            }
            Self::NoEligibleTarget | Self::UpstreamExhausted => StatusCode::SERVICE_UNAVAILABLE,
            Self::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            Self::UpstreamProtocolError
            | Self::UpstreamAccessDenied
            | Self::UpstreamConnectionAborted => StatusCode::BAD_GATEWAY,
            Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
            Self::MultiplierUnknown | Self::MultiplierExceeded => StatusCode::FORBIDDEN,
            Self::AuthInvalid => StatusCode::UNAUTHORIZED,
            Self::ModelNotFound
            | Self::RouteNotFound
            | Self::ResourceNotFound
            | Self::ResponseStateExpired
            | Self::ImageTaskNotFound => StatusCode::NOT_FOUND,
            Self::UnsupportedParameter | Self::ContextLengthExceeded => StatusCode::BAD_REQUEST,
            Self::CyberPolicy | Self::ContentFiltered | Self::SessionUnroutable => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            Self::RequestTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        }
    }

    /// 客户端是否应当退避后重试。
    pub fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::QueueFull
                | Self::QueueTimeout
                | Self::RateLimited
                | Self::NoEligibleTarget
                | Self::UpstreamExhausted
                | Self::UpstreamTimeout
                | Self::UpstreamProtocolError
                | Self::UpstreamAccessDenied
                | Self::UpstreamConnectionAborted
                | Self::InternalError
        )
    }

    /// OpenAI 错误对象的 `type` 字段。
    fn openai_type(self) -> &'static str {
        match self.status() {
            StatusCode::UNAUTHORIZED => "authentication_error",
            StatusCode::NOT_FOUND => "invalid_request_error",
            StatusCode::BAD_REQUEST => "invalid_request_error",
            StatusCode::PAYLOAD_TOO_LARGE | StatusCode::UNPROCESSABLE_ENTITY => {
                "invalid_request_error"
            }
            StatusCode::FORBIDDEN => "permission_error",
            StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
            _ => "api_error",
        }
    }

    /// 流内错误帧用的 OpenAI `type`（§18.2）。与完整响应同口径。
    pub fn openai_type_for_stream(self) -> &'static str {
        self.openai_type()
    }

    /// 流内错误帧用的 Anthropic `error.type`（§18.2）。
    pub fn anthropic_type_for_stream(self) -> &'static str {
        self.anthropic_type()
    }

    /// Gemini REST / Google RPC 错误状态名。
    pub fn gemini_status(self) -> &'static str {
        match self.status() {
            StatusCode::UNAUTHORIZED => "UNAUTHENTICATED",
            StatusCode::FORBIDDEN => "PERMISSION_DENIED",
            StatusCode::NOT_FOUND => "NOT_FOUND",
            StatusCode::BAD_REQUEST
            | StatusCode::PAYLOAD_TOO_LARGE
            | StatusCode::UNPROCESSABLE_ENTITY => "INVALID_ARGUMENT",
            StatusCode::TOO_MANY_REQUESTS => "RESOURCE_EXHAUSTED",
            StatusCode::GATEWAY_TIMEOUT => "DEADLINE_EXCEEDED",
            StatusCode::SERVICE_UNAVAILABLE => "UNAVAILABLE",
            _ => "INTERNAL",
        }
    }

    /// Anthropic 错误对象的 `error.type` 字段。
    fn anthropic_type(self) -> &'static str {
        match self.status() {
            StatusCode::UNAUTHORIZED => "authentication_error",
            StatusCode::FORBIDDEN => "permission_error",
            StatusCode::NOT_FOUND => "not_found_error",
            StatusCode::BAD_REQUEST => "invalid_request_error",
            StatusCode::UNPROCESSABLE_ENTITY => "invalid_request_error",
            StatusCode::PAYLOAD_TOO_LARGE => "request_too_large",
            StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
            StatusCode::GATEWAY_TIMEOUT | StatusCode::SERVICE_UNAVAILABLE => "overloaded_error",
            _ => "api_error",
        }
    }
}

/// 一个可直接返回给下游的网关错误。
#[derive(Debug, Clone)]
pub struct GatewayError {
    pub code: ErrorCode,
    pub message: String,
    /// 按下游协议决定错误体形状；未知入口时按 OpenAI 形状返回。
    pub protocol: Protocol,
    pub request_id: Option<String>,
    /// 可重试错误附带的建议等待秒数。
    pub retry_after: Option<u64>,
    public_detail: Option<PublicMessage>,
}

impl GatewayError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            protocol: Protocol::OpenAiChat,
            request_id: None,
            retry_after: None,
            public_detail: None,
        }
    }

    pub fn with_protocol(mut self, protocol: Protocol) -> Self {
        self.protocol = protocol;
        self
    }

    pub(crate) fn with_public_message(mut self, message: PublicMessage) -> Self {
        self.public_detail = Some(message);
        self
    }

    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    pub fn with_retry_after(mut self, seconds: u64) -> Self {
        self.retry_after = Some(seconds);
        self
    }

    /// 按下游协议构造错误体（§18.2）。
    pub fn body(&self) -> serde_json::Value {
        let message = self
            .public_detail
            .as_ref()
            .map(PublicMessage::as_str)
            .unwrap_or_else(|| self.code.public_message(&self.message));
        match self.protocol {
            Protocol::AnthropicMessages => json!({
                "type": "error",
                "error": {
                    "type": self.code.anthropic_type(),
                    "message": message,
                },
                "akhub_error_code": self.code.as_str(),
                "request_id": self.request_id,
            }),
            Protocol::OpenAiChat | Protocol::OpenAiResponses => json!({
                "error": {
                    "message": message,
                    "type": self.code.openai_type(),
                    "code": self.code.as_str(),
                    "param": serde_json::Value::Null,
                },
                "request_id": self.request_id,
            }),
            Protocol::Gemini => json!({
                "error": {
                    "code": self.code.status().as_u16(),
                    "message": message,
                    "status": self.code.gemini_status(),
                    "akhub_error_code": self.code.as_str(),
                    "request_id": self.request_id,
                }
            }),
        }
    }

    /// SSE 已经开始后使用的错误事件。此时状态码已经发出，只能在流内报错。
    pub fn sse_event(&self) -> String {
        match self.protocol {
            Protocol::AnthropicMessages => {
                format!("event: error\ndata: {}\n\n", self.body())
            }
            Protocol::OpenAiChat | Protocol::OpenAiResponses | Protocol::Gemini => {
                format!("data: {}\n\n", self.body())
            }
        }
    }
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        tracing::debug!(request_id = self.request_id, code = self.code.as_str(),
            detail = %crate::security::redact::text(&self.message), "网关错误诊断");
        let mut response = (self.code.status(), axum::Json(self.body())).into_response();
        let headers = response.headers_mut();
        if let Some(request_id) = self
            .request_id
            .as_deref()
            .and_then(|v| HeaderValue::from_str(v).ok())
        {
            headers.insert("x-akhub-request-id", request_id);
        }
        // 可重试错误必须带 Retry-After，否则客户端只能盲目立即重试。
        if self.code.is_retryable()
            && let Some(seconds) = self.retry_after.or(Some(default_retry_after(self.code)))
        {
            headers.insert(header::RETRY_AFTER, HeaderValue::from(seconds));
        }
        response
    }
}

/// 未显式给出等待时间时的保守默认值。
fn default_retry_after(code: ErrorCode) -> u64 {
    match code {
        ErrorCode::QueueFull | ErrorCode::QueueTimeout | ErrorCode::RateLimited => 5,
        _ => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fragmented_native_error_frames_are_replaced_without_touching_content() {
        use axum::body::{Body, Bytes, to_bytes};
        let normal = "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\r\n\r\n";
        for error in [
            "event: error\ndata: {\"error\":{\"message\":\"private-channel\"},\"provider\":\"secret\"}\n\n",
            "event: response.failed\ndata: {\"response\":{\"status\":\"failed\",\"error\":{\"message\":\"private-channel\"}}}\n\n",
            "data: {\"error\":{\"message\":\"private-channel\"}}",
        ] {
            let input = format!("{normal}{error}");
            let chunks: Vec<Result<Bytes, std::io::Error>> = input
                .as_bytes()
                .chunks(3)
                .map(|b| Ok(Bytes::copy_from_slice(b)))
                .collect();
            let body = private_stream(
                Body::from_stream(futures::stream::iter(chunks)),
                Protocol::OpenAiChat,
                "req_private",
                ErrorRedactor::new("private-channel", "https://upstream.example", "secret"),
            );
            let output = to_bytes(body, 10000).await.unwrap();
            let text = String::from_utf8(output.to_vec()).unwrap();
            assert!(text.starts_with(normal));
            assert!(text.contains("req_private"));
            assert!(text.contains("upstream_protocol_error"));
            assert!(!text.contains("private-channel"));
            assert!(!text.contains("secret"));
        }
    }

    #[test]
    fn cyber_policy_code_survives_redaction() {
        let redactor = ErrorRedactor::new("private-channel", "https://private.example", "tiny-key");
        let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"r\",\"status\":\"failed\",\"error\":{\"code\":\"cyber_policy\",\"message\":\"Request blocked by cyber policy.\"},\"provider\":\"private-channel\"}}\n\n";
        let bare = "event: error\ndata: {\"type\":\"error\",\"error\":{\"code\":\"cyber_policy\",\"message\":\"blocked\"}}\n\n";
        for (raw, protocol) in [
            (failed, Protocol::OpenAiResponses),
            (bare, Protocol::OpenAiResponses),
            (bare, Protocol::OpenAiChat),
            (bare, Protocol::AnthropicMessages),
        ] {
            let text = String::from_utf8(
                private_error_frame(raw.as_bytes(), protocol, "req_c", &redactor).to_vec(),
            )
            .unwrap();
            let frame = crate::protocol::sse::parse_frame(&text);
            let value: serde_json::Value = serde_json::from_str(&frame.data).unwrap();
            let code = value
                .pointer("/error/code")
                .or_else(|| value.pointer("/response/error/code"));
            assert_eq!(code, Some(&json!("cyber_policy")), "{protocol:?}: {text}");
            assert!(!text.contains("private-channel"), "{text}");
        }
        // 其它错误码照旧改写，不放行供应商自己的码。
        let other =
            "event: error\ndata: {\"error\":{\"code\":\"private_code\",\"message\":\"x\"}}\n\n";
        let text = String::from_utf8(
            private_error_frame(other.as_bytes(), Protocol::OpenAiChat, "req_c", &redactor)
                .to_vec(),
        )
        .unwrap();
        assert!(text.contains("upstream_protocol_error") && !text.contains("private_code"));
    }

    #[test]
    fn stream_rebuild_requires_an_affirmative_standalone_instruction() {
        for text in [
            "Upstream could not validate this conversation. Do not rebuild the conversation context in the client; retry later.",
            "Upstream could not validate this conversation. Do not rebuild the conversation context in the client.",
            "Upstream could not validate this conversation. Please rebuild the conversation context in the client. Invalid parameter.",
            "Upstream could not validate the input. Invalid parameter. Rebuild the conversation context in the client.",
            "Upstream could not validate the input. Please rebuild the conversation context in the client.",
        ] {
            assert!(!requires_client_context_rebuild(text), "{text}");
            assert_eq!(
                classify_stream_error(None, text),
                ErrorCode::UpstreamProtocolError
            );
        }
    }

    #[test]
    fn stream_error_never_prefers_truncated_display_text_to_a_complete_message() {
        let outage = "The service is temporarily unavailable.";
        for prefix in [
            outage,
            "The upstream could not validate the saved context. Please rebuild the conversation context in the client.",
        ] {
            let long = format!("{prefix:<200}Invalid parameter.");
            let body = json!({"response":{"error":{"message":long}}});
            for display in [&long[..200], long.as_str()] {
                assert_eq!(
                    classify_stream_error(Some(&body), display),
                    ErrorCode::UpstreamProtocolError
                );
            }
        }
        let conflict = json!({"error":{"message":outage},"message":"Invalid parameter."});
        assert_eq!(
            classify_stream_error(Some(&conflict), outage),
            ErrorCode::UpstreamProtocolError
        );
        let blank = json!({"error":{"message":"  "}});
        assert_eq!(
            classify_stream_error(Some(&blank), outage),
            ErrorCode::UpstreamExhausted
        );
    }

    #[test]
    fn stream_translation_keeps_the_classification_of_the_full_message() {
        let redactor = ErrorRedactor::new("relay", "https://example.invalid", "fake-key");
        for prefix in [
            "The service is temporarily unavailable.",
            "Upstream could not validate this conversation. Rebuild the conversation context in the client.",
        ] {
            let full = format!("{prefix:<200}Invalid parameter.");
            let body = json!({"response":{"error":{"message":full}}});
            let code = classify_stream_error(Some(&body), &full[..200]);
            assert_eq!(code, ErrorCode::UpstreamProtocolError);
            let summary = redactor.message(&full[..200]);
            for &protocol in Protocol::all() {
                let emitted = crate::protocol::stream_error_public(
                    protocol,
                    code,
                    &summary,
                    Some("req_test"),
                );
                let checked = private_error_frame(&emitted, protocol, "req_test", &redactor);
                let text = std::str::from_utf8(&checked).unwrap();
                assert!(text.contains(code.as_str()), "{protocol}: {text}");
            }
        }
    }

    #[test]
    fn stream_errors_use_complete_fields_and_keep_more_specific_causes() {
        let outage = "The service is temporarily unavailable. Please retry later.";
        let rebuild = "Upstream could not validate this conversation. Rebuild the conversation context in the client.";
        for (message, code) in [
            (outage, ErrorCode::UpstreamExhausted),
            (rebuild, ErrorCode::SessionUnroutable),
        ] {
            let event = json!({"response":{"error":{"message":message}}});
            assert_eq!(classify_stream_error(Some(&event), "truncated"), code);
            let limited = json!({"error":{"code":"rate_limit_exceeded","message":message}});
            assert_eq!(
                classify_stream_error(Some(&limited), message),
                ErrorCode::RateLimited
            );
        }
        for other in [
            "Upstream could not validate this field.",
            "Rebuild the conversation context in the client.",
            "Invalid parameter. The service is temporarily unavailable.",
            "The service is temporarily unavailable. Invalid parameter.",
        ] {
            assert_eq!(
                classify_stream_error(None, other),
                ErrorCode::UpstreamProtocolError
            );
        }
        let split = json!({"error":{"message":"Upstream could not validate this conversation."}});
        assert_eq!(
            classify_stream_error(
                Some(&split),
                "Rebuild the conversation context in the client."
            ),
            ErrorCode::UpstreamProtocolError
        );
    }

    #[test]
    fn classify_stream_error_separates_business_and_protocol_errors() {
        let cyber_msg = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request. If you’re doing authorized security work that requires more cyber permissive safeguards, apply for Daybreak access via https://example.com before retrying.";
        assert_eq!(
            classify_stream_error(
                Some(
                    &json!({"type": "response.failed", "response": {"status": "failed", "error": {"message": cyber_msg}}})
                ),
                cyber_msg,
            ),
            ErrorCode::CyberPolicy
        );
        // message-only Daybreak 拒绝经过 private_error_frame 也必须保留 cyber_policy 码供下游计费。
        let redactor = ErrorRedactor::new("private-channel", "https://example.com", "secret");
        let raw_cyber = format!(
            "event: response.failed\ndata: {}\n\n",
            json!({"type": "response.failed", "response": {"id": "r1", "status": "failed", "error": {"message": cyber_msg}}})
        );
        let cyber_out = String::from_utf8(
            private_error_frame(
                raw_cyber.as_bytes(),
                Protocol::OpenAiResponses,
                "req_cyber",
                &redactor,
            )
            .to_vec(),
        )
        .unwrap();
        assert!(
            cyber_out.contains(r#""code":"cyber_policy""#),
            "{cyber_out}"
        );
        // 超过 200 字符、关键词在截断位置之后的无 code 消息也必须从 payload 完整文案识别。
        let long_cyber_msg = format!(
            "{} This content was flagged for possible cybersecurity risk.",
            "a".repeat(240)
        );
        let truncated: String = long_cyber_msg.chars().take(200).collect();
        assert_eq!(
            classify_stream_error(
                Some(
                    &json!({"type": "response.failed", "response": {"status": "failed", "error": {"message": long_cyber_msg}}})
                ),
                &truncated,
            ),
            ErrorCode::CyberPolicy
        );

        let ctx_msg = "Your input exceeds the context window of this model. Please adjust your input and try again.";
        assert_eq!(
            classify_stream_error(
                Some(&json!({"error": {"code": "context_length_exceeded", "message": ctx_msg}})),
                ctx_msg,
            ),
            ErrorCode::ContextLengthExceeded
        );
        assert_eq!(
            classify_stream_error(None, ctx_msg),
            ErrorCode::ContextLengthExceeded
        );
        assert_eq!(
            classify_stream_error(None, "输入上下文超长，请缩短历史"),
            ErrorCode::ContextLengthExceeded
        );

        let filter_msg = "Request was blocked by upstream content filtering.";
        assert_eq!(
            classify_stream_error(None, filter_msg),
            ErrorCode::ContentFiltered
        );
        assert_eq!(
            classify_stream_error(None, "Invalid content_filter parameter: must be boolean"),
            ErrorCode::UpstreamProtocolError
        );
        assert_eq!(
            classify_stream_error(None, "content_filter is not supported"),
            ErrorCode::UpstreamProtocolError
        );
        assert_eq!(
            classify_stream_error(None, "unsupported content_filter value"),
            ErrorCode::UpstreamProtocolError
        );

        let unroutable_msg = "Encrypted function output content could not be decrypted or decoded.";
        assert_eq!(
            classify_stream_error(None, unroutable_msg),
            ErrorCode::SessionUnroutable
        );

        assert_eq!(
            classify_stream_error(
                Some(&json!({"error": {"type": "rate_limit_error", "message": "slow down"}})),
                "slow down",
            ),
            ErrorCode::RateLimited
        );
        assert_eq!(
            classify_stream_error(None, "Upstream rate limit exceeded, please retry later"),
            ErrorCode::RateLimited
        );

        // Gemini 单元素数组包裹与 DEADLINE_EXCEEDED / RESOURCE_EXHAUSTED
        assert_eq!(
            classify_stream_error(
                Some(&json!([{"error": {"status": "DEADLINE_EXCEEDED", "message": "timeout"}}])),
                "timeout",
            ),
            ErrorCode::UpstreamTimeout
        );
        assert_eq!(
            classify_stream_error(
                Some(&json!([{"error": {"status": "RESOURCE_EXHAUSTED", "message": "quota"}}])),
                "quota",
            ),
            ErrorCode::RateLimited
        );
        assert_eq!(
            classify_stream_error(
                Some(&json!({"error": {"code": "upstream_exhausted", "message": "exhausted"}})),
                "exhausted",
            ),
            ErrorCode::UpstreamExhausted
        );

        // 未知供应商错误码必须兜底为 upstream_protocol_error 且不泄漏。
        let raw_unknown = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"r2\",\"status\":\"failed\",\"error\":{\"code\":\"private_code\",\"message\":\"boom\"}}}\n\n";
        let unknown_out = String::from_utf8(
            private_error_frame(
                raw_unknown.as_bytes(),
                Protocol::OpenAiResponses,
                "req_unk",
                &redactor,
            )
            .to_vec(),
        )
        .unwrap();
        assert!(
            unknown_out.contains(r#""code":"upstream_protocol_error""#),
            "{unknown_out}"
        );
        assert!(!unknown_out.contains("private_code"), "{unknown_out}");
    }

    #[tokio::test]
    async fn private_stream_preserves_sanitized_usage_on_and_after_error_frames() {
        use axum::body::{Body, Bytes, to_bytes};
        let redactor = ErrorRedactor::new("private-channel", "https://private.example", "tiny-key");

        // 1) response.failed 顶层带 usage、response.usage 为 null，且 details 里把敏感
        // 渠道名用作整数字段键名：必须回退到顶层 usage、只保留白名单键名、彻底剥离敏感键。
        let top_usage = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"r\",\"status\":\"failed\",\"usage\":null,\"error\":{\"message\":\"private-channel failed\"}},\"usage\":{\"input_tokens\":1234,\"output_tokens\":56,\"input_tokens_details\":{\"cached_tokens\":900,\"private-channel\":77,\"vendor\":\"private-channel\"},\"output_tokens_details\":{\"reasoning_tokens\":12,\"tiny-key\":99},\"debug\":\"tiny-key\"}}\n\n";
        let out = String::from_utf8(
            private_error_frame(
                top_usage.as_bytes(),
                Protocol::OpenAiResponses,
                "req_u1",
                &redactor,
            )
            .to_vec(),
        )
        .unwrap();
        assert!(
            !out.contains("private-channel") && !out.contains("tiny-key"),
            "敏感字符串即使作为整数字段名也不得泄漏：{out}"
        );
        assert!(out.contains("\"input_tokens\":1234"), "{out}");
        assert!(out.contains("\"output_tokens\":56"), "{out}");
        assert!(out.contains("\"cached_tokens\":900"), "{out}");
        assert!(out.contains("\"reasoning_tokens\":12"), "{out}");

        // 2) Chat 裸错误帧自带 usage，以及错误帧之后上游补发的尾帧 usage 与杂项调试帧：
        // 数值 usage 必须保留（details 中敏感整数字段名同样丢弃），错误后的杂项调试帧绝不透传。
        let stream_input = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            "data: {\"error\":{\"message\":\"private-channel boom\"}}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":321,\"completion_tokens\":45,\"prompt_tokens_details\":{\"cached_tokens\":100,\"private-channel\":42},\"debug\":\"private-channel\"}}\n\n",
            "data: {\"debug\":\"private-channel trailing secret\"}\n\n",
        );
        let body = private_stream(
            Body::from(Bytes::from_static(stream_input.as_bytes())),
            Protocol::OpenAiChat,
            "req_u2",
            redactor,
        );
        let text = String::from_utf8(to_bytes(body, 10_000).await.unwrap().to_vec()).unwrap();
        assert!(text.contains("upstream_protocol_error"), "{text}");
        assert!(text.contains("\"prompt_tokens\":321"), "{text}");
        assert!(text.contains("\"completion_tokens\":45"), "{text}");
        assert!(text.contains("\"cached_tokens\":100"), "{text}");
        assert!(
            !text.contains("private-channel") && !text.contains("trailing secret"),
            "错误后的杂项调试帧及敏感整数字段名绝不能透传：{text}"
        );

        // 3) 错误帧只带输入用量、下一帧才带输出用量：必须继续读取直到收齐输出用量。
        let split_usage = concat!(
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"private-channel split\"},\"usage\":{\"input_tokens\":500}}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":88}}\n\n",
            "event: debug\ndata: {\"secret\":\"private-channel\"}\n\n",
        );
        let body_split = private_stream(
            Body::from(Bytes::from_static(split_usage.as_bytes())),
            Protocol::AnthropicMessages,
            "req_u3",
            ErrorRedactor::new("private-channel", "https://private.example", "tiny-key"),
        );
        let text_split =
            String::from_utf8(to_bytes(body_split, 10_000).await.unwrap().to_vec()).unwrap();
        assert!(text_split.contains("\"input_tokens\":500"), "{text_split}");
        assert!(text_split.contains("\"output_tokens\":88"), "{text_split}");
        assert!(
            !text_split.contains("private-channel"),
            "拆分尾帧场景同样不得泄漏敏感信息：{text_split}"
        );
    }

    #[test]
    fn asynchronous_failure_drops_vendor_fields() {
        let mut value = json!({"id":"task_1","status":"failed","message":"private-channel",
            "debug":"secret","error":{"provider":"private-channel"}});
        assert!(sanitize_failure(
            &mut value,
            &ErrorRedactor::new("private-channel", "https://upstream.example", "secret")
        ));
        assert_eq!(value["id"], "task_1");
        assert!(!value.to_string().contains("private-channel"));
        assert!(!value.to_string().contains("secret"));
    }

    #[test]
    fn stream_classification_survives_redaction_of_the_message_prefix() {
        let redactor = ErrorRedactor::new("Upstream", "https://test.invalid", "private-token");
        for (message, expected) in [
            (
                "Upstream access forbidden, please contact administrator",
                "upstream_access_denied",
            ),
            (
                "Upstream HTTP/2 stream failed",
                "upstream_connection_aborted",
            ),
        ] {
            let data = json!({"type":"response.failed","response":{"status":"failed","error":{"message":message}}});
            let raw = format!("event: response.failed\ndata: {data}\n\n");
            let frame = private_error_frame(
                raw.as_bytes(),
                Protocol::OpenAiResponses,
                "req_test",
                &redactor,
            );
            let text = std::str::from_utf8(&frame).unwrap();
            assert!(text.contains(expected), "{text}");
            assert!(!text.contains("Upstream"), "{text}");
        }
    }

    #[test]
    fn asynchronous_and_responses_errors_keep_actionable_reason() {
        let redactor = ErrorRedactor::new("private-channel", "https://private.example", "tiny-key");
        let detail = "private-channel: Unsupported size auto; use 1024x1024. tiny-key";
        let mut task = json!({"id":"task_1","status":"failed","error":{"message":detail},"debug":"private-channel"});
        assert!(sanitize_failure(&mut task, &redactor));
        let text = task.to_string();
        assert!(text.contains("Unsupported size auto; use 1024x1024"));
        assert!(!text.contains("private-channel") && !text.contains("tiny-key"));
        let raw = format!(
            "event: response.failed\ndata: {}\n\n",
            json!({"response":{
                "id":"resp_1","status":"failed","error":{"message":detail},"provider":"private-channel"
            }})
        );
        let output = private_error_frame(
            raw.as_bytes(),
            Protocol::OpenAiResponses,
            "req_public",
            &redactor,
        );
        let text = String::from_utf8(output.to_vec()).unwrap();
        assert!(text.contains("response.failed") && text.contains("req_public"));
        assert!(text.contains("Unsupported size auto; use 1024x1024"));
        assert!(!text.contains("private-channel") && !text.contains("tiny-key"));
    }

    #[test]
    fn upstream_details_never_reach_clients() {
        for protocol in [
            Protocol::OpenAiChat,
            Protocol::OpenAiResponses,
            Protocol::AnthropicMessages,
        ] {
            for code in [
                ErrorCode::UpstreamExhausted,
                ErrorCode::UpstreamTimeout,
                ErrorCode::UpstreamProtocolError,
                ErrorCode::CyberPolicy,
                ErrorCode::ContextLengthExceeded,
                ErrorCode::InternalError,
                ErrorCode::NoEligibleTarget,
                ErrorCode::RateLimited,
            ] {
                let error = GatewayError::new(code, "账号「私人渠道」 upstream.example secret")
                    .with_protocol(protocol)
                    .with_request_id("req_test");
                assert!(!error.body().to_string().contains("私人渠道"));
                assert!(!error.sse_event().contains("upstream.example"));
                assert!(error.sse_event().contains("req_test"));
            }
        }
    }

    /// 每个错误码都必须登记进 [`ErrorCode::ALL`]。
    ///
    /// 后台的 `error_code` 筛选按 `ALL` 校验，漏登记会让一个合法的筛选值被
    /// 400 拒掉。这里的 match 是穷尽的：新增错误码时它会编译失败，提醒同步。
    #[test]
    fn every_error_code_is_registered_for_the_record_filter() {
        for code in ErrorCode::ALL {
            let registered: &[ErrorCode] = match *code {
                ErrorCode::AuthInvalid
                | ErrorCode::ModelNotFound
                | ErrorCode::RouteNotFound
                | ErrorCode::ResourceNotFound
                | ErrorCode::ImageTaskNotFound
                | ErrorCode::NoEligibleTarget
                | ErrorCode::MultiplierUnknown
                | ErrorCode::MultiplierExceeded
                | ErrorCode::QueueFull
                | ErrorCode::QueueTimeout
                | ErrorCode::RequestTooLarge
                | ErrorCode::UnsupportedParameter
                | ErrorCode::UpstreamTimeout
                | ErrorCode::UpstreamExhausted
                | ErrorCode::ResponseStateExpired
                | ErrorCode::RateLimited
                | ErrorCode::UpstreamProtocolError
                | ErrorCode::UpstreamAccessDenied
                | ErrorCode::UpstreamConnectionAborted
                | ErrorCode::CyberPolicy
                | ErrorCode::ContextLengthExceeded
                | ErrorCode::ContentFiltered
                | ErrorCode::SessionUnroutable
                | ErrorCode::InternalError => ErrorCode::ALL,
            };
            assert!(registered.contains(code), "{code:?} 未登记进 ALL");
        }
    }

    /// 记录错误码清单必须包含流式结算写入的 `client_gone`（§24.1）。
    #[test]
    fn the_record_filter_accepts_the_abort_marker() {
        assert!(ErrorCode::is_record_code(CLIENT_GONE));
        assert!(ErrorCode::is_record_code("upstream_timeout"));
        assert!(
            !ErrorCode::is_record_code("upstream_timout"),
            "拼错的码必须被拒"
        );
        assert_eq!(ErrorCode::record_codes().len(), ErrorCode::ALL.len() + 1);
    }

    #[test]
    fn explicit_upstream_rejections_and_disconnects_have_distinct_safe_codes() {
        for (message, expected) in [
            (
                "Upstream access forbidden, please contact administrator",
                ErrorCode::UpstreamAccessDenied,
            ),
            (
                "Upstream HTTP/2 stream failed",
                ErrorCode::UpstreamConnectionAborted,
            ),
            (
                "Upstream stream interrupted, please resend the request. More detail.",
                ErrorCode::UpstreamConnectionAborted,
            ),
            ("Forbidden", ErrorCode::UpstreamProtocolError),
            (
                "User asked about upstream access forbidden",
                ErrorCode::UpstreamProtocolError,
            ),
        ] {
            assert_eq!(classify_stream_error(None, message), expected);
            assert!(ErrorCode::is_record_code(expected.as_str()));
            assert_eq!(expected.status(), StatusCode::BAD_GATEWAY);
            assert!(expected.is_retryable());
            assert!(!expected.public_message("sensitive").contains("sensitive"));
        }
    }

    #[test]
    fn concurrent_stream_capacity_is_not_a_protocol_error() {
        let busy = "Concurrency limit exceeded for user, please retry later";
        let exact = json!({"response":{"error":{"message":busy}}});
        assert_eq!(
            classify_stream_error(Some(&exact), "short"),
            ErrorCode::RateLimited
        );
        assert_eq!(
            classify_stream_error(
                Some(&json!({"error":{"code":"gateway_concurrency_limit"}})),
                ""
            ),
            ErrorCode::RateLimited
        );
        for body in [
            json!({"error":{"message":format!("Example: {busy}")}}),
            json!({"error":{"message":format!("{busy}{}Invalid argument"," ".repeat(220))}}),
            json!({"error":{"message":busy},"message":"Unknown request"}),
            json!({"error":{"message":busy,"code":"upstream_protocol_error"}}),
        ] {
            assert_eq!(
                classify_stream_error(Some(&body), busy),
                ErrorCode::UpstreamProtocolError
            );
        }
    }

    #[test]
    fn responses_stream_disconnects_require_a_clear_signal() {
        let interrupted = "Upstream response stream was interrupted";
        let truncated = "Upstream response stream ended before completion";
        for (message, code) in [
            (interrupted, "upstream_stream_read_error"),
            (truncated, "upstream_stream_truncated"),
        ] {
            for frame in [
                json!({"type":"response.failed","response":{"error":{"message":message}}}),
                json!({"error":{"code":code}}),
                json!({"code":code,"message":"Stream read failed"}),
            ] {
                assert_eq!(
                    classify_stream_error(Some(&frame), ""),
                    ErrorCode::UpstreamConnectionAborted
                );
            }
        }
        for frame in [
            json!({"error":{"message":"Upstream response stream was not interrupted"}}),
            json!({"error":{"message":format!("Example: {interrupted}")}}),
            json!({"error":{"message":format!("{interrupted}{}Unknown field"," ".repeat(220))}}),
            json!({"error":{"message":interrupted},"message":"Malformed response"}),
            json!({"error":{"message":interrupted,"code":"upstream_protocol_error"}}),
        ] {
            assert_eq!(
                classify_stream_error(Some(&frame), interrupted),
                ErrorCode::UpstreamProtocolError
            );
        }
    }

    #[test]
    fn status_mapping_matches_the_specification() {
        // §18.3 可重试
        assert_eq!(ErrorCode::QueueFull.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            ErrorCode::QueueTimeout.status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(
            ErrorCode::RateLimited.status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(
            ErrorCode::NoEligibleTarget.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            ErrorCode::UpstreamExhausted.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            ErrorCode::UpstreamTimeout.status(),
            StatusCode::GATEWAY_TIMEOUT
        );
        assert_eq!(
            ErrorCode::UpstreamProtocolError.status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            ErrorCode::InternalError.status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        // §18.3 不可重试
        assert_eq!(ErrorCode::MultiplierUnknown.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            ErrorCode::MultiplierExceeded.status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(ErrorCode::AuthInvalid.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(ErrorCode::ModelNotFound.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            ErrorCode::UnsupportedParameter.status(),
            StatusCode::BAD_REQUEST
        );
        // 内容审核不是"参数写错了"：用 422 把它与 400 分开，客户端据此可以判断
        // "换个渠道/换个说法还有救"而不是去改参数（§18.3、§13.3）。
        assert_eq!(
            ErrorCode::ContentFiltered.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert!(
            !ErrorCode::ContentFiltered.is_retryable(),
            "同一份输入重试还是被拦，重试标记交给客户端按提示决定"
        );
        assert_eq!(
            ErrorCode::CyberPolicy.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert!(!ErrorCode::CyberPolicy.is_retryable());
        assert_eq!(
            ErrorCode::ContextLengthExceeded.status(),
            StatusCode::BAD_REQUEST
        );
        assert!(!ErrorCode::ContextLengthExceeded.is_retryable());
        assert_eq!(
            ErrorCode::RequestTooLarge.status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            ErrorCode::ResponseStateExpired.status(),
            StatusCode::NOT_FOUND
        );
    }

    #[test]
    fn multiplier_errors_are_not_retryable() {
        // 走到 multiplier_unknown 说明宽限期已用完，重试是白搭（§18.3）。
        assert!(!ErrorCode::MultiplierUnknown.is_retryable());
        assert!(!ErrorCode::MultiplierExceeded.is_retryable());
        assert!(ErrorCode::NoEligibleTarget.is_retryable());
    }

    #[test]
    fn anthropic_body_uses_anthropic_shape() {
        let error = GatewayError::new(ErrorCode::ModelNotFound, "未知逻辑模型")
            .with_protocol(Protocol::AnthropicMessages);
        let body = error.body();
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "not_found_error");
        assert_eq!(body["akhub_error_code"], "model_not_found");
    }

    #[test]
    fn openai_body_uses_openai_shape() {
        let error = GatewayError::new(ErrorCode::AuthInvalid, "Key 无效");
        let body = error.body();
        assert_eq!(body["error"]["type"], "authentication_error");
        assert_eq!(body["error"]["code"], "auth_invalid");
        assert!(body.get("type").is_none());
    }

    #[test]
    fn retryable_errors_carry_retry_after() {
        let response = GatewayError::new(ErrorCode::QueueFull, "队列已满").into_response();
        assert!(response.headers().contains_key(header::RETRY_AFTER));

        let response = GatewayError::new(ErrorCode::AuthInvalid, "Key 无效").into_response();
        assert!(!response.headers().contains_key(header::RETRY_AFTER));
    }

    #[test]
    fn sse_error_events_follow_the_downstream_protocol() {
        let anthropic = GatewayError::new(ErrorCode::UpstreamProtocolError, "上游中断")
            .with_protocol(Protocol::AnthropicMessages)
            .sse_event();
        assert!(anthropic.starts_with("event: error\ndata: "));
        assert!(anthropic.ends_with("\n\n"));

        let openai = GatewayError::new(ErrorCode::UpstreamProtocolError, "上游中断").sse_event();
        assert!(openai.starts_with("data: "));

        let gemini = GatewayError::new(ErrorCode::ResourceNotFound, "资源不存在")
            .with_protocol(Protocol::Gemini)
            .with_request_id("req_g1");
        let gbody = gemini.body();
        assert_eq!(gbody["error"]["code"], 404);
        assert_eq!(gbody["error"]["status"], "NOT_FOUND");
        assert_eq!(gbody["error"]["akhub_error_code"], "resource_not_found");
        let gsse = gemini.sse_event();
        assert!(gsse.starts_with("data: "));
        assert!(!gsse.contains("event: error"));

        assert_eq!(ErrorCode::RouteNotFound.as_str(), "route_not_found");
        assert_eq!(ErrorCode::RouteNotFound.status(), StatusCode::NOT_FOUND);
        assert_eq!(ErrorCode::RouteNotFound.gemini_status(), "NOT_FOUND");
        assert_eq!(ErrorCode::ResourceNotFound.as_str(), "resource_not_found");
        assert_eq!(ErrorCode::ResourceNotFound.status(), StatusCode::NOT_FOUND);
        assert_eq!(ErrorCode::ResourceNotFound.gemini_status(), "NOT_FOUND");
        assert_eq!(
            ErrorCode::ImageTaskNotFound.as_str(),
            "image_task_not_found"
        );
    }

    #[test]
    fn sanitize_usage_preserves_image_output_details_and_gemini_usage_metadata() {
        let img = sanitize_usage(&json!({
            "input_tokens": 50,
            "output_tokens": 1050,
            "output_tokens_details": {
                "image_tokens": 1000,
                "text_tokens": 50,
                "secret_vendor": 99
            }
        }))
        .unwrap();
        assert_eq!(img["output_tokens_details"]["image_tokens"], 1000);
        assert_eq!(img["output_tokens_details"]["text_tokens"], 50);
        assert!(img["output_tokens_details"].get("secret_vendor").is_none());

        let gem = sanitize_usage(&json!({
            "promptTokenCount": 120,
            "candidatesTokenCount": 80,
            "thoughtsTokenCount": 40,
            "cachedContentTokenCount": 60,
            "toolUsePromptTokenCount": 15,
            "totalTokenCount": 255,
            "promptTokensDetails": [
                {"modality": "TEXT", "tokenCount": 100, "vendor": "secret"},
                {"modality": "IMAGE", "tokenCount": 20},
                {"modality": "SECRET_MODALITY", "tokenCount": 5}
            ],
            "candidatesTokensDetails": [{"modality": "IMAGE", "tokenCount": 80}],
            "cacheTokensDetails": [{"modality": "TEXT", "tokenCount": 60}],
            "debug": "private-channel"
        }))
        .unwrap();
        assert_eq!(gem["promptTokenCount"], 120);
        assert_eq!(gem["candidatesTokenCount"], 80);
        assert_eq!(gem["thoughtsTokenCount"], 40);
        assert_eq!(gem["cachedContentTokenCount"], 60);
        assert_eq!(gem["toolUsePromptTokenCount"], 15);
        assert_eq!(gem["totalTokenCount"], 255);
        assert_eq!(gem["promptTokensDetails"][0]["modality"], "TEXT");
        assert_eq!(gem["promptTokensDetails"][0]["tokenCount"], 100);
        assert!(gem["promptTokensDetails"][0].get("vendor").is_none());
        assert!(gem["promptTokensDetails"][2].get("modality").is_none());
        assert_eq!(gem["candidatesTokensDetails"][0]["modality"], "IMAGE");
        assert_eq!(gem["cacheTokensDetails"][0]["tokenCount"], 60);
        assert!(!gem.to_string().contains("private-channel"));
        assert!(!gem.to_string().contains("SECRET_MODALITY"));
    }
}
