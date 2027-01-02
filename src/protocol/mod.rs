//! 协议层：完整中间格式与六个方向的跨协议转换（§14）。
//!
//! 结构是**星形**而不是六条独立通路：每个协议只实现"解析成中间格式"与"从中
//! 间格式发射"两件事，六个方向由 `解析 + 发射` 组合而成。加第四个协议时新增
//! 的是一个模块，不是六条通路。
//!
//! ```text
//!   Chat ──┐            ┌── Chat
//!  Messages┼── canonical┼── Messages
//! Responses┘            └── Responses
//! ```
//!
//! 同协议路径不经过中间格式：透传只改鉴权头、Base URL 和模型名，未知字段
//! 因此天然保留（§14.1）。唯一的例外是 Anthropic 上游：同协议透传也会按真正
//! 的上游模型名调用 [`anthropic::align_thinking`] 对齐思考契约，它只动
//! `thinking` 与 `output_config.effort`，其余字段原样保留。

pub mod anthropic;
pub mod canonical;
pub mod degrade;
pub mod openai_chat;
pub mod openai_responses;
pub mod sse;
pub mod translate;

use serde_json::Value;

use crate::domain::Protocol;
use canonical::{Event, Request, Response};
use degrade::{Emitted, Fidelity, Unsupported};

/// 把下游请求体解析成中间格式。
pub fn parse_request(protocol: Protocol, body: &Value) -> Result<Request, Unsupported> {
    match protocol {
        Protocol::OpenAiChat => openai_chat::parse_request(body),
        Protocol::OpenAiResponses => openai_responses::parse_request(body),
        Protocol::AnthropicMessages => anthropic::parse_request(body),
        Protocol::Gemini => Err(Unsupported::new("Gemini 暂不支持跨协议请求转换")),
    }
}

/// 把中间格式发射成上游请求体。
pub fn emit_request(protocol: Protocol, request: &Request) -> Result<Emitted, Unsupported> {
    match protocol {
        Protocol::OpenAiChat => openai_chat::emit_request(request),
        Protocol::OpenAiResponses => openai_responses::emit_request(request),
        Protocol::AnthropicMessages => anthropic::emit_request(request),
        Protocol::Gemini => Err(Unsupported::new("Gemini 暂不支持跨协议请求转换")),
    }
}

/// 承载"缓存读 Token"的 details 父字段名（§11.6）。
///
/// OpenAI 的两种协议把同一个事实放在不同的键下：Chat 用
/// `prompt_tokens_details.cached_tokens`，Responses 用
/// `input_tokens_details.cached_tokens`。这里按**协议无关**的方式逐个尝试，
/// 因为流式结算与非流式解析都需要认全两种形状。
pub const CACHE_TOKEN_PARENTS: &[&str] = &["prompt_tokens_details", "input_tokens_details"];

/// 承载"思考 Token"的 details 父字段名（§11.6）。Chat 用
/// `completion_tokens_details`，Responses 用 `output_tokens_details`。
pub const REASONING_TOKEN_PARENTS: &[&str] =
    &["completion_tokens_details", "output_tokens_details"];

/// 流式结算、非流式解析和协议转换共享同一份缓存读取数。
/// 优先采用标准明细。DeepSeek 还会在 usage 内给出命中、未命中两个计数，
/// 两者之和必须等于该次 prompt_tokens。缺失或矛盾时不补零，不从差值反推。
pub fn cache_read_tokens(usage: &Value) -> Option<u64> {
    if let Some(read) = CACHE_TOKEN_PARENTS
        .iter()
        .find_map(|parent| usage.get(*parent)?.get("cached_tokens")?.as_u64())
    {
        let input = usage
            .get("prompt_tokens")
            .or_else(|| usage.get("input_tokens"))
            .and_then(Value::as_u64);
        return checked_cache_read(input, Some(read));
    }
    let hit = usage.get("prompt_cache_hit_tokens")?.as_u64()?;
    let miss = usage.get("prompt_cache_miss_tokens")?.as_u64()?;
    let total = usage.get("prompt_tokens")?.as_u64()?;
    (hit.checked_add(miss)? == total).then_some(hit)
}

/// 总输入与缓存读量可能分帧到达。每次合并后都要按当前总输入复核。
pub(crate) fn checked_cache_read(input: Option<u64>, read: Option<u64>) -> Option<u64> {
    read.filter(|&count| input.is_none_or(|total| count <= total))
}

/// 缺字段表示这帧没有更新缓存读量，显式给出的错误计数则必须撤销此前的读量。
pub(crate) fn reports_cache_read(usage: &Value) -> bool {
    usage.get("prompt_cache_hit_tokens").is_some()
        || usage.get("prompt_cache_miss_tokens").is_some()
        || CACHE_TOKEN_PARENTS.iter().any(|key| {
            usage
                .get(*key)
                .and_then(|detail| detail.get("cached_tokens"))
                .is_some()
        })
}

/// 从一份 `usage` 对象里读出思考 Token，两种 OpenAI 形状都认（§11.6）。
pub fn reasoning_tokens(usage: &Value) -> Option<u64> {
    usage
        .get("reasoning_tokens")
        .and_then(Value::as_u64)
        .or_else(|| {
            REASONING_TOKEN_PARENTS.iter().find_map(|parent| {
                usage
                    .get(*parent)
                    .and_then(|details| details.get("reasoning_tokens"))
                    .and_then(Value::as_u64)
            })
        })
}

/// 解析上游的非流式响应体。
pub fn parse_response(protocol: Protocol, body: &Value) -> Result<Response, Unsupported> {
    match protocol {
        Protocol::OpenAiChat => openai_chat::parse_response(body),
        Protocol::OpenAiResponses => openai_responses::parse_response(body),
        Protocol::AnthropicMessages => anthropic::parse_response(body),
        Protocol::Gemini => Err(Unsupported::new("Gemini 暂不支持跨协议响应转换")),
    }
}

/// 发射给下游的非流式响应体。
pub fn emit_response(protocol: Protocol, response: &Response) -> Result<Value, Unsupported> {
    match protocol {
        Protocol::OpenAiChat => openai_chat::emit_response(response),
        Protocol::OpenAiResponses => openai_responses::emit_response(response),
        Protocol::AnthropicMessages => anthropic::emit_response(response),
        Protocol::Gemini => Err(Unsupported::new("Gemini 暂不支持跨协议响应转换")),
    }
}

/// 一次跨协议转换的结果：目标协议的请求体与保真度。
#[derive(Debug, Clone)]
pub struct Converted {
    pub body: Value,
    pub fidelity: Fidelity,
}

/// 把下游请求体转换到上游协议（§14.3 的第 3–5 步）。
///
/// 同协议直接返回原体：透传路径不做任何重写，未知字段原样保留。
pub fn convert_request(
    from: Protocol,
    to: Protocol,
    body: &Value,
) -> Result<Converted, Unsupported> {
    if from == to {
        return Ok(Converted {
            body: body.clone(),
            fidelity: Fidelity::Lossless,
        });
    }
    let request = parse_request(from, body)?;
    let emitted = emit_request(to, &request)?;
    Ok(Converted {
        fidelity: if emitted.degraded.is_empty() {
            Fidelity::Lossless
        } else {
            Fidelity::Degraded(emitted.degraded.clone())
        },
        body: emitted.body,
    })
}

/// 试算一次转换的保真度，不产生请求体。
///
/// 首次选择时用它给"只能降级表达"的目标降权；故障切换时用它判断白名单外的
/// 能力是否已经越界（§14.8）。
pub fn probe_fidelity(from: Protocol, to: Protocol, body: &Value) -> Result<Fidelity, Unsupported> {
    convert_request(from, to, body).map(|converted| converted.fidelity)
}

/// 把上游响应体转换回下游协议。
pub fn convert_response(from: Protocol, to: Protocol, body: &Value) -> Result<Value, Unsupported> {
    if from == to {
        return Ok(body.clone());
    }
    let response = parse_response(from, body)?;
    emit_response(to, &response)
}

/// 上游 SSE 帧 → 中间事件。
///
/// Chat 需要跨帧状态（工具调用下标、内容项序号），所以解析器是有状态的；
/// 另外两个协议的帧自带足够信息，但为了调用方统一，一律走这个类型。
///
/// 这一层还负责一个**跨协议的不变量**：`Done` 之前必定先有 `Finish`。上游漏
/// 发 stop reason 是兼容站点的常见毛病，而下游客户端（尤其 Chat）拿不到
/// `finish_reason` 就会把响应当成截断，或者一直等下去（§14.5）。
#[derive(Debug)]
pub struct StreamParser {
    inner: Inner,
    /// Responses 的 queued、created、in_progress 可能连续到达，只能开启一条回答。
    started: bool,
    /// 首个文本或思考增量可直接标明内容类型。没有起始帧时也要建立内容项。
    started_items: std::collections::BTreeSet<usize>,
    /// 是否已经见过 `Finish`。
    finished: bool,
    /// 是否已经发出 `Done`。之后的任何事件都不再放行。
    done: bool,
    /// 解析阶段被丢弃的能力（§14.8、§16.6）。
    ///
    /// 上游协议里有些东西在中间格式里没有位置，只能丢。丢可以，但必须记下来：
    /// 静默丢失正是 §14.8 要避免的。目前是两家的不透明思考载荷。
    degraded: Vec<&'static str>,
}

#[derive(Debug)]
enum Inner {
    Chat(openai_chat::StreamParser),
    Responses,
    Anthropic,
    Gemini,
}

impl StreamParser {
    pub fn new(protocol: Protocol) -> Self {
        Self {
            inner: match protocol {
                Protocol::OpenAiChat => Inner::Chat(openai_chat::StreamParser::new()),
                Protocol::OpenAiResponses => Inner::Responses,
                Protocol::AnthropicMessages => Inner::Anthropic,
                Protocol::Gemini => Inner::Gemini,
            },
            started: false,
            started_items: std::collections::BTreeSet::new(),
            finished: false,
            done: false,
            degraded: Vec::new(),
        }
    }

    /// 取走并清空解析阶段记录的能力降级，交给请求记录与响应头（§14.8）。
    pub fn take_degraded(&mut self) -> Vec<&'static str> {
        std::mem::take(&mut self.degraded)
    }

    /// 连接结束不代表工具参数已收齐。只有 Chat 需要单独核对停止原因。
    pub(crate) fn has_unfinished_chat_tools(&self) -> bool {
        matches!(&self.inner, Inner::Chat(parser) if parser.has_unfinished_tools())
    }

    pub(crate) fn awaiting_chat_usage(&self) -> bool {
        matches!(&self.inner, Inner::Chat(parser) if !parser.final_usage)
    }

    /// 已收到 Chat 的停止原因时，允许结算器在转换尚未交付收尾帧前取回最新用量。
    pub(crate) fn chat_finish_usage(&self) -> Option<canonical::Usage> {
        match &self.inner {
            Inner::Chat(parser) if !self.done => parser.finish_usage(),
            _ => None,
        }
    }

    /// 记一次"这个东西跨协议表达不了，只能丢"。
    fn note_degraded(&mut self, capability: &'static str) {
        if !self.degraded.contains(&capability) {
            self.degraded.push(capability);
        }
    }

    /// 解析一帧。返回零到多个中间事件。
    pub fn push(&mut self, frame: &sse::Frame) -> Vec<Event> {
        if frame.is_comment() {
            return Vec::new();
        }
        if frame.is_done_marker() {
            return self.finish();
        }
        let Ok(data) = serde_json::from_str::<Value>(&frame.data) else {
            return Vec::new();
        };
        let events = match &mut self.inner {
            Inner::Chat(parser) => parser.push(&data),
            Inner::Responses => {
                // `encrypted_content` 只有 OpenAI 自己解得开，跨协议无处安放。
                if carries_encrypted_reasoning(&data) {
                    self.note_degraded("thinking");
                }
                openai_responses::parse_event(frame.event.as_deref(), &data)
            }
            Inner::Anthropic => {
                // 签名与 redacted_thinking 的密文只对 Anthropic 自己有意义
                // （§14.6：思考在白名单内，但这些是 Anthropic 独有的不透明
                // 载荷）。跨协议时无处安放——丢掉是允许的，但必须记成降级。
                if carries_anthropic_opaque_thinking(&data) {
                    self.note_degraded("thinking");
                }
                anthropic::parse_event(frame.event.as_deref(), &data)
            }
            Inner::Gemini => Vec::new(),
        };
        self.guard(events)
    }

    /// 流结束。Chat 需要补出 `Finish` 与 `Done`，另外两个协议自带收尾事件。
    pub fn finish(&mut self) -> Vec<Event> {
        let events = match &mut self.inner {
            Inner::Chat(parser) => parser.finish(),
            _ => Vec::new(),
        };
        self.guard(events)
    }

    /// 保证 `Done` 之前一定有 `Finish`，且 `Done` 只出现一次。
    ///
    /// 后者不是洁癖：上游的 `[DONE]` 帧与"连接正常关闭"都会走到收尾逻辑，少
    /// 了这道闸，下游就会收到两个 `message_stop`，客户端的状态机随即报错。
    fn guard(&mut self, events: Vec<Event>) -> Vec<Event> {
        if self.done {
            return Vec::new();
        }
        let mut guarded = Vec::with_capacity(events.len() + 1);
        for event in events {
            match &event {
                Event::Start { .. } if self.started => continue,
                Event::Start { .. } => self.started = true,
                Event::ItemStart { index, .. } if !self.started_items.insert(*index) => continue,
                Event::TextDelta { index, .. } | Event::ThinkingDelta { index, .. }
                    if self.started_items.insert(*index) =>
                {
                    let kind = if matches!(event, Event::ThinkingDelta { .. }) {
                        canonical::ItemKind::Thinking
                    } else {
                        canonical::ItemKind::Text
                    };
                    guarded.push(Event::ItemStart {
                        index: *index,
                        kind,
                    });
                }
                _ => {}
            }
            match event {
                Event::Finish { .. } => {
                    self.finished = true;
                    guarded.push(event);
                }
                Event::Done => {
                    if !self.finished {
                        self.finished = true;
                        // 上游没说为什么停，就按最普通的"这一轮说完了"处理，
                        // 绝不猜一个更具体的原因。
                        guarded.push(Event::Finish {
                            stop: canonical::StopReason::EndTurn,
                            stop_sequence: None,
                        });
                    }
                    self.done = true;
                    guarded.push(Event::Done);
                    break;
                }
                _ => guarded.push(event),
            }
        }
        guarded
    }
}

/// 这一帧是否带着 Anthropic 的不透明思考载荷：`signature_delta`，或者
/// `redacted_thinking` 块的开头（§14.6）。
///
/// 判断放在管道层而不是协议解析器里：解析器是纯函数（帧进事件出），没有地方
/// 记录"我丢了什么"；而"丢了什么"必须在同一条链路上被累计。
fn carries_anthropic_opaque_thinking(data: &Value) -> bool {
    let nested_type = |key: &str| {
        data.get(key)
            .and_then(|inner| inner.get("type"))
            .and_then(Value::as_str)
    };
    match data.get("type").and_then(Value::as_str) {
        Some("content_block_delta") => nested_type("delta") == Some("signature_delta"),
        Some("content_block_start") => nested_type("content_block") == Some("redacted_thinking"),
        _ => false,
    }
}

/// 这一帧是否是带 `encrypted_content` 的 Responses reasoning 项。
fn carries_encrypted_reasoning(data: &Value) -> bool {
    data.get("item").is_some_and(|item| {
        item.get("type").and_then(Value::as_str) == Some("reasoning")
            && item
                .get("encrypted_content")
                .and_then(Value::as_str)
                .is_some_and(|content| !content.is_empty())
    })
}

/// 中间事件 → 下游 SSE 帧。
#[derive(Debug)]
pub enum StreamEmitter {
    Chat(openai_chat::StreamEmitter),
    Responses(openai_responses::StreamEmitter),
    Anthropic(anthropic::StreamEmitter),
    Gemini,
}

impl StreamEmitter {
    pub fn new(protocol: Protocol, include_usage: bool, responses_id: Option<String>) -> Self {
        match protocol {
            Protocol::OpenAiChat => Self::Chat(openai_chat::StreamEmitter::new(include_usage)),
            Protocol::OpenAiResponses => {
                Self::Responses(openai_responses::StreamEmitter::new(responses_id))
            }
            Protocol::AnthropicMessages => Self::Anthropic(anthropic::StreamEmitter::new()),
            Protocol::Gemini => Self::Gemini,
        }
    }

    /// 发射一个中间事件，返回可直接写入响应体的字节。
    pub fn push(&mut self, event: &Event) -> Vec<axum::body::Bytes> {
        match self {
            Self::Chat(emitter) => emitter
                .push(event)
                .into_iter()
                .map(|chunk| sse::format_frame(None, &chunk.to_string()))
                .collect(),
            Self::Responses(emitter) => emitter
                .push(event)
                .into_iter()
                .map(|(name, data)| sse::format_frame(Some(&name), &data.to_string()))
                .collect(),
            Self::Anthropic(emitter) => emitter
                .push(event)
                .into_iter()
                .map(|(name, data)| sse::format_frame(Some(&name), &data.to_string()))
                .collect(),
            Self::Gemini => Vec::new(),
        }
    }

    /// 交付因并行顺序而暂存的内容，不发出正常终止事件。
    pub(crate) fn flush_interrupted(&mut self) -> Vec<axum::body::Bytes> {
        let Self::Anthropic(emitter) = self else {
            return Vec::new();
        };
        emitter
            .flush_interrupted()
            .into_iter()
            .map(|(name, data)| sse::format_frame(Some(&name), &data.to_string()))
            .collect()
    }

    /// 流正常结束时的收尾字节。只有 Chat 需要 `[DONE]`。
    pub fn done(&self) -> Vec<axum::body::Bytes> {
        match self {
            Self::Chat(_) => vec![axum::body::Bytes::from_static(b"data: [DONE]\n\n")],
            _ => Vec::new(),
        }
    }

    /// 流中途出错时按下游协议发送的终止错误事件（§13.4、§18.2）。
    ///
    /// 带上稳定错误码与请求 ID：流已经开始，HTTP 状态码发不出去了，这两样只能
    /// 落在事件体里。
    pub fn error(
        &self,
        code: crate::gateway::error::ErrorCode,
        message: &str,
        request_id: Option<&str>,
    ) -> axum::body::Bytes {
        stream_error(self.protocol(), code, message, request_id)
    }

    pub(crate) fn error_public(
        &self,
        code: crate::gateway::error::ErrorCode,
        message: &crate::security::redact::PublicMessage,
        request_id: Option<&str>,
    ) -> axum::body::Bytes {
        stream_error_public(self.protocol(), code, message, request_id)
    }

    fn protocol(&self) -> Protocol {
        match self {
            Self::Chat(_) => Protocol::OpenAiChat,
            Self::Responses(_) => Protocol::OpenAiResponses,
            Self::Anthropic(_) => Protocol::AnthropicMessages,
            Self::Gemini => Protocol::Gemini,
        }
    }
}

/// 把 canonical `Usage` 编码成 Gemini `usageMetadata` JSON。
///
/// Gemini 规范中 `candidatesTokenCount` 不含 `thoughtsTokenCount`，而 canonical
/// `Usage::output` 含思考 token（与 OpenAI 同口径），这里做差值还原避免重复计费。
/// 保留未知字段：仅当输出用量已知时写入 `candidatesTokenCount` 与 `totalTokenCount`，
/// 不把未知输出伪造成 0。
fn gemini_usage_metadata(usage: &canonical::Usage) -> Value {
    let mut meta = serde_json::Map::new();
    if let Some(prompt) = usage.input {
        meta.insert("promptTokenCount".into(), serde_json::json!(prompt));
    }
    let thoughts = usage.reasoning.unwrap_or(0);
    if thoughts > 0 {
        meta.insert("thoughtsTokenCount".into(), serde_json::json!(thoughts));
    }
    if let Some(total_out) = usage.output {
        let candidates = total_out.saturating_sub(thoughts);
        meta.insert("candidatesTokenCount".into(), serde_json::json!(candidates));
        if let Some(prompt) = usage.input {
            let total = prompt.saturating_add(candidates).saturating_add(thoughts);
            meta.insert("totalTokenCount".into(), serde_json::json!(total));
        }
    }
    Value::Object(meta)
}

/// 只补尚未交付的封尾标记。停止原因和用量不得重复。
pub(crate) fn stream_trailer(protocol: Protocol, stopped: bool) -> Vec<axum::body::Bytes> {
    match protocol {
        Protocol::AnthropicMessages => vec![anthropic::message_stop_frame()],
        Protocol::OpenAiChat => {
            // Chat 下游的计费约定要求错误后仍收到 finish_reason 和 [DONE]。
            let mut emitter = StreamEmitter::new(protocol, false, None);
            if stopped {
                return emitter.done();
            }
            let mut frames = emitter.push(&Event::Finish {
                stop: canonical::StopReason::EndTurn,
                stop_sequence: None,
            });
            frames.extend(emitter.done());
            frames
        }
        Protocol::OpenAiResponses | Protocol::Gemini => Vec::new(),
    }
}

/// 错误帧之前补的一帧「只有 usage、没有终止信号」的用量帧。
///
/// sub2api / newapi 把错误事件当终止信号，读到它就停止解析后续帧，但对任何带
/// usage 的帧都会先累计用量。所以这帧不能带 finish_reason / message_stop /
/// response.completed 之类的终止信号——否则下游提前收尾、看不到后面的错误，错误
/// 就丢了。只带用量本身，让下游先记到量再看到错误。用量为空时返回 None。
pub fn usage_only_frame(
    protocol: Protocol,
    usage: canonical::Usage,
    responses_id: Option<String>,
) -> Option<axum::body::Bytes> {
    if usage.is_empty() {
        return None;
    }
    let usage = canonical::Usage {
        cache_read: None,
        cache_write: None,
        ..usage
    };
    match protocol {
        // Chat 的用量收尾块：choices 为空数组即「只有用量」。
        Protocol::OpenAiChat => {
            let value = serde_json::json!({
                "id": "",
                "object": "chat.completion.chunk",
                "created": 0,
                "model": "",
                "choices": [],
                "usage": openai_chat::emit_usage(&usage),
            });
            Some(sse::format_frame(None, &value.to_string()))
        }
        // Anthropic 的 message_start 自带 usage、且没有 stop_reason：下游当开头。
        Protocol::AnthropicMessages => {
            let value = serde_json::json!({
                "type": "message_start",
                "message": {
                    "id": "",
                    "type": "message",
                    "role": "assistant",
                    "model": "",
                    "content": [],
                    "stop_reason": Value::Null,
                    "usage": anthropic::emit_usage(&usage),
                },
            });
            Some(sse::format_frame(Some("message_start"), &value.to_string()))
        }
        // Responses 没有独立 usage 事件：response.in_progress 带 usage 最贴近，
        // 它不是终止事件，下游只累计用量。
        Protocol::OpenAiResponses => {
            let value = serde_json::json!({
                "type": "response.in_progress",
                "response": {
                    "id": responses_id.unwrap_or_default(),
                    "object": "response",
                    "status": "in_progress",
                    "output": [],
                    "usage": openai_responses::emit_usage(&usage),
                },
            });
            Some(sse::format_frame(
                Some("response.in_progress"),
                &value.to_string(),
            ))
        }
        Protocol::Gemini => {
            let value = serde_json::json!({
                "candidates": [],
                "usageMetadata": gemini_usage_metadata(&usage),
            });
            Some(sse::format_frame(None, &value.to_string()))
        }
    }
}

/// 内部跨协议失败结算专用的用量明细帧（保留 `cache_read`、`cache_write` 与 `reasoning`）。
///
/// 与 [`usage_only_frame`] 不同，本函数供已计量上游在失败收尾前向网关自身的
/// `StreamAccounting` 传递完整分项用量，绝不携带终止信号。
pub(crate) fn usage_detail_frames(
    protocol: Protocol,
    usage: &canonical::Usage,
    responses_id: Option<&str>,
    anthropic_started: bool,
    revoke_cache_read: bool,
) -> Vec<axum::body::Bytes> {
    if usage.is_empty() && !revoke_cache_read {
        return Vec::new();
    }
    match protocol {
        Protocol::OpenAiChat => {
            let mut usage_obj = openai_chat::emit_usage(usage);
            if revoke_cache_read
                && usage.cache_read.is_none()
                && let Some(obj) = usage_obj.as_object_mut()
            {
                obj.insert(
                    "prompt_tokens_details".into(),
                    serde_json::json!({ "cached_tokens": Value::Null }),
                );
            }
            let value = serde_json::json!({
                "id": "",
                "object": "chat.completion.chunk",
                "created": 0,
                "model": "",
                "choices": [],
                "usage": usage_obj,
            });
            vec![sse::format_frame(None, &value.to_string())]
        }
        Protocol::AnthropicMessages => {
            if anthropic_started {
                let mut usage_obj = anthropic::emit_usage(usage);
                if revoke_cache_read
                    && usage.cache_read.is_none()
                    && let Some(obj) = usage_obj.as_object_mut()
                {
                    obj.insert("cache_read_input_tokens".into(), Value::Null);
                }
                let data = serde_json::json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": Value::Null, "stop_sequence": Value::Null },
                    "usage": usage_obj,
                });
                return vec![sse::format_frame(Some("message_delta"), &data.to_string())];
            }
            let mut frames = Vec::new();
            let start = serde_json::json!({
                "type": "message_start",
                "message": {
                    "id": "",
                    "type": "message",
                    "role": "assistant",
                    "model": "",
                    "content": [],
                    "stop_reason": Value::Null,
                    "usage": anthropic::emit_usage(usage),
                },
            });
            frames.push(sse::format_frame(Some("message_start"), &start.to_string()));
            if let Some(output) = usage.output {
                let delta = serde_json::json!({
                    "type": "message_delta",
                    "delta": {},
                    "usage": { "output_tokens": output },
                });
                frames.push(sse::format_frame(Some("message_delta"), &delta.to_string()));
            }
            frames
        }
        Protocol::OpenAiResponses => {
            let mut usage_obj = openai_responses::emit_usage(usage);
            if revoke_cache_read
                && usage.cache_read.is_none()
                && let Some(obj) = usage_obj.as_object_mut()
            {
                obj.insert(
                    "input_tokens_details".into(),
                    serde_json::json!({ "cached_tokens": Value::Null }),
                );
            }
            let value = serde_json::json!({
                "type": "response.in_progress",
                "response": {
                    "id": responses_id.unwrap_or_default(),
                    "object": "response",
                    "status": "in_progress",
                    "output": [],
                    "usage": usage_obj,
                },
            });
            vec![sse::format_frame(
                Some("response.in_progress"),
                &value.to_string(),
            )]
        }
        Protocol::Gemini => {
            let mut meta = gemini_usage_metadata(usage);
            if let Some(obj) = meta.as_object_mut() {
                if let Some(read) = usage.cache_read {
                    obj.insert("cachedContentTokenCount".into(), serde_json::json!(read));
                } else if revoke_cache_read {
                    obj.insert("cachedContentTokenCount".into(), Value::Null);
                }
            }
            let value = serde_json::json!({
                "candidates": [],
                "usageMetadata": meta,
            });
            vec![sse::format_frame(None, &value.to_string())]
        }
    }
}

/// 一帧是否是上游的错误事件；是则给出截断后的安全消息。
///
/// 三个协议的错误帧形状不同，但都能由这三个信号之一识别：`event: error`、
/// `data.type == "error"`、或 `data.error` 存在。
pub fn frame_error(frame: &sse::Frame) -> Option<String> {
    let payload: Option<Value> = serde_json::from_str(&frame.data).ok();
    let is_error_event = frame.event.as_deref() == Some("error")
        || payload
            .as_ref()
            .and_then(|value| value.get("type"))
            .and_then(Value::as_str)
            == Some("error");
    let error = payload
        .as_ref()
        .and_then(|value| {
            value.get("error").or_else(|| {
                value
                    .as_array()
                    .and_then(|items| items.first())
                    .and_then(|item| item.get("error"))
            })
        })
        .filter(|error| !error.is_null());
    if !is_error_event && error.is_none() {
        return None;
    }
    let message = error
        .and_then(|error| error.get("message"))
        .or_else(|| payload.as_ref()?.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("上游返回了错误事件");
    Some(message.chars().take(200).collect())
}

/// 协议适配层版本（§6.7）。
///
/// 能力证据的失效条件之一是"适配器版本变化"（§16.7）——转换规则改了之后，
/// 之前学到的"这个模型不支持某能力"未必还成立。所以这个号要显式存在，并在
/// 后台可见，改了它就该让证据失效。
pub const ADAPTER_VERSION: &str = "2026-11-08.1";

/// 按协议构造一个可直接写进流的错误帧（§18.2）。
///
/// 流已经开始之后 HTTP 状态码早就发出去了，稳定错误码与请求 ID 只能写进事件体；
/// 不带的话客户端拿到的就只是一句人话，没法据此重试或报工单（§18.2 第 3 条）。
pub fn stream_error(
    protocol: Protocol,
    code: crate::gateway::error::ErrorCode,
    message: &str,
    request_id: Option<&str>,
) -> axum::body::Bytes {
    let message = code.public_message(message);
    encode_stream_error(protocol, code, message, request_id)
}

pub(crate) fn stream_error_public(
    protocol: Protocol,
    code: crate::gateway::error::ErrorCode,
    message: &crate::security::redact::PublicMessage,
    request_id: Option<&str>,
) -> axum::body::Bytes {
    encode_stream_error(protocol, code, message.as_str(), request_id)
}

fn encode_stream_error(
    protocol: Protocol,
    code: crate::gateway::error::ErrorCode,
    message: &str,
    request_id: Option<&str>,
) -> axum::body::Bytes {
    match protocol {
        Protocol::OpenAiChat => sse::format_frame(
            None,
            &openai_chat::error_event(code, message, request_id).to_string(),
        ),
        Protocol::OpenAiResponses => {
            let (name, data) = openai_responses::error_event(code, message, request_id);
            sse::format_frame(Some(&name), &data.to_string())
        }
        Protocol::AnthropicMessages => {
            let (name, data) = anthropic::error_event(code, message, request_id);
            sse::format_frame(Some(&name), &data.to_string())
        }
        Protocol::Gemini => {
            let value = serde_json::json!({
                "error": {
                    "code": code.status().as_u16(),
                    "message": message,
                    "status": code.gemini_status(),
                    "akhub_error_code": code.as_str(),
                    "request_id": request_id,
                }
            });
            sse::format_frame(None, &value.to_string())
        }
    }
}

/// 某个采样参数在目标协议里的字段名；`None` 表示表达不了，按白名单降级。
fn sampling_key(field: &str, target: Protocol) -> Option<&'static str> {
    match (field, target) {
        // 三个协议共有的参数在各自模块里直接处理，这里只管协议独有的。
        ("top_k", Protocol::AnthropicMessages) => Some("top_k"),
        ("top_k", Protocol::Gemini) => Some("topK"),
        ("frequency_penalty", Protocol::OpenAiChat) => Some("frequency_penalty"),
        ("presence_penalty", Protocol::OpenAiChat) => Some("presence_penalty"),
        ("seed", Protocol::OpenAiChat) => Some("seed"),
        ("logit_bias", Protocol::OpenAiChat) => Some("logit_bias"),
        ("logprobs", Protocol::OpenAiChat) => Some("logprobs"),
        ("top_logprobs", Protocol::OpenAiChat | Protocol::OpenAiResponses) => Some("top_logprobs"),
        ("truncation", Protocol::OpenAiResponses) => Some("truncation"),
        ("max_tool_calls", Protocol::OpenAiResponses) => Some("max_tool_calls"),
        // Responses 的 `verbosity` 在 `text` 对象里，由它的发射器单独处理。
        ("verbosity", Protocol::OpenAiChat) => Some("verbosity"),
        _ => None,
    }
}

fn known(fields: &[&str], name: &str) -> bool {
    fields.contains(&name)
}

/// `stop` / `stop_sequences` 既可能是字符串，也可能是字符串数组。
fn string_list(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::String(text)) => vec![text.clone()],
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn verified_prompt_cache_counter_survives_response_conversion_without_double_counting() {
        let usage = json!({"prompt_tokens":4096,"prompt_cache_hit_tokens":3072,"prompt_cache_miss_tokens":1024,"completion_tokens":96});
        let body = json!({"id":"chatcmpl-demo","model":"demo","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":usage});
        let parsed = parse_response(Protocol::OpenAiChat, &body).unwrap();
        assert_eq!(parsed.usage.input, Some(4096));
        assert_eq!(parsed.usage.cache_read, Some(3072));
        let converted = emit_response(Protocol::OpenAiResponses, &parsed).unwrap();
        assert_eq!(converted["usage"]["input_tokens"], 4096);
        assert_eq!(
            converted["usage"]["input_tokens_details"]["cached_tokens"],
            3072
        );
        let mut both = usage;
        both["prompt_tokens_details"] = json!({"cached_tokens":3072});
        assert_eq!(cache_read_tokens(&both), Some(3072));
        // 已有标准明细时，显式零命中也有意义。不能再叠加另一份数值。
        both["prompt_tokens_details"]["cached_tokens"] = json!(0);
        assert_eq!(cache_read_tokens(&both), Some(0));
    }

    #[test]
    fn verified_prompt_cache_counter_requires_consistent_unsigned_totals() {
        let valid =
            json!({"prompt_tokens":8,"prompt_cache_hit_tokens":0,"prompt_cache_miss_tokens":8});
        assert_eq!(cache_read_tokens(&valid), Some(0));
        for bad in [
            json!({"prompt_cache_hit_tokens":6,"prompt_cache_miss_tokens":2}),
            json!({"prompt_tokens":8,"prompt_cache_hit_tokens":6}),
            json!({"prompt_tokens":8,"prompt_cache_miss_tokens":2}),
            json!({"prompt_tokens":8,"prompt_cache_hit_tokens":6,"prompt_cache_miss_tokens":3}),
            json!({"prompt_tokens":8,"prompt_cache_hit_tokens":9,"prompt_cache_miss_tokens":-1}),
            json!({"prompt_tokens":8,"prompt_cache_hit_tokens":"6","prompt_cache_miss_tokens":2}),
            json!({"prompt_tokens":0,"prompt_cache_hit_tokens":u64::MAX,"prompt_cache_miss_tokens":1}),
        ] {
            assert_eq!(cache_read_tokens(&bad), None);
        }
    }

    const ALL: [Protocol; 3] = [
        Protocol::OpenAiChat,
        Protocol::OpenAiResponses,
        Protocol::AnthropicMessages,
    ];

    /// 一个包含文本、图片、工具定义、工具调用与工具结果的请求，按协议给出。
    fn rich_request(protocol: Protocol) -> Value {
        match protocol {
            Protocol::OpenAiChat => json!({
                "model": "m",
                "messages": [
                    {"role": "system", "content": "你是助手"},
                    {"role": "user", "content": [
                        {"type": "text", "text": "看图"},
                        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}
                    ]},
                    {"role": "assistant", "tool_calls": [{
                        "id": "call_1", "type": "function",
                        "function": {"name": "weather", "arguments": "{\"city\":\"北京\"}"}
                    }]},
                    {"role": "tool", "tool_call_id": "call_1", "content": "晴"}
                ],
                "tools": [{"type": "function", "function": {
                    "name": "weather", "description": "查天气",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}
                }}],
                "max_tokens": 1024
            }),
            Protocol::OpenAiResponses => json!({
                "model": "m",
                "instructions": "你是助手",
                "input": [
                    {"type": "message", "role": "user", "content": [
                        {"type": "input_text", "text": "看图"},
                        {"type": "input_image", "image_url": "data:image/png;base64,AAAA"}
                    ]},
                    {"type": "function_call", "call_id": "call_1", "name": "weather",
                     "arguments": "{\"city\":\"北京\"}"},
                    {"type": "function_call_output", "call_id": "call_1", "output": "晴"}
                ],
                "tools": [{"type": "function", "name": "weather", "description": "查天气",
                           "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}],
                "max_output_tokens": 1024
            }),
            Protocol::AnthropicMessages => json!({
                "model": "m",
                "max_tokens": 1024,
                "system": "你是助手",
                "messages": [
                    {"role": "user", "content": [
                        {"type": "text", "text": "看图"},
                        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA"}}
                    ]},
                    {"role": "assistant", "content": [
                        {"type": "tool_use", "id": "call_1", "name": "weather", "input": {"city": "北京"}}
                    ]},
                    {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": "call_1", "content": "晴"}
                    ]}
                ],
                "tools": [{"name": "weather", "description": "查天气",
                           "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}}}]
            }),
            Protocol::Gemini => unreachable!("Gemini 不在 6 方向跨协议测试集 ALL 内"),
        }
    }

    #[test]
    fn all_six_directions_preserve_tools_images_and_call_ids() {
        for from in ALL {
            for to in ALL {
                if from == to {
                    continue;
                }
                let converted = convert_request(from, to, &rich_request(from))
                    .unwrap_or_else(|e| panic!("{from:?} → {to:?} 转换失败：{e}"));
                let text = converted.body.to_string();

                assert_eq!(
                    converted.fidelity,
                    Fidelity::Lossless,
                    "{from:?} → {to:?} 不该有任何降级"
                );
                // 白名单外的三件事：工具、图片、角色语义，一件都不能少。
                assert!(text.contains("weather"), "{from:?} → {to:?} 丢了工具定义");
                assert!(text.contains("call_1"), "{from:?} → {to:?} 丢了工具调用 ID");
                assert!(text.contains("北京"), "{from:?} → {to:?} 丢了工具参数");
                assert!(text.contains("AAAA"), "{from:?} → {to:?} 丢了图片");
                assert!(text.contains("你是助手"), "{from:?} → {to:?} 丢了系统提示");
                assert!(text.contains("晴"), "{from:?} → {to:?} 丢了工具结果");

                // 转换结果必须能被目标协议自己解析回来（往返一致）。
                let reparsed = parse_request(to, &converted.body)
                    .unwrap_or_else(|e| panic!("{from:?} → {to:?} 的结果无法回读：{e}"));
                assert_eq!(reparsed.tools.len(), 1);
                assert_eq!(reparsed.tools[0].name, "weather");
            }
        }
    }

    #[test]
    fn same_protocol_requests_are_passed_through_untouched() {
        for protocol in ALL {
            let body = json!({"model": "m", "厂商私有字段": {"保留": true}, "messages": []});
            let converted = convert_request(protocol, protocol, &body).unwrap();
            assert_eq!(converted.body, body, "同协议不做任何重写");
            assert_eq!(converted.fidelity, Fidelity::Lossless);
        }
    }

    #[test]
    fn unknown_fields_block_cross_protocol_but_not_passthrough() {
        let body = json!({
            "model": "m", "messages": [], "max_tokens": 8,
            "厂商私有字段": {"x": 1}
        });
        // 同协议：原样透传。
        assert!(
            convert_request(
                Protocol::AnthropicMessages,
                Protocol::AnthropicMessages,
                &body
            )
            .is_ok()
        );
        // 跨协议：明确拒绝，绝不静默删除（§14.1、§14.6）。
        let error =
            convert_request(Protocol::AnthropicMessages, Protocol::OpenAiChat, &body).unwrap_err();
        assert!(error.to_string().contains("厂商私有字段"));
    }

    #[test]
    fn thinking_is_the_only_capability_that_degrades() {
        // Anthropic 的带签名思考历史转到 Chat：签名无处安放，按白名单降级。
        let body = json!({
            "model": "m", "max_tokens": 1024,
            "messages": [
                {"role": "user", "content": "问题"},
                {"role": "assistant", "content": [
                    {"type": "thinking", "thinking": "推理", "signature": "sig"},
                    {"type": "text", "text": "答案"}
                ]}
            ],
            "thinking": {"type": "enabled", "budget_tokens": 10000}
        });
        let converted =
            convert_request(Protocol::AnthropicMessages, Protocol::OpenAiChat, &body).unwrap();
        assert_eq!(
            converted.fidelity,
            Fidelity::Degraded(vec!["thinking".into()])
        );
        // 降级只丢思考，答案与"要思考"的意图都还在。
        assert!(converted.body.to_string().contains("答案"));
        assert_eq!(converted.body["reasoning_effort"], "high");
    }

    #[test]
    fn structured_output_refuses_rather_than_degrading() {
        // Schema 丢了客户端会解析崩溃，属于白名单外（§14.8）。
        let body = json!({
            "model": "m", "messages": [],
            "response_format": {"type": "json_schema",
                "json_schema": {"name": "o", "schema": {"type": "object"}}}
        });
        assert!(convert_request(Protocol::OpenAiChat, Protocol::AnthropicMessages, &body).is_err());
        // 但 Chat → Responses 有等价表达，必须无损。
        let converted =
            convert_request(Protocol::OpenAiChat, Protocol::OpenAiResponses, &body).unwrap();
        assert_eq!(converted.fidelity, Fidelity::Lossless);
    }

    #[test]
    fn responses_round_trip_across_all_six_directions() {
        let bodies = [
            (
                Protocol::OpenAiChat,
                json!({
                    "id": "1", "model": "m",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "你好"},
                                 "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 2}
                }),
            ),
            (
                Protocol::OpenAiResponses,
                json!({
                    "id": "1", "model": "m", "status": "completed",
                    "output": [{"type": "message", "role": "assistant",
                                "content": [{"type": "output_text", "text": "你好"}]}],
                    "usage": {"input_tokens": 10, "output_tokens": 2}
                }),
            ),
            (
                Protocol::AnthropicMessages,
                json!({
                    "id": "1", "model": "m", "type": "message", "role": "assistant",
                    "content": [{"type": "text", "text": "你好"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 10, "output_tokens": 2}
                }),
            ),
        ];

        for (from, body) in &bodies {
            for to in ALL {
                let converted = convert_response(*from, to, body)
                    .unwrap_or_else(|e| panic!("{from:?} → {to:?} 响应转换失败：{e}"));
                assert!(
                    converted.to_string().contains("你好"),
                    "{from:?} → {to:?} 丢了响应文本"
                );
                let reparsed = parse_response(to, &converted).unwrap();
                assert_eq!(
                    reparsed.usage.output,
                    Some(2),
                    "{from:?} → {to:?} 丢了 usage"
                );
                assert_eq!(reparsed.usage.input, Some(10));
            }
        }
    }

    /// 把一段 SSE 喂进"解析 + 发射"管道，返回下游看到的完整字节。
    fn pipe(from: Protocol, to: Protocol, raw: &str) -> String {
        let mut parser = StreamParser::new(from);
        let mut emitter = StreamEmitter::new(to, true, None);
        let mut reader = sse::FrameReader::new();
        let mut out = Vec::new();
        for frame in reader.push(raw.as_bytes()) {
            for event in parser.push(&frame) {
                out.extend(emitter.push(&event));
            }
        }
        if let Some(frame) = reader.finish() {
            for event in parser.push(&frame) {
                out.extend(emitter.push(&event));
            }
        }
        for event in parser.finish() {
            out.extend(emitter.push(&event));
        }
        out.extend(emitter.done());
        out.iter()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
            .collect()
    }

    #[test]
    fn inconsistent_cache_is_also_cleared_in_translated_replies() {
        let raw = concat!(
            "data: {\"id\":\"id\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"a\"}}],\"usage\":{\"prompt_tokens\":8,\"prompt_cache_hit_tokens\":8,\"prompt_cache_miss_tokens\":0}}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":2,\"prompt_cache_hit_tokens\":8,\"prompt_cache_miss_tokens\":1}}\n\n",
            "data: [DONE]\n\n"
        );
        for target in [Protocol::AnthropicMessages, Protocol::OpenAiResponses] {
            let text = pipe(Protocol::OpenAiChat, target, raw);
            assert!(!text.contains("cached_tokens") && !text.contains("cache_read_input_tokens"));
            assert!(text.contains(r#""input_tokens":8"#));
            assert!(text.contains(r#""output_tokens":2"#));
        }
    }

    #[test]
    fn responses_lifecycle_updates_start_one_message_only() {
        for kinds in [
            &["response.created", "response.in_progress"][..],
            &[
                "response.queued",
                "response.created",
                "response.in_progress",
            ],
            &["response.in_progress", "response.in_progress"],
        ] {
            let mut parser = StreamParser::new(Protocol::OpenAiResponses);
            let mut messages = anthropic::StreamEmitter::new();
            let mut starts = 0;
            for kind in kinds {
                let data = json!({"type":kind,"response":{"id":"resp_a","model":"demo"}});
                let frame = sse::parse_frame(&format!("event: {kind}\ndata: {data}\n\n"));
                for e in parser.push(&frame) {
                    starts += messages
                        .push(&e)
                        .iter()
                        .filter(|(name, _)| name == "message_start")
                        .count();
                }
            }
            assert_eq!(starts, 1, "{kinds:?}");
        }
    }

    #[test]
    fn minimal_text_and_summary_deltas_open_their_item_exactly_once() {
        for (protocol, frame, kind) in [
            (
                Protocol::AnthropicMessages,
                json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}),
                canonical::ItemKind::Text,
            ),
            (
                Protocol::OpenAiResponses,
                json!({"type":"response.output_text.delta","delta":"hello"}),
                canonical::ItemKind::Text,
            ),
            (
                Protocol::OpenAiResponses,
                json!({"type":"response.reasoning_summary_text.delta","delta":"hello"}),
                canonical::ItemKind::Thinking,
            ),
        ] {
            let mut parser = StreamParser::new(protocol);
            let data = sse::parse_frame(&format!("data: {frame}\n\n"));
            let first = parser.push(&data);
            assert_eq!(first.len(), 2);
            assert_eq!(first[0], Event::ItemStart { index: 0, kind });
            assert_eq!(parser.push(&data), [first[1].clone()]);
        }
    }

    fn interleaved_chat_events() -> Vec<canonical::Event> {
        let mut chat = openai_chat::StreamParser::new();
        let mut events = Vec::new();
        for delta in [
            json!({"role":"assistant","reasoning_content":"note"}),
            json!({"content":"answer"}),
            json!({"tool_calls":[
                {"index":0,"id":"call_a","function":{"name":"a","arguments":"{\"a\":"}},
                {"index":1,"id":"call_b","function":{"name":"b","arguments":"{\"b\":"}}
            ]}),
            json!({"tool_calls":[
                {"index":1,"function":{"arguments":"2"}},
                {"index":0,"function":{"arguments":"1"}}
            ]}),
            json!({"tool_calls":[
                {"index":0,"function":{"arguments":"}"}},
                {"index":1,"function":{"arguments":"}"}}
            ]}),
        ] {
            events.extend(
                chat.push(&json!({"id":"first","model":"demo","choices":[{"delta":delta}]})),
            );
        }
        events.extend(chat.push(&json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]})));
        events.extend(chat.push(&json!({"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":6,"prompt_tokens_details":{"cached_tokens":4}}})));
        events.extend(chat.finish());
        events
    }

    #[test]
    fn parallel_arguments_arrive_before_the_matching_item_ends() {
        let mut open = std::collections::BTreeSet::new();
        let mut seen = Vec::new();
        for ev in interleaved_chat_events() {
            match ev {
                canonical::Event::ItemStart { index, .. } => assert!(open.insert(index)),
                canonical::Event::ToolArgsDelta { index, .. } => {
                    assert!(open.contains(&index), "关闭后的参数不应继续投递");
                    seen.push(index);
                }
                canonical::Event::ItemEnd { index } => assert!(open.remove(&index)),
                _ => {}
            }
        }
        assert!(open.is_empty());
        assert_eq!(seen, [2, 3, 3, 2, 2, 3]);
    }

    #[test]
    fn responses_stream_ids_link_every_delta_to_the_final_item() {
        let mut emitter = openai_responses::StreamEmitter::new(Some("resp_gateway".into()));
        let frames: Vec<_> = interleaved_chat_events()
            .iter()
            .flat_map(|event| emitter.push(event))
            .collect();
        let result = &frames.last().unwrap().1["response"];
        assert_eq!(result["usage"]["input_tokens_details"]["cached_tokens"], 4);
        let mut open = std::collections::BTreeSet::new();
        for (sequence, (name, data)) in frames.iter().enumerate() {
            assert_eq!(data["sequence_number"], sequence);
            let Some(index) = data["output_index"].as_u64() else {
                continue;
            };
            let id = &result["output"][index as usize]["id"];
            assert!(id.as_str().is_some_and(|s| !s.is_empty()));
            match name.as_str() {
                "response.output_item.added" => {
                    assert!(open.insert(index));
                    assert_eq!(&data["item"]["id"], id);
                }
                "response.output_item.done" => {
                    assert!(open.remove(&index));
                    assert_eq!(data["item"], result["output"][index as usize]);
                }
                _ => {
                    assert!(open.contains(&index));
                    assert_eq!(&data["item_id"], id, "{name}");
                }
            }
        }
        assert!(open.is_empty());
        let output = &result["output"];
        assert_eq!(output[0]["summary"][0]["text"], "note");
        assert_eq!(output[1]["content"][0]["text"], "answer");
        assert_eq!(output[2]["call_id"], "call_a");
        assert_eq!(output[2]["arguments"], r#"{"a":1}"#);
        assert_eq!(output[3]["call_id"], "call_b");
        assert_eq!(output[3]["arguments"], r#"{"b":2}"#);
        let kinds: Vec<_> = frames
            .iter()
            .filter(|(s, _)| s.starts_with("response.reasoning_"))
            .map(|(s, _)| s.as_str())
            .collect();
        assert_eq!(
            kinds,
            [
                "response.reasoning_summary_part.added",
                "response.reasoning_summary_text.delta",
                "response.reasoning_summary_text.done",
                "response.reasoning_summary_part.done"
            ]
        );
    }

    #[test]
    fn messages_keep_parallel_call_fragments_within_one_block_per_tool() {
        let mut emitter = anthropic::StreamEmitter::new();
        let mut active = None;
        let mut args = [String::new(), String::new()];
        for event in interleaved_chat_events() {
            for (name, data) in emitter.push(&event) {
                let index = data["index"].as_u64();
                match name.as_str() {
                    "content_block_start" => {
                        assert!(active.is_none());
                        active = index;
                    }
                    "content_block_delta" => {
                        assert_eq!(active, index);
                        if let Some(s) = data["delta"]["partial_json"].as_str() {
                            args[index.unwrap() as usize - 2].push_str(s);
                        }
                    }
                    "content_block_stop" => assert_eq!(active.take(), index),
                    "message_delta" => {
                        assert!(active.is_none());
                        assert_eq!(data["delta"]["stop_reason"], "tool_use");
                        assert_eq!(data["usage"]["cache_read_input_tokens"], 4);
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(args, [r#"{"a":1}"#, r#"{"b":2}"#]);
    }

    #[test]
    fn chat_final_usage_reaches_messages_once_after_the_finish_reason() {
        let head = concat!(
            "data: {\"id\":\"c1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n",
        );
        let usage = json!({"prompt_tokens":4096,"prompt_tokens_details":{"cached_tokens":3072},"completion_tokens":96});
        let tail = json!({"choices":[],"usage":usage});
        for done in ["", "data: [DONE]\n\n", "data: [DONE]\n\ndata: [DONE]\n\n"] {
            let wire = format!("{head}data: {tail}\n\n{done}");
            let stream = pipe(Protocol::OpenAiChat, Protocol::AnthropicMessages, &wire);
            let mut reader = sse::FrameReader::new();
            let events = reader.push(stream.as_bytes());
            let names: Vec<_> = events.iter().filter_map(|f| f.event.as_deref()).collect();
            assert_eq!(
                names,
                [
                    "message_start",
                    "content_block_start",
                    "content_block_delta",
                    "content_block_stop",
                    "message_delta",
                    "message_stop"
                ]
            );
            let delta: Value = serde_json::from_str(&events[4].data).unwrap();
            assert_eq!(delta["delta"]["stop_reason"], "max_tokens");
            assert_eq!(
                delta["usage"],
                json!({"input_tokens":1024,"cache_read_input_tokens":3072,"output_tokens":96})
            );
        }
    }

    #[test]
    fn streaming_text_survives_all_six_directions() {
        let streams = [
            (
                Protocol::OpenAiChat,
                "data: {\"id\":\"1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n\
                 data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n\
                 data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
                 data: [DONE]\n\n",
            ),
            (
                Protocol::OpenAiResponses,
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
                 event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n\
                 event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"你好\"}\n\n\
                 event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"1\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}}\n\n",
            ),
            (
                Protocol::AnthropicMessages,
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
                 event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\"}}\n\n\
                 event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"你好\"}}\n\n\
                 event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
                 event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n\
                 event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ),
        ];

        for (from, raw) in &streams {
            for to in ALL {
                let out = pipe(*from, to, raw);
                assert!(out.contains("你好"), "{from:?} → {to:?} 流式丢了文本");
                match to {
                    Protocol::OpenAiChat => {
                        assert!(out.contains("chat.completion.chunk"));
                        assert!(out.trim_end().ends_with("data: [DONE]"));
                        assert!(out.contains("\"finish_reason\":\"stop\""));
                    }
                    Protocol::OpenAiResponses => {
                        assert!(out.contains("event: response.created"));
                        assert!(out.contains("event: response.completed"));
                    }
                    Protocol::AnthropicMessages => {
                        assert!(out.contains("event: message_start"));
                        assert!(out.contains("event: message_stop"));
                        assert!(out.contains("\"stop_reason\":\"end_turn\""));
                    }
                    Protocol::Gemini => unreachable!(),
                }
            }
        }
    }

    #[test]
    fn streaming_tool_calls_survive_all_six_directions() {
        let streams = [
            (
                Protocol::OpenAiChat,
                "data: {\"id\":\"1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n\
                 data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"weather\",\"arguments\":\"{\\\"city\\\"\"}}]}}]}\n\n\
                 data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\":\\\"北京\\\"}\"}}]}}]}\n\n\
                 data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n\
                 data: [DONE]\n\n",
            ),
            (
                Protocol::AnthropicMessages,
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
                 event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"call_1\",\"name\":\"weather\"}}\n\n\
                 event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\"\"}}\n\n\
                 event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\":\\\"北京\\\"}\"}}\n\n\
                 event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
                 event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n\
                 event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ),
            (
                Protocol::OpenAiResponses,
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
                 event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"weather\"}}\n\n\
                 event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"{\\\"city\\\"\"}\n\n\
                 event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\":\\\"北京\\\"}\"}\n\n\
                 event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0}\n\n\
                 event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"1\",\"output\":[{\"type\":\"function_call\"}]}}\n\n",
            ),
        ];

        for (from, raw) in &streams {
            for to in ALL {
                let out = pipe(*from, to, raw);
                assert!(out.contains("call_1"), "{from:?} → {to:?} 流式丢了调用 ID");
                assert!(out.contains("weather"), "{from:?} → {to:?} 流式丢了工具名");
                assert!(out.contains("北京"), "{from:?} → {to:?} 流式丢了参数片段");
                // 停止原因必须映射成"工具轮次"，否则客户端不会执行工具。
                match to {
                    Protocol::OpenAiChat => assert!(out.contains("tool_calls")),
                    Protocol::AnthropicMessages => assert!(out.contains("tool_use")),
                    Protocol::OpenAiResponses => assert!(out.contains("function_call")),
                    Protocol::Gemini => unreachable!(),
                }
            }
        }
    }

    #[test]
    fn a_stream_error_uses_the_downstream_protocol_shape() {
        for protocol in ALL {
            let emitter = StreamEmitter::new(protocol, false, None);
            let bytes = emitter.error(
                crate::gateway::error::ErrorCode::UpstreamProtocolError,
                "上游中断",
                Some("req_stream_1"),
            );
            let text = String::from_utf8_lossy(&bytes);
            assert!(text.contains("服务响应异常"));
            assert!(!text.contains("上游中断"));
            // 流内错误必须带稳定错误码与请求 ID，否则客户端只剩一句人话（§18.2）。
            assert!(
                text.contains("upstream_protocol_error"),
                "缺少稳定错误码：{text}"
            );
            assert!(text.contains("req_stream_1"), "缺少请求 ID：{text}");
            match protocol {
                Protocol::AnthropicMessages | Protocol::OpenAiResponses => {
                    assert!(text.starts_with("event: error\n"))
                }
                Protocol::OpenAiChat | Protocol::Gemini => assert!(text.starts_with("data: ")),
            }
        }
    }

    /// 不同错误码在流内帧里映射到不同的协议错误类型（§18.2）。
    #[test]
    fn stream_errors_carry_a_code_specific_protocol_type() {
        use crate::gateway::error::ErrorCode;

        let chat = |code| {
            let emitter = StreamEmitter::new(Protocol::OpenAiChat, false, None);
            String::from_utf8_lossy(&emitter.error(code, "x", None)).to_string()
        };
        assert!(chat(ErrorCode::RateLimited).contains("rate_limit_error"));
        assert!(chat(ErrorCode::UpstreamTimeout).contains("api_error"));

        let anthropic = |code| {
            let emitter = StreamEmitter::new(Protocol::AnthropicMessages, false, None);
            String::from_utf8_lossy(&emitter.error(code, "x", None)).to_string()
        };
        // Anthropic 把"上游超时/不可用"归到 overloaded_error，与完整响应同口径。
        assert!(anthropic(ErrorCode::UpstreamTimeout).contains("overloaded_error"));
        assert!(anthropic(ErrorCode::RateLimited).contains("rate_limit_error"));
    }

    #[test]
    fn a_truncated_upstream_stream_still_terminates_downstream() {
        // Chat 上游断流后必须补出 finish_reason 与 [DONE]，否则客户端会一直等。
        let out = pipe(
            Protocol::OpenAiChat,
            Protocol::AnthropicMessages,
            "data: {\"id\":\"1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"半\"}}]}\n\n",
        );
        assert!(out.contains("event: message_stop"));
        assert!(out.contains("content_block_stop"));
    }

    #[test]
    fn the_stream_terminates_exactly_once() {
        // `[DONE]` 帧与"连接正常关闭"都会走收尾逻辑；下游只能看到一次收尾，
        // 否则客户端的状态机会在第二个 message_stop 上报错。
        for (from, raw) in [
            (
                Protocol::OpenAiChat,
                "data: {\"id\":\"1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n\
                 data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
                 data: [DONE]\n\n",
            ),
            (
                Protocol::AnthropicMessages,
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
                 event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"你好\"}}\n\n\
                 event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n\
                 event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ),
        ] {
            let out = pipe(from, Protocol::AnthropicMessages, raw);
            assert_eq!(
                out.matches("event: message_stop").count(),
                1,
                "{from:?} 的流收尾发了不止一次\n{out}"
            );
            let out = pipe(from, Protocol::OpenAiChat, raw);
            assert_eq!(out.matches("[DONE]").count(), 1, "{from:?}\n{out}");
            assert_eq!(
                out.matches("\"finish_reason\":\"stop\"").count(),
                1,
                "{from:?}\n{out}"
            );
        }
    }

    #[test]
    fn an_upstream_that_omits_its_stop_reason_still_yields_one() {
        // 兼容站点常常直接发 message_stop 而不发 message_delta。下游若拿不到
        // finish_reason 会把响应当成截断，所以这里必须补一个（§14.5）。
        let out = pipe(
            Protocol::AnthropicMessages,
            Protocol::OpenAiChat,
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
             event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"你好\"}}\n\n\
             event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        assert!(out.contains("\"finish_reason\":\"stop\""), "{out}");
        assert!(out.trim_end().ends_with("data: [DONE]"), "{out}");

        // 上游自己给了停止原因时，绝不覆盖成通用值。
        let out = pipe(
            Protocol::AnthropicMessages,
            Protocol::OpenAiChat,
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
             event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"半\"}}\n\n\
             event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"}}\n\n\
             event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        assert!(out.contains("\"finish_reason\":\"length\""), "{out}");
    }

    /// Anthropic 的签名增量跨协议无处安放，丢掉要记成降级（§14.6、§14.8）。
    ///
    /// 这条钉的是"静默丢失"：签名不能表达是可以接受的（thinking 在白名单内），
    /// 但必须留下痕迹，否则违反 §28 的"没有静默丢失"。
    #[test]
    fn a_dropped_signature_is_recorded_as_a_degradation() {
        let raw = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"model\":\"m\"}}\n\n\
                   event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n\
                   event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"想了想\"}}\n\n\
                   event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig-abc\"}}\n\n\
                   event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
                   event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n\
                   event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let mut parser = StreamParser::new(Protocol::AnthropicMessages);
        let mut reader = sse::FrameReader::new();
        let mut emitted = String::new();
        let mut emitter = StreamEmitter::new(Protocol::OpenAiChat, false, None);
        for frame in reader.push(raw.as_bytes()) {
            for event in parser.push(&frame) {
                for bytes in emitter.push(&event) {
                    emitted.push_str(&String::from_utf8_lossy(&bytes));
                }
            }
        }
        // 思考文本本身要留住——丢的只是签名。
        assert!(emitted.contains("想了想"), "思考文本不该被丢：{emitted}");
        assert!(!emitted.contains("sig-abc"), "签名确实无处安放");
        // 关键：丢签名必须留下痕迹。
        assert_eq!(
            parser.take_degraded(),
            vec!["thinking"],
            "丢掉签名必须记成 thinking 降级"
        );
        // 取走之后不重复上报。
        assert!(parser.take_degraded().is_empty());
    }

    /// 没有签名时不该凭空记一笔降级。
    #[test]
    fn a_stream_without_a_signature_reports_no_degradation() {
        let raw = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\"}}\n\n\
                   event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n\
                   event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"你好\"}}\n\n\
                   event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
                   event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let mut parser = StreamParser::new(Protocol::AnthropicMessages);
        let mut reader = sse::FrameReader::new();
        for frame in reader.push(raw.as_bytes()) {
            let _ = parser.push(&frame);
        }
        assert!(parser.take_degraded().is_empty(), "没有丢东西就不该报降级");
    }

    /// 异常补发帧必须保留用量。Responses 不能用完成事件掩盖失败。
    #[test]
    fn failure_usage_frames_preserve_counts_without_a_false_responses_success() {
        let usage = canonical::Usage {
            input: Some(1000),
            output: Some(50),
            cache_read: None,
            cache_write: None,
            reasoning: None,
        };
        let mut chat = vec![usage_only_frame(Protocol::OpenAiChat, usage, None).unwrap()];
        chat.extend(stream_trailer(Protocol::OpenAiChat, false));
        let chat_text: String = chat
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect();
        assert!(
            chat_text.contains(r#""finish_reason":"stop""#),
            "{chat_text}"
        );
        assert!(chat_text.contains(r#""prompt_tokens":1000"#), "{chat_text}");
        assert!(
            chat_text.contains(r#""completion_tokens":50"#),
            "{chat_text}"
        );
        assert!(chat_text.contains("[DONE]"), "{chat_text}");
        assert!(
            !chat_text.contains("cached_tokens"),
            "缓存细分不得下发：{chat_text}"
        );

        // Messages 尚无开场时只补含用量的开头，不能合成正常结束。
        let anth = [usage_only_frame(Protocol::AnthropicMessages, usage, None).unwrap()];
        let anth_text: String = anth
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect();
        assert!(anth_text.contains("message_start"), "{anth_text}");
        assert!(
            !anth_text.contains("message_stop") && !anth_text.contains("end_turn"),
            "{anth_text}"
        );
        assert!(anth_text.contains(r#""output_tokens":50"#), "{anth_text}");
        // Anthropic 口径输入不含缓存：缓存已清空，input_tokens 就是全部输入。
        assert!(anth_text.contains(r#""input_tokens":1000"#), "{anth_text}");
        assert!(
            !anth_text.contains("cache_read_input_tokens"),
            "{anth_text}"
        );

        // Responses 只补带网关 ID 的用量，随后以错误结束。
        let resp = [usage_only_frame(
            Protocol::OpenAiResponses,
            usage,
            Some("resp_akh_test".into()),
        )
        .unwrap()];
        let resp_text: String = resp
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect();
        assert!(resp_text.contains("response.in_progress"), "{resp_text}");
        assert!(!resp_text.contains("response.completed"), "{resp_text}");
        assert!(resp_text.contains("resp_akh_test"), "{resp_text}");
        assert!(resp_text.contains(r#""input_tokens":1000"#), "{resp_text}");
        assert!(!resp_text.contains("cached_tokens"), "{resp_text}");
    }

    /// 错误帧之前的用量帧必须「只带用量、不带终止信号」：下游读到错误就停止解析，
    /// 若这帧带 finish_reason / message_stop / response.completed，下游会提前收尾、
    /// 看不到后面的错误。
    #[test]
    fn usage_only_frame_has_no_terminal_signal() {
        let usage = canonical::Usage {
            input: Some(1000),
            output: Some(50),
            cache_read: Some(768),
            cache_write: Some(100),
            reasoning: None,
        };

        let chat = usage_only_frame(Protocol::OpenAiChat, usage, None).expect("chat 用量帧");
        let chat_text = String::from_utf8_lossy(&chat);
        assert!(chat_text.contains(r#""prompt_tokens":1000"#), "{chat_text}");
        assert!(
            chat_text.contains(r#""choices":[]"#),
            "只有用量：{chat_text}"
        );
        assert!(
            !chat_text.contains("finish_reason"),
            "不得带终止信号：{chat_text}"
        );
        assert!(!chat_text.contains("[DONE]"), "不得带 [DONE]：{chat_text}");
        assert!(
            !chat_text.contains("cached_tokens"),
            "缓存并入输入：{chat_text}"
        );

        let anth =
            usage_only_frame(Protocol::AnthropicMessages, usage, None).expect("anthropic 用量帧");
        let anth_text = String::from_utf8_lossy(&anth);
        assert!(anth_text.contains("message_start"), "{anth_text}");
        assert!(
            !anth_text.contains("message_stop"),
            "不得带终止信号：{anth_text}"
        );
        assert!(
            !anth_text.contains("stop_reason\":\"") || anth_text.contains("stop_reason\":null"),
            "{anth_text}"
        );

        let resp = usage_only_frame(Protocol::OpenAiResponses, usage, Some("resp_akh_x".into()))
            .expect("responses 用量帧");
        let resp_text = String::from_utf8_lossy(&resp);
        assert!(resp_text.contains("response.in_progress"), "{resp_text}");
        assert!(resp_text.contains("resp_akh_x"), "{resp_text}");
        assert!(
            !resp_text.contains("response.completed"),
            "不得带终止信号：{resp_text}"
        );

        // 没有用量可报时不补帧。
        assert!(
            usage_only_frame(Protocol::OpenAiChat, canonical::Usage::default(), None).is_none()
        );
    }

    #[test]
    fn failure_trailers_never_repeat_usage_or_a_messages_success() {
        for protocol in [
            Protocol::OpenAiChat,
            Protocol::OpenAiResponses,
            Protocol::AnthropicMessages,
            Protocol::Gemini,
        ] {
            let tail = stream_trailer(protocol, false);
            let text: String = tail.iter().map(|b| String::from_utf8_lossy(b)).collect();
            assert!(!text.contains("usage") && !text.contains("end_turn"));
            match protocol {
                Protocol::OpenAiChat => assert!(text.ends_with("data: [DONE]\n\n")),
                Protocol::AnthropicMessages => {
                    assert_eq!(text.matches("event: message_stop").count(), 1)
                }
                _ => assert!(tail.is_empty()),
            }
        }
    }

    /// `"error": null` 不是错误帧，跨协议流式解析也不得因它丢弃正常内容。
    #[test]
    fn null_error_field_is_ignored_by_frame_error_and_chat_parser() {
        let frame = sse::parse_frame(
            "data: {\"id\":\"c1\",\"error\":null,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\n",
        );
        assert_eq!(frame_error(&frame), None);

        let mut parser = openai_chat::StreamParser::new();
        let data: Value = serde_json::from_str(&frame.data).unwrap();
        let events = parser.push(&data);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, Event::TextDelta { text, .. } if text == "ok")),
            "含 error:null 的正常 chunk 不得被丢弃：{events:?}"
        );
    }

    #[test]
    fn gemini_stream_error_usage_only_and_terminal_frames() {
        // 1) Gemini stream error: data-only frame (no `event: error`), Google RPC error JSON.
        let err_bytes = stream_error(
            Protocol::Gemini,
            crate::gateway::error::ErrorCode::UpstreamTimeout,
            "raw detail",
            Some("req_gem"),
        );
        let err_text = String::from_utf8_lossy(&err_bytes);
        assert!(err_text.starts_with("data: "), "{err_text}");
        assert!(!err_text.contains("event: error"), "{err_text}");
        let parsed_err = sse::parse_frame(&err_text);
        let err_json: Value = serde_json::from_str(&parsed_err.data).unwrap();
        assert_eq!(err_json["error"]["code"], 504);
        assert_eq!(err_json["error"]["status"], "DEADLINE_EXCEEDED");
        assert_eq!(err_json["error"]["akhub_error_code"], "upstream_timeout");
        assert_eq!(err_json["error"]["request_id"], "req_gem");

        // 2) Gemini usage_only_frame: candidates:[], no finishReason, no double-count of thoughts.
        let usage = canonical::Usage {
            input: Some(100),
            output: Some(50),
            cache_read: Some(40),
            cache_write: None,
            reasoning: Some(20),
        };
        let only = usage_only_frame(Protocol::Gemini, usage, None).expect("gemini usage frame");
        let only_text = String::from_utf8_lossy(&only);
        assert!(only_text.starts_with("data: "), "{only_text}");
        assert!(!only_text.contains("finishReason"), "{only_text}");
        let only_json: Value = serde_json::from_str(&sse::parse_frame(&only_text).data).unwrap();
        assert_eq!(only_json["candidates"], json!([]));
        assert_eq!(only_json["usageMetadata"]["promptTokenCount"], 100);
        assert_eq!(only_json["usageMetadata"]["candidatesTokenCount"], 30);
        assert_eq!(only_json["usageMetadata"]["thoughtsTokenCount"], 20);
        assert_eq!(only_json["usageMetadata"]["totalTokenCount"], 150);

        // Gemini 错误前只补用量，不得发送正常结束信号。
        let term = [usage_only_frame(Protocol::Gemini, usage, None).unwrap()];
        assert_eq!(term.len(), 1);
        let term_text = String::from_utf8_lossy(&term[0]);
        assert!(!term_text.contains("finishReason"), "{term_text}");
        let term_json: Value = serde_json::from_str(&sse::parse_frame(&term_text).data).unwrap();
        assert_eq!(term_json["candidates"], json!([]));
        assert_eq!(term_json["usageMetadata"]["promptTokenCount"], 100);
        assert_eq!(term_json["usageMetadata"]["candidatesTokenCount"], 30);
        assert_eq!(term_json["usageMetadata"]["thoughtsTokenCount"], 20);
        assert_eq!(term_json["usageMetadata"]["totalTokenCount"], 150);

        // 3b) Unknown output is omitted rather than fabricated as 0.
        let partial_usage = canonical::Usage {
            input: Some(100),
            output: None,
            cache_read: None,
            cache_write: None,
            reasoning: None,
        };
        let partial_term = [usage_only_frame(Protocol::Gemini, partial_usage, None).unwrap()];
        assert_eq!(partial_term.len(), 1);
        let partial_json: Value = serde_json::from_str(
            &sse::parse_frame(&String::from_utf8_lossy(&partial_term[0])).data,
        )
        .unwrap();
        assert_eq!(partial_json["usageMetadata"]["promptTokenCount"], 100);
        assert!(
            partial_json["usageMetadata"]
                .get("candidatesTokenCount")
                .is_none()
        );
        assert!(
            partial_json["usageMetadata"]
                .get("totalTokenCount")
                .is_none()
        );

        // 4) frame_error recognizes array-wrapped Gemini error.
        let arr_err = sse::parse_frame(
            "data: [{\"error\":{\"code\":429,\"message\":\"quota hit\",\"status\":\"RESOURCE_EXHAUSTED\"}}]\n\n",
        );
        assert_eq!(frame_error(&arr_err).as_deref(), Some("quota hit"));
    }
}
