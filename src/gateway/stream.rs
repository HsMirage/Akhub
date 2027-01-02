//! SSE 语义边界识别（§13.4）。
//!
//! 故障切换的分水岭不是"收到了响应"，而是"下游已经看到了有语义的内容"。在
//! 只收到 HTTP 头、空白行、注释、ping 或协议开始标记时，上游还没有产生任何
//! 成本，明确的错误仍然可以换个目标重试；一旦发出文本、思考、工具参数或引用
//! 增量，就禁止拼接第二个上游——那会让用户看到两段互相矛盾的回答。
//!
//! 这里只做**浅解析**：逐帧看事件名和少数几个字段，绝不重建整个 JSON（§19.4）。

use std::time::Duration;

use axum::body::Bytes;
use futures::{Stream, StreamExt as _};

use crate::domain::Protocol;

/// 结束标记先于停止原因或用量到达时，允许上游短暂补发尾帧。
pub(super) const TRAILING_USAGE_WAIT: Duration = Duration::from_millis(500);

/// 在放弃嗅探前最多缓冲多少字节。
///
/// 正常上游几百字节内就会给出第一个语义事件；缓冲上限存在只是为了防止某个
/// 代理送来无穷无尽的注释行把内存吃光。触顶后直接放行，宁可失去切换机会也
/// 不能失去响应。OpenAI Responses 的 `response.created` 与 `response.in_progress`
/// 会在首帧回显完整 `instructions`（常见 25–40 KiB），两帧叠加即可超过 64 KiB，
/// 因此放宽到 512 KiB，避免在真正产出内容前就提前提交而错失失败切换。
const MAX_SNIFF_BYTES: usize = 512 * 1024;

/// 首字之前的心跳：为什么必须有，以及为什么它不改变切换边界（§13.4 修订）。
///
/// **为什么必须有心跳。** 网关在嗅探到语义事件之前不构造响应头，这段时间里
/// 下游收不到任何字节。上游的首字延迟动辄几十秒到几分钟（长上下文 + 思考），
/// 中间任何一层 CDN 都会把"零字节"判成源站无响应：
///
/// - Cloudflare 的源站响应超时约 100 秒，超时即回 **524**；
/// - EdgeOne 对响应慢极有耐心，但长挂连接会推高回源建连压力，间接放大 **522**。
///
/// 实测：同一份 6.8 MB 请求体，EdgeOne 侧 76 秒后放行 200，Cloudflare 侧
/// 129.9 秒后返回 524；TCP/TLS 都在 0.2 秒内完成，随后是全程零字节。
///
/// 心跳用 SSE 注释帧（`: keep-alive`）。它是 SSE 规范的一部分，三个协议的
/// 客户端都忽略它，网关自己的嗅探器也把它归入 `Verdict::Pending`
/// （见本文件 `classify` 对注释行的处理），因此**不影响切换边界**：
/// 注释帧到达不改变"下游还没看到语义内容"这一事实。
///
/// 间隔与宽限期都是可配的（`Settings::keep_alive_interval` 与
/// `Settings::first_content_grace`），因为最窄的那层 CDN 超时因部署而异。
///
/// 一帧 SSE 注释心跳。三个协议共用同一种写法。
pub fn keep_alive_frame() -> axum::body::Bytes {
    axum::body::Bytes::from_static(b": keep-alive\n\n")
}

/// 首个**语义**事件真正到达的时刻，由响应体写入、结算时读取。
///
/// 心跳把"客户端收到第一个字节"提前到了语义内容之前，因此不能再拿
/// `Success.first_byte` 当首字延迟：那个数字会变成"第一个注释帧"的时间，
/// 而用户真正等的是回答的第一句话。预算耗尽后由响应体自己记时，
/// 结算优先用它；拿不到就退回原来的口径（§6.6：不知道就是不知道）。
pub type FirstContentClock = std::sync::Arc<std::sync::Mutex<Option<Duration>>>;

/// 新建一个首字时钟。
pub fn first_content_clock() -> FirstContentClock {
    std::sync::Arc::new(std::sync::Mutex::new(None))
}

/// 记下首个语义事件的到达时刻；只记第一次。
pub fn mark_first_content(clock: &FirstContentClock, at: Duration) {
    if let Ok(mut slot) = clock.lock()
        && slot.is_none()
    {
        *slot = Some(at);
    }
}

/// 读出首个语义事件的到达时刻。
pub fn first_content(clock: &FirstContentClock) -> Option<Duration> {
    clock.lock().ok().and_then(|slot| *slot)
}

/// 首个语义事件到达前的心跳，用于"响应体要等语义事件才造得出来"的路径
/// （§13.4 修订）。
///
/// 跨协议转换流与 Responses 入口的 ID 改写流都要先等到上游的首个语义事件，
/// 才能交出下游响应体。宽限期过后不能再攥着响应头不放（CDN 会回 524），于是
/// 先交出响应头，由这里一边驱动 `ready`、一边每隔 `interval` 发一帧 SSE 注释：
///
/// - `ready` 成功：首个语义事件此刻到达，记首字时钟，之后原样转发它的响应体；
/// - `ready` 失败：心跳已经让响应头发出去了，只能按流内错误帧收尾。
///
/// SSE 注释帧对三种下游协议都是合法的保活形式（客户端一律忽略），网关自己
/// 的嗅探器也把它归入 `Verdict::Pending`。
pub fn keep_alive_until_ready<F>(
    ready: F,
    interval: Duration,
    clock: FirstContentClock,
    elapsed_before: Duration,
) -> axum::body::Body
where
    F: std::future::Future<Output = Result<(axum::body::Body, bool), Bytes>> + Send + 'static,
{
    let stream = async_stream::stream! {
        let started = tokio::time::Instant::now();
        let mut ready = std::pin::pin!(ready);
        let (body, is_semantic) = loop {
            match tokio::time::timeout(interval, ready.as_mut()).await {
                Ok(Ok(ready)) => break ready,
                Ok(Err(error_frame)) => {
                    yield Ok::<Bytes, axum::Error>(error_frame);
                    return;
                }
                Err(_) => yield Ok(keep_alive_frame()),
            }
        };
        if is_semantic {
            mark_first_content(&clock, elapsed_before + started.elapsed());
        }
        let mut inner = body.into_data_stream();
        while let Some(item) = inner.next().await {
            yield item;
        }
    };
    axum::body::Body::from_stream(stream)
}

/// 嗅探结论。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// 还只是协议噪声，继续等下一块。
    Pending,
    /// 已经出现有语义的增量，从此禁止切换。
    Semantic,
    /// 语义内容出现之前的明确错误，仍可切换。
    Error(String),
}

/// 逐块喂入上游字节流，判断"下游是否已经看到有语义的内容"。
pub struct Sniffer {
    protocol: Protocol,
    buffer: Vec<u8>,
    /// 已经解析到哪个字节，避免每来一块就重扫全部缓冲。
    scanned: usize,
    /// 最近一次判为 `Verdict::Error` 的 SSE 帧 `data` 原文（供外层识别结构化错误码）。
    last_error_data: Option<Vec<u8>>,
    /// 原生 Responses 的错误可能先于首个文本增量到达，已经产生的用量仍需结算。
    response_started: bool,
    /// 最近一次 `Verdict::Error` 是否来自明确错误事件（区分空 `response.completed` 与 `[DONE]`）。
    last_error_explicit: bool,
}

impl Sniffer {
    pub fn new(protocol: Protocol) -> Self {
        Self {
            protocol,
            buffer: Vec::with_capacity(4096),
            scanned: 0,
            last_error_data: None,
            response_started: false,
            last_error_explicit: false,
        }
    }

    /// 最近一次错误事件帧的原始 JSON/文本负载（仅在 `push` 返回 `Verdict::Error` 后有意义）。
    pub fn last_error_data(&self) -> Option<&[u8]> {
        self.last_error_data.as_deref()
    }

    pub(super) fn response_started(&self) -> bool {
        self.response_started
    }

    pub(super) fn last_error_is_explicit(&self) -> bool {
        self.last_error_explicit
    }

    /// EOF 时解析缓冲区中尚未以空行结尾的残留帧，避免漏判已计量失败或伪终态。
    pub(super) fn finish(&mut self) -> Verdict {
        if self.scanned >= self.buffer.len() {
            return Verdict::Pending;
        }
        let tail = String::from_utf8_lossy(&self.buffer[self.scanned..]).into_owned();
        self.scanned = self.buffer.len();
        if tail.trim().is_empty() {
            return Verdict::Pending;
        }
        // EOF 残留尾帧没有空行收尾；除显式 error 事件外，data 缺失或 JSON 截断时
        // 不能仅凭 event 行误判为 Semantic，避免后续清理截断尾帧后丢掉错误终态。
        let parsed = crate::protocol::sse::parse_frame(&tail);
        if parsed.event.as_deref() != Some("error")
            && !parsed.is_done_marker()
            && (parsed.data.is_empty()
                || serde_json::from_str::<serde_json::Value>(&parsed.data).is_err())
        {
            return Verdict::Pending;
        }
        self.classify(&tail)
    }

    /// 命中错误帧后继续探测同缓冲区的后续帧是否已携带进度/正用量，
    /// 避免把"错误帧在前、用量帧在后"的同块响应误判为未计量可重试请求。
    /// 不推进 `self.scanned`，也不改动首个错误的负载与显式标记。
    fn scan_trailing_responses_progress(&mut self) {
        let mut cursor = self.scanned;
        while let Some(end) = find_frame_end(&self.buffer, cursor) {
            let frame = String::from_utf8_lossy(&self.buffer[cursor..end]);
            cursor = end;
            let parsed = crate::protocol::sse::parse_frame(&frame);
            if !parsed.data.is_empty()
                && let Ok(value) = serde_json::from_str::<serde_json::Value>(&parsed.data)
                && response_frame_has_progress(&value)
            {
                self.response_started = true;
                return;
            }
        }
        if cursor < self.buffer.len() {
            let tail = String::from_utf8_lossy(&self.buffer[cursor..]);
            let parsed = crate::protocol::sse::parse_frame(&tail);
            if !parsed.data.is_empty()
                && let Ok(value) = serde_json::from_str::<serde_json::Value>(&parsed.data)
                && response_frame_has_progress(&value)
            {
                self.response_started = true;
            }
        }
    }

    /// 喂入一块字节。
    pub fn push(&mut self, chunk: &[u8]) -> Verdict {
        self.buffer.extend_from_slice(chunk);
        if self.buffer.len() >= MAX_SNIFF_BYTES {
            return Verdict::Semantic;
        }

        // SSE 帧以空行分隔。只解析已经完整收到的帧。
        while let Some(end) = find_frame_end(&self.buffer, self.scanned) {
            let frame = String::from_utf8_lossy(&self.buffer[self.scanned..end]).into_owned();
            self.scanned = end;
            match self.classify(&frame) {
                Verdict::Pending => continue,
                verdict @ Verdict::Error(_) => {
                    if self.protocol == Protocol::OpenAiResponses && !self.response_started {
                        self.scan_trailing_responses_progress();
                    }
                    return verdict;
                }
                verdict => return verdict,
            }
        }
        Verdict::Pending
    }

    /// 取走已缓冲的字节，交给下游作为响应体的前缀。
    ///
    /// 只在**放弃这个嗅探器**时使用：扫描位置不归零，继续喂新块会漏掉帧边界。
    /// 提交之后还要接着嗅探的路径用 [`Self::flush_unemitted`]。
    pub fn take_buffer(&mut self) -> Bytes {
        Bytes::from(std::mem::take(&mut self.buffer))
    }

    /// 取走缓冲区里"还没交给下游"的字节，供"提交后继续嗅探"使用。
    ///
    /// 与 [`Self::take_buffer`] 的关键差别：**缓冲区不清空**，扫描位置也不归零。
    /// 心跳提交（§13.4 修订）会先把已经收到的非语义字节交给下游，然后继续用
    /// 同一个嗅探器判断后面来的块是不是语义内容——而一个语义帧完全可能正好被
    /// 切在两次读取之间。把已发出的字节留在缓冲区里当上下文，那个帧的尾巴才能
    /// 和后面的块拼成完整帧；清空缓冲区会让它永远认不出来，整条流被当成噪声，
    /// 最后还会补一个"上游在产生内容前就结束"的假错误帧。
    ///
    /// `emitted` 是调用方记住的"已经交给下游的字节数"，返回后推进到当前长度。
    /// 缓冲区的增长由 `push` 的上限兜住（触顶即判 `Semantic`）。
    /// 取走缓冲区里**完整帧**的字节，可能被切开的尾帧留在缓冲区里。
    ///
    /// 心跳提交时用它决定"先发什么"：心跳是**独立的 SSE 注释帧**，只有落在
    /// 帧边界上才是合法的——若把一个还没收全的帧的前半段先发出去，紧跟其后的
    /// 心跳会插进这个帧的中间（注释行把 data 行截断），客户端拿到的 JSON
    /// 就是坏的。所以先发到最后一个完整帧为止，尾帧留着等后续字节补齐。
    pub fn flush_complete_frames(&mut self, emitted: &mut usize) -> Bytes {
        let end = last_complete_frame_end(&self.buffer);
        let start = (*emitted).min(end);
        // 游标只前进，绝不倒退：调用方可能在 flush_unemitted 之后又回到这里，
        // 让游标退回 end 会把已经发过的字节再发一遍。
        *emitted = (*emitted).max(end);
        Bytes::copy_from_slice(&self.buffer[start..end])
    }

    /// 取走缓冲区里所有还没交给下游的字节（含不完整的尾帧）。
    ///
    /// 只在**确认要提交**时使用：那一刻起不再发心跳，字节可以原样往下送，
    /// 不完整的尾帧会和后续块在客户端侧自然拼回。
    pub fn flush_unemitted(&mut self, emitted: &mut usize) -> Bytes {
        let start = (*emitted).min(self.buffer.len());
        let pending = Bytes::copy_from_slice(&self.buffer[start..]);
        *emitted = self.buffer.len();
        pending
    }

    fn classify(&mut self, frame: &str) -> Verdict {
        let mut event = None;
        let mut data = Vec::new();
        for line in frame.lines() {
            let line = line.trim_end_matches('\r');
            // 注释行（以冒号开头）是心跳，不是内容。
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            if let Some(value) = line.strip_prefix("event:") {
                event = Some(value.trim().to_string());
            } else if let Some(value) = line.strip_prefix("data:") {
                data.push(value.trim().to_string());
            }
        }
        let data = data.join("\n");
        if data == "[DONE]" {
            // 整条流已经到达 `[DONE]` 仍未产出任何语义内容：属于伪 200 空完结流，
            // 立即判错触发切号或在不泄露空完结帧的前提下按流内错误收尾。
            self.last_error_data = None;
            self.last_error_explicit = false;
            return Verdict::Error("上游流式响应在产生内容前就结束".into());
        }
        let payload: Option<serde_json::Value> = if data.is_empty() {
            None
        } else {
            serde_json::from_str(&data).ok()
        };

        if self.protocol == Protocol::OpenAiResponses
            && let Some(value) = &payload
            && response_frame_has_progress(value)
        {
            self.response_started = true;
        }
        if let Some(message) = error_message(event.as_deref(), payload.as_ref()) {
            self.last_error_data = (!data.is_empty()).then(|| data.into_bytes());
            self.last_error_explicit = true;
            return Verdict::Error(message);
        }
        let verdict = match self.protocol {
            Protocol::AnthropicMessages => anthropic(event.as_deref(), payload.as_ref()),
            Protocol::OpenAiChat => openai_chat(payload.as_ref()),
            Protocol::OpenAiResponses => openai_responses(event.as_deref(), payload.as_ref()),
            Protocol::Gemini => gemini_verdict(payload.as_ref()),
        };
        if matches!(verdict, Verdict::Error(_)) {
            self.last_error_data = None;
            self.last_error_explicit = false;
        }
        verdict
    }
}

/// 缓冲区里最后一个**完整** SSE 帧的结束位置（一个都没有时是 0）。
///
/// 心跳只能落在帧边界上：注释帧插进一个没收全的帧里会把它的 data 行截断。
fn last_complete_frame_end(buffer: &[u8]) -> usize {
    let mut end = 0;
    while let Some(next) = find_frame_end(buffer, end) {
        end = next;
    }
    end
}

/// 找到从 `from` 开始的第一个完整 SSE 帧的结束位置。
fn find_frame_end(buffer: &[u8], from: usize) -> Option<usize> {
    let mut index = from;
    while index + 1 < buffer.len() {
        if buffer[index] == b'\n' && buffer[index + 1] == b'\n' {
            return Some(index + 2);
        }
        if index + 3 < buffer.len() && &buffer[index..index + 4] == b"\r\n\r\n" {
            return Some(index + 4);
        }
        index += 1;
    }
    None
}

/// 三个协议共用的错误事件识别。
///
/// 除了通用的 `event: error` 形状，还必须认 **Responses 的失败收尾**
///（§13.4 修订）。`response.failed` 是上游"这次回答失败了"的正式表达，
/// 形状与 `event: error` 完全不同：错误嵌在 `response.error` 里，事件名也不是
/// `error`。只认前者会让一条失败的流被判成"已经出现语义内容"——于是既不换号、
/// 也不计失败，坏答案被原样端给下游（现场：可达鸭的 gpt-6.1-sol 流）。
fn error_message(event: Option<&str>, payload: Option<&serde_json::Value>) -> Option<String> {
    let is_error_event = matches!(event, Some("error"))
        || payload
            .and_then(|value| value.get("type"))
            .and_then(serde_json::Value::as_str)
            == Some("error");
    let error = payload
        .and_then(|value| {
            value.get("error").or_else(|| {
                value
                    .as_array()
                    .and_then(|items| items.first())
                    .and_then(|item| item.get("error"))
            })
        })
        .filter(|error| !error.is_null());
    if is_error_event || error.is_some() {
        let message = error
            .and_then(|error| error.get("message"))
            .or_else(|| payload.and_then(|value| value.get("message")))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("上游返回了错误事件");
        return Some(message.chars().take(200).collect());
    }
    responses_failure(event_kind(event, payload), payload)
}

/// Responses 的失败收尾：返回可以安全转达的原因文本，不是失败时返回 `None`。
///
/// 认三种形状，都是上游真的把这次回答判成失败：
/// `event: response.failed` / `response.error`、负载里同名的 `type`，以及终止
/// 对象里的 `response.status == "failed"`。
fn responses_failure(kind: Option<&str>, payload: Option<&serde_json::Value>) -> Option<String> {
    if !responses_failed(kind, payload) {
        return None;
    }
    Some(responses_failure_text(payload))
}

/// 事件名或负载形状是不是 Responses 的失败收尾。
fn responses_failed(kind: Option<&str>, payload: Option<&serde_json::Value>) -> bool {
    matches!(kind, Some("response.failed" | "response.error"))
        || payload
            .and_then(|value| value.get("response"))
            .and_then(|response| response.get("status"))
            .and_then(serde_json::Value::as_str)
            == Some("failed")
}

/// 失败收尾里能拿到的原因：优先 `response.error.message`，再退到顶层 `message`。
///
/// 拿不到具体文案时给固定兜底——绝不把整帧 JSON 塞进记录或错误文本。
fn responses_failure_text(payload: Option<&serde_json::Value>) -> String {
    payload
        .and_then(|value| value.get("response"))
        .and_then(|response| response.get("error"))
        .and_then(|error| error.get("message"))
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            payload
                .and_then(|value| value.get("message"))
                .and_then(serde_json::Value::as_str)
        })
        .unwrap_or("上游返回了失败响应")
        .chars()
        .take(200)
        .collect()
}

/// Anthropic：`message_start` 与 `ping` 是协议开始标记，不是内容。
///
/// 尚未出现任何内容块之前收到的 `message_delta`（除合法策略拒绝 `refusal` 与
/// 长度截断 `max_tokens` 外）仍保持等待；若直到 `message_stop` 仍未产出任何内容块，
/// 则属于空完结损坏响应。其余未知事件仍按语义内容放行，避免把合法扩展事件误判成 502。
fn anthropic(event: Option<&str>, payload: Option<&serde_json::Value>) -> Verdict {
    match event_kind(event, payload) {
        Some("message_start" | "ping") => Verdict::Pending,
        Some("message_delta") => {
            if matches!(
                payload
                    .and_then(|value| value.pointer("/delta/stop_reason"))
                    .and_then(serde_json::Value::as_str),
                Some("refusal" | "max_tokens")
            ) {
                Verdict::Semantic
            } else {
                Verdict::Pending
            }
        }
        Some("message_stop") => Verdict::Error("上游流式响应在产生内容前就结束".into()),
        Some(_) => Verdict::Semantic,
        None if payload.is_some() => Verdict::Semantic,
        None => Verdict::Pending,
    }
}

/// Anthropic 内容块是否携带实质内容（避免空占位块 `{"type":"text","text":""}` 绕过校验）。
fn anthropic_block_has_content(block: &serde_json::Value) -> bool {
    let Some(obj) = block.as_object() else {
        return !is_blank(block);
    };
    match obj.get("type").and_then(serde_json::Value::as_str) {
        Some("text") => obj
            .get("text")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        Some("thinking") => {
            obj.get("thinking")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || obj
                    .get("signature")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        }
        Some("redacted_thinking") => obj
            .get("data")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        Some(_) => true,
        None => obj.values().any(|value| !is_blank(value)),
    }
}

/// 单个 OpenAI Chat choice 是否携带实质内容（流式 `delta` 或非流式 `message` / `text`）。
fn openai_chat_choice_has_content(choice: &serde_json::Value) -> bool {
    if let Some(delta) = choice.get("delta").and_then(serde_json::Value::as_object) {
        return delta
            .iter()
            .any(|(field, value)| field != "role" && !is_blank(value));
    }
    if let Some(message) = choice.get("message").and_then(serde_json::Value::as_object) {
        return message
            .iter()
            .any(|(field, value)| field != "role" && !is_blank(value));
    }
    choice.get("text").is_some_and(|value| !is_blank(value))
}

/// 读取 choice 的非空 `finish_reason`（部分兼容站点会在未结束帧写 `""`，不算终止）。
fn openai_chat_finish_reason(choice: &serde_json::Value) -> Option<&str> {
    choice
        .get("finish_reason")
        .and_then(serde_json::Value::as_str)
        .filter(|reason| !reason.is_empty())
}

/// OpenAI Chat 中允许无正文正常放行的终止原因（内容审查拒绝与显式长度截断）。
fn openai_chat_legitimate_empty_finish_reason(reason: &str) -> bool {
    matches!(reason, "content_filter" | "length")
}

/// OpenAI Chat：只有 role 或空字段的首块是协议开始标记，带内容的增量才算语义。
///
/// 尚未出现任何语义增量时，空 `finish_reason: "stop"` 保持 `Pending`（既兼容多候选
/// `n > 1` 场景下其他候选稍后产出内容，又会在整条流到达 `[DONE]` 或 EOF 仍无内容时
/// 触发切号/流内报错）；合法的 `content_filter` 与 `length` 直接放行，`error` 立即切号。
fn openai_chat(payload: Option<&serde_json::Value>) -> Verdict {
    let Some(payload) = payload else {
        return Verdict::Pending;
    };
    let Some(choices) = payload.get("choices").and_then(serde_json::Value::as_array) else {
        // 不认识的形状（例如兼容站点自定义的事件）：宁可提前放行。
        return Verdict::Semantic;
    };
    // `choices: []` 是部分实现的心跳块，或者是 `include_usage` 的收尾块。
    if choices.is_empty() {
        return Verdict::Pending;
    }
    // 先查实质内容：单帧同时携带内容与 `finish_reason` 时必须放行。
    if choices.iter().any(openai_chat_choice_has_content) {
        return Verdict::Semantic;
    }
    if choices.iter().any(|choice| {
        openai_chat_finish_reason(choice).is_some_and(openai_chat_legitimate_empty_finish_reason)
    }) {
        return Verdict::Semantic;
    }
    if choices
        .iter()
        .any(|choice| openai_chat_finish_reason(choice) == Some("error"))
    {
        return Verdict::Error("上游流式响应以错误终止".into());
    }
    // 兼容既没有 `delta` 也没有 `finish_reason` 的非标准 completions 形状。
    if choices
        .iter()
        .any(|choice| choice.get("delta").is_none() && openai_chat_finish_reason(choice).is_none())
    {
        return Verdict::Semantic;
    }
    Verdict::Pending
}

/// 检查 Responses 帧或非流式响应体是否已包含实际计量或实质输出项。
pub(super) fn response_frame_has_progress(value: &serde_json::Value) -> bool {
    response_progress(value) || value.get("response").is_some_and(response_progress)
}

/// 零值占位或仅分配了响应 ID 还不能说明上游已经计量或执行工具。
fn response_progress(value: &serde_json::Value) -> bool {
    value.get("usage").is_some_and(|usage| {
        [
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "prompt_tokens",
            "completion_tokens",
        ]
        .iter()
        .any(|key| {
            usage
                .get(key)
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|n| n > 0)
        }) || crate::protocol::cache_read_tokens(usage).is_some_and(|n| n > 0)
            || crate::protocol::reasoning_tokens(usage).is_some_and(|n| n > 0)
    }) || value
        .get("output")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|items| items.iter().any(responses_output_item_has_content))
}

/// OpenAI Responses 的单个 output item 是否携带实质内容（避免空占位 message 绕过校验）。
fn responses_output_item_has_content(item: &serde_json::Value) -> bool {
    let Some(obj) = item.as_object() else {
        return !is_blank(item);
    };
    match obj.get("type").and_then(serde_json::Value::as_str) {
        Some("message") => obj
            .get("content")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|parts| {
                parts.iter().any(|part| {
                    part.get("text")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|s| !s.is_empty())
                        || part
                            .get("refusal")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|s| !s.is_empty())
                        || part.as_object().is_some_and(|m| {
                            m.iter().any(|(k, v)| {
                                !matches!(k.as_str(), "type" | "annotations" | "logprobs")
                                    && !is_blank(v)
                            })
                        })
                })
            }),
        Some("reasoning") => {
            obj.get("summary")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|items| {
                    items.iter().any(|entry| {
                        entry
                            .get("text")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|s| !s.is_empty())
                    })
                })
                || obj
                    .get("content")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|items| !items.is_empty())
                || obj
                    .get("encrypted_content")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        }
        Some(_) => true,
        None => obj.values().any(|value| !is_blank(value)),
    }
}

/// Responses：`response.created` / `in_progress` / `queued` 是开始标记。
///
/// 若在未出现任何输出项增量之前直接收到 `response.completed` 且 `response.output` 为空
/// （或仅含空占位项），属于空完结损坏响应。
fn openai_responses(event: Option<&str>, payload: Option<&serde_json::Value>) -> Verdict {
    match event_kind(event, payload) {
        Some("response.created" | "response.in_progress" | "response.queued") => Verdict::Pending,
        Some("response.completed") => {
            let empty_output = payload
                .and_then(|value| value.pointer("/response/output"))
                .and_then(serde_json::Value::as_array)
                .is_some_and(|items| !items.iter().any(responses_output_item_has_content));
            if empty_output {
                Verdict::Error("上游流式响应在产生内容前就结束".into())
            } else {
                Verdict::Semantic
            }
        }
        Some(_) => Verdict::Semantic,
        None if payload.is_some() => Verdict::Semantic,
        None => Verdict::Pending,
    }
}

/// 检查非流式对话/生成响应体是否为无内容的伪 200 空完结响应。
///
/// 仅检查四大对话生成端点，合法策略拒绝与显式长度截断（`content_filter`、`length`、
/// `SAFETY`、`MAX_TOKENS`、`blockReason`、`refusal`、`max_tokens`）一律放行；
/// 返回 `Some(reason)` 时调用方应按可切换的协议异常处理。
pub fn empty_completion_body_reason(
    endpoint: crate::upstream::Endpoint,
    body: &serde_json::Value,
) -> Option<&'static str> {
    match endpoint {
        crate::upstream::Endpoint::ChatCompletions => {
            let choices = body.get("choices").and_then(serde_json::Value::as_array)?;
            if choices.is_empty() {
                return Some("上游返回了空的 choices 响应");
            }
            if choices.iter().any(openai_chat_choice_has_content) {
                return None;
            }
            if choices.iter().any(|choice| {
                openai_chat_finish_reason(choice)
                    .is_some_and(openai_chat_legitimate_empty_finish_reason)
            }) {
                return None;
            }
            if choices
                .iter()
                .any(|choice| openai_chat_finish_reason(choice) == Some("error"))
            {
                return Some("上游响应以错误终止");
            }
            Some("上游返回了无内容的空完成响应")
        }
        crate::upstream::Endpoint::GeminiGenerateContent => {
            if body
                .pointer("/promptFeedback/blockReason")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|reason| !reason.is_empty())
            {
                return None;
            }
            let candidates = body
                .get("candidates")
                .and_then(serde_json::Value::as_array)?;
            if candidates.is_empty() {
                return Some("上游返回了空的 candidates 响应");
            }
            let has_semantic_or_legitimate_stop = candidates.iter().any(|candidate| {
                candidate
                    .pointer("/content/parts")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|parts| parts.iter().any(gemini_part_is_semantic))
                    || candidate
                        .get("finishReason")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(gemini_legitimate_empty_finish_reason)
            });
            if has_semantic_or_legitimate_stop {
                None
            } else {
                Some("上游返回了无内容的空完成响应")
            }
        }
        crate::upstream::Endpoint::Messages => {
            let content = body.get("content").and_then(serde_json::Value::as_array)?;
            if content.iter().any(anthropic_block_has_content) {
                return None;
            }
            if matches!(
                body.get("stop_reason").and_then(serde_json::Value::as_str),
                Some("refusal" | "max_tokens")
            ) {
                return None;
            }
            Some("上游返回了无内容的空完成响应")
        }
        crate::upstream::Endpoint::Responses => {
            if body.get("status").and_then(serde_json::Value::as_str) != Some("completed") {
                return None;
            }
            let output = body.get("output").and_then(serde_json::Value::as_array)?;
            if !output.iter().any(responses_output_item_has_content) {
                Some("上游返回了无内容的空完成响应")
            } else {
                None
            }
        }
        _ => None,
    }
}

/// 事件类型：优先取 `event:` 行，退回到 JSON 里的 `type` 字段。
fn event_kind<'a>(
    event: Option<&'a str>,
    payload: Option<&'a serde_json::Value>,
) -> Option<&'a str> {
    event
        .filter(|e| !e.is_empty())
        .or_else(|| payload?.get("type")?.as_str())
}

fn is_blank(value: &serde_json::Value) -> bool {
    value.is_null()
        || value.as_str().is_some_and(str::is_empty)
        || value.as_array().is_some_and(Vec::is_empty)
        || value.as_object().is_some_and(serde_json::Map::is_empty)
}

/// 把已缓冲的前缀接在剩余流之前，让下游拿到完整的字节序列。
pub fn prepend<S>(prefix: Bytes, rest: S) -> impl Stream<Item = std::io::Result<Bytes>>
where
    S: Stream<Item = std::io::Result<Bytes>>,
{
    futures::stream::once(async move { Ok(prefix) }).chain(rest)
}

/// 从非流式响应体里取出输出 Token 数，用于 TPM 归还与输出速度统计。
///
/// 兼容 OpenAI（`completion_tokens` / `output_tokens`）、Anthropic（`output_tokens`）、
/// Gemini（`usageMetadata`）与 Rerank（`meta.tokens`）。
pub fn output_tokens(body: &serde_json::Value) -> Option<u64> {
    usage_breakdown(body).output
}

/// 从音频转录响应中提取持续秒数（`usage.seconds`，如 `whisper-1` 的 duration 用量）。
pub fn audio_usage_seconds(body: &serde_json::Value) -> Option<f64> {
    let val = body.get("usage")?.get("seconds")?;
    val.as_f64().filter(|secs| secs.is_finite() && *secs >= 0.0)
}

fn seconds_as_u64(val: &serde_json::Value) -> Option<u64> {
    val.as_u64().or_else(|| {
        val.as_f64()
            .filter(|s| s.is_finite() && *s >= 0.0)
            .map(|s| s.ceil() as u64)
    })
}

/// Gemini 原始用量的分字段累积器：跨帧合并后再统一计算 `input` 与 `output`，
/// 避免后一帧只补 `toolUsePromptTokenCount` 或 `thoughtsTokenCount` 时覆盖先前计入的
/// `promptTokenCount` / `candidatesTokenCount`。
#[derive(Debug, Clone, Copy, Default)]
struct GeminiRawUsage {
    prompt: Option<u64>,
    tool_use_prompt: Option<u64>,
    candidates: Option<u64>,
    thoughts: Option<u64>,
    cache_read: Option<u64>,
    total: Option<u64>,
}

impl GeminiRawUsage {
    fn merge_from(&mut self, meta: &serde_json::Value) {
        let field = |name: &str| meta.get(name).and_then(serde_json::Value::as_u64);
        let mut component_updated = false;
        if let Some(v) = field("promptTokenCount") {
            self.prompt = Some(v);
            component_updated = true;
        }
        if let Some(v) = field("toolUsePromptTokenCount") {
            self.tool_use_prompt = Some(v);
            component_updated = true;
        }
        if let Some(v) = field("candidatesTokenCount") {
            self.candidates = Some(v);
            component_updated = true;
        }
        if let Some(v) = field("thoughtsTokenCount") {
            self.thoughts = Some(v);
            component_updated = true;
        }
        if meta.get("cachedContentTokenCount").is_some() {
            self.cache_read = field("cachedContentTokenCount");
        }
        if let Some(v) = field("totalTokenCount") {
            self.total = Some(v);
        } else if component_updated {
            // 后续帧更新了分项计数但未携带新总量时，清掉滞留的旧 total，由合并后的分项重新汇总。
            self.total = None;
        }
    }

    fn to_breakdown(self) -> (UsageBreakdown, Option<u64>) {
        let input = match (self.prompt, self.tool_use_prompt) {
            (Some(p), Some(t)) => Some(p.saturating_add(t)),
            (Some(p), None) => Some(p),
            (None, Some(t)) => Some(t),
            (None, None) => None,
        };
        let already_merged = match (input, self.candidates, self.thoughts, self.total) {
            (Some(i), Some(c), Some(t), Some(tot)) if t > 0 && c >= t => {
                i.saturating_add(c) == tot && i.saturating_add(c).saturating_add(t) > tot
            }
            _ => false,
        };
        let output = match (self.candidates, self.thoughts) {
            (Some(c), Some(_)) if already_merged => Some(c),
            (Some(c), Some(t)) => Some(c.saturating_add(t)),
            (Some(c), None) => Some(c),
            (None, Some(t)) => Some(t),
            (None, None) => None,
        };
        (
            UsageBreakdown {
                input,
                output,
                cache_read: self.cache_read,
                cache_write: None,
                reasoning: self.thoughts,
            },
            self.total,
        )
    }
}

/// 解析 Gemini `usageMetadata`（流式与非流式共用同一口径）。
///
/// - `input = promptTokenCount + toolUsePromptTokenCount.unwrap_or(0)`（`promptTokenCount` 已含 `cachedContentTokenCount`）；
/// - `reasoning = thoughtsTokenCount`；
/// - `output = candidatesTokenCount + thoughtsTokenCount`（按 Gemini 规范两者互不含；
///   若上游代理已把思考并入 `candidatesTokenCount` 且 `input + candidates == totalTokenCount`，则不重复相加）；
/// - `cache_read = cachedContentTokenCount`；
/// - 返回 `(UsageBreakdown, Option<totalTokenCount>)`。
fn parse_gemini_usage_metadata(meta: &serde_json::Value) -> (UsageBreakdown, Option<u64>) {
    let mut raw = GeminiRawUsage::default();
    raw.merge_from(meta);
    raw.to_breakdown()
}

/// TPM 结算使用完整 usage，而性能统计仍只使用输出 Token。
pub fn usage_tokens(body: &serde_json::Value) -> Option<u64> {
    if let Some(meta) = body.get("usageMetadata").filter(|meta| !meta.is_null()) {
        let (breakdown, total) = parse_gemini_usage_metadata(meta);
        return total.or_else(|| {
            breakdown
                .input
                .zip(breakdown.output)
                .map(|(i, o)| i.saturating_add(o))
        });
    }
    if let Some(usage) = body.get("usage") {
        if let Some(total) = usage
            .get("total_tokens")
            .and_then(serde_json::Value::as_u64)
        {
            return Some(total);
        }
        let breakdown = usage_breakdown(body);
        if let Some(sum) = breakdown
            .input
            .zip(breakdown.output)
            .map(|(i, o)| i.saturating_add(o))
        {
            return Some(sum);
        }
        if let Some(secs) = usage.get("seconds").and_then(seconds_as_u64) {
            return Some(secs);
        }
        return None;
    }
    if body.pointer("/meta/tokens").is_some() || body.pointer("/meta/billed_units").is_some() {
        let breakdown = usage_breakdown(body);
        return match (breakdown.input, breakdown.output) {
            (Some(i), Some(o)) => Some(i.saturating_add(o)),
            (Some(i), None) => Some(i),
            (None, Some(o)) => Some(o),
            (None, None) => None,
        };
    }
    body.get("input_tokens")
        .or_else(|| body.get("totalTokens"))
        .and_then(serde_json::Value::as_u64)
}

/// 非流式响应里的（输入 Token、输出 Token），用于请求记录与成本页（§6.6、§6.8）。
///
/// Anthropic 把缓存读写单独上报，必须并入输入侧；上游没给字段就返回 `None`，
/// 绝不估算。
pub fn usage_parts(body: &serde_json::Value) -> (Option<u64>, Option<u64>) {
    // 走同一份解析：`input` 的「含不含缓存」在三个协议间本来就不一致，
    // 两处各写一遍必然分叉——记录里的 input_tokens 与成本页会开始互相矛盾。
    let breakdown = usage_breakdown(body);
    (breakdown.input, breakdown.output)
}

/// 从一块 Responses SSE 字节里取出上游声明的响应 ID（§15.1）。
///
/// `response.created` 帧的 `response.id` 是整条流唯一确定的身份；后面的帧
/// 不会改变它。找不到时返回 `None`——调用方在更多字节到达后重试。
pub fn first_response_id(chunk: &[u8]) -> Option<String> {
    let mut reader = crate::protocol::sse::FrameReader::new();
    let frames = reader.push(chunk);
    for frame in frames.into_iter().chain(reader.finish()) {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&frame.data) else {
            continue;
        };
        let kind = frame
            .event
            .as_deref()
            .or_else(|| value.get("type")?.as_str());
        if kind.is_some_and(|event| event.starts_with("response."))
            && let Some(id) = value
                .get("response")
                .and_then(|r| r.get("id"))
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.is_empty())
        {
            return Some(id.to_string());
        }
    }
    None
}

/// 从单个 SSE 帧提取 Gemini `interaction.created`（或 `interaction.*`）事件中的 `interaction.id`。
pub fn extract_gemini_interaction_id(frame: &crate::protocol::sse::Frame) -> Option<String> {
    if frame.is_done_marker() || frame.data.is_empty() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(&frame.data).ok()?;
    let kind = frame
        .event
        .as_deref()
        .or_else(|| value.get("event_type").and_then(serde_json::Value::as_str))
        .or_else(|| value.get("type").and_then(serde_json::Value::as_str));
    if kind.is_some_and(|e| e.starts_with("interaction."))
        && let Some(id) = value
            .pointer("/interaction/id")
            .or_else(|| value.get("id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
    {
        return Some(id.to_string());
    }
    None
}

/// 这一帧是不是该协议的"回答写完了"终止信号（§9.3 修订）。
///
/// 三个协议的终止形状不同，但都只在真正收尾时出现：
/// * **OpenAI Chat** —— 某个 choice 的 `finish_reason` 非空。
/// * **Anthropic** —— `message_delta.stop_reason`，或 `message_stop` 事件。
/// * **OpenAI Responses** —— `response.completed` / `incomplete` / `failed`。
///
/// 不能用"帧里有没有 usage"代替：Anthropic 开头就报用量（见
/// [`StreamAccounting::answer_completed`]）。
fn answers_stop_signal(protocol: Protocol, kind: Option<&str>, value: &serde_json::Value) -> bool {
    match protocol {
        Protocol::OpenAiChat => {
            matches!(
                kind,
                Some("image_generation.completed" | "image_edit.completed")
            ) || matches!(
                value.get("type").and_then(serde_json::Value::as_str),
                Some("image_generation.completed" | "image_edit.completed")
            ) || value
                .get("choices")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|choices| {
                    choices
                        .iter()
                        .any(|choice| openai_chat_finish_reason(choice).is_some())
                })
        }
        Protocol::AnthropicMessages => {
            kind == Some("message_stop")
                || value
                    .get("delta")
                    .and_then(|delta| delta.get("stop_reason"))
                    .is_some_and(|reason| !reason.is_null())
        }
        Protocol::OpenAiResponses => matches!(
            kind,
            Some("response.completed" | "response.incomplete" | "response.failed")
        ),
        Protocol::Gemini => {
            matches!(kind, Some("interaction.completed" | "interaction.complete"))
                || matches!(
                    value.get("event_type").and_then(serde_json::Value::as_str),
                    Some("interaction.completed" | "interaction.complete")
                )
                || value
                    .get("candidates")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|candidates| {
                        candidates.iter().any(|candidate| {
                            candidate
                                .get("finishReason")
                                .and_then(serde_json::Value::as_str)
                                .is_some_and(|reason| !reason.is_empty())
                        })
                    })
                || value
                    .pointer("/promptFeedback/blockReason")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|reason| !reason.is_empty())
        }
    }
}

fn gemini_legitimate_empty_finish_reason(reason: &str) -> bool {
    matches!(
        reason,
        "SAFETY"
            | "RECITATION"
            | "PROHIBITED_CONTENT"
            | "BLOCKLIST"
            | "SPII"
            | "IMAGE_SAFETY"
            | "IMAGE_PROHIBITED_CONTENT"
            | "IMAGE_RECITATION"
            | "MALFORMED_FUNCTION_CALL"
            | "MAX_TOKENS"
    )
}

fn gemini_verdict(payload: Option<&serde_json::Value>) -> Verdict {
    let Some(value) = payload else {
        return Verdict::Pending;
    };
    if value
        .pointer("/promptFeedback/blockReason")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|reason| !reason.is_empty())
    {
        return Verdict::Semantic;
    }
    let event_type = value
        .get("event_type")
        .or_else(|| value.get("type"))
        .and_then(serde_json::Value::as_str);
    if matches!(
        event_type,
        Some("interaction.completed" | "interaction.complete" | "content.delta")
    ) || (event_type == Some("interaction.created")
        && value.pointer("/interaction/id").is_some())
    {
        return Verdict::Semantic;
    }
    let Some(candidates) = value
        .get("candidates")
        .and_then(serde_json::Value::as_array)
    else {
        return Verdict::Pending;
    };
    if candidates.is_empty() {
        return Verdict::Pending;
    }
    let has_content = candidates.iter().any(|candidate| {
        candidate
            .pointer("/content/parts")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|parts| parts.iter().any(gemini_part_is_semantic))
            || candidate
                .get("finishReason")
                .and_then(serde_json::Value::as_str)
                .is_some_and(gemini_legitimate_empty_finish_reason)
    });
    if has_content {
        Verdict::Semantic
    } else {
        // 无语义内容的 `finishReason: "STOP"` 保持 Pending：既支持多候选（candidateCount > 1）
        // 后续候选继续输出，又会在整条流 EOF 仍无内容时由外层触发切号/流内报错。
        Verdict::Pending
    }
}

fn gemini_part_is_semantic(part: &serde_json::Value) -> bool {
    part.get("text")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|text| !text.is_empty())
        || part.get("functionCall").is_some_and(|v| !is_blank(v))
        || part.get("function_call").is_some_and(|v| !is_blank(v))
        || part.get("functionResponse").is_some_and(|v| !is_blank(v))
        || part.get("function_response").is_some_and(|v| !is_blank(v))
        || part.get("inlineData").is_some_and(|v| !is_blank(v))
        || part.get("inline_data").is_some_and(|v| !is_blank(v))
        || part.get("fileData").is_some_and(|v| !is_blank(v))
        || part.get("file_data").is_some_and(|v| !is_blank(v))
        || part.get("executableCode").is_some_and(|v| !is_blank(v))
        || part.get("executable_code").is_some_and(|v| !is_blank(v))
        || part
            .get("codeExecutionResult")
            .is_some_and(|v| !is_blank(v))
        || part
            .get("code_execution_result")
            .is_some_and(|v| !is_blank(v))
        || part
            .get("thought")
            .is_some_and(|v| v.as_bool() == Some(true) || v.as_str().is_some_and(|s| !s.is_empty()))
}

/// 流式响应的完成态与用量收集器（§26.3）。
///
/// 同协议透传不重编码字节，但结算仍然需要知道"这条流最终成功了没有、实际
/// 用了多少 Token、Responses 的最终响应对象是什么"。这里只对**完整 SSE 帧**
/// 做浅解析，并且只在帧里出现 usage、错误或结束事件时才真正解析 JSON；任何
/// 解析失败都直接忽略——统计绝不能影响转发本身。
pub struct StreamAccounting {
    protocol: Protocol,
    reader: crate::protocol::sse::FrameReader,
    error: Option<String>,
    error_code: Option<crate::gateway::error::ErrorCode>,
    usage: UsageBreakdown,
    gemini_raw: GeminiRawUsage,
    total_tokens: Option<u64>,
    finished: Option<serde_json::Value>,
    /// 上游有没有发出"这一轮回答写完了"的终止信号（§9.3 修订）。
    ///
    /// 三个协议的终止信号形状不同，但语义一致：Chat 的 `finish_reason`、
    /// Anthropic 的 `stop_reason`、Responses 的 `response.completed`。
    stop_signalled: bool,
    /// Messages 的 message_stop 可能晚于 stop_reason。
    message_stop: bool,
    /// 只认出错前已经随停止原因或独立尾帧交付的完整用量。
    final_message_usage: bool,
    /// Messages 已有开场时，异常用量也只能更新，不能重新开始一条消息。
    message_started: bool,
    /// 流中是否已经观察到至少一帧实质内容（用于兜底识别伪 200 空完结流）。
    saw_semantic_content: bool,
    /// 流中是否出现合法的内容审查/安全拒绝（允许无正文内容正常结束）。
    saw_policy_refusal: bool,
}

/// 一次请求的 Token 细分（§11.6）。
///
/// 每一项都是"上游报了才有"，缺失留 None。绝不估算、绝不用 0 冒充已知。
/// 三个协议字段名不同，统一在这里归一。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageBreakdown {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub reasoning: Option<u64>,
}

/// 从上游响应体里读出 Token 细分（§11.6）。
///
/// 除对话协议的 `usage` 外，同时兼容：
/// - Gemini 原生 `usageMetadata` 与 `:countTokens` 顶层 `totalTokens`；
/// - `/v1/messages/count_tokens`、`/v1/responses/input_tokens` 顶层 `input_tokens`；
/// - Rerank `meta.tokens.input_tokens` / `meta.billed_units` / `usage.total_tokens`；
/// - Audio `usage.seconds` / `usage.input_tokens` / `usage.output_tokens`。
pub fn usage_breakdown(body: &serde_json::Value) -> UsageBreakdown {
    if let Some(meta) = body.get("usageMetadata").filter(|meta| !meta.is_null()) {
        return parse_gemini_usage_metadata(meta).0;
    }
    if let Some(usage) = body.get("usage") {
        let field = |name: &str| usage.get(name).and_then(serde_json::Value::as_u64);
        // 缓存与思考的字段名按协议各不相同：
        // - Anthropic：cache_read_input_tokens / cache_creation_input_tokens；
        // - Chat：prompt_tokens_details.cached_tokens / completion_tokens_details.reasoning_tokens；
        // - Responses：input_tokens_details.cached_tokens / output_tokens_details.reasoning_tokens。
        //
        // **两种 OpenAI 形状都必须认。** 只认 Chat 的形状会让整个 Responses 协议族的
        // 缓存读写与思考 Token 在记录里恒为空——现场 2264 条 Responses 请求里只有 50 条
        // 有缓存读、思考 Token 是 0 条，而同期 Chat 的缓存读上报率是 61.9%（§11.6）。
        let cache_read =
            field("cache_read_input_tokens").or_else(|| crate::protocol::cache_read_tokens(usage));
        let cache_write = field("cache_creation_input_tokens");
        let anthropic_shape = field("cache_read_input_tokens").is_some()
            || field("cache_creation_input_tokens").is_some();
        let mut input = match field("prompt_tokens") {
            Some(prompt) => Some(prompt),
            None => field("input_tokens").map(|input| {
                if anthropic_shape {
                    input.saturating_add(cache_read.unwrap_or(0) + cache_write.unwrap_or(0))
                } else {
                    input
                }
            }),
        };
        let output = field("completion_tokens").or_else(|| field("output_tokens"));
        if input.is_none() && output.is_none() {
            // Rerank (`usage.total_tokens`) 或 Audio duration (`usage.seconds`)。
            input = field("total_tokens").or_else(|| usage.get("seconds").and_then(seconds_as_u64));
        }
        return UsageBreakdown {
            input,
            output,
            cache_read,
            cache_write,
            reasoning: crate::protocol::reasoning_tokens(usage),
        };
    }
    if let Some(tokens) = body.pointer("/meta/tokens") {
        let field = |name: &str| tokens.get(name).and_then(serde_json::Value::as_u64);
        let input = field("input_tokens").or_else(|| field("prompt_tokens"));
        let output = field("output_tokens").or_else(|| field("completion_tokens"));
        if input.is_some() || output.is_some() {
            return UsageBreakdown {
                input,
                output,
                ..UsageBreakdown::default()
            };
        }
    }
    if let Some(billed) = body.pointer("/meta/billed_units") {
        let field = |name: &str| billed.get(name).and_then(serde_json::Value::as_u64);
        let input = field("input_tokens").or_else(|| field("search_units"));
        let output = field("output_tokens");
        if input.is_some() || output.is_some() {
            return UsageBreakdown {
                input,
                output,
                ..UsageBreakdown::default()
            };
        }
    }
    if let Some(input) = body.get("input_tokens").and_then(serde_json::Value::as_u64) {
        return UsageBreakdown {
            input: Some(input),
            ..UsageBreakdown::default()
        };
    }
    if let Some(total) = body.get("totalTokens").and_then(serde_json::Value::as_u64) {
        return UsageBreakdown {
            input: Some(total),
            cache_read: body
                .get("cachedContentTokenCount")
                .and_then(serde_json::Value::as_u64),
            ..UsageBreakdown::default()
        };
    }
    UsageBreakdown::default()
}

/// 这一次请求的缓存命中率：缓存读 Token ÷ 全部输入 Token（0-1）。
///
/// 两个前提都必须成立才给值：上游报了缓存读字段，且报了输入总量。缺任何一项
/// 都返回 `None` —— 拿「没上报」当「没命中」会让不做缓存的站点无故背 0 分。
pub fn cache_hit_rate(usage: UsageBreakdown) -> Option<f64> {
    let read = usage.cache_read?;
    let input = usage.input?;
    // 不把异常读写量截成满命中。写入未知时只检查读取上限。
    let counted = read.checked_add(usage.cache_write.unwrap_or(0))?;
    if input == 0 || counted > input {
        return None;
    }
    Some(read as f64 / input as f64)
}

/// 异常结束（EOF / 客户端断开）时下发给下游计费的用量。
///
/// 上游 newapi 在流没有正常收尾时不把缓存单独计价：整段输入（含缓存）都按普通
/// 输入价结算（它的 usage 回退到 `ResponseText2Usage`，不带缓存细分）。下游若仍按
/// 缓存读折扣价计费就会少扣（现场 sub2api 甚至按 95% 缓存读估算）。这里把缓存读写
/// 并进输入、清空缓存细分，让下游无论 sub2api / newapi 都按上游口径计费。
///
/// 输入/输出都拿不到时退回请求体估算（与 TPM 预留同一口径），至少让这次调用在
/// 下游留下记录并计费，而不是被当成"没有用量"整条丢弃。
pub fn billing_usage(usage: UsageBreakdown, input_estimate: u64) -> UsageBreakdown {
    UsageBreakdown {
        // 上游报 0 等于没报：请求体确实发出去了，一定消耗了输入。跨协议转换出来的
        // 开场占位（Anthropic 的 message_start 常带 input_tokens:0）若被当成"已知 0"，
        // 兜底估算永远不触发，下游照旧按 0 计费——正是要修的那个现象。
        input: usage
            .input
            .filter(|tokens| *tokens > 0)
            .or(Some(input_estimate).filter(|tokens| *tokens > 0)),
        output: usage.output,
        cache_read: None,
        cache_write: None,
        reasoning: usage.reasoning,
    }
}

impl StreamAccounting {
    pub fn new(protocol: Protocol) -> Self {
        Self::with_max_frame_bytes(protocol, crate::protocol::sse::MAX_FRAME_BYTES)
    }

    /// 构造带自定义单帧上限的流式记账器（媒体流与 Gemini 流使用 [`crate::protocol::sse::MEDIA_MAX_FRAME_BYTES`]）。
    pub fn with_max_frame_bytes(protocol: Protocol, max_frame_bytes: usize) -> Self {
        Self {
            protocol,
            reader: crate::protocol::sse::FrameReader::with_max_frame_bytes(max_frame_bytes),
            error: None,
            error_code: None,
            usage: UsageBreakdown::default(),
            gemini_raw: GeminiRawUsage::default(),
            total_tokens: None,
            finished: None,
            stop_signalled: false,
            message_stop: false,
            final_message_usage: false,
            message_started: false,
            saw_semantic_content: false,
            saw_policy_refusal: false,
        }
    }

    /// 按端点是否为媒体流（图片/视频）或 Gemini 协议选择合适的单帧上限。
    pub fn for_endpoint(protocol: Protocol, is_media: bool) -> Self {
        let limit = if is_media || protocol == Protocol::Gemini {
            crate::protocol::sse::MEDIA_MAX_FRAME_BYTES
        } else {
            crate::protocol::sse::MAX_FRAME_BYTES
        };
        Self::with_max_frame_bytes(protocol, limit)
    }

    /// 喂入一块**下游**字节；必须在同一块交给客户端之前调用。
    pub fn push(&mut self, chunk: &[u8]) {
        for frame in self.reader.push(chunk) {
            self.observe(&frame);
        }
        // 这里的字节是我们自己发出去的，正常不会触顶。触顶说明发射器写出了一个
        // 超大的坏帧——用量会从这一刻起统计不到，必须记下来而不是让结算静默
        // 按"没有 usage"处理（§19.4）。
        if let Some(reason) = self.reader.overflow()
            && self.error.is_none()
        {
            self.error = Some(format!("下游流出现超限帧，用量统计已中断：{reason}"));
            if self.error_code.is_none() {
                self.error_code = Some(crate::gateway::error::ErrorCode::UpstreamProtocolError);
            }
        }
    }

    /// 流结束时处理残留的半帧。
    pub fn finish(&mut self) {
        if let Some(frame) = self.reader.finish() {
            self.observe(&frame);
        }
    }

    /// 流内错误事件：这条流在语义上已经失败，即使 HTTP 头早就发出去了。
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// 流内错误事件经统一分类器映射后的稳定错误码。
    pub fn error_code(&self) -> Option<crate::gateway::error::ErrorCode> {
        self.error_code
    }

    /// TPM 结算用的完整用量；上游没有给足字段时返回 `None`，绝不估算。
    pub fn usage_tokens(&self) -> Option<u64> {
        self.total_tokens.or_else(|| {
            self.usage
                .input
                .zip(self.usage.output)
                .map(|(input, output)| input.saturating_add(output))
        })
    }

    /// Chat 转 Messages 或 Responses 时，用量可能已经到达，但没有收到正常结束信号。
    /// 仅补齐尚未交付的计数，不把中断改为成功，也不改变是否已经输出的判定。
    pub(super) fn recover_chat_finish_usage(&mut self, usage: crate::protocol::canonical::Usage) {
        self.usage = UsageBreakdown {
            input: usage.input,
            output: usage.output,
            cache_read: usage.cache_read,
            cache_write: usage.cache_write,
            reasoning: usage.reasoning,
        };
    }

    /// 输出 Token，供吞吐评分使用。
    /// 完整的 Token 细分，写进请求记录（§11.6）。
    pub fn usage_breakdown(&self) -> UsageBreakdown {
        self.usage
    }

    pub fn output_tokens(&self) -> Option<u64> {
        self.usage.output
    }

    /// 输入 Token（Anthropic 已并入缓存读写）；拿不到就是 `None`。
    pub fn input_tokens(&self) -> Option<u64> {
        self.usage.input
    }

    /// 上游有没有把这次回答**写完**（§9.3 修订）。
    ///
    /// 判据是协议自己的**终止信号**，不是"有没有出现过 usage"。这一点必须说清楚，
    /// 因为"看用量"两个方向都会骗人：
    ///
    /// - **输入侧用量出现得很早。** Anthropic 的 `message_start.message.usage` 就带
    ///   `input_tokens` 与缓存字段，那时回答一个字都没写。
    /// - **输出侧用量也不可靠。** 真实 Anthropic 的 `message_start` 里
    ///   `output_tokens` 是 `1`（占位值），此时同样什么都没写完。
    ///
    /// 所以只认终止信号：Chat 的 `finish_reason`、Anthropic 的 `stop_reason`、
    /// Responses 的 `response.completed` / `incomplete` / `failed`。三者都只在
    /// 上游真的收尾时才出现，跨协议语义一致。
    pub fn answer_completed(&self) -> bool {
        self.stop_signalled
    }

    pub(super) fn has_message_stop(&self) -> bool {
        self.message_stop
    }

    pub(super) fn has_final_message_usage(&self) -> bool {
        self.final_message_usage
    }

    /// 客户端断开后仍需等最终用量。停止前的中间计数不能结束读取或参与测速。
    pub(super) fn settled_usage(&self) -> bool {
        match self.protocol {
            Protocol::OpenAiChat | Protocol::AnthropicMessages => self.final_message_usage,
            // Responses 有时只在终态给出输出量。断开后可据此测速，不必等输入量。
            Protocol::OpenAiResponses => self
                .finished_response()
                .and_then(|r| r.pointer("/usage/output_tokens"))
                .is_some_and(serde_json::Value::is_u64),
            Protocol::Gemini => self.answer_completed() && self.output_tokens().is_some(),
        }
    }

    pub(super) fn message_started(&self) -> bool {
        self.message_started
    }

    /// 兜底识别伪 200 空完结流：收到了终止信号且上游显式上报 `output_tokens == 0`，
    /// 但整条流未产生任何语义内容、也不是合法策略拒绝。
    pub fn is_empty_completion(&self) -> bool {
        self.stop_signalled
            && !self.saw_semantic_content
            && !self.saw_policy_refusal
            && self.usage.output == Some(0)
    }

    /// 仅看终态自身携带的用量。较早事件里的累计数字可能只是中间值。
    pub(super) fn has_final_response_usage(&self) -> bool {
        let Some(usage) = self.finished_response().and_then(|r| r.get("usage")) else {
            return false;
        };
        ["input_tokens", "output_tokens"].into_iter().all(|field| {
            usage
                .get(field)
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|n| n > 0)
        })
    }

    /// Responses 的已完成或未完成对象。失败事件不能作为成功续聊的依据。
    pub fn finished_response(&self) -> Option<&serde_json::Value> {
        self.finished.as_ref()
    }

    fn observe(&mut self, frame: &crate::protocol::sse::Frame) {
        if frame.is_done_marker() || frame.data.is_empty() {
            return;
        }
        let raw = frame.data.as_bytes();
        let event = frame.event.as_deref();
        // 终止信号也必须算"有意思"：Chat 的 finish_reason 帧、Anthropic 的
        // message_stop 帧都不带 usage，漏掉它们就判定不了"上游写完了没有"
        // （§9.3 修订）。这里只做廉价的字节探测，解析失败仍然直接忽略。
        let interesting = event.is_some_and(|name| {
            name.starts_with("response.")
                || name.starts_with("interaction.")
                || name == "error"
                || name == "message_start"
                || name == "message_stop"
                || name == "image_generation.completed"
                || name == "image_edit.completed"
        }) || has(raw, b"usage")
            || has(raw, b"usageMetadata")
            || has(raw, b"\"error\"")
            || has(raw, b"\"type\":\"error\"")
            || has(raw, b"\"type\": \"error\"")
            || has(raw, b"finish_reason")
            || has(raw, b"finishReason")
            || has(raw, b"promptFeedback")
            || has(raw, b"stop_reason")
            || (self.protocol == Protocol::AnthropicMessages
                && event.is_none()
                && (has(raw, b"message_stop")
                    || (!self.message_started && has(raw, b"message_start"))))
            || has(raw, b"response.completed")
            || has(raw, b"response.incomplete")
            || has(raw, b"response.failed")
            || has(raw, b"interaction.complete")
            || has(raw, b"image_generation.completed")
            || has(raw, b"image_edit.completed");
        if !interesting && self.saw_semantic_content {
            return;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&frame.data) else {
            return;
        };
        let kind = event.or_else(|| value.get("type").and_then(serde_json::Value::as_str));
        if !self.saw_semantic_content && frame_has_semantic_content(self.protocol, kind, &value) {
            self.saw_semantic_content = true;
        }
        if !self.saw_policy_refusal && frame_has_legitimate_empty_stop(self.protocol, kind, &value)
        {
            self.saw_policy_refusal = true;
        }
        if !interesting {
            return;
        }
        let non_null_error = value
            .get("error")
            .or_else(|| {
                value
                    .as_array()
                    .and_then(|items| items.first())
                    .and_then(|item| item.get("error"))
            })
            .filter(|error| !error.is_null());
        let is_top_level_error = kind == Some("error") || non_null_error.is_some();
        if is_top_level_error {
            let message = non_null_error
                .and_then(|error| error.get("message"))
                .or_else(|| value.get("message"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("上游返回了错误事件");
            let code = crate::gateway::error::classify_stream_error(Some(&value), message);
            if self.error_code.is_none()
                || self.error_code == Some(crate::gateway::error::ErrorCode::UpstreamProtocolError)
            {
                self.error_code = Some(code);
            }
            self.error = Some(message.chars().take(200).collect());
        }
        // Responses 的失败收尾（§9.3 修订）：`response.failed` 是一次失败，不是
        // "上游把这次回答写完了"。字节早已发给下游、换不了号，但这条流必须记成
        // 失败：结算侧据此把 Completed 改判为 Failed（不计成功、写 error_code）。
        let failure = if is_top_level_error {
            None
        } else {
            responses_failure(kind, Some(&value))
        };
        if let Some(message) = failure.as_ref() {
            let code = crate::gateway::error::classify_stream_error(Some(&value), message);
            if self.error_code.is_none()
                || self.error_code == Some(crate::gateway::error::ErrorCode::UpstreamProtocolError)
            {
                self.error_code = Some(code);
            }
            self.error = Some(message.clone());
        }
        let failed = is_top_level_error || failure.is_some();
        // 先认终止信号，再吸收用量：收尾事件往往同时带上用量。错误帧绝不算正常
        // 写完，但若同帧自带 usage 仍应吸收，避免结算退回估算。
        if !failed && answers_stop_signal(self.protocol, kind, &value) {
            self.stop_signalled = true;
            if self.protocol == Protocol::AnthropicMessages && kind == Some("message_stop") {
                self.message_stop = true;
            }
        }
        // 判断是否可以提前结束时只看当前帧上报的数值。已累计的输入、输出
        // 可能来自更早的进度帧，不能因为刚看到停止原因就升级为最终用量。
        let after_stop = self.stop_signalled && self.error.is_none();
        match self.protocol {
            Protocol::OpenAiChat => {
                let complete = self.absorb_usage(&value);
                self.final_message_usage |= after_stop && complete;
            }
            Protocol::AnthropicMessages => {
                // Anthropic 的输入用量在 `message_start.message.usage`，输出用量
                // 在收尾的 `message_delta.usage`。
                if kind == Some("message_start") {
                    self.message_started = true;
                }
                let usage = match kind {
                    Some("message_start") => value
                        .get("message")
                        .and_then(|message| message.get("usage"))
                        .or_else(|| value.get("usage")),
                    _ => value.get("usage"),
                };
                if let Some(usage) = usage {
                    self.absorb_anthropic_usage(usage, kind != Some("message_start"));
                    self.final_message_usage |= after_stop
                        && kind != Some("message_start")
                        && self.usage.input.is_some_and(|n| n > 0)
                        && usage.get("output_tokens").is_some_and(|v| v.is_u64());
                }
            }
            Protocol::OpenAiResponses => {
                let response = value.get("response").unwrap_or(&value);
                if !failed
                    && matches!(
                        kind,
                        Some("response.completed" | "response.incomplete" | "response.failed")
                    )
                {
                    self.finished = Some(response.clone());
                }
                if let Some(usage) = response.get("usage").or_else(|| value.get("usage")) {
                    self.absorb_usage(usage);
                }
            }
            Protocol::Gemini => {
                let root = value
                    .as_array()
                    .and_then(|items| items.first())
                    .unwrap_or(&value);
                if let Some(meta) = root.get("usageMetadata").filter(|meta| !meta.is_null()) {
                    self.absorb_gemini_usage_metadata(meta);
                }
            }
        }
    }

    /// 吸收一帧 Gemini `usageMetadata`：先按字段合并原始计数，再统一汇总输入与输出，
    /// 供 SSE 路径与非 SSE JSON 数组流路径共享同一口径。
    pub fn absorb_gemini_usage_metadata(&mut self, meta: &serde_json::Value) {
        self.gemini_raw.merge_from(meta);
        let (parsed, total) = self.gemini_raw.to_breakdown();
        self.usage = parsed;
        self.total_tokens = total;
    }

    /// 合并 OpenAI 用量，并返回当前帧本身是否同时给出了输入与输出。
    fn absorb_usage(&mut self, container: &serde_json::Value) -> bool {
        let usage = container.get("usage").unwrap_or(container);
        let total = usage
            .get("total_tokens")
            .and_then(serde_json::Value::as_u64);
        let counts = crate::protocol::openai_chat::parse_usage(Some(usage));
        // 更新了分项却没给新合计时，不能继续用进度帧的旧合计归还额度。
        if total.is_some() || counts.input.is_some() || counts.output.is_some() {
            self.total_tokens = total;
        }
        self.usage.input = counts.input.or(self.usage.input);
        self.usage.output = counts.output.or(self.usage.output);
        if crate::protocol::reports_cache_read(usage) {
            self.usage.cache_read = counts.cache_read;
        }
        self.usage.cache_read =
            crate::protocol::checked_cache_read(self.usage.input, self.usage.cache_read);
        self.usage.reasoning = counts.reasoning.or(self.usage.reasoning);
        counts.input.is_some_and(|n| n > 0) && counts.output.is_some()
    }

    /// Anthropic 的 `usage`：缓存读写单独上报，必须并入输入侧。
    fn absorb_anthropic_usage(&mut self, usage: &serde_json::Value, final_output: bool) {
        let field = |name: &str| usage.get(name).and_then(serde_json::Value::as_u64);
        if let Some(input) = field("input_tokens") {
            let cache = field("cache_creation_input_tokens").unwrap_or(0)
                + field("cache_read_input_tokens").unwrap_or(0);
            // Anthropic 的 input_tokens 不含缓存部分；记录里要的是总数，
            // 同时缓存读写各自单独留一列（§11.6）。
            self.usage.input = Some(input.saturating_add(cache));
            self.usage.cache_read = field("cache_read_input_tokens");
            self.usage.cache_write = field("cache_creation_input_tokens");
        } else if usage
            .get("cache_read_input_tokens")
            .is_some_and(serde_json::Value::is_null)
        {
            self.usage.cache_read = None;
        }
        // message_start 的 0/1 是开场占位，不是本轮的输出用量。
        // 中途断开仍保留真实输入，但输出未知，不能退款或计算虚假的速度。
        if final_output && let Some(output) = field("output_tokens") {
            self.usage.output = Some(output);
        }
        if final_output && let Some(total) = field("total_tokens") {
            self.total_tokens = Some(total);
        }
    }
}

/// 不分配字符串的字节子串查找。
fn has(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// 这一帧是否携带可供结算确认的实质内容增量（供 `StreamAccounting` 兜底识别空完结流）。
///
/// 与首包嗅探的“不可回滚边界”分开：空占位事件（如 `content_block_start` 带空 text、
/// `response.output_item.added` 带空 message）不得提前关闭空完结兜底检查。
fn frame_has_semantic_content(
    protocol: Protocol,
    kind: Option<&str>,
    value: &serde_json::Value,
) -> bool {
    match protocol {
        Protocol::OpenAiChat => {
            matches!(
                kind,
                Some("image_generation.completed" | "image_edit.completed")
            ) || value
                .get("choices")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|choices| choices.iter().any(openai_chat_choice_has_content))
        }
        Protocol::AnthropicMessages => match kind {
            Some("content_block_start") => value
                .get("content_block")
                .is_some_and(anthropic_block_has_content),
            Some("content_block_delta") => value
                .get("delta")
                .and_then(serde_json::Value::as_object)
                .is_some_and(|delta| {
                    delta
                        .iter()
                        .any(|(field, item)| field != "type" && !is_blank(item))
                }),
            _ => false,
        },
        Protocol::OpenAiResponses => match kind {
            Some("response.output_item.added" | "response.output_item.done") => value
                .get("item")
                .is_some_and(responses_output_item_has_content),
            Some("response.content_part.added" | "response.content_part.done") => value
                .get("part")
                .and_then(serde_json::Value::as_object)
                .is_some_and(|part| {
                    part.iter().any(|(field, item)| {
                        !matches!(field.as_str(), "type" | "annotations" | "logprobs")
                            && !is_blank(item)
                    })
                }),
            Some(
                "response.output_text.delta"
                | "response.reasoning_text.delta"
                | "response.reasoning_summary_text.delta"
                | "response.refusal.delta"
                | "response.function_call_arguments.delta",
            ) => value.get("delta").is_some_and(|delta| !is_blank(delta)),
            Some("response.completed") => value
                .pointer("/response/output")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|output| output.iter().any(responses_output_item_has_content)),
            Some(
                "response.created"
                | "response.in_progress"
                | "response.queued"
                | "response.incomplete"
                | "response.failed"
                | "error",
            )
            | None => false,
            Some(_) => true,
        },
        Protocol::Gemini => {
            let root = value
                .as_array()
                .and_then(|items| items.first())
                .unwrap_or(value);
            let event_type = root
                .get("event_type")
                .or_else(|| root.get("type"))
                .and_then(serde_json::Value::as_str);
            matches!(
                event_type,
                Some("interaction.completed" | "interaction.complete" | "content.delta")
            ) || root
                .get("candidates")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|candidates| {
                    candidates.iter().any(|candidate| {
                        candidate
                            .pointer("/content/parts")
                            .and_then(serde_json::Value::as_array)
                            .is_some_and(|parts| parts.iter().any(gemini_part_is_semantic))
                    })
                })
        }
    }
}

/// 这一帧是否表示允许无正文正常完结的合法终止原因（策略拒绝或显式长度截断）。
fn frame_has_legitimate_empty_stop(
    protocol: Protocol,
    kind: Option<&str>,
    value: &serde_json::Value,
) -> bool {
    match protocol {
        Protocol::OpenAiChat => value
            .get("choices")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|choices| {
                choices.iter().any(|choice| {
                    openai_chat_finish_reason(choice)
                        .is_some_and(openai_chat_legitimate_empty_finish_reason)
                })
            }),
        Protocol::AnthropicMessages => matches!(
            value
                .pointer("/delta/stop_reason")
                .and_then(serde_json::Value::as_str),
            Some("refusal" | "max_tokens")
        ),
        Protocol::OpenAiResponses => {
            kind == Some("response.incomplete")
                || value
                    .pointer("/response/status")
                    .and_then(serde_json::Value::as_str)
                    == Some("incomplete")
        }
        Protocol::Gemini => {
            let root = value
                .as_array()
                .and_then(|items| items.first())
                .unwrap_or(value);
            root.pointer("/promptFeedback/blockReason")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|reason| !reason.is_empty())
                || root
                    .get("candidates")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|candidates| {
                        candidates.iter().any(|candidate| {
                            candidate
                                .get("finishReason")
                                .and_then(serde_json::Value::as_str)
                                .is_some_and(gemini_legitimate_empty_finish_reason)
                        })
                    })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed(protocol: Protocol, frames: &[&str]) -> Verdict {
        let mut sniffer = Sniffer::new(protocol);
        let mut last = Verdict::Pending;
        for frame in frames {
            last = sniffer.push(frame.as_bytes());
            if last != Verdict::Pending {
                return last;
            }
        }
        last
    }

    #[test]
    fn protocol_start_markers_still_allow_switching() {
        // §13.4：只收到头、空白、注释、ping 或开始标记时仍可切换。
        assert_eq!(
            feed(
                Protocol::AnthropicMessages,
                &[
                    ": ping\n\n",
                    "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                    "event: ping\ndata: {\"type\":\"ping\"}\n\n",
                ]
            ),
            Verdict::Pending
        );
    }

    #[test]
    fn the_first_text_delta_closes_the_switching_window() {
        assert_eq!(
            feed(
                Protocol::AnthropicMessages,
                &[
                    "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"你\"}}\n\n",
                ]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn an_error_before_any_content_is_switchable() {
        let verdict = feed(
            Protocol::AnthropicMessages,
            &[
                "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"overloaded\"}}\n\n",
            ],
        );
        assert_eq!(verdict, Verdict::Error("overloaded".into()));
    }

    #[test]
    fn an_openai_role_only_first_chunk_is_not_semantic() {
        // 只有 role 的首块是协议开始标记，还没有任何内容。
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &["data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n"]
            ),
            Verdict::Pending
        );
        // OpenAI 官方的首块带一个空字符串 content，同样不算内容。
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n"
                ]
            ),
            Verdict::Pending
        );
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n",
                ]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn unrecognised_shapes_commit_rather_than_being_declared_broken() {
        // 把合法流误判为"还没开始"的代价是整条流被报成 502；把噪声误判为内容
        // 的代价只是少一次切换机会。不认识的形状必须偏向放行。
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &["data: {\"object\":\"proxy.custom\",\"text\":\"hi\"}\n\n"]
            ),
            Verdict::Semantic
        );
        assert_eq!(
            feed(
                Protocol::AnthropicMessages,
                &["event: vendor_extension\ndata: {\"type\":\"vendor_extension\"}\n\n"]
            ),
            Verdict::Semantic
        );
        assert_eq!(
            feed(
                Protocol::OpenAiResponses,
                &["event: response.reasoning_summary_text.delta\ndata: {\"delta\":\"…\"}\n\n"]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn empty_choice_lists_are_heartbeats() {
        assert_eq!(
            feed(Protocol::OpenAiChat, &["data: {\"choices\":[]}\n\n"]),
            Verdict::Pending
        );
    }

    #[test]
    fn tool_call_arguments_count_as_semantic_content() {
        // 工具参数增量同样不可回滚：客户端可能已经开始渲染函数调用。
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &["data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0}]}}]}\n\n"]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn responses_start_events_are_not_semantic_but_deltas_are() {
        assert_eq!(
            feed(
                Protocol::OpenAiResponses,
                &["event: response.created\ndata: {\"type\":\"response.created\"}\n\n"]
            ),
            Verdict::Pending
        );
        assert_eq!(
            feed(
                Protocol::OpenAiResponses,
                &[
                    "event: response.created\ndata: {\"type\":\"response.created\"}\n\n",
                    "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"嗨\"}\n\n",
                ]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn first_response_id_supports_crlf_frames() {
        assert_eq!(
            first_response_id(
                b"event: response.created\r\ndata: {\"response\":{\"id\":\"resp_upstream\"}}\r\n\r\n"
            ),
            Some("resp_upstream".into())
        );
    }

    #[test]
    fn a_frame_split_across_chunks_is_still_parsed() {
        // TCP 不保证帧边界：半个事件也必须能正确拼起来。
        let mut sniffer = Sniffer::new(Protocol::AnthropicMessages);
        assert_eq!(sniffer.push(b"event: content_block"), Verdict::Pending);
        assert_eq!(sniffer.push(b"_delta\ndata: {\"delta\":"), Verdict::Pending);
        assert_eq!(sniffer.push(b"{\"text\":\"x\"}}\n\n"), Verdict::Semantic);
    }

    #[test]
    fn crlf_framing_is_handled() {
        assert_eq!(
            feed(
                Protocol::AnthropicMessages,
                &["event: content_block_delta\r\ndata: {\"delta\":{\"text\":\"x\"}}\r\n\r\n"]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn the_buffered_prefix_is_handed_to_the_client_intact() {
        let mut sniffer = Sniffer::new(Protocol::AnthropicMessages);
        let start = "event: message_start\ndata: {\"type\":\"message_start\"}\n\n";
        let delta = "event: content_block_delta\ndata: {\"delta\":{\"text\":\"x\"}}\n\n";
        sniffer.push(start.as_bytes());
        sniffer.push(delta.as_bytes());

        // 嗅探期间缓冲的字节一个都不能丢，否则客户端会收到残缺的流。
        let buffered = sniffer.take_buffer();
        assert_eq!(buffered, Bytes::from(format!("{start}{delta}")));
    }

    #[test]
    fn a_flood_of_comments_eventually_commits_instead_of_growing_forever() {
        let mut sniffer = Sniffer::new(Protocol::OpenAiChat);
        let chunk = b": keep-alive\n\n";
        let mut verdict = Verdict::Pending;
        for _ in 0..(MAX_SNIFF_BYTES / chunk.len() + 2) {
            verdict = sniffer.push(chunk);
            if verdict != Verdict::Pending {
                break;
            }
        }
        assert_eq!(verdict, Verdict::Semantic, "宁可失去切换机会也不能吃光内存");
        assert!(sniffer.buffer.len() <= MAX_SNIFF_BYTES + chunk.len());
    }

    #[test]
    fn large_responses_preamble_still_detects_pre_content_failure() {
        let mut sniffer = Sniffer::new(Protocol::OpenAiResponses);
        let instructions = "x".repeat(48 * 1024);
        let created = format!(
            "event: response.created\ndata: {{\"type\":\"response.created\",\"response\":{{\"id\":\"resp_1\",\"status\":\"in_progress\",\"instructions\":\"{instructions}\"}}}}\n\n"
        );
        let in_progress = format!(
            "event: response.in_progress\ndata: {{\"type\":\"response.in_progress\",\"response\":{{\"id\":\"resp_1\",\"status\":\"in_progress\",\"instructions\":\"{instructions}\"}}}}\n\n"
        );
        let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_1\",\"status\":\"failed\",\"error\":{\"message\":\"Audio input is not supported by this model.\"}}}\n\n";

        assert!(created.len() + in_progress.len() > 64 * 1024);
        assert_eq!(sniffer.push(created.as_bytes()), Verdict::Pending);
        assert_eq!(sniffer.push(in_progress.as_bytes()), Verdict::Pending);
        assert_eq!(
            sniffer.push(failed.as_bytes()),
            Verdict::Error("Audio input is not supported by this model.".into())
        );
    }

    #[test]
    fn keep_alive_frames_are_comments_so_they_never_commit() {
        // 心跳必须落在"还没语义内容"这一侧：否则网关会把自己的注释帧
        // 当成下游已看到内容，切换边界被自己堵死。
        let frame = keep_alive_frame();
        assert_eq!(frame.as_ref(), b": keep-alive\n\n");
        for protocol in [
            Protocol::AnthropicMessages,
            Protocol::OpenAiChat,
            Protocol::OpenAiResponses,
        ] {
            let mut sniffer = Sniffer::new(protocol);
            assert_eq!(sniffer.push(&frame), Verdict::Pending);
        }
    }

    #[test]
    fn complete_frames_are_released_while_a_partial_tail_stays_buffered() {
        // 心跳提交时的分工：收全的帧立刻交给下游，没收全的尾帧留在缓冲区里
        // 等后半段——心跳只能落在帧边界上，插进半个帧里会截断它的 data 行。
        let mut sniffer = Sniffer::new(Protocol::AnthropicMessages);
        assert_eq!(
            sniffer.push(b"event: message_start\ndata: {\"type\":\"message_start\"}\n\n"),
            Verdict::Pending
        );
        // 第二个帧只来一半：它还没结束，不能发。
        assert_eq!(
            sniffer.push(b"event: content_block_delta\ndata: {\"delta\":{\"text\":\"x\""),
            Verdict::Pending
        );
        let mut emitted = 0;
        let ready = sniffer.flush_complete_frames(&mut emitted);
        assert!(
            ready.starts_with(b"event: message_start"),
            "完整帧要发出去：{ready:?}"
        );
        assert!(
            !ready.windows(9).any(|w| w == b"content_b"),
            "没收全的尾帧不能发：{ready:?}"
        );
        // 后半段到齐：这个帧终于完整了，嗅探器这才认出它是语义内容。
        assert_eq!(
            sniffer.push(b"}}\n\n"),
            Verdict::Semantic,
            "补上后半段之后，这个帧必须被认成语义内容"
        );
    }

    #[test]
    fn the_emitted_cursor_only_moves_forward() {
        // flush_unemitted（提交）之后又回到 flush_complete_frames（心跳）时，
        // 游标不能倒退，否则同一段字节会被发第二遍。
        let mut sniffer = Sniffer::new(Protocol::AnthropicMessages);
        sniffer.push(b"event: message_start\ndata: {\"type\":\"message_start\"}\n\n");
        let mut emitted = 0;
        let _ = sniffer.flush_complete_frames(&mut emitted);
        assert_eq!(emitted, sniffer.buffer.len());
        let _ = sniffer.flush_unemitted(&mut emitted);
        assert_eq!(emitted, sniffer.buffer.len());
        let again = sniffer.flush_complete_frames(&mut emitted);
        assert!(again.is_empty(), "已经发过的字节不能再发一遍：{again:?}");
        assert_eq!(emitted, sniffer.buffer.len(), "游标不能倒退");
    }

    #[test]
    fn the_first_content_clock_keeps_only_the_first_mark() {
        let clock = first_content_clock();
        assert_eq!(first_content(&clock), None);
        mark_first_content(&clock, Duration::from_secs(30));
        mark_first_content(&clock, Duration::from_secs(99));
        assert_eq!(first_content(&clock), Some(Duration::from_secs(30)));
    }

    #[test]
    fn usage_is_read_from_either_protocol() {
        assert_eq!(
            output_tokens(&serde_json::json!({"usage": {"completion_tokens": 128}})),
            Some(128)
        );
        assert_eq!(
            output_tokens(&serde_json::json!({"usage": {"output_tokens": 64}})),
            Some(64)
        );
        assert_eq!(output_tokens(&serde_json::json!({})), None);
    }

    /// 回归：Responses 把缓存读放在 `input_tokens_details`，不是 Chat 的
    /// `prompt_tokens_details`。只认后者会让整个 Responses 协议族的缓存读
    /// 与思考 Token 在记录里恒为空。
    #[test]
    fn responses_detail_fields_are_read_not_just_chat_ones() {
        let breakdown = usage_breakdown(&serde_json::json!({
            "usage": {
                "input_tokens": 1000,
                "output_tokens": 50,
                "input_tokens_details": {"cached_tokens": 768},
                "output_tokens_details": {"reasoning_tokens": 32},
            }
        }));
        assert_eq!(breakdown.input, Some(1000));
        assert_eq!(breakdown.output, Some(50));
        assert_eq!(
            breakdown.cache_read,
            Some(768),
            "Responses 的缓存读必须被认出来"
        );
        assert_eq!(
            breakdown.reasoning,
            Some(32),
            "Responses 的思考 Token 必须被认出来"
        );

        // Responses 的 input_tokens **已经包含**缓存读，不能再加一次。
        // 它的字段名和 Anthropic 一样叫 input_tokens，但语义相反——
        // 按字段名判断会让 Responses 的命中率分母虚高、永远算不出高分。
        assert_eq!(
            cache_hit_rate(breakdown),
            Some(0.768),
            "768/1000，分母就是上游给的 input_tokens，不再补缓存"
        );

        // Chat 的形状继续照常工作，两种协议共用一个解析器。
        let chat = usage_breakdown(&serde_json::json!({
            "usage": {
                "prompt_tokens": 1000,
                "completion_tokens": 50,
                "prompt_tokens_details": {"cached_tokens": 640},
                "completion_tokens_details": {"reasoning_tokens": 16},
            }
        }));
        assert_eq!(chat.cache_read, Some(640));
        assert_eq!(chat.reasoning, Some(16));
        assert_eq!(cache_hit_rate(chat), Some(0.64), "640/1000");
    }

    #[test]
    fn chat_progress_does_not_close_the_stream_or_freeze_the_token_total() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiChat);
        accounting.push(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":1,\"total_tokens\":101}}\n\ndata: [DONE]\n\ndata: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\n");
        assert!(accounting.answer_completed());
        assert!(!accounting.settled_usage());
        assert_eq!(accounting.usage_tokens(), Some(101));
        accounting.push(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"prompt_tokens_details\":{\"cached_tokens\":64}}}\n\n");
        assert!(accounting.settled_usage());
        assert_eq!(accounting.usage_tokens(), Some(120));
        assert_eq!(accounting.usage_breakdown().cache_read, Some(64));
    }

    #[test]
    fn only_counts_in_the_responses_terminal_allow_an_early_close() {
        use serde_json::json;
        for (kind, totals, ready) in [
            (
                "response.completed",
                json!({"input_tokens":8,"output_tokens":2}),
                true,
            ),
            (
                "response.incomplete",
                json!({"input_tokens":8,"output_tokens":2}),
                true,
            ),
            ("response.completed", json!({"input_tokens":8}), false),
            (
                "response.completed",
                json!({"input_tokens":0,"output_tokens":0}),
                false,
            ),
            (
                "response.failed",
                json!({"input_tokens":8,"output_tokens":2}),
                false,
            ),
        ] {
            let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
            let initial = json!({"type":"response.in_progress","response":{"usage":{"input_tokens":8,"output_tokens":1}}});
            accounting.push(format!("data: {initial}\n\n").as_bytes());
            assert!(!accounting.has_final_response_usage());
            let end = json!({"type":kind,"response":{"usage":totals}});
            accounting.push(format!("data: {end}\n\n").as_bytes());
            assert_eq!(accounting.has_final_response_usage(), ready, "{end}");
        }
    }

    #[test]
    fn invalid_cache_updates_clear_previous_hits_but_missing_counters_do_not() {
        let initial = serde_json::json!({"prompt_tokens":8,"prompt_cache_hit_tokens":8,"prompt_cache_miss_tokens":0});
        for (counter, expected) in [
            (
                serde_json::json!({"prompt_tokens":8,"prompt_tokens_details":{"cached_tokens":9}}),
                None,
            ),
            (
                serde_json::json!({"prompt_tokens":8,"prompt_cache_hit_tokens":8,"prompt_cache_miss_tokens":1}),
                None,
            ),
            (
                serde_json::json!({"prompt_tokens":8,"prompt_cache_miss_tokens":1}),
                None,
            ),
            (
                serde_json::json!({"prompt_tokens":8,"prompt_tokens_details":{"cached_tokens":"invalid"}}),
                None,
            ),
            (serde_json::json!({"completion_tokens":20}), Some(8)),
            (serde_json::json!({"prompt_tokens":4}), None),
            (
                serde_json::json!({"prompt_tokens_details":{"cached_tokens":10}}),
                None,
            ),
            (
                serde_json::json!({"prompt_tokens":8,"prompt_cache_hit_tokens":0,"prompt_cache_miss_tokens":8}),
                Some(0),
            ),
        ] {
            let mut accounting = StreamAccounting::new(Protocol::OpenAiChat);
            let pair = [&initial, &counter].map(|usage| {
                format!(
                    "data: {}\n\n",
                    serde_json::json!({"choices":[],"usage":usage})
                )
            });
            feed_all(&mut accounting, &[&pair[0], &pair[1], "data: [DONE]\n\n"]);
            let observed = accounting.usage_breakdown();
            assert_eq!(observed.cache_read, expected);
            assert_eq!(cache_hit_rate(observed), expected.map(|v| v as f64 / 8.0));
        }
    }

    #[test]
    fn verified_prompt_cache_counter_matches_stream_and_nonstream_usage() {
        let value = serde_json::json!({"choices":[],"usage":{"prompt_tokens":4096,"prompt_cache_hit_tokens":3072,"prompt_cache_miss_tokens":1024,"completion_tokens":96}});
        let usage = usage_breakdown(&value);
        assert_eq!(usage.input, Some(4096));
        assert_eq!(usage.cache_read, Some(3072));
        assert_eq!(cache_hit_rate(usage), Some(0.75));
        let mut stream = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut stream,
            &[&format!("data: {value}\n\ndata: [DONE]\n\n")],
        );
        assert_eq!(stream.usage_breakdown(), usage);
    }

    #[test]
    fn verified_prompt_cache_counters_outside_input_never_score_as_full_hits() {
        let rate = |input, read, write| {
            cache_hit_rate(UsageBreakdown {
                input: Some(input),
                cache_read: Some(read),
                cache_write: Some(write),
                ..Default::default()
            })
        };
        assert_eq!(rate(0, 0, 0), None);
        assert_eq!(rate(4096, 4097, 0), None);
        assert_eq!(rate(4096, 4096, 1), None);
        assert_eq!(rate(u64::MAX, u64::MAX, 1), None);
        assert_eq!(rate(4096, 4096, 0), Some(1.0));
        assert_eq!(rate(4096, 0, 4096), Some(0.0));
    }

    /// 缓存命中率的**分母口径必须与分子一致**（§9.4 第五维）。
    ///
    /// 三个协议对 `input` 的定义本来就不一样：
    /// - OpenAI 的 `prompt_tokens` / `input_tokens` 已经含缓存读；
    /// - Anthropic 的 `input_tokens` **不含**缓存读写，流式侧
    ///   `absorb_anthropic_usage` 会把它加回来。
    ///
    /// 所以非流式的 `usage_breakdown` 也必须加，否则非流式 Anthropic 的
    /// 命中率分母偏小，可能高估缓存效果，甚至导致有效样本被错误排除。
    #[test]
    fn anthropic_cache_hit_uses_the_same_denominator_on_both_paths() {
        // 真实 Anthropic 形状：输入 100（不含缓存），缓存读 300、写 600。
        let body = serde_json::json!({
            "usage": {
                "input_tokens": 100,
                "output_tokens": 50,
                "cache_read_input_tokens": 300,
                "cache_creation_input_tokens": 600,
            }
        });
        let breakdown = usage_breakdown(&body);
        assert_eq!(
            breakdown.input,
            Some(1000),
            "全部输入 = 100 + 300 + 600；漏加缓存会让命中率超过 30% 的实际值"
        );
        assert_eq!(
            cache_hit_rate(breakdown),
            Some(0.3),
            "300/1000，不是 300/100"
        );

        // Anthropic 完全不上报缓存时不补任何东西：input_tokens 就是全部输入。
        // 这条挡住「把所有带 input_tokens 的都当成 Anthropic」的过度修正。
        let plain = usage_breakdown(&serde_json::json!({
            "usage": {"input_tokens": 100, "output_tokens": 5}
        }));
        assert_eq!(plain.input, Some(100));
        assert_eq!(cache_hit_rate(plain), None, "没报缓存读就没有命中率可言");

        // 流式路径：同一份 usage 走 StreamAccounting，必须得到同一个命中率。
        let mut accounting = StreamAccounting::new(Protocol::AnthropicMessages);
        feed_all(
            &mut accounting,
            &[
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"output_tokens\":1,\"cache_read_input_tokens\":300,\"cache_creation_input_tokens\":600}}}\n\n",
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":50}}\n\n",
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ],
        );
        assert_eq!(
            cache_hit_rate(accounting.usage_breakdown()),
            Some(0.3),
            "流式与非流式必须是同一个口径"
        );
    }

    fn feed_all(accounting: &mut StreamAccounting, chunks: &[&str]) {
        for chunk in chunks {
            accounting.push(chunk.as_bytes());
        }
        accounting.finish();
    }

    #[test]
    fn chat_usage_is_settled_from_the_final_chunk() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut accounting,
            &[
                "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":900,\"completion_tokens\":10,\"total_tokens\":910}}\n\n",
                "data: [DONE]\n\n",
            ],
        );
        assert_eq!(accounting.usage_tokens(), Some(910));
        assert_eq!(accounting.output_tokens(), Some(10));
        assert_eq!(accounting.error(), None);
    }

    /// `answer_completed` 只认协议的**终止信号**（§9.3 修订）。
    ///
    /// 这条钉的是"看用量"这个想当然的判据有多危险：真实 Anthropic 的
    /// `message_start` 里 `output_tokens` 是 `1`（占位值），输入用量也在那一刻
    /// 就出现。无论看输入侧还是输出侧，都会把"回答还没写"误判成"上游跑完了"。
    #[test]
    fn answer_completed_requires_a_stop_signal_not_just_usage() {
        // 真实的 Anthropic 开头帧：输入用量 + output_tokens 占位值 1。
        let start = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"output_tokens\":1,\"cache_read_input_tokens\":20}}}\n\n";
        let mut early = StreamAccounting::new(Protocol::AnthropicMessages);
        feed_all(&mut early, &[start]);
        assert_eq!(early.input_tokens(), Some(120));
        assert_eq!(early.output_tokens(), None);
        assert_eq!(early.usage_tokens(), None, "不能按开场占位退还 TPM 预留");
        assert!(
            !early.answer_completed(),
            "开头帧带 output_tokens 占位值也不算写完：上游还没吐正文"
        );

        // 收到 stop_reason 才算写完。
        feed_all(
            &mut early,
            &[
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\n",
            ],
        );
        assert!(early.answer_completed(), "收到 stop_reason 才算写完");

        // message_stop 同样算。
        let mut stopped = StreamAccounting::new(Protocol::AnthropicMessages);
        feed_all(
            &mut stopped,
            &["event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"],
        );
        assert!(stopped.answer_completed(), "message_stop 是终止信号");

        // Chat：finish_reason 才算，单纯收到 usage 不算。
        let mut chat = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut chat,
            &[
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":900,\"completion_tokens\":10}}\n\n",
            ],
        );
        assert!(
            !chat.answer_completed(),
            "只有 usage 没有 finish_reason 不算写完"
        );
        feed_all(
            &mut chat,
            &["data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"],
        );
        assert!(chat.answer_completed(), "finish_reason 是终止信号");

        // Responses：response.completed 才算。
        let mut resp = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut resp,
            &[
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r\"}}\n\n",
            ],
        );
        assert!(!resp.answer_completed(), "创建事件不算写完");
        feed_all(
            &mut resp,
            &[
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"usage\":{\"output_tokens\":2}}}\n\n",
            ],
        );
        assert!(resp.answer_completed(), "response.completed 是终止信号");
    }

    #[test]
    fn anthropic_usage_merges_start_and_delta_frames() {
        let mut accounting = StreamAccounting::new(Protocol::AnthropicMessages);
        feed_all(
            &mut accounting,
            &[
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":20}}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"x\"}}\n\n",
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":7}}\n\n",
            ],
        );
        assert_eq!(accounting.usage_tokens(), Some(127));
        assert_eq!(accounting.output_tokens(), Some(7));
    }

    /// 回归：流式 Responses 的收尾帧同样带 `input_tokens_details`，结算路径
    /// 必须把缓存读与思考 Token 落到请求记录里（§11.6）。
    #[test]
    fn responses_stream_settles_cache_and_reasoning_details() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &[
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n",
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":1000,\"output_tokens\":50,\"total_tokens\":1050,\"input_tokens_details\":{\"cached_tokens\":768},\"output_tokens_details\":{\"reasoning_tokens\":32}}}}\n\n",
            ],
        );
        let usage = accounting.usage_breakdown();
        assert_eq!(usage.input, Some(1000));
        assert_eq!(usage.output, Some(50));
        assert_eq!(
            usage.cache_read,
            Some(768),
            "流式 Responses 的缓存读必须被结算"
        );
        assert_eq!(
            usage.reasoning,
            Some(32),
            "流式 Responses 的思考 Token 必须被结算"
        );
    }

    #[test]
    fn responses_completion_keeps_the_final_object_and_usage() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &[
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n",
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[{\"type\":\"message\"}],\"usage\":{\"input_tokens\":5,\"output_tokens\":6,\"total_tokens\":11}}}\n\n",
            ],
        );
        assert_eq!(accounting.usage_tokens(), Some(11));
        assert_eq!(accounting.output_tokens(), Some(6));
        let finished = accounting.finished_response().expect("最终响应对象");
        assert_eq!(finished["status"], "completed");
        assert_eq!(finished["output"][0]["type"], "message");
    }

    #[test]
    fn frames_split_across_network_chunks_are_still_settled() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiChat);
        accounting.push(b"data: {\"choices\":[],\"usage\":{\"prompt_tok");
        accounting.push(b"ens\":3,\"completion_tokens\":4,\"total_tokens\":7}}\n\n");
        accounting.finish();
        assert_eq!(accounting.usage_tokens(), Some(7));
    }

    #[test]
    fn a_stream_error_event_marks_the_stream_failed() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &["event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"boom\"}}\n\n"],
        );
        assert_eq!(accounting.error(), Some("boom"));
        assert_eq!(accounting.usage_tokens(), None, "失败流不编造用量");
    }

    /// 现场回归（可达鸭的 gpt-6.1-sol）：上游等到最后才回 `response.failed`，
    /// 此前一个语义块都没有。旧逻辑把它判成"已经有语义内容"，于是既不换号、
    /// 也不计失败，坏答案被原样端给下游。
    #[test]
    fn a_failed_response_before_any_content_is_switchable() {
        let verdict = feed(
            Protocol::OpenAiResponses,
            &[
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n",
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_1\",\"status\":\"failed\",\"error\":{\"code\":\"server_error\",\"message\":\"上游超时\"}}}\n\n",
            ],
        );
        assert_eq!(verdict, Verdict::Error("上游超时".into()));
    }

    /// 已经在写正文之后才失败：换不了号，但这条流必须记成失败，否则这笔会被
    /// 记成一次成功、账号永远扣不到分。
    #[test]
    fn a_failed_response_after_content_is_recorded_as_a_fault() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &[
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_1\",\"status\":\"failed\",\"error\":{\"message\":\"boom\"}}}\n\n",
            ],
        );
        assert_eq!(accounting.error(), Some("boom"));
        assert!(
            !accounting.answer_completed(),
            "失败的回答不算写完，否则这笔会被记成成功"
        );
        assert_eq!(accounting.finished_response(), None);
    }

    /// 没有具体文案时用固定兜底，绝不把整帧 JSON 端出去。
    #[test]
    fn a_bare_failed_response_still_yields_a_readable_reason() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &[
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\"}}\n\n",
            ],
        );
        assert_eq!(accounting.error(), Some("上游返回了失败响应"));
    }

    /// 回归：正常的 `response.completed` 不能被这次修订影响。
    #[test]
    fn a_completed_response_still_counts_as_completed() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &[
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":4,\"total_tokens\":7}}}\n\n",
            ],
        );
        assert_eq!(accounting.error(), None);
        assert!(accounting.answer_completed());
        assert!(accounting.finished_response().is_some());
        assert_eq!(accounting.usage_tokens(), Some(7));
    }

    /// 异常结束的计费用量：缓存读写并进输入、清空缓存细分，与上游 newapi 口径一致。
    #[test]
    fn billing_usage_merges_cache_into_input() {
        let reported = UsageBreakdown {
            input: Some(1000),
            output: Some(50),
            cache_read: Some(768),
            cache_write: Some(100),
            reasoning: Some(32),
        };
        let billed = billing_usage(reported, 999);
        assert_eq!(billed.input, Some(1000), "输入总量不变（本就含缓存）");
        assert_eq!(billed.output, Some(50));
        assert_eq!(billed.cache_read, None, "缓存读不再单独计价");
        assert_eq!(billed.cache_write, None);
        assert_eq!(billed.reasoning, Some(32), "思考 Token 保留");
    }

    /// 上游一个用量字段都没报时，退回请求体估算，至少让下游留下记录并计费。
    #[test]
    fn billing_usage_falls_back_to_estimate_when_upstream_silent() {
        let billed = billing_usage(UsageBreakdown::default(), 5000);
        assert_eq!(billed.input, Some(5000));
        assert_eq!(billed.output, None, "输出未知绝不编造");
        assert_eq!(billed.cache_read, None);
        // 估算为 0（空请求体）时不伪造输入。
        assert_eq!(billing_usage(UsageBreakdown::default(), 0).input, None);
        // 上游报 0 等于没报：必须退回估算，否则下游按 0 计费。
        let zero = UsageBreakdown {
            input: Some(0),
            ..UsageBreakdown::default()
        };
        assert_eq!(billing_usage(zero, 5000).input, Some(5000));
    }

    /// `response.incomplete` 是"没写完就收尾"，不是失败：上游确实把这次回答
    /// 结束了（例如打到 max_output_tokens），不能据此熔断账号。
    #[test]
    fn an_incomplete_response_is_not_a_failure() {
        let mut accounting = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut accounting,
            &[
                "event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_1\",\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"}}}\n\n",
            ],
        );
        assert_eq!(accounting.error(), None);
        assert!(accounting.answer_completed());
    }

    /// 回归：`"error": null` 不是错误，嗅探与流式记账都不得误判失败或丢弃 usage。
    #[test]
    fn null_error_field_is_not_treated_as_stream_failure() {
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"id\":\"c1\",\"error\":null,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n",
                ]
            ),
            Verdict::Semantic
        );

        let mut accounting = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut accounting,
            &[
                "data: {\"id\":\"c1\",\"error\":null,\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"id\":\"c1\",\"error\":null,\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"total_tokens\":120}}\n\n",
            ],
        );
        assert_eq!(accounting.error(), None, "\"error\":null 不得判为流失败");
        assert!(accounting.answer_completed());
        assert_eq!(accounting.input_tokens(), Some(100));
        assert_eq!(accounting.output_tokens(), Some(20));
    }

    /// 回归：错误帧同帧自带 usage 时，记录错误但不丢弃已上报的真实用量。
    #[test]
    fn top_level_error_frame_still_absorbs_usage() {
        let mut chat = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut chat,
            &[
                "data: {\"error\":{\"message\":\"interrupted\"},\"usage\":{\"prompt_tokens\":888,\"completion_tokens\":42,\"total_tokens\":930}}\n\n",
            ],
        );
        assert_eq!(chat.error(), Some("interrupted"));
        assert!(!chat.answer_completed());
        assert_eq!(chat.input_tokens(), Some(888));
        assert_eq!(chat.output_tokens(), Some(42));

        let mut resp = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut resp,
            &[
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"boom\"},\"usage\":{\"input_tokens\":500,\"output_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":300}}}\n\n",
            ],
        );
        assert_eq!(resp.error(), Some("boom"));
        assert!(!resp.answer_completed());
        assert_eq!(resp.input_tokens(), Some(500));
        assert_eq!(resp.output_tokens(), Some(12));
        assert_eq!(resp.usage_breakdown().cache_read, Some(300));
    }

    #[test]
    fn streaming_image_completion_and_4mib_frame_mark_answer_completed() {
        let b64 = "B".repeat(4 * 1024 * 1024);
        let gen_frame = format!(
            "event: image_generation.completed\ndata: {{\"type\":\"image_generation.completed\",\"b64_json\":\"{b64}\",\"usage\":{{\"input_tokens\":40,\"output_tokens\":1056,\"total_tokens\":1096}}}}\n\n"
        );
        let mut img_gen = StreamAccounting::for_endpoint(Protocol::OpenAiChat, true);
        for chunk in gen_frame.as_bytes().chunks(512 * 1024) {
            img_gen.push(chunk);
        }
        img_gen.finish();
        assert_eq!(img_gen.error(), None, "4 MiB 生图帧不应触发帧溢出");
        assert!(
            img_gen.answer_completed(),
            "image_generation.completed 必须标记完成"
        );
        assert_eq!(img_gen.input_tokens(), Some(40));
        assert_eq!(img_gen.output_tokens(), Some(1056));
        assert_eq!(img_gen.usage_tokens(), Some(1096));

        // image_edit.completed 无 usage 时也必须标记 answer_completed。
        let mut edit = StreamAccounting::for_endpoint(Protocol::OpenAiChat, true);
        feed_all(
            &mut edit,
            &[
                "event: image_edit.completed\ndata: {\"type\":\"image_edit.completed\",\"b64_json\":\"QUJD\"}\n\n",
            ],
        );
        assert_eq!(edit.error(), None);
        assert!(
            edit.answer_completed(),
            "image_edit.completed 无 usage 也必须标记完成"
        );
    }

    #[test]
    fn gemini_sniffer_and_usage_metadata_accounting() {
        // Empty / keepalive / empty text parts => Pending
        assert_eq!(
            feed(
                Protocol::Gemini,
                &[
                    ": keep-alive\n\n",
                    "data: {\"candidates\":[]}\n\n",
                    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"\"}]}}]}\n\n",
                ]
            ),
            Verdict::Pending
        );

        // Text, functionCall, inlineData, inline_data, thought, policy finishReason, promptFeedback.blockReason => Semantic
        for frame in [
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello\"}]}}]}\n\n",
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"f\",\"args\":{}}}]}}]}\n\n",
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"inlineData\":{\"mimeType\":\"image/png\",\"data\":\"AAAA\"}}]}}]}\n\n",
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"inline_data\":{\"mime_type\":\"image/png\",\"data\":\"AAAA\"}}]}}]}\n\n",
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"hmm\"}]}}]}\n\n",
            "data: {\"candidates\":[{\"finishReason\":\"SAFETY\"}]}\n\n",
            "data: {\"promptFeedback\":{\"blockReason\":\"SAFETY\"}}\n\n",
        ] {
            assert_eq!(
                feed(Protocol::Gemini, &[frame]),
                Verdict::Semantic,
                "应识别为语义帧：{frame}"
            );
        }

        // Bare empty finishReason: STOP without any semantic parts stays Pending
        // (supports multi-candidate streams; EOF triggers switchable UpstreamProtocolError)
        assert_eq!(
            feed(
                Protocol::Gemini,
                &["data: {\"candidates\":[{\"finishReason\":\"STOP\"}]}\n\n"]
            ),
            Verdict::Pending
        );
        // Legitimate MAX_TOKENS truncation is allowed through as Semantic
        assert_eq!(
            feed(
                Protocol::Gemini,
                &["data: {\"candidates\":[{\"finishReason\":\"MAX_TOKENS\"}]}\n\n"]
            ),
            Verdict::Semantic
        );

        // Object and array-wrapped errors => Error
        assert_eq!(
            feed(
                Protocol::Gemini,
                &[
                    "data: {\"error\":{\"code\":429,\"message\":\"quota exceeded\",\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n"
                ]
            ),
            Verdict::Error("quota exceeded".into())
        );
        assert_eq!(
            feed(
                Protocol::Gemini,
                &[
                    "data: [{\"error\":{\"code\":503,\"message\":\"overloaded\",\"status\":\"UNAVAILABLE\"}}]\n\n"
                ]
            ),
            Verdict::Error("overloaded".into())
        );

        // StreamAccounting: full usageMetadata + finishReason + toolUsePromptTokenCount
        let mut acc = StreamAccounting::for_endpoint(Protocol::Gemini, false);
        feed_all(
            &mut acc,
            &[
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"plan\"}]}}]}\n\n",
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"answer\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":200,\"toolUsePromptTokenCount\":30,\"cachedContentTokenCount\":120,\"candidatesTokenCount\":50,\"thoughtsTokenCount\":40,\"totalTokenCount\":320}}\n\n",
            ],
        );
        assert_eq!(acc.error(), None);
        assert!(acc.answer_completed());
        assert_eq!(acc.input_tokens(), Some(230));
        assert_eq!(acc.output_tokens(), Some(90));
        assert_eq!(acc.usage_breakdown().reasoning, Some(40));
        assert_eq!(acc.usage_breakdown().cache_read, Some(120));
        assert_eq!(acc.usage_tokens(), Some(320));

        // promptFeedback.blockReason also counts as stop signal
        let mut blocked = StreamAccounting::new(Protocol::Gemini);
        feed_all(
            &mut blocked,
            &[
                "data: {\"promptFeedback\":{\"blockReason\":\"SAFETY\"},\"usageMetadata\":{\"promptTokenCount\":10,\"totalTokenCount\":10}}\n\n",
            ],
        );
        assert!(blocked.answer_completed());
        assert_eq!(blocked.input_tokens(), Some(10));

        // Upstream proxy that already merged thoughts into candidatesTokenCount does not double-count
        let merged = usage_breakdown(&serde_json::json!({
            "usageMetadata": {
                "promptTokenCount": 100,
                "candidatesTokenCount": 50,
                "thoughtsTokenCount": 20,
                "totalTokenCount": 150
            }
        }));
        assert_eq!(merged.input, Some(100));
        assert_eq!(merged.output, Some(50));
        assert_eq!(merged.reasoning, Some(20));
    }

    #[test]
    fn non_chat_json_usage_extraction_covers_count_tokens_rerank_and_audio() {
        // 1) Anthropic /v1/messages/count_tokens & OpenAI /v1/responses/input_tokens
        let count = serde_json::json!({"input_tokens": 42});
        assert_eq!(usage_breakdown(&count).input, Some(42));
        assert_eq!(usage_tokens(&count), Some(42));

        // 2) Gemini :countTokens
        let gcount = serde_json::json!({"totalTokens": 77, "cachedContentTokenCount": 20});
        assert_eq!(usage_breakdown(&gcount).input, Some(77));
        assert_eq!(usage_breakdown(&gcount).cache_read, Some(20));
        assert_eq!(usage_tokens(&gcount), Some(77));

        // 3) Rerank meta.tokens.input_tokens
        let rerank_tokens = serde_json::json!({
            "results": [],
            "meta": {"tokens": {"input_tokens": 256, "output_tokens": 0}}
        });
        assert_eq!(usage_breakdown(&rerank_tokens).input, Some(256));
        assert_eq!(usage_tokens(&rerank_tokens), Some(256));

        // 4) Rerank meta.billed_units
        let rerank_billed = serde_json::json!({
            "results": [],
            "meta": {"billed_units": {"search_units": 3}}
        });
        assert_eq!(usage_breakdown(&rerank_billed).input, Some(3));
        assert_eq!(usage_tokens(&rerank_billed), Some(3));

        // 5) Rerank usage.total_tokens
        let rerank_usage = serde_json::json!({
            "results": [],
            "usage": {"total_tokens": 512}
        });
        assert_eq!(usage_breakdown(&rerank_usage).input, Some(512));
        assert_eq!(usage_tokens(&rerank_usage), Some(512));

        // 6) Audio token usage (gpt-4o-transcribe)
        let audio_tokens = serde_json::json!({
            "text": "hello",
            "usage": {"type": "tokens", "input_tokens": 120, "output_tokens": 15, "total_tokens": 135}
        });
        assert_eq!(usage_breakdown(&audio_tokens).input, Some(120));
        assert_eq!(usage_breakdown(&audio_tokens).output, Some(15));
        assert_eq!(usage_tokens(&audio_tokens), Some(135));

        // 7) Audio duration usage (whisper-1 usage.seconds)
        let audio_secs = serde_json::json!({
            "text": "hello",
            "usage": {"type": "duration", "seconds": 12.4}
        });
        assert_eq!(audio_usage_seconds(&audio_secs), Some(12.4));
        assert_eq!(usage_breakdown(&audio_secs).input, Some(13));
        assert_eq!(usage_breakdown(&audio_secs).output, None);
        assert_eq!(usage_tokens(&audio_secs), Some(13));

        // 8) usageMetadata: null 不得屏蔽同响应中的 usage 字段
        let null_meta = serde_json::json!({
            "usageMetadata": null,
            "usage": {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20}
        });
        assert_eq!(usage_breakdown(&null_meta).input, Some(12));
        assert_eq!(usage_breakdown(&null_meta).output, Some(8));
        assert_eq!(usage_tokens(&null_meta), Some(20));

        // 9) Gemini 跨帧分字段合并原始计数后再计算输入与输出
        let mut acc = StreamAccounting::new(Protocol::Gemini);
        acc.push(
            b"data: {\"usageMetadata\":{\"promptTokenCount\":100,\"candidatesTokenCount\":50}}\n\n",
        );
        acc.push(b"data: {\"usageMetadata\":{\"toolUsePromptTokenCount\":10,\"thoughtsTokenCount\":20,\"totalTokenCount\":180}}\n\n");
        acc.finish();
        assert_eq!(acc.input_tokens(), Some(110));
        assert_eq!(acc.output_tokens(), Some(70));
        assert_eq!(acc.usage_breakdown().reasoning, Some(20));
        assert_eq!(acc.usage_tokens(), Some(180));
    }

    /// 现场回归：上游中转把底层流错误吞成
    /// HTTP 200 + role 首块 + 空 delta `finish_reason: "stop"` + 0 usage + `[DONE]`。
    /// 嗅探器不得把它当成语义内容放行，必须判错触发自动切号。
    #[test]
    fn empty_completed_streams_are_rejected_across_protocols() {
        // 1) OpenAI Chat：空 finish_reason: "stop" / delta: null 保持 Pending，直到 [DONE] 判错
        for frames in [
            vec![
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ],
            vec![
                "data: {\"choices\":[{\"index\":0,\"delta\":null,\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ],
            vec![
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ],
        ] {
            assert_eq!(
                feed(Protocol::OpenAiChat, &frames),
                Verdict::Error("上游流式响应在产生内容前就结束".into()),
                "空完结 OpenAI Chat 流到达 [DONE] 必须触发切号：{frames:?}"
            );
        }

        // OpenAI Chat 多候选（n > 1）：index=0 先空结束不得阻断后续 index=1 的正文
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: {\"choices\":[{\"index\":1,\"delta\":{\"content\":\"second choice\"},\"finish_reason\":null}]}\n\n",
                ]
            ),
            Verdict::Semantic
        );

        // OpenAI Chat：finish_reason 为空字符串（部分 Go 代理未 omitempty）不算结束，继续等待
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":\"\"}]}\n\n",
                ]
            ),
            Verdict::Pending
        );

        // OpenAI Chat：同帧带实质内容和 finish_reason 必须正常放行
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                ]
            ),
            Verdict::Semantic
        );

        // OpenAI Chat：content_filter 与 length 截断均正常放行
        for reason in ["content_filter", "length"] {
            assert_eq!(
                feed(
                    Protocol::OpenAiChat,
                    &[&format!(
                        "data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"{reason}\"}}]}}\n\n"
                    )]
                ),
                Verdict::Semantic
            );
        }

        // OpenAI Chat：finish_reason: "error" 立即判错
        assert_eq!(
            feed(
                Protocol::OpenAiChat,
                &[
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"error\"}]}\n\n",
                ]
            ),
            Verdict::Error("上游流式响应以错误终止".into())
        );

        // 2) Anthropic：message_start -> message_delta(end_turn) -> message_stop 无内容块判错
        assert_eq!(
            feed(
                Protocol::AnthropicMessages,
                &[
                    "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
                ]
            ),
            Verdict::Error("上游流式响应在产生内容前就结束".into())
        );
        // Anthropic：合法策略拒绝 refusal 正常放行
        assert_eq!(
            feed(
                Protocol::AnthropicMessages,
                &[
                    "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"refusal\"}}\n\n",
                ]
            ),
            Verdict::Semantic
        );

        // 3) OpenAI Responses：response.completed 带空 output 或空占位 message 判错，含实质正文放行
        assert_eq!(
            feed(
                Protocol::OpenAiResponses,
                &[
                    "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n",
                    "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[]}}\n\n",
                ]
            ),
            Verdict::Error("上游流式响应在产生内容前就结束".into())
        );
        assert_eq!(
            feed(
                Protocol::OpenAiResponses,
                &[
                    "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[]}]}}\n\n",
                ]
            ),
            Verdict::Error("上游流式响应在产生内容前就结束".into())
        );
        assert_eq!(
            feed(
                Protocol::OpenAiResponses,
                &[
                    "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n",
                ]
            ),
            Verdict::Semantic
        );
    }

    #[test]
    fn stream_accounting_flags_zero_output_empty_completions_only() {
        // 典型伪 200 空完结流：无内容 + finish_reason: stop + usage {0, 0}
        let mut empty = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut empty,
            &[
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":0,\"total_tokens\":0}}\n\n",
                "data: [DONE]\n\n",
            ],
        );
        assert!(empty.answer_completed());
        assert!(empty.is_empty_completion());

        // 有实际正文增量时即使上报 0 token 也不误判
        let mut with_text = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut with_text,
            &[
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":0,\"total_tokens\":10}}\n\n",
            ],
        );
        assert!(!with_text.is_empty_completion());

        // 合法 content_filter / length 截断不误判
        let mut filtered = StreamAccounting::new(Protocol::OpenAiChat);
        feed_all(
            &mut filtered,
            &[
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":0,\"total_tokens\":10}}\n\n",
            ],
        );
        assert!(!filtered.is_empty_completion());

        // 合法 response.incomplete (max_output_tokens) + 0 输出不得误判为空完成故障
        let mut incomplete = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut incomplete,
            &[
                "event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"r1\",\"status\":\"incomplete\",\"output\":[],\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"input_tokens\":50,\"output_tokens\":0}}}\n\n",
            ],
        );
        assert!(incomplete.answer_completed());
        assert!(!incomplete.is_empty_completion());

        // 空占位事件（Anthropic 空 text block / Responses 空 message item）不得关闭空完结兜底
        let mut empty_anth = StreamAccounting::new(Protocol::AnthropicMessages);
        feed_all(
            &mut empty_anth,
            &[
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10}}}\n\n",
                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":0}}\n\n",
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ],
        );
        assert!(empty_anth.is_empty_completion());

        let mut empty_resp = StreamAccounting::new(Protocol::OpenAiResponses);
        feed_all(
            &mut empty_resp,
            &[
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n",
                "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"message\",\"content\":[]}}\n\n",
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}\n\n",
            ],
        );
        assert!(empty_resp.is_empty_completion());
    }

    #[test]
    fn non_streaming_empty_completion_body_detection() {
        use crate::upstream::Endpoint;

        assert!(empty_completion_body_reason(
            Endpoint::ChatCompletions,
            &serde_json::json!({
                "choices": [{"index": 0, "message": {"role": "assistant", "content": ""}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            })
        )
        .is_some());

        assert!(empty_completion_body_reason(
            Endpoint::ChatCompletions,
            &serde_json::json!({
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}]
            })
        )
        .is_none());

        assert!(empty_completion_body_reason(
            Endpoint::ChatCompletions,
            &serde_json::json!({
                "choices": [{"index": 0, "message": {"role": "assistant", "content": null, "tool_calls": [{"id": "call_1"}]}, "finish_reason": "tool_calls"}]
            })
        )
        .is_none());

        assert!(empty_completion_body_reason(
            Endpoint::ChatCompletions,
            &serde_json::json!({
                "choices": [{"index": 0, "message": {"role": "assistant", "content": ""}, "finish_reason": "content_filter"}]
            })
        )
        .is_none());

        assert!(
            empty_completion_body_reason(
                Endpoint::GeminiGenerateContent,
                &serde_json::json!({
                    "candidates": [{"finishReason": "STOP"}]
                })
            )
            .is_some()
        );

        assert!(
            empty_completion_body_reason(
                Endpoint::GeminiGenerateContent,
                &serde_json::json!({
                    "candidates": [{"finishReason": "SAFETY"}]
                })
            )
            .is_none()
        );

        assert!(
            empty_completion_body_reason(
                Endpoint::Messages,
                &serde_json::json!({
                    "content": [],
                    "stop_reason": "end_turn"
                })
            )
            .is_some()
        );

        assert!(
            empty_completion_body_reason(
                Endpoint::Messages,
                &serde_json::json!({
                    "content": [{"type": "text", "text": ""}],
                    "stop_reason": "end_turn"
                })
            )
            .is_some()
        );

        assert!(
            empty_completion_body_reason(
                Endpoint::Messages,
                &serde_json::json!({
                    "content": [{"type": "text", "text": "ok"}],
                    "stop_reason": "end_turn"
                })
            )
            .is_none()
        );

        assert!(
            empty_completion_body_reason(
                Endpoint::ChatCompletions,
                &serde_json::json!({
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": ""}, "finish_reason": "length"}]
                })
            )
            .is_none()
        );

        assert!(
            empty_completion_body_reason(
                Endpoint::Responses,
                &serde_json::json!({
                    "status": "completed",
                    "output": []
                })
            )
            .is_some()
        );
    }

    #[test]
    fn stream_accounting_classifies_error_codes() {
        use crate::gateway::error::ErrorCode;

        let cases = [
            (
                Protocol::OpenAiResponses,
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"cyber_policy\",\"message\":\"blocked\"}}}\n\n",
                ErrorCode::CyberPolicy,
            ),
            (
                Protocol::OpenAiResponses,
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"message\":\"This content was flagged for possible cybersecurity risk.\"}}}\n\n",
                ErrorCode::CyberPolicy,
            ),
            (
                Protocol::OpenAiResponses,
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"message\":\"Your input exceeds the context window of this model. Please adjust your input and try again.\"}}}\n\n",
                ErrorCode::ContextLengthExceeded,
            ),
            (
                Protocol::OpenAiResponses,
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"message\":\"Encrypted function output content could not be decrypted or decoded.\"}}}\n\n",
                ErrorCode::SessionUnroutable,
            ),
            (
                Protocol::OpenAiChat,
                "data: {\"error\":{\"code\":\"content_filter\",\"message\":\"blocked by policy\"}}\n\n",
                ErrorCode::ContentFiltered,
            ),
            (
                Protocol::OpenAiChat,
                "data: {\"error\":{\"type\":\"rate_limit_error\",\"message\":\"Upstream rate limit exceeded\"}}\n\n",
                ErrorCode::RateLimited,
            ),
            (
                Protocol::OpenAiResponses,
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"vendor_unknown\",\"message\":\"something broke\"}}}\n\n",
                ErrorCode::UpstreamProtocolError,
            ),
        ];

        for (protocol, sse, expected) in cases {
            let mut accounting = StreamAccounting::new(protocol);
            accounting.push(sse.as_bytes());
            accounting.finish();
            assert_eq!(accounting.error_code(), Some(expected), "{sse}");
        }
    }
}
