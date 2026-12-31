//! Responses 状态链与网关响应 ID（§15.1、§15.2）。
//!
//! 上游 A 生成的响应 ID，上游 B 一概不认识；客户端拿着 `previous_response_id`
//! 再来时，如果调度换了个号，唯一无损的办法是 Akhub 自己保存可重放状态。
//! 所以对外 ID 是网关的（`resp_akh_*`），本地保存"网关 ID → 上游 ID/账号/
//! 端点"的定位映射，以及 store 未关闭时的加密可重放正文。
//!
//! 三种保存模式：
//! 1. `store` 未设或为 true 且保留期 > 0：保存正文，可跨上游重建。
//! 2. `store: false`：只保存最小定位映射，原生上游仍可续链。
//! 3. 保留期为 0：不存正文，最小映射保留 24 小时，只能在原生上游续链。

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::domain::Protocol;
use crate::gateway::error::{ErrorCode, GatewayError};
use crate::protocol::canonical::Request;
use crate::storage::store::ResponseStateRow;

/// 网关响应 ID 的前缀，与上游 ID 划清界限（§15.1）。
const GATEWAY_PREFIX: &str = "resp_akh_";

/// 入口是 Responses 时解析请求里的状态链引用。
///
/// 引用一律是网关 ID；上游 ID 不在映射里时按过期处理，绝不把缺失历史的
/// 请求当作新对话发送（§15.2）。
pub fn referenced_state(body: &Value) -> Option<&str> {
    body.get("previous_response_id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .or_else(|| {
            body.get("conversation")
                .and_then(|c| c.as_str().or_else(|| c.get("id").and_then(Value::as_str)))
                .filter(|id| !id.trim().is_empty())
        })
}

/// 按请求参数决定这次响应的可重放正文是否要保存。
pub fn should_store(body: &Value, retention_days: u32) -> bool {
    if retention_days == 0 {
        return false;
    }
    matches!(body.get("store"), None | Some(Value::Bool(true)))
}

/// 生成网关响应 ID。
pub fn gateway_id() -> String {
    format!("{GATEWAY_PREFIX}{}", ulid::Ulid::generate())
}

/// 客户端引用了一个我们不认识或已过期的 ID。
pub fn expired_error(protocol: Protocol, id: &str) -> GatewayError {
    GatewayError::new(
        ErrorCode::ResponseStateExpired,
        format!("响应状态 {id} 不存在或已过期，无法继续会话"),
    )
    .with_protocol(protocol)
}

/// 查询一次引用：命中返回记录，未命中或已过期返回错误。
pub async fn lookup(
    state: &crate::app::SharedState,
    group_id: &str,
    reference: &str,
    protocol: Protocol,
) -> Result<Arc<ResponseStateRow>, GatewayError> {
    // 托管请求的公开 ID 与内部普通响应的 ID 不同。仍以公开 ID 返回错误。
    let managed;
    let state_id = if crate::gateway::background::is_managed(reference) {
        managed = state
            .store
            .managed_response_id(reference, group_id)
            .await
            .map_err(AdminInternal)?
            .filter(|id| id.starts_with(GATEWAY_PREFIX))
            .ok_or_else(|| expired_error(protocol, reference))?;
        managed.as_str()
    } else {
        reference
    };
    let record = match pending_state(group_id, state_id) {
        Some(row) => Some(row),
        None => state
            .store
            .response_state(state_id, group_id)
            .await
            .map_err(AdminInternal)?
            .map(Arc::new),
    };
    let now = crate::storage::now_unix();
    match record {
        Some(row) if row.expires_at >= now => Ok(row),
        _ => Err(expired_error(protocol, reference)),
    }
}

/// 把 `previous_response_id` / `conversation` 替换成上游的真 ID（原生续链）。
///
/// 网关 ID 绝不下发到上游：上游不认识它，而它本身就是我们内部状态的地址。
pub fn rewrite_reference(body: &mut Value, upstream_id: &str) {
    if let Some(object) = body.as_object_mut() {
        if object.contains_key("previous_response_id") {
            object.insert("previous_response_id".into(), json!(upstream_id));
        }
        if let Some(conversation) = object.get_mut("conversation") {
            match conversation {
                Value::String(_) => {
                    object.insert("conversation".into(), json!(upstream_id));
                }
                Value::Object(map) => {
                    map.insert("id".into(), json!(upstream_id));
                }
                _ => {}
            }
        }
    }
}

/// 用保存的可重放正文重建一次请求的输入历史（§15.2 跨上游重建）。
///
/// 保存的正文是**入口协议**的完整请求体（去掉引用）。换上游时用它解析出
/// 中间格式，再发射到目标协议；同一协议时直接原样返回。
pub fn rebuild_body(
    mut stored: Value,
    entry_protocol: Protocol,
    target_protocol: Protocol,
    model: &str,
) -> Result<Value, String> {
    // 查询回放用的最终响应对象绝不是请求的一部分，重建时必须先剥掉。
    strip_saved_fields(&mut stored);
    let mut request: Request =
        crate::protocol::parse_request(entry_protocol, &stored).map_err(|e| e.to_string())?;
    // 历史属于旧请求；模型、流式开关与参数以本次请求为准的部分在调用方合并。
    request.model = model.to_string();

    if entry_protocol == target_protocol {
        let mut body = stored;
        if let Some(object) = body.as_object_mut() {
            object.insert("model".into(), json!(model));
        }
        return Ok(body);
    }

    let emitted =
        crate::protocol::emit_request(target_protocol, &request).map_err(|e| e.to_string())?;
    Ok(emitted.body)
}

/// 查询回放用的最终响应对象在密封正文里的保留键（§15.1、§15.3）。
///
/// 它只服务于 `GET /v1/responses/{id}`：让查询返回真实的输出项、usage 与状态，
/// 而不是从请求体拼一个"看起来像响应"的对象。续链重建前必须剥掉。
pub const REPLAY_RESPONSE_KEY: &str = "__akhub_response";

/// 历史完整性的标记只跟本次网关生成的响应 ID 配套。旧记录可能保存了
/// 客户端自带的任意字段，不能仅凭某一顶层键存在或为 true 就允许重建。
const HISTORY_FOR_KEY: &str = "__akhub_history_for";

fn strip_saved_fields(body: &mut Value) {
    if let Some(object) = body.as_object_mut() {
        object.remove(REPLAY_RESPONSE_KEY);
        object.remove(HISTORY_FOR_KEY);
    }
}

/// 保存的是 Responses 入口的输入、输出与本轮最终对象。按引用序列化，
/// 不先复制整棵 JSON。写到上限就停止，超大请求仅保留原生定位映射。
#[derive(Default)]
struct StateBuffer<const CAP: usize>(Vec<u8>);

impl<const CAP: usize> std::io::Write for StateBuffer<CAP> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > CAP - self.0.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// 托管任务的结果独立保存。明文不能超过读取上限，密封后不能超过列的写入上限。
pub(super) fn seal_task_output(
    cipher: &crate::security::Cipher,
    output: &Value,
) -> Result<Vec<u8>, &'static str> {
    let mut buffer =
        StateBuffer::<{ crate::storage::store::MAX_RESPONSE_STATE_BODY * 2 }>::default();
    serde_json::to_writer(&mut buffer, output).map_err(|_| "output_too_large")?;
    let bytes = seal_response_body(cipher, &buffer.0).map_err(|_| "output_seal_failed")?;
    if bytes.len() > crate::storage::store::MAX_RESPONSE_STATE_BODY {
        return Err("output_too_large");
    }
    Ok(bytes)
}

/// 将本轮输出直接接在输入序列后，保留工具调用和并行结果的原始次序。
struct History<'a>(&'a [Value], &'a [Value]);

impl serde::Serialize for History<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().chain(self.1))
    }
}

/// 字符串字节总量是 JSON 序列化大小的下界。对长上下文和大图片先读长度，
/// 已经超限时跳过转义扫描。精确上限仍由 StateBuffer 对实际写入字节执行。
fn fits_string_budget(value: &Value, remaining: &mut usize) -> bool {
    match value {
        Value::String(text) => match remaining.checked_sub(text.len()) {
            Some(left) => {
                *remaining = left;
                true
            }
            None => false,
        },
        Value::Array(a) => a.iter().all(|v| fits_string_budget(v, remaining)),
        Value::Object(o) => o.values().all(|v| fits_string_budget(v, remaining)),
        _ => true,
    }
}

fn stored_body(entry: &Value, response: &Value, gateway_id: &str) -> Option<Vec<u8>> {
    use serde::ser::{SerializeMap, Serializer};

    let object = entry.as_object()?;
    let mut remaining = crate::storage::store::MAX_RESPONSE_STATE_BODY;
    if object
        .get("input")
        .is_some_and(|v| !fits_string_budget(v, &mut remaining))
        || !fits_string_budget(response, &mut remaining)
    {
        return None;
    }
    let normalized;
    let inputs = match object.get("input") {
        Some(Value::Array(items)) => items.as_slice(),
        Some(Value::String(_)) => {
            normalized = current_input_items(entry);
            normalized.as_slice()
        }
        None => &[],
        _ => return None,
    };
    let output = response
        .get("output")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let mut buffer = StateBuffer::<{ crate::storage::store::MAX_RESPONSE_STATE_BODY }>::default();
    let mut serializer = serde_json::Serializer::new(&mut buffer);
    let mut map = serializer.serialize_map(None).ok()?;
    for (key, value) in object {
        if !matches!(
            key.as_str(),
            "previous_response_id"
                | "conversation"
                | "store"
                | "stream"
                | "stream_options"
                | "input"
                | REPLAY_RESPONSE_KEY
                | HISTORY_FOR_KEY
        ) {
            map.serialize_entry(key, value).ok()?;
        }
    }
    map.serialize_entry("input", &History(inputs, output))
        .ok()?;
    map.serialize_entry(REPLAY_RESPONSE_KEY, response).ok()?;
    map.serialize_entry(HISTORY_FOR_KEY, gateway_id).ok()?;
    map.end().ok()?;
    Some(buffer.0)
}

/// 一个内部错误的包装，统一转 500。
struct AdminInternal(anyhow::Error);

impl From<AdminInternal> for GatewayError {
    fn from(error: AdminInternal) -> Self {
        tracing::error!(error = %error.0, "Responses 状态读写失败");
        GatewayError::new(ErrorCode::InternalError, "内部错误，详见服务端日志")
    }
}

// -------------------------------------------------------- 原生上游生命周期代理

/// 状态链记录指向的原生 Responses 上游（§15.3）。
struct NativeTarget {
    account: crate::domain::Account,
    api_key: String,
    upstream_id: String,
}

/// 记录里有原生 Responses 映射时解析出目标；否则返回 `None`。
///
/// 判定依据是记录里的端点证据：只有真正把请求发到了上游 `/v1/responses`
/// 的记录才谈得上原生查询与取消。跨协议转出来的响应没有原生生命周期。
async fn native_target(
    state: &crate::app::SharedState,
    record: &ResponseStateRow,
) -> Option<NativeTarget> {
    if record.endpoint.as_deref() != Some(crate::upstream::Endpoint::Responses.as_str()) {
        return None;
    }
    let upstream_id = record.upstream_id.clone()?;
    let account_id = record.account_id.as_deref()?;
    let account = state.store.account(account_id).await.ok()??;
    if !account.enabled || account.group_id.as_deref() != Some(record.group_id.as_str()) {
        return None;
    }
    // 上游资源按凭据隔离：必须回到创建它的那把 Key（§15.1）。
    let key_id = record.key_id.as_deref()?;
    let api_key = state
        .runtime
        .credentials
        .current()
        .by_id(account_id, key_id)
        .filter(|key| key.enabled)?
        .secret
        .to_string();
    Some(NativeTarget {
        account,
        api_key,
        upstream_id,
    })
}

/// 一次需要转发的原生生命周期动作。
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lifecycle {
    Retrieve,
    InputItems,
    Cancel,
    Delete,
}

/// 把生命周期调用转发到原账号。
///
/// 与推理路径使用同一个 HTTP 客户端与同一套地址校验；失败时返回明确错误，
/// 绝不把本地状态冒充成上游的真实状态。
async fn proxy_lifecycle(
    state: &crate::app::SharedState,
    target: &NativeTarget,
    action: Lifecycle,
    gateway_id: &str,
    raw_query: Option<&str>,
) -> Result<Value, GatewayError> {
    let protocol = Protocol::OpenAiResponses;
    let internal = || {
        GatewayError::new(ErrorCode::InternalError, "内部错误，详见服务端日志")
            .with_protocol(protocol)
    };
    let mut url = crate::upstream::build_url(
        &target.account.base_url,
        crate::upstream::Endpoint::Responses,
    )
    .map_err(|error| {
        tracing::warn!(%error, "构造上游生命周期 URL 失败");
        internal()
    })?;
    {
        let mut segments = url.path_segments_mut().map_err(|_| internal())?;
        segments.push(&target.upstream_id);
        match action {
            Lifecycle::InputItems => {
                segments.push("input_items");
            }
            Lifecycle::Cancel => {
                segments.push("cancel");
            }
            Lifecycle::Retrieve | Lifecycle::Delete => {}
        }
    }
    if action == Lifecycle::InputItems {
        crate::upstream::append_whitelisted_query(&mut url, raw_query);
        // `/v1/responses/{id}/input_items` 支持可重复的 `include` / `include[]` 参数
        //（如 `reasoning.encrypted_content`），仅限定在 input_items 路径放行并继续剥离 `key`。
        if let Some(raw) = raw_query.map(str::trim).filter(|q| !q.is_empty()) {
            let raw = raw.strip_prefix('?').unwrap_or(raw);
            if let Ok(parsed) = reqwest::Url::parse(&format!("http://akhub.invalid/?{raw}")) {
                let includes: Vec<(String, String)> = parsed
                    .query_pairs()
                    .filter(|(k, _)| matches!(k.as_ref(), "include" | "include[]"))
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                if !includes.is_empty() {
                    let mut serializer = url.query_pairs_mut();
                    for (k, v) in includes {
                        serializer.append_pair(&k, &v);
                    }
                }
            }
        }
    }

    crate::security::url_guard::assert_resolvable(&url, target.account.allow_private_network)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "生命周期调用的目标地址被拒绝");
            GatewayError::new(ErrorCode::UpstreamExhausted, "上游地址不可用")
                .with_protocol(protocol)
        })?;

    let mut headers =
        crate::upstream::headers_for_protocol(Protocol::OpenAiResponses, &target.api_key).map_err(
            |error| {
                tracing::warn!(%error, "构造上游生命周期请求头失败");
                internal()
            },
        )?;
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );

    let client = state
        .upstream
        .http_for(target.account.allow_private_network);
    let request = match action {
        Lifecycle::Retrieve | Lifecycle::InputItems => client.get(url),
        Lifecycle::Cancel => client.post(url),
        Lifecycle::Delete => client.delete(url),
    };
    let response = request
        .headers(headers)
        .timeout(std::time::Duration::from_secs(30))
        .send()
        .await
        .map_err(|error| {
            tracing::warn!(%error, "上游生命周期调用失败");
            GatewayError::new(ErrorCode::UpstreamExhausted, "上游查询失败，请稍后重试")
                .with_protocol(protocol)
        })?;

    let status = response.status();
    if !status.is_success() {
        let (code, message) = match status.as_u16() {
            404 => (ErrorCode::ResponseStateExpired, "上游已经不存在该响应"),
            400 | 409 => (
                ErrorCode::UnsupportedParameter,
                "上游表示该响应不支持这个操作（例如不是后台任务）",
            ),
            _ => (ErrorCode::UpstreamExhausted, "上游生命周期调用失败"),
        };
        let bytes = crate::gateway::passthrough::read_upstream_body(
            response,
            crate::gateway::passthrough::MAX_UPSTREAM_BODY_BYTES,
        )
        .await
        .unwrap_or_default();
        let detail = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            &target.api_key,
        )
        .payload(&serde_json::from_slice(&bytes).unwrap_or(Value::Null));
        return Err(GatewayError::new(code, message)
            .with_public_message(detail)
            .with_protocol(protocol));
    }

    let mut value: Value = response.json().await.map_err(|error| {
        tracing::warn!(%error, "上游生命周期响应不是合法 JSON");
        GatewayError::new(ErrorCode::UpstreamProtocolError, "上游返回了无法解析的响应")
            .with_protocol(protocol)
    })?;
    crate::gateway::error::sanitize_failure(
        &mut value,
        &crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            &target.api_key,
        ),
    );
    // 对外只暴露网关 ID（§15.1）；列表类响应的项 ID 不是响应身份，保持原样。
    if let Some(object) = value.as_object_mut()
        && object.contains_key("id")
    {
        object.insert("id".into(), json!(gateway_id));
    }
    Ok(value)
}

// ------------------------------------------------------------------ 管理路由

/// `GET /v1/responses/{id}`：把保存的响应回放给客户端。
///
/// 没有保存正文（store:false 或已过期）但上游还在时，客户端拿到的是明确的
/// `response_state_expired`，而不是一个貌似成功却缺历史的响应。
pub async fn retrieve(
    State(state): State<crate::app::SharedState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let protocol = Protocol::OpenAiResponses;
    let Some(group) = authenticate(&state, &headers) else {
        return auth_error(protocol);
    };
    // 托管任务（`bg_akh_*`）走自己的表：不问上游，也不看响应状态链（§29.1）。
    if crate::gateway::background::is_managed(&id) {
        return match crate::gateway::background::lookup(&state, &group, &id).await {
            Ok(Some(object)) => axum::Json(object).into_response(),
            Ok(None) => expired_error(protocol, &id).into_response(),
            Err(error) => GatewayError::from(AdminInternal(error)).into_response(),
        };
    }
    let record = match lookup(&state, &group, &id, protocol).await {
        Ok(record) => record,
        Err(error) => return error.into_response(),
    };
    // 原生 Responses 映射存在时优先问原账号：查询结果、状态与运行中的后台
    // 任务状态才是真的（§15.3）。上游不支持查询（404/405 或网络故障）时，
    // 只要本地保存了真实响应对象就回放它——那仍然是上游给出的事实。
    if let Some(target) = native_target(&state, &record).await {
        match proxy_lifecycle(&state, &target, Lifecycle::Retrieve, &id, None).await {
            Ok(value) => return axum::Json(value).into_response(),
            Err(error) => {
                if record.sealed_body.is_none() {
                    return error.into_response();
                }
                tracing::debug!(
                    code = error.code.as_str(),
                    "上游查询不可用，回放本地保存的响应对象"
                );
            }
        }
    }
    // 没有原生映射（跨协议或 store:false）：用保存的历史重建一个**诚实的**
    // 对象——只承诺我们真的保存了的东西。新版记录里带的是上游最终响应对象。
    let Some(sealed) = record.sealed_body.as_deref() else {
        return expired_error(protocol, &id).into_response();
    };
    let plaintext = match open_response_body(&state.cipher, sealed) {
        Ok(plaintext) => plaintext,
        Err(error) => {
            tracing::error!(%error, "Responses 状态解密或解压失败");
            return GatewayError::new(ErrorCode::InternalError, "内部错误，详见服务端日志")
                .with_protocol(protocol)
                .into_response();
        }
    };
    let body: Value = match serde_json::from_slice(&plaintext) {
        Ok(body) => body,
        Err(_) => {
            return GatewayError::new(ErrorCode::InternalError, "内部错误，详见服务端日志")
                .with_protocol(protocol)
                .into_response();
        }
    };
    match replay_response(body, &id) {
        Some(response) => axum::Json(response).into_response(),
        None => expired_error(protocol, &id).into_response(),
    }
}

/// `GET /v1/responses/{id}/input_items`：输入项列表（§15）。
///
/// 没有经过等价性验证的本地实现，所以只代理原生上游；拿不到原生映射时返回
/// 明确错误，不拿别的数组冒充输入项。
pub async fn input_items(
    State(state): State<crate::app::SharedState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    Path(id): Path<String>,
) -> Response {
    let protocol = Protocol::OpenAiResponses;
    let Some(group) = authenticate(&state, &headers) else {
        return auth_error(protocol);
    };
    let record = match lookup(&state, &group, &id, protocol).await {
        Ok(record) => record,
        Err(error) => return error.into_response(),
    };
    let Some(target) = native_target(&state, &record).await else {
        return GatewayError::new(
            ErrorCode::UnsupportedParameter,
            "该响应没有可查询的原生输入项（跨协议或 store:false）",
        )
        .with_protocol(protocol)
        .into_response();
    };
    match proxy_lifecycle(&state, &target, Lifecycle::InputItems, &id, uri.query()).await {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.into_response(),
    }
}

/// `DELETE /v1/responses/{id}`：删除上游（若支持）与本地状态。
///
/// 上游删除是尽力而为：不支持删除的上游不该阻塞本地清理（§15.2）。
pub async fn destroy(
    State(state): State<crate::app::SharedState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let protocol = Protocol::OpenAiResponses;
    let Some(group) = authenticate(&state, &headers) else {
        return auth_error(protocol);
    };
    // 托管任务按分组删除记录，并停止仍在运行的任务。
    if crate::gateway::background::is_managed(&id) {
        return match crate::gateway::background::destroy(&state, &group, &id).await {
            Ok(true) => {
                axum::Json(json!({"id": id, "object": "response", "deleted": true})).into_response()
            }
            Ok(false) => expired_error(protocol, &id).into_response(),
            Err(error) => GatewayError::from(AdminInternal(error)).into_response(),
        };
    }
    let record = match lookup(&state, &group, &id, protocol).await {
        Ok(record) => record,
        Err(error) => return error.into_response(),
    };
    if let Some(target) = native_target(&state, &record).await
        && let Err(error) = proxy_lifecycle(&state, &target, Lifecycle::Delete, &id, None).await
    {
        // 删除失败不影响本地清理，但必须留下可诊断的日志。
        tracing::warn!(
            code = error.code.as_str(),
            message = %error.message,
            "上游删除响应失败，继续清理本地状态"
        );
    }
    forget_pending(&group, &id);
    match state.store.delete_response_state(&id, &group).await {
        Ok(_) => {
            axum::Json(json!({"id": id, "object": "response", "deleted": true})).into_response()
        }
        Err(error) => GatewayError::from(AdminInternal(error)).into_response(),
    }
}

/// `POST /v1/responses/{id}/cancel`。
///
/// 只有原生 Responses 上游才真的有"取消"语义；其他上游从来没有开始过这个
/// 任务，冒充取消就是伪造（§15.3）。没有原生映射时返回明确的错误，绝不
/// 把本地记录改个状态就说取消成功。
pub async fn cancel(
    State(state): State<crate::app::SharedState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let protocol = Protocol::OpenAiResponses;
    let Some(group) = authenticate(&state, &headers) else {
        return auth_error(protocol);
    };
    // 先确认同组任务仍可取消并写入终态，再中断执行中的连接（§29.1）。
    if crate::gateway::background::is_managed(&id) {
        return match crate::gateway::background::cancel(&state, &group, &id).await {
            Err(error) => GatewayError::from(AdminInternal(error)).into_response(),
            Ok(None) => expired_error(protocol, &id).into_response(),
            Ok(Some((mut object, aborted))) => {
                if let Some(map) = object.as_object_mut() {
                    map.insert(
                        "upstream_connection_aborted".into(),
                        serde_json::json!(aborted),
                    );
                    if !aborted {
                        map.insert(
                            "note".into(),
                            serde_json::json!("未找到仍需中断的上游连接，任务状态以本次返回为准"),
                        );
                    }
                }
                axum::Json(object).into_response()
            }
        };
    }
    let record = match lookup(&state, &group, &id, protocol).await {
        Ok(record) => record,
        Err(error) => return error.into_response(),
    };
    let Some(target) = native_target(&state, &record).await else {
        return GatewayError::new(
            ErrorCode::UnsupportedParameter,
            "该响应不是原生后台任务，Akhub 不会伪报取消成功（§15.3）",
        )
        .with_protocol(protocol)
        .into_response();
    };
    match proxy_lifecycle(&state, &target, Lifecycle::Cancel, &id, None).await {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.into_response(),
    }
}

fn authenticate(state: &crate::app::SharedState, headers: &HeaderMap) -> Option<String> {
    let credential = crate::auth::extract_credential(headers).ok()?;
    let config = state.config.current();
    crate::auth::authenticate(&config, &state.key_digest, &credential)
        .ok()
        .map(|group| group.group.id.clone())
}

fn auth_error(protocol: Protocol) -> Response {
    GatewayError::new(ErrorCode::AuthInvalid, "Key 无效")
        .with_protocol(protocol)
        .into_response()
}

/// 只回放真实的响应对象，不能拿请求历史伪造成功结果。
fn replay_response(mut saved: Value, gateway_id: &str) -> Option<Value> {
    let mut response = saved.get_mut(REPLAY_RESPONSE_KEY)?.take();
    let object = response.as_object_mut()?;
    object.insert("id".into(), json!(gateway_id));
    object.entry("object").or_insert_with(|| json!("response"));
    Some(response)
}

/// 非 Responses 入口共用的动态路由元信息（查询串、Gemini URL 路径参数、资源归属钉住等）。
#[derive(Debug, Clone, Default)]
pub struct ForwardRouteMeta {
    /// 原始请求查询串（已去前导 `?`）；透传前经 `upstream::append_whitelisted_query` 过滤并剥离 `key`。
    pub raw_query: Option<String>,
    /// Gemini 原生接口的版本前缀（`"v1beta"` 或 `"v1"`）。
    pub gemini_version: Option<String>,
    /// Gemini 原生模型操作名（如 `"generateContent"` / `"streamGenerateContent"`）。
    pub gemini_action: Option<String>,
    /// 资源归属钉住（例如 `POST /v1/batches` 通过 `input_file_id` 钉回上传文件的原账号与原 Key）。
    pub resource_pin: Option<PinnedResource>,
    /// 无模型入口或未传可选 `model`：在组内按端点协议挑选健康账号，不按逻辑模型查表。
    pub model_less: bool,
}

/// 由已有上游资源反查得到的账号/目标/凭据钉住信息。
#[derive(Debug, Clone)]
pub struct PinnedResource {
    pub account_id: String,
    pub target_id: String,
    pub key_digest: Option<String>,
}

/// 一次请求的状态链处理计划。
///
/// 在 `handle()` 里**一次性**决定，之后整个请求生命周期都不再碰状态库：
/// 资格过滤、转换缓存与逐目标准备都建立在这个结果之上。
#[derive(Debug, Clone)]
pub struct ChainPlan {
    pub group_id: String,
    pub logical_model: String,
    /// 客户端发来的引用原值。粘性键以它为锚——同一个会话的每一轮必须
    /// 落在同一个键上（§10.1）。
    pub reference: Option<String>,
    /// 原生续链候选：引用改写成上游 ID 后发回原账号。上游自己掌握服务端
    /// 状态与缓存，这永远是最优路径。
    pub pinned: Option<PinnedRef>,
    /// 可重放的合并请求体：非原生续链的候选（原账号失败或换账号）用它。
    /// 这是"无损切换需要保存可重放状态"的落点（§15.2）。
    pub merged: Option<Arc<Value>>,
    /// 托管任务的内部响应交回执行器，和终态一起写入同一笔事务。
    pub(super) task_response: Option<Arc<std::sync::OnceLock<ResponseStateRow>>>,
    /// 动态端点路由元信息（Gemini 路径参数、查询串、资源钉住、无模型入口）。
    pub meta: ForwardRouteMeta,
}

#[derive(Debug, Clone)]
pub struct PinnedRef {
    pub account_id: String,
    pub upstream_id: String,
    /// 创建这条响应的凭据。只有实际投递所选凭据也匹配时才可使用上游 ID。
    pub key_digest: String,
}

impl ChainPlan {
    pub fn new(group_id: impl Into<String>, logical_model: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            logical_model: logical_model.into(),
            reference: None,
            pinned: None,
            merged: None,
            task_response: None,
            meta: ForwardRouteMeta::default(),
        }
    }

    /// 资格过滤与转换所依据的请求体：有可重放合并体时用它——引用不在里面，
    /// 跨协议目标因此保持合格；否则用客户端的原始请求体。
    pub fn body_for_translation<'a>(&'a self, original: &'a Value) -> &'a Value {
        self.merged.as_deref().unwrap_or(original)
    }
}

/// 只在上轮已落到明确终态、输出项可独立重放时跨账号续聊。
/// 达到输出上限的文字仍是已经交付的历史，但不能把半个工具调用当作完整指令。
fn replayable_output(response: &Value) -> bool {
    let Some(items) = response.get("output").and_then(Value::as_array) else {
        return false;
    };
    if items.is_empty() || response.get("error").is_some_and(|err| !err.is_null()) {
        return false;
    }
    let limited = response.get("status").is_some_and(|v| v == "incomplete");
    if limited {
        if response
            .pointer("/incomplete_details/reason")
            .and_then(Value::as_str)
            != Some("max_output_tokens")
        {
            return false;
        }
    } else if response.get("status").is_some_and(|v| v != "completed")
        || response
            .get("incomplete_details")
            .is_some_and(|v| !v.is_null())
    {
        return false;
    }

    let mut has_text = false;
    for item in items {
        let kind = item.get("type").and_then(Value::as_str);
        let is_message = kind == Some("message");
        if !item.is_object()
            || item.get("status").is_some_and(|state| {
                state != "completed" && !(limited && is_message && state == "incomplete")
            })
        {
            return false;
        }
        if limited {
            // 已完成的推理项可随文字一起保留，单独的推理项不足以恢复回答。
            if kind == Some("reasoning") {
                continue;
            }
            if !is_message || !is_saved_text(item) {
                return false;
            }
            has_text = true;
        } else if kind == Some("function_call") && !complete_function_call(item) {
            return false;
        }
    }
    !limited || has_text
}

fn is_saved_text(item: &Value) -> bool {
    if item.get("role").and_then(Value::as_str) != Some("assistant") {
        return false;
    }
    match item.get("content") {
        Some(Value::String(text)) => !text.trim().is_empty(),
        Some(Value::Array(parts)) => {
            !parts.is_empty()
                && parts.iter().all(|part| {
                    matches!(
                        part.get("type").and_then(Value::as_str),
                        Some("output_text" | "text")
                    ) && part
                        .get("text")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())
                })
        }
        _ => false,
    }
}

fn complete_function_call(item: &Value) -> bool {
    ["call_id", "name"].into_iter().all(|key| {
        item.get(key)
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
    }) && item
        .get("arguments")
        .and_then(Value::as_str)
        .is_some_and(|args| {
            // 仅校验完整 JSON 对象，不再构建一份参数树。
            serde_json::from_str::<&serde_json::value::RawValue>(args)
                .is_ok_and(|raw| raw.get().starts_with('{'))
        })
}

/// 在请求入口处理状态链引用（§15.2）。
///
/// 命中记录时同时准备好两条路：原账号的原生续链与跨上游的可重放正文。
/// 引用从未知或过期的 ID 解析失败时立即报错，绝不按新对话发送。
pub async fn resolve_request(
    state: &crate::app::SharedState,
    plan: &mut ChainPlan,
    body: &mut Value,
    downstream: Protocol,
) -> Result<(), GatewayError> {
    // 客户端不得提供查询对象或替已保存的历史声明完整性。
    strip_saved_fields(body);
    let Some(reference) = referenced_state(body).map(str::to_string) else {
        return Ok(());
    };
    let record = lookup(state, &plan.group_id, &reference, downstream).await?;
    plan.reference = Some(reference.clone());

    // 只有原凭据仍在且启用才保留原生续链选项。删除、停用或轮换后，
    // 有完整历史才能重建，否则在投递前返回状态过期。
    if let (Some(account), Some(upstream), Some(id)) = (
        &record.account_id,
        &record.upstream_id,
        record.key_id.as_deref(),
    ) && let Some(key) = state.runtime.credentials.current().by_id(account, id)
        && key.enabled
    {
        plan.pinned = Some(PinnedRef {
            account_id: account.clone(),
            upstream_id: upstream.clone(),
            key_digest: key.credential_digest.clone(),
        });
    }

    // 可重放正文：合并历史（保存的请求体 = 全部历史 + 上轮输出）。
    if let Some(sealed) = &record.sealed_body {
        let saved = open_response_body(&state.cipher, sealed)
            .ok()
            .and_then(|plaintext| serde_json::from_slice::<Value>(&plaintext).ok());
        // 原生后台任务可能还在排队，部分供应商的终止帧也不带输出项。
        // 有最终对象供查询不等于可以在其他站点重建完整历史。
        // 升级前的续链记录可能只存了最后一轮。没有本响应自己的标记时，
        // 仍允许原账号原生续链，不把这份增量当作完整历史转给另一条线路。
        if let Some(saved) = saved
            && saved.get(HISTORY_FOR_KEY).and_then(Value::as_str)
                == Some(record.gateway_id.as_str())
            && let Some(response) = saved.get(REPLAY_RESPONSE_KEY)
            && replayable_output(response)
        {
            let rebuilt = rebuild_body(
                saved,
                record
                    .protocol
                    .as_deref()
                    .and_then(Protocol::parse)
                    .unwrap_or(downstream),
                downstream,
                plan.logical_model.trim(),
            )
            .ok();
            if let Some(rebuilt) = rebuilt {
                plan.merged = Some(Arc::new(merge_history(body, rebuilt)));
            }
        }
    }

    if plan.pinned.is_none() && plan.merged.is_none() {
        return Err(expired_error(downstream, &reference));
    }
    Ok(())
}

/// 续链仅继承历史输入项与采样参数。指令、工具、元数据、是否存储等
/// 按本次请求传递，避免换站后带上过期的指令或丢掉本轮的 store:false。
fn merge_history(current: &Value, mut rebuilt: Value) -> Value {
    let mut inputs = match rebuilt.get_mut("input").map(Value::take) {
        Some(Value::Array(items)) => items,
        Some(Value::String(text)) => current_input_items(&json!({"input":text})),
        _ => Vec::new(),
    };
    inputs.extend(current_input_items(current));
    if let (Some(fields), Some(merged)) = (current.as_object(), rebuilt.as_object_mut()) {
        merged.retain(|key, _| {
            matches!(
                key.as_str(),
                "model" | "temperature" | "top_p" | "max_output_tokens"
            )
        });
        for (key, value) in fields {
            if !matches!(
                key.as_str(),
                "input"
                    | "conversation"
                    | "previous_response_id"
                    | REPLAY_RESPONSE_KEY
                    | HISTORY_FOR_KEY
            ) {
                merged.insert(key.clone(), value.clone());
            }
        }
        merged.insert("input".into(), Value::Array(inputs));
    }
    rebuilt
}

/// 当前 Responses 请求的输入项必须整体追加，不能只保留最后一个 user 项；
/// function_call_output、tool_result 和并行工具结果都属于续链语义。
fn current_input_items(body: &Value) -> Vec<Value> {
    match body.get("input") {
        Some(Value::Array(items)) => items.clone(),
        Some(Value::String(text)) if !text.is_empty() => vec![json!({
            "type": "message", "role": "user",
            "content": [{"type": "input_text", "text": text}]
        })],
        _ => Vec::new(),
    }
}

/// 保存一次成功响应的状态链记录。
pub struct PendingState {
    pub gateway_id: String,
    pub upstream_id: Option<String>,
    pub account_id: Option<String>,
    pub target_id: Option<String>,
    /// 创建这条响应用的那把 Key 的行 ID（§4.2.1、§15.1）。
    ///
    /// 上游的 `resp_xxx` 按凭据隔离，续写与生命周期代理必须回到同一把 Key；
    /// 多 Key 账号里"账号对、Key 不对"会被上游当成 404，必须能在记录里区分。
    pub key_id: Option<String>,
    pub endpoint: Option<String>,
}

/// 这次记录要不要加密正文。
///
/// 两条都是省内存的硬约束（2026-11-13 OOM 的直接来源）：
///
/// 1. **流式骨架（`MemoryOnly`）不加密。** 它从不落库、从不被回放，只是
///    客户端拿到 ID 到流结束之间的一层占位。正文会在结算那次 `FinishStream`
///    写入。加密它等于每个几十 MB 的请求在流式期间白算一份密文并驻留。
/// 2. 其余情况按 `store` 字段与保留期决定，且**正文上限在加密前判**：
///    超限的密文随后会被 `upsert_response_state` 丢掉，先加密只是多一次
///    全文拷贝。
fn sealable_body(entry_body: &Value, retention_days: u32, durability: Durability) -> bool {
    should_store(entry_body, retention_days) && durability != Durability::MemoryOnly
}

/// 把一次成功完成的 Responses 请求写入状态链（§15.2）。
pub fn record_state(
    state: &crate::app::SharedState,
    chain: &ChainPlan,
    pending: PendingState,
    entry_body: &Value,
    final_response: Option<&Value>,
    retention_days: u32,
    durability: Durability,
) {
    // 骨架、store:false、保留期为 0 均不生成正文。前一轮只有原生定位时，
    // 当前增量不能冒充完整历史。保留定位，让后续请求仍可交给原账号。
    let retention_days = retention_days.min(state.settings.get().response_state_days);
    let has_history = chain.reference.is_none() || chain.merged.is_some();
    let sealed_body = if has_history && sealable_body(entry_body, retention_days, durability) {
        final_response
            .and_then(|response| {
                stored_body(
                    chain.body_for_translation(entry_body),
                    response,
                    &pending.gateway_id,
                )
            })
            .and_then(|raw| seal_response_body(&state.cipher, &raw).ok())
            .filter(|bytes| bytes.len() <= crate::storage::store::MAX_RESPONSE_STATE_BODY)
    } else {
        None
    };
    let now = crate::storage::now_unix();
    // 0 天只关闭正文。最小映射保留 24 小时，供原生查询、续链、取消和删除使用。
    let expires_at = now + i64::from(retention_days.max(1)) * 86_400;
    let record = ResponseStateRow {
        gateway_id: pending.gateway_id,
        group_id: chain.group_id.clone(),
        logical_model: chain.logical_model.clone(),
        account_id: pending.account_id,
        target_id: pending.target_id,
        key_id: pending.key_id,
        endpoint: pending.endpoint,
        upstream_id: pending.upstream_id,
        sealed_body,
        protocol: Some(Protocol::OpenAiResponses.as_str().to_string()),
        created_at: now,
        expires_at,
    };
    if let Some(result) = &chain.task_response {
        // 托管调用不走公共的待写表和异步落盘通道。取消、删除或封存失败时，
        // 执行器丢弃未提交的结果，不留下可独立读取的内部响应。
        if durability != Durability::MemoryOnly {
            let _ = result.set(record);
        }
        return;
    }
    let record = Arc::new(record);
    let slot = (record.group_id.clone(), record.gateway_id.clone());
    {
        let mut pending = crate::sync::lock(&PENDING);
        // 流结束只能补全仍在的骨架。若客户端已删除响应，不重新创建历史。
        // 检查与替换持同一把锁，序列化与加密均在锁外完成。
        if durability == Durability::FinishStream && !pending.contains_key(&slot) {
            return;
        }
        pending.insert(slot.clone(), Arc::clone(&record));
    }
    if durability == Durability::MemoryOnly {
        return;
    }
    state.response_writer.enqueue(slot, record);
}

/// Responses 状态的异步攒批落盘通道容量。
const STATE_WRITER_CAPACITY: usize = 4096;
/// 单批最多合并写入的 Responses 状态条数。
const STATE_WRITER_BATCH: usize = 64;
/// 即使未满一批，也至少每隔这么久刷一次盘（兼顾合并度与可见延迟）。
const STATE_WRITER_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);
/// 瞬态落盘失败后的最大重试次数（含首次尝试）。
const STATE_WRITER_MAX_ATTEMPTS: u8 = 4;
/// 失败重入队的最大内存保留条目上限，避免数据库长期故障导致 `PENDING` 无界增长。
const STATE_WRITER_MAX_RETRY_BACKLOG: usize = 512;
/// 优雅关闭/显式 `flush` 遇到瞬态失败时的短退避间隔。
const STATE_WRITER_FLUSH_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(50);

struct PendingWrite {
    slot: (String, String),
    record: Arc<ResponseStateRow>,
    attempts: u8,
}

enum StateWriterMessage {
    Persist(PendingWrite),
    Flush(tokio::sync::oneshot::Sender<()>),
}

/// 跟踪队列溢出回退任务在途数量的 RAII 守卫，确保任务正常结束或 panic 时都能唤醒 `flush()` 屏障。
struct FallbackTracker {
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    done: Arc<tokio::sync::Notify>,
}

impl FallbackTracker {
    fn new() -> Self {
        Self {
            in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            done: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn enter(&self) -> FallbackGuard {
        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        FallbackGuard {
            in_flight: Arc::clone(&self.in_flight),
            done: Arc::clone(&self.done),
        }
    }

    async fn wait_idle(&self) {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            // 必须在读取计数前显式 enable() 注册到等待队列，防止 notify_waiters() 竞态丢失唤醒。
            notified.as_mut().enable();
            if self.in_flight.load(std::sync::atomic::Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

struct FallbackGuard {
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    done: Arc<tokio::sync::Notify>,
}

impl Drop for FallbackGuard {
    fn drop(&mut self) {
        if self
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            self.done.notify_waiters();
        }
    }
}

/// Responses 状态批量落盘写入端（挂在 `AppState` 上，优雅关闭时统一刷完）。
///
/// 相比每条 Responses 请求各自 `tokio::spawn` 一次独立 `upsert_response_state` 事务，
/// 攒批单事务写入可把高流量下的写锁争抢与 WAL 写放大压降一个数量级，同时借助
/// `PENDING` 内存表保持热路径立即可见、批量失败逐条隔离/有界重试、删除竞态补删，
/// 以及将通道溢出回退任务纳入 `flush()` 关闭屏障。
#[derive(Clone)]
pub struct StateWriter {
    sender: tokio::sync::mpsc::Sender<StateWriterMessage>,
    store: crate::storage::Store,
    fallbacks: Arc<FallbackTracker>,
}

impl StateWriter {
    pub fn spawn(store: crate::storage::Store) -> Self {
        Self::spawn_with_capacity(store, STATE_WRITER_CAPACITY)
    }

    fn spawn_with_capacity(store: crate::storage::Store, capacity: usize) -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel(capacity.max(1));
        let receiver = Arc::new(tokio::sync::Mutex::new(receiver));
        // 待写缓冲由监督者外层持有：即使后台任务偶发 panic 重启，已出队但尚未落盘的条目也不会丢失。
        let pending_batch = Arc::new(tokio::sync::Mutex::new(Vec::<PendingWrite>::with_capacity(
            STATE_WRITER_BATCH,
        )));
        let bg_store = store.clone();
        crate::app::supervisor::supervise("Responses 状态落盘", move || {
            drain_states(
                bg_store.clone(),
                Arc::clone(&receiver),
                Arc::clone(&pending_batch),
            )
        });
        Self {
            sender,
            store,
            fallbacks: Arc::new(FallbackTracker::new()),
        }
    }

    /// 将已挂入 `PENDING` 的状态交由后台攒批落盘；通道满时回退单条异步落盘并纳入 `flush()` 屏障，
    /// 既不阻塞热路径也不滞留 `PENDING` 内存条目。
    pub fn enqueue(&self, slot: (String, String), record: Arc<ResponseStateRow>) {
        let item = PendingWrite {
            slot,
            record,
            attempts: 0,
        };
        if let Err(err) = self.sender.try_send(StateWriterMessage::Persist(item)) {
            let StateWriterMessage::Persist(item) = err.into_inner() else {
                return;
            };
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                tracing::warn!("保存 Responses 状态时没有可用的异步运行时");
                forget_pending(&item.slot.0, &item.slot.1);
                return;
            };
            let store = self.store.clone();
            let guard = self.fallbacks.enter();
            handle.spawn(async move {
                let _guard = guard;
                let mut single = vec![item];
                flush_state_batch_until_done(&store, &mut single).await;
            });
        }
    }

    /// 等待此前入队的状态（含通道溢出回退任务）全部落盘（优雅关闭时调用）。
    pub async fn flush(&self) {
        for _ in 0..2 {
            let (done, wait) = tokio::sync::oneshot::channel();
            if self
                .sender
                .send(StateWriterMessage::Flush(done))
                .await
                .is_err()
            {
                break;
            }
            if wait.await.is_ok() || self.sender.is_closed() {
                break;
            }
        }
        self.fallbacks.wait_idle().await;
    }
}

async fn drain_states(
    store: crate::storage::Store,
    receiver: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<StateWriterMessage>>>,
    pending_batch: Arc<tokio::sync::Mutex<Vec<PendingWrite>>>,
) {
    let mut receiver = receiver.lock().await;
    let mut batch = pending_batch.lock().await;
    let mut ticker = tokio::time::interval(STATE_WRITER_FLUSH_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            received = receiver.recv() => match received {
                Some(StateWriterMessage::Persist(item)) => {
                    batch.push(item);
                    if batch.len() >= STATE_WRITER_BATCH {
                        flush_state_batch(&store, &mut batch).await;
                    }
                }
                Some(StateWriterMessage::Flush(done)) => {
                    flush_state_batch_until_done(&store, &mut batch).await;
                    let _ = done.send(());
                }
                None => {
                    flush_state_batch_until_done(&store, &mut batch).await;
                    return;
                }
            },
            _ = ticker.tick() => {
                flush_state_batch(&store, &mut batch).await;
            }
        }
    }
}

/// 优雅关闭或显式 `flush` 路径：对瞬态失败按短退避重试至落盘或达到上限，避免直接丢弃。
async fn flush_state_batch_until_done(
    store: &crate::storage::Store,
    batch: &mut Vec<PendingWrite>,
) {
    while !batch.is_empty() {
        let had_retry = flush_state_batch(store, batch).await;
        if !batch.is_empty() && had_retry {
            tokio::time::sleep(STATE_WRITER_FLUSH_RETRY_DELAY).await;
        } else {
            break;
        }
    }
}

/// 执行一轮批量落盘；返回 `true` 表示有条目落盘失败并重新保留等待后续重试。
///
/// 策略：
/// 1. 异步写盘期间保留共享 `batch` 中的未完成记录，不提前 `drain(..)` 清空：若写盘期间
///    意外 panic 被监督者重启，重启后的消费者仍可从 `pending_batch` 取回全部未完成记录；
/// 2. 优先单事务批量 `upsert_response_states`；批量事务失败且条数 > 1 时，回退逐条写入
///    以隔离单条异常，避免拖死整批 64 条状态；
/// 3. 仅在写入成功或达到 [`STATE_WRITER_MAX_ATTEMPTS`] / [`STATE_WRITER_MAX_RETRY_BACKLOG`]
///    上限后才从共享 `batch` 与 `PENDING` 移除，待重试条目继续留在 `PENDING` 保持对外可见。
async fn flush_state_batch(store: &crate::storage::Store, batch: &mut Vec<PendingWrite>) -> bool {
    if batch.is_empty() {
        return false;
    }
    // 写之前已经被删（客户端先一步 DELETE）或被更新版本覆盖的条目不再落库，免得复活旧值。
    batch.retain(|item| is_pending(&item.slot, &item.record));
    if batch.is_empty() {
        return false;
    }

    let mut outcomes = vec![false; batch.len()];
    let refs: Vec<&ResponseStateRow> = batch.iter().map(|item| item.record.as_ref()).collect();
    match store.upsert_response_states(&refs).await {
        Ok(()) => outcomes.fill(true),
        Err(batch_err) => {
            if batch.len() == 1 {
                tracing::warn!(%batch_err, "保存 Responses 状态失败，等待重试");
            } else {
                tracing::warn!(
                    %batch_err,
                    count = batch.len(),
                    "批量保存 Responses 状态失败，回退逐条写入以隔离异常"
                );
                for (idx, item) in batch.iter().enumerate() {
                    match store.upsert_response_state(&item.record).await {
                        Ok(()) => outcomes[idx] = true,
                        Err(item_err) => {
                            tracing::warn!(
                                %item_err,
                                gateway_id = %item.record.gateway_id,
                                "逐条保存 Responses 状态失败"
                            );
                        }
                    }
                }
            }
        }
    }

    // 写入阶段已结束，现在按逐条结果对共享批次与 PENDING 做统一收口。
    let mut deleted_in_flight = Vec::new();
    let mut retry_later = Vec::new();
    let mut succeeded = Vec::new();
    let mut exhausted = Vec::new();

    for (mut item, ok) in batch.drain(..).zip(outcomes) {
        if ok {
            succeeded.push(item);
        } else {
            item.attempts = item.attempts.saturating_add(1);
            if item.attempts < STATE_WRITER_MAX_ATTEMPTS
                && retry_later.len() < STATE_WRITER_MAX_RETRY_BACKLOG
                && is_pending(&item.slot, &item.record)
            {
                retry_later.push(item);
            } else {
                exhausted.push(item);
            }
        }
    }
    if !exhausted.is_empty() {
        tracing::error!(
            count = exhausted.len(),
            "Responses 状态落盘重试已耗尽，放弃持久化并释放内存占位"
        );
    }

    {
        let mut pending = crate::sync::lock(&PENDING);
        for item in &succeeded {
            let still_ours = match pending.get(&item.slot) {
                Some(current) if Arc::ptr_eq(current, &item.record) => {
                    pending.remove(&item.slot);
                    true
                }
                Some(_) => true,
                None => false,
            };
            if !still_ours {
                deleted_in_flight.push(item.slot.clone());
            }
        }
        for item in &exhausted {
            if pending
                .get(&item.slot)
                .is_some_and(|current| Arc::ptr_eq(current, &item.record))
            {
                pending.remove(&item.slot);
            }
        }
    }
    // 写入期间被删掉了：删除已经先跑完，这里补删，保证"删了就是删了"。
    for slot in deleted_in_flight {
        if let Err(error) = store.delete_response_state(&slot.1, &slot.0).await {
            tracing::warn!(%error, "补删 Responses 状态失败");
        }
    }

    let has_retry = !retry_later.is_empty();
    batch.extend(retry_later);
    has_retry
}

/// 压缩后可重放正文的透明魔数前缀；无此前缀的旧库明文直接按原始 JSON 解析。
const GZIP_MAGIC: &[u8; 4] = b"AKGZ";

/// 对可重放正文先做快速 Gzip 压缩再 AEAD 密封（仅压缩更小时启用，可降低 70%–85% 落库体积）。
pub(crate) fn seal_response_body(
    cipher: &crate::security::Cipher,
    raw: &[u8],
) -> anyhow::Result<Vec<u8>> {
    use std::io::Write as _;
    let mut encoded = Vec::with_capacity((raw.len() / 4).max(64) + GZIP_MAGIC.len());
    encoded.extend_from_slice(GZIP_MAGIC);
    let mut gz = flate2::write::GzEncoder::new(encoded, flate2::Compression::fast());
    if gz.write_all(raw).is_ok()
        && let Ok(compressed) = gz.finish()
        && compressed.len() < raw.len()
    {
        return cipher.seal(&compressed);
    }
    cipher.seal(raw)
}

/// 解密可重放正文；若带 `AKGZ` 魔数则流式限额解压，否则原样返回（100% 兼容旧库）。
pub fn open_response_body(
    cipher: &crate::security::Cipher,
    sealed: &[u8],
) -> anyhow::Result<Vec<u8>> {
    use std::io::Read as _;
    let plain = cipher.open(sealed)?;
    if plain.starts_with(GZIP_MAGIC) {
        let cap = (crate::storage::store::MAX_RESPONSE_STATE_BODY * 2) as u64;
        let mut decoder = flate2::read::GzDecoder::new(&plain[GZIP_MAGIC.len()..]).take(cap + 1);
        let mut out = Vec::new();
        decoder.read_to_end(&mut out)?;
        if out.len() as u64 > cap {
            anyhow::bail!("解压后的 Responses 状态正文超出安全上限");
        }
        return Ok(out);
    }
    Ok(plain.to_vec())
}

/// 状态记录写到哪里。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// 只放内存：流式响应的骨架。流结束时由结算改写成完整记录或删除。
    MemoryOnly,
    /// 非流式请求直接登记完整记录。
    Persist,
    /// 正常完成的流式请求只能替换仍存在的骨架。
    FinishStream,
}

type PendingTable =
    std::sync::Mutex<std::collections::HashMap<(String, String), Arc<ResponseStateRow>>>;

/// 尚未落库（或流式进行中）的状态记录，按（分组，网关 ID）索引。
///
/// 契约（§15.2）：客户端一拿到响应 ID 就可能引用它，记录必须在那一刻已经
/// 查得到；但请求热路径绝不等 SQLite（§28）。所以写入分两步：先同步放进这张
/// 表（查询优先看它），再在后台落库，落库完成后从表里移走。表的大小受在途
/// 请求数与落库延迟约束，不会无界增长。
static PENDING: std::sync::LazyLock<PendingTable> = std::sync::LazyLock::new(Default::default);

fn is_pending(slot: &(String, String), record: &Arc<ResponseStateRow>) -> bool {
    crate::sync::lock(&PENDING)
        .get(slot)
        .is_some_and(|current| Arc::ptr_eq(current, record))
}

fn pending_state(group_id: &str, gateway_id: &str) -> Option<Arc<ResponseStateRow>> {
    crate::sync::lock(&PENDING)
        .get(&(group_id.to_string(), gateway_id.to_string()))
        .cloned()
}

/// 从内存表里撤掉一条记录；落库中的写入会在完成后补删。
pub fn forget_pending(group_id: &str, gateway_id: &str) {
    crate::sync::lock(&PENDING).remove(&(group_id.to_string(), gateway_id.to_string()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_text_at_the_output_limit_can_replay_an_incomplete_response() {
        let message = json!({"type":"message","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"partial"}]});
        let mut response = json!({"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[message]});
        assert!(replayable_output(&response));
        for status in ["queued", "in_progress", "failed", "cancelled", "other"] {
            let stopped = json!({"status":status,"output":[{"type":"message","role":"assistant","content":"partial"}]});
            assert!(!replayable_output(&stopped), "{status}");
        }
        for reason in ["content_filter", "timeout", "unknown"] {
            response["incomplete_details"]["reason"] = json!(reason);
            assert!(!replayable_output(&response));
        }
        response["incomplete_details"]["reason"] = json!("max_output_tokens");
        response["output"] = json!([{"type":"reasoning","status":"completed"},message]);
        assert!(replayable_output(&response));
        response["output"] = json!([message,{"type":"function_call","status":"completed","call_id":"a","name":"b","arguments":"{}"}]);
        assert!(!replayable_output(&response), "截断的整轮不能重放工具调用");
        for item in [
            json!({"type":"reasoning"}),
            json!({"type":"message","role":"assistant","content":[]}),
            json!({"type":"message","role":"assistant","content":[{"type":"refusal"}]}),
            json!({"type":"message","status":"in_progress","role":"assistant","content":"partial"}),
            json!({"type":"function_call","status":"incomplete","call_id":"a","name":"b","arguments":"{}"}),
        ] {
            response["output"] = json!([item]);
            assert!(!replayable_output(&response));
        }
    }

    #[test]
    fn a_completed_tool_call_requires_an_id_name_and_valid_arguments() {
        let mut call = json!({"type":"function_call","name":"weather","call_id":"call_a","arguments":"  {\"city\":\"Beijing\"} "});
        assert!(replayable_output(
            &json!({"status":"completed","output":[call]})
        ));
        for args in [
            json!("{"),
            json!(""),
            json!("null"),
            json!("[]"),
            json!("{} trailing"),
            Value::Null,
        ] {
            call["arguments"] = args;
            assert!(!replayable_output(
                &json!({"status":"completed","output":[call]})
            ));
        }
        call["arguments"] = json!("{}");
        for field in ["call_id", "name", "status"] {
            let mut bad = call.clone();
            bad[field] = if field == "status" {
                json!("in_progress")
            } else {
                json!("")
            };
            assert!(!replayable_output(&json!({"output":[bad]})));
        }
    }

    #[test]
    fn store_defaults_to_true_and_false_means_false() {
        assert!(should_store(&json!({"model": "m"}), 30));
        assert!(!should_store(&json!({"model": "m", "store": false}), 30));
        // 保留期为 0 时不保存正文，无论请求怎么写（§15.2）。
        assert!(!should_store(&json!({"model": "m"}), 0));
    }

    /// 流式骨架绝不加密正文：这是 2026-11-13 OOM 的直接来源（§15.2）。
    #[test]
    fn streaming_skeletons_never_seal_their_body() {
        let body = json!({"model": "m"});
        assert!(
            !sealable_body(&body, 30, Durability::MemoryOnly),
            "流式骨架加密正文等于每个大请求白算一份密文，必须在结算时再算"
        );
        // 两种完整记录都要按 store 字段与保留期决定。
        assert!(sealable_body(&body, 30, Durability::FinishStream));
        assert!(!sealable_body(&body, 0, Durability::FinishStream));
        assert!(sealable_body(&body, 30, Durability::Persist));
        assert!(!sealable_body(&body, 0, Durability::Persist));
        assert!(!sealable_body(
            &json!({"store": false}),
            30,
            Durability::Persist
        ));
    }

    #[test]
    fn references_are_read_from_both_fields() {
        assert_eq!(
            referenced_state(&json!({"previous_response_id": "resp_akh_a"})),
            Some("resp_akh_a")
        );
        assert_eq!(
            referenced_state(&json!({"conversation": {"id": "conv_1"}})),
            Some("conv_1")
        );
        assert_eq!(
            referenced_state(&json!({"conversation": "conv_1"})),
            Some("conv_1")
        );
        // 空引用不算引用。
        assert_eq!(referenced_state(&json!({"previous_response_id": ""})), None);
        assert_eq!(referenced_state(&json!({})), None);
    }

    #[test]
    fn the_reference_is_rewritten_to_the_upstream_id() {
        let mut body = json!({"model": "m", "previous_response_id": "resp_akh_a"});
        rewrite_reference(&mut body, "resp_upstream");
        assert_eq!(body["previous_response_id"], "resp_upstream");
        assert!(
            !body.to_string().contains("resp_akh_a"),
            "网关 ID 绝不能下发给上游"
        );

        let mut body = json!({"conversation": {"id": "resp_akh_a"}});
        rewrite_reference(&mut body, "resp_upstream");
        assert_eq!(body["conversation"]["id"], "resp_upstream");
    }

    #[test]
    fn state_limit_is_enforced_in_bytes_after_escaping() {
        use std::io::Write;
        let mut small = StateBuffer::<4>::default();
        small.write_all(b"1234").unwrap();
        assert!(small.write_all(b"x").is_err());
        assert_eq!(small.0, b"1234");
        let mut escaped = StateBuffer::<3>::default();
        assert!(serde_json::to_writer(&mut escaped, "\n").is_err());
        let mut remaining = 6;
        assert!(fits_string_budget(&json!([{"a":"中文"}]), &mut remaining));
        assert_eq!(remaining, 0);
        assert!(!fits_string_budget(&json!("a"), &mut remaining));
        let big = "a".repeat(crate::storage::store::MAX_RESPONSE_STATE_BODY / 2 + 1);
        assert!(
            stored_body(
                &json!({"input":[{"text":big},{"text":big}]}),
                &json!({}),
                "resp_akh_test"
            )
            .is_none()
        );
    }

    #[test]
    fn replay_uses_only_the_final_object_and_never_user_supplied_state() {
        let input = json!({"model":"m","input":"abc", "__akhub_response":{"data":"wrong"}, "__akhub_history_for":"outside"});
        let response = json!({"status":"completed","output":[{"type":"message"}]});
        let saved: Value =
            serde_json::from_slice(&stored_body(&input, &response, "resp_akh_test").unwrap())
                .unwrap();
        assert_eq!(saved[HISTORY_FOR_KEY], "resp_akh_test");
        let result = replay_response(saved, "resp_akh_test").unwrap();
        assert!(result.get(HISTORY_FOR_KEY).is_none());
        assert_eq!(result["output"], response["output"]);
        assert!(result.get("data").is_none());
        assert!(replay_response(json!({"input":["question"]}), "resp_akh_test").is_none());
    }

    #[test]
    fn stored_body_strips_references_and_streaming() {
        let body = json!({
            "model": "m",
            "input": [{"type": "message", "role": "user", "content": "hi"}],
            "previous_response_id": "resp_akh_a",
            "stream": true,
            "store": true,
            "temperature": 0.7,
        });
        let stored: Value =
            serde_json::from_slice(&stored_body(&body, &json!({}), "resp_akh_test").unwrap())
                .unwrap();
        assert!(stored.get("previous_response_id").is_none());
        assert!(stored.get("store").is_none());
        assert!(stored.get("stream").is_none());
        assert_eq!(stored["temperature"], 0.7, "采样参数必须保留");
        assert_eq!(stored["input"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn output_items_are_appended_to_the_saved_input() {
        let body = json!({
            "model": "m",
            "input": [{"type": "message", "role": "user", "content": "hi"}],
        });
        let output = json!([
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "你好"}]}
        ]);
        let stored: Value = serde_json::from_slice(
            &stored_body(&body, &json!({"output":output}), "resp_akh_test").unwrap(),
        )
        .unwrap();
        let input = stored["input"].as_array().unwrap();
        assert_eq!(input.len(), 2);
        assert_eq!(input[1]["role"], "assistant");
        assert_eq!(input[1]["content"][0]["text"], "你好");
    }

    #[test]
    fn rebuild_keeps_the_same_shape_for_the_same_protocol() {
        let saved = json!({
            "model": "m",
            "input": [{"type": "message", "role": "user", "content": "旧问题"}],
            "temperature": 0.5,
        });
        let rebuilt = rebuild_body(
            saved,
            Protocol::OpenAiResponses,
            Protocol::OpenAiResponses,
            "m2",
        )
        .unwrap();
        assert_eq!(rebuilt["model"], "m2");
        assert_eq!(rebuilt["temperature"], 0.5);
    }

    #[test]
    fn rebuild_translates_across_protocols() {
        let saved = json!({
            "model": "m",
            "input": [
                {"type": "message", "role": "user", "content": "旧问题"},
                {"type": "message", "role": "assistant",
                 "content": [{"type": "output_text", "text": "旧答案"}]},
            ],
        });
        let rebuilt = rebuild_body(
            saved,
            Protocol::OpenAiResponses,
            Protocol::AnthropicMessages,
            "m2",
        )
        .unwrap();
        let text = rebuilt.to_string();
        assert!(text.contains("旧问题"), "{text}");
        assert!(text.contains("旧答案"), "{text}");
        assert!(
            text.contains("max_tokens"),
            "Messages 必填 max_tokens\n{text}"
        );
    }

    #[test]
    fn merge_history_appends_the_new_user_input() {
        let current = json!({
            "model": "m",
            "previous_response_id": "resp_akh_a",
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "新问题"}]}],
            "max_output_tokens": 256,
        });
        let rebuilt = json!({
            "model": "旧模型",
            "input": [
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "旧问题"}]},
                {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "旧答案"}]},
            ],
            "max_output_tokens": 1024,
            "temperature": 0.5,
        });
        let merged = merge_history(&current, rebuilt);
        let input = merged["input"].as_array().unwrap();
        assert_eq!(input.len(), 3, "旧问题 + 旧答案 + 新问题");
        assert_eq!(merged["max_output_tokens"], 256, "本次参数覆盖历史");
        assert_eq!(merged["temperature"], 0.5, "历史独有的参数保留");
        assert!(!merged.to_string().contains("resp_akh_a"));
    }

    #[test]
    fn merge_history_handles_string_input() {
        let current = json!({"model": "m", "input": "新问题"});
        let rebuilt = json!({"model": "m", "input": "旧问题"});
        let merged = merge_history(&current, rebuilt);
        let input = merged["input"].as_array().unwrap();
        assert_eq!(input.len(), 2);
        assert_eq!(input[0]["content"][0]["text"], "旧问题");
        assert_eq!(input[1]["content"][0]["text"], "新问题");
    }
    #[test]
    fn merge_history_reuses_a_structured_last_item_verbatim() {
        let current = json!({
            "model": "m",
            "input": [{"type": "message", "role": "user",
                       "content": [{"type": "input_text", "text": "带图"}],
                       "attachments": []}],
        });
        let rebuilt = json!({"model": "m", "input": []});
        let merged = merge_history(&current, rebuilt);
        let input = merged["input"].as_array().unwrap();
        assert_eq!(input.len(), 1);
        assert_eq!(input[0]["content"][0]["text"], "带图");
        assert_eq!(input[0]["attachments"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn gateway_ids_are_prefixed_and_unique() {
        let a = gateway_id();
        let b = gateway_id();
        assert!(a.starts_with(GATEWAY_PREFIX));
        assert_ne!(a, b);
    }

    #[test]
    fn seal_and_open_response_body_compresses_and_stays_compatible_with_legacy_plaintext() {
        let cipher = crate::security::Cipher::for_tests(&[7u8; 32]);
        let large_json = format!(
            "{{\"model\":\"gpt-5\",\"output\":[{}]}}",
            vec![
                "{\"type\":\"output_text\",\"text\":\"重复的响应正文内容用于验证 gzip 压缩\"}";
                120
            ]
            .join(",")
        );
        let raw = large_json.as_bytes();

        let sealed = seal_response_body(&cipher, raw).unwrap();
        assert!(
            sealed.len() < raw.len() / 2,
            "压缩密封后的体积应远小于原文：raw={} sealed={}",
            raw.len(),
            sealed.len()
        );
        let opened = open_response_body(&cipher, &sealed).unwrap();
        assert_eq!(opened, raw);

        // 旧库中未带 AKGZ 魔数、直接 cipher.seal 写入的记录必须 100% 兼容可读
        let legacy_sealed = cipher.seal(raw).unwrap();
        let legacy_opened = open_response_body(&cipher, &legacy_sealed).unwrap();
        assert_eq!(legacy_opened, raw);
    }

    #[tokio::test]
    async fn state_writer_batches_and_respects_in_flight_deletes() {
        let store = crate::storage::Store::new(crate::storage::open_in_memory().await.unwrap());
        let writer = StateWriter::spawn(store.clone());

        let make = |id: &str| {
            Arc::new(ResponseStateRow {
                gateway_id: id.into(),
                group_id: "g_batch".into(),
                logical_model: "gpt-6".into(),
                account_id: Some("acc_1".into()),
                target_id: Some("tgt_1".into()),
                key_id: None,
                endpoint: Some("responses".into()),
                upstream_id: Some(format!("up_{id}")),
                sealed_body: None,
                protocol: Some("openai_responses".into()),
                created_at: 1_000,
                expires_at: 9_999_999_999,
            })
        };

        let kept = make("resp_akh_batch_keep");
        let deleted = make("resp_akh_batch_del");
        {
            let mut pending = crate::sync::lock(&PENDING);
            pending.insert(
                ("g_batch".into(), kept.gateway_id.clone()),
                Arc::clone(&kept),
            );
            pending.insert(
                ("g_batch".into(), deleted.gateway_id.clone()),
                Arc::clone(&deleted),
            );
        }
        writer.enqueue(
            ("g_batch".into(), kept.gateway_id.clone()),
            Arc::clone(&kept),
        );
        writer.enqueue(
            ("g_batch".into(), deleted.gateway_id.clone()),
            Arc::clone(&deleted),
        );
        // 落盘前删除其中一条：批次落盘不得复活它。
        forget_pending("g_batch", &deleted.gateway_id);

        writer.flush().await;

        assert!(
            store
                .response_state(&kept.gateway_id, "g_batch")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .response_state(&deleted.gateway_id, "g_batch")
                .await
                .unwrap()
                .is_none()
        );
        assert!(pending_state("g_batch", &kept.gateway_id).is_none());
    }

    #[tokio::test]
    async fn state_writer_flush_waits_for_overflow_fallback_tasks() {
        let store = crate::storage::Store::new(crate::storage::open_in_memory().await.unwrap());
        let writer = StateWriter::spawn_with_capacity(store.clone(), 1);

        let mut ids = Vec::new();
        for i in 0..12 {
            let id = format!("resp_akh_overflow_{i}");
            let row = Arc::new(ResponseStateRow {
                gateway_id: id.clone(),
                group_id: "g_overflow".into(),
                logical_model: "gpt-6".into(),
                account_id: Some("acc_1".into()),
                target_id: Some("tgt_1".into()),
                key_id: None,
                endpoint: Some("responses".into()),
                upstream_id: Some(format!("up_{i}")),
                sealed_body: None,
                protocol: Some("openai_responses".into()),
                created_at: 1_000,
                expires_at: 9_999_999_999,
            });
            crate::sync::lock(&PENDING).insert(("g_overflow".into(), id.clone()), Arc::clone(&row));
            writer.enqueue(("g_overflow".into(), id.clone()), row);
            ids.push(id);
        }

        writer.flush().await;

        for id in &ids {
            assert!(
                store
                    .response_state(id, "g_overflow")
                    .await
                    .unwrap()
                    .is_some(),
                "flush 返回后溢出回退写入的状态 {id} 必须已落盘"
            );
            assert!(pending_state("g_overflow", id).is_none());
        }
    }

    #[tokio::test]
    async fn flush_state_batch_retains_pending_on_failure_and_commits_on_retry() {
        let store = crate::storage::Store::new(crate::storage::open_in_memory().await.unwrap());
        // 临时改名表制造一次落盘失败，验证失败条目不会从 PENDING 中静默丢失。
        sqlx::query("ALTER TABLE response_states RENAME TO response_states_hidden")
            .execute(store.pool())
            .await
            .unwrap();

        let id = "resp_akh_retry_ok".to_string();
        let row = Arc::new(ResponseStateRow {
            gateway_id: id.clone(),
            group_id: "g_retry".into(),
            logical_model: "gpt-6".into(),
            account_id: Some("acc_1".into()),
            target_id: Some("tgt_1".into()),
            key_id: None,
            endpoint: Some("responses".into()),
            upstream_id: Some("up_retry".into()),
            sealed_body: None,
            protocol: Some("openai_responses".into()),
            created_at: 1_000,
            expires_at: 9_999_999_999,
        });
        let slot = ("g_retry".to_string(), id.clone());
        crate::sync::lock(&PENDING).insert(slot.clone(), Arc::clone(&row));

        let mut batch = vec![PendingWrite {
            slot,
            record: row,
            attempts: 0,
        }];
        let had_retry = flush_state_batch(&store, &mut batch).await;
        assert!(had_retry, "写入失败必须返回需重试标志");
        assert_eq!(batch.len(), 1, "失败条目必须保留在待重试队列中");
        assert!(
            pending_state("g_retry", &id).is_some(),
            "重试期间条目必须仍留在 PENDING 对外可见"
        );

        // 恢复表后重试落盘，必须成功入库并清理 PENDING。
        sqlx::query("ALTER TABLE response_states_hidden RENAME TO response_states")
            .execute(store.pool())
            .await
            .unwrap();
        let had_retry = flush_state_batch(&store, &mut batch).await;
        assert!(!had_retry);
        assert!(batch.is_empty());
        assert!(pending_state("g_retry", &id).is_none());
        assert!(
            store
                .response_state(&id, "g_retry")
                .await
                .unwrap()
                .is_some()
        );
    }
}
