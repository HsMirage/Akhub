//! 统一有状态/异步资源直连代理（`DirectResourceProxy`）。
//!
//! 覆盖所有按上游资源 ID 绑定原账号与原凭据的生命周期接口：
//! - OpenAI Videos：`/v1/videos`、`GET/DELETE /v1/videos/{id}`、`GET /v1/videos/{id}/content`、`POST /v1/videos/{id}/remix`
//! - Ark / Seedance 视频任务：`GET/DELETE /api/v3/contents/generations/tasks/{task_id}`
//! - MiniMax 原生视频与文件：`GET /v1/query/video_generation?task_id=...`、`GET /v1/files/retrieve?file_id=...`
//! - OpenAI Files：`/v1/files`、`GET/DELETE /v1/files/{id}`、`GET /v1/files/{id}/content`
//! - OpenAI Batches：`/v1/batches`、`GET /v1/batches/{id}`、`POST /v1/batches/{id}/cancel`
//! - Anthropic Message Batches：`/v1/messages/batches`、`GET/DELETE /v1/messages/batches/{id}`、`GET .../results`、`POST .../cancel`
//! - Gemini 有状态资源：`GET /v1beta/operations/{*op}`、`GET /v1beta/models/{model}/operations/{*op}`、
//!   `GET/PATCH/DELETE /v1beta/{cachedContents|files|interactions}/{*id}`
//!
//! 核心不变量：
//! 1. 严格组内隔离：通过 `store.lookup_upstream_resource(group_id, kind, id, now)` 与
//!    `group.resolve_resource_target(&row.target_id, &row.account_id)` 定位，绝不跨组访问、
//!    绝不命中已停用账号；
//! 2. 凭据钉死：优先使用建单时的 `key_digest`（且仅限启用中的凭据）；
//! 3. 零全量缓冲二进制流式下载：`/content` 与 `/results` 直接流式透传 `bytes_stream()`，
//!    无 64 MiB 上限，仅使用首包头超时与逐块空闲超时；
//! 4. 安全 3xx 重定向处理：公网 `Location` 直接 3xx 回传给客户端（零双倍带宽），
//!    内网 `Location` 仅在账号开启 `allow_private_network` 时剥离鉴权头由网关代取，
//!    否则按 SSRF 拒绝。

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use futures::StreamExt as _;
use reqwest::Url;
use serde_json::{Value, json};

use crate::app::SharedState;
use crate::auth;
use crate::config::{GroupView, TargetView};
use crate::domain::{Account, Protocol};
use crate::gateway::error::{CLIENT_GONE, ErrorCode, GatewayError};
use crate::gateway::media::{self, VideoResourceMeta};
use crate::gateway::passthrough::{self, unavailable_code};
use crate::gateway::stream;
use crate::health;
use crate::security::redact::ErrorRedactor;
use crate::security::url_guard::{self, UrlGuardError};
use crate::storage::store::{AttemptRecord, RequestRecord, UpstreamResourceRow};
use crate::upstream::{self, Endpoint, ResourceKind};

/// 轻量化 JSON 轮询/查询/删除接口的上游超时。
const POLL_TIMEOUT: Duration = Duration::from_secs(30);

/// 二进制下载流等待上游返回响应头的超时上限（不限制总传输时长）。
const STREAM_HEADER_TIMEOUT: Duration = Duration::from_secs(60);

/// 非 2xx 错误体在二进制端点上的最大读取字节数。
const MAX_ERROR_BODY_BYTES: usize = 1024 * 1024;

/// 内网代取重定向时的最大跳数。
const MAX_INTERNAL_REDIRECTS: usize = 3;

/// 二进制流式下载需要透传给客户端的响应头白名单（不含 `Cache-Control`，由网关强制 `no-store`）。
const BINARY_FORWARD_HEADERS: &[HeaderName] = &[
    header::CONTENT_TYPE,
    header::CONTENT_LENGTH,
    header::CONTENT_DISPOSITION,
    header::ACCEPT_RANGES,
    header::CONTENT_RANGE,
    header::ETAG,
    header::LAST_MODIFIED,
];

/// 单次资源直连请求的描述。
struct ResourceRequest<'a> {
    endpoint: Endpoint,
    kind: ResourceKind,
    method: Method,
    /// 按优先级尝试的资源定位 ID（例如 Gemini 先查 `operations/<id>` 再回退 `<id>`）。
    lookup_ids: Vec<String>,
    /// 上游路径固定后缀（如 `"v1/videos"`）。
    upstream_suffix: String,
    /// 追加在固定后缀之后的不可信路径段（经 `build_dynamic_url` 编码防穿越）。
    upstream_segments: Vec<String>,
    /// 若为 `true`，当存在匹配行且行 `resource_id` 含前缀路径（如 Gemini `models/.../operations/...`）时，
    /// 直接按 `row.resource_id` 切分构造上游路径。
    prefer_row_path_under_v1beta: bool,
    /// 是否按二进制流式直通（无 64 MiB 上限 + 安全 3xx 重定向）。
    binary_stream: bool,
    /// 是否允许通过 `?key=` 查询参数鉴权（Gemini 原生接口）。
    allow_query_key: bool,
    /// 下游原始请求头与查询串。
    headers: &'a HeaderMap,
    raw_query: Option<&'a str>,
    /// 可选请求体（用于 `POST .../remix`、`PATCH /v1beta/...`）。
    body: Option<Body>,
}

/// 统一的直连资源代理执行器。
pub struct DirectResourceProxy;

impl DirectResourceProxy {
    async fn execute(state: SharedState, req: ResourceRequest<'_>) -> Response {
        let started = Instant::now();
        let started_unix = crate::storage::now_unix();
        let request_id = format!("req_{}", ulid::Ulid::generate());
        let protocol = req.endpoint.protocol();

        let credential = if req.allow_query_key {
            auth::extract_credential_with_query(req.headers, req.raw_query)
        } else {
            auth::extract_credential(req.headers)
        };
        let credential = match credential {
            Ok(cred) => cred,
            Err(error) => {
                return error
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
            }
        };

        let config = state.config.current();
        let group = match auth::authenticate(&config, &state.key_digest, &credential) {
            Ok(group) => Arc::clone(group),
            Err(error) => {
                return error
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
            }
        };

        // 1. 严格按分组查找资源归属。
        let mut lookup_ids = req.lookup_ids;
        if req.kind == ResourceKind::GeminiOperation {
            expand_gemini_operation_lookup_ids(&group, &mut lookup_ids);
        }
        let mut found: Option<UpstreamResourceRow> = None;
        for candidate_id in &lookup_ids {
            if candidate_id.is_empty() {
                continue;
            }
            match state
                .store
                .lookup_upstream_resource(
                    &group.group.id,
                    req.kind.as_str(),
                    candidate_id,
                    started_unix,
                )
                .await
            {
                Ok(Some(row)) => {
                    found = Some(row);
                    break;
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(%error, request_id, kind = req.kind.as_str(), "查询上游资源定位失败");
                    return GatewayError::new(ErrorCode::InternalError, "读取资源定位失败")
                        .with_protocol(protocol)
                        .with_request_id(request_id)
                        .into_response();
                }
            }
        }
        // `GET /v1/videos/{id}/content` 兼容由 Ark / MiniMax / Gemini Veo 入口适配到 OpenAI Videos 的下载回落。
        if found.is_none()
            && req.endpoint == Endpoint::VideosContent
            && let Some(candidate_id) = lookup_ids.first().filter(|id| !id.is_empty())
        {
            if let Ok(Some(ark_row)) = state
                .store
                .lookup_upstream_resource(
                    &group.group.id,
                    ResourceKind::ArkVideoTask.as_str(),
                    candidate_id,
                    started_unix,
                )
                .await
                && VideoResourceMeta::parse(ark_row.meta_json.as_deref())
                    .and_then(|m| m.upstream_adapter)
                    .as_deref()
                    == Some(VideoResourceMeta::ADAPTER_ARK_TO_OPENAI)
            {
                found = Some(ark_row);
            }
            if found.is_none() {
                for mm_kind in [ResourceKind::MinimaxVideoTask, ResourceKind::MinimaxFile] {
                    if let Ok(Some(mm_row)) = state
                        .store
                        .lookup_upstream_resource(
                            &group.group.id,
                            mm_kind.as_str(),
                            candidate_id,
                            started_unix,
                        )
                        .await
                        && VideoResourceMeta::parse(mm_row.meta_json.as_deref())
                            .and_then(|m| m.upstream_adapter)
                            .as_deref()
                            == Some(VideoResourceMeta::ADAPTER_MINIMAX_TO_OPENAI)
                    {
                        found = Some(mm_row);
                        break;
                    }
                }
            }
            if found.is_none() {
                let mut op_candidates = vec![format!("operations/{candidate_id}")];
                for model_name in group.models.keys() {
                    op_candidates.push(format!("models/{model_name}/operations/{candidate_id}"));
                }
                for op_id in op_candidates {
                    if let Ok(Some(op_row)) = state
                        .store
                        .lookup_upstream_resource(
                            &group.group.id,
                            ResourceKind::GeminiOperation.as_str(),
                            &op_id,
                            started_unix,
                        )
                        .await
                        && VideoResourceMeta::parse(op_row.meta_json.as_deref())
                            .and_then(|m| m.upstream_adapter)
                            .as_deref()
                            == Some(VideoResourceMeta::ADAPTER_GEMINI_VEO_TO_OPENAI)
                    {
                        found = Some(op_row);
                        break;
                    }
                }
            }
        }
        let Some(row) = found else {
            return missing_resource(
                &state,
                &group.group.id,
                req.endpoint,
                protocol,
                &request_id,
                started_unix,
                started,
            );
        };

        // 2. 严格在当前分组内解析目标，且要求账号处于启用状态。
        let Some(target) = group
            .resolve_resource_target(&row.target_id, &row.account_id)
            .cloned()
        else {
            return missing_resource(
                &state,
                &group.group.id,
                req.endpoint,
                protocol,
                &request_id,
                started_unix,
                started,
            );
        };

        // 3. 凭据钉死：优先使用原建单 Key（必须处于启用态），否则退回账号首个启用 Key。
        let upstream_cred = {
            let credentials = state.runtime.credentials.current();
            (!row.key_digest.is_empty())
                .then_some(row.key_digest.as_str())
                .and_then(|digest| credentials.enabled_by_digest(&row.account_id, digest))
                .or_else(|| credentials.first_enabled(&row.account_id))
                .cloned()
        };
        let Some(upstream_cred) = upstream_cred else {
            tracing::warn!(
                request_id,
                account = target.account.name,
                kind = req.kind.as_str(),
                "账号没有可用凭据，无法访问上游资源"
            );
            return GatewayError::new(
                ErrorCode::UpstreamExhausted,
                format!("账号「{}」没有可用凭据", target.account.name),
            )
            .with_protocol(protocol)
            .with_request_id(request_id)
            .into_response();
        };

        // 4. 若请求携带正文，先在占用上游准入前按上限读入。
        let (request_body_bytes, request_content_type) = match req.body {
            Some(body) => {
                let max_bytes = state.settings.get().max_request_bytes;
                match read_bounded_body(body, max_bytes, protocol).await {
                    Ok(bytes) => {
                        let ct = req.headers.get(header::CONTENT_TYPE).cloned();
                        (Some(bytes), ct)
                    }
                    Err(error) => return error.with_request_id(request_id).into_response(),
                }
            }
            None => (None, None),
        };
        let request_bytes = request_body_bytes.as_ref().map_or(0, Bytes::len);

        // 5. 复用统一健康与并发/限流准入。
        let caller = health::Caller {
            account_id: &target.account.id,
            key_id: Some(upstream_cred.credential_digest.as_str()),
            target_id: &target.target.id,
        };
        let limits = health::AdmissionLimits {
            account: target.account.limits,
            key: upstream_cred.limits,
            target: target.target.limits,
        };
        let admission = match state.runtime.health.try_admit(caller, limits, 0) {
            Ok(admission) => admission,
            Err(reason) => {
                let code = unavailable_code(reason);
                return GatewayError::new(
                    code,
                    format!("账号「{}」暂时不可用（{reason:?}）", target.account.name),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        };

        let video_meta = VideoResourceMeta::parse(row.meta_json.as_deref());
        let video_adapter = video_meta
            .as_ref()
            .and_then(|m| m.upstream_adapter.as_deref());
        let logical_model = (!row.logical_model.is_empty()).then(|| row.logical_model.clone());

        // `DELETE /v1/videos/{id}` 命中 MiniMax / Gemini Veo（上游无删除接口）：仅清理本地定位表。
        if req.endpoint == Endpoint::VideosDelete
            && matches!(
                video_adapter,
                Some(
                    VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX
                        | VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO
                )
            )
        {
            if let Err(error) = state
                .store
                .delete_upstream_resource(
                    &group.group.id,
                    req.kind.as_str(),
                    &row.resource_id,
                    &row.account_id,
                )
                .await
            {
                tracing::error!(
                    %error,
                    request_id,
                    kind = req.kind.as_str(),
                    resource_id = row.resource_id,
                    "删除本地跨协议视频资源映射失败"
                );
                admission.settle(health::Outcome::Neutral, None);
                record_resource_call(
                    &state,
                    &group.group.id,
                    req.endpoint,
                    protocol,
                    logical_model.as_deref(),
                    Some(&target),
                    None,
                    &request_id,
                    request_bytes,
                    started_unix,
                    started,
                    &ResourceTrace::default(),
                    ErrorCode::InternalError.status(),
                    Some(ErrorCode::InternalError),
                    stream::UsageBreakdown::default(),
                    false,
                );
                return GatewayError::new(
                    ErrorCode::InternalError,
                    "删除本地视频资源映射失败，请稍后重试",
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
            admission.settle(health::Outcome::Neutral, None);
            record_resource_call(
                &state,
                &group.group.id,
                req.endpoint,
                protocol,
                logical_model.as_deref(),
                Some(&target),
                None,
                &request_id,
                request_bytes,
                started_unix,
                started,
                &ResourceTrace::default(),
                StatusCode::OK,
                None,
                stream::UsageBreakdown::default(),
                false,
            );
            let deleted = json!({
                "id": row.resource_id,
                "object": "video.deleted",
                "deleted": true,
            });
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .header("x-akhub-request-id", &request_id)
                .body(Body::from(deleted.to_string()))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
        }

        // `GET /v1/files/retrieve?file_id=...` 命中 `minimax_videos_to_openai`：探测 OpenAI 下载地址并本地合成。
        if req.endpoint == Endpoint::MinimaxFileRetrieve
            && video_adapter == Some(VideoResourceMeta::ADAPTER_MINIMAX_TO_OPENAI)
        {
            let mut trace = ResourceTrace::default();
            let probe = probe_openai_video_download_url(
                &state,
                &target,
                &upstream_cred,
                &row.resource_id,
                &mut trace,
            )
            .await;
            let download_url =
                probe.unwrap_or_else(|| format!("/v1/videos/{}/content", row.resource_id));
            admission.settle(
                if trace.last_status().is_some_and(|s| s < 400) {
                    health::Outcome::Success
                } else {
                    health::Outcome::Neutral
                },
                None,
            );
            record_resource_call(
                &state,
                &group.group.id,
                req.endpoint,
                protocol,
                logical_model.as_deref(),
                Some(&target),
                Some(&upstream_cred),
                &request_id,
                request_bytes,
                started_unix,
                started,
                &trace,
                StatusCode::OK,
                None,
                stream::UsageBreakdown::default(),
                false,
            );
            let payload = json!({
                "file": {
                    "file_id": row.resource_id,
                    "download_url": download_url,
                },
                "base_resp": {"status_code": 0, "status_msg": "success"},
            });
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .header("x-akhub-request-id", &request_id)
                .body(Body::from(payload.to_string()))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
        }

        // `GET /v1/videos/{id}/content` 命中 `openai_videos_to_{ark,minimax,gemini_veo}`：
        // 先从缓存或上游任务查询视频下载地址；同源 Gemini 文件下载带鉴权流式回传，
        // 其余公网 URL 直接返回 302 + Location，内网（若允许）脱鉴权流式回落下载。
        if req.endpoint == Endpoint::VideosContent
            && matches!(
                video_adapter,
                Some(
                    VideoResourceMeta::ADAPTER_OPENAI_TO_ARK
                        | VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX
                        | VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO
                )
            )
        {
            let resp = handle_adapted_video_content(AdaptedContentContext {
                state: Arc::clone(&state),
                group_id: group.group.id.clone(),
                row,
                meta: video_meta.unwrap_or_default(),
                target,
                credential: upstream_cred,
                endpoint: req.endpoint,
                protocol,
                request_id,
                started_unix,
                started,
                admission,
                downstream_headers: req.headers,
                raw_query: req.raw_query,
            })
            .await;
            return state.runtime.track_response(resp);
        }

        let mut trace = ResourceTrace::default();
        // 6. 构造防穿越且带白名单查询参数的上游 URL（`?key=` 强制剥离）。
        // 若资源由跨协议视频适配器创建，将轮询/删除/取消/下载路径、方法及鉴权端点动态映射到实际承接的上游协议。
        let encoded_mm_query = (req.endpoint == Endpoint::VideosRetrieve
            && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX))
        .then(|| encode_query_pair("task_id", &row.resource_id));
        let (
            effective_method,
            effective_upstream_endpoint,
            effective_prefer_v1beta,
            effective_row_id,
            effective_suffix,
            effective_segments,
            effective_query,
        ): (
            Method,
            Endpoint,
            bool,
            &str,
            String,
            Vec<String>,
            Option<&str>,
        ) = match (req.endpoint, video_adapter) {
            (
                Endpoint::VideosRetrieve | Endpoint::VideosDelete,
                Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK),
            ) => (
                req.method.clone(),
                if req.endpoint == Endpoint::VideosDelete {
                    Endpoint::ArkVideoTasksDelete
                } else {
                    Endpoint::ArkVideoTasksGet
                },
                false,
                &row.resource_id,
                "api/v3/contents/generations/tasks".to_string(),
                vec![row.resource_id.clone()],
                None,
            ),
            (Endpoint::VideosCancel, Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK)) => (
                Method::DELETE,
                Endpoint::ArkVideoTasksDelete,
                false,
                &row.resource_id,
                "api/v3/contents/generations/tasks".to_string(),
                vec![row.resource_id.clone()],
                None,
            ),
            (
                Endpoint::ArkVideoTasksGet | Endpoint::ArkVideoTasksDelete,
                Some(VideoResourceMeta::ADAPTER_ARK_TO_OPENAI),
            ) => (
                req.method.clone(),
                if req.endpoint == Endpoint::ArkVideoTasksDelete {
                    Endpoint::VideosDelete
                } else {
                    Endpoint::VideosRetrieve
                },
                false,
                &row.resource_id,
                "v1/videos".to_string(),
                vec![row.resource_id.clone()],
                None,
            ),
            (Endpoint::VideosRetrieve, Some(VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX)) => (
                req.method.clone(),
                Endpoint::MinimaxVideoQuery,
                false,
                &row.resource_id,
                "v1/query/video_generation".to_string(),
                Vec::new(),
                encoded_mm_query.as_deref(),
            ),
            (Endpoint::MinimaxVideoQuery, Some(VideoResourceMeta::ADAPTER_MINIMAX_TO_OPENAI)) => (
                req.method.clone(),
                Endpoint::VideosRetrieve,
                false,
                &row.resource_id,
                "v1/videos".to_string(),
                vec![row.resource_id.clone()],
                None,
            ),
            (Endpoint::VideosRetrieve, Some(VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO)) => {
                let Some(op_name) = video_meta
                    .as_ref()
                    .and_then(|m| m.operation_name.as_deref())
                    .filter(|s| !s.is_empty())
                else {
                    admission.settle(health::Outcome::Fault, None);
                    return GatewayError::new(
                        ErrorCode::UpstreamProtocolError,
                        "Gemini Veo 视频定位记录缺少原始 operation name",
                    )
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
                };
                (
                    req.method.clone(),
                    Endpoint::GeminiOperations,
                    true,
                    op_name,
                    "v1beta/operations".to_string(),
                    Vec::new(),
                    None,
                )
            }
            (Endpoint::GeminiOperations, Some(VideoResourceMeta::ADAPTER_GEMINI_VEO_TO_OPENAI)) => {
                let upstream_vid = video_meta
                    .as_ref()
                    .and_then(|m| m.upstream_video_id.as_deref())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&row.resource_id)
                    .to_string();
                (
                    req.method.clone(),
                    Endpoint::VideosRetrieve,
                    false,
                    &row.resource_id,
                    "v1/videos".to_string(),
                    vec![upstream_vid],
                    None,
                )
            }
            (Endpoint::VideosContent, Some(VideoResourceMeta::ADAPTER_GEMINI_VEO_TO_OPENAI)) => {
                let upstream_vid = video_meta
                    .as_ref()
                    .and_then(|m| m.upstream_video_id.as_deref())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&row.resource_id)
                    .to_string();
                (
                    req.method.clone(),
                    Endpoint::VideosContent,
                    false,
                    &row.resource_id,
                    "v1/videos".to_string(),
                    vec![upstream_vid, "content".to_string()],
                    req.raw_query,
                )
            }
            _ => (
                req.method.clone(),
                req.endpoint,
                req.prefer_row_path_under_v1beta,
                &row.resource_id,
                req.upstream_suffix,
                req.upstream_segments,
                req.raw_query,
            ),
        };
        let allow_update_mask =
            req.kind == ResourceKind::GeminiCachedContent && effective_method == Method::PATCH;
        let url_result = build_resource_upstream_url(
            &target.account.base_url,
            effective_prefer_v1beta,
            effective_row_id,
            &effective_suffix,
            &effective_segments,
            effective_query,
            allow_update_mask,
        );
        let url = match url_result {
            Ok(url) => url,
            Err(error) => {
                admission.settle(health::Outcome::Neutral, None);
                return GatewayError::new(
                    ErrorCode::InternalError,
                    format!(
                        "账号「{}」的 Base URL 无法构造资源地址：{error}",
                        target.account.name
                    ),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        };

        if let Err(error) =
            url_guard::assert_resolvable(&url, target.account.allow_private_network).await
        {
            admission.settle(health::Outcome::Neutral, None);
            return GatewayError::new(
                ErrorCode::InternalError,
                format!("账号「{}」的目标地址被拒绝：{error}", target.account.name),
            )
            .with_protocol(protocol)
            .with_request_id(request_id)
            .into_response();
        }

        // 7. 构造上游请求头：按实际承接的上游端点注入鉴权头与白名单透传头；二进制端点追加 Range 头。
        let content_type_hdr =
            request_content_type.unwrap_or_else(|| HeaderValue::from_static("application/json"));
        let mut upstream_headers = match upstream::build_headers_with_content_type(
            effective_upstream_endpoint,
            upstream_cred.secret.as_ref(),
            req.headers,
            content_type_hdr,
        ) {
            Ok(h) => h,
            Err(error) => {
                admission.settle(health::Outcome::Neutral, None);
                return GatewayError::new(
                    ErrorCode::InternalError,
                    format!("构造上游请求头失败：{error}"),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        };
        if request_body_bytes.as_ref().is_none_or(Bytes::is_empty) {
            upstream_headers.remove(header::CONTENT_TYPE);
        }
        if req.binary_stream {
            upstream::copy_range_headers(req.headers, &mut upstream_headers);
        }

        // 8. 发送上游请求（二进制流用响应头超时，JSON 用 POLL_TIMEOUT 或 request_timeout）。
        // Ark 仅允许取消排队中的任务；对终态任务发 DELETE 会直接删掉记录，因此先 GET 校验状态。
        let client = state
            .upstream
            .http_for(target.account.allow_private_network);
        if req.endpoint == Endpoint::VideosCancel
            && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK)
        {
            let mut probe_headers = upstream_headers.clone();
            probe_headers.remove(header::CONTENT_TYPE);
            trace.sent(Endpoint::ArkVideoTasksGet, true);
            let probe_res = client
                .get(url.clone())
                .headers(probe_headers)
                .timeout(POLL_TIMEOUT)
                .send()
                .await
                .map_err(SendFail::Reqwest);
            let probe_response = match probe_res {
                Ok(resp) => resp,
                Err(fail) => {
                    admission.settle(health::Outcome::Fault, None);
                    let code = fail.error_code();
                    record_resource_call(
                        &state,
                        &group.group.id,
                        req.endpoint,
                        protocol,
                        logical_model.as_deref(),
                        Some(&target),
                        Some(&upstream_cred),
                        &request_id,
                        request_bytes,
                        started_unix,
                        started,
                        &trace,
                        code.status(),
                        Some(code),
                        stream::UsageBreakdown::default(),
                        false,
                    );
                    return GatewayError::new(
                        code,
                        format!("账号「{}」的取消前状态查询失败", target.account.name),
                    )
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
                }
            };
            let probe_status = probe_response.status();
            trace.received(probe_status);
            let probe_headers = probe_response.headers().clone();
            let probe_bytes = match passthrough::read_upstream_body(
                probe_response,
                passthrough::MAX_UPSTREAM_BODY_BYTES,
            )
            .await
            {
                Ok(b) => b,
                Err(_) => {
                    admission.settle(health::Outcome::Fault, None);
                    record_resource_call(
                        &state,
                        &group.group.id,
                        req.endpoint,
                        protocol,
                        logical_model.as_deref(),
                        Some(&target),
                        Some(&upstream_cred),
                        &request_id,
                        request_bytes,
                        started_unix,
                        started,
                        &trace,
                        ErrorCode::UpstreamProtocolError.status(),
                        Some(ErrorCode::UpstreamProtocolError),
                        stream::UsageBreakdown::default(),
                        false,
                    );
                    return GatewayError::new(
                        ErrorCode::UpstreamProtocolError,
                        "读取 Ark 任务状态响应失败",
                    )
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
                }
            };
            if !probe_status.is_success() {
                let outcome = if probe_status.is_server_error() {
                    health::Outcome::Fault
                } else {
                    health::Outcome::Success
                };
                admission.settle(outcome, None);
                record_resource_call(
                    &state,
                    &group.group.id,
                    req.endpoint,
                    protocol,
                    logical_model.as_deref(),
                    Some(&target),
                    Some(&upstream_cred),
                    &request_id,
                    request_bytes,
                    started_unix,
                    started,
                    &trace,
                    probe_status,
                    None,
                    stream::UsageBreakdown::default(),
                    false,
                );
                let redactor = ErrorRedactor::new(
                    &target.account.name,
                    &target.account.base_url,
                    upstream_cred.secret.as_ref(),
                );
                let mut resp = crate::gateway::error::upstream_response(
                    probe_status,
                    protocol,
                    &request_id,
                    redactor.payload(&serde_json::from_slice(&probe_bytes).unwrap_or(Value::Null)),
                );
                resp.headers_mut()
                    .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                if let Some(value) = probe_headers.get(header::RETRY_AFTER) {
                    resp.headers_mut()
                        .insert(header::RETRY_AFTER, value.clone());
                }
                return resp;
            }
            let current_status = serde_json::from_slice::<Value>(&probe_bytes)
                .ok()
                .and_then(|v| {
                    v.get("status")
                        .and_then(Value::as_str)
                        .map(|s| s.trim().to_ascii_lowercase())
                });
            if !matches!(current_status.as_deref(), Some("queued" | "pending")) {
                let state_label = current_status.as_deref().unwrap_or("unknown");
                admission.settle(health::Outcome::Success, None);
                record_resource_call(
                    &state,
                    &group.group.id,
                    req.endpoint,
                    protocol,
                    logical_model.as_deref(),
                    Some(&target),
                    Some(&upstream_cred),
                    &request_id,
                    request_bytes,
                    started_unix,
                    started,
                    &trace,
                    StatusCode::CONFLICT,
                    None,
                    stream::UsageBreakdown::default(),
                    false,
                );
                let err_body = json!({
                    "error": {
                        "message": format!("仅排队中的 Ark 视频任务允许取消，当前状态：{state_label}"),
                        "type": "invalid_request_error",
                        "code": "video_not_cancellable",
                    }
                });
                return Response::builder()
                    .status(StatusCode::CONFLICT)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CACHE_CONTROL, "no-store")
                    .header("x-akhub-request-id", &request_id)
                    .body(Body::from(err_body.to_string()))
                    .unwrap_or_else(|_| StatusCode::CONFLICT.into_response());
            }
        }
        let mut builder = client
            .request(effective_method.clone(), url.clone())
            .headers(upstream_headers);
        if let Some(body_bytes) = request_body_bytes
            && !body_bytes.is_empty()
        {
            builder = builder.body(body_bytes);
        }

        trace.sent(effective_upstream_endpoint, true);
        let send_result = if req.binary_stream {
            tokio::time::timeout(STREAM_HEADER_TIMEOUT, builder.send())
                .await
                .map_err(|_| SendFail::Timeout)
                .and_then(|res| res.map_err(SendFail::Reqwest))
        } else {
            let timeout = if matches!(effective_method, Method::POST | Method::PATCH) {
                state.settings.get().request_timeout
            } else {
                POLL_TIMEOUT
            };
            builder
                .timeout(timeout)
                .send()
                .await
                .map_err(SendFail::Reqwest)
        };

        let response = match send_result {
            Ok(response) => response,
            Err(fail) => {
                admission.settle(health::Outcome::Fault, None);
                let code = fail.error_code();
                record_resource_call(
                    &state,
                    &group.group.id,
                    req.endpoint,
                    protocol,
                    logical_model.as_deref(),
                    Some(&target),
                    Some(&upstream_cred),
                    &request_id,
                    request_bytes,
                    started_unix,
                    started,
                    &trace,
                    code.status(),
                    Some(code),
                    stream::UsageBreakdown::default(),
                    req.binary_stream,
                );
                return GatewayError::new(
                    code,
                    format!("账号「{}」的资源请求失败", target.account.name),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        };

        trace.received(response.status());
        if req.binary_stream {
            let resp = handle_binary_response(BinaryContext {
                trace,
                state: Arc::clone(&state),
                group_id: group.group.id.clone(),
                target,
                credential: upstream_cred,
                endpoint: req.endpoint,
                protocol,
                logical_model,
                request_id,
                request_bytes,
                started_unix,
                started,
                admission,
                upstream_url: url,
                downstream_headers: req.headers,
                response,
            })
            .await;
            return state.runtime.track_response(resp);
        }

        let resp = handle_json_response(JsonContext {
            trace,
            state: Arc::clone(&state),
            group_id: group.group.id.clone(),
            row,
            target,
            credential: upstream_cred,
            endpoint: req.endpoint,
            kind: req.kind,
            method: effective_method,
            protocol,
            request_id,
            request_bytes,
            started_unix,
            started,
            admission,
            response,
        })
        .await;
        state.runtime.track_response(resp)
    }
}

enum SendFail {
    Timeout,
    Reqwest(reqwest::Error),
}

impl SendFail {
    fn error_code(&self) -> ErrorCode {
        match self {
            Self::Timeout => ErrorCode::UpstreamTimeout,
            Self::Reqwest(error) if error.is_timeout() => ErrorCode::UpstreamTimeout,
            Self::Reqwest(_) => ErrorCode::UpstreamExhausted,
        }
    }
}

struct BinaryContext<'a> {
    trace: ResourceTrace,
    state: SharedState,
    group_id: String,
    target: TargetView,
    credential: Arc<crate::credential::Credential>,
    endpoint: Endpoint,
    protocol: Protocol,
    logical_model: Option<String>,
    request_id: String,
    request_bytes: usize,
    started_unix: i64,
    started: Instant,
    admission: health::Admission,
    upstream_url: Url,
    downstream_headers: &'a HeaderMap,
    response: reqwest::Response,
}

async fn handle_binary_response(mut ctx: BinaryContext<'_>) -> Response {
    let mut current_url = ctx.upstream_url;
    let mut response = ctx.response;
    let mut hops = 0usize;

    // 安全 3xx 重定向循环：公网 URL 直接返回 3xx + Location，内网 URL 仅在允许内网时脱凭据代取。
    while is_redirect_status(response.status()) {
        let status = response.status();
        let Some(raw_location) = response
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            break;
        };

        let redirect_url = match resolve_redirect_url(&current_url, raw_location) {
            Ok(url) => url,
            Err(reason) => {
                ctx.admission.settle(health::Outcome::Fault, None);
                record_resource_call(
                    &ctx.state,
                    &ctx.group_id,
                    ctx.endpoint,
                    ctx.protocol,
                    ctx.logical_model.as_deref(),
                    Some(&ctx.target),
                    Some(&ctx.credential),
                    &ctx.request_id,
                    ctx.request_bytes,
                    ctx.started_unix,
                    ctx.started,
                    &ctx.trace,
                    StatusCode::BAD_GATEWAY,
                    Some(ErrorCode::UpstreamProtocolError),
                    stream::UsageBreakdown::default(),
                    true,
                );
                return GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    format!("上游重定向目标不合法：{reason}"),
                )
                .with_protocol(ctx.protocol)
                .with_request_id(ctx.request_id)
                .into_response();
            }
        };

        match url_guard::assert_resolvable(&redirect_url, false).await {
            Ok(()) => {
                // 合法公网 URL：直接返回 3xx + Location 给客户端（零双倍带宽，兼容 curl -L / SDK）。
                ctx.admission.settle(health::Outcome::Success, None);
                record_resource_call(
                    &ctx.state,
                    &ctx.group_id,
                    ctx.endpoint,
                    ctx.protocol,
                    ctx.logical_model.as_deref(),
                    Some(&ctx.target),
                    Some(&ctx.credential),
                    &ctx.request_id,
                    ctx.request_bytes,
                    ctx.started_unix,
                    ctx.started,
                    &ctx.trace,
                    status,
                    None,
                    stream::UsageBreakdown::default(),
                    true,
                );
                return Response::builder()
                    .status(status)
                    .header(header::LOCATION, redirect_url.as_str())
                    .header(header::CACHE_CONTROL, "no-store")
                    .header("x-akhub-request-id", &ctx.request_id)
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
            Err(UrlGuardError::BlockedAddress(_)) if ctx.target.account.allow_private_network => {
                // 内网目标且账号显式允许内网：网关内部代取，严格剥离全部鉴权头，避免暴露内网地址。
                if hops >= MAX_INTERNAL_REDIRECTS {
                    ctx.admission.settle(health::Outcome::Fault, None);
                    record_resource_call(
                        &ctx.state,
                        &ctx.group_id,
                        ctx.endpoint,
                        ctx.protocol,
                        ctx.logical_model.as_deref(),
                        Some(&ctx.target),
                        Some(&ctx.credential),
                        &ctx.request_id,
                        ctx.request_bytes,
                        ctx.started_unix,
                        ctx.started,
                        &ctx.trace,
                        StatusCode::BAD_GATEWAY,
                        Some(ErrorCode::UpstreamProtocolError),
                        stream::UsageBreakdown::default(),
                        true,
                    );
                    return GatewayError::new(
                        ErrorCode::UpstreamProtocolError,
                        "上游内网重定向次数过多",
                    )
                    .with_protocol(ctx.protocol)
                    .with_request_id(ctx.request_id)
                    .into_response();
                }
                hops += 1;
                let mut safe_headers = HeaderMap::new();
                upstream::copy_range_headers(ctx.downstream_headers, &mut safe_headers);
                ctx.trace.sent(ctx.endpoint, false);
                let next_resp = tokio::time::timeout(
                    STREAM_HEADER_TIMEOUT,
                    ctx.state
                        .upstream
                        .http_for(true)
                        .get(redirect_url.clone())
                        .headers(safe_headers)
                        .send(),
                )
                .await;
                match next_resp {
                    Ok(Ok(next)) => {
                        ctx.trace.received(next.status());
                        current_url = redirect_url;
                        response = next;
                        continue;
                    }
                    Ok(Err(error)) => {
                        let code = if error.is_timeout() {
                            ErrorCode::UpstreamTimeout
                        } else {
                            ErrorCode::UpstreamExhausted
                        };
                        ctx.admission.settle(health::Outcome::Fault, None);
                        record_resource_call(
                            &ctx.state,
                            &ctx.group_id,
                            ctx.endpoint,
                            ctx.protocol,
                            ctx.logical_model.as_deref(),
                            Some(&ctx.target),
                            Some(&ctx.credential),
                            &ctx.request_id,
                            ctx.request_bytes,
                            ctx.started_unix,
                            ctx.started,
                            &ctx.trace,
                            code.status(),
                            Some(code),
                            stream::UsageBreakdown::default(),
                            true,
                        );
                        return GatewayError::new(code, "跟随内网重定向获取资源失败")
                            .with_protocol(ctx.protocol)
                            .with_request_id(ctx.request_id)
                            .into_response();
                    }
                    Err(_) => {
                        ctx.admission.settle(health::Outcome::Fault, None);
                        record_resource_call(
                            &ctx.state,
                            &ctx.group_id,
                            ctx.endpoint,
                            ctx.protocol,
                            ctx.logical_model.as_deref(),
                            Some(&ctx.target),
                            Some(&ctx.credential),
                            &ctx.request_id,
                            ctx.request_bytes,
                            ctx.started_unix,
                            ctx.started,
                            &ctx.trace,
                            ErrorCode::UpstreamTimeout.status(),
                            Some(ErrorCode::UpstreamTimeout),
                            stream::UsageBreakdown::default(),
                            true,
                        );
                        return GatewayError::new(ErrorCode::UpstreamTimeout, "跟随内网重定向超时")
                            .with_protocol(ctx.protocol)
                            .with_request_id(ctx.request_id)
                            .into_response();
                    }
                }
            }
            Err(_) => {
                // 内网地址且未允许内网，或 DNS 解析失败 -> SSRF 防护拒绝。
                ctx.admission.settle(health::Outcome::Fault, None);
                record_resource_call(
                    &ctx.state,
                    &ctx.group_id,
                    ctx.endpoint,
                    ctx.protocol,
                    ctx.logical_model.as_deref(),
                    Some(&ctx.target),
                    Some(&ctx.credential),
                    &ctx.request_id,
                    ctx.request_bytes,
                    ctx.started_unix,
                    ctx.started,
                    &ctx.trace,
                    StatusCode::BAD_GATEWAY,
                    Some(ErrorCode::UpstreamProtocolError),
                    stream::UsageBreakdown::default(),
                    true,
                );
                return GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    "上游重定向地址被安全策略拒绝",
                )
                .with_protocol(ctx.protocol)
                .with_request_id(ctx.request_id)
                .into_response();
            }
        }
    }

    let upstream_status = response.status();
    let upstream_headers = response.headers().clone();

    if !upstream_status.is_success() {
        let bytes = match tokio::time::timeout(
            POLL_TIMEOUT,
            passthrough::read_upstream_body(response, MAX_ERROR_BODY_BYTES),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => Bytes::new(),
            Err(_) => {
                ctx.admission.settle(health::Outcome::Fault, None);
                record_resource_call(
                    &ctx.state,
                    &ctx.group_id,
                    ctx.endpoint,
                    ctx.protocol,
                    ctx.logical_model.as_deref(),
                    Some(&ctx.target),
                    Some(&ctx.credential),
                    &ctx.request_id,
                    ctx.request_bytes,
                    ctx.started_unix,
                    ctx.started,
                    &ctx.trace,
                    ErrorCode::UpstreamTimeout.status(),
                    Some(ErrorCode::UpstreamTimeout),
                    stream::UsageBreakdown::default(),
                    true,
                );
                return GatewayError::new(ErrorCode::UpstreamTimeout, "读取上游错误响应正文超时")
                    .with_protocol(ctx.protocol)
                    .with_request_id(ctx.request_id)
                    .into_response();
            }
        };
        let outcome = if upstream_status.is_server_error() {
            health::Outcome::Fault
        } else {
            health::Outcome::Success
        };
        ctx.admission.settle(outcome, None);
        record_resource_call(
            &ctx.state,
            &ctx.group_id,
            ctx.endpoint,
            ctx.protocol,
            ctx.logical_model.as_deref(),
            Some(&ctx.target),
            Some(&ctx.credential),
            &ctx.request_id,
            ctx.request_bytes,
            ctx.started_unix,
            ctx.started,
            &ctx.trace,
            upstream_status,
            None,
            stream::UsageBreakdown::default(),
            true,
        );
        let redactor = ErrorRedactor::new(
            &ctx.target.account.name,
            &ctx.target.account.base_url,
            ctx.credential.secret.as_ref(),
        );
        let mut resp = crate::gateway::error::upstream_response(
            upstream_status,
            ctx.protocol,
            &ctx.request_id,
            redactor.payload(&serde_json::from_slice(&bytes).unwrap_or(Value::Null)),
        );
        if let Some(retry_after) = upstream_headers.get(header::RETRY_AFTER) {
            resp.headers_mut()
                .insert(header::RETRY_AFTER, retry_after.clone());
        }
        return resp;
    }

    // 成功响应：零缓冲流式直通，仅使用逐块空闲超时，不设 64 MiB 上限。
    let idle_timeout = ctx.state.settings.get().stream_idle_timeout;
    let mut builder = Response::builder().status(upstream_status);
    for name in BINARY_FORWARD_HEADERS {
        if let Some(value) = upstream_headers.get(name) {
            builder = builder.header(name, value.as_bytes());
        }
    }
    builder = builder
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-akhub-request-id", &ctx.request_id);

    let expected_len = upstream_headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());

    let mut guard = BinaryStreamGuard {
        trace: ctx.trace,
        state: ctx.state,
        group_id: ctx.group_id,
        target: ctx.target,
        credential: ctx.credential,
        endpoint: ctx.endpoint,
        protocol: ctx.protocol,
        logical_model: ctx.logical_model,
        request_id: ctx.request_id,
        request_bytes: ctx.request_bytes,
        started_unix: ctx.started_unix,
        started: ctx.started,
        upstream_status: upstream_status.as_u16(),
        expected_len,
        bytes_sent: 0,
        admission: Some(ctx.admission),
        settled: false,
    };

    let body_stream = async_stream::stream! {
        let mut upstream = response.bytes_stream();
        loop {
            match tokio::time::timeout(idle_timeout, upstream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    guard.bytes_sent = guard.bytes_sent.saturating_add(chunk.len() as u64);
                    yield Ok::<Bytes, io::Error>(chunk);
                }
                Ok(Some(Err(error))) => {
                    guard.finish(
                        health::Outcome::Fault,
                        StatusCode::BAD_GATEWAY,
                        Some(ErrorCode::UpstreamProtocolError.as_str()),
                    );
                    yield Err(io::Error::other(format!("上游二进制流读取中断：{error}")));
                    return;
                }
                Ok(None) => {
                    let status = StatusCode::from_u16(guard.upstream_status)
                        .unwrap_or(StatusCode::OK);
                    guard.finish(health::Outcome::Success, status, None);
                    return;
                }
                Err(_) => {
                    guard.finish(
                        health::Outcome::Fault,
                        ErrorCode::UpstreamTimeout.status(),
                        Some(ErrorCode::UpstreamTimeout.as_str()),
                    );
                    yield Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "上游二进制流空闲超时",
                    ));
                    return;
                }
            }
        }
    };

    builder
        .body(Body::from_stream(body_stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

struct BinaryStreamGuard {
    trace: ResourceTrace,
    state: SharedState,
    group_id: String,
    target: TargetView,
    credential: Arc<crate::credential::Credential>,
    endpoint: Endpoint,
    protocol: Protocol,
    logical_model: Option<String>,
    request_id: String,
    request_bytes: usize,
    started_unix: i64,
    started: Instant,
    upstream_status: u16,
    expected_len: Option<u64>,
    bytes_sent: u64,
    admission: Option<health::Admission>,
    settled: bool,
}

impl BinaryStreamGuard {
    fn finish(
        &mut self,
        outcome: health::Outcome,
        http_status: StatusCode,
        error_code: Option<&str>,
    ) {
        if self.settled {
            return;
        }
        self.settled = true;
        if let Some(admission) = self.admission.take() {
            admission.settle(outcome, None);
        }
        record_resource_call_raw_code(
            &self.state,
            &self.group_id,
            self.endpoint,
            self.protocol,
            self.logical_model.as_deref(),
            Some(&self.target),
            Some(&self.credential),
            &self.request_id,
            self.request_bytes,
            self.started_unix,
            self.started,
            &self.trace,
            http_status,
            error_code,
            stream::UsageBreakdown::default(),
            true,
        );
    }
}

impl Drop for BinaryStreamGuard {
    fn drop(&mut self) {
        if !self.settled {
            let status = StatusCode::from_u16(self.upstream_status).unwrap_or(StatusCode::OK);
            // 带有 Content-Length 的响应在发完最后一字节后，hyper 会直接结束并 drop
            // Body 流而不再多 poll 一次 `None`；已完整送出全部字节时应判为成功而非 client_gone。
            if self.expected_len.is_some_and(|len| self.bytes_sent >= len) {
                self.finish(health::Outcome::Success, status, None);
            } else {
                self.finish(health::Outcome::Neutral, status, Some(CLIENT_GONE));
            }
        }
    }
}

struct JsonContext {
    trace: ResourceTrace,
    state: SharedState,
    group_id: String,
    row: UpstreamResourceRow,
    target: TargetView,
    credential: Arc<crate::credential::Credential>,
    endpoint: Endpoint,
    kind: ResourceKind,
    method: Method,
    protocol: Protocol,
    request_id: String,
    request_bytes: usize,
    started_unix: i64,
    started: Instant,
    admission: health::Admission,
    response: reqwest::Response,
}

async fn handle_json_response(mut ctx: JsonContext) -> Response {
    let upstream_status = ctx.response.status();
    let upstream_headers = ctx.response.headers().clone();
    let logical_model = (!ctx.row.logical_model.is_empty()).then(|| ctx.row.logical_model.clone());

    let bytes =
        match passthrough::read_upstream_body(ctx.response, passthrough::MAX_UPSTREAM_BODY_BYTES)
            .await
        {
            Ok(bytes) => bytes,
            Err(reason) => {
                ctx.admission.settle(health::Outcome::Fault, None);
                record_resource_call(
                    &ctx.state,
                    &ctx.group_id,
                    ctx.endpoint,
                    ctx.protocol,
                    logical_model.as_deref(),
                    Some(&ctx.target),
                    Some(&ctx.credential),
                    &ctx.request_id,
                    ctx.request_bytes,
                    ctx.started_unix,
                    ctx.started,
                    &ctx.trace,
                    StatusCode::BAD_GATEWAY,
                    Some(ErrorCode::UpstreamProtocolError),
                    stream::UsageBreakdown::default(),
                    false,
                );
                return GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    format!(
                        "账号「{}」的资源响应读取失败：{reason}",
                        ctx.target.account.name
                    ),
                )
                .with_protocol(ctx.protocol)
                .with_request_id(ctx.request_id)
                .into_response();
            }
        };

    let outcome = if upstream_status.is_server_error() {
        health::Outcome::Fault
    } else {
        health::Outcome::Success
    };
    ctx.admission.settle(outcome, None);

    // 真正的 DELETE 收到 2xx，或使用原建单凭据收到 404 时清理本地资源映射；
    // VideosCancel（即便底层映射到 Ark DELETE）只是将任务置为 cancelled，保留定位以便后续查询。
    // 若原凭据停用后改用替代凭据收到 404，保留原定位避免误删（按凭据隔离的上游）。
    let used_original_credential =
        ctx.row.key_digest.is_empty() || ctx.credential.credential_digest == ctx.row.key_digest;
    if ctx.method == Method::DELETE
        && ctx.endpoint != Endpoint::VideosCancel
        && (upstream_status.is_success()
            || (upstream_status == StatusCode::NOT_FOUND && used_original_credential))
        && let Err(error) = ctx
            .state
            .store
            .delete_upstream_resource(
                &ctx.group_id,
                ctx.kind.as_str(),
                &ctx.row.resource_id,
                &ctx.row.account_id,
            )
            .await
    {
        tracing::warn!(
            %error,
            request_id = ctx.request_id,
            kind = ctx.kind.as_str(),
            resource_id = ctx.row.resource_id,
            "删除本地上游资源映射失败"
        );
    }

    let redactor = ErrorRedactor::new(
        &ctx.target.account.name,
        &ctx.target.account.base_url,
        ctx.credential.secret.as_ref(),
    );

    if !upstream_status.is_success() {
        record_resource_call(
            &ctx.state,
            &ctx.group_id,
            ctx.endpoint,
            ctx.protocol,
            logical_model.as_deref(),
            Some(&ctx.target),
            Some(&ctx.credential),
            &ctx.request_id,
            ctx.request_bytes,
            ctx.started_unix,
            ctx.started,
            &ctx.trace,
            upstream_status,
            None,
            stream::UsageBreakdown::default(),
            false,
        );
        let mut resp = crate::gateway::error::upstream_response(
            upstream_status,
            ctx.protocol,
            &ctx.request_id,
            redactor.payload(&serde_json::from_slice(&bytes).unwrap_or(Value::Null)),
        );
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if let Some(value) = upstream_headers.get(header::RETRY_AFTER) {
            resp.headers_mut()
                .insert(header::RETRY_AFTER, value.clone());
        }
        return resp;
    }

    let video_meta = VideoResourceMeta::parse(ctx.row.meta_json.as_deref());
    let video_adapter = video_meta
        .as_ref()
        .and_then(|m| m.upstream_adapter.as_deref());

    // 204 No Content 或空体 DELETE 成功直接返回（OpenAI Videos 删除适配到 Ark 时补齐标准 JSON）。
    if bytes.is_empty() {
        record_resource_call(
            &ctx.state,
            &ctx.group_id,
            ctx.endpoint,
            ctx.protocol,
            logical_model.as_deref(),
            Some(&ctx.target),
            Some(&ctx.credential),
            &ctx.request_id,
            ctx.request_bytes,
            ctx.started_unix,
            ctx.started,
            &ctx.trace,
            upstream_status,
            None,
            stream::UsageBreakdown::default(),
            false,
        );
        if matches!(
            ctx.endpoint,
            Endpoint::VideosDelete | Endpoint::VideosCancel
        ) && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK)
        {
            let deleted = if ctx.endpoint == Endpoint::VideosCancel {
                json!({
                    "id": ctx.row.resource_id,
                    "object": "video",
                    "status": "cancelled",
                })
            } else {
                json!({
                    "id": ctx.row.resource_id,
                    "object": "video.deleted",
                    "deleted": true,
                })
            };
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .header("x-akhub-request-id", &ctx.request_id)
                .body(Body::from(deleted.to_string()))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
        }
        return Response::builder()
            .status(upstream_status)
            .header(header::CACHE_CONTROL, "no-store")
            .header("x-akhub-request-id", &ctx.request_id)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
    }

    let mut usage = stream::UsageBreakdown::default();
    let final_bytes = match serde_json::from_slice::<Value>(&bytes) {
        Ok(mut value) => {
            usage = stream::usage_breakdown(&value);
            // 衍生资源 ID 链式绑定：
            // 1) POST /v1/videos/{id}/remix -> 新视频 id 绑定到同一账号/目标/凭据；
            // 2) GET /v1/query/video_generation -> file_id 绑定为 MinimaxFile，供 /v1/files/retrieve 定位。
            record_derived_resources(
                &ctx.state,
                &ctx.row,
                &ctx.credential.credential_digest,
                ctx.endpoint,
                &value,
                &ctx.request_id,
            )
            .await;

            let mut modified = crate::gateway::error::sanitize_failure(&mut value, &redactor);
            if ctx.endpoint == Endpoint::VideosCancel
                && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK)
                && value.as_object().is_some_and(serde_json::Map::is_empty)
            {
                value = json!({
                    "id": ctx.row.resource_id,
                    "object": "video",
                    "status": "cancelled",
                });
                modified = true;
            } else if ctx.endpoint == Endpoint::VideosRetrieve
                && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK)
            {
                let (video_url, last_frame_url) = media::extract_ark_media_urls(&value);
                let mut next_meta = video_meta.clone().unwrap_or_default();
                let mut meta_changed = false;
                if let Some(u) = video_url
                    && next_meta.video_url.as_deref() != Some(u.as_str())
                {
                    next_meta.video_url = Some(u);
                    meta_changed = true;
                }
                if let Some(u) = last_frame_url
                    && next_meta.last_frame_url.as_deref() != Some(u.as_str())
                {
                    next_meta.last_frame_url = Some(u);
                    meta_changed = true;
                }
                if meta_changed {
                    let meta_json = next_meta.to_json_string();
                    let _ = ctx
                        .state
                        .store
                        .update_upstream_resource_meta(
                            &ctx.group_id,
                            ctx.kind.as_str(),
                            &ctx.row.resource_id,
                            &ctx.row.account_id,
                            meta_json.as_deref(),
                        )
                        .await;
                }
                if let Ok(translated) = media::translate_ark_task_to_openai_video(
                    &value,
                    &ctx.row.logical_model,
                    Some(&next_meta),
                ) {
                    value = translated;
                    modified = true;
                }
            } else if ctx.endpoint == Endpoint::ArkVideoTasksGet
                && video_adapter == Some(VideoResourceMeta::ADAPTER_ARK_TO_OPENAI)
            {
                let mut resolved_video_url: Option<String> = None;
                let completed = value
                    .get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|s| matches!(s, "completed" | "succeeded"));
                if completed {
                    resolved_video_url = probe_openai_video_download_url(
                        &ctx.state,
                        &ctx.target,
                        &ctx.credential,
                        &ctx.row.resource_id,
                        &mut ctx.trace,
                    )
                    .await;
                }
                if let Ok(translated) = media::translate_openai_video_to_ark_task(
                    &value,
                    &ctx.row.logical_model,
                    resolved_video_url.as_deref(),
                    video_meta.as_ref(),
                ) {
                    value = translated;
                    modified = true;
                }
            } else if ctx.endpoint == Endpoint::VideosRetrieve
                && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX)
            {
                let mut next_meta = video_meta.clone().unwrap_or_default();
                if let Some(fid) = media::extract_minimax_file_id(&value)
                    && next_meta.file_id.as_deref() != Some(fid.as_str())
                {
                    next_meta.file_id = Some(fid);
                    let meta_json = next_meta.to_json_string();
                    let _ = ctx
                        .state
                        .store
                        .update_upstream_resource_meta(
                            &ctx.group_id,
                            ctx.kind.as_str(),
                            &ctx.row.resource_id,
                            &ctx.row.account_id,
                            meta_json.as_deref(),
                        )
                        .await;
                }
                if let Some(err_msg) = media::check_minimax_base_resp_error(&value) {
                    let safe_err_msg = redactor.message(&err_msg);
                    value = json!({
                        "id": ctx.row.resource_id,
                        "object": "video",
                        "model": ctx.row.logical_model,
                        "status": "failed",
                        "progress": 0,
                        "created_at": crate::storage::now_unix(),
                        "error": {"message": safe_err_msg.as_str()},
                    });
                    modified = true;
                } else if let Ok(translated) = media::translate_minimax_task_to_openai_video(
                    &value,
                    &ctx.row.logical_model,
                    Some(&ctx.row.resource_id),
                    Some(&next_meta),
                ) {
                    value = translated;
                    modified = true;
                }
            } else if ctx.endpoint == Endpoint::MinimaxVideoQuery
                && video_adapter == Some(VideoResourceMeta::ADAPTER_MINIMAX_TO_OPENAI)
            {
                let completed = value
                    .get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|s| matches!(s, "completed" | "succeeded"));
                let file_id = completed.then_some(ctx.row.resource_id.as_str());
                if completed {
                    let mut file_row = ctx.row.clone();
                    file_row.kind = ResourceKind::MinimaxFile.as_str().to_string();
                    if let Err(error) = ctx.state.store.upsert_upstream_resource(&file_row).await {
                        tracing::error!(
                            %error,
                            request_id = ctx.request_id,
                            resource_id = file_row.resource_id,
                            "登记 MiniMax 视频文件定位失败"
                        );
                        record_resource_call(
                            &ctx.state,
                            &ctx.group_id,
                            ctx.endpoint,
                            ctx.protocol,
                            logical_model.as_deref(),
                            Some(&ctx.target),
                            Some(&ctx.credential),
                            &ctx.request_id,
                            ctx.request_bytes,
                            ctx.started_unix,
                            ctx.started,
                            &ctx.trace,
                            ErrorCode::InternalError.status(),
                            Some(ErrorCode::InternalError),
                            usage,
                            false,
                        );
                        return GatewayError::new(
                            ErrorCode::InternalError,
                            "保存视频文件定位失败，请稍后重试轮询",
                        )
                        .with_protocol(ctx.protocol)
                        .with_request_id(ctx.request_id)
                        .into_response();
                    }
                }
                if let Ok(translated) =
                    media::translate_openai_video_to_minimax_query(&value, file_id)
                {
                    value = translated;
                    modified = true;
                }
            } else if ctx.endpoint == Endpoint::VideosRetrieve
                && video_adapter == Some(VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO)
            {
                let mut next_meta = video_meta.clone().unwrap_or_default();
                if let Some(uri) = media::extract_gemini_veo_video_uri(&value)
                    && next_meta.video_url.as_deref() != Some(uri.as_str())
                {
                    next_meta.video_url = Some(uri);
                    let meta_json = next_meta.to_json_string();
                    let _ = ctx
                        .state
                        .store
                        .update_upstream_resource_meta(
                            &ctx.group_id,
                            ctx.kind.as_str(),
                            &ctx.row.resource_id,
                            &ctx.row.account_id,
                            meta_json.as_deref(),
                        )
                        .await;
                }
                if let Ok((translated, _)) = media::translate_gemini_veo_op_to_openai_video(
                    &value,
                    &ctx.row.logical_model,
                    Some(&ctx.row.resource_id),
                    true,
                    Some(&next_meta),
                ) {
                    value = translated;
                    modified = true;
                }
            } else if ctx.endpoint == Endpoint::GeminiOperations
                && video_adapter == Some(VideoResourceMeta::ADAPTER_GEMINI_VEO_TO_OPENAI)
            {
                let upstream_vid = video_meta
                    .as_ref()
                    .and_then(|m| m.upstream_video_id.as_deref())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&ctx.row.resource_id);
                let completed = value
                    .get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|s| matches!(s, "completed" | "succeeded"));
                let resolved_url = if completed {
                    probe_openai_video_download_url(
                        &ctx.state,
                        &ctx.target,
                        &ctx.credential,
                        upstream_vid,
                        &mut ctx.trace,
                    )
                    .await
                    .or_else(|| Some(format!("/v1/videos/{upstream_vid}/content")))
                } else {
                    None
                };
                if let Ok(translated) = media::translate_openai_video_to_gemini_veo_op(
                    &value,
                    &ctx.row.resource_id,
                    resolved_url.as_deref(),
                ) {
                    value = translated;
                    modified = true;
                }
            } else if rewrite_response_model(
                &mut value,
                &ctx.row.logical_model,
                &ctx.row.upstream_model,
            ) {
                modified = true;
            }
            if modified {
                Bytes::from(value.to_string())
            } else {
                bytes
            }
        }
        Err(_) => {
            // 部分非严格 JSON 响应（例如纯文本/空对象外的内容）按原样保留，仅记录调用。
            bytes
        }
    };

    record_resource_call(
        &ctx.state,
        &ctx.group_id,
        ctx.endpoint,
        ctx.protocol,
        logical_model.as_deref(),
        Some(&ctx.target),
        Some(&ctx.credential),
        &ctx.request_id,
        ctx.request_bytes,
        ctx.started_unix,
        ctx.started,
        &ctx.trace,
        upstream_status,
        None,
        usage,
        false,
    );

    let mut builder = Response::builder().status(upstream_status);
    if let Some(value) = upstream_headers.get(header::CONTENT_TYPE) {
        builder = builder.header(header::CONTENT_TYPE, value.as_bytes());
    }
    if let Some(value) = upstream_headers.get(header::RETRY_AFTER) {
        builder = builder.header(header::RETRY_AFTER, value.as_bytes());
    }
    builder
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-akhub-request-id", &ctx.request_id)
        .body(Body::from(final_bytes))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

struct AdaptedContentContext<'a> {
    state: SharedState,
    group_id: String,
    row: UpstreamResourceRow,
    meta: VideoResourceMeta,
    target: TargetView,
    credential: Arc<crate::credential::Credential>,
    endpoint: Endpoint,
    protocol: Protocol,
    request_id: String,
    started_unix: i64,
    started: Instant,
    admission: health::Admission,
    downstream_headers: &'a HeaderMap,
    raw_query: Option<&'a str>,
}

impl AdaptedContentContext<'_> {
    fn record(
        &self,
        trace: &ResourceTrace,
        status: StatusCode,
        code: Option<ErrorCode>,
        streaming: bool,
    ) {
        record_resource_call(
            &self.state,
            &self.group_id,
            self.endpoint,
            self.protocol,
            (!self.row.logical_model.is_empty()).then_some(self.row.logical_model.as_str()),
            Some(&self.target),
            Some(&self.credential),
            &self.request_id,
            0,
            self.started_unix,
            self.started,
            trace,
            status,
            code,
            stream::UsageBreakdown::default(),
            streaming,
        );
    }

    fn fail(self, trace: &ResourceTrace, code: ErrorCode, message: impl Into<String>) -> Response {
        self.record(trace, code.status(), Some(code), false);
        let outcome = if trace.steps.is_empty() {
            health::Outcome::Neutral
        } else {
            health::Outcome::Fault
        };
        self.admission.settle(outcome, None);
        GatewayError::new(code, message)
            .with_protocol(self.protocol)
            .with_request_id(self.request_id)
            .into_response()
    }

    fn query_failed(
        self,
        trace: &ResourceTrace,
        status: StatusCode,
        code: Option<ErrorCode>,
        payload: Value,
    ) -> Response {
        self.record(trace, status, code, false);
        let outcome = if trace.steps.is_empty() {
            health::Outcome::Neutral
        } else if status.is_server_error() {
            health::Outcome::Fault
        } else {
            health::Outcome::Success
        };
        self.admission.settle(outcome, None);
        let redactor = ErrorRedactor::new(
            &self.target.account.name,
            &self.target.account.base_url,
            self.credential.secret.as_ref(),
        );
        crate::gateway::error::upstream_response(
            status,
            self.protocol,
            &self.request_id,
            redactor.payload(&payload),
        )
    }

    async fn download(
        self,
        mut trace: ResourceTrace,
        url: Url,
        headers: HeaderMap,
        authenticated: bool,
    ) -> Response {
        let endpoint = if authenticated {
            Endpoint::GeminiFiles
        } else {
            Endpoint::VideosContent
        };
        trace.sent(endpoint, authenticated);
        let sent = tokio::time::timeout(
            STREAM_HEADER_TIMEOUT,
            self.state
                .upstream
                .http_for(self.target.account.allow_private_network)
                .get(url.clone())
                .headers(headers)
                .send(),
        )
        .await
        .map_err(|_| SendFail::Timeout)
        .and_then(|r| r.map_err(SendFail::Reqwest));
        let response = match sent {
            Ok(response) => response,
            Err(error) => return self.fail(&trace, error.error_code(), "获取上游视频内容失败"),
        };
        trace.received(response.status());
        handle_binary_response(BinaryContext {
            trace,
            state: self.state,
            group_id: self.group_id,
            target: self.target,
            credential: self.credential,
            endpoint: self.endpoint,
            protocol: self.protocol,
            logical_model: (!self.row.logical_model.is_empty()).then_some(self.row.logical_model),
            request_id: self.request_id,
            request_bytes: 0,
            started_unix: self.started_unix,
            started: self.started,
            admission: self.admission,
            upstream_url: url,
            downstream_headers: self.downstream_headers,
            response,
        })
        .await
    }
}

/// 判断两个 URL 是否严格同源（scheme + host + port 完全一致），用于防止鉴权头跨源泄露。
fn is_same_origin(a: &Url, b: &Url) -> bool {
    a.scheme().eq_ignore_ascii_case(b.scheme())
        && a.host_str()
            .zip(b.host_str())
            .is_some_and(|(ha, hb)| ha.eq_ignore_ascii_case(hb))
        && a.port_or_known_default() == b.port_or_known_default()
}

/// 安全构造单个查询参数键值对（如 `task_id=...` 或 `file_id=...`）。
fn encode_query_pair(key: &str, value: &str) -> String {
    let mut url = Url::parse("http://akhub.invalid/").expect("static URL");
    url.query_pairs_mut().append_pair(key, value);
    url.query().unwrap_or_default().to_string()
}

/// 执行带 SSRF 校验的轻量化 JSON GET 查询（供跨协议视频内容下载地址解析复用）。
async fn fetch_adapted_task_json(
    ctx: &AdaptedContentContext<'_>,
    url: &Url,
    auth_endpoint: Endpoint,
    trace: &mut ResourceTrace,
) -> Result<Value, (StatusCode, Option<ErrorCode>, Value)> {
    if let Err(error) =
        url_guard::assert_resolvable(url, ctx.target.account.allow_private_network).await
    {
        return Err((
            StatusCode::BAD_GATEWAY,
            Some(ErrorCode::UpstreamProtocolError),
            json!({"error": {"message": format!("目标地址被安全策略拒绝：{error}")}}),
        ));
    }
    let req_headers = upstream::build_headers(
        auth_endpoint,
        ctx.credential.secret.as_ref(),
        ctx.downstream_headers,
    )
    .map(|mut h| {
        h.remove(header::CONTENT_TYPE);
        h
    })
    .map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Some(ErrorCode::InternalError),
            json!({"error": {"message": format!("构造上游查询请求头失败：{error}")}}),
        )
    })?;
    trace.sent(auth_endpoint, true);
    let resp = ctx
        .state
        .upstream
        .http_for(ctx.target.account.allow_private_network)
        .get(url.clone())
        .headers(req_headers)
        .timeout(POLL_TIMEOUT)
        .send()
        .await
        .map_err(|error| {
            let status = if error.is_timeout() {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::BAD_GATEWAY
            };
            (
                status,
                Some(SendFail::Reqwest(error).error_code()),
                json!({"error": {"message": "查询上游视频下载地址失败"}}),
            )
        })?;
    let status = resp.status();
    trace.received(status);
    let body = passthrough::read_upstream_body(resp, passthrough::MAX_UPSTREAM_BODY_BYTES)
        .await
        .unwrap_or_default();
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    if !status.is_success() {
        return Err((status, None, parsed));
    }
    if parsed.is_null() {
        return Err((
            StatusCode::BAD_GATEWAY,
            Some(ErrorCode::UpstreamProtocolError),
            json!({"error":{"message":"上游视频查询没有返回有效结果"}}),
        ));
    }
    Ok(parsed)
}

/// 处理由 `openai_videos_to_{ark,minimax,gemini_veo}` 创建的视频内容下载（`GET /v1/videos/{id}/content`）：
/// 1. 优先复用元数据中缓存的 `video_url` / `last_frame_url`，缺失时实时查询对应上游任务；
/// 2. 对 `openai_videos_to_gemini_veo` 若下载 URI 与上游账号 `base_url` 严格同源，带 `x-goog-api-key` 流式回传；
/// 3. 其余公网 URL 返回 `302 Found` + `Location`（零双倍带宽）；
/// 4. 内网 URL 在账号显式允许内网时脱鉴权头流式回落代取（支持 Range），否则按 SSRF 拒绝。
async fn handle_adapted_video_content(ctx: AdaptedContentContext<'_>) -> Response {
    let mut trace = ResourceTrace::default();
    let want_thumbnail = extract_query_param(ctx.raw_query, "variant")
        .is_some_and(|v| v.eq_ignore_ascii_case("thumbnail"));
    let adapter = ctx
        .meta
        .upstream_adapter
        .as_deref()
        .unwrap_or(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK);

    let mut meta = ctx.meta.clone();
    let mut raw_url = if want_thumbnail && adapter == VideoResourceMeta::ADAPTER_OPENAI_TO_ARK {
        meta.last_frame_url
            .clone()
            .or_else(|| meta.video_url.clone())
    } else {
        meta.video_url.clone()
    };

    let base_parsed = match Url::parse(&ctx.target.account.base_url) {
        Ok(u) => u,
        Err(error) => {
            return ctx.fail(
                &trace,
                ErrorCode::InternalError,
                format!("解析账号 Base URL 失败：{error}"),
            );
        }
    };

    let task_url = match adapter {
        VideoResourceMeta::ADAPTER_OPENAI_TO_ARK => upstream::build_dynamic_url(
            &ctx.target.account.base_url,
            "api/v3/contents/generations/tasks",
            [ctx.row.resource_id.as_str()],
            None,
        ),
        VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX => {
            let q = encode_query_pair("task_id", &ctx.row.resource_id);
            upstream::build_dynamic_url(
                &ctx.target.account.base_url,
                "v1/query/video_generation",
                Vec::<&str>::new(),
                Some(&q),
            )
        }
        VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO => {
            let op_name = meta.operation_name.as_deref().unwrap_or("");
            build_resource_upstream_url(
                &ctx.target.account.base_url,
                true,
                op_name,
                "v1beta/operations",
                &[],
                None,
                false,
            )
        }
        _ => upstream::build_dynamic_url(
            &ctx.target.account.base_url,
            "api/v3/contents/generations/tasks",
            [ctx.row.resource_id.as_str()],
            None,
        ),
    };
    let task_url = match task_url {
        Ok(u) => u,
        Err(error) => {
            return ctx.fail(
                &trace,
                ErrorCode::InternalError,
                format!("构造上游视频任务查询地址失败：{error}"),
            );
        }
    };

    // 只有实际发出请求才追加一次接口明细。后续准备失败时保留前一跳真实结果。
    if raw_url.is_none() {
        let mut meta_changed = false;
        match adapter {
            VideoResourceMeta::ADAPTER_OPENAI_TO_ARK => {
                match fetch_adapted_task_json(
                    &ctx,
                    &task_url,
                    Endpoint::ArkVideoTasksGet,
                    &mut trace,
                )
                .await
                {
                    Ok(ark_json) => {
                        let (v_url, lf_url) = media::extract_ark_media_urls(&ark_json);
                        if v_url.is_some() {
                            meta.video_url = v_url;
                            meta_changed = true;
                        }
                        if lf_url.is_some() {
                            meta.last_frame_url = lf_url;
                            meta_changed = true;
                        }
                        raw_url = if want_thumbnail {
                            meta.last_frame_url
                                .clone()
                                .or_else(|| meta.video_url.clone())
                        } else {
                            meta.video_url.clone()
                        };
                    }
                    Err((status, code, payload)) => {
                        return ctx.query_failed(&trace, status, code, payload);
                    }
                }
            }
            VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX => {
                if meta.file_id.is_none() {
                    match fetch_adapted_task_json(
                        &ctx,
                        &task_url,
                        Endpoint::MinimaxVideoQuery,
                        &mut trace,
                    )
                    .await
                    {
                        Ok(mm_json) => {
                            if let Some(fid) = media::extract_minimax_file_id(&mm_json) {
                                meta.file_id = Some(fid);
                                meta_changed = true;
                            }
                        }
                        Err((status, code, payload)) => {
                            return ctx.query_failed(&trace, status, code, payload);
                        }
                    }
                }
                if let Some(fid) = meta.file_id.clone() {
                    let q = encode_query_pair("file_id", &fid);
                    match upstream::build_dynamic_url(
                        &ctx.target.account.base_url,
                        "v1/files/retrieve",
                        Vec::<&str>::new(),
                        Some(&q),
                    ) {
                        Ok(file_url) => {
                            match fetch_adapted_task_json(
                                &ctx,
                                &file_url,
                                Endpoint::MinimaxFileRetrieve,
                                &mut trace,
                            )
                            .await
                            {
                                Ok(file_json) => {
                                    if let Some(d_url) =
                                        media::extract_minimax_download_url(&file_json)
                                    {
                                        meta.video_url = Some(d_url);
                                        meta_changed = true;
                                    }
                                    raw_url = meta.video_url.clone();
                                }
                                Err((status, code, payload)) => {
                                    return ctx.query_failed(&trace, status, code, payload);
                                }
                            }
                        }
                        Err(error) => {
                            return ctx.fail(
                                &trace,
                                ErrorCode::InternalError,
                                format!("构造 MiniMax 文件检索地址失败：{error}"),
                            );
                        }
                    }
                }
            }
            VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO => {
                if meta.operation_name.as_deref().is_none_or(str::is_empty) {
                    return ctx.fail(
                        &trace,
                        ErrorCode::UpstreamProtocolError,
                        "Gemini Veo 视频定位记录缺少原始 operation name",
                    );
                }
                match fetch_adapted_task_json(
                    &ctx,
                    &task_url,
                    Endpoint::GeminiOperations,
                    &mut trace,
                )
                .await
                {
                    Ok(op_json) => {
                        if let Some(uri) = media::extract_gemini_veo_video_uri(&op_json) {
                            meta.video_url = Some(uri);
                            meta_changed = true;
                        }
                        raw_url = meta.video_url.clone();
                    }
                    Err((status, code, payload)) => {
                        return ctx.query_failed(&trace, status, code, payload);
                    }
                }
            }
            _ => {}
        }
        if meta_changed {
            let meta_json = meta.to_json_string();
            let _ = ctx
                .state
                .store
                .update_upstream_resource_meta(
                    &ctx.group_id,
                    ctx.row.kind.as_str(),
                    &ctx.row.resource_id,
                    &ctx.row.account_id,
                    meta_json.as_deref(),
                )
                .await;
        }
    }

    let Some(raw_media_url) = raw_url else {
        ctx.record(
            &trace,
            StatusCode::NOT_FOUND,
            Some(ErrorCode::ResourceNotFound),
            false,
        );
        ctx.admission.settle(health::Outcome::Success, None);
        return GatewayError::new(
            ErrorCode::ResourceNotFound,
            "视频任务尚未完成或未提供可下载的视频地址",
        )
        .with_protocol(ctx.protocol)
        .with_request_id(ctx.request_id)
        .into_response();
    };

    let media_url = match resolve_redirect_url(&task_url, &raw_media_url) {
        Ok(u) => u,
        Err(reason) => {
            return ctx.fail(
                &trace,
                ErrorCode::UpstreamProtocolError,
                format!("上游视频下载地址不合法：{reason}"),
            );
        }
    };

    // Gemini Veo 同源下载 URI（如 `/v1beta/files/...:download?alt=media`）需要携带 `x-goog-api-key`
    // 流式代理；严禁向任何异源地址发送上游凭据。
    if adapter == VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO
        && is_same_origin(&media_url, &base_parsed)
    {
        if let Err(error) =
            url_guard::assert_resolvable(&media_url, ctx.target.account.allow_private_network).await
        {
            return ctx.fail(
                &trace,
                ErrorCode::UpstreamProtocolError,
                format!("上游视频下载地址被安全策略拒绝：{error}"),
            );
        }
        let mut auth_headers = match upstream::build_headers(
            Endpoint::GeminiOperations,
            ctx.credential.secret.as_ref(),
            ctx.downstream_headers,
        ) {
            Ok(h) => h,
            Err(error) => {
                return ctx.fail(
                    &trace,
                    ErrorCode::InternalError,
                    format!("构造 Gemini 下载请求头失败：{error}"),
                );
            }
        };
        auth_headers.remove(header::CONTENT_TYPE);
        upstream::copy_range_headers(ctx.downstream_headers, &mut auth_headers);
        return ctx.download(trace, media_url, auth_headers, true).await;
    }

    match url_guard::assert_resolvable(&media_url, false).await {
        Ok(()) => {
            ctx.record(&trace, StatusCode::FOUND, None, true);
            ctx.admission.settle(
                if trace.steps.is_empty() {
                    health::Outcome::Neutral
                } else {
                    health::Outcome::Success
                },
                None,
            );
            Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, media_url.as_str())
                .header(header::CACHE_CONTROL, "no-store")
                .header("x-akhub-request-id", &ctx.request_id)
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        }
        Err(UrlGuardError::BlockedAddress(_)) if ctx.target.account.allow_private_network => {
            let mut safe_headers = HeaderMap::new();
            upstream::copy_range_headers(ctx.downstream_headers, &mut safe_headers);
            ctx.download(trace, media_url, safe_headers, false).await
        }
        Err(_) => ctx.fail(
            &trace,
            ErrorCode::UpstreamProtocolError,
            "上游视频下载地址被安全策略拒绝",
        ),
    }
}

/// 探测 OpenAI 视频完成后的下载链接（用于 `ark_videos_to_openai` 轮询回填 `content.video_url`）：
/// 若上游 `/v1/videos/{id}/content` 返回合法公网 3xx `Location`，直接返回该公网地址；
/// 否则返回网关自身内容下载路径 `/v1/videos/{id}/content` 供客户端回落流式下载。
async fn probe_openai_video_download_url(
    state: &SharedState,
    target: &TargetView,
    credential: &Arc<crate::credential::Credential>,
    video_id: &str,
    trace: &mut ResourceTrace,
) -> Option<String> {
    let fallback = format!("/v1/videos/{video_id}/content");
    let url = upstream::build_dynamic_url(
        &target.account.base_url,
        "v1/videos",
        [video_id, "content"],
        None,
    )
    .ok()?;
    if url_guard::assert_resolvable(&url, target.account.allow_private_network)
        .await
        .is_err()
    {
        return Some(fallback);
    }
    let Ok(mut headers) = upstream::build_headers(
        Endpoint::VideosContent,
        credential.secret.as_ref(),
        &HeaderMap::new(),
    ) else {
        return Some(fallback);
    };
    headers.remove(header::CONTENT_TYPE);
    trace.sent(Endpoint::VideosContent, true);
    let resp = match state
        .upstream
        .http_for(target.account.allow_private_network)
        .get(url.clone())
        .headers(headers)
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => {
            trace.failed(SendFail::Reqwest(error).error_code());
            return None;
        }
    };
    trace.received(resp.status());
    if is_redirect_status(resp.status())
        && let Some(raw_loc) = resp
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        && let Ok(resolved) = resolve_redirect_url(&url, raw_loc)
        && url_guard::assert_resolvable(&resolved, false).await.is_ok()
    {
        return Some(resolved.to_string());
    }
    Some(fallback)
}

/// 将上游响应中的顶层 `model` 字段改写回调用方使用的逻辑模型名。
pub(crate) fn rewrite_response_model(
    value: &mut Value,
    logical_model: &str,
    upstream_model: &str,
) -> bool {
    if logical_model.is_empty() || logical_model == upstream_model {
        return false;
    }
    let Some(obj) = value.as_object_mut() else {
        return false;
    };
    let should_rewrite = obj
        .get("model")
        .and_then(Value::as_str)
        .is_some_and(|current| !current.is_empty() && current != logical_model);
    if should_rewrite {
        obj.insert("model".into(), Value::String(logical_model.to_string()));
        return true;
    }
    false
}

/// 处理衍生资源 ID 链式登记（`videos_remix` 的新 `id`、MiniMax 轮询返回的 `file_id`）。
async fn record_derived_resources(
    state: &SharedState,
    parent: &UpstreamResourceRow,
    actual_key_digest: &str,
    endpoint: Endpoint,
    value: &Value,
    request_id: &str,
) {
    let now = crate::storage::now_unix();
    let derived: Option<(ResourceKind, String)> = match endpoint {
        Endpoint::VideosRemix => extract_id_string(value, "id").map(|id| (ResourceKind::Video, id)),
        Endpoint::MinimaxVideoQuery => {
            extract_id_string(value, "file_id").map(|id| (ResourceKind::MinimaxFile, id))
        }
        _ => None,
    };
    let Some((derived_kind, derived_id)) = derived else {
        return;
    };
    let row = UpstreamResourceRow {
        group_id: parent.group_id.clone(),
        kind: derived_kind.as_str().to_string(),
        resource_id: derived_id.clone(),
        account_id: parent.account_id.clone(),
        target_id: parent.target_id.clone(),
        key_digest: actual_key_digest.to_string(),
        logical_model: parent.logical_model.clone(),
        upstream_model: parent.upstream_model.clone(),
        protocol: parent.protocol.clone(),
        endpoint: endpoint.as_str().to_string(),
        meta_json: None,
        created_at: now,
        expires_at: now.saturating_add(derived_kind.default_ttl_secs()),
    };
    if let Err(error) = state.store.upsert_upstream_resource(&row).await {
        tracing::warn!(
            %error,
            request_id,
            kind = derived_kind.as_str(),
            resource_id = derived_id,
            "登记衍生上游资源定位失败"
        );
    }
}

/// 从 JSON 对象提取字符串或正整数形式的资源 ID（兼容 MiniMax `file_id` 为数字或字符串）。
fn extract_id_string(value: &Value, key: &str) -> Option<String> {
    match value.get(key)? {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                (u > 0).then(|| u.to_string())
            } else if let Some(i) = n.as_i64() {
                (i > 0).then(|| i.to_string())
            } else {
                None
            }
        }
        _ => None,
    }
}

/// 列表端点统一实现：
/// - 若分组内仅有**唯一**启用账号可承载该端点，则直接透传 GET（带白名单查询参数）到该账号；
/// - 若分组内有多个或零个账号，则从 `upstream_resources` 构造稳定的 OpenAI/Anthropic 列表包，
///   避免多账号分组每次列表请求随机在不同账号之间跳变。
async fn list_resources(
    state: SharedState,
    headers: HeaderMap,
    uri: Uri,
    endpoint: Endpoint,
    kind: ResourceKind,
) -> Response {
    let started = Instant::now();
    let started_unix = crate::storage::now_unix();
    let request_id = format!("req_{}", ulid::Ulid::generate());
    let protocol = endpoint.protocol();

    let credential = match auth::extract_credential(&headers) {
        Ok(cred) => cred,
        Err(error) => {
            return error
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
        }
    };
    let config = state.config.current();
    let group = match auth::authenticate(&config, &state.key_digest, &credential) {
        Ok(group) => Arc::clone(group),
        Err(error) => {
            return error
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
        }
    };

    // 检查分组内能承载此端点的启用账号数量。
    let eligible_targets = distinct_enabled_targets_for_endpoint(&group, endpoint);
    if eligible_targets.len() == 1
        && let Some(target) = eligible_targets.into_iter().next()
    {
        let upstream_cred = {
            let credentials = state.runtime.credentials.current();
            credentials.first_enabled(&target.account.id).cloned()
        };
        if let Some(upstream_cred) = upstream_cred {
            return forward_single_account_list(
                state,
                &group.group.id,
                target,
                upstream_cred,
                endpoint,
                protocol,
                &headers,
                uri.query(),
                request_id,
                started_unix,
                started,
            )
            .await;
        }
    }

    // 多账号或零账号分组：从本地资源定位表构造确定性游标分页列表响应。
    let limit = extract_query_param(uri.query(), "limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(20)
        .clamp(1, 100);
    let after_id = extract_query_param(uri.query(), "after_id")
        .or_else(|| extract_query_param(uri.query(), "after"));
    let mut rows = match state
        .store
        .list_upstream_resources(
            &group.group.id,
            kind.as_str(),
            started_unix,
            limit + 1,
            after_id.as_deref(),
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, request_id, kind = kind.as_str(), "列出本地上游资源失败");
            return GatewayError::new(ErrorCode::InternalError, "查询资源列表失败")
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
        }
    };
    let has_more = rows.len() as i64 > limit;
    rows.truncate(limit as usize);

    let body = build_local_list_envelope(kind, protocol, &rows, has_more);
    record_resource_call(
        &state,
        &group.group.id,
        endpoint,
        protocol,
        None,
        None,
        None,
        &request_id,
        0,
        started_unix,
        started,
        &ResourceTrace::default(),
        StatusCode::OK,
        None,
        stream::UsageBreakdown::default(),
        false,
    );

    let mut resp = axum::Json(body).into_response();
    if let Ok(val) = HeaderValue::from_str(&request_id) {
        resp.headers_mut().insert("x-akhub-request-id", val);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

#[allow(clippy::too_many_arguments)]
async fn forward_single_account_list(
    state: SharedState,
    group_id: &str,
    target: TargetView,
    credential: Arc<crate::credential::Credential>,
    endpoint: Endpoint,
    protocol: Protocol,
    downstream_headers: &HeaderMap,
    raw_query: Option<&str>,
    request_id: String,
    started_unix: i64,
    started: Instant,
) -> Response {
    let caller = health::Caller {
        account_id: &target.account.id,
        key_id: Some(credential.credential_digest.as_str()),
        target_id: &target.target.id,
    };
    let limits = health::AdmissionLimits {
        account: target.account.limits,
        key: credential.limits,
        target: target.target.limits,
    };
    let admission = match state.runtime.health.try_admit(caller, limits, 0) {
        Ok(admission) => admission,
        Err(reason) => {
            let code = unavailable_code(reason);
            return GatewayError::new(
                code,
                format!("账号「{}」暂时不可用（{reason:?}）", target.account.name),
            )
            .with_protocol(protocol)
            .with_request_id(request_id)
            .into_response();
        }
    };

    let url = match upstream::build_dynamic_url(
        &target.account.base_url,
        endpoint.path(),
        std::iter::empty(),
        raw_query,
    ) {
        Ok(url) => url,
        Err(error) => {
            admission.settle(health::Outcome::Neutral, None);
            return GatewayError::new(
                ErrorCode::InternalError,
                format!(
                    "账号「{}」的 Base URL 无法构造列表地址：{error}",
                    target.account.name
                ),
            )
            .with_protocol(protocol)
            .with_request_id(request_id)
            .into_response();
        }
    };
    if let Err(error) =
        url_guard::assert_resolvable(&url, target.account.allow_private_network).await
    {
        admission.settle(health::Outcome::Neutral, None);
        return GatewayError::new(
            ErrorCode::InternalError,
            format!("账号「{}」的目标地址被拒绝：{error}", target.account.name),
        )
        .with_protocol(protocol)
        .with_request_id(request_id)
        .into_response();
    }

    let mut upstream_headers =
        match upstream::build_headers(endpoint, credential.secret.as_ref(), downstream_headers) {
            Ok(h) => h,
            Err(error) => {
                admission.settle(health::Outcome::Neutral, None);
                return GatewayError::new(
                    ErrorCode::InternalError,
                    format!("构造上游请求头失败：{error}"),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        };
    upstream_headers.remove(header::CONTENT_TYPE);

    let mut trace = ResourceTrace::default();
    trace.sent(endpoint, true);
    let response = match state
        .upstream
        .http_for(target.account.allow_private_network)
        .get(url)
        .headers(upstream_headers)
        .timeout(POLL_TIMEOUT)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => {
            admission.settle(health::Outcome::Fault, None);
            let code = if error.is_timeout() {
                ErrorCode::UpstreamTimeout
            } else {
                ErrorCode::UpstreamExhausted
            };
            record_resource_call(
                &state,
                group_id,
                endpoint,
                protocol,
                None,
                Some(&target),
                Some(&credential),
                &request_id,
                0,
                started_unix,
                started,
                &trace,
                code.status(),
                Some(code),
                stream::UsageBreakdown::default(),
                false,
            );
            return GatewayError::new(
                code,
                format!("账号「{}」的列表请求失败", target.account.name),
            )
            .with_protocol(protocol)
            .with_request_id(request_id)
            .into_response();
        }
    };

    trace.received(response.status());
    let upstream_status = response.status();
    let upstream_headers = response.headers().clone();
    let bytes =
        match passthrough::read_upstream_body(response, passthrough::MAX_UPSTREAM_BODY_BYTES).await
        {
            Ok(bytes) => bytes,
            Err(reason) => {
                admission.settle(health::Outcome::Fault, None);
                record_resource_call(
                    &state,
                    group_id,
                    endpoint,
                    protocol,
                    None,
                    Some(&target),
                    Some(&credential),
                    &request_id,
                    0,
                    started_unix,
                    started,
                    &trace,
                    StatusCode::BAD_GATEWAY,
                    Some(ErrorCode::UpstreamProtocolError),
                    stream::UsageBreakdown::default(),
                    false,
                );
                return GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    format!("列表响应读取失败：{reason}"),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        };

    let outcome = if upstream_status.is_server_error() {
        health::Outcome::Fault
    } else {
        health::Outcome::Success
    };
    admission.settle(outcome, None);
    record_resource_call(
        &state,
        group_id,
        endpoint,
        protocol,
        None,
        Some(&target),
        Some(&credential),
        &request_id,
        0,
        started_unix,
        started,
        &trace,
        upstream_status,
        None,
        stream::UsageBreakdown::default(),
        false,
    );

    if !upstream_status.is_success() {
        let redactor = ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            credential.secret.as_ref(),
        );
        return crate::gateway::error::upstream_response(
            upstream_status,
            protocol,
            &request_id,
            redactor.payload(&serde_json::from_slice(&bytes).unwrap_or(Value::Null)),
        );
    }

    let mut builder = Response::builder().status(upstream_status);
    if let Some(value) = upstream_headers.get(header::CONTENT_TYPE) {
        builder = builder.header(header::CONTENT_TYPE, value.as_bytes());
    }
    builder
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-akhub-request-id", &request_id)
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn distinct_enabled_targets_for_endpoint(group: &GroupView, endpoint: Endpoint) -> Vec<TargetView> {
    let mut seen_accounts = HashSet::new();
    let mut result = Vec::new();
    for model in group.models.values() {
        for target in &model.targets {
            if !target.account.enabled || !plausible_account_for_endpoint(&target.account, endpoint)
            {
                continue;
            }
            if endpoint == Endpoint::VideosList
                && let Some(caps) = target.effective_media_capabilities()
                && !caps.has_openai_videos()
            {
                continue;
            }
            if seen_accounts.insert(target.account.id.clone()) {
                result.push((**target).clone());
            }
        }
    }
    result
}

fn plausible_account_for_endpoint(account: &Account, endpoint: Endpoint) -> bool {
    match endpoint.protocol() {
        Protocol::AnthropicMessages => {
            account.adaptive_protocol || account.preferred_protocol == Protocol::AnthropicMessages
        }
        Protocol::OpenAiResponses => {
            account.adaptive_protocol || account.preferred_protocol == Protocol::OpenAiResponses
        }
        Protocol::Gemini => {
            account.adaptive_protocol || account.preferred_protocol == Protocol::Gemini
        }
        Protocol::OpenAiChat => {
            account.adaptive_protocol
                || matches!(
                    account.preferred_protocol,
                    Protocol::OpenAiChat | Protocol::OpenAiResponses
                )
        }
    }
}

fn build_local_list_envelope(
    kind: ResourceKind,
    protocol: Protocol,
    rows: &[UpstreamResourceRow],
    has_more: bool,
) -> Value {
    let first_id = rows.first().map(|r| r.resource_id.clone());
    let last_id = rows.last().map(|r| r.resource_id.clone());
    if protocol == Protocol::AnthropicMessages {
        let data: Vec<Value> = rows
            .iter()
            .map(|row| {
                json!({
                    "id": row.resource_id,
                    "type": "message_batch",
                    "created_at": format_rfc3339(row.created_at),
                })
            })
            .collect();
        return json!({
            "data": data,
            "has_more": has_more,
            "first_id": first_id,
            "last_id": last_id,
        });
    }

    let object_name = match kind {
        ResourceKind::Video => "video",
        ResourceKind::File => "file",
        ResourceKind::Batch => "batch",
        _ => kind.as_str(),
    };
    let data: Vec<Value> = rows
        .iter()
        .map(|row| {
            let mut item = serde_json::Map::new();
            item.insert("id".into(), json!(row.resource_id));
            item.insert("object".into(), json!(object_name));
            item.insert("created_at".into(), json!(row.created_at));
            if !row.logical_model.is_empty() {
                item.insert("model".into(), json!(row.logical_model));
            }
            Value::Object(item)
        })
        .collect();
    json!({
        "object": "list",
        "data": data,
        "has_more": has_more,
        "first_id": first_id,
        "last_id": last_id,
    })
}

fn format_rfc3339(unix: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp(unix)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

/// 展开 Gemini 操作轮询的候选 `resource_id`：
/// 当客户端按逻辑模型名轮询 `models/{logical}/operations/{op}`，或只带
/// `operations/{op}` 轮询时，补充本分组中对应上游模型名的 `models/{upstream}/operations/{op}`。
fn expand_gemini_operation_lookup_ids(group: &GroupView, lookup_ids: &mut Vec<String>) {
    let mut extra = Vec::new();
    let mut matched_model_prefix = false;
    for id in lookup_ids.iter() {
        if let Some((model_part, op_part)) = id
            .strip_prefix("models/")
            .and_then(|rest| rest.split_once("/operations/"))
        {
            matched_model_prefix = true;
            if let Some(model_view) = group.find_model(model_part) {
                for target in &model_view.targets {
                    if !target.account.enabled {
                        continue;
                    }
                    let upstream_model = target
                        .target
                        .upstream_model
                        .trim()
                        .strip_prefix("models/")
                        .unwrap_or(target.target.upstream_model.trim());
                    if !upstream_model.is_empty() && upstream_model != model_part {
                        let candidate = format!("models/{upstream_model}/operations/{op_part}");
                        if !lookup_ids.contains(&candidate) && !extra.contains(&candidate) {
                            extra.push(candidate);
                        }
                    }
                }
            }
        }
    }
    if !matched_model_prefix
        && let Some(op_part) = lookup_ids
            .iter()
            .find_map(|id| id.strip_prefix("operations/"))
            .map(str::to_string)
    {
        for (logical_name, model_view) in &group.models {
            let logical_candidate = format!("models/{logical_name}/operations/{op_part}");
            if !lookup_ids.contains(&logical_candidate) && !extra.contains(&logical_candidate) {
                extra.push(logical_candidate);
            }
            for target in &model_view.targets {
                if !target.account.enabled
                    || !plausible_account_for_endpoint(&target.account, Endpoint::GeminiOperations)
                {
                    continue;
                }
                let upstream_model = target
                    .target
                    .upstream_model
                    .trim()
                    .strip_prefix("models/")
                    .unwrap_or(target.target.upstream_model.trim());
                if !upstream_model.is_empty() {
                    let candidate = format!("models/{upstream_model}/operations/{op_part}");
                    if !lookup_ids.contains(&candidate) && !extra.contains(&candidate) {
                        extra.push(candidate);
                    }
                }
            }
        }
    }
    lookup_ids.extend(extra);
}

fn build_resource_upstream_url(
    base_url: &str,
    prefer_row_path_under_v1beta: bool,
    row_resource_id: &str,
    upstream_suffix: &str,
    upstream_segments: &[String],
    raw_query: Option<&str>,
    allow_update_mask: bool,
) -> Result<Url, upstream::UpstreamError> {
    let mut url = if prefer_row_path_under_v1beta {
        if let Some(rest) = row_resource_id.strip_prefix("models/") {
            let segs: Vec<&str> = rest.split('/').collect();
            upstream::build_dynamic_url(base_url, "v1beta/models", segs, raw_query)?
        } else if let Some(rest) = row_resource_id.strip_prefix("operations/") {
            let segs: Vec<&str> = rest.split('/').collect();
            upstream::build_dynamic_url(base_url, "v1beta/operations", segs, raw_query)?
        } else {
            let seg_refs: Vec<&str> = upstream_segments.iter().map(String::as_str).collect();
            upstream::build_dynamic_url(base_url, upstream_suffix, seg_refs, raw_query)?
        }
    } else {
        let seg_refs: Vec<&str> = upstream_segments.iter().map(String::as_str).collect();
        upstream::build_dynamic_url(base_url, upstream_suffix, seg_refs, raw_query)?
    };
    if allow_update_mask && let Some(raw) = raw_query.map(str::trim).filter(|q| !q.is_empty()) {
        let raw = raw.strip_prefix('?').unwrap_or(raw);
        if let Ok(parsed) = Url::parse(&format!("http://akhub.invalid/?{raw}")) {
            let masks: Vec<(String, String)> = parsed
                .query_pairs()
                .filter(|(k, _)| k.as_ref() == "updateMask")
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            if !masks.is_empty() {
                let mut serializer = url.query_pairs_mut();
                for (k, v) in masks {
                    serializer.append_pair(&k, &v);
                }
            }
        }
    }
    Ok(url)
}

fn is_redirect_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn resolve_redirect_url(base: &Url, location: &str) -> Result<Url, &'static str> {
    let url = base.join(location).map_err(|_| "无法解析 Location URL")?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("Location 协议仅允许 http 或 https");
    }
    if url.host_str().is_none() {
        return Err("Location 缺少主机名");
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("Location 不允许内嵌凭据");
    }
    Ok(url)
}

async fn read_bounded_body(
    body: Body,
    max_bytes: usize,
    protocol: Protocol,
) -> Result<Bytes, GatewayError> {
    let mut stream = body.into_data_stream();
    let mut buf = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| {
            GatewayError::new(
                ErrorCode::RequestTooLarge,
                format!("请求体超过上限 {max_bytes} 字节，或读取中断"),
            )
            .with_protocol(protocol)
        })?;
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(GatewayError::new(
                ErrorCode::RequestTooLarge,
                format!("请求体超过上限 {max_bytes} 字节"),
            )
            .with_protocol(protocol));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

fn extract_query_param(raw_query: Option<&str>, key: &str) -> Option<String> {
    let raw = raw_query.map(str::trim).filter(|q| !q.is_empty())?;
    let raw = raw.strip_prefix('?').unwrap_or(raw);
    let url = Url::parse(&format!("http://akhub.invalid/?{raw}")).ok()?;
    url.query_pairs()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn query_has_param_value(raw_query: Option<&str>, key: &str, expected: &str) -> bool {
    extract_query_param(raw_query, key).is_some_and(|value| value.eq_ignore_ascii_case(expected))
}

fn missing_resource(
    state: &SharedState,
    group_id: &str,
    endpoint: Endpoint,
    protocol: Protocol,
    request_id: &str,
    started_unix: i64,
    started: Instant,
) -> Response {
    record_resource_call(
        state,
        group_id,
        endpoint,
        protocol,
        None,
        None,
        None,
        request_id,
        0,
        started_unix,
        started,
        &ResourceTrace::default(),
        ErrorCode::ResourceNotFound.status(),
        Some(ErrorCode::ResourceNotFound),
        stream::UsageBreakdown::default(),
        false,
    );
    GatewayError::new(
        ErrorCode::ResourceNotFound,
        "资源不存在、已过期，或不属于当前分组",
    )
    .with_protocol(protocol)
    .with_request_id(request_id)
    .into_response()
}

/// 固定资源只选择一次目标，但同一目标可先查任务、再取文件。
/// 分别保留实际发送的接口与响应，不从下游 HTTP 状态推断上游结果。
#[derive(Default)]
pub(super) struct ResourceTrace {
    steps: Vec<ResourceStep>,
}

struct ResourceStep {
    endpoint: Endpoint,
    started: Instant,
    status: Option<u16>,
    authenticated: bool,
    error: Option<ErrorCode>,
}

impl ResourceTrace {
    pub(super) fn poll(endpoint: Endpoint, started: Instant, status: Option<u16>) -> Self {
        Self {
            steps: vec![ResourceStep {
                endpoint,
                started,
                status,
                authenticated: true,
                error: None,
            }],
        }
    }

    fn sent(&mut self, endpoint: Endpoint, authenticated: bool) {
        self.steps.push(ResourceStep {
            endpoint,
            started: Instant::now(),
            status: None,
            error: None,
            authenticated,
        });
    }

    fn received(&mut self, status: StatusCode) {
        self.steps.last_mut().expect("响应对应已发出的请求").status = Some(status.as_u16());
    }

    fn failed(&mut self, error: ErrorCode) {
        self.steps.last_mut().expect("错误对应已发出的请求").error = Some(error);
    }

    fn last_status(&self) -> Option<u16> {
        self.steps.last().and_then(|s| s.status)
    }

    fn attach(&self, record: &mut RequestRecord, started: Instant, finished: Instant) {
        for (index, step) in self.steps.iter().enumerate() {
            let next = self.steps.get(index + 1);
            let last = next.is_none();
            let error = step.error.map(ErrorCode::as_str).or(if last {
                record.error_code.as_deref()
            } else {
                None
            });
            let status = step.status.map(i64::from);
            let outcome = match error {
                Some(CLIENT_GONE) => CLIENT_GONE,
                Some(_) => "failed",
                None if status.is_some_and(|s| (200..400).contains(&s))
                    && (!last || (200..400).contains(&record.http_status)) =>
                {
                    "ok"
                }
                _ => "failed",
            };
            let end = next.map_or(finished, |s| s.started);
            record.attempts_detail.push(AttemptRecord {
                seq: index as i64 + 1,
                target_id: record.target_id.clone(),
                account_id: record.account_id.clone(),
                upstream_model: record.upstream_model.clone(),
                endpoint: Some(step.endpoint.as_str().to_string()),
                started_at: record.started_at
                    + step.started.saturating_duration_since(started).as_secs() as i64,
                duration_ms: end.saturating_duration_since(step.started).as_millis() as i64,
                outcome: outcome.into(),
                error_code: error.map(str::to_string),
                upstream_status: status,
                effort: None,
                counts_against_budget: false,
                key_id: record.key_id.clone().filter(|_| step.authenticated),
                key_label: record.key_label.clone().filter(|_| step.authenticated),
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn record_resource_call(
    state: &SharedState,
    group_id: &str,
    endpoint: Endpoint,
    protocol: Protocol,
    logical_model: Option<&str>,
    target: Option<&TargetView>,
    credential: Option<&Arc<crate::credential::Credential>>,
    request_id: &str,
    request_bytes: usize,
    started_unix: i64,
    started: Instant,
    trace: &ResourceTrace,
    http_status: StatusCode,
    error_code: Option<ErrorCode>,
    usage: stream::UsageBreakdown,
    streaming: bool,
) {
    record_resource_call_raw_code(
        state,
        group_id,
        endpoint,
        protocol,
        logical_model,
        target,
        credential,
        request_id,
        request_bytes,
        started_unix,
        started,
        trace,
        http_status,
        error_code.map(ErrorCode::as_str),
        usage,
        streaming,
    );
}

#[allow(clippy::too_many_arguments)]
fn record_resource_call_raw_code(
    state: &SharedState,
    group_id: &str,
    endpoint: Endpoint,
    protocol: Protocol,
    logical_model: Option<&str>,
    target: Option<&TargetView>,
    credential: Option<&Arc<crate::credential::Credential>>,
    request_id: &str,
    request_bytes: usize,
    started_unix: i64,
    started: Instant,
    trace: &ResourceTrace,
    http_status: StatusCode,
    error_code: Option<&str>,
    usage: stream::UsageBreakdown,
    streaming: bool,
) {
    let finished = Instant::now();
    let credential = credential.filter(|_| trace.steps.iter().any(|s| s.authenticated));
    let mut record = RequestRecord {
        request_id: request_id.to_string(),
        started_at: started_unix,
        duration_ms: finished.saturating_duration_since(started).as_millis() as i64,
        protocol,
        streaming,
        group_id: Some(group_id.to_string()),
        logical_model: logical_model.map(str::to_string),
        target_id: target.map(|t| t.target.id.clone()),
        account_id: target.map(|t| t.account.id.clone()),
        upstream_model: target.map(|t| t.target.upstream_model.clone()),
        request_bytes: request_bytes as i64,
        upstream_status: trace.last_status().map(i64::from),
        http_status: http_status.as_u16() as i64,
        error_code: error_code.map(str::to_string),
        endpoint: Some(endpoint.as_str().to_string()),
        degraded: None,
        effective_multiplier: None,
        cheapest_multiplier: None,
        dearest_multiplier: None,
        effective_call_price: None,
        cheapest_call_price: None,
        dearest_call_price: None,
        attempts: i64::from(!trace.steps.is_empty()),
        queued_ms: 0,
        sticky_hit: false,
        sticky_kept: None,
        first_token_ms: None,
        input_tokens: usage.input.map(|n| n as i64),
        output_tokens: usage.output.map(|n| n as i64),
        config_version: Some(state.config.current().version as i64),
        sticky_wait_ms: None,
        sticky_freshness: None,
        sticky_origin: None,
        output_tps: None,
        cache_read_tokens: usage.cache_read.map(|n| n as i64),
        cache_write_tokens: usage.cache_write.map(|n| n as i64),
        reasoning_tokens: usage.reasoning.map(|n| n as i64),
        multiplier_source: None,
        quota_status: None,
        filter_summary: None,
        filter_details: None,
        selected_layer: None,
        key_id: credential.map(|k| k.id.clone()),
        key_label: credential.map(|k| k.label.clone()),
        effort_retries: 0,
        attempts_detail: Vec::new(),
    };
    trace.attach(&mut record, started, finished);
    state.recorder.record(record);
}

// =============================================================================
// 公开 Axum 路由处理器
// =============================================================================

// ---------------------------------------------------------------------- Videos

/// `GET /v1/videos`
pub async fn videos_list(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    list_resources(
        state,
        headers,
        uri,
        Endpoint::VideosList,
        ResourceKind::Video,
    )
    .await
}

/// `GET /v1/videos/{video_id}`
pub async fn videos_retrieve(
    State(state): State<SharedState>,
    Path(video_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::VideosRetrieve,
            kind: ResourceKind::Video,
            method: Method::GET,
            lookup_ids: vec![video_id.clone()],
            upstream_suffix: "v1/videos".into(),
            upstream_segments: vec![video_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `DELETE /v1/videos/{video_id}`
pub async fn videos_delete(
    State(state): State<SharedState>,
    Path(video_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::VideosDelete,
            kind: ResourceKind::Video,
            method: Method::DELETE,
            lookup_ids: vec![video_id.clone()],
            upstream_suffix: "v1/videos".into(),
            upstream_segments: vec![video_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `POST /v1/videos/{video_id}/cancel`
pub async fn videos_cancel(
    State(state): State<SharedState>,
    Path(video_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::VideosCancel,
            kind: ResourceKind::Video,
            method: Method::POST,
            lookup_ids: vec![video_id.clone()],
            upstream_suffix: "v1/videos".into(),
            upstream_segments: vec![video_id, "cancel".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET /v1/audio/tasks/{task_id}`
pub async fn audio_tasks_get(
    State(state): State<SharedState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::AudioTasksGet,
            kind: ResourceKind::AudioTask,
            method: Method::GET,
            lookup_ids: vec![task_id.clone()],
            upstream_suffix: "v1/audio/tasks".into(),
            upstream_segments: vec![task_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `POST /v1/audio/tasks/{task_id}/cancel`
pub async fn audio_tasks_cancel(
    State(state): State<SharedState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::AudioTasksCancel,
            kind: ResourceKind::AudioTask,
            method: Method::POST,
            lookup_ids: vec![task_id.clone()],
            upstream_suffix: "v1/audio/tasks".into(),
            upstream_segments: vec![task_id, "cancel".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET /v1/tasks/{task_id}`（极序通用异步任务查询，独立 `ResourceKind::Task` 避免与 `/v1/audio/tasks` 碰撞）
pub async fn tasks_get(
    State(state): State<SharedState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::TasksGet,
            kind: ResourceKind::Task,
            method: Method::GET,
            lookup_ids: vec![task_id.clone()],
            upstream_suffix: "v1/tasks".into(),
            upstream_segments: vec![task_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `POST /v1/tasks/{task_id}/cancel`（透传可选请求体，兼容 `{}` 与空体）
pub async fn tasks_cancel(
    State(state): State<SharedState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::TasksCancel,
            kind: ResourceKind::Task,
            method: Method::POST,
            lookup_ids: vec![task_id.clone()],
            upstream_suffix: "v1/tasks".into(),
            upstream_segments: vec![task_id, "cancel".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: Some(body),
        },
    )
    .await
}

/// `GET /v1/videos/{video_id}/content`（支持 `?variant=video|thumbnail|spritesheet`、Range 与 3xx 重定向）。
pub async fn videos_content(
    State(state): State<SharedState>,
    Path(video_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::VideosContent,
            kind: ResourceKind::Video,
            method: Method::GET,
            lookup_ids: vec![video_id.clone()],
            upstream_suffix: "v1/videos".into(),
            upstream_segments: vec![video_id, "content".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: true,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `POST /v1/videos/{video_id}/remix`（返回的新视频 ID 自动绑定到同一账号与凭据）。
pub async fn videos_remix(
    State(state): State<SharedState>,
    Path(video_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::VideosRemix,
            kind: ResourceKind::Video,
            method: Method::POST,
            lookup_ids: vec![video_id.clone()],
            upstream_suffix: "v1/videos".into(),
            upstream_segments: vec![video_id, "remix".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: Some(body),
        },
    )
    .await
}

// ------------------------------------------------------------------------- Ark

/// `GET /api/v3/contents/generations/tasks/{task_id}`
pub async fn ark_video_task_get(
    State(state): State<SharedState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::ArkVideoTasksGet,
            kind: ResourceKind::ArkVideoTask,
            method: Method::GET,
            lookup_ids: vec![task_id.clone()],
            upstream_suffix: "api/v3/contents/generations/tasks".into(),
            upstream_segments: vec![task_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `DELETE /api/v3/contents/generations/tasks/{task_id}`
pub async fn ark_video_task_delete(
    State(state): State<SharedState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::ArkVideoTasksDelete,
            kind: ResourceKind::ArkVideoTask,
            method: Method::DELETE,
            lookup_ids: vec![task_id.clone()],
            upstream_suffix: "api/v3/contents/generations/tasks".into(),
            upstream_segments: vec![task_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

// --------------------------------------------------------------------- MiniMax

/// `GET /v1/query/video_generation?task_id=...`（若响应包含 `file_id`，自动链式登记为 `MinimaxFile`）。
pub async fn minimax_video_query(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let Some(task_id) = extract_query_param(uri.query(), "task_id") else {
        return GatewayError::new(
            ErrorCode::UnsupportedParameter,
            "缺少必需的查询参数 task_id",
        )
        .with_protocol(Protocol::OpenAiChat)
        .into_response();
    };
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::MinimaxVideoQuery,
            kind: ResourceKind::MinimaxVideoTask,
            method: Method::GET,
            lookup_ids: vec![task_id],
            upstream_suffix: "v1/query/video_generation".into(),
            upstream_segments: Vec::new(),
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET /v1/files/retrieve?file_id=...`（定位到当初返回 `file_id` 的同一 MiniMax 账号）。
pub async fn minimax_file_retrieve(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let Some(file_id) = extract_query_param(uri.query(), "file_id") else {
        return GatewayError::new(
            ErrorCode::UnsupportedParameter,
            "缺少必需的查询参数 file_id",
        )
        .with_protocol(Protocol::OpenAiChat)
        .into_response();
    };
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::MinimaxFileRetrieve,
            kind: ResourceKind::MinimaxFile,
            method: Method::GET,
            lookup_ids: vec![file_id],
            upstream_suffix: "v1/files/retrieve".into(),
            upstream_segments: Vec::new(),
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

// ----------------------------------------------------------------------- Files

/// `GET /v1/files`
pub async fn files_list(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    list_resources(state, headers, uri, Endpoint::FilesList, ResourceKind::File).await
}

/// `GET /v1/files/{file_id}`
pub async fn files_retrieve(
    State(state): State<SharedState>,
    Path(file_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::FilesRetrieve,
            kind: ResourceKind::File,
            method: Method::GET,
            lookup_ids: vec![file_id.clone()],
            upstream_suffix: "v1/files".into(),
            upstream_segments: vec![file_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `DELETE /v1/files/{file_id}`
pub async fn files_delete(
    State(state): State<SharedState>,
    Path(file_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::FilesDelete,
            kind: ResourceKind::File,
            method: Method::DELETE,
            lookup_ids: vec![file_id.clone()],
            upstream_suffix: "v1/files".into(),
            upstream_segments: vec![file_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET /v1/files/{file_id}/content`
pub async fn files_content(
    State(state): State<SharedState>,
    Path(file_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::FilesContent,
            kind: ResourceKind::File,
            method: Method::GET,
            lookup_ids: vec![file_id.clone()],
            upstream_suffix: "v1/files".into(),
            upstream_segments: vec![file_id, "content".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: true,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

// --------------------------------------------------------------------- Batches

/// `GET /v1/batches`
pub async fn batches_list(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    list_resources(
        state,
        headers,
        uri,
        Endpoint::BatchesList,
        ResourceKind::Batch,
    )
    .await
}

/// `GET /v1/batches/{batch_id}`
pub async fn batches_retrieve(
    State(state): State<SharedState>,
    Path(batch_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::BatchesRetrieve,
            kind: ResourceKind::Batch,
            method: Method::GET,
            lookup_ids: vec![batch_id.clone()],
            upstream_suffix: "v1/batches".into(),
            upstream_segments: vec![batch_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `POST /v1/batches/{batch_id}/cancel`
pub async fn batches_cancel(
    State(state): State<SharedState>,
    Path(batch_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::BatchesCancel,
            kind: ResourceKind::Batch,
            method: Method::POST,
            lookup_ids: vec![batch_id.clone()],
            upstream_suffix: "v1/batches".into(),
            upstream_segments: vec![batch_id, "cancel".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

// --------------------------------------------------- Anthropic Message Batches

/// `GET /v1/messages/batches`
pub async fn messages_batches_list(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    list_resources(
        state,
        headers,
        uri,
        Endpoint::MessagesBatchesList,
        ResourceKind::AnthropicBatch,
    )
    .await
}

/// `GET /v1/messages/batches/{batch_id}`
pub async fn messages_batches_retrieve(
    State(state): State<SharedState>,
    Path(batch_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::MessagesBatchesRetrieve,
            kind: ResourceKind::AnthropicBatch,
            method: Method::GET,
            lookup_ids: vec![batch_id.clone()],
            upstream_suffix: "v1/messages/batches".into(),
            upstream_segments: vec![batch_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET /v1/messages/batches/{batch_id}/results`（JSONL 流式下载）。
pub async fn messages_batches_results(
    State(state): State<SharedState>,
    Path(batch_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::MessagesBatchesResults,
            kind: ResourceKind::AnthropicBatch,
            method: Method::GET,
            lookup_ids: vec![batch_id.clone()],
            upstream_suffix: "v1/messages/batches".into(),
            upstream_segments: vec![batch_id, "results".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: true,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `POST /v1/messages/batches/{batch_id}/cancel`
pub async fn messages_batches_cancel(
    State(state): State<SharedState>,
    Path(batch_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::MessagesBatchesCancel,
            kind: ResourceKind::AnthropicBatch,
            method: Method::POST,
            lookup_ids: vec![batch_id.clone()],
            upstream_suffix: "v1/messages/batches".into(),
            upstream_segments: vec![batch_id, "cancel".into()],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `DELETE /v1/messages/batches/{batch_id}`
pub async fn messages_batches_delete(
    State(state): State<SharedState>,
    Path(batch_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::MessagesBatchesDelete,
            kind: ResourceKind::AnthropicBatch,
            method: Method::DELETE,
            lookup_ids: vec![batch_id.clone()],
            upstream_suffix: "v1/messages/batches".into(),
            upstream_segments: vec![batch_id],
            prefer_row_path_under_v1beta: false,
            binary_stream: false,
            allow_query_key: false,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

// -------------------------------------------------------------- Gemini Stateful

/// `GET /v1beta/operations/{*op}`
pub async fn gemini_operation_get(
    State(state): State<SharedState>,
    Path(op): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let op_clean = op.trim_start_matches('/');
    let op_segments: Vec<String> = op_clean.split('/').map(str::to_string).collect();
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::GeminiOperations,
            kind: ResourceKind::GeminiOperation,
            method: Method::GET,
            lookup_ids: vec![format!("operations/{op_clean}"), op_clean.to_string()],
            upstream_suffix: "v1beta/operations".into(),
            upstream_segments: op_segments,
            prefer_row_path_under_v1beta: true,
            binary_stream: false,
            allow_query_key: true,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET /v1beta/models/{model}/operations/{*op}`
pub async fn gemini_model_operation_get(
    State(state): State<SharedState>,
    Path((model, op)): Path<(String, String)>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let op_clean = op.trim_start_matches('/');
    let mut segments = vec![model.clone(), "operations".to_string()];
    segments.extend(op_clean.split('/').map(str::to_string));
    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint: Endpoint::GeminiOperations,
            kind: ResourceKind::GeminiOperation,
            method: Method::GET,
            lookup_ids: vec![
                format!("models/{model}/operations/{op_clean}"),
                format!("operations/{op_clean}"),
                op_clean.to_string(),
            ],
            upstream_suffix: "v1beta/models".into(),
            upstream_segments: segments,
            prefer_row_path_under_v1beta: true,
            binary_stream: false,
            allow_query_key: true,
            headers: &headers,
            raw_query: uri.query(),
            body: None,
        },
    )
    .await
}

/// `GET/PATCH/DELETE /v1beta/{cachedContents|files|interactions}/{*id}`
///
/// 根据请求路径自动识别集合类型（`cachedContents` / `files` / `interactions`）；
/// 当 `GET /v1beta/files/{id}?alt=media` 时自动切换为二进制流式直通。
pub async fn gemini_resource_proxy(
    State(state): State<SharedState>,
    Path(id): Path<String>,
    method: Method,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    let path = uri.path();
    let (collection, endpoint, kind) = if path.starts_with("/v1beta/cachedContents/") {
        (
            "cachedContents",
            Endpoint::GeminiCachedContents,
            ResourceKind::GeminiCachedContent,
        )
    } else if path.starts_with("/v1beta/files/") {
        ("files", Endpoint::GeminiFiles, ResourceKind::GeminiFile)
    } else if path.starts_with("/v1beta/interactions/") {
        (
            "interactions",
            Endpoint::GeminiInteractions,
            ResourceKind::GeminiInteraction,
        )
    } else {
        return GatewayError::new(ErrorCode::ResourceNotFound, "不支持的 Gemini 资源路径")
            .with_protocol(Protocol::Gemini)
            .into_response();
    };

    let id_clean = id
        .trim_start_matches('/')
        .strip_prefix(&format!("{collection}/"))
        .unwrap_or(id.trim_start_matches('/'));
    let segments: Vec<String> = id_clean.split('/').map(str::to_string).collect();
    let binary_stream = kind == ResourceKind::GeminiFile
        && method == Method::GET
        && query_has_param_value(uri.query(), "alt", "media");
    let has_body = matches!(method, Method::POST | Method::PATCH);

    DirectResourceProxy::execute(
        state,
        ResourceRequest {
            endpoint,
            kind,
            method,
            lookup_ids: vec![format!("{collection}/{id_clean}"), id_clean.to_string()],
            upstream_suffix: format!("v1beta/{collection}"),
            upstream_segments: segments,
            prefer_row_path_under_v1beta: false,
            binary_stream,
            allow_query_key: true,
            headers: &headers,
            raw_query: uri.query(),
            body: has_body.then_some(body),
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_model_back_to_logical_name_only_when_different() {
        let mut payload = json!({"id": "vid_1", "model": "sora-2-real", "status": "completed"});
        assert!(rewrite_response_model(
            &mut payload,
            "sora-2",
            "sora-2-real"
        ));
        assert_eq!(payload["model"], "sora-2");

        // 逻辑名与上游名一致或为空时不改动。
        let mut same = json!({"id": "vid_1", "model": "sora-2"});
        assert!(!rewrite_response_model(&mut same, "sora-2", "sora-2"));
        assert!(!rewrite_response_model(&mut same, "", "sora-2"));
    }

    #[test]
    fn extracts_string_and_numeric_derived_ids() {
        assert_eq!(
            extract_id_string(&json!({"id": "vid_new_123"}), "id"),
            Some("vid_new_123".into())
        );
        assert_eq!(
            extract_id_string(&json!({"file_id": 9876543210_u64}), "file_id"),
            Some("9876543210".into())
        );
        assert_eq!(
            extract_id_string(&json!({"file_id": "  "}), "file_id"),
            None
        );
        assert_eq!(extract_id_string(&json!({"file_id": 0}), "file_id"), None);
    }

    #[test]
    fn redirect_url_resolver_blocks_unsafe_schemes_and_credentials() {
        let base = Url::parse("https://api.example.com/v1/videos/vid_1/content").unwrap();
        assert_eq!(
            resolve_redirect_url(&base, "https://cdn.example.com/out.mp4")
                .unwrap()
                .as_str(),
            "https://cdn.example.com/out.mp4"
        );
        assert_eq!(
            resolve_redirect_url(&base, "/blobs/out.mp4")
                .unwrap()
                .as_str(),
            "https://api.example.com/blobs/out.mp4"
        );
        assert!(resolve_redirect_url(&base, "file:///etc/passwd").is_err());
        assert!(resolve_redirect_url(&base, "https://user:pass@cdn.example.com/out.mp4").is_err());
    }

    #[test]
    fn local_list_envelopes_match_openai_and_anthropic_shapes() {
        let rows = vec![UpstreamResourceRow {
            group_id: "g1".into(),
            kind: ResourceKind::Video.as_str().into(),
            resource_id: "vid_1".into(),
            account_id: "a1".into(),
            target_id: "t1".into(),
            key_digest: "d1".into(),
            logical_model: "sora-2".into(),
            upstream_model: "sora-2-real".into(),
            protocol: "openai_chat".into(),
            endpoint: "videos_create".into(),
            meta_json: None,
            created_at: 1_700_000_000,
            expires_at: 1_700_600_000,
        }];
        let openai =
            build_local_list_envelope(ResourceKind::Video, Protocol::OpenAiChat, &rows, true);
        assert_eq!(openai["object"], "list");
        assert_eq!(openai["data"][0]["id"], "vid_1");
        assert_eq!(openai["data"][0]["object"], "video");
        assert_eq!(openai["data"][0]["model"], "sora-2");
        assert_eq!(openai["has_more"], true);

        let anthropic = build_local_list_envelope(
            ResourceKind::AnthropicBatch,
            Protocol::AnthropicMessages,
            &rows,
            false,
        );
        assert_eq!(anthropic["data"][0]["id"], "vid_1");
        assert_eq!(anthropic["data"][0]["type"], "message_batch");
        assert_eq!(anthropic["first_id"], "vid_1");
        assert_eq!(anthropic["last_id"], "vid_1");
        assert_eq!(anthropic["has_more"], false);
    }

    #[test]
    fn gemini_operation_url_deduplicates_v1beta_and_v1_base_urls() {
        for base in [
            "https://generativelanguage.googleapis.com",
            "https://generativelanguage.googleapis.com/v1beta",
            "https://proxy.example/v1",
        ] {
            let url = build_resource_upstream_url(
                base,
                true,
                "models/veo-3.0-generate-001/operations/op-123",
                "v1beta/operations",
                &["op-123".to_string()],
                Some("key=secret"),
                false,
            )
            .unwrap();
            assert_eq!(
                url.path(),
                "/v1beta/models/veo-3.0-generate-001/operations/op-123",
                "base={base} -> {url}"
            );
            assert!(url.query().is_none(), "key 必须被剥离：{url}");
        }

        // operations/ 前缀也直接映射到 /v1beta/operations/...，不误拼模型路径。
        let op_url = build_resource_upstream_url(
            "https://generativelanguage.googleapis.com",
            true,
            "operations/op-root-9",
            "v1beta/models",
            &["veo-3".into(), "operations".into(), "op-root-9".into()],
            None,
            false,
        )
        .unwrap();
        assert_eq!(op_url.path(), "/v1beta/operations/op-root-9");

        // Gemini cachedContents PATCH 放行 updateMask 并继续剥离 key。
        let patch_url = build_resource_upstream_url(
            "https://generativelanguage.googleapis.com",
            false,
            "cachedContents/c1",
            "v1beta/cachedContents",
            &["c1".into()],
            Some("updateMask=ttl&key=secret"),
            true,
        )
        .unwrap();
        assert_eq!(patch_url.query(), Some("updateMask=ttl"));
    }
}
