//! 下游入口路由与请求生命周期（§7.1、§8）。

pub mod background;
pub mod error;
pub mod images;
pub mod media;
pub mod models;
pub mod multipart;
pub mod passthrough;
pub mod resources;
pub mod responses;
pub mod settle;
pub mod stream;
pub mod translate;

use std::time::Instant;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::app::SharedState;
use crate::auth;
use crate::domain::Protocol;
use crate::gateway::error::{ErrorCode, GatewayError};
use crate::upstream::{Endpoint, ModelSource, ResourceKind};

/// 组装 `/v1`、`/v1beta` 与 `/api/v3` 下的全部公开网关接口。
pub fn router() -> Router<SharedState> {
    Router::new()
        // ----------------------------------------------------------- 核心推理与辅助
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/messages", post(messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .route("/v1/responses", post(responses_create))
        // Responses 的查询、删除与取消（§15.1、§15.2）。全部走网关 ID。
        .route(
            "/v1/responses/{id}",
            get(responses::retrieve).delete(responses::destroy),
        )
        .route("/v1/responses/{id}/cancel", post(responses::cancel))
        .route(
            "/v1/responses/{id}/input_items",
            get(responses::input_items),
        )
        // 静态段优先于参数段，所以这两个不会被 `{id}` 吃掉。两者都只能原生
        // 转发（§15.4）：走完整调度链路，拿不到原生上游就明确返回不支持。
        .route("/v1/responses/compact", post(responses_compact))
        .route("/v1/responses/input_tokens", post(responses_input_tokens))
        // --------------------------------------------------------------- 模型列表与查询
        .route("/v1/models", get(models::list))
        // 兼容含斜杠模型 ID（如 `deepseek-ai/DeepSeek-V3`）与 Gemini `/v1/models/{model}:{action}`。
        .route(
            "/v1/models/{*model}",
            get(models::get).post(gemini_v1_model_action),
        )
        // --------------------------------------------------------------- 图片端点
        .route("/v1/images/generations", post(images_generations))
        .route("/v1/images/edits", post(images_edits))
        .route("/v1/images/variations", post(images_variations))
        // 异步下单与任务轮询（§14.9）：形状来自 sub2api，客户端拿到的任务 ID
        // 是上游签发的，轮询按定位表回到接单账号（见 images 模块）。
        .route(
            "/v1/images/generations/async",
            post(images_generations_async),
        )
        .route("/v1/images/edits/async", post(images_edits_async))
        .route("/v1/images/tasks/{task_id}", get(images::task_status))
        // ------------------------------------------------------------- Gemini 原生接口
        .route("/v1beta/models", get(models::list_gemini_models))
        .route(
            "/v1beta/models/{*rest}",
            get(gemini_v1beta_models_get).post(gemini_v1beta_model_action),
        )
        .route(
            "/v1beta/operations/{*op}",
            get(resources::gemini_operation_get),
        )
        .route(
            "/v1beta/cachedContents",
            post(gemini_cached_contents_create),
        )
        .route(
            "/v1beta/cachedContents/{*id}",
            get(resources::gemini_resource_proxy)
                .patch(resources::gemini_resource_proxy)
                .delete(resources::gemini_resource_proxy),
        )
        .route("/v1beta/files", post(gemini_files_create))
        .route(
            "/v1beta/files/{*id}",
            get(resources::gemini_resource_proxy).delete(resources::gemini_resource_proxy),
        )
        .route("/v1beta/interactions", post(gemini_interactions_create))
        .route(
            "/v1beta/interactions/{*id}",
            get(resources::gemini_resource_proxy).delete(resources::gemini_resource_proxy),
        )
        // --------------------------------------------------- 视频生成（OpenAI/Grok/Ark/MiniMax）
        .route(
            "/v1/videos",
            post(videos_create).get(resources::videos_list),
        )
        .route("/v1/videos/generations", post(videos_generations))
        .route("/v1/videos/edits", post(videos_edits))
        .route("/v1/videos/extensions", post(videos_extensions))
        .route(
            "/v1/videos/{video_id}",
            get(resources::videos_retrieve).delete(resources::videos_delete),
        )
        .route(
            "/v1/videos/{video_id}/cancel",
            post(resources::videos_cancel),
        )
        .route(
            "/v1/videos/{video_id}/content",
            get(resources::videos_content),
        )
        .route("/v1/videos/{video_id}/remix", post(resources::videos_remix))
        .route(
            "/api/v3/contents/generations/tasks",
            post(ark_video_tasks_create),
        )
        .route(
            "/api/v3/contents/generations/tasks/{task_id}",
            get(resources::ark_video_task_get).delete(resources::ark_video_task_delete),
        )
        .route("/v1/video_generation", post(minimax_video_create))
        .route(
            "/v1/query/video_generation",
            get(resources::minimax_video_query),
        )
        .route("/v1/files/retrieve", get(resources::minimax_file_retrieve))
        // --------------------------------------------------- 音频、嵌入与标准 OpenAI 端点
        .route("/v1/audio/speech", post(audio_speech))
        .route("/v1/audio/tasks", post(audio_tasks_create))
        .route("/v1/audio/tasks/{task_id}", get(resources::audio_tasks_get))
        .route(
            "/v1/audio/tasks/{task_id}/cancel",
            post(resources::audio_tasks_cancel),
        )
        .route("/v1/tasks", post(tasks_create))
        .route("/v1/tasks/{task_id}", get(resources::tasks_get))
        .route("/v1/tasks/{task_id}/cancel", post(resources::tasks_cancel))
        .route("/v1/audio/transcriptions", post(audio_transcriptions))
        .route("/v1/audio/translations", post(audio_translations))
        .route("/v1/media", post(media_upload))
        .route("/v1/media/import", post(media_import))
        .route("/v1/embeddings", post(embeddings))
        .route("/v1/rerank", post(rerank))
        .route("/v1/moderations", post(moderations))
        .route("/v1/completions", post(completions))
        .route("/v1/realtime/sessions", post(realtime_sessions))
        .route("/v1/realtime/client_secrets", post(realtime_client_secrets))
        // --------------------------------------------------- Files / Batches / Anthropic Batches
        .route("/v1/files", post(files_create).get(resources::files_list))
        .route(
            "/v1/files/{file_id}",
            get(resources::files_retrieve).delete(resources::files_delete),
        )
        .route("/v1/files/{file_id}/content", get(resources::files_content))
        .route(
            "/v1/batches",
            post(batches_create).get(resources::batches_list),
        )
        .route("/v1/batches/{batch_id}", get(resources::batches_retrieve))
        .route(
            "/v1/batches/{batch_id}/cancel",
            post(resources::batches_cancel),
        )
        .route(
            "/v1/messages/batches",
            post(messages_batches_create).get(resources::messages_batches_list),
        )
        .route(
            "/v1/messages/batches/{batch_id}",
            get(resources::messages_batches_retrieve).delete(resources::messages_batches_delete),
        )
        .route(
            "/v1/messages/batches/{batch_id}/results",
            get(resources::messages_batches_results),
        )
        .route(
            "/v1/messages/batches/{batch_id}/cancel",
            post(resources::messages_batches_cancel),
        )
        // --------------------------------------------------- 独立工具端点（DeepSeek /v1/tools/*）
        .route("/v1/tools/search", post(tools_search))
        .route("/v1/tools/fetch", post(tools_fetch))
        .route("/v1/tools/asr", post(tools_asr))
        .route("/v1/tools/tts", post(tools_tts))
        .route("/v1/tools/ocr", post(tools_ocr))
}

/// 附加路由元数据，用于 Gemini 动态路径参数与版本透传。
#[derive(Default)]
struct RouteMeta<'a> {
    url_model: Option<&'a str>,
    gemini_version: Option<&'a str>,
    gemini_action: Option<&'a str>,
}

async fn chat_completions(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ChatCompletions).await
}

async fn messages(state: State<SharedState>, headers: HeaderMap, uri: Uri, body: Body) -> Response {
    handle(state, headers, uri, body, Endpoint::Messages).await
}

async fn count_tokens(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::CountTokens).await
}

async fn responses_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::Responses).await
}

/// `POST /v1/images/generations`：只能原生转发到 OpenAI 兼容上游。
async fn images_generations(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ImagesGenerations).await
}

/// `POST /v1/images/edits`：JSON 以外也允许原样携带 multipart 正文。
async fn images_edits(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ImagesEdits).await
}

/// `POST /v1/images/variations`：与 edits 一样是 multipart 原生透传（允许省略 model）。
async fn images_variations(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ImagesVariations).await
}

/// `POST /v1/images/generations/async`：异步下单，走的还是同一条调度链路。
async fn images_generations_async(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ImagesGenerationsAsync).await
}

/// `POST /v1/images/edits/async`：异步改图下单，multipart 同样原样透传。
async fn images_edits_async(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ImagesEditsAsync).await
}

/// `POST /v1/responses/compact`：只能原生转发，没有等价适配器（§15.4）。
async fn responses_compact(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ResponsesCompact).await
}

/// `POST /v1/responses/input_tokens`：只能原生转发（§15.4）。
async fn responses_input_tokens(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ResponsesInputTokens).await
}

// ---------------------------------------------------------------------- Gemini

/// `GET /v1beta/models/{*rest}`：含 `/operations/` 时路由到 Veo 长任务轮询，否则查询单个逻辑模型。
async fn gemini_v1beta_models_get(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    Path(rest): Path<String>,
) -> Response {
    let clean = rest.trim_start_matches('/');
    if let Some((model, op)) = clean.split_once("/operations/")
        && !model.is_empty()
        && !op.is_empty()
    {
        return resources::gemini_model_operation_get(
            state,
            Path((model.to_string(), op.to_string())),
            headers,
            uri,
        )
        .await;
    }
    models::get_gemini_model(state, headers, uri, Path(rest)).await
}

/// `POST /v1beta/models/{*rest}`：解析 `{model}:{action}` 动态动作。
async fn gemini_v1beta_model_action(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    Path(rest): Path<String>,
    body: Body,
) -> Response {
    handle_gemini_model_action(state, headers, uri, "v1beta", &rest, body).await
}

/// `POST /v1/models/{*model}`：兼容 Gemini `/v1/models/{model}:{action}` 路径。
async fn gemini_v1_model_action(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    Path(rest): Path<String>,
    body: Body,
) -> Response {
    handle_gemini_model_action(state, headers, uri, "v1", &rest, body).await
}

async fn handle_gemini_model_action(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    version: &str,
    rest: &str,
    body: Body,
) -> Response {
    let clean = rest.trim_start_matches('/');
    let Some((raw_model, action)) = clean.rsplit_once(':') else {
        return GatewayError::new(ErrorCode::RouteNotFound, "接口不存在")
            .with_protocol(Protocol::Gemini)
            .into_response();
    };
    let model = raw_model.trim_start_matches("models/").trim();
    if model.is_empty() {
        return GatewayError::new(ErrorCode::RouteNotFound, "接口不存在")
            .with_protocol(Protocol::Gemini)
            .into_response();
    }
    let Some(endpoint) = map_gemini_action(action) else {
        return GatewayError::new(
            ErrorCode::RouteNotFound,
            format!("不支持的 Gemini 模型动作：{action}"),
        )
        .with_protocol(Protocol::Gemini)
        .into_response();
    };
    handle_with_meta(
        state,
        headers,
        uri,
        body,
        endpoint,
        RouteMeta {
            url_model: Some(model),
            gemini_version: Some(version),
            gemini_action: Some(action),
        },
    )
    .await
}

fn map_gemini_action(action: &str) -> Option<Endpoint> {
    match action {
        "generateContent" => Some(Endpoint::GeminiGenerateContent),
        "streamGenerateContent" => Some(Endpoint::GeminiStreamGenerateContent),
        "countTokens" => Some(Endpoint::GeminiCountTokens),
        "embedContent" => Some(Endpoint::GeminiEmbedContent),
        "batchEmbedContents" => Some(Endpoint::GeminiBatchEmbedContents),
        "predict" => Some(Endpoint::GeminiPredict),
        "predictLongRunning" => Some(Endpoint::GeminiPredictLongRunning),
        _ => None,
    }
}

async fn gemini_cached_contents_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::GeminiCachedContents).await
}

async fn gemini_files_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::GeminiFiles).await
}

async fn gemini_interactions_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::GeminiInteractions).await
}

// ---------------------------------------------------------------------- Videos

async fn videos_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::VideosCreate).await
}

async fn videos_generations(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::VideosGenerations).await
}

async fn videos_edits(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::VideosEdits).await
}

async fn videos_extensions(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::VideosExtensions).await
}

async fn ark_video_tasks_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ArkVideoTasksCreate).await
}

async fn minimax_video_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::MinimaxVideoCreate).await
}

// -------------------------------------------------------- Audio & Standard API

async fn audio_speech(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::AudioSpeech).await
}

async fn audio_tasks_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::AudioTasksCreate).await
}

async fn tasks_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::TasksCreate).await
}

async fn media_upload(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::MediaUpload).await
}

async fn media_import(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::MediaImport).await
}

async fn audio_transcriptions(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::AudioTranscriptions).await
}

async fn audio_translations(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::AudioTranslations).await
}

async fn embeddings(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::Embeddings).await
}

async fn rerank(state: State<SharedState>, headers: HeaderMap, uri: Uri, body: Body) -> Response {
    handle(state, headers, uri, body, Endpoint::Rerank).await
}

async fn moderations(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::Moderations).await
}

async fn completions(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::Completions).await
}

async fn realtime_sessions(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::RealtimeSessions).await
}

async fn realtime_client_secrets(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::RealtimeClientSecrets).await
}

// -------------------------------------------------- Files & Batches & Messages

async fn files_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::FilesCreate).await
}

async fn batches_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::BatchesCreate).await
}

async fn messages_batches_create(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::MessagesBatchesCreate).await
}

// -------------------------------------------------- DeepSeek 独立工具端点

async fn tools_search(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ToolsSearch).await
}

async fn tools_fetch(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ToolsFetch).await
}

async fn tools_asr(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ToolsAsr).await
}

async fn tools_tts(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ToolsTts).await
}

async fn tools_ocr(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
) -> Response {
    handle(state, headers, uri, body, Endpoint::ToolsOcr).await
}

/// 统一请求处理入口（无附加路由元数据）。
async fn handle(
    state: State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
    endpoint: Endpoint,
) -> Response {
    handle_with_meta(state, headers, uri, body, endpoint, RouteMeta::default()).await
}

/// §8 中描述的完整请求处理生命周期（兼容 JSON、multipart、URL 路径模型与模型无关端点）。
async fn handle_with_meta(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    body: Body,
    endpoint: Endpoint,
    route: RouteMeta<'_>,
) -> Response {
    let started_at = Instant::now();
    let started_unix = crate::storage::now_unix();
    // 请求 ID 在最早期生成，之后每一条日志和响应都带着它。
    let request_id = format!("req_{}", ulid::Ulid::generate());
    let spec = endpoint.spec();
    let protocol = spec.protocol;

    let credential = match auth::extract_credential_with_query(&headers, uri.query()) {
        Ok(credential) => credential,
        Err(error) => {
            return error
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
        }
    };

    // 配置快照只读一次，整个请求生命周期都用同一份（§21）。
    let config = state.config.current();
    let group = match auth::authenticate(&config, &state.key_digest, &credential) {
        Ok(group) => std::sync::Arc::clone(group),
        Err(error) => {
            return error
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
        }
    };

    let temp_dir = state.data_dir.join(crate::app::TEMP_DIR_NAME);
    let max_bytes = state.settings.get().max_request_bytes;
    let is_multipart = multipart::is_multipart_content_type(&headers);
    let (mut body, request_bytes, raw) = if is_multipart {
        if !spec.accepts_multipart {
            return GatewayError::new(
                ErrorCode::UnsupportedParameter,
                format!(
                    "接口 /{} 不支持 multipart/form-data 请求体",
                    endpoint.path()
                ),
            )
            .with_protocol(protocol)
            .with_request_id(request_id)
            .into_response();
        }
        let content_type = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok());
        let parsed_multipart = match multipart::read_multipart_body(
            body,
            content_type,
            max_bytes,
            protocol,
            &temp_dir,
        )
        .await
        {
            Ok(parsed) => parsed,
            Err(error) => return error.with_request_id(request_id).into_response(),
        };
        let mut synthetic = serde_json::Map::new();
        if let Some(model) = parsed_multipart.summary.model.as_deref() {
            synthetic.insert("model".into(), serde_json::Value::String(model.to_string()));
        }
        if parsed_multipart.summary.streaming {
            synthetic.insert("stream".into(), serde_json::Value::Bool(true));
        }
        let total = parsed_multipart.total_bytes;
        (
            serde_json::Value::Object(synthetic),
            total,
            Some(parsed_multipart),
        )
    } else {
        let (parsed, request_bytes) =
            match passthrough::read_body(body, max_bytes, protocol, &temp_dir).await {
                Ok(parsed) => parsed,
                Err(error) => return error.with_request_id(request_id).into_response(),
            };
        (parsed, request_bytes, None)
    };

    // 按端点的声明式 ModelSource 提取逻辑模型名或标记为模型无关路由。
    let (requested_model, model_less) = match resolve_requested_model(
        endpoint,
        spec.model_source,
        &body,
        raw.as_ref(),
        route.url_model,
        protocol,
    ) {
        Ok(result) => result,
        Err(error) => return error.with_request_id(request_id).into_response(),
    };

    // 下游可以用别名请求同一个逻辑模型；记录、成本与粘性统一落到主名，
    // 避免同一模型因为入口名字不同被拆成多份（§16.4 修订）。
    // 日报按 Sub2API 发来的名字核算，单独保留它用过的别名，不改变调度和粘性的主名。
    let (logical_model, requested_alias) = if model_less {
        (String::new(), None)
    } else if let Some(model) = group.find_model(&requested_model) {
        let alias = (model.model.name != requested_model).then_some(requested_model);
        (model.model.name.clone(), alias)
    } else {
        (requested_model, None)
    };

    // Anthropic Message Batches 单次请求只能发往同一个上游账号：校验所有项的
    // `params.model` 均解析到同一逻辑模型，避免混合模型批次把未映射模型名错发给首项账号。
    if endpoint.spec().model_source == ModelSource::BatchItems
        && !model_less
        && let Some(items) = body.get("requests").and_then(serde_json::Value::as_array)
    {
        for item in items {
            if let Some(item_model) = item
                .pointer("/params/model")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|m| !m.is_empty())
            {
                let resolved = group
                    .find_model(item_model)
                    .map(|m| m.model.name.as_str())
                    .unwrap_or(item_model);
                if resolved != logical_model {
                    return GatewayError::new(
                        ErrorCode::UnsupportedParameter,
                        format!(
                            "批处理请求包含多个不同的逻辑模型（{logical_model} 与 {item_model}），请按模型拆分批次"
                        ),
                    )
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
                }
            }
        }
    }

    // Responses 状态链在入口一次性处理：准备原生续链与可重放合并体、或
    // 立即报过期（§15.2）。仅作用于 OpenAI Responses 协议入口。
    let mut chain = responses::ChainPlan::new(group.group.id.clone(), logical_model.clone());
    chain.meta.raw_query = uri.query().map(str::to_string);
    chain.meta.gemini_version = route.gemini_version.map(str::to_string);
    chain.meta.gemini_action = route.gemini_action.map(str::to_string);
    chain.meta.model_less = model_less;

    // `POST /v1/batches` 通过 `input_file_id` 强制钉回当初上传该文件的原账号与原凭据。
    if endpoint == Endpoint::BatchesCreate
        && let Some(input_file_id) = body
            .get("input_file_id")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
    {
        match state
            .store
            .lookup_upstream_resource(
                &group.group.id,
                ResourceKind::File.as_str(),
                input_file_id,
                started_unix,
            )
            .await
        {
            Ok(Some(row)) => {
                chain.meta.resource_pin = Some(responses::PinnedResource {
                    account_id: row.account_id,
                    target_id: row.target_id,
                    key_digest: (!row.key_digest.is_empty()).then_some(row.key_digest),
                });
            }
            Ok(None) => {
                return GatewayError::new(
                    ErrorCode::ResourceNotFound,
                    format!("输入文件 {input_file_id} 不存在或已过期"),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
            Err(error) => {
                tracing::warn!(%error, request_id, input_file_id, "查询输入文件归属失败");
                return GatewayError::new(ErrorCode::InternalError, "读取资源定位失败")
                    .with_protocol(protocol)
                    .with_request_id(request_id)
                    .into_response();
            }
        }
    }

    // Gemini 生成请求携带 `cachedContent` / `cached_content` 时，强制钉回创建该缓存的原账号与原凭据，
    // 避免首次请求被加权抽签派发到不持有该缓存的其他账号。
    if endpoint.is_gemini()
        && chain.meta.resource_pin.is_none()
        && let Some(cached_name) = body
            .get("cachedContent")
            .or_else(|| body.get("cached_content"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
    {
        let short_id = cached_name
            .strip_prefix("cachedContents/")
            .unwrap_or(cached_name);
        let full_id = format!("cachedContents/{short_id}");
        let mut found = None;
        for candidate_id in [full_id.as_str(), short_id] {
            match state
                .store
                .lookup_upstream_resource(
                    &group.group.id,
                    ResourceKind::GeminiCachedContent.as_str(),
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
                    tracing::warn!(%error, request_id, cached_name, "查询 Gemini 缓存归属失败");
                    return GatewayError::new(ErrorCode::InternalError, "读取资源定位失败")
                        .with_protocol(protocol)
                        .with_request_id(request_id)
                        .into_response();
                }
            }
        }
        match found {
            Some(row) => {
                chain.meta.resource_pin = Some(responses::PinnedResource {
                    account_id: row.account_id,
                    target_id: row.target_id,
                    key_digest: (!row.key_digest.is_empty()).then_some(row.key_digest),
                });
            }
            None => {
                return GatewayError::new(
                    ErrorCode::ResourceNotFound,
                    format!("缓存上下文 {cached_name} 不存在或已过期"),
                )
                .with_protocol(protocol)
                .with_request_id(request_id)
                .into_response();
            }
        }
    }

    // `POST /v1/audio/tasks` 与 `POST /v1/tasks` 引用的本地/导入 mediaId 绑定上游单把 API Key：
    // 必须强钉回同一 `(account_id, key_digest)`；跨账号/跨凭据混用立即拒绝。
    if matches!(endpoint, Endpoint::AudioTasksCreate | Endpoint::TasksCreate)
        && chain.meta.resource_pin.is_none()
    {
        let media_ids = collect_audio_task_media_ids(&body);
        if !media_ids.is_empty() {
            let mut resolved_pin: Option<responses::PinnedResource> = None;
            for media_id in media_ids {
                match state
                    .store
                    .lookup_upstream_resource(
                        &group.group.id,
                        ResourceKind::MediaAsset.as_str(),
                        &media_id,
                        started_unix,
                    )
                    .await
                {
                    Ok(Some(row)) => {
                        let key_digest = (!row.key_digest.is_empty()).then_some(row.key_digest);
                        if let Some(existing) = &resolved_pin {
                            if existing.account_id != row.account_id
                                || existing.key_digest != key_digest
                            {
                                return GatewayError::new(
                                    ErrorCode::UnsupportedParameter,
                                    "引用的媒体素材必须来自同一上游账号与同一把 API Key",
                                )
                                .with_protocol(protocol)
                                .with_request_id(request_id)
                                .into_response();
                            }
                        } else {
                            resolved_pin = Some(responses::PinnedResource {
                                account_id: row.account_id,
                                target_id: row.target_id,
                                key_digest,
                            });
                        }
                    }
                    Ok(None) => {
                        return GatewayError::new(
                            ErrorCode::ResourceNotFound,
                            format!("媒体素材 {media_id} 不存在或已过期"),
                        )
                        .with_protocol(protocol)
                        .with_request_id(request_id)
                        .into_response();
                    }
                    Err(error) => {
                        tracing::warn!(%error, request_id, media_id, "查询媒体素材归属失败");
                        return GatewayError::new(ErrorCode::InternalError, "读取资源定位失败")
                            .with_protocol(protocol)
                            .with_request_id(request_id)
                            .into_response();
                    }
                }
            }
            chain.meta.resource_pin = resolved_pin;
        }
    }

    if protocol == Protocol::OpenAiResponses
        && let Err(error) =
            responses::resolve_request(&state, &mut chain, &mut body, protocol).await
    {
        return error.with_request_id(request_id).into_response();
    }

    passthrough::forward(passthrough::Forward {
        state: std::sync::Arc::clone(&state),
        group: std::sync::Arc::clone(&group),
        endpoint,
        request_id: request_id.clone(),
        downstream_headers: headers.clone(),
        body: std::sync::Arc::new(body),
        raw,
        logical_model,
        requested_alias,
        request_bytes,
        started_at,
        started_unix,
        // 入口捕获，不等到结算再读：一次请求可能跨过多次配置变更（见字段说明）。
        config_version: config.version as i64,
        chain,
    })
    .await
}

/// 按端点的 [`ModelSource`] 解析逻辑模型名；返回 `(requested_model, model_less)`。
fn resolve_requested_model(
    endpoint: Endpoint,
    source: ModelSource,
    body: &serde_json::Value,
    raw: Option<&passthrough::RawBody>,
    url_model: Option<&str>,
    protocol: Protocol,
) -> Result<(String, bool), GatewayError> {
    let clean_model = |raw: &str| -> String {
        let trimmed = raw.trim();
        if protocol == Protocol::Gemini {
            trimmed
                .strip_prefix("models/")
                .unwrap_or(trimmed)
                .to_string()
        } else {
            trimmed.to_string()
        }
    };

    match source {
        ModelSource::UrlPath => {
            let model = url_model
                .map(clean_model)
                .filter(|m| !m.is_empty())
                .ok_or_else(|| {
                    GatewayError::new(ErrorCode::UnsupportedParameter, "请求路径缺少模型名")
                        .with_protocol(protocol)
                })?;
            Ok((model, false))
        }
        ModelSource::None => Ok((String::new(), true)),
        ModelSource::Optional => {
            let found = raw
                .and_then(|r| r.summary.model.as_deref())
                .or_else(|| body.get("model").and_then(serde_json::Value::as_str))
                .map(clean_model)
                .filter(|m| !m.is_empty());
            match found {
                Some(model) => Ok((model, false)),
                None => Ok((String::new(), true)),
            }
        }
        ModelSource::BatchItems => {
            let found = body
                .get("requests")
                .and_then(serde_json::Value::as_array)
                .and_then(|items| {
                    items.iter().find_map(|item| {
                        item.pointer("/params/model")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .filter(|m| !m.is_empty())
                            .map(str::to_string)
                    })
                });
            match found {
                Some(model) => Ok((model, false)),
                None => Ok((String::new(), true)),
            }
        }
        ModelSource::MultipartOrJson => {
            let found = raw
                .and_then(|r| r.summary.model.as_deref())
                .or_else(|| body.get("model").and_then(serde_json::Value::as_str))
                .map(clean_model)
                .filter(|m| !m.is_empty());
            match found {
                Some(model) => Ok((model, false)),
                // OpenAI `/v1/images/variations` 允许省略 `model`（上游默认 `dall-e-2`）。
                None if endpoint == Endpoint::ImagesVariations => Ok((String::new(), true)),
                None => Err(GatewayError::new(
                    ErrorCode::UnsupportedParameter,
                    if raw.is_some() {
                        "multipart 请求体缺少 model 字段"
                    } else {
                        "请求体缺少 model 字段"
                    },
                )
                .with_protocol(protocol)),
            }
        }
        ModelSource::JsonField => {
            let model = passthrough::extract_model(body, protocol)?;
            Ok((clean_model(&model), false))
        }
    }
}

/// 从 `POST /v1/audio/tasks` 请求体中提取引用的非远程 URL 媒体素材 ID（按出现顺序去重）。
fn collect_audio_task_media_ids(body: &serde_json::Value) -> Vec<String> {
    let mut ids = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut push = |raw: &str| -> bool {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return false;
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("http://")
            || lower.starts_with("https://")
            || lower.starts_with("data:")
        {
            return false;
        }
        if seen.insert(trimmed.to_string()) {
            ids.push(trimmed.to_string());
        }
        true
    };
    let mut visit_item = |item: &serde_json::Value| {
        if let Some(s) = item.as_str() {
            push(s);
        } else if let Some(obj) = item.as_object() {
            for key in ["id", "mediaId", "media_id"] {
                if let Some(s) = obj.get(key).and_then(serde_json::Value::as_str)
                    && push(s)
                {
                    break;
                }
            }
        }
    };
    for pointer in ["/inputs/videos", "/inputs/audios", "/inputs/images"] {
        if let Some(arr) = body.pointer(pointer).and_then(serde_json::Value::as_array) {
            for item in arr {
                visit_item(item);
            }
        }
    }
    for key in ["mediaId", "media_id"] {
        if let Some(s) = body.get(key).and_then(serde_json::Value::as_str) {
            push(s);
        }
    }
    ids
}
