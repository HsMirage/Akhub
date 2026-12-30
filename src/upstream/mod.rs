//! 上游 HTTP 客户端、端点 URL 与请求头构造（§14.7、§19.4）。

pub mod endpoints;
pub mod evidence;

use std::time::Duration;

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Url;
use thiserror::Error;

use crate::domain::Protocol;

/// Anthropic 未显式指定版本时使用的默认值。
const DEFAULT_ANTHROPIC_VERSION: &str = "2023-06-01";

/// 允许按白名单转发给上游的供应商协议头（§14.7）。
const ANTHROPIC_PASSTHROUGH_HEADERS: &[&str] = &["anthropic-beta"];
const OPENAI_PASSTHROUGH_HEADERS: &[&str] = &[
    "openai-beta",
    "openai-organization",
    "openai-project",
    "idempotency-key",
];
/// 内容下载类端点允许转发的范围与条件请求头。
pub const RANGE_PASSTHROUGH_HEADERS: &[&str] = &["range", "if-range", "if-none-match"];

/// 允许转发到上游的查询参数白名单。`key` 永远被剥离，绝不透传给上游。
pub const ALLOWED_FORWARD_QUERY_PARAMS: &[&str] = &[
    "alt",
    "variant",
    "after",
    "before",
    "before_id",
    "after_id",
    "limit",
    "order",
    "purpose",
    "pageSize",
    "pageToken",
    "task_id",
    "file_id",
    "filter",
    "view",
];

#[derive(Debug, Error)]
pub enum UpstreamError {
    #[error("Base URL 非法：{0}")]
    InvalidBaseUrl(String),
    #[error("凭据中包含无法作为请求头发送的字符")]
    InvalidCredential,
    #[error("上游返回状态码 {0}")]
    BadStatus(u16),
    #[error("上游网络连接失败：{0}")]
    Transport(String),
    #[error("上游模型列表格式异常：{0}")]
    BadResponse(String),
    #[error("上游响应超过大小上限")]
    TooLarge,
    #[error("上游响应不是 JSON（Content-Type: {0}），请检查 Base URL 是否指向 API 而不是网页")]
    NotJson(String),
}

/// 共享的上游 HTTP 客户端。
///
/// `reqwest::Client` 内部按 Origin 维护连接池且克隆开销极低，所以整个进程
/// 只需要两个实例：默认拒绝环回/内网/云元数据网段，账号显式开启
/// `allow_private_network` 时使用另一个。
///
/// 关键在于 SSRF 校验发生在**解析器内部**：连接实际使用的地址与校验过的
/// 地址是同一批，中间没有第二次 DNS 解析，因此不存在 DNS Rebinding 的窗口
/// （§23.3、§26.8）。字面量 IP 不经过解析器，由连接层的 [`LiteralGuard`]
/// 在建连前拦下——两层都在客户端内部，任何调用路径都绕不过去。
#[derive(Clone)]
pub struct UpstreamClient {
    deny_private: reqwest::Client,
    allow_private: reqwest::Client,
}

impl UpstreamClient {
    /// 构造两个客户端。禁止重定向——带 Key 的请求跟随重定向会把凭据泄漏到
    /// 另一个 Origin（§23.3）。
    pub fn new() -> reqwest::Result<Self> {
        Ok(Self {
            deny_private: build_client(GuardedResolver {
                allow_private: false,
            })?,
            allow_private: build_client(GuardedResolver {
                allow_private: true,
            })?,
        })
    }

    /// 按账号配置选择客户端。
    pub fn http_for(&self, allow_private: bool) -> &reqwest::Client {
        if allow_private {
            &self.allow_private
        } else {
            &self.deny_private
        }
    }

    /// 默认客户端：用于探针等不带账号语义、必须禁内网的调用。
    pub fn http(&self) -> &reqwest::Client {
        &self.deny_private
    }
}

/// 带统一配置的客户端构造。
fn build_client(resolver: GuardedResolver) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(32)
        .tcp_keepalive(Duration::from_secs(30))
        .http2_keep_alive_interval(Duration::from_secs(30))
        .http2_keep_alive_timeout(Duration::from_secs(10))
        .http2_keep_alive_while_idle(true)
        .connect_timeout(Duration::from_secs(10))
        .user_agent(concat!("akhub/", env!("CARGO_PKG_VERSION")))
        .connector_layer(LiteralGuardLayer {
            allow_private: resolver.allow_private,
        })
        .dns_resolver(resolver)
        .build()
}

/// 连接层的字面量 IP 守卫（§23.3）。
#[derive(Clone)]
struct LiteralGuardLayer {
    allow_private: bool,
}

impl<S> tower::Layer<S> for LiteralGuardLayer {
    type Service = LiteralGuard<S>;

    fn layer(&self, inner: S) -> Self::Service {
        LiteralGuard {
            inner,
            allow_private: self.allow_private,
        }
    }
}

/// 建连前检查目标主机：字面量 IP 落在封禁网段就直接失败。
///
/// reqwest 交给连接层的目标类型不可命名，只暴露 `Debug`（形如
/// `Unnameable(https://1.2.3.4/)`），这里从中取出 URI。取不出来时**拒绝连接**：
/// 宁可所有请求失败被测试抓到，也不能悄悄放过 SSRF 检查。
#[derive(Clone)]
struct LiteralGuard<S> {
    inner: S,
    allow_private: bool,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl<S, R> tower::Service<R> for LiteralGuard<S>
where
    S: tower::Service<R, Error = BoxError>,
    S::Future: Send + 'static,
    S::Response: Send + 'static,
    R: std::fmt::Debug,
{
    type Response = S::Response;
    type Error = BoxError;
    type Future =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<S::Response, BoxError>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: R) -> Self::Future {
        if !self.allow_private
            && let Err(error) = check_connect_target(&format!("{request:?}"))
        {
            return Box::pin(std::future::ready(Err(error)));
        }
        Box::pin(self.inner.call(request))
    }
}

fn check_connect_target(debug: &str) -> Result<(), BoxError> {
    let uri = debug
        .split_once('(')
        .and_then(|(_, rest)| rest.strip_suffix(')'))
        .ok_or("无法确定连接目标，已拒绝")?;
    let url = Url::parse(uri).map_err(|_| "无法解析连接目标，已拒绝")?;
    crate::security::url_guard::guard_literal(&url).map_err(|error| error.to_string().into())
}

/// 解析阶段即完成地址校验的 DNS 解析器（§23.3）。
struct GuardedResolver {
    allow_private: bool,
}

impl reqwest::dns::Resolve for GuardedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        let allow_private = self.allow_private;
        Box::pin(async move {
            let resolved = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| -> Box<dyn std::error::Error + Send + Sync> { Box::new(error) })?;
            let mut addresses = Vec::new();
            for address in resolved {
                if !allow_private && crate::security::url_guard::is_blocked(address.ip()) {
                    return Err(
                        format!("目标地址 {} 属于环回、内网或云元数据网段", address.ip()).into(),
                    );
                }
                addresses.push(address);
            }
            if addresses.is_empty() {
                return Err("主机没有解析出任何地址".into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// 上游异步/有状态资源类别，用于 `upstream_resources` 统一亲和定位表。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    ImageTask,
    Video,
    ArkVideoTask,
    MinimaxVideoTask,
    MinimaxFile,
    File,
    Batch,
    AnthropicBatch,
    GeminiOperation,
    GeminiFile,
    GeminiCachedContent,
    GeminiInteraction,
    AudioTask,
    Task,
    MediaAsset,
}

impl ResourceKind {
    /// 稳定的数据库与日志标识。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ImageTask => "image_task",
            Self::Video => "video",
            Self::ArkVideoTask => "ark_video_task",
            Self::MinimaxVideoTask => "minimax_video_task",
            Self::MinimaxFile => "minimax_file",
            Self::File => "file",
            Self::Batch => "batch",
            Self::AnthropicBatch => "anthropic_batch",
            Self::GeminiOperation => "gemini_operation",
            Self::GeminiFile => "gemini_file",
            Self::GeminiCachedContent => "gemini_cached_content",
            Self::GeminiInteraction => "gemini_interaction",
            Self::AudioTask => "audio_task",
            Self::Task => "task",
            Self::MediaAsset => "media_asset",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "image_task" => Some(Self::ImageTask),
            "video" => Some(Self::Video),
            "ark_video_task" => Some(Self::ArkVideoTask),
            "minimax_video_task" => Some(Self::MinimaxVideoTask),
            "minimax_file" => Some(Self::MinimaxFile),
            "file" => Some(Self::File),
            "batch" => Some(Self::Batch),
            "anthropic_batch" => Some(Self::AnthropicBatch),
            "gemini_operation" => Some(Self::GeminiOperation),
            "gemini_file" => Some(Self::GeminiFile),
            "gemini_cached_content" => Some(Self::GeminiCachedContent),
            "gemini_interaction" => Some(Self::GeminiInteraction),
            "audio_task" => Some(Self::AudioTask),
            "task" => Some(Self::Task),
            "media_asset" => Some(Self::MediaAsset),
            _ => None,
        }
    }

    /// 默认定位记录有效期（秒）：异步生图任务 24 小时，视频/文件/批处理/操作/音频/媒体 7 天。
    pub fn default_ttl_secs(self) -> i64 {
        match self {
            Self::ImageTask => 24 * 60 * 60,
            Self::Video
            | Self::ArkVideoTask
            | Self::MinimaxVideoTask
            | Self::MinimaxFile
            | Self::File
            | Self::Batch
            | Self::AnthropicBatch
            | Self::GeminiOperation
            | Self::GeminiFile
            | Self::GeminiCachedContent
            | Self::GeminiInteraction
            | Self::AudioTask
            | Self::Task
            | Self::MediaAsset => 7 * 24 * 60 * 60,
        }
    }
}

/// 端点提取逻辑模型名的方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelSource {
    JsonField,
    MultipartOrJson,
    UrlPath,
    BatchItems,
    Optional,
    None,
}

/// 端点的上游响应处理模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseMode {
    Json,
    SseOrJson,
    BinaryStream,
    RawPassthrough,
}

/// 端点的声明式行为规格：取代散落各处的特判分支。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndpointSpec {
    pub protocol: Protocol,
    pub native_only: bool,
    pub accepts_multipart: bool,
    pub allows_stream_options_usage: bool,
    pub model_source: ModelSource,
    pub response_mode: ResponseMode,
    pub non_idempotent_paid_create: bool,
    pub non_text_token_estimation: bool,
    pub records_resource: Option<ResourceKind>,
    pub is_streaming_by_action: bool,
    pub is_image: bool,
    pub is_video: bool,
    pub is_gemini: bool,
}

/// 上游端点的标准路径。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Endpoint {
    ChatCompletions,
    Responses,
    Messages,
    CountTokens,
    /// `POST /v1/responses/compact`（§15.4）：只能原生转发，没有跨协议等价物。
    ResponsesCompact,
    /// `POST /v1/responses/input_tokens`（§15.4）：同上。
    ResponsesInputTokens,
    /// `POST /v1/images/generations`：只能原生转发，没有跨协议等价物。
    ImagesGenerations,
    /// `POST /v1/images/edits`：只能原生转发，没有跨协议等价物。
    ImagesEdits,
    /// `POST /v1/images/variations`：只能原生转发，没有跨协议等价物。
    ImagesVariations,
    /// `POST /v1/images/generations/async`：异步生图下单（§14.9）。
    ImagesGenerationsAsync,
    /// `POST /v1/images/edits/async`：异步改图下单（§14.9）。
    ImagesEditsAsync,
    /// `GET /v1/images/tasks/{task_id}`：异步任务轮询（§14.9）。
    ImagesTasks,
    // --------------------------------------------------------- Gemini 原生端点
    GeminiGenerateContent,
    GeminiStreamGenerateContent,
    GeminiCountTokens,
    GeminiEmbedContent,
    GeminiBatchEmbedContents,
    GeminiPredict,
    GeminiPredictLongRunning,
    GeminiOperations,
    GeminiModels,
    GeminiFiles,
    GeminiCachedContents,
    GeminiInteractions,
    // --------------------------------------------------------- 视频生成端点
    VideosCreate,
    VideosList,
    VideosRetrieve,
    VideosDelete,
    VideosCancel,
    VideosContent,
    VideosRemix,
    VideosGenerations,
    VideosEdits,
    VideosExtensions,
    ArkVideoTasksCreate,
    ArkVideoTasksGet,
    ArkVideoTasksDelete,
    MinimaxVideoCreate,
    MinimaxVideoQuery,
    MinimaxFileRetrieve,
    // --------------------------------------------------- 音频与标准 OpenAI 端点
    AudioSpeech,
    AudioTasksCreate,
    AudioTasksGet,
    AudioTasksCancel,
    TasksCreate,
    TasksGet,
    TasksCancel,
    AudioTranscriptions,
    AudioTranslations,
    MediaUpload,
    MediaImport,
    Embeddings,
    Rerank,
    Moderations,
    Completions,
    FilesCreate,
    FilesList,
    FilesRetrieve,
    FilesDelete,
    FilesContent,
    BatchesCreate,
    BatchesList,
    BatchesRetrieve,
    BatchesCancel,
    RealtimeSessions,
    RealtimeClientSecrets,
    // ----------------------------------------------------- Anthropic 批处理端点
    MessagesBatchesCreate,
    MessagesBatchesList,
    MessagesBatchesRetrieve,
    MessagesBatchesResults,
    MessagesBatchesCancel,
    MessagesBatchesDelete,
    // ----------------------------------------------------- 独立工具端点（DeepSeek /v1/tools/*）
    ToolsSearch,
    ToolsFetch,
    ToolsAsr,
    ToolsTts,
    ToolsOcr,
}

impl Endpoint {
    /// 图片端点：都是 multipart / JSON 原样透传的原生端点。
    ///
    /// 抽成一个常量，是为了让"图片入口共用同一套资格与 token 口径"这件事
    /// 只有一处定义：新增图片端点时不会漏掉其中一条分支。轮询端点不在其中：
    /// 它不接受生图请求，也不参与"按提示词估 Token"这套口径。
    pub const IMAGES: [Endpoint; 5] = [
        Self::ImagesGenerations,
        Self::ImagesEdits,
        Self::ImagesVariations,
        Self::ImagesGenerationsAsync,
        Self::ImagesEditsAsync,
    ];

    /// 端点的声明式行为规格。
    pub fn spec(self) -> EndpointSpec {
        let base = |protocol: Protocol| EndpointSpec {
            protocol,
            native_only: true,
            accepts_multipart: false,
            allows_stream_options_usage: false,
            model_source: ModelSource::JsonField,
            response_mode: ResponseMode::Json,
            non_idempotent_paid_create: false,
            non_text_token_estimation: false,
            records_resource: None,
            is_streaming_by_action: false,
            is_image: false,
            is_video: false,
            is_gemini: protocol == Protocol::Gemini,
        };
        match self {
            Self::ChatCompletions => EndpointSpec {
                native_only: false,
                allows_stream_options_usage: true,
                response_mode: ResponseMode::SseOrJson,
                ..base(Protocol::OpenAiChat)
            },
            Self::Responses => EndpointSpec {
                native_only: false,
                response_mode: ResponseMode::SseOrJson,
                ..base(Protocol::OpenAiResponses)
            },
            Self::Messages => EndpointSpec {
                native_only: false,
                response_mode: ResponseMode::SseOrJson,
                ..base(Protocol::AnthropicMessages)
            },
            Self::CountTokens => base(Protocol::AnthropicMessages),
            Self::ResponsesCompact | Self::ResponsesInputTokens => base(Protocol::OpenAiResponses),
            Self::ImagesGenerations => EndpointSpec {
                response_mode: ResponseMode::SseOrJson,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                is_image: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ImagesEdits | Self::ImagesVariations => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::MultipartOrJson,
                response_mode: ResponseMode::SseOrJson,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                is_image: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ImagesGenerationsAsync => EndpointSpec {
                response_mode: ResponseMode::SseOrJson,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::ImageTask),
                is_image: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ImagesEditsAsync => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::MultipartOrJson,
                response_mode: ResponseMode::SseOrJson,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::ImageTask),
                is_image: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ImagesTasks => EndpointSpec {
                model_source: ModelSource::None,
                ..base(Protocol::OpenAiChat)
            },
            // Gemini
            Self::GeminiGenerateContent => EndpointSpec {
                model_source: ModelSource::UrlPath,
                ..base(Protocol::Gemini)
            },
            Self::GeminiStreamGenerateContent => EndpointSpec {
                model_source: ModelSource::UrlPath,
                response_mode: ResponseMode::SseOrJson,
                is_streaming_by_action: true,
                ..base(Protocol::Gemini)
            },
            Self::GeminiCountTokens | Self::GeminiEmbedContent | Self::GeminiBatchEmbedContents => {
                EndpointSpec {
                    model_source: ModelSource::UrlPath,
                    ..base(Protocol::Gemini)
                }
            }
            Self::GeminiPredict => EndpointSpec {
                model_source: ModelSource::UrlPath,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                ..base(Protocol::Gemini)
            },
            Self::GeminiPredictLongRunning => EndpointSpec {
                model_source: ModelSource::UrlPath,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::GeminiOperation),
                ..base(Protocol::Gemini)
            },
            Self::GeminiOperations | Self::GeminiModels => EndpointSpec {
                model_source: ModelSource::None,
                ..base(Protocol::Gemini)
            },
            Self::GeminiFiles => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::None,
                response_mode: ResponseMode::RawPassthrough,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::GeminiFile),
                ..base(Protocol::Gemini)
            },
            Self::GeminiCachedContents => EndpointSpec {
                model_source: ModelSource::Optional,
                records_resource: Some(ResourceKind::GeminiCachedContent),
                ..base(Protocol::Gemini)
            },
            Self::GeminiInteractions => EndpointSpec {
                model_source: ModelSource::Optional,
                response_mode: ResponseMode::SseOrJson,
                records_resource: Some(ResourceKind::GeminiInteraction),
                ..base(Protocol::Gemini)
            },
            // Video
            Self::VideosCreate
            | Self::VideosGenerations
            | Self::VideosEdits
            | Self::VideosExtensions => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::MultipartOrJson,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::Video),
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::VideosRemix => EndpointSpec {
                model_source: ModelSource::Optional,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::Video),
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::VideosList | Self::VideosRetrieve | Self::VideosDelete | Self::VideosCancel => {
                EndpointSpec {
                    model_source: ModelSource::None,
                    is_video: true,
                    ..base(Protocol::OpenAiChat)
                }
            }
            Self::VideosContent => EndpointSpec {
                model_source: ModelSource::None,
                response_mode: ResponseMode::BinaryStream,
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ArkVideoTasksCreate => EndpointSpec {
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::ArkVideoTask),
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ArkVideoTasksGet | Self::ArkVideoTasksDelete => EndpointSpec {
                model_source: ModelSource::None,
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::MinimaxVideoCreate => EndpointSpec {
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::MinimaxVideoTask),
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::MinimaxVideoQuery | Self::MinimaxFileRetrieve => EndpointSpec {
                model_source: ModelSource::None,
                is_video: true,
                ..base(Protocol::OpenAiChat)
            },
            // Audio & Standard OpenAI
            Self::AudioSpeech => EndpointSpec {
                response_mode: ResponseMode::BinaryStream,
                non_text_token_estimation: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::AudioTasksCreate => EndpointSpec {
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::AudioTask),
                ..base(Protocol::OpenAiChat)
            },
            Self::TasksCreate => EndpointSpec {
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::Task),
                ..base(Protocol::OpenAiChat)
            },
            Self::AudioTasksGet | Self::AudioTasksCancel | Self::TasksGet | Self::TasksCancel => {
                EndpointSpec {
                    model_source: ModelSource::None,
                    ..base(Protocol::OpenAiChat)
                }
            }
            Self::MediaUpload => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::None,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::MediaAsset),
                ..base(Protocol::OpenAiChat)
            },
            Self::MediaImport => EndpointSpec {
                model_source: ModelSource::None,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::MediaAsset),
                ..base(Protocol::OpenAiChat)
            },
            Self::AudioTranscriptions | Self::AudioTranslations => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::MultipartOrJson,
                response_mode: ResponseMode::RawPassthrough,
                non_text_token_estimation: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::Embeddings | Self::Rerank => base(Protocol::OpenAiChat),
            Self::Moderations => EndpointSpec {
                model_source: ModelSource::Optional,
                ..base(Protocol::OpenAiChat)
            },
            Self::Completions => EndpointSpec {
                response_mode: ResponseMode::SseOrJson,
                ..base(Protocol::OpenAiChat)
            },
            Self::FilesCreate => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::None,
                non_text_token_estimation: true,
                records_resource: Some(ResourceKind::File),
                ..base(Protocol::OpenAiChat)
            },
            Self::FilesList | Self::FilesRetrieve | Self::FilesDelete => EndpointSpec {
                model_source: ModelSource::None,
                ..base(Protocol::OpenAiChat)
            },
            Self::FilesContent => EndpointSpec {
                model_source: ModelSource::None,
                response_mode: ResponseMode::BinaryStream,
                ..base(Protocol::OpenAiChat)
            },
            Self::BatchesCreate => EndpointSpec {
                model_source: ModelSource::Optional,
                records_resource: Some(ResourceKind::Batch),
                ..base(Protocol::OpenAiChat)
            },
            Self::BatchesList | Self::BatchesRetrieve | Self::BatchesCancel => EndpointSpec {
                model_source: ModelSource::None,
                ..base(Protocol::OpenAiChat)
            },
            Self::RealtimeSessions | Self::RealtimeClientSecrets => EndpointSpec {
                model_source: ModelSource::Optional,
                ..base(Protocol::OpenAiChat)
            },
            // Anthropic Batches
            Self::MessagesBatchesCreate => EndpointSpec {
                model_source: ModelSource::BatchItems,
                records_resource: Some(ResourceKind::AnthropicBatch),
                ..base(Protocol::AnthropicMessages)
            },
            Self::MessagesBatchesList
            | Self::MessagesBatchesRetrieve
            | Self::MessagesBatchesCancel
            | Self::MessagesBatchesDelete => EndpointSpec {
                model_source: ModelSource::None,
                ..base(Protocol::AnthropicMessages)
            },
            Self::MessagesBatchesResults => EndpointSpec {
                model_source: ModelSource::None,
                response_mode: ResponseMode::BinaryStream,
                ..base(Protocol::AnthropicMessages)
            },
            // DeepSeek 独立工具端点（/v1/tools/*）：OpenAI 兼容 Bearer 鉴权，无跨协议等价物。
            // Search / Fetch 为幂等 JSON 查询，允许可选 model 指定路由；
            // ASR / OCR 为 multipart 上传且可能返回 HTTP 200 内嵌 error 或前导 \n 保活，
            // TTS 为流式音频输出，三者均走零缓冲原始流直通并禁止未知状态下的盲目重放。
            Self::ToolsSearch | Self::ToolsFetch => EndpointSpec {
                model_source: ModelSource::Optional,
                non_text_token_estimation: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ToolsAsr | Self::ToolsOcr => EndpointSpec {
                accepts_multipart: true,
                model_source: ModelSource::None,
                response_mode: ResponseMode::BinaryStream,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                ..base(Protocol::OpenAiChat)
            },
            Self::ToolsTts => EndpointSpec {
                model_source: ModelSource::Optional,
                response_mode: ResponseMode::BinaryStream,
                non_idempotent_paid_create: true,
                non_text_token_estimation: true,
                ..base(Protocol::OpenAiChat)
            },
        }
    }

    /// 这个端点是不是图片入口。
    pub fn is_image(self) -> bool {
        self.spec().is_image
    }

    /// 这个端点是不是视频入口。
    pub fn is_video(self) -> bool {
        self.spec().is_video
    }

    /// 这个端点是不是 Gemini 原生入口。
    pub fn is_gemini(self) -> bool {
        self.spec().is_gemini
    }

    /// 这个端点是不是"异步生图下单"。
    ///
    /// 下单成功后要把上游任务 ID 记到接单账号上，轮询才知道该问谁（§14.9）。
    pub fn submits_image_task(self) -> bool {
        matches!(self, Self::ImagesGenerationsAsync | Self::ImagesEditsAsync)
    }
}

impl Endpoint {
    /// 三个跨协议互转推理端点。辅助端点与仅原生端点不在其中（§15.4、§15.5）。
    pub const INFERENCE: [Endpoint; 3] = [Self::ChatCompletions, Self::Responses, Self::Messages];

    /// 某个协议的原生推理端点。
    pub fn native(protocol: Protocol) -> Self {
        match protocol {
            Protocol::OpenAiChat => Self::ChatCompletions,
            Protocol::OpenAiResponses => Self::Responses,
            Protocol::AnthropicMessages => Self::Messages,
            Protocol::Gemini => Self::GeminiGenerateContent,
        }
    }

    /// 只能原生转发、没有跨协议等价物的端点。
    pub fn is_native_only(self) -> bool {
        self.spec().native_only
    }

    /// 该端点所属的协议。
    pub fn protocol(self) -> Protocol {
        self.spec().protocol
    }

    /// 相对于 API 根的标准路径。
    pub fn path(self) -> &'static str {
        match self {
            Self::ChatCompletions => "v1/chat/completions",
            Self::Responses => "v1/responses",
            Self::Messages => "v1/messages",
            Self::CountTokens => "v1/messages/count_tokens",
            Self::ResponsesCompact => "v1/responses/compact",
            Self::ResponsesInputTokens => "v1/responses/input_tokens",
            Self::ImagesGenerations => "v1/images/generations",
            Self::ImagesEdits => "v1/images/edits",
            Self::ImagesVariations => "v1/images/variations",
            Self::ImagesGenerationsAsync => "v1/images/generations/async",
            Self::ImagesEditsAsync => "v1/images/edits/async",
            Self::ImagesTasks => "v1/images/tasks",
            // Gemini
            Self::GeminiGenerateContent
            | Self::GeminiStreamGenerateContent
            | Self::GeminiCountTokens
            | Self::GeminiEmbedContent
            | Self::GeminiBatchEmbedContents
            | Self::GeminiPredict
            | Self::GeminiPredictLongRunning
            | Self::GeminiModels => "v1beta/models",
            Self::GeminiOperations => "v1beta/operations",
            Self::GeminiFiles => "v1beta/files",
            Self::GeminiCachedContents => "v1beta/cachedContents",
            Self::GeminiInteractions => "v1beta/interactions",
            // Video
            Self::VideosCreate
            | Self::VideosList
            | Self::VideosRetrieve
            | Self::VideosDelete
            | Self::VideosCancel
            | Self::VideosContent
            | Self::VideosRemix => "v1/videos",
            Self::VideosGenerations => "v1/videos/generations",
            Self::VideosEdits => "v1/videos/edits",
            Self::VideosExtensions => "v1/videos/extensions",
            Self::ArkVideoTasksCreate | Self::ArkVideoTasksGet | Self::ArkVideoTasksDelete => {
                "api/v3/contents/generations/tasks"
            }
            Self::MinimaxVideoCreate => "v1/video_generation",
            Self::MinimaxVideoQuery => "v1/query/video_generation",
            Self::MinimaxFileRetrieve => "v1/files/retrieve",
            // Audio & Standard OpenAI
            Self::AudioSpeech => "v1/audio/speech",
            Self::AudioTasksCreate | Self::AudioTasksGet | Self::AudioTasksCancel => {
                "v1/audio/tasks"
            }
            Self::TasksCreate | Self::TasksGet | Self::TasksCancel => "v1/tasks",
            Self::AudioTranscriptions => "v1/audio/transcriptions",
            Self::AudioTranslations => "v1/audio/translations",
            Self::MediaUpload => "v1/media",
            Self::MediaImport => "v1/media/import",
            Self::Embeddings => "v1/embeddings",
            Self::Rerank => "v1/rerank",
            Self::Moderations => "v1/moderations",
            Self::Completions => "v1/completions",
            Self::FilesCreate
            | Self::FilesList
            | Self::FilesRetrieve
            | Self::FilesDelete
            | Self::FilesContent => "v1/files",
            Self::BatchesCreate
            | Self::BatchesList
            | Self::BatchesRetrieve
            | Self::BatchesCancel => "v1/batches",
            Self::RealtimeSessions => "v1/realtime/sessions",
            Self::RealtimeClientSecrets => "v1/realtime/client_secrets",
            // Anthropic Batches
            Self::MessagesBatchesCreate
            | Self::MessagesBatchesList
            | Self::MessagesBatchesRetrieve
            | Self::MessagesBatchesResults
            | Self::MessagesBatchesCancel
            | Self::MessagesBatchesDelete => "v1/messages/batches",
            // DeepSeek 独立工具端点
            Self::ToolsSearch => "v1/tools/search",
            Self::ToolsFetch => "v1/tools/fetch",
            Self::ToolsAsr => "v1/tools/asr",
            Self::ToolsTts => "v1/tools/tts",
            Self::ToolsOcr => "v1/tools/ocr",
        }
    }

    /// 后台展示与请求记录里用的稳定标识。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat_completions",
            Self::Responses => "responses",
            Self::Messages => "messages",
            Self::CountTokens => "count_tokens",
            Self::ResponsesCompact => "responses_compact",
            Self::ResponsesInputTokens => "responses_input_tokens",
            Self::ImagesGenerations => "images_generations",
            Self::ImagesEdits => "images_edits",
            Self::ImagesVariations => "images_variations",
            Self::ImagesGenerationsAsync => "images_generations_async",
            Self::ImagesEditsAsync => "images_edits_async",
            Self::ImagesTasks => "images_tasks",
            // Gemini
            Self::GeminiGenerateContent => "gemini_generate_content",
            Self::GeminiStreamGenerateContent => "gemini_stream_generate_content",
            Self::GeminiCountTokens => "gemini_count_tokens",
            Self::GeminiEmbedContent => "gemini_embed_content",
            Self::GeminiBatchEmbedContents => "gemini_batch_embed_contents",
            Self::GeminiPredict => "gemini_predict",
            Self::GeminiPredictLongRunning => "gemini_predict_long_running",
            Self::GeminiOperations => "gemini_operations",
            Self::GeminiModels => "gemini_models",
            Self::GeminiFiles => "gemini_files",
            Self::GeminiCachedContents => "gemini_cached_contents",
            Self::GeminiInteractions => "gemini_interactions",
            // Video
            Self::VideosCreate => "videos_create",
            Self::VideosList => "videos_list",
            Self::VideosRetrieve => "videos_retrieve",
            Self::VideosDelete => "videos_delete",
            Self::VideosCancel => "videos_cancel",
            Self::VideosContent => "videos_content",
            Self::VideosRemix => "videos_remix",
            Self::VideosGenerations => "videos_generations",
            Self::VideosEdits => "videos_edits",
            Self::VideosExtensions => "videos_extensions",
            Self::ArkVideoTasksCreate => "ark_video_tasks_create",
            Self::ArkVideoTasksGet => "ark_video_tasks_get",
            Self::ArkVideoTasksDelete => "ark_video_tasks_delete",
            Self::MinimaxVideoCreate => "minimax_video_create",
            Self::MinimaxVideoQuery => "minimax_video_query",
            Self::MinimaxFileRetrieve => "minimax_file_retrieve",
            // Audio & Standard OpenAI
            Self::AudioSpeech => "audio_speech",
            Self::AudioTasksCreate => "audio_tasks_create",
            Self::AudioTasksGet => "audio_tasks_get",
            Self::AudioTasksCancel => "audio_tasks_cancel",
            Self::TasksCreate => "tasks_create",
            Self::TasksGet => "tasks_get",
            Self::TasksCancel => "tasks_cancel",
            Self::AudioTranscriptions => "audio_transcriptions",
            Self::AudioTranslations => "audio_translations",
            Self::MediaUpload => "media_upload",
            Self::MediaImport => "media_import",
            Self::Embeddings => "embeddings",
            Self::Rerank => "rerank",
            Self::Moderations => "moderations",
            Self::Completions => "completions",
            Self::FilesCreate => "files_create",
            Self::FilesList => "files_list",
            Self::FilesRetrieve => "files_retrieve",
            Self::FilesDelete => "files_delete",
            Self::FilesContent => "files_content",
            Self::BatchesCreate => "batches_create",
            Self::BatchesList => "batches_list",
            Self::BatchesRetrieve => "batches_retrieve",
            Self::BatchesCancel => "batches_cancel",
            Self::RealtimeSessions => "realtime_sessions",
            Self::RealtimeClientSecrets => "realtime_client_secrets",
            // Anthropic Batches
            Self::MessagesBatchesCreate => "messages_batches_create",
            Self::MessagesBatchesList => "messages_batches_list",
            Self::MessagesBatchesRetrieve => "messages_batches_retrieve",
            Self::MessagesBatchesResults => "messages_batches_results",
            Self::MessagesBatchesCancel => "messages_batches_cancel",
            Self::MessagesBatchesDelete => "messages_batches_delete",
            // DeepSeek 独立工具端点
            Self::ToolsSearch => "tools_search",
            Self::ToolsFetch => "tools_fetch",
            Self::ToolsAsr => "tools_asr",
            Self::ToolsTts => "tools_tts",
            Self::ToolsOcr => "tools_ocr",
        }
    }
}

/// 按账号协议构造请求头（见 [`build_headers`]），供不带端点语义的调用
/// （模型列表拉取等）使用。
pub fn headers_for_protocol(protocol: Protocol, api_key: &str) -> Result<HeaderMap, UpstreamError> {
    let endpoint = match protocol {
        Protocol::OpenAiChat | Protocol::OpenAiResponses => Endpoint::ChatCompletions,
        Protocol::AnthropicMessages => Endpoint::Messages,
        Protocol::Gemini => Endpoint::GeminiGenerateContent,
    };
    build_headers(endpoint, api_key, &HeaderMap::new())
}

/// 模型列表接口的 URL（§16.1）。OpenAI / Anthropic 走 `GET /v1/models`。
pub fn models_url(base_url: &str) -> Result<Url, UpstreamError> {
    build_url_with_suffix(base_url, "v1/models")
}

/// 按账号首选协议构造模型列表 URL：Gemini 走 `GET /v1beta/models`，其余走 `GET /v1/models`。
pub fn models_url_for_protocol(base_url: &str, protocol: Protocol) -> Result<Url, UpstreamError> {
    match protocol {
        Protocol::Gemini => build_url_with_suffix(base_url, "v1beta/models"),
        Protocol::OpenAiChat | Protocol::OpenAiResponses | Protocol::AnthropicMessages => {
            models_url(base_url)
        }
    }
}

/// 模型列表响应体大小上限（§16.1 第 2 步：限制响应体大小）。
const MODELS_MAX_BYTES: usize = 8 * 1024 * 1024;

/// 上游模型列表中的单条记录：模型 ID 与可选的按次/Token 基准定价快照。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamModelEntry {
    pub id: String,
    /// 上游在模型目录中直接声明的按次基准单价（如 Sub2API `/v1/models` 的 `per_request_pricing`）。
    pub call_price: Option<crate::domain::Multiplier>,
    /// 上游在模型目录中直接声明的基准定价快照（Token 输入/输出/缓存单价或按次单价）。
    pub price_quote: Option<crate::multiplier::probe::ModelPriceQuote>,
}

/// 一次上游模型目录拉取结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpstreamModelCatalog {
    pub entries: Vec<UpstreamModelEntry>,
    /// 响应中是否携带任何定价元数据字段。
    ///
    /// 为 `true` 时，未带 `call_price` 的条目可视作明确非按次计费；
    /// 为 `false` 时（如纯 `{id}` 列表），说明该端点不返回价格信息。
    pub has_pricing_metadata: bool,
    /// 条目是否具有极序工作台特征签名（用于按需补查 `/api/v1/ai/model/listOpenApiModels`）。
    pub is_jixu_like: bool,
}

/// 拉取并解析上游模型目录（含 Sub2API `per_request_pricing` 等按次单价元数据）。
pub async fn fetch_model_catalog(
    http: &reqwest::Client,
    base_url: &str,
    protocol: Protocol,
    api_key: &str,
) -> std::result::Result<UpstreamModelCatalog, UpstreamError> {
    let url = models_url_for_protocol(base_url, protocol)?;
    let response = http
        .get(url)
        .headers(headers_for_protocol(protocol, api_key)?)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|error| {
            let reason = if error.is_timeout() {
                "请求超时".to_string()
            } else if error.is_connect() {
                "连接上游失败".to_string()
            } else {
                crate::security::redact::text(&error.to_string())
            };
            UpstreamError::Transport(reason)
        })?;
    let bytes = read_json_response(response, MODELS_MAX_BYTES).await?;
    parse_model_catalog(&bytes)
}

/// 拉取并解析上游模型列表（§16.1 第 1–3 步）。
///
/// 校验 HTTP 状态与 JSON 结构，去空、去重后保留真实名称的大小写。顺序保持
/// 上游返回次序去重前的相对位置，供前端稳定展示。
pub async fn fetch_model_list(
    http: &reqwest::Client,
    base_url: &str,
    protocol: Protocol,
    api_key: &str,
) -> std::result::Result<Vec<String>, UpstreamError> {
    let catalog = fetch_model_catalog(http, base_url, protocol, api_key).await?;
    Ok(catalog.entries.into_iter().map(|entry| entry.id).collect())
}

/// 读取一个应当是 JSON 的上游响应：校验状态码与 Content-Type，按上限流式读取。
///
/// Base URL 填成网站首页时，上游常回 200 + HTML；不看 Content-Type 就会把一页
/// HTML 当 JSON 解析，报出一句看不懂的语法错误。所有"读上游 JSON"的旁路调用
/// （模型列表、倍率探针等）都应走这里，口径才一致。
pub async fn read_json_response(
    response: reqwest::Response,
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, UpstreamError> {
    let status = response.status();
    if !status.is_success() {
        return Err(UpstreamError::BadStatus(status.as_u16()));
    }
    read_json_payload(response, max_bytes).await
}

/// 调用方已校验 HTTP 状态。错误对象与成功对象共用类型和大小限制。
pub(crate) async fn read_json_payload(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, UpstreamError> {
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !content_type.contains("json") {
        return Err(UpstreamError::NotJson(content_type));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| UpstreamError::BadResponse(format!("读取响应失败：{error}")))?
    {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(UpstreamError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// 从响应体提取模型目录（ID + 按次基准单价）：同时兼容 OpenAI/Anthropic 的
/// `{data:[{id, per_request_pricing, ...}]}` 与 Gemini 原生的 `{models:[{name:"models/..."}]}`。
pub fn parse_model_catalog(
    bytes: &[u8],
) -> std::result::Result<UpstreamModelCatalog, UpstreamError> {
    let body: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| UpstreamError::BadResponse(e.to_string()))?;
    let mut index_by_id: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    let mut entries: Vec<UpstreamModelEntry> = Vec::new();
    let mut has_pricing_metadata = false;
    let mut is_jixu_like = false;

    let mut push_entry = |trimmed: &str, raw_entry: &serde_json::Value| {
        if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) || trimmed.len() > 256 {
            return;
        }
        let (call_price, has_meta) = extract_entry_call_price(raw_entry);
        let price_quote = extract_entry_price_quote(raw_entry, call_price);
        has_pricing_metadata |= has_meta || price_quote.is_some();
        is_jixu_like |= crate::multiplier::probe::looks_like_jixu_model_entry(raw_entry);
        if let Some(&idx) = index_by_id.get(trimmed) {
            if entries[idx].call_price.is_none() && call_price.is_some() {
                entries[idx].call_price = call_price;
            }
            if entries[idx].price_quote.is_none() && price_quote.is_some() {
                entries[idx].price_quote = price_quote;
            }
        } else {
            index_by_id.insert(trimmed.to_string(), entries.len());
            entries.push(UpstreamModelEntry {
                id: trimmed.to_string(),
                call_price,
                price_quote,
            });
        }
    };

    let data_array = body
        .get("data")
        .and_then(serde_json::Value::as_array)
        .or_else(|| {
            (body.get("code").and_then(serde_json::Value::as_i64) == Some(0))
                .then(|| {
                    body.pointer("/data/data")
                        .and_then(serde_json::Value::as_array)
                })
                .flatten()
        });
    if let Some(data) = data_array {
        let from_jixu_envelope = body.get("code").and_then(serde_json::Value::as_i64) == Some(0)
            && body
                .pointer("/data/data")
                .is_some_and(serde_json::Value::is_array);
        for entry in data {
            if let Some(id) = entry.get("id").and_then(serde_json::Value::as_str) {
                push_entry(id.trim(), entry);
            }
        }
        return Ok(UpstreamModelCatalog {
            entries,
            has_pricing_metadata,
            is_jixu_like: is_jixu_like || from_jixu_envelope,
        });
    }
    if let Some(models) = body.get("models").and_then(serde_json::Value::as_array) {
        for entry in models {
            let raw = entry
                .get("name")
                .and_then(serde_json::Value::as_str)
                .map(|s| s.trim().strip_prefix("models/").unwrap_or(s.trim()))
                .or_else(|| {
                    entry
                        .get("id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::trim)
                });
            if let Some(trimmed) = raw {
                push_entry(trimmed, entry);
            }
        }
        return Ok(UpstreamModelCatalog {
            entries,
            has_pricing_metadata,
            is_jixu_like,
        });
    }
    Err(UpstreamError::BadResponse(
        "缺少 data 或 models 数组".into(),
    ))
}

fn extract_entry_call_price(
    entry: &serde_json::Value,
) -> (Option<crate::domain::Multiplier>, bool) {
    let Some(obj) = entry.as_object() else {
        return (None, false);
    };
    const PRICING_KEYS: &[&str] = &[
        "per_request_pricing",
        "per_request",
        "per_request_price",
        "pricing",
        "reference_pricing",
        "input_price",
        "output_price",
        "image_pricing",
        "quota_type",
        "model_price",
        "billing_mode",
        "billing_expr",
        "estimated_billing_unit",
    ];
    let has_meta = PRICING_KEYS
        .iter()
        .any(|k| obj.get(*k).is_some_and(|v| !v.is_null()));

    if let Some((call_price, _)) = crate::multiplier::probe::extract_jixu_model_pricing(entry) {
        return (call_price, true);
    }

    if let Some(prp) = obj
        .get("per_request_pricing")
        .or_else(|| obj.get("image_pricing"))
        && !prp.is_null()
        && let Some(price) = crate::multiplier::probe::extract_per_request_pricing_value(prp)
    {
        return (Some(price), true);
    }

    let explicit_non_call = obj
        .get("billing_mode")
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            obj.get("pricing")
                .and_then(|p| p.get("billing_mode"))
                .and_then(serde_json::Value::as_str)
        })
        .is_some_and(|m| {
            matches!(
                m.trim().to_ascii_lowercase().as_str(),
                "token" | "tokens" | "per_token" | "video" | "per_second" | "second" | "seconds"
            )
        });
    if explicit_non_call {
        return (None, has_meta);
    }

    if let Some(pricing) = obj.get("pricing")
        && pricing.is_object()
        && let Some(price) = crate::multiplier::probe::extract_sub2api_pricing_object(pricing)
    {
        return (Some(price), true);
    }

    if let Some(price) = crate::multiplier::probe::extract_sub2api_pricing_object(entry) {
        return (Some(price), true);
    }

    if let Some(price) = crate::multiplier::probe::extract_new_api_item_call_price(entry) {
        return (Some(price), true);
    }

    (None, has_meta)
}

fn extract_entry_price_quote(
    entry: &serde_json::Value,
    call_price: Option<crate::domain::Multiplier>,
) -> Option<crate::multiplier::probe::ModelPriceQuote> {
    if let Some((_, quote)) = crate::multiplier::probe::extract_jixu_model_pricing(entry) {
        return Some(quote);
    }
    let obj = entry.as_object()?;
    if let Some(pricing) = obj.get("pricing").filter(|v| v.is_object())
        && let Some(quote) =
            crate::multiplier::probe::extract_sub2api_model_quote(pricing, call_price)
    {
        return Some(quote);
    }
    if let Some(quote) = crate::multiplier::probe::extract_sub2api_model_quote(entry, call_price) {
        return Some(quote);
    }
    crate::multiplier::probe::extract_new_api_item_quote(entry, call_price)
}

#[cfg(test)]
fn parse_model_list(bytes: &[u8]) -> std::result::Result<Vec<String>, UpstreamError> {
    let catalog = parse_model_catalog(bytes)?;
    Ok(catalog.entries.into_iter().map(|entry| entry.id).collect())
}

/// 把账号 Base URL 与端点路径拼成最终 URL。
///
/// 管理员填写的 Base URL 既可能是 `https://host`，也可能是 `https://host/v1`
/// 或 `https://host/api/v1`。以 `/v1` 结尾时视为已经包含版本段，避免拼出
/// `https://host/v1/v1/messages` 这种必然 404 的地址。
///
/// Base URL 自带的查询串与 fragment 一律丢掉（§23.3）：它们是管理员配置里
/// 的残留，可能带着不该出现在每条上游请求里的凭据，端点路由只由路径决定。
pub fn build_url(base_url: &str, endpoint: Endpoint) -> Result<Url, UpstreamError> {
    build_url_with_suffix(base_url, endpoint.path())
}

/// 用任意路径后缀拼 URL。
///
/// 带 ID 的路径（异步生图任务的 v1/images/tasks/{id}）写不进 Endpoint::path，
/// 但版本段处理必须与 build_url 完全一致——两处规则漂移过一次就会拼出
/// /v1/v1/... 这种必然 404 的地址。
pub fn build_url_with_suffix(base_url: &str, suffix: &str) -> Result<Url, UpstreamError> {
    build_url_with_segments(base_url, suffix, std::iter::empty())
}

/// 用「固定路径后缀 + 若干不可信路径段」拼 URL（§14.9、§23.4）。
///
/// 路径段来自上游或被下游可控的数据（例如上游签发的任务 ID）时**必须**走这里，
/// 而不是把字符串插进 `build_url_with_suffix`：
///
/// - `Url::set_path` 会按 WHATWG 规则折叠 `..` 段。上游返回
///   `..%2F..%2Fchat%2Fcompletions` 时，axum 先 percent-decode，拼进去再
///   被折叠，网关就会带着该账号的 Bearer 凭据去请求**另一个上游路由**。
/// - 这里改用 `path_segments_mut().extend()`：`/`、`%`、`?`、`#` 都会被
///   编码成单个段的内容，且 `.` / `..` 段被拒绝，注入无从发生。
pub fn build_url_with_segments<'a>(
    base_url: &str,
    suffix: &str,
    segments: impl IntoIterator<Item = &'a str>,
) -> Result<Url, UpstreamError> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let mut url = Url::parse(trimmed).map_err(|e| UpstreamError::InvalidBaseUrl(e.to_string()))?;

    let mut base_path = url.path().trim_end_matches('/').to_string();
    let mut suffix = suffix.trim_matches('/');
    if suffix == "v1beta" || suffix.starts_with("v1beta/") {
        if base_path.ends_with("/v1beta") || base_path == "/v1beta" {
            suffix = suffix
                .strip_prefix("v1beta")
                .unwrap_or(suffix)
                .trim_start_matches('/');
        } else if base_path.ends_with("/v1") || base_path == "/v1" {
            // 双协议代理账号常把 Base URL 填成 `https://host/v1`；走 Gemini 原生
            // `/v1beta/...` 时剥掉尾部 `/v1`，避免拼出 `/v1/v1beta/...`。
            base_path = base_path
                .strip_suffix("/v1")
                .unwrap_or(&base_path)
                .to_string();
        }
    } else if suffix == "api/v3" || suffix.starts_with("api/v3/") {
        if base_path.ends_with("/api/v3") || base_path == "/api/v3" {
            suffix = suffix
                .strip_prefix("api/v3")
                .unwrap_or(suffix)
                .trim_start_matches('/');
        } else if base_path.ends_with("/v1") || base_path == "/v1" {
            base_path = base_path
                .strip_suffix("/v1")
                .unwrap_or(&base_path)
                .to_string();
        } else if base_path.ends_with("/v1beta") || base_path == "/v1beta" {
            base_path = base_path
                .strip_suffix("/v1beta")
                .unwrap_or(&base_path)
                .to_string();
        }
    } else if suffix == "v1" || suffix.starts_with("v1/") {
        if base_path.ends_with("/v1") || base_path == "/v1" {
            suffix = suffix
                .strip_prefix("v1")
                .unwrap_or(suffix)
                .trim_start_matches('/');
        } else if base_path.ends_with("/v1beta") || base_path == "/v1beta" {
            // Gemini/双协议账号若把 Base URL 填成 `https://host/v1beta`，走 `/v1/...` 时
            // 对称剥掉尾部 `/v1beta`，避免拼出 `/v1beta/v1/...`。
            base_path = base_path
                .strip_suffix("/v1beta")
                .unwrap_or(&base_path)
                .to_string();
        }
    }
    let path = match (base_path.is_empty(), suffix.is_empty()) {
        (true, true) => "/".to_string(),
        (true, false) => format!("/{suffix}"),
        (false, true) => base_path,
        (false, false) => format!("{base_path}/{suffix}"),
    };
    // 先 set_path 处理固定后缀里的版本段规则（后缀是我们自己写的常量），
    // 再把不可信段逐段 push 上去——两件事分开，注入面就只剩后者。
    url.set_path(&path);
    {
        let mut parts = url.path_segments_mut().map_err(|_| {
            UpstreamError::InvalidBaseUrl("Base URL 不能是 cannot-be-a-base".into())
        })?;
        parts.pop_if_empty();
        for segment in segments {
            // 三种必须显式挡住的形状：
            // - 空串：会拼出尾随斜杠，打到另一个路由；
            // - "." 与 ".."：url crate 的 push 会把它们当**点段**处理（实测 ".."
            //   会把上一个段弹掉，URL 悄悄变成另一个路径），编码也拦不住，
            //   只能在进来之前拒绝。
            // 其余字符（/ ? # %）由 push 负责百分号编码成单个段的内容。
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(UpstreamError::InvalidBaseUrl(format!(
                    "路径段不安全：{segment:?}"
                )));
            }
            parts.push(segment);
        }
    }
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

/// 将白名单内的查询参数追加到目标 URL，强制剥离 `key` 等敏感参数。
pub fn append_whitelisted_query(url: &mut Url, raw_query: Option<&str>) {
    let Some(raw) = raw_query.map(str::trim).filter(|q| !q.is_empty()) else {
        return;
    };
    let raw = raw.strip_prefix('?').unwrap_or(raw);
    let Ok(parsed) = Url::parse(&format!("http://akhub.invalid/?{raw}")) else {
        return;
    };
    let pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("key") && ALLOWED_FORWARD_QUERY_PARAMS.contains(&k.as_ref())
        })
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    if pairs.is_empty() {
        return;
    }
    let mut serializer = url.query_pairs_mut();
    for (k, v) in pairs {
        serializer.append_pair(&k, &v);
    }
}

/// 用固定后缀 + 不可信路径段 + 白名单查询串构造动态上游 URL。
pub fn build_dynamic_url<'a>(
    base_url: &str,
    suffix: &str,
    segments: impl IntoIterator<Item = &'a str>,
    raw_query: Option<&str>,
) -> Result<Url, UpstreamError> {
    let mut url = build_url_with_segments(base_url, suffix, segments)?;
    append_whitelisted_query(&mut url, raw_query);
    Ok(url)
}

/// 构造 Gemini 原生模型操作 URL：`{base}/{v1beta|v1}/models/{upstream_model}:{action}`。
///
/// 对 `upstream_model` 和 `action` 严格校验与编码，防止路径穿越，同时按白名单转发
/// `alt=sse` 等查询参数并剥离 `key`。
pub fn build_gemini_url(
    base_url: &str,
    version_prefix: &str,
    upstream_model: &str,
    action: &str,
    raw_query: Option<&str>,
) -> Result<Url, UpstreamError> {
    let version = match version_prefix.trim().trim_matches('/') {
        "" | "v1beta" => "v1beta",
        "v1" => "v1",
        other => {
            return Err(UpstreamError::InvalidBaseUrl(format!(
                "不支持的 Gemini 版本前缀：{other:?}"
            )));
        }
    };
    let model = upstream_model
        .trim()
        .strip_prefix("models/")
        .unwrap_or(upstream_model.trim());
    if model.is_empty() || model == "." || model == ".." || model.contains('/') {
        return Err(UpstreamError::InvalidBaseUrl(format!(
            "非法的 Gemini 模型名：{upstream_model:?}"
        )));
    }
    let action = action.trim();
    if action.is_empty() || !action.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(UpstreamError::InvalidBaseUrl(format!(
            "非法的 Gemini 操作名：{action:?}"
        )));
    }
    let suffix = format!("{version}/models");
    let segment = format!("{model}:{action}");
    build_dynamic_url(base_url, &suffix, [segment.as_str()], raw_query)
}

/// 构造发往上游的请求头。
///
/// 下游的鉴权头绝不转发；上游鉴权完全由账号配置生成（§14.7）。
pub fn build_headers(
    endpoint: Endpoint,
    api_key: &str,
    downstream: &HeaderMap,
) -> Result<HeaderMap, UpstreamError> {
    build_headers_with_content_type(
        endpoint,
        api_key,
        downstream,
        HeaderValue::from_static("application/json"),
    )
}

/// 构造发往上游的协议鉴权头，并使用调用方指定的正文类型。
///
/// multipart 请求必须把客户端的 boundary 一并保留下来；因此原始正文路径
/// 使用这个变体，而普通 JSON 请求继续通过 [`build_headers`] 走固定类型。
pub fn build_headers_with_content_type(
    endpoint: Endpoint,
    api_key: &str,
    downstream: &HeaderMap,
    content_type: HeaderValue,
) -> Result<HeaderMap, UpstreamError> {
    let mut headers = HeaderMap::new();
    headers.insert(axum::http::header::CONTENT_TYPE, content_type);

    match endpoint.protocol() {
        Protocol::AnthropicMessages => {
            headers.insert(
                HeaderName::from_static("x-api-key"),
                HeaderValue::from_str(api_key).map_err(|_| UpstreamError::InvalidCredential)?,
            );
            let version = downstream
                .get("anthropic-version")
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static(DEFAULT_ANTHROPIC_VERSION));
            headers.insert(HeaderName::from_static("anthropic-version"), version);
            copy_allowed(downstream, &mut headers, ANTHROPIC_PASSTHROUGH_HEADERS);
        }
        Protocol::OpenAiChat | Protocol::OpenAiResponses => {
            let value = HeaderValue::from_str(&format!("Bearer {api_key}"))
                .map_err(|_| UpstreamError::InvalidCredential)?;
            headers.insert(axum::http::header::AUTHORIZATION, value);
            copy_allowed(downstream, &mut headers, OPENAI_PASSTHROUGH_HEADERS);
        }
        Protocol::Gemini => {
            headers.insert(
                HeaderName::from_static("x-goog-api-key"),
                HeaderValue::from_str(api_key).map_err(|_| UpstreamError::InvalidCredential)?,
            );
        }
    }

    Ok(headers)
}

/// 将范围与条件下载请求头复制到发往上游的请求头中（用于 `/content` 等二进制下载）。
pub fn copy_range_headers(from: &HeaderMap, to: &mut HeaderMap) {
    copy_allowed(from, to, RANGE_PASSTHROUGH_HEADERS);
}

/// 按白名单从下游请求头复制供应商协议头。
fn copy_allowed(from: &HeaderMap, to: &mut HeaderMap, allowed: &[&'static str]) {
    for name in allowed {
        if let Some(value) = from.get(*name)
            && let Ok(header) = HeaderName::try_from(*name)
        {
            to.insert(header, value.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 起一个本机 HTTP 服务，按给定 Content-Type 回一段正文。
    async fn local_server(content_type: &'static str, body: &'static str) -> String {
        let app = axum::Router::new().fallback(move || async move {
            ([(axum::http::header::CONTENT_TYPE, content_type)], body)
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    /// 字面量 IP 不经过解析器：默认客户端必须在连接层拦下它，任何调用路径
    /// 都不需要自己再查一次（§23.3）。
    #[tokio::test]
    async fn the_default_client_refuses_literal_private_addresses() {
        let base = local_server("application/json", "{}").await;
        let client = UpstreamClient::new().unwrap();
        let denied = client.http().get(&base).send().await;
        assert!(denied.is_err(), "默认客户端不能连到 127.0.0.1");
        let allowed = client.http_for(true).get(&base).send().await.unwrap();
        assert_eq!(allowed.status(), 200, "显式开启内网访问的客户端照常可用");
    }

    #[test]
    fn the_connect_target_is_read_from_reqwest_debug_output() {
        assert!(check_connect_target("Unnameable(http://127.0.0.1:8080/)").is_err());
        assert!(check_connect_target("Unnameable(https://[::1]/)").is_err());
        assert!(check_connect_target("Unnameable(https://api.example.com/)").is_ok());
        assert!(check_connect_target("Unnameable(https://1.1.1.1/)").is_ok());
        assert!(
            check_connect_target("看不懂的格式").is_err(),
            "取不到目标必须拒绝"
        );
    }

    /// 模型列表回了一页 HTML（Base URL 指向网站首页）：明确报"不是 JSON"。
    #[tokio::test]
    async fn a_model_list_that_is_not_json_is_reported_as_such() {
        let base = local_server("text/html; charset=utf-8", "<html></html>").await;
        let client = UpstreamClient::new().unwrap();
        let error = fetch_model_list(client.http_for(true), &base, Protocol::OpenAiChat, "sk-x")
            .await
            .unwrap_err();
        assert!(matches!(error, UpstreamError::NotJson(_)), "{error}");

        let base = local_server("application/json", r#"{"data":[{"id":"m1"}]}"#).await;
        let names = fetch_model_list(client.http_for(true), &base, Protocol::OpenAiChat, "sk-x")
            .await
            .unwrap();
        assert_eq!(names, ["m1"]);
    }

    #[test]
    fn builds_urls_from_a_bare_host() {
        let url = build_url("https://api.anthropic.com", Endpoint::Messages).unwrap();
        assert_eq!(url.as_str(), "https://api.anthropic.com/v1/messages");
    }

    #[test]
    fn does_not_duplicate_an_existing_version_segment() {
        for base in ["https://host/v1", "https://host/v1/", "https://host/api/v1"] {
            let url = build_url(base, Endpoint::ChatCompletions).unwrap();
            assert!(
                !url.path().contains("/v1/v1/"),
                "{base} 拼出了重复的版本段：{url}"
            );
            assert!(url.path().ends_with("/chat/completions"), "{url}");
        }
    }

    #[test]
    fn preserves_a_subpath_prefix() {
        let url = build_url("https://host/proxy", Endpoint::Messages).unwrap();
        assert_eq!(url.as_str(), "https://host/proxy/v1/messages");
    }

    /// 带 ID 的路径（异步生图任务轮询）与固定端点走同一套拼接规则。
    #[test]
    fn suffix_urls_follow_the_same_version_rules() {
        let url = build_url_with_suffix("https://host/v1", "v1/images/tasks/abc-123").unwrap();
        assert_eq!(url.as_str(), "https://host/v1/images/tasks/abc-123");

        let url = build_url_with_suffix("https://host/api", "v1/images/tasks/abc-123").unwrap();
        assert_eq!(url.as_str(), "https://host/api/v1/images/tasks/abc-123");

        // 任务 ID 里的特殊字符必须是**一个路径段**，不能变成查询串或 fragment，
        // 否则轮询会打到另一个路由上。
        let url = build_url_with_suffix("https://host/v1", "v1/images/tasks/a?b#c").unwrap();
        assert_eq!(url.path(), "/v1/images/tasks/a%3Fb%23c");
        assert!(url.query().is_none() && url.fragment().is_none());
    }

    /// 不可信路径段（上游签发的任务 ID）必须整段编码，且不能折叠成别的路由。
    ///
    /// 这条用例锁死的是一个真实的安全洞：axum 会先 percent-decode，再把任务 ID
    /// 拼进路径时，`Url::set_path` 会按 WHATWG 规则折叠 `..` 段——上游返回
    /// `..%2F..%2Fchat%2Fcompletions` 就能让网关带着该账号的 Bearer 凭据去请求
    /// 另一个上游路由。
    #[test]
    fn untrusted_path_segments_cannot_traverse_upstream_paths() {
        // 这些不是点段本身，但含 / % ? #：必须被编码进**一个**段里。
        for hostile in [
            "..%2F..%2Fchat%2Fcompletions",
            "%2E%2E%2F%2E%2E%2Fmodels",
            "../secrets",
            "a/b",
            "a?b#c",
        ] {
            let url = build_url_with_segments("https://host/v1", "v1/images/tasks", [hostile])
                .unwrap_or_else(|error| panic!("{hostile} 不该构造失败：{error}"));
            // 前缀是 /v1/images/tasks，不可信段必须跟在它后面、且只占一个段：
            // 段内的 / % ? # 全被编码（%2F 会变成 %252F，不会被上游再解一次），
            // ".." 也折叠不动它。
            let path = url.path();
            assert!(
                path.starts_with("/v1/images/tasks/"),
                "{hostile} 离开了 images/tasks 前缀：{url}"
            );
            assert_eq!(
                path.trim_start_matches("/v1/images/tasks/")
                    .split("/")
                    .count(),
                1,
                "{hostile} 必须仍然是 images/tasks 下的单个路径段：{url}"
            );
            // 关键不变量：整段被编码之后，路径里不再有**活的**分隔符，
            // 也不会被 WHATWG 折叠——".." 折叠需要有 "/" 分隔的段才成立。
            let tail = path.trim_start_matches("/v1/images/tasks/");
            assert!(
                !tail.contains("/") && !tail.contains("?") && !tail.contains("#"),
                "{hostile} 在路径里引入了活的分隔符：{url}"
            );
            assert!(url.query().is_none() && url.fragment().is_none());
        }

        // 空段会拼出尾随斜杠那种会打到另一个路由的形状，明确拒绝。
        assert!(build_url_with_segments("https://host/v1", "v1/images/tasks", [""]).is_err());
        // 点段必须直接拒绝：url crate 的 push 会把 ".." 当点段、把上一个段弹掉
        // （实测 URL 会变成 https://host/v1/images/tasks），编码拦不住它。
        assert!(build_url_with_segments("https://host/v1", "v1/images/tasks", [".."]).is_err());
        assert!(build_url_with_segments("https://host/v1", "v1/images/tasks", ["."]).is_err());

        // 正常 ID 不受影响。
        let url = build_url_with_segments("https://host/v1", "v1/images/tasks", ["task_abc-123"])
            .unwrap();
        assert_eq!(url.as_str(), "https://host/v1/images/tasks/task_abc-123");
    }

    #[test]
    fn drops_query_and_fragment_from_the_base_url() {
        let url = build_url("https://host/?token=leak#frag", Endpoint::Responses).unwrap();
        assert_eq!(url.as_str(), "https://host/v1/responses");
    }

    #[test]
    fn count_tokens_shares_the_messages_protocol() {
        assert_eq!(
            Endpoint::CountTokens.protocol(),
            Protocol::AnthropicMessages
        );
        let url = build_url("https://host", Endpoint::CountTokens).unwrap();
        assert_eq!(url.path(), "/v1/messages/count_tokens");
    }

    #[test]
    fn downstream_credentials_are_never_forwarded() {
        let mut downstream = HeaderMap::new();
        downstream.insert(
            "authorization",
            HeaderValue::from_static("Bearer downstream-key"),
        );
        downstream.insert("x-api-key", HeaderValue::from_static("downstream-key"));
        downstream.insert("cookie", HeaderValue::from_static("session=abc"));

        let headers = build_headers(Endpoint::Messages, "upstream-real-key", &downstream).unwrap();
        assert_eq!(headers.get("x-api-key").unwrap(), "upstream-real-key");
        assert!(headers.get("authorization").is_none());
        assert!(headers.get("cookie").is_none());
    }

    #[test]
    fn anthropic_version_defaults_but_honours_the_client() {
        let headers = build_headers(Endpoint::Messages, "k", &HeaderMap::new()).unwrap();
        assert_eq!(
            headers.get("anthropic-version").unwrap(),
            DEFAULT_ANTHROPIC_VERSION
        );

        let mut downstream = HeaderMap::new();
        downstream.insert("anthropic-version", HeaderValue::from_static("2024-10-22"));
        let headers = build_headers(Endpoint::Messages, "k", &downstream).unwrap();
        assert_eq!(headers.get("anthropic-version").unwrap(), "2024-10-22");
    }

    #[test]
    fn vendor_beta_headers_only_cross_to_the_matching_vendor() {
        let mut downstream = HeaderMap::new();
        downstream.insert("anthropic-beta", HeaderValue::from_static("tools-2024"));
        downstream.insert("openai-beta", HeaderValue::from_static("assistants=v2"));

        let anthropic = build_headers(Endpoint::Messages, "k", &downstream).unwrap();
        assert_eq!(anthropic.get("anthropic-beta").unwrap(), "tools-2024");
        assert!(anthropic.get("openai-beta").is_none());

        let openai = build_headers(Endpoint::ChatCompletions, "k", &downstream).unwrap();
        assert_eq!(openai.get("openai-beta").unwrap(), "assistants=v2");
        assert!(openai.get("anthropic-beta").is_none());
    }

    #[test]
    fn openai_uses_bearer_authorization() {
        let headers =
            build_headers(Endpoint::ChatCompletions, "sk-abc", &HeaderMap::new()).unwrap();
        assert_eq!(headers.get("authorization").unwrap(), "Bearer sk-abc");
        assert!(headers.get("x-api-key").is_none());
    }

    #[test]
    fn raw_content_type_is_kept_for_multipart_requests() {
        let content_type = HeaderValue::from_static("multipart/form-data; boundary=abc");
        let headers = build_headers_with_content_type(
            Endpoint::ImagesEdits,
            "sk-abc",
            &HeaderMap::new(),
            content_type.clone(),
        )
        .unwrap();
        assert_eq!(headers.get("content-type"), Some(&content_type));
        assert_eq!(headers.get("authorization").unwrap(), "Bearer sk-abc");
    }

    #[test]
    fn model_list_parses_data_ids_and_dedupes() {
        let body = serde_json::json!({
            "object": "list",
            "data": [
                {"id": "gpt-4o"},
                {"id": " gpt-4o "},
                {"id": "  "},
                {"id": "a b"},
                {"object": "model"},
                {"id": "GPT-4o"},
            ],
        });
        let bytes = serde_json::to_vec(&body).unwrap();
        let names = parse_model_list(&bytes).unwrap();
        assert_eq!(names, vec!["gpt-4o".to_string(), "GPT-4o".to_string()]);
    }

    #[test]
    fn model_list_rejects_structurally_invalid_bodies() {
        for body in [
            serde_json::json!([]),
            serde_json::json!({"items": []}),
            serde_json::json!("not json"),
        ] {
            let bytes = serde_json::to_vec(&body).unwrap();
            assert!(
                matches!(parse_model_list(&bytes), Err(UpstreamError::BadResponse(_))),
                "结构异常必须报错：{body}"
            );
        }
    }

    #[test]
    fn model_list_parses_gemini_models_and_strips_prefix() {
        let body = serde_json::json!({
            "models": [
                {"name": "models/gemini-2.5-pro"},
                {"name": "models/gemini-2.5-pro"},
                {"name": "gemini-3.1-flash-image"},
                {"id": "gemini-fallback-id"},
            ]
        });
        let bytes = serde_json::to_vec(&body).unwrap();
        let names = parse_model_list(&bytes).unwrap();
        assert_eq!(
            names,
            vec![
                "gemini-2.5-pro".to_string(),
                "gemini-3.1-flash-image".to_string(),
                "gemini-fallback-id".to_string(),
            ]
        );
    }

    #[test]
    fn gemini_urls_deduplicate_version_segments_and_filter_query() {
        let u1 = build_gemini_url(
            "https://generativelanguage.googleapis.com",
            "v1beta",
            "gemini-2.5-pro",
            "streamGenerateContent",
            Some("alt=sse&key=AIzaSecret123"),
        )
        .unwrap();
        assert_eq!(
            u1.as_str(),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"
        );

        let u2 = build_gemini_url(
            "https://proxy.example/v1",
            "v1beta",
            "models/gemini-3.1-flash-image",
            "generateContent",
            Some("key=leak"),
        )
        .unwrap();
        assert_eq!(
            u2.as_str(),
            "https://proxy.example/v1beta/models/gemini-3.1-flash-image:generateContent"
        );

        let u3 = build_gemini_url(
            "https://proxy.example/v1beta",
            "v1beta",
            "gemini-2.5-flash",
            "countTokens",
            None,
        )
        .unwrap();
        assert_eq!(
            u3.as_str(),
            "https://proxy.example/v1beta/models/gemini-2.5-flash:countTokens"
        );

        let ark = build_dynamic_url(
            "https://proxy.example/v1",
            "api/v3/contents/generations/tasks",
            ["task_1"],
            None,
        )
        .unwrap();
        assert_eq!(
            ark.as_str(),
            "https://proxy.example/api/v3/contents/generations/tasks/task_1"
        );

        // 精确版本后缀（不含尾随斜杠）也必须去重且不产生双斜杠。
        let veo_from_v1beta = build_dynamic_url(
            "https://generativelanguage.googleapis.com/v1beta",
            "v1beta",
            ["models", "veo-3", "operations", "op-1"],
            None,
        )
        .unwrap();
        assert_eq!(
            veo_from_v1beta.as_str(),
            "https://generativelanguage.googleapis.com/v1beta/models/veo-3/operations/op-1"
        );

        let veo_from_v1 = build_dynamic_url(
            "https://proxy.example/v1",
            "v1beta",
            ["models", "veo-3", "operations", "op-1"],
            None,
        )
        .unwrap();
        assert_eq!(
            veo_from_v1.as_str(),
            "https://proxy.example/v1beta/models/veo-3/operations/op-1"
        );

        let ark_exact = build_dynamic_url(
            "https://ark.example/api/v3",
            "api/v3",
            ["contents", "generations", "tasks", "task_2"],
            None,
        )
        .unwrap();
        assert_eq!(
            ark_exact.as_str(),
            "https://ark.example/api/v3/contents/generations/tasks/task_2"
        );

        // 对称剥离：Base URL 以 `/v1beta` 结尾时，调用 `/v1/...` 与 `/api/v3/...` 不会拼出 `/v1beta/v1/...`。
        let chat_from_v1beta =
            build_url("https://proxy.example/v1beta", Endpoint::ChatCompletions).unwrap();
        assert_eq!(
            chat_from_v1beta.as_str(),
            "https://proxy.example/v1/chat/completions"
        );
        let chat_from_subpath_v1beta = build_url(
            "https://proxy.example/api/v1beta",
            Endpoint::ImagesGenerations,
        )
        .unwrap();
        assert_eq!(
            chat_from_subpath_v1beta.as_str(),
            "https://proxy.example/api/v1/images/generations"
        );
        let gemini_v1_from_v1beta = build_gemini_url(
            "https://generativelanguage.googleapis.com/v1beta",
            "v1",
            "gemini-2.5-pro",
            "generateContent",
            None,
        )
        .unwrap();
        assert_eq!(
            gemini_v1_from_v1beta.as_str(),
            "https://generativelanguage.googleapis.com/v1/models/gemini-2.5-pro:generateContent"
        );
        let ark_from_v1beta = build_dynamic_url(
            "https://proxy.example/v1beta",
            "api/v3/contents/generations/tasks",
            ["task_3"],
            None,
        )
        .unwrap();
        assert_eq!(
            ark_from_v1beta.as_str(),
            "https://proxy.example/api/v3/contents/generations/tasks/task_3"
        );
        let v1_exact_from_v1beta =
            build_url_with_segments("https://proxy.example/v1beta", "v1", ["models"]).unwrap();
        assert_eq!(
            v1_exact_from_v1beta.as_str(),
            "https://proxy.example/v1/models"
        );
    }

    #[test]
    fn gemini_uses_x_goog_api_key_and_openai_forwards_idempotency_key() {
        let headers = build_headers(
            Endpoint::GeminiGenerateContent,
            "AIza-test",
            &HeaderMap::new(),
        )
        .unwrap();
        assert_eq!(headers.get("x-goog-api-key").unwrap(), "AIza-test");
        assert!(headers.get("authorization").is_none());

        let mut downstream = HeaderMap::new();
        downstream.insert("idempotency-key", HeaderValue::from_static("idem-123"));
        downstream.insert("range", HeaderValue::from_static("bytes=0-1023"));
        let mut openai = build_headers(Endpoint::VideosCreate, "sk-abc", &downstream).unwrap();
        assert_eq!(openai.get("idempotency-key").unwrap(), "idem-123");
        copy_range_headers(&downstream, &mut openai);
        assert_eq!(openai.get("range").unwrap(), "bytes=0-1023");
    }

    #[test]
    fn models_url_keeps_the_version_segment_once() {
        let url = models_url("https://host/v1").unwrap();
        assert_eq!(url.as_str(), "https://host/v1/models");
        let url = models_url("https://host").unwrap();
        assert_eq!(url.as_str(), "https://host/v1/models");
    }

    use reqwest::dns::Resolve as _;

    /// 解析器必须在解析阶段就把内网地址拦下：连接用的地址只能是校验过的
    /// 那一批，不能等 assert_resolvable 之后再解析第二次（§23.3、§26.8）。
    #[tokio::test]
    async fn the_guarded_resolver_blocks_private_addresses_unless_allowed() {
        let name: reqwest::dns::Name = "localhost".parse().unwrap();

        let denied = GuardedResolver {
            allow_private: false,
        };
        let error = denied
            .resolve(name)
            .await
            .err()
            .expect("默认必须拒绝解析到环回地址的主机");
        assert!(error.to_string().contains("环回"), "{error}");

        let name: reqwest::dns::Name = "localhost".parse().unwrap();
        let allowed = GuardedResolver {
            allow_private: true,
        };
        assert!(
            allowed.resolve(name).await.is_ok(),
            "显式开启内网访问的账号必须能解析"
        );
    }

    #[test]
    fn model_catalog_extracts_sub2api_per_request_pricing_and_skips_token_models() {
        use crate::domain::Multiplier;

        let plain = serde_json::to_vec(&serde_json::json!({
            "data": [{"id": "gpt-4o"}]
        }))
        .unwrap();
        let plain_cat = parse_model_catalog(&plain).unwrap();
        assert!(!plain_cat.has_pricing_metadata);
        assert_eq!(plain_cat.entries[0].call_price, None);

        let sub2api = serde_json::to_vec(&serde_json::json!({
            "object": "list",
            "data": [
                {
                    "id": "gpt-5.6-sol",
                    "input_price": 2.5,
                    "output_price": 10.0,
                    "metadata_source": "channel"
                },
                {
                    "id": "doubao-seedream-5-0",
                    "per_request_pricing": {"per_request": 0.45, "unit": "USD/request"},
                    "metadata_source": "channel"
                },
                {
                    "id": "gemini-3-pro-image",
                    "pricing": {
                        "billing_mode": "image",
                        "intervals": [
                            {"tier_label": "4K", "per_request_price": 0.24},
                            {"tier_label": "1K", "per_request_price": 0.12}
                        ]
                    }
                },
                {
                    "id": "token-with-zero-field",
                    "pricing": {
                        "billing_mode": "token",
                        "per_request_price": 0
                    }
                },
                {
                    "id": "gpt-image-2",
                    "image_pricing": {"1k": 0.006, "2k": 0.012, "4k": 0.024}
                }
            ]
        }))
        .unwrap();
        let cat = parse_model_catalog(&sub2api).unwrap();
        assert!(cat.has_pricing_metadata);
        assert_eq!(cat.entries.len(), 5);
        assert_eq!(cat.entries[0].call_price, None);
        assert_eq!(
            cat.entries[1].call_price,
            Some(Multiplier::parse("0.45").unwrap())
        );
        assert_eq!(
            cat.entries[2].call_price,
            Some(Multiplier::parse("0.12").unwrap())
        );
        assert_eq!(cat.entries[3].call_price, None);
        assert_eq!(
            cat.entries[4].call_price,
            Some(Multiplier::parse("0.006").unwrap())
        );

        let all_null = serde_json::to_vec(&serde_json::json!({
            "data": [{
                "id": "gpt-image-2",
                "input_price": null,
                "output_price": null,
                "per_request_pricing": null,
                "metadata_source": "default"
            }]
        }))
        .unwrap();
        let null_cat = parse_model_catalog(&all_null).unwrap();
        assert!(
            !null_cat.has_pricing_metadata,
            "全 null 定价字段不应阻断 /api/v1/model-plaza 兜底"
        );
    }

    #[test]
    fn deepseek_tools_endpoints_url_and_spec_invariants() {
        let cases = [
            (
                Endpoint::ToolsSearch,
                "v1/tools/search",
                "tools_search",
                false,
                ModelSource::Optional,
                ResponseMode::Json,
                false,
            ),
            (
                Endpoint::ToolsFetch,
                "v1/tools/fetch",
                "tools_fetch",
                false,
                ModelSource::Optional,
                ResponseMode::Json,
                false,
            ),
            (
                Endpoint::ToolsAsr,
                "v1/tools/asr",
                "tools_asr",
                true,
                ModelSource::None,
                ResponseMode::BinaryStream,
                true,
            ),
            (
                Endpoint::ToolsTts,
                "v1/tools/tts",
                "tools_tts",
                false,
                ModelSource::Optional,
                ResponseMode::BinaryStream,
                true,
            ),
            (
                Endpoint::ToolsOcr,
                "v1/tools/ocr",
                "tools_ocr",
                true,
                ModelSource::None,
                ResponseMode::BinaryStream,
                true,
            ),
        ];

        for (endpoint, path, label, multipart, model_source, response_mode, paid_create) in cases {
            assert_eq!(endpoint.path(), path);
            assert_eq!(endpoint.as_str(), label);
            let spec = endpoint.spec();
            assert_eq!(spec.protocol, Protocol::OpenAiChat);
            assert!(spec.native_only);
            assert!(!spec.allows_stream_options_usage);
            assert_eq!(spec.accepts_multipart, multipart);
            assert_eq!(spec.model_source, model_source);
            assert_eq!(spec.response_mode, response_mode);
            assert_eq!(spec.non_idempotent_paid_create, paid_create);
            assert!(spec.non_text_token_estimation);

            for (base, expected) in [
                (
                    "https://api.deepseek.com",
                    format!("https://api.deepseek.com/{path}"),
                ),
                (
                    "https://api.deepseek.com/v1",
                    format!("https://api.deepseek.com/{path}"),
                ),
                (
                    "https://proxy.example.com/api/v1/",
                    format!("https://proxy.example.com/api/{path}"),
                ),
            ] {
                let url = build_url(base, endpoint).unwrap();
                assert_eq!(url.as_str(), expected, "base={base} endpoint={label}");
            }
        }
    }

    #[test]
    fn parse_model_catalog_extracts_token_and_call_price_quotes() {
        let body = serde_json::to_vec(&serde_json::json!({
            "data": [
                {
                    "id": "gpt-token-meta",
                    "pricing": {
                        "billing_mode": "token",
                        "pricing_currency": "CNY",
                        "input_price": 2e-6,
                        "output_price": 8e-6,
                        "cache_read_price": 2e-7
                    }
                },
                {
                    "id": "img-call-meta",
                    "per_request_pricing": {
                        "1k": 0.04
                    }
                }
            ]
        }))
        .unwrap();
        let cat = parse_model_catalog(&body).unwrap();
        assert!(cat.has_pricing_metadata);
        assert_eq!(cat.entries.len(), 2);

        let token_entry = cat
            .entries
            .iter()
            .find(|e| e.id == "gpt-token-meta")
            .unwrap();
        assert_eq!(token_entry.call_price, None);
        let tq = token_entry.price_quote.as_ref().unwrap();
        assert_eq!(
            tq.billing_mode,
            crate::multiplier::probe::PriceBillingMode::Token
        );
        assert_eq!(tq.currency.as_deref(), Some("CNY"));
        assert_eq!(
            tq.input_per_mtok,
            Some(crate::domain::Multiplier::parse("2").unwrap())
        );
        assert_eq!(
            tq.output_per_mtok,
            Some(crate::domain::Multiplier::parse("8").unwrap())
        );
        assert_eq!(
            tq.cache_read_per_mtok,
            Some(crate::domain::Multiplier::parse("0.2").unwrap())
        );

        let img_entry = cat
            .entries
            .iter()
            .find(|e| e.id == "img-call-meta")
            .unwrap();
        assert_eq!(
            img_entry.call_price,
            Some(crate::domain::Multiplier::parse("0.04").unwrap())
        );
        assert_eq!(
            img_entry.price_quote.as_ref().unwrap().billing_mode,
            crate::multiplier::probe::PriceBillingMode::PerRequest
        );
    }

    #[test]
    fn parse_model_catalog_supports_jixu_models_and_envelope() {
        let body = serde_json::to_vec(&serde_json::json!({
            "code": 0,
            "msg": "success",
            "data": {
                "object": "list",
                "data": [
                    {
                        "id": "denebola-seedream-5-5",
                        "family": "Seedream",
                        "capabilities": ["text-to-image", "image-to-image"],
                        "pricing": {
                            "creditCost": 7,
                            "creditUnit": "generation",
                            "image": {
                                "isConfigured": true,
                                "resolutionPrices": { "1K": 4, "1.5K": 4, "2K": 7 }
                            }
                        }
                    },
                    {
                        "id": "antares-happywan",
                        "family": "HappyWan",
                        "capabilities": ["text-to-video"],
                        "pricing": {
                            "creditCost": 0,
                            "creditUnit": "second",
                            "video": {
                                "billingUnit": "second",
                                "modePrices": { "text-to-video": { "720p": 54, "1080p": 104 } }
                            }
                        }
                    }
                ]
            }
        }))
        .unwrap();

        let cat = parse_model_catalog(&body).unwrap();
        assert!(cat.has_pricing_metadata);
        assert!(cat.is_jixu_like);
        assert_eq!(cat.entries.len(), 2);

        let img = &cat.entries[0];
        assert_eq!(
            img.call_price,
            Some(crate::domain::Multiplier::parse("0.07").unwrap())
        );
        let img_quote = img.price_quote.as_ref().unwrap();
        assert_eq!(
            img_quote.billing_mode,
            crate::multiplier::probe::PriceBillingMode::Image
        );
        assert_eq!(
            img_quote.call_price_tiers.get("1.5k"),
            Some(&crate::domain::Multiplier::parse("0.04").unwrap())
        );

        let vid = &cat.entries[1];
        assert_eq!(vid.call_price, None);
        let vid_quote = vid.price_quote.as_ref().unwrap();
        assert_eq!(
            vid_quote.billing_mode,
            crate::multiplier::probe::PriceBillingMode::Video
        );
        assert_eq!(
            vid_quote.video_per_sec,
            Some(crate::domain::Multiplier::parse("0.54").unwrap())
        );
    }
}
