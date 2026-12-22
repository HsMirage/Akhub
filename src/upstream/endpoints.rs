//! 端点选择顺序（§14.3）。
//!
//! 对一个已选调度目标，按五个档位排出可用端点。档位由下面的 tier() 计算，
//! 数字小的先试；**同档内保持候选的自然顺序**（稳定排序）：
//!
//! 1. 与下游协议相同，且**已确认支持**——透传，零转换代价。
//! 2. 与下游协议相同，但**能力未知**（还没成功过一次，也没被证伪）。
//! 3. 账号首选端点，前提是请求可无损转换。
//! 4. 其他**已确认支持**且能无损表达的端点。
//! 5. 其余能无损表达的端点（能力未知）。需要降级白名单内能力的端点排在所有
//!    无损端点之后。
//!
//! 第 1 档与第 2 档的差别只在"有没有成功过一次"，但它和第 4 档一起构成了
//! "已确认支持优先于能力未知"这条规则：两个都能表达这次请求的端点里，已经
//! 成功过的那个先试，不必再拿一次失败去试错。
//!
//! 降级端点排在最后，等价于"降级只在故障切换时生效"：层内的无损端点全部试完
//! 之前，需要降级的端点根本轮不到（§14.8）。分组关掉降级开关时它们直接被剔除。
//!
//! 本次请求拒绝过的端点不再重试；下一次请求重新从原生端点开始。

use std::time::Instant;

use crate::domain::{Account, MediaCapabilities, Protocol};
use crate::protocol::degrade::{Fidelity, Unsupported};
use crate::protocol::translate::Translation;
use crate::upstream::Endpoint;
use crate::upstream::evidence::Evidence;

/// 媒体端点跨协议适配器类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MediaAdapter {
    /// 下游 `/v1/images/{generations,edits,generations/async,edits/async}` → 上游 `/v1/chat/completions` 生图通道。
    ImagesToChat,
    /// 下游 `/v1/images/{generations,edits,variations,generations/async,edits/async}` → 上游 Gemini `:generateContent` 多模态生图。
    ImagesToGemini,
    /// 下游 `/v1/images/{generations,generations/async}` → 上游 Gemini Imagen `:predict`。
    ImagesToGeminiImagen,
    /// 下游 `/v1/chat/completions` → 上游 `/v1/images/generations`（针对显式配置模型）。
    ChatToImages,
    /// 下游 `/v1/chat/completions` → 上游 Gemini `:generateContent` 多模态生图（针对显式配置模型）。
    ChatToGeminiImages,
    /// 下游 `/v1/chat/completions` → 上游 Gemini Imagen `:predict`（针对显式配置模型）。
    ChatToGeminiImagen,
    /// 下游 Gemini `:generateContent` / `:streamGenerateContent`（生图请求）→ 上游 `/v1/images/generations`。
    GeminiToImages,
    /// 下游 Gemini Imagen `:predict` → 上游 `/v1/images/generations`。
    GeminiImagenToImages,
    /// 下游 OpenAI `/v1/videos`（含 `/v1/videos/generations`）→ 上游 Ark `/api/v3/contents/generations/tasks`。
    OpenAiVideosToArk,
    /// 下游 Ark `/api/v3/contents/generations/tasks` → 上游 OpenAI `/v1/videos`。
    ArkVideosToOpenAi,
    /// 下游 OpenAI `/v1/videos`（含 `/v1/videos/generations`）→ 上游 MiniMax `/v1/video_generation`。
    OpenAiVideosToMinimax,
    /// 下游 MiniMax `/v1/video_generation` → 上游 OpenAI `/v1/videos`。
    MinimaxToOpenAiVideos,
    /// 下游 OpenAI `/v1/videos`（含 `/v1/videos/generations`）→ 上游 Gemini Veo `:predictLongRunning`。
    OpenAiVideosToGeminiVeo,
    /// 下游 Gemini Veo `:predictLongRunning` → 上游 OpenAI `/v1/videos`。
    GeminiVeoToOpenAiVideos,
}

/// 一个可用端点及其保真度与可选媒体适配器。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Choice {
    pub endpoint: Endpoint,
    pub fidelity: Fidelity,
    pub media_adapter: Option<MediaAdapter>,
}

impl Choice {
    pub fn native(endpoint: Endpoint, fidelity: Fidelity) -> Self {
        Self {
            endpoint,
            fidelity,
            media_adapter: None,
        }
    }

    pub fn adapted(endpoint: Endpoint, adapter: MediaAdapter) -> Self {
        Self {
            endpoint,
            fidelity: Fidelity::Lossless,
            media_adapter: Some(adapter),
        }
    }

    pub fn is_lossless(&self) -> bool {
        self.fidelity == Fidelity::Lossless
    }
}

/// 哪些下游生图端点支持经 `ImagesToChat` 适配到 `/v1/chat/completions`。
fn supports_images_to_chat(endpoint: Endpoint) -> bool {
    matches!(
        endpoint,
        Endpoint::ImagesGenerations
            | Endpoint::ImagesEdits
            | Endpoint::ImagesGenerationsAsync
            | Endpoint::ImagesEditsAsync
    )
}

/// 哪些下游生图端点支持经 `ImagesToGemini` 适配到 Gemini `:generateContent`。
fn supports_images_to_gemini(endpoint: Endpoint) -> bool {
    matches!(
        endpoint,
        Endpoint::ImagesGenerations
            | Endpoint::ImagesEdits
            | Endpoint::ImagesVariations
            | Endpoint::ImagesGenerationsAsync
            | Endpoint::ImagesEditsAsync
    )
}

/// 哪些下游生图端点支持经 `ImagesToGeminiImagen` 适配到 Gemini Imagen `:predict`。
fn supports_images_to_gemini_imagen(endpoint: Endpoint) -> bool {
    matches!(
        endpoint,
        Endpoint::ImagesGenerations | Endpoint::ImagesGenerationsAsync
    )
}

/// 首选这种协议的账号是否天然提供这个只能原生转发的端点。
///
/// 只用于层内排序：自适应账号也可能有这条路由，所以它不是资格判定。
pub fn serves_natively(protocol: Protocol, endpoint: Endpoint) -> bool {
    let spec = endpoint.spec();
    if !spec.native_only {
        return false;
    }
    match spec.protocol {
        Protocol::AnthropicMessages => protocol == Protocol::AnthropicMessages,
        Protocol::OpenAiResponses => protocol == Protocol::OpenAiResponses,
        Protocol::Gemini => protocol == Protocol::Gemini,
        Protocol::OpenAiChat => {
            matches!(protocol, Protocol::OpenAiChat | Protocol::OpenAiResponses)
        }
    }
}

/// 一次尝试最多试几个端点。
///
/// 每轮最多试原生端点和一个可转换端点，同一端点不重复尝试，
/// 避免 404/405 导致转换循环（§13.1）。
pub const MAX_ENDPOINTS_PER_TARGET: usize = 2;

/// 排出某个账号对这次请求的端点尝试顺序（使用账号级媒体能力）。
///
/// 返回空列表意味着这个目标对本次请求不合格，错误里带着原因。
pub fn choices(
    account: &Account,
    downstream: Endpoint,
    translation: &Translation<'_>,
    evidence: &Evidence,
    allow_degrade: bool,
    now: Instant,
    rejected: &[Endpoint],
) -> Result<Vec<Choice>, Unsupported> {
    choices_with_media(
        account,
        account.media_capabilities.as_ref(),
        downstream,
        translation,
        evidence,
        allow_degrade,
        now,
        rejected,
    )
}

/// 排出某个目标对这次请求的端点尝试顺序（支持目标/模型级媒体能力覆盖）。
#[allow(clippy::too_many_arguments)]
pub fn choices_with_media(
    account: &Account,
    media_caps: Option<&MediaCapabilities>,
    downstream: Endpoint,
    translation: &Translation<'_>,
    evidence: &Evidence,
    allow_degrade: bool,
    now: Instant,
    rejected: &[Endpoint],
) -> Result<Vec<Choice>, Unsupported> {
    // 显式配置 `chat_to_images` 的纯生图模型：将下游 `POST /v1/chat/completions`
    // 适配转发到上游生图端点（OpenAI Images 或 Gemini `:generateContent` / `:predict`；
    // 若同时声明 `chat_images` 则原生优先）。
    if downstream == Endpoint::ChatCompletions
        && let Some(caps) = media_caps
        && caps.has_chat_to_images()
    {
        let mut out = Vec::new();
        if caps.has_chat_images() && !rejected.contains(&Endpoint::ChatCompletions) {
            out.push(Choice::native(
                Endpoint::ChatCompletions,
                Fidelity::Lossless,
            ));
        }
        let push_openai = |out: &mut Vec<Choice>| {
            if caps.has_native_images() && !rejected.contains(&Endpoint::ImagesGenerations) {
                out.push(Choice::adapted(
                    Endpoint::ImagesGenerations,
                    MediaAdapter::ChatToImages,
                ));
            }
        };
        let push_gemini = |out: &mut Vec<Choice>| {
            if caps.has_gemini_images() && !rejected.contains(&Endpoint::GeminiGenerateContent) {
                out.push(Choice::adapted(
                    Endpoint::GeminiGenerateContent,
                    MediaAdapter::ChatToGeminiImages,
                ));
            }
            if caps.has_gemini_imagen() && !rejected.contains(&Endpoint::GeminiPredict) {
                out.push(Choice::adapted(
                    Endpoint::GeminiPredict,
                    MediaAdapter::ChatToGeminiImagen,
                ));
            }
        };
        if account.preferred_protocol == Protocol::Gemini {
            push_gemini(&mut out);
            push_openai(&mut out);
        } else {
            push_openai(&mut out);
            push_gemini(&mut out);
        }
        if out.is_empty() {
            return Err(Unsupported::new(format!(
                "账号「{}」的生图对话适配端点不可用",
                account.name
            )));
        }
        out.truncate(MAX_ENDPOINTS_PER_TARGET);
        return Ok(out);
    }

    // 下游 Gemini 生图请求（`:generateContent` / `:streamGenerateContent` 携带 IMAGE 模态或 imageConfig）：
    // 显式声明 `media_capabilities` 时，原生 `gemini_images` 优先，其次经 `GeminiToImages` 适配到
    // OpenAI `/v1/images/generations`。普通 Gemini 文本对话请求不受影响，继续走原有原生逻辑。
    if matches!(
        downstream,
        Endpoint::GeminiGenerateContent | Endpoint::GeminiStreamGenerateContent
    ) && let Some(caps) = media_caps
        && crate::gateway::media::request_wants_gemini_image(translation.body())
    {
        let mut out = Vec::new();
        if caps.has_gemini_images() && !rejected.contains(&downstream) {
            out.push(Choice::native(downstream, Fidelity::Lossless));
        }
        if caps.has_native_images() && !rejected.contains(&Endpoint::ImagesGenerations) {
            out.push(Choice::adapted(
                Endpoint::ImagesGenerations,
                MediaAdapter::GeminiToImages,
            ));
        }
        if out.is_empty() {
            return Err(Unsupported::new(format!(
                "账号「{}」未声明 Gemini 生图所需的能力（gemini_images / native_images）",
                account.name
            )));
        }
        out.truncate(MAX_ENDPOINTS_PER_TARGET);
        return Ok(out);
    }

    // 下游 Gemini Imagen `:predict`：显式声明 `media_capabilities` 时，原生 `gemini_imagen` 优先，
    // 其次经 `GeminiImagenToImages` 适配到 OpenAI `/v1/images/generations`。
    if downstream == Endpoint::GeminiPredict
        && let Some(caps) = media_caps
    {
        let mut out = Vec::new();
        if caps.has_gemini_imagen() && !rejected.contains(&Endpoint::GeminiPredict) {
            out.push(Choice::native(Endpoint::GeminiPredict, Fidelity::Lossless));
        }
        if caps.has_native_images() && !rejected.contains(&Endpoint::ImagesGenerations) {
            out.push(Choice::adapted(
                Endpoint::ImagesGenerations,
                MediaAdapter::GeminiImagenToImages,
            ));
        }
        if out.is_empty() {
            return Err(Unsupported::new(format!(
                "账号「{}」未声明 Gemini Imagen 所需的能力（gemini_imagen / native_images）",
                account.name
            )));
        }
        out.truncate(MAX_ENDPOINTS_PER_TARGET);
        return Ok(out);
    }

    // 下游 Gemini Veo `:predictLongRunning`：显式声明 `media_capabilities` 时，原生 `gemini_veo` 优先，
    // 其次经 `GeminiVeoToOpenAiVideos` 适配到 OpenAI `/v1/videos`。
    if downstream == Endpoint::GeminiPredictLongRunning
        && let Some(caps) = media_caps
    {
        let mut out = Vec::new();
        if caps.has_gemini_veo() && !rejected.contains(&Endpoint::GeminiPredictLongRunning) {
            out.push(Choice::native(
                Endpoint::GeminiPredictLongRunning,
                Fidelity::Lossless,
            ));
        }
        if caps.has_openai_videos() && !rejected.contains(&Endpoint::VideosCreate) {
            out.push(Choice::adapted(
                Endpoint::VideosCreate,
                MediaAdapter::GeminiVeoToOpenAiVideos,
            ));
        }
        if out.is_empty() {
            return Err(Unsupported::new(format!(
                "账号「{}」未声明 Gemini Veo 视频所需的能力（gemini_veo / openai_videos）",
                account.name
            )));
        }
        out.truncate(MAX_ENDPOINTS_PER_TARGET);
        return Ok(out);
    }

    // 媒体端点显式能力选路与跨协议适配：
    // 一旦账号或目标显式配置了 `media_capabilities`，严格按声明的能力集匹配原生或适配器端点，
    // 避免混池时把不支持的媒体请求错打 404。
    if let Some(caps) = media_caps
        && (downstream.is_image() || downstream.is_video())
    {
        return media_choices(account, caps, downstream, rejected);
    }

    // 只能原生转发的端点（计数、压缩、未显式声明能力时的图片/视频、音频、Embeddings、Gemini 原生等）：
    // 没有跨协议等价物，按端点所属协议族决定哪些账号可以承载，不做伪造转换。
    if downstream.is_native_only() {
        let spec = downstream.spec();
        let (plausible, missing) = match spec.protocol {
            Protocol::AnthropicMessages => (
                account.adaptive_protocol
                    || account.preferred_protocol == Protocol::AnthropicMessages,
                match downstream {
                    Endpoint::CountTokens => {
                        "该账号没有 /v1/messages/count_tokens 端点，Token 计数无法跨协议表达"
                            .to_string()
                    }
                    _ => format!(
                        "该账号没有 /{} 端点（仅支持 Anthropic 原生转发）",
                        downstream.path()
                    ),
                },
            ),
            Protocol::OpenAiResponses => (
                account.adaptive_protocol
                    || account.preferred_protocol == Protocol::OpenAiResponses,
                match downstream {
                    Endpoint::ResponsesCompact => {
                        "该账号没有 /v1/responses/compact 端点，压缩无法跨协议表达".to_string()
                    }
                    Endpoint::ResponsesInputTokens => {
                        "该账号没有 /v1/responses/input_tokens 端点，Token 计数无法跨协议表达"
                            .to_string()
                    }
                    _ => format!(
                        "该账号没有 /{} 端点（仅支持 OpenAI Responses 原生转发）",
                        downstream.path()
                    ),
                },
            ),
            Protocol::Gemini => (
                account.adaptive_protocol || account.preferred_protocol == Protocol::Gemini,
                format!(
                    "该账号没有 /{} 端点（仅支持 Gemini 原生转发）",
                    downstream.path()
                ),
            ),
            Protocol::OpenAiChat => (
                matches!(
                    account.preferred_protocol,
                    Protocol::OpenAiChat | Protocol::OpenAiResponses
                ) || account.adaptive_protocol,
                if spec.is_image {
                    format!(
                        "该账号没有 /{} 端点（图片接口仅支持 OpenAI 兼容上游原生转发）",
                        downstream.path()
                    )
                } else {
                    format!(
                        "该账号没有 /{} 端点（仅支持 OpenAI 兼容上游原生转发）",
                        downstream.path()
                    )
                },
            ),
        };
        if !plausible || rejected.contains(&downstream) {
            return Err(Unsupported::new(missing));
        }
        return Ok(vec![Choice::native(downstream, Fidelity::Lossless)]);
    }

    let native = Endpoint::native(translation.downstream());
    let preferred = Endpoint::native(account.preferred_protocol);
    // 关掉运行时适配就只用首选端点，哪怕下游协议正好有原生端点也不用——这是
    // 管理员显式表达的"我知道这个站只认这一条路"（§14.2）。
    let ordered: Vec<Endpoint> = if account.adaptive_protocol {
        let mut all = vec![native, preferred];
        all.extend(Endpoint::INFERENCE);
        all
    } else {
        vec![preferred]
    };

    let mut choices: Vec<Choice> = Vec::new();
    let mut refusal: Option<Unsupported> = None;
    for endpoint in ordered {
        if choices.iter().any(|choice| choice.endpoint == endpoint) {
            continue;
        }
        if rejected.contains(&endpoint) {
            continue;
        }
        // 与下游同协议的端点是纯透传：本次尚未拒绝时就是最优解，后面的
        // 端点连算都不用算。热路径因此不会为一个用不上的备胎解析整个请求体
        // （§14.3 的第 1 档、§19.4）。
        if endpoint.protocol() == translation.downstream() {
            choices.push(Choice::native(endpoint, Fidelity::Lossless));
            break;
        }
        match translation.fidelity(endpoint.protocol()) {
            Ok(Fidelity::Degraded(_)) if !allow_degrade => {}
            Ok(fidelity) => choices.push(Choice::native(endpoint, fidelity)),
            // 表达不了就记下原因；只有一个端点都排不出来时才把它报出来。
            Err(reason) => refusal = refusal.or(Some(reason)),
        }
    }

    if choices.is_empty() {
        return Err(refusal.unwrap_or_else(|| {
            Unsupported::new(format!("账号「{}」没有可用于本次请求的端点", account.name))
        }));
    }
    // 按 §14.3 的五档排序。sort_by_key 是稳定排序，所以同档内保留候选的
    // 自然顺序——INFERENCE 列表本身有一定道理（越靠前的越通用），不该被打乱。
    choices.sort_by_key(|choice| tier(choice, account, translation.downstream(), evidence, now));
    choices.truncate(MAX_ENDPOINTS_PER_TARGET);
    Ok(choices)
}

/// 依据显式声明的媒体端点能力集合计算可用端点（原生优先，其次明确的跨协议适配器）。
fn media_choices(
    account: &Account,
    caps: &MediaCapabilities,
    downstream: Endpoint,
    rejected: &[Endpoint],
) -> Result<Vec<Choice>, Unsupported> {
    let mut out = Vec::new();
    if downstream.is_image() {
        if caps.has_native_images() && !rejected.contains(&downstream) {
            out.push(Choice::native(downstream, Fidelity::Lossless));
        }
        if supports_images_to_gemini(downstream)
            && caps.has_gemini_images()
            && !rejected.contains(&Endpoint::GeminiGenerateContent)
        {
            out.push(Choice::adapted(
                Endpoint::GeminiGenerateContent,
                MediaAdapter::ImagesToGemini,
            ));
        }
        if supports_images_to_gemini_imagen(downstream)
            && caps.has_gemini_imagen()
            && !rejected.contains(&Endpoint::GeminiPredict)
        {
            out.push(Choice::adapted(
                Endpoint::GeminiPredict,
                MediaAdapter::ImagesToGeminiImagen,
            ));
        }
        if supports_images_to_chat(downstream)
            && caps.has_chat_images()
            && !rejected.contains(&Endpoint::ChatCompletions)
        {
            out.push(Choice::adapted(
                Endpoint::ChatCompletions,
                MediaAdapter::ImagesToChat,
            ));
        }
        if out.is_empty() {
            return Err(Unsupported::new(format!(
                "账号「{}」未声明 /{} 所需的图片能力（native_images / gemini_images / gemini_imagen / chat_images）",
                account.name,
                downstream.path()
            )));
        }
        out.truncate(MAX_ENDPOINTS_PER_TARGET);
        return Ok(out);
    }

    match downstream {
        Endpoint::VideosCreate | Endpoint::VideosGenerations => {
            if caps.has_openai_videos() && !rejected.contains(&downstream) {
                out.push(Choice::native(downstream, Fidelity::Lossless));
            }
            if caps.has_ark_video_tasks() && !rejected.contains(&Endpoint::ArkVideoTasksCreate) {
                out.push(Choice::adapted(
                    Endpoint::ArkVideoTasksCreate,
                    MediaAdapter::OpenAiVideosToArk,
                ));
            }
            if caps.has_minimax_video() && !rejected.contains(&Endpoint::MinimaxVideoCreate) {
                out.push(Choice::adapted(
                    Endpoint::MinimaxVideoCreate,
                    MediaAdapter::OpenAiVideosToMinimax,
                ));
            }
            if caps.has_gemini_veo() && !rejected.contains(&Endpoint::GeminiPredictLongRunning) {
                out.push(Choice::adapted(
                    Endpoint::GeminiPredictLongRunning,
                    MediaAdapter::OpenAiVideosToGeminiVeo,
                ));
            }
            if out.is_empty() {
                return Err(Unsupported::new(format!(
                    "账号「{}」未声明 /{} 所需的视频能力（openai_videos / ark_video_tasks / minimax_video / gemini_veo）",
                    account.name,
                    downstream.path()
                )));
            }
        }
        Endpoint::VideosEdits
        | Endpoint::VideosExtensions
        | Endpoint::VideosRemix
        | Endpoint::VideosList
        | Endpoint::VideosRetrieve
        | Endpoint::VideosDelete
        | Endpoint::VideosCancel
        | Endpoint::VideosContent => {
            if caps.has_openai_videos() && !rejected.contains(&downstream) {
                out.push(Choice::native(downstream, Fidelity::Lossless));
            } else {
                return Err(Unsupported::new(format!(
                    "账号「{}」未声明 /{} 所需的 OpenAI 视频能力（openai_videos）",
                    account.name,
                    downstream.path()
                )));
            }
        }
        Endpoint::ArkVideoTasksCreate => {
            if caps.has_ark_video_tasks() && !rejected.contains(&Endpoint::ArkVideoTasksCreate) {
                out.push(Choice::native(
                    Endpoint::ArkVideoTasksCreate,
                    Fidelity::Lossless,
                ));
            }
            if caps.has_openai_videos() && !rejected.contains(&Endpoint::VideosCreate) {
                out.push(Choice::adapted(
                    Endpoint::VideosCreate,
                    MediaAdapter::ArkVideosToOpenAi,
                ));
            }
            if out.is_empty() {
                return Err(Unsupported::new(format!(
                    "账号「{}」未声明 /{} 所需的视频能力（ark_video_tasks / openai_videos）",
                    account.name,
                    downstream.path()
                )));
            }
        }
        Endpoint::ArkVideoTasksGet | Endpoint::ArkVideoTasksDelete => {
            if caps.has_ark_video_tasks() && !rejected.contains(&downstream) {
                out.push(Choice::native(downstream, Fidelity::Lossless));
            } else {
                return Err(Unsupported::new(format!(
                    "账号「{}」未声明 /{} 所需的 Ark 视频能力（ark_video_tasks）",
                    account.name,
                    downstream.path()
                )));
            }
        }
        Endpoint::MinimaxVideoCreate => {
            if caps.has_minimax_video() && !rejected.contains(&Endpoint::MinimaxVideoCreate) {
                out.push(Choice::native(
                    Endpoint::MinimaxVideoCreate,
                    Fidelity::Lossless,
                ));
            }
            if caps.has_openai_videos() && !rejected.contains(&Endpoint::VideosCreate) {
                out.push(Choice::adapted(
                    Endpoint::VideosCreate,
                    MediaAdapter::MinimaxToOpenAiVideos,
                ));
            }
            if out.is_empty() {
                return Err(Unsupported::new(format!(
                    "账号「{}」未声明 /{} 所需的视频能力（minimax_video / openai_videos）",
                    account.name,
                    downstream.path()
                )));
            }
        }
        Endpoint::MinimaxVideoQuery | Endpoint::MinimaxFileRetrieve => {
            if caps.has_minimax_video() && !rejected.contains(&downstream) {
                out.push(Choice::native(downstream, Fidelity::Lossless));
            } else {
                return Err(Unsupported::new(format!(
                    "账号「{}」未声明 /{} 所需的 MiniMax 视频能力（minimax_video）",
                    account.name,
                    downstream.path()
                )));
            }
        }
        _ => {
            return Err(Unsupported::new(format!(
                "账号「{}」没有可用于 /{} 的媒体端点",
                account.name,
                downstream.path()
            )));
        }
    }
    out.truncate(MAX_ENDPOINTS_PER_TARGET);
    Ok(out)
}

/// 一个端点候选在 §14.3 里的档位。数字小的先试。
///
/// 抽成独立函数是为了让"档位"这件事可以被单独测试：排序规则散在循环里时，
/// 只能靠构造整个账号来间接验证，很难说清哪一档到底有没有生效。
fn tier(
    choice: &Choice,
    account: &Account,
    downstream: Protocol,
    evidence: &Evidence,
    now: Instant,
) -> u8 {
    // 需要降级的端点不参与"已确认支持"的比较：先按无损与否分开，再看证据，
    // 才不会出现"降级但已确认支持"插到"无损但未知"前面（§14.8）。
    if !choice.is_lossless() {
        return 6;
    }
    let supported = evidence.is_supported(&account.id, choice.endpoint, now);
    if choice.endpoint.protocol() == downstream {
        return if supported { 1 } else { 2 };
    }
    if choice.endpoint == Endpoint::native(account.preferred_protocol) {
        return 3;
    }
    if supported { 4 } else { 5 }
}

/// 这次 404/405 是否允许尝试同账号的其他端点。
///
/// 首选端点保持既有错误处理；其余端点可在本次请求内试一次转换。
/// 这个判断不能用于推断整个账号的接口是否存在，也不写跨请求限制。
pub fn may_try_other_endpoint(account: &Account, endpoint: Endpoint, status: u16) -> bool {
    let primary_native = endpoint == Endpoint::native(account.preferred_protocol)
        || matches!(
            (account.preferred_protocol, endpoint),
            (Protocol::Gemini, Endpoint::GeminiStreamGenerateContent)
        );
    !primary_native && matches!(status, 404 | 405)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Limits, Multiplier, MultiplierMode, Protocol};
    use serde_json::json;
    use time::OffsetDateTime;

    fn account(preferred: Protocol, adaptive: bool) -> Account {
        Account {
            id: "acc".into(),
            group_id: Some("g".into()),
            name: "账号A".into(),
            base_url: "https://api.example.com".into(),
            management_url: None,
            preferred_protocol: preferred,
            adaptive_protocol: adaptive,
            media_capabilities: None,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: Multiplier::ONE,
            new_api_user_id: None,
            new_api_group: None,
            limits: Limits::default(),
            allow_private_network: false,
            enabled: true,
            is_backup: false,
            hide_original: false,
            auto_sync: false,
            model_synced_at: None,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn plain() -> serde_json::Value {
        json!({"model": "m", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]})
    }

    #[test]
    fn the_native_endpoint_comes_first_even_when_it_is_not_preferred() {
        let body = plain();
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        let picked = choices(
            &account(Protocol::OpenAiChat, true),
            Endpoint::Messages,
            &translation,
            &Evidence::new(),
            true,
            Instant::now(),
            &[],
        )
        .unwrap();

        // 同协议端点本次尚未拒绝时就是最优解，不必再为备胎做一次转换。
        assert_eq!(
            picked,
            vec![Choice::native(Endpoint::Messages, Fidelity::Lossless)]
        );
    }

    #[test]
    fn the_converted_endpoint_appears_once_the_native_one_is_ruled_out() {
        let body = plain();
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        let evidence = Evidence::new();
        let now = Instant::now();
        let rejected = [Endpoint::Messages];

        let picked = choices(
            &account(Protocol::OpenAiChat, true),
            Endpoint::Messages,
            &translation,
            &evidence,
            true,
            now,
            &rejected,
        )
        .unwrap();
        assert_eq!(picked[0].endpoint, Endpoint::ChatCompletions, "改走转换");
        assert!(
            picked.iter().all(|c| c.endpoint != Endpoint::Messages),
            "本次请求拒绝的端点不再重复尝试"
        );
    }

    #[test]
    fn turning_off_adaptive_protocol_pins_the_preferred_endpoint() {
        let body = plain();
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        let picked = choices(
            &account(Protocol::OpenAiChat, false),
            Endpoint::Messages,
            &translation,
            &Evidence::new(),
            true,
            Instant::now(),
            &[],
        )
        .unwrap();
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].endpoint, Endpoint::ChatCompletions);
    }

    #[test]
    fn degraded_endpoints_sort_last_and_vanish_when_the_group_forbids_them() {
        // 带签名思考历史的 Anthropic 请求：转到 Chat 必然丢思考。
        let body = json!({
            "model": "m", "max_tokens": 16,
            "messages": [{"role": "assistant", "content": [
                {"type": "thinking", "thinking": "推理", "signature": "sig"},
                {"type": "text", "text": "答案"}
            ]}]
        });
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        let evidence = Evidence::new();
        let now = Instant::now();
        // 首选 Responses 的账号：原生 Messages 无损，Chat 与 Responses 都要降级。
        let account = account(Protocol::OpenAiResponses, true);

        let picked = choices(
            &account,
            Endpoint::Messages,
            &translation,
            &evidence,
            true,
            now,
            &[],
        )
        .unwrap();
        assert_eq!(picked[0].endpoint, Endpoint::Messages);
        assert!(picked[0].is_lossless(), "无损端点必须排在最前");

        // 本次原生端点被拒绝：只剩需要降级的端点，仍然可用但被标记。
        let rejected = [Endpoint::Messages];
        let picked = choices(
            &account,
            Endpoint::Messages,
            &translation,
            &evidence,
            true,
            now,
            &rejected,
        )
        .unwrap();
        assert!(picked.iter().all(|choice| !choice.is_lossless()));
        assert_eq!(
            picked[0].fidelity,
            Fidelity::Degraded(vec!["thinking".into()])
        );

        // 分组禁止降级：这个目标彻底不合格，绝不静默丢思考（§14.8）。
        let refused = choices(
            &account,
            Endpoint::Messages,
            &translation,
            &evidence,
            false,
            now,
            &rejected,
        );
        assert!(refused.is_err());
    }

    #[test]
    fn count_tokens_is_native_only() {
        let body = json!({"model": "m", "messages": []});
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        let evidence = Evidence::new();
        let now = Instant::now();

        // 首选 Chat 的账号也只能用原生 count_tokens，绝不转换。
        let picked = choices(
            &account(Protocol::OpenAiChat, true),
            Endpoint::CountTokens,
            &translation,
            &evidence,
            true,
            now,
            &[],
        )
        .unwrap();
        assert_eq!(
            picked,
            vec![Choice::native(Endpoint::CountTokens, Fidelity::Lossless)]
        );

        // 本次没有转换端点时返回不支持，而不是估算 Token 数（§15.5）。
        assert!(
            choices(
                &account(Protocol::OpenAiChat, true),
                Endpoint::CountTokens,
                &translation,
                &evidence,
                true,
                now,
                &[Endpoint::CountTokens]
            )
            .is_err()
        );

        // 关掉适配的 Chat 账号根本没有 Anthropic 端点可用，连试都不必试。
        assert!(
            choices(
                &account(Protocol::OpenAiChat, false),
                Endpoint::CountTokens,
                &translation,
                &Evidence::new(),
                true,
                now,
                &[]
            )
            .is_err()
        );
        // 关掉适配的 Anthropic 账号则照常原生转发。
        assert!(
            choices(
                &account(Protocol::AnthropicMessages, false),
                Endpoint::CountTokens,
                &translation,
                &Evidence::new(),
                true,
                now,
                &[]
            )
            .is_ok()
        );
    }

    #[test]
    fn image_endpoints_require_a_plausible_openai_account_and_route_evidence() {
        let body = json!({"model": "m"});
        let translation = Translation::new(Protocol::OpenAiChat, &body);
        let now = Instant::now();

        for endpoint in Endpoint::IMAGES {
            let refused = choices(
                &account(Protocol::AnthropicMessages, false),
                endpoint,
                &translation,
                &Evidence::new(),
                true,
                now,
                &[],
            )
            .unwrap_err();
            assert!(refused.to_string().contains(endpoint.path()));

            let picked = choices(
                &account(Protocol::OpenAiResponses, false),
                endpoint,
                &translation,
                &Evidence::new(),
                true,
                now,
                &[],
            )
            .unwrap();
            assert_eq!(picked[0].endpoint, endpoint);

            let evidence = Evidence::new();
            assert!(
                choices(
                    &account(Protocol::OpenAiResponses, false),
                    endpoint,
                    &translation,
                    &evidence,
                    true,
                    now,
                    &[endpoint]
                )
                .is_err()
            );
        }
    }

    #[test]
    fn an_inexpressible_request_leaves_only_the_native_endpoint() {
        // `n: 3` 无法跨协议表达，但原生 Chat 目标照常透传。
        let body = json!({"model": "m", "messages": [], "n": 3});
        let translation = Translation::new(Protocol::OpenAiChat, &body);
        let picked = choices(
            &account(Protocol::AnthropicMessages, true),
            Endpoint::ChatCompletions,
            &translation,
            &Evidence::new(),
            true,
            Instant::now(),
            &[],
        )
        .unwrap();
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].endpoint, Endpoint::ChatCompletions);
    }

    #[test]
    fn only_speculative_rejections_try_another_endpoint() {
        let account = account(Protocol::OpenAiChat, true);
        // 首选端点上的 404 走正常的换目标流程。
        assert!(!may_try_other_endpoint(
            &account,
            Endpoint::ChatCompletions,
            404
        ));
        assert!(may_try_other_endpoint(&account, Endpoint::Messages, 404));
        assert!(may_try_other_endpoint(&account, Endpoint::Messages, 405));
        // 5xx 与限流仍走各自的故障切换与等待流程。
        assert!(!may_try_other_endpoint(&account, Endpoint::Messages, 500));
        assert!(!may_try_other_endpoint(&account, Endpoint::Messages, 429));
        // 图片端点在 OpenAI 账号上仍属于推测端点（404 触发 unsupported_parameter）。
        assert!(may_try_other_endpoint(
            &account,
            Endpoint::ImagesGenerations,
            404
        ));

        // Gemini 首选账号上，:generateContent 与 :streamGenerateContent 同为主原生端点，
        // 404/405 必须对称走正常上游错误分类，而不是误判为“不支持 /v1beta/models 端点”。
        let gemini = super::tests::account(Protocol::Gemini, true);
        assert!(!may_try_other_endpoint(
            &gemini,
            Endpoint::GeminiGenerateContent,
            404
        ));
        assert!(!may_try_other_endpoint(
            &gemini,
            Endpoint::GeminiStreamGenerateContent,
            404
        ));
        assert!(!may_try_other_endpoint(
            &gemini,
            Endpoint::GeminiStreamGenerateContent,
            405
        ));
        assert!(may_try_other_endpoint(
            &gemini,
            Endpoint::ChatCompletions,
            404
        ));
    }
    /// 五档排序：已确认支持的原生端点最前，其次是能力未知的原生端点，
    /// 然后是账号首选端点，再是已确认支持的其他端点，降级端点永远最后（§14.3）。
    #[test]
    fn the_five_tiers_order_endpoints_by_confirmed_support() {
        let account = account(Protocol::OpenAiChat, true);
        let downstream = Protocol::AnthropicMessages;
        let now = Instant::now();
        let evidence = Evidence::new();
        let choice = |endpoint| Choice::native(endpoint, Fidelity::Lossless);

        // 没有任何证据时：
        //  - 与下游同协议的 messages 落在第 2 档（未知）
        //  - 账号首选 chat_completions 落在第 3 档
        //  - 剩下的推测端点落在第 5 档
        let messages = choice(Endpoint::Messages);
        let chat = choice(Endpoint::ChatCompletions);
        let responses = choice(Endpoint::Responses);
        assert_eq!(tier(&messages, &account, downstream, &evidence, now), 2);
        assert_eq!(tier(&chat, &account, downstream, &evidence, now), 3);
        assert_eq!(tier(&responses, &account, downstream, &evidence, now), 5);

        // messages 成功过一次之后升到第 1 档。
        evidence.note_supported(&account.id, Endpoint::Messages, now);
        assert_eq!(tier(&messages, &account, downstream, &evidence, now), 1);

        // responses 成功过一次之后从第 5 档升到第 4 档——但仍排在首选端点之后，
        // 因为首选端点是管理员显式选的（第 3 档）。
        evidence.note_supported(&account.id, Endpoint::Responses, now);
        assert_eq!(tier(&responses, &account, downstream, &evidence, now), 4);
    }

    /// 降级端点永远排在无损端点之后，哪怕它已经被证实支持（§14.8）。
    #[test]
    fn a_degraded_endpoint_never_outranks_a_lossless_one() {
        let account = account(Protocol::OpenAiChat, true);
        let now = Instant::now();
        let evidence = Evidence::new();
        evidence.note_supported(&account.id, Endpoint::Responses, now);

        let degraded = Choice::native(
            Endpoint::Responses,
            Fidelity::Degraded(vec!["thinking".to_string()]),
        );
        let lossless_unknown = Choice::native(Endpoint::Messages, Fidelity::Lossless);
        let degraded_tier = tier(
            &degraded,
            &account,
            Protocol::AnthropicMessages,
            &evidence,
            now,
        );
        let lossless_tier = tier(
            &lossless_unknown,
            &account,
            Protocol::AnthropicMessages,
            &evidence,
            now,
        );
        assert!(
            degraded_tier > lossless_tier,
            "降级端点（{degraded_tier}）必须排在无损端点（{lossless_tier}）之后"
        );
    }

    /// 证据过期后退回"能力未知"，不能一直享受第 1 档（§16.7）。
    #[test]
    fn support_evidence_expires_back_to_unknown() {
        let account = account(Protocol::OpenAiChat, true);
        let now = Instant::now();
        let evidence = Evidence::new();
        evidence.note_supported(&account.id, Endpoint::Messages, now);
        let choice = Choice::native(Endpoint::Messages, Fidelity::Lossless);
        assert_eq!(
            tier(
                &choice,
                &account,
                Protocol::AnthropicMessages,
                &evidence,
                now
            ),
            1
        );
        let later = now + crate::upstream::evidence::TTL + std::time::Duration::from_secs(1);
        assert_eq!(
            tier(
                &choice,
                &account,
                Protocol::AnthropicMessages,
                &evidence,
                later
            ),
            2,
            "过期后退回未知档"
        );
    }

    #[test]
    fn media_capabilities_route_and_adapt_accurately() {
        use crate::domain::{MediaCapabilities, MediaCapability};

        let body = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
        let translation = Translation::new(Protocol::OpenAiChat, &body);
        let evidence = Evidence::new();
        let now = Instant::now();

        // 1. 仅声明 chat_images：/v1/images/generations 与 /edits 直接适配到 ChatCompletions。
        let mut chat_img_acct = account(Protocol::OpenAiChat, true);
        chat_img_acct.media_capabilities =
            Some(MediaCapabilities::from_iter([MediaCapability::ChatImages]));
        let picked = choices(
            &chat_img_acct,
            Endpoint::ImagesGenerations,
            &translation,
            &evidence,
            true,
            now,
            &[],
        )
        .unwrap();
        assert_eq!(
            picked,
            vec![Choice::adapted(
                Endpoint::ChatCompletions,
                MediaAdapter::ImagesToChat
            )]
        );
        // 未声明视频能力：视频端点明确拒绝，绝不误打 404。
        assert!(
            choices(
                &chat_img_acct,
                Endpoint::VideosCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .is_err()
        );

        // 2. 同时声明 native_images + chat_images：原生优先，原生被拒后回退到 ChatCompletions 适配。
        let mut dual_img_acct = account(Protocol::OpenAiChat, true);
        dual_img_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::NativeImages,
            MediaCapability::ChatImages,
        ]));
        let picked = choices(
            &dual_img_acct,
            Endpoint::ImagesGenerations,
            &translation,
            &evidence,
            true,
            now,
            &[],
        )
        .unwrap();
        assert_eq!(picked.len(), 2);
        assert_eq!(
            picked[0],
            Choice::native(Endpoint::ImagesGenerations, Fidelity::Lossless)
        );
        assert_eq!(
            picked[1],
            Choice::adapted(Endpoint::ChatCompletions, MediaAdapter::ImagesToChat)
        );
        let fallback = choices(
            &dual_img_acct,
            Endpoint::ImagesGenerations,
            &translation,
            &evidence,
            true,
            now,
            &[Endpoint::ImagesGenerations],
        )
        .unwrap();
        assert_eq!(
            fallback,
            vec![Choice::adapted(
                Endpoint::ChatCompletions,
                MediaAdapter::ImagesToChat
            )]
        );

        // 3. 目标级覆盖 chat_to_images：仅该模型将 /v1/chat/completions 适配到 /v1/images/generations。
        let normal_acct = account(Protocol::OpenAiChat, true);
        let target_override = MediaCapabilities::from_iter([
            MediaCapability::NativeImages,
            MediaCapability::ChatToImages,
        ]);
        let picked = choices_with_media(
            &normal_acct,
            Some(&target_override),
            Endpoint::ChatCompletions,
            &translation,
            &evidence,
            true,
            now,
            &[],
        )
        .unwrap();
        assert_eq!(
            picked,
            vec![Choice::adapted(
                Endpoint::ImagesGenerations,
                MediaAdapter::ChatToImages
            )]
        );

        // 4. ark_video_tasks 账号：Ark 原生、OpenAI Videos 经适配可达、MiniMax 明确拒绝。
        let mut ark_acct = account(Protocol::OpenAiChat, true);
        ark_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::ArkVideoTasks,
        ]));
        assert_eq!(
            choices(
                &ark_acct,
                Endpoint::ArkVideoTasksCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::native(
                Endpoint::ArkVideoTasksCreate,
                Fidelity::Lossless
            )]
        );
        assert_eq!(
            choices(
                &ark_acct,
                Endpoint::VideosCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::ArkVideoTasksCreate,
                MediaAdapter::OpenAiVideosToArk
            )]
        );
        assert!(
            choices(
                &ark_acct,
                Endpoint::MinimaxVideoCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .is_err()
        );

        // 5. openai_videos 账号：OpenAI Videos 原生、Ark / MiniMax / Gemini Veo 经适配可达。
        let mut oai_vid_acct = account(Protocol::OpenAiChat, true);
        oai_vid_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::OpenAiVideos,
        ]));
        assert_eq!(
            choices(
                &oai_vid_acct,
                Endpoint::ArkVideoTasksCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::VideosCreate,
                MediaAdapter::ArkVideosToOpenAi
            )]
        );
        assert_eq!(
            choices(
                &oai_vid_acct,
                Endpoint::MinimaxVideoCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::VideosCreate,
                MediaAdapter::MinimaxToOpenAiVideos
            )]
        );
        assert_eq!(
            choices(
                &oai_vid_acct,
                Endpoint::GeminiPredictLongRunning,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::VideosCreate,
                MediaAdapter::GeminiVeoToOpenAiVideos
            )]
        );

        // 5b. minimax_video 账号：MiniMax 原生、OpenAI Videos 经适配可达、Ark 拒绝。
        let mut mm_acct = account(Protocol::OpenAiChat, true);
        mm_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::MinimaxVideo,
        ]));
        assert_eq!(
            choices(
                &mm_acct,
                Endpoint::MinimaxVideoCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::native(
                Endpoint::MinimaxVideoCreate,
                Fidelity::Lossless
            )]
        );
        assert_eq!(
            choices(
                &mm_acct,
                Endpoint::VideosCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::MinimaxVideoCreate,
                MediaAdapter::OpenAiVideosToMinimax
            )]
        );
        assert!(
            choices(
                &mm_acct,
                Endpoint::ArkVideoTasksCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .is_err()
        );

        // 5c. gemini_veo 账号：Veo 原生、OpenAI Videos 经适配可达、Ark/MiniMax 拒绝；
        //     与 openai_videos 同开时原生优先且受 MAX_ENDPOINTS_PER_TARGET 限制。
        let mut veo_acct = account(Protocol::Gemini, false);
        veo_acct.media_capabilities =
            Some(MediaCapabilities::from_iter([MediaCapability::GeminiVeo]));
        assert_eq!(
            choices(
                &veo_acct,
                Endpoint::GeminiPredictLongRunning,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::native(
                Endpoint::GeminiPredictLongRunning,
                Fidelity::Lossless
            )]
        );
        assert_eq!(
            choices(
                &veo_acct,
                Endpoint::VideosCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::GeminiPredictLongRunning,
                MediaAdapter::OpenAiVideosToGeminiVeo
            )]
        );
        assert!(
            choices(
                &veo_acct,
                Endpoint::MinimaxVideoCreate,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .is_err()
        );
        let mut dual_veo_acct = account(Protocol::Gemini, false);
        dual_veo_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::GeminiVeo,
            MediaCapability::OpenAiVideos,
        ]));
        assert_eq!(
            choices(
                &dual_veo_acct,
                Endpoint::GeminiPredictLongRunning,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![
                Choice::native(Endpoint::GeminiPredictLongRunning, Fidelity::Lossless),
                Choice::adapted(
                    Endpoint::VideosCreate,
                    MediaAdapter::GeminiVeoToOpenAiVideos
                ),
            ]
        );

        // 6. gemini_images 账号：OpenAI Images 经 ImagesToGemini 适配到 Gemini :generateContent；
        //    Gemini 生图请求走原生，普通 Gemini 文本请求同样正常透传。
        let mut gemini_img_acct = account(Protocol::Gemini, false);
        gemini_img_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::GeminiImages,
        ]));
        assert_eq!(
            choices(
                &gemini_img_acct,
                Endpoint::ImagesGenerations,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::GeminiGenerateContent,
                MediaAdapter::ImagesToGemini
            )]
        );
        let gemini_img_body = json!({
            "contents": [{"role": "user", "parts": [{"text": "draw a cat"}]}],
            "generationConfig": {"responseModalities": ["TEXT", "IMAGE"]}
        });
        let gemini_img_trans = Translation::new(Protocol::Gemini, &gemini_img_body);
        assert_eq!(
            choices(
                &gemini_img_acct,
                Endpoint::GeminiGenerateContent,
                &gemini_img_trans,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::native(
                Endpoint::GeminiGenerateContent,
                Fidelity::Lossless
            )]
        );

        // 7. gemini_imagen 账号：OpenAI Images generations 适配到 :predict，edits 拒绝。
        let mut imagen_acct = account(Protocol::Gemini, false);
        imagen_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::GeminiImagen,
        ]));
        assert_eq!(
            choices(
                &imagen_acct,
                Endpoint::ImagesGenerations,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::GeminiPredict,
                MediaAdapter::ImagesToGeminiImagen
            )]
        );
        assert!(
            choices(
                &imagen_acct,
                Endpoint::ImagesEdits,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .is_err()
        );

        // 8. OpenAI-only native_images 账号承接下游 Gemini 生图与 Imagen :predict，
        //    但不劫持普通 Gemini 文本对话请求。
        let mut oai_img_acct = account(Protocol::OpenAiChat, false);
        oai_img_acct.media_capabilities = Some(MediaCapabilities::from_iter([
            MediaCapability::NativeImages,
        ]));
        assert_eq!(
            choices(
                &oai_img_acct,
                Endpoint::GeminiGenerateContent,
                &gemini_img_trans,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::ImagesGenerations,
                MediaAdapter::GeminiToImages
            )]
        );
        assert_eq!(
            choices(
                &oai_img_acct,
                Endpoint::GeminiPredict,
                &gemini_img_trans,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::ImagesGenerations,
                MediaAdapter::GeminiImagenToImages
            )]
        );
        let gemini_text_body = json!({
            "contents": [{"role": "user", "parts": [{"text": "hello"}]}]
        });
        let gemini_text_trans = Translation::new(Protocol::Gemini, &gemini_text_body);
        assert!(
            choices(
                &oai_img_acct,
                Endpoint::GeminiGenerateContent,
                &gemini_text_trans,
                &evidence,
                true,
                now,
                &[],
            )
            .is_err()
        );

        // 9. chat_to_images + gemini_images 组合：Chat 适配到 ChatToGeminiImages，
        //    且不会误报支持原生 OpenAI /v1/images/generations。
        let chat_gemini_caps = MediaCapabilities::from_iter([
            MediaCapability::GeminiImages,
            MediaCapability::ChatToImages,
        ]);
        assert!(!chat_gemini_caps.has_native_images());
        assert_eq!(
            choices_with_media(
                &gemini_img_acct,
                Some(&chat_gemini_caps),
                Endpoint::ChatCompletions,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::GeminiGenerateContent,
                MediaAdapter::ChatToGeminiImages
            )]
        );
        assert_eq!(
            choices_with_media(
                &gemini_img_acct,
                Some(&chat_gemini_caps),
                Endpoint::ImagesGenerations,
                &translation,
                &evidence,
                true,
                now,
                &[],
            )
            .unwrap(),
            vec![Choice::adapted(
                Endpoint::GeminiGenerateContent,
                MediaAdapter::ImagesToGemini
            )]
        );
    }
}
