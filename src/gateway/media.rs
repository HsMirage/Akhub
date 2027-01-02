//! 生图与生视频跨协议适配、参数规范化与安全 `b64_json` 回填。
//!
//! 覆盖五个核心能力：
//! 1. 生图请求参数与参考图别名规范化（`image` / `images` / `reference_images` / `input_image`、
//!    `size` ↔ `resolution` + `aspect_ratio`）以及 `response_format = "b64_json"` 时的安全拉取回填；
//! 2. `POST /v1/images/*` → 上游 `POST /v1/chat/completions`（`ImagesToChat`）：将提示词与
//!    参考图/multipart 上传转换为对话请求，从 JSON 或 SSE 文本中提取图片 URL / `data:` URI；
//! 3. `POST /v1/chat/completions` → 上游 `POST /v1/images/generations`（`ChatToImages`）：针对
//!    显式配置模型抽取提示词与参考图发起生图，再包装为标准 Chat 非流式 JSON 或 SSE 流；
//! 4. OpenAI `/v1/videos*` ↔ 火山方舟 Ark `/api/v3/contents/generations/tasks*` 双向适配：
//!    参数映射、multipart ↔ JSON URL/Base64 多模态输入转换、任务状态翻译与内容下载元数据；
//! 5. Gemini 生图跨协议双向适配：OpenAI Images / Chat ↔ Gemini `:generateContent`（Nano Banana 等）
//!    与 Gemini Imagen `:predict`，含参考图 `inlineData` 转换、`imageConfig` 参数映射、
//!    非思考图片提取以及安全 `b64_json` 回填。

use std::time::Duration;

use base64::Engine as _;
use futures::StreamExt as _;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::app::SharedState;
use crate::gateway::multipart::MultipartBody;
use crate::security::url_guard;

/// 安全拉取远程图片/参考媒体时的单文件体积上限（20 MiB）。
pub const MAX_MEDIA_FETCH_BYTES: usize = 20 * 1024 * 1024;

/// 远程媒体下载的单次超时上限。
const MEDIA_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// 远程媒体下载允许的最大 3xx 重定向跳数（每跳独立执行 SSRF 校验）。
const MAX_MEDIA_REDIRECTS: usize = 3;

/// 跨协议媒体适配器构造的上游请求负载。
#[derive(Debug, Clone)]
pub enum AdaptedUpstreamPayload {
    Json(Value),
    Multipart { content_type: String, body: Vec<u8> },
}

/// 异步生图任务定位记录的附加元数据（写入 `upstream_resources.meta_json`）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImageTaskMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_format: Option<String>,
    /// 当 `/v1/images/*/async` 经 `ImagesToChat` 同步完成时保存完整任务结果，
    /// 供后续 `GET /v1/images/tasks/{id}` 直接返回，避免向不支持该路径的上游打 404。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synthetic_result: Option<Value>,
}

/// 跨协议视频任务定位记录的附加元数据（写入 `upstream_resources.meta_json`）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VideoResourceMeta {
    /// `"openai_videos_to_ark"`、`"ark_videos_to_openai"`、`"openai_videos_to_minimax"`、
    /// `"minimax_videos_to_openai"`、`"openai_videos_to_gemini_veo"` 或 `"gemini_veo_to_openai_videos"`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_adapter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seconds: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ratio: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_frame_url: Option<String>,
    /// MiniMax 视频任务完成后的 `file_id` 缓存。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    /// 上游 Gemini Veo LRO 资源名（如 `models/veo-3-real/operations/op-123`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_name: Option<String>,
    /// 通过 `gemini_veo_to_openai_videos` 创建的上游 OpenAI 视频 ID。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_video_id: Option<String>,
}

impl VideoResourceMeta {
    pub const ADAPTER_OPENAI_TO_ARK: &'static str = "openai_videos_to_ark";
    pub const ADAPTER_ARK_TO_OPENAI: &'static str = "ark_videos_to_openai";
    pub const ADAPTER_OPENAI_TO_MINIMAX: &'static str = "openai_videos_to_minimax";
    pub const ADAPTER_MINIMAX_TO_OPENAI: &'static str = "minimax_videos_to_openai";
    pub const ADAPTER_OPENAI_TO_GEMINI_VEO: &'static str = "openai_videos_to_gemini_veo";
    pub const ADAPTER_GEMINI_VEO_TO_OPENAI: &'static str = "gemini_veo_to_openai_videos";

    pub fn parse(raw: Option<&str>) -> Option<Self> {
        raw.and_then(|s| serde_json::from_str::<Self>(s).ok())
    }

    pub fn to_json_string(&self) -> Option<String> {
        serde_json::to_string(self).ok()
    }
}

/// 从 Chat 响应中提取出的单张图片。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtractedImage {
    Url(String),
    Base64 { b64: String, mime: Option<String> },
}

// =============================================================================
// 1. 生图参数规范化 & 安全 b64_json 回填
// =============================================================================

/// 判断客户端是否显式请求了 `response_format = "b64_json"`。
pub fn client_wants_b64_json(body: &Value, raw: Option<&MultipartBody>) -> bool {
    if body
        .get("response_format")
        .and_then(Value::as_str)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("b64_json"))
    {
        return true;
    }
    raw.and_then(|r| r.summary.response_format.as_deref())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("b64_json"))
}

/// 规范化生图 JSON 请求体中的参考图别名与清晰度/画幅参数。
///
/// - 若存在 `reference_images` / `input_image` / `input_images` 且未提供标准 `image`，
///   将其归一到 `image` 字段（单张为字符串、多张为数组），并移除非标准别名键；
/// - 若缺少 `size` 但提供了 `aspect_ratio` 和/或 `resolution`（如 `1K`/`2K`/`4K`/`720p`/`1080p`），
///   自动换算并补齐标准 `WxH` 格式的 `size`。
pub fn normalize_image_request(body: &mut Value) {
    let Some(obj) = body.as_object_mut() else {
        return;
    };

    // 1. 参考图字段别名归一化（仅当标准 `image` 与 `images` 均不存在时归一非标准别名，
    // 保留已有标准 `image` 逐字节透传）。
    if !obj.contains_key("image") && !obj.contains_key("images") {
        let mut refs = Vec::new();
        for key in ["reference_images", "input_images", "input_image"] {
            if let Some(val) = obj.remove(key) {
                collect_image_refs(&val, &mut refs);
            }
        }
        if refs.len() == 1 {
            obj.insert("image".into(), Value::String(refs.remove(0)));
        } else if refs.len() > 1 {
            obj.insert(
                "image".into(),
                Value::Array(refs.into_iter().map(Value::String).collect()),
            );
        }
    }

    // 2. 清晰度/画幅字段归一化：当 `size` 缺失（或仅为 `1K`/`2K`/`4K` 档位）且存在
    // `aspect_ratio` / `resolution` 时，换算标准 `WxH`。
    let raw_size = obj
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let aspect_ratio = obj
        .get("aspect_ratio")
        .or_else(|| obj.get("ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let resolution = obj
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let size_is_tier_only = raw_size.as_deref().is_some_and(is_resolution_tier);
    if (raw_size.is_none() || size_is_tier_only) && (aspect_ratio.is_some() || resolution.is_some())
    {
        let res = resolution.as_deref().or(if size_is_tier_only {
            raw_size.as_deref()
        } else {
            None
        });
        if let Some(computed) = image_size_from_aspect_and_resolution(aspect_ratio.as_deref(), res)
        {
            obj.insert("size".into(), Value::String(computed));
        }
    }
}

fn is_resolution_tier(s: &str) -> bool {
    matches!(
        s.to_ascii_lowercase().as_str(),
        "1k" | "1.5k" | "2k" | "4k" | "480p" | "720p" | "1080p"
    )
}

/// 根据 `aspect_ratio` 与 `resolution` 推导标准图片 `WxH` 尺寸。
pub fn image_size_from_aspect_and_resolution(
    aspect_ratio: Option<&str>,
    resolution: Option<&str>,
) -> Option<String> {
    let ratio = aspect_ratio.map(str::trim).unwrap_or("1:1");
    let tier = resolution
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "1k".to_string());
    let out = match (tier.as_str(), ratio) {
        ("4k", "1:1") => "4096x4096",
        ("4k", "16:9") => "3840x2160",
        ("4k", "9:16") => "2160x3840",
        ("4k", "4:3") => "4096x3072",
        ("4k", "3:4") => "3072x4096",
        ("4k", "3:2") => "4096x2730",
        ("4k", "2:3") => "2730x4096",
        ("2k", "1:1") => "2048x2048",
        ("2k", "16:9") => "2560x1440",
        ("2k", "9:16") => "1440x2560",
        ("2k", "4:3") => "2304x1728",
        ("2k", "3:4") => "1728x2304",
        ("2k", "3:2") => "2496x1664",
        ("2k", "2:3") => "1664x2496",
        ("2k", "21:9") => "3072x1280",
        ("1.5k", "1:1") => "1536x1536",
        ("1.5k", "16:9") => "1600x900",
        ("1.5k", "9:16") => "900x1600",
        ("1.5k", "4:3") => "1600x1200",
        ("1.5k", "3:4") => "1200x1600",
        ("1.5k", "3:2") => "1536x1024",
        ("1.5k", "2:3") => "1024x1536",
        ("1.5k", "21:9") => "1680x720",
        ("1080p", "16:9") => "1920x1080",
        ("1080p", "9:16") => "1080x1920",
        ("1080p", "1:1") => "1080x1080",
        ("1080p", "4:3") => "1440x1080",
        ("1080p", "3:4") => "1080x1440",
        ("720p", "16:9") => "1280x720",
        ("720p", "9:16") => "720x1280",
        ("720p", "1:1") => "720x720",
        ("480p", "16:9") => "854x480",
        ("480p", "9:16") => "480x854",
        ("480p", "1:1") => "480x480",
        (_, "1:1") => "1024x1024",
        (_, "16:9") => "1344x768",
        (_, "9:16") => "768x1344",
        (_, "4:3") => "1152x896",
        (_, "3:4") => "896x1152",
        (_, "3:2") => "1248x832",
        (_, "2:3") => "832x1248",
        (_, "21:9") => "1536x640",
        _ => return None,
    };
    Some(out.to_string())
}

/// 当客户端请求 `response_format = "b64_json"` 而上游仅返回 `data[].url` 时，
/// 执行带 SSRF 校验、重定向复查与体积上限保护的安全下载，并将结果回填至 `b64_json`。
pub async fn backfill_b64_json(
    state: &SharedState,
    allow_private: bool,
    response: &mut Value,
    max_bytes: usize,
) -> Result<bool, String> {
    let mut modified = false;
    // 既支持标准 `{"data": [...]}`，也支持完成态异步任务 `{"result": {"data": [...]}}`。
    if let Some(data) = response.get_mut("data").and_then(Value::as_array_mut) {
        if backfill_image_data_array(state, allow_private, data, max_bytes).await? {
            modified = true;
        }
    } else if let Some(data) = response
        .get_mut("result")
        .and_then(|r| r.get_mut("data"))
        .and_then(Value::as_array_mut)
        && backfill_image_data_array(state, allow_private, data, max_bytes).await?
    {
        modified = true;
    }
    Ok(modified)
}

async fn backfill_image_data_array(
    state: &SharedState,
    allow_private: bool,
    items: &mut [Value],
    max_bytes: usize,
) -> Result<bool, String> {
    let mut modified = false;
    for item in items.iter_mut() {
        let Some(obj) = item.as_object_mut() else {
            continue;
        };
        let has_b64 = obj
            .get("b64_json")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if has_b64 {
            continue;
        }
        let Some(raw_url) = obj
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
        else {
            continue;
        };

        if let Some((_, b64)) = parse_data_uri_base64(&raw_url) {
            obj.insert("b64_json".into(), Value::String(b64));
            obj.remove("url");
            modified = true;
            continue;
        }

        let (bytes, _mime) =
            fetch_remote_media_safely(state, &raw_url, allow_private, max_bytes).await?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        obj.insert("b64_json".into(), Value::String(encoded));
        obj.remove("url");
        modified = true;
    }
    Ok(modified)
}

/// 安全下载远程图片/媒体：强制 http/https、禁止内嵌凭据、逐跳 SSRF 校验、不带任何上游鉴权头、
/// 严格执行单文件体积上限与请求超时。
pub async fn fetch_remote_media_safely(
    state: &SharedState,
    raw_url: &str,
    allow_private: bool,
    max_bytes: usize,
) -> Result<(Vec<u8>, Option<String>), String> {
    let mut current = Url::parse(raw_url.trim()).map_err(|_| "图片地址格式非法".to_string())?;
    for hop in 0..=MAX_MEDIA_REDIRECTS {
        validate_media_url(&current)?;
        url_guard::assert_resolvable(&current, allow_private)
            .await
            .map_err(|e| format!("图片地址被安全策略拒绝：{e}"))?;

        let response = state
            .upstream
            .http_for(allow_private)
            .get(current.clone())
            .timeout(MEDIA_FETCH_TIMEOUT)
            .send()
            .await
            .map_err(|e| format!("下载远程媒体失败：{e}"))?;

        let status = response.status();
        if status.is_redirection() {
            if hop >= MAX_MEDIA_REDIRECTS {
                return Err("下载远程媒体重定向次数过多".to_string());
            }
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "远程媒体重定向缺少 Location 头".to_string())?;
            current = current
                .join(location)
                .map_err(|_| "远程媒体重定向地址非法".to_string())?;
            continue;
        }

        if !status.is_success() {
            return Err(format!("下载远程媒体返回 HTTP {}", status.as_u16()));
        }

        if let Some(content_length) = response.content_length()
            && content_length as usize > max_bytes
        {
            return Err(format!("远程媒体体积超过上限 {max_bytes} 字节"));
        }

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());

        let mut buf = Vec::new();
        let mut stream = response.bytes_stream();
        let read_res = tokio::time::timeout(MEDIA_FETCH_TIMEOUT, async {
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|e| format!("读取远程媒体正文失败：{e}"))?;
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    return Err(format!("远程媒体体积超过上限 {max_bytes} 字节"));
                }
                buf.extend_from_slice(&chunk);
            }
            Ok::<(), String>(())
        })
        .await;
        match read_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(_) => return Err("读取远程媒体正文超时".to_string()),
        }
        if buf.is_empty() {
            return Err("远程媒体正文为空".to_string());
        }
        return Ok((buf, content_type));
    }
    Err("下载远程媒体重定向次数过多".to_string())
}

fn validate_media_url(url: &Url) -> Result<(), String> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!("不支持的媒体 URL 协议：{}", url.scheme()));
    }
    if url.host_str().is_none() {
        return Err("媒体 URL 缺少主机名".to_string());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("媒体 URL 不允许内嵌凭据".to_string());
    }
    Ok(())
}

// =============================================================================
// 2. 生图 → 对话适配（ImagesToChat）
// =============================================================================

/// 将 OpenAI Images 请求（JSON 或 multipart）转换为上游 `POST /v1/chat/completions` 请求体。
pub async fn build_chat_image_request(
    body: &Value,
    raw: Option<&MultipartBody>,
    upstream_model: &str,
) -> Result<Value, String> {
    let mut prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let mut refs: Vec<String> = Vec::new();
    for key in [
        "image",
        "images",
        "reference_images",
        "input_image",
        "input_images",
        "mask",
    ] {
        if let Some(val) = body.get(key) {
            collect_image_refs(val, &mut refs);
        }
    }
    let mut n = body.get("n").and_then(Value::as_u64);

    if let Some(mp) = raw {
        let parts = mp
            .extract_parts(MAX_MEDIA_FETCH_BYTES.saturating_mul(2))
            .await
            .map_err(|e| format!("解析 multipart 生图请求失败：{e}"))?;
        for part in parts {
            let field = part.name.trim_end_matches("[]");
            if part.is_file() {
                if matches!(
                    field,
                    "image" | "images" | "reference_images" | "input_image" | "mask"
                ) && !part.data.is_empty()
                {
                    let mime = part
                        .content_type
                        .as_deref()
                        .filter(|ct| ct.starts_with("image/"))
                        .unwrap_or_else(|| sniff_media_mime(&part.data, "image/png"));
                    let b64 = base64::engine::general_purpose::STANDARD.encode(&part.data);
                    refs.push(format!("data:{mime};base64,{b64}"));
                }
            } else if let Some(text) = part.text() {
                let trimmed = text.trim();
                match field {
                    "prompt" if prompt.is_empty() && !trimmed.is_empty() => {
                        prompt = trimmed.to_string();
                    }
                    "n" if n.is_none() => {
                        n = trimmed.parse::<u64>().ok();
                    }
                    "image" | "images" | "reference_images" | "input_image"
                        if !trimmed.is_empty() =>
                    {
                        refs.push(trimmed.to_string());
                    }
                    _ => {}
                }
            }
        }
    }

    if prompt.is_empty() && refs.is_empty() {
        return Err("生图请求缺少 prompt 或参考图".to_string());
    }
    if prompt.is_empty() {
        prompt = "Generate an image based on the provided reference image.".to_string();
    }

    let content = if refs.is_empty() {
        Value::String(prompt)
    } else {
        let mut parts = Vec::with_capacity(refs.len() + 1);
        parts.push(json!({"type": "text", "text": prompt}));
        for url in refs {
            parts.push(json!({
                "type": "image_url",
                "image_url": { "url": url }
            }));
        }
        Value::Array(parts)
    };

    let mut chat = Map::new();
    chat.insert("model".into(), Value::String(upstream_model.to_string()));
    chat.insert(
        "messages".into(),
        json!([{"role": "user", "content": content}]),
    );
    chat.insert("stream".into(), Value::Bool(false));
    if let Some(count) = n.filter(|&c| c > 1) {
        chat.insert("n".into(), Value::Number(count.into()));
    }
    Ok(Value::Object(chat))
}

/// 从非流式 Chat Completions JSON 响应中提取图片 URL 或 `data:` URI。
pub fn extract_images_from_chat_json(chat: &Value) -> Result<Vec<ExtractedImage>, String> {
    let mut images = Vec::new();
    let Some(choices) = chat.get("choices").and_then(Value::as_array) else {
        return Err("对话生图上游响应缺少 choices 字段".to_string());
    };
    for choice in choices {
        if let Some(message) = choice.get("message") {
            extract_images_from_message_like(message, &mut images);
        }
    }
    dedup_extracted_images(&mut images);
    if images.is_empty() {
        return Err("对话生图上游未返回任何可识别的图片 URL 或 data: URI".to_string());
    }
    Ok(images)
}

/// 从流式 Chat Completions SSE 响应中累计文本/多模态增量并提取图片与用量。
pub fn extract_images_from_chat_sse(
    sse_bytes: &[u8],
) -> Result<(Vec<ExtractedImage>, Option<Value>), String> {
    let text =
        std::str::from_utf8(sse_bytes).map_err(|_| "对话生图流式响应包含非法 UTF-8".to_string())?;
    let mut accumulated_text = String::new();
    let mut images = Vec::new();
    let mut usage: Option<Value> = None;

    for raw_line in text.lines() {
        let line = raw_line.trim();
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = data.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(chunk) = serde_json::from_str::<Value>(payload) else {
            continue;
        };
        if let Some(u) = chunk.get("usage").filter(|v| !v.is_null()) {
            usage = Some(u.clone());
        }
        if let Some(choices) = chunk.get("choices").and_then(Value::as_array) {
            for choice in choices {
                if let Some(delta) = choice.get("delta") {
                    if let Some(s) = delta.get("content").and_then(Value::as_str) {
                        accumulated_text.push_str(s);
                    } else if let Some(arr) = delta.get("content").and_then(Value::as_array) {
                        for part in arr {
                            if let Some(t) = part.get("text").and_then(Value::as_str) {
                                accumulated_text.push_str(t);
                            } else {
                                extract_image_from_part(part, &mut images);
                            }
                        }
                    }
                    if let Some(extra) = delta.get("images").and_then(Value::as_array) {
                        for item in extra {
                            extract_image_from_part(item, &mut images);
                        }
                    }
                }
                if let Some(message) = choice.get("message") {
                    extract_images_from_message_like(message, &mut images);
                }
            }
        }
    }

    if !accumulated_text.is_empty() {
        extract_images_from_text(&accumulated_text, &mut images);
    }
    dedup_extracted_images(&mut images);
    if images.is_empty() {
        return Err("对话生图流式响应中未提取到图片 URL 或 data: URI".to_string());
    }
    Ok((images, usage))
}

/// 将提取到的图片列表组装为标准 OpenAI Images 响应（按需安全回填 `b64_json`，异步端点包装为完成态任务）。
pub async fn build_images_response_from_chat(
    state: &SharedState,
    allow_private: bool,
    images: Vec<ExtractedImage>,
    wants_b64_json: bool,
    usage: Option<Value>,
    is_async_endpoint: bool,
) -> Result<Value, String> {
    let created = crate::storage::now_unix();
    let mut data = Vec::with_capacity(images.len());
    for img in images {
        match img {
            ExtractedImage::Base64 { b64, .. } => {
                data.push(json!({"b64_json": b64}));
            }
            ExtractedImage::Url(url) => {
                data.push(json!({"url": url}));
            }
        }
    }
    let mut payload = json!({
        "created": created,
        "data": data,
    });
    if let Some(u) = usage.filter(|v| !v.is_null()) {
        payload["usage"] = u;
    }
    if wants_b64_json {
        backfill_b64_json(state, allow_private, &mut payload, MAX_MEDIA_FETCH_BYTES).await?;
    }
    if is_async_endpoint {
        let task_id = format!("task_akh_{}", ulid::Ulid::generate());
        return Ok(json!({
            "id": task_id,
            "object": "image.generation.task",
            "status": "completed",
            "created": created,
            "result": payload,
        }));
    }
    Ok(payload)
}

fn extract_images_from_message_like(message: &Value, out: &mut Vec<ExtractedImage>) {
    if let Some(content) = message.get("content") {
        match content {
            Value::String(s) => extract_images_from_text(s, out),
            Value::Array(parts) => {
                for part in parts {
                    extract_image_from_part(part, out);
                }
            }
            _ => {}
        }
    }
    if let Some(extra) = message.get("images").and_then(Value::as_array) {
        for item in extra {
            extract_image_from_part(item, out);
        }
    }
}

fn extract_image_from_part(part: &Value, out: &mut Vec<ExtractedImage>) {
    if let Some(text) = part.get("text").and_then(Value::as_str) {
        extract_images_from_text(text, out);
        return;
    }
    if let Some(b64) = part
        .get("b64_json")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out.push(ExtractedImage::Base64 {
            b64: b64.to_string(),
            mime: None,
        });
        return;
    }
    if let Some(src) = part.get("source")
        && let Some(data) = src
            .get("data")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        let mime = src
            .get("media_type")
            .and_then(Value::as_str)
            .map(str::to_string);
        out.push(ExtractedImage::Base64 {
            b64: data.to_string(),
            mime,
        });
        return;
    }
    let url = part
        .get("image_url")
        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
        .or_else(|| part.get("url").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(url) = url {
        push_image_url_or_data_uri(url, out);
    }
}

/// 从 Markdown / HTML / 裸文本中提取图片 URL 与 `data:image/...;base64,...`。
pub fn extract_images_from_text(text: &str, out: &mut Vec<ExtractedImage>) {
    let before = out.len();

    // 1. Markdown 图片语法：`![alt](url)`
    let bytes = text.as_bytes();
    let mut i = 0;
    while i + 3 < bytes.len() {
        if bytes[i] == b'!'
            && bytes[i + 1] == b'['
            && let Some(close_bracket) = text[i + 2..].find("](")
        {
            let url_start = i + 2 + close_bracket + 2;
            if let Some((raw_target, next_pos)) = scan_markdown_paren_target(text, url_start) {
                let target = trim_markdown_link_target(raw_target);
                if !target.is_empty() {
                    push_image_url_or_data_uri(target, out);
                }
                i = next_pos;
                continue;
            }
        }
        i += 1;
    }

    // 2. HTML `<img ... src="...">`
    let lower = text.to_ascii_lowercase();
    let mut search = 0;
    while let Some(rel) = lower[search..].find("<img") {
        let start = search + rel;
        let Some(end_rel) = text[start..].find('>') else {
            break;
        };
        let tag = &text[start..start + end_rel];
        let tag_lower = &lower[start..start + end_rel];
        if let Some(src_pos) = tag_lower.find("src=") {
            let after = &tag[src_pos + 4..].trim_start();
            let extracted = if let Some(rest) = after.strip_prefix('"') {
                rest.split('"').next()
            } else if let Some(rest) = after.strip_prefix('\'') {
                rest.split('\'').next()
            } else {
                after.split_whitespace().next()
            };
            if let Some(url) = extracted.map(str::trim).filter(|s| !s.is_empty()) {
                push_image_url_or_data_uri(url, out);
            }
        }
        search = start + end_rel + 1;
    }

    // 3. 裸 `data:image/...;base64,...` URI
    let mut pos = 0;
    while let Some(rel) = lower[pos..].find("data:image/") {
        let start = pos + rel;
        let end = text[start..]
            .find(|c: char| c.is_whitespace() || matches!(c, ')' | '"' | '\'' | '<' | '>' | ']'))
            .map_or(text.len(), |r| start + r);
        let candidate = &text[start..end];
        if let Some((mime, b64)) = parse_data_uri_base64(candidate) {
            out.push(ExtractedImage::Base64 { b64, mime });
        }
        pos = end.max(start + 1);
    }

    // 4. 若以上都未命中，扫描裸 http(s) URL（优先图片扩展名，否则兜底任何有效 URL）。
    if out.len() == before {
        let mut urls = Vec::new();
        for token in text.split(|c: char| {
            c.is_whitespace() || matches!(c, '(' | ')' | '"' | '\'' | '<' | '>' | '[' | ']')
        }) {
            let clean = token.trim_end_matches([',', '.', ';', '!', '?']);
            if (clean.starts_with("https://") || clean.starts_with("http://"))
                && Url::parse(clean).is_ok()
            {
                urls.push(clean.to_string());
            }
        }
        let image_ext: Vec<_> = urls
            .iter()
            .filter(|u| looks_like_image_url(u))
            .cloned()
            .collect();
        let chosen = if !image_ext.is_empty() {
            image_ext
        } else {
            urls
        };
        for u in chosen {
            out.push(ExtractedImage::Url(u));
        }
    }
}

fn scan_markdown_paren_target(text: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut idx = start;
    while idx < bytes.len() {
        match bytes[idx] {
            b'(' => depth += 1,
            b')' => {
                if depth == 0 {
                    return Some((&text[start..idx], idx + 1));
                }
                depth -= 1;
            }
            _ => {}
        }
        idx += 1;
    }
    None
}

fn trim_markdown_link_target(raw: &str) -> &str {
    let trimmed = raw.trim();
    let trimmed = trimmed
        .strip_prefix('<')
        .and_then(|s| s.strip_suffix('>'))
        .unwrap_or(trimmed);
    // 去掉可选标题部分：`https://example.com/a.png "title"`
    trimmed
        .split_once(|c: char| c.is_whitespace())
        .map_or(trimmed, |(url, _)| url)
}

fn push_image_url_or_data_uri(raw: &str, out: &mut Vec<ExtractedImage>) {
    let trimmed = raw.trim();
    if let Some((mime, b64)) = parse_data_uri_base64(trimmed) {
        out.push(ExtractedImage::Base64 { b64, mime });
    } else if (trimmed.starts_with("https://") || trimmed.starts_with("http://"))
        && Url::parse(trimmed).is_ok()
    {
        out.push(ExtractedImage::Url(trimmed.to_string()));
    }
}

fn looks_like_image_url(raw: &str) -> bool {
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    let path = url.path().to_ascii_lowercase();
    [".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp", ".avif"]
        .iter()
        .any(|ext| path.ends_with(ext))
}

fn dedup_extracted_images(images: &mut Vec<ExtractedImage>) {
    let mut seen = Vec::with_capacity(images.len());
    images.retain(|item| {
        let key = match item {
            ExtractedImage::Url(u) => format!("u:{u}"),
            ExtractedImage::Base64 { b64, .. } => format!("b:{b64}"),
        };
        if seen.contains(&key) {
            false
        } else {
            seen.push(key);
            true
        }
    });
}

// =============================================================================
// 3. 对话 → 生图适配（ChatToImages）
// =============================================================================

/// 将下游 `POST /v1/chat/completions` 请求转换为上游 `POST /v1/images/generations` 请求体。
pub fn build_images_request_from_chat(
    chat_body: &Value,
    upstream_model: &str,
) -> Result<Value, String> {
    let messages = chat_body
        .get("messages")
        .and_then(Value::as_array)
        .filter(|m| !m.is_empty())
        .ok_or_else(|| "对话生图适配请求缺少 messages 字段".to_string())?;

    let mut prompt_parts: Vec<String> = Vec::new();
    let mut ref_images: Vec<String> = Vec::new();

    // 优先取最后一条 user 消息的文本与参考图；若最后一条没有参考图，再向前扫描用户消息。
    if let Some(last_user) = messages
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
    {
        extract_prompt_and_images_from_chat_message(last_user, &mut prompt_parts, &mut ref_images);
    }
    if ref_images.is_empty() {
        for msg in messages {
            if msg.get("role").and_then(Value::as_str) == Some("user") {
                let mut ignored_text = Vec::new();
                extract_prompt_and_images_from_chat_message(
                    msg,
                    &mut ignored_text,
                    &mut ref_images,
                );
            }
        }
    }
    if prompt_parts.is_empty() {
        for msg in messages {
            extract_prompt_and_images_from_chat_message(msg, &mut prompt_parts, &mut Vec::new());
        }
    }

    let prompt = prompt_parts.join("\n").trim().to_string();
    if prompt.is_empty() {
        return Err("无法从对话 messages 中提取非空生图提示词".to_string());
    }

    let mut req = Map::new();
    req.insert("model".into(), Value::String(upstream_model.to_string()));
    req.insert("prompt".into(), Value::String(prompt));
    if ref_images.len() == 1 {
        req.insert("image".into(), Value::String(ref_images.remove(0)));
    } else if ref_images.len() > 1 {
        req.insert(
            "image".into(),
            Value::Array(ref_images.into_iter().map(Value::String).collect()),
        );
    }
    for field in [
        "n",
        "size",
        "quality",
        "aspect_ratio",
        "resolution",
        "response_format",
        "style",
        "background",
        "output_format",
    ] {
        if let Some(val) = chat_body.get(field).filter(|v| !v.is_null()) {
            req.insert(field.into(), val.clone());
        }
    }

    let mut value = Value::Object(req);
    normalize_image_request(&mut value);
    Ok(value)
}

fn extract_prompt_and_images_from_chat_message(
    msg: &Value,
    prompt_parts: &mut Vec<String>,
    ref_images: &mut Vec<String>,
) {
    let Some(content) = msg.get("content") else {
        return;
    };
    match content {
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                prompt_parts.push(trimmed.to_string());
            }
        }
        Value::Array(parts) => {
            for part in parts {
                let kind = part.get("type").and_then(Value::as_str).unwrap_or("");
                match kind {
                    "text" | "input_text" => {
                        if let Some(t) = part
                            .get("text")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            prompt_parts.push(t.to_string());
                        }
                    }
                    "image_url" | "input_image" | "image" => {
                        let url = part
                            .get("image_url")
                            .and_then(|v| {
                                v.as_str().or_else(|| v.get("url").and_then(Value::as_str))
                            })
                            .or_else(|| part.get("url").and_then(Value::as_str))
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        if let Some(u) = url {
                            ref_images.push(u.to_string());
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

/// 将标准 OpenAI Images 响应包装为非流式 OpenAI Chat Completions 响应。
pub fn build_chat_response_from_images(
    images_json: &Value,
    logical_model: &str,
) -> Result<Value, String> {
    let markdown = format_images_as_markdown(images_json)?;
    let created = images_json
        .get("created")
        .and_then(Value::as_i64)
        .unwrap_or_else(crate::storage::now_unix);
    let mut out = json!({
        "id": format!("chatcmpl-{}", ulid::Ulid::generate()),
        "object": "chat.completion",
        "created": created,
        "model": logical_model,
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": markdown,
            },
            "finish_reason": "stop",
        }],
    });
    if let Some(usage) = map_image_usage_to_chat(images_json.get("usage")) {
        out["usage"] = usage;
    }
    Ok(out)
}

/// 将标准 OpenAI Images 响应包装为流式 OpenAI Chat Completions SSE 字节流。
pub fn build_chat_sse_from_images(
    images_json: &Value,
    logical_model: &str,
    include_usage: bool,
) -> Result<Vec<u8>, String> {
    let markdown = format_images_as_markdown(images_json)?;
    let created = images_json
        .get("created")
        .and_then(Value::as_i64)
        .unwrap_or_else(crate::storage::now_unix);
    let id = format!("chatcmpl-{}", ulid::Ulid::generate());
    let mut out = Vec::new();

    let role_chunk = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": logical_model,
        "choices": [{
            "index": 0,
            "delta": {"role": "assistant", "content": ""},
            "finish_reason": Value::Null,
        }],
    });
    append_sse_data(&mut out, &role_chunk.to_string());

    let content_chunk = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": logical_model,
        "choices": [{
            "index": 0,
            "delta": {"content": markdown},
            "finish_reason": Value::Null,
        }],
    });
    append_sse_data(&mut out, &content_chunk.to_string());

    let stop_chunk = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": logical_model,
        "choices": [{
            "index": 0,
            "delta": {},
            "finish_reason": "stop",
        }],
    });
    append_sse_data(&mut out, &stop_chunk.to_string());

    if include_usage && let Some(usage) = map_image_usage_to_chat(images_json.get("usage")) {
        let usage_chunk = json!({
            "id": id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": logical_model,
            "choices": [],
            "usage": usage,
        });
        append_sse_data(&mut out, &usage_chunk.to_string());
    }
    append_sse_data(&mut out, "[DONE]");
    Ok(out)
}

fn format_images_as_markdown(images_json: &Value) -> Result<String, String> {
    let data = images_json
        .get("data")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
        .ok_or_else(|| "上游生图响应缺少 data 图片列表".to_string())?;
    let mut lines = Vec::with_capacity(data.len());
    for (idx, item) in data.iter().enumerate() {
        let alt = if data.len() == 1 {
            "image".to_string()
        } else {
            format!("image_{}", idx + 1)
        };
        if let Some(url) = item
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            lines.push(format!("![{alt}]({url})"));
        } else if let Some(b64) = item
            .get("b64_json")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mime = sniff_base64_image_mime(b64);
            lines.push(format!("![{alt}](data:{mime};base64,{b64})"));
        }
    }
    if lines.is_empty() {
        return Err("上游生图响应中的图片项缺少 url 与 b64_json".to_string());
    }
    Ok(lines.join("\n\n"))
}

fn map_image_usage_to_chat(usage: Option<&Value>) -> Option<Value> {
    let u = usage?.as_object()?;
    let prompt_tokens = u
        .get("prompt_tokens")
        .or_else(|| u.get("input_tokens"))
        .and_then(Value::as_u64);
    let completion_tokens = u
        .get("completion_tokens")
        .or_else(|| u.get("output_tokens"))
        .and_then(Value::as_u64);
    let total_tokens = u.get("total_tokens").and_then(Value::as_u64).or_else(|| {
        match (prompt_tokens, completion_tokens) {
            (Some(p), Some(c)) => Some(p.saturating_add(c)),
            _ => None,
        }
    });
    if prompt_tokens.is_none() && completion_tokens.is_none() && total_tokens.is_none() {
        return None;
    }
    Some(json!({
        "prompt_tokens": prompt_tokens.unwrap_or(0),
        "completion_tokens": completion_tokens.unwrap_or(0),
        "total_tokens": total_tokens.unwrap_or(0),
    }))
}

fn append_sse_data(out: &mut Vec<u8>, payload: &str) {
    out.extend_from_slice(b"data: ");
    out.extend_from_slice(payload.as_bytes());
    out.extend_from_slice(b"\n\n");
}

// =============================================================================
// 4. OpenAI Videos ↔ Ark Video Tasks 双向适配
// =============================================================================

/// 从 `WxH` 尺寸推导 Ark `resolution`（`480p`/`720p`/`1080p`）与 `ratio`（`16:9` 等）。
pub fn video_size_to_resolution_and_ratio(
    size: &str,
) -> (Option<&'static str>, Option<&'static str>) {
    let normalized = size.trim().to_ascii_lowercase();
    if let Some((w_str, h_str)) = normalized.split_once('x')
        && let (Ok(w), Ok(h)) = (w_str.trim().parse::<u32>(), h_str.trim().parse::<u32>())
        && w > 0
        && h > 0
    {
        let short = w.min(h);
        let resolution = if short <= 540 {
            "480p"
        } else if short <= 800 {
            "720p"
        } else {
            "1080p"
        };
        let aspect = w as f64 / h as f64;
        let candidates: [(&str, f64); 7] = [
            ("21:9", 21.0 / 9.0),
            ("16:9", 16.0 / 9.0),
            ("4:3", 4.0 / 3.0),
            ("1:1", 1.0),
            ("3:4", 3.0 / 4.0),
            ("9:16", 9.0 / 16.0),
            ("9:21", 9.0 / 21.0),
        ];
        let ratio = candidates
            .iter()
            .min_by(|a, b| (a.1 - aspect).abs().total_cmp(&(b.1 - aspect).abs()))
            .map(|(label, _)| *label);
        return (Some(resolution), ratio);
    }
    (None, None)
}

/// 从 Ark `resolution` 与 `ratio` 推导 OpenAI Videos `size`（`WxH`）。
pub fn video_resolution_and_ratio_to_size(
    resolution: Option<&str>,
    ratio: Option<&str>,
) -> Option<String> {
    if resolution.is_none() && ratio.is_none() {
        return None;
    }
    let res = resolution
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "720p".to_string());
    let rat = ratio.map(str::trim).unwrap_or("16:9");
    let size = match (res.as_str(), rat) {
        ("480p", "16:9") => "854x480",
        ("480p", "9:16") => "480x854",
        ("480p", "4:3") => "640x480",
        ("480p", "3:4") => "480x640",
        ("480p", "1:1") => "480x480",
        ("480p", "21:9") => "1120x480",
        ("768p", "16:9") => "1280x768",
        ("768p", "9:16") => "768x1280",
        ("768p", "4:3") => "1024x768",
        ("768p", "3:4") => "768x1024",
        ("768p", "1:1") => "768x768",
        ("768p", "21:9") => "1792x768",
        ("1080p", "16:9") => "1920x1080",
        ("1080p", "9:16") => "1080x1920",
        ("1080p", "4:3") => "1440x1080",
        ("1080p", "3:4") => "1080x1440",
        ("1080p", "1:1") => "1080x1080",
        ("1080p", "21:9") => "2520x1080",
        (_, "9:16") => "720x1280",
        (_, "4:3") => "960x720",
        (_, "3:4") => "720x960",
        (_, "1:1") => "720x720",
        (_, "21:9") => "1680x720",
        _ => "1280x720",
    };
    Some(size.to_string())
}

/// 将下游 OpenAI `POST /v1/videos`（支持 JSON 与 `multipart/form-data`）转换为
/// 上游 Ark `POST /api/v3/contents/generations/tasks` JSON 请求体。
pub async fn build_ark_video_request_from_openai(
    body: &Value,
    raw: Option<&MultipartBody>,
    upstream_model: &str,
) -> Result<(Value, VideoResourceMeta), String> {
    let mut prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let mut duration = parse_i64_or_string(body.get("seconds").or_else(|| body.get("duration")));
    let mut size = body
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut resolution = body
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut ratio = body
        .get("ratio")
        .or_else(|| body.get("aspect_ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut generate_audio =
        parse_bool_or_string(body.get("generate_audio").or_else(|| body.get("audio")));

    // 收集多模态参考输入：(type, url, optional role)
    let mut media_items: Vec<(&'static str, String, Option<&'static str>)> = Vec::new();
    collect_openai_video_json_media(body, &mut media_items);

    if let Some(mp) = raw {
        let parts = mp
            .extract_parts(MAX_MEDIA_FETCH_BYTES.saturating_mul(2))
            .await
            .map_err(|e| format!("解析 multipart 视频请求失败：{e}"))?;
        for part in parts {
            let field = part.name.trim_end_matches("[]");
            if part.is_file() {
                if part.data.is_empty() {
                    continue;
                }
                let ct = part
                    .content_type
                    .as_deref()
                    .filter(|s| !s.eq_ignore_ascii_case("application/octet-stream"))
                    .unwrap_or_else(|| sniff_media_mime(&part.data, "image/png"));
                let b64 = base64::engine::general_purpose::STANDARD.encode(&part.data);
                let data_uri = format!("data:{ct};base64,{b64}");
                match field {
                    "input_reference" => {
                        if ct.starts_with("video/") {
                            media_items.push(("video_url", data_uri, None));
                        } else if ct.starts_with("audio/") {
                            media_items.push(("audio_url", data_uri, None));
                        } else {
                            media_items.push(("image_url", data_uri, Some("first_frame")));
                        }
                    }
                    "first_frame" | "first_frame_image" | "image" | "image_url" => {
                        media_items.push(("image_url", data_uri, Some("first_frame")));
                    }
                    "last_frame" | "last_frame_image" | "end_frame" => {
                        media_items.push(("image_url", data_uri, Some("last_frame")));
                    }
                    "reference_images" | "reference_image" | "images" => {
                        media_items.push(("image_url", data_uri, Some("reference_image")));
                    }
                    "reference_video" | "reference_videos" | "video" | "video_url" => {
                        media_items.push(("video_url", data_uri, None));
                    }
                    "reference_audio" | "audio_url" => {
                        media_items.push(("audio_url", data_uri, None));
                    }
                    _ => {}
                }
            } else if let Some(text) = part.text() {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match field {
                    "prompt" if prompt.is_empty() => prompt = trimmed.to_string(),
                    "seconds" | "duration" if duration.is_none() => {
                        duration = trimmed.parse::<i64>().ok();
                    }
                    "size" if size.is_none() => size = Some(trimmed.to_string()),
                    "resolution" if resolution.is_none() => resolution = Some(trimmed.to_string()),
                    "ratio" | "aspect_ratio" if ratio.is_none() => {
                        ratio = Some(trimmed.to_string());
                    }
                    "generate_audio" | "audio" if generate_audio.is_none() => {
                        generate_audio = parse_str_bool(trimmed);
                    }
                    "input_reference" | "first_frame" | "first_frame_image" | "image"
                    | "image_url" => {
                        media_items.push(("image_url", trimmed.to_string(), Some("first_frame")));
                    }
                    "last_frame" | "last_frame_image" | "end_frame" => {
                        media_items.push(("image_url", trimmed.to_string(), Some("last_frame")));
                    }
                    "reference_images" | "reference_image" | "images" => {
                        media_items.push((
                            "image_url",
                            trimmed.to_string(),
                            Some("reference_image"),
                        ));
                    }
                    "reference_video" | "reference_videos" | "video" | "video_url" => {
                        media_items.push(("video_url", trimmed.to_string(), None));
                    }
                    "reference_audio" | "audio_url" => {
                        media_items.push(("audio_url", trimmed.to_string(), None));
                    }
                    _ => {}
                }
            }
        }
    }

    if let Some(sz) = size.as_deref() {
        let (inferred_res, inferred_rat) = video_size_to_resolution_and_ratio(sz);
        if resolution.is_none() {
            resolution = inferred_res.map(str::to_string);
        }
        if ratio.is_none() {
            ratio = inferred_rat.map(str::to_string);
        }
    }
    if size.is_none() {
        size = video_resolution_and_ratio_to_size(resolution.as_deref(), ratio.as_deref());
    }

    let mut content = Vec::new();
    if !prompt.is_empty() {
        content.push(json!({"type": "text", "text": prompt}));
    }
    for (kind, url, role) in media_items {
        let mut item = Map::new();
        item.insert("type".into(), Value::String(kind.to_string()));
        item.insert(kind.into(), json!({"url": url}));
        if let Some(r) = role {
            item.insert("role".into(), Value::String(r.to_string()));
        }
        content.push(Value::Object(item));
    }
    if content.is_empty() {
        return Err("视频生成请求缺少 prompt 或参考素材".to_string());
    }

    let mut ark = Map::new();
    ark.insert("model".into(), Value::String(upstream_model.to_string()));
    ark.insert("content".into(), Value::Array(content));
    if let Some(d) = duration.filter(|&v| v > 0) {
        ark.insert("duration".into(), Value::Number(d.into()));
    }
    if let Some(ref res) = resolution {
        ark.insert("resolution".into(), Value::String(res.clone()));
    }
    if let Some(ref rat) = ratio {
        ark.insert("ratio".into(), Value::String(rat.clone()));
    }
    if let Some(ga) = generate_audio {
        ark.insert("generate_audio".into(), Value::Bool(ga));
    }
    for passthrough_key in [
        "seed",
        "watermark",
        "camera_fixed",
        "return_last_frame",
        "service_tier",
        "execution_expires_after",
    ] {
        if let Some(val) = body.get(passthrough_key).filter(|v| !v.is_null()) {
            ark.insert(passthrough_key.into(), val.clone());
        }
    }

    let meta = VideoResourceMeta {
        upstream_adapter: Some(VideoResourceMeta::ADAPTER_OPENAI_TO_ARK.to_string()),
        seconds: duration.map(|d| d.to_string()),
        size,
        resolution,
        ratio,
        video_url: None,
        last_frame_url: None,
        file_id: None,
        operation_name: None,
        upstream_video_id: None,
    };
    Ok((Value::Object(ark), meta))
}

fn collect_openai_video_json_media(
    body: &Value,
    out: &mut Vec<(&'static str, String, Option<&'static str>)>,
) {
    let mut push_field = |key: &str, kind: &'static str, role: Option<&'static str>| {
        if let Some(val) = body.get(key) {
            let mut refs = Vec::new();
            collect_image_refs(val, &mut refs);
            for url in refs {
                out.push((kind, url, role));
            }
        }
    };
    push_field("input_reference", "image_url", Some("first_frame"));
    push_field("first_frame", "image_url", Some("first_frame"));
    push_field("first_frame_image", "image_url", Some("first_frame"));
    push_field("image", "image_url", Some("first_frame"));
    push_field("image_url", "image_url", Some("first_frame"));
    push_field("last_frame", "image_url", Some("last_frame"));
    push_field("last_frame_image", "image_url", Some("last_frame"));
    push_field("end_frame", "image_url", Some("last_frame"));
    push_field("reference_images", "image_url", Some("reference_image"));
    push_field("reference_image", "image_url", Some("reference_image"));
    push_field("images", "image_url", Some("reference_image"));
    push_field("reference_video", "video_url", None);
    push_field("reference_videos", "video_url", None);
    push_field("video_url", "video_url", None);
    push_field("reference_audio", "audio_url", None);
    push_field("audio_url", "audio_url", None);
}

/// 从 Ark 任务响应中提取 `(video_url, last_frame_url)`。
pub fn extract_ark_media_urls(ark: &Value) -> (Option<String>, Option<String>) {
    let video_url = ark
        .pointer("/content/video_url")
        .or_else(|| ark.pointer("/output/video_url"))
        .or_else(|| ark.get("video_url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let last_frame_url = ark
        .pointer("/content/last_frame_url")
        .or_else(|| ark.pointer("/output/last_frame_url"))
        .or_else(|| ark.get("last_frame_url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    (video_url, last_frame_url)
}

/// 将上游 Ark 视频任务响应（创建或轮询）转换为标准 OpenAI Video 对象。
pub fn translate_ark_task_to_openai_video(
    ark: &Value,
    logical_model: &str,
    meta: Option<&VideoResourceMeta>,
) -> Result<Value, String> {
    let id = ark
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Ark 视频任务响应缺少 id 字段".to_string())?;
    let raw_status = ark
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("queued");
    let status = match raw_status.to_ascii_lowercase().as_str() {
        "queued" | "pending" => "queued",
        "running" | "processing" | "in_progress" => "in_progress",
        "succeeded" | "completed" => "completed",
        "failed" | "expired" | "cancelled" | "canceled" => "failed",
        _ => "queued",
    };
    let progress = match status {
        "completed" => 100,
        "in_progress" => 50,
        _ => 0,
    };
    let created_at = ark
        .get("created_at")
        .and_then(Value::as_i64)
        .unwrap_or_else(crate::storage::now_unix);
    let model = if !logical_model.is_empty() {
        logical_model.to_string()
    } else {
        ark.get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };

    let mut obj = Map::new();
    obj.insert("id".into(), Value::String(id.to_string()));
    obj.insert("object".into(), Value::String("video".to_string()));
    obj.insert("model".into(), Value::String(model));
    obj.insert("status".into(), Value::String(status.to_string()));
    obj.insert("progress".into(), Value::Number(progress.into()));
    obj.insert("created_at".into(), Value::Number(created_at.into()));

    if status == "completed" {
        let completed_at = ark
            .get("updated_at")
            .and_then(Value::as_i64)
            .unwrap_or(created_at);
        obj.insert("completed_at".into(), Value::Number(completed_at.into()));
    }

    let seconds = parse_i64_or_string(ark.get("duration"))
        .map(|d| d.to_string())
        .or_else(|| meta.and_then(|m| m.seconds.clone()));
    if let Some(sec) = seconds {
        obj.insert("seconds".into(), Value::String(sec));
    }

    let resolution = ark
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| meta.and_then(|m| m.resolution.clone()));
    let ratio = ark
        .get("ratio")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| meta.and_then(|m| m.ratio.clone()));
    let size = meta
        .and_then(|m| m.size.clone())
        .or_else(|| video_resolution_and_ratio_to_size(resolution.as_deref(), ratio.as_deref()));
    if let Some(sz) = size {
        obj.insert("size".into(), Value::String(sz));
    }

    if let Some(err) = ark.get("error").filter(|v| !v.is_null()) {
        obj.insert("error".into(), err.clone());
    }
    if let Some(usage) = ark.get("usage").filter(|v| !v.is_null()) {
        obj.insert("usage".into(), usage.clone());
    }
    Ok(Value::Object(obj))
}

/// 将下游 Ark `POST /api/v3/contents/generations/tasks` JSON 请求转换为
/// 上游 OpenAI `POST /v1/videos` 请求（无参考图时发 JSON，含参考图时转为 `multipart/form-data`）。
pub async fn build_openai_video_request_from_ark(
    state: &SharedState,
    allow_private: bool,
    ark_body: &Value,
    upstream_model: &str,
) -> Result<(AdaptedUpstreamPayload, VideoResourceMeta), String> {
    let mut prompt_parts: Vec<String> = Vec::new();
    let mut first_frame: Option<String> = None;
    let mut last_frame: Option<String> = None;
    let mut ref_media: Vec<String> = Vec::new();

    if let Some(content) = ark_body.get("content").and_then(Value::as_array) {
        for item in content {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "text" => {
                    if let Some(t) = item
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        prompt_parts.push(t.to_string());
                    }
                }
                "image_url" => {
                    let url = item
                        .get("image_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(u) = url {
                        match item.get("role").and_then(Value::as_str).unwrap_or("") {
                            "last_frame" => last_frame = Some(u.to_string()),
                            "first_frame" | "" if first_frame.is_none() => {
                                first_frame = Some(u.to_string());
                            }
                            _ => ref_media.push(u.to_string()),
                        }
                    }
                }
                "video_url" => {
                    let url = item
                        .get("video_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(u) = url {
                        ref_media.push(u.to_string());
                    }
                }
                _ => {}
            }
        }
    } else if let Some(p) = ark_body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        prompt_parts.push(p.to_string());
    }

    let raw_prompt = prompt_parts.join("\n").trim().to_string();
    let (clean_prompt, flag_res, flag_dur, flag_rat) = parse_ark_prompt_flags(&raw_prompt);
    let duration = parse_i64_or_string(ark_body.get("duration")).or(flag_dur);
    let resolution = ark_body
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(flag_res);
    let ratio = ark_body
        .get("ratio")
        .or_else(|| ark_body.get("aspect_ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(flag_rat);
    let size = video_resolution_and_ratio_to_size(resolution.as_deref(), ratio.as_deref());
    let generate_audio = parse_bool_or_string(ark_body.get("generate_audio"));

    if clean_prompt.is_empty() && first_frame.is_none() && ref_media.is_empty() {
        return Err("Ark 视频任务请求缺少有效的文本提示词或参考素材".to_string());
    }

    let meta = VideoResourceMeta {
        upstream_adapter: Some(VideoResourceMeta::ADAPTER_ARK_TO_OPENAI.to_string()),
        seconds: duration.map(|d| d.to_string()),
        size: size.clone(),
        resolution,
        ratio,
        video_url: None,
        last_frame_url: None,
        file_id: None,
        operation_name: None,
        upstream_video_id: None,
    };

    // 无参考文件时直接发送标准 OpenAI Videos JSON。
    if first_frame.is_none() && last_frame.is_none() && ref_media.is_empty() {
        let mut req = Map::new();
        req.insert("model".into(), Value::String(upstream_model.to_string()));
        req.insert("prompt".into(), Value::String(clean_prompt));
        if let Some(d) = duration.filter(|&v| v > 0) {
            req.insert("seconds".into(), Value::String(d.to_string()));
        }
        if let Some(sz) = size {
            req.insert("size".into(), Value::String(sz));
        }
        if let Some(ga) = generate_audio {
            req.insert("generate_audio".into(), Value::Bool(ga));
        }
        return Ok((AdaptedUpstreamPayload::Json(Value::Object(req)), meta));
    }

    // 携带参考图/视频时转换为标准 OpenAI `multipart/form-data`。
    let boundary = format!("akhub-video-{}", ulid::Ulid::generate());
    let mut mp = Vec::new();
    push_mp_text(&mut mp, &boundary, "model", upstream_model);
    if !clean_prompt.is_empty() {
        push_mp_text(&mut mp, &boundary, "prompt", &clean_prompt);
    }
    if let Some(d) = duration.filter(|&v| v > 0) {
        push_mp_text(&mut mp, &boundary, "seconds", &d.to_string());
    }
    if let Some(sz) = size {
        push_mp_text(&mut mp, &boundary, "size", &sz);
    }
    if let Some(ga) = generate_audio {
        push_mp_text(
            &mut mp,
            &boundary,
            "generate_audio",
            if ga { "true" } else { "false" },
        );
    }

    let primary_ref = first_frame.or_else(|| (!ref_media.is_empty()).then(|| ref_media.remove(0)));
    if let Some(url) = primary_ref {
        let (bytes, mime) = resolve_media_bytes(state, &url, allow_private).await?;
        let ext = ext_for_mime(&mime);
        push_mp_file(
            &mut mp,
            &boundary,
            "input_reference",
            &format!("input_reference.{ext}"),
            &mime,
            &bytes,
        );
    }
    if let Some(url) = last_frame {
        let (bytes, mime) = resolve_media_bytes(state, &url, allow_private).await?;
        let ext = ext_for_mime(&mime);
        push_mp_file(
            &mut mp,
            &boundary,
            "last_frame",
            &format!("last_frame.{ext}"),
            &mime,
            &bytes,
        );
    }
    for (idx, url) in ref_media.into_iter().enumerate() {
        let (bytes, mime) = resolve_media_bytes(state, &url, allow_private).await?;
        let ext = ext_for_mime(&mime);
        push_mp_file(
            &mut mp,
            &boundary,
            "reference_images",
            &format!("reference_{idx}.{ext}"),
            &mime,
            &bytes,
        );
    }
    mp.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Ok((
        AdaptedUpstreamPayload::Multipart {
            content_type: format!("multipart/form-data; boundary={boundary}"),
            body: mp,
        },
        meta,
    ))
}

/// 将上游 OpenAI Video 响应转换为 Ark 任务响应。
pub fn translate_openai_video_to_ark_task(
    openai: &Value,
    logical_model: &str,
    resolved_video_url: Option<&str>,
    meta: Option<&VideoResourceMeta>,
) -> Result<Value, String> {
    let id = openai
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "OpenAI 视频响应缺少 id 字段".to_string())?;
    let raw_status = openai
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("queued");
    let status = match raw_status.to_ascii_lowercase().as_str() {
        "queued" | "pending" => "queued",
        "in_progress" | "processing" | "running" => "running",
        "completed" | "succeeded" => "succeeded",
        "failed" | "cancelled" | "canceled" | "expired" => "failed",
        _ => "queued",
    };
    let created_at = openai
        .get("created_at")
        .and_then(Value::as_i64)
        .unwrap_or_else(crate::storage::now_unix);
    let updated_at = openai
        .get("completed_at")
        .and_then(Value::as_i64)
        .unwrap_or(created_at);
    let model = if !logical_model.is_empty() {
        logical_model.to_string()
    } else {
        openai
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };

    let mut obj = Map::new();
    obj.insert("id".into(), Value::String(id.to_string()));
    obj.insert("model".into(), Value::String(model));
    obj.insert("status".into(), Value::String(status.to_string()));
    obj.insert("created_at".into(), Value::Number(created_at.into()));
    obj.insert("updated_at".into(), Value::Number(updated_at.into()));

    let duration = parse_i64_or_string(openai.get("seconds").or_else(|| openai.get("duration")))
        .or_else(|| meta.and_then(|m| m.seconds.as_deref().and_then(|s| s.parse().ok())));
    if let Some(d) = duration {
        obj.insert("duration".into(), Value::Number(d.into()));
    }

    let size = openai
        .get("size")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| meta.and_then(|m| m.size.clone()));
    let (inferred_res, inferred_rat) = size
        .as_deref()
        .map(video_size_to_resolution_and_ratio)
        .unwrap_or((None, None));
    if let Some(res) = meta
        .and_then(|m| m.resolution.clone())
        .or_else(|| inferred_res.map(str::to_string))
    {
        obj.insert("resolution".into(), Value::String(res));
    }
    if let Some(rat) = meta
        .and_then(|m| m.ratio.clone())
        .or_else(|| inferred_rat.map(str::to_string))
    {
        obj.insert("ratio".into(), Value::String(rat));
    }

    let video_url = resolved_video_url
        .map(str::to_string)
        .or_else(|| {
            openai
                .get("video_url")
                .or_else(|| openai.get("url"))
                .or_else(|| openai.pointer("/content/video_url"))
                .or_else(|| openai.pointer("/output/video_url"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .or_else(|| meta.and_then(|m| m.video_url.clone()));
    if let Some(url) = video_url {
        obj.insert("content".into(), json!({"video_url": url}));
    }
    if let Some(err) = openai.get("error").filter(|v| !v.is_null()) {
        obj.insert("error".into(), err.clone());
    }
    if let Some(usage) = openai.get("usage").filter(|v| !v.is_null()) {
        obj.insert("usage".into(), usage.clone());
    }
    Ok(Value::Object(obj))
}

fn parse_ark_prompt_flags(prompt: &str) -> (String, Option<String>, Option<i64>, Option<String>) {
    let mut clean_tokens = Vec::new();
    let mut res = None;
    let mut dur = None;
    let mut rat = None;
    let tokens: Vec<&str> = prompt.split_whitespace().collect();
    let mut i = 0;
    while i < tokens.len() {
        match tokens[i] {
            "--rs" | "--resolution" if i + 1 < tokens.len() => {
                res = Some(tokens[i + 1].to_string());
                i += 2;
            }
            "--dur" | "--duration" if i + 1 < tokens.len() => {
                dur = tokens[i + 1].parse::<i64>().ok();
                i += 2;
            }
            "--rt" | "--ratio" if i + 1 < tokens.len() => {
                rat = Some(tokens[i + 1].to_string());
                i += 2;
            }
            other => {
                clean_tokens.push(other);
                i += 1;
            }
        }
    }
    (clean_tokens.join(" "), res, dur, rat)
}

async fn resolve_media_bytes(
    state: &SharedState,
    raw: &str,
    allow_private: bool,
) -> Result<(Vec<u8>, String), String> {
    if let Some((mime, b64)) = parse_data_uri_base64(raw) {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64.as_bytes())
            .map_err(|_| "参考媒体的 data: URI Base64 解码失败".to_string())?;
        if bytes.len() > MAX_MEDIA_FETCH_BYTES {
            return Err(format!("参考媒体体积超过上限 {MAX_MEDIA_FETCH_BYTES} 字节"));
        }
        let detected = mime.unwrap_or_else(|| sniff_media_mime(&bytes, "image/png").to_string());
        return Ok((bytes, detected));
    }
    let (bytes, ct) =
        fetch_remote_media_safely(state, raw, allow_private, MAX_MEDIA_FETCH_BYTES).await?;
    let mime = ct.unwrap_or_else(|| sniff_media_mime(&bytes, "image/png").to_string());
    Ok((bytes, mime))
}

fn push_mp_text(out: &mut Vec<u8>, boundary: &str, name: &str, value: &str) {
    out.extend_from_slice(
        format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n")
            .as_bytes(),
    );
    out.extend_from_slice(value.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn push_mp_file(
    out: &mut Vec<u8>,
    boundary: &str,
    name: &str,
    filename: &str,
    content_type: &str,
    bytes: &[u8],
) {
    out.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

// =============================================================================
// 4b. 视频跨协议双向适配（OpenAI /v1/videos* ↔ MiniMax /v1/video_generation）
// =============================================================================

/// 规范化 MiniMax 视频 `resolution` 字符串（如 `720p` / `768p` / `1080p` → `720P` / `768P` / `1080P`）。
fn normalize_minimax_resolution(raw: &str) -> String {
    let trimmed = raw.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "480p" => "480P".to_string(),
        "512p" => "512P".to_string(),
        "720p" => "720P".to_string(),
        "768p" => "768P".to_string(),
        "1080p" => "1080P".to_string(),
        _ => trimmed.to_string(),
    }
}

/// 将下游 OpenAI `POST /v1/videos`（支持 JSON 与 `multipart/form-data`）转换为
/// 上游 MiniMax `POST /v1/video_generation` JSON 请求体。
pub async fn build_minimax_video_request_from_openai(
    body: &Value,
    raw: Option<&MultipartBody>,
    upstream_model: &str,
) -> Result<(Value, VideoResourceMeta), String> {
    let mut prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let mut duration = parse_i64_or_string(body.get("seconds").or_else(|| body.get("duration")));
    let mut size = body
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut resolution = body
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut ratio = body
        .get("ratio")
        .or_else(|| body.get("aspect_ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut first_frame: Option<String> = None;
    let mut last_frame: Option<String> = None;

    let mut media_items: Vec<(&'static str, String, Option<&'static str>)> = Vec::new();
    collect_openai_video_json_media(body, &mut media_items);
    for (kind, url, role) in media_items {
        if kind != "image_url" {
            continue;
        }
        match role {
            Some("last_frame") if last_frame.is_none() => last_frame = Some(url),
            Some("first_frame") | None if first_frame.is_none() => first_frame = Some(url),
            _ if first_frame.is_none() => first_frame = Some(url),
            _ => {}
        }
    }

    if let Some(mp) = raw {
        let parts = mp
            .extract_parts(MAX_MEDIA_FETCH_BYTES.saturating_mul(2))
            .await
            .map_err(|e| format!("解析 multipart 视频请求失败：{e}"))?;
        for part in parts {
            let field = part.name.trim_end_matches("[]");
            if part.is_file() {
                if part.data.is_empty() {
                    continue;
                }
                let ct = part
                    .content_type
                    .as_deref()
                    .filter(|s| !s.eq_ignore_ascii_case("application/octet-stream"))
                    .unwrap_or_else(|| sniff_media_mime(&part.data, "image/png"));
                let b64 = base64::engine::general_purpose::STANDARD.encode(&part.data);
                let data_uri = format!("data:{ct};base64,{b64}");
                match field {
                    "last_frame_image" | "end_frame" => last_frame = Some(data_uri),
                    "first_frame_image" | "input_reference" | "image" | "images"
                        if first_frame.is_none() =>
                    {
                        first_frame = Some(data_uri);
                    }
                    _ => {}
                }
            } else if let Ok(text) = std::str::from_utf8(&part.data) {
                let text = text.trim();
                if text.is_empty() {
                    continue;
                }
                match field {
                    "prompt" => prompt = text.to_string(),
                    "seconds" | "duration" => duration = text.parse::<i64>().ok(),
                    "size" => size = Some(text.to_string()),
                    "resolution" => resolution = Some(text.to_string()),
                    "ratio" | "aspect_ratio" => ratio = Some(text.to_string()),
                    "first_frame_image" | "input_reference" | "image" | "image_url" => {
                        if first_frame.is_none() {
                            first_frame = Some(text.to_string());
                        }
                    }
                    "last_frame_image" | "end_frame" => last_frame = Some(text.to_string()),
                    _ => {}
                }
            }
        }
    }

    if prompt.is_empty() && first_frame.is_none() {
        return Err("视频生成请求缺少 prompt 或参考图".to_string());
    }

    let (inferred_res, inferred_rat) = size
        .as_deref()
        .map(video_size_to_resolution_and_ratio)
        .unwrap_or((None, None));
    if resolution.is_none() {
        resolution = inferred_res.map(str::to_string);
    }
    if ratio.is_none() {
        ratio = inferred_rat.map(str::to_string);
    }
    if size.is_none() {
        size = video_resolution_and_ratio_to_size(resolution.as_deref(), ratio.as_deref());
    }

    let mut req = Map::new();
    req.insert("model".into(), Value::String(upstream_model.to_string()));
    if !prompt.is_empty() {
        req.insert("prompt".into(), Value::String(prompt));
    }
    if let Some(d) = duration.filter(|d| *d > 0) {
        req.insert("duration".into(), Value::Number(d.into()));
    }
    if let Some(res) = &resolution {
        req.insert(
            "resolution".into(),
            Value::String(normalize_minimax_resolution(res)),
        );
    }
    if let Some(ff) = first_frame {
        req.insert("first_frame_image".into(), Value::String(ff));
    }
    if let Some(lf) = last_frame {
        req.insert("last_frame_image".into(), Value::String(lf));
    }

    let meta = VideoResourceMeta {
        upstream_adapter: Some(VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX.to_string()),
        seconds: duration.filter(|d| *d > 0).map(|d| d.to_string()),
        size,
        resolution: resolution.map(|r| normalize_minimax_resolution(&r)),
        ratio,
        video_url: None,
        last_frame_url: None,
        file_id: None,
        operation_name: None,
        upstream_video_id: None,
    };
    Ok((Value::Object(req), meta))
}

/// 从 MiniMax 视频查询响应中提取 `file_id`。
pub fn extract_minimax_file_id(val: &Value) -> Option<String> {
    val.get("file_id")
        .or_else(|| val.pointer("/file/file_id"))
        .and_then(|v| match v {
            Value::String(s) => {
                let s = s.trim();
                (!s.is_empty()).then(|| s.to_string())
            }
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
}

/// 从 MiniMax 文件检索响应中提取 `download_url`。
pub fn extract_minimax_download_url(val: &Value) -> Option<String> {
    val.pointer("/file/download_url")
        .or_else(|| val.get("download_url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// 检查 MiniMax 响应中的业务错误（`base_resp.status_code != 0`）。
pub fn check_minimax_base_resp_error(val: &Value) -> Option<String> {
    let code = val
        .pointer("/base_resp/status_code")
        .and_then(Value::as_i64)?;
    if code == 0 {
        return None;
    }
    let msg = val
        .pointer("/base_resp/status_msg")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("MiniMax 视频接口返回业务错误");
    Some(format!("{msg}（status_code={code}）"))
}

/// 将上游 MiniMax 视频任务响应（创建或查询）转换为标准 OpenAI Video 对象。
pub fn translate_minimax_task_to_openai_video(
    minimax: &Value,
    logical_model: &str,
    existing_id: Option<&str>,
    meta: Option<&VideoResourceMeta>,
) -> Result<Value, String> {
    let id = minimax
        .get("task_id")
        .and_then(|v| match v {
            Value::String(s) => {
                let s = s.trim();
                (!s.is_empty()).then(|| s.to_string())
            }
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
        .or_else(|| {
            existing_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .ok_or_else(|| "MiniMax 视频响应缺少 task_id 字段".to_string())?;
    let raw_status = minimax.get("status").and_then(Value::as_str).unwrap_or("");
    let status = match raw_status.to_ascii_lowercase().as_str() {
        "" | "queueing" | "preparing" | "pending" | "queued" => "queued",
        "processing" | "running" | "in_progress" => "in_progress",
        "success" | "succeeded" | "completed" => "completed",
        "fail" | "failed" | "error" | "cancelled" | "canceled" => "failed",
        _ => "queued",
    };
    let progress = match status {
        "completed" => 100,
        "in_progress" => 50,
        _ => 0,
    };
    let created_at = minimax
        .get("created_at")
        .and_then(Value::as_i64)
        .unwrap_or_else(crate::storage::now_unix);

    let mut obj = Map::new();
    obj.insert("id".into(), Value::String(id));
    obj.insert("object".into(), Value::String("video".to_string()));
    obj.insert("model".into(), Value::String(logical_model.to_string()));
    obj.insert("status".into(), Value::String(status.to_string()));
    obj.insert("progress".into(), Value::Number(progress.into()));
    obj.insert("created_at".into(), Value::Number(created_at.into()));

    if status == "completed" {
        obj.insert("completed_at".into(), Value::Number(created_at.into()));
    }
    if let Some(sec) = meta.and_then(|m| m.seconds.clone()) {
        obj.insert("seconds".into(), Value::String(sec));
    }
    let width = minimax.get("video_width").and_then(Value::as_u64);
    let height = minimax.get("video_height").and_then(Value::as_u64);
    let size = match (width, height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => Some(format!("{w}x{h}")),
        _ => meta.and_then(|m| m.size.clone()),
    };
    if let Some(sz) = size {
        obj.insert("size".into(), Value::String(sz));
    }
    if status == "failed" {
        let msg = check_minimax_base_resp_error(minimax)
            .or_else(|| {
                minimax
                    .get("error")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "MiniMax 视频任务失败".to_string());
        obj.insert("error".into(), json!({"message": msg}));
    }
    Ok(Value::Object(obj))
}

/// 将下游 MiniMax `POST /v1/video_generation` JSON 请求转换为上游 OpenAI `POST /v1/videos` 请求。
pub async fn build_openai_video_request_from_minimax(
    state: &SharedState,
    allow_private: bool,
    minimax_body: &Value,
    upstream_model: &str,
) -> Result<(AdaptedUpstreamPayload, VideoResourceMeta), String> {
    let prompt = minimax_body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let duration = parse_i64_or_string(minimax_body.get("duration"));
    let resolution = minimax_body
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let size = video_resolution_and_ratio_to_size(resolution.as_deref(), None);

    let first_frame = minimax_body
        .get("first_frame_image")
        .or_else(|| minimax_body.get("input_reference"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let last_frame = minimax_body
        .get("last_frame_image")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if prompt.is_empty() && first_frame.is_none() {
        return Err("MiniMax 视频请求缺少 prompt 或 first_frame_image".to_string());
    }

    let meta = VideoResourceMeta {
        upstream_adapter: Some(VideoResourceMeta::ADAPTER_MINIMAX_TO_OPENAI.to_string()),
        seconds: duration.filter(|d| *d > 0).map(|d| d.to_string()),
        size: size.clone(),
        resolution,
        ratio: None,
        video_url: None,
        last_frame_url: None,
        file_id: None,
        operation_name: None,
        upstream_video_id: None,
    };

    if first_frame.is_none() && last_frame.is_none() {
        let mut obj = Map::new();
        obj.insert("model".into(), Value::String(upstream_model.to_string()));
        if !prompt.is_empty() {
            obj.insert("prompt".into(), Value::String(prompt));
        }
        if let Some(d) = duration.filter(|d| *d > 0) {
            obj.insert("seconds".into(), Value::String(d.to_string()));
        }
        if let Some(sz) = size {
            obj.insert("size".into(), Value::String(sz));
        }
        return Ok((AdaptedUpstreamPayload::Json(Value::Object(obj)), meta));
    }

    let boundary = format!("akhub-mm-{}", ulid::Ulid::generate());
    let mut mp = Vec::new();
    push_mp_text(&mut mp, &boundary, "model", upstream_model);
    if !prompt.is_empty() {
        push_mp_text(&mut mp, &boundary, "prompt", &prompt);
    }
    if let Some(d) = duration.filter(|d| *d > 0) {
        push_mp_text(&mut mp, &boundary, "seconds", &d.to_string());
    }
    if let Some(sz) = &size {
        push_mp_text(&mut mp, &boundary, "size", sz);
    }
    if let Some(ff) = &first_frame {
        let (bytes, mime) = resolve_media_bytes(state, ff, allow_private).await?;
        let ext = ext_for_mime(&mime);
        push_mp_file(
            &mut mp,
            &boundary,
            "input_reference",
            &format!("first_frame.{ext}"),
            &mime,
            &bytes,
        );
    }
    if let Some(lf) = &last_frame {
        let (bytes, mime) = resolve_media_bytes(state, lf, allow_private).await?;
        let ext = ext_for_mime(&mime);
        push_mp_file(
            &mut mp,
            &boundary,
            "last_frame_image",
            &format!("last_frame.{ext}"),
            &mime,
            &bytes,
        );
    }
    mp.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Ok((
        AdaptedUpstreamPayload::Multipart {
            content_type: format!("multipart/form-data; boundary={boundary}"),
            body: mp,
        },
        meta,
    ))
}

/// 将上游 OpenAI Video 创建响应转换为 MiniMax `POST /v1/video_generation` 响应。
pub fn translate_openai_video_to_minimax_create(openai: &Value) -> Result<Value, String> {
    let id = openai
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "OpenAI 视频创建响应缺少 id 字段".to_string())?;
    Ok(json!({
        "task_id": id,
        "base_resp": {"status_code": 0, "status_msg": "success"}
    }))
}

/// 将上游 OpenAI Video 状态响应转换为 MiniMax `GET /v1/query/video_generation` 响应。
pub fn translate_openai_video_to_minimax_query(
    openai: &Value,
    file_id: Option<&str>,
) -> Result<Value, String> {
    let id = openai
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "OpenAI 视频响应缺少 id 字段".to_string())?;
    let raw_status = openai
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("queued");
    let (status, base_code, base_msg) = match raw_status.to_ascii_lowercase().as_str() {
        "queued" | "pending" => ("Queueing", 0, "success".to_string()),
        "in_progress" | "processing" | "running" => ("Processing", 0, "success".to_string()),
        "completed" | "succeeded" => ("Success", 0, "success".to_string()),
        "failed" | "cancelled" | "canceled" | "expired" => {
            let msg = openai
                .pointer("/error/message")
                .or_else(|| openai.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("视频生成失败")
                .to_string();
            ("Fail", 1, msg)
        }
        _ => ("Queueing", 0, "success".to_string()),
    };
    let mut obj = Map::new();
    obj.insert("task_id".into(), Value::String(id.to_string()));
    obj.insert("status".into(), Value::String(status.to_string()));
    if status == "Success"
        && let Some(fid) = file_id.filter(|s| !s.is_empty())
    {
        obj.insert("file_id".into(), Value::String(fid.to_string()));
    }
    if let Some(sz) = openai.get("size").and_then(Value::as_str)
        && let Some((w, h)) = parse_wxh(sz)
    {
        obj.insert("video_width".into(), Value::Number(w.into()));
        obj.insert("video_height".into(), Value::Number(h.into()));
    }
    obj.insert(
        "base_resp".into(),
        json!({"status_code": base_code, "status_msg": base_msg}),
    );
    Ok(Value::Object(obj))
}

// =============================================================================
// 4c. 视频跨协议双向适配（OpenAI /v1/videos* ↔ Gemini Veo :predictLongRunning）
// =============================================================================

/// 将包含 `/` 的 Gemini LRO `name`（如 `models/veo-3/operations/op-1`）编码为
/// 单路径段安全的 OpenAI 视频 ID，避免 Axum `/v1/videos/{video_id}` 路由 404。
pub fn encode_veo_video_id(operation_name: &str) -> String {
    format!(
        "veo_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(operation_name.as_bytes())
    )
}

/// 从 Gemini Veo LRO 响应中提取生成的视频 URI。
pub fn extract_gemini_veo_video_uri(op: &Value) -> Option<String> {
    op.pointer("/response/generateVideoResponse/generatedSamples/0/video/uri")
        .or_else(|| op.pointer("/response/generatedVideos/0/video/uri"))
        .or_else(|| op.pointer("/response/videos/0/uri"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// 将下游 OpenAI `POST /v1/videos`（JSON 或 multipart）转换为上游 Gemini Veo
/// `POST /v1beta/models/{model}:predictLongRunning` JSON 请求体。
pub async fn build_gemini_veo_request_from_openai(
    state: &SharedState,
    allow_private: bool,
    body: &Value,
    raw: Option<&MultipartBody>,
    _upstream_model: &str,
) -> Result<(Value, VideoResourceMeta), String> {
    let mut prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let mut duration = parse_i64_or_string(body.get("seconds").or_else(|| body.get("duration")));
    let mut size = body
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut resolution = body
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut ratio = body
        .get("ratio")
        .or_else(|| body.get("aspect_ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut generate_audio =
        parse_bool_or_string(body.get("generate_audio").or_else(|| body.get("audio")));

    let mut first_image_raw: Option<String> = None;
    let mut last_image_raw: Option<String> = None;
    let mut first_image_bytes: Option<(Vec<u8>, String)> = None;
    let mut last_image_bytes: Option<(Vec<u8>, String)> = None;

    let mut media_items: Vec<(&'static str, String, Option<&'static str>)> = Vec::new();
    collect_openai_video_json_media(body, &mut media_items);
    for (kind, url, role) in media_items {
        if kind != "image_url" {
            continue;
        }
        match role {
            Some("last_frame") if last_image_raw.is_none() => last_image_raw = Some(url),
            Some("first_frame") | None if first_image_raw.is_none() => first_image_raw = Some(url),
            _ if first_image_raw.is_none() => first_image_raw = Some(url),
            _ => {}
        }
    }

    if let Some(mp) = raw {
        let parts = mp
            .extract_parts(MAX_MEDIA_FETCH_BYTES.saturating_mul(2))
            .await
            .map_err(|e| format!("解析 multipart 视频请求失败：{e}"))?;
        for part in parts {
            let field = part.name.trim_end_matches("[]");
            if part.is_file() {
                if part.data.is_empty() {
                    continue;
                }
                let ct = part
                    .content_type
                    .as_deref()
                    .filter(|s| !s.eq_ignore_ascii_case("application/octet-stream"))
                    .unwrap_or_else(|| sniff_media_mime(&part.data, "image/png"))
                    .to_string();
                match field {
                    "last_frame_image" | "end_frame" => last_image_bytes = Some((part.data, ct)),
                    "first_frame_image" | "input_reference" | "image" | "images"
                        if first_image_bytes.is_none() =>
                    {
                        first_image_bytes = Some((part.data, ct));
                    }
                    _ => {}
                }
            } else if let Ok(text) = std::str::from_utf8(&part.data) {
                let text = text.trim();
                if text.is_empty() {
                    continue;
                }
                match field {
                    "prompt" => prompt = text.to_string(),
                    "seconds" | "duration" => duration = text.parse::<i64>().ok(),
                    "size" => size = Some(text.to_string()),
                    "resolution" => resolution = Some(text.to_string()),
                    "ratio" | "aspect_ratio" => ratio = Some(text.to_string()),
                    "generate_audio" | "audio" => generate_audio = parse_str_bool(text),
                    "first_frame_image" | "input_reference" | "image" | "image_url" => {
                        if first_image_raw.is_none() {
                            first_image_raw = Some(text.to_string());
                        }
                    }
                    "last_frame_image" | "end_frame" => last_image_raw = Some(text.to_string()),
                    _ => {}
                }
            }
        }
    }

    if first_image_bytes.is_none()
        && let Some(raw_img) = &first_image_raw
    {
        first_image_bytes = Some(resolve_media_bytes(state, raw_img, allow_private).await?);
    }
    if last_image_bytes.is_none()
        && let Some(raw_img) = &last_image_raw
    {
        last_image_bytes = Some(resolve_media_bytes(state, raw_img, allow_private).await?);
    }

    if prompt.is_empty() && first_image_bytes.is_none() {
        return Err("视频生成请求缺少 prompt 或参考图".to_string());
    }

    let (inferred_res, inferred_rat) = size
        .as_deref()
        .map(video_size_to_resolution_and_ratio)
        .unwrap_or((None, None));
    if resolution.is_none() {
        resolution = inferred_res.map(str::to_string);
    }
    if ratio.is_none() {
        ratio = inferred_rat.map(str::to_string);
    }
    if size.is_none() {
        size = video_resolution_and_ratio_to_size(resolution.as_deref(), ratio.as_deref());
    }

    let mut instance = Map::new();
    if !prompt.is_empty() {
        instance.insert("prompt".into(), Value::String(prompt));
    }
    if let Some((bytes, mime)) = first_image_bytes {
        instance.insert(
            "image".into(),
            json!({
                "bytesBase64Encoded": base64::engine::general_purpose::STANDARD.encode(bytes),
                "mimeType": mime
            }),
        );
    }
    if let Some((bytes, mime)) = last_image_bytes {
        instance.insert(
            "lastFrame".into(),
            json!({
                "bytesBase64Encoded": base64::engine::general_purpose::STANDARD.encode(bytes),
                "mimeType": mime
            }),
        );
    }

    let mut params = Map::new();
    if let Some(rat) = &ratio {
        params.insert("aspectRatio".into(), Value::String(rat.clone()));
    }
    if let Some(d) = duration.filter(|d| *d > 0) {
        params.insert("durationSeconds".into(), Value::Number(d.into()));
    }
    if let Some(res) = &resolution {
        params.insert("resolution".into(), Value::String(res.to_ascii_lowercase()));
    }
    if let Some(audio) = generate_audio {
        params.insert("generateAudio".into(), Value::Bool(audio));
    }

    let mut req = Map::new();
    req.insert(
        "instances".into(),
        Value::Array(vec![Value::Object(instance)]),
    );
    if !params.is_empty() {
        req.insert("parameters".into(), Value::Object(params));
    }

    let meta = VideoResourceMeta {
        upstream_adapter: Some(VideoResourceMeta::ADAPTER_OPENAI_TO_GEMINI_VEO.to_string()),
        seconds: duration.filter(|d| *d > 0).map(|d| d.to_string()),
        size,
        resolution,
        ratio,
        video_url: None,
        last_frame_url: None,
        file_id: None,
        operation_name: None,
        upstream_video_id: None,
    };
    Ok((Value::Object(req), meta))
}

/// 将上游 Gemini Veo LRO 响应转换为标准 OpenAI Video 对象，同时返回原始 `operation_name`。
pub fn translate_gemini_veo_op_to_openai_video(
    op: &Value,
    logical_model: &str,
    existing_video_id: Option<&str>,
    is_poll: bool,
    meta: Option<&VideoResourceMeta>,
) -> Result<(Value, String), String> {
    let op_name = op
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| meta.and_then(|m| m.operation_name.clone()))
        .ok_or_else(|| "Gemini Veo 响应缺少 operation name 字段".to_string())?;
    let video_id = existing_video_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| encode_veo_video_id(&op_name));

    let done = op.get("done").and_then(Value::as_bool).unwrap_or(false);
    let err = op.get("error").filter(|v| !v.is_null());
    let (status, progress) = if err.is_some() {
        ("failed", 0)
    } else if done {
        ("completed", 100)
    } else if is_poll {
        ("in_progress", 50)
    } else {
        ("queued", 0)
    };
    let created_at = crate::storage::now_unix();
    let mut obj = Map::new();
    obj.insert("id".into(), Value::String(video_id));
    obj.insert("object".into(), Value::String("video".to_string()));
    obj.insert("model".into(), Value::String(logical_model.to_string()));
    obj.insert("status".into(), Value::String(status.to_string()));
    obj.insert("progress".into(), Value::Number(progress.into()));
    obj.insert("created_at".into(), Value::Number(created_at.into()));
    if status == "completed" {
        obj.insert("completed_at".into(), Value::Number(created_at.into()));
    }
    if let Some(sec) = meta.and_then(|m| m.seconds.clone()) {
        obj.insert("seconds".into(), Value::String(sec));
    }
    if let Some(sz) = meta.and_then(|m| m.size.clone()) {
        obj.insert("size".into(), Value::String(sz));
    }
    if let Some(err_val) = err {
        obj.insert("error".into(), err_val.clone());
    }
    Ok((Value::Object(obj), op_name))
}

/// 将下游 Gemini Veo `POST /v1beta/models/{model}:predictLongRunning` JSON 请求转换为
/// 上游 OpenAI `POST /v1/videos` 请求。
pub async fn build_openai_video_request_from_gemini_veo(
    state: &SharedState,
    allow_private: bool,
    veo_body: &Value,
    upstream_model: &str,
) -> Result<(AdaptedUpstreamPayload, VideoResourceMeta), String> {
    let instance = veo_body
        .get("instances")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first());
    let prompt = instance
        .and_then(|v| v.get("prompt"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();

    let params = veo_body.get("parameters");
    let duration = params.and_then(|p| {
        parse_i64_or_string(
            p.get("durationSeconds")
                .or_else(|| p.get("duration_seconds")),
        )
    });
    let resolution = params
        .and_then(|p| p.get("resolution"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let ratio = params
        .and_then(|p| p.get("aspectRatio").or_else(|| p.get("aspect_ratio")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let size = video_resolution_and_ratio_to_size(resolution.as_deref(), ratio.as_deref());

    let image_bytes = if let Some(img) = instance.and_then(|v| v.get("image")) {
        if let Some(b64) = img
            .get("bytesBase64Encoded")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(b64.as_bytes())
                .map_err(|_| "Veo image.bytesBase64Encoded 解码失败".to_string())?;
            if bytes.len() > MAX_MEDIA_FETCH_BYTES {
                return Err(format!("参考图体积超过上限 {MAX_MEDIA_FETCH_BYTES} 字节"));
            }
            let mime = img
                .get("mimeType")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| sniff_media_mime(&bytes, "image/png").to_string());
            Some((bytes, mime))
        } else if let Some(uri) = img
            .get("uri")
            .or_else(|| img.get("gcsUri"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(resolve_media_bytes(state, uri, allow_private).await?)
        } else {
            None
        }
    } else {
        None
    };

    if let Some(last_frame) =
        instance.and_then(|v| v.get("lastFrame").or_else(|| v.get("last_frame")))
    {
        let non_empty = match last_frame {
            Value::Null => false,
            Value::Object(map) => !map.is_empty(),
            Value::String(s) => !s.trim().is_empty(),
            _ => true,
        };
        if non_empty {
            return Err(
                "当前上游 OpenAI /v1/videos 不支持 Gemini Veo lastFrame 尾帧控制，已拒绝请求以避免静默丢失参数"
                    .to_string(),
            );
        }
    }

    if prompt.is_empty() && image_bytes.is_none() {
        return Err("Gemini Veo 请求缺少 instances[0].prompt 或 image".to_string());
    }

    let meta = VideoResourceMeta {
        upstream_adapter: Some(VideoResourceMeta::ADAPTER_GEMINI_VEO_TO_OPENAI.to_string()),
        seconds: duration.filter(|d| *d > 0).map(|d| d.to_string()),
        size: size.clone(),
        resolution,
        ratio,
        video_url: None,
        last_frame_url: None,
        file_id: None,
        operation_name: None,
        upstream_video_id: None,
    };

    if image_bytes.is_none() {
        let mut obj = Map::new();
        obj.insert("model".into(), Value::String(upstream_model.to_string()));
        if !prompt.is_empty() {
            obj.insert("prompt".into(), Value::String(prompt));
        }
        if let Some(d) = duration.filter(|d| *d > 0) {
            obj.insert("seconds".into(), Value::String(d.to_string()));
        }
        if let Some(sz) = size {
            obj.insert("size".into(), Value::String(sz));
        }
        return Ok((AdaptedUpstreamPayload::Json(Value::Object(obj)), meta));
    }

    let (bytes, mime) = image_bytes.unwrap();
    let ext = ext_for_mime(&mime);
    let boundary = format!("akhub-veo-{}", ulid::Ulid::generate());
    let mut mp = Vec::new();
    push_mp_text(&mut mp, &boundary, "model", upstream_model);
    if !prompt.is_empty() {
        push_mp_text(&mut mp, &boundary, "prompt", &prompt);
    }
    if let Some(d) = duration.filter(|d| *d > 0) {
        push_mp_text(&mut mp, &boundary, "seconds", &d.to_string());
    }
    if let Some(sz) = &size {
        push_mp_text(&mut mp, &boundary, "size", sz);
    }
    push_mp_file(
        &mut mp,
        &boundary,
        "input_reference",
        &format!("reference.{ext}"),
        &mime,
        &bytes,
    );
    mp.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Ok((
        AdaptedUpstreamPayload::Multipart {
            content_type: format!("multipart/form-data; boundary={boundary}"),
            body: mp,
        },
        meta,
    ))
}

/// 将上游 OpenAI Video 状态响应转换为 Gemini Veo LRO 对象。
pub fn translate_openai_video_to_gemini_veo_op(
    openai: &Value,
    operation_name: &str,
    download_url: Option<&str>,
) -> Result<Value, String> {
    let raw_status = openai
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("queued");
    match raw_status.to_ascii_lowercase().as_str() {
        "completed" | "succeeded" => {
            let mut sample = Map::new();
            let mut video_obj = Map::new();
            if let Some(url) = download_url.filter(|s| !s.is_empty()) {
                video_obj.insert("uri".into(), Value::String(url.to_string()));
            }
            sample.insert("video".into(), Value::Object(video_obj));
            Ok(json!({
                "name": operation_name,
                "done": true,
                "response": {
                    "@type": "type.googleapis.com/google.ai.generativelanguage.v1beta.PredictLongRunningResponse",
                    "generateVideoResponse": {
                        "generatedSamples": [Value::Object(sample)]
                    }
                }
            }))
        }
        "failed" | "cancelled" | "canceled" | "expired" => {
            let msg = openai
                .pointer("/error/message")
                .or_else(|| openai.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("视频生成失败");
            Ok(json!({
                "name": operation_name,
                "done": true,
                "error": {
                    "code": 13,
                    "message": msg
                }
            }))
        }
        _ => {
            let progress = openai.get("progress").and_then(Value::as_i64).unwrap_or(0);
            Ok(json!({
                "name": operation_name,
                "done": false,
                "metadata": {
                    "status": raw_status,
                    "progress": progress
                }
            }))
        }
    }
}

// =============================================================================
// 5. Gemini 生图跨协议双向适配（Images / Chat ↔ Gemini :generateContent / :predict）
// =============================================================================

/// 判断下游 Gemini `:generateContent` / `:streamGenerateContent` 请求是否明确要求生图输出。
///
/// 仅当 `generationConfig.responseModalities` 包含 `"IMAGE"`（忽略大小写），或显式携带
/// `generationConfig.imageConfig` 对象时返回 `true`，确保普通 Gemini 文本对话不会被误判劫持。
pub fn request_wants_gemini_image(body: &Value) -> bool {
    let Some(cfg) = body
        .get("generationConfig")
        .or_else(|| body.get("generation_config"))
        .and_then(Value::as_object)
    else {
        return false;
    };
    if cfg
        .get("imageConfig")
        .or_else(|| cfg.get("image_config"))
        .is_some_and(Value::is_object)
    {
        return true;
    }
    cfg.get("responseModalities")
        .or_else(|| cfg.get("response_modalities"))
        .and_then(Value::as_array)
        .is_some_and(|modalities| {
            modalities.iter().any(|item| {
                item.as_str()
                    .is_some_and(|m| m.trim().eq_ignore_ascii_case("image"))
            })
        })
}

/// 判断下游 Gemini 生图请求是否允许在响应中附带文本片段（如 `revised_prompt`）。
pub fn gemini_request_allows_text_modality(body: &Value) -> bool {
    let Some(modalities) = body
        .get("generationConfig")
        .or_else(|| body.get("generation_config"))
        .and_then(|cfg| {
            cfg.get("responseModalities")
                .or_else(|| cfg.get("response_modalities"))
        })
        .and_then(Value::as_array)
    else {
        return true;
    };
    modalities.is_empty()
        || modalities.iter().any(|item| {
            item.as_str()
                .is_some_and(|m| m.trim().eq_ignore_ascii_case("text"))
        })
}

/// 将 OpenAI Images 请求（JSON 或 multipart）转换为上游 Gemini `:generateContent` 生图请求体。
pub async fn build_gemini_image_request(
    state: &SharedState,
    allow_private: bool,
    body: &Value,
    raw: Option<&MultipartBody>,
) -> Result<Value, String> {
    let mut prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let mut refs: Vec<String> = Vec::new();
    for key in [
        "image",
        "images",
        "reference_images",
        "input_image",
        "input_images",
        "mask",
    ] {
        if let Some(val) = body.get(key) {
            collect_image_refs(val, &mut refs);
        }
    }
    let mut n = body.get("n").and_then(Value::as_u64);
    let mut aspect_ratio = body
        .get("aspect_ratio")
        .or_else(|| body.get("ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut resolution = body
        .get("image_size")
        .or_else(|| body.get("resolution"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut size = body
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut inline_parts: Vec<Value> = Vec::new();

    if let Some(mp) = raw {
        let parts = mp
            .extract_parts(MAX_MEDIA_FETCH_BYTES.saturating_mul(2))
            .await
            .map_err(|e| format!("解析 multipart 生图请求失败：{e}"))?;
        for part in parts {
            let field = part.name.trim_end_matches("[]");
            if part.is_file() {
                if matches!(
                    field,
                    "image" | "images" | "reference_images" | "input_image" | "mask"
                ) && !part.data.is_empty()
                {
                    if part.data.len() > MAX_MEDIA_FETCH_BYTES {
                        return Err(format!("参考图片体积超过上限 {MAX_MEDIA_FETCH_BYTES} 字节"));
                    }
                    let mime = part
                        .content_type
                        .as_deref()
                        .filter(|ct| ct.starts_with("image/"))
                        .unwrap_or_else(|| sniff_media_mime(&part.data, "image/png"));
                    let b64 = base64::engine::general_purpose::STANDARD.encode(&part.data);
                    inline_parts.push(json!({
                        "inlineData": {
                            "mimeType": mime,
                            "data": b64,
                        }
                    }));
                }
            } else if let Some(text) = part.text() {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match field {
                    "prompt" if prompt.is_empty() => prompt = trimmed.to_string(),
                    "n" if n.is_none() => n = trimmed.parse::<u64>().ok(),
                    "aspect_ratio" | "ratio" if aspect_ratio.is_none() => {
                        aspect_ratio = Some(trimmed.to_string());
                    }
                    "image_size" | "resolution" if resolution.is_none() => {
                        resolution = Some(trimmed.to_string());
                    }
                    "size" if size.is_none() => size = Some(trimmed.to_string()),
                    "image" | "images" | "reference_images" | "input_image" => {
                        refs.push(trimmed.to_string());
                    }
                    _ => {}
                }
            }
        }
    }

    for r in refs {
        inline_parts.push(resolve_inline_image_part(state, allow_private, &r).await?);
    }

    if prompt.is_empty() && inline_parts.is_empty() {
        return Err("生图请求缺少 prompt 或参考图".to_string());
    }
    if prompt.is_empty() {
        prompt = "Generate an image based on the provided reference image.".to_string();
    }

    let mut content_parts = Vec::with_capacity(inline_parts.len() + 1);
    content_parts.push(json!({ "text": prompt }));
    content_parts.extend(inline_parts);

    let (aspect, img_size) = infer_gemini_aspect_ratio_and_size(
        aspect_ratio.as_deref(),
        resolution.as_deref(),
        size.as_deref(),
    );
    let mut gen_cfg = Map::new();
    gen_cfg.insert("responseModalities".into(), json!(["TEXT", "IMAGE"]));
    if aspect.is_some() || img_size.is_some() {
        let mut image_cfg = Map::new();
        if let Some(ar) = aspect {
            image_cfg.insert("aspectRatio".into(), Value::String(ar));
        }
        if let Some(sz) = img_size {
            image_cfg.insert("imageSize".into(), Value::String(sz));
        }
        gen_cfg.insert("imageConfig".into(), Value::Object(image_cfg));
    }
    if let Some(count) = n.filter(|&c| c > 1) {
        gen_cfg.insert("candidateCount".into(), Value::Number(count.into()));
    }

    Ok(json!({
        "contents": [{
            "role": "user",
            "parts": content_parts,
        }],
        "generationConfig": Value::Object(gen_cfg),
    }))
}

/// 将 OpenAI Images 请求转换为上游 Gemini Imagen `:predict` 请求体。
pub fn build_gemini_imagen_request(body: &Value) -> Result<Value, String> {
    let prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Imagen 生图请求缺少非空 prompt".to_string())?;

    let sample_count = body
        .get("n")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .clamp(1, 4);
    let aspect_ratio = body
        .get("aspect_ratio")
        .or_else(|| body.get("ratio"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let resolution = body
        .get("image_size")
        .or_else(|| body.get("resolution"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let size = body
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (aspect, img_size) = infer_gemini_aspect_ratio_and_size(aspect_ratio, resolution, size);
    let mut params = Map::new();
    params.insert("sampleCount".into(), Value::Number(sample_count.into()));
    if let Some(ar) = aspect {
        params.insert("aspectRatio".into(), Value::String(ar));
    }
    if let Some(sz) = img_size {
        params.insert("imageSize".into(), Value::String(sz));
    }
    if let Some(fmt) = body
        .get("output_format")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let mime = match fmt.to_ascii_lowercase().as_str() {
            "jpeg" | "jpg" | "image/jpeg" => Some("image/jpeg"),
            "png" | "image/png" => Some("image/png"),
            "webp" | "image/webp" => Some("image/webp"),
            _ => None,
        };
        if let Some(mime) = mime {
            params.insert("outputOptions".into(), json!({ "mimeType": mime }));
        }
    }
    if let Some(pg) = body
        .get("person_generation")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        params.insert("personGeneration".into(), Value::String(pg.to_string()));
    }

    Ok(json!({
        "instances": [{ "prompt": prompt }],
        "parameters": Value::Object(params),
    }))
}

/// 将下游 OpenAI `POST /v1/chat/completions` 请求转换为上游 Gemini `:generateContent` 生图请求体。
pub async fn build_gemini_image_request_from_chat(
    state: &SharedState,
    allow_private: bool,
    chat_body: &Value,
) -> Result<Value, String> {
    let mut img_req = build_images_request_from_chat(chat_body, "_")?;
    if let Some(img_sz) = chat_body
        .get("image_size")
        .filter(|v| !v.is_null())
        .cloned()
        && let Some(obj) = img_req.as_object_mut()
    {
        obj.insert("image_size".into(), img_sz);
    }
    build_gemini_image_request(state, allow_private, &img_req, None).await
}

/// 将下游 OpenAI `POST /v1/chat/completions` 请求转换为上游 Gemini Imagen `:predict` 请求体。
pub fn build_gemini_imagen_request_from_chat(chat_body: &Value) -> Result<Value, String> {
    let mut img_req = build_images_request_from_chat(chat_body, "_")?;
    if let Some(img_sz) = chat_body
        .get("image_size")
        .filter(|v| !v.is_null())
        .cloned()
        && let Some(obj) = img_req.as_object_mut()
    {
        obj.insert("image_size".into(), img_sz);
    }
    build_gemini_imagen_request(&img_req)
}

/// 从 Gemini `:generateContent` JSON 响应（单个对象或分块数组）中提取图片列表与用量。
pub fn extract_images_from_gemini_json(
    val: &Value,
) -> Result<(Vec<ExtractedImage>, Option<Value>), String> {
    let mut images = Vec::new();
    let mut thought_images = Vec::new();
    let mut text_buf = String::new();
    let mut usage: Option<Value> = None;
    let mut block_reason: Option<String> = None;

    match val {
        Value::Array(chunks) => {
            for chunk in chunks {
                collect_images_from_gemini_chunk(
                    chunk,
                    &mut images,
                    &mut thought_images,
                    &mut text_buf,
                    &mut usage,
                    &mut block_reason,
                );
            }
        }
        Value::Object(_) => {
            collect_images_from_gemini_chunk(
                val,
                &mut images,
                &mut thought_images,
                &mut text_buf,
                &mut usage,
                &mut block_reason,
            );
        }
        _ => return Err("Gemini 生图上游响应格式非法".to_string()),
    }

    finalize_gemini_extracted_images(images, thought_images, &text_buf, usage, block_reason)
}

/// 从 Gemini `:streamGenerateContent?alt=sse` SSE 响应中累计并提取图片列表与用量。
pub fn extract_images_from_gemini_sse(
    sse_bytes: &[u8],
) -> Result<(Vec<ExtractedImage>, Option<Value>), String> {
    let text = std::str::from_utf8(sse_bytes)
        .map_err(|_| "Gemini 生图流式响应包含非法 UTF-8".to_string())?;
    let mut images = Vec::new();
    let mut thought_images = Vec::new();
    let mut text_buf = String::new();
    let mut usage: Option<Value> = None;
    let mut block_reason: Option<String> = None;

    for raw_line in text.lines() {
        let line = raw_line.trim();
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = data.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(chunk) = serde_json::from_str::<Value>(payload) else {
            continue;
        };
        collect_images_from_gemini_chunk(
            &chunk,
            &mut images,
            &mut thought_images,
            &mut text_buf,
            &mut usage,
            &mut block_reason,
        );
    }

    finalize_gemini_extracted_images(images, thought_images, &text_buf, usage, block_reason)
}

/// 从 Gemini Imagen `:predict` 响应中提取图片列表。
pub fn extract_images_from_imagen_json(val: &Value) -> Result<Vec<ExtractedImage>, String> {
    let Some(predictions) = val.get("predictions").and_then(Value::as_array) else {
        return Err("Gemini Imagen 上游响应缺少 predictions 字段".to_string());
    };
    let mut images = Vec::new();
    for item in predictions {
        let b64 = item
            .get("bytesBase64Encoded")
            .or_else(|| item.get("bytes_base64_encoded"))
            .or_else(|| item.get("b64_json"))
            .or_else(|| {
                item.get("image").and_then(|img| {
                    img.get("bytesBase64Encoded")
                        .or_else(|| img.get("bytes_base64_encoded"))
                })
            })
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(data) = b64 {
            let mime = item
                .get("mimeType")
                .or_else(|| item.get("mime_type"))
                .or_else(|| {
                    item.get("image")
                        .and_then(|img| img.get("mimeType").or_else(|| img.get("mime_type")))
                })
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            images.push(ExtractedImage::Base64 {
                b64: data.to_string(),
                mime,
            });
        }
    }
    dedup_extracted_images(&mut images);
    if images.is_empty() {
        return Err("Gemini Imagen 上游未返回任何图片字节".to_string());
    }
    Ok(images)
}

/// 将下游 Gemini `:generateContent` / `:streamGenerateContent` 生图请求转换为
/// 上游 OpenAI `POST /v1/images/generations` 请求体。
pub fn build_images_request_from_gemini(
    gemini_body: &Value,
    upstream_model: &str,
) -> Result<Value, String> {
    let contents = gemini_body
        .get("contents")
        .and_then(Value::as_array)
        .filter(|c| !c.is_empty())
        .ok_or_else(|| "Gemini 生图请求缺少 contents 字段".to_string())?;

    let mut prompt_parts: Vec<String> = Vec::new();
    let mut ref_images: Vec<String> = Vec::new();

    let is_user_turn = |c: &&Value| {
        c.get("role")
            .and_then(Value::as_str)
            .is_none_or(|r| r.eq_ignore_ascii_case("user"))
    };
    if let Some(last_user) = contents.iter().rev().find(is_user_turn) {
        extract_prompt_and_images_from_gemini_content(
            last_user,
            &mut prompt_parts,
            &mut ref_images,
        );
    }
    if ref_images.is_empty() {
        for turn in contents {
            if is_user_turn(&turn) {
                let mut ignored = Vec::new();
                extract_prompt_and_images_from_gemini_content(turn, &mut ignored, &mut ref_images);
            }
        }
    }
    if prompt_parts.is_empty() {
        for turn in contents {
            extract_prompt_and_images_from_gemini_content(turn, &mut prompt_parts, &mut Vec::new());
        }
    }
    if prompt_parts.is_empty()
        && let Some(sys) = gemini_body
            .get("systemInstruction")
            .or_else(|| gemini_body.get("system_instruction"))
    {
        extract_prompt_and_images_from_gemini_content(sys, &mut prompt_parts, &mut Vec::new());
    }

    let prompt = prompt_parts.join("\n").trim().to_string();
    if prompt.is_empty() && ref_images.is_empty() {
        return Err("无法从 Gemini contents 中提取非空生图提示词或参考图".to_string());
    }
    let prompt = if prompt.is_empty() {
        "Generate an image based on the provided reference image.".to_string()
    } else {
        prompt
    };

    let mut req = Map::new();
    req.insert("model".into(), Value::String(upstream_model.to_string()));
    req.insert("prompt".into(), Value::String(prompt));
    req.insert("response_format".into(), Value::String("b64_json".into()));

    if ref_images.len() == 1 {
        req.insert("image".into(), Value::String(ref_images.remove(0)));
    } else if ref_images.len() > 1 {
        req.insert(
            "image".into(),
            Value::Array(ref_images.into_iter().map(Value::String).collect()),
        );
    }

    if let Some(cfg) = gemini_body
        .get("generationConfig")
        .or_else(|| gemini_body.get("generation_config"))
        .and_then(Value::as_object)
    {
        if let Some(count) = cfg
            .get("candidateCount")
            .or_else(|| cfg.get("candidate_count"))
            .and_then(Value::as_u64)
            .filter(|&c| c > 0)
        {
            req.insert("n".into(), Value::Number(count.into()));
        }
        if let Some(img_cfg) = cfg
            .get("imageConfig")
            .or_else(|| cfg.get("image_config"))
            .and_then(Value::as_object)
        {
            if let Some(ar) = img_cfg
                .get("aspectRatio")
                .or_else(|| img_cfg.get("aspect_ratio"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                req.insert("aspect_ratio".into(), Value::String(ar.to_string()));
            }
            if let Some(sz) = img_cfg
                .get("imageSize")
                .or_else(|| img_cfg.get("image_size"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                req.insert("resolution".into(), Value::String(sz.to_string()));
            }
        }
    }

    let mut value = Value::Object(req);
    normalize_image_request(&mut value);
    Ok(value)
}

/// 将下游 Gemini Imagen `:predict` 请求转换为上游 OpenAI `POST /v1/images/generations` 请求体。
pub fn build_images_request_from_imagen(
    imagen_body: &Value,
    upstream_model: &str,
) -> Result<Value, String> {
    let prompt = imagen_body
        .get("instances")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|first| first.get("prompt"))
        .or_else(|| imagen_body.get("prompt"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Gemini Imagen 请求缺少 instances[0].prompt".to_string())?;

    let mut req = Map::new();
    req.insert("model".into(), Value::String(upstream_model.to_string()));
    req.insert("prompt".into(), Value::String(prompt.to_string()));
    req.insert("response_format".into(), Value::String("b64_json".into()));

    if let Some(params) = imagen_body.get("parameters").and_then(Value::as_object) {
        if let Some(count) = params
            .get("sampleCount")
            .or_else(|| params.get("sample_count"))
            .and_then(Value::as_u64)
            .filter(|&c| c > 0)
        {
            req.insert("n".into(), Value::Number(count.into()));
        }
        if let Some(ar) = params
            .get("aspectRatio")
            .or_else(|| params.get("aspect_ratio"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req.insert("aspect_ratio".into(), Value::String(ar.to_string()));
        }
        if let Some(sz) = params
            .get("imageSize")
            .or_else(|| params.get("image_size"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req.insert("resolution".into(), Value::String(sz.to_string()));
        }
    }

    let mut value = Value::Object(req);
    normalize_image_request(&mut value);
    Ok(value)
}

/// 将标准 OpenAI Images 响应包装为 Gemini `GenerateContentResponse`（若上游仅返回 URL，
/// 自动执行带 SSRF 校验的安全下载并编码为 `inlineData`）。
pub async fn build_gemini_response_from_images(
    state: &SharedState,
    allow_private: bool,
    images_json: &Value,
    logical_model: &str,
    allow_text_part: bool,
) -> Result<Value, String> {
    let mut normalized = images_json.clone();
    backfill_b64_json(state, allow_private, &mut normalized, MAX_MEDIA_FETCH_BYTES).await?;
    let data = normalized
        .get("data")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
        .ok_or_else(|| "上游生图响应缺少 data 图片列表".to_string())?;

    let mut parts = Vec::with_capacity(data.len());
    for item in data {
        if allow_text_part
            && let Some(revised) = item
                .get("revised_prompt")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            parts.push(json!({ "text": revised }));
        }
        if let Some(b64) = item
            .get("b64_json")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mime = sniff_base64_image_mime(b64);
            parts.push(json!({
                "inlineData": {
                    "mimeType": mime,
                    "data": b64,
                }
            }));
        }
    }
    if !parts.iter().any(|p| p.get("inlineData").is_some()) {
        return Err("上游生图响应中未能获得有效的图片 Base64 数据".to_string());
    }

    let mut out = json!({
        "candidates": [{
            "content": {
                "role": "model",
                "parts": parts,
            },
            "finishReason": "STOP",
            "index": 0,
        }],
        "modelVersion": logical_model,
    });
    if let Some(usage) = map_image_usage_to_gemini(normalized.get("usage")) {
        out["usageMetadata"] = usage;
    }
    Ok(out)
}

/// 将 Gemini `GenerateContentResponse` 包装为 `:streamGenerateContent?alt=sse` 的 SSE 字节流。
pub fn build_gemini_sse_from_response(gemini_json: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    append_sse_data(&mut out, &gemini_json.to_string());
    out
}

/// 将标准 OpenAI Images 响应包装为 Gemini Imagen `:predict` 响应（`{"predictions": [...]}`）。
pub async fn build_imagen_response_from_images(
    state: &SharedState,
    allow_private: bool,
    images_json: &Value,
) -> Result<Value, String> {
    let mut normalized = images_json.clone();
    backfill_b64_json(state, allow_private, &mut normalized, MAX_MEDIA_FETCH_BYTES).await?;
    let data = normalized
        .get("data")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
        .ok_or_else(|| "上游生图响应缺少 data 图片列表".to_string())?;

    let mut predictions = Vec::with_capacity(data.len());
    for item in data {
        if let Some(b64) = item
            .get("b64_json")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mime = sniff_base64_image_mime(b64);
            predictions.push(json!({
                "bytesBase64Encoded": b64,
                "mimeType": mime,
            }));
        }
    }
    if predictions.is_empty() {
        return Err("上游生图响应中未能获得有效的图片 Base64 数据".to_string());
    }
    Ok(json!({ "predictions": predictions }))
}

async fn resolve_inline_image_part(
    state: &SharedState,
    allow_private: bool,
    raw: &str,
) -> Result<Value, String> {
    let trimmed = raw.trim();
    if let Some((mime, b64)) = parse_data_uri_base64(trimmed) {
        if b64.len() / 4 * 3 > MAX_MEDIA_FETCH_BYTES {
            return Err(format!("参考图片体积超过上限 {MAX_MEDIA_FETCH_BYTES} 字节"));
        }
        let mime = mime.unwrap_or_else(|| sniff_base64_image_mime(&b64).to_string());
        return Ok(json!({
            "inlineData": {
                "mimeType": mime,
                "data": b64,
            }
        }));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let (bytes, mime) = resolve_media_bytes(state, trimmed, allow_private).await?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
        return Ok(json!({
            "inlineData": {
                "mimeType": mime,
                "data": b64,
            }
        }));
    }
    // 兼容裸 Base64 图片字符串。
    let clean: String = trimmed.chars().filter(|c| !c.is_whitespace()).collect();
    if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(clean.as_bytes())
        && !bytes.is_empty()
    {
        if bytes.len() > MAX_MEDIA_FETCH_BYTES {
            return Err(format!("参考图片体积超过上限 {MAX_MEDIA_FETCH_BYTES} 字节"));
        }
        let mime = sniff_media_mime(&bytes, "image/png");
        return Ok(json!({
            "inlineData": {
                "mimeType": mime,
                "data": clean,
            }
        }));
    }
    Err("无法识别参考图片格式（支持 http/https URL、data: URI 或 Base64）".to_string())
}

fn infer_gemini_aspect_ratio_and_size(
    aspect_ratio: Option<&str>,
    resolution: Option<&str>,
    size: Option<&str>,
) -> (Option<String>, Option<String>) {
    let explicit_ar = aspect_ratio
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let parsed_wh = size.and_then(parse_wxh);
    let aspect = explicit_ar
        .or_else(|| parsed_wh.map(|(w, h)| nearest_gemini_aspect_ratio(w, h).to_string()));

    let normalize_tier = |raw: &str| -> Option<String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "1k" => Some("1K".to_string()),
            "2k" => Some("2K".to_string()),
            "4k" => Some("4K".to_string()),
            "512px" | "512" => Some("512px".to_string()),
            _ => None,
        }
    };
    let img_size = resolution
        .and_then(normalize_tier)
        .or_else(|| size.and_then(normalize_tier))
        .or_else(|| {
            parsed_wh.and_then(|(w, h)| {
                let max_dim = w.max(h);
                if max_dim >= 3200 {
                    Some("4K".to_string())
                } else if max_dim >= 1920 {
                    Some("2K".to_string())
                } else {
                    None
                }
            })
        });
    (aspect, img_size)
}

fn parse_wxh(raw: &str) -> Option<(u32, u32)> {
    let s = raw.trim();
    let (w, h) = s.split_once('x').or_else(|| s.split_once('X'))?;
    let w = w.trim().parse::<u32>().ok()?;
    let h = h.trim().parse::<u32>().ok()?;
    (w > 0 && h > 0).then_some((w, h))
}

fn nearest_gemini_aspect_ratio(w: u32, h: u32) -> &'static str {
    const RATIOS: [(&str, f64); 10] = [
        ("1:1", 1.0),
        ("16:9", 16.0 / 9.0),
        ("9:16", 9.0 / 16.0),
        ("4:3", 4.0 / 3.0),
        ("3:4", 3.0 / 4.0),
        ("3:2", 3.0 / 2.0),
        ("2:3", 2.0 / 3.0),
        ("5:4", 5.0 / 4.0),
        ("4:5", 4.0 / 5.0),
        ("21:9", 21.0 / 9.0),
    ];
    let target = f64::from(w) / f64::from(h);
    RATIOS
        .iter()
        .min_by(|a, b| (a.1 - target).abs().total_cmp(&(b.1 - target).abs()))
        .map_or("1:1", |(label, _)| *label)
}

fn collect_images_from_gemini_chunk(
    chunk: &Value,
    images: &mut Vec<ExtractedImage>,
    thought_images: &mut Vec<ExtractedImage>,
    text_buf: &mut String,
    usage: &mut Option<Value>,
    block_reason: &mut Option<String>,
) {
    if let Some(u) = chunk
        .get("usageMetadata")
        .or_else(|| chunk.get("usage_metadata"))
        && let Some(mapped) = map_gemini_usage_to_images(u)
    {
        *usage = Some(mapped);
    }
    if block_reason.is_none()
        && let Some(reason) = chunk
            .get("promptFeedback")
            .or_else(|| chunk.get("prompt_feedback"))
            .and_then(|pf| pf.get("blockReason").or_else(|| pf.get("block_reason")))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    {
        *block_reason = Some(reason.to_string());
    }
    let Some(candidates) = chunk.get("candidates").and_then(Value::as_array) else {
        return;
    };
    for cand in candidates {
        let Some(parts) = cand
            .get("content")
            .and_then(|c| c.get("parts"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for part in parts {
            let is_thought = part
                .get("thought")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if let Some(inline) = part.get("inlineData").or_else(|| part.get("inline_data"))
                && let Some(data) = inline
                    .get("data")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                let mime = inline
                    .get("mimeType")
                    .or_else(|| inline.get("mime_type"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let img = ExtractedImage::Base64 {
                    b64: data.to_string(),
                    mime,
                };
                if is_thought {
                    thought_images.push(img);
                } else {
                    images.push(img);
                }
            } else if !is_thought && let Some(t) = part.get("text").and_then(Value::as_str) {
                text_buf.push_str(t);
            }
        }
    }
}

fn finalize_gemini_extracted_images(
    mut images: Vec<ExtractedImage>,
    thought_images: Vec<ExtractedImage>,
    text_buf: &str,
    usage: Option<Value>,
    block_reason: Option<String>,
) -> Result<(Vec<ExtractedImage>, Option<Value>), String> {
    if images.is_empty() && !text_buf.is_empty() {
        extract_images_from_text(text_buf, &mut images);
    }
    if images.is_empty() && !thought_images.is_empty() {
        images = thought_images;
    }
    dedup_extracted_images(&mut images);
    if images.is_empty() {
        if let Some(reason) = block_reason {
            return Err(format!("Gemini 生图被内容安全策略拦截（{reason}）"));
        }
        return Err("Gemini 生图上游未返回任何可识别的图片数据".to_string());
    }
    Ok((images, usage))
}

fn extract_prompt_and_images_from_gemini_content(
    content: &Value,
    prompt_parts: &mut Vec<String>,
    ref_images: &mut Vec<String>,
) {
    let Some(parts) = content.get("parts").and_then(Value::as_array) else {
        return;
    };
    for part in parts {
        if let Some(t) = part
            .get("text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            prompt_parts.push(t.to_string());
        }
        if let Some(inline) = part.get("inlineData").or_else(|| part.get("inline_data"))
            && let Some(data) = inline
                .get("data")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            let mime = inline
                .get("mimeType")
                .or_else(|| inline.get("mime_type"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| sniff_base64_image_mime(data));
            ref_images.push(format!("data:{mime};base64,{data}"));
        }
        if let Some(file_data) = part.get("fileData").or_else(|| part.get("file_data"))
            && let Some(uri) = file_data
                .get("fileUri")
                .or_else(|| file_data.get("file_uri"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
        {
            ref_images.push(uri.to_string());
        }
    }
}

fn map_gemini_usage_to_images(u: &Value) -> Option<Value> {
    let obj = u.as_object()?;
    let input = obj
        .get("promptTokenCount")
        .or_else(|| obj.get("prompt_token_count"))
        .and_then(Value::as_u64);
    let output = obj
        .get("candidatesTokenCount")
        .or_else(|| obj.get("candidates_token_count"))
        .and_then(Value::as_u64);
    let total = obj
        .get("totalTokenCount")
        .or_else(|| obj.get("total_token_count"))
        .and_then(Value::as_u64)
        .or_else(|| match (input, output) {
            (Some(i), Some(o)) => Some(i.saturating_add(o)),
            _ => None,
        });
    if input.is_none() && output.is_none() && total.is_none() {
        return None;
    }
    Some(json!({
        "input_tokens": input.unwrap_or(0),
        "output_tokens": output.unwrap_or(0),
        "total_tokens": total.unwrap_or(0),
    }))
}

fn map_image_usage_to_gemini(usage: Option<&Value>) -> Option<Value> {
    let u = usage?.as_object()?;
    let prompt = u
        .get("input_tokens")
        .or_else(|| u.get("prompt_tokens"))
        .and_then(Value::as_u64);
    let candidates = u
        .get("output_tokens")
        .or_else(|| u.get("completion_tokens"))
        .and_then(Value::as_u64);
    let total =
        u.get("total_tokens")
            .and_then(Value::as_u64)
            .or_else(|| match (prompt, candidates) {
                (Some(p), Some(c)) => Some(p.saturating_add(c)),
                _ => None,
            });
    if prompt.is_none() && candidates.is_none() && total.is_none() {
        return None;
    }
    Some(json!({
        "promptTokenCount": prompt.unwrap_or(0),
        "candidatesTokenCount": candidates.unwrap_or(0),
        "totalTokenCount": total.unwrap_or(0),
    }))
}

// =============================================================================
// 通用辅助函数
// =============================================================================

fn collect_image_refs(val: &Value, out: &mut Vec<String>) {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_string());
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_image_refs(item, out);
            }
        }
        Value::Object(map) => {
            if let Some(u) = map
                .get("url")
                .or_else(|| map.get("image_url").and_then(|v| v.get("url")))
                .or_else(|| map.get("image_url"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                out.push(u.to_string());
            } else if let Some(b64) = map
                .get("b64_json")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let mime = sniff_base64_image_mime(b64);
                out.push(format!("data:{mime};base64,{b64}"));
            }
        }
        _ => {}
    }
}

/// 解析 `data:<mime>;base64,<payload>`，返回 `(Option<mime>, base64_payload)`。
pub fn parse_data_uri_base64(raw: &str) -> Option<(Option<String>, String)> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("data:")
        .or_else(|| trimmed.strip_prefix("DATA:"))?;
    let (meta, payload) = rest.split_once(',')?;
    if !meta.to_ascii_lowercase().contains(";base64") {
        return None;
    }
    let clean_b64: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    if clean_b64.is_empty() {
        return None;
    }
    let mime = meta
        .split(';')
        .next()
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(str::to_string);
    Some((mime, clean_b64))
}

fn sniff_base64_image_mime(b64: &str) -> &'static str {
    let s = b64.trim_start();
    if s.starts_with("iVBOR") {
        "image/png"
    } else if s.starts_with("/9j/") {
        "image/jpeg"
    } else if s.starts_with("R0lGOD") {
        "image/gif"
    } else if s.starts_with("UklGR") {
        "image/webp"
    } else {
        "image/png"
    }
}

fn sniff_media_mime(bytes: &[u8], fallback: &'static str) -> &'static str {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        "image/png"
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        "image/jpeg"
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        "image/gif"
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        "image/webp"
    } else if bytes.len() >= 8 && &bytes[4..8] == b"ftyp" {
        "video/mp4"
    } else if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        "video/webm"
    } else {
        fallback
    }
}

fn ext_for_mime(mime: &str) -> &'static str {
    match mime.to_ascii_lowercase().as_str() {
        "image/jpeg" | "image/jpg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "video/mp4" => "mp4",
        "video/webm" => "webm",
        "audio/mpeg" => "mp3",
        "audio/wav" => "wav",
        _ => "png",
    }
}

pub(crate) fn parse_i64_or_string(val: Option<&Value>) -> Option<i64> {
    let val = val?;
    val.as_i64()
        .or_else(|| val.as_u64().and_then(|u| i64::try_from(u).ok()))
        .or_else(|| val.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

fn parse_bool_or_string(val: Option<&Value>) -> Option<bool> {
    let val = val?;
    val.as_bool()
        .or_else(|| val.as_str().and_then(parse_str_bool))
}

fn parse_str_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_image_reference_aliases_and_aspect_ratio_size() {
        let mut body = json!({
            "model": "seedream-5-5",
            "prompt": "a cyber cat",
            "reference_images": ["https://cdn.example/a.png"],
            "aspect_ratio": "16:9",
            "resolution": "2K"
        });
        normalize_image_request(&mut body);
        assert_eq!(body["image"], "https://cdn.example/a.png");
        assert!(body.get("reference_images").is_none());
        assert_eq!(body["size"], "2560x1440");

        let mut multi = json!({
            "prompt": "blend two",
            "input_images": ["https://cdn.example/1.png", "https://cdn.example/2.png"]
        });
        normalize_image_request(&mut multi);
        assert_eq!(
            multi["image"],
            json!(["https://cdn.example/1.png", "https://cdn.example/2.png"])
        );
    }

    #[test]
    fn extracts_markdown_html_data_uri_and_sse_images() {
        let json_resp = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "Here you go:\n![cat](https://cdn.example/cat.png)\n![dog](data:image/png;base64,iVBORw0KGgo=)"
                }
            }]
        });
        let extracted = extract_images_from_chat_json(&json_resp).unwrap();
        assert_eq!(
            extracted,
            vec![
                ExtractedImage::Url("https://cdn.example/cat.png".into()),
                ExtractedImage::Base64 {
                    b64: "iVBORw0KGgo=".into(),
                    mime: Some("image/png".into()),
                }
            ]
        );

        let sse = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"![a](https://cdn.example/\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"stream.webp)\"}}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":20,\"total_tokens\":30}}\n\n",
            "data: [DONE]\n\n"
        );
        let (sse_imgs, usage) = extract_images_from_chat_sse(sse.as_bytes()).unwrap();
        assert_eq!(
            sse_imgs,
            vec![ExtractedImage::Url(
                "https://cdn.example/stream.webp".into()
            )]
        );
        assert_eq!(usage.unwrap()["total_tokens"], 30);
    }

    #[test]
    fn chat_to_images_roundtrips_json_and_sse() {
        let chat = json!({
            "model": "z-image-turbo",
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "画一只穿宇航服的猫"},
                    {"type": "image_url", "image_url": {"url": "https://cdn.example/ref.png"}}
                ]
            }],
            "aspect_ratio": "16:9",
            "resolution": "1K"
        });
        let req = build_images_request_from_chat(&chat, "upstream-z-image").unwrap();
        assert_eq!(req["model"], "upstream-z-image");
        assert_eq!(req["prompt"], "画一只穿宇航服的猫");
        assert_eq!(req["image"], "https://cdn.example/ref.png");
        assert_eq!(req["size"], "1344x768");

        let images_resp = json!({
            "created": 1_700_000_000,
            "data": [{"url": "https://cdn.example/out.png"}],
            "usage": {"input_tokens": 12, "output_tokens": 34}
        });
        let wrapped = build_chat_response_from_images(&images_resp, "z-image-turbo").unwrap();
        assert_eq!(wrapped["model"], "z-image-turbo");
        assert_eq!(
            wrapped["choices"][0]["message"]["content"],
            "![image](https://cdn.example/out.png)"
        );
        assert_eq!(wrapped["usage"]["total_tokens"], 46);

        let sse = build_chat_sse_from_images(&images_resp, "z-image-turbo", true).unwrap();
        let sse_text = String::from_utf8(sse).unwrap();
        assert!(sse_text.contains("![image](https://cdn.example/out.png)"));
        assert!(sse_text.contains("\"finish_reason\":\"stop\""));
        assert!(sse_text.contains("\"total_tokens\":46"));
        assert!(sse_text.contains("data: [DONE]"));
    }

    #[test]
    fn video_dimension_and_status_translation_work_both_ways() {
        assert_eq!(
            video_size_to_resolution_and_ratio("1920x1080"),
            (Some("1080p"), Some("16:9"))
        );
        assert_eq!(
            video_size_to_resolution_and_ratio("720x1280"),
            (Some("720p"), Some("9:16"))
        );
        assert_eq!(
            video_resolution_and_ratio_to_size(Some("720p"), Some("16:9")),
            Some("1280x720".into())
        );

        let ark_task = json!({
            "id": "cgt-123",
            "model": "seedance-upstream",
            "status": "succeeded",
            "created_at": 1000,
            "updated_at": 1060,
            "duration": 5,
            "resolution": "720p",
            "ratio": "16:9",
            "content": {"video_url": "https://cdn.example/video.mp4"}
        });
        let openai = translate_ark_task_to_openai_video(&ark_task, "seedance", None).unwrap();
        assert_eq!(openai["id"], "cgt-123");
        assert_eq!(openai["object"], "video");
        assert_eq!(openai["model"], "seedance");
        assert_eq!(openai["status"], "completed");
        assert_eq!(openai["progress"], 100);
        assert_eq!(openai["seconds"], "5");
        assert_eq!(openai["size"], "1280x720");

        let back_to_ark = translate_openai_video_to_ark_task(
            &openai,
            "seedance",
            Some("https://cdn.example/video.mp4"),
            None,
        )
        .unwrap();
        assert_eq!(back_to_ark["id"], "cgt-123");
        assert_eq!(back_to_ark["status"], "succeeded");
        assert_eq!(back_to_ark["duration"], 5);
        assert_eq!(back_to_ark["resolution"], "720p");
        assert_eq!(back_to_ark["ratio"], "16:9");
        assert_eq!(
            back_to_ark["content"]["video_url"],
            "https://cdn.example/video.mp4"
        );
    }

    #[test]
    fn gemini_image_detection_and_converters_handle_modalities_thoughts_and_imagen() {
        assert!(!request_wants_gemini_image(&json!({
            "contents": [{"role": "user", "parts": [{"text": "hello"}]}]
        })));
        assert!(!request_wants_gemini_image(&json!({
            "contents": [{"role": "user", "parts": [{"text": "hello"}]}],
            "generationConfig": {"responseModalities": ["TEXT"]}
        })));
        let img_req = json!({
            "contents": [{
                "role": "user",
                "parts": [
                    {"text": "a red panda on Mars"},
                    {"inlineData": {"mimeType": "image/png", "data": "iVBORw0KGgo="}}
                ]
            }],
            "generationConfig": {
                "responseModalities": ["TEXT", "IMAGE"],
                "candidateCount": 2,
                "imageConfig": {"aspectRatio": "16:9", "imageSize": "2K"}
            }
        });
        assert!(request_wants_gemini_image(&img_req));
        assert!(gemini_request_allows_text_modality(&img_req));
        assert!(!gemini_request_allows_text_modality(&json!({
            "generationConfig": {"responseModalities": ["IMAGE"]}
        })));

        // Gemini -> OpenAI Images 请求转换
        let oai = build_images_request_from_gemini(&img_req, "seedream-up").unwrap();
        assert_eq!(oai["model"], "seedream-up");
        assert_eq!(oai["prompt"], "a red panda on Mars");
        assert_eq!(oai["n"], 2);
        assert_eq!(oai["size"], "2560x1440");
        assert_eq!(oai["response_format"], "b64_json");
        assert_eq!(oai["image"], "data:image/png;base64,iVBORw0KGgo=");

        // Gemini 响应提取：忽略 thought: true 中间图，保留最终图并映射 usageMetadata
        let gemini_resp = json!({
            "candidates": [{
                "content": {
                    "role": "model",
                    "parts": [
                        {"thought": true, "inlineData": {"mimeType": "image/png", "data": "dGhvdWdodA=="}},
                        {"text": "Done!"},
                        {"inlineData": {"mimeType": "image/png", "data": "ZmluYWw="}}
                    ]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 14,
                "candidatesTokenCount": 1290,
                "totalTokenCount": 1304
            }
        });
        let (imgs, usage) = extract_images_from_gemini_json(&gemini_resp).unwrap();
        assert_eq!(imgs.len(), 1);
        assert_eq!(
            imgs[0],
            ExtractedImage::Base64 {
                b64: "ZmluYWw=".into(),
                mime: Some("image/png".into())
            }
        );
        let usage = usage.unwrap();
        assert_eq!(usage["input_tokens"], 14);
        assert_eq!(usage["output_tokens"], 1290);
        assert_eq!(usage["total_tokens"], 1304);

        // OpenAI Images <-> Gemini Imagen :predict
        let imagen_req = build_gemini_imagen_request(&json!({
            "prompt": "a golden fox",
            "n": 2,
            "size": "2560x1440",
            "output_format": "webp"
        }))
        .unwrap();
        assert_eq!(imagen_req["instances"][0]["prompt"], "a golden fox");
        assert_eq!(imagen_req["parameters"]["sampleCount"], 2);
        assert_eq!(imagen_req["parameters"]["aspectRatio"], "16:9");
        assert_eq!(imagen_req["parameters"]["imageSize"], "2K");
        assert_eq!(
            imagen_req["parameters"]["outputOptions"]["mimeType"],
            "image/webp"
        );

        let imagen_imgs = extract_images_from_imagen_json(&json!({
            "predictions": [
                {"bytesBase64Encoded": "iVBORw0KGgo=", "mimeType": "image/png"}
            ]
        }))
        .unwrap();
        assert_eq!(imagen_imgs.len(), 1);

        let oai_from_imagen = build_images_request_from_imagen(&imagen_req, "gpt-image-1").unwrap();
        assert_eq!(oai_from_imagen["model"], "gpt-image-1");
        assert_eq!(oai_from_imagen["prompt"], "a golden fox");
        assert_eq!(oai_from_imagen["n"], 2);
        assert_eq!(oai_from_imagen["size"], "2560x1440");
        assert_eq!(oai_from_imagen["response_format"], "b64_json");
    }

    #[tokio::test]
    async fn minimax_and_gemini_veo_video_adapters_roundtrip() {
        // 1. OpenAI Videos -> MiniMax
        let (mm_req, mm_meta) = build_minimax_video_request_from_openai(
            &json!({
                "prompt": "ocean waves at dusk",
                "seconds": "6",
                "size": "1280x720",
                "first_frame_image": "https://cdn.example/frame.png"
            }),
            None,
            "MiniMax-Hailuo-02",
        )
        .await
        .unwrap();
        assert_eq!(mm_req["model"], "MiniMax-Hailuo-02");
        assert_eq!(mm_req["prompt"], "ocean waves at dusk");
        assert_eq!(mm_req["duration"], 6);
        assert_eq!(mm_req["resolution"], "720P");
        assert_eq!(mm_req["first_frame_image"], "https://cdn.example/frame.png");
        assert_eq!(
            mm_meta.upstream_adapter.as_deref(),
            Some(VideoResourceMeta::ADAPTER_OPENAI_TO_MINIMAX)
        );

        let oai_from_mm = translate_minimax_task_to_openai_video(
            &json!({
                "task_id": "mm_123",
                "status": "Success",
                "file_id": "f_999",
                "video_width": 1280,
                "video_height": 720,
                "base_resp": {"status_code": 0}
            }),
            "hailuo-video",
            None,
            Some(&mm_meta),
        )
        .unwrap();
        assert_eq!(oai_from_mm["id"], "mm_123");
        assert_eq!(oai_from_mm["status"], "completed");
        assert_eq!(oai_from_mm["progress"], 100);
        assert_eq!(oai_from_mm["size"], "1280x720");
        assert_eq!(oai_from_mm["seconds"], "6");
        assert_eq!(
            check_minimax_base_resp_error(
                &json!({"base_resp": {"status_code": 1004, "status_msg": "bad key"}})
            ),
            Some("bad key（status_code=1004）".to_string())
        );

        let mm_create =
            translate_openai_video_to_minimax_create(&json!({"id": "vid_abc"})).unwrap();
        assert_eq!(mm_create["task_id"], "vid_abc");
        let mm_query = translate_openai_video_to_minimax_query(
            &json!({"id": "vid_abc", "status": "completed", "size": "768x1280"}),
            Some("vid_abc"),
        )
        .unwrap();
        assert_eq!(mm_query["status"], "Success");
        assert_eq!(mm_query["file_id"], "vid_abc");
        assert_eq!(mm_query["video_width"], 768);
        assert_eq!(mm_query["video_height"], 1280);

        // 2. OpenAI Videos -> Gemini Veo LRO
        let veo_id = encode_veo_video_id("models/veo-3/operations/op-1");
        assert!(!veo_id.contains('/'));
        assert!(veo_id.starts_with("veo_"));
        let (oai_from_veo, op_name) = translate_gemini_veo_op_to_openai_video(
            &json!({
                "name": "models/veo-3/operations/op-1",
                "done": true,
                "response": {
                    "generateVideoResponse": {
                        "generatedSamples": [
                            {"video": {"uri": "https://cdn.example/veo.mp4"}}
                        ]
                    }
                }
            }),
            "veo-3",
            None,
            true,
            None,
        )
        .unwrap();
        assert_eq!(op_name, "models/veo-3/operations/op-1");
        assert_eq!(oai_from_veo["id"], veo_id);
        assert_eq!(oai_from_veo["status"], "completed");
        assert_eq!(
            extract_gemini_veo_video_uri(&json!({
                "response": {"generatedVideos": [{"video": {"uri": "https://cdn.example/v2.mp4"}}]}
            })),
            Some("https://cdn.example/v2.mp4".to_string())
        );

        let veo_from_oai = translate_openai_video_to_gemini_veo_op(
            &json!({"id": "vid_veo", "status": "completed"}),
            "models/veo-3/operations/vid_veo",
            Some("https://cdn.example/out.mp4"),
        )
        .unwrap();
        assert_eq!(veo_from_oai["done"], true);
        assert_eq!(
            veo_from_oai["response"]["generateVideoResponse"]["generatedSamples"][0]["video"]["uri"],
            "https://cdn.example/out.mp4"
        );
        assert_eq!(
            video_resolution_and_ratio_to_size(Some("768P"), Some("16:9")),
            Some("1280x768".to_string())
        );
    }

    #[test]
    fn normalize_image_request_preserves_1_5k_resolution_tier() {
        let mut square = json!({
            "prompt": "test",
            "resolution": "1.5K"
        });
        normalize_image_request(&mut square);
        assert_eq!(square["size"], "1536x1536");

        let mut wide = json!({
            "prompt": "test",
            "resolution": "1.5K",
            "aspect_ratio": "16:9",
            "size": "1.5K"
        });
        normalize_image_request(&mut wide);
        assert_eq!(wide["size"], "1600x900");
    }
}
