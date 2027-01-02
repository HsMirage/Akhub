//! 下游 Sub2API 分组倍率与模型价格同步及实时门控。
//!
//! 职责边界：
//! - Akhub 定时从下游 Sub2API 拉取分组倍率与模型基准价（默认走公开
//!   `GET /api/v1/model-plaza`；配置管理员令牌后走 `GET /api/v1/admin/model-plaza`
//!   以覆盖专属/私有分组）。
//! - 热路径只读 `ArcSwap` 快照，零网络等待、零锁争用、零浮点比较（全部使用定点整数）。
//! - 评估顺序：
//!   1. 分组人工 `multiplier_limit` 仍作为绝对红线保留；
//!   2. 命中下游 Sub2API 分组后，对非按次计费模型额外校验
//!      `上游有效倍率 <= 下游分组生效倍率`；
//!   3. 若上下游都具备同计费口径的模型价格（按次/图片或 Token 输入/输出/缓存），
//!      额外校验 `上游折算 USD 实际成本 <= 下游折算 USD 售价`。
//!
//!   任一条件越线立即返回拒绝原因，由路由层跳过该上游目标或停止调用。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use arc_swap::ArcSwap;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::config::TargetView;
use crate::domain::fixed::SCALE;
use crate::domain::{Group, Multiplier};
use crate::multiplier::probe::{
    ModelPriceQuote, PriceBillingMode, choose_preferred_tier, extract_sub2api_model_quote,
    extract_sub2api_pricing_object, normalize_tier_label, parse_json_price, size_to_image_tier,
    size_to_video_tier,
};
use crate::security::{Cipher, url_guard};
use crate::storage::Store;
use crate::upstream::UpstreamClient;

/// `app_settings` 中非敏感下游定价配置的键。
pub const SETTINGS_KEY: &str = "downstream_pricing";
/// `app_settings` 中已密封的下游管理员令牌键（与本机主密钥绑定，不随备份导出）。
pub const TOKEN_KEY: &str = "downstream_pricing_token";

/// 下游接口响应体上限（8 MiB）。
const MAX_DOWNSTREAM_BODY: usize = 8 * 1024 * 1024;
/// 拉取超时（秒）。
const FETCH_TIMEOUT: Duration = Duration::from_secs(15);
/// 判断给定上游地址是否为已知官方直连域名（不提供中转站专用定价接口）。
pub(crate) fn is_official_api_host(base_url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(base_url.trim()) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    matches!(
        host.as_str(),
        "api.openai.com"
            | "api.anthropic.com"
            | "generativelanguage.googleapis.com"
            | "api.deepseek.com"
            | "api.x.ai"
            | "api.minimaxi.com"
            | "api.minimax.chat"
            | "open.bigmodel.cn"
            | "dashscope.aliyuncs.com"
            | "api.moonshot.cn"
    ) || host.ends_with(".openai.azure.com")
        || ((host.starts_with("bedrock-runtime.") || host.starts_with("bedrock."))
            && host.ends_with(".amazonaws.com"))
}

/// 默认 CNY / USD 汇率。
pub const DEFAULT_CNY_PER_USD_RAW: i64 = 7_200_000;
/// Sub2API 分组高峰时段默认时区偏移（UTC+8，Asia/Shanghai）。
const DEFAULT_PEAK_TZ_OFFSET_SECS: i64 = 8 * 3600;

/// 下游 Sub2API 定价同步配置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub allow_private_network: bool,
    #[serde(default = "default_refresh_secs")]
    pub refresh_secs: u64,
    #[serde(default = "default_cny_per_usd")]
    pub cny_per_usd: Multiplier,
    #[serde(default = "default_max_stale_secs")]
    pub max_stale_secs: u64,
    /// 高峰时段时区相对 UTC 的小时偏移（Sub2API 默认东八区 `8`）。
    #[serde(default = "default_peak_tz_offset_hours")]
    pub peak_tz_offset_hours: i32,
    /// 按次/视频模型上游缺失单价时是否严格拦截（默认开启）。
    #[serde(default = "default_true")]
    pub fail_closed_on_missing_price: bool,
    /// 下游定价快照未就绪或过期时是否严格拦截（默认开启）。
    #[serde(default = "default_true")]
    pub fail_closed_on_stale: bool,
}

fn default_true() -> bool {
    true
}

fn default_refresh_secs() -> u64 {
    300
}

fn default_cny_per_usd() -> Multiplier {
    Multiplier::from_raw(DEFAULT_CNY_PER_USD_RAW)
}

fn default_max_stale_secs() -> u64 {
    3600
}

fn default_peak_tz_offset_hours() -> i32 {
    8
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: String::new(),
            allow_private_network: false,
            refresh_secs: default_refresh_secs(),
            cny_per_usd: default_cny_per_usd(),
            max_stale_secs: default_max_stale_secs(),
            peak_tz_offset_hours: default_peak_tz_offset_hours(),
            fail_closed_on_missing_price: true,
            fail_closed_on_stale: true,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        if !(30..=3600).contains(&self.refresh_secs) {
            bail!(
                "下游定价刷新间隔必须在 30–3600 秒之间，收到 {}",
                self.refresh_secs
            );
        }
        if !(60..=86_400).contains(&self.max_stale_secs) {
            bail!(
                "下游定价最大过期告警时间必须在 60–86400 秒之间，收到 {}",
                self.max_stale_secs
            );
        }
        if self.cny_per_usd <= Multiplier::ZERO {
            bail!("CNY/USD 汇率必须大于 0");
        }
        if !(-12..=14).contains(&self.peak_tz_offset_hours) {
            bail!(
                "高峰时段时区偏移必须在 -12 到 14 小时之间，收到 {}",
                self.peak_tz_offset_hours
            );
        }
        let trimmed = self.base_url.trim();
        if self.enabled && trimmed.is_empty() {
            bail!("启用下游定价门控时必须填写 Sub2API 地址");
        }
        if !trimmed.is_empty() {
            if self.allow_private_network {
                let parsed = reqwest::Url::parse(trimmed).context("下游 Sub2API 地址无法解析")?;
                if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                    bail!("下游 Sub2API 地址只允许 http/https 且必须包含主机名");
                }
                if !parsed.username().is_empty() || parsed.password().is_some() {
                    bail!("下游 Sub2API 地址不能包含用户名或密码");
                }
            } else {
                url_guard::validate_base_url(trimmed).map_err(|e| anyhow::anyhow!("{e}"))?;
            }
        }
        Ok(())
    }

    pub fn peak_tz_offset_secs(&self) -> i64 {
        i64::from(self.peak_tz_offset_hours) * 3600
    }
}

/// 归一化下游 Sub2API 的来源（`scheme://host:effective_port`），用于令牌与快照绑定。
pub fn origin_key(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed = reqwest::Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let port = parsed.port_or_known_default()?;
    Some(format!(
        "{}://{host}:{port}",
        parsed.scheme().to_ascii_lowercase()
    ))
}

/// 从序列化的 `downstream_pricing` 配置 JSON 中提取归一化来源。
pub fn parse_config_origin(raw: &str) -> Option<String> {
    serde_json::from_str::<Config>(raw)
        .ok()
        .and_then(|cfg| origin_key(&cfg.base_url))
}

pub(crate) fn is_loopback_or_private_host(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let clean = host.trim_start_matches('[').trim_end_matches(']');
    if clean.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match clean.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V4(ip)) => ip.is_loopback() || ip.is_private() || ip.is_link_local(),
        Ok(std::net::IpAddr::V6(ip)) => {
            ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local()
        }
        Err(_) => false,
    }
}

fn ensure_transport_safe_for_token(cfg: &Config, has_token: bool) -> Result<()> {
    if !has_token {
        return Ok(());
    }
    let trimmed = cfg.base_url.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let parsed = reqwest::Url::parse(trimmed).context("下游 Sub2API 地址无法解析")?;
    if parsed.scheme().eq_ignore_ascii_case("https") {
        return Ok(());
    }
    if cfg.allow_private_network && is_loopback_or_private_host(&parsed) {
        return Ok(());
    }
    bail!("配置下游管理员令牌时必须使用 HTTPS（仅开启内网访问的回环/私有 IP 允许 HTTP）");
}

/// 高峰时段窗口（按配置的固定时区偏移解释）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeakWindow {
    pub multiplier: Multiplier,
    windows: Vec<(u32, u32)>,
}

impl PeakWindow {
    pub fn parse(start: &str, end: &str, multiplier: Multiplier) -> Option<Self> {
        let s = parse_hhmm(start)?;
        let e = parse_hhmm(end)?;
        if s == e || multiplier <= Multiplier::ZERO {
            return None;
        }
        let windows = if s < e {
            vec![(s, e)]
        } else {
            vec![(s, 86_400), (0, e)]
        };
        Some(Self {
            multiplier,
            windows,
        })
    }

    pub fn covers(&self, now_unix: i64, tz_offset_secs: i64) -> bool {
        let local = now_unix.saturating_add(tz_offset_secs);
        let secs_in_day = local.rem_euclid(86_400) as u32;
        self.windows
            .iter()
            .any(|(start, end)| secs_in_day >= *start && secs_in_day < *end)
    }
}

fn parse_hhmm(raw: &str) -> Option<u32> {
    let trimmed = raw.trim();
    let (h, m) = trimmed.split_once(':')?;
    let hour: u32 = h.trim().parse().ok()?;
    let min: u32 = m.trim().parse().ok()?;
    if hour >= 24 || min >= 60 {
        return None;
    }
    Some(hour * 3600 + min * 60)
}

/// 下游 Sub2API 单个模型的基础价格信息（未乘分组倍率）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownstreamModel {
    pub name: String,
    pub quote: ModelPriceQuote,
}

/// 下游 Sub2API 单个分组的倍率与模型价格表。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownstreamGroup {
    pub id: i64,
    pub name: String,
    pub platform: String,
    pub rate_multiplier: Multiplier,
    pub peak: Option<PeakWindow>,
    pub image_rate_independent: bool,
    pub image_rate_multiplier: Option<Multiplier>,
    pub video_rate_independent: bool,
    pub video_rate_multiplier: Option<Multiplier>,
    pub tool_rate_independent: bool,
    pub tool_rate_multiplier: Option<Multiplier>,
    /// 以小写模型名为键的索引。
    pub models: HashMap<String, DownstreamModel>,
}

impl DownstreamGroup {
    pub fn effective_rate_multiplier(&self, now_unix: i64, tz_offset_secs: i64) -> Multiplier {
        match &self.peak {
            Some(peak) if peak.covers(now_unix, tz_offset_secs) => peak.multiplier,
            _ => self.rate_multiplier,
        }
    }

    pub fn effective_multiplier_for(
        &self,
        mode: PriceBillingMode,
        now_unix: i64,
        tz_offset_secs: i64,
    ) -> Multiplier {
        match mode {
            PriceBillingMode::Image if self.image_rate_independent => self
                .image_rate_multiplier
                .unwrap_or_else(|| self.effective_rate_multiplier(now_unix, tz_offset_secs)),
            PriceBillingMode::Video if self.video_rate_independent => self
                .video_rate_multiplier
                .unwrap_or_else(|| self.effective_rate_multiplier(now_unix, tz_offset_secs)),
            _ => self.effective_rate_multiplier(now_unix, tz_offset_secs),
        }
    }

    pub fn find_model(&self, name: &str) -> Option<&DownstreamModel> {
        let key = name.trim().to_ascii_lowercase();
        if key.is_empty() {
            return None;
        }
        self.models.get(&key)
    }
}

/// 单次请求携带的按次/视频档位定价提示（从请求体零拷贝/轻量提取）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestPricingHint {
    /// 图片按次档位候选（优先 `size_to_image_tier`，不含音频 `mode`）。
    pub call_tier_candidates: Vec<String>,
    /// 非图片按次（按次视频/音频/通用）档位候选（白名单音频 `mode` + 优先 `size_to_video_tier`）。
    pub per_request_tier_candidates: Vec<String>,
    pub video_tier_candidates: Vec<String>,
}

const SUPPORTED_AUDIO_MODES: &[&str] = &[
    "audio_generation",
    "video_dubbing",
    "video_translation_dubbing",
    "audio_separation",
];

impl RequestPricingHint {
    /// 按计费模式返回对应的按次档位候选顺序：图片优先 `2k` 等图片档位，按次视频优先 `1080p` 等视频档位。
    pub fn call_candidates_for(&self, mode: PriceBillingMode) -> &[String] {
        if mode == PriceBillingMode::Image {
            &self.call_tier_candidates
        } else {
            &self.per_request_tier_candidates
        }
    }

    /// 从推理/生图/视频请求体提取档位候选键（按精确优先顺序去重）。
    pub fn from_request_body(body: &serde_json::Value) -> Self {
        Self::from_tier_fields(body, None, None)
    }

    /// 在最终投递的 JSON 中，Imagen 和 Veo 的档位可能位于 parameters 内。
    /// 只补充结算所需的信息，不改变入口的路由与价格门控。
    pub(crate) fn from_delivery(body: &serde_json::Value) -> Self {
        let image_config = body
            .get("generationConfig")
            .or_else(|| body.get("generation_config"))
            .and_then(|g| g.get("imageConfig").or_else(|| g.get("image_config")));
        let image_size = [image_config, body.get("parameters"), Some(body)]
            .into_iter()
            .flatten()
            .find_map(|config| {
                config
                    .get("imageSize")
                    .or_else(|| config.get("image_size"))
                    .and_then(serde_json::Value::as_str)
            });
        let resolution = body
            .pointer("/parameters/resolution")
            .and_then(serde_json::Value::as_str);
        Self::from_tier_fields(body, image_size, resolution)
    }

    fn from_tier_fields(
        body: &serde_json::Value,
        image_size: Option<&str>,
        resolution: Option<&str>,
    ) -> Self {
        let mut img_call_tiers = Vec::new();
        let mut per_req_tiers = Vec::new();
        let mut video_tiers = Vec::new();
        let push_unique = |list: &mut Vec<String>, raw: String| {
            let norm = normalize_tier_label(&raw);
            if !norm.is_empty() && !list.iter().any(|item| item == &norm) {
                list.push(norm);
            }
        };

        // Gemini 生图分辨率：`generationConfig.imageConfig.imageSize` 或顶层 `imageConfig.imageSize`
        for img_size in [
            image_size,
            body.get("generationConfig")
                .and_then(|g| g.get("imageConfig"))
                .and_then(|c| c.get("imageSize"))
                .and_then(serde_json::Value::as_str),
            body.get("imageConfig")
                .and_then(|c| c.get("imageSize"))
                .and_then(serde_json::Value::as_str),
            body.get("image_config")
                .and_then(|c| c.get("image_size"))
                .and_then(serde_json::Value::as_str),
        ]
        .into_iter()
        .flatten()
        {
            push_unique(&mut img_call_tiers, img_size.to_string());
            push_unique(&mut per_req_tiers, img_size.to_string());
            if let Some(mapped) = size_to_image_tier(img_size) {
                push_unique(&mut img_call_tiers, mapped.to_string());
                push_unique(&mut per_req_tiers, mapped.to_string());
            }
        }

        // OpenAI / 通用生图质量：`quality`
        if let Some(quality) = body.get("quality").and_then(serde_json::Value::as_str) {
            push_unique(&mut img_call_tiers, quality.to_string());
            push_unique(&mut per_req_tiers, quality.to_string());
        }

        // 极序音频任务模式：仅接纳受支持的音频模式白名单，且仅进入非图片按次候选。
        if let Some(mode) = body
            .get("mode")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                body.get("parameters")
                    .and_then(|p| p.get("mode"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            })
        {
            let norm_mode = normalize_tier_label(mode);
            if SUPPORTED_AUDIO_MODES.contains(&norm_mode.as_str()) {
                push_unique(&mut per_req_tiers, norm_mode);
            }
        }

        // `resolution` 优先于 `size`，避免显式分辨率（如 `1.5K` / `4K`）被比例型或默认 `size` 覆盖。
        // 图片模型优先匹配 `size_to_image_tier`（如 `1920x1080` → `2k`）；
        // 按次视频优先匹配 `size_to_video_tier`（如 `1920x1080` → `1080p`）。
        for raw in [
            body.get("resolution")
                .and_then(serde_json::Value::as_str)
                .or(resolution),
            body.get("size").and_then(serde_json::Value::as_str),
        ]
        .into_iter()
        .flatten()
        {
            push_unique(&mut img_call_tiers, raw.to_string());
            push_unique(&mut per_req_tiers, raw.to_string());
            if let Some(img_tier) = size_to_image_tier(raw) {
                push_unique(&mut img_call_tiers, img_tier.to_string());
            }
            if let Some(vid_tier) = size_to_video_tier(raw) {
                push_unique(&mut img_call_tiers, vid_tier.to_string());
                push_unique(&mut per_req_tiers, vid_tier.to_string());
                push_unique(&mut video_tiers, vid_tier.to_string());
            }
            if let Some(img_tier) = size_to_image_tier(raw) {
                push_unique(&mut per_req_tiers, img_tier.to_string());
            }
            push_unique(&mut video_tiers, raw.to_string());
        }

        Self {
            call_tier_candidates: img_call_tiers,
            per_request_tier_candidates: per_req_tiers,
            video_tier_candidates: video_tiers,
        }
    }
}

/// 下游定价门控拦截分类（便于影响预览与精准告警）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKind {
    SnapshotStale,
    BindingUnmatched,
    MissingPrice,
    PriceExceeded,
}

impl BlockKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SnapshotStale => "snapshot_stale",
            Self::BindingUnmatched => "binding_unmatched",
            Self::MissingPrice => "missing_price",
            Self::PriceExceeded => "price_exceeded",
        }
    }
}

/// 缺价拦截的来源侧（用于真实调用发生时精准决定同步下游、上游还是双侧价格）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingPriceScope {
    /// 下游 Sub2API 分组缺少该模型或缺少完整售价。
    Downstream,
    /// 上游账号缺少该模型的基准单价。
    Upstream,
    /// 上下游同时存在价格缺口（例如下游未收录该模型且上游也未同步报价，或视频分档无法配对）。
    Both,
}

impl MissingPriceScope {
    pub fn needs_downstream(self) -> bool {
        matches!(self, Self::Downstream | Self::Both)
    }

    pub fn needs_upstream(self) -> bool {
        matches!(self, Self::Upstream | Self::Both)
    }
}

/// 下游定价门控的结构化拦截结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockDecision {
    pub kind: BlockKind,
    pub missing_scope: Option<MissingPriceScope>,
    /// 只由四项 Token 单价比较填入，绝不从账号名或说明文字反推分类。
    pub(crate) token_dimension: Option<&'static str>,
    pub reason: String,
}

impl BlockDecision {
    fn new(kind: BlockKind, reason: String) -> Self {
        Self {
            kind,
            missing_scope: None,
            token_dimension: None,
            reason,
        }
    }

    fn missing_price(scope: MissingPriceScope, reason: String) -> Self {
        Self {
            kind: BlockKind::MissingPrice,
            missing_scope: Some(scope),
            token_dimension: None,
            reason,
        }
    }
}

/// 内存中的下游定价不可变快照。
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub enabled: bool,
    pub source_origin: Option<String>,
    pub cny_per_usd: Multiplier,
    pub max_stale_secs: u64,
    pub peak_tz_offset_secs: i64,
    pub fail_closed_on_missing_price: bool,
    pub fail_closed_on_stale: bool,
    pub groups: Vec<DownstreamGroup>,
    by_id: HashMap<i64, usize>,
    by_name: HashMap<String, usize>,
    // 定价门控保留既有匹配顺序，收支核算则不能将同名组的成本归给第一个。
    duplicate_names: HashSet<String>,
    pub refreshed_at: Option<i64>,
    pub last_error: Option<String>,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self::disabled()
    }
}

impl Snapshot {
    #[cfg(test)]
    pub(crate) fn from_groups_for_test(
        cfg: &Config,
        groups: Vec<DownstreamGroup>,
        refreshed_at: i64,
    ) -> Self {
        Self::from_groups(cfg, groups, refreshed_at)
    }

    fn from_groups(cfg: &Config, groups: Vec<DownstreamGroup>, refreshed_at: i64) -> Self {
        let mut by_id = HashMap::with_capacity(groups.len());
        let mut by_name = HashMap::with_capacity(groups.len());
        let mut duplicate_names = HashSet::new();
        for (idx, g) in groups.iter().enumerate() {
            if g.id > 0 {
                by_id.insert(g.id, idx);
            }
            let norm = g.name.trim().to_ascii_lowercase();
            if !norm.is_empty() {
                by_name
                    .entry(norm.clone())
                    .and_modify(|_| {
                        duplicate_names.insert(norm);
                    })
                    .or_insert(idx);
            }
        }
        Self {
            enabled: cfg.enabled,
            source_origin: origin_key(&cfg.base_url),
            cny_per_usd: cfg.cny_per_usd,
            max_stale_secs: cfg.max_stale_secs,
            peak_tz_offset_secs: cfg.peak_tz_offset_secs(),
            fail_closed_on_missing_price: cfg.fail_closed_on_missing_price,
            fail_closed_on_stale: cfg.fail_closed_on_stale,
            groups,
            by_id,
            by_name,
            duplicate_names,
            refreshed_at: Some(refreshed_at),
            last_error: None,
        }
    }

    pub fn disabled() -> Self {
        Self {
            enabled: false,
            source_origin: None,
            cny_per_usd: default_cny_per_usd(),
            max_stale_secs: default_max_stale_secs(),
            peak_tz_offset_secs: DEFAULT_PEAK_TZ_OFFSET_SECS,
            fail_closed_on_missing_price: true,
            fail_closed_on_stale: true,
            groups: Vec::new(),
            by_id: HashMap::new(),
            by_name: HashMap::new(),
            duplicate_names: HashSet::new(),
            refreshed_at: None,
            last_error: None,
        }
    }

    pub fn is_stale(&self, now_unix: i64) -> bool {
        if !self.enabled {
            return false;
        }
        match self.refreshed_at {
            Some(at) => now_unix.saturating_sub(at) > self.max_stale_secs as i64,
            None => true,
        }
    }

    pub fn has_peak_groups(&self) -> bool {
        self.groups.iter().any(|g| g.peak.is_some())
    }

    pub(crate) fn name_is_ambiguous(&self, name: &str) -> bool {
        !self.duplicate_names.is_empty()
            && self
                .duplicate_names
                .contains(&name.trim().to_ascii_lowercase())
    }

    /// 将 Akhub 分组匹配到下游 Sub2API 分组：
    /// 1. 若配置了显式 `downstream_group_id`，仅按 ID 精确匹配（未命中不回退同名分组）；
    /// 2. 否则若配置了显式 `downstream_group_name`，仅按该名称匹配（忽略大小写）；
    /// 3. 两者都未填时按 Akhub 分组名精确匹配（忽略大小写）。
    pub fn match_group(&self, group: &Group) -> Option<&DownstreamGroup> {
        if let Some(id) = group.downstream_group_id {
            return self.by_id.get(&id).and_then(|&idx| self.groups.get(idx));
        }
        if let Some(name) = group
            .downstream_group_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let key = name.to_ascii_lowercase();
            return self.by_name.get(&key).and_then(|&idx| self.groups.get(idx));
        }
        let key = group.name.trim().to_ascii_lowercase();
        self.by_name.get(&key).and_then(|&idx| self.groups.get(idx))
    }
}

/// 下游 Sub2API 某模型当前生效的售价摘要（已乘下游对应计费模式倍率并向下取整；Token 单价已折算为 USD/MTok）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownstreamSellSummary {
    pub billing_mode: PriceBillingMode,
    pub call_price: Option<Multiplier>,
    pub call_price_tiers: BTreeMap<String, Multiplier>,
    pub video_per_sec: Option<Multiplier>,
    pub video_price_tiers: BTreeMap<String, Multiplier>,
    pub input_per_mtok: Option<Multiplier>,
    pub output_per_mtok: Option<Multiplier>,
    pub cache_read_per_mtok: Option<Multiplier>,
    pub cache_write_per_mtok: Option<Multiplier>,
}

/// 只读参考。按当前下游基础售价计算已上报的缓存读取相对普通输入的价差。
/// 读写同时可核对时另给净价差。未计上下文档位和用户折扣。
#[derive(Debug, Serialize)]
pub(crate) struct CachePriceComparison {
    pub refreshed_at: i64,
    pub as_of: i64,
    pub input_usd_per_million: Multiplier,
    pub read_usd_per_million: Multiplier,
    pub estimated_read_savings_usd: f64,
    pub write_usd_per_million: Option<Multiplier>,
    pub estimated_net_savings_usd: Option<f64>,
}

/// 热路径只读视图。
#[derive(Clone)]
pub struct View {
    snapshot: Arc<Snapshot>,
}

impl View {
    pub fn empty() -> Self {
        Self {
            snapshot: Arc::new(Snapshot::disabled()),
        }
    }

    pub(crate) fn from_snapshot(snapshot: Snapshot) -> Self {
        Self {
            snapshot: Arc::new(snapshot),
        }
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// 判断当前下游快照是否已为该分组与模型命中明确的下游模型售价条目。
    pub fn has_matched_model(
        &self,
        group: &Group,
        target: &TargetView,
        logical_model_name: &str,
    ) -> bool {
        let snap = &self.snapshot;
        if !snap.enabled || !group.enforce_downstream_price || snap.groups.is_empty() {
            return false;
        }
        snap.match_group(group).is_some_and(|dg| {
            dg.find_model(logical_model_name)
                .or_else(|| dg.find_model(&target.target.upstream_model))
                .is_some()
        })
    }

    /// 计算指定目标在指定逻辑模型上的有效倍率硬门限。
    ///
    /// 1. 当下游 Sub2API 分组启用独立图片或视频倍率（如普通倍率 0.20，图片独立倍率 1.0）
    ///    且当前模型属于对应的独立图片或视频计费时，取 `group.multiplier_limit` 与下游独立
    ///    倍率的较大值，避免同步普通倍率后把仍盈利的独立媒体模型提前拦在倍率硬门之外；
    /// 2. 当上下游均具备完整可比售价（Token 四维基准价、按次价或视频按秒价）时，以**折后
    ///    实付价**为准放行：把硬门限抬高到 `group.multiplier_limit` 与“使折后成本不高于下游
    ///    售价的最大隐含倍率”的较大值，由后续 `evaluate_target_detailed` 执行精确逐维/逐档核价。
    pub fn effective_multiplier_limit_for_target(
        &self,
        group: &Group,
        target: &TargetView,
        logical_model_name: &str,
        now_unix: i64,
    ) -> Multiplier {
        let snap = &self.snapshot;
        if !snap.enabled || !group.enforce_downstream_price || snap.groups.is_empty() {
            return group.multiplier_limit;
        }
        if snap.fail_closed_on_stale && snap.is_stale(now_unix) {
            return group.multiplier_limit;
        }
        let Some(dg) = snap.match_group(group) else {
            return group.multiplier_limit;
        };
        let dm = dg
            .find_model(logical_model_name)
            .or_else(|| dg.find_model(&target.target.upstream_model));
        let mode = dm
            .map(|m| m.quote.billing_mode)
            .unwrap_or_else(|| effective_upstream_billing_mode(target));
        let tz = snap.peak_tz_offset_secs;
        let mut limit = group.multiplier_limit;
        let media_mult = match mode {
            PriceBillingMode::Image if dg.image_rate_independent => {
                Some(dg.effective_multiplier_for(PriceBillingMode::Image, now_unix, tz))
            }
            PriceBillingMode::Video if dg.video_rate_independent => {
                Some(dg.effective_multiplier_for(PriceBillingMode::Video, now_unix, tz))
            }
            _ => None,
        };
        if let Some(m) = media_mult
            && m >= Multiplier::ZERO
        {
            limit = limit.max(m);
        }
        if let Some(dm) = dm
            && let Some(implied) = implied_safe_multiplier_limit(snap, dg, dm, target, now_unix)
        {
            limit = limit.max(implied);
        }
        limit
    }

    /// 评估单个上游目标在给定逻辑模型上是否应被下游门控拦截（便捷封装，返回可读原因）。
    pub fn evaluate_target(
        &self,
        group: &Group,
        target: &TargetView,
        logical_model_name: &str,
        upstream_effective_mult: Multiplier,
        now_unix: i64,
    ) -> Option<String> {
        self.evaluate_target_detailed(
            group,
            target,
            logical_model_name,
            upstream_effective_mult,
            None,
            now_unix,
        )
        .map(|d| d.reason)
    }

    /// 完整评估单个上游目标并返回结构化拦截分类（供路由、投递前复核、`/v1/models` 过滤共用）。
    pub fn evaluate_target_detailed(
        &self,
        group: &Group,
        target: &TargetView,
        logical_model_name: &str,
        upstream_effective_mult: Multiplier,
        hint: Option<&RequestPricingHint>,
        now_unix: i64,
    ) -> Option<BlockDecision> {
        let snap = &self.snapshot;
        if !snap.enabled || !group.enforce_downstream_price {
            return None;
        }
        evaluate_snapshot(
            snap,
            snap.fail_closed_on_missing_price,
            snap.fail_closed_on_stale,
            group,
            target,
            logical_model_name,
            upstream_effective_mult,
            hint,
            now_unix,
        )
    }

    /// 模拟评估（即使全局门控当前未开启，也可配合快照与指定严格开关输出影响预览）。
    #[allow(clippy::too_many_arguments)]
    pub fn preview_target_detailed(
        &self,
        fail_closed_on_missing_price: bool,
        fail_closed_on_stale: bool,
        group: &Group,
        target: &TargetView,
        logical_model_name: &str,
        upstream_effective_mult: Multiplier,
        now_unix: i64,
    ) -> Option<BlockDecision> {
        if !group.enforce_downstream_price {
            return None;
        }
        evaluate_snapshot(
            &self.snapshot,
            fail_closed_on_missing_price,
            fail_closed_on_stale,
            group,
            target,
            logical_model_name,
            upstream_effective_mult,
            None,
            now_unix,
        )
    }

    /// 查询下游 Sub2API 在当前模型（与可选请求档位）下的有效按次售价（向下取整，1:1 中转站口径）。
    pub fn effective_sell_call_price(
        &self,
        group: &Group,
        logical_model_name: &str,
        upstream_model: &str,
        hint: Option<&RequestPricingHint>,
        now_unix: i64,
    ) -> Option<Multiplier> {
        let snap = &self.snapshot;
        if !snap.enabled || !group.enforce_downstream_price || snap.groups.is_empty() {
            return None;
        }
        let dg = snap.match_group(group)?;
        let dm = dg
            .find_model(logical_model_name)
            .or_else(|| dg.find_model(upstream_model))?;
        if !dm.quote.billing_mode.is_per_call() {
            return None;
        }
        let down_mult =
            dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, snap.peak_tz_offset_secs);
        let candidates = hint
            .map(|h| h.call_candidates_for(dm.quote.billing_mode))
            .unwrap_or(&[]);
        let (_, down_base) = dm.quote.call_price_for_candidates(candidates)?;
        if down_base < Multiplier::ZERO {
            return None;
        }
        Some(mul_floor(down_base, down_mult))
    }

    /// 查询下游 Sub2API 在当前模型下的有效售价与分档售价摘要（仅在全局与分组门控均开启时返回，用于门控/限价语义）。
    pub fn effective_sell_quote(
        &self,
        group: &Group,
        logical_model_name: &str,
        upstream_model: &str,
        now_unix: i64,
    ) -> Option<DownstreamSellSummary> {
        self.sell_quote_inner(group, logical_model_name, upstream_model, now_unix, true)
    }

    /// 查询下游 Sub2API 在当前模型下的参考售价摘要（只要存在已同步快照且命中分组/模型即返回，供管理台只读展示）。
    pub fn display_sell_quote(
        &self,
        group: &Group,
        logical_model_name: &str,
        upstream_model: &str,
        now_unix: i64,
    ) -> Option<DownstreamSellSummary> {
        self.sell_quote_inner(group, logical_model_name, upstream_model, now_unix, false)
    }

    pub(crate) fn cache_price(
        &self,
        group: &Group,
        model: &str,
        read_tokens: Option<u64>,
        write_tokens: Option<u64>,
        as_of: i64,
    ) -> Option<CachePriceComparison> {
        let snapshot = self.snapshot();
        let refreshed_at = snapshot.refreshed_at?;
        if !snapshot.enabled
            || snapshot.is_stale(as_of)
            || snapshot.last_error.is_some()
            || refreshed_at > as_of
        {
            return None;
        }
        let count = read_tokens?;
        let item = snapshot.match_group(group)?.find_model(model)?;
        // 多个账号的汇总只适用于这个逻辑模型的确切售价，不能借用另一别名的价格。
        if item.name != model || item.quote.billing_mode != PriceBillingMode::Token {
            return None;
        }
        let quote = self.display_sell_quote(group, model, model, as_of)?;
        let input = quote.input_per_mtok?;
        let read = quote.cache_read_per_mtok?;
        let saving = |price: Multiplier, tokens: u64| {
            // 单价均非负，先按定点数求差，再折算成本次上报量。
            Multiplier::from_raw(input.raw() - price.raw()).to_f64() * tokens as f64 / 1_000_000.0
        };
        let read_savings = saving(read, count);
        let net = match write_tokens {
            None => None,
            Some(0) => Some(read_savings),
            Some(w) => quote
                .cache_write_per_mtok
                .map(|price| read_savings + saving(price, w)),
        };
        Some(CachePriceComparison {
            refreshed_at,
            as_of,
            input_usd_per_million: input,
            read_usd_per_million: read,
            estimated_read_savings_usd: read_savings,
            write_usd_per_million: quote.cache_write_per_mtok,
            estimated_net_savings_usd: net,
        })
    }

    fn sell_quote_inner(
        &self,
        group: &Group,
        logical_model_name: &str,
        upstream_model: &str,
        now_unix: i64,
        require_enforced: bool,
    ) -> Option<DownstreamSellSummary> {
        let snap = &self.snapshot;
        if snap.groups.is_empty() {
            return None;
        }
        if require_enforced && (!snap.enabled || !group.enforce_downstream_price) {
            return None;
        }
        let dg = snap.match_group(group)?;
        let dm = dg
            .find_model(logical_model_name)
            .or_else(|| dg.find_model(upstream_model))?;
        let down_mult =
            dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, snap.peak_tz_offset_secs);
        let call_price = conservative_default_call_price(&dm.quote)
            .filter(|&p| p >= Multiplier::ZERO)
            .map(|p| mul_floor(p, down_mult));
        let call_price_tiers = dm
            .quote
            .call_price_tiers
            .iter()
            .filter(|(_, p)| **p >= Multiplier::ZERO)
            .map(|(k, &p)| (k.clone(), mul_floor(p, down_mult)))
            .collect();
        let video_per_sec = dm
            .quote
            .video_per_sec
            .filter(|&p| p >= Multiplier::ZERO)
            .map(|p| mul_floor(p, down_mult));
        let video_price_tiers = dm
            .quote
            .video_price_tiers
            .iter()
            .filter(|(_, p)| **p >= Multiplier::ZERO)
            .map(|(k, &p)| (k.clone(), mul_floor(p, down_mult)))
            .collect();
        let down_currency = dm.quote.normalized_currency();
        let sell_token_usd = |opt: Option<Multiplier>| {
            opt.filter(|&p| p >= Multiplier::ZERO).and_then(|p| {
                convert_sell_to_usd(mul_floor(p, down_mult), down_currency, snap.cny_per_usd)
            })
        };
        let input_per_mtok = sell_token_usd(dm.quote.input_per_mtok);
        let output_per_mtok = sell_token_usd(dm.quote.output_per_mtok);
        let cache_read_per_mtok = sell_token_usd(dm.quote.cache_read_per_mtok);
        let cache_write_per_mtok = sell_token_usd(dm.quote.cache_write_per_mtok);
        Some(DownstreamSellSummary {
            billing_mode: dm.quote.billing_mode,
            call_price,
            call_price_tiers,
            video_per_sec,
            video_price_tiers,
            input_per_mtok,
            output_per_mtok,
            cache_read_per_mtok,
            cache_write_per_mtok,
        })
    }

    /// 检查静态未封杀但某些共同档位（如 4K / 1080p）存在倒挂风险的提示文案（供管理台提示）。
    pub fn evaluate_tier_risks(
        &self,
        group: &Group,
        target: &TargetView,
        logical_model_name: &str,
        upstream_effective_mult: Multiplier,
        now_unix: i64,
    ) -> Option<String> {
        let snap = &self.snapshot;
        if !snap.enabled || !group.enforce_downstream_price || snap.groups.is_empty() {
            return None;
        }
        let dg = snap.match_group(group)?;
        let dm = dg
            .find_model(logical_model_name)
            .or_else(|| dg.find_model(&target.target.upstream_model))?;
        let tz = snap.peak_tz_offset_secs;
        let upstream_call_base = target.base_call_price().map(|(p, _)| p);
        let mut risks = Vec::new();
        if dm.quote.billing_mode.is_per_call() {
            let down_mult = dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, tz);
            for (tier, &down_base) in &dm.quote.call_price_tiers {
                let up_base_opt = target
                    .manual_call_price
                    .or_else(|| target.upstream_price.call_price_tiers.get(tier).copied())
                    .or(upstream_call_base);
                if let Some(up_base) = up_base_opt
                    && up_base > Multiplier::ZERO
                    && down_base >= Multiplier::ZERO
                {
                    let cost = up_base.mul_ceil(upstream_effective_mult);
                    let sell = mul_floor(down_base, down_mult);
                    if cost > sell {
                        risks.push(format!("{tier} 档成本 {cost} > 售价 {sell}"));
                    }
                }
            }
        } else if dm.quote.billing_mode == PriceBillingMode::Video {
            let down_mult = dg.effective_multiplier_for(PriceBillingMode::Video, now_unix, tz);
            for (tier, &down_base) in &dm.quote.video_price_tiers {
                let up_base_opt = target
                    .upstream_price
                    .video_price_tiers
                    .get(tier)
                    .copied()
                    .or(target.upstream_price.video_per_sec);
                if let Some(up_base) = up_base_opt
                    && up_base > Multiplier::ZERO
                    && down_base >= Multiplier::ZERO
                {
                    let cost = up_base.mul_ceil(upstream_effective_mult);
                    let sell = mul_floor(down_base, down_mult);
                    if cost > sell {
                        risks.push(format!("{tier} 视频 {cost}/秒 > 售价 {sell}/秒"));
                    }
                }
            }
        }
        (!risks.is_empty()).then(|| format!("部分档位倒挂：{}", risks.join("，")))
    }
}

fn has_explicit_binding(group: &Group) -> bool {
    group.downstream_group_id.is_some()
        || group
            .downstream_group_name
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
}

#[allow(clippy::too_many_arguments)]
fn evaluate_snapshot(
    snap: &Snapshot,
    fail_closed_on_missing_price: bool,
    fail_closed_on_stale: bool,
    group: &Group,
    target: &TargetView,
    logical_model_name: &str,
    upstream_effective_mult: Multiplier,
    hint: Option<&RequestPricingHint>,
    now_unix: i64,
) -> Option<BlockDecision> {
    let stale_or_empty = snap.groups.is_empty()
        || (snap.refreshed_at.is_none()
            || snap
                .refreshed_at
                .is_some_and(|at| now_unix.saturating_sub(at) > snap.max_stale_secs as i64));
    if stale_or_empty {
        if fail_closed_on_stale {
            let reason = if snap.groups.is_empty() {
                format!(
                    "下游 Sub2API 定价快照未就绪，严格模式已停调分组「{}」",
                    group.name
                )
            } else {
                format!(
                    "下游 Sub2API 定价快照已过期，严格模式已停调分组「{}」",
                    group.name
                )
            };
            return Some(BlockDecision::new(BlockKind::SnapshotStale, reason));
        }
        if snap.groups.is_empty() {
            return None;
        }
    }

    let Some(dg) = snap.match_group(group) else {
        if has_explicit_binding(group) {
            let binding_desc = match (
                group.downstream_group_id,
                group
                    .downstream_group_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
            ) {
                (Some(id), _) => format!("ID={id}"),
                (None, Some(name)) => format!("名称「{name}」"),
                (None, None) => String::new(),
            };
            return Some(BlockDecision::new(
                BlockKind::BindingUnmatched,
                format!(
                    "分组「{}」显式绑定的下游 Sub2API 分组（{binding_desc}）未命中，已停调",
                    group.name
                ),
            ));
        }
        return None;
    };

    let dm = dg
        .find_model(logical_model_name)
        .or_else(|| dg.find_model(&target.target.upstream_model));

    let upstream_call_base = target.base_call_price().map(|(p, _)| p);
    let upstream_quote = &target.upstream_price;
    let up_mode = effective_upstream_billing_mode(target);
    let is_video_model = dm.is_some_and(|m| m.quote.billing_mode == PriceBillingMode::Video)
        || up_mode == PriceBillingMode::Video;
    let is_per_call_model = !is_video_model
        && (dm.is_some_and(|m| m.quote.billing_mode.is_per_call())
            || target.manual_call_price.is_some()
            || (!target.manual_token_prices.is_any_set()
                && (upstream_quote.billing_mode.is_per_call()
                    || ((upstream_call_base.is_some()
                        || !upstream_quote.call_price_tiers.is_empty())
                        && dm.is_none_or(|m| m.quote.billing_mode != PriceBillingMode::Token)))));

    let Some(dm) = dm else {
        if !is_per_call_model && !is_video_model {
            let down_mult = dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
            if upstream_effective_mult > down_mult {
                return Some(BlockDecision::new(
                    BlockKind::PriceExceeded,
                    format!(
                        "账号「{}」有效倍率 {upstream_effective_mult} 高于下游分组「{}」倍率 {down_mult}",
                        target.account.name, dg.name
                    ),
                ));
            }
        }
        if fail_closed_on_missing_price {
            let scope = if target_has_any_upstream_price(target) {
                MissingPriceScope::Downstream
            } else {
                MissingPriceScope::Both
            };
            return Some(BlockDecision::missing_price(
                scope,
                format!(
                    "下游分组「{}」缺少模型 {logical_model_name} 的售价，缺价严格停调",
                    dg.name
                ),
            ));
        }
        return None;
    };
    let tz = snap.peak_tz_offset_secs;
    let down_model_mult = dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, tz);

    // 2. 按次 / 图片模型绝对单价对比（中转站统一口径：1 人民币 = 1 美元，不除以汇率；成本向上取整，售价向下取整）。
    if dm.quote.billing_mode.is_per_call() {
        let up_has_any_price =
            upstream_call_base.is_some() || !upstream_quote.call_price_tiers.is_empty();
        if !up_has_any_price {
            if fail_closed_on_missing_price {
                return Some(BlockDecision::missing_price(
                    MissingPriceScope::Upstream,
                    format!(
                        "账号「{}」模型 {logical_model_name} 缺失按次基准单价，严格模式已停调（请先同步或手动填写）",
                        target.account.name
                    ),
                ));
            }
            return None;
        }

        let all_call_tiers_inverted = || -> Option<BlockDecision> {
            let mut compared = 0usize;
            let mut inverted = 0usize;
            let mut first_reason = None;
            for (tier, &down_base) in &dm.quote.call_price_tiers {
                let up_base_opt = target
                    .manual_call_price
                    .or_else(|| upstream_quote.call_price_tiers.get(tier).copied())
                    .or(upstream_call_base);
                if let Some(up_base) = up_base_opt
                    && up_base > Multiplier::ZERO
                    && down_base >= Multiplier::ZERO
                {
                    compared += 1;
                    let cost = up_base.mul_ceil(upstream_effective_mult);
                    let sell = mul_floor(down_base, down_model_mult);
                    if cost > sell {
                        inverted += 1;
                        if first_reason.is_none() {
                            first_reason = Some(format!(
                                "账号「{}」模型 {logical_model_name}（{tier} 档）按次价 {cost} 高于下游「{}」售价 {sell}",
                                target.account.name, dg.name
                            ));
                        }
                    }
                }
            }
            (compared > 0 && inverted == compared).then(|| {
                BlockDecision::new(BlockKind::PriceExceeded, first_reason.unwrap_or_default())
            })
        };

        if let Some(req_hint) = hint {
            let up_cands = req_hint.call_candidates_for(target.upstream_price.billing_mode);
            let down_cands = req_hint.call_candidates_for(dm.quote.billing_mode);
            let up_resolved =
                target.effective_call_price_for_candidates(upstream_effective_mult, up_cands);
            // 若候选命中明确下游档位（如 4K）使用该档售价；未命中任何档位（无尺寸或如 "quality":"auto"）
            // 一律回退到保守默认售价，避免默认档倒挂被放行。
            let down_resolved = match dm.quote.call_price_for_candidates(down_cands) {
                Some((Some(tier), base)) => Some((Some(tier), base)),
                _ => conservative_default_call_price(&dm.quote).map(|base| (None, base)),
            };
            if let (Some((up_tier, cost)), Some((_, down_base))) =
                (up_resolved.as_ref(), down_resolved)
                && *cost > Multiplier::ZERO
                && down_base >= Multiplier::ZERO
            {
                let sell = mul_floor(down_base, down_model_mult);
                if *cost > sell {
                    let tier_label = up_tier
                        .as_deref()
                        .map(|t| format!("（{t} 档）"))
                        .unwrap_or_default();
                    return Some(BlockDecision::new(
                        BlockKind::PriceExceeded,
                        format!(
                            "账号「{}」模型 {logical_model_name}{tier_label} 按次价 {cost} 高于下游「{}」售价 {sell}",
                            target.account.name, dg.name
                        ),
                    ));
                }
            } else if up_resolved.is_none()
                && let Some(decision) = all_call_tiers_inverted()
            {
                return Some(decision);
            }
        } else {
            // 静态检查：先对比默认单价（已剔除高于全部档位的残留虚高值），再检查全部可比档位是否整体倒挂。
            if let (Some(up_base), Some(down_base)) = (upstream_call_base, dm.quote.call_price)
                && up_base > Multiplier::ZERO
                && down_base >= Multiplier::ZERO
            {
                let cost = up_base.mul_ceil(upstream_effective_mult);
                let sell = mul_floor(down_base, down_model_mult);
                if cost > sell {
                    return Some(BlockDecision::new(
                        BlockKind::PriceExceeded,
                        format!(
                            "账号「{}」模型 {logical_model_name} 按次价 {cost} 高于下游「{}」售价 {sell}",
                            target.account.name, dg.name
                        ),
                    ));
                }
            }
            if let Some(decision) = all_call_tiers_inverted() {
                return Some(decision);
            }
        }
        return None;
    }

    // 3. 视频按秒模型绝对单价对比（1:1 中转站口径，含分辨率分档与 video_rate_multiplier）。
    if dm.quote.billing_mode == PriceBillingMode::Video {
        if !upstream_quote.has_any_video_price() {
            if fail_closed_on_missing_price {
                return Some(BlockDecision::missing_price(
                    MissingPriceScope::Upstream,
                    format!(
                        "账号「{}」模型 {logical_model_name} 缺失视频按秒基准单价，严格模式已停调（请先同步）",
                        target.account.name
                    ),
                ));
            }
            return None;
        }
        let video_cands = hint
            .map(|h| h.video_tier_candidates.as_slice())
            .unwrap_or(&[]);
        // 当报价包含显式分辨率分档时，生产解析器会把默认档（如 720p）同时写入 `video_per_sec`；
        // 因此显式请求分辨率档位时，上下游若均为分档表，须在同一候选档位键上同时命中，
        // 绝不能拿上游 720p 对比下游 1080p，也不能回退到其他档位推导出的 `video_per_sec`；
        // 仅当某侧分档表为空（纯按秒一口价）时才使用其 `video_per_sec`。
        fn resolve_paired_video_tier<'a>(
            up: &'a ModelPriceQuote,
            down: &'a ModelPriceQuote,
            video_cands: &[String],
        ) -> Option<(Option<&'a str>, Multiplier, Multiplier)> {
            let up_tiered = !up.video_price_tiers.is_empty();
            let down_tiered = !down.video_price_tiers.is_empty();
            match (up_tiered, down_tiered) {
                (true, true) => {
                    for cand in video_cands {
                        let key = cand.trim().to_ascii_lowercase();
                        if let (Some((tier, up_p)), Some(&down_p)) = (
                            up.video_price_tiers.get_key_value(&key),
                            down.video_price_tiers.get(&key),
                        ) {
                            return Some((Some(tier.as_str()), *up_p, down_p));
                        }
                    }
                    None
                }
                (true, false) => {
                    let down_p = down.video_per_sec?;
                    for cand in video_cands {
                        let key = cand.trim().to_ascii_lowercase();
                        if let Some((tier, up_p)) = up.video_price_tiers.get_key_value(&key) {
                            return Some((Some(tier.as_str()), *up_p, down_p));
                        }
                    }
                    None
                }
                (false, true) => {
                    let up_p = up.video_per_sec?;
                    for cand in video_cands {
                        let key = cand.trim().to_ascii_lowercase();
                        if let Some((tier, down_p)) = down.video_price_tiers.get_key_value(&key) {
                            return Some((Some(tier.as_str()), up_p, *down_p));
                        }
                    }
                    None
                }
                (false, false) => Some((None, up.video_per_sec?, down.video_per_sec?)),
            }
        }
        let mut video_compared = false;
        if !video_cands.is_empty() {
            if let Some((up_tier, up_base, down_base)) =
                resolve_paired_video_tier(upstream_quote, &dm.quote, video_cands)
            {
                let cost = up_base.mul_ceil(upstream_effective_mult);
                video_compared = true;
                if cost > Multiplier::ZERO && down_base >= Multiplier::ZERO {
                    let sell = mul_floor(down_base, down_model_mult);
                    if cost > sell {
                        let tier_label = up_tier.map(|t| format!("（{t} 档）")).unwrap_or_default();
                        return Some(BlockDecision::new(
                            BlockKind::PriceExceeded,
                            format!(
                                "账号「{}」模型 {logical_model_name}{tier_label} 视频单价 {cost}/秒 高于下游「{}」售价 {sell}/秒",
                                target.account.name, dg.name
                            ),
                        ));
                    }
                }
            }
        } else if hint.is_some() && dm.quote.video_per_sec.is_some() {
            if let (Some(up_base), Some(down_base)) =
                (upstream_quote.video_per_sec, dm.quote.video_per_sec)
            {
                video_compared = true;
                if up_base > Multiplier::ZERO && down_base >= Multiplier::ZERO {
                    let cost = up_base.mul_ceil(upstream_effective_mult);
                    let sell = mul_floor(down_base, down_model_mult);
                    if cost > sell {
                        return Some(BlockDecision::new(
                            BlockKind::PriceExceeded,
                            format!(
                                "账号「{}」模型 {logical_model_name} 视频单价 {cost}/秒 高于下游「{}」售价 {sell}/秒",
                                target.account.name, dg.name
                            ),
                        ));
                    }
                }
            }
        } else {
            let mut compared = 0usize;
            let mut inverted = 0usize;
            let mut first_reason = None;
            for (tier, &down_base) in &dm.quote.video_price_tiers {
                let up_base_opt = upstream_quote
                    .video_price_tiers
                    .get(tier)
                    .copied()
                    .or(upstream_quote.video_per_sec);
                if let Some(up_base) = up_base_opt
                    && up_base > Multiplier::ZERO
                    && down_base >= Multiplier::ZERO
                {
                    compared += 1;
                    let cost = up_base.mul_ceil(upstream_effective_mult);
                    let sell = mul_floor(down_base, down_model_mult);
                    if cost > sell {
                        inverted += 1;
                        if first_reason.is_none() {
                            first_reason = Some(format!(
                                "账号「{}」模型 {logical_model_name}（{tier} 档）视频单价 {cost}/秒 高于下游「{}」售价 {sell}/秒",
                                target.account.name, dg.name
                            ));
                        }
                    }
                }
            }
            if compared > 0 {
                video_compared = true;
                if inverted == compared {
                    return Some(BlockDecision::new(
                        BlockKind::PriceExceeded,
                        first_reason.unwrap_or_default(),
                    ));
                }
            } else if let (Some(up_base), Some(down_base)) =
                (upstream_quote.video_per_sec, dm.quote.video_per_sec)
            {
                video_compared = true;
                if up_base > Multiplier::ZERO && down_base >= Multiplier::ZERO {
                    let cost = up_base.mul_ceil(upstream_effective_mult);
                    let sell = mul_floor(down_base, down_model_mult);
                    if cost > sell {
                        return Some(BlockDecision::new(
                            BlockKind::PriceExceeded,
                            format!(
                                "账号「{}」模型 {logical_model_name} 视频单价 {cost}/秒 高于下游「{}」售价 {sell}/秒",
                                target.account.name, dg.name
                            ),
                        ));
                    }
                }
            }
        }
        if !video_compared {
            if fail_closed_on_missing_price {
                let tier_hint = video_cands
                    .first()
                    .map(|t| format!(" {t} 档"))
                    .unwrap_or_default();
                return Some(BlockDecision::missing_price(
                    MissingPriceScope::Both,
                    format!(
                        "账号「{}」模型 {logical_model_name} 缺少{tier_hint}成对视频单价，严格模式已停调",
                        target.account.name
                    ),
                ));
            }
            if upstream_effective_mult > down_model_mult {
                return Some(BlockDecision::new(
                    BlockKind::PriceExceeded,
                    format!(
                        "账号「{}」有效倍率 {upstream_effective_mult} 高于下游分组「{}」视频倍率 {down_model_mult}，且缺少请求档位成对视频单价，无法放宽倍率上限",
                        target.account.name, dg.name
                    ),
                ));
            }
        }
        return None;
    }

    // 4. Token 模型四维折后实付价对比（输入 / 输出 / 缓存读 / 缓存写）：
    //    - 无论核心报价是否完整，先逐维比对所有已具备的上下游成对单价，已知维度超价立即拦截；
    //    - 上下游均具备完整核心 Token 报价时，以折后实付价为准放行（不再因上游倍率数字高于下游倍率误杀，
    //      同时精准拦截“低倍率 + 虚高基础单价”的亏本渠道）；
    //    - 缺失 Token 核心基础单价时，默认开启的 `fail_closed_on_missing_price` 将直接严格停调，
    //      引导管理员配置站点会话或手动填写模型价格；关闭严格模式时回退倍率上限兜底。
    if dm.quote.billing_mode == PriceBillingMode::Token {
        let down_mult = dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
        let dims = [
            (
                "输入价",
                target.effective_token_input(),
                dm.quote.input_per_mtok,
            ),
            (
                "输出价",
                target.effective_token_output(),
                dm.quote.output_per_mtok,
            ),
            (
                "缓存读价",
                target.effective_token_cache_read(),
                dm.quote.cache_read_per_mtok,
            ),
            (
                "缓存写价",
                target.effective_token_cache_write(),
                dm.quote.cache_write_per_mtok,
            ),
        ];
        for (label, up_opt, down_opt) in dims {
            let (Some((up_base, up_currency, _)), Some(down_base)) = (up_opt, down_opt) else {
                continue;
            };
            if up_base <= Multiplier::ZERO || down_base < Multiplier::ZERO {
                continue;
            }
            let up_eff_raw = up_base.mul_ceil(upstream_effective_mult);
            let down_eff_raw = mul_floor(down_base, down_model_mult);
            let up_usd = convert_cost_to_usd(up_eff_raw, up_currency, snap.cny_per_usd);
            let down_usd = convert_sell_to_usd(
                down_eff_raw,
                dm.quote.normalized_currency(),
                snap.cny_per_usd,
            );
            if let (Some(cost), Some(sell)) = (up_usd, down_usd)
                && cost > sell
            {
                return Some(BlockDecision {
                    kind: BlockKind::PriceExceeded,
                    missing_scope: None,
                    token_dimension: Some(label),
                    reason: format!(
                        "账号「{}」模型 {logical_model_name} {label}实付 ${cost}/MTok 高于下游「{}」售价 ${sell}/MTok",
                        target.account.name, dg.name
                    ),
                });
            }
        }
        if has_complete_core_token_prices(target, dm, snap.cny_per_usd) {
            // 若上游倍率高于下游分组倍率，仅当上游覆盖了下游已定价的全部 Token 维度（含缓存读/写）
            // 才允许放宽倍率上限；若下游对缓存维度有报价而上游缺失对应维度，保留原倍率硬约束防盲区倒挂。
            if upstream_effective_mult > down_mult
                && !has_all_downstream_token_dims(target, dm, snap.cny_per_usd)
            {
                return Some(BlockDecision::new(
                    BlockKind::PriceExceeded,
                    format!(
                        "账号「{}」有效倍率 {upstream_effective_mult} 高于下游分组「{}」倍率 {down_mult}，且上游缺少下游已定价的缓存单价维度，无法放宽倍率上限",
                        target.account.name, dg.name
                    ),
                ));
            }
            return None;
        }
        if fail_closed_on_missing_price {
            if dm.quote.input_per_mtok.is_none() || dm.quote.output_per_mtok.is_none() {
                let upstream_also_missing = target.effective_token_input().is_none()
                    || target.effective_token_output().is_none();
                let scope = if upstream_also_missing {
                    MissingPriceScope::Both
                } else {
                    MissingPriceScope::Downstream
                };
                return Some(BlockDecision::missing_price(
                    scope,
                    format!(
                        "下游分组「{}」缺少模型 {logical_model_name} 的完整 Token 输入/输出售价，缺价严格停调",
                        dg.name
                    ),
                ));
            }
            let hint_msg =
                if target.account.multiplier_mode == crate::domain::MultiplierMode::Sub2Api {
                    "请配置 Sub2API 站点会话或在模型管理中手动填写价格"
                } else {
                    "请等待自动同步或在模型管理中手动填写价格"
                };
            return Some(BlockDecision::missing_price(
                MissingPriceScope::Upstream,
                format!(
                    "账号「{}」模型 {logical_model_name} 缺失上游 Token 基础单价，缺价严格停调（{hint_msg}）",
                    target.account.name
                ),
            ));
        }
        if upstream_effective_mult > down_mult {
            return Some(BlockDecision::new(
                BlockKind::PriceExceeded,
                format!(
                    "账号「{}」有效倍率 {upstream_effective_mult} 高于下游分组「{}」倍率 {down_mult}",
                    target.account.name, dg.name
                ),
            ));
        }
        return None;
    }

    // 5. 下游计费模式未知时，兜底按分组倍率比较。
    if !is_per_call_model && !is_video_model {
        let down_mult = dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
        if upstream_effective_mult > down_mult {
            return Some(BlockDecision::new(
                BlockKind::PriceExceeded,
                format!(
                    "账号「{}」有效倍率 {upstream_effective_mult} 高于下游分组「{}」倍率 {down_mult}",
                    target.account.name, dg.name
                ),
            ));
        }
    }

    None
}

fn target_has_any_upstream_price(target: &TargetView) -> bool {
    target.manual_call_price.is_some()
        || target.manual_token_prices.is_any_set()
        || target.upstream_call_price.is_some()
        || target.upstream_price.has_token_prices()
        || target.upstream_price.has_any_call_price()
        || target.upstream_price.has_any_video_price()
}

pub(crate) fn effective_upstream_billing_mode(target: &TargetView) -> PriceBillingMode {
    if target.manual_call_price.is_some() {
        return PriceBillingMode::PerRequest;
    }
    if target.manual_token_prices.is_any_set() {
        return PriceBillingMode::Token;
    }
    target.upstream_price.billing_mode
}

fn is_supported_token_currency(currency: &str, cny_per_usd: Multiplier) -> bool {
    match currency.trim().to_ascii_uppercase().as_str() {
        "" | "USD" => true,
        "CNY" | "RMB" => cny_per_usd > Multiplier::ZERO,
        _ => false,
    }
}

/// 判断目标与下游 Token 模型是否具备完整的核心可比单价（下游与上游同时具备输入和输出单价且币种可折算）。
fn has_complete_core_token_prices(
    target: &TargetView,
    dm: &DownstreamModel,
    cny_per_usd: Multiplier,
) -> bool {
    if dm.quote.billing_mode != PriceBillingMode::Token {
        return false;
    }
    if !is_supported_token_currency(dm.quote.normalized_currency(), cny_per_usd) {
        return false;
    }
    let up_in = target.effective_token_input();
    let up_out = target.effective_token_output();

    dm.quote.input_per_mtok.is_some()
        && dm.quote.output_per_mtok.is_some()
        && up_in.is_some_and(|(_, cur, _)| is_supported_token_currency(cur, cny_per_usd))
        && up_out.is_some_and(|(_, cur, _)| is_supported_token_currency(cur, cny_per_usd))
}

/// 判断上游是否完整覆盖下游已定价的全部 Token 维度（在核心输入/输出基础上，下游标了缓存读或缓存写时上游也须具备）。
///
/// 仅当全部已定价维度都可核实成本不高于售价时，才允许把倍率门限放宽到超过分组倍率上限。
fn has_all_downstream_token_dims(
    target: &TargetView,
    dm: &DownstreamModel,
    cny_per_usd: Multiplier,
) -> bool {
    if !has_complete_core_token_prices(target, dm, cny_per_usd) {
        return false;
    }
    if dm.quote.cache_read_per_mtok.is_some()
        && !target
            .effective_token_cache_read()
            .is_some_and(|(_, cur, _)| is_supported_token_currency(cur, cny_per_usd))
    {
        return false;
    }
    if dm.quote.cache_write_per_mtok.is_some()
        && !target
            .effective_token_cache_write()
            .is_some_and(|(_, cur, _)| is_supported_token_currency(cur, cny_per_usd))
    {
        return false;
    }
    true
}

/// 计算“使上游折后实付价不超过下游售价”的最大隐含倍率上限（用于避免倍率硬门误杀低基准价高倍率渠道）。
fn implied_safe_multiplier_limit(
    snap: &Snapshot,
    dg: &DownstreamGroup,
    dm: &DownstreamModel,
    target: &TargetView,
    now_unix: i64,
) -> Option<Multiplier> {
    const MAX_IMPLIED_MULT_RAW: i128 = 1_000_000 * (SCALE as i128);
    let down_mult =
        dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, snap.peak_tz_offset_secs);

    if dm.quote.billing_mode == PriceBillingMode::Token {
        if !has_all_downstream_token_dims(target, dm, snap.cny_per_usd) {
            return None;
        }
        let down_currency = dm.quote.normalized_currency();
        let dims = [
            (target.effective_token_input(), dm.quote.input_per_mtok),
            (target.effective_token_output(), dm.quote.output_per_mtok),
            (
                target.effective_token_cache_read(),
                dm.quote.cache_read_per_mtok,
            ),
            (
                target.effective_token_cache_write(),
                dm.quote.cache_write_per_mtok,
            ),
        ];
        let mut min_mult: Option<i128> = None;
        let mut compared_any = false;
        for (up_opt, down_opt) in dims {
            let (Some((up_base, up_currency, _)), Some(down_base)) = (up_opt, down_opt) else {
                continue;
            };
            if down_base < Multiplier::ZERO {
                continue;
            }
            compared_any = true;
            if up_base <= Multiplier::ZERO {
                continue;
            }
            let sell_usd = convert_sell_to_usd(
                mul_floor(down_base, down_mult),
                down_currency,
                snap.cny_per_usd,
            )?;
            let numerator = match up_currency.trim().to_ascii_uppercase().as_str() {
                "" | "USD" => (sell_usd.raw() as i128).saturating_mul(SCALE as i128),
                "CNY" | "RMB" if snap.cny_per_usd > Multiplier::ZERO => {
                    (sell_usd.raw() as i128).saturating_mul(snap.cny_per_usd.raw() as i128)
                }
                _ => return None,
            };
            // 加 1 micro 缓冲避免边界取整误杀，真正精确封顶由随后的 `evaluate_snapshot` 兜底把关。
            let dim_max = (numerator / (up_base.raw() as i128))
                .saturating_add(1)
                .min(MAX_IMPLIED_MULT_RAW);
            min_mult = Some(match min_mult {
                Some(cur) => cur.min(dim_max),
                None => dim_max,
            });
        }
        if !compared_any {
            return None;
        }
        let raw = min_mult
            .unwrap_or(MAX_IMPLIED_MULT_RAW)
            .clamp(0, MAX_IMPLIED_MULT_RAW);
        return i64::try_from(raw).ok().map(Multiplier::from_raw);
    }

    if dm.quote.billing_mode.is_per_call() {
        let max_down = dm
            .quote
            .call_price_tiers
            .values()
            .copied()
            .chain(dm.quote.call_price)
            .filter(|&p| p >= Multiplier::ZERO)
            .max()?;
        let min_up = target.manual_call_price.or_else(|| {
            target
                .upstream_price
                .call_price_tiers
                .values()
                .copied()
                .chain(target.upstream_call_price)
                .filter(|&p| p > Multiplier::ZERO)
                .min()
        });
        let sell = mul_floor(max_down, down_mult);
        let raw = match min_up {
            Some(up) if up > Multiplier::ZERO => {
                ((sell.raw() as i128).saturating_mul(SCALE as i128) / (up.raw() as i128))
                    .saturating_add(1)
                    .min(MAX_IMPLIED_MULT_RAW)
            }
            _ if target.base_call_price().is_some()
                || !target.upstream_price.call_price_tiers.is_empty() =>
            {
                MAX_IMPLIED_MULT_RAW
            }
            _ => return None,
        };
        return i64::try_from(raw).ok().map(Multiplier::from_raw);
    }

    if dm.quote.billing_mode == PriceBillingMode::Video {
        let max_down = dm
            .quote
            .video_price_tiers
            .values()
            .copied()
            .chain(dm.quote.video_per_sec)
            .filter(|&p| p >= Multiplier::ZERO)
            .max()?;
        let min_up = target
            .upstream_price
            .video_price_tiers
            .values()
            .copied()
            .chain(target.upstream_price.video_per_sec)
            .filter(|&p| p > Multiplier::ZERO)
            .min();
        let sell = mul_floor(max_down, down_mult);
        let raw = match min_up {
            Some(up) if up > Multiplier::ZERO => {
                ((sell.raw() as i128).saturating_mul(SCALE as i128) / (up.raw() as i128))
                    .saturating_add(1)
                    .min(MAX_IMPLIED_MULT_RAW)
            }
            _ if target.upstream_price.has_any_video_price() => MAX_IMPLIED_MULT_RAW,
            _ => return None,
        };
        return i64::try_from(raw).ok().map(Multiplier::from_raw);
    }

    None
}

/// 进程级下游定价快照注册表（带配置代次防止过期刷新覆盖新决策，并串行化刷新避免同源退序）。
pub struct Registry {
    current: ArcSwap<Snapshot>,
    generation: std::sync::atomic::AtomicU64,
    commit_lock: Mutex<()>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

/// 下游 Sub2API 定价刷新提交结果，区分真正提交、保留旧快照与代次冲突。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOutcome {
    Committed(usize),
    KeptStale(String),
    GenerationMismatch,
}

impl Registry {
    pub fn new() -> Self {
        Self {
            current: ArcSwap::from_pointee(Snapshot::disabled()),
            generation: std::sync::atomic::AtomicU64::new(0),
            commit_lock: Mutex::new(()),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn bump_generation(&self) -> u64 {
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1
    }

    pub fn view(&self) -> View {
        View {
            snapshot: self.current.load_full(),
        }
    }

    pub fn replace_success(&self, cfg: &Config, groups: Vec<DownstreamGroup>, now_unix: i64) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        let current_gen = self.generation();
        let _ = self.replace_success_locked(current_gen, cfg, groups, now_unix);
    }

    pub fn replace_success_if_gen(
        &self,
        expected_gen: u64,
        cfg: &Config,
        groups: Vec<DownstreamGroup>,
        now_unix: i64,
    ) -> bool {
        !matches!(
            self.replace_success_if_gen_detailed(expected_gen, cfg, groups, now_unix),
            RefreshOutcome::GenerationMismatch
        )
    }

    pub fn replace_success_if_gen_detailed(
        &self,
        expected_gen: u64,
        cfg: &Config,
        groups: Vec<DownstreamGroup>,
        now_unix: i64,
    ) -> RefreshOutcome {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.generation() != expected_gen {
            return RefreshOutcome::GenerationMismatch;
        }
        self.replace_success_locked(expected_gen, cfg, groups, now_unix)
    }

    fn replace_success_locked(
        &self,
        _gen: u64,
        cfg: &Config,
        groups: Vec<DownstreamGroup>,
        now_unix: i64,
    ) -> RefreshOutcome {
        let next_origin = origin_key(&cfg.base_url);
        let prev = self.current.load_full();
        // 同源刷新若异常返回空分组列表，保留原快照并记录错误，避免静默取消门控保护。
        if groups.is_empty() && prev.source_origin == next_origin && !prev.groups.is_empty() {
            let reason = "下游 Sub2API 返回空分组列表，已保留原快照".to_string();
            let mut next = (*prev).clone();
            next.enabled = cfg.enabled;
            next.cny_per_usd = cfg.cny_per_usd;
            next.max_stale_secs = cfg.max_stale_secs;
            next.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
            next.fail_closed_on_missing_price = cfg.fail_closed_on_missing_price;
            next.fail_closed_on_stale = cfg.fail_closed_on_stale;
            next.last_error = Some(reason.clone());
            self.current.store(Arc::new(next));
            return RefreshOutcome::KeptStale(reason);
        }
        let count = groups.len();
        self.current
            .store(Arc::new(Snapshot::from_groups(cfg, groups, now_unix)));
        RefreshOutcome::Committed(count)
    }

    pub fn replace_disabled(&self, cfg: &Config) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.bump_generation();
        let mut snap = Snapshot::disabled();
        snap.cny_per_usd = cfg.cny_per_usd;
        snap.max_stale_secs = cfg.max_stale_secs;
        snap.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
        snap.fail_closed_on_missing_price = cfg.fail_closed_on_missing_price;
        snap.fail_closed_on_stale = cfg.fail_closed_on_stale;
        self.current.store(Arc::new(snap));
    }

    pub fn replace_disabled_if_gen(&self, expected_gen: u64, cfg: &Config) -> bool {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.generation() != expected_gen {
            return false;
        }
        self.bump_generation();
        let mut snap = Snapshot::disabled();
        snap.cny_per_usd = cfg.cny_per_usd;
        snap.max_stale_secs = cfg.max_stale_secs;
        snap.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
        snap.fail_closed_on_missing_price = cfg.fail_closed_on_missing_price;
        snap.fail_closed_on_stale = cfg.fail_closed_on_stale;
        self.current.store(Arc::new(snap));
        true
    }

    pub fn clear_for_config_change(&self, cfg: &Config) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.bump_generation();
        let mut snap = Snapshot::disabled();
        snap.enabled = cfg.enabled;
        snap.source_origin = origin_key(&cfg.base_url);
        snap.cny_per_usd = cfg.cny_per_usd;
        snap.max_stale_secs = cfg.max_stale_secs;
        snap.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
        snap.fail_closed_on_missing_price = cfg.fail_closed_on_missing_price;
        snap.fail_closed_on_stale = cfg.fail_closed_on_stale;
        self.current.store(Arc::new(snap));
    }

    pub fn record_error(&self, cfg: &Config, err: String) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        let current_gen = self.generation();
        let _ = self.record_error_locked(current_gen, cfg, err);
    }

    /// 同源配置变更（如切换严格拦截开关、调整过期阈值或汇率）时，保留已有分组快照并立即同步运行参数。
    pub fn apply_runtime_flags(&self, cfg: &Config) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.bump_generation();
        let next_origin = origin_key(&cfg.base_url);
        let prev = self.current.load_full();
        let mut next = if prev.source_origin == next_origin {
            (*prev).clone()
        } else {
            Snapshot::disabled()
        };
        next.enabled = cfg.enabled;
        next.source_origin = next_origin;
        next.cny_per_usd = cfg.cny_per_usd;
        next.max_stale_secs = cfg.max_stale_secs;
        next.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
        next.fail_closed_on_missing_price = cfg.fail_closed_on_missing_price;
        next.fail_closed_on_stale = cfg.fail_closed_on_stale;
        self.current.store(Arc::new(next));
    }

    pub fn record_error_if_gen(&self, expected_gen: u64, cfg: &Config, err: String) -> bool {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.generation() != expected_gen {
            return false;
        }
        self.record_error_locked(expected_gen, cfg, err)
    }

    fn record_error_locked(&self, _gen: u64, cfg: &Config, err: String) -> bool {
        let next_origin = origin_key(&cfg.base_url);
        let prev = self.current.load_full();
        let same_origin = prev.source_origin == next_origin;
        let mut next = if same_origin {
            (*prev).clone()
        } else {
            // 更换下游站点后首次刷新失败：绝不把旧站点的分组倍率和价格套用到新站点。
            Snapshot::disabled()
        };
        next.enabled = cfg.enabled;
        next.source_origin = next_origin;
        next.cny_per_usd = cfg.cny_per_usd;
        next.max_stale_secs = cfg.max_stale_secs;
        next.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
        next.fail_closed_on_missing_price = cfg.fail_closed_on_missing_price;
        next.fail_closed_on_stale = cfg.fail_closed_on_stale;
        next.last_error = Some(crate::security::redact::text(&err));
        self.current.store(Arc::new(next));
        true
    }
}

/// 唤醒下游定价后台刷新循环的句柄。
#[derive(Clone, Default)]
pub struct RefreshHandle {
    wake: Arc<tokio::sync::Notify>,
    force: Arc<Mutex<bool>>,
}

impl RefreshHandle {
    pub fn trigger(&self) {
        if let Ok(mut flag) = self.force.lock() {
            *flag = true;
        }
        self.wake.notify_one();
    }

    pub fn take_force(&self) -> bool {
        self.force
            .lock()
            .map(|mut f| std::mem::take(&mut *f))
            .unwrap_or(false)
    }

    pub async fn notified(&self) {
        self.wake.notified().await;
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct SealedTokenEnvelope {
    origin: String,
    token: String,
}

fn encode_token_envelope(cipher: &Cipher, base_url: &str, token: &str) -> Result<String> {
    let origin = origin_key(base_url).context("配置下游管理员令牌前必须先填写合法 Sub2API 地址")?;
    let payload = serde_json::to_vec(&SealedTokenEnvelope {
        origin,
        token: token.to_string(),
    })
    .context("序列化下游令牌信封失败")?;
    let sealed = cipher.seal(&payload)?;
    Ok(base64::engine::general_purpose::STANDARD.encode(sealed))
}

fn decode_token_envelope(
    cipher: &Cipher,
    encoded: &str,
    cfg_origin: Option<&str>,
) -> Option<String> {
    let trimmed_enc = encoded.trim();
    if trimmed_enc.is_empty() {
        return None;
    }
    let expected_origin = cfg_origin?;
    let sealed = base64::engine::general_purpose::STANDARD
        .decode(trimmed_enc)
        .ok()?;
    let plain = cipher.open(&sealed).ok()?;
    let env: SealedTokenEnvelope = serde_json::from_slice(&plain).ok()?;
    if env.origin != expected_origin {
        return None;
    }
    let token = env.token.trim();
    (!token.is_empty()).then(|| token.to_string())
}

/// 从 `app_settings` 单次原子读取下游配置与绑定到同一来源的已密封管理员令牌。
pub async fn load_config(store: &Store, cipher: &Cipher) -> Result<(Config, Option<String>)> {
    let rows = store.app_settings_pair(SETTINGS_KEY, TOKEN_KEY).await?;
    let cfg = match rows.0 {
        Some(raw) => serde_json::from_str::<Config>(&raw).context("解析下游定价配置失败")?,
        None => Config::default(),
    };
    let cfg_origin = origin_key(&cfg.base_url);
    let token = rows
        .1
        .as_deref()
        .and_then(|enc| decode_token_envelope(cipher, enc, cfg_origin.as_deref()));
    Ok((cfg, token))
}

/// 在已开启的配置事务内原子写入配置与来源绑定的密封令牌。
///
/// 若 `base_url` 的归一化来源变化且未同时提供新令牌，自动清空旧令牌，防止跨站发送凭据。
/// 返回保存后是否持有与新来源匹配的令牌。
pub async fn save_config_in_tx(
    tx: &mut crate::storage::config::ConfigTx,
    cipher: &Cipher,
    old_cfg: &Config,
    cfg: &Config,
    token_update: Option<Option<&str>>,
    existing_token_present: bool,
) -> Result<bool> {
    cfg.validate()?;
    let old_origin = origin_key(&old_cfg.base_url);
    let new_origin = origin_key(&cfg.base_url);
    let origin_changed = old_origin != new_origin;

    let effective_has_token = match token_update {
        Some(None) => false,
        Some(Some(raw)) => !raw.trim().is_empty(),
        None => !origin_changed && existing_token_present,
    };
    ensure_transport_safe_for_token(cfg, effective_has_token)?;

    let json = serde_json::to_string(cfg).context("序列化下游定价配置失败")?;
    tx.set_app_setting(SETTINGS_KEY, &json).await?;
    match token_update {
        None => {
            if origin_changed {
                tx.set_app_setting(TOKEN_KEY, "").await?;
            }
        }
        Some(None) => {
            tx.set_app_setting(TOKEN_KEY, "").await?;
        }
        Some(Some(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                tx.set_app_setting(TOKEN_KEY, "").await?;
            } else {
                let encoded = encode_token_envelope(cipher, &cfg.base_url, trimmed)?;
                tx.set_app_setting(TOKEN_KEY, &encoded).await?;
            }
        }
    }
    Ok(effective_has_token)
}

/// 在单个 SQLite 写事务内原子保存非敏感配置与可选管理员令牌（供测试与内部工具复用）。
pub async fn save_config(
    store: &Store,
    cipher: &Cipher,
    cfg: &Config,
    token_update: Option<Option<&str>>,
) -> Result<()> {
    let (old_cfg, existing_token) = load_config(store, cipher).await?;
    cfg.validate()?;
    let old_origin = origin_key(&old_cfg.base_url);
    let new_origin = origin_key(&cfg.base_url);
    let origin_changed = old_origin != new_origin;

    let effective_has_token = match token_update {
        Some(None) => false,
        Some(Some(raw)) => !raw.trim().is_empty(),
        None => !origin_changed && existing_token.is_some(),
    };
    ensure_transport_safe_for_token(cfg, effective_has_token)?;

    let json = serde_json::to_string(cfg).context("序列化下游定价配置失败")?;
    let next_token_encoded = match token_update {
        None => origin_changed.then(String::new),
        Some(None) => Some(String::new()),
        Some(Some(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Some(String::new())
            } else {
                Some(encode_token_envelope(cipher, &cfg.base_url, trimmed)?)
            }
        }
    };
    let mut pairs: Vec<(&str, &str)> = vec![(SETTINGS_KEY, json.as_str())];
    if let Some(tok_val) = next_token_encoded.as_deref() {
        pairs.push((TOKEN_KEY, tok_val));
    }
    store.set_app_settings_atomic(&pairs).await?;
    Ok(())
}

/// 立即拉取下游 Sub2API 分组倍率与模型价格并更新注册表（串行化拉取与校验代次，避免并发刷新乱序覆盖）。
pub async fn refresh_once(
    store: &Store,
    cipher: &Cipher,
    upstream: &UpstreamClient,
    registry: &Registry,
) -> Result<usize> {
    let _refresh_guard = registry.refresh_lock.lock().await;
    let start_gen = registry.generation();
    let (cfg, token) = load_config(store, cipher).await?;
    if !cfg.enabled {
        let _ = registry.replace_disabled_if_gen(start_gen, &cfg);
        return Ok(0);
    }
    cfg.validate()?;
    match fetch_downstream_groups(upstream, &cfg, token.as_deref()).await {
        Ok(groups) => {
            let count = groups.len();
            let _ = registry.replace_success_if_gen(
                start_gen,
                &cfg,
                groups,
                OffsetDateTime::now_utc().unix_timestamp(),
            );
            Ok(count)
        }
        Err(err) => {
            let _ = registry.record_error_if_gen(start_gen, &cfg, format!("{err:#}"));
            Err(err)
        }
    }
}

/// 将开启下游门控且命中 Sub2API 分组的 Akhub 分组 `multiplier_limit` 自动同步为下游生效倍率。
///
/// 写事务内会重新读取最新的下游定价快照并校验全局启用状态与时效，防止全局关闭或换源后被旧快照覆盖。
pub async fn sync_group_multipliers_from_downstream(state: &crate::app::AppState) -> usize {
    let view = state.runtime.downstream.view();
    let snap = view.snapshot();
    let now_unix = crate::storage::now_unix();
    if !snap.enabled || snap.groups.is_empty() || snap.is_stale(now_unix) {
        return 0;
    }
    let current = state.config.current();
    let has_diff = current.groups.iter().any(|gv| {
        if !gv.group.enforce_downstream_price {
            return false;
        }
        let Some(dg) = snap.match_group(&gv.group) else {
            return false;
        };
        let target_limit = dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
        target_limit >= Multiplier::ZERO && target_limit != gv.group.multiplier_limit
    });
    drop(current);
    if !has_diff {
        return 0;
    }
    let res = state
        .write_config(
            crate::config::Revision::Background,
            async |tx| -> Result<Vec<(String, Multiplier, Multiplier, String)>> {
                let latest_view = state.runtime.downstream.view();
                let latest_snap = latest_view.snapshot();
                let commit_now = crate::storage::now_unix();
                let persisted_cfg = match tx.get_app_setting(SETTINGS_KEY).await? {
                    Some(raw) => serde_json::from_str::<Config>(&raw).unwrap_or_default(),
                    None => Config::default(),
                };
                if !persisted_cfg.enabled
                    || origin_key(&persisted_cfg.base_url) != latest_snap.source_origin
                {
                    return Ok(Vec::new());
                }
                if !latest_snap.enabled
                    || latest_snap.groups.is_empty()
                    || latest_snap.is_stale(commit_now)
                {
                    return Ok(Vec::new());
                }
                let groups = tx.list_groups().await?;
                let mut changed = Vec::new();
                for mut group in groups {
                    if !group.enforce_downstream_price {
                        continue;
                    }
                    let Some(dg) = latest_snap.match_group(&group) else {
                        continue;
                    };
                    let target_limit =
                        dg.effective_rate_multiplier(commit_now, latest_snap.peak_tz_offset_secs);
                    if target_limit >= Multiplier::ZERO && target_limit != group.multiplier_limit {
                        let old_limit = group.multiplier_limit;
                        group.multiplier_limit = target_limit;
                        tx.update_group(&group).await?;
                        changed.push((group.name, old_limit, target_limit, dg.name.clone()));
                    }
                }
                Ok(changed)
            },
        )
        .await;
    match res {
        Ok(changed) => {
            for (group_name, old_limit, new_limit, downstream_name) in &changed {
                tracing::info!(
                    group = %group_name,
                    downstream_group = %downstream_name,
                    old_limit = %old_limit,
                    new_limit = %new_limit,
                    "已按 Sub2API 下游分组自动同步分组倍率上限"
                );
            }
            changed.len()
        }
        Err(error) => {
            tracing::warn!(%error, "按 Sub2API 下游分组自动同步分组倍率上限失败");
            0
        }
    }
}

/// 手动刷新下游 Sub2API 分组定价：即使门控尚未开启（`!cfg.enabled`），只要填写了地址，
/// 仍拉取并写入预览快照（此时 `snap.enabled == false`，绝不拦截线上流量，仅供上线前影响预览）。
pub async fn refresh_for_preview_or_live(
    store: &Store,
    cipher: &Cipher,
    upstream: &UpstreamClient,
    registry: &Registry,
) -> Result<usize> {
    let (count, _outcome) =
        refresh_for_preview_or_live_inner(store, cipher, upstream, registry).await?;
    Ok(count)
}

/// 手动刷新下游 Sub2API 分组定价并返回实际提交结果，避免将保留旧快照或代次冲突误报为已同步。
pub async fn refresh_for_preview_or_live_detailed(
    store: &Store,
    cipher: &Cipher,
    upstream: &UpstreamClient,
    registry: &Registry,
) -> Result<RefreshOutcome> {
    let (_count, outcome) =
        refresh_for_preview_or_live_inner(store, cipher, upstream, registry).await?;
    Ok(outcome)
}

async fn refresh_for_preview_or_live_inner(
    store: &Store,
    cipher: &Cipher,
    upstream: &UpstreamClient,
    registry: &Registry,
) -> Result<(usize, RefreshOutcome)> {
    let start_gen = registry.generation();
    let (cfg, token) = load_config(store, cipher).await?;
    if cfg.base_url.trim().is_empty() {
        bail!("请先填写下游 Sub2API 地址");
    }
    cfg.validate()?;
    match fetch_downstream_groups(upstream, &cfg, token.as_deref()).await {
        Ok(groups) => {
            let count = groups.len();
            let outcome = registry.replace_success_if_gen_detailed(
                start_gen,
                &cfg,
                groups,
                OffsetDateTime::now_utc().unix_timestamp(),
            );
            Ok((count, outcome))
        }
        Err(err) => {
            let _ = registry.record_error_if_gen(start_gen, &cfg, format!("{err:#}"));
            Err(err)
        }
    }
}

/// 调用下游 Sub2API 模型广场接口（有令牌走 `/api/v1/admin/model-plaza`，无令牌走公开 `/api/v1/model-plaza`）。
pub async fn fetch_downstream_groups(
    client: &UpstreamClient,
    cfg: &Config,
    admin_token: Option<&str>,
) -> Result<Vec<DownstreamGroup>> {
    let token = admin_token.map(str::trim).filter(|s| !s.is_empty());
    let path = if token.is_some() {
        "api/v1/admin/model-plaza"
    } else {
        "api/v1/model-plaza"
    };
    let bytes = fetch_sub2api(client, cfg, token, path, &[]).await?;
    parse_sub2api_downstream_plaza(&bytes)
}

/// 只允许代码指定路径。模型广场和经营报表共用令牌来源、传输限制、鉴权与响应上限。
pub(crate) async fn fetch_sub2api(
    client: &UpstreamClient,
    cfg: &Config,
    token: Option<&str>,
    path: &'static str,
    query: &[(&str, &str)],
) -> Result<Vec<u8>> {
    ensure_transport_safe_for_token(cfg, token.is_some())?;
    let base = cfg.base_url.trim().trim_end_matches('/');
    let base = base
        .strip_suffix("/v1")
        .unwrap_or(base)
        .trim_end_matches('/');
    let mut url =
        reqwest::Url::parse(&format!("{base}/{path}")).context("下游 Sub2API 地址非法")?;
    if !query.is_empty() {
        url.query_pairs_mut().extend_pairs(query);
    }
    url_guard::assert_resolvable(&url, cfg.allow_private_network).await?;

    let auth_modes: Vec<Option<bool>> = match token {
        Some(t) if t.starts_with("Bearer ") || t.matches('.').count() == 2 => {
            vec![Some(true), Some(false)]
        }
        Some(_) => vec![Some(false), Some(true)],
        None => vec![None],
    };

    let mut last_err = None;
    for (idx, mode) in auth_modes.iter().copied().enumerate() {
        let mut req = client
            .http_for(cfg.allow_private_network)
            .get(url.clone())
            .header(reqwest::header::ACCEPT, "application/json")
            .timeout(FETCH_TIMEOUT);
        if let (Some(use_bearer), Some(t)) = (mode, token) {
            let clean = t.strip_prefix("Bearer ").map(str::trim).unwrap_or(t);
            req = if use_bearer {
                req.bearer_auth(clean)
            } else {
                req.header("x-api-key", clean)
            };
        }
        let resp = req
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", crate::security::redact::text(&e.to_string())))
            .context("请求下游 Sub2API 失败")?;
        let status = resp.status();
        if matches!(status.as_u16(), 401 | 403) && idx + 1 < auth_modes.len() {
            last_err = Some(anyhow::anyhow!("下游 Sub2API 返回 HTTP {status}"));
            continue;
        }
        if !status.is_success() {
            bail!("下游 Sub2API 返回 HTTP {status}");
        }
        if let Some(len) = resp.content_length()
            && len as usize > MAX_DOWNSTREAM_BODY
        {
            bail!("下游 Sub2API 响应体超过上限");
        }
        return read_body_capped(resp, MAX_DOWNSTREAM_BODY).await;
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("请求下游 Sub2API 失败")))
}

async fn read_body_capped(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.context("读取下游 Sub2API 响应流失败")? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            bail!("下游 Sub2API 响应体超过上限");
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// 解析 Sub2API `/api/v1/model-plaza` 或 `/api/v1/admin/model-plaza` JSON 响应。
pub fn parse_sub2api_downstream_plaza(body: &[u8]) -> Result<Vec<DownstreamGroup>> {
    let value: serde_json::Value =
        serde_json::from_slice(body).context("下游 Sub2API 模型广场不是合法 JSON")?;
    let groups_raw = value
        .get("data")
        .and_then(|d| d.get("groups"))
        .and_then(serde_json::Value::as_array)
        .or_else(|| value.get("groups").and_then(serde_json::Value::as_array))
        .context("下游 Sub2API 模型广场缺少 groups 数组")?;

    let mut out = Vec::with_capacity(groups_raw.len());
    for g in groups_raw {
        let Some(name) = g
            .get("name")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let id = g.get("id").and_then(serde_json::Value::as_i64).unwrap_or(0);
        let platform = g
            .get("platform")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let rate_multiplier = g
            .get("rate_multiplier")
            .or_else(|| g.get("multiplier"))
            .and_then(parse_json_price)
            .unwrap_or(Multiplier::ZERO);
        let peak_enabled = g
            .get("peak_rate_enabled")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let peak = if peak_enabled {
            let start = g
                .get("peak_start")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let end = g
                .get("peak_end")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let mult = g
                .get("peak_rate_multiplier")
                .and_then(parse_json_price)
                .unwrap_or(Multiplier::ZERO);
            PeakWindow::parse(start, end, mult)
        } else {
            None
        };

        let group_img_1k = g.get("image_price_1k").and_then(parse_json_price);
        let group_img_2k = g.get("image_price_2k").and_then(parse_json_price);
        let group_img_4k = g.get("image_price_4k").and_then(parse_json_price);
        let mut models = HashMap::new();
        if let Some(arr) = g.get("models").and_then(serde_json::Value::as_array) {
            for m in arr {
                let Some(mname) = m
                    .get("name")
                    .or_else(|| m.get("id"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let pricing = m.get("pricing").unwrap_or(m);
                let mut call_price = extract_sub2api_pricing_object(pricing);
                // 若 Sub2API 图片/按次模型仅通过 intervals 给出分档价，与探针使用同源优选档位逻辑。
                if call_price.is_none()
                    && let Some(ivs) = pricing
                        .get("intervals")
                        .and_then(serde_json::Value::as_array)
                {
                    let mut cands = Vec::new();
                    for iv in ivs {
                        if let Some(p) = iv.get("per_request_price").and_then(parse_json_price) {
                            let label = iv.get("tier_label").and_then(serde_json::Value::as_str);
                            cands.push((label, p));
                        }
                    }
                    call_price = choose_preferred_tier(&cands);
                }
                let Some(mut quote) = extract_sub2api_model_quote(pricing, call_price) else {
                    continue;
                };
                if quote.billing_mode == PriceBillingMode::Image {
                    if let Some(p) = group_img_1k {
                        quote.call_price_tiers.entry("1k".into()).or_insert(p);
                    }
                    if let Some(p) = group_img_2k {
                        quote.call_price_tiers.entry("2k".into()).or_insert(p);
                    }
                    if let Some(p) = group_img_4k {
                        quote.call_price_tiers.entry("4k".into()).or_insert(p);
                    }
                    if quote.call_price.is_none() {
                        quote.call_price = group_img_1k.or(group_img_2k).or(group_img_4k);
                    }
                }
                // 下游售价静态默认价不得高于所有分档最高价（剔除历史残留虚高默认价，同时保留存在盈利高档位时的模型发现）。
                if quote.billing_mode.is_per_call() && !quote.call_price_tiers.is_empty() {
                    let tier_max = quote.call_price_tiers.values().copied().max();
                    if let (Some(direct), Some(max_tier)) = (quote.call_price, tier_max)
                        && direct > max_tier
                    {
                        quote.call_price = Some(max_tier);
                    }
                }
                models.insert(
                    mname.to_ascii_lowercase(),
                    DownstreamModel {
                        name: mname.to_string(),
                        quote,
                    },
                );
            }
        }

        out.push(DownstreamGroup {
            id,
            name: name.to_string(),
            platform,
            rate_multiplier,
            peak,
            image_rate_independent: g
                .get("image_rate_independent")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            image_rate_multiplier: g.get("image_rate_multiplier").and_then(parse_json_price),
            video_rate_independent: g
                .get("video_rate_independent")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            video_rate_multiplier: g.get("video_rate_multiplier").and_then(parse_json_price),
            tool_rate_independent: g
                .get("tool_rate_independent")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            tool_rate_multiplier: g.get("tool_rate_multiplier").and_then(parse_json_price),
            models,
        });
    }
    Ok(out)
}

/// 保守默认按次售价：存在分档时取 `call_price` 与分档优选默认价（如 1K）的较小值，
/// 用于无尺寸真实请求核价与调度视图展示，避免默认档倒挂亏本。
pub(crate) fn conservative_default_call_price(quote: &ModelPriceQuote) -> Option<Multiplier> {
    if quote.call_price_tiers.is_empty() {
        return quote.call_price;
    }
    let cands: Vec<(Option<&str>, Multiplier)> = quote
        .call_price_tiers
        .iter()
        .map(|(k, v)| (Some(k.as_str()), *v))
        .collect();
    let tier_preferred = choose_preferred_tier(&cands);
    match (quote.call_price, tier_preferred) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// 定点乘法向下取整（用于下游售价保守估计，避免把售价高估 1 micro）。
pub(crate) fn mul_floor(a: Multiplier, b: Multiplier) -> Multiplier {
    let product = (a.raw() as i128) * (b.raw() as i128);
    let rounded = product.div_euclid(SCALE as i128);
    Multiplier::from_raw(rounded.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
}

/// 成本币种折算为 USD（向上取整，保守不低估成本）。
pub(crate) fn convert_cost_to_usd(
    amount: Multiplier,
    currency: &str,
    cny_per_usd: Multiplier,
) -> Option<Multiplier> {
    match currency.trim().to_ascii_uppercase().as_str() {
        "" | "USD" => Some(amount),
        "CNY" | "RMB" if cny_per_usd > Multiplier::ZERO => {
            let num = (amount.raw() as i128) * (SCALE as i128);
            let den = cny_per_usd.raw() as i128;
            let q = num.div_euclid(den) + i128::from(num.rem_euclid(den) != 0);
            i64::try_from(q).ok().map(Multiplier::from_raw)
        }
        _ => None,
    }
}

/// 售价币种折算为 USD（向下取整，保守不高估售价）。
pub(crate) fn convert_sell_to_usd(
    amount: Multiplier,
    currency: &str,
    cny_per_usd: Multiplier,
) -> Option<Multiplier> {
    match currency.trim().to_ascii_uppercase().as_str() {
        "" | "USD" => Some(amount),
        "CNY" | "RMB" if cny_per_usd > Multiplier::ZERO => {
            let num = (amount.raw() as i128) * (SCALE as i128);
            let den = cny_per_usd.raw() as i128;
            let q = num.div_euclid(den);
            i64::try_from(q).ok().map(Multiplier::from_raw)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        Account, DispatchTarget, Limits, MultiplierMode, Protocol, SchedulingWeights,
    };
    use serde_json::json;

    fn m(s: &str) -> Multiplier {
        Multiplier::parse(s).unwrap()
    }

    fn test_group(name: &str, limit: &str) -> Group {
        Group {
            id: "grp_1".into(),
            name: name.into(),
            key_prefix: "ak_".into(),
            key_digest_hex: "00".into(),
            multiplier_limit: m(limit),
            weights: SchedulingWeights::default(),
            queue_capacity: 100,
            max_wait_secs: 60,
            allow_degrade: true,
            allow_managed_background: false,
            downstream_group_id: None,
            downstream_group_name: None,
            enforce_downstream_price: true,
            call_price_limit: None,
            per_call_lowest_price_first: false,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn test_target(
        acc_name: &str,
        upstream_model: &str,
        call_price: Option<&str>,
        upstream_price: ModelPriceQuote,
    ) -> TargetView {
        TargetView {
            target: DispatchTarget {
                id: "tgt_1".into(),
                logical_model_id: "lm_1".into(),
                account_id: "acc_1".into(),
                upstream_model: upstream_model.into(),
                limits: Limits::default(),
                enabled: true,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            account: Arc::new(Account {
                id: "acc_1".into(),
                group_id: Some("grp_1".into()),
                name: acc_name.into(),
                base_url: "https://upstream.example.com".into(),
                management_url: None,
                preferred_protocol: Protocol::OpenAiChat,
                adaptive_protocol: true,
                media_capabilities: None,
                default_priority: 10,
                calibration: Multiplier::ONE,
                multiplier_mode: MultiplierMode::Manual,
                manual_multiplier: m("0.2"),
                new_api_user_id: None,
                new_api_group: None,
                limits: Limits::default(),
                allow_private_network: false,
                enabled: true,
                is_backup: false,
                auto_sync: false,
                hide_original: false,
                model_synced_at: None,
                created_at: OffsetDateTime::UNIX_EPOCH,
            }),
            priority: 10,
            upstream_call_price: call_price.map(m),
            manual_call_price: None,
            manual_token_prices: crate::multiplier::probe::ManualTokenPrices::default(),
            media_capabilities: None,
            upstream_price,
        }
    }

    fn sample_plaza() -> Vec<DownstreamGroup> {
        let body = serde_json::to_vec(&json!({
            "data": {
                "groups": [
                    {
                        "id": 10,
                        "name": "GPT-Standard",
                        "platform": "openai",
                        "rate_multiplier": 0.30,
                        "peak_rate_enabled": true,
                        "peak_start": "09:00",
                        "peak_end": "18:00",
                        "peak_rate_multiplier": 0.50,
                        "models": [
                            {
                                "name": "gpt-6",
                                "pricing": {
                                    "billing_mode": "token",
                                    "input_price": 2e-6,
                                    "output_price": 8e-6,
                                    "cache_read_price": 2e-7
                                }
                            }
                        ]
                    },
                    {
                        "id": 20,
                        "name": "Image-Cheap",
                        "platform": "openai",
                        "rate_multiplier": 0.20,
                        "image_rate_independent": true,
                        "image_rate_multiplier": 1.0,
                        "models": [
                            {
                                "name": "gpt-image-2",
                                "pricing": {
                                    "billing_mode": "image",
                                    "intervals": [
                                        { "tier_label": "1K", "per_request_price": 0.02 },
                                        { "tier_label": "4K", "per_request_price": 0.06 }
                                    ]
                                }
                            }
                        ]
                    }
                ]
            }
        }))
        .unwrap();
        parse_sub2api_downstream_plaza(&body).unwrap()
    }

    #[test]
    fn blocks_when_upstream_multiplier_exceeds_downstream_group_rate() {
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            max_stale_secs: 10_800,
            fail_closed_on_missing_price: false,
            ..Config::default()
        };
        let reg = Registry::new();
        // 2026-12-20 00:00:00 UTC = 08:00 Asia/Shanghai (非高峰，生效 0.30)
        let off_peak = 1_797_724_800;
        // 2026-12-20 02:00:00 UTC = 10:00 Asia/Shanghai (高峰，生效 0.50)
        let peak = off_peak + 2 * 3600;
        reg.replace_success(&cfg, sample_plaza(), off_peak);

        let group = test_group("GPT-Standard", "0.60");
        let target = test_target("up-a", "gpt-6", None, ModelPriceQuote::default());
        let view = reg.view();

        let err = view.evaluate_target(&group, &target, "gpt-6", m("0.35"), off_peak);
        assert!(err.is_some(), "非高峰上游 0.35 > 下游 0.30 必须停调");
        assert!(err.unwrap().contains("0.35"));
        assert!(
            view.evaluate_target(&group, &target, "gpt-6", m("0.30"), off_peak)
                .is_none(),
            "等于下游倍率必须允许调用"
        );
        assert!(
            view.evaluate_target(&group, &target, "gpt-6", m("0.45"), peak)
                .is_none(),
            "高峰期下游升至 0.50 后应允许 0.45"
        );
    }

    #[test]
    fn blocks_inflated_token_base_price_even_when_multiplier_is_lower() {
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        let off_peak = 1_797_724_800;
        reg.replace_success(&cfg, sample_plaza(), off_peak);

        let group = test_group("GPT-Standard", "0.60");
        // 上游倍率 0.25 < 下游 0.30，但基准输出价 36/MTok -> 实付 9/MTok > 下游 8*0.30=2.4/MTok！
        let trap = test_target(
            "up-trap",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                call_price: None,
                input_per_mtok: Some(m("2")),
                output_per_mtok: Some(m("36")),
                cache_read_per_mtok: None,
                cache_write_per_mtok: None,
                ..Default::default()
            },
        );
        let reason = reg
            .view()
            .evaluate_target(&group, &trap, "gpt-6", m("0.25"), off_peak)
            .expect("虚高基准价导致倒挂必须停调");
        assert!(reason.contains("输出价"));

        let healthy = test_target(
            "up-ok",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                call_price: None,
                input_per_mtok: Some(m("1.5")),
                output_per_mtok: Some(m("6")),
                cache_read_per_mtok: Some(m("0.15")),
                cache_write_per_mtok: None,
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target(&group, &healthy, "gpt-6", m("0.25"), off_peak)
                .is_none()
        );
    }

    #[test]
    fn compares_per_call_image_price_and_respects_independent_image_rate() {
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        let now = 1_797_724_800;
        reg.replace_success(&cfg, sample_plaza(), now);

        let group = test_group("Image-Cheap", "1.50");
        let ok_img = test_target(
            "img-ok",
            "gpt-image-2",
            Some("0.015"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.015")),
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target(&group, &ok_img, "gpt-image-2", m("1.0"), now)
                .is_none(),
            "图片独立倍率组不得被普通 rate_multiplier=0.20 误拦截"
        );

        // 即使分组普通倍率被自动同步为 0.20，独立图片倍率 1.0 与按实付价隐含上限均允许 1.0x 图片账号通过硬门限。
        let synced_group = test_group("Image-Cheap", "0.20");
        assert!(
            reg.view().effective_multiplier_limit_for_target(
                &synced_group,
                &ok_img,
                "gpt-image-2",
                now
            ) >= m("1.0")
        );

        let pricey_img = test_target(
            "img-expensive",
            "gpt-image-2",
            Some("0.03"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.03")),
                ..Default::default()
            },
        );
        let reason = reg
            .view()
            .evaluate_target(&group, &pricey_img, "gpt-image-2", m("1.0"), now)
            .expect("图片单价 0.03 > 下游默认 1K=0.02 必须停调");
        assert!(reason.contains("按次价"));
    }

    #[test]
    fn converts_cny_cost_conservatively_against_usd_sell_price() {
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            cny_per_usd: m("7.2"),
            ..Config::default()
        };
        let reg = Registry::new();
        let now = 1_797_724_800;
        reg.replace_success(&cfg, sample_plaza(), now);

        let group = test_group("GPT-Standard", "0.60");
        // 下游 gpt-6 输出价 = 8 * 0.30 = $2.40/MTok；上游 18 CNY/MTok × 1.0 = $2.50/MTok > $2.40/MTok。
        let cny_over = test_target(
            "up-cny",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("CNY".into()),
                call_price: None,
                input_per_mtok: Some(m("7.2")),
                output_per_mtok: Some(m("18")),
                cache_read_per_mtok: None,
                cache_write_per_mtok: None,
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target(&group, &cny_over, "gpt-6", m("0.30"), now)
                .is_none(),
            "18 CNY * 0.30 = 5.4 CNY ($0.75) < $2.40 应放行"
        );
        let cny_high_base = test_target(
            "up-cny-high",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("CNY".into()),
                call_price: None,
                input_per_mtok: Some(m("7.2")),
                output_per_mtok: Some(m("60")),
                cache_read_per_mtok: None,
                cache_write_per_mtok: None,
                ..Default::default()
            },
        );
        // 60 CNY * 0.30 = 18 CNY / 7.2 = $2.50 > $2.40
        assert!(
            reg.view()
                .evaluate_target(&group, &cny_high_base, "gpt-6", m("0.30"), now)
                .is_some()
        );
    }

    #[test]
    fn disabled_or_unmatched_group_never_blocks_and_id_binding_overrides_name() {
        let mut group = test_group("Custom-Name", "0.60");
        group.downstream_group_id = Some(10);
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        let now = 1_797_724_800;
        reg.replace_success(&cfg, sample_plaza(), now);

        let target = test_target("up", "gpt-6", None, ModelPriceQuote::default());
        assert!(
            reg.view()
                .evaluate_target(&group, &target, "gpt-6", m("0.40"), now)
                .is_some(),
            "通过 downstream_group_id 应精确命中 GPT-Standard"
        );

        group.enforce_downstream_price = false;
        assert!(
            reg.view()
                .evaluate_target(&group, &target, "gpt-6", m("0.40"), now)
                .is_none()
        );
    }

    #[test]
    fn explicit_group_id_miss_does_not_fall_back_to_same_name() {
        let mut group = test_group("GPT-Standard", "0.60");
        group.downstream_group_id = Some(999);
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        let now = 1_797_724_800;
        reg.replace_success(&cfg, sample_plaza(), now);

        let target = test_target("up", "gpt-6", None, ModelPriceQuote::default());
        let decision = reg
            .view()
            .evaluate_target_detailed(&group, &target, "gpt-6", m("0.40"), None, now)
            .expect("显式 ID 999 未命中时必须直接拦截，不得回退同名分组 ID 10");
        assert_eq!(decision.kind, BlockKind::BindingUnmatched);
    }

    #[test]
    fn zero_downstream_prices_and_multipliers_still_block_positive_cost() {
        let body = serde_json::to_vec(&json!({
            "data": {
                "groups": [{
                    "id": 1,
                    "name": "Free-Tier",
                    "platform": "openai",
                    "rate_multiplier": 0.5,
                    "models": [{
                        "name": "gpt-zero-cache",
                        "pricing": {
                            "billing_mode": "token",
                            "input_price": 2e-6,
                            "output_price": 8e-6,
                            "cache_read_price": 0,
                            "cache_write_price": 0
                        }
                    }]
                }]
            }
        }))
        .unwrap();
        let groups = parse_sub2api_downstream_plaza(&body).unwrap();
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        let now = 1_797_724_800;
        reg.replace_success(&cfg, groups, now);
        let group = test_group("Free-Tier", "0.80");
        let target = test_target(
            "up",
            "gpt-zero-cache",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                call_price: None,
                input_per_mtok: None,
                output_per_mtok: None,
                cache_read_per_mtok: Some(m("1")),
                cache_write_per_mtok: None,
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target(&group, &target, "gpt-zero-cache", m("0.20"), now)
                .is_some(),
            "下游缓存读价为 0 时应拦住正成本上游"
        );
        let write = test_target(
            "positive-write",
            "gpt-zero-cache",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("1")),
                output_per_mtok: Some(m("3")),
                cache_write_per_mtok: Some(m("0.5")),
                ..Default::default()
            },
        );
        let blocked = reg
            .view()
            .evaluate_target_detailed(&group, &write, "gpt-zero-cache", m("0.20"), None, now)
            .expect("低倍率仍须检查下游为零的缓存写入售价");
        assert_eq!(blocked.kind, BlockKind::PriceExceeded);
        assert_eq!(blocked.token_dimension, Some("缓存写价"));
    }

    #[test]
    fn registry_guards_generation_origin_and_empty_snapshot() {
        let cfg_a = Config {
            enabled: true,
            base_url: "https://a.example.com".into(),
            ..Config::default()
        };
        let cfg_b = Config {
            enabled: true,
            base_url: "https://b.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        let now = 1_797_724_800;
        let gen_old = reg.generation();
        reg.replace_disabled(&cfg_a);
        assert!(!reg.replace_success_if_gen(gen_old, &cfg_a, sample_plaza(), now));
        assert!(!reg.view().snapshot().enabled);

        reg.replace_success(&cfg_a, sample_plaza(), now);
        // 同源空快照保留原分组。
        reg.replace_success(&cfg_a, vec![], now + 10);
        assert_eq!(reg.view().snapshot().groups.len(), 2);
        assert!(reg.view().snapshot().last_error.is_some());

        // 切换新来源后首次失败必须清掉旧站点分组。
        reg.record_error(&cfg_b, "boom".into());
        assert!(reg.view().snapshot().groups.is_empty());
        assert_eq!(
            reg.view().snapshot().source_origin.as_deref(),
            Some("https://b.example.com:443")
        );
    }

    #[test]
    fn transport_safety_rejects_public_http_with_admin_token() {
        let cfg = Config {
            enabled: true,
            base_url: "http://public.example.com".into(),
            allow_private_network: true,
            ..Config::default()
        };
        assert!(ensure_transport_safe_for_token(&cfg, true).is_err());
        assert!(ensure_transport_safe_for_token(&cfg, false).is_ok());

        let local_cfg = Config {
            enabled: true,
            base_url: "http://127.0.0.1:8080".into(),
            allow_private_network: true,
            ..Config::default()
        };
        assert!(ensure_transport_safe_for_token(&local_cfg, true).is_ok());
    }

    fn simple_downstream_group(
        id: i64,
        name: &str,
        rate: &str,
        models: Vec<DownstreamModel>,
    ) -> DownstreamGroup {
        let map = models
            .into_iter()
            .map(|dm| (dm.name.to_ascii_lowercase(), dm))
            .collect();
        DownstreamGroup {
            id,
            name: name.into(),
            platform: "openai".into(),
            rate_multiplier: m(rate),
            peak: None,
            image_rate_independent: false,
            image_rate_multiplier: None,
            video_rate_independent: false,
            video_rate_multiplier: None,
            tool_rate_independent: false,
            tool_rate_multiplier: None,
            models: map,
        }
    }

    #[test]
    fn per_call_cny_and_usd_compare_one_to_one_while_token_uses_fx() {
        let now = 1_797_724_800;
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            cny_per_usd: m("7.2"),
            ..Config::default()
        };
        let mut call_quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            currency: Some("USD".into()),
            call_price: Some(m("0.05")),
            ..Default::default()
        };
        call_quote.call_price = Some(m("0.05"));
        let token_quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            currency: Some("USD".into()),
            input_per_mtok: Some(m("1")),
            output_per_mtok: Some(m("2")),
            ..Default::default()
        };
        let reg = Registry::new();
        reg.replace_success(
            &cfg,
            vec![simple_downstream_group(
                10,
                "主力",
                "1.0",
                vec![
                    DownstreamModel {
                        name: "img-call".into(),
                        quote: call_quote,
                    },
                    DownstreamModel {
                        name: "tok-model".into(),
                        quote: token_quote,
                    },
                ],
            )],
            now,
        );
        let group = test_group("主力", "2.0");

        // 按次 CNY 0.05 vs USD 0.05（倍率 1.0）：按 1:1 相等放行。
        let up_equal = test_target(
            "up-eq",
            "img-call",
            Some("0.05"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::PerRequest,
                currency: Some("CNY".into()),
                call_price: Some(m("0.05")),
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &up_equal, "img-call", m("1.0"), None, now)
                .is_none()
        );

        // 按次 CNY 0.06 vs USD 0.05（倍率 1.0）：不除 7.2，直接判超价拦截。
        let up_high = test_target(
            "up-hi",
            "img-call",
            Some("0.06"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::PerRequest,
                currency: Some("CNY".into()),
                call_price: Some(m("0.06")),
                ..Default::default()
            },
        );
        let blocked = reg
            .view()
            .evaluate_target_detailed(&group, &up_high, "img-call", m("1.0"), None, now)
            .expect("CNY 0.06 > USD 0.05 必须按 1:1 拦截");
        assert_eq!(blocked.kind, BlockKind::PriceExceeded);

        // Token 模型 CNY 仍走汇率 7.2：CNY 3.6/7.2 = USD 0.5 < 下游 USD 1.0，放行。
        let up_token_cny = test_target(
            "up-tok",
            "tok-model",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("CNY".into()),
                input_per_mtok: Some(m("3.6")),
                output_per_mtok: Some(m("7.2")),
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &up_token_cny, "tok-model", m("1.0"), None, now)
                .is_none()
        );
    }

    #[test]
    fn multi_tier_image_dynamic_check_and_static_risk_notice() {
        let now = 1_797_724_800;
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let mut down_tiers = std::collections::BTreeMap::new();
        down_tiers.insert("1k".into(), m("0.04"));
        down_tiers.insert("4k".into(), m("0.08"));
        let mut up_tiers = std::collections::BTreeMap::new();
        up_tiers.insert("1k".into(), m("0.03"));
        up_tiers.insert("4k".into(), m("0.10"));

        let reg = Registry::new();
        reg.replace_success(
            &cfg,
            vec![simple_downstream_group(
                10,
                "主力",
                "1.0",
                vec![DownstreamModel {
                    name: "img-tiered".into(),
                    quote: ModelPriceQuote {
                        billing_mode: PriceBillingMode::Image,
                        currency: Some("USD".into()),
                        call_price: Some(m("0.04")),
                        call_price_tiers: down_tiers,
                        ..Default::default()
                    },
                }],
            )],
            now,
        );
        let group = test_group("主力", "2.0");
        let target = test_target(
            "up-img",
            "img-tiered",
            Some("0.03"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                currency: Some("USD".into()),
                call_price: Some(m("0.03")),
                call_price_tiers: up_tiers,
                ..Default::default()
            },
        );

        let hint_1k = RequestPricingHint::from_request_body(&json!({
            "generationConfig": {"imageConfig": {"imageSize": "1K"}}
        }));
        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &target,
                    "img-tiered",
                    m("1.0"),
                    Some(&hint_1k),
                    now
                )
                .is_none()
        );
        assert_eq!(
            reg.view().effective_sell_call_price(
                &group,
                "img-tiered",
                "img-tiered",
                Some(&hint_1k),
                now
            ),
            Some(m("0.04"))
        );

        let hint_4k = RequestPricingHint::from_request_body(&json!({
            "generationConfig": {"imageConfig": {"imageSize": "4K"}}
        }));
        let blocked_4k = reg
            .view()
            .evaluate_target_detailed(&group, &target, "img-tiered", m("1.0"), Some(&hint_4k), now)
            .expect("4K 上游 0.10 > 下游 0.08 应拦截");
        assert_eq!(blocked_4k.kind, BlockKind::PriceExceeded);

        let hint_openai_4k = RequestPricingHint::from_request_body(&json!({
            "size": "4096x4096",
            "quality": "hd"
        }));
        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &target,
                    "img-tiered",
                    m("1.0"),
                    Some(&hint_openai_4k),
                    now
                )
                .is_some()
        );

        // 静态未封杀，但 4k 档倒挂 → 返回风险提示。
        let notice = reg
            .view()
            .evaluate_tier_risks(&group, &target, "img-tiered", m("1.0"), now)
            .expect("应报告 4k 分档倒挂风险");
        assert!(notice.contains("4k"), "{notice}");
    }

    #[test]
    fn video_pricing_and_strict_toggles_behave_as_configured() {
        let now = 1_797_724_800;
        let mut dg = simple_downstream_group(
            10,
            "主力",
            "1.0",
            vec![
                DownstreamModel {
                    name: "vid-pro".into(),
                    quote: ModelPriceQuote {
                        billing_mode: PriceBillingMode::Video,
                        currency: Some("USD".into()),
                        video_per_sec: Some(m("0.20")),
                        video_price_tiers: std::collections::BTreeMap::from([
                            ("720p".into(), m("0.20")),
                            ("1080p".into(), m("0.40")),
                        ]),
                        ..Default::default()
                    },
                },
                DownstreamModel {
                    name: "img-strict".into(),
                    quote: ModelPriceQuote {
                        billing_mode: PriceBillingMode::Image,
                        currency: Some("USD".into()),
                        call_price: Some(m("0.05")),
                        ..Default::default()
                    },
                },
            ],
        );
        dg.video_rate_independent = true;
        dg.video_rate_multiplier = Some(m("0.5")); // 视频实际售价：默认 0.10/s，1080p 0.20/s

        let reg = Registry::new();
        let cfg_strict = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            max_stale_secs: 60,
            fail_closed_on_missing_price: true,
            fail_closed_on_stale: true,
            ..Config::default()
        };
        reg.replace_success(&cfg_strict, vec![dg.clone()], now);
        let group = test_group("主力", "2.0");

        let vid_target = test_target(
            "up-vid",
            "vid-pro",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                currency: Some("USD".into()),
                video_per_sec: Some(m("0.10")),
                video_price_tiers: std::collections::BTreeMap::from([
                    ("720p".into(), m("0.10")),
                    ("1080p".into(), m("0.25")),
                ]),
                ..Default::default()
            },
        );
        // 基准 0.10/s <= 下游 0.20 * 0.5 = 0.10/s 放行。
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &vid_target, "vid-pro", m("1.0"), None, now)
                .is_none()
        );
        // 1080p 0.25/s > 下游 0.40 * 0.5 = 0.20/s 拦截。
        let hint_1080 = RequestPricingHint::from_request_body(&json!({"resolution": "1080p"}));
        let vid_blocked = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &vid_target,
                "vid-pro",
                m("1.0"),
                Some(&hint_1080),
                now,
            )
            .expect("1080p 视频倒挂应拦截");
        assert_eq!(vid_blocked.kind, BlockKind::PriceExceeded);

        // 缺失上游价：strict=true 返回 MissingPrice，strict=false 放行。
        let unpriced = test_target("up-none", "img-strict", None, ModelPriceQuote::default());
        let miss = reg
            .view()
            .evaluate_target_detailed(&group, &unpriced, "img-strict", m("0.5"), None, now)
            .expect("strict 缺价应拦截");
        assert_eq!(miss.kind, BlockKind::MissingPrice);

        let cfg_loose = Config {
            fail_closed_on_missing_price: false,
            fail_closed_on_stale: false,
            ..cfg_strict.clone()
        };
        reg.apply_runtime_flags(&cfg_loose);
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &unpriced, "img-strict", m("0.5"), None, now)
                .is_none()
        );

        // 快照过期：strict=true 返回 SnapshotStale，strict=false 放行/回退。
        reg.apply_runtime_flags(&cfg_strict);
        let stale_block = reg
            .view()
            .evaluate_target_detailed(&group, &vid_target, "vid-pro", m("1.0"), None, now + 120)
            .expect("strict 快照过期应拦截");
        assert_eq!(stale_block.kind, BlockKind::SnapshotStale);

        reg.apply_runtime_flags(&cfg_loose);
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &vid_target, "vid-pro", m("1.0"), None, now + 120)
                .is_none()
        );
    }

    #[test]
    fn resolution_takes_precedence_over_size_for_1_5k_and_2k_tiers() {
        let hint = RequestPricingHint::from_request_body(&json!({
            "size": "16:9",
            "resolution": "1.5K"
        }));
        assert_eq!(
            hint.call_tier_candidates.first().map(String::as_str),
            Some("1.5k")
        );

        let vid_hint = RequestPricingHint::from_request_body(&json!({
            "size": "1280x720",
            "resolution": "2K"
        }));
        assert_eq!(
            vid_hint.video_tier_candidates.first().map(String::as_str),
            Some("2k")
        );
    }

    #[test]
    fn per_call_video_size_and_audio_modes_match_call_price_tiers() {
        let vid_size_hint = RequestPricingHint::from_request_body(&json!({
            "size": "1920x1080"
        }));
        assert_eq!(
            vid_size_hint
                .call_candidates_for(PriceBillingMode::Image)
                .iter()
                .position(|t| t == "2k")
                .unwrap(),
            1,
            "图片 2k 档位优先级仍应高于视频 1080p 映射"
        );
        assert_eq!(
            vid_size_hint
                .call_candidates_for(PriceBillingMode::PerRequest)
                .iter()
                .position(|t| t == "1080p")
                .unwrap(),
            1,
            "按次视频 1080p 档位优先级应高于图片 2k 映射"
        );

        let mut video_tiers = std::collections::BTreeMap::new();
        video_tiers.insert("720p".into(), m("6.5"));
        video_tiers.insert("1080p".into(), m("9.2"));
        video_tiers.insert("2k".into(), m("10.79"));
        let vid_quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            call_price: Some(m("6.5")),
            call_price_tiers: video_tiers.clone(),
            ..Default::default()
        };
        assert_eq!(
            vid_quote.call_price_for_candidates(
                vid_size_hint.call_candidates_for(PriceBillingMode::PerRequest)
            ),
            Some((Some("1080p"), m("9.2")))
        );

        let img_quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::Image,
            call_price: Some(m("6.5")),
            call_price_tiers: video_tiers,
            ..Default::default()
        };
        assert_eq!(
            img_quote.call_price_for_candidates(
                vid_size_hint.call_candidates_for(PriceBillingMode::Image)
            ),
            Some((Some("2k"), m("10.79")))
        );

        // 非白名单 mode 不应影响任何按次候选，避免串扰其他接口。
        let non_audio_mode_hint = RequestPricingHint::from_request_body(&json!({
            "mode": "4k",
            "size": "1920x1080"
        }));
        assert_eq!(
            non_audio_mode_hint
                .call_candidates_for(PriceBillingMode::PerRequest)
                .first()
                .map(String::as_str),
            Some("1920x1080")
        );
        assert!(
            !non_audio_mode_hint
                .call_candidates_for(PriceBillingMode::Image)
                .iter()
                .any(|t| t == "4k")
        );

        let mut audio_tiers = std::collections::BTreeMap::new();
        audio_tiers.insert("audio_generation".into(), m("0.04"));
        audio_tiers.insert("video_dubbing".into(), m("0.13"));
        audio_tiers.insert("video_translation_dubbing".into(), m("0.21"));
        audio_tiers.insert("audio_separation".into(), m("0.09"));
        let audio_quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            call_price: Some(m("0.04")),
            call_price_tiers: audio_tiers,
            ..Default::default()
        };
        for (mode, expected) in [
            ("video_dubbing", "0.13"),
            ("video_translation_dubbing", "0.21"),
            ("audio_separation", "0.09"),
            ("reference-to-audio", "0.04"),
        ] {
            let hint = RequestPricingHint::from_request_body(&json!({ "mode": mode }));
            let expected_tier = if mode == "reference-to-audio" {
                "audio_generation"
            } else {
                mode
            };
            assert_eq!(
                audio_quote.call_price_for_candidates(
                    hint.call_candidates_for(PriceBillingMode::PerRequest)
                ),
                Some((Some(expected_tier), m(expected))),
                "mode={mode}"
            );
        }
        let nested_mode_hint = RequestPricingHint::from_request_body(&json!({
            "mode": "   ",
            "parameters": { "mode": "video_dubbing" }
        }));
        assert_eq!(
            audio_quote.call_price_for_candidates(
                nested_mode_hint.call_candidates_for(PriceBillingMode::PerRequest)
            ),
            Some((Some("video_dubbing"), m("0.13")))
        );
    }

    #[test]
    fn plaza_clamps_stale_per_request_price_to_preferred_tier_and_blocks_flat_upstream() {
        let body = serde_json::to_vec(&json!({
            "data": {
                "groups": [{
                    "id": 46,
                    "name": "openai超分生图",
                    "platform": "openai",
                    "rate_multiplier": 1.0,
                    "image_rate_independent": true,
                    "image_rate_multiplier": 1.0,
                    "image_price_1k": 0.01,
                    "image_price_2k": 0.01,
                    "image_price_4k": 0.02,
                    "models": [{
                        "name": "gpt-image-2.6",
                        "pricing": {
                            "billing_mode": "image",
                            "per_request_price": 0.06,
                            "intervals": [
                                { "tier_label": "1K", "per_request_price": 0.01 },
                                { "tier_label": "2K", "per_request_price": 0.01 },
                                { "tier_label": "4K", "per_request_price": 0.02 }
                            ]
                        }
                    }]
                }]
            }
        }))
        .unwrap();
        let groups = parse_sub2api_downstream_plaza(&body).unwrap();
        assert_eq!(
            groups[0]
                .find_model("gpt-image-2.6")
                .unwrap()
                .quote
                .call_price,
            Some(m("0.02")),
            "顶层残留 0.06 高于全部分档，静态默认价应收紧为最高档位 0.02"
        );

        let now = 1_797_724_800;
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let reg = Registry::new();
        reg.replace_success(&cfg, groups, now);
        let group = test_group("openai超分生图", "1.0");

        let flat_upstream = test_target(
            "jixu",
            "gpt-image-2.6",
            Some("0.03"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.03")),
                ..Default::default()
            },
        );
        let decision = reg
            .view()
            .evaluate_target_detailed(&group, &flat_upstream, "gpt-image-2.6", m("1.0"), None, now)
            .expect("上游一口价 0.03 应被下游 0.01 拦截");
        assert_eq!(decision.kind, BlockKind::PriceExceeded);

        // 手动一口价 0.03 也必须静态拦截
        let mut manual_upstream = flat_upstream.clone();
        manual_upstream.upstream_call_price = None;
        manual_upstream.manual_call_price = Some(m("0.03"));
        let manual_decision = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &manual_upstream,
                "gpt-image-2.6",
                m("1.0"),
                None,
                now,
            )
            .expect("手动一口价 0.03 应被下游全部分档拦截");
        assert_eq!(manual_decision.kind, BlockKind::PriceExceeded);

        // 上游一口价 0.015 对下游 1K/2K=0.01, 4K=0.02：
        // 1) 静态检查因 4K 档盈利不封杀整模型，让管理台展示部分档位风险提示；
        // 2) 真实无尺寸请求与 1K 请求按默认/1K 售价 0.01 拦截，4K 请求放行。
        let mid_upstream = test_target(
            "mid",
            "gpt-image-2.6",
            Some("0.015"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.015")),
                ..Default::default()
            },
        );
        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &mid_upstream,
                    "gpt-image-2.6",
                    m("1.0"),
                    None,
                    now
                )
                .is_none(),
            "存在盈利档位（4k=0.02）时静态检查不应整模型封禁"
        );
        let no_size_decision = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &mid_upstream,
                "gpt-image-2.6",
                m("1.0"),
                Some(&RequestPricingHint::default()),
                now,
            )
            .expect("无尺寸真实请求应按收紧后的默认价 0.01 拦截 0.015");
        assert_eq!(no_size_decision.kind, BlockKind::PriceExceeded);

        // 携带未命中下游分档的候选（如 quality: "auto"）同样必须回退保守默认价 0.01 拦截。
        let auto_quality_hint =
            RequestPricingHint::from_request_body(&json!({ "quality": "auto" }));
        let auto_quality_decision = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &mid_upstream,
                "gpt-image-2.6",
                m("1.0"),
                Some(&auto_quality_hint),
                now,
            )
            .expect("未命中分档的 quality=auto 请求应按保守默认价 0.01 拦截 0.015");
        assert_eq!(auto_quality_decision.kind, BlockKind::PriceExceeded);

        // 上游仅有分档报价（无 upstream_call_price / manual_call_price）且全档倒挂时，无尺寸请求也必须拦截。
        let tiered_only_over = test_target(
            "tiered-only-over",
            "gpt-image-2.6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: None,
                call_price_tiers: std::collections::BTreeMap::from([
                    ("1k".into(), m("0.03")),
                    ("2k".into(), m("0.04")),
                    ("4k".into(), m("0.05")),
                ]),
                ..Default::default()
            },
        );
        let tiered_no_size_decision = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &tiered_only_over,
                "gpt-image-2.6",
                m("1.0"),
                Some(&RequestPricingHint::default()),
                now,
            )
            .expect("上游仅有分档报价且全档倒挂时，无尺寸请求必须拦截");
        assert_eq!(tiered_no_size_decision.kind, BlockKind::PriceExceeded);
        let hint_4k = RequestPricingHint::from_request_body(&json!({ "size": "4096x4096" }));
        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &mid_upstream,
                    "gpt-image-2.6",
                    m("1.0"),
                    Some(&hint_4k),
                    now
                )
                .is_none(),
            "显式 4K 请求（0.015 <= 0.02）应放行"
        );
        let risk = reg
            .view()
            .evaluate_tier_risks(&group, &mid_upstream, "gpt-image-2.6", m("1.0"), now)
            .expect("应报告 1k/2k 档位倒挂风险");
        assert!(risk.contains("1k 档成本 0.015 > 售价 0.01"), "{risk}");
    }

    #[test]
    fn missing_downstream_per_call_model_blocks_in_strict_mode_while_token_uses_group_rate() {
        let now = 1_797_724_800;
        let reg = Registry::new();
        let cfg_strict = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            fail_closed_on_missing_price: true,
            ..Config::default()
        };
        reg.replace_success(&cfg_strict, sample_plaza(), now);
        let group = test_group("Image-Cheap", "1.0");

        let unmapped_img = test_target(
            "jixu",
            "rigel-gpt-image-2.6-flare",
            Some("0.03"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.03")),
                ..Default::default()
            },
        );
        let decision = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &unmapped_img,
                "image-2.6-flare",
                m("1.0"),
                None,
                now,
            )
            .expect("下游缺少按次模型售价时严格模式应拦截");
        assert_eq!(decision.kind, BlockKind::MissingPrice);

        let mut cfg_loose = cfg_strict.clone();
        cfg_loose.fail_closed_on_missing_price = false;
        reg.replace_success(&cfg_loose, sample_plaza(), now);
        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &unmapped_img,
                    "image-2.6-flare",
                    m("1.0"),
                    None,
                    now,
                )
                .is_none()
        );

        // Token 模型缺少 dm 时仍按分组倍率评估（Image-Cheap rate_multiplier = 0.20）。
        let tok_target = test_target("tok", "gpt-unknown", None, ModelPriceQuote::default());
        let tok_ok = reg.view().evaluate_target_detailed(
            &group,
            &tok_target,
            "gpt-unknown",
            m("0.15"),
            None,
            now,
        );
        assert!(tok_ok.is_none());
        let tok_over = reg.view().evaluate_target_detailed(
            &group,
            &tok_target,
            "gpt-unknown",
            m("0.30"),
            None,
            now,
        );
        assert_eq!(tok_over.unwrap().kind, BlockKind::PriceExceeded);
    }

    #[test]
    fn is_official_api_host_matches_known_providers() {
        assert!(is_official_api_host("https://api.openai.com/v1"));
        assert!(is_official_api_host("https://api.anthropic.com"));
        assert!(is_official_api_host(
            "https://generativelanguage.googleapis.com"
        ));
        assert!(is_official_api_host(
            "https://my-res.openai.azure.com/openai"
        ));
        assert!(is_official_api_host(
            "https://bedrock-runtime.us-east-1.amazonaws.com"
        ));
        assert!(is_official_api_host(
            "https://bedrock.us-west-2.amazonaws.com"
        ));
        assert!(!is_official_api_host(
            "https://relay.execute-api.us-east-1.amazonaws.com/prod"
        ));
        assert!(!is_official_api_host("https://jixu.coolhs.com"));
        assert!(!is_official_api_host("https://api.78ai.me"));
    }

    #[test]
    fn token_missing_price_blocks_by_default_and_effective_price_overrides_raw_multiplier() {
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        assert!(cfg.fail_closed_on_missing_price);
        let reg = Registry::new();
        let off_peak = 1_797_724_800;
        reg.replace_success(&cfg, sample_plaza(), off_peak);

        let group = test_group("GPT-Standard", "0.30");
        // 下游 gpt-6（非高峰 0.30）：入 2*0.30=$0.60, 出 8*0.30=$2.40, 缓读 0.20*0.30=$0.06。

        // 1. 上游缺失 Token 基础单价时，默认（fail_closed_on_missing_price=true）严格停调。
        let unpriced = test_target("pojia-unpriced", "gpt-6", None, ModelPriceQuote::default());
        let missing = reg
            .view()
            .evaluate_target_detailed(&group, &unpriced, "gpt-6", m("0.25"), None, off_peak)
            .expect("缺失上游 Token 基础单价默认必须严格停调");
        assert_eq!(missing.kind, BlockKind::MissingPrice);
        assert!(missing.reason.contains("缺价严格停调"));

        // 2. 高倍率（1.0x > 0.30x）但基础单价更低（入 0.50, 出 2.00, 缓读 0.05），折后实付价 ≤ 下游售价，必须放行。
        let cheap_base_high_mult = test_target(
            "cheap-1x",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("0.50")),
                output_per_mtok: Some(m("2.00")),
                cache_read_per_mtok: Some(m("0.05")),
                ..Default::default()
            },
        );
        assert!(
            reg.view().effective_multiplier_limit_for_target(
                &group,
                &cheap_base_high_mult,
                "gpt-6",
                off_peak,
            ) >= m("1.0"),
            "折后实付价更便宜的 1.0x 渠道应抬高有效倍率门限避免被倍率硬门误杀"
        );
        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &cheap_base_high_mult,
                    "gpt-6",
                    m("1.0"),
                    None,
                    off_peak,
                )
                .is_none(),
            "四维折后实付价均 <= 下游售价时应以折后实付价为准放行"
        );

        // 3. 低倍率（0.08x < 0.30x）但虚高基础单价（入 $30, 出 $120.75 -> 实付 $2.40 / $9.66），必须拦截。
        let trap_78ai = test_target(
            "78ai-trap",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("30")),
                output_per_mtok: Some(m("120.75")),
                cache_read_per_mtok: Some(m("3")),
                cache_write_per_mtok: Some(m("2")),
                ..Default::default()
            },
        );
        let trap_decision = reg
            .view()
            .evaluate_target_detailed(&group, &trap_78ai, "gpt-6", m("0.08"), None, off_peak)
            .expect("0.08x × $30 = $2.40 > $0.60 必须拦截");
        assert_eq!(trap_decision.kind, BlockKind::PriceExceeded);

        // 4. 手动 Token 单价覆盖可救回缺价账号并直接按折后实付价放行。
        let mut rescued = unpriced.clone();
        rescued.manual_token_prices = crate::multiplier::probe::ManualTokenPrices {
            input_per_mtok: Some(m("0.40")),
            output_per_mtok: Some(m("1.80")),
            cache_read_per_mtok: Some(m("0.04")),
            cache_write_per_mtok: None,
        };
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &rescued, "gpt-6", m("1.0"), None, off_peak)
                .is_none(),
            "手动填写低价 Token 基准价后应按折后实付价放行"
        );
    }

    #[test]
    fn stale_snapshot_multiplier_limit_respects_fail_closed_on_stale() {
        let fetched_at = 1_797_724_800;
        let expired_now = fetched_at + 3600;
        let reg = Registry::new();

        // 1. 宽松过期模式（fail_closed_on_stale = false）：非空过期快照应继续保留按次独立倍率与隐含倍率门限。
        let cfg_loose = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            max_stale_secs: 600,
            fail_closed_on_stale: false,
            ..Config::default()
        };
        reg.replace_success(&cfg_loose, sample_plaza(), fetched_at);

        let img_group = test_group("Image-Cheap", "0.20");
        let img_target = test_target(
            "img-up",
            "gpt-image-2.6",
            Some("0.01"),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.01")),
                ..Default::default()
            },
        );
        assert!(
            reg.view().effective_multiplier_limit_for_target(
                &img_group,
                &img_target,
                "gpt-image-2.6",
                expired_now,
            ) >= m("1.0"),
            "宽松过期模式下应保留生图独立倍率/隐含倍率上限"
        );

        let tok_group = test_group("GPT-Standard", "0.30");
        let cheap_tok = test_target(
            "cheap-1x",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("0.50")),
                output_per_mtok: Some(m("2.00")),
                cache_read_per_mtok: Some(m("0.05")),
                ..Default::default()
            },
        );
        assert!(
            reg.view().effective_multiplier_limit_for_target(
                &tok_group,
                &cheap_tok,
                "gpt-6",
                expired_now,
            ) >= m("1.0"),
            "宽松过期模式下应保留低基准价 Token 模型的隐含倍率上限"
        );

        // 2. 严格过期模式（fail_closed_on_stale = true）：过期快照应退回分组本地倍率上限。
        let cfg_strict = Config {
            fail_closed_on_stale: true,
            ..cfg_loose
        };
        reg.replace_success(&cfg_strict, sample_plaza(), fetched_at);
        assert_eq!(
            reg.view().effective_multiplier_limit_for_target(
                &img_group,
                &img_target,
                "gpt-image-2.6",
                expired_now,
            ),
            m("0.20")
        );
        assert_eq!(
            reg.view().effective_multiplier_limit_for_target(
                &tok_group,
                &cheap_tok,
                "gpt-6",
                expired_now,
            ),
            m("0.30")
        );
    }

    #[test]
    fn incomplete_token_dimensions_do_not_bypass_strict_gate_or_loosen_multiplier_limit() {
        let off_peak = 1_797_724_800;
        let reg = Registry::new();
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            fail_closed_on_missing_price: true,
            ..Config::default()
        };

        // Case A: 下游 Token 模型仅配置了输入价、缺少输出价时，不视为完整核价，严格模式按缺价拦截。
        let mut partial_plaza = sample_plaza();
        if let Some(gpt6) = partial_plaza[0].models.get_mut("gpt-6") {
            gpt6.quote.output_per_mtok = None;
        }
        reg.replace_success(&cfg, partial_plaza, off_peak);

        let group = test_group("GPT-Standard", "0.30");
        let full_up = test_target(
            "cheap-1x",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("0.50")),
                output_per_mtok: Some(m("2.00")),
                cache_read_per_mtok: Some(m("0.05")),
                ..Default::default()
            },
        );
        assert_eq!(
            reg.view()
                .effective_multiplier_limit_for_target(&group, &full_up, "gpt-6", off_peak),
            m("0.30"),
            "下游缺少完整输入/输出单价时不得放宽倍率门限"
        );
        let missing_down = reg
            .view()
            .evaluate_target_detailed(&group, &full_up, "gpt-6", m("0.25"), None, off_peak)
            .expect("下游缺少输出售价时严格模式应按缺价拦截");
        assert_eq!(missing_down.kind, BlockKind::MissingPrice);
        assert!(
            missing_down.reason.contains("下游分组"),
            "{}",
            missing_down.reason
        );

        // Case B: 下游完整标了输入/输出/缓存读价，但上游缺少缓存读价时，
        // 不允许仅凭输入/输出便宜就把高倍率（1.0x > 0.30x）渠道的倍率上限放宽。
        reg.replace_success(&cfg, sample_plaza(), off_peak);
        let no_cache_read_up = test_target(
            "no-cache-read-1x",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("0.50")),
                output_per_mtok: Some(m("2.00")),
                cache_read_per_mtok: None,
                ..Default::default()
            },
        );
        assert_eq!(
            reg.view().effective_multiplier_limit_for_target(
                &group,
                &no_cache_read_up,
                "gpt-6",
                off_peak,
            ),
            m("0.30"),
            "上游缺失下游已定价的缓存读单价时不得放宽倍率门限"
        );
        let blocked = reg
            .view()
            .evaluate_target_detailed(&group, &no_cache_read_up, "gpt-6", m("1.0"), None, off_peak)
            .expect("缺失缓存读单价的高倍率渠道不得越过分组倍率上限");
        assert_eq!(blocked.kind, BlockKind::PriceExceeded);
    }

    #[test]
    fn video_tier_without_paired_price_blocks_in_strict_and_never_loosens_multiplier() {
        let now = 1_797_724_800;
        let reg = Registry::new();
        let video_group = DownstreamGroup {
            id: 30,
            name: "Video-Tiered".into(),
            platform: "openai".into(),
            rate_multiplier: m("0.50"),
            peak: None,
            image_rate_independent: false,
            image_rate_multiplier: None,
            video_rate_independent: true,
            video_rate_multiplier: Some(m("0.50")),
            tool_rate_independent: false,
            tool_rate_multiplier: None,
            models: std::collections::HashMap::from([(
                "sora-2".into(),
                DownstreamModel {
                    name: "sora-2".into(),
                    quote: ModelPriceQuote {
                        billing_mode: PriceBillingMode::Video,
                        video_per_sec: None,
                        video_price_tiers: std::collections::BTreeMap::from([
                            ("720p".into(), m("0.40")),
                            ("1080p".into(), m("0.60")),
                        ]),
                        ..Default::default()
                    },
                },
            )]),
        };

        let group = test_group("Video-Tiered", "0.50");
        // 上游仅报了 720p（$0.10/s），且模拟生产解析器行为：同时把 720p 价写入默认 `video_per_sec`。
        // 720p 档在 1.0x 倍率下（$0.10 <= 下游 0.40*0.50=$0.20）可以放行，
        // 但 1080p 档缺少成对报价，绝不能拿 720p 推导出的 `video_per_sec` 冒充 1080p 成对报价放行。
        let up_720_only = test_target(
            "video-720-only",
            "sora-2",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                video_per_sec: Some(m("0.10")),
                video_price_tiers: std::collections::BTreeMap::from([("720p".into(), m("0.10"))]),
                ..Default::default()
            },
        );
        let hint_720 = RequestPricingHint {
            video_tier_candidates: vec!["720p".into()],
            ..Default::default()
        };
        let hint_1080 = RequestPricingHint {
            video_tier_candidates: vec!["1080p".into()],
            ..Default::default()
        };

        let cfg_strict = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            fail_closed_on_missing_price: true,
            ..Config::default()
        };
        reg.replace_success(&cfg_strict, vec![video_group.clone()], now);

        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &up_720_only,
                    "sora-2",
                    m("1.0"),
                    Some(&hint_720),
                    now,
                )
                .is_none(),
            "720p 具备成对报价且 0.10 <= 0.20 应放行"
        );
        let strict_1080 = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &up_720_only,
                "sora-2",
                m("1.0"),
                Some(&hint_1080),
                now,
            )
            .expect("严格模式下缺少 1080p 成对报价必须拦截");
        assert_eq!(strict_1080.kind, BlockKind::MissingPrice);

        let cfg_loose = Config {
            fail_closed_on_missing_price: false,
            ..cfg_strict.clone()
        };
        reg.replace_success(&cfg_loose, vec![video_group], now);

        let loose_high_mult = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &up_720_only,
                "sora-2",
                m("1.0"),
                Some(&hint_1080),
                now,
            )
            .expect("非严格模式下缺失 1080p 成对报价时，高倍率渠道不得借其他档位放宽倍率上限");
        assert_eq!(loose_high_mult.kind, BlockKind::PriceExceeded);

        assert!(
            reg.view()
                .evaluate_target_detailed(
                    &group,
                    &up_720_only,
                    "sora-2",
                    m("0.50"),
                    Some(&hint_1080),
                    now,
                )
                .is_none(),
            "非严格模式下未超过下游视频倍率（0.50 <= 0.50）保持原放行行为"
        );

        // 多候选档位（如同时带 resolution=720p 与 size=1920x1080）：
        // 若上游仅含 720p、下游仅含 1080p，不得跨档位比较，严格模式必须返回 MissingPrice。
        let down_1080_only = DownstreamGroup {
            id: 31,
            name: "Video-1080-Only".into(),
            platform: "openai".into(),
            rate_multiplier: m("0.50"),
            peak: None,
            image_rate_independent: false,
            image_rate_multiplier: None,
            video_rate_independent: true,
            video_rate_multiplier: Some(m("0.50")),
            tool_rate_independent: false,
            tool_rate_multiplier: None,
            models: std::collections::HashMap::from([(
                "sora-2".into(),
                DownstreamModel {
                    name: "sora-2".into(),
                    quote: ModelPriceQuote {
                        billing_mode: PriceBillingMode::Video,
                        video_per_sec: Some(m("0.60")),
                        video_price_tiers: std::collections::BTreeMap::from([(
                            "1080p".into(),
                            m("0.60"),
                        )]),
                        ..Default::default()
                    },
                },
            )]),
        };
        let group_1080 = test_group("Video-1080-Only", "0.50");
        reg.replace_success(&cfg_strict, vec![down_1080_only], now);
        let multi_cand_hint = RequestPricingHint {
            video_tier_candidates: vec!["720p".into(), "1080p".into()],
            ..Default::default()
        };
        let cross_tier = reg
            .view()
            .evaluate_target_detailed(
                &group_1080,
                &up_720_only,
                "sora-2",
                m("0.50"),
                Some(&multi_cand_hint),
                now,
            )
            .expect("上下游无共同命中档位时不得跨档位放行");
        assert_eq!(cross_tier.kind, BlockKind::MissingPrice);
    }

    #[test]
    fn partial_token_prices_still_block_overpriced_known_dim_in_non_strict_mode() {
        let off_peak = 1_797_724_800;
        let reg = Registry::new();
        let cfg_loose = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            fail_closed_on_missing_price: false,
            ..Config::default()
        };
        reg.replace_success(&cfg_loose, sample_plaza(), off_peak);

        let group = test_group("GPT-Standard", "0.30");
        // 上游仅报了输入价 $100/MTok、缺失输出价；即使账号倍率 0.20 <= 下游 0.30 且关闭严格缺价，
        // 已知输入实付 $20 > 下游售价 $0.60 仍必须立即拦截。
        let partial_expensive = test_target(
            "partial-expensive",
            "gpt-6",
            None,
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                input_per_mtok: Some(m("100")),
                output_per_mtok: None,
                ..Default::default()
            },
        );
        let decision = reg
            .view()
            .evaluate_target_detailed(
                &group,
                &partial_expensive,
                "gpt-6",
                m("0.20"),
                None,
                off_peak,
            )
            .expect("非严格模式下核心报价不完整时，已知超价维度仍必须拦截");
        assert_eq!(decision.kind, BlockKind::PriceExceeded);
        assert!(decision.reason.contains("输入价"), "{}", decision.reason);
    }

    #[test]
    fn cache_read_reference_needs_an_exact_fresh_downstream_token_price() {
        let now = 1797724800;
        let group = test_group("one", "1");
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".into(),
            max_stale_secs: 120,
            ..Config::default()
        };
        let body=serde_json::to_vec(&json!({"data":{"groups":[{
            "id":901,"name":"one","platform":"composite","rate_multiplier":0.5,"models":[
                {"id":"Demo","pricing":{"billing_mode":"token","input_price":8e-6,"output_price":4e-5,"cache_read_price":4e-7}},
                {"id":"NoRead","pricing":{"billing_mode":"token","input_price":2e-6,"output_price":5e-6}},
                {"id":"Call","pricing":{"billing_mode":"per_request","per_request_price":0.1}},
                {"id":"Costly","pricing":{"billing_mode":"token","input_price":2e-6,"cache_read_price":4e-6,"output_price":1e-5}}
             ]}]}})).unwrap();
        let reg = Registry::new();
        reg.replace_success(&cfg, parse_sub2api_downstream_plaza(&body).unwrap(), now);
        let view = reg.view();
        let estimate = view
            .cache_price(&group, "Demo", Some(200000), None, now + 1)
            .unwrap();
        assert_eq!(estimate.refreshed_at, now);
        assert_eq!(estimate.input_usd_per_million, m("4"));
        assert_eq!(estimate.read_usd_per_million, m("0.2"));
        assert!((estimate.estimated_read_savings_usd - 0.76).abs() < 1e-12);
        assert!(estimate.estimated_net_savings_usd.is_none());
        assert!(
            view.cache_price(&group, "Demo", Some(200000), Some(50), now)
                .unwrap()
                .estimated_net_savings_usd
                .is_none()
        );
        assert_eq!(
            view.cache_price(&group, "Demo", Some(200000), Some(0), now)
                .unwrap()
                .estimated_net_savings_usd,
            Some(estimate.estimated_read_savings_usd)
        );
        assert!(
            view.cache_price(&group, "Costly", Some(500000), None, now)
                .unwrap()
                .estimated_read_savings_usd
                < 0.0
        );
        assert_eq!(
            view.cache_price(&group, "Demo", Some(0), None, now)
                .unwrap()
                .estimated_read_savings_usd,
            0.0
        );
        assert!(view.cache_price(&group, "Demo", None, None, now).is_none());
        for name in ["demo", "NoRead", "Call", "Other"] {
            assert!(
                view.cache_price(&group, name, Some(100), None, now)
                    .is_none(),
                "{name}"
            );
        }
        for t in [now - 1, now + 121] {
            assert!(
                view.cache_price(&group, "Demo", Some(100), None, t)
                    .is_none()
            );
        }
        assert!(
            view.cache_price(&test_group("two", "1"), "Demo", Some(100), None, now)
                .is_none()
        );
        let disabled = Config {
            enabled: false,
            ..cfg
        };
        reg.replace_success(
            &disabled,
            parse_sub2api_downstream_plaza(&body).unwrap(),
            now,
        );
        assert!(
            reg.view()
                .cache_price(&group, "Demo", Some(100), None, now)
                .is_none()
        );
    }

    #[test]
    fn display_sell_quote_returns_reference_prices_when_gating_is_disabled() {
        let now = 1_797_724_800;
        let empty_reg = Registry::new();
        let mut group = test_group("GPT-Standard", "0.30");
        group.enforce_downstream_price = false;
        assert!(
            empty_reg
                .view()
                .display_sell_quote(&group, "gpt-6", "gpt-6", now)
                .is_none()
        );

        let reg = Registry::new();
        let cfg_disabled = Config {
            enabled: false,
            base_url: "https://down.example.com".into(),
            ..Config::default()
        };
        let body = serde_json::to_vec(&json!({
            "data": {
                "groups": [
                    {
                        "id": 71,
                        "name": "GPT-Standard",
                        "platform": "composite",
                        "rate_multiplier": 1,
                        "models": [
                            {
                                "id": "gpt-6",
                                "pricing": {
                                    "billing_mode": "token",
                                    "input_price": 2e-6,
                                    "output_price": 8e-6
                                }
                            },
                            {
                                "id": "img-model",
                                "pricing": {
                                    "billing_mode": "image",
                                    "intervals": [
                                        { "tier_label": "1K", "per_request_price": 0.05 },
                                        { "tier_label": "2K", "per_request_price": 0.08 }
                                    ]
                                }
                            },
                            {
                                "id": "vid-per-sec",
                                "pricing": {
                                    "billing_mode": "video",
                                    "video_pricing": { "unit": "per_second", "default_resolution": "720p" },
                                    "per_request_price": 0.65,
                                    "intervals": [
                                        { "tier_label": "480p", "per_request_price": 0.35 },
                                        { "tier_label": "720p", "per_request_price": 0.65 }
                                    ]
                                }
                            },
                            {
                                "id": "vid-per-req",
                                "pricing": {
                                    "billing_mode": "video",
                                    "video_pricing": { "unit": "per_request", "default_resolution": "720p" },
                                    "per_request_price": 7.8,
                                    "intervals": [
                                        { "tier_label": "480p", "per_request_price": 5 },
                                        { "tier_label": "720p", "per_request_price": 7.8 }
                                    ]
                                }
                            }
                        ]
                    }
                ]
            }
        }))
        .unwrap();
        let parsed = parse_sub2api_downstream_plaza(&body).unwrap();
        reg.replace_success(&cfg_disabled, parsed, now);

        // 门控关闭时，effective_sell_quote 与 evaluate_target_detailed 必须仍为 None。
        assert!(
            reg.view()
                .effective_sell_quote(&group, "gpt-6", "gpt-6", now)
                .is_none()
        );
        let dummy_target = test_target("t", "gpt-6", None, ModelPriceQuote::default());
        assert!(
            reg.view()
                .evaluate_target_detailed(&group, &dummy_target, "gpt-6", m("10"), None, now)
                .is_none()
        );

        // display_sell_quote 应返回参考下游价（覆盖 Token / 图片 / 按秒视频 / 按次视频及分档）。
        let tok = reg
            .view()
            .display_sell_quote(&group, "gpt-6", "gpt-6", now)
            .expect("应返回 Token 参考售价");
        assert_eq!(tok.input_per_mtok, Some(m("2")));
        assert_eq!(tok.output_per_mtok, Some(m("8")));

        let img = reg
            .view()
            .display_sell_quote(&group, "img-model", "img-model", now)
            .expect("应返回按次图片参考售价");
        assert_eq!(img.call_price, Some(m("0.05")));
        assert_eq!(img.call_price_tiers.get("2k"), Some(&m("0.08")));

        let vid_sec = reg
            .view()
            .display_sell_quote(&group, "vid-per-sec", "vid-per-sec", now)
            .expect("应返回按秒视频参考售价");
        assert_eq!(vid_sec.video_per_sec, Some(m("0.65")));
        assert_eq!(vid_sec.video_price_tiers.get("480p"), Some(&m("0.35")));
        assert_eq!(vid_sec.video_price_tiers.get("720p"), Some(&m("0.65")));

        let vid_req = reg
            .view()
            .display_sell_quote(&group, "vid-per-req", "vid-per-req", now)
            .expect("应返回按次视频参考售价");
        assert_eq!(vid_req.call_price, Some(m("7.8")));
        assert_eq!(vid_req.call_price_tiers.get("480p"), Some(&m("5")));
        assert_eq!(vid_req.call_price_tiers.get("720p"), Some(&m("7.8")));
    }

    #[test]
    fn billing_mode_without_numeric_prices_counts_as_missing_both() {
        let now = 1_800_000_000i64;
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".to_string(),
            fail_closed_on_missing_price: true,
            fail_closed_on_stale: false,
            ..Config::default()
        };
        let dg = DownstreamGroup {
            id: 1,
            name: "G".to_string(),
            platform: String::new(),
            rate_multiplier: m("1"),
            peak: None,
            image_rate_independent: false,
            image_rate_multiplier: None,
            video_rate_independent: false,
            video_rate_multiplier: None,
            tool_rate_independent: false,
            tool_rate_multiplier: None,
            models: HashMap::new(),
        };
        let reg = Registry::new();
        reg.replace_success(&cfg, vec![dg], now);

        let mut group = test_group("G", "1");
        group.enforce_downstream_price = true;
        let quote_only_mode = ModelPriceQuote {
            billing_mode: PriceBillingMode::Image,
            ..ModelPriceQuote::default()
        };
        let target = test_target("t1", "gpt-image-empty", None, quote_only_mode);
        assert!(!target_has_any_upstream_price(&target));
        let decision = reg
            .view()
            .evaluate_target_detailed(&group, &target, "gpt-image-empty", m("1"), None, now)
            .expect("下游缺模型且上游仅有 billing_mode 无单价时应拦截");
        assert_eq!(decision.kind, BlockKind::MissingPrice);
        assert_eq!(decision.missing_scope, Some(MissingPriceScope::Both));
    }

    #[test]
    fn replace_success_if_gen_detailed_reports_committed_kept_stale_and_gen_mismatch() {
        let now = 1_800_000_000i64;
        let cfg = Config {
            enabled: true,
            base_url: "https://down.example.com".to_string(),
            ..Config::default()
        };
        let dg = DownstreamGroup {
            id: 1,
            name: "G".to_string(),
            platform: String::new(),
            rate_multiplier: m("1"),
            peak: None,
            image_rate_independent: false,
            image_rate_multiplier: None,
            video_rate_independent: false,
            video_rate_multiplier: None,
            tool_rate_independent: false,
            tool_rate_multiplier: None,
            models: HashMap::new(),
        };
        let reg = Registry::new();
        let gen0 = reg.generation();
        assert_eq!(
            reg.replace_success_if_gen_detailed(gen0, &cfg, vec![dg.clone()], now),
            RefreshOutcome::Committed(1)
        );
        // 同源空分组刷新必须报告 KeptStale 并保留原快照。
        assert_eq!(
            reg.replace_success_if_gen_detailed(gen0, &cfg, Vec::new(), now + 10),
            RefreshOutcome::KeptStale("下游 Sub2API 返回空分组列表，已保留原快照".to_string())
        );
        assert_eq!(reg.view().snapshot().groups.len(), 1);
        // 代次推进后旧刷新必须报告 GenerationMismatch。
        reg.clear_for_config_change(&cfg);
        assert_eq!(
            reg.replace_success_if_gen_detailed(gen0, &cfg, vec![dg], now + 20),
            RefreshOutcome::GenerationMismatch
        );
    }
}
