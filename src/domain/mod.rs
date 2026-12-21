//! 领域类型：分组、上游账号、逻辑模型与调度目标（§4）。

pub mod fixed;

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

pub use fixed::Multiplier;

/// 下游入口协议，同时也是上游原生端点的类型。
///
/// serde 名称必须与 [`Protocol::as_str`] 完全一致：前者是 API 契约，后者是
/// 数据库取值，两者一旦分叉，后台存进去的值网关就读不出来。因此每个变体都
/// 显式 `rename`，不依赖 `rename_all` 的推导规则。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protocol {
    /// `POST /v1/chat/completions`
    #[serde(rename = "openai_chat")]
    OpenAiChat,
    /// `POST /v1/responses`
    #[serde(rename = "openai_responses")]
    OpenAiResponses,
    /// `POST /v1/messages`
    #[serde(rename = "anthropic_messages")]
    AnthropicMessages,
    /// `POST /v1beta/models/{model}:generateContent`
    #[serde(rename = "gemini")]
    Gemini,
}

impl Protocol {
    /// 全部受支持的协议变体。
    pub const ALL: [Self; 4] = [
        Self::OpenAiChat,
        Self::OpenAiResponses,
        Self::AnthropicMessages,
        Self::Gemini,
    ];

    /// 返回全部受支持的协议切片。
    pub fn all() -> &'static [Self] {
        &Self::ALL
    }

    /// 数据库与 API 中使用的稳定标识。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiChat => "openai_chat",
            Self::OpenAiResponses => "openai_responses",
            Self::AnthropicMessages => "anthropic_messages",
            Self::Gemini => "gemini",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "openai_chat" => Some(Self::OpenAiChat),
            "openai_responses" => Some(Self::OpenAiResponses),
            "anthropic_messages" => Some(Self::AnthropicMessages),
            "gemini" => Some(Self::Gemini),
            _ => None,
        }
    }
}

impl std::fmt::Display for Protocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 账号或调度目标显式声明的媒体端点能力。
///
/// 区分原生生图、Chat 对话生图、Chat→生图适配以及 OpenAI / Ark / MiniMax / Gemini Veo 视频接口，
/// 让调度器在选路阶段精准过滤不可达目标并按需启用跨协议适配器。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum MediaCapability {
    /// 上游支持原生 OpenAI Images 接口（`/v1/images/generations`、`/edits` 等）。
    #[serde(rename = "native_images")]
    NativeImages,
    /// 上游支持通过 `POST /v1/chat/completions` 生图（返回图片 URL / `data:` URI）。
    #[serde(rename = "chat_images")]
    ChatImages,
    /// 显式授权将下游 `POST /v1/chat/completions` 适配转发至上游生图接口（OpenAI Images 或 Gemini 生图）。
    #[serde(rename = "chat_to_images")]
    ChatToImages,
    /// 上游支持 Gemini `:generateContent` / `:streamGenerateContent` 原生多模态生图（Nano Banana 等）。
    #[serde(rename = "gemini_images")]
    GeminiImages,
    /// 上游支持 Gemini Imagen `:predict` 生图接口（Imagen 3 / 4 等）。
    #[serde(rename = "gemini_imagen")]
    GeminiImagen,
    /// 上游支持 OpenAI Videos 接口（`/v1/videos*`）。
    #[serde(rename = "openai_videos")]
    OpenAiVideos,
    /// 上游支持火山方舟 Ark / Seedance 视频任务接口（`/api/v3/contents/generations/tasks*`）。
    #[serde(rename = "ark_video_tasks")]
    ArkVideoTasks,
    /// 上游支持 MiniMax 视频接口（`/v1/video_generation` 等）。
    #[serde(rename = "minimax_video")]
    MinimaxVideo,
    /// 上游支持 Gemini Veo 视频长任务接口（`/v1beta/models/{model}:predictLongRunning` 等）。
    #[serde(rename = "gemini_veo")]
    GeminiVeo,
}

impl MediaCapability {
    pub const ALL: [Self; 9] = [
        Self::NativeImages,
        Self::ChatImages,
        Self::ChatToImages,
        Self::GeminiImages,
        Self::GeminiImagen,
        Self::OpenAiVideos,
        Self::ArkVideoTasks,
        Self::MinimaxVideo,
        Self::GeminiVeo,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::NativeImages => "native_images",
            Self::ChatImages => "chat_images",
            Self::ChatToImages => "chat_to_images",
            Self::GeminiImages => "gemini_images",
            Self::GeminiImagen => "gemini_imagen",
            Self::OpenAiVideos => "openai_videos",
            Self::ArkVideoTasks => "ark_video_tasks",
            Self::MinimaxVideo => "minimax_video",
            Self::GeminiVeo => "gemini_veo",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "native_images" => Some(Self::NativeImages),
            "chat_images" => Some(Self::ChatImages),
            "chat_to_images" => Some(Self::ChatToImages),
            "gemini_images" => Some(Self::GeminiImages),
            "gemini_imagen" => Some(Self::GeminiImagen),
            "openai_videos" => Some(Self::OpenAiVideos),
            "ark_video_tasks" => Some(Self::ArkVideoTasks),
            "minimax_video" => Some(Self::MinimaxVideo),
            "gemini_veo" => Some(Self::GeminiVeo),
            _ => None,
        }
    }
}

impl std::fmt::Display for MediaCapability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 一组规范化（有序、去重）的媒体端点能力集合。
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MediaCapabilities(pub BTreeSet<MediaCapability>);

impl MediaCapabilities {
    pub fn new() -> Self {
        Self(BTreeSet::new())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn contains(&self, cap: MediaCapability) -> bool {
        self.0.contains(&cap)
    }

    pub fn has_native_images_explicit(&self) -> bool {
        self.contains(MediaCapability::NativeImages)
    }

    pub fn has_native_images(&self) -> bool {
        self.contains(MediaCapability::NativeImages)
            || (self.contains(MediaCapability::ChatToImages)
                && !self.contains(MediaCapability::GeminiImages)
                && !self.contains(MediaCapability::GeminiImagen))
    }

    pub fn has_chat_images(&self) -> bool {
        self.contains(MediaCapability::ChatImages)
    }

    pub fn has_chat_to_images(&self) -> bool {
        self.contains(MediaCapability::ChatToImages)
    }

    pub fn has_gemini_images(&self) -> bool {
        self.contains(MediaCapability::GeminiImages)
    }

    pub fn has_gemini_imagen(&self) -> bool {
        self.contains(MediaCapability::GeminiImagen)
    }

    pub fn has_openai_videos(&self) -> bool {
        self.contains(MediaCapability::OpenAiVideos)
    }

    pub fn has_ark_video_tasks(&self) -> bool {
        self.contains(MediaCapability::ArkVideoTasks)
    }

    pub fn has_minimax_video(&self) -> bool {
        self.contains(MediaCapability::MinimaxVideo)
    }

    pub fn has_gemini_veo(&self) -> bool {
        self.contains(MediaCapability::GeminiVeo)
    }

    pub fn to_json_string(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "[]".to_string())
    }

    pub fn parse_json(raw: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(raw)
    }
}

impl std::iter::FromIterator<MediaCapability> for MediaCapabilities {
    fn from_iter<T: IntoIterator<Item = MediaCapability>>(iter: T) -> Self {
        Self(iter.into_iter().collect())
    }
}

/// 账号的倍率来源（§11.2）。每个账号只能选一种。
///
/// 手动来源的状态永远是"已知"，不受自动刷新失败影响；两种自动来源都需要
/// 后台探针周期性刷新，失败后按 §11.4 进入宽限期。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MultiplierMode {
    #[serde(rename = "manual")]
    Manual,
    /// Key 级 `/v1/sub2api/billing`，一把 API Key 即可。
    #[serde(rename = "sub2api")]
    Sub2Api,
    /// `/api/user/self/groups`，需要访问令牌与用户 ID 两个额外凭据。
    #[serde(rename = "new_api")]
    NewApi,
}

impl MultiplierMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Sub2Api => "sub2api",
            Self::NewApi => "new_api",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "manual" => Some(Self::Manual),
            "sub2api" => Some(Self::Sub2Api),
            "new_api" => Some(Self::NewApi),
            _ => None,
        }
    }

    /// 是否需要后台探针刷新。
    pub fn is_automatic(self) -> bool {
        !matches!(self, Self::Manual)
    }
}

/// RPM、TPM 与最大并发限制（§17.1）。`None` 表示不限。
///
/// 账号提供默认值，调度目标可以逐项覆盖——覆盖的粒度是"某一项"，不是整组，
/// 否则想单独收紧 RPM 的人还得把并发也抄一遍。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Limits {
    pub rpm: Option<u32>,
    /// TPM 只能按请求体保守估算，后台需要显式标注"估算限流"（§17.2）。
    pub tpm: Option<u32>,
    pub max_concurrency: Option<u32>,
}

impl Limits {
    /// 调用方没提并发时，沿用已经配好的上限。
    ///
    /// `None` 在准入路径上表示"调用方对并发没有意见"，而**不是**"把上限改成
    /// 不限"。两者混同会让一个已经校准到 1 的目标被当成有空位（§17.1）。
    pub fn with_configured(self, configured: Option<u32>) -> Limits {
        Limits {
            max_concurrency: self.max_concurrency.or(configured),
            ..self
        }
    }

    /// 用目标的覆盖值盖住账号默认值，逐项生效。
    pub fn overridden_by(self, over: Limits) -> Limits {
        Limits {
            rpm: over.rpm.or(self.rpm),
            tpm: over.tpm.or(self.tpm),
            max_concurrency: over.max_concurrency.or(self.max_concurrency),
        }
    }
}

/// 分组调度权重，五项之和必须为 100（§6.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulingWeights {
    pub multiplier: u32,
    pub reliability: u32,
    pub first_token: u32,
    pub throughput: u32,
    /// 缓存命中率。与可靠性一样是天然 0-1 的量，不需要参照系归一化。
    ///
    /// `serde(default)` 是给老客户端留的门：只发四项的请求仍然能落成
    /// 「缓存维权重 0」——和升级前的老库、老备份是同一个语义（见 v24 迁移），
    /// 而不是直接 400。
    #[serde(default)]
    pub cache_hit: u32,
}

impl SchedulingWeights {
    pub const TOTAL: u32 = 100;

    pub fn sum(&self) -> u32 {
        self.multiplier + self.reliability + self.first_token + self.throughput + self.cache_hit
    }

    pub fn is_valid(&self) -> bool {
        self.sum() == Self::TOTAL
    }
}

impl Default for SchedulingWeights {
    /// 默认 30 / 30 / 15 / 15 / 10（§6.3），按「倍率、可靠性、缓存命中率、
    /// 输出速度、首字延迟」的顺序理解。
    ///
    /// 缓存命中率与可靠性并列第二权重：命中率直接决定同样一轮对话要付多少
    /// 输入 Token，而它此前只体现在成本里、从不参与层内选谁。首字延迟压到
    /// 最低——它是用户体感最强的一维，但也最容易被单个慢样本带偏。
    fn default() -> Self {
        Self {
            multiplier: 30,
            reliability: 30,
            first_token: 10,
            throughput: 15,
            cache_hit: 15,
        }
    }
}

/// 队列总容量「不限」的哨兵值（§6.3），也是新建分组的默认值（v1.1.37 起）。
///
/// 用最大值而不是 0 或 `Option`：0 在这个字段上已经有「不排队」的语义，
/// 两者混用会让「关掉排队」和「放开排队」变成同一个值。默认不限是有意的产品
/// 决定：排队本来就是稀缺路径，先卡容量只会让突发流量直接 429；等待时长仍由
/// 分组的最长等待与请求总超时兜底。
pub const QUEUE_UNLIMITED: u32 = u32::MAX;

/// 分组：完全独立的调用空间，也是调度的硬边界（§4.1）。
///
/// `PartialEq` 供配置版本判定使用（见 `config::ConfigService::reload`）：
/// 它比较的是"配置内容有没有变"，不是"数据库行有没有被写过"。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    pub key_digest_hex: String,
    /// 允许使用的最高有效倍率，绝对红线。
    pub multiplier_limit: Multiplier,
    pub weights: SchedulingWeights,
    /// 队列总容量：所有目标队列加起来最多能有几个请求在等。
    ///
    /// 语义有三档，不要混：`0` 是**不排队**（需要等待的请求直接 429），
    /// `QUEUE_UNLIMITED` 是**不限**（默认），其余是正常上限。
    pub queue_capacity: u32,
    /// 层内全忙时最多等待多久；0 表示跟随请求总超时（§6.3）。
    pub max_wait_secs: u32,
    pub allow_degrade: bool,
    /// 上游不支持原生后台时，是否允许网关托管后台任务（计划 §29.1）。
    pub allow_managed_background: bool,
    /// 绑定的下游 Sub2API 分组 ID（优先于名称匹配）。
    pub downstream_group_id: Option<i64>,
    /// 绑定的下游 Sub2API 分组名（与 ID 均为空时按分组名自动匹配）。
    pub downstream_group_name: Option<String>,
    /// 命中下游 Sub2API 分组时是否启用倍率与绝对价格门控（默认开启）。
    pub enforce_downstream_price: bool,
    /// 分组级独立按次单价上限（中转站统一额度/次，1 CNY = 1 USD）；`None` 表示不设固定按次硬顶。
    pub call_price_limit: Option<Multiplier>,
    /// 按次模型路由开关：开启后同层严格优先选有效单次价最低的目标，同价再按综合评分加权随机。
    pub per_call_lowest_price_first: bool,
    pub created_at: OffsetDateTime,
}

/// 上游账号：一套独立凭据与连接配置（§4.2）。
///
/// `PartialEq` 供配置版本判定使用；`model_synced_at` 这类后台高频字段由
/// 调用方归一化后再比（见 `config::same_account`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account {
    pub id: String,
    /// 所属分组；`None` 表示**未分配**（§4.2.3）。
    ///
    /// 未分配账号可以配凭据、模型目录与倍率，但不参与任何调度：它没有调度
    /// 目标，配置装配时也不会进入任何分组。把它分配给某个分组时才按对外名
    /// 把模型迁过去，与 §4.2.2 的搬家是同一条路径。
    pub group_id: Option<String>,
    pub name: String,
    /// 模型目录与推理调用地址。
    pub base_url: String,
    /// 管理接口单独部署时使用的地址。未配置时跟随调用地址。
    pub management_url: Option<String>,
    pub preferred_protocol: Protocol,
    pub adaptive_protocol: bool,
    /// 账号级媒体端点能力声明；`None` 表示沿用传统协议族推测规则，
    /// `Some` 表示严格按声明集合选路与启用跨协议适配器。
    pub media_capabilities: Option<MediaCapabilities>,
    pub default_priority: i32,
    /// 手填的账号级校准系数，`有效倍率 = 上游倍率 × 校准系数`。
    pub calibration: Multiplier,
    /// 倍率来源。手动以外的来源由后台探针刷新（§11.2）。
    pub multiplier_mode: MultiplierMode,
    /// 手动倍率，同时也是自动来源尚未刷新成功前的初值。
    pub manual_multiplier: Multiplier,
    /// New API 探针必需的用户 ID（`New-Api-User` 请求头）。
    pub new_api_user_id: Option<String>,
    /// New API 站点上这把 Key 所属的分组名；留空时保守取可用分组中的最高倍率。
    pub new_api_group: Option<String>,
    /// 账号级 RPM / TPM / 最大并发默认值（§17.1）。
    pub limits: Limits,
    pub allow_private_network: bool,
    pub enabled: bool,
    /// 分组备用账号标记：开启后日常不参与调度，仅当同分组其他正常账号全部不可用时
    /// 才会切换接管；正常账号恢复后自动切回并恢复备用状态。倍率上限等硬约束照常生效。
    pub is_backup: bool,
    /// 模型自动同步：打开后忽略选择集，全量托管上游模型（§16.2）。
    pub auto_sync: bool,
    /// 账号级隐藏原始模型开关（§16.4 修订）。
    ///
    /// 打开后只暴露目录里设置了"下游模型名"的模型；没有设置下游模型名的
    /// 目录行不会对下游开放。
    pub hide_original: bool,
    /// 上一次模型同步完成的时间；`None` 表示从未同步过。
    pub model_synced_at: Option<i64>,
    pub created_at: OffsetDateTime,
}

impl Account {
    pub fn management_url(&self) -> &str {
        self.management_url.as_deref().unwrap_or(&self.base_url)
    }

    pub fn same_pricing_source(&self, other: &Self) -> bool {
        self.management_url() == other.management_url()
            && self.multiplier_mode == other.multiplier_mode
            && self.new_api_user_id == other.new_api_user_id
            && self.new_api_group == other.new_api_group
    }

    /// 由手动倍率算出的有效倍率。
    ///
    /// 自动来源的账号必须改用 [`crate::multiplier`] 中的动态状态：倍率是动态
    /// 安全状态，不跟随配置版本（§21）。这里保留的是"配置里写着什么"。
    pub fn configured_effective_multiplier(&self) -> Multiplier {
        self.manual_multiplier.mul_ceil(self.calibration)
    }
}

/// 逻辑模型：下游看到的名称（§4.4）。由账号目录自动调和生成，随最后一个
/// 调度目标一起消失（§零之一）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalModel {
    pub id: String,
    pub group_id: String,
    pub name: String,
    pub enabled: bool,
    /// 逻辑模型级独立按次单价上限；`Some(v)` 覆盖分组级 `call_price_limit`，`None` 继承分组级上限。
    pub call_price_limit: Option<Multiplier>,
    pub created_at: OffsetDateTime,
}

impl LogicalModel {
    /// 计算该逻辑模型生效的独立按次单价上限（模型级覆盖分组级）。
    pub fn effective_call_price_limit(&self, group: &Group) -> Option<Multiplier> {
        self.call_price_limit.or(group.call_price_limit)
    }
}

/// 调度目标：`分组 + 上游账号 + 具体上游模型`（§4.5）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchTarget {
    pub id: String,
    pub logical_model_id: String,
    pub account_id: String,
    pub upstream_model: String,
    /// 逐项覆盖账号的 RPM / TPM / 最大并发（§17.1）。
    pub limits: Limits,
    pub enabled: bool,
    pub created_at: OffsetDateTime,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_roundtrips_through_its_stable_identifier() {
        for &protocol in Protocol::all() {
            assert_eq!(Protocol::parse(protocol.as_str()), Some(protocol));
            assert_eq!(protocol.to_string(), protocol.as_str());
        }
        assert_eq!(Protocol::parse("gemini"), Some(Protocol::Gemini));
        assert_eq!(Protocol::parse("unknown"), None);
    }

    #[test]
    fn serde_names_match_the_database_identifiers() {
        // 两者分叉会让后台写入的值在网关侧无法识别，必须锁死。
        for &protocol in Protocol::all() {
            let encoded = serde_json::to_string(&protocol).unwrap();
            assert_eq!(encoded, format!("\"{}\"", protocol.as_str()));
            assert_eq!(
                serde_json::from_str::<Protocol>(&encoded).unwrap(),
                protocol
            );
        }
        for mode in [
            MultiplierMode::Manual,
            MultiplierMode::Sub2Api,
            MultiplierMode::NewApi,
        ] {
            let encoded = serde_json::to_string(&mode).unwrap();
            assert_eq!(encoded, format!("\"{}\"", mode.as_str()));
            assert_eq!(MultiplierMode::parse(mode.as_str()), Some(mode));
        }
    }

    #[test]
    fn target_limits_override_the_account_item_by_item() {
        let account = Limits {
            rpm: Some(600),
            tpm: Some(200_000),
            max_concurrency: Some(8),
        };
        // 只想单独收紧并发的人不必把 RPM 和 TPM 重抄一遍。
        let effective = account.overridden_by(Limits {
            max_concurrency: Some(2),
            ..Limits::default()
        });
        assert_eq!(effective.rpm, Some(600));
        assert_eq!(effective.tpm, Some(200_000));
        assert_eq!(effective.max_concurrency, Some(2));
    }

    #[test]
    fn only_manual_multipliers_skip_the_refresh_task() {
        assert!(!MultiplierMode::Manual.is_automatic());
        assert!(MultiplierMode::Sub2Api.is_automatic());
        assert!(MultiplierMode::NewApi.is_automatic());
    }

    #[test]
    fn default_weights_sum_to_one_hundred() {
        // 默认 = 「均衡」预设：倍率·可靠性·命中率·速度·首字 = 30/30/15/15/10。
        let weights = SchedulingWeights::default();
        assert_eq!(weights.multiplier, 30);
        assert_eq!(weights.reliability, 30);
        assert_eq!(weights.cache_hit, 15);
        assert_eq!(weights.throughput, 15);
        assert_eq!(weights.first_token, 10);
        assert!(weights.is_valid());
    }

    #[test]
    fn invalid_weights_are_detected() {
        let weights = SchedulingWeights {
            multiplier: 40,
            reliability: 25,
            first_token: 15,
            throughput: 10,
            cache_hit: 5,
        };
        assert!(!weights.is_valid());
    }
}
