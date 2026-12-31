//! 候选资格、分层、层内选择、粘性与排队（§9、§10、§13.6）。
//!
//! **严格阶梯**是这个模块唯一不可协商的规则：优先级数字相同的目标构成一层，
//! 当前层只要还有一个合格目标，就绝不使用下一层。层内才轮到评分说话——评分
//! 决定**层内选谁**，永远不影响跨层顺序。

pub mod queue;
pub mod score;
pub mod sticky;

use std::sync::Arc;
use std::time::Duration;

use crate::config::{GroupView, TargetView};
use crate::domain::{Multiplier, Protocol};
use crate::gateway::error::ErrorCode;
use crate::health;
use crate::multiplier;
use crate::protocol::translate::Translation;
use crate::upstream::endpoints::{self, Choice};
use crate::upstream::{Endpoint, evidence::Evidence};

/// 失控保护：一次请求最多尝试这么多个目标（§13.1）。
pub const MAX_TARGET_ATTEMPTS: usize = 8;

/// 某个目标不合格的原因。用于在全部目标都失败时给出准确的错误码。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ineligible {
    /// 账号或目标被管理员停用。
    Disabled,
    /// 有效倍率高于分组倍率上限（§11.1）。
    MultiplierExceeded,
    /// 有效按次单价高于分组或逻辑模型级独立按次单价上限。
    CallPriceExceeded(String),
    /// 上游有效倍率或模型绝对价格高于下游 Sub2API 售价，或严格模式下快照过期/绑定未命中。
    DownstreamPriceExceeded(crate::downstream::BlockDecision),
    /// 严格模式下上游或下游缺少该模型定价（真实调用时可先触发按需同步再复核）。
    DownstreamMissingPrice {
        reason: String,
        scope: crate::downstream::MissingPriceScope,
    },
    /// 上游明确拒绝计费权限，或自动倍率已超过宽限期（§11.4）。
    MultiplierUnknown,
    /// 这个账号**结构上**表达不了本次请求（没有可用端点，§14.3、§14.8）。
    ///
    /// 静态事实：再等一会儿、再看一眼还是这个结果，所以它对外的语义是
    /// "重试没有意义"（§18.3）。
    Unsupported(String),
    /// 动态状态不允许：熔断、额度耗尽、鉴权失败或暂时容量不足。
    ///
    /// 第二个字段是**归因到哪把 Key**（凭据摘要）。单 Key 账号与账号级原因
    /// 都是 `None`；多 Key 账号里"某一把握了"必须说清楚是哪一把，否则请求
    /// 记录只能告诉你"这个账号不行"，而管理员要改的是其中一把（§4.2.1）。
    Unavailable(health::Unavailable, Option<String>),
}

impl Ineligible {
    /// 给请求记录用的可读原因（§24.1）。只描述类别，不带账号 ID 等细节。
    fn describe(&self) -> String {
        match self {
            Self::Disabled => "已停用".to_string(),
            Self::MultiplierExceeded => "倍率超限".to_string(),
            Self::CallPriceExceeded(_) => "按次超限".to_string(),
            Self::DownstreamPriceExceeded(decision) => {
                use crate::downstream::BlockKind;
                match decision.kind {
                    BlockKind::BindingUnmatched => "下游分组未匹配".to_string(),
                    BlockKind::SnapshotStale => "下游报价过期".to_string(),
                    BlockKind::MissingPrice => "缺少价格".to_string(),
                    BlockKind::PriceExceeded => format!(
                        "{}高于下游售价",
                        decision.token_dimension.unwrap_or_default()
                    ),
                }
            }
            Self::DownstreamMissingPrice { scope, .. } => {
                use crate::downstream::MissingPriceScope;
                match scope {
                    MissingPriceScope::Upstream => "缺少上游价格",
                    MissingPriceScope::Downstream => "缺少下游价格",
                    MissingPriceScope::Both => "缺少上下游价格",
                }
                .to_string()
            }
            Self::MultiplierUnknown => "倍率未知".to_string(),
            Self::Unsupported(_) => "能力不支持".to_string(),
            Self::Unavailable(reason, key) => {
                let base = match reason {
                    health::Unavailable::KeyInvalid => "Key 失效",
                    health::Unavailable::NoKey => "没有可用的 Key",
                    health::Unavailable::QuotaExhausted => "额度耗尽",
                    health::Unavailable::Cooling => "冷却中",
                    health::Unavailable::ConcurrencyFull => "并发已满",
                    health::Unavailable::RateLimited => "限流中",
                    health::Unavailable::ExceedsTokenLimit => "单次请求超过 TPM 上限",
                };
                match key {
                    // 归因到具体某把 Key 时把摘要前 8 位带上：够在后台对上号，
                    // 又不构成可用的凭据信息（§23.4）。
                    Some(digest) => format!("{base}（Key {}）", short_digest(digest)),
                    None => base.to_string(),
                }
            }
        }
    }

    /// 给对外文案用的详细说法（§18.3、§24.1）。
    ///
    /// [`Self::describe`] 只给类别词，够填请求记录的过滤摘要；对外报文要直接
    /// 送到客户端与管理员眼前，必须带上**具体是哪个账号、哪项能力、哪个端点**，
    /// 否则"模型没有可用目标"会把性质完全不同的几件事说成一句。
    fn describe_detailed(&self) -> String {
        match self {
            Self::Unsupported(detail) => format!("{}（{detail}）", self.describe()),
            Self::CallPriceExceeded(detail) => format!("{}（{detail}）", self.describe()),
            Self::DownstreamPriceExceeded(decision) => {
                format!("{}（{}）", self.describe(), decision.reason)
            }
            Self::DownstreamMissingPrice { reason, .. } => {
                format!("{}（{reason}）", self.describe())
            }
            other => other.describe(),
        }
    }

    /// 混合原因下"最值得报出来"的排序，小者优先（§18.3）。
    ///
    /// 自己会好的排最前——客户端重试有意义；其次是能指名道姓的能力/端点问题，
    /// 管理员能直接去改；倍率与停用属于纯配置问题，排最后。早先的实现取"第一个
    /// 非能力原因"，于是一条能力封禁会被邻居目标的"已停用"顶掉，把管理员引到
    /// 完全错误的方向。
    fn rank(&self) -> u8 {
        match self {
            // 会自己好的排最前。
            Self::Unavailable(reason, _) if reason.is_queueable() => 0,
            Self::Unavailable(_, _) => 2,
            Self::Unsupported(_) => 3,
            Self::MultiplierExceeded
            | Self::CallPriceExceeded(_)
            | Self::DownstreamPriceExceeded(_)
            | Self::DownstreamMissingPrice { .. }
            | Self::MultiplierUnknown => 4,
            Self::Disabled => 5,
        }
    }

    fn error_code(&self) -> ErrorCode {
        match self {
            Self::MultiplierExceeded
            | Self::CallPriceExceeded(_)
            | Self::DownstreamPriceExceeded(_)
            | Self::DownstreamMissingPrice { .. } => ErrorCode::MultiplierExceeded,
            Self::MultiplierUnknown => ErrorCode::MultiplierUnknown,
            Self::Unsupported(_) => ErrorCode::UnsupportedParameter,
            Self::Unavailable(health::Unavailable::RateLimited, _) => ErrorCode::RateLimited,
            _ => ErrorCode::NoEligibleTarget,
        }
    }

    /// 只有临时容量不足才允许排队等待（§13.6）。
    pub(crate) fn is_queueable(&self) -> bool {
        matches!(self, Self::Unavailable(reason, _) if reason.is_queueable())
    }
}

/// 凭据摘要的短标识，只用于日志与请求记录里的归因。
fn short_digest(digest: &str) -> &str {
    &digest[..digest.len().min(8)]
}

/// 路由评估发现的缺价同步需求（用于真实调用发生时立即按需同步上游/下游价格）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MissingPriceSyncNeeds {
    pub need_downstream: bool,
    /// 缺失上游价格且其余静态资格已通过的候选账号 ID（正常号优先、按优先级升序去重）。
    pub upstream_account_ids: Vec<String>,
}

impl MissingPriceSyncNeeds {
    pub fn is_empty(&self) -> bool {
        !self.need_downstream && self.upstream_account_ids.is_empty()
    }
}

/// 选择失败的结果，携带对外错误码与可读原因。
#[derive(Debug, Clone)]
pub struct SelectionFailure {
    pub code: ErrorCode,
    pub message: String,
    /// 每个目标被过滤掉的原因；写进请求记录，事后不必再猜（§24.1）。
    ///
    /// 这里**必须**带上：`plan()` 直接失败时根本没有 `Plan` 可读，而失败的原因
    /// （全在冷却、全停用、倍率超限）恰恰是管理员唯一需要的信息。缺了它，库里
    /// 只剩一句"没有可用的调度目标"，与"网关挂了"看起来一模一样。
    pub filtered: Vec<FilteredReason>,
    /// 拦路的目标里最早能自己恢复的那一个还要等多久（§13.6）。
    ///
    /// 只有**冷却**会自己过去；停用、倍率超限与能力不支持等到天亮也不会变，
    /// 所以这里只认冷却，其余情况给 `None`（立刻如实报错）。
    ///
    /// 为什么必须带上**时长**而不是一个布尔量：冷却的退避是指数的（5 秒起步、
    /// 上限 300 秒）。只知道"能等"而不知道"要等多久"，调用方就只能盲等一段
    /// 固定预算——对一个已经冷却 200 秒的目标，这段盲等除了占住排队名额、
    /// 把 503 拖成超时之外什么也做不到。
    pub wait: Option<Duration>,
    /// 若存在因缺价被拦的候选目标，记录需要按需同步的下游/上游范围。
    pub missing_price_sync: MissingPriceSyncNeeds,
}

impl SelectionFailure {
    /// 候选过滤原因摘要（§24.1），与 [`Plan::filter_summary`] 同口径。
    pub fn filter_summary(&self) -> Option<String> {
        summarize(&self.filtered)
    }

    /// 候选过滤原因的具体说明（§24.1），与 [`Plan::filter_details`] 同口径。
    pub fn filter_details(&self) -> Option<String> {
        detailize(&self.filtered)
    }
}

/// 一个候选目标及其此刻的倍率、按次单价、评分与端点尝试顺序。
#[derive(Debug, Clone)]
pub struct Candidate {
    pub target: Arc<TargetView>,
    /// 此刻的有效倍率，已含校准系数与峰值时段。
    pub multiplier: Multiplier,
    /// 此刻的有效按次单价（`基准按次价 × 有效倍率`）；`None` 表示按倍率/Token 计费。
    pub call_price: Option<Multiplier>,
    pub score: score::Score,
    /// 按 §14.3 排好的端点尝试顺序，第一个是保真度最高的。
    pub endpoints: Vec<Choice>,
    /// 内置能力目录明确说"这个模型不支持本次请求需要的某项能力"（§16.6）。
    ///
    /// 这只是**初判**，不是硬性不合格：目录可能过时，而真实请求结果才是最高
    /// 优先级的证据。所以它只让这个候选在层内排到后面，不把它踢出计划。
    pub catalog_discouraged: bool,
    /// 本候选是否属于"整池深度瞬时冷却"时放出的提前单飞紧急探活目标（携带逻辑模型池 ID）。
    pub emergency_probe_pool: Option<String>,
    /// 本候选是否属于"分组全员异常兜底逐个试探"路径（所有正常候选均不可用时启用）。
    pub fallback_probe: bool,
    /// 兜底试探的健康档位（0 = 冷却中，1 = 额度耗尽，2 = Key 失效；正常候选固定为 0）。
    pub fallback_rank: u8,
}

impl Candidate {
    /// 这个目标能否无损表达本次请求。
    pub fn is_lossless(&self) -> bool {
        self.endpoints.first().is_some_and(Choice::is_lossless)
    }

    /// 层内选谁时的偏好档：0 最好。
    ///
    /// - 0：无损，且目录没有异议；
    /// - 1：无损，但目录说这个模型缺某项能力（先试别的，最后才轮到它）；
    /// - 2：需要降级表达（本来就在最后，§14.8）。
    ///
    /// 目录档排在"需要降级"之前是有意的：宁可试一个目录存疑但能无损表达的目标，
    /// 也不要直接丢掉 thinking 这类白名单内的能力。目录也会出错，丢能力不会。
    pub fn preference(&self) -> u8 {
        if !self.is_lossless() {
            2
        } else if self.catalog_discouraged {
            1
        } else {
            0
        }
    }
}

/// 一层候选：同角色（正常 / 备用）且优先级数字相同的目标构成一层（§9.2）。
#[derive(Debug, Clone)]
pub struct Layer {
    pub priority: i32,
    /// 是否属于分组备用账号层：备用层严格排在所有正常层之后，
    /// 日常不参与调度，仅当同分组正常候选全部不可用或尝试全部失败时才会启用。
    pub is_backup: bool,
    /// 已按加权随机排好的尝试顺序。
    pub candidates: Vec<Candidate>,
}

/// 一次选择的完整结果：按"层内先耗尽再降层"排好的尝试计划。
#[derive(Debug, Clone)]
pub struct Plan {
    pub layers: Vec<Layer>,
    /// 分组内最便宜与最贵的合格目标倍率，用于成本反事实基准（§11.6）。
    pub cheapest: Option<Multiplier>,
    pub dearest: Option<Multiplier>,
    /// 分组内最便宜与最贵的合格目标有效按次单价，用于按次收费对比与反事实基准。
    pub cheapest_call_price: Option<Multiplier>,
    pub dearest_call_price: Option<Multiplier>,
    /// 被过滤掉的目标及原因，用于请求记录的"候选过滤原因"（§24.1）。
    pub filtered: Vec<FilteredReason>,
    /// 虽然仍有其它可用目标，但有部分候选因缺价被跳过；可供网关在后台非阻塞触发补齐同步。
    pub missing_price_sync: MissingPriceSyncNeeds,
}

/// 一个候选被过滤掉的原因（§24.1）。
///
/// 分两层：[\`label\`] 是类别词，用来聚合与告警；[\`detail\`] 带上具体是哪个
/// 账号、哪项能力、哪个端点——事后复盘时前者只能告诉你"有一类问题"，后者才能
/// 告诉你"该去改谁"。
#[derive(Debug, Clone)]
pub struct FilteredReason {
    pub label: String,
    pub detail: String,
    pub count: usize,
}

/// 过滤原因摘要：`倍率超限×2,能力不支持×1`（§24.1）。
///
/// 抽成自由函数是因为 [`SelectionFailure`] 也要写同一对字段：`plan()` 成功时
/// 原因来自 `Plan::filtered`，失败时来自 `SelectionFailure::filtered`，两边口径
/// 必须一致，否则后台按 `filter_summary` 聚合就会把同一件事算成两类。
fn summarize(filtered: &[FilteredReason]) -> Option<String> {
    if filtered.is_empty() {
        return None;
    }
    let mut grouped: Vec<(String, usize)> = Vec::new();
    for entry in filtered {
        match grouped.iter_mut().find(|(label, _)| *label == entry.label) {
            Some((_, count)) => *count += entry.count,
            None => grouped.push((entry.label.clone(), entry.count)),
        }
    }
    Some(
        grouped
            .into_iter()
            .map(|(label, count)| format!("{label}×{count}"))
            .collect::<Vec<_>>()
            .join(","),
    )
}

/// 过滤原因的具体说明：哪个账号、哪项能力、哪个端点（§24.1）。
fn detailize(filtered: &[FilteredReason]) -> Option<String> {
    if filtered.is_empty() {
        return None;
    }
    Some(
        filtered
            .iter()
            .map(|entry| format!("{}×{}", entry.detail, entry.count))
            .collect::<Vec<_>>()
            .join("；"),
    )
}

/// 把逐个目标的失败原因合并成"类别 + 具体说明 + 计数"（§24.1）。
fn merge_reasons(reasons: &[Ineligible]) -> Vec<FilteredReason> {
    let mut filtered: Vec<FilteredReason> = Vec::new();
    for reason in reasons {
        let label = reason.describe();
        let detail = reason.describe_detailed();
        match filtered
            .iter_mut()
            .find(|entry| entry.label == label && entry.detail == detail)
        {
            Some(entry) => entry.count += 1,
            None => filtered.push(FilteredReason {
                label,
                detail,
                count: 1,
            }),
        }
    }
    filtered
}

impl Plan {
    /// 按尝试顺序展开全部候选，并施加 8 个目标的失控保护上限。
    pub fn attempts(&self) -> Vec<&Candidate> {
        self.layers
            .iter()
            .flat_map(|layer| layer.candidates.iter())
            .take(MAX_TARGET_ATTEMPTS)
            .collect()
    }

    /// 第一层的候选。无粘性请求"当前层全满"时只在这一层里等（§13.6）。
    pub fn first_layer(&self) -> &[Candidate] {
        self.layers
            .first()
            .map(|l| &l.candidates[..])
            .unwrap_or(&[])
    }

    pub fn is_empty(&self) -> bool {
        self.layers.is_empty()
    }

    /// 候选过滤原因摘要（§24.1）。
    ///
    /// 形如 `倍率超限×2,能力不支持×1`；没有过滤掉任何目标时返回 `无`。
    /// 只用于诊断，不参与调度。
    pub fn filter_summary(&self) -> String {
        summarize(&self.filtered).unwrap_or_else(|| "无".to_string())
    }

    /// 候选过滤原因的**具体**说法（§24.1）。
    ///
    /// 与 [`Self::filter_summary`] 分开存：摘要是给聚合与告警用的类别词，这里是
    /// 给事后复盘用的"到底是谁、因为什么"。没有它，一条"能力不支持"要等到
    /// 现场复现才能定位到具体账号与能力。
    pub fn filter_details(&self) -> Option<String> {
        detailize(&self.filtered)
    }

    /// 在计划里找出某个目标，供粘性命中时复用已算好的倍率与评分。
    pub fn find(&self, target_id: &str) -> Option<&Candidate> {
        self.layers
            .iter()
            .flat_map(|layer| layer.candidates.iter())
            .find(|candidate| candidate.target.target.id == target_id)
    }
}

/// 选择时需要的全部动态状态。
pub struct Context<'a> {
    pub health: &'a health::Registry,
    pub perf: &'a score::Registry,
    pub multipliers: &'a multiplier::View,
    /// 下游 Sub2API 分组倍率与模型价格快照（可选；为 `None` 时跳过下游门控）。
    pub downstream: Option<&'a crate::downstream::View>,
    /// 本次请求对应的逻辑模型名（用于按对外模型名查找下游售价）。
    pub logical_model: Option<&'a str>,
    /// 本次请求解析出的按次/视频分辨率档位提示（用于动态核价与评分）。
    pub pricing_hint: Option<&'a crate::downstream::RequestPricingHint>,
    /// 账号内 Key 池的快照（§4.2.1）。
    pub credentials: &'a crate::credential::CredentialPool,
    /// 端点成功记录：只作为本次候选的排序提示（§14.3）。
    pub evidence: &'a Evidence,
    /// 一次请求在三个协议上的转换缓存（§14.3）。
    pub translation: &'a Translation<'a>,
    /// 下游入口端点。`count_tokens` 与推理端点的可转换性不同（§15.5）。
    pub endpoint: Endpoint,
    /// 分组是否允许能力降级（§14.8）。
    pub allow_degrade: bool,
    pub protocol: Protocol,
    pub streaming: bool,
    pub now_unix: i64,
    pub now: std::time::Instant,
    /// 粘性命中时绑定的那把 Key（凭据摘要）。
    ///
    /// 有值时资格判定只针对这把 Key：它坏了/停用了，这个目标就该退出候选，
    /// 而不是"换一把 Key 继续用同一个目标"——后者会让绑定失去意义，
    /// 每次请求都在 Key 之间漂移（§4.2.1 的不变量 B）。
    pub bound_credential: Option<String>,
    /// 本次请求体字节数（§10.3）。
    ///
    /// 用于让"缓存重建代价"进入调度决策：请求越大，换一次号重建前缀缓存越贵，
    /// 软亲和的留存率就越高（见 shuffle 的 affinity_retention）。字节数在 §8
    /// 第 2 步缓冲请求体时就已经知道，零额外开销。
    pub request_bytes: usize,
}

impl Context<'_> {
    /// 换一个"钉住的凭据"再判一次资格。
    ///
    /// 粘性命中时用：绑定的那把 Key 坏了，这个目标就该退出候选，而不是换一把
    /// Key 继续用同一个绑定（§4.2.1 的不变量 B）。
    pub fn with_bound_credential(&self, digest: Option<String>) -> Context<'_> {
        Context {
            health: self.health,
            perf: self.perf,
            multipliers: self.multipliers,
            downstream: self.downstream,
            logical_model: self.logical_model,
            pricing_hint: self.pricing_hint,
            credentials: self.credentials,
            evidence: self.evidence,
            translation: self.translation,
            endpoint: self.endpoint,
            allow_degrade: self.allow_degrade,
            protocol: self.protocol,
            streaming: self.streaming,
            now_unix: self.now_unix,
            now: self.now,
            bound_credential: digest,
            request_bytes: self.request_bytes,
        }
    }
}

/// 判定单个目标是否可以参与本次请求（§9.1）。
///
/// 返回有效倍率与端点尝试顺序。协议不匹配**不再**是硬性不合格：只要能跨协议
/// 表达，这个目标就是合格候选；只能降级表达时仍然合格，但排在无损目标之后
/// （§9.1 的修订说明与 §14.8）。
pub fn check_eligibility(
    group: &GroupView,
    target: &TargetView,
    context: &Context<'_>,
) -> Result<(Multiplier, Vec<Choice>), Ineligible> {
    check_eligibility_for_model(group, target, context.logical_model, context)
}

/// 校验分组或逻辑模型级的独立按次单价上限（不依赖下游 Sub2API，中转站 1:1 额度/次）。
/// 返回 `Some(可读拒绝原因)` 表示超限必须拦截。
pub fn check_call_price_limit(
    group: &crate::domain::Group,
    model: &crate::domain::LogicalModel,
    target: &TargetView,
    effective_mult: Multiplier,
    hint: Option<&crate::downstream::RequestPricingHint>,
) -> Option<String> {
    let limit = model.effective_call_price_limit(group)?;
    let candidates = hint
        .map(|h| h.call_candidates_for(target.upstream_price.billing_mode))
        .unwrap_or(&[]);
    let (tier, price) = target.effective_call_price_for_candidates(effective_mult, candidates)?;
    if price > limit {
        let scope = if model.call_price_limit.is_some() {
            format!("模型 {} 上限 {limit}", model.name)
        } else {
            format!("分组「{}」上限 {limit}", group.name)
        };
        let tier_label = tier.map(|t| format!("（{t} 档）")).unwrap_or_default();
        return Some(format!(
            "账号「{}」模型 {}{tier_label} 有效按次价 {price} 高于{scope}",
            target.account.name, model.name
        ));
    }
    None
}

fn multiplier_limit_for_model(
    group: &GroupView,
    target: &TargetView,
    model: Option<&str>,
    context: &Context<'_>,
) -> Multiplier {
    match (context.downstream, model.or(context.logical_model)) {
        (Some(downstream), Some(name)) => downstream.effective_multiplier_limit_for_target(
            &group.group,
            target,
            name,
            context.now_unix,
        ),
        _ => group.group.multiplier_limit,
    }
}

/// 判定单个目标在指定逻辑模型上是否合格（同时校验倍率上限、独立按次单价上限与下游 Sub2API 售价门控）。
pub fn check_eligibility_for_model(
    group: &GroupView,
    target: &TargetView,
    logical_model: Option<&str>,
    context: &Context<'_>,
) -> Result<(Multiplier, Vec<Choice>), Ineligible> {
    if !target.target.enabled || !target.account.enabled {
        return Err(Ineligible::Disabled);
    }

    let effective_limit = multiplier_limit_for_model(group, target, logical_model, context);

    let effective =
        context
            .multipliers
            .effective(&target.account, effective_limit, context.now_unix);
    // 宽限期已过的未知倍率是硬停：不知道要花多少钱就不能花（§11.4）。
    if !effective.status.is_usable() {
        return Err(Ineligible::MultiplierUnknown);
    }
    // 倍率门必须在定点域内比较：等于上限允许调用，高于则拒绝（§11.1）。
    if effective.value > effective_limit {
        return Err(Ineligible::MultiplierExceeded);
    }
    // 独立按次单价上限红线（模型级覆盖分组级；不依赖下游 Sub2API）。
    if let Some(model_name) = logical_model.or(context.logical_model)
        && let Some(model_view) = group.find_model(model_name)
        && let Some(detail) = check_call_price_limit(
            &group.group,
            &model_view.model,
            target,
            effective.value,
            context.pricing_hint,
        )
    {
        return Err(Ineligible::CallPriceExceeded(detail));
    }
    // 下游 Sub2API 售价门控：有效倍率、按次/视频多档位价或 Token 绝对价格越线/缺价/过期/绑定未命中时停调。
    if let Some(downstream) = context.downstream
        && let Some(model_name) = logical_model.or(context.logical_model)
        && let Some(decision) = downstream.evaluate_target_detailed(
            &group.group,
            target,
            model_name,
            effective.value,
            context.pricing_hint,
            context.now_unix,
        )
    {
        return Err(match decision.missing_scope {
            Some(scope) if decision.kind == crate::downstream::BlockKind::MissingPrice => {
                Ineligible::DownstreamMissingPrice {
                    reason: decision.reason,
                    scope,
                }
            }
            _ => Ineligible::DownstreamPriceExceeded(decision),
        });
    }

    // Key 级资格：账号必须至少有一把启用的 Key。先于端点与能力判定：没有可用
    // 凭据的账号，谈"能不能表达这个请求"没有意义。
    let key = resolve_key(
        context.credentials,
        context.health,
        target,
        context.bound_credential.as_deref(),
    )?;

    let choices = endpoints::choices_with_media(
        &target.account,
        target.effective_media_capabilities(),
        context.endpoint,
        context.translation,
        context.evidence,
        context.allow_degrade,
        context.now,
        &[],
    )
    .map_err(|reason| Ineligible::Unsupported(reason.to_string()))?;

    // 三级门限逐级收紧，Key 级取**这一把**的覆盖值。
    let limits = health::AdmissionLimits {
        account: target.account.limits,
        key: key.limits,
        target: target.target.limits,
    };
    // 归类键是**凭据摘要**，不是行 ID：驱动状态的是"哪一把凭据"，而行 ID 在
    // 改标签、重新粘贴、备份恢复后都会变。传错这里的后果是资格检查看的是一个
    // 永远新鲜的 KeyState，多 Key 账号的熔断与限额在准入之前形同虚设（§4.2.1）。
    let caller = health::Caller {
        account_id: &target.account.id,
        key_id: Some(key.credential_digest.as_str()),
        target_id: &target.target.id,
    };
    context.health.check(caller, limits).map_err(|reason| {
        Ineligible::Unavailable(reason, key_scope_digest(reason, &key.credential_digest))
    })?;
    Ok((effective.value, choices))
}

/// 检查目标在忽略价格门控时是否具备发请求资格（有可用 Key、支持当前端点、且健康检查通过或仅临时可排队），
/// 用于避免无 Key / 端点不兼容 / 熔断的目标在普通推理请求上触发无意义的按需补价。
pub(crate) fn is_target_callable_ignoring_price(
    target: &TargetView,
    context: &Context<'_>,
) -> bool {
    let Ok(key) = resolve_key(
        context.credentials,
        context.health,
        target,
        context.bound_credential.as_deref(),
    ) else {
        return false;
    };
    if endpoints::choices_with_media(
        &target.account,
        target.effective_media_capabilities(),
        context.endpoint,
        context.translation,
        context.evidence,
        context.allow_degrade,
        context.now,
        &[],
    )
    .is_err()
    {
        return false;
    }
    let limits = health::AdmissionLimits {
        account: target.account.limits,
        key: key.limits,
        target: target.target.limits,
    };
    let caller = health::Caller {
        account_id: &target.account.id,
        key_id: Some(key.credential_digest.as_str()),
        target_id: &target.target.id,
    };
    match context.health.check(caller, limits) {
        Ok(()) => true,
        Err(reason) => reason.is_queueable(),
    }
}

/// 只有真正归因于某把凭据的状态才附带 Key 摘要；目标级冷却（`Cooling`）按目标隔离，
/// 不误标为 Key 冷却，同时让同模型的多个冷却目标能正常聚合成 `冷却中×N`。
fn key_scope_digest(reason: health::Unavailable, digest: &str) -> Option<String> {
    match reason {
        health::Unavailable::Cooling | health::Unavailable::NoKey => None,
        health::Unavailable::KeyInvalid
        | health::Unavailable::QuotaExhausted
        | health::Unavailable::ConcurrencyFull
        | health::Unavailable::RateLimited
        | health::Unavailable::ExceedsTokenLimit => Some(digest.to_string()),
    }
}

/// 这次请求该用账号里的哪把 Key 做**资格判定**（§4.2.1）。
///
/// 三种情形：
///
/// * 账号一把启用的 Key 都没有 → `NoKey`，账号整体不合格。
/// * 调用方**钉住**了某把（响应链、粘性绑定）→ 只认它：它被停用或不在池里
///   就是不合格，绝不静默换一把。上游的 `resp_xxx` 是凭据隔离的资源，
///   静默换 Key 只会得到一个 404，把真正的原因藏起来。
/// * 没有钉住 → **逐把试到有一把能过为止**。只看第一把是错的：池里第一把刚好
///   熔断时，整个目标会退出候选，而同账号里健康的那些 Key 就永远没有机会被
///   用到——这正是 Key 池存在的意义（§4.2.1）。
///
/// 真正用哪把由发请求那一刻的 [`crate::credential::select_key`] 决定（那里才有
/// 并发与限额的实时状态）；这里只回答"这个账号此刻还有没有可用的凭据"。
fn resolve_key<'a>(
    credentials: &'a crate::credential::CredentialPool,
    health: &health::Registry,
    target: &TargetView,
    pinned: Option<&str>,
) -> Result<&'a Arc<crate::credential::Credential>, Ineligible> {
    let keys = credentials.keys_of(&target.account.id);
    let enabled = || keys.iter().filter(|key| key.enabled);

    // 钉住时只认那一把，连"退而求其次"都不允许：换 Key 续一条链在上游必然
    // 404，静默重试只会把真正的原因藏起来。
    if let Some(digest) = pinned {
        return enabled()
            .find(|key| key.credential_digest == digest)
            .ok_or_else(|| {
                Ineligible::Unavailable(health::Unavailable::KeyInvalid, Some(digest.to_string()))
            });
    }

    if enabled().next().is_none() {
        return Err(Ineligible::Unavailable(health::Unavailable::NoKey, None));
    }

    // 未钉住：任意一把通过硬性检查就算这个目标合格。
    //
    // 全部失败时优先报"忙"：那意味着等一会儿可能就好了，调用方应当排队而不是
    // 下沉到下一层；只有每一把都是硬性不合格才报"坏"（§13.6）。
    let mut queueable: Option<(health::Unavailable, Option<String>)> = None;
    let mut hard: Option<(health::Unavailable, Option<String>)> = None;
    for key in enabled() {
        let limits = health::AdmissionLimits {
            account: target.account.limits,
            key: key.limits,
            target: target.target.limits,
        };
        let caller = health::Caller {
            account_id: &target.account.id,
            key_id: Some(key.credential_digest.as_str()),
            target_id: &target.target.id,
        };
        match health.check(caller, limits) {
            Ok(()) => return Ok(key),
            Err(reason) if reason.is_queueable() => {
                queueable.get_or_insert_with(|| {
                    (reason, key_scope_digest(reason, &key.credential_digest))
                });
            }
            Err(reason) => {
                // 只要存在健康 Key 且仅被目标级 Cooling 拦下，结果应确定性地报 Cooling，
                // 不受前序已失效 Key 的排列顺序影响，确保规划器与整池探活能识别冷却目标。
                if matches!(reason, health::Unavailable::Cooling) || hard.is_none() {
                    hard = Some((reason, key_scope_digest(reason, &key.credential_digest)));
                }
            }
        }
    }
    let (reason, digest) = queueable.or(hard).expect("至少有一把启用的 Key");
    Err(Ineligible::Unavailable(reason, digest))
}

/// 管理页共用普通未绑定请求的只读资格检查。忙碌可排队，半开仅在探测名额空闲时可选。
pub(crate) fn eligible_for_plan(
    credentials: &crate::credential::CredentialPool,
    health: &health::Registry,
    target: &TargetView,
) -> bool {
    match resolve_key(credentials, health, target, None) {
        Ok(_) => true,
        Err(reason) => reason.is_queueable(),
    }
}

/// 为一个逻辑模型排出完整的尝试计划。
///
/// `affinity` 是**软粘性**倾斜的目标（§10.1 修订）：稳定前缀摘要这类"弱身份"
/// 键绑定的目标不再短路抽签，只在这里把权重放大若干倍，让同一个 agent 项目
/// 仍倾向于落在同一个账号上，同时保留每次请求重新分配的机会。
///
/// `random` 是层内加权抽签的随机源，注入进来是为了让分配行为可被测试断言。
pub fn plan(
    group: &GroupView,
    model_name: &str,
    context: &Context<'_>,
    affinity: Option<&str>,
    random: &mut impl FnMut() -> f64,
) -> Result<Plan, SelectionFailure> {
    // 分组是硬边界：查不到就是查不到，绝不跨组搜索（§7.3）。
    let Some(model) = group.find_model(model_name) else {
        return Err(SelectionFailure {
            code: ErrorCode::ModelNotFound,
            message: format!("分组「{}」中不存在逻辑模型 {model_name}", group.group.name),
            filtered: Vec::new(),
            wait: None,
            missing_price_sync: MissingPriceSyncNeeds::default(),
        });
    };
    if !model.model.enabled {
        return Err(SelectionFailure {
            code: ErrorCode::ModelNotFound,
            message: format!("逻辑模型 {model_name} 已被停用"),
            filtered: Vec::new(),
            wait: None,
            missing_price_sync: MissingPriceSyncNeeds::default(),
        });
    }
    // 账号级"隐藏原始模型"可能让一个没有任何下游模型名的目标整体不可达；
    // 这种模型对下游等同于不存在。
    if !model.is_exposed() {
        return Err(SelectionFailure {
            code: ErrorCode::ModelNotFound,
            message: format!("分组「{}」中不存在逻辑模型 {model_name}", group.group.name),
            filtered: Vec::new(),
            wait: None,
            missing_price_sync: MissingPriceSyncNeeds::default(),
        });
    }

    let mut normal_eligible: Vec<EligibleEntry> = Vec::new();
    let mut backup_eligible: Vec<EligibleEntry> = Vec::new();
    let mut normal_unhealthy_fallbacks: Vec<(Arc<TargetView>, Multiplier, Vec<Choice>, u8)> =
        Vec::new();
    let mut backup_unhealthy_fallbacks: Vec<(Arc<TargetView>, Multiplier, Vec<Choice>, u8)> =
        Vec::new();
    let mut reasons: Vec<Ineligible> = Vec::new();
    let mut need_downstream_sync = false;
    let mut missing_upstream_accounts: Vec<(bool, i32, String)> = Vec::new();
    let now_instant = tokio::time::Instant::now();
    // 最早能自己恢复的那个目标还要等多久（§13.6）。只认冷却：别的拦路者
    // 不会自己好，等多久都没用。
    let mut wait: Option<Duration> = None;
    for target in &model.targets {
        let is_backup = target.account.is_backup;
        match check_eligibility_for_model(group, target, Some(&model.model.name), context) {
            Ok((multiplier, choices)) => {
                let entry = (Arc::clone(target), multiplier, choices, None, false, 0);
                if is_backup {
                    backup_eligible.push(entry);
                } else {
                    normal_eligible.push(entry);
                }
            }
            Err(reason) => {
                if let Ineligible::DownstreamMissingPrice { scope, .. } = &reason {
                    if scope.needs_downstream() {
                        need_downstream_sync = true;
                    }
                    if scope.needs_upstream() {
                        missing_upstream_accounts.push((
                            is_backup,
                            target.priority,
                            target.account.id.clone(),
                        ));
                    }
                }
                if matches!(
                    reason,
                    Ineligible::Unavailable(health::Unavailable::Cooling, _)
                ) && let Some(remaining) = context
                    .health
                    .target(&target.target.id)
                    .cooldown_remaining(now_instant)
                {
                    wait = Some(wait.map_or(remaining, |earliest| earliest.min(remaining)));
                }
                // "忙"不是"坏"：暂时满载的目标仍然进入计划，由排队环节处理。
                if reason.is_queueable()
                    && let Ok(choices) = endpoints::choices_with_media(
                        &target.account,
                        target.effective_media_capabilities(),
                        context.endpoint,
                        context.translation,
                        context.evidence,
                        context.allow_degrade,
                        context.now,
                        &[],
                    )
                {
                    let multiplier = context
                        .multipliers
                        .effective(
                            &target.account,
                            group.group.multiplier_limit,
                            context.now_unix,
                        )
                        .value;
                    let entry = (Arc::clone(target), multiplier, choices, None, false, 0);
                    if is_backup {
                        backup_eligible.push(entry);
                    } else {
                        normal_eligible.push(entry);
                    }
                } else if let Some(rank) = fallback_health_rank(&reason)
                    && has_enabled_key_for_fallback(context, target)
                    && let Ok(choices) = endpoints::choices_with_media(
                        &target.account,
                        target.effective_media_capabilities(),
                        context.endpoint,
                        context.translation,
                        context.evidence,
                        context.allow_degrade,
                        context.now,
                        &[],
                    )
                {
                    // 动态健康异常（冷却/额度耗尽/Key 失效）且静态硬约束均满足：
                    // 暂存为全员异常时的兜底候选。停用、倍率未知/超限等硬约束仍严格拦截。
                    let multiplier = context
                        .multipliers
                        .effective(
                            &target.account,
                            group.group.multiplier_limit,
                            context.now_unix,
                        )
                        .value;
                    let fb = (Arc::clone(target), multiplier, choices, rank);
                    if is_backup {
                        backup_unhealthy_fallbacks.push(fb);
                    } else {
                        normal_unhealthy_fallbacks.push(fb);
                    }
                }
                reasons.push(reason);
            }
        }
    }

    // 分组备用账号与全员异常兜底规则：
    // 1. 只要存在健康（或仅忙）的正常或备用目标，就走严格阶梯：正常层在前，备用层严格在后；
    //    正常号全部不可用时直接切换至健康备用号，不把异常冷却的正常号塞到健康备用前面；
    //    一旦任意正常号恢复（冷却到期半开 / 重新启用 / 倍率回落），正常层重新占据第 0 层，
    //    请求自动切回正常号，备用号恢复待命。
    // 2. 当正常号与备用号均无健康/忙目标时，启用全员异常兜底逐个试探：仍严格先试正常号、
    //    再试备用号。停用、倍率未知/超限、能力不支持、无启用 Key 等硬约束始终严格生效。
    let (normal_entries, backup_entries) =
        if !normal_eligible.is_empty() || !backup_eligible.is_empty() {
            (normal_eligible, backup_eligible)
        } else {
            let normal_fb = normal_unhealthy_fallbacks
                .into_iter()
                .map(|(target, multiplier, choices, rank)| {
                    (target, multiplier, choices, None, true, rank)
                })
                .collect();
            let backup_fb = backup_unhealthy_fallbacks
                .into_iter()
                .map(|(target, multiplier, choices, rank)| {
                    (target, multiplier, choices, None, true, rank)
                })
                .collect();
            (normal_fb, backup_fb)
        };

    // 汇总按需同步需求：正常号优先于备用号、按优先级升序去重。
    missing_upstream_accounts.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
    let mut upstream_account_ids = Vec::new();
    for (_, _, acc_id) in missing_upstream_accounts {
        if !upstream_account_ids.contains(&acc_id) {
            upstream_account_ids.push(acc_id);
        }
    }
    let missing_price_sync = MissingPriceSyncNeeds {
        need_downstream: need_downstream_sync,
        upstream_account_ids,
    };

    // 过滤原因在这里就合并好：`failure()` 的每一个分支都要带着它返回（§24.1）。
    // 早先只在成功路径上合并，于是"全部目标都不合格"这种最需要诊断的请求，
    // 记录里反而一个原因都没有。
    let filtered = merge_reasons(&reasons);

    if normal_entries.is_empty() && backup_entries.is_empty() {
        return Err(failure(
            model_name,
            group,
            &reasons,
            wait,
            filtered,
            missing_price_sync,
        ));
    }

    // 正常池与备用池完全隔离打分与建层：备用账号绝不进入正常账号的评分参照系，
    // 也不影响正常请求的最便宜/最贵倍率反事实基准；正常层始终排在所有备用层之前。
    // 目录里没有这些模型时，任何能力都不会改变排序。原生请求跳过整份中间格式解析，
    // 避免逐条复制多 MB 的历史消息和图片。跨协议转换仍由端点资格检查负责。
    let catalog = crate::capability::builtin();
    let requested = if normal_entries
        .iter()
        .chain(&backup_entries)
        .any(|(target, ..)| catalog.get(&target.target.upstream_model).is_some())
    {
        context.translation.requested_capabilities()
    } else {
        Vec::new()
    };
    let has_normal = !normal_entries.is_empty();
    let (mut layers, normal_bounds) = build_pool_layers(
        normal_entries,
        false,
        group,
        &model.model,
        context,
        &requested,
        if has_normal { affinity } else { None },
        random,
    );
    let (backup_layers, backup_bounds) = build_pool_layers(
        backup_entries,
        true,
        group,
        &model.model,
        context,
        &requested,
        if has_normal { None } else { affinity },
        random,
    );
    layers.extend(backup_layers);

    let bounds = if has_normal {
        normal_bounds
    } else {
        backup_bounds
    };
    Ok(Plan {
        layers,
        cheapest: bounds.cheapest,
        dearest: bounds.dearest,
        cheapest_call_price: bounds.cheapest_call_price,
        dearest_call_price: bounds.dearest_call_price,
        filtered,
        missing_price_sync,
    })
}

/// 仅在原计划已用尽时复查先前冷却的目标。优先使用已恢复的渠道，
/// 确无可用渠道时才允许一次深度瞬时冷却探活。这里不等待，也不扩大可选分组。
pub(crate) fn recovery_candidate(
    group: &GroupView,
    model_name: &str,
    context: &Context<'_>,
    previous: &Plan,
) -> Option<(Candidate, PoolPriceBounds)> {
    let model = group.find_model(model_name)?;
    let now = tokio::time::Instant::now();
    let mut ready = Vec::new();
    let mut probes = Vec::new();
    for target in &model.targets {
        if previous.find(&target.target.id).is_some() {
            continue;
        }
        match check_eligibility_for_model(group, target, Some(&model.model.name), context) {
            Ok((multiplier, choices)) => {
                ready.push((Arc::clone(target), multiplier, choices, None, false, 0))
            }
            Err(Ineligible::Unavailable(health::Unavailable::Cooling, _))
                if context
                    .health
                    .target(&target.target.id)
                    .can_emergency_probe(now)
                    && context
                        .health
                        .can_emergency_probe_pool(&model.model.id, now) =>
            {
                // eligibility 已检查启停和倍率，实际准入仍将原子检查半开名额、Key 和三级限额。
                let Ok(choices) = endpoints::choices_with_media(
                    &target.account,
                    target.effective_media_capabilities(),
                    context.endpoint,
                    context.translation,
                    context.evidence,
                    context.allow_degrade,
                    context.now,
                    &[],
                ) else {
                    continue;
                };
                let multiplier = context
                    .multipliers
                    .effective(
                        &target.account,
                        group.group.multiplier_limit,
                        context.now_unix,
                    )
                    .value;
                probes.push((
                    Arc::clone(target),
                    multiplier,
                    choices,
                    Some(model.model.id.clone()),
                    false,
                    0,
                ));
            }
            _ => {}
        }
    }
    let mut entries = if ready.is_empty() { probes } else { ready };
    if entries.is_empty() {
        return None;
    }
    let is_backup = entries.iter().all(|(target, ..)| target.account.is_backup);
    entries.retain(|(target, ..)| target.account.is_backup == is_backup);
    let requested = context.translation.requested_capabilities();
    let (layers, bounds) = build_pool_layers(
        entries,
        is_backup,
        group,
        &model.model,
        context,
        &requested,
        None,
        &mut score::random_unit,
    );
    let candidate = layers.into_iter().next()?.candidates.into_iter().next()?;
    Some((candidate, bounds))
}

type EligibleEntry = (
    Arc<TargetView>,
    Multiplier,
    Vec<Choice>,
    Option<String>,
    bool,
    u8,
);

#[derive(Default, Clone, Copy)]
pub(crate) struct PoolPriceBounds {
    pub(crate) cheapest: Option<Multiplier>,
    pub(crate) dearest: Option<Multiplier>,
    pub(crate) cheapest_call_price: Option<Multiplier>,
    pub(crate) dearest_call_price: Option<Multiplier>,
}

impl PoolPriceBounds {
    /// 同一候选只进入一种比价口径。按次价已经乘过倍率，不能再拿它的倍率
    /// 作为按量计费请求的最低报价。常规路由和固定资源路由共用这一遍扫描。
    pub(crate) fn from_candidates<'a>(candidates: impl Iterator<Item = &'a Candidate>) -> Self {
        let mut bounds = Self::default();
        for candidate in candidates {
            let (min, max, price) = match candidate.call_price {
                Some(price) => (
                    &mut bounds.cheapest_call_price,
                    &mut bounds.dearest_call_price,
                    price,
                ),
                None => (
                    &mut bounds.cheapest,
                    &mut bounds.dearest,
                    candidate.multiplier,
                ),
            };
            *min = Some(min.map_or(price, |value| value.min(price)));
            *max = Some(max.map_or(price, |value| value.max(price)));
        }
        bounds
    }
}

/// 为单个角色池（正常池或备用池）独立计算评分参照系、构建优先级层并输出倍率与按次单价区间。
#[allow(clippy::too_many_arguments)]
fn build_pool_layers(
    entries: Vec<EligibleEntry>,
    is_backup: bool,
    group: &GroupView,
    model: &crate::domain::LogicalModel,
    context: &Context<'_>,
    requested: &[&'static str],
    affinity: Option<&str>,
    random: &mut impl FnMut() -> f64,
) -> (Vec<Layer>, PoolPriceBounds) {
    if entries.is_empty() {
        return (Vec::new(), PoolPriceBounds::default());
    }

    let model_call_limit = model.effective_call_price_limit(&group.group);
    let downstream_call_limit = context.downstream.and_then(|ds| {
        entries.iter().find_map(|(target, ..)| {
            ds.effective_sell_call_price(
                &group.group,
                &model.name,
                &target.target.upstream_model,
                context.pricing_hint,
                context.now_unix,
            )
        })
    });
    let effective_call_limit = match (model_call_limit, downstream_call_limit) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    // 参照系按优先级层独立计算：避免低优先级备线压缩主力层的倍率/按次价与延迟区分度，
    // 同时单次查询每个目标的倍率、有效按次单价与跨维度统计，消除重复计算。
    let scoring: Vec<score::Candidate> = entries
        .iter()
        .map(|(target, multiplier, _, _, _, _)| score::Candidate {
            target_id: target.target.id.clone(),
            multiplier: *multiplier,
            call_price: target
                .effective_call_price_for_candidates(
                    *multiplier,
                    context
                        .pricing_hint
                        .map(|h| h.call_candidates_for(target.upstream_price.billing_mode))
                        .unwrap_or(&[]),
                )
                .map(|(_, price)| price),
            multiplier_stale: context
                .multipliers
                .effective(
                    &target.account,
                    multiplier_limit_for_model(group, target, Some(&model.name), context),
                    context.now_unix,
                )
                .status
                == multiplier::Status::Stale,
            stats: context.perf.effective_stats(
                &target.target.id,
                score::Dimension {
                    protocol: context.protocol,
                    streaming: context.streaming,
                },
                context.now_unix,
            ),
        })
        .collect();
    let stats_list: Vec<score::Stats> = scoring.iter().map(|c| c.stats).collect();
    let mut scores = vec![
        score::Score {
            multiplier: score::NEUTRAL,
            reliability: score::NEUTRAL,
            first_token: score::NEUTRAL,
            throughput: score::NEUTRAL,
            cache_hit: score::NEUTRAL,
            total: score::NEUTRAL,
            exploration: 0.0,
            core_weight: 0.0,
        };
        scoring.len()
    ];
    let mut layer_indices: std::collections::BTreeMap<i32, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (idx, (target, _, _, _, _, _)) in entries.iter().enumerate() {
        layer_indices.entry(target.priority).or_default().push(idx);
    }
    for indices in layer_indices.values() {
        let layer_candidates: Vec<score::Candidate> =
            indices.iter().map(|&i| scoring[i].clone()).collect();
        // 多候选层按层内独立参照系打分，防止低优先级免费/慢速备线压缩主力层抽签区分度；
        // 单候选层无层内竞争，沿用本池（正常池或备用池）参照系以保留跨层分数可比性。
        let frame = if layer_candidates.len() >= 2 {
            &layer_candidates
        } else {
            &scoring
        };
        let layer_scores = score::score_all_with_options(
            &layer_candidates,
            frame,
            group.group.weights,
            score::FrameOptions {
                cheapest_in_group: None,
                cheapest_call_in_group: None,
                multiplier_limit: Some(group.group.multiplier_limit),
                call_price_limit: effective_call_limit,
                streaming: Some(context.streaming),
            },
            context.now_unix,
        );
        for (&idx, sc) in indices.iter().zip(layer_scores) {
            scores[idx] = sc;
        }
    }

    let candidates: Vec<(Candidate, score::Stats)> = entries
        .into_iter()
        .zip(scores)
        .zip(stats_list)
        .map(
            |(
                (
                    (
                        target,
                        multiplier,
                        endpoints,
                        emergency_probe_pool,
                        fallback_probe,
                        fallback_rank,
                    ),
                    score,
                ),
                stats,
            )| {
                let catalog_discouraged = catalog_discouraged(&target, requested);
                let call_price = target
                    .effective_call_price_for_candidates(
                        multiplier,
                        context
                            .pricing_hint
                            .map(|h| h.call_candidates_for(target.upstream_price.billing_mode))
                            .unwrap_or(&[]),
                    )
                    .map(|(_, price)| price);
                (
                    Candidate {
                        target,
                        multiplier,
                        call_price,
                        score,
                        endpoints,
                        catalog_discouraged,
                        emergency_probe_pool,
                        fallback_probe,
                        fallback_rank,
                    },
                    stats,
                )
            },
        )
        .collect();

    let bounds = PoolPriceBounds::from_candidates(candidates.iter().map(|(c, _)| c));
    let layers = into_layers(
        candidates,
        is_backup,
        group.group.per_call_lowest_price_first,
        context.health,
        affinity,
        context.request_bytes,
        context.now_unix,
        random,
    );
    (layers, bounds)
}

/// 动态健康故障在全员异常兜底中的优先级档位（小者优先）：
/// 0 = 冷却中（瞬时 5xx / 403 / 429 等），1 = 额度耗尽，2 = Key 失效。
/// 其余硬约束（停用、倍率未知/超限、能力不支持、无 Key）返回 `None`，绝不进入兜底。
fn fallback_health_rank(reason: &Ineligible) -> Option<u8> {
    match reason {
        Ineligible::Unavailable(health::Unavailable::Cooling, _) => Some(0),
        Ineligible::Unavailable(health::Unavailable::QuotaExhausted, _) => Some(1),
        Ineligible::Unavailable(health::Unavailable::KeyInvalid, _) => Some(2),
        _ => None,
    }
}

/// 兜底试探前二次确认账号至少有一把启用中的凭据（若有钉住凭据则要求该凭据仍启用）。
fn has_enabled_key_for_fallback(context: &Context<'_>, target: &TargetView) -> bool {
    let keys = context.credentials.keys_of(&target.account.id);
    let mut enabled = keys.iter().filter(|key| key.enabled);
    match context.bound_credential.as_deref() {
        Some(digest) => enabled.any(|key| key.credential_digest == digest),
        None => enabled.next().is_some(),
    }
}

/// 目录只参与层内排序，不因历史参数错误跳过候选目标（§16.6）。
fn catalog_discouraged(target: &TargetView, requested: &[&'static str]) -> bool {
    let catalog = crate::capability::builtin();
    requested.iter().any(|capability| {
        catalog.supports(&target.target.upstream_model, capability) == Some(false)
    })
}

/// 把候选按有效优先级切成层，层内用 Softmax 和探索权重随机排序（§9.2、§9.5）。
///
/// 层内还有一道**硬**分界，按 §14.8 与 §16.6：能无损表达且目录没有异议的目标
/// 排最前；能无损表达但目录存疑的排中间；只能降级表达的排最后。这就是
/// "降级只在故障切换时生效"——层内的无损目标全部试完之前，需要丢弃 thinking
/// 的目标根本轮不到。
#[allow(clippy::too_many_arguments)]
fn into_layers(
    mut candidates: Vec<(Candidate, score::Stats)>,
    is_backup: bool,
    per_call_lowest_price_first: bool,
    health: &health::Registry,
    affinity: Option<&str>,
    request_bytes: usize,
    now_unix: i64,
    random: &mut impl FnMut() -> f64,
) -> Vec<Layer> {
    candidates.sort_by_key(|(candidate, _)| std::cmp::Reverse(candidate.target.priority));

    let mut grouped: Vec<(i32, Vec<(Candidate, score::Stats)>)> = Vec::new();
    for item in candidates {
        let priority = item.0.target.priority;
        match grouped.last_mut() {
            Some((layer_prio, items)) if *layer_prio == priority => items.push(item),
            _ => grouped.push((priority, vec![item])),
        }
    }

    let mut layers: Vec<Layer> = Vec::with_capacity(grouped.len());
    for (priority, mut items) in grouped {
        // 层内按本层最高真实分重算平移不变 Softmax 核心权重与 UCB 探索权重。
        let mut layer_scores: Vec<score::Score> = items.iter().map(|(c, _)| c.score).collect();
        let layer_stats: Vec<score::Stats> = items.iter().map(|(_, s)| *s).collect();
        score::recompute_layer_exploration(&mut layer_scores, &layer_stats, now_unix);
        for ((candidate, _), updated) in items.iter_mut().zip(layer_scores) {
            candidate.score = updated;
        }

        // 按偏好档与兜底健康档分成 9 段（3 偏好档 × 3 健康档）：
        // 偏好档之间是硬顺序（无损 → 目录存疑 → 降级），同偏好档下兜底试探先试冷却中、
        // 再试额度耗尽、最后试 Key 失效；档内才按评分与在途负载加权抽签（或严格低价优先）。
        let mut buckets: [Vec<Candidate>; 9] = std::array::from_fn(|_| Vec::new());
        for (candidate, _) in items {
            let slot =
                (candidate.preference() as usize) * 3 + (candidate.fallback_rank.min(2) as usize);
            buckets[slot].push(candidate);
        }
        let ordered = buckets
            .into_iter()
            .filter(|bucket| !bucket.is_empty())
            .flat_map(|bucket| {
                if per_call_lowest_price_first && bucket.iter().any(|c| c.call_price.is_some()) {
                    let mut by_price: std::collections::BTreeMap<i64, Vec<Candidate>> =
                        std::collections::BTreeMap::new();
                    let mut unpriced: Vec<Candidate> = Vec::new();
                    for candidate in bucket {
                        match candidate.call_price {
                            Some(p) => by_price.entry(p.raw()).or_default().push(candidate),
                            None => unpriced.push(candidate),
                        }
                    }
                    let mut seq = Vec::new();
                    for (_, sub) in by_price {
                        seq.extend(shuffle(sub, health, affinity, request_bytes, random));
                    }
                    if !unpriced.is_empty() {
                        seq.extend(shuffle(unpriced, health, affinity, request_bytes, random));
                    }
                    seq
                } else {
                    shuffle(bucket, health, affinity, request_bytes, random)
                }
            })
            .collect();
        layers.push(Layer {
            priority,
            is_backup,
            candidates: ordered,
        });
    }
    layers
}

/// 软粘性命中时，绑定目标在层内抽签里应有的**留存率**（§10.1 修订）。
///
/// 不做"必中"：前缀缓存的价值基本保住，但总留一次重新分配的机会，
/// 免得某个账号一旦被抽中就把整条会话锁死——那正是 §10.1 修订要修的病。
///
/// 注意它是**留存率**，不是权重倍数。两者只有在**恰好两个**候选时才等价：
/// 固定 4 倍在 5 个候选下只剩 50% 留存，而现场国模分组正是 5 个同优先级目标。
/// 倍数由 [`score::affinity_boost`] 按当前候选集合反解。
///
/// **它必须随上下文大小变化，不能是一个常量。** 换一次号的代价是整份前缀缓存
/// 重建，而这个代价与上下文体量成正比——§10.3 的等待预算、`sticky::migrate_margin`
/// 的迁移门槛都已经按请求字节数分档了，唯独留存率写死 0.8，这是设计内部的不一致。
///
/// 现场的代价：AwsClaude / opus-5-5 有 88.5% 的请求大于 64 KB，中位输入 16 万 token。
/// 在 0.8 留存下，一条 20 轮的会话留在同一账号的概率只有 1.2%（`0.8^20`）——也就是
/// 几乎必然换号、必然重建缓存。实测同账号留存率 80.3%、缓存写/读比 0.41，而对照组
/// ccmax 是 96.9% / 0.12。
///
/// 所以按请求体分档，与 `migrate_margin` 用**同一组分档边界**（同一种代价，同一把尺子）：
/// 小请求缓存重建便宜，保持 0.8 让负载均衡生效；大请求重建昂贵，提到 0.95 以上。
pub fn affinity_retention(request_bytes: usize) -> f64 {
    match request_bytes {
        bytes if bytes < 32 * 1024 => 0.80,
        bytes if bytes < 160 * 1024 => 0.90,
        bytes if bytes < 640 * 1024 => 0.95,
        _ => 0.97,
    }
}

/// 软亲和允许绑定目标落后的**最大分数差**（§10.1 修订的安全阀）。
///
/// 高留存率本身有风险：绑定目标后来变慢、变差，如果仍然粘着它，用户体验会下降。
/// 硬绑定有 [`pin_is_outpaced`] 守门，弱绑定（软亲和）以前没有——它只能靠
/// `1 - retention` 的随机概率逃逸，留存率提到 0.95 之后就变成"平均 20 轮才松手"，
/// 等于把 §10.1 修订当初要治的"锁死"又请了回来。
///
/// 所以这里补一道同样的闸门：绑定目标的总分比同层最优低出这个幅度时，本次不给
/// 它权重倾斜，让评分自己决定。阈值取 0.10：正常波动（现场四个账号分布在
/// 0.68~0.85）不会触发，真正的退化才会。
const SOFT_AFFINITY_MAX_LAG: f64 = 0.10;

/// 反解出的倍数上限（§10.1 修订）。
///
/// 留存率反解在"绑定目标权重很小"时会炸成很大的倍数，把会话锁在一个**差**
/// 账号上。封顶之后留存率退化为 `cap·own / (cap·own + others)`——绑定目标越差
/// 留存越低，不需要额外的分数判据。取 64：即便对手权重只有绑定目标的 1/10，
/// 也仍然拿得到相当份额的流量，避免"封顶本身"把留存重新压回固定倍数的水平。
const AFFINITY_BOOST_CAP: f64 = 64.0;

/// 按综合评分加权随机排出一组候选的尝试顺序。
///
/// `affinity` 命中时把那个候选的**权重**按 [`affinity_retention`] 反解出的倍数
/// 放大（§10.1 修订的软粘性）。它只影响**层内**顺序，不跨层。
fn shuffle(
    candidates: Vec<Candidate>,
    health: &health::Registry,
    affinity: Option<&str>,
    request_bytes: usize,
    random: &mut impl FnMut() -> f64,
) -> Vec<Candidate> {
    let scores: Vec<score::Score> = candidates.iter().map(|c| c.score).collect();
    // 实时在途并发削峰：同时感知账号级与目标级在途请求，按相对超额并发平滑分流。
    let inflights: Vec<u32> = candidates
        .iter()
        .map(|c| {
            health
                .account(&c.target.account.id)
                .inflight()
                .max(health.target(&c.target.target.id).inflight())
        })
        .collect();
    let min_inflight = inflights.iter().copied().min().unwrap_or(0);
    let mut boost: Vec<f64> = candidates
        .iter()
        .zip(&inflights)
        .map(|(c, &inflight)| {
            let max_conc = c.target.target.limits.max_concurrency.or(c
                .target
                .account
                .limits
                .max_concurrency);
            score::inflight_damping(inflight, min_inflight, max_conc)
        })
        .collect();

    if let Some(id) = affinity
        && let Some(bound) = candidates
            .iter()
            .position(|candidate| candidate.target.target.id == id)
    {
        // 用未阻尼的评分基准权重反解软亲和倍数，再与独立的在途负载阻尼相乘：
        // 空闲时完整保留粘性留存率，绑定目标拥堵时仍能自然把突发并发分流出去，
        // 不再被反解公式抵消掉负载阻尼。
        let undamped_weights: Vec<f64> = scores.iter().map(score::base_weight).collect();
        let best = scores.iter().map(|s| s.total).fold(f64::MIN, f64::max);
        let lag = (best - scores[bound].total).max(0.0);
        let retention = score::soft_affinity_retention(
            affinity_retention(request_bytes),
            lag,
            SOFT_AFFINITY_MAX_LAG,
        );
        let affinity_mult =
            score::affinity_boost(&undamped_weights, bound, retention, AFFINITY_BOOST_CAP);
        for (b, m) in boost.iter_mut().zip(affinity_mult) {
            *b *= m;
        }
    }
    let order = score::weighted_order_with(&scores, &boost, random);
    let mut slots: Vec<Option<Candidate>> = candidates.into_iter().map(Some).collect();
    order
        .into_iter()
        .filter_map(|index| slots.get_mut(index).and_then(Option::take))
        .collect()
}

/// 全部目标都不合格时，挑一个最值得报出的原因。
///
/// 状态码与文案必须来自**同一个**原因。早先的实现分开取：状态码挑"第一个非能力
/// 原因"、文案取"第一个原因"，于是出现了"503 + 已停用"这种把管理员完全带偏的
/// 组合——真正的拦路者其实是另一个目标上的能力封禁。
fn failure(
    model_name: &str,
    group: &GroupView,
    reasons: &[Ineligible],
    wait: Option<Duration>,
    filtered: Vec<FilteredReason>,
    missing_price_sync: MissingPriceSyncNeeds,
) -> SelectionFailure {
    let all =
        |predicate: fn(&Ineligible) -> bool| !reasons.is_empty() && reasons.iter().all(predicate);

    // 没有任何目标**结构上**能表达这个请求：换目标、重试都是同样的结果，
    // 快速失败（§18.3）。这里只判断协议结构能否表达本次请求。
    if all(|r| matches!(r, Ineligible::Unsupported(_))) {
        let detail = reasons.iter().find_map(|reason| match reason {
            Ineligible::Unsupported(detail) => Some(detail.clone()),
            _ => None,
        });
        return SelectionFailure {
            code: ErrorCode::UnsupportedParameter,
            message: match detail {
                Some(detail) => format!("逻辑模型 {model_name} 无法表达本次请求：{detail}"),
                None => format!("逻辑模型 {model_name} 无法表达本次请求"),
            },
            filtered,
            wait: None,
            missing_price_sync,
        };
    }
    // 倍率相关的原因最值得单独报出——它是"你的钱包在拦你"，客户端重试没有
    // 意义，必须映射到不可重试的状态码（§18.3）。
    if all(|r| {
        matches!(
            r,
            Ineligible::MultiplierExceeded
                | Ineligible::CallPriceExceeded(_)
                | Ineligible::DownstreamPriceExceeded(_)
                | Ineligible::DownstreamMissingPrice { .. }
        )
    }) {
        let call_detail = reasons.iter().find_map(|r| match r {
            Ineligible::CallPriceExceeded(detail) => Some(detail.as_str()),
            _ => None,
        });
        let down_detail = reasons.iter().find_map(|r| match r {
            Ineligible::DownstreamPriceExceeded(decision) => Some(decision.reason.as_str()),
            Ineligible::DownstreamMissingPrice { reason, .. } => Some(reason.as_str()),
            _ => None,
        });
        let message = match (call_detail, down_detail) {
            (Some(detail), _) => {
                format!("逻辑模型 {model_name} 的所有目标都超过成本上限：{detail}")
            }
            (None, Some(detail)) => {
                format!("逻辑模型 {model_name} 的所有目标都高于分组上限或下游售价：{detail}")
            }
            (None, None) => format!(
                "逻辑模型 {model_name} 的所有目标有效倍率都高于分组上限 {}",
                group.group.multiplier_limit
            ),
        };
        return SelectionFailure {
            code: ErrorCode::MultiplierExceeded,
            message,
            filtered,
            wait: None,
            missing_price_sync,
        };
    }
    if all(|r| {
        matches!(
            r,
            Ineligible::MultiplierUnknown
                | Ineligible::MultiplierExceeded
                | Ineligible::CallPriceExceeded(_)
                | Ineligible::DownstreamPriceExceeded(_)
                | Ineligible::DownstreamMissingPrice { .. }
        )
    }) {
        return SelectionFailure {
            code: ErrorCode::MultiplierUnknown,
            message: format!("逻辑模型 {model_name} 没有倍率和价格均可用的目标"),
            filtered,
            wait: None,
            missing_price_sync,
        };
    }

    // 混合原因：按 [`Ineligible::rank`] 挑一个，状态码与文案都由它决定。
    // 只说"没有可用的调度目标"会让"账号一把 Key 都没有"和"全部账号都在冷却"
    // 看起来一模一样，而管理员要做的事完全不同（§4.2.1、§18.3）。
    let Some(chosen) = reasons.iter().min_by_key(|reason| reason.rank()) else {
        return SelectionFailure {
            code: ErrorCode::NoEligibleTarget,
            message: format!("逻辑模型 {model_name} 当前没有可用的调度目标"),
            filtered: Vec::new(),
            wait: None,
            missing_price_sync,
        };
    };
    // 状态码：静态表达问题只有在"无一例外"时才是不可重试的 400（上面已返回）。
    // 混合原因里出现它，说明别的目标只是暂时不可用；这时候丢掉可重试语义会把
    // "等一会儿就好"说成"永远不行"。
    let code = match chosen {
        Ineligible::Unsupported(_) => ErrorCode::NoEligibleTarget,
        other => other.error_code(),
    };
    SelectionFailure {
        code,
        message: format!(
            "逻辑模型 {model_name} 当前没有可用的调度目标：{}",
            chosen.describe_detailed()
        ),
        // 只要还有**一个**目标是在冷却，等它回来计划就能成立——停用/倍率那些
        // 不会自己好，但它们不挡着冷却结束后的这一次重排（§13.6）。
        wait,
        filtered,
        missing_price_sync,
    }
}

/// 在计划里找粘性绑定指向的目标。
///
/// 与资格判定无关：绑定里的 Key 已经不在池里时，绑定本身仍然成立——请求
/// 照样打到这个目标，只是要重新选一把 Key 并改写绑定（§4.2.1）。
///
/// `scoped_to_first_layer` 对应 §9.5 的硬边界：普通粘性只在**当前最高合格层**
/// 内生效。传 `true` 时低层绑定会被忽略，于是请求重新走层内抽签，回到已经
/// 恢复的高层。传 `false` 时任何层都能找到绑定，用于显式钉住目标的路径
/// （响应链续写）。
pub fn binding_target<'a>(
    plan: &'a Plan,
    target_id: &str,
    scoped_to_first_layer: bool,
) -> Option<&'a Candidate> {
    let layers = if scoped_to_first_layer {
        &plan.layers[..plan.layers.len().min(1)]
    } else {
        &plan.layers[..]
    };
    layers
        .iter()
        .flat_map(|layer| layer.candidates.iter())
        .find(|candidate| candidate.target.target.id == target_id)
}

/// 被钉住的目标是不是已经被同层的别人明显超过了（§10.1 修订）。
///
/// 只看**最高偏好档**（preference()==0）：那一档才是"无损且目录无异议"的可比
/// 对象；拿它跟一个需要降级表达的目标比分数没有意义。
///
/// 返回 false 也可能是"被钉的目标根本不在计划里"，那种情况会走原来的
/// "目标不合格"路径，不在这里处理。
pub fn pin_is_outpaced(plan: &Plan, pinned_id: &str, margin: f64) -> bool {
    let Some(layer) = plan.layers.first() else {
        return false;
    };
    let best = layer
        .candidates
        .iter()
        .filter(|candidate| candidate.preference() == 0)
        .map(|candidate| candidate.score.total)
        .fold(f64::MIN, f64::max);
    match layer
        .candidates
        .iter()
        .find(|candidate| candidate.target.target.id == pinned_id)
    {
        Some(pinned) => score_is_outpaced(pinned.score.total, best, margin),
        None => false,
    }
}

/// 在位目标是否已发生真实可靠性劣化，需要绕过迁移冷却/沉降期立即逃逸。
///
/// 仅当在位目标可靠度跌破 `EMERGENCY_ESCAPE_RELIABILITY (0.55)`（说明已有明确失败，
/// 不会误伤 ≥ 0.60 的冷启动健康目标）且同层存在更健康的无损同行时触发。
pub fn pin_needs_emergency_escape(plan: &Plan, pinned_id: &str) -> bool {
    let Some(layer) = plan.layers.first() else {
        return false;
    };
    let Some(pinned) = layer
        .candidates
        .iter()
        .find(|candidate| candidate.target.target.id == pinned_id)
    else {
        return false;
    };
    if pinned.score.reliability < sticky::EMERGENCY_ESCAPE_RELIABILITY {
        return layer.candidates.iter().any(|candidate| {
            candidate.preference() == 0
                && candidate.target.target.id != pinned_id
                && candidate.score.reliability > pinned.score.reliability + 0.15
        });
    }
    false
}

/// 挑战者是不是已经明显超过在位者（§10.1 修订的纯数值部分）。
///
/// 用**绝对分差**，不用相对比值：总分被 clamp 在 [0.01, 1.0]，比值在分数接近
/// 1.0 时会给出一个永远够不到的门槛（0.944 × 1.10 = 1.038），于是钉住又变成
/// 绝对钉子。这里还额外把门槛截断到"离满分还剩多少"的 90%，保证一个接近满分
/// 的挑战者始终抢得走。
pub fn score_is_outpaced(pinned: f64, best: f64, margin: f64) -> bool {
    let headroom = (1.0 - pinned).max(0.0) * 0.9;
    best > pinned + margin.min(headroom)
}

/// 粘性绑定是否还能继续使用（§10.2）。
///
/// "忙"不属于失效条件：并发满或收到带 `Retry-After` 的 429 时按 §10.3 等待，
/// 不立即换号。
pub fn sticky_still_valid(group: &GroupView, target: &TargetView, context: &Context<'_>) -> bool {
    match check_eligibility(group, target, context) {
        Ok(_) => true,
        Err(reason) => reason.is_queueable(),
    }
}
/// 排队等待的上限：不超过请求总超时的剩余时间。
pub fn clamp_wait(budget: Duration, remaining: Duration) -> Duration {
    budget.min(remaining)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use time::OffsetDateTime;

    use super::*;
    use crate::config::LogicalModelView;
    use crate::domain::{
        Account, DispatchTarget, Group, Limits, LogicalModel, MultiplierMode, Protocol,
        SchedulingWeights,
    };

    /// 会自己好的原因排在纯配置问题前面：客户端重试才有意义。
    #[test]
    fn transient_reasons_are_reported_before_permanent_ones() {
        let transient = Ineligible::Unavailable(crate::health::Unavailable::RateLimited, None);
        let static_gap = Ineligible::Unsupported("没有可用端点".into());
        let disabled = Ineligible::Disabled;
        assert!(transient.rank() < static_gap.rank());
        assert!(static_gap.rank() < disabled.rank());
        assert_eq!(transient.rank(), 0);
    }

    fn account(id: &str, multiplier: &str, protocol: Protocol, enabled: bool) -> Arc<Account> {
        Arc::new(Account {
            id: id.into(),
            group_id: Some("g1".into()),
            name: id.into(),
            base_url: "https://api.example.com".into(),
            management_url: None,
            preferred_protocol: protocol,
            adaptive_protocol: true,
            media_capabilities: None,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: Multiplier::parse(multiplier).unwrap(),
            new_api_user_id: None,
            new_api_group: None,
            limits: Limits::default(),
            allow_private_network: false,
            enabled,
            is_backup: false,
            hide_original: false,
            auto_sync: false,
            model_synced_at: None,
            created_at: OffsetDateTime::UNIX_EPOCH,
        })
    }

    /// 一个关掉运行时适配的账号：只用自己的首选端点，不去猜别的（§14.2）。
    fn pinned(id: &str, multiplier: &str, protocol: Protocol) -> Arc<Account> {
        let mut account = (*account(id, multiplier, protocol, true)).clone();
        account.adaptive_protocol = false;
        Arc::new(account)
    }

    fn target(id: &str, account: Arc<Account>, priority: i32) -> Arc<TargetView> {
        Arc::new(TargetView {
            target: DispatchTarget {
                id: id.into(),
                logical_model_id: "m1".into(),
                account_id: account.id.clone(),
                upstream_model: "glm-4.6".into(),
                limits: Limits::default(),
                enabled: true,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            account,
            priority,
            upstream_call_price: None,
            manual_call_price: None,
            manual_token_prices: crate::multiplier::probe::ManualTokenPrices::default(),
            media_capabilities: None,
            upstream_price: crate::multiplier::probe::ModelPriceQuote::default(),
        })
    }

    /// 指定上游模型名，用来驱动内置能力目录的判断（§16.6）。
    ///
    /// 逻辑模型名与上游真名是两件事：目录按**上游真名**查，所以测目录行为
    /// 必须能控制这个名字。
    fn target_of_model(
        id: &str,
        account: Arc<Account>,
        priority: i32,
        upstream_model: &str,
    ) -> Arc<TargetView> {
        let base = target(id, account, priority);
        Arc::new(TargetView {
            target: DispatchTarget {
                upstream_model: upstream_model.into(),
                ..base.target.clone()
            },
            account: Arc::clone(&base.account),
            priority,
            upstream_call_price: None,
            manual_call_price: None,
            manual_token_prices: crate::multiplier::probe::ManualTokenPrices::default(),
            media_capabilities: None,
            upstream_price: crate::multiplier::probe::ModelPriceQuote::default(),
        })
    }

    fn group_with(limit: &str, targets: Vec<Arc<TargetView>>) -> GroupView {
        let mut sorted = targets;
        sorted.sort_by_key(|t| std::cmp::Reverse(t.priority));
        let mut models = HashMap::new();
        models.insert(
            "glm-4.6".to_string(),
            Arc::new(LogicalModelView {
                model: LogicalModel {
                    id: "m1".into(),
                    group_id: "g1".into(),
                    name: "glm-4.6".into(),
                    enabled: true,
                    call_price_limit: None,
                    created_at: OffsetDateTime::UNIX_EPOCH,
                },
                targets: sorted,
                exposed: true,
                aliases: Vec::new(),
            }),
        );
        GroupView {
            group: Group {
                id: "g1".into(),
                name: "主力".into(),
                key_prefix: "akh-000000".into(),
                key_digest_hex: "d1".into(),
                multiplier_limit: Multiplier::parse(limit).unwrap(),
                weights: SchedulingWeights::default(),
                queue_capacity: crate::domain::QUEUE_UNLIMITED,
                max_wait_secs: 60,
                allow_managed_background: false,
                allow_degrade: true,
                downstream_group_id: None,
                downstream_group_name: None,
                enforce_downstream_price: true,
                call_price_limit: None,
                per_call_lowest_price_first: false,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            models,
        }
    }

    struct Fixture {
        health: health::Registry,
        perf: score::Registry,
        multipliers: multiplier::Registry,
        evidence: Evidence,
        /// 账号内 Key 池。测试账号各带一把健康的 Key，与引入 Key 池之前的
        /// 行为等价：凭据从不不合格，Key 级状态不参与调度（§4.2.1）。
        credentials: crate::credential::CredentialPool,
        /// 一个普通的 Chat 请求体，三个协议都能无损表达。
        body: serde_json::Value,
    }

    impl Fixture {
        fn new() -> Self {
            // 测试里出现的账号名是固定的几个；各给一把健康的 Key。
            let mut credentials = crate::credential::CredentialPool::default();
            // a0–a11：失控保护那个用例会一次造十几个账号（§13.1）。
            for index in 0..12 {
                let account = format!("a{index}");
                credentials.insert(
                    &account,
                    vec![crate::credential::test_credential(&account, "k1")],
                );
            }
            Self {
                health: health::Registry::new(),
                perf: score::Registry::new(),
                multipliers: multiplier::Registry::new(),
                evidence: Evidence::new(),
                credentials,
                body: serde_json::json!({
                    "model": "glm-4.6",
                    "messages": [{"role": "user", "content": "hi"}],
                }),
            }
        }

        fn context(&self) -> (multiplier::View, Protocol) {
            (self.multipliers.view(), Protocol::OpenAiChat)
        }

        fn translation(&self) -> Translation<'_> {
            Translation::new(Protocol::OpenAiChat, &self.body)
        }
    }

    /// 固定随机源，让层内顺序在断言里可复现。
    fn fixed(value: f64) -> impl FnMut() -> f64 {
        move || value
    }

    macro_rules! context {
        ($fixture:expr, $view:expr, $translation:expr) => {
            Context {
                health: &$fixture.health,
                perf: &$fixture.perf,
                multipliers: &$view,
                credentials: &$fixture.credentials,
                evidence: &$fixture.evidence,
                translation: &$translation,
                endpoint: Endpoint::ChatCompletions,
                allow_degrade: true,
                protocol: Protocol::OpenAiChat,
                streaming: false,
                bound_credential: None,
                request_bytes: 0,
                downstream: None,
                logical_model: None,
                pricing_hint: None,
                now_unix: 0,
                now: std::time::Instant::now(),
            }
        };
    }

    /// ③ 的守门判定：绝对分差，且门槛永远不高于"离满分还剩多少"（§10.1 修订）。
    #[test]
    fn the_escape_margin_is_absolute_and_never_unreachable() {
        // 小幅领先不够。
        assert!(!score_is_outpaced(0.90, 0.92, 0.03));
        // 领先超过绝对门槛就够。
        assert!(score_is_outpaced(0.90, 0.94, 0.03));
        // 关键回归：在位者分数很高时，相对比值会给出够不到的门槛
        // （0.944 × 1.10 = 1.038 > 1.0），于是钉住永远打不破。绝对分差没有
        // 这个问题，而且天花板截断保证满分挑战者一定抢得走。
        assert!(score_is_outpaced(0.944, 1.0, 0.09));
        // 在位者已经接近满分时，挑战者至多也就 1.0，抢不走是合理的。
        assert!(!score_is_outpaced(1.0, 1.0, 0.03));
        // 门槛再大也不会高过天花板：0.99 的在位者配 0.5 的门槛，1.0 仍然抢得走。
        assert!(score_is_outpaced(0.99, 1.0, 0.5));
    }

    #[test]
    fn mixed_pool_compares_per_call_and_multiplier_prices_separately() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let mut call = target("b", account("a2", "0.1", Protocol::OpenAiChat, true), 60);
        Arc::get_mut(&mut call).unwrap().manual_call_price = Some(Multiplier::parse("2").unwrap());
        let group = group_with(
            "1",
            vec![
                target("a", account("a1", "1", Protocol::OpenAiChat, true), 60),
                call,
            ],
        );
        let pricing = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(pricing.layers[0].candidates.len(), 2);
        assert_eq!(pricing.cheapest, Some(Multiplier::ONE));
        assert_eq!(pricing.dearest, Some(Multiplier::ONE));
        assert_eq!(
            pricing.cheapest_call_price,
            Some(Multiplier::parse("0.2").unwrap())
        );
        assert_eq!(pricing.dearest_call_price, pricing.cheapest_call_price);
    }

    #[test]
    fn equal_priorities_form_one_layer_and_different_ones_do_not() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target("a", account("a1", "0.5", Protocol::OpenAiChat, true), 60),
                target("b", account("a2", "0.5", Protocol::OpenAiChat, true), 60),
                target("c", account("a3", "0.5", Protocol::OpenAiChat, true), 20),
            ],
        );
        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();

        assert_eq!(plan.layers.len(), 2);
        assert_eq!(plan.layers[0].priority, 60);
        assert_eq!(plan.layers[0].candidates.len(), 2);
        assert_eq!(plan.layers[1].priority, 20);
    }

    #[test]
    fn the_ladder_is_strict_even_when_the_lower_layer_scores_higher() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        // 第 2 层又便宜又快，但第 1 层只要还有合格目标就绝不下沉（§9.2）。
        let group = group_with(
            "1",
            vec![
                target(
                    "expensive",
                    account("a1", "0.9", Protocol::OpenAiChat, true),
                    100,
                ),
                target(
                    "cheap",
                    account("a2", "0.05", Protocol::OpenAiChat, true),
                    60,
                ),
            ],
        );
        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        let order: Vec<_> = plan
            .attempts()
            .iter()
            .map(|c| c.target.target.id.clone())
            .collect();
        assert_eq!(order, vec!["expensive", "cheap"]);
        // 分数确实是低层更高——这正是"系统中不存在让自适应越过优先级的机制"。
        assert!(
            plan.layers[1].candidates[0].score.total > plan.layers[0].candidates[0].score.total
        );
    }

    #[test]
    fn a_multiplier_equal_to_the_limit_is_allowed_but_above_is_not() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();

        let allowed = group_with(
            "0.5",
            vec![target(
                "t1",
                account("a1", "0.5", Protocol::OpenAiChat, true),
                50,
            )],
        );
        assert_eq!(
            plan(
                &allowed,
                "glm-4.6",
                &context!(fixture, view, translation),
                None,
                &mut fixed(0.5)
            )
            .unwrap()
            .attempts()
            .len(),
            1
        );

        let refused = group_with(
            "0.4",
            vec![target(
                "t1",
                account("a1", "0.5", Protocol::OpenAiChat, true),
                50,
            )],
        );
        let failure = plan(
            &refused,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap_err();
        assert_eq!(failure.code, ErrorCode::MultiplierExceeded);
        assert!(!failure.code.is_retryable());
    }

    #[test]
    fn disabled_accounts_are_skipped_but_others_still_serve() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target(
                    "disabled",
                    account("a1", "0.1", Protocol::OpenAiChat, false),
                    100,
                ),
                target("live", account("a2", "0.2", Protocol::OpenAiChat, true), 50),
            ],
        );
        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(plan.attempts().len(), 1);
        assert_eq!(plan.attempts()[0].target.target.id, "live");
    }

    #[test]
    fn a_different_upstream_protocol_is_now_a_candidate_not_a_rejection() {
        // 阶段 3 之前协议不匹配是硬性不合格，故障切换在跨协议场景下形同虚设。
        // 现在只要能表达，它就是合格候选（§9.1 的修订说明）。
        let fixture = Fixture::new();
        let view = fixture.multipliers.view();
        let body = serde_json::json!({
            "model": "glm-4.6", "max_tokens": 16,
            "messages": [{"role": "user", "content": "hi"}]
        });
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        let group = group_with(
            "1",
            vec![target(
                "t1",
                account("a1", "0.1", Protocol::OpenAiChat, true),
                50,
            )],
        );
        let context = Context {
            health: &fixture.health,
            perf: &fixture.perf,
            multipliers: &view,
            credentials: &fixture.credentials,
            evidence: &fixture.evidence,
            translation: &translation,
            endpoint: Endpoint::Messages,
            allow_degrade: true,
            protocol: Protocol::AnthropicMessages,
            streaming: false,
            bound_credential: None,
            request_bytes: 0,
            downstream: None,
            logical_model: None,
            pricing_hint: None,
            now_unix: 0,
            now: std::time::Instant::now(),
        };
        let native = plan(&group, "glm-4.6", &context, None, &mut fixed(0.5)).unwrap();
        let candidate = &native.attempts()[0];
        assert!(candidate.is_lossless(), "纯文本请求跨协议无损");
        // 每次新请求先试原生端点：上游可能两个端点都有（§14.2）。
        assert_eq!(candidate.endpoints[0].endpoint, Endpoint::Messages);

        // 即使另一个协议成功过，新请求仍然优先原生端点。
        fixture
            .evidence
            .note_supported("a1", Endpoint::ChatCompletions, context.now);
        let next = plan(&group, "glm-4.6", &context, None, &mut fixed(0.5)).unwrap();
        assert_eq!(next.attempts()[0].endpoints[0].endpoint, Endpoint::Messages);
    }

    #[test]
    fn a_request_no_target_can_express_fails_fast() {
        // `n: 3` 在 Messages 与 Responses 都表达不了，也不在降级白名单内。
        let fixture = Fixture::new();
        let view = fixture.multipliers.view();
        let body = serde_json::json!({"model": "glm-4.6", "messages": [], "n": 3});
        let translation = Translation::new(Protocol::OpenAiChat, &body);
        let group = group_with(
            "1",
            vec![target(
                "t1",
                pinned("a1", "0.1", Protocol::AnthropicMessages),
                50,
            )],
        );
        let context = Context {
            health: &fixture.health,
            perf: &fixture.perf,
            multipliers: &view,
            credentials: &fixture.credentials,
            evidence: &fixture.evidence,
            translation: &translation,
            endpoint: Endpoint::ChatCompletions,
            allow_degrade: true,
            protocol: Protocol::OpenAiChat,
            streaming: false,
            bound_credential: None,
            request_bytes: 0,
            downstream: None,
            logical_model: None,
            pricing_hint: None,
            now_unix: 0,
            now: std::time::Instant::now(),
        };
        let failure = plan(&group, "glm-4.6", &context, None, &mut fixed(0.5)).unwrap_err();
        assert_eq!(failure.code, ErrorCode::UnsupportedParameter);
        assert!(!failure.code.is_retryable(), "换个目标也是同样结果");
    }

    #[test]
    fn lossless_targets_are_exhausted_before_degraded_ones_in_the_same_layer() {
        // 带签名思考历史：转到 Chat 必然丢思考，转到 Messages 无损。
        let fixture = Fixture::new();
        let view = fixture.multipliers.view();
        let body = serde_json::json!({
            "model": "glm-4.6", "max_tokens": 16,
            "messages": [{"role": "assistant", "content": [
                {"type": "thinking", "thinking": "推理", "signature": "sig"},
                {"type": "text", "text": "答案"}
            ]}]
        });
        let translation = Translation::new(Protocol::AnthropicMessages, &body);
        // 会降级的那个又便宜又该赢下抽签，但它仍然必须排在无损目标之后。
        let group = group_with(
            "1",
            vec![
                target(
                    "cheap-but-degrades",
                    pinned("a1", "0.05", Protocol::OpenAiChat),
                    50,
                ),
                target(
                    "lossless",
                    pinned("a2", "0.9", Protocol::AnthropicMessages),
                    50,
                ),
            ],
        );
        let make = |allow_degrade| Context {
            health: &fixture.health,
            perf: &fixture.perf,
            multipliers: &view,
            credentials: &fixture.credentials,
            evidence: &fixture.evidence,
            translation: &translation,
            endpoint: Endpoint::Messages,
            allow_degrade,
            protocol: Protocol::AnthropicMessages,
            streaming: false,
            bound_credential: None,
            request_bytes: 0,
            downstream: None,
            logical_model: None,
            pricing_hint: None,
            now_unix: 0,
            now: std::time::Instant::now(),
        };

        let lossless_first = plan(&group, "glm-4.6", &make(true), None, &mut fixed(0.5)).unwrap();
        let order: Vec<_> = lossless_first
            .attempts()
            .iter()
            .map(|c| c.target.target.id.as_str())
            .collect();
        assert_eq!(
            order,
            vec!["lossless", "cheap-but-degrades"],
            "降级只在故障切换时生效：无损目标没试完之前轮不到它（§14.8）"
        );
        assert!(lossless_first.layers[0].candidates[0].is_lossless());

        // 分组关掉降级开关：只能降级表达的目标直接出局。
        let strict = plan(&group, "glm-4.6", &make(false), None, &mut fixed(0.5)).unwrap();
        assert_eq!(strict.attempts().len(), 1);
        assert_eq!(strict.attempts()[0].target.target.id, "lossless");
    }

    #[test]
    fn unknown_models_report_model_not_found() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with("1", vec![]);
        let failure = plan(
            &group,
            "不存在的模型",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap_err();
        assert_eq!(failure.code, ErrorCode::ModelNotFound);
    }

    #[test]
    fn a_model_with_zero_targets_is_not_eligible() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with("1", vec![]);
        let failure = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap_err();
        assert_eq!(failure.code, ErrorCode::NoEligibleTarget);
    }

    /// 全部目标都因硬约束不合格时，**失败**也要带出过滤原因（§24.1）。
    #[test]
    fn a_failed_plan_still_carries_the_filter_reasons() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        // 一个停用的账号 + 一个倍率超限的账号：两种硬约束原因混在一起，都不会进入兜底试探。
        let group = group_with(
            "1",
            vec![
                target("off", account("a1", "0.5", Protocol::OpenAiChat, false), 50),
                target("over", account("a2", "2", Protocol::OpenAiChat, true), 50),
            ],
        );

        let failure = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap_err();
        assert_eq!(failure.code, ErrorCode::MultiplierExceeded);
        let summary = failure.filter_summary().expect("失败也要有过滤摘要");
        assert!(summary.contains("已停用×1"), "{summary}");
        assert!(summary.contains("倍率超限×1"), "{summary}");
        let details = failure.filter_details().expect("要有具体说明");
        assert!(details.contains("已停用"), "{details}");
        assert!(details.contains("倍率超限"), "{details}");
    }

    /// 全员动态健康异常时不再直接拒绝，而是按「冷却 → 额度耗尽 → Key 失效」全部收入兜底试探，
    /// 同时完整保留过滤摘要并严守停用/倍率超限/倍率未知/无 Key 硬约束。
    #[test]
    fn all_unhealthy_targets_enter_fallback_sweep_preserving_filter_reasons() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target("off", account("a1", "0.5", Protocol::OpenAiChat, false), 50),
                target("over", account("a2", "2", Protocol::OpenAiChat, true), 50),
                target(
                    "nokey",
                    account("a_nokey", "0.5", Protocol::OpenAiChat, true),
                    50,
                ),
                target("cool", account("a3", "0.5", Protocol::OpenAiChat, true), 50),
                target(
                    "quota",
                    account("a4", "0.5", Protocol::OpenAiChat, true),
                    50,
                ),
                target(
                    "invalid",
                    account("a5", "0.5", Protocol::OpenAiChat, true),
                    50,
                ),
            ],
        );
        let d3 = fixture.credentials.keys_of("a3")[0]
            .credential_digest
            .clone();
        let d4 = fixture.credentials.keys_of("a4")[0]
            .credential_digest
            .clone();
        let d5 = fixture.credentials.keys_of("a5")[0]
            .credential_digest
            .clone();
        // a3 -> 结构性 403 冷却
        for _ in 0..2 {
            fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a3",
                        key_id: Some(d3.as_str()),
                        target_id: "cool",
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(health::Outcome::StructuralFault, None);
        }
        // a4 -> 额度耗尽
        fixture
            .health
            .try_admit(
                health::Caller {
                    account_id: "a4",
                    key_id: Some(d4.as_str()),
                    target_id: "quota",
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(health::Outcome::QuotaExhausted { retry_after: None }, None);
        // a5 -> Key 失效
        for _ in 0..2 {
            fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a5",
                        key_id: Some(d5.as_str()),
                        target_id: "invalid",
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(health::Outcome::KeyInvalid, None);
        }

        let built = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .expect("全员动态异常时应生成兜底试探计划，而非直接拒绝");

        let ids: Vec<&str> = built
            .layers
            .iter()
            .flat_map(|l| l.candidates.iter())
            .map(|c| c.target.target.id.as_str())
            .collect();
        assert_eq!(
            ids,
            vec!["cool", "quota", "invalid"],
            "兜底试探应严格跳过停用、超倍率与无 Key，并按 冷却 → 额度耗尽 → Key 失效 排列"
        );
        assert!(
            built
                .layers
                .iter()
                .flat_map(|l| l.candidates.iter())
                .all(|c| c.fallback_probe),
            "兜底候选必须全部标记 fallback_probe=true"
        );
        let summary = built.filter_summary();
        assert!(summary.contains("已停用×1"), "{summary}");
        assert!(summary.contains("倍率超限×1"), "{summary}");
        assert!(summary.contains("没有可用的 Key×1"), "{summary}");
        assert!(summary.contains("冷却中×1"), "{summary}");
    }

    /// 停用等静态硬约束失败绝不带冷却等待时间；而仅因动态冷却不可用的目标会进入兜底试探而非直接失败。
    #[test]
    fn only_cooling_failures_report_a_wait() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        for _ in 0..5 {
            fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a1",
                        key_id: None,
                        target_id: "cooling",
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(health::Outcome::Fault, None);
        }

        // 唯一的目标在冷却：直接进入兜底试探计划，不拒绝。
        let group = group_with(
            "1",
            vec![target(
                "cooling",
                account("a1", "0.5", Protocol::OpenAiChat, true),
                50,
            )],
        );
        let built = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .expect("仅剩冷却目标时应进入兜底试探计划");
        assert_eq!(built.layers.len(), 1);
        assert!(built.layers[0].candidates[0].fallback_probe);
        assert!(built.filter_summary().contains("冷却中×1"));

        // 停用的账号不会自己好：仍然直接失败且不可等。
        let off = group_with(
            "1",
            vec![target(
                "off",
                account("a2", "0.5", Protocol::OpenAiChat, false),
                50,
            )],
        );
        assert!(
            plan(
                &off,
                "glm-4.6",
                &context!(fixture, view, translation),
                None,
                &mut fixed(0.5),
            )
            .unwrap_err()
            .wait
            .is_none(),
            "停用不是冷却，不能握着请求干等"
        );
    }

    /// 成功路径与失败路径的摘要口径必须一致，否则后台按它聚合会把同一件事算成两类。
    #[test]
    fn plan_and_failure_share_one_filter_summary_vocabulary() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target("a", account("a1", "0.5", Protocol::OpenAiChat, true), 50),
                target("off", account("a2", "0.5", Protocol::OpenAiChat, false), 50),
            ],
        );
        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(plan.filter_summary(), "已停用×1");
        assert!(plan.filter_details().unwrap().contains("已停用"));
    }

    #[test]
    fn a_cooling_target_leaves_the_plan_but_a_busy_one_stays() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target(
                    "cooling",
                    account("a1", "0.5", Protocol::OpenAiChat, true),
                    50,
                ),
                target("busy", account("a2", "0.5", Protocol::OpenAiChat, true), 50),
            ],
        );

        // 熔断：真正的"坏"，退出候选。
        for _ in 0..5 {
            fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a1",
                        key_id: None,
                        target_id: "cooling",
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(health::Outcome::Fault, None);
        }
        // 并发满：只是"忙"，仍留在计划里等排队（§13.6）。
        let busy_limits = Limits {
            max_concurrency: Some(1),
            ..Limits::default()
        };
        let _held = fixture
            .health
            .try_admit(
                health::Caller {
                    account_id: "a2",
                    key_id: None,
                    target_id: "busy",
                },
                busy_limits,
                0,
            )
            .unwrap();

        let mut group = group;
        if let Some(model) = group.models.get_mut("glm-4.6")
            && let Some(model) = Arc::get_mut(model)
        {
            let busy = Arc::get_mut(&mut model.targets[1]).unwrap();
            busy.target.limits = busy_limits;
        }

        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        let ids: Vec<_> = plan
            .attempts()
            .iter()
            .map(|c| c.target.target.id.clone())
            .collect();
        assert_eq!(ids, vec!["busy"]);
    }

    #[test]
    fn an_unknown_multiplier_hard_stops_the_target() {
        let fixture = Fixture::new();
        let auto = Account {
            multiplier_mode: MultiplierMode::Sub2Api,
            ..(*account("a1", "1", Protocol::OpenAiChat, true)).clone()
        };
        // 余量为零的账号刷新失败即刻硬停（§11.4）。
        fixture
            .multipliers
            .seed(std::slice::from_ref(&auto), &[], 0);
        let view = fixture.multipliers.view();

        let group = group_with("1", vec![target("t1", Arc::new(auto), 50)]);
        let translation = fixture.translation();
        let context = Context {
            health: &fixture.health,
            perf: &fixture.perf,
            multipliers: &view,
            credentials: &fixture.credentials,
            evidence: &fixture.evidence,
            translation: &translation,
            endpoint: Endpoint::ChatCompletions,
            allow_degrade: true,
            protocol: Protocol::OpenAiChat,
            streaming: false,
            bound_credential: None,
            request_bytes: 0,
            downstream: None,
            logical_model: None,
            pricing_hint: None,
            now_unix: 1,
            now: std::time::Instant::now(),
        };
        let failure = plan(&group, "glm-4.6", &context, None, &mut fixed(0.5)).unwrap_err();
        assert_eq!(failure.code, ErrorCode::MultiplierUnknown);
        assert!(!failure.code.is_retryable());
    }

    #[test]
    fn the_attempt_plan_is_capped_for_runaway_protection() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let targets: Vec<_> = (0..12)
            .map(|i| {
                target(
                    &format!("t{i}"),
                    account(&format!("a{i}"), "0.5", Protocol::OpenAiChat, true),
                    50,
                )
            })
            .collect();
        let group = group_with("1", targets);
        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(plan.attempts().len(), MAX_TARGET_ATTEMPTS);
        assert_eq!(plan.layers[0].candidates.len(), 12, "候选本身不被截断");
    }

    #[test]
    fn a_busy_binding_is_kept_but_a_broken_one_is_dropped() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let busy_limits = Limits {
            max_concurrency: Some(1),
            ..Limits::default()
        };
        let mut busy = target("busy", account("a1", "0.5", Protocol::OpenAiChat, true), 50);
        Arc::get_mut(&mut busy).unwrap().target.limits = busy_limits;
        let cooling = target(
            "cooling",
            account("a2", "0.5", Protocol::OpenAiChat, true),
            50,
        );
        let group = group_with("1", vec![Arc::clone(&busy), Arc::clone(&cooling)]);

        let _held = fixture
            .health
            .try_admit(
                health::Caller {
                    account_id: "a1",
                    key_id: None,
                    target_id: "busy",
                },
                busy_limits,
                0,
            )
            .unwrap();
        for _ in 0..5 {
            fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a2",
                        key_id: None,
                        target_id: "cooling",
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(health::Outcome::Fault, None);
        }

        let context = context!(fixture, view, translation);
        assert!(
            sticky_still_valid(&group, &busy, &context),
            "「忙」不该导致换号，应当按等待预算排队"
        );
        assert!(
            !sticky_still_valid(&group, &cooling, &context),
            "熔断必须清除绑定并重新选择"
        );
    }

    #[test]
    fn the_cost_benchmark_covers_the_full_eligible_range() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target(
                    "cheap",
                    account("a1", "0.1", Protocol::OpenAiChat, true),
                    50,
                ),
                target("mid", account("a2", "0.5", Protocol::OpenAiChat, true), 50),
                target("dear", account("a3", "0.9", Protocol::OpenAiChat, true), 50),
            ],
        );
        let plan = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(plan.cheapest, Some(Multiplier::parse("0.1").unwrap()));
        assert_eq!(plan.dearest, Some(Multiplier::parse("0.9").unwrap()));
    }

    #[test]
    fn waiting_never_outlives_the_request_deadline() {
        assert_eq!(
            clamp_wait(Duration::from_secs(60), Duration::from_secs(5)),
            Duration::from_secs(5)
        );
        assert_eq!(
            clamp_wait(Duration::from_secs(6), Duration::from_secs(600)),
            Duration::from_secs(6)
        );
    }

    /// 目录明确说不支持某项能力时，该目标在同一层内排到最后（§16.6）。
    ///
    /// 这是目录接入路由决策的可见效果：它**不**把目标踢出计划（目录可能过时，
    /// 真实请求结果才是最高优先级的证据），只是让别的候选先被尝试。
    #[test]
    fn a_catalog_objection_moves_a_target_to_the_back_of_its_layer() {
        let fixture = Fixture::new();
        let view = fixture.multipliers.view();
        // 带图片的请求：目录里 gpt-3.5-turbo 明确不标 vision。
        let body = serde_json::json!({
            "model": "glm-4.6",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "看图"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}
            ]}]
        });
        let translation = Translation::new(Protocol::OpenAiChat, &body);
        let group = group_with(
            "1",
            vec![
                // 目录里 gpt-3.5-turbo 明确不标 vision，gpt-4o 标了。
                target_of_model(
                    "discouraged",
                    account("a1", "0.1", Protocol::OpenAiChat, true),
                    50,
                    "gpt-3.5-turbo",
                ),
                target_of_model(
                    "capable",
                    account("a2", "0.1", Protocol::OpenAiChat, true),
                    50,
                    "gpt-4o",
                ),
            ],
        );
        let context = Context {
            health: &fixture.health,
            perf: &fixture.perf,
            multipliers: &view,
            credentials: &fixture.credentials,
            evidence: &fixture.evidence,
            translation: &translation,
            endpoint: Endpoint::ChatCompletions,
            allow_degrade: true,
            protocol: Protocol::OpenAiChat,
            streaming: false,
            bound_credential: None,
            request_bytes: 0,
            downstream: None,
            logical_model: None,
            pricing_hint: None,
            now_unix: 0,
            now: std::time::Instant::now(),
        };
        let planned = plan(&group, "glm-4.6", &context, None, &mut fixed(0.5)).unwrap();
        // 两个候选都还在计划里——目录不构成硬性不合格。
        assert_eq!(planned.attempts().len(), 2, "目录不该把目标踢出计划");
        // 两个都在第一层。
        assert_eq!(planned.layers.len(), 1, "同优先级应当同层");
        let layer = &planned.layers[0];
        // 目录无异议的 gpt-4o 必须排在目录存疑的 gpt-3.5-turbo 之前。
        assert_eq!(
            layer.candidates[0].target.target.upstream_model, "gpt-4o",
            "目录无异议的无损目标应当先被尝试"
        );
        assert!(
            !layer.candidates[0].catalog_discouraged && layer.candidates[1].catalog_discouraged,
            "档位应当反映目录的意见"
        );
    }

    /// 软亲和留存率必须随请求体增加：小请求让位给均衡，大请求优先保缓存（§10.1）。
    ///
    /// 现场（AwsClaude / opus-5-5，2026-10-25）：88.5% 的请求大于 64KB、中位输入
    /// 16 万 token。留存率写死 0.8 时，一条 20 轮会话留在同一账号的概率只有 1.2%
    /// —— 几乎必然换号、必然重建前缀缓存。实测留存 80.3%、缓存写/读 0.41，
    /// 对照组 ccmax 是 96.9% / 0.12。
    #[test]
    fn affinity_retention_grows_with_the_cached_prefix() {
        let small = affinity_retention(4 * 1024);
        let medium = affinity_retention(100 * 1024);
        let large = affinity_retention(400 * 1024);
        let huge = affinity_retention(2 * 1024 * 1024);
        assert!(
            small < medium && medium < large && large < huge,
            "必须单调递增"
        );
        // 小请求保持原来的 0.8：重建便宜，负载均衡优先。
        assert!((small - 0.80).abs() < 1e-12);
        // 大上下文必须明显更粘，但绝不能钉死。
        assert!(large >= 0.95, "大上下文必须明显更粘：{large}");
        assert!(huge <= 0.98, "但不能钉死，仍要留重抽签的机会：{huge}");
    }

    /// 安全阀：绑定目标明显落后时不再倾斜权重（§10.1 修订）。
    ///
    /// 没有这道闸门，留存率提到 0.95 就等于把"差账号锁死"请回来——那正是
    /// §10.1 修订当初要治的病。这里注入真实性能样本，让 a1 明显比 a2 慢，
    /// 再验证绑定 a1 时抽签不会把它硬推上来。
    #[test]
    fn a_degraded_binding_loses_its_affinity_boost() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1",
            vec![
                target("fast", account("a1", "0.5", Protocol::OpenAiChat, true), 50),
                target("slow", account("a2", "0.5", Protocol::OpenAiChat, true), 50),
            ],
        );
        // 给两个目标喂出明显不同的性能：slow 的首字慢十倍、吞吐低十倍。
        let dimension = score::Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: false,
        };
        let now = 1_000;
        for _ in 0..score::MIN_SAMPLES {
            fixture.perf.observe(
                "fast",
                dimension,
                &score::Sample {
                    kind: score::SampleKind::Rated,
                    success: true,
                    first_token: Some(std::time::Duration::from_millis(100)),
                    total: std::time::Duration::from_millis(400),
                    output_tokens: Some(50),
                    cache_hit: None,
                    sticky_kept: false,
                },
                now,
            );
            fixture.perf.observe(
                "slow",
                dimension,
                &score::Sample {
                    kind: score::SampleKind::Rated,
                    success: true,
                    first_token: Some(std::time::Duration::from_millis(5_000)),
                    total: std::time::Duration::from_millis(20_000),
                    output_tokens: Some(5),
                    cache_hit: None,
                    sticky_kept: false,
                },
                now,
            );
        }
        let mut ctx = context!(fixture, view, translation);
        ctx.now_unix = now;
        let mut zero = || 0.0_f64;
        // 绑定明显落后的 slow：安全阀应当拦下倾斜，抽签仍按分数选 fast。
        let planned = plan(&group, "glm-4.6", &ctx, Some("slow"), &mut zero).unwrap();
        let first = &planned.layers[0].candidates[0];
        assert_eq!(
            first.target.target.id, "fast",
            "绑定目标明显落后时不得被倾斜到最前"
        );
        // 而绑定领先的 fast 时，倾斜照常生效（随机源固定为 0，必中权重最高者）。
        let planned = plan(&group, "glm-4.6", &ctx, Some("fast"), &mut zero).unwrap();
        assert_eq!(planned.layers[0].candidates[0].target.target.id, "fast");
    }

    /// **v2 回归**：突发高并发下，实时在途请求数多的账号必须通过 `inflight_damping`
    /// 自动削峰，将后续流量平滑分流给同层空闲健康账号。
    #[test]
    fn busy_target_sheds_burst_traffic_via_inflight_damping() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let a1 = account("a1", "0.5", Protocol::OpenAiChat, true);
        let a2 = account("a2", "0.5", Protocol::OpenAiChat, true);
        let group = group_with("1.0", vec![target("busy", a1, 50), target("idle", a2, 50)]);
        // 模拟 busy 账号此刻压了 12 个在途请求，idle 为 0。
        let mut admissions = Vec::new();
        for _ in 0..12 {
            let adm = fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a1",
                        key_id: None,
                        target_id: "busy",
                    },
                    health::AdmissionLimits::default(),
                    100,
                )
                .unwrap();
            admissions.push(adm);
        }
        assert_eq!(fixture.health.account("a1").inflight(), 12);
        assert_eq!(fixture.health.account("a2").inflight(), 0);

        let ctx = context!(fixture, view, translation);
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut random = || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut idle_picks = 0usize;
        for _ in 0..2_000 {
            let planned = plan(&group, "glm-4.6", &ctx, None, &mut random).unwrap();
            if planned.layers[0].candidates[0].target.target.id == "idle" {
                idle_picks += 1;
            }
        }
        let idle_share = idle_picks as f64 / 2_000.0;
        // 同分下 busy 背 12 个超额并发 → damping = 1/(1+12/4) = 0.25 → idle 应拿走约 80%。
        assert!(
            idle_share > 0.72,
            "12 并发压身时同层空闲账号应拿走七成以上流量，实际 {:.1}%",
            idle_share * 100.0
        );
        drop(admissions);
    }

    fn backup_account(
        id: &str,
        multiplier: &str,
        protocol: Protocol,
        enabled: bool,
    ) -> Arc<Account> {
        let mut acc = (*account(id, multiplier, protocol, enabled)).clone();
        acc.is_backup = true;
        Arc::new(acc)
    }

    #[test]
    fn backup_account_never_enters_normal_layer_even_with_higher_priority_or_cheaper_multiplier() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        // 备用号优先级 100 且倍率 0.1，远优于正常号（优先级 0、倍率 0.8），
        // 但正常号可用时，备用号绝不进入正常层，也不污染正常池的最便宜倍率基准。
        let group = group_with(
            "1.0",
            vec![
                target(
                    "normal",
                    account("a1", "0.8", Protocol::OpenAiChat, true),
                    0,
                ),
                target(
                    "backup",
                    backup_account("a2", "0.1", Protocol::OpenAiChat, true),
                    100,
                ),
            ],
        );
        let planned = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();

        assert_eq!(planned.layers.len(), 2);
        assert!(!planned.layers[0].is_backup);
        assert_eq!(planned.layers[0].candidates.len(), 1);
        assert_eq!(planned.layers[0].candidates[0].target.target.id, "normal");
        assert!(planned.layers[1].is_backup);
        assert_eq!(planned.layers[1].candidates.len(), 1);
        assert_eq!(planned.layers[1].candidates[0].target.target.id, "backup");
        assert_eq!(planned.cheapest, Some(Multiplier::parse("0.8").unwrap()));
        assert_eq!(planned.dearest, Some(Multiplier::parse("0.8").unwrap()));
    }

    #[test]
    fn backup_account_takes_over_when_all_normal_accounts_are_unavailable_and_reverts_on_recovery()
    {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1.0",
            vec![
                target(
                    "normal",
                    account("a1", "0.5", Protocol::OpenAiChat, true),
                    50,
                ),
                target(
                    "backup",
                    backup_account("a2", "0.9", Protocol::OpenAiChat, true),
                    100,
                ),
            ],
        );

        // 打满 5 次连续故障让正常号进入冷却。
        for _ in 0..5 {
            let adm = fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a1",
                        key_id: None,
                        target_id: "normal",
                    },
                    health::AdmissionLimits::default(),
                    0,
                )
                .unwrap();
            adm.settle(health::Outcome::Fault, None);
        }

        // 所有正常号均不可用：直接切换到健康备用号，不把冷却中的正常号塞在前面。
        let during_outage = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(during_outage.layers.len(), 1);
        assert!(during_outage.layers[0].is_backup);
        assert_eq!(
            during_outage.layers[0].candidates[0].target.target.id,
            "backup"
        );
        assert!(!during_outage.layers[0].candidates[0].fallback_probe);

        // 正常号恢复后，立刻切回正常层，备用号恢复待命，且绑定在备用号上的粘性不再命中首层。
        fixture.health.clear_target_faults("normal");
        let after_recovery = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            Some("backup"),
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(after_recovery.layers.len(), 2);
        assert!(!after_recovery.layers[0].is_backup);
        assert_eq!(
            after_recovery.layers[0].candidates[0].target.target.id,
            "normal"
        );
        assert!(
            binding_target(&after_recovery, "backup", true).is_none(),
            "正常号恢复后，备用号上的粘性绑定必须失效并切回正常号"
        );
    }

    #[test]
    fn backup_account_exceeding_group_multiplier_limit_is_still_refused() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();

        // 正常号停用，备用号倍率 1.5 超过分组上限 1.0：仍绝对不允许调用。
        let group = group_with(
            "1.0",
            vec![
                target(
                    "normal",
                    account("a1", "0.5", Protocol::OpenAiChat, false),
                    50,
                ),
                target(
                    "backup",
                    backup_account("a2", "1.5", Protocol::OpenAiChat, true),
                    100,
                ),
            ],
        );
        let err = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::MultiplierExceeded);

        // 正常号冷却中，备用号倍率 1.5 超限：只能走正常号兜底试探，绝不能放行超倍率备用号。
        let group_cooling = group_with(
            "1.0",
            vec![
                target(
                    "normal",
                    account("a1", "0.5", Protocol::OpenAiChat, true),
                    50,
                ),
                target(
                    "backup",
                    backup_account("a2", "1.5", Protocol::OpenAiChat, true),
                    100,
                ),
            ],
        );
        for _ in 0..5 {
            let adm = fixture
                .health
                .try_admit(
                    health::Caller {
                        account_id: "a1",
                        key_id: None,
                        target_id: "normal",
                    },
                    health::AdmissionLimits::default(),
                    0,
                )
                .unwrap();
            adm.settle(health::Outcome::Fault, None);
        }
        let fallback_plan = plan(
            &group_cooling,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        let ids: Vec<_> = fallback_plan
            .attempts()
            .into_iter()
            .map(|c| c.target.target.id.as_str())
            .collect();
        assert_eq!(
            ids,
            vec!["normal"],
            "倍率超限的备用号绝不能进入任何候选或兜底列表"
        );
    }

    #[test]
    fn when_both_normal_and_backup_are_unhealthy_fallback_tries_normal_before_backup() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let group = group_with(
            "1.0",
            vec![
                target(
                    "normal",
                    account("a1", "0.5", Protocol::OpenAiChat, true),
                    0,
                ),
                target(
                    "backup",
                    backup_account("a2", "0.5", Protocol::OpenAiChat, true),
                    100,
                ),
            ],
        );
        for (acc, tgt) in [("a1", "normal"), ("a2", "backup")] {
            for _ in 0..5 {
                let adm = fixture
                    .health
                    .try_admit(
                        health::Caller {
                            account_id: acc,
                            key_id: None,
                            target_id: tgt,
                        },
                        health::AdmissionLimits::default(),
                        0,
                    )
                    .unwrap();
                adm.settle(health::Outcome::Fault, None);
            }
        }

        let planned = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(planned.layers.len(), 2);
        assert!(!planned.layers[0].is_backup);
        assert_eq!(planned.layers[0].candidates[0].target.target.id, "normal");
        assert!(planned.layers[0].candidates[0].fallback_probe);
        assert!(planned.layers[1].is_backup);
        assert_eq!(planned.layers[1].candidates[0].target.target.id, "backup");
        assert!(planned.layers[1].candidates[0].fallback_probe);
    }

    fn priced_target(
        id: &str,
        account: Arc<Account>,
        priority: i32,
        call_price: &str,
    ) -> Arc<TargetView> {
        Arc::new(TargetView {
            target: DispatchTarget {
                id: id.into(),
                logical_model_id: "m1".into(),
                account_id: account.id.clone(),
                upstream_model: "glm-4.6".into(),
                limits: Limits::default(),
                enabled: true,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            account,
            priority,
            upstream_call_price: Some(Multiplier::parse(call_price).unwrap()),
            manual_call_price: None,
            manual_token_prices: crate::multiplier::probe::ManualTokenPrices::default(),
            media_capabilities: None,
            upstream_price: crate::multiplier::probe::ModelPriceQuote::default(),
        })
    }

    #[test]
    fn per_call_lowest_price_first_orders_strictly_and_shuffles_ties() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let mut group = group_with(
            "2.0",
            vec![
                priced_target(
                    "expensive",
                    account("a1", "1.0", Protocol::OpenAiChat, true),
                    50,
                    "0.20",
                ),
                priced_target(
                    "cheap-a",
                    account("a2", "1.0", Protocol::OpenAiChat, true),
                    50,
                    "0.05",
                ),
                priced_target(
                    "cheap-b",
                    account("a3", "1.0", Protocol::OpenAiChat, true),
                    50,
                    "0.05",
                ),
            ],
        );
        group.group.per_call_lowest_price_first = true;

        let p1 = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.1),
        )
        .unwrap();
        let order1: Vec<_> = p1
            .attempts()
            .into_iter()
            .map(|c| c.target.target.id.as_str())
            .collect();
        assert_eq!(order1[2], "expensive", "高价目标必须排在最后: {order1:?}");

        let mut saw_a_first = false;
        let mut saw_b_first = false;
        for u in [0.05, 0.25, 0.55, 0.85, 0.99] {
            let p = plan(
                &group,
                "glm-4.6",
                &context!(fixture, view, translation),
                None,
                &mut fixed(u),
            )
            .unwrap();
            let first = p.attempts()[0].target.target.id.as_str();
            assert_ne!(first, "expensive");
            if first == "cheap-a" {
                saw_a_first = true;
            }
            if first == "cheap-b" {
                saw_b_first = true;
            }
        }
        assert!(saw_a_first && saw_b_first, "同价子桶应能均匀打散");
    }

    #[test]
    fn call_price_limit_blocks_targets_and_model_overrides_group() {
        let fixture = Fixture::new();
        let (view, _) = fixture.context();
        let translation = fixture.translation();
        let mut group = group_with(
            "2.0",
            vec![
                priced_target(
                    "cheap",
                    account("a1", "1.0", Protocol::OpenAiChat, true),
                    50,
                    "0.04",
                ),
                priced_target(
                    "mid",
                    account("a2", "1.0", Protocol::OpenAiChat, true),
                    50,
                    "0.08",
                ),
            ],
        );
        // 分组上限 0.05：仅 cheap 合格。
        group.group.call_price_limit = Some(Multiplier::parse("0.05").unwrap());
        let p_group = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        let ids_group: Vec<_> = p_group
            .attempts()
            .into_iter()
            .map(|c| c.target.target.id.as_str())
            .collect();
        assert_eq!(ids_group, vec!["cheap"]);

        // 模型上限覆盖放宽到 0.10：cheap 与 mid 都合格。
        let old = group.models.get("glm-4.6").unwrap();
        let mut model = old.model.clone();
        model.call_price_limit = Some(Multiplier::parse("0.10").unwrap());
        let loosened = LogicalModelView {
            model,
            targets: old.targets.clone(),
            exposed: old.exposed,
            aliases: old.aliases.clone(),
        };
        group.models.insert("glm-4.6".into(), Arc::new(loosened));
        let p_loosen = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap();
        assert_eq!(p_loosen.attempts().len(), 2);

        // 模型上限覆盖收紧到 0.02：全部被拦，返回 CallPriceExceeded。
        let old = group.models.get("glm-4.6").unwrap();
        let mut model = old.model.clone();
        model.call_price_limit = Some(Multiplier::parse("0.02").unwrap());
        let tightened = LogicalModelView {
            model,
            targets: old.targets.clone(),
            exposed: old.exposed,
            aliases: old.aliases.clone(),
        };
        group.models.insert("glm-4.6".into(), Arc::new(tightened));
        let err = plan(
            &group,
            "glm-4.6",
            &context!(fixture, view, translation),
            None,
            &mut fixed(0.5),
        )
        .unwrap_err();
        assert!(matches!(err.code, ErrorCode::MultiplierExceeded), "{err:?}");
        assert!(err.message.contains("有效按次价"), "{err:?}");
        assert!(
            err.filtered.iter().any(|f| f.label == "按次超限"),
            "{err:?}"
        );
    }
}
