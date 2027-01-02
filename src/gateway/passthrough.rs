//! 请求转发：端点选择、跨协议转换、故障切换与流式边界。
//!
//! 同协议时只改鉴权头、Base URL 和模型名，其余字节按原样送达，未知字段因此
//! 天然保留。上游没有匹配端点时才进入 [`crate::protocol`] 的中间格式转换，
//! 转换中丢弃的白名单能力会写进 `X-Akhub-Degraded` 与请求记录（§14.8）。
//!
//! 调度侧的三件事：按严格阶梯与层内评分排出尝试顺序、粘性命中时直接复用已
//! 绑定目标、以及**流式切换边界**——在只收到 HTTP 头、空白、注释、ping 或协议
//! 开始标记时仍可切换，一旦发出有语义的增量就禁止拼接第二个上游。

use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::StreamExt as _;
use serde_json::Value;

use crate::app::SharedState;
use crate::config::{GroupView, TargetView};
use crate::domain::{Multiplier, Protocol};
use crate::gateway::error::{ErrorCode, GatewayError};
use crate::gateway::{media, responses, settle, stream, translate};
use crate::health;
use crate::multiplier;
use crate::protocol::canonical::Effort;
use crate::protocol::degrade;
use crate::protocol::translate::Translation;
use crate::routing::{self, queue, score, sticky};
use crate::storage::store::{AttemptRecord, RequestRecord};
use crate::upstream::endpoints::{self, Choice};
use crate::upstream::evidence::EffortFacts;
use crate::upstream::{self, Endpoint};

/// 允许从上游回传给下游的响应头。其余一律丢弃，避免泄漏上游身份（§14.7）。
const FORWARDED_RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "retry-after",
    "x-ratelimit-limit-requests",
    "x-ratelimit-remaining-requests",
    "x-ratelimit-reset-requests",
    "x-ratelimit-limit-tokens",
    "x-ratelimit-remaining-tokens",
    "x-ratelimit-reset-tokens",
    "anthropic-ratelimit-requests-remaining",
    "anthropic-ratelimit-tokens-remaining",
];

/// 二进制 / 原始流式直通响应额外保留的实体与范围响应头。
const RAW_FORWARDED_RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "content-length",
    "content-disposition",
    "accept-ranges",
    "content-range",
    "etag",
    "last-modified",
    "cache-control",
    "retry-after",
    "x-ratelimit-limit-requests",
    "x-ratelimit-remaining-requests",
    "x-ratelimit-reset-requests",
    "x-ratelimit-limit-tokens",
    "x-ratelimit-remaining-tokens",
    "x-ratelimit-reset-tokens",
    "anthropic-ratelimit-requests-remaining",
    "anthropic-ratelimit-tokens-remaining",
];

/// 没有 tokenizer 时的保守 Token 估算：按字节数除以这个系数。
///
/// 英文大约 4 字节一个 token，中文 UTF-8 下大约 1.5。取 3 是偏保守的中间值：
/// 宁可高估把自己挡在限流外，也不要低估越过上游的 TPM（§17.2）。
const BYTES_PER_TOKEN: usize = 3;

/// 等待 RPM / TPM 窗口释放时的轮询间隔。
///
/// 并发名额有信号量可等，限流窗口只随时间推移释放，没有可等的信号。
const RATE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// 一个目标都不合格、但拦路的全是**冷却**时，愿意等它过去的上限（§13.6）。
///
/// 冷却从 5 秒起步、按级别指数增长；等 30 秒覆盖前几级，更长的冷却交给客户端
/// 按 `Retry-After` 重试。不能无限等：首字之前一个字节都不发，等太久会被
/// CDN 判成源站无响应（§13.4 修订）。
const RECOVERY_WAIT: Duration = Duration::from_secs(30);

/// 按上游的 `Retry-After` 等待时额外多等的余量，避免卡在冷却结束的临界点上。
const RETRY_AFTER_MARGIN: Duration = Duration::from_millis(100);

/// 同一个端点最多为"思考档位被上游拒绝"重发几次（§14.6）。
///
/// 6 次是这条阶梯的全部长度：从最低的 minimal 出发，逐档往上试到 max，最后
/// 再试一次"不指定"，正好 6 步。实际几乎走不满——循环真正的刹车是"这个形状
/// 本轮已经发过就不再发"，而试探结果会被记住，所以这条阶梯在
/// （账号，上游模型，档位）上**只会走一次**，之后直接跳到结论。
///
/// 有界是硬要求：没有界就是拿上游当重试靶子。
///
/// 走完仍被拒不再直接失败，而是交给外层换渠道（`AttemptFailure::EffortExhausted`）：
/// 上游那句 400 有可能来自中转站内部一条实现不同的渠道，换一个目标就不复现
/// （2026-10-15 现场）。
const MAX_EFFORT_RETRIES: u8 = 6;

/// 上游返回"无法归因的 400"时，最多再换几个目标重试（§13.7）。
///
/// 400 意味着上游在**开始生成之前**就拒了这次请求，一个 token 都没消耗——这是
/// 唯一一种"重试不花钱"的失败，所以值得换个渠道再试。现场常出现同一上游站下
/// 挂载多个账号、外加备用层兜底的配置：只给 2 次额外重试时，主层连续撞上 3 个
/// 同源或同类 400 就会提前放弃、触达不到异源或备用渠道。
///
/// 放宽到 4 次额外切换（首次 + 4 次重试 = 最多 5 个目标），配合优先跨站选择，
/// 既足以越过同站账号并触达异源/备用渠道，又仍严格受 `MAX_TARGET_ATTEMPTS` 与
/// 请求总超时约束，不至于把一份大请求在海量目标上反复重传。
const MAX_OPAQUE_REJECTION_RETRIES: u8 = 4;

/// 思考档位阶梯走完仍被上游拒绝时，最多再换几个目标重试（§14.6）。
const MAX_EFFORT_EXHAUSTED_RETRIES: u8 = 2;

/// 一次请求针对**同一个目标**最多换几把 Key（§4.2.1）。
///
/// 换 Key 属于 §13.1 的廉价失败（连凭据都没被接受），但它必须设上限：一个
/// 账号里 50 把 Key 全是坏的时候，一次下游请求会打出 50 次上游尝试。取 3 与
/// "三把坏 Key 就足够断定这个账号的凭据有问题"这个判断一致。
const MAX_KEY_SWITCHES_PER_TARGET: usize = 3;

/// 挑 Key 的结果（§4.2.1）。
///
/// **"忙"与"坏"必须分开**：所有 Key 都只是暂时限流/并发满时，这个候选应当进入
/// 排队等待，与账号层的 §13.6 完全一致；只有一把可用的 Key 都没有时才算这个
/// 候选不合格。
enum Picked {
    Ready(Arc<crate::credential::Credential>),
    /// 账号里所有 Key 都只是忙——等一会儿就有名额。
    Busy,
    /// 绑定/钉住的那把 Key 只是忙：应当**等它**，而不是换一把别的。
    ///
    /// 与 `Busy` 分开是必要的：`Busy` 表示"任意一把的名额都能唤醒我"，
    /// 而这里必须只等**这一把**——否则唤醒之后重新抽签会落到别的 Key 上，
    /// 上游按凭据隔离的前缀缓存照样被作废（§2.2 的不变量 B）。
    BoundBusy(Arc<crate::credential::Credential>),
    /// 账号一把能用的 Key 都没有。
    Unavailable(String),
}

/// 一次尝试的归属：正常结束，还是"这把 Key 不行、换一把再试"。
enum Attempted {
    /// 已经有最终结果（成功、终止性错误或可切换失败）。
    Done(Flow),
    /// 已按实际凭据结算，可以尝试同一账号内的其他可用凭据。
    CredentialFailed,
}

/// 上游的 403 响应体里有没有**明确说凭据本身不对**（§12.3）。
///
/// 上游对 403 的用法很杂：分组被停用/删除、站点权限不足、WAF 拦截、被封 IP，
/// 以及真正的"Key 无效"。只看状态码分不出这几种，稍不留神就把一把好 Key 判死。
/// 只有响应体自己说出 invalid / expired / unauthorized / 无效 这类词时，才认为
/// 它证明了凭据失效；其余 403 按**目标级权限问题**处理，只触发本次切换。
///
/// 判据故意保守：宁可把一次真的失效当成临时故障（下一轮换目标），也不要把
/// "分组被停用"这种一次性事件变成这把 Key 的永久硬停。
fn auth_proves_key_invalid(status: StatusCode, body: &[u8]) -> bool {
    if status != StatusCode::FORBIDDEN {
        // 401 是状态码本身就说明了问题，不看正文。
        return status == StatusCode::UNAUTHORIZED;
    }
    let text = String::from_utf8_lossy(body).to_ascii_lowercase();
    if text.is_empty() {
        // 空体的 403 什么都没证明。放行换目标，不做失效判定。
        return false;
    }
    // 地区限制（Gemini `USER_LOCATION_NOT_SUPPORTED`）属于目标区域限制，绝不能误杀健康 Key。
    if text.contains("user_location_not_supported") || text.contains("location is not supported") {
        return false;
    }
    const STRONG_HINTS: [&str; 13] = [
        "invalid api key",
        "invalid_api_key",
        "api_key_invalid",
        "api key not valid",
        "invalid key",
        "invalid token",
        "api key is invalid",
        "authentication_error",
        "key 无效",
        "无效的 key",
        "密钥无效",
        "凭据无效",
        "认证失败",
    ];
    if STRONG_HINTS.iter().any(|hint| text.contains(hint)) {
        return true;
    }
    // 仅含宽泛词 `unauthorized` 时，若正文点名了模型/分组/套餐权限，则按目标级权限拒绝处理，
    // 避免误杀整把健康 Key 的其它模型。
    if text.contains("unauthorized") {
        const SCOPED_WORDS: [&str; 7] =
            ["model", "group", "channel", "tier", "plan", "模型", "分组"];
        return !SCOPED_WORDS.iter().any(|word| text.contains(word));
    }
    false
}

const QUOTA_EXHAUSTED_CODES: [&str; 10] = [
    "insufficient_quota",
    "insufficient_balance",
    "insufficient_user_quota",
    "insufficient_credit",
    "insufficient_credits",
    "quota_exhausted",
    "billing_hard_limit_reached",
    "credit_balance_exhausted",
    "account_balance_exhausted",
    "out_of_credits",
];

/// 判据只作用于 `403` / `429`（`402` 已有独立的额度耗尽分支并保留其 `Retry-After`）。
/// 匹配前严格避开普通 RPM/TPM/并发限流文案，避免把瞬态限流误判成长冷却的欠费。
fn is_quota_or_balance_exhausted(status: StatusCode, body: &[u8]) -> bool {
    matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::FORBIDDEN
    ) && is_quota_or_balance_exhausted_body(body)
}

fn is_quota_or_balance_exhausted_body(body: &[u8]) -> bool {
    if body.is_empty() {
        return false;
    }
    if let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(body) {
        let root = parsed
            .as_array()
            .and_then(|arr| arr.first())
            .unwrap_or(&parsed);
        for path in [
            "/error/code",
            "/error/type",
            "/response/error/code",
            "/response/error/type",
            "/code",
            "/type",
        ] {
            if let Some(value) = root.pointer(path).and_then(serde_json::Value::as_str) {
                let lower = value.trim().to_ascii_lowercase();
                if QUOTA_EXHAUSTED_CODES.contains(&lower.as_str()) {
                    return true;
                }
            }
        }
        if let Some(message) = root
            .pointer("/response/error/message")
            .and_then(serde_json::Value::as_str)
        {
            return is_quota_or_balance_exhausted_text(message);
        }
    }
    if let Some(message) = upstream_error_message(body) {
        return is_quota_or_balance_exhausted_text(&message);
    }
    let Ok(raw) = std::str::from_utf8(body) else {
        return false;
    };
    let trimmed = raw.trim_start();
    if trimmed.starts_with('<') || trimmed.starts_with('{') || trimmed.starts_with('[') {
        return false;
    }
    is_quota_or_balance_exhausted_text(trimmed)
}

fn has_transient_rate_limit_hint(trimmed: &str, lower: &str) -> bool {
    const CHINESE_RATE_WORDS: [&str; 5] = ["每分钟", "每秒", "并发", "频率", "限流"];
    if CHINESE_RATE_WORDS.iter().any(|word| trimmed.contains(word)) {
        return true;
    }
    const ENGLISH_RATE_WORDS: [&str; 11] = [
        "per minute",
        "per second",
        "rpm",
        "tpm",
        "qps",
        "requests per",
        "tokens per",
        "rate limit",
        "concurrency",
        "concurrent",
        "too many requests",
    ];
    ENGLISH_RATE_WORDS.iter().any(|word| lower.contains(word))
}

fn is_quota_or_balance_exhausted_text(message: &str) -> bool {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return false;
    }
    const STRONG_CHINESE_HINTS: [&str; 4] = ["账户余额不足", "余额不足", "欠费", "余额已用完"];
    if STRONG_CHINESE_HINTS
        .iter()
        .any(|hint| trimmed.contains(hint))
    {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    const STRONG_PHRASES: [&str; 18] = [
        "insufficient account balance",
        "insufficient balance",
        "insufficient_quota",
        "insufficient user quota",
        "insufficient credit",
        "insufficient credits",
        "out of credits",
        "no credits remaining",
        "credit balance is too low",
        "credit balance has been exhausted",
        "credit balance exhausted",
        "exceeded your current quota",
        "billing hard limit",
        "hard limit has been reached",
        "account balance is insufficient",
        "balance is insufficient",
        "balance is too low",
        "zero balance",
    ];
    if STRONG_PHRASES.iter().any(|hint| lower.contains(hint)) {
        return true;
    }
    if has_transient_rate_limit_hint(trimmed, &lower) {
        return false;
    }
    const AMBIGUOUS_CHINESE_HINTS: [&str; 3] = ["额度不足", "额度耗尽", "额度已耗尽"];
    if AMBIGUOUS_CHINESE_HINTS
        .iter()
        .any(|hint| trimmed.contains(hint))
    {
        return true;
    }
    const AMBIGUOUS_PHRASES: [&str; 5] = [
        "insufficient quota",
        "not enough quota",
        "quota is not enough",
        "quota exhausted",
        "quota has been exhausted",
    ];
    AMBIGUOUS_PHRASES.iter().any(|hint| lower.contains(hint))
}

/// 上游用 401/403 拒绝一次凭据级的尝试时，这次失败该记成什么（§12.3）。
///
/// 判据只作用于这两个状态码：402/429 有自己的判定，且它们的 `Retry-After`
/// 正等着被消费，拿正文去改写只会把"额度耗尽"与"限流"降级成普通故障。
fn credential_outcome(
    status: StatusCode,
    retry_after: Option<Duration>,
    body: &[u8],
) -> health::Outcome {
    match retry_after {
        // 上游给了恢复时间，就是"过一会儿再来"而不是"这把 Key 废了"：
        // 按额度冷却处理，绝不做硬停。
        Some(wait) => health::Outcome::QuotaExhausted {
            retry_after: Some(wait),
        },
        // 没给恢复时间：正文明确点名凭据失效则记 KeyInvalid；其余 403（模型/分组权限
        // 拒绝、渠道封禁）记结构性目标故障，2 次连续触发长退避，阻断反复撞墙。
        None if auth_proves_key_invalid(status, body) => health::Outcome::KeyInvalid,
        None => health::Outcome::StructuralFault,
    }
}

/// 只用于尝试明细，不改变凭据、熔断和重试决策。上游可能在 message 中
/// 回显请求，所以只识别固定的结构化代码。缺失、未知或相互矛盾时不推断原因。
fn forbidden_outcome(payload: Option<&Value>) -> &'static str {
    let Some(value) = payload else {
        return "access_denied";
    };
    let root = match value.as_array() {
        Some(items) if items.len() == 1 => &items[0],
        Some(_) => return "access_denied",
        None => value,
    };
    let codes = [
        Some(root),
        root.get("error"),
        root.pointer("/response/error"),
    ]
    .into_iter()
    .flatten()
    .flat_map(|error| {
        [error.get("code"), error.get("type")]
            .into_iter()
            .flatten()
            .chain(
                error
                    .get("details")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item.get("reason")),
            )
    });
    let mut result = None;
    for code in codes
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|c| c.len() <= 64)
    {
        let category = match code.to_ascii_lowercase().as_str() {
            "group_deleted" | "group_disabled" | "group_not_allowed" => "group_denied",
            "model_not_allowed" | "model_access_denied" => "model_denied",
            "user_location_not_supported" => "region_denied",
            "api_key_invalid" | "invalid_api_key" | "api_key_expired" | "api_key_disabled" => {
                "credential_denied"
            }
            "rate_limit_exceeded" | "rate_limited" => "rate_limited",
            quota if QUOTA_EXHAUSTED_CODES.contains(&quota) => "quota_exhausted",
            _ => continue,
        };
        if result.is_some_and(|previous| previous != category) {
            return "access_denied";
        }
        result = Some(category);
    }
    result.unwrap_or("access_denied")
}

/// 需要原样（或流式改写 `model` 字段后）发送的 multipart 请求正文。
///
/// 复用 [`crate::gateway::multipart::MultipartBody`]：小体驻留内存，大体自动落临时文件，
/// 跨重试目标可重复构造流式 `reqwest::Body` 且不破坏二进制文件 part。
pub type RawBody = crate::gateway::multipart::MultipartBody;

/// 一次转发请求的全部输入。
///
/// 每个字段都**自持**（Arc 或拥有所有权）：首个语义内容之前要尽早把响应头
/// 交给下游，那段等待必须活在下游的响应体里，而响应体要求 'static——转发
/// 输入不能借用处理函数栈帧上的任何东西（§13.4 修订）。
pub struct Forward {
    pub state: SharedState,
    pub group: Arc<GroupView>,
    pub endpoint: Endpoint,
    pub request_id: String,
    pub downstream_headers: HeaderMap,
    /// 已解析的请求体。模型名会被逐目标改写。
    ///
    /// `Arc` 而不是裸 `Value`：流式请求的结算器要把它一直持有到流结束（可能
    /// 几分钟），而 Responses 的正文还要在结算时整份序列化。裸 `Value` 每多
    /// 一个持有人就多一份深拷贝——2026-11-13 的 OOM 就是用这种方式把几十 MB
    /// 的请求体放大成几百 MB。逐目标改写处用 `Arc::make_mut`，只在真有改写
    /// 时才复制。
    pub body: std::sync::Arc<serde_json::Value>,
    /// 可选的原始请求体（目前用于 multipart 图片编辑）。
    pub raw: Option<RawBody>,
    pub logical_model: String,
    pub request_bytes: usize,
    pub started_at: Instant,
    /// 请求进入网关时的 Unix 秒，用于请求记录按真实开始时间归档。
    pub started_unix: i64,
    /// 请求**进入网关那一刻**的配置版本（§24.1）。
    ///
    /// 必须在入口捕获，不能等到结算时再读 `config.current()`：一次请求可能跑
    /// 两百多秒，跨过任意多次配置变更。结算时读会让同一秒内并存的记录带着
    /// 两个不同版本号（现场 2026-10-25 09:15–09:18 的 v=2 与 v=3 交错），
    /// 那时"这条请求用的是哪份配置"就再也答不出来——而这个字段存在的全部
    /// 意义就是回答它。
    pub config_version: i64,
    /// Responses 状态链处理计划。所有入口都携带；非 Responses 入口它只是
    /// 没有引用与固定候选的空计划。
    pub chain: responses::ChainPlan,
}

/// 单次尝试的失败原因，决定是否继续尝试下一个目标（§13.2、§13.3）。
#[derive(Debug)]
/// 记录最后一次可原样交回上游说法的拒收原料。
///
/// 独立保存 `client_status` 与 `upstream_status`：SSE 提交前能力拒收会对客户端返回 400，
/// 但尝试明细与请求记录必须如实保留上游真实的 HTTP 状态（如 200）。
struct OpaqueRecord {
    code: ErrorCode,
    client_status: StatusCode,
    upstream_status: StatusCode,
    message: String,
    public: Option<crate::security::redact::PublicMessage>,
}

/// 由原始响应确认的目标故障。不能只凭状态码把参数错误算成服务故障。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetFault {
    ByStatus,
    Structural,
    ModelOutage,
}

struct MeteredFailure {
    error: GatewayError,
    upstream_status: Option<StatusCode>,
    usage_tokens: Option<u64>,
    usage_parts: (Option<u64>, Option<u64>),
    usage_detail: Option<stream::UsageBreakdown>,
}

enum AttemptFailure {
    /// 廉价失败：上游未开始生成，可以切换（§13.1）。
    Switchable {
        code: ErrorCode,
        message: String,
        upstream_status: Option<StatusCode>,
        /// 上游给出的恢复时间。粘性请求据此决定等待还是换号（§10.3）。
        retry_after: Option<Duration>,
        /// 上游的错误响应体（有上限）。403 的真假凭据失效判定要看它（§12.3）。
        upstream_body: Option<Vec<u8>>,
        fault: TargetFault,
        /// 响应正文明确证明当前 API Key 失效（如 Gemini 返回 HTTP 400 `API_KEY_INVALID` /
        /// `UNAUTHENTICATED`），应直接触发账号内换 Key 与 `KeyInvalid` 健康判定。
        key_invalid: bool,
        /// 响应正文明确证明上游账户余额或配额已耗尽（如 429/403 `Insufficient account balance`），
        /// 应按 `QuotaExhausted` 隔离凭据并走指数退避、立即切换其他 Key/渠道，而非按瞬态限流原地干等。
        quota_exhausted: bool,
    },
    /// 终止性错误不再投递。保留分类及上游实际状态，统一在结算时生成响应。
    Terminal {
        error: GatewayError,
        upstream_status: Option<StatusCode>,
    },
    /// 已接单或已发出的不可重放计费任务失败：不得换号或再次下单，但必须记为失败。
    AcceptedJob {
        error: GatewayError,
        upstream_status: Option<StatusCode>,
    },
    /// 非流式响应已报告实际用量或实质输出项但以失败结束：保留用量原路结算，禁止重复投递。
    MeteredFailure(Box<MeteredFailure>),
    /// 上游拒绝了自适应思考的档位，但形状是对的（§14.6）。
    ///
    /// 这是**同一个目标**上的一次廉价失败：上游没有开始生成，而我们知道该改成
    /// 什么——换一个这个账号能接受的档位再发一次，客户端不该为"这个中转站少
    /// 实现了两档"看见 400。
    ///
    /// 带原料而不是 `Response`：升无可升时这个变体被翻译成 `EffortExhausted`
    /// 交给外层换渠道，最终响应到那时才组装（与 `OpaqueRejection` 同理）。
    EffortRejected {
        rejected: crate::protocol::canonical::Effort,
        status: StatusCode,
        message: String,
        public: Option<crate::security::redact::PublicMessage>,
    },
    /// 本次请求可尝试其他端点。404/405 不证明整个账号缺少接口，
    /// 保留真实错误，转换不可行时仍能解释失败原因。
    EndpointRejected { status: StatusCode, body: Vec<u8> },
    /// 上游返回了一个**无法归因**的 400（§13.7）。
    ///
    /// 现场形态：`The request could not be processed. Please check the request
    /// parameters.`——它既没说是哪个参数，也没说是形状问题。这种 400 有两种
    /// 来源：客户端的请求真的有问题，或者上游此刻自己抽了。区分不了，但**代价
    /// 不对称**：400 意味着上游在开始生成之前就拒了，一个 token 都没消耗，
    /// 换一个渠道重试几乎免费；而直接把 400 透给客户端，真实故障就变成用户可见
    /// 的失败。所以换目标再试有限次，全都不行才把最后一次的原样报出去。
    ///
    /// 与 `Terminal` 的区别就在这里：`Terminal` 是"已经能归因到请求本身"
    /// （如 `prompt is too long`、`ReasoningEffort invalid`），换谁都是同样结果。
    ///
    /// 带原料而不是 `Response`：`Response` 的 body 不是 `Sync`，放进
    /// `AttemptFailure` 会让 `Walk` 失去 `Sync`，而后台任务要求它跨线程。
    OpaqueRejection {
        /// 发生拒绝时记录固定的分类，不再从截短的显示文案推断。
        outcome: &'static str,
        status: StatusCode,
        upstream_status: StatusCode,
        message: String,
        public: Option<crate::security::redact::PublicMessage>,
    },
    /// 上游的内容审核拒绝了这份输入（§13.3）。
    ///
    /// 现场形态（2026-10-23）：`Request was blocked by upstream content filtering`。
    /// 它与 `OpaqueRejection` 一样是"上游没开始生成就拒了"，但性质完全不同：
    /// 同一份请求在别的账号上**能过**（现场 8858B 的请求体在华强北kiro 被拦、
    /// 3 秒后在 supeai.cc-awsclaude 上 200）。
    ///
    /// 处置与其他可切换失败一致，只是**不计入目标故障**：账号没有被证明有问题，
    /// 只是它不肯处理这份输入，罚分会把一个好好的账号冷却掉。
    /// 另外要显式清掉粘性绑定——不换渠道的话下一跳还是它，同一段会话会被反复拒。
    ContentFiltered {
        status: StatusCode,
        message: String,
        public: Option<crate::security::redact::PublicMessage>,
    },
    /// 上游把这个会话钉在了别的渠道上，换账号可能就过（§13.3）。
    ///
    /// 与 `ContentFiltered` 同为"换渠道可能解决"的失败，处置相同：不计目标故障、
    /// 清掉粘性绑定、换一个目标重试。区别在换的**次数**——审核策略是确定的，
    /// 所以只换一次；渠道挂载关系是随机的（下一跳可能落回原渠道），可以多试几个。
    SessionUnroutable {
        status: StatusCode,
        message: String,
        public: Option<crate::security::redact::PublicMessage>,
    },
    /// 思考档位阶梯在本目标上走完仍被上游拒绝（§14.6）。
    ///
    /// 现场形态（2026-10-15）：同一个中转站在 `claude-opus-5-5` 这个模型名下接了
    /// 多条上游渠道，其中一条把 `thinking` 改写成旧的 `type:enabled` 形状——
    /// 无论 Akhub 发哪个档位、甚至完全不指定档位，它都回同一句
    /// `requires adaptive thinking`。这句话与请求本身无关，是那条渠道自己的问题。
    ///
    /// 处置与 `OpaqueRejection` 完全一致：上游没开始生成、没消耗 token，换一个
    /// 渠道再试几乎免费；全都不行才把上游那句原样报出去（§13.7）。
    EffortExhausted {
        status: StatusCode,
        message: String,
        public: Option<crate::security::redact::PublicMessage>,
    },
    /// 上游反向代理返回 HTTP 413（请求体已通过网关自身上限检查，说明只是该上游的
    /// 转发体量限制更窄，且未开始生成/未消耗 token）。不计目标健康故障，优先跨站
    /// 重试其他候选并清理粘性绑定；若全部候选仍返回 413，则以 `request_too_large` 返回。
    PayloadTooLarge {
        status: StatusCode,
        message: String,
        public: Option<crate::security::redact::PublicMessage>,
    },
}

impl AttemptFailure {
    fn switchable(code: ErrorCode, message: String) -> Self {
        Self::Switchable {
            code,
            message,
            upstream_status: None,
            retry_after: None,
            upstream_body: None,
            fault: TargetFault::ByStatus,
            key_invalid: false,
            quota_exhausted: false,
        }
    }

    fn with_status(self, status: StatusCode) -> Self {
        match self {
            Self::Switchable {
                code,
                message,
                retry_after,
                upstream_body,
                fault,
                key_invalid,
                quota_exhausted,
                ..
            } => Self::Switchable {
                code,
                upstream_body,
                message,
                upstream_status: Some(status),
                retry_after,
                fault,
                key_invalid,
                quota_exhausted,
            },
            terminal => terminal,
        }
    }
}

/// 一次请求的可观测统计，最终写进请求记录。
#[derive(Default)]
struct Telemetry {
    attempts: i64,
    queued: Duration,
    /// 为保住前缀缓存而等待的时长，与普通排队分开计（§6.6、§24.1）。
    sticky_wait: Option<Duration>,
    /// 这次粘性等待用到的缓存新鲜度系数（§10.3）。
    sticky_freshness: Option<f64>,
    /// 这次命中的粘性键来自哪一级（§24.1）。硬粘性、软亲和与守门放行在请求
    /// 记录里只差这一个字段，没有它就无法按级统计守门放行的比例。
    sticky_origin: Option<&'static str>,
    sticky_hit: bool,
    /// 绑定里的目标是不是**真的被这次请求用上了**（§24.1）。
    ///
    /// `sticky_hit` 只说明"找到了一条绑定"，在软亲和路径下它会在**重新抽签之前**
    /// 就置位——所以它长期高估粘性：现场（AwsClaude / opus-5-5）`sticky_hit` 看着
    /// 有 82.8%，实测相邻请求却有 35% 换了账号。两个字段合起来才回答得了
    /// "到底粘住了没有"：`hit=true, kept=false` 就是"有绑定但被抽签抽走了"。
    sticky_kept: Option<bool>,
    cheapest: Option<Multiplier>,
    dearest: Option<Multiplier>,
    effective: Option<Multiplier>,
    cheapest_call_price: Option<Multiplier>,
    dearest_call_price: Option<Multiplier>,
    effective_call_price: Option<Multiplier>,
    /// 实际使用的上游端点。
    endpoint: Option<Endpoint>,
    /// 本次为了完成请求丢弃的白名单能力（§14.8）。
    degraded: Vec<String>,
    /// 倍率来源：`auto` / `manual`（§24.1）。
    multiplier_source: Option<&'static str>,
    /// 候选过滤原因摘要（§24.1）。
    filter_summary: Option<String>,
    /// 候选过滤原因的**具体**说明（§24.1）：哪个账号、哪项能力、哪个端点。
    filter_details: Option<String>,
    /// 最终选中的层；粘性命中时是绑定目标所在的层（§24.1）。
    selected_layer: Option<i64>,
    /// 这次实际发出去的思考档位；成功后用它记下"这一档在这个账号上可用"（§14.6）。
    sent_effort: Option<crate::protocol::canonical::Effort>,
    /// 这一次尝试真正从上游拿到的状态码（§6.6）。网关自己判定的失败保持 None。
    upstream_status: Option<StatusCode>,
    /// 这一次尝试实际发出去的思考档位（`None` = 不指定）（§14.6）。
    ///
    /// 与 `sent_effort` 分开：那个字段是"最后一次发出去的是什么"，成功后拿它
    /// 记"这一档可用"；这个字段跟着尝试明细走，重发的那几跳各记各的。
    attempt_effort: Option<Effort>,
    /// 因为"上游不接受这个思考档位"而在**同一个目标上**重发了几次（§14.6）。
    ///
    /// `attempts` 数的是目标个数，数不到同一目标内的重发：现场一次请求打了
    /// 4 次上游，记录里却是 `attempts=1`。重发不是免费的——每一次都是一轮完整
    /// 的上游往返延迟。
    effort_retries: i64,
    /// 本次请求实际使用的 Key 的内部 ID 与标签（§4.2.1）。
    ///
    /// **只记 ID 与标签，绝不记凭据本身**：请求记录要能回答"这次走的哪把
    /// Key"，但它是给人看的诊断信息，不是密钥仓库（§23.4、§24.1）。
    key_id: Option<String>,
    key_label: Option<String>,
}

/// 一次请求在候选之间游走时的全部可变状态。
struct Walk<'a> {
    /// 本次请求对应的逻辑模型和上游模型，写入记录与诊断。
    forward: &'a Forward,
    /// 本次请求解析出的按次/视频分辨率档位提示（供复核与结算复用）。
    pricing_hint: crate::downstream::RequestPricingHint,
    /// 三个协议的转换缓存。同协议目标不碰它（§14.1）。
    translation: &'a Translation<'a>,
    telemetry: Telemetry,
    streaming: bool,
    estimated_tokens: u64,
    deadline: Instant,
    /// 队列等待的截止时刻：分组配置的"最长等待"与请求总超时取更早者（§6.3）。
    queue_deadline: Instant,
    now_unix: i64,
    /// 已经真正发过请求的（目标, 凭据）。同一个目标可以换 Key 重试，但同一对
    /// 组合只发一次（§4.2.1、§13.1）。
    attempted: Vec<AttemptedKey>,
    /// 最后一次可切换失败，用来在候选耗尽时决定错误码。
    last: Option<(ErrorCode, String)>,
    last_public: Option<crate::security::redact::PublicMessage>,
    /// 最后一次失败附带的 `Retry-After` 原文（秒），粘性路径据此决定是否
    /// 原地等待（§10.3）。
    ///
    /// 存原文而不是解析结果：换 Key 重试时要用**同一份**上游恢复时间给额度熔断
    /// 定时，而 `Duration` 在解析失败时与"没有恢复时间"无法区分。
    last_retry_after: Option<Duration>,
    /// 本次尚未投递时，已跳过的路由中最早恢复试探的时刻。其他候选可能还要排队。
    deferred_probe: Option<(tokio::time::Instant, health::ProbeDelay)>,
    /// 已经为"不归因的 400"换过几个目标（§13.7）。
    opaque_rejection_retries: u8,
    /// 本次请求已返回"无法归因的 400"的上游站点（`host:port` 归一化键）。
    ///
    /// 同一个上游站下可能挂着多个分组/特惠账号，它们共用一套网关与校验逻辑：
    /// 一家回无法归因的 400，同站兄弟号大概率也会回同一句。换渠道时优先挑
    /// 未在这个集合里的异源站点，只有异源都试过或不可用时再回退试同站兄弟号。
    opaque_rejected_hosts: std::collections::HashSet<String>,
    /// 内容审核拒绝过之后，是否已经换过渠道。
    ///
    /// 与 `opaque_rejection_retries` 分开计：两者的上游代价一样（都没开始生成），
    /// 但审核拒绝是**确定会复现**的（同一份输入、同一套策略），所以只换一次渠道
    /// 探一下别的账号，不在这条路上多花请求体；合成一个预算则会让它挤掉
    /// "无法归因的 400"的名额。
    content_filtered: bool,
    /// 思考档位阶梯走完仍被拒后，已经换过几个目标（§14.6）。
    ///
    /// 与 `opaque_rejection_retries` 分开计：两者的上游代价一样（都没开始生成），
    /// 但合成一个预算会让"档位被拒"和"无法归因的 400"互相挤掉名额。
    effort_exhausted_retries: u8,
    /// 最后一次内容审核拒绝的原料：(状态码, 上游原文, 已脱敏的公开说法)。
    ///
    /// 与 `last_opaque` 分开存：候选全部用尽时两句话要分别报出去，混在一起会
    /// 把"内容被拦"说成"请求无法处理"，用户就不知道该改哪一边。
    last_filtered: Option<(
        StatusCode,
        String,
        Option<crate::security::redact::PublicMessage>,
    )>,
    /// 最后一次"不归因的 400"的原料：(状态码, 上游原文, 已脱敏的公开说法)。
    ///
    /// 存原料而不是 `Response`：`Response` 的 body 不是 `Sync`，放进 `Walk`
    /// 会让整个结构失去 `Sync`，而后台任务要求它跨线程（§13.7）。
    /// 候选全部用尽时用这三样重建响应——上游那句才是真实原因，比网关自己拼一句
    /// "目标都失败了"有用得多。
    last_opaque: Option<OpaqueRecord>,
    /// 本次调用已经被明确拒绝的（账号、凭据）。别名指向不同目标时也不重复提交。
    rejected_keys: Vec<(String, String)>,
    /// 本次请求内因普通 `429` 被临时排除的（账号、凭据）。
    /// 与 `rejected_keys` 分开记录：内层换 Key 时跳过它们，但在粘性等待 `Retry-After`
    /// 结束后 `forget_attempt` 会清掉对应账号的记录，使已恢复的原 Key 可以被再次选中。
    rate_limited_keys: Vec<(String, String)>,
    /// 本次请求最终的 (输入, 输出) Token，成功时写入（§6.6）。
    usage_parts: (Option<u64>, Option<u64>),
    /// 非流式成功时拿到的完整 Token 细分（§11.6）。
    usage_detail: Option<stream::UsageBreakdown>,
    /// 每次上游尝试的明细，随请求记录一起落库（§6.6）。
    attempt_log: Vec<AttemptRecord>,
    /// 弱身份（稳定前缀）软亲和所偏好的**凭据摘要**（§10.1 修订）。
    ///
    /// 软亲和偏的是"那把 Key"，不是"那个目标"：上游的前缀缓存按凭据隔离，
    /// 保住 Key 才是保住缓存。目标会不会变由层内抽签决定——某个账号变慢时，
    /// 评分把它的权重压下去，流量才真的走得掉。
    soft_affinity: Option<String>,
    /// 资源强钉（`input_file_id` / `cachedContent`）绑定的原凭据摘要：
    /// 重试时严格禁止切换到同账号的其他 Key。
    pinned_key_digest: Option<String>,
    /// 这次请求命中的绑定指向哪个目标（§24.1）。
    ///
    /// 用来回答"绑定目标有没有真的被用上"——与 `soft_affinity`（偏的是 Key）
    /// 分开：目标是抽签决定的，Key 是绑定保住的，两者不是同一件事。
    bound_target_id: Option<String>,
    /// 会话键（第 4 级）对应的"同一项目"前缀键：会话键成功时一并绑定，
    /// 下一条新会话没有自己的绑定时，靠它软亲和到项目常用的账号上。
    project_key: Option<sticky::Key>,
    /// 最近一次发起上游尝试的目标，供候选耗尽、客户端提前断开时归因。
    active_target: Option<Arc<TargetView>>,
    /// 是否已经落盘（或已移交 `settle::settle_stream` 负责落盘）；未置位而 Drop 说明
    /// 客户端在首个语义内容到达前断开，需要补记 `client_gone`。
    recorded: std::sync::atomic::AtomicBool,
}

impl Drop for Walk<'_> {
    fn drop(&mut self) {
        if self
            .recorded
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        let mut record = self.record_for(None, StatusCode::OK, None, None);
        if let Some(target) = &self.active_target {
            record.target_id = Some(target.target.id.clone());
            record.account_id = Some(target.account.id.clone());
            record.upstream_model = Some(target.target.upstream_model.clone());
        }
        record.error_code = Some(crate::gateway::error::CLIENT_GONE.to_string());
        record.first_token_ms = None;
        self.forward.state.recorder.record(record);
    }
}

/// 一次请求里"用过哪把 Key"的记录（§4.2.1）。
type AttemptedKey = (String, Option<String>);

/// 一次尝试要发出的东西：端点、已改写模型名的请求体与降级记录。
struct Prepared {
    endpoint: Endpoint,
    body: serde_json::Value,
    /// multipart 请求体的模型改写指令：
    /// - `None`：走普通 JSON 序列化路径；
    /// - `Some(Some(model))`：流式改写 multipart 内全部非文件 `model` 字段；
    /// - `Some(None)`：原样流式发送 multipart 正文（无 `model` part 或模型无关接口）。
    multipart_model: Option<Option<String>>,
    /// 跨协议媒体适配器构造的合成 multipart 正文（如 Ark → OpenAI Videos 携带参考图）。
    adapted_multipart: Option<(HeaderValue, Vec<u8>)>,
    /// 若本次尝试经由跨协议媒体适配器，标明适配器类型。
    media_adapter: Option<endpoints::MediaAdapter>,
    /// 跨协议视频适配时待落库的资源定位元数据。
    video_meta: Option<media::VideoResourceMeta>,
    degraded: Vec<String>,
}

/// 强绑定的目标不在计划的最高层里、但只是"忙"时，返回这一轮要等多久。
///
/// "忙"指 429 + `Retry-After` 的冷却或半开名额被占（§10.2"忙不属于失效"）。
/// 只在三个条件同时成立时等待，否则返回 `None` 走原逻辑（清绑定、重新抽签）：
///
/// * 目标的优先级不低于当前最高合格层——粘性绝不跨层（§9.5）；
/// * 剩余冷却在这次请求的粘性等待预算之内；
/// * 截止时间之前还等得起。
fn sticky_busy_wait(
    forward: &Forward,
    plan: &routing::Plan,
    target_id: &str,
    budget: Duration,
    started: Instant,
) -> Option<Duration> {
    if routing::binding_target(plan, target_id, true).is_some() {
        return None;
    }
    let target = forward
        .group
        .find_model(&forward.logical_model)?
        .targets
        .iter()
        .find(|target| target.target.id == target_id)?;
    if plan.layers.first().is_some_and(|layer| {
        // 备用账号永远低于任何正常账号，不论 default_priority 数值高低；
        // 正常号恢复后必须立刻切回，绝不继续等待备用号。
        (target.account.is_backup && !layer.is_backup)
            || (target.account.is_backup == layer.is_backup && target.priority < layer.priority)
    }) {
        return None;
    }
    let remaining = forward
        .state
        .runtime
        .health
        .target(target_id)
        .sticky_busy_wait(tokio::time::Instant::now())?;
    let left = budget.saturating_sub(started.elapsed());
    // 半开被占时没有确切时长，按限流同样的短间隔轮询试运行的结果。
    let wait = if remaining.is_zero() {
        RATE_POLL_INTERVAL.min(left)
    } else {
        remaining + RETRY_AFTER_MARGIN
    };
    (!left.is_zero() && wait <= left).then_some(wait)
}

/// 三级门限：账号总额度 → Key 覆盖 → 目标覆盖（§4.2.1）。
fn admission_limits(
    candidate: &routing::Candidate,
    credential: Option<&Arc<crate::credential::Credential>>,
) -> health::AdmissionLimits {
    health::AdmissionLimits {
        account: candidate.target.account.limits,
        key: credential.map(|key| key.limits).unwrap_or_default(),
        target: candidate.target.target.limits,
    }
}

/// 这次尝试的发起者：账号 + 具体 Key + 目标。
///
/// `key_id` 填凭据摘要：动态状态表按"账号 + 摘要"归类，换标签或重新粘贴
/// 同一把 Key 都不会丢掉熔断与额度状态（§4.2.1）。
fn admission_caller<'a>(
    candidate: &'a routing::Candidate,
    credential: Option<&'a Arc<crate::credential::Credential>>,
) -> health::Caller<'a> {
    health::Caller {
        account_id: &candidate.target.account.id,
        key_id: credential.map(|key| key.credential_digest.as_str()),
        target_id: &candidate.target.target.id,
    }
}

/// 一段游走的结果。
enum Flow {
    /// 已经拿到可以直接返回的响应（成功、终止性错误或网关错误）。
    Done(Response),
    /// 这一段没有结果，继续下一段。
    Continue,
    /// 等待预算耗尽。粘性路径据此降级，层路径据此报 `queue_timeout`。
    Exhausted,
    /// 分组排队总容量已满。
    QueueFull,
}

/// 按严格阶梯依次尝试候选目标，返回第一个成功的上游响应。
pub async fn forward(forward: Forward) -> Response {
    // 网关托管后台任务：满足条件时登记任务并立刻返回任务对象，真正的执行在
    // 后台跑（计划 §29.1）。不满足条件就照常走同步转发。
    if let Some(response) = crate::gateway::background::maybe_start_managed(&forward).await {
        return response;
    }
    forward_no_managed(forward).await
}

/// 不走托管分流的转发入口。
///
/// 托管任务内部调用它：任务执行时已经去掉 `background`，再进一次分流既没有
/// 意义，也会让 `Send` 推断形成环（`forward` → 托管 → spawn(`execute`) →
/// `forward` → …）。类型上把这条回路切断，编译器才能证明 future 是 `Send`。
pub async fn forward_no_managed(forward: Forward) -> Response {
    let spec = forward.endpoint.spec();
    let streaming = spec.is_streaming_by_action
        || forward
            .body
            .get("stream")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        || forward
            .raw
            .as_ref()
            .is_some_and(|raw| raw.summary.streaming);
    let now_unix = crate::storage::now_unix();
    let multipliers = forward.state.runtime.multipliers.view();
    let settings = forward.state.settings.get();
    let protocol = forward.endpoint.protocol();
    let request_id = forward.request_id.clone();
    // Gemini `streamGenerateContent` 未带 `alt=sse` 时返回分块 JSON 数组而非 SSE，
    // 绝不可套用 SSE 早提交注释帧，否则会直接破坏 JSON 数组结构。
    let is_gemini_non_sse_stream = forward.endpoint == Endpoint::GeminiStreamGenerateContent
        && !query_is_alt_sse(forward.chain.meta.raw_query.as_deref());
    // 早提交只在"下游要流式、端点真的产 SSE 流"时成立：非流式、非 SSE 流以及
    // 辅助端点（计数、状态链、图片/视频/音频）不适用 SSE 保活。
    let early = streaming
        && !is_gemini_non_sse_stream
        && (Endpoint::INFERENCE.contains(&forward.endpoint)
            || forward.endpoint == Endpoint::GeminiStreamGenerateContent);

    // 状态链带可重放正文时，资格过滤与转换都按**合并体**算：引用不在里面，
    // 跨协议目标因此保持合格（§15.2）。合并体不存在时按原始请求体。
    let walk = forward_inner(forward, streaming, now_unix, multipliers);
    if !early {
        return walk.await;
    }

    // 首个语义内容之前，源站本来一个字节都不发：这在 CDN 眼里就是"源站没响应"。
    // 上游连**响应头**都憋着的时候（现场 opus-5-5 单次 122.7 秒），光靠"拿到
    // 响应头之后再发心跳"救不了——CDN 早就在 120 秒那里判了 524（§13.4 修订）。
    // 所以宽限期内等不到上游响应，就先把响应头交出去、用 SSE 注释帧保活，
    // 由响应体继续等这一次转发的结果。
    let mut walk = Box::pin(walk);
    let budget = settings.first_content_grace.min(PRE_COMMIT_GRACE_CAP);
    match tokio::time::timeout(budget, walk.as_mut()).await {
        Ok(response) => response,
        Err(_) => early_stream_response(protocol, &request_id, walk, settings.keep_alive_interval),
    }
}

/// 早提交宽限的上限。
///
/// 唯一的目的是**别越过最窄那层 CDN 的源站响应超时**：Cloudflare 是 120 秒
/// （现场实测 129.9 秒回 524），EdgeOne 更耐等但长挂连接会放大 522。设置项
/// `first_content_grace` 允许配到 300 秒（它对"上游响应头之后"那段等待也是
/// 同一个旋钮），所以在这里夹一层，免得有人为了多留切换机会把 CDN 忘掉。
const PRE_COMMIT_GRACE_CAP: Duration = Duration::from_secs(90);

/// 单个网关错误体最多读多少字节来转成流内错误帧。
const MAX_EARLY_ERROR_BODY: usize = 64 * 1024;

/// 首个语义内容之前，把响应头提前交给下游，并持续发 SSE 注释帧保活。
///
/// 与 [`stream::keep_alive_until_ready`] 是同一套机制，区别只在接线位置：那里
/// 接的是"上游响应头已到、还在等首个语义事件"的等待，这里接的是**连响应头
/// 都还没到**的等待。上游在交出响应头之前沉默多久，源站就沉默多久。
///
/// 代价与 §13.4 的既有取舍一致：响应头一旦发出，这次请求的 HTTP 状态码就定了。
/// 之后的失败只能按下游协议包成流内错误帧（客户端看到 200 + `event: error`），
/// 成功则照常接上真正的响应体。多目标切换本身**不受影响**：它继续在响应体里跑。
fn early_stream_response<F>(
    protocol: Protocol,
    request_id: &str,
    mut walk: std::pin::Pin<Box<F>>,
    interval: Duration,
) -> Response
where
    F: std::future::Future<Output = Response> + Send + 'static,
{
    let owned_request_id = request_id.to_owned();
    let clock = stream::first_content_clock();
    let ready = async move {
        let response = walk.as_mut().await;
        if response.status().is_success() && is_event_stream(&response) {
            return Ok((response.into_body(), true));
        }
        Err(early_error_frame(response, protocol, &owned_request_id).await)
    };
    let body = stream::keep_alive_until_ready(ready, interval, clock, Duration::ZERO);
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        // 老 nginx 默认会缓冲这个响应；显式关掉，让注释帧立刻出去。
        .header("x-accel-buffering", "no")
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
    if let Ok(value) = axum::http::HeaderValue::try_from(request_id) {
        response.headers_mut().insert("x-akhub-request-id", value);
    }
    response
}

/// 上游这一轮回的是不是 SSE。
fn is_event_stream(response: &Response) -> bool {
    response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .trim_start()
                .get(.."text/event-stream".len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("text/event-stream"))
        })
}

/// 已经把 200 交出去的失败：按下游协议包成流内错误帧。
///
/// 优先原样转发网关错误体的 JSON——它本来就按下游协议构造（§18.2），客户端
/// 认得出里面的 `error.type` 与错误码；读不出合法 JSON 时按状态码退回一条
/// 通用错误帧，绝不把空包或 HTML 塞进流里。
async fn early_error_frame(
    response: Response,
    protocol: Protocol,
    request_id: &str,
) -> axum::body::Bytes {
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), MAX_EARLY_ERROR_BODY)
        .await
        .unwrap_or_default();
    let payload = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .filter(|value| value.get("error").is_some_and(|error| !error.is_null()));
    match payload {
        Some(value) => sse_error_frame(protocol, &value.to_string()),
        None => {
            crate::protocol::stream_error(protocol, early_error_code(status), "", Some(request_id))
        }
    }
}

/// 错误帧的 SSE 外形：三个协议共用同一写法，只有事件名不同。
///
/// Anthropic 与 Responses 都用 event: error，Chat 没有事件名（§18.2）。
fn sse_error_frame(protocol: Protocol, payload: &str) -> axum::body::Bytes {
    let event = match protocol {
        Protocol::AnthropicMessages | Protocol::OpenAiResponses => Some("error"),
        Protocol::OpenAiChat | Protocol::Gemini => None,
    };
    crate::protocol::sse::format_frame(event, payload)
}

/// 没有可转发的错误体时按 HTTP 状态码归类，让客户端的重试行为正确（§18.3）。
fn early_error_code(status: StatusCode) -> ErrorCode {
    match status {
        StatusCode::TOO_MANY_REQUESTS => ErrorCode::RateLimited,
        StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => ErrorCode::UpstreamTimeout,
        StatusCode::BAD_REQUEST => ErrorCode::UnsupportedParameter,
        _ => ErrorCode::UpstreamProtocolError,
    }
}

async fn forward_inner(
    mut forward: Forward,
    streaming: bool,
    mut now_unix: i64,
    mut multipliers: multiplier::View,
) -> Response {
    // 中间格式最多解析一次、每个目标协议最多发射一次（§19.4）。
    let translation = Translation::new(
        forward.endpoint.protocol(),
        forward.chain.body_for_translation(&forward.body),
    );
    // 凭据快照在整次请求内保持不变；仅在下方按需补价重载新配置时，通过
    // `load_consistent_group_and_credentials` 与 `forward.group` 原子成对更新（§4.2.1 的不变量 A）。
    let mut credentials: Arc<crate::credential::CredentialPool> =
        Arc::clone(&*forward.state.runtime.credentials.current());
    let mut downstream = forward.state.runtime.downstream.view();
    let pricing_hint = crate::downstream::RequestPricingHint::from_request_body(&forward.body);

    let deadline = forward.started_at + forward.state.settings.get().request_timeout;
    let queue_deadline = match forward.group.group.max_wait_secs {
        // 0 = 跟随请求总超时。
        0 => deadline,
        secs => deadline.min(forward.started_at + Duration::from_secs(u64::from(secs))),
    };

    // 真实调用命中缺价（下游广场未收录该模型或上游账号缺失基准价）时，立即按需触发
    // 单飞合并的下游/上游价格同步并重载最新配置与下游快照，而不是直接默认拒绝。
    // 等待期间挂上前置 `client_gone` 记录守卫，确保客户端提前断开时不漏记请求。
    if !forward.chain.meta.model_less
        && forward.chain.meta.resource_pin.is_none()
        && forward.group.group.enforce_downstream_price
        && downstream.snapshot().enabled
    {
        let mut pre_walk_guard = PreWalkRecordGuard {
            state: Arc::clone(&forward.state),
            request_id: forward.request_id.clone(),
            started_unix: forward.started_unix,
            started_at: forward.started_at,
            protocol: forward.endpoint.protocol(),
            streaming,
            group_id: forward.group.group.id.clone(),
            logical_model: forward.logical_model.clone(),
            request_bytes: forward.request_bytes as i64,
            config_version: forward.config_version,
            armed: true,
        };
        sync_missing_prices_for_call(
            &forward.state,
            &mut forward.group,
            &forward.logical_model,
            forward.endpoint,
            forward.request_bytes,
            &translation,
            &pricing_hint,
            &mut credentials,
            &mut downstream,
            &mut multipliers,
            &mut now_unix,
            streaming,
            queue_deadline,
        )
        .await;
        pre_walk_guard.disarm();
    }

    let context = routing::Context {
        health: &forward.state.runtime.health,
        perf: &forward.state.runtime.perf,
        multipliers: &multipliers,
        downstream: Some(&downstream),
        logical_model: (!forward.chain.meta.model_less && !forward.logical_model.is_empty())
            .then_some(forward.logical_model.as_str()),
        pricing_hint: Some(&pricing_hint),
        credentials: &credentials,
        evidence: &forward.state.runtime.evidence,
        translation: &translation,
        endpoint: forward.endpoint,
        allow_degrade: forward.group.group.allow_degrade,
        protocol: forward.endpoint.protocol(),
        streaming,
        now_unix,
        now: Instant::now(),
        // 粘性绑定的凭据在下面查到之后才知道；计划本身不需要它。
        bound_credential: None,
        // 请求体大小参与软亲和的留存率：请求越大，换号重建缓存越贵（§10.3）。
        request_bytes: forward.request_bytes,
    };
    let mut walk = Walk {
        forward: &forward,
        pricing_hint: pricing_hint.clone(),
        translation: &translation,
        telemetry: Telemetry::default(),
        streaming,
        estimated_tokens: estimate_tokens(
            forward.endpoint,
            forward.request_bytes,
            &forward.body,
            forward.raw.as_ref(),
        ),
        deadline,
        queue_deadline,
        now_unix,
        attempted: Vec::new(),
        last: None,
        last_public: None,
        last_retry_after: None,
        deferred_probe: None,
        opaque_rejection_retries: 0,
        opaque_rejected_hosts: std::collections::HashSet::new(),
        content_filtered: false,
        effort_exhausted_retries: 0,
        last_opaque: None,
        last_filtered: None,
        rejected_keys: Vec::new(),
        rate_limited_keys: Vec::new(),
        usage_parts: (None, None),
        usage_detail: None,
        attempt_log: Vec::new(),
        // 软亲和偏好哪把 Key 由绑定决定，填充在下面（弱身份才有）。
        soft_affinity: None,
        pinned_key_digest: forward
            .chain
            .meta
            .resource_pin
            .as_ref()
            .and_then(|pin| pin.key_digest.clone()),
        // 绑定指向哪个目标同样在下面填充，用于判断"到底粘住了没有"（§24.1）。
        bound_target_id: None,
        project_key: None,
        active_target: None,
        recorded: std::sync::atomic::AtomicBool::new(false),
    };

    // 资源强钉（如 `POST /v1/batches` 通过 `input_file_id` 定位到原文件上传账号与原凭据）：
    // 绝不漂移到其它账号，避免将资源 ID 泄漏给无关上游。
    if let Some(pin) = forward.chain.meta.resource_pin.clone() {
        let candidate = match resolve_pinned_resource_candidate(&forward, &context, &pin) {
            Ok(candidate) => candidate,
            Err((code, message)) => return walk.fail(code, message),
        };
        walk.telemetry.selected_layer = Some(i64::from(candidate.target.priority));
        walk.telemetry.multiplier_source = Some(candidate.target.account.multiplier_mode.as_str());
        let budget = walk
            .queue_deadline
            .saturating_duration_since(Instant::now());
        return match walk
            .wait_and_run(
                &[&candidate],
                budget,
                &None,
                true,
                pin.key_digest.as_deref(),
                None,
            )
            .await
        {
            Flow::Done(response) => response,
            Flow::QueueFull => walk.queue_full(),
            Flow::Exhausted => walk.fail(ErrorCode::QueueTimeout, "等待原资源账号可用超时".into()),
            Flow::Continue => {
                let (code, message) = walk.last.clone().unwrap_or((
                    ErrorCode::UpstreamExhausted,
                    "资源所属账号当前不可用".into(),
                ));
                walk.fail(code, message)
            }
        };
    }

    // 粘性键必须在**抽签之前**推导出来：弱身份（稳定前缀）的绑定要作为抽签的
    // 权重倾斜参与，而不是事后短路（§10.1 修订）。
    let sticky_key = if forward.chain.meta.model_less {
        None
    } else {
        sticky::derive(
            &forward.state.key_digest,
            &forward.group.group.id,
            &forward.logical_model,
            &forward.downstream_headers,
            &forward.body,
        )
    };
    // 绑定是"软"还是"硬"，取决于粘性键的来源：
    //
    // * **强身份**（1/2/3 级：响应链、显式会话头、prompt_cache_key）：客户端
    //   已经说明这是"同一件事的延续"，换号会真的打断它，必须钉死。
    // * **弱身份**（4 级：稳定前缀摘要）：它只是"同一个 agent 项目"。被同一套
    //   system prompt 与工具定义命中的**所有**会话都落在一个键上，把这种键硬
    //   钉在一个账号上就等于"一个项目 = 一个上游账号"，永远没有第二次抽签的
    //   机会——现场（gpt-boom / gpt-5.6-sol，259 条请求）正是如此：265 次粘性
    //   命中把首次抽签的结果整整固化了一天，评分与速度怎么变都没用。
    //
    // 弱绑定改为**软亲和**：只把绑定目标在层内抽签里的权重放大若干倍，不再
    // 短路抽签。这既保住"同一个项目倾向于落在同一个账号"（前缀缓存的价值），
    // 又让每个前缀在每次请求都有一次重新分配的机会（负载均衡的价值）。
    walk.telemetry.sticky_origin = sticky_key.as_ref().map(|(_, origin)| origin.as_str());
    let origin = sticky_key.as_ref().map(|(_, origin)| *origin);
    if origin == Some(sticky::Origin::Conversation) {
        walk.project_key = sticky::stable_prefix_key(
            &forward.state.key_digest,
            &forward.group.group.id,
            &forward.logical_model,
            &forward.body,
        );
    }
    let mut existing = sticky_key
        .as_ref()
        .and_then(|(key, _)| forward.state.runtime.sticky.get(key, now_unix));
    // 会话键（第 4 级）已有绑定就按强身份守门钉住：一条会话是顺序的，钉住它
    // 不会像"整个项目钉一个账号"那样集中流量。新会话还没绑定时，退回项目前缀
    // 的软亲和，负载均衡仍由抽签负责。
    let soft = match origin {
        Some(sticky::Origin::StablePrefix) => true,
        Some(sticky::Origin::Conversation) if existing.is_none() => {
            existing = walk
                .project_key
                .as_ref()
                .and_then(|key| forward.state.runtime.sticky.get(key, now_unix));
            true
        }
        _ => false,
    };
    // 绑定指向哪个目标：供 `run()` 判断这次到底粘住了没有（§24.1）。
    walk.bound_target_id = existing.as_ref().map(|binding| binding.target_id.clone());

    // ① 缓存已凉的绑定不再钉住（§10.1 修订）。
    //
    // 粘性命中的价值全部来自上游的前缀缓存；缓存凉了之后，继续钉住只是让
    // 首次抽签的结果永久固化——上游已经变慢变贵，流量却一分都挪不动。此时
    // 把它当成"没有绑定"重新按分数抽签，成功后用新赢家重绑：这是一次**零
    // 成本**的再平衡机会（缓存本来就要重建）。
    //
    // **响应链（第 1 级）例外**：那一级的粘性保护的不是缓存，而是"上游的响应
    // 状态真的存在那个账号上"。换号必须重放合并后的正文，而 store:false 的
    // 客户端没有正文可重放，挪过去只会 404。所以它永远保持硬钉住。
    let chain_bound = sticky_key
        .as_ref()
        .is_some_and(|(_, origin)| *origin == sticky::Origin::ResponseChain);
    // 记下被丢弃的那条绑定的新鲜度：sticky_hit=false 而 sticky_freshness 有值，
    // 就是"有绑定、但凉到不值得钉"的签名，便于在请求记录里解释这次为什么换了号。
    let cold_binding = existing
        .as_ref()
        .filter(|binding| !chain_bound && sticky::cache_is_cold(now_unix - binding.last_used_at));
    let cold_freshness =
        cold_binding.map(|binding| sticky::freshness_for(now_unix - binding.last_used_at));
    let existing = if cold_freshness.is_some() {
        None
    } else {
        existing
    };
    if let Some(freshness) = cold_freshness {
        walk.telemetry.sticky_freshness = Some(freshness);
    }

    // 一个目标都不合格时，只有**冷却**值得等：它自己会过去，而停用、倍率超限
    // 与能力不支持等到天亮也不会变（§13.6）。早先这里一律立刻回 503
    // `no_eligible_target`，于是"某模型的账号恰好都在冷却"被报成"服务暂不可用"，
    // 客户端只看到网关挂了——而真正只差几秒。
    // 等冷却期间同样占一个分组排队名额：它也是"在等"，§13.6 的容量上限对
    // 它一样适用，否则容量收紧后这里会绕开闸门堆起无界的等待请求。
    let mut recovery_ticket: Option<queue::QueueTicket> = None;
    // 强绑定的目标只是"忙"（429 冷却或半开被占）时，粘性请求按 §10.3 原地等，
    // 而不是看它不在计划里就清绑定。预算与下面第一步的粘性等待同一口径。
    let sticky_busy_budget = existing
        .as_ref()
        .filter(|_| !soft)
        .map(|binding| sticky::wait_budget(forward.request_bytes, now_unix - binding.last_used_at))
        .unwrap_or_default();
    let sticky_busy_started = Instant::now();
    let plan = if forward.chain.meta.model_less {
        match plan_model_less(&forward, &context) {
            Ok(plan) => plan,
            Err((code, message)) => return walk.fail(code, message),
        }
    } else {
        loop {
            let plan = loop {
                match routing::plan(
                    &forward.group,
                    &forward.logical_model,
                    &context,
                    // 只有弱绑定才做权重倾斜；硬绑定走下面的第一步，不经过抽签。
                    soft.then(|| existing.as_ref().map(|binding| binding.target_id.as_str()))
                        .flatten(),
                    &mut score::random_unit,
                ) {
                    Ok(plan) => break plan,
                    Err(failure) => {
                        // 这里没有 `Plan` 可读，但"为什么一个目标都不合格"恰恰是这次请求
                        // 唯一有价值的诊断：不写下去，库里就只剩一句"没有可用的调度目标"，
                        // 与"网关挂了"在事后看起来一模一样（§24.1）。
                        walk.telemetry.filter_summary = failure.filter_summary();
                        walk.telemetry.filter_details = failure.filter_details();
                        let Some(wait) = failure.wait else {
                            return walk.fail(failure.code, failure.message);
                        };
                        if !walk.await_recovery(wait, &mut recovery_ticket).await {
                            return walk.fail(failure.code, failure.message);
                        }
                    }
                }
            };
            let busy_wait = existing.as_ref().filter(|_| !soft).and_then(|binding| {
                sticky_busy_wait(
                    &forward,
                    &plan,
                    &binding.target_id,
                    sticky_busy_budget,
                    sticky_busy_started,
                )
            });
            let Some(wait) = busy_wait else {
                break plan;
            };
            if !walk.await_sticky_busy(wait, &mut recovery_ticket).await {
                break plan;
            }
        }
    };
    // 计划成立，排队的名额立刻还回去：接下来的游走有自己的准入与排队路径。
    drop(recovery_ticket);
    let mut plan = plan;
    // 只能原生转发的端点或媒体端点：层内先试原生（无需适配器）且首选协议天然提供
    // 该路由的账号，减少白撞 404 与不必要的跨协议转换。只在层内重排，绝不跨层（§9.2）。
    if forward.endpoint.is_native_only()
        || forward.endpoint.is_image()
        || forward.endpoint.is_video()
    {
        for layer in &mut plan.layers {
            layer.candidates.sort_by_key(|candidate| {
                (
                    candidate
                        .endpoints
                        .first()
                        .is_some_and(|c| c.media_adapter.is_some()),
                    !endpoints::serves_natively(
                        candidate.target.account.preferred_protocol,
                        forward.endpoint,
                    ),
                )
            });
        }
    }
    walk.telemetry.cheapest = plan.cheapest;
    walk.telemetry.dearest = plan.dearest;
    walk.telemetry.cheapest_call_price = plan.cheapest_call_price;
    walk.telemetry.dearest_call_price = plan.dearest_call_price;
    walk.telemetry.filter_summary = Some(plan.filter_summary());
    walk.telemetry.filter_details = plan.filter_details();
    walk.telemetry.selected_layer = plan.layers.first().map(|layer| i64::from(layer.priority));
    // 倍率来源与额度状态：都取自账号配置与动态状态，解释"为什么它能被选中"（§24.1）。
    walk.telemetry.multiplier_source = plan
        .layers
        .first()
        .and_then(|layer| layer.candidates.first())
        .map(|candidate| candidate.target.account.multiplier_mode.as_str());

    // ③ 守门式钉住（§10.1 修订）。
    //
    // 第 2/3 级（会话头、prompt_cache_key）以前是"永远钉死"：首次抽签落在谁
    // 身上，这条会话就再也不会换号，哪怕那个账号后來慢了一倍、贵了一倍。现场
    // 形态正是如此——一条 prompt_cache_key 连打 520 次全在同一个账号上。
    //
    // 现在改成"只要它还守得住分数就一直钉着"：同层里有别人领先超过 margin 时，
    // 这一次请求放弃钉住，直接走层内正常顺序（那本身就是按分数抽签的结果）。
    // 钉住带来的缓存收益因此只在它真的还划算时才保留。
    //
    // 两道闸门防止抖动：
    //   * margin 随缓存重建的代价上升（④，见 sticky::migrate_margin）；
    //   * 每会话每 MIGRATE_COOLDOWN 只允许翻盘一次（迟滞）。
    // 第 1 级（响应链）不在其列：它保护的是上游状态，不是缓存。
    let escaped = !soft
        && !chain_bound
        && existing.as_ref().is_some_and(|binding| {
            // ② 上下文刚被压缩过（输入体积掉了一半以上）：上游那份前缀缓存整段
            // 失效，这一刻换号是免费的，所以不再让迁移冷却挡着。
            let rewritten =
                sticky::context_was_rewritten(binding.context_bytes, forward.request_bytes);
            let cooling = sticky::migrate_cooling_down(now_unix, binding.migrated_at);
            let mut margin =
                sticky::migrate_margin(forward.request_bytes, now_unix - binding.last_used_at);
            // 冷却只限制"多久能搬一次"，不阻止"搬回去"。刚迁移过的键把门槛抬高
            // 三倍，让这段窗口只容得下真正悬殊的差距，避免两个接近的目标隔一个
            // 冷却期就互相翻盘、反复重建前缀缓存。
            if sticky::recently_migrated(now_unix, binding.migrated_at) {
                margin *= sticky::SETTLE_MARGIN_FACTOR;
            }
            let emergency = routing::pin_needs_emergency_escape(&plan, &binding.target_id);
            emergency
                || ((rewritten || !cooling)
                    && routing::pin_is_outpaced(&plan, &binding.target_id, margin))
        });
    // 保留被守门放行或因目标不再合格而清除的原绑定信息。
    let previous_freshness = existing
        .as_ref()
        .map(|binding| sticky::freshness_for(now_unix - binding.last_used_at));
    if escaped {
        walk.telemetry.sticky_freshness = previous_freshness;
    }

    // 强身份粘性命中的请求不参与抽签，直接走已绑定目标（§9.5）；弱身份
    // （稳定前缀）的绑定也在这里取出来，但只是为了拿到它的 Key 亲和——
    // 下面会把它清成 None、不抢占第一步。
    let bound = sticky_key.as_ref().and_then(|_| {
        if escaped {
            // 放弃钉住：返回 None 会走层内正常顺序。注意不能让下面那条
            // "目标已不合格"的清绑逻辑误伤它——绑定依然有效，只是这次不划算。
            return None;
        }
        let binding = existing?;
        // 普通粘性只能在当前最高合格层内生效：低层绑定不能绕过已恢复的高层
        // （§9.5）。这条硬边界与凭据无关，不能被 Key 池改掉。
        let candidate = routing::binding_target(&plan, &binding.target_id, true)?;
        // 绑定记的是"目标 + Key"（§4.2.1）。钉住那把 Key 做资格判定：它坏了
        // 就不该继续用这个绑定，否则每次请求都在 Key 之间漂移，把上游按凭据
        // 隔离的前缀缓存打碎。
        let pinned = binding.credential_digest.clone();
        let scoped = context.with_bound_credential(pinned.clone());
        if routing::sticky_still_valid(&forward.group, &candidate.target, &scoped) {
            return Some((candidate, binding, pinned));
        }
        // 目标还合格、只是那把 Key 不再可用时，绑定仍然成立：请求照样打到这个
        // 目标，由发请求那一刻重新选一把 Key 并改写绑定。这比"整个绑定作废、
        // 重新抽签"温和得多——目标（也就省下了的连接与配额）没有变。
        let target_ok = routing::sticky_still_valid(&forward.group, &candidate.target, &context);
        let key_gone = pinned.is_some()
            && binding.credential_digest.as_deref().is_some_and(|digest| {
                credentials
                    .by_digest(&candidate.target.account.id, digest)
                    .is_none()
            });
        (target_ok && key_gone).then_some((candidate, binding, None))
    });
    if bound.is_none()
        && !escaped
        && let Some((key, _)) = &sticky_key
    {
        // 绑定还在但目标已经不合格：清除，重新抽签（§10.2）。
        // 守门放行（escaped）不走这里：绑定依然有效，只是这一次不划算，
        // 清掉它会顺手把迁移迟滞的锚点也一起丢掉。
        forward.state.runtime.sticky.clear(key);
        if let Some(freshness) = previous_freshness {
            walk.telemetry.sticky_freshness = Some(freshness);
        }
    }

    // 弱绑定不做第一步：它不抢占，只以"Key 亲和"的形式参与（§10.1 修订）。
    //
    // 关键的区分是**偏的是 Key，不是目标**：真正保住前缀缓存的是"同一把凭据"
    // （§4.2.1 的不变量 B），而目标会不会变正是评分该管的事。把目标也钉死，
    // 就等于某个账号一旦变慢就再也无法被流量反馈发现——现场（gpt-boom /
    // gpt-5.6-sol）正是 265 次粘性命中把首次抽签的结果锁死了一整天。
    // 目标变不变交给层内抽签（上面的 affinity 只做权重倾斜），Key 则优先复用
    // 绑定里的那一把。
    let bound = if soft {
        if let Some((_, binding, _)) = bound.as_ref() {
            walk.soft_affinity = binding.credential_digest.clone();
            // 软命中同样是"命中"：不等待，但要在记录里区分于"根本没粘上"（§24.1）。
            walk.telemetry.sticky_hit = true;
            walk.telemetry.sticky_wait = Some(Duration::ZERO);
            walk.telemetry.sticky_freshness =
                Some(sticky::freshness_for(now_unix - binding.last_used_at));
        }
        None
    } else {
        bound
    };

    // 第一步：粘性命中时先按等待预算争取原目标（§10.3）。
    if let Some((candidate, binding, pinned)) = bound {
        walk.telemetry.sticky_hit = true;
        // 命中粘性即开始计这一项：即使目标当时有空位、一秒没等，也要写下 0
        // 而不是 null——"命中但没等"与"根本没命中"是两回事（§24.1）。
        walk.telemetry.sticky_wait = Some(Duration::ZERO);
        // 粘性等待同样不能超过分组的"队列最长等待"（§6.3）。
        let freshness = sticky::freshness_for(now_unix - binding.last_used_at);
        let budget = sticky::wait_budget(forward.request_bytes, now_unix - binding.last_used_at)
            .min(
                walk.queue_deadline
                    .saturating_duration_since(Instant::now()),
            );
        // 新鲜度系数记下来，解释"这次为什么愿意等/不愿意等"（§24.1）。
        walk.telemetry.sticky_freshness = Some(freshness);
        let outcome = walk
            .wait_and_run(
                &[candidate],
                budget,
                &sticky_key,
                true,
                pinned.as_deref(),
                binding.credential_digest.as_deref(),
            )
            .await;
        match outcome {
            Flow::Done(response) => return response,
            Flow::QueueFull => return walk.queue_full(),
            // 预算耗尽或原目标失败：降级为无粘性请求重新走层内选择，并重绑
            // 粘性（§10.3）。这也让"高并发时同一前缀自然分散到几个号"成为
            // 免费行为。
            Flow::Continue | Flow::Exhausted => {}
        }
    }

    // 第一步（响应链）：上一轮落在哪个账号，这一轮就先争取它（§15.2）。
    //
    // 响应链的粘性键取自本轮的 `previous_response_id`，每一轮都换，绑定表永远
    // 命中不了；同层权重相同时每轮都会随机落号——要么整段历史重放（缓存全丢），
    // 要么 store:false 直接 `response_state_expired`。状态库里记着原账号，
    // 这里把它当强绑定：只在当前最高合格层里找，绝不跨层（§9.5）。
    if let Some(pin) = forward.chain.pinned.as_ref()
        && let Some(candidate) = plan.layers.first().and_then(|layer| {
            layer
                .candidates
                .iter()
                .find(|candidate| candidate.target.account.id == pin.account_id)
        })
        && !walk.already_tried(candidate, None)
    {
        walk.telemetry.sticky_hit = true;
        walk.telemetry.sticky_wait.get_or_insert(Duration::ZERO);
        walk.bound_target_id = Some(candidate.target.target.id.clone());
        let budget = sticky::wait_budget(forward.request_bytes, 0).min(
            walk.queue_deadline
                .saturating_duration_since(Instant::now()),
        );
        match walk
            .wait_and_run(
                &[candidate],
                budget,
                &sticky_key,
                true,
                Some(&pin.key_digest),
                None,
            )
            .await
        {
            Flow::Done(response) => return response,
            Flow::QueueFull => return walk.queue_full(),
            Flow::Continue | Flow::Exhausted => {}
        }
    }

    // 第二步：逐层游走。层内先耗尽，再降层；层内全忙则在本层排队（§13.6）。
    // 当正常目标总数不超过失控保护上限且已全部尝试失败时，仍为备用层保留独立的
    // MAX_TARGET_ATTEMPTS 预算，避免 8 个正常目标全挂时卡死在备用层门外；
    // 若正常目标数本身超过上限而被截断，说明尚有未试过的正常目标，绝不越过正常池切备用。
    let normal_targets_in_plan: usize = plan
        .layers
        .iter()
        .filter(|layer| !layer.is_backup)
        .map(|layer| layer.candidates.len())
        .sum();
    for layer in &plan.layers {
        let fallback_layer = layer.candidates.iter().all(|c| c.fallback_probe);
        let attempt_cap = if layer.is_backup {
            if !fallback_layer && normal_targets_in_plan > routing::MAX_TARGET_ATTEMPTS {
                break;
            }
            normal_targets_in_plan.saturating_add(routing::MAX_TARGET_ATTEMPTS)
        } else {
            routing::MAX_TARGET_ATTEMPTS
        };
        if !fallback_layer && walk.distinct_attempted_targets() >= attempt_cap {
            break;
        }
        match walk
            .walk_layer(&layer.candidates, &sticky_key, attempt_cap)
            .await
        {
            Flow::Done(response) => return response,
            Flow::QueueFull => return walk.queue_full(),
            Flow::Exhausted => {
                return walk.fail(ErrorCode::QueueTimeout, "等待可用目标超时".into());
            }
            Flow::Continue => {}
        }
    }

    // 请求在上游停留期间，被排除的渠道可能已恢复。只在推理入口、尚未提交内容、
    // 没有引用链且整份普通计划都确实尝试过时复查，最多再试一次，仍受总预算约束。
    if !plan.filtered.is_empty()
        && !forward.endpoint.is_native_only()
        && !forward.chain.meta.model_less
        && forward.chain.reference.is_none()
        && walk.last_opaque.is_none()
        && matches!(
            walk.last,
            Some((
                ErrorCode::UpstreamExhausted
                    | ErrorCode::RateLimited
                    | ErrorCode::UpstreamProtocolError
                    | ErrorCode::UpstreamAccessDenied
                    | ErrorCode::UpstreamConnectionAborted,
                _
            ))
        )
        && walk.distinct_attempted_targets() < routing::MAX_TARGET_ATTEMPTS
        && plan
            .layers
            .iter()
            .flat_map(|layer| &layer.candidates)
            .all(|c| !c.fallback_probe && walk.already_tried(c, None))
        && Instant::now() < walk.deadline
        && !forward.state.runtime.is_shutting_down()
        // 管理员在途修改分组或价格时，不能按旧配置增加一次调度。
        && forward.state.config.current().version as i64 == forward.config_version
        && let Some((candidate, bounds)) = routing::recovery_candidate(
            &forward.group, &forward.logical_model,
        &routing::Context {
            multipliers: &forward.state.runtime.multipliers.view(),
            downstream: Some(&forward.state.runtime.downstream.view()),
            logical_model: (!forward.chain.meta.model_less && !forward.logical_model.is_empty())
            .then_some(forward.logical_model.as_str()),
            pricing_hint: Some(&pricing_hint),
            now: Instant::now(),
            now_unix: crate::storage::now_unix(),
            ..context
        }, &plan,
        )
        && let Picked::Ready(key) = walk.select_credential(&candidate, None, None, None)
        && let Ok(admission) = walk.try_admit(&candidate, Some(&key))
    {
        // 已经失败的首轮渠道不再是恢复池的价格参照。
        walk.telemetry.cheapest = bounds.cheapest;
        walk.telemetry.dearest = bounds.dearest;
        walk.telemetry.cheapest_call_price = bounds.cheapest_call_price;
        walk.telemetry.dearest_call_price = bounds.dearest_call_price;
        let detail = walk
            .telemetry
            .filter_details
            .get_or_insert_with(String::new);
        if !detail.is_empty() {
            detail.push('；');
        }
        detail.push_str(if candidate.emergency_probe_pool.is_some() {
            "候选耗尽后单次探活"
        } else {
            "候选耗尽后复查已恢复渠道"
        });
        if let Flow::Done(response) = walk
            .run(&candidate, admission, &sticky_key, Some(key))
            .await
        {
            return response;
        }
    }

    // 候选全部用尽。最后一次失败是内容审核拒绝时按它报，别掉进下面那句泛化的
    // "目标都失败了"：用户需要知道内容被拦了，而不是以为网关挂了（§13.3）。
    // 记录里的 `upstream_status` 记上游真实给的那个（可能是 400，也可能是 403），
    // 响应状态码则由 `content_filtered` 决定成 422。
    if let Some((upstream, _, _)) = walk.last_filtered.clone()
        && walk
            .last
            .as_ref()
            .is_some_and(|(code, _)| *code == ErrorCode::ContentFiltered)
    {
        let response = walk.filtered_response();
        let status = response.status();
        return walk.finish(
            None,
            status,
            Some(ErrorCode::ContentFiltered),
            Some(upstream),
            response,
        );
    }
    // 候选全部用尽。换过渠道仍是"无法归因的 400"时，把上游那句原样交回——
    // 它才是真实原因，比网关拼一句"目标都失败了"有用（§13.7）。
    if let Some(record) = &walk.last_opaque {
        let error_code = (record.code == ErrorCode::RequestTooLarge).then_some(record.code);
        let upstream_status = record.upstream_status;
        let response = walk.opaque_response();
        let status = response.status();
        // 客户端响应沿用映射后的状态码（如 SSE 音频能力拒收映射为 400），
        // 上游真实状态码单独记录（如 HTTP 200），避免尝试/请求记录失真。
        return walk.finish(None, status, error_code, Some(upstream_status), response);
    }
    // 否则用最后一次失败的性质决定错误码，让客户端的重试行为正确。
    let (code, message) = walk.last.clone().unwrap_or((
        ErrorCode::NoEligibleTarget,
        format!("逻辑模型 {} 当前没有可用的调度目标", forward.logical_model),
    ));
    walk.fail(code, message)
}

impl Walk<'_> {
    /// 在一层内游走：有空位的立即用，全部失败就降层，全忙则在本层排队。
    ///
    /// "忙"不会导致降层——你设 `A=100 B=50`，B 永远拿不到流量，除非 A 真的
    /// 不合格；并发满不是不合格（§9.2、§13.6）。
    async fn walk_layer(
        &mut self,
        candidates: &[routing::Candidate],
        sticky_key: &Option<(sticky::Key, sticky::Origin)>,
        attempt_cap: usize,
    ) -> Flow {
        let (lossless, degraded): (Vec<_>, Vec<_>) = candidates
            .iter()
            .partition(|candidate| candidate.is_lossless());

        // 先完整耗尽无损候选。无损候选只是忙并不算失败，此时不能绕过它们
        // 直接使用降级候选，否则“降级只在故障切换时生效”会被并发高峰打破。
        let busy = match self.try_candidates(lossless, sticky_key, attempt_cap).await {
            Ok(busy) => busy,
            Err(flow) => return flow,
        };
        if !busy.is_empty() {
            let budget = self
                .queue_deadline
                .saturating_duration_since(Instant::now());
            match self
                .wait_and_run(&busy, budget, sticky_key, false, None, None)
                .await
            {
                Flow::Continue => {}
                other => return other,
            }
        }

        // 只有无损候选都失败后，才尝试白名单降级候选。
        let busy = match self.try_candidates(degraded, sticky_key, attempt_cap).await {
            Ok(busy) => busy,
            Err(flow) => return flow,
        };
        if busy.is_empty() {
            return Flow::Continue;
        }
        let budget = self
            .queue_deadline
            .saturating_duration_since(Instant::now());
        // `wait_and_run` 返回 `Flow::Continue` 表示降级候选均已尝试且失败，
        // 必须原样返回以继续尝试下一优先级层，绝不能误转为 QueueTimeout 阻断降层！
        self.wait_and_run(&busy, budget, sticky_key, false, None, None)
            .await
    }

    fn is_opaque_rejected_host(&self, candidate: &routing::Candidate) -> bool {
        upstream_host_key(&candidate.target.account.base_url)
            .is_some_and(|key| self.opaque_rejected_hosts.contains(&key))
    }

    /// 尝试一组同类候选，返回暂时忙的目标供本阶段排队。
    ///
    /// `Err` 里带的是给客户端的完整响应，故意不装箱：这条路径每次请求只走
    /// 一次，装箱反而多一次分配；clippy 的体积告警在这里按已知代价放行。
    #[allow(clippy::result_large_err)]
    async fn try_candidates<'a>(
        &mut self,
        mut remaining: Vec<&'a routing::Candidate>,
        sticky_key: &Option<(sticky::Key, sticky::Origin)>,
        attempt_cap: usize,
    ) -> Result<Vec<&'a routing::Candidate>, Flow> {
        let mut busy: Vec<&'a routing::Candidate> = Vec::new();
        while let Some(idx) = next_opaque_aware_index(&remaining, &self.opaque_rejected_hosts) {
            let candidate = remaining.remove(idx);
            if !candidate.fallback_probe && self.distinct_attempted_targets() >= attempt_cap {
                break;
            }
            // 这一轮还没有选定 Key，用"绑定/无绑定"这一维判断是否试过；
            // 同一目标换 Key 的重复在这里不会被误跳过（§4.2.1）。
            if self.already_tried(candidate, None) {
                continue;
            }
            if Instant::now() >= self.deadline {
                return Err(Flow::Done(
                    self.fail(ErrorCode::UpstreamTimeout, "请求已达到总超时".into()),
                ));
            }
            match self.select_credential(candidate, None, None, None) {
                Picked::Ready(key) => match self.try_admit(candidate, Some(&key)) {
                    Ok(admission) => {
                        match self.run(candidate, admission, sticky_key, Some(key)).await {
                            Flow::Continue => {}
                            other => return Err(other),
                        }
                    }
                    Err(reason) if reason.is_queueable() => busy.push(candidate),
                    Err(reason) => self.note_unavailable(candidate, reason),
                },
                // 选不出 Key（全忙或一把能用的都没有）在本层排队等名额：
                // 与 §13.6 同一条规则，忙不等于坏。绑定那把忙也走同一条路——
                // 排队阶段会**只为它**等名额（§2.2 的不变量 B）。
                Picked::Busy | Picked::BoundBusy(_) => busy.push(candidate),
                // 没有可用 Key 是"坏"：这个候选本次彻底不可用。
                Picked::Unavailable(message) => {
                    self.note_missing_credential(message);
                }
            }
        }
        Ok(busy)
    }

    /// 在一组候选上等待名额；等到就带着名额做终检并发出请求。
    ///
    /// `budget` 是愿意等待的上限，同时受请求总超时约束。返回 `Continue`
    /// 表示候选都试过且都失败了，`Exhausted` 表示还在忙但预算已耗尽。
    ///
    /// `sticky` 打开时额外执行 §10.3 的 429 规则：上游给出的 `Retry-After`
    /// 不超过剩余预算就原地等待并重试同一个目标，而不是立刻换号——换号的
    /// 代价是整份前缀缓存重建。
    async fn wait_and_run(
        &mut self,
        candidates: &[&routing::Candidate],
        budget: Duration,
        sticky_key: &Option<(sticky::Key, sticky::Origin)>,
        sticky: bool,
        pinned: Option<&str>,
        preferred: Option<&str>,
    ) -> Flow {
        let mut pending: Vec<&routing::Candidate> = candidates
            .iter()
            .copied()
            .filter(|candidate| !self.already_tried(candidate, None))
            .collect();
        let started = Instant::now();
        // 只有真的要等，才占用分组的排队名额；一次等待只占一个。
        let mut ticket: Option<queue::QueueTicket> = None;
        // 只允许本轮实际投递的单一绑定目标原地重试一次。
        let initial_attempts = self.telemetry.attempts;
        let mut rate_limit_retry = match candidates {
            [candidate] if sticky => Some(*candidate),
            _ => None,
        };
        // 关闭信号：置位后排队中的请求不再干等，立刻返回可重试错误（§25.3）。
        let mut shutdown = self.forward.state.runtime.subscribe_shutdown();

        loop {
            if self.forward.state.runtime.is_shutting_down() {
                return Flow::Done(self.fail(
                    ErrorCode::QueueTimeout,
                    "服务正在关闭，排队中的请求已取消，请稍后重试".into(),
                ));
            }
            // 先试一次不排队的准入：任一目标有空位就立即使用，根本不排队。
            // 若已有上游站返回过无法归因的 400，稳定地把异源站点排到同站之前。
            if !self.opaque_rejected_hosts.is_empty() {
                pending.sort_by_key(|candidate| self.is_opaque_rejected_host(candidate));
            }
            let mut index = 0;
            while index < pending.len() {
                let candidate = pending[index];
                let credential = match self.select_credential(candidate, pinned, preferred, None) {
                    Picked::Ready(key) => Some(key),
                    // 忙：留在 pending 里，稍后按信号量唤醒再试。绑定那把忙
                    // 同样留在这里——下面的名额计算会只为它等。
                    Picked::Busy | Picked::BoundBusy(_) => {
                        index += 1;
                        continue;
                    }
                    Picked::Unavailable(message) => {
                        self.note_missing_credential(message);
                        pending.remove(index);
                        continue;
                    }
                };
                match self.try_admit(candidate, credential.as_ref()) {
                    Ok(admission) => {
                        // 准入后立即腾出分组等待位，包括轮询唤醒及原地重试。
                        drop(ticket.take());
                        pending.remove(index);
                        match self.run(candidate, admission, sticky_key, credential).await {
                            Flow::Continue => {
                                if !self.opaque_rejected_hosts.is_empty() && index < pending.len() {
                                    pending[index..]
                                        .sort_by_key(|c| self.is_opaque_rejected_host(c));
                                }
                            }
                            other => return other,
                        }
                    }
                    Err(reason) if reason.is_queueable() => index += 1,
                    Err(reason) => {
                        self.note_unavailable(candidate, reason);
                        pending.remove(index);
                    }
                }
            }
            if pending.is_empty() {
                // 粘性路径只有一个目标。直接准入和排队唤醒必须共用相同的 429
                // 等待预算，未投递过的目标不得借用上一轮的 Retry-After。
                if self.telemetry.attempts > initial_attempts
                    && let Some(candidate) = rate_limit_retry.take()
                    && let Some(wait) = self.retry_after_within(budget, started)
                {
                    let Some(entered) = self.enter_queue() else {
                        // 没有空位等待原账号恢复时，仍可立即尝试同层的其他候选。
                        // 强钉资源的调用方会保留上游原错误，绝不换号。
                        return Flow::Continue;
                    };
                    ticket = Some(entered);
                    self.wait_out_retry_after(wait).await;
                    self.forget_attempt(candidate);
                    pending.push(candidate);
                    // 重回循环顶部检查关闭信号，避免关闭时又发出一次上游请求。
                    continue;
                }
                return Flow::Continue;
            }

            let remaining = routing::clamp_wait(
                budget.saturating_sub(started.elapsed()),
                self.deadline.saturating_duration_since(Instant::now()),
            );
            if remaining.is_zero() {
                return Flow::Exhausted;
            }
            if ticket.is_none() {
                match self.enter_queue() {
                    Some(entered) => ticket = Some(entered),
                    None => return Flow::QueueFull,
                }
            }

            // 并发名额靠信号量唤醒；RPM / TPM 窗口只会随时间推移释放，没有可
            // 等的信号，只能按短间隔轮询。
            //
            // 限流中的候选**不进**信号量等待：它的并发名额多半是空的，`acquire`
            // 立刻返回，重新准入又被限流拒绝，循环就成了不让出线程的忙等，把一个
            // tokio worker 钉死到窗口释放或截止时间。没有任何可等信号量时同理，
            // 只能睡一个轮询间隔。
            let rate_limited: Vec<bool> = pending
                .iter()
                .map(|candidate| {
                    let credential =
                        match self.select_credential(candidate, pinned, preferred, None) {
                            Picked::Ready(key) => Some(key),
                            // 选不出 Key 时按"限流"处理：RPM / TPM 窗口只会随时间释放，
                            // 用短轮询比干等到底更早恢复。绑定的那把忙时它自己就是
                            // 判断对象：它的窗口何时释放决定了要短轮询还是干等。
                            Picked::BoundBusy(key) => Some(key),
                            Picked::Busy | Picked::Unavailable(_) => None,
                        };
                    matches!(
                        self.check(candidate, credential.as_ref()),
                        Err(health::Unavailable::RateLimited)
                    )
                })
                .collect();
            let slice = if rate_limited.iter().any(|limited| *limited) {
                remaining.min(RATE_POLL_INTERVAL)
            } else {
                remaining
            };
            let mut waitable: Vec<usize> = Vec::new();
            let mut capacities: Vec<health::Capacity> = Vec::new();
            for (index, candidate) in pending.iter().enumerate() {
                if rate_limited[index] {
                    continue;
                }
                let capacity = self.wait_capacity(candidate, pinned, preferred);
                if capacity.is_unbounded() {
                    continue;
                }
                waitable.push(index);
                capacities.push(capacity);
            }
            let waited = Instant::now();
            let outcome = if capacities.is_empty() {
                queue::sleep_unless_shutdown(remaining.min(RATE_POLL_INTERVAL), &mut shutdown).await
            } else {
                match queue::wait_for_any_capacity(capacities, slice, &mut shutdown).await {
                    queue::CapacityWaitOutcome::Ready(index, permit) => {
                        queue::CapacityWaitOutcome::Ready(waitable[index], permit)
                    }
                    other => other,
                }
            };

            let elapsed = waited.elapsed();
            self.note_queue_wait(elapsed, sticky);

            if let queue::CapacityWaitOutcome::ShuttingDown = outcome {
                return Flow::Done(self.fail(
                    ErrorCode::QueueTimeout,
                    "服务正在关闭，排队中的请求已取消，请稍后重试".into(),
                ));
            }
            if let queue::CapacityWaitOutcome::Ready(index, permit) = outcome {
                let candidate = pending[index];
                // 被唤醒后重新选一次 Key 并做完整终检：等待期间倍率、配置或
                // Key 的健康状态都可能已经变了（§13.6）。
                let credential = match self.select_credential(candidate, pinned, preferred, None) {
                    Picked::Ready(key) => Some(key),
                    // 忙：名额已经到手，先还回去，回到等待循环。绑定那把忙也
                    // 一样——唤醒的是**它的**名额，拿到手就能直接用它。
                    Picked::Busy | Picked::BoundBusy(_) => continue,
                    Picked::Unavailable(message) => {
                        self.note_missing_credential(message);
                        pending.remove(index);
                        continue;
                    }
                };
                // 这个名额是排队时按**那一刻的候选集合**抢到的：`capacity_any_key`
                // 会挑一把"最容易空出来"的 Key，抢到的就是**那一把**的 Key 级名额。
                // 上面重新选 Key 可能选出另一把，直接接管名额会让"名额记在 A 上、
                // 请求发给 B"——B 的 Key 级上限被绕过，A 的名额被白占（`run()` 里
                // 明令禁止的那条）。
                //
                // 判据：只有当选出的这把 Key **没有** Key 级并发上限时，permit 里
                // 才一定不含 Key 名额（该级不限 → 不参与排队），接管才是安全的。
                // 配了上限就丢掉 permit 重新准入——多抢一次名额，但不越过上限。
                let key_is_bounded = credential
                    .as_ref()
                    .is_some_and(|key| key.limits.max_concurrency.is_some());
                let admission = if key_is_bounded {
                    drop(permit);
                    self.try_admit(candidate, credential.as_ref())
                } else {
                    self.admit_with_permit(candidate, credential.as_ref(), permit)
                };
                match admission {
                    Ok(admission) => {
                        // 容量等待结束，后续等待上游首包不再占排队名额。
                        drop(ticket.take());
                        pending.remove(index);
                        match self.run(candidate, admission, sticky_key, credential).await {
                            Flow::Continue => {}
                            other => return other,
                        }
                    }
                    Err(reason) if reason.is_queueable() => {}
                    Err(reason) => {
                        self.note_unavailable(candidate, reason);
                        pending.remove(index);
                    }
                }
            }
        }
    }

    /// 排队时这个候选要等的并发名额。
    fn wait_capacity(
        &self,
        candidate: &routing::Candidate,
        pinned: Option<&str>,
        preferred: Option<&str>,
    ) -> health::Capacity {
        let caller = health::Caller {
            account_id: &candidate.target.account.id,
            key_id: None,
            target_id: &candidate.target.target.id,
        };
        let health = &self.forward.state.runtime.health;
        match self.select_credential(candidate, pinned, preferred, None) {
            Picked::Ready(key) => {
                let credential = Some(key);
                let caller = health::Caller {
                    // 必须是**凭据摘要**，不是行 ID：`Registry::keyed`
                    // 用 `credential_id(account_id, digest)` 归类 Key 状态，
                    // 传行 ID 会另开一份永远匹配不上的"影子状态"——
                    // 排队等的是影子，真正那把 Key 的名额照样被占着。
                    key_id: credential
                        .as_ref()
                        .map(|key| key.credential_digest.as_str()),
                    ..caller
                };
                health.capacity(caller, admission_limits(candidate, credential.as_ref()))
            }
            // 绑定的那把忙：**只等它**。等"任意一把"会在唤醒后
            // 重新抽签落到别的 Key 上，上游按凭据隔离的前缀缓存
            // 照样作废——这正是要修的病（§2.2 的不变量 B）。
            Picked::BoundBusy(key) => {
                let caller = health::Caller {
                    key_id: Some(key.credential_digest.as_str()),
                    ..caller
                };
                health.capacity(caller, admission_limits(candidate, Some(&key)))
            }
            // 还没选定 Key：必须能等到**任意一把** Key 的名额释放，
            // 否则"两把都满"会等一个永远不会到来的唤醒。
            Picked::Busy | Picked::Unavailable(_) => {
                let pool = self.forward.state.runtime.credentials.current();
                health.capacity_any_key(
                    caller,
                    admission_limits(candidate, None),
                    pool.keys_of(&candidate.target.account.id),
                )
            }
        }
    }

    /// 选出这次调用要用的 Key（§4.2.1）。
    ///
    /// `pinned` 是响应链钉住的凭据摘要（最强约束）；`sticky` 是"已经有并发名额、
    /// 不想在最后一步换 Key 打碎缓存"时的偏好。真正的可用性由
    /// [`crate::credential::select_key`] 结合健康状态判断。
    fn select_credential(
        &self,
        candidate: &routing::Candidate,
        pinned: Option<&str>,
        sticky: Option<&str>,
        excluded: Option<&str>,
    ) -> Picked {
        let account = &candidate.target.account;
        let pool = self.forward.state.runtime.credentials.current();
        let keys = pool.keys_of(&account.id);
        // 资源强钉的 Key 在排队等待期间若被移除或停用，绝不静默回退到同账号的其他 Key。
        if let Some(pin_digest) = self.pinned_key_digest.as_deref()
            && !keys.iter().any(|k| k.credential_digest == pin_digest)
        {
            return Picked::Unavailable(format!("账号「{}」的资源绑定凭据已不可用", account.name));
        }
        let health = &self.forward.state.runtime.health;
        // 账号与目标两级的额度先校到配置值：这里只做资格判断、不校准的话，会
        // 拿着一个"1<<20 个名额"的信号量把"已满"看成"有空位"，排队与限流就全
        // 失效了（§13.6、§17.1）。Key 级由下面的 reconcile_and_check 负责。
        health
            .account(&account.id)
            .apply_configured_concurrency(account.limits.max_concurrency);
        health
            .target(&candidate.target.target.id)
            .apply_configured_concurrency(candidate.target.target.limits.max_concurrency);
        // Key 状态的时钟是 tokio 的：测试用 `tokio::time::pause` 精确推进冷却。
        let now = tokio::time::Instant::now();
        // 软亲和在这里统一生效：调用方不必各自传递。它只是一条**偏好**，
        // 排在响应链钉住之后、随机抽签之前（§4.2.1、§10.1 修订）。
        let sticky = sticky.or(self.soft_affinity.as_deref());
        let tried = |key: &crate::credential::Credential| {
            self.already_tried(candidate, Some(&key.credential_digest))
                || self.rejected_keys.iter().any(|(account_id, digest)| {
                    account_id == &key.account_id && digest == &key.credential_digest
                })
                || self.rate_limited_keys.iter().any(|(account_id, digest)| {
                    account_id == &key.account_id && digest == &key.credential_digest
                })
        };
        let choice = crate::credential::select_key(
            keys,
            pinned,
            sticky,
            excluded,
            |key| {
                if self
                    .pinned_key_digest
                    .as_deref()
                    .is_some_and(|pin| key.credential_digest != pin)
                    || tried(key)
                {
                    return Ok(false);
                }
                let state = health.key(&crate::credential::credential_id(
                    &key.account_id,
                    &key.credential_digest,
                ));
                match state.reconcile_and_check(key.limits, now) {
                    Ok(()) => Ok(true),
                    Err(reason) if reason.is_queueable() => Err(()),
                    Err(_) => Ok(false),
                }
            },
            &mut score::random_unit,
        );
        let choice = if matches!(choice, crate::credential::KeyChoice::Ready(None))
            && candidate.fallback_probe
        {
            // 全员异常兜底试探：若账号下所有 Key 均处于 KeyInvalid / QuotaExhausted，
            // 仍放行未在本轮试过且未满载的启用 Key，挨个试探直至成功或全部失败。
            crate::credential::select_key(
                keys,
                pinned,
                sticky,
                excluded,
                |key| {
                    if self
                        .pinned_key_digest
                        .as_deref()
                        .is_some_and(|pin| key.credential_digest != pin)
                        || tried(key)
                    {
                        return Ok(false);
                    }
                    let state = health.key(&crate::credential::credential_id(
                        &key.account_id,
                        &key.credential_digest,
                    ));
                    match state.reconcile_and_check_budget_only(key.limits, now) {
                        Ok(()) => Ok(true),
                        Err(reason) if reason.is_queueable() => Err(()),
                        Err(_) => Ok(false),
                    }
                },
                &mut score::random_unit,
            )
        } else {
            choice
        };
        match choice {
            crate::credential::KeyChoice::Ready(Some(key)) => Picked::Ready(Arc::clone(key)),
            crate::credential::KeyChoice::Ready(None) => Picked::Unavailable(format!(
                "账号「{}」没有可用的 API Key（可能未配置、已停用或已全部失效）",
                account.name
            )),
            // 全部在忙不是失败：交给上层的排队路径，与 §13.6 同一条规则。
            crate::credential::KeyChoice::Busy => Picked::Busy,
            // 绑定的那把忙：等它，不换 Key（§2.2 的不变量 B）。
            crate::credential::KeyChoice::BoundBusy(key) => Picked::BoundBusy(Arc::clone(key)),
        }
    }

    /// 发起一次尝试并把结果同时喂给健康状态与性能统计。
    ///
    /// 只有 `Continue` 表示"可以换下一个"；其余情况都已经有了最终响应。
    ///
    /// 凭据级失败（401/403、额度耗尽）会在**同一个目标内换成另一把 Key** 重试，
    /// 换 Key 次数受 [`MAX_KEY_SWITCHES_PER_TARGET`] 限制（§4.2.1）。
    ///
    /// `credential` 是**调用方已经选定并据此完成准入**的那把 Key。这里绝不能再
    /// 选一次：调用方（`try_candidates` / `wait_and_run`）选完之后立刻用**那一把**
    /// 的额度做了准入，占的是它的并发名额。重选不仅可能选出另一把（"名额记在 A
    /// 上、请求发给 B"，不变量 A 被破坏），还会让刚占下名额的那把 Key 在自己的
    /// 准入检查里显示"已满"——它会把自己挡在门外。
    async fn run(
        &mut self,
        candidate: &routing::Candidate,
        admission: health::Admission,
        sticky_key: &Option<(sticky::Key, sticky::Origin)>,
        mut credential: Option<Arc<crate::credential::Credential>>,
    ) -> Flow {
        // 粘性/钉住命中的那把要跨重试保留：换 Key 只发生在凭据真的被拒绝之后。
        let mut digest = credential.as_ref().map(|key| key.credential_digest.clone());
        let mut admission = Some(admission);
        let mut switches = 0usize;

        loop {
            let Some(mut current_admission) = admission.take() else {
                break;
            };
            // 仅限制重复的无状态推理试探。跳过的目标没有发出请求，不能抹去
            // 已经收到的真实错误，也不消耗预算或阻止继续尝试其他候选。
            if candidate.fallback_probe
                && !self.forward.endpoint.is_native_only()
                && self.forward.chain.reference.is_none()
                && self.pinned_key_digest.is_none()
                && let Err((retry_at, reason)) = current_admission.check_fallback_route(
                    self.forward.endpoint,
                    self.may_delay_model_outage(candidate),
                    || self.fallback_endpoints(candidate),
                )
            {
                current_admission.cancel_before_upstream();
                if self.attempt_log.is_empty() {
                    if self.deferred_probe.is_none_or(|(at, _)| retry_at < at) {
                        self.deferred_probe = Some((retry_at, reason));
                    }
                    self.last = Some((
                        ErrorCode::UpstreamExhausted,
                        "上游暂不可用，等待再次试探".into(),
                    ));
                }
                return Flow::Continue;
            }
            // 每次实际投递（含同账号换 Key）都复核价格，失败时退回准入预扣。
            let effective = match self.recheck_multiplier(candidate) {
                Ok(value) => value,
                Err((code, message)) => {
                    current_admission.cancel_before_upstream();
                    self.last = Some((code, message));
                    self.last_public = None;
                    self.last_opaque = None;
                    return Flow::Continue;
                }
            };
            let refreshed;
            let candidate = if candidate.multiplier == effective {
                candidate
            } else {
                // 跨过价格时段或刷新倍率后，记录使用终检时实际允许的价格。
                refreshed = routing::Candidate {
                    multiplier: effective,
                    call_price: candidate
                        .target
                        .effective_call_price_for_candidates(
                            effective,
                            self.pricing_hint
                                .call_candidates_for(candidate.target.upstream_price.billing_mode),
                        )
                        .map(|(_, price)| price),
                    ..candidate.clone()
                };
                &refreshed
            };
            if self.telemetry.sticky_hit {
                self.telemetry.sticky_kept = Some(
                    self.bound_target_id.as_deref() == Some(candidate.target.target.id.as_str()),
                );
            }
            match self
                .run_attempt(
                    candidate,
                    current_admission,
                    sticky_key,
                    credential.clone(),
                    digest.clone(),
                )
                .await
            {
                Attempted::Done(flow) => return flow,
                Attempted::CredentialFailed => {
                    if switches >= MAX_KEY_SWITCHES_PER_TARGET || self.pinned_key_digest.is_some() {
                        // 换 Key 次数用尽或请求强钉原凭据（资源关联）：不切换其他 Key。
                        return Flow::Continue;
                    }
                    switches += 1;
                    let Some(next) = self.choose_next_credential(candidate, digest.as_deref())
                    else {
                        return Flow::Continue;
                    };
                    match self.try_admit(candidate, Some(&next)) {
                        Ok(next_admission) => {
                            digest = Some(next.credential_digest.clone());
                            credential = Some(next);
                            admission = Some(next_admission);
                        }
                        // 新 Key 在忙：这次请求换目标，不原地排队——已经打过一次
                        // 上游了，再等下去不如让别的账号接。
                        Err(_) => return Flow::Continue,
                    }
                }
            }
        }
        Flow::Continue
    }

    /// 换 Key 时挑下一把。
    ///
    /// 刚刚失败的那把已经被结算成"失效"或"额度冷却"，因此会被
    /// [`Self::select_credential`] 自然跳过——不需要在这里显式排除。
    fn choose_next_credential(
        &self,
        candidate: &routing::Candidate,
        just_failed: Option<&str>,
    ) -> Option<Arc<crate::credential::Credential>> {
        // 把刚刚失败的那把显式排除掉：它可能还没被标记成"坏"（上游的拒绝方式
        // 不构成 KeyInvalid），但这一次调用已经用它打失败过（§4.2.1）。
        let picked = self.select_credential(candidate, None, None, just_failed);
        match picked {
            Picked::Ready(next) => Some(next),
            _ => None,
        }
    }

    /// 带着一把已经选定（且已准入）的 Key 发出一次尝试。
    async fn run_attempt(
        &mut self,
        candidate: &routing::Candidate,
        admission: health::Admission,
        sticky_key: &Option<(sticky::Key, sticky::Origin)>,
        credential: Option<Arc<crate::credential::Credential>>,
        digest: Option<String>,
    ) -> Attempted {
        self.active_target = Some(Arc::clone(&candidate.target));
        self.attempted
            .push((candidate.target.target.id.clone(), digest.clone()));
        self.telemetry.attempts += 1;
        self.telemetry.selected_layer = Some(i64::from(candidate.target.priority));
        self.telemetry.multiplier_source = Some(candidate.target.account.multiplier_mode.as_str());
        self.last_retry_after = None;
        self.telemetry.effective = Some(candidate.multiplier);
        self.telemetry.effective_call_price = candidate.call_price;
        self.telemetry.key_id = credential.as_ref().map(|key| key.id.clone());
        self.telemetry.key_label = credential.as_ref().map(|key| key.label.clone());
        // 这一次尝试的上游状态码由 walk_endpoints 内部逐次填写：一个目标可能打
        // 好几次上游（档位重发），每次的拒绝码都不同，最后一次才算这次尝试的。
        // 必须在这里清零，否则上一次尝试的码会粘到下一次的明细上（§6.6）。
        self.telemetry.upstream_status = None;
        self.telemetry.attempt_effort = None;

        // 评分保留目标的完整耗时，投递明细只计本次接口或档位实际花的时间。
        let target_started = Instant::now();
        let mut started = target_started;
        let result = self
            .walk_endpoints(candidate, credential.as_ref(), &mut started)
            .await;

        // 图片端点可能按上游响应形状改了投递方式（见 `attempt`）：成功路径的
        // 结算、评分维度与请求记录都必须用**实际**那一种，否则记录会写"流式"
        // 却按非流式投递，记录页的"首字"也跟着解释不通（§9.3）。
        if let Ok(success) = &result {
            self.streaming = success.streamed;
        }
        let dimension = score::Dimension {
            protocol: self.forward.endpoint.protocol(),
            streaming: self.streaming,
        };
        match result {
            Ok(success) => {
                // 绑定记的是"目标 + Key"：只绑目标会在下次请求时重新抽签，
                // 把上游按凭据隔离的前缀缓存打碎（§4.2.1 的不变量 B）。
                // 强会话键与项目级软亲和键分开写入：后者走 `bind_soft`，避免多条
                // 并发会话在共享 `project_key` 上来回乒乓覆写并刷屏打印迁移日志。
                // 软绑定必须记录上游成功时刻（而非请求刚到达时的 self.now_unix），
                // 否则长思考请求成功时写入过期时间戳会击穿 60 秒活跃防抖窗口。
                let soft_now = crate::storage::now_unix();
                if let Some((key, origin)) = sticky_key {
                    if *origin == sticky::Origin::StablePrefix {
                        self.forward.state.runtime.sticky.bind_soft(
                            key.clone(),
                            &self.forward.group.group.id,
                            &self.forward.logical_model,
                            &candidate.target.target.id,
                            digest.as_deref(),
                            soft_now,
                            self.forward.request_bytes,
                        );
                    } else {
                        self.forward.state.runtime.sticky.bind(
                            key.clone(),
                            &self.forward.group.group.id,
                            &self.forward.logical_model,
                            &candidate.target.target.id,
                            digest.as_deref(),
                            self.now_unix,
                            self.forward.request_bytes,
                        );
                    }
                }
                if let Some(project_key) = self.project_key.as_ref() {
                    self.forward.state.runtime.sticky.bind_soft(
                        project_key.clone(),
                        &self.forward.group.group.id,
                        &self.forward.logical_model,
                        &candidate.target.target.id,
                        digest.as_deref(),
                        soft_now,
                        self.forward.request_bytes,
                    );
                }
                if success.raw_streamed {
                    // 二进制 / 原始流式直通（音频 TTS、SRT/VTT/纯文本转写、非 SSE Gemini 数组流、
                    // 二进制图像）：零 SSE 切帧、零 JSON 解析，但同样挂入统一健康/准入/超时结算。
                    self.telemetry.upstream_status = Some(success.status);
                    self.note_attempt(candidate, started, "ok", None, false);
                    let record = self.record_for(
                        Some(candidate),
                        success.status,
                        None,
                        Some(success.status),
                    );
                    self.recorded
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    Attempted::Done(Flow::Done(settle::settle_raw_stream(
                        success.response,
                        settle::StreamSettlement {
                            state: self.forward.state.clone(),
                            protocol: self.forward.endpoint.protocol(),
                            idle_timeout: Some(
                                self.forward.state.settings.get().stream_idle_timeout,
                            ),
                            keep_alive_interval: None,
                            target_id: candidate.target.target.id.clone(),
                            dimension,
                            target_started,
                            step_started: started,
                            request_started: self.forward.started_at,
                            first_token: success.first_token,
                            first_content: None,
                            first_byte: success.first_byte.or(success.first_token),
                            record,
                            admission: Some(admission),
                            responses: None,
                            upstream_activity: None,
                            translation_report: None,
                            drain_budget: Duration::ZERO,
                            sticky_key: None,
                            project_key: None,
                            billing: (self.forward.endpoint
                                == Endpoint::GeminiStreamGenerateContent)
                                .then(|| settle::BillingContext {
                                    endpoint: self.forward.endpoint,
                                    request_bytes: self.forward.request_bytes,
                                    body: std::sync::Arc::clone(&self.forward.body),
                                    raw: self.forward.raw.clone(),
                                    responses_id: None,
                                }),
                            pending_resource: None,
                        },
                    )))
                } else if self.streaming {
                    // 流式：TPM 回补、性能 EWMA、熔断结果、请求记录与 Responses
                    // 状态链全都等流真正结束再结算（§26.3）。提交时记的那份
                    // 只是"首字延迟"，用它冒充总耗时会系统性高估吞吐。
                    self.telemetry.upstream_status = Some(success.status);
                    self.note_attempt(candidate, started, "ok", None, false);
                    let record = self.record_for(
                        Some(candidate),
                        success.status,
                        None,
                        Some(success.status),
                    );
                    // 异常结束补发的 Responses 终止帧必须用网关 ID（§15.1）；
                    // stream_state 马上要被 move 进 responses，先取出来。
                    let responses_id = success
                        .stream_state
                        .as_ref()
                        .map(|seed| seed.gateway_id.clone());
                    let responses = success
                        .stream_state
                        .map(|seed| settle::ResponsesCompletion {
                            state: self.forward.state.clone(),
                            chain: self.forward.chain.clone(),
                            pending: responses::PendingState {
                                gateway_id: seed.gateway_id,
                                upstream_id: seed.upstream_id,
                                account_id: Some(candidate.target.account.id.clone()),
                                target_id: Some(candidate.target.target.id.clone()),
                                // 创建这条响应用的那把 Key：续写必须回到它
                                // （§15.1，凭据隔离的资源）。
                                key_id: credential.as_ref().map(|key| key.id.clone()),
                                endpoint: Some(seed.endpoint),
                            },
                            delayed_upstream_id: seed.delayed_upstream_id,
                            entry_body: std::sync::Arc::clone(&self.forward.body),
                            retention_days: self.forward.state.settings.get().response_state_days,
                        });
                    // 只有 Chat Completions 的 usage 是「客户端可选」的：网关照例向上游索取
                    // （见 prepare 的 ensure_upstream_usage），客户端没要就不能白给。
                    // Responses / Messages / Gemini / 非 Chat 端点不存在这条额外帧。
                    let strip = self.forward.endpoint.spec().allows_stream_options_usage
                        && !forward_body_requests_usage(&self.forward.body);
                    // 流式请求的落盘与 client_gone 结算正式移交 `settle_stream`，
                    // 解除 Walk 的 Drop 补记以免重复写记录。
                    self.recorded
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    Attempted::Done(Flow::Done(settle::settle_stream(
                        success.response,
                        settle::StreamSettlement {
                            state: self.forward.state.clone(),
                            protocol: self.forward.endpoint.protocol(),
                            // 跨协议在读取真实上游时检查空闲。转换暂未输出不等于上游无活动。
                            idle_timeout: (!self.forward.endpoint.spec().is_image
                                && success.translation_report.is_none())
                            .then(|| self.forward.state.settings.get().stream_idle_timeout),
                            keep_alive_interval: {
                                let interval =
                                    self.forward.state.settings.get().keep_alive_interval;
                                (!interval.is_zero()).then_some(interval)
                            },
                            target_id: candidate.target.target.id.clone(),
                            dimension,
                            target_started,
                            step_started: started,
                            request_started: self.forward.started_at,
                            first_token: success.first_token,
                            // 心跳路径下由响应体记时（§13.4 修订）；其余路径为空。
                            first_content: success.first_content.clone(),
                            // 首字与末次投递的计时起点一致。没有实际内容时留空。
                            first_byte: success.first_byte.or(success.first_token),
                            record,
                            admission: Some(admission),
                            responses,
                            upstream_activity: success.upstream_activity,
                            translation_report: success.translation_report,
                            // 客户端断开后继续读完上游的时限（§26.3 修订）。
                            drain_budget: self.forward.state.settings.get().client_gone_drain,
                            // 流中途失败时按本目标条件解绑，避免客户重试仍被钉死在刚挂的账号。
                            sticky_key: sticky_key.as_ref().map(|(key, _)| key.clone()),
                            project_key: self.project_key.clone(),
                            // 异常结束（EOF / 客户端断开）时按上游口径补发计费终止帧。
                            billing: Some(settle::BillingContext {
                                endpoint: self.forward.endpoint,
                                request_bytes: self.forward.request_bytes,
                                body: std::sync::Arc::clone(&self.forward.body),
                                raw: self.forward.raw.clone(),
                                responses_id,
                            }),
                            pending_resource: (self.forward.endpoint
                                == Endpoint::GeminiInteractions)
                                .then(|| settle::PendingStreamResource {
                                    state: self.forward.state.clone(),
                                    group_id: self.forward.group.group.id.clone(),
                                    kind: upstream::ResourceKind::GeminiInteraction,
                                    account_id: candidate.target.account.id.clone(),
                                    target_id: candidate.target.target.id.clone(),
                                    key_digest: credential
                                        .as_ref()
                                        .map(|key| key.credential_digest.clone())
                                        .unwrap_or_default(),
                                    logical_model: self.forward.logical_model.clone(),
                                    upstream_model: candidate.target.target.upstream_model.clone(),
                                    protocol: self.forward.endpoint.protocol(),
                                    endpoint: self.forward.endpoint,
                                    request_id: self.forward.request_id.clone(),
                                }),
                        },
                        strip,
                    )))
                } else {
                    self.usage_parts = success.usage_parts;
                    self.usage_detail = success.usage_detail;
                    self.telemetry.upstream_status = Some(success.status);
                    self.note_attempt(candidate, started, "ok", None, false);
                    admission.settle(health::Outcome::Success, success.usage_tokens);
                    // 模型无关入口借用候选做账号准入，素材上传耗时不能计入生成模型评分。
                    if !self.forward.chain.meta.model_less {
                        self.forward.state.runtime.perf.observe(
                            &candidate.target.target.id,
                            dimension,
                            &score::Sample {
                                kind: score::SampleKind::Rated,
                                success: true,
                                // 非流式没有真正的首字延迟：拿端到端总耗时冒充首字会与
                                // 输出速度双重计分，并把长回答错误惩罚成“首字慢”。传 None
                                // 后评分侧会对全组无首字的维度动态重归一化权重。
                                first_token: None,
                                total: target_started.elapsed(),
                                output_tokens: success.output_tokens,
                                // 缓存命中率只有非流式才知道——流式在结算时补。
                                cache_hit: success.usage_detail.and_then(stream::cache_hit_rate),
                                sticky_kept: self.telemetry.sticky_kept == Some(true),
                            },
                            self.now_unix,
                        );
                    }
                    Attempted::Done(Flow::Done(self.finish(
                        Some(candidate),
                        success.status,
                        None,
                        Some(success.status),
                        success.response,
                    )))
                }
            }
            Err(AttemptFailure::AcceptedJob {
                error,
                upstream_status,
            }) => {
                tracing::warn!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    endpoint = self.forward.endpoint.as_str(),
                    upstream_status = upstream_status.map(|status| status.as_u16()),
                    detail = %error.message,
                    "不可重放计费请求未确认交付，不重新下单"
                );
                let code = error.code;
                admission.settle(
                    if code == ErrorCode::UpstreamTimeout {
                        health::Outcome::Neutral
                    } else {
                        health::Outcome::Fault
                    },
                    None,
                );
                self.telemetry.upstream_status = upstream_status;
                self.note_attempt(candidate, started, "failed", Some(code), true);
                Attempted::Done(Flow::Done(self.finish(
                    Some(candidate),
                    code.status(),
                    Some(code),
                    upstream_status,
                    error.into_response(),
                )))
            }
            Err(AttemptFailure::MeteredFailure(metered)) => {
                let MeteredFailure {
                    error,
                    upstream_status,
                    usage_tokens,
                    usage_parts,
                    usage_detail,
                } = *metered;
                tracing::warn!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    endpoint = self.forward.endpoint.as_str(),
                    upstream_status = upstream_status.map(|status| status.as_u16()),
                    detail = %error.message,
                    "上游响应已产生用量或输出后失败，原路结算且不重复投递"
                );
                let code = error.code;
                self.usage_parts = usage_parts;
                self.usage_detail = usage_detail;
                admission.settle(
                    match code {
                        ErrorCode::UpstreamTimeout
                        | ErrorCode::CyberPolicy
                        | ErrorCode::ContentFiltered
                        | ErrorCode::ContextLengthExceeded
                        | ErrorCode::SessionUnroutable => health::Outcome::Neutral,
                        _ => health::Outcome::Fault,
                    },
                    usage_tokens,
                );
                self.telemetry.upstream_status = upstream_status;
                self.note_attempt(candidate, started, "failed", Some(code), true);
                let counts_for_perf = !matches!(
                    code,
                    ErrorCode::CyberPolicy
                        | ErrorCode::ContentFiltered
                        | ErrorCode::ContextLengthExceeded
                        | ErrorCode::SessionUnroutable
                );
                if counts_for_perf && !self.forward.chain.meta.model_less {
                    self.forward.state.runtime.perf.observe(
                        &candidate.target.target.id,
                        dimension,
                        &score::Sample {
                            kind: score::SampleKind::Rated,
                            success: false,
                            first_token: None,
                            total: target_started.elapsed(),
                            output_tokens: None,
                            cache_hit: None,
                            sticky_kept: false,
                        },
                        self.now_unix,
                    );
                }
                let response = error.into_response();
                let client_status = response.status();
                Attempted::Done(Flow::Done(self.finish(
                    Some(candidate),
                    client_status,
                    Some(code),
                    upstream_status,
                    response,
                )))
            }
            Err(AttemptFailure::Terminal {
                error,
                upstream_status,
            }) => {
                admission.settle(health::Outcome::Neutral, None);
                // 未归类的上游拒绝仍不推断具体字段。明确的本地参数错误和
                // 需要在客户端重建会话的提示，记录与尝试明细使用同一分类。
                let code = match (error.code, upstream_status) {
                    (ErrorCode::UnsupportedParameter, Some(_)) => None,
                    (code, _) => Some(code),
                };
                let outcome = match code {
                    Some(
                        code @ (ErrorCode::SessionUnroutable
                        | ErrorCode::ContextLengthExceeded
                        | ErrorCode::ContentFiltered),
                    ) => code.as_str(),
                    _ => "failed",
                };
                let mut response = error.into_response();
                // 流式提交前收到的错误可能带 200。记录上游状态，客户端保留错误状态。
                if let Some(status) = upstream_status.filter(|status| !status.is_success()) {
                    *response.status_mut() = status;
                }
                self.telemetry.upstream_status = upstream_status;
                self.note_attempt(candidate, started, outcome, code, true);
                Attempted::Done(Flow::Done(self.finish(
                    Some(candidate),
                    response.status(),
                    code,
                    upstream_status,
                    response,
                )))
            }
            // 内容审核拒绝（§13.3）：上游没开始生成、一个 token 都没消耗，而
            // 同一份请求在别的账号上**能过**——现场 8858B 的请求体在华强北kiro
            // 被拦，3 秒后在 supeai.cc-awsclaude 上 200（2026-10-23）。
            //
            // 所以处置与无法归因的 400 一致：换渠道。三点不同：
            // 1. **不计目标故障**（`Neutral`）：账号没坏，只是不肯处理这份输入，
            //    按 5xx 罚分会把一个健康账号冷却掉，而且冷却了也没用——它还是会拒。
            // 2. **清掉粘性绑定**：现场 9/17 次命中粘在同一个账号上，那段会话每次
            //    重发都被它拒。不清的话"换渠道"只对本次请求生效，下一跳又回去。
            // 3. 只换一次渠道：审核策略是确定的，同一份输入在别的账号上要么过要么
            //    不过，多试几个只是把这几十万字节的请求体再传几遍。
            Err(AttemptFailure::ContentFiltered {
                status,
                message,
                public,
            }) => {
                admission.settle(health::Outcome::Neutral, None);
                self.telemetry.upstream_status = Some(status);
                self.note_attempt(candidate, started, "content_filtered", None, false);
                self.last = Some((
                    ErrorCode::ContentFiltered,
                    format!(
                        "账号「{}」返回 {}：{}",
                        candidate.target.account.name,
                        status.as_u16(),
                        message
                    ),
                ));
                self.last_filtered = Some((status, message, public));
                // 只换一次渠道：审核策略是**确定**的，同一份输入换个账号要么过
                // 要么不过，多试几个只是把几十万字节的请求体再传几遍（§13.3）。
                if self.content_filtered {
                    tracing::warn!(
                        request_id = self.forward.request_id,
                        account = candidate.target.account.name,
                        "换渠道后仍被内容审核拒绝，如实返回"
                    );
                    self.last_opaque = None;
                    return Attempted::Done(Flow::Done(self.filtered_response()));
                }
                self.content_filtered = true;
                for key in sticky_key
                    .iter()
                    .map(|(key, _)| key)
                    .chain(self.project_key.iter())
                {
                    self.forward
                        .state
                        .runtime
                        .sticky
                        .clear_if_target(key, &candidate.target.target.id);
                }
                tracing::warn!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    model = candidate.target.target.upstream_model,
                    upstream_status = status.as_u16(),
                    "上游内容审核拒绝，清掉粘性并换渠道重试"
                );
                // 后面又发生了别的失败：这次审核拒绝不再是本次请求的最终原因。
                self.last_opaque = None;
                Attempted::Done(Flow::Continue)
            }
            // 上游把会话钉在别的渠道上（§13.3）：换账号可能就过。
            //
            // 与内容审核同为"换个来路可能就过"，所以处置一致：**不计目标故障**
            // （账号没坏，罚分会冷却一个健康账号，而且冷却了也没用）、**清掉粘性
            // 绑定**（不清的话下一跳又回到同一个账号，同一段会话被反复拒）。
            //
            // 与审核不同的是**换几次**：审核策略是确定的，同一份输入换个账号要么
            // 过要么不过，试一次就够；而这里赌的是"下一条渠道恰好认得这个会话"，
            // 是概率问题，多试几个目标才有意义。
            Err(AttemptFailure::SessionUnroutable {
                status,
                message,
                public,
            }) => {
                admission.settle(health::Outcome::Neutral, None);
                self.telemetry.upstream_status = Some(status);
                self.note_attempt(candidate, started, "session_unroutable", None, false);
                self.last = Some((
                    ErrorCode::SessionUnroutable,
                    format!(
                        "账号「{}」返回 {}：{}",
                        candidate.target.account.name,
                        status.as_u16(),
                        message
                    ),
                ));
                // 脱敏后的上游原文放进 `last_public`——`fail()` 会读它，
                // 客户端因此能看到"是哪个账号、上游原话是什么"，而不是一句泛化的
                // "目标都失败了"。
                // **不要**写 `last_filtered`：那个字段是内容审核专用的恢复槽，
                // 只被"最后一次失败是 ContentFiltered"的分支消费，写进来也读不到，
                // 反而会在换渠道后残留、干扰后续判定。
                self.last_public = public;
                // 清掉绑定：留着只会让下一跳又回到这个账号（§10.2）。
                for key in sticky_key
                    .iter()
                    .map(|(key, _)| key)
                    .chain(self.project_key.iter())
                {
                    self.forward
                        .state
                        .runtime
                        .sticky
                        .clear_if_target(key, &candidate.target.target.id);
                }
                tracing::warn!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    model = candidate.target.target.upstream_model,
                    upstream_status = status.as_u16(),
                    "上游无法把会话路由回原渠道，清掉粘性并换渠道重试"
                );
                self.last_opaque = None;
                Attempted::Done(Flow::Continue)
            }
            // 无法归因的 400：上游没开始生成、没消耗 token，换一个目标再试
            // （§13.7）。`attempted` 里已经记下这个目标，所以外层不会重复选它。
            //
            // 健康判定用 `Neutral`：这种 400 分不清是客户端请求真的有问题还是
            // 上游此刻抽了，**不能**把账算到目标头上——若是客户端的问题，连累
            // 三个健康目标一起降分正是 §12.3 要避免的那类误判。
            Err(AttemptFailure::OpaqueRejection {
                outcome,
                status,
                upstream_status,
                message,
                public,
            }) => {
                admission.settle(health::Outcome::Neutral, None);
                self.telemetry.upstream_status = Some(upstream_status);
                self.note_attempt(candidate, started, outcome, None, true);
                // 无论还有没有重试预算，都先记下这一次：它是候选耗尽时的兜底说法。
                self.last = Some((
                    ErrorCode::UnsupportedParameter,
                    format!(
                        "账号「{}」返回 {}：{}",
                        candidate.target.account.name,
                        upstream_status.as_u16(),
                        message
                    ),
                ));
                self.last_public = public.clone();
                self.last_opaque = Some(OpaqueRecord {
                    code: ErrorCode::UnsupportedParameter,
                    client_status: status,
                    upstream_status,
                    message,
                    public,
                });
                if let Some(host_key) = upstream_host_key(&candidate.target.account.base_url) {
                    self.opaque_rejected_hosts.insert(host_key);
                }
                if self.opaque_rejection_retries >= MAX_OPAQUE_REJECTION_RETRIES {
                    tracing::warn!(
                        request_id = self.forward.request_id,
                        account = candidate.target.account.name,
                        retries = self.opaque_rejection_retries,
                        upstream_status = upstream_status.as_u16(),
                        outcome,
                        "换渠道重试后上游仍拒绝请求，如实返回"
                    );
                    let response = self.opaque_response();
                    let client_status = response.status();
                    return Attempted::Done(Flow::Done(self.finish(
                        Some(candidate),
                        client_status,
                        None,
                        Some(upstream_status),
                        response,
                    )));
                }
                self.opaque_rejection_retries += 1;
                tracing::info!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    attempt = self.opaque_rejection_retries,
                    upstream_status = upstream_status.as_u16(),
                    "上游拒绝未消耗 token，换渠道重试"
                );
                Attempted::Done(Flow::Continue)
            }
            // 上游返回 413（请求已通过本网关体量上限）：属于该上游自身代理上限，
            // 未消耗 token，不罚账号健康分，优先跨站切换并清掉粘性，避免后续大包反复撞墙。
            Err(AttemptFailure::PayloadTooLarge {
                status,
                message,
                public,
            }) => {
                admission.settle(health::Outcome::Neutral, None);
                self.telemetry.upstream_status = Some(status);
                self.note_attempt(
                    candidate,
                    started,
                    "payload_too_large",
                    Some(ErrorCode::RequestTooLarge),
                    true,
                );
                self.last = Some((
                    ErrorCode::RequestTooLarge,
                    format!(
                        "账号「{}」返回 {}：{}",
                        candidate.target.account.name,
                        status.as_u16(),
                        message
                    ),
                ));
                self.last_public = public.clone();
                self.last_opaque = Some(OpaqueRecord {
                    code: ErrorCode::RequestTooLarge,
                    client_status: status,
                    upstream_status: status,
                    message,
                    public,
                });
                if let Some(host_key) = upstream_host_key(&candidate.target.account.base_url) {
                    self.opaque_rejected_hosts.insert(host_key);
                }
                for key in sticky_key
                    .iter()
                    .map(|(key, _)| key)
                    .chain(self.project_key.iter())
                {
                    self.forward
                        .state
                        .runtime
                        .sticky
                        .clear_if_target(key, &candidate.target.target.id);
                }
                if self.opaque_rejection_retries >= MAX_OPAQUE_REJECTION_RETRIES {
                    tracing::warn!(
                        request_id = self.forward.request_id,
                        account = candidate.target.account.name,
                        retries = self.opaque_rejection_retries,
                        "换渠道重试后上游仍返回 413，如实返回"
                    );
                    let response = self.opaque_response();
                    let status = response.status();
                    return Attempted::Done(Flow::Done(self.finish(
                        Some(candidate),
                        status,
                        Some(ErrorCode::RequestTooLarge),
                        Some(status),
                        response,
                    )));
                }
                self.opaque_rejection_retries += 1;
                tracing::info!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    attempt = self.opaque_rejection_retries,
                    "上游返回 413 未消耗 token，清掉粘性并换渠道重试"
                );
                Attempted::Done(Flow::Continue)
            }
            // 档位阶梯在本目标上走完仍被拒：与无法归因的 400 同处置——上游没
            // 开始生成，换一个渠道再试几乎免费（§14.6、§13.7）。
            //
            // `EffortRejected` 一并接住是防御性的：`walk_endpoints` 现在把
            // 所有"升无可升、试无可试"都翻译成了 `EffortExhausted`，但将来若有人
            // 让这个变体逃出内层循环，行为仍然是"换渠道重试"而不是直接失败。
            Err(
                AttemptFailure::EffortExhausted {
                    status,
                    message,
                    public,
                }
                | AttemptFailure::EffortRejected {
                    status,
                    message,
                    public,
                    ..
                },
            ) => {
                admission.settle(health::Outcome::Neutral, None);
                self.telemetry.upstream_status = Some(status);
                self.note_attempt(candidate, started, "effort_exhausted", None, true);
                // 无论还有没有重试预算，都先记下这一次：它是候选耗尽时的兜底说法。
                self.last = Some((
                    ErrorCode::UnsupportedParameter,
                    format!(
                        "账号「{}」返回 {}：{}",
                        candidate.target.account.name,
                        status.as_u16(),
                        message
                    ),
                ));
                self.last_public = public.clone();
                self.last_opaque = Some(OpaqueRecord {
                    code: ErrorCode::UnsupportedParameter,
                    client_status: status,
                    upstream_status: status,
                    message: message.clone(),
                    public,
                });
                if self.effort_exhausted_retries >= MAX_EFFORT_EXHAUSTED_RETRIES {
                    tracing::warn!(
                        request_id = self.forward.request_id,
                        account = candidate.target.account.name,
                        retries = self.effort_exhausted_retries,
                        upstream_status = status.as_u16(),
                        detail = %message,
                        "换渠道重试后仍是这个思考档位错误，如实返回"
                    );
                    let response = self.opaque_response();
                    let status = response.status();
                    return Attempted::Done(Flow::Done(self.finish(
                        Some(candidate),
                        status,
                        None,
                        Some(status),
                        response,
                    )));
                }
                self.effort_exhausted_retries += 1;
                tracing::info!(
                    request_id = self.forward.request_id,
                    account = candidate.target.account.name,
                    model = candidate.target.target.upstream_model,
                    attempt = self.effort_exhausted_retries,
                    upstream_status = status.as_u16(),
                    "上游 400 未消耗 token，换渠道重试"
                );
                Attempted::Done(Flow::Continue)
            }
            // `walk_endpoints` 已经把端点耗尽翻译成了可切换失败。
            Err(AttemptFailure::EndpointRejected { .. }) => {
                admission.settle(health::Outcome::Neutral, None);
                // 走错门是廉价失败：不计入尝试预算（§13.1）。
                self.note_attempt(candidate, started, "missing_endpoint", None, false);
                Attempted::Done(Flow::Continue)
            }
            Err(AttemptFailure::Switchable {
                code,
                message,
                upstream_status,
                retry_after,
                upstream_body,
                fault,
                key_invalid,
                quota_exhausted,
            }) => {
                let shared_key = admission.is_shared_key();
                let key: &str = credential.as_ref().map(|c| c.secret.as_ref()).unwrap_or("");
                let redactor = crate::security::redact::ErrorRedactor::new(
                    &candidate.target.account.name,
                    &candidate.target.account.base_url,
                    key,
                );
                let payload = upstream_body
                    .as_deref()
                    .and_then(|bytes| serde_json::from_slice(bytes).ok());
                let attempt_outcome = if upstream_status == Some(StatusCode::FORBIDDEN) {
                    forbidden_outcome(payload.as_ref())
                } else {
                    "failed"
                };
                self.last_public = Some(match payload {
                    Some(ref value) => redactor.payload(value),
                    None => redactor.message(&message),
                });
                let mut outcome = classify_outcome(
                    code,
                    upstream_status,
                    retry_after,
                    fault,
                    self.forward.endpoint.is_native_only(),
                );
                // 只有允许短暂退避的请求能为后续同类请求建立等待窗口。
                if outcome == health::Outcome::ModelOutage
                    && (shared_key || !self.may_delay_model_outage(candidate))
                {
                    outcome = health::Outcome::Fault;
                }
                // 401 与 403 分开看（§12.3）。判据只作用于这两个状态码：402/429
                // 根本不是"凭据不对"的信号，拿它们去查正文会把已经判定的额度耗尽
                // 与限流降级成普通故障，而它们的 `Retry-After` 正等着被消费。
                // 正文已明确证实余额/配额耗尽时，忽略误导性 `Retry-After`，统一走
                // `QuotaExhausted` 指数退避并立即换 Key / 换渠道。
                if key_invalid {
                    outcome = health::Outcome::KeyInvalid;
                } else if quota_exhausted {
                    outcome = health::Outcome::QuotaExhausted { retry_after: None };
                } else if !shared_key
                    && !self.forward.endpoint.is_native_only()
                    && self.forward.chain.reference.is_none()
                    && self.pinned_key_digest.is_none()
                    && matches!(outcome, health::Outcome::Fault)
                    && code == ErrorCode::UpstreamExhausted
                    && upstream_status == Some(StatusCode::SERVICE_UNAVAILABLE)
                    && let Some(wait) = retry_after.filter(|d| !d.is_zero())
                {
                    outcome = health::Outcome::ServiceUnavailable { retry_after: wait };
                } else if fault == TargetFault::ByStatus
                    && !matches!(outcome, health::Outcome::RateLimited { .. })
                    && let Some(status) = upstream_status
                    && matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                {
                    outcome = credential_outcome(
                        status,
                        retry_after,
                        upstream_body.as_deref().unwrap_or(&[]),
                    );
                }
                // 同账号的多个别名可能共用被拒的凭据。在明确凭据失效、额度耗尽，以及
                // 多 Key 账号收到单 Key 限流（429）时跨目标去重并立刻尝试同账号其他 Key，
                // 避免在仍有健康 Key 时提前切走或向客户暴露 429；单 Key 普通 429 仍只冷当前模型。
                let retry_other_key_on_rate_limit =
                    matches!(outcome, health::Outcome::RateLimited { .. })
                        && shared_key
                        && self.pinned_key_digest.is_none()
                        && credential.is_some();
                if matches!(outcome, health::Outcome::KeyInvalid)
                    || matches!(outcome, health::Outcome::QuotaExhausted { .. })
                    || retry_other_key_on_rate_limit
                {
                    self.last_retry_after = retry_after;
                    if let Some(key) = &credential {
                        let entry = (key.account_id.clone(), key.credential_digest.clone());
                        if retry_other_key_on_rate_limit {
                            self.rate_limited_keys.push(entry);
                        } else {
                            self.rejected_keys.push(entry);
                        }
                    }
                    admission.settle_with_diag(
                        outcome,
                        None,
                        Some(code.as_str()),
                        upstream_status.map(|s| s.as_u16()),
                    );
                    self.last_opaque = None;
                    self.last = Some((code, message));
                    self.telemetry.upstream_status = upstream_status;
                    self.note_attempt(candidate, started, attempt_outcome, Some(code), false);
                    tracing::warn!(
                        request_id = self.forward.request_id,
                        target = candidate.target.target.id,
                        account = candidate.target.account.name,
                        key = self.telemetry.key_label.as_deref().unwrap_or("-"),
                        upstream_status = upstream_status.map(|s| s.as_u16()),
                        error_code = code.as_str(),
                        "本次请求已排除被上游拒绝的凭据"
                    );
                    return Attempted::CredentialFailed;
                }
                admission.settle_with_diag(
                    outcome,
                    None,
                    Some(code.as_str()),
                    upstream_status.map(|s| s.as_u16()),
                );
                self.last_retry_after = retry_after;
                // 连接都没建立、上游没给状态码的 exhausted 属于廉价失败，
                // 不计入尝试预算（§13.1）。
                let cheap = upstream_status.is_none() && code == ErrorCode::UpstreamExhausted;
                self.telemetry.upstream_status = upstream_status;
                self.note_attempt(candidate, started, attempt_outcome, Some(code), !cheap);
                // 慢到超时不熔断，但可靠性得分必须反映它（§12.1）。
                let counts_for_perf = !matches!(outcome, health::Outcome::Neutral)
                    || code == ErrorCode::UpstreamTimeout;
                if counts_for_perf && !self.forward.chain.meta.model_less {
                    self.forward.state.runtime.perf.observe(
                        &candidate.target.target.id,
                        dimension,
                        &score::Sample {
                            kind: score::SampleKind::Rated,
                            success: false,
                            // 走到这里已经排除了"与目标健康无关"的中性失败，
                            // 所以这一次必须反映在可靠性上（§12.1）。
                            first_token: None,
                            total: target_started.elapsed(),
                            output_tokens: None,
                            // 失败请求没有用例可算命中率。
                            cache_hit: None,
                            sticky_kept: false,
                        },
                        self.now_unix,
                    );
                }
                // 首字前的业务拒绝（安全策略、内容审核、会话不可路由）以 Neutral 结算、
                // 不会冷却目标；若保留强粘性/项目粘性，候选耗尽后下次请求仍会先落回
                // 同一个拒绝渠道。这里按目标条件解绑，后续候选成功时仍会正常重绑。
                if matches!(
                    code,
                    ErrorCode::CyberPolicy
                        | ErrorCode::ContentFiltered
                        | ErrorCode::SessionUnroutable
                ) {
                    for key in sticky_key
                        .iter()
                        .map(|(key, _)| key)
                        .chain(self.project_key.iter())
                    {
                        self.forward
                            .state
                            .runtime
                            .sticky
                            .clear_if_target(key, &candidate.target.target.id);
                    }
                }
                tracing::warn!(
                    request_id = self.forward.request_id,
                    target = candidate.target.target.id,
                    account = candidate.target.account.name,
                    upstream_status = upstream_status.map(|s| s.as_u16()),
                    error_code = code.as_str(),
                    detail = %crate::security::redact::text(&message),
                    "目标尝试失败，切换到下一个候选"
                );
                self.last = Some((code, message));
                // 后面又发生了**别的**失败：之前那个无法归因的 400 不再是本次
                // 请求的最终原因，留着会在候选耗尽时把它当成结论报出去，把
                // 真正的原因（限流、超时……）吞掉，客户端的重试行为也跟着错。
                self.last_opaque = None;
                Attempted::Done(Flow::Continue)
            }
        }
    }

    /// 按 §14.3 的顺序试这个目标的端点。
    ///
    /// 404/405 只影响本次端点尝试，不能据此屏蔽后续请求或其他模型。
    /// 每个端点最多尝试一次；没有可用转换时保留上游原始错误。
    async fn walk_endpoints(
        &mut self,
        candidate: &routing::Candidate,
        credential: Option<&Arc<crate::credential::Credential>>,
        step_started: &mut Instant,
    ) -> Result<Success, AttemptFailure> {
        let key_digest = credential.map(|key| key.credential_digest.as_str());
        let mut plan = candidate.endpoints.clone();
        let mut rejected = Vec::new();
        let mut last_rejection = None;

        for _ in 0..endpoints::MAX_ENDPOINTS_PER_TARGET {
            let Some(choice) = plan.first().cloned() else {
                break;
            };
            // 确实转到下一个端点时才单独记录拒绝。没有后续端点时，
            // 末次拒绝由 run_attempt 结算，不能重复记录或多算目标数。
            if let Some(AttemptFailure::Switchable {
                upstream_status: Some(status),
                ..
            }) = last_rejection.take()
            {
                self.telemetry.upstream_status = Some(status);
                self.note_attempt(candidate, *step_started, "missing_endpoint", None, false);
                *step_started = Instant::now();
                self.telemetry.upstream_status = None;
                self.telemetry.endpoint = Some(choice.endpoint);
                self.telemetry.attempt_effort = None;
            }
            let prep_budget = self.deadline.saturating_duration_since(Instant::now());
            if prep_budget.is_zero() {
                return Err(AttemptFailure::Switchable {
                    code: ErrorCode::UpstreamTimeout,
                    message: "请求总超时预算已耗尽（准备请求阶段）".into(),
                    upstream_status: None,
                    retry_after: None,
                    upstream_body: None,
                    fault: TargetFault::ByStatus,
                    key_invalid: false,
                    quota_exhausted: false,
                });
            }
            let mut prepared = match tokio::time::timeout(
                prep_budget,
                self.prepare(candidate, &choice, key_digest, None),
            )
            .await
            {
                Ok(res) => res?,
                Err(_) => {
                    return Err(AttemptFailure::Switchable {
                        code: ErrorCode::UpstreamTimeout,
                        message: "准备请求及拉取参考素材超时".into(),
                        upstream_status: None,
                        retry_after: None,
                        upstream_body: None,
                        fault: TargetFault::ByStatus,
                        key_invalid: false,
                        quota_exhausted: false,
                    });
                }
            };
            let mut effort_retries = MAX_EFFORT_RETRIES;
            // 本轮已经发出去过的形状。只比「和上一次不同」挡不住 A→B→A 的往复
            // （2026-10-15 现场：high → xhigh → max → xhigh，第三次重发回到一个
            // 已经被拒的档位，白撞一次上游）。
            let mut sent_shapes = vec![adaptive_shape(&prepared.body)];
            loop {
                let timeout = self.deadline.saturating_duration_since(Instant::now());
                self.telemetry.endpoint = Some(prepared.endpoint);
                self.telemetry.degraded = prepared.degraded.clone();
                // `sent_effort` 只喂"这一档在这个账号上可用"的证据，那是
                // Anthropic 自适应契约的判定依据；另两个协议的档位只进尝试明细。
                self.telemetry.sent_effort = adaptive_shape(&prepared.body).effort;
                self.telemetry.attempt_effort = body_effort(&prepared.body);

                match attempt(
                    self.forward,
                    &candidate.target,
                    credential,
                    &prepared,
                    self.streaming,
                    timeout,
                    step_started,
                )
                .await
                {
                    Err(AttemptFailure::EffortRejected {
                        rejected,
                        status,
                        message,
                        public,
                    }) => {
                        // 记下这一档被拒，再按新的事实重发**一次**。
                        //
                        // 重发的内容一定与上一次不同：被拒的那一档在解析器里
                        // 已经变成"升到已确认可用的更高档"或"不指定"。若换算
                        // 结果还是原来那一档（说明没有任何新事实可用），就没有
                        // 理由再打一次上游——但也不该直接失败：同一个模型名下
                        // 可能还有实现不同的渠道（§14.6）。
                        let exhausted = AttemptFailure::EffortExhausted {
                            status,
                            message,
                            public,
                        };
                        if effort_retries == 0 || Instant::now() >= self.deadline {
                            return Err(exhausted);
                        }
                        effort_retries -= 1;
                        // 重新准备失败时**报上游这次的拒绝**，而不是把准备阶段的
                        // 错误抛出去：上游的 400 才是客户端这次请求真正遇到的
                        // 问题，准备阶段的失败只是"没能替它换一档重试"。
                        let Ok(next) = self
                            .prepare(candidate, &choice, key_digest, Some(rejected))
                            .await
                        else {
                            return Err(exhausted);
                        };
                        // 这个形状本轮已经发过就不重发：拿同一个请求再撞一次是
                        // 白费上游。比的是**本轮全部**已发形状，不是相邻两次——
                        // A→B→A 的往复每一跳都与上一次不同，旧写法放它过去。
                        let next_shape = adaptive_shape(&next.body);
                        if sent_shapes.contains(&next_shape) {
                            return Err(exhausted);
                        }
                        sent_shapes.push(next_shape);
                        prepared = next;
                        // 这一次重发是**白烧的一轮上游往返**：记下来，请求记录与
                        // 请求页才看得出"一次请求打了 4 次上游"（§14.6）。
                        self.telemetry.effort_retries += 1;
                        // 被拒的那一次上游调用也要在尝试明细里留痕：只记最终
                        // 那次的话，重发的延迟与上游状态码在库里就查不到了。
                        self.telemetry.upstream_status = Some(status);
                        self.note_attempt(candidate, *step_started, "effort_retry", None, false);
                        *step_started = Instant::now();
                        self.telemetry.upstream_status = None;
                        tracing::info!(
                            request_id = self.forward.request_id,
                            account = candidate.target.account.name,
                            model = candidate.target.target.upstream_model,
                            rejected_effort = rejected.as_str(),
                            sent_effort = body_effort(&prepared.body)
                                .map(Effort::as_str)
                                .unwrap_or("默认"),
                            "上游不接受这个思考档位，改按可用档位重发"
                        );
                        continue;
                    }
                    Err(
                        failure @ AttemptFailure::Switchable {
                            code: ErrorCode::UpstreamExhausted,
                            upstream_status:
                                Some(StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED),
                            quota_exhausted: false,
                            key_invalid: false,
                            fault: TargetFault::ByStatus,
                            ..
                        },
                    ) if rejected.is_empty() && prepared.endpoint == Endpoint::Responses => {
                        let Some(chat) = self.recovery_chat_choice(candidate) else {
                            return Err(failure);
                        };
                        rejected.push(prepared.endpoint);
                        last_rejection = Some(failure);
                        plan = vec![chat];
                    }
                    Err(AttemptFailure::EndpointRejected { status, body }) => {
                        rejected.push(prepared.endpoint);
                        tracing::info!(
                            request_id = self.forward.request_id,
                            account = candidate.target.account.name,
                            model = candidate.target.target.upstream_model,
                            endpoint = prepared.endpoint.as_str(),
                            upstream_status = status.as_u16(),
                            "本次请求的端点被拒绝，尝试其他可表达的端点"
                        );
                        let next_plan =
                            self.endpoint_plan(candidate, &rejected).unwrap_or_default();
                        // 辅助端点（count_tokens / compact / input_tokens / 无备胎的图片视频）：
                        // 只有当前目标确实没有其它可适配端点时才立刻切换下一个候选；
                        // 若同目标同时声明了跨协议适配器（例如 native_images + chat_images），
                        // 继续在当前目标上尝试下一端点。
                        if self.forward.endpoint.is_native_only() && next_plan.is_empty() {
                            tracing::info!(
                                request_id = self.forward.request_id,
                                account = candidate.target.account.name,
                                model = candidate.target.target.upstream_model,
                                endpoint = self.forward.endpoint.path(),
                                upstream_status = status.as_u16(),
                                "辅助端点在当前目标上不存在，换下一个候选"
                            );
                            return Err(AttemptFailure::Switchable {
                                code: ErrorCode::UnsupportedParameter,
                                message: format!(
                                    "当前模型不支持 /{} 端点",
                                    self.forward.endpoint.path()
                                ),
                                upstream_status: Some(status),
                                retry_after: None,
                                upstream_body: Some(body),
                                fault: TargetFault::ByStatus,
                                key_invalid: false,
                                quota_exhausted: false,
                            });
                        }
                        let detail = upstream_error_message(&body)
                            .map(|message| format!("：{message}"))
                            .unwrap_or_default();
                        let failure = AttemptFailure::Switchable {
                            code: ErrorCode::UpstreamExhausted,
                            message: format!(
                                "账号「{}」的 {} 返回 {}{}；本次请求没有其他可用端点",
                                candidate.target.account.name,
                                prepared.endpoint.as_str(),
                                status.as_u16(),
                                detail,
                            ),
                            upstream_status: Some(status),
                            retry_after: None,
                            upstream_body: Some(body),
                            fault: TargetFault::ByStatus,
                            key_invalid: false,
                            quota_exhausted: false,
                        };
                        last_rejection = Some(failure);
                        plan = next_plan;
                    }
                    other => return other,
                }
                break;
            }
            if Instant::now() >= self.deadline {
                break;
            }
        }

        Err(last_rejection.unwrap_or_else(|| {
            AttemptFailure::switchable(
                ErrorCode::UpstreamExhausted,
                format!(
                    "账号「{}」没有可用于本次请求的端点",
                    candidate.target.account.name
                ),
            )
        }))
    }

    /// 所有目标均异常时，首选 Responses 的账号也可能只开放了 Chat。
    /// 仅限允许协议适配且可无损表达的独立请求。保留同一账号、模型与凭据。
    fn recovery_chat_choice(&self, candidate: &routing::Candidate) -> Option<Choice> {
        let account = &candidate.target.account;
        if !candidate.fallback_probe
            || !account.adaptive_protocol
            || account.preferred_protocol != Protocol::OpenAiResponses
            || self.forward.endpoint != Endpoint::Responses
            || self.forward.raw.is_some()
            || self.forward.chain.reference.is_some()
            || self.forward.chain.pinned.is_some()
            || self.pinned_key_digest.is_some()
        {
            return None;
        }
        self.endpoint_plan(candidate, &[Endpoint::Responses])?
            .into_iter()
            .find(|choice| choice.endpoint == Endpoint::ChatCompletions && choice.is_lossless())
    }

    /// 仅处理无状态的非流式文本推理。已有状态、流式、后台任务与按次目标不借用该等待窗口。
    fn may_delay_model_outage(&self, candidate: &routing::Candidate) -> bool {
        // 托管任务在执行前会从正文移除 background，须以内部任务标记为准。
        self.forward.chain.task_response.is_none()
            && self.forward.chain.reference.is_none()
            && self.forward.chain.pinned.is_none()
            && self.pinned_key_digest.is_none()
            && !self.streaming
            && candidate.call_price.is_none()
            && is_token_inference_request(self.forward, &candidate.target)
    }

    /// 原生快路径只预排首个端点。按 walk_endpoints 的拒绝规则补齐第二跳，
    /// 让仅限原生的请求与可转换请求分别试探。404 和 405 共用同一转换规则。
    fn fallback_endpoints(
        &self,
        candidate: &routing::Candidate,
    ) -> [Option<Endpoint>; endpoints::MAX_ENDPOINTS_PER_TARGET] {
        let first = candidate.endpoints.first().map(|choice| choice.endpoint);
        let second = first.and_then(|endpoint| {
            if !endpoints::may_try_other_endpoint(&candidate.target.account, endpoint, 404) {
                return self
                    .recovery_chat_choice(candidate)
                    .map(|choice| choice.endpoint);
            }
            let plan = self.endpoint_plan(candidate, &[endpoint])?;
            plan.first().map(|choice| choice.endpoint)
        });
        [first, second]
    }

    /// 只排除当前请求已经拒绝过的端点。
    fn endpoint_plan(
        &self,
        candidate: &routing::Candidate,
        rejected: &[Endpoint],
    ) -> Option<Vec<Choice>> {
        endpoints::choices_with_media(
            &candidate.target.account,
            candidate.target.effective_media_capabilities(),
            self.forward.endpoint,
            self.translation,
            &self.forward.state.runtime.evidence,
            self.forward.group.group.allow_degrade,
            Instant::now(),
            rejected,
        )
        .ok()
    }

    /// 为一次尝试准备请求体：状态链收尾 + 跨协议转换 + 模型名改写。
    ///
    /// 原生续链（回到原账号的原生 Responses 端点）把引用改写成上游 ID；
    /// 其余候选走可重放的合并体。既续不了链又没有合并体，说明这次引用
    /// 无法被该候选满足——换下一个（§15.2）。
    ///
    /// 准备一次尝试；`just_rejected` 是刚刚被上游拒掉的档位（如果有）。
    ///
    /// 档位换算需要知道**客户端要的是哪一档**，而那一档只有发射时才从请求体里
    /// 读得出来，所以这里把"账号上这个模型能接受什么"包成一个解析器交给
    /// [`align_thinking`]，由它在拿到客户端意图之后再定这次该发哪一档（§14.6）。
    async fn prepare(
        &self,
        candidate: &routing::Candidate,
        choice: &Choice,
        key_digest: Option<&str>,
        just_rejected: Option<Effort>,
    ) -> Result<Prepared, AttemptFailure> {
        let evidence = &self.forward.state.runtime.evidence;
        let account_id = &candidate.target.account.id;
        let upstream_model = &candidate.target.target.upstream_model;
        let now = Instant::now();
        // 刚被拒的那一档要立刻算进决策：这次重发不能原样再发一遍。
        if let Some(rejected) = just_rejected {
            evidence.note_effort_rejected(account_id, upstream_model, rejected, now);
        }
        // 快照按值带进发射：它 `Copy` 且与锁无关，闭包因此能安全跨 `await`。
        let facts = evidence.effort_facts(account_id, upstream_model, now);
        self.prepare_inner(candidate, choice, key_digest, Some(facts))
            .await
    }

    async fn prepare_inner(
        &self,
        candidate: &routing::Candidate,
        choice: &Choice,
        key_digest: Option<&str>,
        facts: Option<EffortFacts>,
    ) -> Result<Prepared, AttemptFailure> {
        let target_protocol = choice.endpoint.protocol();
        let downstream = self.forward.endpoint.protocol();
        let chain = &self.forward.chain;

        // 跨协议媒体适配（生图 ↔ Chat、OpenAI Videos ↔ Ark Video Tasks）。
        if let Some(adapter) = choice.media_adapter {
            let upstream_model = &candidate.target.target.upstream_model;
            let terminal_err = |msg: String| AttemptFailure::Terminal {
                error: GatewayError::new(ErrorCode::UnsupportedParameter, msg)
                    .with_protocol(downstream)
                    .with_request_id(self.forward.request_id.as_str()),
                upstream_status: None,
            };
            return match adapter {
                endpoints::MediaAdapter::ImagesToChat => {
                    let body = media::build_chat_image_request(
                        &self.forward.body,
                        self.forward.raw.as_ref(),
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::ImagesToGemini => {
                    let body = media::build_gemini_image_request(
                        &self.forward.state,
                        candidate.target.account.allow_private_network,
                        &self.forward.body,
                        self.forward.raw.as_ref(),
                    )
                    .await
                    .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::ImagesToGeminiImagen => {
                    let body = media::build_gemini_imagen_request(&self.forward.body)
                        .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::ChatToImages => {
                    let body =
                        media::build_images_request_from_chat(&self.forward.body, upstream_model)
                            .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::ChatToGeminiImages => {
                    let body = media::build_gemini_image_request_from_chat(
                        &self.forward.state,
                        candidate.target.account.allow_private_network,
                        &self.forward.body,
                    )
                    .await
                    .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::ChatToGeminiImagen => {
                    let body = media::build_gemini_imagen_request_from_chat(&self.forward.body)
                        .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::GeminiToImages => {
                    let body =
                        media::build_images_request_from_gemini(&self.forward.body, upstream_model)
                            .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::GeminiImagenToImages => {
                    let body =
                        media::build_images_request_from_imagen(&self.forward.body, upstream_model)
                            .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: None,
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::OpenAiVideosToArk => {
                    let (body, meta) = media::build_ark_video_request_from_openai(
                        &self.forward.body,
                        self.forward.raw.as_ref(),
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: Some(meta),
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::ArkVideosToOpenAi => {
                    let (payload, meta) = media::build_openai_video_request_from_ark(
                        &self.forward.state,
                        candidate.target.account.allow_private_network,
                        &self.forward.body,
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    match payload {
                        media::AdaptedUpstreamPayload::Json(body) => Ok(Prepared {
                            endpoint: choice.endpoint,
                            body,
                            multipart_model: None,
                            adapted_multipart: None,
                            media_adapter: Some(adapter),
                            video_meta: Some(meta),
                            degraded: Vec::new(),
                        }),
                        media::AdaptedUpstreamPayload::Multipart { content_type, body } => {
                            let ct = HeaderValue::from_str(&content_type).map_err(|_| {
                                terminal_err("构造 multipart Content-Type 失败".into())
                            })?;
                            Ok(Prepared {
                                endpoint: choice.endpoint,
                                body: serde_json::Value::Null,
                                multipart_model: None,
                                adapted_multipart: Some((ct, body)),
                                media_adapter: Some(adapter),
                                video_meta: Some(meta),
                                degraded: Vec::new(),
                            })
                        }
                    }
                }
                endpoints::MediaAdapter::OpenAiVideosToMinimax => {
                    let (body, meta) = media::build_minimax_video_request_from_openai(
                        &self.forward.body,
                        self.forward.raw.as_ref(),
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: Some(meta),
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::MinimaxToOpenAiVideos => {
                    let (payload, meta) = media::build_openai_video_request_from_minimax(
                        &self.forward.state,
                        candidate.target.account.allow_private_network,
                        &self.forward.body,
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    match payload {
                        media::AdaptedUpstreamPayload::Json(body) => Ok(Prepared {
                            endpoint: choice.endpoint,
                            body,
                            multipart_model: None,
                            adapted_multipart: None,
                            media_adapter: Some(adapter),
                            video_meta: Some(meta),
                            degraded: Vec::new(),
                        }),
                        media::AdaptedUpstreamPayload::Multipart { content_type, body } => {
                            let ct = HeaderValue::from_str(&content_type).map_err(|_| {
                                terminal_err("构造 multipart Content-Type 失败".into())
                            })?;
                            Ok(Prepared {
                                endpoint: choice.endpoint,
                                body: serde_json::Value::Null,
                                multipart_model: None,
                                adapted_multipart: Some((ct, body)),
                                media_adapter: Some(adapter),
                                video_meta: Some(meta),
                                degraded: Vec::new(),
                            })
                        }
                    }
                }
                endpoints::MediaAdapter::OpenAiVideosToGeminiVeo => {
                    let (body, meta) = media::build_gemini_veo_request_from_openai(
                        &self.forward.state,
                        candidate.target.account.allow_private_network,
                        &self.forward.body,
                        self.forward.raw.as_ref(),
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    Ok(Prepared {
                        endpoint: choice.endpoint,
                        body,
                        multipart_model: None,
                        adapted_multipart: None,
                        media_adapter: Some(adapter),
                        video_meta: Some(meta),
                        degraded: Vec::new(),
                    })
                }
                endpoints::MediaAdapter::GeminiVeoToOpenAiVideos => {
                    let (payload, meta) = media::build_openai_video_request_from_gemini_veo(
                        &self.forward.state,
                        candidate.target.account.allow_private_network,
                        &self.forward.body,
                        upstream_model,
                    )
                    .await
                    .map_err(terminal_err)?;
                    match payload {
                        media::AdaptedUpstreamPayload::Json(body) => Ok(Prepared {
                            endpoint: choice.endpoint,
                            body,
                            multipart_model: None,
                            adapted_multipart: None,
                            media_adapter: Some(adapter),
                            video_meta: Some(meta),
                            degraded: Vec::new(),
                        }),
                        media::AdaptedUpstreamPayload::Multipart { content_type, body } => {
                            let ct = HeaderValue::from_str(&content_type).map_err(|_| {
                                terminal_err("构造 multipart Content-Type 失败".into())
                            })?;
                            Ok(Prepared {
                                endpoint: choice.endpoint,
                                body: serde_json::Value::Null,
                                multipart_model: None,
                                adapted_multipart: Some((ct, body)),
                                media_adapter: Some(adapter),
                                video_meta: Some(meta),
                                degraded: Vec::new(),
                            })
                        }
                    }
                }
            };
        }

        // multipart 请求没有可用的 JSON 转换路径：只在存在非文件 `model` part 且需要
        // 映射模型时流式替换对应区间，其余 boundary、文件头与文件字节全部零修改透传。
        if let Some(raw) = self.forward.raw.as_ref() {
            let multipart_model = if !raw.summary.model_value_spans.is_empty()
                && !self.forward.chain.meta.model_less
            {
                let upstream_model = &candidate.target.target.upstream_model;
                if let Err(error) =
                    crate::gateway::multipart::validate_model_replacement(upstream_model)
                {
                    tracing::warn!(
                        request_id = self.forward.request_id,
                        model = upstream_model,
                        detail = %error,
                        "multipart 请求体无法改写上游模型名"
                    );
                    return Err(AttemptFailure::Terminal {
                        error: GatewayError::new(
                            ErrorCode::UnsupportedParameter,
                            "上游模型名包含 multipart 不安全字符",
                        )
                        .with_protocol(downstream)
                        .with_request_id(self.forward.request_id.as_str()),
                        upstream_status: None,
                    });
                }
                Some(Some(upstream_model.clone()))
            } else {
                Some(None)
            };
            return Ok(Prepared {
                endpoint: choice.endpoint,
                body: (*self.forward.body).clone(),
                multipart_model,
                adapted_multipart: None,
                media_adapter: None,
                video_meta: None,
                degraded: Vec::new(),
            });
        }

        let native_continuation = matches!(&chain.pinned, Some(pinned)
            if pinned.account_id == candidate.target.account.id
                && key_digest == Some(pinned.key_digest.as_str())
                && downstream == target_protocol);
        let mut degraded: Vec<String> = Vec::new();
        let expired = || {
            AttemptFailure::switchable(
                ErrorCode::ResponseStateExpired,
                format!(
                    "响应状态 {} 不存在或已过期，无法继续会话",
                    chain.reference.as_deref().unwrap_or("")
                ),
            )
        };

        let mut prepared_body = if native_continuation {
            let pinned = chain.pinned.as_ref().expect("native_continuation 已判定");
            let mut body = (*self.forward.body).clone();
            responses::rewrite_reference(&mut body, &pinned.upstream_id);
            body
        } else if chain.reference.is_some() && chain.merged.is_none() {
            // 带着引用却既不能原生续链也没有正文：不能装作新对话。
            return Err(expired());
        } else {
            let emitted = self.translation.emit(target_protocol).map_err(|reason| {
                // 资格过滤已经排除过这种情况；真走到这里说明请求本身表达不了。
                tracing::warn!(
                    request_id = self.forward.request_id,
                    model = candidate.target.target.upstream_model,
                    downstream = ?self.forward.endpoint.protocol(),
                    upstream = ?target_protocol,
                    detail = %reason,
                    "请求无法转换成目标协议的表达"
                );
                AttemptFailure::Terminal {
                    error: GatewayError::new(ErrorCode::UnsupportedParameter, reason.to_string())
                        .with_protocol(downstream)
                        .with_request_id(self.forward.request_id.as_str()),
                    upstream_status: None,
                }
            })?;
            // 原生透传的发射结果是独占的，直接移动大正文。只有共享的跨协议缓存才复制。
            let emitted = Arc::unwrap_or_clone(emitted);
            degraded = emitted.degraded;
            emitted.body
        };
        let body = &mut prepared_body;
        // 同协议透传不经过转换器，别的渠道留下的不可重放状态要在这里摘掉。
        // 摘的是**历史**思考块，不是思考档位：记成 `thinking_history`，免得和
        // `effort`（档位被折/被换）在记录页上混成同一个"降级"（§14.8）。
        if downstream == target_protocol && strip_foreign_replay_state(body, downstream) {
            let capability = "thinking_history".to_string();
            if !degraded.contains(&capability) {
                degraded.push(capability);
            }
        }
        let spec = choice.endpoint.spec();
        rewrite_body_model_for_endpoint(
            choice.endpoint,
            spec,
            body,
            &self.forward.group,
            &self.forward.logical_model,
            &candidate.target.target.upstream_model,
            self.forward.chain.meta.model_less,
        );
        // 原生 JSON 生图请求的参数规范化（参考图字段别名与清晰度/画幅换算）。
        if spec.is_image {
            media::normalize_image_request(body);
        }
        // 逻辑模型名常常只是一个别名，发射时按它猜出来的思考契约可能与真正要
        // 发出去的上游模型不一致。这里按上游模型名再对齐一次：新模型不接受
        // 手工预算形状，老模型也不认识 adaptive（§14.6）。
        if target_protocol == Protocol::AnthropicMessages
            && let Some(object) = body.as_object_mut()
        {
            let mut extra = degrade::Degradations::default();
            crate::protocol::anthropic::align_thinking(
                object,
                &candidate.target.target.upstream_model,
                downstream,
                self.translation.thinking().as_ref(),
                facts,
                &mut extra,
            );
            for name in extra.into_list() {
                if !degraded.contains(&name) {
                    degraded.push(name);
                }
            }
        }
        // 只有 Chat Completions 支持 `stream_options.include_usage`：同协议快路径
        // 不经过 `emit_request`，所以在这里补一次；所有非 Chat 端点（图片、视频、
        // 音频、Completions、Gemini、Anthropic 等）绝不注入该字段。
        if self.streaming && spec.allows_stream_options_usage {
            ensure_upstream_usage(body);
        }
        Ok(Prepared {
            endpoint: choice.endpoint,
            body: prepared_body,
            multipart_model: None,
            adapted_multipart: None,
            media_adapter: None,
            video_meta: None,
            degraded,
        })
    }

    /// 占一个分组排队名额；容量已满时返回 `None`（§13.6）。
    fn enter_queue(&self) -> Option<queue::QueueTicket> {
        let group = &self.forward.group.group;
        self.forward
            .state
            .runtime
            .queues
            .enter(&group.id, group.queue_capacity)
    }

    /// 计划因冷却而失败时，等到冷却结束再重排（§13.6）。
    ///
    /// `wait` 是被拦目标里最早的恢复时间，直接睡到那一刻：冷却没有可等的信号量，
    /// 没有谁会在恢复时叫醒我们，但也不必轮询——算出终点就能一次睡准。
    ///
    /// 等不起就立刻失败：等太久既占住排队名额，又会把可重试的 503 拖成超时。
    /// 返回 `false` 表示这次没等到，调用方按原来的失败返回。
    async fn await_recovery(
        &mut self,
        wait: Duration,
        ticket: &mut Option<queue::QueueTicket>,
    ) -> bool {
        let until = Instant::now() + wait + RETRY_AFTER_MARGIN;
        let budget = (self.forward.started_at + RECOVERY_WAIT)
            .min(self.queue_deadline)
            .min(self.deadline);
        // 关闭流程不该被排队请求拖住（§25.3）。
        if until > budget || self.forward.state.runtime.is_shutting_down() {
            return false;
        }
        // 分组不允许排队（容量 0）或队列已满时，与并发满那条路径同一条规则：
        // 不等待，立刻返回可重试错误（§13.6）。名额只占一次，整段等待复用。
        if ticket.is_none() {
            match self.enter_queue() {
                Some(entered) => *ticket = Some(entered),
                None => return false,
            }
        }
        let mut shutdown = self.forward.state.runtime.subscribe_shutdown();
        let waited = Instant::now();
        let outcome = queue::sleep_unless_shutdown(wait + RETRY_AFTER_MARGIN, &mut shutdown).await;
        self.telemetry.queued += waited.elapsed();
        !matches!(outcome, queue::CapacityWaitOutcome::ShuttingDown)
    }

    /// 粘性绑定的目标只是"忙"时原地等一段（§10.3）。等待记到 sticky_wait。
    ///
    /// 与 `await_recovery` 一样占一个分组排队名额；容量为 0 或已满、或正在关闭
    /// 时返回 false，调用方放弃等待、按原逻辑处理绑定。
    async fn await_sticky_busy(
        &mut self,
        wait: Duration,
        ticket: &mut Option<queue::QueueTicket>,
    ) -> bool {
        if self.forward.state.runtime.is_shutting_down()
            || Instant::now() + wait > self.queue_deadline.min(self.deadline)
        {
            return false;
        }
        if ticket.is_none() {
            match self.enter_queue() {
                Some(entered) => *ticket = Some(entered),
                None => return false,
            }
        }
        let mut shutdown = self.forward.state.runtime.subscribe_shutdown();
        let waited = Instant::now();
        let outcome = queue::sleep_unless_shutdown(wait, &mut shutdown).await;
        let total = self.telemetry.sticky_wait.unwrap_or_default() + waited.elapsed();
        self.telemetry.sticky_wait = Some(total);
        !matches!(outcome, queue::CapacityWaitOutcome::ShuttingDown)
    }

    /// 资源定位也会等原账号，但不属于会话缓存命中。只将真实绑定路径计入粘性等待。
    fn note_queue_wait(&mut self, elapsed: Duration, sticky: bool) {
        if sticky && self.telemetry.sticky_hit {
            *self.telemetry.sticky_wait.get_or_insert(Duration::ZERO) += elapsed;
        } else {
            self.telemetry.queued += elapsed;
        }
    }

    /// 最后一次失败若是带 `Retry-After` 的 429，且等得起，就返回要等多久。
    fn retry_after_within(&mut self, budget: Duration, started: Instant) -> Option<Duration> {
        if !matches!(self.last, Some((ErrorCode::RateLimited, _))) {
            return None;
        }
        let wait = self.last_retry_after?;
        let remaining = routing::clamp_wait(
            budget.saturating_sub(started.elapsed()),
            self.deadline.saturating_duration_since(Instant::now()),
        );
        (wait.saturating_add(RETRY_AFTER_MARGIN) <= remaining).then_some(wait)
    }

    /// 原地等过上游要求的恢复时间；多等一点点，保证冷却确实已经结束。
    async fn wait_out_retry_after(&mut self, wait: Duration) {
        let mut shutdown = self.forward.state.runtime.subscribe_shutdown();
        let waited = Instant::now();
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        let sleep_for = wait.saturating_add(RETRY_AFTER_MARGIN).min(remaining);
        let _ = queue::sleep_unless_shutdown(sleep_for, &mut shutdown).await;
        self.note_queue_wait(waited.elapsed(), true);
    }

    /// 允许一个目标被再试一次。只用于 §10.3 的粘性 429 重试。
    ///
    /// 按**目标**清，不按 (目标, Key) 清：粘性 429 重试的语义是"等一会儿再打
    /// 同一个目标"，那把 Key 若已进入限流冷却，下一轮会自然换到别的 Key
    /// （§4.2.1）。
    fn forget_attempt(&mut self, candidate: &routing::Candidate) {
        self.attempted
            .retain(|(target, _)| target != &candidate.target.target.id);
        self.rate_limited_keys
            .retain(|(account_id, _)| account_id != &candidate.target.account.id);
    }

    /// 这个候选与这把 Key 的组合是否已经试过。
    ///
    /// `credential` 为 `None` 表示"这一轮还没选 Key"，此时只按目标判断——同一个
    /// 目标与**任何** Key 的组合都不再重复尝试。换 Key 重试走的是另一条路径：
    /// 它带着具体的凭据摘要进来，因此 (`target`, 新 Key) 仍然是"没试过"。
    /// 已尝试过的去重目标数：同一账号内换 Key 重试不再消耗跨目标故障转移预算。
    fn distinct_attempted_targets(&self) -> usize {
        let mut unique = std::collections::HashSet::with_capacity(self.attempted.len());
        for (target, _) in &self.attempted {
            unique.insert(target.as_str());
        }
        unique.len()
    }

    fn already_tried(&self, candidate: &routing::Candidate, credential: Option<&str>) -> bool {
        self.attempted.iter().any(|(target, key)| {
            target == &candidate.target.target.id
                && (credential.is_none() || key.as_deref() == credential)
        })
    }

    fn try_admit(
        &self,
        candidate: &routing::Candidate,
        credential: Option<&Arc<crate::credential::Credential>>,
    ) -> Result<health::Admission, health::Unavailable> {
        let caller = admission_caller(candidate, credential);
        let shared = self.account_is_shared(&candidate.target.account.id);
        let admission = if candidate.fallback_probe {
            self.forward.state.runtime.health.try_admit_fallback_probe(
                caller,
                admission_limits(candidate, credential),
                self.estimated_tokens,
            )?
        } else if let Some(pool_id) = candidate.emergency_probe_pool.as_deref() {
            self.forward
                .state
                .runtime
                .health
                .try_admit_emergency_probe(
                    pool_id,
                    caller,
                    admission_limits(candidate, credential),
                    self.estimated_tokens,
                )?
        } else {
            self.forward.state.runtime.health.try_admit(
                caller,
                admission_limits(candidate, credential),
                self.estimated_tokens,
            )?
        };
        Ok(admission.with_shared_key(shared))
    }

    /// 这个账号的 Key 池里是不是有多把启用中的 Key（§4.2.1）。
    ///
    /// 只影响 429 的落点：多 Key 账号里限流要同时记在用的那把 Key 上。
    fn account_is_shared(&self, account_id: &str) -> bool {
        self.forward
            .state
            .runtime
            .credentials
            .current()
            .is_shared(account_id)
    }

    fn admit_with_permit(
        &self,
        candidate: &routing::Candidate,
        credential: Option<&Arc<crate::credential::Credential>>,
        permit: health::CapacityPermit,
    ) -> Result<health::Admission, health::Unavailable> {
        let caller = admission_caller(candidate, credential);
        let shared = self.account_is_shared(&candidate.target.account.id);
        let admission = if candidate.fallback_probe {
            self.forward
                .state
                .runtime
                .health
                .admit_with_permit_fallback_probe(
                    caller,
                    admission_limits(candidate, credential),
                    self.estimated_tokens,
                    permit,
                )?
        } else if let Some(pool_id) = candidate.emergency_probe_pool.as_deref() {
            self.forward
                .state
                .runtime
                .health
                .admit_with_permit_emergency_probe(
                    pool_id,
                    caller,
                    admission_limits(candidate, credential),
                    self.estimated_tokens,
                    permit,
                )?
        } else {
            self.forward.state.runtime.health.admit_with_permit(
                caller,
                admission_limits(candidate, credential),
                self.estimated_tokens,
                permit,
            )?
        };
        Ok(admission.with_shared_key(shared))
    }

    fn check(
        &self,
        candidate: &routing::Candidate,
        credential: Option<&Arc<crate::credential::Credential>>,
    ) -> Result<(), health::Unavailable> {
        let caller = admission_caller(candidate, credential);
        if candidate.fallback_probe {
            self.forward
                .state
                .runtime
                .health
                .check_budget_only(caller, admission_limits(candidate, credential))
        } else {
            self.forward
                .state
                .runtime
                .health
                .check(caller, admission_limits(candidate, credential))
        }
    }

    fn note_missing_credential(&mut self, message: String) {
        // 后续别名没有剩余凭据时，保留刚才真实发出那一跳的错误。
        if self.attempt_log.is_empty() {
            self.last = Some((ErrorCode::NoEligibleTarget, message));
            self.last_public = None;
        }
    }

    fn note_unavailable(&mut self, candidate: &routing::Candidate, reason: health::Unavailable) {
        self.last_public = None;
        // 同 `run_attempt` 里那条注释：这个目标根本没能发出去，"最后一次失败"
        // 已经被改写，之前那个无法归因的 400 不能再当结论（§13.7）。
        self.last_opaque = None;
        self.last = Some((
            unavailable_code(reason),
            format!(
                "账号「{}」当前不可用：{}",
                candidate.target.account.name,
                reason.as_str()
            ),
        ));
    }

    /// 真正发出请求前的倍率与下游售价门控终检（§11.5、§13.1）。
    fn recheck_multiplier(
        &self,
        candidate: &routing::Candidate,
    ) -> Result<Multiplier, (ErrorCode, String)> {
        let now = crate::storage::now_unix();
        let downstream = self.forward.state.runtime.downstream.view();
        let logical_model = effective_logical_model_for_pricing(self.forward, &candidate.target);
        let limit = downstream.effective_multiplier_limit_for_target(
            &self.forward.group.group,
            &candidate.target,
            logical_model,
            now,
        );
        let effective = self.forward.state.runtime.multipliers.view().effective(
            &candidate.target.account,
            limit,
            now,
        );
        if !effective.status.is_usable() {
            return Err((
                ErrorCode::MultiplierUnknown,
                format!(
                    "账号「{}」的倍率已超过宽限期",
                    candidate.target.account.name
                ),
            ));
        }
        if effective.value > limit {
            return Err((
                ErrorCode::MultiplierExceeded,
                format!(
                    "账号「{}」的有效倍率已超过分组上限",
                    candidate.target.account.name
                ),
            ));
        }
        if let Some(model_view) = self.forward.group.find_model(logical_model)
            && let Some(reason) = routing::check_call_price_limit(
                &self.forward.group.group,
                &model_view.model,
                &candidate.target,
                effective.value,
                Some(&self.pricing_hint),
            )
        {
            return Err((ErrorCode::MultiplierExceeded, reason));
        }
        if let Some(decision) = downstream.evaluate_target_detailed(
            &self.forward.group.group,
            &candidate.target,
            logical_model,
            effective.value,
            Some(&self.pricing_hint),
            now,
        ) {
            return Err((ErrorCode::MultiplierExceeded, decision.reason));
        }
        Ok(effective.value)
    }

    fn queue_full(&self) -> Response {
        self.fail(
            ErrorCode::QueueFull,
            format!("分组「{}」的排队总容量已满", self.forward.group.group.name),
        )
    }

    /// 生成网关错误响应并记录元数据。
    /// 把最后一次"无法归因的 400"重建成响应（§13.7）。
    ///
    /// 上游那句原文才是真实原因；网关只补上协议与 request id，不做二次解释。
    fn opaque_response(&self) -> Response {
        self.recorded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let (code, client_status, message, public) = self
            .last_opaque
            .as_ref()
            .map(|r| (r.code, r.client_status, r.message.clone(), r.public.clone()))
            .unwrap_or((
                ErrorCode::UnsupportedParameter,
                StatusCode::BAD_REQUEST,
                "上游返回 400".into(),
                None,
            ));
        let mut error = GatewayError::new(code, &message)
            .with_protocol(self.forward.endpoint.protocol())
            .with_request_id(self.forward.request_id.as_str());
        if let Some(public) = public {
            error = error.with_public_message(public);
        }
        let mut response = error.into_response();
        *response.status_mut() = client_status;
        response
    }

    /// 把最后一次内容审核拒绝重建成响应（§13.3）。
    ///
    /// 错误码用 `content_filtered` 而不是 `unsupported_parameter`：客户端要能看出
    /// "这不是我的参数写错了，是这份内容被那个账号的审核策略拦了"。
    /// 状态码用网关自己那套 422，**不**沿用上游给的那个：中途换过渠道，把
    /// 第一家的 400 原样发出去，客户端会以为这是改参数就能解决的错误。上游
    /// 真实状态码照样进请求记录与尝试明细（`upstream_status`）。
    fn filtered_response(&self) -> Response {
        self.recorded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let (_, message, public) = self.last_filtered.clone().unwrap_or((
            StatusCode::UNPROCESSABLE_ENTITY,
            "上游内容审核拒绝了这份请求".into(),
            None,
        ));
        let mut error = GatewayError::new(ErrorCode::ContentFiltered, &message)
            .with_protocol(self.forward.endpoint.protocol())
            .with_request_id(self.forward.request_id.as_str());
        if let Some(public) = public {
            error = error.with_public_message(public);
        }
        error.into_response()
    }

    fn fail(&self, code: ErrorCode, message: String) -> Response {
        let mut error = GatewayError::new(code, message)
            .with_protocol(self.forward.endpoint.protocol())
            .with_request_id(self.forward.request_id.as_str());
        if self.last.as_ref().is_some_and(|(last, _)| *last == code)
            && let Some(detail) = self.last_public.clone()
        {
            error = error.with_public_message(detail);
        }
        if code == ErrorCode::UpstreamExhausted
            && let Some(seconds) = service_retry_after(
                self.deferred_probe.map(|(at, _)| at),
                self.attempt_log.last(),
                self.last_retry_after,
            )
        {
            error = error.with_retry_after(seconds);
        } else if code == ErrorCode::RateLimited
            && let Some(wait) = self.last_retry_after
        {
            error = error.with_retry_after(wait.as_secs().max(1));
        }
        let status = error.code.status();
        self.finish(None, status, Some(code), None, error.into_response())
    }

    /// 统一出口：写一条请求元数据后返回响应。
    fn finish(
        &self,
        candidate: Option<&routing::Candidate>,
        status: StatusCode,
        error_code: Option<ErrorCode>,
        upstream_status: Option<StatusCode>,
        response: Response,
    ) -> Response {
        self.recorded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.forward.state.recorder.record(self.record_for(
            candidate,
            status,
            error_code,
            upstream_status,
        ));
        response
    }

    /// 组装一条请求记录。流式请求由 [`settle::StreamSettlement`] 在流结束后
    /// 调用同一个构造函数，再补上真实耗时与流内错误码。
    fn record_for(
        &self,
        candidate: Option<&routing::Candidate>,
        status: StatusCode,
        error_code: Option<ErrorCode>,
        upstream_status: Option<StatusCode>,
    ) -> RequestRecord {
        let forward = self.forward;
        // 耗尽候选时不再丢掉最后一次真实尝试。尚未尝试的本地失败始终留空。
        let last = self.attempt_log.last();
        let target = candidate.map(|c| &c.target).or_else(|| {
            self.active_target
                .as_ref()
                .filter(|t| last.and_then(|a| a.target_id.as_deref()) == Some(t.target.id.as_str()))
        });
        let mut record = RequestRecord {
            request_id: forward.request_id.to_string(),
            started_at: forward.started_unix,
            duration_ms: forward.started_at.elapsed().as_millis() as i64,
            protocol: forward.endpoint.protocol(),
            streaming: self.streaming,
            group_id: Some(forward.group.group.id.clone()),
            logical_model: Some(forward.logical_model.clone()),
            target_id: target.map(|t| t.target.id.clone()),
            account_id: target.map(|t| t.account.id.clone()),
            upstream_model: target.map(|t| t.target.upstream_model.clone()),
            request_bytes: forward.request_bytes as i64,
            upstream_status: upstream_status.map(|s| s.as_u16() as i64).or_else(|| {
                if candidate.is_none() && error_code.is_some() {
                    last.and_then(|a| a.upstream_status)
                } else {
                    None
                }
            }),
            http_status: status.as_u16() as i64,
            error_code: error_code.map(|c| c.as_str().to_string()),
            endpoint: self.telemetry.endpoint.map(|e| e.as_str().to_string()),
            degraded: (!self.telemetry.degraded.is_empty())
                .then(|| degrade::header_value(&self.telemetry.degraded)),
            effective_multiplier: candidate.map(|c| c.multiplier).or(self.telemetry.effective),
            cheapest_multiplier: self.telemetry.cheapest,
            dearest_multiplier: self.telemetry.dearest,
            effective_call_price: candidate
                .and_then(|c| c.call_price)
                .or(self.telemetry.effective_call_price),
            cheapest_call_price: self.telemetry.cheapest_call_price,
            dearest_call_price: self.telemetry.dearest_call_price,
            attempts: self.telemetry.attempts,
            queued_ms: self.telemetry.queued.as_millis() as i64,
            sticky_hit: self.telemetry.sticky_hit,
            sticky_kept: self.telemetry.sticky_kept,
            first_token_ms: None,
            input_tokens: self.usage_parts.0.map(|value| value as i64),
            output_tokens: self.usage_parts.1.map(|value| value as i64),
            config_version: Some(forward.config_version),
            sticky_wait_ms: self.telemetry.sticky_wait.map(|d| d.as_millis() as i64),
            sticky_freshness: self.telemetry.sticky_freshness,
            sticky_origin: self.telemetry.sticky_origin.map(str::to_string),
            output_tps: self.output_tps(),
            // Token 细分只有拿到 usage 才知道；流式在结算时补写（§11.6）。
            cache_read_tokens: self
                .usage_detail
                .and_then(|usage| usage.cache_read)
                .map(|value| value as i64),
            cache_write_tokens: self
                .usage_detail
                .and_then(|usage| usage.cache_write)
                .map(|value| value as i64),
            reasoning_tokens: self
                .usage_detail
                .and_then(|usage| usage.reasoning)
                .map(|value| value as i64),
            multiplier_source: self.telemetry.multiplier_source.map(str::to_string),
            // 额度状态直接读当时的健康注册表：它解释"这次为什么被拦或放行"（§24.1）。
            quota_status: self.quota_status(target.map(Arc::as_ref)),
            filter_summary: self.telemetry.filter_summary.clone(),
            filter_details: self.telemetry.filter_details.clone(),
            selected_layer: self.telemetry.selected_layer,
            effort_retries: self.telemetry.effort_retries,
            // 这次请求最终落在哪把 Key 上（§3.3）。诊断字段，绝不含凭据本身。
            key_id: self.telemetry.key_id.clone(),
            key_label: self.telemetry.key_label.clone(),
            attempts_detail: self.attempt_log.clone(),
        };
        // 等到最终结果确定再记原因。若任一候选已实际投递，它的真实结果优先。
        if error_code == Some(ErrorCode::UpstreamExhausted)
            && last.is_none()
            && let Some((_, reason)) = self.deferred_probe
        {
            let details = record.filter_details.get_or_insert_with(String::new);
            if !details.is_empty() {
                details.push('；');
            }
            details.push_str(reason.detail());
        }
        record.normalize_model_fields();
        record
    }

    /// 本次请求涉及的账号/目标在记录时刻的额度状态（§24.1）。
    ///
    /// 没有候选（例如在鉴权或模型解析阶段就失败）时给 `None`，不编造状态。
    fn quota_status(&self, target: Option<&TargetView>) -> Option<String> {
        let target = target?;
        let account = self
            .forward
            .state
            .runtime
            .health
            .account(&target.account.id);
        let state = self.forward.state.runtime.health.target(&target.target.id);
        // 带上这次实际使用的那把 Key 的状态：多 Key 账号里"账号正常但某把
        // Key 额度耗尽"是最常见的一种，只看目标状态会把原因丢掉（§24.1）。
        let pool = self.forward.state.runtime.credentials.current();
        let key = self.telemetry.key_id.as_deref().and_then(|key_id| {
            let credential = pool.by_id(&target.account.id, key_id)?;
            Some(
                self.forward
                    .state
                    .runtime
                    .health
                    .key(&crate::credential::credential_id(
                        &credential.account_id,
                        &credential.credential_digest,
                    )),
            )
        });
        Some(state.status(&account, key.as_deref()).as_str().to_string())
    }

    /// 输出速度（token/秒）。只有拿到输出 Token 与真实总耗时才算得出；
    /// 拿不到就给 `None`，绝不估算（§6.8 的同一口径）。
    fn output_tps(&self) -> Option<f64> {
        let output = self.usage_parts.1? as f64;
        let elapsed = self.forward.started_at.elapsed().as_secs_f64();
        (elapsed > 0.0 && output > 0.0).then_some(output / elapsed)
    }

    /// 记一次上游尝试的明细（§6.6）。`endpoint` 取当前尝试真正用到的端点。
    ///
    /// `upstream_status` 是这一次尝试真正从上游拿到的状态码；网关自己判定的失败
    /// （翻译不了、multipart 改不了名）传 `None`。没有它，"上游 400"与"网关 400"
    /// 在请求记录里长得一模一样，事后只能靠日志猜（2026-10-15 现场）。
    fn note_attempt(
        &mut self,
        candidate: &routing::Candidate,
        started: Instant,
        outcome: &str,
        error_code: Option<ErrorCode>,
        counts_against_budget: bool,
    ) {
        let upstream_status = self.telemetry.upstream_status.map(|s| s.as_u16() as i64);
        let effort = self
            .telemetry
            .attempt_effort
            .map(|e| e.as_str().to_string());
        self.attempt_log.push(AttemptRecord {
            seq: self.attempt_log.len() as i64 + 1,
            target_id: Some(candidate.target.target.id.clone()),
            account_id: Some(candidate.target.account.id.clone()),
            upstream_model: Some(candidate.target.target.upstream_model.clone()),
            endpoint: self.telemetry.endpoint.map(|e| e.as_str().to_string()),
            started_at: self.forward.started_unix
                + started
                    .saturating_duration_since(self.forward.started_at)
                    .as_secs() as i64,
            duration_ms: started.elapsed().as_millis() as i64,
            outcome: outcome.to_string(),
            error_code: error_code.map(|code| code.as_str().to_string()),
            upstream_status,
            effort,
            counts_against_budget,
            // 这一次尝试用的是哪把 Key：换 Key 重试时同一条请求会留下多条
            // 不同 Key 的明细（§7.3）。
            key_id: self.telemetry.key_id.clone(),
            key_label: self.telemetry.key_label.clone(),
        });
        // 成功的尝试就是这个端点"已确认支持"的证据（§14.3 第 1、4 档）。
        // 只认真正服务过的：发出去被拒绝不构成支持证据。
        if outcome == "ok"
            && let Some(endpoint) = self.telemetry.endpoint
        {
            let now = Instant::now();
            self.forward.state.runtime.evidence.note_supported(
                &candidate.target.account.id,
                endpoint,
                now,
            );
            // 这一档是**这个（账号，上游模型）**真的接受过的：记下来，之后客户端
            // 要一个被拒的档位时，才有"升到已确认可用的档位"这条路可走（§14.6）。
            //
            // 不指定档位时 `sent_effort` 是 `None`，什么都不记——"没发档位"
            // 不构成任何档位可用的证据。
            if let Some(effort) = self.telemetry.sent_effort {
                self.forward.state.runtime.evidence.note_effort_accepted(
                    &candidate.target.account.id,
                    &candidate.target.target.upstream_model,
                    effort,
                    now,
                );
            }
        }
    }
}

/// 一次成功尝试的产物。
struct Success {
    status: StatusCode,
    /// 这次**实际**是按流式投递的还是整体缓冲的。
    ///
    /// 图片端点可能按上游响应形状改变投递方式（客户端要流式、上游却回 JSON，
    /// 或反过来），所以它由提交阶段决定，不能再用请求级标志冒充（§9.3 的口径
    /// 一致性：结算、评分维度与请求记录都要说同一种话）。
    streamed: bool,
    /// 这次响应是否走原始/二进制/非 SSE 流式直通（由 `settle_raw_stream` 结算）。
    raw_streamed: bool,
    response: Response,
    /// 首个**语义**事件的距离，用于评分（§9.3）。
    first_token: Option<Duration>,
    /// 从本次上游发送到首段的等待，包含响应头耗时。
    /// 网关队列和先前候选的耗时保留在整条请求的记录中。
    first_byte: Option<Duration>,
    /// 心跳路径下"首个语义事件"的时钟（§13.4 修订）。
    ///
    /// 只有走心跳的尝试才有：那时 `first_byte` 量到的是第一个注释帧，
    /// 不能当首字延迟用。结算优先读这个时钟，读不到才退回 `first_byte`。
    first_content: Option<stream::FirstContentClock>,
    output_tokens: Option<u64>,
    usage_tokens: Option<u64>,
    /// (输入, 输出) Token；流式在结算时才拿得到，这里为 None（§6.6）。
    usage_parts: (Option<u64>, Option<u64>),
    /// 完整 Token 细分（含缓存与思考）；流式为 None，由结算补（§11.6）。
    usage_detail: Option<stream::UsageBreakdown>,
    /// 流式 Responses：提交时先落骨架状态，流结束后据此补写完整历史。
    stream_state: Option<StreamStateSeed>,
    /// 早提交心跳等待阶段的上游真实活动时钟，用于防止上游注释帧期间假超时。
    upstream_activity: Option<Arc<settle::UpstreamActivity>>,
    /// 协议转换期间的降级与停止帧用量。非转换请求无此项。
    translation_report: Option<translate::TranslationReport>,
}

/// 流式 Responses 在提交时留下的状态种子。
struct StreamStateSeed {
    gateway_id: String,
    upstream_id: Option<String>,
    delayed_upstream_id: Option<Arc<std::sync::Mutex<Option<String>>>>,
    endpoint: String,
}

/// 将健康准入绑定到流式响应的完整生命周期。
/// 把网关错误码与上游状态码翻译成健康状态机的事件（§12.3）。
///
/// - 明确的结构性故障与临时服务故障分别处理，普通 400 不会触发同路由限频；
/// - `auxiliary_endpoint = true`：仅原生转发的辅助端点（如 `count_tokens` / `compact` / 图片）返回 404/405 时
///   只换候选，绝不触发目标级结构性冷却，避免拖垮同一目标的推理流量；
/// - 推理端点穷尽全部可用端点后仍返回 404/405，才计入目标级结构性熔断。
fn classify_outcome(
    code: ErrorCode,
    upstream: Option<StatusCode>,
    retry_after: Option<Duration>,
    fault: TargetFault,
    auxiliary_endpoint: bool,
) -> health::Outcome {
    match fault {
        TargetFault::Structural => return health::Outcome::StructuralFault,
        TargetFault::ModelOutage => return health::Outcome::ModelOutage,
        TargetFault::ByStatus => {}
    }
    match upstream {
        // 明确的结构化限流（如 Gemini 在 403/503 中返回 RESOURCE_EXHAUSTED）必须优先按限流冷却，
        // 避免被通用 403 凭据分支误判成 KeyInvalid。
        Some(_) if code == ErrorCode::RateLimited => health::Outcome::RateLimited { retry_after },
        Some(StatusCode::UNAUTHORIZED) | Some(StatusCode::FORBIDDEN) => health::Outcome::KeyInvalid,
        Some(StatusCode::PAYMENT_REQUIRED) => health::Outcome::QuotaExhausted { retry_after },
        Some(StatusCode::TOO_MANY_REQUESTS) => health::Outcome::RateLimited { retry_after },
        Some(StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED) => {
            if auxiliary_endpoint {
                health::Outcome::Neutral
            } else {
                health::Outcome::StructuralFault
            }
        }
        // 上游已返回 2xx 响应头但首字前由网关主动放弃的空闲超时：按 Timeout 计入超时熔断，
        // 同时保留请求记录中真实的上游 200 状态码；上游 408 / 504 仍归为 Fault。
        Some(status) if status.is_success() && code == ErrorCode::UpstreamTimeout => {
            health::Outcome::Timeout
        }
        // 上游已返回 2xx 但流内因安全策略、内容审核、上下文超长或会话不可路由拒绝：
        // 这不是账号故障，按 Neutral 处理避免把健康渠道冷却掉。
        Some(status)
            if status.is_success()
                && matches!(
                    code,
                    ErrorCode::CyberPolicy
                        | ErrorCode::ContentFiltered
                        | ErrorCode::ContextLengthExceeded
                        | ErrorCode::SessionUnroutable
                ) =>
        {
            health::Outcome::Neutral
        }
        // 上游 408 / 504 是它自己承认的超时，按故障计。
        Some(_) => health::Outcome::Fault,
        None => match code {
            // 我们等不下去的超时连续 3 次触发短熔断，避免假死上游持续拖死请求。
            ErrorCode::UpstreamTimeout => health::Outcome::Timeout,
            ErrorCode::RateLimited | ErrorCode::MultiplierExceeded => health::Outcome::Neutral,
            ErrorCode::ResponseStateExpired => health::Outcome::Neutral,
            _ => health::Outcome::Fault,
        },
    }
}

/// 本地暂缓按响应发出时的剩余时间计算。实际投递过则只采信最后一次 503 的建议。
fn service_retry_after(
    local_retry_at: Option<tokio::time::Instant>,
    last_attempt: Option<&AttemptRecord>,
    upstream_wait: Option<Duration>,
) -> Option<u64> {
    let wait = match last_attempt {
        None => local_retry_at?.saturating_duration_since(tokio::time::Instant::now()),
        Some(attempt) if attempt.upstream_status == Some(503) => {
            upstream_wait.filter(|d| !d.is_zero())?
        }
        Some(_) => return None,
    };
    Some(wait.min(health::COOLDOWN_CAP).as_secs_f64().ceil() as u64)
}

pub(crate) fn unavailable_code(reason: health::Unavailable) -> ErrorCode {
    match reason {
        health::Unavailable::RateLimited | health::Unavailable::ConcurrencyFull => {
            ErrorCode::RateLimited
        }
        // 请求本身太大，换到哪个窗口都装不下：不可重试（§17.2）。
        health::Unavailable::ExceedsTokenLimit => ErrorCode::RequestTooLarge,
        _ => ErrorCode::UpstreamExhausted,
    }
}

/// 单次投递的计时与响应头状态，超时后也能由调用方读取。
#[derive(Default)]
struct AttemptProgress {
    sent_at: Option<Instant>,
    status: Option<StatusCode>,
}

/// 向单个目标的一个端点发起一次尝试。
///
/// `credential` 是本次调用选定的那把 Key（§4.2.1 的不变量 A）：整个请求处理
/// 期间它不变。为 `None` 时退回账号的第一把 Key——这只可能发生在配置被外部
/// 改动而快照还没重建的窗口里，属于兜底而不是常规路径。
async fn attempt(
    forward: &Forward,
    target: &Arc<TargetView>,
    credential: Option<&Arc<crate::credential::Credential>>,
    prepared: &Prepared,
    streaming: bool,
    timeout: Duration,
    step_started: &mut Instant,
) -> Result<Success, AttemptFailure> {
    let guard_paid = is_non_idempotent_paid_create(forward, prepared);
    // 记录上游已返回的 HTTP 状态码（如 202 Accepted 后进入 `complete_job` 轮询），
    // 确保外层 `attempt` 先到期取消轮询时，请求记录仍保留真实的 202 而不是 None。
    let mut progress = AttemptProgress::default();
    // 只限制提交前的等待。不能把总超时绑在 reqwest 的响应体上：
    // 长思考即使一直有数据，也会在十分钟整被它掐断。
    let result = tokio::time::timeout(
        timeout,
        attempt_inner(
            forward,
            target,
            credential,
            prepared,
            streaming,
            timeout,
            &mut progress,
        ),
    )
    .await;
    // 只有成功交给流式结算的末次投递需要和首字时钟对齐。
    // 请求与目标的总计时不变，排队、准备和此前的重发都不占用生成时间。
    if let Ok(Ok(success)) = &result
        && success.streamed
        && let Some(sent_at) = progress.sent_at
    {
        *step_started = sent_at;
    }
    result.unwrap_or_else(|_| {
        if guard_paid {
            let upstream_status = progress.status;
            Err(AttemptFailure::AcceptedJob {
                error: GatewayError::new(
                    ErrorCode::UpstreamTimeout,
                    "上游已发出不可重放的计费生成请求但等待超时，为避免重复扣费不再自动重试",
                )
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
                upstream_status,
            })
        } else {
            Err(AttemptFailure::switchable(
                ErrorCode::UpstreamTimeout,
                "上游超时：未在请求期限内开始响应或完成普通请求".into(),
            ))
        }
    })
}

async fn attempt_inner(
    forward: &Forward,
    target: &Arc<TargetView>,
    credential: Option<&Arc<crate::credential::Credential>>,
    prepared: &Prepared,
    streaming: bool,
    timeout: Duration,
    progress: &mut AttemptProgress,
) -> Result<Success, AttemptFailure> {
    let account = &target.account;
    let spec = prepared.endpoint.spec();
    let guard_paid = is_non_idempotent_paid_create(forward, prepared);
    if timeout.is_zero() {
        return Err(AttemptFailure::switchable(
            ErrorCode::UpstreamTimeout,
            "请求已达到总超时".into(),
        ));
    }

    let raw_query = if prepared.media_adapter.is_some() {
        None
    } else {
        forward.chain.meta.raw_query.as_deref()
    };
    let url = if spec.model_source == upstream::ModelSource::UrlPath {
        let version = if prepared.media_adapter.is_some() {
            "v1beta"
        } else {
            forward
                .chain
                .meta
                .gemini_version
                .as_deref()
                .unwrap_or("v1beta")
        };
        let default_action = match prepared.endpoint {
            Endpoint::GeminiStreamGenerateContent => "streamGenerateContent",
            Endpoint::GeminiPredict => "predict",
            Endpoint::GeminiPredictLongRunning => "predictLongRunning",
            Endpoint::GeminiCountTokens => "countTokens",
            Endpoint::GeminiEmbedContent => "embedContent",
            Endpoint::GeminiBatchEmbedContents => "batchEmbedContents",
            _ => "generateContent",
        };
        let action = if prepared.media_adapter.is_some() {
            default_action
        } else {
            forward
                .chain
                .meta
                .gemini_action
                .as_deref()
                .unwrap_or(default_action)
        };
        upstream::build_gemini_url(
            &account.base_url,
            version,
            &target.target.upstream_model,
            action,
            raw_query,
        )
    } else if raw_query.is_some() {
        upstream::build_dynamic_url(
            &account.base_url,
            prepared.endpoint.path(),
            std::iter::empty(),
            raw_query,
        )
    } else {
        upstream::build_url(&account.base_url, prepared.endpoint)
    }
    .map_err(|error| {
        AttemptFailure::switchable(
            ErrorCode::InternalError,
            format!("账号「{}」的 Base URL 无法构造端点：{error}", account.name),
        )
    })?;

    // SSRF / DNS Rebinding 防护在共享客户端的解析器与连接层里完成（§23.3），
    // 这里不再额外做一次 DNS 解析。

    let Some(credential) = credential else {
        return Err(AttemptFailure::switchable(
            ErrorCode::InternalError,
            format!("账号「{}」没有选定可用的 API Key", account.name),
        ));
    };
    let api_key = credential.secret.as_ref();
    // 请求头按**上游端点**的协议构造，与下游用哪个协议进来无关（§14.7）。
    // 原始 multipart 路径必须保留客户端的 Content-Type（尤其是 boundary），
    // 不能让普通 JSON 头覆盖它。
    let mut headers = if let Some((ct, _)) = prepared.adapted_multipart.as_ref() {
        upstream::build_headers_with_content_type(
            prepared.endpoint,
            api_key,
            &forward.downstream_headers,
            ct.clone(),
        )
    } else if prepared.media_adapter.is_none()
        && let Some(raw) = forward.raw.as_ref()
    {
        upstream::build_headers_with_content_type(
            prepared.endpoint,
            api_key,
            &forward.downstream_headers,
            raw.content_type.clone(),
        )
    } else {
        upstream::build_headers(prepared.endpoint, api_key, &forward.downstream_headers)
    }
    .map_err(|error| {
        AttemptFailure::switchable(
            ErrorCode::InternalError,
            format!("账号「{}」的请求头构造失败：{error}", account.name),
        )
    })?;

    let payload: reqwest::Body = if let Some((_, bytes)) = prepared.adapted_multipart.as_ref() {
        if let Ok(value) = HeaderValue::from_str(&bytes.len().to_string()) {
            headers.insert(reqwest::header::CONTENT_LENGTH, value);
        }
        reqwest::Body::from(bytes.clone())
    } else if prepared.media_adapter.is_some() {
        reqwest::Body::from(serde_json::to_vec(&prepared.body).map_err(|error| {
            AttemptFailure::switchable(
                ErrorCode::InternalError,
                format!("序列化适配上游请求体失败：{error}"),
            )
        })?)
    } else {
        match (forward.raw.as_ref(), prepared.multipart_model.as_ref()) {
            (Some(raw), Some(rewritten)) => {
                let content_len = raw.content_length(rewritten.as_deref());
                if let Ok(value) = HeaderValue::from_str(&content_len.to_string()) {
                    headers.insert(reqwest::header::CONTENT_LENGTH, value);
                }
                raw.to_reqwest_body(rewritten.as_deref()).map_err(|error| {
                    AttemptFailure::switchable(
                        ErrorCode::InternalError,
                        format!("构造 multipart 流式请求体失败：{error}"),
                    )
                })?
            }
            (Some(_), None) => {
                return Err(AttemptFailure::switchable(
                    ErrorCode::InternalError,
                    "原始请求体准备结果缺失".into(),
                ));
            }
            (None, Some(_)) => {
                return Err(AttemptFailure::switchable(
                    ErrorCode::InternalError,
                    "原始请求体状态不一致".into(),
                ));
            }
            (None, None) => {
                reqwest::Body::from(serde_json::to_vec(&prepared.body).map_err(|error| {
                    AttemptFailure::switchable(
                        ErrorCode::InternalError,
                        format!("序列化上游请求体失败：{error}"),
                    )
                })?)
            }
        }
    };

    // 从发出上游请求到**收到响应头**的等待。它必须单独计时：上游"先回 200、
    // 再憋很久才吐第一个事件"是常见故障，此时首字延迟接近 0，只有把这段等待
    // 一并计入，评分才看得见这次卡顿（§6.6、§9.3）。
    let sent_at = Instant::now();
    progress.sent_at = Some(sent_at);
    let request = forward
        .state
        .upstream
        .http_for(account.allow_private_network)
        .post(url)
        .headers(headers)
        .body(payload);
    // 图片任务、媒体适配器和普通 JSON 响应仍有总时长边界；推理流与二进制/原始直通流在
    // 拿到响应头后交给 settle_stream / settle_raw_stream 的空闲超时守护。
    let open_ended_stream = prepared.media_adapter.is_none()
        && ((streaming && !spec.is_image)
            || matches!(
                spec.response_mode,
                upstream::ResponseMode::BinaryStream | upstream::ResponseMode::RawPassthrough
            ));
    let request = if open_ended_stream {
        request
    } else {
        request.timeout(timeout)
    };
    let response = request.send().await;

    let response = match response {
        Ok(response) => response,
        Err(error) => {
            // 不可重放计费接口（无 Idempotency-Key）只要不是建连前失败（DNS/TCP/TLS/SSRF
            // 或本地构造错误），请求字节可能已送达上游并扣费，绝不可自动换号二次下单。
            if guard_paid && !error.is_connect() && !error.is_builder() {
                return Err(AttemptFailure::AcceptedJob {
                    error: GatewayError::new(
                        if error.is_timeout() {
                            ErrorCode::UpstreamTimeout
                        } else {
                            ErrorCode::UpstreamExhausted
                        },
                        format!(
                            "账号「{}」的计费创建请求已发出但未确认结果（{}），为避免重复扣费不再重试",
                            account.name,
                            safe_reason(&error)
                        ),
                    )
                    .with_protocol(forward.endpoint.protocol())
                    .with_request_id(forward.request_id.as_str()),
                    upstream_status: None,
                });
            }
            // 连接失败、TLS 失败与超时都属于廉价失败，允许换目标（§13.1）。
            // 连不上是"坏"，连上了但慢是"慢"：前者计入熔断，后者只降评分
            // （§12.1）。连接阶段的超时归入前者。
            let code = if error.is_timeout() && !error.is_connect() {
                ErrorCode::UpstreamTimeout
            } else {
                ErrorCode::UpstreamExhausted
            };
            return Err(AttemptFailure::switchable(
                code,
                format!(
                    "账号「{}」的上游请求失败：{}",
                    account.name,
                    safe_reason(&error)
                ),
            ));
        }
    };

    let status = response.status();
    progress.status = Some(status);
    if !status.is_success() {
        // 只为本次请求尝试其他端点，保留原始响应供失败诊断。
        if endpoints::may_try_other_endpoint(account, prepared.endpoint, status.as_u16()) {
            let body = read_upstream_body(response, MAX_UPSTREAM_BODY_BYTES)
                .await
                .unwrap_or_else(|reason| {
                    tracing::warn!(%reason, "读取端点拒绝响应失败，保留状态码");
                    axum::body::Bytes::new()
                });
            return Err(AttemptFailure::EndpointRejected {
                status,
                body: body.to_vec(),
            });
        }
        return classify_upstream_error(forward, target, prepared, response, status, api_key).await;
    }
    if status == StatusCode::ACCEPTED && spec.is_image && !forward.endpoint.submits_image_task() {
        let mut parsed = crate::gateway::images::complete_job(
            &forward.state,
            target,
            api_key,
            response,
            timeout.saturating_sub(sent_at.elapsed()),
            forward.request_id.as_str(),
        )
        .await
        .map_err(|error| AttemptFailure::AcceptedJob {
            error,
            upstream_status: Some(StatusCode::ACCEPTED),
        })?;
        match prepared.media_adapter {
            Some(endpoints::MediaAdapter::ChatToImages) => {
                return finish_chat_to_images_success(
                    forward, target, prepared, streaming, &parsed, sent_at, api_key,
                );
            }
            Some(endpoints::MediaAdapter::GeminiToImages) => {
                return finish_gemini_to_images_success(
                    forward, target, prepared, &parsed, sent_at, api_key,
                )
                .await;
            }
            Some(endpoints::MediaAdapter::GeminiImagenToImages) => {
                return finish_gemini_imagen_to_images_success(
                    forward, target, prepared, &parsed, sent_at, api_key,
                )
                .await;
            }
            _ => {}
        }
        if media::client_wants_b64_json(&forward.body, forward.raw.as_ref())
            && let Err(reason) = media::backfill_b64_json(
                &forward.state,
                account.allow_private_network,
                &mut parsed,
                media::MAX_MEDIA_FETCH_BYTES,
            )
            .await
        {
            let redactor = crate::security::redact::ErrorRedactor::new(
                &account.name,
                &account.base_url,
                api_key,
            );
            return Err(AttemptFailure::AcceptedJob {
                error: GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    format!("生图任务已完成，但回填 b64_json 失败：{reason}"),
                )
                .with_public_message(redactor.message(&reason))
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
                upstream_status: Some(StatusCode::ACCEPTED),
            });
        }
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        return Ok(Success {
            status: StatusCode::OK,
            streamed: false,
            raw_streamed: false,
            response: build_response(
                forward,
                StatusCode::OK,
                &headers,
                prepared,
                Body::from(parsed.to_string()),
            ),
            first_token: Some(sent_at.elapsed()),
            first_byte: None,
            first_content: None,
            output_tokens: stream::output_tokens(&parsed),
            usage_tokens: stream::usage_tokens(&parsed),
            usage_parts: stream::usage_parts(&parsed),
            usage_detail: Some(stream::usage_breakdown(&parsed)),
            stream_state: None,
            upstream_activity: None,
            translation_report: None,
        });
    }
    if let Some(adapter) = prepared.media_adapter {
        return commit_adapted_media_response(
            forward,
            target,
            prepared,
            adapter,
            response,
            status,
            streaming,
            sent_at,
            Some(credential),
            api_key,
        )
        .await;
    }
    // 响应头之前已经等掉的时间，之后所有"首字延迟"都必须从这一刻起算。
    let headers_wait = sent_at.elapsed();
    let is_non_sse_gemini =
        prepared.endpoint == Endpoint::GeminiStreamGenerateContent && !query_is_alt_sse(raw_query);
    let is_sse = upstream_streams(&response);
    let has_content_type = response
        .headers()
        .contains_key(reqwest::header::CONTENT_TYPE);
    let is_json = is_json_content_type(&response);

    // 二进制音频/视频流、未带 alt=sse 的 Gemini JSON 数组流、显式非 JSON/非 SSE 的
    // RawPassthrough（如 text/plain、SRT、VTT）或二进制图片响应，全部走零缓冲原始流直通。
    let raw_stream = spec.response_mode == upstream::ResponseMode::BinaryStream
        || is_non_sse_gemini
        || (spec.response_mode == upstream::ResponseMode::RawPassthrough
            && has_content_type
            && !is_json
            && !is_sse)
        || (spec.is_image && has_content_type && !is_json && !is_sse);
    if raw_stream {
        return Ok(commit_raw_stream(
            forward,
            prepared,
            response,
            status,
            headers_wait,
        ));
    }

    // 图片与部分多模态原生端点以**上游实际返回的形状**为准（§14.9）；
    // 推理端点与 Gemini `?alt=sse` 流保持请求侧声明的严格流式语义。
    let streamed = match spec.response_mode {
        upstream::ResponseMode::SseOrJson
            if spec.is_image || (spec.is_gemini && !spec.is_streaming_by_action) =>
        {
            is_sse
        }
        upstream::ResponseMode::RawPassthrough => is_sse,
        upstream::ResponseMode::BinaryStream => false,
        _ => streaming,
    };
    // 异步生图任务要记住"是哪把 Key 接的单"：上游的任务按凭据隔离，
    // 轮询换一把 Key 去问，它只会当作没这个任务（§4.2.1 的不变量 A）。
    if streamed {
        commit_stream(
            forward,
            target,
            prepared,
            response,
            status,
            headers_wait,
            timeout.saturating_sub(headers_wait),
            crate::security::redact::ErrorRedactor::new(&account.name, &account.base_url, api_key),
            Some(credential),
        )
        .await
    } else {
        commit_body(
            forward,
            target,
            prepared,
            response,
            status,
            sent_at,
            Some(credential),
        )
        .await
    }
}

/// 原始 / 二进制 / 非 SSE 流式响应直通：零整包缓冲、保留实体与范围响应头，
/// 交由 [`settle::settle_raw_stream`] 管理空闲超时与最终结算。
fn commit_raw_stream(
    forward: &Forward,
    prepared: &Prepared,
    response: reqwest::Response,
    status: StatusCode,
    headers_wait: Duration,
) -> Success {
    let headers = response.headers().clone();
    let stream = response
        .bytes_stream()
        .map(|chunk| chunk.map_err(std::io::Error::other));
    let body = Body::from_stream(stream);
    Success {
        status,
        streamed: false,
        raw_streamed: true,
        response: build_raw_response(forward, status, &headers, prepared, body),
        first_token: Some(headers_wait),
        first_byte: Some(headers_wait),
        first_content: None,
        output_tokens: None,
        usage_tokens: None,
        usage_parts: (None, None),
        usage_detail: None,
        stream_state: None,
        upstream_activity: None,
        translation_report: None,
    }
}

/// 上游这次回的是不是 SSE。
fn upstream_streams(response: &reqwest::Response) -> bool {
    response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .trim_start()
                .get(.."text/event-stream".len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("text/event-stream"))
        })
}

/// 流式响应：在第一个**有语义**的事件之前仍可切换（§13.4）。
///
/// 同协议时字节原样转发，一次都不重新编码；跨协议时交给
/// [`translate::commit_stream`]，判据从"上游的字节"换成"中间事件"。
#[allow(clippy::too_many_arguments)]
async fn commit_stream(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    response: reqwest::Response,
    status: StatusCode,
    headers_wait: Duration,
    remaining_budget: Duration,
    redactor: crate::security::redact::ErrorRedactor,
    // 这次尝试用的那把 Key（§4.2.1 的不变量 A）：Responses 状态链要记住它。
    credential: Option<&Arc<crate::credential::Credential>>,
) -> Result<Success, AttemptFailure> {
    let downstream = forward.endpoint.protocol();
    let upstream_protocol = prepared.endpoint.protocol();
    let headers = response.headers().clone();
    let settings = forward.state.settings.get();
    let external_keepalive = Endpoint::INFERENCE.contains(&forward.endpoint)
        || (forward.endpoint == Endpoint::GeminiStreamGenerateContent
            && query_is_alt_sse(forward.chain.meta.raw_query.as_deref()));
    // 只有当剩余总预算大于 `first_content_grace` 时，外层 `early_stream_response`
    // 才会先于总超时发心跳保活；此时把内层首字前可切换窗口延展到“距离 attempt 总超时
    // 留出安全交接余量”，兼顾：
    // 1) 上游在首字前沉默数十秒后报错/断流仍可无缝切换至下一健康候选；
    // 2) 若上游持续发送非语义帧且临近 attempt 总超时，平滑交接给响应体（由 stream_idle_timeout 守护）；
    // 3) 当 `request_timeout <= first_content_grace` 时，维持 `first_content_grace` 不提前交接 200，
    //    让首字前总超时如实返回 504 `upstream_timeout`。
    let pre_content_grace = if external_keepalive && remaining_budget > settings.first_content_grace
    {
        let handover_margin =
            (remaining_budget / 10).clamp(Duration::from_millis(200), Duration::from_secs(5));
        remaining_budget
            .saturating_sub(handover_margin)
            .max(settings.first_content_grace)
    } else {
        settings.first_content_grace
    };
    let idle_timeout = settings.stream_idle_timeout;

    if upstream_protocol != downstream {
        // 先给内部结算器完整用量，再由 settle_stream 按下游需求移除
        // Chat 的可选 usage 帧；不能在结算前丢掉真实统计。
        // 跨协议进入 Responses 时，客户端引用的 ID 同样必须是网关 ID：
        // 上游是 Chat/Messages，根本没有可复用的 Responses ID（§15.1）。
        let stream_state = if downstream == Protocol::OpenAiResponses {
            let gateway = responses::gateway_id();
            record_response_state(
                forward,
                target,
                prepared,
                &gateway,
                &serde_json::Value::Null,
                None,
                upstream_protocol,
                credential,
                responses::Durability::MemoryOnly,
            );
            Some(StreamStateSeed {
                gateway_id: gateway,
                upstream_id: None,
                delayed_upstream_id: None,
                endpoint: prepared.endpoint.as_str().to_string(),
            })
        } else {
            None
        };
        let responses_id = stream_state.as_ref().map(|seed| seed.gateway_id.clone());
        // 先建好收集器：它一路走到结算，记录里就能看见"这次流丢了什么"（§14.8）。
        let report = translate::TranslationReport::default();
        let translated_idle = (!forward.endpoint.spec().is_image).then_some(idle_timeout);
        // 转换器要等到首个语义事件才交出响应体。宽限期内照旧等它（期内失败
        // 仍可换号）；过了宽限期就先交出响应头、改发心跳，避免 CDN 524（§13.4）。
        let started = Instant::now();
        let account_name = target.account.name.clone();
        let owned_request_id = forward.request_id.to_string();
        let sink = report.clone();
        let stream_redactor = redactor.clone();
        let mut committing = Box::pin(async move {
            translate::commit_stream(translate::StreamRequest {
                upstream: upstream_protocol,
                downstream,
                include_usage: true,
                account: &account_name,
                response,
                responses_id,
                request_id: &owned_request_id,
                // 解析阶段丢掉的能力（如 Anthropic 签名）通过它汇总到结算（§14.8）。
                report: sink,
                redactor: stream_redactor,
                idle_timeout: translated_idle,
            })
            .await
        });
        let grace = tokio::time::Instant::now() + pre_content_grace;
        let (body, first_token, first_byte, first_content) =
            match tokio::time::timeout_at(grace, committing.as_mut()).await {
                Ok(Ok(committed)) => (
                    committed.body,
                    committed.first_token,
                    committed.first_token.map(|elapsed| headers_wait + elapsed),
                    None,
                ),
                Ok(Err(failure)) => {
                    // 这次尝试作废：骨架记录跟着撤掉，换号后会用新的网关 ID。
                    if let Some(seed) = &stream_state {
                        responses::forget_pending(&forward.chain.group_id, &seed.gateway_id);
                    }
                    if let Some(raw_message) = failure.raw_message.as_deref() {
                        return Err(classify_pre_commit_stream_error(
                            forward,
                            target,
                            prepared,
                            status,
                            &redactor,
                            failure.raw_error_data.as_deref(),
                            raw_message,
                        ));
                    }
                    return Err(AttemptFailure::switchable(failure.code, failure.message)
                        .with_status(status));
                }
                Err(_elapsed) => {
                    let request_id = forward.request_id.to_string();
                    let ready = async move {
                        committing
                            .await
                            .map(|committed| (committed.body, committed.first_token.is_some()))
                            .map_err(|failure| {
                                crate::protocol::stream_error(
                                    downstream,
                                    failure.code,
                                    &failure.message,
                                    Some(&request_id),
                                )
                            })
                    };
                    let clock = stream::first_content_clock();
                    let body = stream::keep_alive_until_ready(
                        ready,
                        forward.state.settings.get().keep_alive_interval,
                        clock.clone(),
                        headers_wait + started.elapsed(),
                    );
                    (
                        body,
                        None,
                        Some(headers_wait + started.elapsed()),
                        Some(clock),
                    )
                }
            };
        return Ok(Success {
            status,
            streamed: true,
            raw_streamed: false,
            response: build_response(
                forward,
                status,
                &headers,
                prepared,
                crate::gateway::error::private_stream(
                    body,
                    downstream,
                    forward.request_id.as_str(),
                    redactor.clone(),
                ),
            ),
            first_token,
            first_byte,
            first_content,
            output_tokens: None,
            usage_tokens: None,
            usage_parts: (None, None),
            usage_detail: None,
            stream_state,
            upstream_activity: None,
            translation_report: Some(report),
        });
    }

    // Responses 入口的流式响应：网关 ID 必须在第一个字节下发前就定下来，
    // `response.created` 里的 id 就是客户端此后引用的地址（§15.1）。上游 ID
    // 从已缓冲的前缀里取出来登记，之后的字节流里把它替换成网关 ID。
    if downstream == Protocol::OpenAiResponses {
        let started = Instant::now();
        let mut response = response;
        let mut sniffer = stream::Sniffer::new(downstream);
        let mut upstream_id: Option<String> = None;
        let gateway;
        let grace = tokio::time::Instant::now() + pre_content_grace;
        loop {
            let chunk_deadline = if external_keepalive {
                grace.min(tokio::time::Instant::now() + idle_timeout)
            } else {
                grace
            };
            let commit_metered_responses_error =
                |mut sniffer: stream::Sniffer,
                 mut upstream_id: Option<String>,
                 code: ErrorCode,
                 message: &str| {
                    let prefix = sniffer.take_buffer();
                    if upstream_id.is_none() {
                        upstream_id = stream::first_response_id(&prefix);
                    }
                    let gateway = responses::gateway_id();
                    record_response_state(
                        forward,
                        target,
                        prepared,
                        &gateway,
                        upstream_id
                            .as_deref()
                            .map(|id| serde_json::json!({"id": id}))
                            .as_ref()
                            .unwrap_or(&serde_json::Value::Null),
                        None,
                        upstream_protocol,
                        credential,
                        responses::Durability::MemoryOnly,
                    );
                    let sanitized = translate::sanitize_metered_responses_error_prefix(
                        &prefix,
                        &gateway,
                        forward.request_id.as_str(),
                        code,
                        message,
                    );
                    let body = Body::from_stream(futures::stream::once(async move {
                        Ok::<axum::body::Bytes, std::io::Error>(sanitized)
                    }));
                    let body = crate::gateway::error::private_stream(
                        body,
                        downstream,
                        forward.request_id.as_str(),
                        redactor.clone(),
                    );
                    Ok(Success {
                        status,
                        streamed: true,
                        raw_streamed: false,
                        response: build_response(forward, status, &headers, prepared, body),
                        first_token: None,
                        first_byte: None,
                        first_content: None,
                        output_tokens: None,
                        usage_tokens: None,
                        usage_parts: (None, None),
                        usage_detail: None,
                        stream_state: Some(StreamStateSeed {
                            gateway_id: gateway,
                            upstream_id,
                            delayed_upstream_id: None,
                            endpoint: prepared.endpoint.as_str().to_string(),
                        }),
                        upstream_activity: None,
                        translation_report: None,
                    })
                };
            let next = match tokio::time::timeout_at(chunk_deadline, response.chunk()).await {
                Ok(next) => next,
                Err(_elapsed) if external_keepalive && tokio::time::Instant::now() < grace => {
                    if sniffer.response_started() {
                        return commit_metered_responses_error(
                            sniffer,
                            upstream_id,
                            ErrorCode::UpstreamTimeout,
                            "上游流式响应在首个语义内容前空闲超时",
                        );
                    }
                    return Err(AttemptFailure::switchable(
                        ErrorCode::UpstreamTimeout,
                        format!(
                            "账号「{}」的流式响应在首个语义内容前空闲超时",
                            target.account.name
                        ),
                    )
                    .with_status(status));
                }
                Err(_elapsed) => {
                    let gateway = responses::gateway_id();
                    record_response_state(
                        forward,
                        target,
                        prepared,
                        &gateway,
                        &serde_json::json!({"id": upstream_id}),
                        None,
                        upstream_protocol,
                        credential,
                        responses::Durability::MemoryOnly,
                    );
                    let clock = stream::first_content_clock();
                    let activity = Arc::new(settle::UpstreamActivity::new());
                    let delayed_upstream_id = Arc::new(std::sync::Mutex::new(upstream_id.clone()));
                    let body = stream::keep_alive_until_ready(
                        responses_ready(
                            response,
                            sniffer,
                            gateway.clone(),
                            forward.request_id.to_string(),
                            Arc::clone(&activity),
                            Arc::clone(&delayed_upstream_id),
                        ),
                        forward.state.settings.get().keep_alive_interval,
                        clock.clone(),
                        headers_wait + started.elapsed(),
                    );
                    let body = crate::gateway::error::private_stream(
                        body,
                        downstream,
                        forward.request_id.as_str(),
                        redactor.clone(),
                    );
                    return Ok(Success {
                        status,
                        streamed: true,
                        raw_streamed: false,
                        response: build_response(forward, status, &headers, prepared, body),
                        first_token: None,
                        first_byte: Some(headers_wait + started.elapsed()),
                        first_content: Some(clock),
                        output_tokens: None,
                        usage_tokens: None,
                        usage_parts: (None, None),
                        usage_detail: None,
                        stream_state: Some(StreamStateSeed {
                            gateway_id: gateway,
                            upstream_id,
                            delayed_upstream_id: Some(delayed_upstream_id),
                            endpoint: prepared.endpoint.as_str().to_string(),
                        }),
                        upstream_activity: Some(activity),
                        translation_report: None,
                    });
                }
            };
            match next {
                Ok(Some(chunk)) => {
                    if upstream_id.is_none() {
                        upstream_id = stream::first_response_id(&chunk);
                    }
                    match sniffer.push(&chunk) {
                        stream::Verdict::Pending => continue,
                        stream::Verdict::Error(message) if !sniffer.response_started() => {
                            return Err(classify_pre_commit_stream_error(
                                forward,
                                target,
                                prepared,
                                status,
                                &redactor,
                                sniffer.last_error_data(),
                                &message,
                            ));
                        }
                        // 即使尚未吐字，已有实际用量或输出项的失败也要原路结算，
                        // 避免重复投递和重复收费。错误到达时间不能冒充首字时间。
                        // 空输出 `response.completed` / `[DONE]` 等伪成功终态必须剥离并改为错误事件。
                        verdict => {
                            if let stream::Verdict::Error(message) = &verdict
                                && !sniffer.last_error_is_explicit()
                            {
                                return commit_metered_responses_error(
                                    sniffer,
                                    upstream_id,
                                    ErrorCode::UpstreamProtocolError,
                                    message,
                                );
                            }
                            let first_token = match verdict {
                                stream::Verdict::Semantic => first_token_of(started.elapsed()),
                                _ => None,
                            };
                            let prefix = sniffer.take_buffer();
                            if upstream_id.is_none() {
                                upstream_id = stream::first_response_id(&prefix);
                            }
                            gateway = responses::gateway_id();
                            // 流式输出项逐帧出现，保存不了完整输出；正文以
                            // 入口请求体为准记录（重建时以输入为骨架）。
                            record_response_state(
                                forward,
                                target,
                                prepared,
                                &gateway,
                                upstream_id
                                    .as_deref()
                                    .map(|id| serde_json::json!({"id": id}))
                                    .as_ref()
                                    .unwrap_or(&serde_json::Value::Null),
                                None,
                                upstream_protocol,
                                credential,
                                responses::Durability::MemoryOnly,
                            );
                            let body = translate::passthrough_responses_stream(
                                prefix,
                                response,
                                &gateway,
                                forward.request_id.as_str(),
                            );
                            let body = crate::gateway::error::private_stream(
                                body,
                                downstream,
                                forward.request_id.as_str(),
                                redactor.clone(),
                            );
                            return Ok(Success {
                                status,
                                streamed: true,
                                raw_streamed: false,
                                response: build_response(forward, status, &headers, prepared, body),
                                first_token,
                                first_byte: first_token.map(|elapsed| headers_wait + elapsed),
                                first_content: None,
                                output_tokens: None,
                                usage_tokens: None,
                                usage_parts: (None, None),
                                usage_detail: None,
                                stream_state: Some(StreamStateSeed {
                                    gateway_id: gateway.clone(),
                                    upstream_id: upstream_id.clone(),
                                    delayed_upstream_id: None,
                                    endpoint: prepared.endpoint.as_str().to_string(),
                                }),
                                upstream_activity: None,
                                // 同协议原样透传：没有解析，也就没有解析侧降级。
                                translation_report: None,
                            });
                        }
                    }
                }
                Ok(None) => {
                    // EOF 前先解析未以空行结尾的残留末帧，避免漏判已计量失败或丢用量。
                    let tail_verdict = sniffer.finish();
                    if matches!(tail_verdict, stream::Verdict::Semantic) {
                        let prefix = sniffer.take_buffer();
                        if upstream_id.is_none() {
                            upstream_id = stream::first_response_id(&prefix);
                        }
                        let gateway = responses::gateway_id();
                        record_response_state(
                            forward,
                            target,
                            prepared,
                            &gateway,
                            upstream_id
                                .as_deref()
                                .map(|id| serde_json::json!({"id": id}))
                                .as_ref()
                                .unwrap_or(&serde_json::Value::Null),
                            None,
                            upstream_protocol,
                            credential,
                            responses::Durability::MemoryOnly,
                        );
                        let rewritten = translate::rewrite_responses_prefix(&prefix, &gateway);
                        let body = Body::from_stream(futures::stream::once(async move {
                            Ok::<axum::body::Bytes, std::io::Error>(rewritten)
                        }));
                        let body = crate::gateway::error::private_stream(
                            body,
                            downstream,
                            forward.request_id.as_str(),
                            redactor.clone(),
                        );
                        let first_token = first_token_of(started.elapsed());
                        return Ok(Success {
                            status,
                            streamed: true,
                            raw_streamed: false,
                            response: build_response(forward, status, &headers, prepared, body),
                            first_token,
                            first_byte: first_token.map(|elapsed| headers_wait + elapsed),
                            first_content: None,
                            output_tokens: None,
                            usage_tokens: None,
                            usage_parts: (None, None),
                            usage_detail: None,
                            stream_state: Some(StreamStateSeed {
                                gateway_id: gateway,
                                upstream_id,
                                delayed_upstream_id: None,
                                endpoint: prepared.endpoint.as_str().to_string(),
                            }),
                            upstream_activity: None,
                            translation_report: None,
                        });
                    }
                    if sniffer.response_started() {
                        if let stream::Verdict::Error(_) = &tail_verdict
                            && sniffer.last_error_is_explicit()
                        {
                            let prefix = sniffer.take_buffer();
                            if upstream_id.is_none() {
                                upstream_id = stream::first_response_id(&prefix);
                            }
                            let gateway = responses::gateway_id();
                            record_response_state(
                                forward,
                                target,
                                prepared,
                                &gateway,
                                upstream_id
                                    .as_deref()
                                    .map(|id| serde_json::json!({"id": id}))
                                    .as_ref()
                                    .unwrap_or(&serde_json::Value::Null),
                                None,
                                upstream_protocol,
                                credential,
                                responses::Durability::MemoryOnly,
                            );
                            let rewritten = translate::rewrite_responses_prefix(&prefix, &gateway);
                            let body = Body::from_stream(futures::stream::once(async move {
                                Ok::<axum::body::Bytes, std::io::Error>(rewritten)
                            }));
                            let body = crate::gateway::error::private_stream(
                                body,
                                downstream,
                                forward.request_id.as_str(),
                                redactor.clone(),
                            );
                            return Ok(Success {
                                status,
                                streamed: true,
                                raw_streamed: false,
                                response: build_response(forward, status, &headers, prepared, body),
                                first_token: None,
                                first_byte: None,
                                first_content: None,
                                output_tokens: None,
                                usage_tokens: None,
                                usage_parts: (None, None),
                                usage_detail: None,
                                stream_state: Some(StreamStateSeed {
                                    gateway_id: gateway,
                                    upstream_id,
                                    delayed_upstream_id: None,
                                    endpoint: prepared.endpoint.as_str().to_string(),
                                }),
                                upstream_activity: None,
                                translation_report: None,
                            });
                        }
                        let msg = match &tail_verdict {
                            stream::Verdict::Error(m) => m.as_str(),
                            _ => "上游流式响应在产生内容前就结束",
                        };
                        return commit_metered_responses_error(
                            sniffer,
                            upstream_id,
                            ErrorCode::UpstreamProtocolError,
                            msg,
                        );
                    }
                    if let stream::Verdict::Error(message) = tail_verdict {
                        return Err(classify_pre_commit_stream_error(
                            forward,
                            target,
                            prepared,
                            status,
                            &redactor,
                            sniffer.last_error_data(),
                            &message,
                        ));
                    }
                    return Err(AttemptFailure::switchable(
                        ErrorCode::UpstreamProtocolError,
                        format!(
                            "账号「{}」的流式响应在产生内容前就结束",
                            target.account.name
                        ),
                    )
                    .with_status(status));
                }
                Err(error) => {
                    let code = if error.is_timeout() {
                        ErrorCode::UpstreamTimeout
                    } else {
                        ErrorCode::UpstreamExhausted
                    };
                    if sniffer.response_started() {
                        return commit_metered_responses_error(
                            sniffer,
                            upstream_id,
                            code,
                            &format!("上游流式响应中断：{}", safe_reason(&error)),
                        );
                    }
                    return Err(AttemptFailure::switchable(
                        code,
                        format!(
                            "账号「{}」的流式响应中断：{}",
                            target.account.name,
                            safe_reason(&error)
                        ),
                    )
                    .with_status(status));
                }
            }
        }
    }

    let started = Instant::now();
    let mut response = response;
    let mut sniffer = stream::Sniffer::new(downstream);
    let grace = tokio::time::Instant::now() + pre_content_grace;

    loop {
        let chunk_deadline = if external_keepalive {
            grace.min(tokio::time::Instant::now() + idle_timeout)
        } else {
            grace
        };
        let chunk = match tokio::time::timeout_at(chunk_deadline, response.chunk()).await {
            Ok(Ok(Some(chunk))) => chunk,
            // 流在产生任何语义内容前就结束：这是损坏响应（§13.2）；
            // 但不可重放计费创建（如流式生图）已收到 2xx 后断流不可自动换号重试，避免重复扣费。
            Ok(Ok(None)) => {
                let message = format!(
                    "账号「{}」的流式响应在产生内容前就结束",
                    target.account.name
                );
                if is_non_idempotent_paid_create(forward, prepared) {
                    return Err(AttemptFailure::AcceptedJob {
                        error: GatewayError::new(
                            ErrorCode::UpstreamProtocolError,
                            format!("{message}，为避免重复扣费不再重试"),
                        )
                        .with_protocol(forward.endpoint.protocol())
                        .with_request_id(forward.request_id.as_str()),
                        upstream_status: Some(status),
                    });
                }
                return Err(
                    AttemptFailure::switchable(ErrorCode::UpstreamProtocolError, message)
                        .with_status(status),
                );
            }
            Ok(Err(error)) => {
                let code = if error.is_timeout() {
                    ErrorCode::UpstreamTimeout
                } else {
                    ErrorCode::UpstreamExhausted
                };
                let message = format!(
                    "账号「{}」的流式响应中断：{}",
                    target.account.name,
                    safe_reason(&error)
                );
                if is_non_idempotent_paid_create(forward, prepared) {
                    return Err(AttemptFailure::AcceptedJob {
                        error: GatewayError::new(
                            code,
                            format!("{message}，为避免重复扣费不再重试"),
                        )
                        .with_protocol(forward.endpoint.protocol())
                        .with_request_id(forward.request_id.as_str()),
                        upstream_status: Some(status),
                    });
                }
                return Err(AttemptFailure::switchable(code, message).with_status(status));
            }
            // 单块空闲超时（尚未临近 attempt 总超时）：上游彻底无字节活动，可切换至下一候选（不可重放计费创建除外）。
            Err(_elapsed) if external_keepalive && tokio::time::Instant::now() < grace => {
                let message = format!(
                    "账号「{}」的流式响应在首个语义内容前空闲超时",
                    target.account.name
                );
                if is_non_idempotent_paid_create(forward, prepared) {
                    return Err(AttemptFailure::AcceptedJob {
                        error: GatewayError::new(
                            ErrorCode::UpstreamTimeout,
                            format!("{message}，为避免重复扣费不再重试"),
                        )
                        .with_protocol(forward.endpoint.protocol())
                        .with_request_id(forward.request_id.as_str()),
                        upstream_status: Some(status),
                    });
                }
                return Err(
                    AttemptFailure::switchable(ErrorCode::UpstreamTimeout, message)
                        .with_status(status),
                );
            }
            // 宽限期用完还没等到语义事件：已经不能再换目标，但也绝不能继续
            // 零字节——那正是 524/522 的直接来源。
            Err(_elapsed) => {
                let mut emitted = 0usize;
                // 先只交出**收全的帧**：心跳是独立的 SSE 注释帧，只能落在帧
                // 边界上。把一个没收全的帧先发出去，紧随其后的心跳会插进它的
                // data 行里，客户端解析出坏 JSON。
                let prefix = sniffer.flush_complete_frames(&mut emitted);
                // 尾帧（没收全的那个）随响应体一起交给下游继续嗅探：
                // 它的后半段还在上游手里，必须留着上下文才拼得回来。
                // 用 flush_unemitted 而不是 take_buffer：后者会把**已经发过的**
                // 完整帧再取出来一次，交给响应体就是重复下发。
                let carry = sniffer.flush_unemitted(&mut emitted);
                // 时钟从**上游响应头到达之前**起算：走心跳的尝试里，
                // "用户等到内容"= 等响应头 + 等首字 + 等语义事件，
                // 只量最后一段会把前面几十秒的等待整段丢掉（§6.6、§9.3）。
                let clock = stream::first_content_clock();
                let body = translate::passthrough_stream_with_keepalive(
                    prefix,
                    carry,
                    response,
                    downstream,
                    forward.request_id.as_str(),
                    translate::KeepAlive {
                        clock: clock.clone(),
                        interval: forward.state.settings.get().keep_alive_interval,
                        elapsed_before: headers_wait + started.elapsed(),
                    },
                );
                let body = crate::gateway::error::private_stream(
                    body,
                    downstream,
                    forward.request_id.as_str(),
                    redactor.clone(),
                );
                return Ok(Success {
                    status,
                    streamed: true,
                    raw_streamed: false,
                    response: build_response(forward, status, &headers, prepared, body),
                    // 首个语义事件此刻还没到：不用心跳的时间冒充首字，
                    // 由响应体在真的看到语义内容时记时（§6.6）。
                    first_token: None,
                    first_byte: Some(headers_wait + started.elapsed()),
                    first_content: Some(clock),
                    output_tokens: None,
                    usage_tokens: None,
                    usage_parts: (None, None),
                    usage_detail: None,
                    stream_state: None,
                    upstream_activity: None,
                    translation_report: None,
                });
            }
        };
        match sniffer.push(&chunk) {
            stream::Verdict::Pending => continue,
            stream::Verdict::Semantic => {
                let prefix = sniffer.take_buffer();
                let body = translate::passthrough_stream(
                    prefix,
                    response,
                    downstream,
                    forward.request_id.as_str(),
                );
                let body = crate::gateway::error::private_stream(
                    body,
                    downstream,
                    forward.request_id.as_str(),
                    redactor.clone(),
                );
                return Ok(Success {
                    status,
                    streamed: true,
                    raw_streamed: false,
                    response: build_response(forward, status, &headers, prepared, body),
                    first_token: first_token_of(started.elapsed()),
                    first_byte: Some(headers_wait + started.elapsed()),
                    first_content: None,
                    output_tokens: None,
                    usage_tokens: None,
                    usage_parts: (None, None),
                    usage_detail: None,
                    stream_state: None,
                    upstream_activity: None,
                    translation_report: None,
                });
            }
            // 语义内容出现前的明确错误事件：还没花钱，可以换号。
            stream::Verdict::Error(message) => {
                return Err(classify_pre_commit_stream_error(
                    forward,
                    target,
                    prepared,
                    status,
                    &redactor,
                    sniffer.last_error_data(),
                    &message,
                ));
            }
        }
    }
}

/// 宽限期过后继续嗅探 Responses 上游，直到首个语义事件，再交出改写 ID 的
/// 响应体；首个语义事件之前失败只能按流内错误帧收尾（响应头已经发出）。
///
/// 期间收到的每一块真实上游字节（含注释/心跳帧）都会刷新 `activity`，避免
/// 结算器误判空闲超时；同时在改写 ID 之前捕获延迟到达的上游 `response.created` ID。
async fn responses_ready(
    mut response: reqwest::Response,
    mut sniffer: stream::Sniffer,
    gateway: String,
    request_id: String,
    activity: Arc<settle::UpstreamActivity>,
    delayed_upstream_id: Arc<std::sync::Mutex<Option<String>>>,
) -> Result<(Body, bool), axum::body::Bytes> {
    let failed = |code: ErrorCode, message: &str| {
        crate::protocol::stream_error(Protocol::OpenAiResponses, code, message, Some(&request_id))
    };
    let capture_id = |bytes: &[u8]| {
        if let Ok(mut guard) = delayed_upstream_id.lock()
            && guard.is_none()
            && let Some(id) = stream::first_response_id(bytes)
        {
            *guard = Some(id);
        }
    };
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if !chunk.is_empty() {
                    activity.touch();
                    capture_id(&chunk);
                }
                match sniffer.push(&chunk) {
                    stream::Verdict::Pending => continue,
                    stream::Verdict::Semantic => {
                        let prefix = sniffer.take_buffer();
                        capture_id(&prefix);
                        return Ok((
                            translate::passthrough_responses_stream(
                                prefix,
                                response,
                                &gateway,
                                &request_id,
                            ),
                            true,
                        ));
                    }
                    stream::Verdict::Error(message) => {
                        if sniffer.response_started() {
                            let prefix = sniffer.take_buffer();
                            capture_id(&prefix);
                            if sniffer.last_error_is_explicit() {
                                return Ok((
                                    translate::passthrough_responses_stream(
                                        prefix,
                                        response,
                                        &gateway,
                                        &request_id,
                                    ),
                                    false,
                                ));
                            }
                            return Err(translate::sanitize_metered_responses_error_prefix(
                                &prefix,
                                &gateway,
                                &request_id,
                                ErrorCode::UpstreamProtocolError,
                                &message,
                            ));
                        }
                        let payload = sniffer
                            .last_error_data()
                            .and_then(|raw| serde_json::from_slice::<serde_json::Value>(raw).ok());
                        let code = crate::gateway::error::classify_stream_error(
                            payload.as_ref(),
                            &message,
                        );
                        return Err(failed(code, &format!("上游流式响应报错：{message}")));
                    }
                }
            }
            Ok(None) => {
                let tail_verdict = sniffer.finish();
                if matches!(tail_verdict, stream::Verdict::Semantic) {
                    let prefix = sniffer.take_buffer();
                    capture_id(&prefix);
                    let rewritten = translate::rewrite_responses_prefix(&prefix, &gateway);
                    return Ok((
                        Body::from_stream(futures::stream::once(async move {
                            Ok::<axum::body::Bytes, std::io::Error>(rewritten)
                        })),
                        true,
                    ));
                }
                if sniffer.response_started() {
                    let prefix = sniffer.take_buffer();
                    capture_id(&prefix);
                    if let stream::Verdict::Error(_) = &tail_verdict
                        && sniffer.last_error_is_explicit()
                    {
                        return Err(translate::rewrite_responses_prefix(&prefix, &gateway));
                    }
                    let msg = match &tail_verdict {
                        stream::Verdict::Error(m) => m.as_str(),
                        _ => "上游流式响应在产生内容前就结束",
                    };
                    return Err(translate::sanitize_metered_responses_error_prefix(
                        &prefix,
                        &gateway,
                        &request_id,
                        ErrorCode::UpstreamProtocolError,
                        msg,
                    ));
                }
                if let stream::Verdict::Error(message) = tail_verdict {
                    let payload = sniffer
                        .last_error_data()
                        .and_then(|raw| serde_json::from_slice::<serde_json::Value>(raw).ok());
                    let code =
                        crate::gateway::error::classify_stream_error(payload.as_ref(), &message);
                    return Err(failed(code, &format!("上游流式响应报错：{message}")));
                }
                return Err(failed(
                    ErrorCode::UpstreamProtocolError,
                    "上游流式响应在产生内容前就结束",
                ));
            }
            Err(_) => {
                if sniffer.response_started() {
                    let prefix = sniffer.take_buffer();
                    capture_id(&prefix);
                    return Err(translate::sanitize_metered_responses_error_prefix(
                        &prefix,
                        &gateway,
                        &request_id,
                        ErrorCode::UpstreamExhausted,
                        "上游流式响应中断",
                    ));
                }
                return Err(failed(ErrorCode::UpstreamExhausted, "上游流式响应中断"));
            }
        }
    }
}

/// 非流式响应整体缓冲。
///
/// 非流式响应本来就是一个 JSON 对象，逐块转发没有意义；整体读回来反而能识别
/// "违反所选协议的损坏响应"（§13.2），并取出 `usage` 用于 TPM 归还与输出速度
/// 统计。跨协议时在这里把响应体翻译回下游协议。
async fn commit_body(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    response: reqwest::Response,
    status: StatusCode,
    sent_at: Instant,
    // 这次尝试用的那把 Key（§4.2.1 的不变量 A）：异步生图任务要记住它，
    // Responses 状态链同样要记住它。
    credential: Option<&Arc<crate::credential::Credential>>,
) -> Result<Success, AttemptFailure> {
    let key_digest = credential.map(|credential| credential.credential_digest.as_str());
    let spec = prepared.endpoint.spec();
    let guard_paid = is_non_idempotent_paid_create(forward, prepared);
    let headers = response.headers().clone();
    let bytes = read_upstream_body(response, MAX_UPSTREAM_BODY_BYTES)
        .await
        .map_err(|reason| {
            if guard_paid {
                AttemptFailure::AcceptedJob {
                    error: GatewayError::new(
                        ErrorCode::UpstreamExhausted,
                        format!(
                            "账号「{}」的计费创建响应读取中断（{reason}），为避免重复扣费不再重试",
                            target.account.name
                        ),
                    )
                    .with_protocol(forward.endpoint.protocol())
                    .with_request_id(forward.request_id.as_str()),
                    upstream_status: Some(status),
                }
            } else {
                AttemptFailure::switchable(
                    ErrorCode::UpstreamExhausted,
                    format!("账号「{}」的响应读取失败：{reason}", target.account.name),
                )
                .with_status(status)
            }
        })?;

    let parsed: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| {
        if guard_paid {
            AttemptFailure::AcceptedJob {
                error: GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    format!(
                        "账号「{}」的计费创建请求已返回 {} 但响应体无法解析，为避免重复扣费不再重试",
                        target.account.name,
                        status.as_u16()
                    ),
                )
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
                upstream_status: Some(status),
            }
        } else {
            AttemptFailure::switchable(
                ErrorCode::UpstreamProtocolError,
                format!("账号「{}」返回了无法解析的响应体", target.account.name),
            )
            .with_status(status)
        }
    })?;

    let error_root = parsed
        .as_array()
        .and_then(|arr| arr.first())
        .unwrap_or(&parsed);
    let has_error_object = error_root
        .get("error")
        .is_some_and(|error| !error.is_null());
    let has_failed_status = matches!(
        parsed.get("status").and_then(serde_json::Value::as_str),
        Some("failed" | "error")
    );
    if !guard_paid
        && !spec.non_idempotent_paid_create
        && prepared.endpoint == Endpoint::Responses
        && (has_error_object || has_failed_status)
        && let Some(failure) = classify_responses_body_failure(
            forward, target, prepared, credential, status, &bytes, &parsed,
        )
    {
        return Err(failure);
    }
    if has_error_object {
        if guard_paid {
            return Err(AttemptFailure::AcceptedJob {
                error: GatewayError::new(
                    ErrorCode::UpstreamProtocolError,
                    format!(
                        "账号「{}」的计费创建接口返回 {} 且正文包含错误对象，为避免重复扣费不再重试",
                        target.account.name,
                        status.as_u16()
                    ),
                )
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
                upstream_status: Some(status),
            });
        }
        let quota_exhausted = is_quota_or_balance_exhausted_body(&bytes);
        return Err(AttemptFailure::Switchable {
            code: if quota_exhausted {
                ErrorCode::UpstreamExhausted
            } else {
                ErrorCode::UpstreamProtocolError
            },
            message: if quota_exhausted {
                format!(
                    "账号「{}」返回 {}：上游账户余额或配额已耗尽",
                    target.account.name,
                    status.as_u16()
                )
            } else {
                "供应商返回了错误对象".into()
            },
            upstream_status: Some(status),
            retry_after: None,
            upstream_body: quota_exhausted.then(|| bytes.to_vec()),
            fault: TargetFault::ByStatus,
            key_invalid: false,
            quota_exhausted,
        });
    }

    // Responses 的非流式失败对象：HTTP 200 + `status: "failed"` 是上游表达
    // "这次回答失败"的另一种形状（§13.2 修订）。字节还没发给下游，可以换号；
    // 不可重放计费创建接口（视频/图片）除外，避免二次下单扣费。
    if !spec.non_idempotent_paid_create && has_failed_status {
        let message =
            upstream_error_message(&bytes).unwrap_or_else(|| "上游返回了失败响应".to_string());
        return Err(AttemptFailure::switchable(
            ErrorCode::UpstreamProtocolError,
            format!("账号「{}」的响应失败：{message}", target.account.name),
        )
        .with_status(status));
    }

    // 非流式对话/生成响应在 200 下返回无内容空完结（典型场景：上游中转吞掉底层错误后
    // 合成空 message + `finish_reason: "stop"` + 0 usage）：字节尚未发给下游，直接换号。
    if !spec.non_idempotent_paid_create
        && let Some(reason) = stream::empty_completion_body_reason(prepared.endpoint, &parsed)
    {
        if prepared.endpoint == Endpoint::Responses && stream::response_frame_has_progress(&parsed)
        {
            let error = GatewayError::new(
                ErrorCode::UpstreamProtocolError,
                format!("账号「{}」的响应异常：{reason}", target.account.name),
            )
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str());
            return Err(AttemptFailure::MeteredFailure(Box::new(MeteredFailure {
                error,
                upstream_status: Some(status),
                usage_tokens: stream::usage_tokens(&parsed),
                usage_parts: stream::usage_parts(&parsed),
                usage_detail: Some(stream::usage_breakdown(&parsed)),
            })));
        }
        return Err(AttemptFailure::switchable(
            ErrorCode::UpstreamProtocolError,
            format!("账号「{}」的响应异常：{reason}", target.account.name),
        )
        .with_status(status));
    }

    let mut parsed = parsed;
    let mut backfill_modified = false;
    // 客户端显式要求 `response_format = "b64_json"` 而原生生图上游仅返回 `url` 时，
    // 执行带 SSRF 与体积上限保护的安全拉取并回填 `b64_json`。
    if forward.endpoint.is_image()
        && !forward.endpoint.submits_image_task()
        && media::client_wants_b64_json(&forward.body, forward.raw.as_ref())
    {
        match media::backfill_b64_json(
            &forward.state,
            target.account.allow_private_network,
            &mut parsed,
            media::MAX_MEDIA_FETCH_BYTES,
        )
        .await
        {
            Ok(modified) => backfill_modified = modified,
            Err(reason) => {
                let api_key = credential.map(|c| c.secret.as_ref()).unwrap_or("");
                let redactor = crate::security::redact::ErrorRedactor::new(
                    &target.account.name,
                    &target.account.base_url,
                    api_key,
                );
                return Err(AttemptFailure::AcceptedJob {
                    error: GatewayError::new(
                        ErrorCode::UpstreamProtocolError,
                        format!("上游已返回图片链接，但安全回填 b64_json 失败：{reason}"),
                    )
                    .with_public_message(redactor.message(&reason))
                    .with_protocol(forward.endpoint.protocol())
                    .with_request_id(forward.request_id.as_str()),
                    upstream_status: Some(status),
                });
            }
        }
    }

    // 异步生图下单成功：兼容旧 `image_tasks` 表供 `/v1/images/tasks/{id}` 查询。
    if forward.endpoint.submits_image_task() {
        remember_image_task(forward, target, key_digest, &parsed).await;
    }
    // 统一有状态资源定位登记（视频/Ark/MiniMax/Files/Batches/Anthropic Batches/
    // Gemini Operations/Files/CachedContents/Interactions/ImageTask）。
    if let Some(kind) = forward.endpoint.spec().records_resource {
        let meta_json = if forward.endpoint.submits_image_task()
            && media::client_wants_b64_json(&forward.body, forward.raw.as_ref())
        {
            serde_json::to_string(&media::ImageTaskMeta {
                response_format: Some("b64_json".into()),
                synthetic_result: None,
            })
            .ok()
        } else {
            None
        };
        remember_upstream_resource_with_meta(forward, target, key_digest, kind, &parsed, meta_json)
            .await;
    }

    let downstream = forward.endpoint.protocol();
    let upstream_protocol = prepared.endpoint.protocol();
    let body = if upstream_protocol == downstream {
        // Responses 入口：把上游的响应 ID 换成网关 ID，客户端从此只见到
        // `resp_akh_*`（§15.1）。其余协议的 ID 没有续链语义，原样透传。
        if downstream == Protocol::OpenAiResponses {
            let mut value = parsed.clone();
            let gateway = responses::gateway_id();
            // 先换成网关 ID 再落库：密封正文里不出现上游 ID，查询接口也能
            // 直接把这份真实响应对象回放给客户端（§15.1）。
            if let Some(object) = value.as_object_mut() {
                object.insert("id".into(), serde_json::json!(gateway));
            }
            record_response_state(
                forward,
                target,
                prepared,
                &gateway,
                &parsed,
                Some(&value),
                upstream_protocol,
                credential,
                responses::Durability::Persist,
            );
            Body::from(value.to_string())
        } else if backfill_modified {
            Body::from(parsed.to_string())
        } else {
            Body::from(bytes)
        }
    } else {
        // 转换失败说明上游的响应不符合它自己声明的协议：损坏响应（§13.2）。
        let converted = crate::protocol::convert_response(upstream_protocol, downstream, &parsed)
            .map_err(|reason| {
            AttemptFailure::switchable(
                ErrorCode::UpstreamProtocolError,
                format!(
                    "账号「{}」的响应无法转换回下游协议：{reason}",
                    target.account.name
                ),
            )
            .with_status(status)
        })?;
        if downstream == Protocol::OpenAiResponses {
            let mut value = converted;
            let gateway = responses::gateway_id();
            // 落库的是**转换后**的下游响应对象：查询回放才不会把上游
            // Chat/Messages 的形状原样端出去（§15）。
            if let Some(object) = value.as_object_mut() {
                object.insert("id".into(), serde_json::json!(gateway));
            }
            record_response_state(
                forward,
                target,
                prepared,
                &gateway,
                &value,
                Some(&value),
                upstream_protocol,
                credential,
                responses::Durability::Persist,
            );
            Body::from(value.to_string())
        } else {
            Body::from(converted.to_string())
        }
    };

    Ok(Success {
        status,
        streamed: false,
        raw_streamed: false,
        response: build_response(forward, status, &headers, prepared, body),
        // 非流式没有"首字事件"，用户等到**完整响应体**才算拿到内容。这一项
        // 必须进样本，否则只要某个模型的样本落在"非流式"维度上，首字维
        // （默认权重 20）就永远取中性分——一个恒定常数，等于白给（§9.3）。
        //
        // 基准与流式的 first_byte 对齐：都从**发出上游请求**算起，不含网关
        // 排队（排队另有 queued_ms 记录），两个维度才可比（§6.6）。
        first_token: Some(sent_at.elapsed()),
        first_byte: None,
        first_content: None,
        output_tokens: stream::output_tokens(&parsed),
        usage_tokens: stream::usage_tokens(&parsed),
        usage_parts: stream::usage_parts(&parsed),
        usage_detail: Some(stream::usage_breakdown(&parsed)),
        stream_state: None,
        upstream_activity: None,
        translation_report: None,
    })
}

/// 保存一次 Responses 响应的状态链记录（§15.2）。
///
/// `upstream_body` 是上游的原始响应：定位映射取它的 ID，可重放正文取入口
/// 请求体加输出项。客户端拿到响应 ID 后可能立刻引用它，所以记录在返回响应
/// 之前就**同步放进内存表**、查询优先看它；落库在后台进行，热路径不等
/// SQLite（§28）。流式响应只放骨架（`MemoryOnly`），流结束时由结算改写成
/// 完整记录落库或删除。写失败只记日志——状态链是增强能力，不能影响主流程。
#[allow(clippy::too_many_arguments)]
fn record_response_state(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    gateway_id: &str,
    upstream_body: &serde_json::Value,
    final_response: Option<&serde_json::Value>,
    upstream_protocol: Protocol,
    // 创建这条响应用的那把 Key（§4.2.1 的不变量 A、§15.1）。上游的
    // `resp_xxx` 按凭据隔离，续写与生命周期代理必须回到同一把 Key。
    credential: Option<&Arc<crate::credential::Credential>>,
    durability: responses::Durability,
) {
    // 只有上游本身是 Responses 时才有可续链的上游 ID；跨协议转来的响应
    // 没有原生 Responses ID，续链只能靠保存的正文。
    let upstream_id = (upstream_protocol == Protocol::OpenAiResponses)
        .then(|| {
            upstream_body
                .get("id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
        .flatten();
    let gateway = gateway_id.to_string();
    let account_id = target.account.id.clone();
    let target_id = target.target.id.clone();
    let endpoint = prepared.endpoint.as_str().to_string();
    responses::record_state(
        &forward.state,
        &forward.chain,
        responses::PendingState {
            gateway_id: gateway,
            upstream_id,
            account_id: Some(account_id),
            target_id: Some(target_id),
            key_id: credential.map(|key| key.id.clone()),
            endpoint: Some(endpoint),
        },
        &forward.body,
        final_response,
        forward.state.settings.get().response_state_days,
        durability,
    );
}

/// 异步生图任务定位记录的有效期（秒）。
///
/// 上游自己的任务也有过期时间；这里取一天，够客户端把一次 4K 出图轮询完，
/// 又不至于让定位表无限增长。
const IMAGE_TASK_TTL_SECS: i64 = 24 * 60 * 60;

/// 记下"这个上游任务 ID 是哪个账号接的单"（§14.9）。
///
/// 只在成功下单时调用：失败响应里没有可轮询的任务 ID。写失败只记日志——
/// 轮询是增强能力，不能反过来把已经成功的下单变成失败。
async fn remember_image_task(
    forward: &Forward,
    target: &Arc<TargetView>,
    key_digest: Option<&str>,
    body: &serde_json::Value,
) {
    let Some(task_id) = body
        .get("id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
    else {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            "异步生图下单响应里没有任务 ID，后续轮询将无法定位"
        );
        return;
    };
    let now = crate::storage::now_unix();
    let row = crate::storage::store::ImageTaskRow {
        task_id: task_id.to_string(),
        group_id: forward.group.group.id.clone(),
        account_id: target.account.id.clone(),
        target_id: Some(target.target.id.clone()),
        upstream_model: Some(target.target.upstream_model.clone()),
        key_digest: key_digest.map(str::to_string),
        created_at: now,
        expires_at: now.saturating_add(IMAGE_TASK_TTL_SECS),
    };
    if let Err(error) = forward.state.store.upsert_image_task(&row).await {
        tracing::warn!(
            %error,
            request_id = forward.request_id,
            "写入异步生图任务定位失败"
        );
    }
}

/// 把上游的非 2xx 响应分成"可切换"与"必须直接返回下游"两类。
async fn classify_upstream_error(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    response: reqwest::Response,
    status: StatusCode,
    api_key: &str,
) -> Result<Success, AttemptFailure> {
    let retry_after = response
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        // 上游头部不可信：超出时钟可表示范围的等待时间必须视为无效，
        // 否则健康结算中的 Instant + Duration 会 panic，打断故障切换。
        .filter(|seconds| {
            Instant::now()
                .checked_add(Duration::from_secs(*seconds))
                .is_some()
        });

    if is_switchable_status(status) {
        if is_non_idempotent_paid_create(forward, prepared)
            && matches!(
                status,
                StatusCode::REQUEST_TIMEOUT | StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
            )
        {
            return Err(AttemptFailure::AcceptedJob {
                error: GatewayError::new(
                    if matches!(
                        status,
                        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT
                    ) {
                        ErrorCode::UpstreamTimeout
                    } else {
                        ErrorCode::UpstreamExhausted
                    },
                    format!(
                        "账号「{}」在计费创建接口返回 {}，上游可能已接单，为避免重复扣费不再重试",
                        target.account.name,
                        status.as_u16()
                    ),
                )
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
                upstream_status: Some(status),
            });
        }
        let code = match status {
            StatusCode::TOO_MANY_REQUESTS => ErrorCode::RateLimited,
            StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => ErrorCode::UpstreamTimeout,
            _ => ErrorCode::UpstreamExhausted,
        };
        // 判据必须看正文：403 到底是"分组被停用"还是"Key 无效"，状态码本身
        // 分不出来（§12.3）。体有上限，异常上游不能靠超大错误体把网关拖垮。
        let body = read_upstream_body(response, MAX_UPSTREAM_BODY_BYTES)
            .await
            .unwrap_or_else(|reason| {
                tracing::warn!(%reason, "读取上游错误响应体失败，按空体处理");
                axum::body::Bytes::new()
            });
        // Gemini 结构化 gRPC 状态优先归类（例如 403 `USER_LOCATION_NOT_SUPPORTED` 必须按目标区域
        // 结构性故障切换而不是判死 Key；`RESOURCE_EXHAUSTED` / `UNAVAILABLE` 正确映射错误码）。
        if let Some(failure) =
            classify_gemini_error(target, status, &body, retry_after.map(Duration::from_secs))
        {
            return Err(failure);
        }
        // 403 也可能是内容审核（现场：`Request was blocked by upstream content
        // filtering`）。它必须先于下面的凭据判定：按 403 处理会把一个**没有**坏
        // 的账号判成 Key 失效/故障，冷却之后照样拒（§12.3、§13.3）。
        let text = upstream_error_message(&body)
            .unwrap_or_else(|| format!("上游返回 {}", status.as_u16()));
        // 上游把会话钉在别的渠道上（§13.3）：换账号可能就过。先于凭据判定，
        // 否则会被当成账号级故障，把一个健康账号冷却掉（冷却了也没用）。
        if is_session_unroutable(&text) {
            tracing::warn!(
                request_id = forward.request_id,
                account = target.account.name,
                model = target.target.upstream_model,
                upstream_status = status.as_u16(),
                "上游无法把会话路由回原渠道，换渠道重试"
            );
            let public = crate::security::redact::ErrorRedactor::new(
                &target.account.name,
                &target.account.base_url,
                api_key,
            )
            .payload(&serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null));
            return Err(AttemptFailure::SessionUnroutable {
                status,
                message: text,
                public: Some(public),
            });
        }
        if is_content_filtered(status, &text) {
            tracing::warn!(
                request_id = forward.request_id,
                account = target.account.name,
                model = target.target.upstream_model,
                upstream_status = status.as_u16(),
                "上游内容审核拒绝，换渠道重试"
            );
            let public = crate::security::redact::ErrorRedactor::new(
                &target.account.name,
                &target.account.base_url,
                api_key,
            )
            .payload(&serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null));
            return Err(AttemptFailure::ContentFiltered {
                status,
                message: text,
                public: Some(public),
            });
        }
        let quota_exhausted = is_quota_or_balance_exhausted(status, &body);
        let (code, message, retry_after) = if quota_exhausted {
            tracing::warn!(
                request_id = forward.request_id,
                account = target.account.name,
                model = target.target.upstream_model,
                upstream_status = status.as_u16(),
                "上游账户余额或配额耗尽，隔离凭据并立即切换渠道"
            );
            (
                ErrorCode::UpstreamExhausted,
                format!(
                    "账号「{}」返回 {}：上游账户余额或配额已耗尽",
                    target.account.name,
                    status.as_u16()
                ),
                None,
            )
        } else {
            (
                code,
                format!(
                    "账号「{}」返回 {}{}",
                    target.account.name,
                    status.as_u16(),
                    retry_after
                        .map(|s| format!("，建议 {s} 秒后重试"))
                        .unwrap_or_default()
                ),
                retry_after.map(Duration::from_secs),
            )
        };
        return Err(AttemptFailure::Switchable {
            code,
            message,
            upstream_status: Some(status),
            retry_after,
            upstream_body: Some(body.to_vec()),
            fault: TargetFault::ByStatus,
            key_invalid: false,
            quota_exhausted,
        });
    }

    // 参数错误保留 HTTP 状态；供应商正文只进入服务端诊断，不向客户透传。
    // 错误体同样有上限：异常上游不能靠一个超大错误体把网关拖垮。
    let bytes = read_upstream_body(response, MAX_UPSTREAM_BODY_BYTES)
        .await
        .unwrap_or_else(|reason| {
            tracing::warn!(%reason, "读取上游错误响应体失败，按空体处理");
            axum::body::Bytes::new()
        });
    // Gemini 将无效 API Key 报成 HTTP 400 + `details[].reason == "API_KEY_INVALID"`
    // （或 `error.status == "UNAUTHENTICATED"`），必须在这里先截获并触发账号内换 Key！
    if let Some(failure) =
        classify_gemini_error(target, status, &bytes, retry_after.map(Duration::from_secs))
    {
        return Err(failure);
    }
    let error_payload = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    let full_message = redacted_error_message(&error_payload);
    let message = full_message
        .as_deref()
        .map(|text| text.chars().take(400).collect::<String>())
        .unwrap_or_else(|| format!("上游返回 {}", status.as_u16()));
    let terminal = |code| {
        let mut error = GatewayError::new(code, &message)
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str())
            .with_public_message(
                crate::security::redact::ErrorRedactor::new(
                    &target.account.name,
                    &target.account.base_url,
                    api_key,
                )
                .payload(&error_payload),
            );
        if let Some(seconds) = retry_after {
            error = error.with_retry_after(seconds);
        }
        AttemptFailure::Terminal {
            error,
            upstream_status: Some(status),
        }
    };
    // 明确的策略拒绝和超长输入无需换账号重发，也不影响后续同会话的缓存和健康。
    if status == StatusCode::BAD_REQUEST
        && Endpoint::INFERENCE.contains(&prepared.endpoint)
        && let Some(code) = terminal_input_refusal(&error_payload)
    {
        return Err(terminal(code));
    }
    // 请求已通过网关自身体量上限，上游返回 413 表明只是该上游反向代理限制更窄，
    // 未开始生成、未消耗 token，优先换到其他站点重试。
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            request_bytes = forward.request_bytes,
            detail = %message,
            "上游返回 413 请求体过大，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::PayloadTooLarge {
            status,
            message,
            public: Some(public),
        });
    }
    // 形状已经发对了却还是收到"requires adaptive thinking"，被拒的是**档位**：
    // 这是（账号，上游模型）级的事实，记下来让重试与之后的请求都换一个这个账号
    // 能接受的档位（§14.6）。
    let shape = adaptive_shape(&prepared.body);
    // 没有 `output_config.effort` 说明这次走的正是 `Omit`（不指定档位）。
    // 它也失败了，就必须记下来——否则 `plan()` 永远不会走到"降档"那一步，
    // 会在同一个 `Omit` 上反复重试（§14.6 修订）。
    if adaptive_effort_rejection(status, &message, shape) && shape.effort.is_none() {
        forward.state.runtime.evidence.note_omitted_failed(
            &target.account.id,
            &target.target.upstream_model,
            Instant::now(),
        );
    }
    if adaptive_effort_rejection(status, &message, shape)
        && let Some(effort) = shape.effort
    {
        // 先记下这次拒绝，再由调用方按新事实决定重发什么（§14.6）。
        forward.state.runtime.evidence.note_effort_rejected(
            &target.account.id,
            &target.target.upstream_model,
            effort,
            Instant::now(),
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::EffortRejected {
            rejected: effort,
            status,
            message,
            public: Some(public),
        });
    }
    // 形状已经对了、档位已经降到"不指定"，上游还是回同一句：这句话就与请求
    // 无关了——是这条渠道自己的实现问题（现场：同一个中转站的一条渠道把
    // thinking 改写成旧的 enabled 形状，无论 Akhub 发什么档位都回这句话）。
    // 换一个目标再试几乎免费（§13.7）。
    if status == StatusCode::BAD_REQUEST
        && shape.adaptive
        && shape.effort.is_none()
        && message.contains("adaptive thinking")
    {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            detail = %message,
            "上游连不指定档位的自适应思考也拒绝，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::EffortExhausted {
            status,
            message,
            public: Some(public),
        });
    }
    // 渠道自己的上游账号被停用（现场 2026-11-26，可达鸭-claude team rt：
    // `This organization has been disabled`）：与请求无关，换渠道；按故障计，
    // 让这个目标冷却，否则粘性会话会一次次落回同一条死渠道。必须先于可归因
    // 判定——这句话里 "organization" 之外的词不在词表，但 "disabled" 不是
    // 参数名，不能让 400 直接透给客户端。
    if is_account_disabled(status, &message) {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            detail = %message,
            "上游账号/组织被停用，换渠道重试"
        );
        return Err(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamExhausted,
            message: format!(
                "账号「{}」返回 {}：{}",
                target.account.name,
                status.as_u16(),
                message
            ),
            upstream_status: Some(status),
            retry_after: None,
            upstream_body: Some(bytes.to_vec()),
            fault: TargetFault::ByStatus,
            key_invalid: false,
            quota_exhausted: false,
        });
    }
    // 渠道自己没有这个模型（现场 2026-11-21，可达鸭-cursor：`unknown provider for
    // model claude-opus-5.5`）：与请求无关，换渠道；按结构性故障计，连续 2 次触发
    // 60s..3600s 长退避，否则低价缺模型目标会反复中签。必须先于可归因判定。
    if is_channel_missing_model(status, &message) {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            detail = %message,
            "上游渠道没有这个模型，换渠道重试"
        );
        return Err(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamExhausted,
            message: format!(
                "账号「{}」返回 {}：{}",
                target.account.name,
                status.as_u16(),
                message
            ),
            upstream_status: Some(status),
            retry_after: None,
            upstream_body: Some(bytes.to_vec()),
            fault: TargetFault::Structural,
            key_invalid: false,
            quota_exhausted: false,
        });
    }
    // 会话被上游钉在别的渠道上（§13.3）：换账号可能就过，且不是账号故障。
    // 必须同样先于 `is_opaque_rejection`：这句话里没有可归因的参数名，
    // 落进 opaque 会被当成"上游抽了"，走不到"换渠道"这条正确路径。
    if is_session_unroutable(&message) {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            "上游无法把会话路由回原渠道，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::SessionUnroutable {
            status,
            message,
            public: Some(public),
        });
    }
    // 内容审核拒绝（§13.3）：上游没开始生成、没消耗 token，而这份输入在别的
    // 账号上可能过得了。必须先于 `is_opaque_rejection` 判断——那句英文里既有
    // "blocked"（不在可归因清单里）也不在"泛泛的拒绝"清单里，落进下面任何一条
    // 都会被当成"客户端参数错了"或"上游抽了"。
    if is_content_filtered(status, &message) {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            "上游内容审核拒绝，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::ContentFiltered {
            status,
            message,
            public: Some(public),
        });
    }
    // 上游以 400/422 返回临时服务异常文案（如 New-API 中转站后端渠道异常时返回
    // `模型服务暂时异常，请稍后重试。`）：属于上游故障而非客户端参数错误，按
    // 瞬时服务故障结算，正常尝试其他健康渠道。
    // 必须放在 `is_session_unroutable` / `is_content_filtered` 之后以保留明确拒绝的
    // 专用处置（中性结算、清粘性、内容审核单次切换上限）；同时排除无幂等键的不可重放
    // 计费创建，避免在未确认首渠道未接单时二次下单。判定使用未截断的完整消息。
    let inference =
        Endpoint::INFERENCE.contains(&prepared.endpoint) && prepared.media_adapter.is_none();
    let named_outage = inference
        && is_token_inference_request(forward, target)
        && named_model_unavailable(status, &error_payload, &target.target.upstream_model);
    if !is_non_idempotent_paid_create(forward, prepared)
        && (named_outage
            || is_transient_service_error(status, full_message.as_deref().unwrap_or(&message)))
    {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            detail = %message,
            "上游以 4xx 返回临时服务异常，换渠道重试"
        );
        return Err(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamExhausted,
            message: format!(
                "账号「{}」返回 {}：{}",
                target.account.name,
                status.as_u16(),
                message
            ),
            upstream_status: Some(status),
            retry_after: retry_after.map(Duration::from_secs),
            upstream_body: Some(bytes.to_vec()),
            // 切换沿用原判据。只有未附带其他分类、参数或计费数据的明确拒绝，
            // 才能影响后续请求的同路由试探。
            fault: if inference && plain_request_rejection(&error_payload).is_some() {
                TargetFault::ModelOutage
            } else {
                TargetFault::ByStatus
            },
            key_invalid: false,
            quota_exhausted: false,
        });
    }
    // 只在投递前台非流式推理且尚未接单时，把明确的模式限制当作线路能力差异。
    // 保持原请求模式和重试预算，不强制切成流式，也不影响该线路的流式健康分。
    let stream_only = rejects_nonstreaming(status, &error_payload)
        && can_switch_mode_route(forward, target, prepared)
        && [forward.body.as_ref(), &prepared.body]
            .into_iter()
            .all(|body| body.get("stream").is_none_or(|v| v == false));
    let tools_route = status == StatusCode::BAD_REQUEST
        && plain_request_rejection(&error_payload).is_some_and(requires_responses_tools)
        && can_switch_mode_route(forward, target, prepared)
        && is_responses_tool_request(forward, prepared);
    // 上游明确拒收音频/多模态能力：与单条渠道或模型路由能力相关，换其他站点重试，
    // 不罚该渠道健康分（纯文本流量仍正常）。客户端自身损坏/超长音频已在谓词内排除。
    // 必须放在 `is_content_filtered` 等更高优先级分类之后，避免审核拒绝绕过单次换站限制。
    // 判定必须使用未截断的完整消息，避免截断点后的排除词被丢掉。
    if stream_only
        || tools_route
        || (matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
        ) && full_message
            .as_deref()
            .is_some_and(is_upstream_audio_or_modality_unsupported))
    {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            stream_only,
            tools_route,
            "上游拒绝请求模式、工具或输入类型，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::OpaqueRejection {
            outcome: if stream_only {
                "stream_required"
            } else if tools_route {
                "responses_tools_required"
            } else {
                "modality_rejected"
            },
            status,
            upstream_status: status,
            message,
            public: Some(public),
        });
    }
    // 历史里的思考块签名只对签发它的渠道有效（§13.7 现场，2026-10-26）。
    //
    // 现场：可达鸭-ccmax（Claude Code Max 渠道）认不出别的渠道签发的 thinking，
    // 会话一旦在别处跑过，回来的请求就收到 `messages.8.content.0: Invalid
    // \`signature\` in \`thinking\` block`；同一份请求体两秒后在别的渠道 200。
    // 签名是**渠道的事实**，不是客户端的参数错误；400 在开始生成之前、没消耗
    // token，所以换一个渠道重试几乎免费（与无法归因的 400 同处置）。
    if is_foreign_replayed_state(status, &message) {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            reason = "history_rejected",
            "上游无法校验历史状态，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::OpaqueRejection {
            outcome: "history_rejected",
            status,
            upstream_status: status,
            message,
            public: Some(public),
        });
    }
    // 上游明确要求客户端重建会话时，保持 HTTP 400，不换账号、不修改历史，
    // 也不把客户可处理的问题记成供应商故障。
    // 归因按实际投递协议，返回的错误格式仍由客户端入口决定。
    if status == StatusCode::BAD_REQUEST
        && prepared.endpoint.protocol() == Protocol::OpenAiResponses
        && full_message
            .as_deref()
            .is_some_and(crate::gateway::error::requires_client_context_rebuild)
    {
        return Err(AttemptFailure::Terminal {
            error: GatewayError::new(ErrorCode::SessionUnroutable, "上游要求客户端重建会话")
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
            upstream_status: Some(status),
        });
    }
    // 无法归因的 400：上游在开始生成之前就拒了，**没有消耗任何 token**。
    // 换一个渠道重试几乎免费，而直接透给客户端就把"上游此刻抽了"变成了用户可见
    // 的失败（§13.7）。归因得到请求本身的 400 不走这条路。
    //
    // 这句"检查你的消息历史"也要换：现场（2026-11-22，cursor 反代）它说的是历史里
    // 带着别的渠道的状态，同一份请求体换一个账号就 200。与上面两句共用同一个
    // 重试预算，不是无界重试。
    let history = is_foreign_history_replay(status, &message);
    if history || is_opaque_rejection(status, &message) {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            history,
            "上游返回 400，换渠道重试"
        );
        let public = crate::security::redact::ErrorRedactor::new(
            &target.account.name,
            &target.account.base_url,
            api_key,
        )
        .payload(&error_payload);
        return Err(AttemptFailure::OpaqueRejection {
            outcome: if history {
                "history_unreadable"
            } else {
                "opaque_rejection"
            },
            status,
            upstream_status: status,
            message,
            public: Some(public),
        });
    }
    tracing::warn!(request_id = forward.request_id, account = target.account.name,
        upstream_status = status.as_u16(), detail = %message, "上游拒绝请求");
    Err(terminal(ErrorCode::UnsupportedParameter))
}

/// 非流式 Responses 200 失败体的防重复投递与工具能力分类。
#[allow(clippy::too_many_arguments)]
fn classify_responses_body_failure(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    credential: Option<&Arc<crate::credential::Credential>>,
    status: StatusCode,
    bytes: &[u8],
    parsed: &serde_json::Value,
) -> Option<AttemptFailure> {
    let full_message = redacted_error_message(parsed).unwrap_or_default();
    let display_message: String = if full_message.is_empty() {
        "上游返回了失败响应".into()
    } else {
        full_message.chars().take(400).collect()
    };
    let api_key = credential.map(|c| c.secret.as_ref()).unwrap_or("");
    let redactor = crate::security::redact::ErrorRedactor::new(
        &target.account.name,
        &target.account.base_url,
        api_key,
    );
    if stream::response_frame_has_progress(parsed) {
        let code = crate::gateway::error::classify_stream_error(Some(parsed), &full_message);
        let error = GatewayError::new(
            code,
            format!(
                "账号「{}」的响应失败：{display_message}",
                target.account.name
            ),
        )
        .with_public_message(redactor.payload(parsed))
        .with_protocol(forward.endpoint.protocol())
        .with_request_id(forward.request_id.as_str());
        return Some(AttemptFailure::MeteredFailure(Box::new(MeteredFailure {
            error,
            upstream_status: Some(status),
            usage_tokens: stream::usage_tokens(parsed),
            usage_parts: stream::usage_parts(parsed),
            usage_detail: Some(stream::usage_breakdown(parsed)),
        })));
    }
    let quota_exhausted = is_quota_or_balance_exhausted_body(bytes);
    let classified = crate::gateway::error::classify_stream_error(Some(parsed), &full_message);
    if !quota_exhausted
        && classified == ErrorCode::UpstreamProtocolError
        && requires_responses_tools(&full_message)
    {
        if can_switch_mode_route(forward, target, prepared)
            && is_responses_tool_request(forward, prepared)
            && plain_tool_event(parsed)
        {
            tracing::warn!(
                request_id = forward.request_id,
                account = target.account.name,
                model = target.target.upstream_model,
                upstream_status = status.as_u16(),
                "上游非流式 Responses 返回工具线路能力限制，换渠道重试"
            );
            return Some(AttemptFailure::OpaqueRejection {
                outcome: "responses_tools_required",
                status: StatusCode::BAD_REQUEST,
                upstream_status: status,
                message: display_message,
                public: Some(redactor.payload(parsed)),
            });
        }
        return Some(AttemptFailure::Terminal {
            error: GatewayError::new(ErrorCode::UnsupportedParameter, "上游无法使用当前工具组合")
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
            upstream_status: Some(status),
        });
    }
    None
}

/// 统一分类提交前 SSE 错误帧。
///
/// 必须先消费结构化额度耗尽与安全策略/流式标准错误码（如 `cyber_policy`、
/// `insufficient_quota`），仅在未被更明确信号归类时，才按未截断的完整消息判断是否
/// 属于工具或输入模态能力拒收（中性跨站切换）。
fn classify_pre_commit_stream_error(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    status: StatusCode,
    redactor: &crate::security::redact::ErrorRedactor,
    error_data: Option<&[u8]>,
    fallback_message: &str,
) -> AttemptFailure {
    let error_payload =
        error_data.and_then(|raw| serde_json::from_slice::<serde_json::Value>(raw).ok());
    let full_message = error_data
        .and_then(upstream_error_message_full)
        .unwrap_or_else(|| fallback_message.to_string());
    let classified =
        crate::gateway::error::classify_stream_error(error_payload.as_ref(), &full_message);
    let quota_exhausted = classified != ErrorCode::CyberPolicy
        && (error_data.is_some_and(is_quota_or_balance_exhausted_body)
            || is_quota_or_balance_exhausted_text(&full_message));
    let code = if quota_exhausted {
        ErrorCode::UpstreamExhausted
    } else {
        classified
    };
    let tools_route =
        code == ErrorCode::UpstreamProtocolError && requires_responses_tools(&full_message);
    // 明确提及线路能力，但有状态、带用量、存在参数冲突或并非该工具请求时，
    // 也不能再掉入通用的协议错误重试分支。
    if tools_route
        && !(can_switch_mode_route(forward, target, prepared)
            && is_responses_tool_request(forward, prepared)
            && error_payload.as_ref().is_some_and(plain_tool_event))
    {
        return AttemptFailure::Terminal {
            error: GatewayError::new(ErrorCode::UnsupportedParameter, "上游无法使用当前工具组合")
                .with_protocol(forward.endpoint.protocol())
                .with_request_id(forward.request_id.as_str()),
            upstream_status: Some(status),
        };
    }
    if !quota_exhausted
        && code == ErrorCode::UpstreamProtocolError
        && (tools_route || is_upstream_audio_or_modality_unsupported(&full_message))
    {
        let display_message: String = full_message.chars().take(400).collect();
        let public = redactor.payload(error_payload.as_ref().unwrap_or(&serde_json::Value::Null));
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            model = target.target.upstream_model,
            upstream_status = status.as_u16(),
            tools_route,
            "上游流式响应拒绝工具或输入类型，换渠道重试"
        );
        return AttemptFailure::OpaqueRejection {
            outcome: if tools_route {
                "responses_tools_required"
            } else {
                "modality_rejected"
            },
            status: StatusCode::BAD_REQUEST,
            upstream_status: status,
            message: display_message,
            public: Some(public),
        };
    }
    let summary: String = fallback_message.chars().take(200).collect();
    AttemptFailure::Switchable {
        code,
        message: format!("账号「{}」的流式响应报错：{summary}", target.account.name),
        upstream_status: Some(status),
        retry_after: None,
        upstream_body: error_data.map(<[u8]>::to_vec),
        fault: TargetFault::ByStatus,
        key_invalid: false,
        quota_exhausted,
    }
}

/// 从上游错误体里取出未截断且已脱敏的文本，供错误分类逻辑使用。
///
/// 兼容 Gemini 数组包裹错误体以及 Responses 嵌套的 `/response/error/message`。
pub(crate) fn upstream_error_message_full(bytes: &[u8]) -> Option<String> {
    redacted_error_message(&serde_json::from_slice(bytes).ok()?)
}

fn redacted_error_message(parsed: &serde_json::Value) -> Option<String> {
    let root = parsed
        .as_array()
        .and_then(|arr| arr.first())
        .unwrap_or(parsed);
    let message = root
        .pointer("/error/message")
        .or_else(|| root.pointer("/response/error/message"))
        .or_else(|| root.get("message"))
        .and_then(serde_json::Value::as_str)?;
    Some(crate::security::redact::text(message))
}

/// 从上游错误体里取出可以安全转达的文本（截断到 400 字符）。绝不返回完整 URL、Key 或堆栈。
///
/// 兼容 Gemini 非 SSE 流式端点返回的数组包裹错误体 `[{"error":{"message":...}}]`。
pub(crate) fn upstream_error_message(bytes: &[u8]) -> Option<String> {
    upstream_error_message_full(bytes).map(|text| text.chars().take(400).collect())
}

/// 上游这个 400 是不是**无法归因**到请求本身（§13.7）。
///
/// 判据是"消息里指不出任何具体东西"：没有参数名、没有字段名、没有模型名，只有
/// 一句泛泛的"请求无法处理"。这类 400 分不清是客户端请求真的有问题，还是上游
/// 此刻自己抽了——而 400 发生在开始生成之前、**不消耗 token**，所以换渠道重试
/// 的代价只有一次请求体重传，比把真实故障当参数错误报出去小得多。
///
/// 反过来，只要能归因到请求本身，就绝不重试：`prompt is too long`、
/// `field ReasoningEffort invalid`、`max_tokens must be greater than` 这些
/// 换到哪个目标都是同一个结果，重试只会白传一遍请求体。
/// 上游这句 4xx 是不是**内容审核**拒绝了这份输入（§13.3）。
///
/// 判据取上游各自的原文，不看状态码：中转站有的回 400，有的回 422/403，还有的
/// 回 200 然后在流里报错——状态码不构成判据，那句话才是。
///
/// 这句话的特征是"说得出是谁拦的、说不出改哪个字段"：命中 `CONTENT_FILTER` 里
/// 任一句就是审核拒绝，同时要求它**不**指向具体参数，否则 `invalid content_type`
/// 这类真·参数错误会被误判成审核。
/// 上游把会话钉在某个账号/渠道上了，换账号就路由不过去（§13.3）。
///
/// 现场（2026-10-25，ccmax / opus-5-5 / wishtoapp）：
/// `This conversation can no longer be routed to its original account.`
/// `Start a new Claude Code session.`
///
/// 这是**渠道挂载关系**的问题，不是账号坏了，也不是请求写错了：上游保存了会话
/// 的加密上下文，只有当初接单的那条渠道解得开。换一个账面试，可能就落回它自己
/// 的渠道上（同一账号的不同 target 也可能是不同渠道），所以值得换渠道重试。
fn is_session_unroutable(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    const UNROUTABLE: &[&str] = &[
        "can no longer be routed",
        "routed to its original account",
        "start a new claude code session",
    ];
    UNROUTABLE.iter().any(|needle| lower.contains(needle))
}

/// 上游说"这段历史里有别的渠道签发的状态，我验不过"（§13.7 现场，2026-10-26）。
///
/// 三种形状：Anthropic 的签名验不过；Anthropic 的无签名思考块（外部上游的思考
/// 被回放过来，`thinking.signature: Field required`）；OpenAI 的
/// `encrypted content … could not be verified/decrypted`。
///
/// thinking 块的签名由签发它的渠道给出，换一条渠道（尤其是 Claude Code Max 这
/// 类把会话绑在自家订阅上的渠道）就验不过。上游把这件事说成字段错误
/// （`messages.8.content.0: Invalid \`signature\` in \`thinking\` block`），
/// 但同一份请求体换一个目标就能过，所以既不能当客户端的参数错误，也不能停下。
fn is_foreign_replayed_state(status: StatusCode, message: &str) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    let encrypted = (lower.contains("encrypted content") || lower.contains("encrypted_content"))
        && (lower.contains("could not be verified")
            || lower.contains("could not be decrypted")
            || lower.contains("verification failed"));
    // 必须同时带 "thinking"：别的字段的 signature 错误与思考块无关。
    encrypted
        || (lower.contains("signature")
            && lower.contains("thinking")
            && (lower.contains("invalid")
                || lower.contains("not valid")
                || lower.contains("mismatch")
                || lower.contains("does not match")
                || lower.contains("field required")))
}

/// 摘掉请求历史里上游必然拒绝的思考状态，返回是否摘过（§14.8）。
///
/// * Anthropic：没有签名的 thinking 块，来自外部上游或转换；
/// * Responses：没有 `encrypted_content` 的 reasoning 项，以及网关合成的
///   `rs_resp_akh_` 项。
///
/// 调用方按 `thinking_history` 记这一笔：丢的是**历史**块，本次要的思考档位
/// 照发，不该和 `effort` 那种真降档共用一个名字。
fn strip_foreign_replay_state(body: &mut serde_json::Value, protocol: Protocol) -> bool {
    match protocol {
        Protocol::AnthropicMessages => {
            let Some(messages) = body
                .get_mut("messages")
                .and_then(serde_json::Value::as_array_mut)
            else {
                return false;
            };
            let mut stripped = false;
            for message in messages.iter_mut() {
                let Some(content) = message
                    .get_mut("content")
                    .and_then(serde_json::Value::as_array_mut)
                else {
                    continue;
                };
                let before = content.len();
                content.retain(|block| {
                    block.get("type").and_then(serde_json::Value::as_str) != Some("thinking")
                        || block
                            .get("signature")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|signature| !signature.is_empty())
                });
                stripped |= content.len() != before;
            }
            // 只有思考块的消息摘空后是非法的，整条移除。
            if stripped {
                messages.retain(|message| {
                    message
                        .get("content")
                        .and_then(serde_json::Value::as_array)
                        .is_none_or(|content| !content.is_empty())
                });
            }
            stripped
        }
        Protocol::OpenAiResponses => {
            let Some(items) = body
                .get_mut("input")
                .and_then(serde_json::Value::as_array_mut)
            else {
                return false;
            };
            let before = items.len();
            items.retain(|item| {
                if item.get("type").and_then(serde_json::Value::as_str) != Some("reasoning") {
                    return true;
                }
                let synthetic = item
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|id| id.starts_with("rs_resp_akh_"));
                let encrypted = item
                    .get("encrypted_content")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|content| !content.is_empty());
                encrypted && !synthetic
            });
            items.len() != before
        }
        Protocol::OpenAiChat | Protocol::Gemini => false,
    }
}

fn is_content_filtered(status: StatusCode, message: &str) -> bool {
    if status.is_server_error() {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    const CONTENT_FILTER: &[&str] = &[
        "content filtering",
        "content filter",
        "content_filter",
        "content_policy",
        "content policy",
        "moderation",
        "safety system",
        "blocked by upstream",
        "responsible ai",
        "prohibited_content",
        "harm_category_",
        "blockreason",
        "block_reason",
        // 国内中转站大多直接用中文回这句：同一个判据。
        "内容审核",
        "敏感词",
        "内容安全",
        "违规内容",
    ];
    if !CONTENT_FILTER.iter().any(|needle| lower.contains(needle)) {
        return false;
    }
    const ATTRIBUTABLE: &[&str] = &[
        "content_type",
        "invalid",
        "must be",
        "required",
        "missing",
        "unsupported",
        "not supported",
        "parameter",
    ];
    !ATTRIBUTABLE.iter().any(|needle| lower.contains(needle))
}
/// 上游这句 400 是不是"这个渠道没有配这个模型"：换别的渠道就能过。
/// 上游把"这个组织/账号被停用"当成 400 回（§13.3 修订）。
///
/// 现场（2026-11-26 06:58:41Z，可达鸭-claude team rt，claude-opus-5-5）：
///
/// ```text
/// This organization has been disabled. An organization admin can appeal at
/// https://console.anthropic.com/appeal (Reference: TS-01a…)
/// ```
///
/// 这是**这个渠道自己的上游账号**被 Anthropic 停用了，和客户端的请求无关：
/// 同一时刻同一分组里的另一个渠道正常接单。旧判据把它归进"可归因的参数错误"
/// 直接透 400，于是一条坏渠道能把整条请求打死——粘性会话更是每次都落回去，
/// 客户端看到的是一模一样的 400（现场连续 6 次）。
///
/// 处置与"渠道没有这个模型"一致：换渠道重试，并**按目标故障计**（这个账号
/// 确实坏了，冷却它才是对的）。400 发生在开始生成之前，换渠道几乎免费。
fn is_account_disabled(status: StatusCode, message: &str) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    let subject = lower.contains("organization")
        || lower.contains("workspace")
        || lower.contains("account")
        || lower.contains("project");
    let state = lower.contains("has been disabled")
        || lower.contains("been disabled")
        || lower.contains("has been suspended")
        || lower.contains("been suspended")
        || lower.contains("has been deactivated")
        || lower.contains("been deactivated")
        || lower.contains("is disabled")
        || lower.contains("is suspended");
    subject && state
}

fn is_channel_missing_model(status: StatusCode, message: &str) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("unknown provider for model")
        || lower.contains("no available channel")
        || lower.contains("model_not_found")
        || (lower.contains("model") && lower.contains("does not exist"))
        || message.contains("无可用渠道")
}

/// 只对可按 Token 计费的推理启用模型级临时故障处理，排除原生后台请求。
fn is_token_inference_request(forward: &Forward, target: &TargetView) -> bool {
    Endpoint::INFERENCE.contains(&forward.endpoint)
        && !forward.body.get("background").is_some_and(|v| v == true)
        && target.base_call_price().is_none()
        && matches!(
            target.upstream_price.billing_mode,
            crate::multiplier::probe::PriceBillingMode::Unknown
                | crate::multiplier::probe::PriceBillingMode::Token
        )
}

/// 只接受单一且未附其他分类的错误。明确的参数、限流、权限或用量不能触发模型退避。
fn plain_request_rejection(payload: &serde_json::Value) -> Option<&str> {
    if payload.as_object()?.len() != 1 {
        return None;
    }
    plain_error_message(payload.get("error")?)
}

fn plain_error_message(error: &serde_json::Value) -> Option<&str> {
    let error = error.as_object()?;
    if !error.iter().all(|(key, v)| match key.as_str() {
        "message" => true,
        "param" => v.is_null() || v == "",
        "code" | "type" => {
            v.is_null() || v == "" || v == "invalid_request_error" || v == "bad_request"
        }
        _ => false,
    }) {
        return None;
    }
    error.get("message")?.as_str().map(str::trim)
}

/// 仅识别明确的输入拒绝。不能仅凭 400、短关键词或厂商自定义代码推断。
fn terminal_input_refusal(payload: &serde_json::Value) -> Option<ErrorCode> {
    let message = plain_request_rejection(payload)?;
    let lower = message.to_ascii_lowercase();
    let safety = lower.starts_with("your request violates our safety policy.");
    let context = lower
        .strip_prefix("this model's maximum context length is ")
        .and_then(|v| v.split_once(" tokens"))
        .is_some_and(|(number, _)| number.parse::<u64>().is_ok_and(|n| n > 0));
    if safety && !lower.contains("maximum context length") {
        Some(ErrorCode::ContentFiltered)
    } else if context && !lower.contains("safety policy") {
        Some(ErrorCode::ContextLengthExceeded)
    } else {
        None
    }
}

fn can_switch_mode_route(forward: &Forward, target: &TargetView, prepared: &Prepared) -> bool {
    Endpoint::INFERENCE.contains(&prepared.endpoint)
        && prepared.media_adapter.is_none()
        && is_token_inference_request(forward, target)
        && !target.upstream_price.has_any_call_price()
        && forward.raw.is_none()
        && forward.chain.reference.is_none()
        && forward.chain.pinned.is_none()
        && forward.chain.task_response.is_none()
        && [forward.body.as_ref(), &prepared.body]
            .into_iter()
            .all(|body| body.get("background").is_none_or(|v| v == false))
}

fn plain_tool_event(payload: &serde_json::Value) -> bool {
    // 标准 Responses 顶层 error 事件无嵌套 error 对象，直接按同口径校验顶层字段。
    if payload.get("type").and_then(serde_json::Value::as_str) == Some("error")
        && payload.get("response").is_none()
        && payload.get("error").is_none()
    {
        let Some(obj) = payload.as_object() else {
            return false;
        };
        if !obj.iter().all(|(k, v)| match k.as_str() {
            "type" | "message" => true,
            "param" => v.is_null() || v == "",
            "code" => v.is_null() || v == "" || v == "invalid_request_error" || v == "bad_request",
            "sequence_number" => v.is_null() || v.is_u64(),
            _ => false,
        }) {
            return false;
        }
        return obj
            .get("message")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .is_some_and(requires_responses_tools);
    }
    let event = payload.get("response").unwrap_or(payload);
    let error = event.get("error").and_then(plain_error_message);
    error.is_some_and(requires_responses_tools)
        && (payload.get("response").is_none() || payload.get("error").is_none())
        && [payload, event].into_iter().all(|value| {
            ["usage", "message", "param", "code"]
                .into_iter()
                .all(|k| value.get(k).is_none_or(serde_json::Value::is_null))
                && value
                    .get("output")
                    .is_none_or(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty))
        })
}

fn is_responses_tool_request(forward: &Forward, prepared: &Prepared) -> bool {
    forward.endpoint == Endpoint::Responses
        && prepared.endpoint == Endpoint::Responses
        && [forward.body.as_ref(), &prepared.body]
            .into_iter()
            .all(|body| {
                body.get("tools")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|tools| !tools.is_empty())
                    && ["previous_response_id", "conversation"]
                        .into_iter()
                        .all(|key| body.get(key).is_none_or(serde_json::Value::is_null))
            })
}

/// 只有这一条明确要求另一条支持 Responses 的线路。不能放宽到普通工具参数报错。
fn requires_responses_tools(message: &str) -> bool {
    const NOTICE: &str = "the selected model and tools require a responses-capable route. use a group with responses support or omit the incompatible tools.";
    message
        .trim()
        .to_ascii_lowercase()
        .strip_prefix(NOTICE)
        .is_some_and(only_optional_request_id)
}

fn rejects_nonstreaming(status: StatusCode, payload: &serde_json::Value) -> bool {
    status == StatusCode::BAD_REQUEST
        && plain_request_rejection(payload) == Some("当前分组不支持非流式请求")
}

/// 部分兼容服务把指定型号暂不可用报成了 400。只识别当前上游型号的
/// 完整拒绝语句和可选请求编号。单独出现「检查模型名称」仍属客户端错误。
fn named_model_unavailable(status: StatusCode, payload: &serde_json::Value, model: &str) -> bool {
    use serde_json::Value;
    if status != StatusCode::BAD_REQUEST || model.is_empty() {
        return false;
    }
    let Some(error) = payload.get("error").and_then(Value::as_object) else {
        return false;
    };
    if ["usage", "id", "choices", "output", "response"]
        .iter()
        .any(|k| payload.get(*k).is_some_and(|v| !v.is_null()))
        || error.get("usage").is_some_and(|v| !v.is_null())
        || error.get("param").is_some_and(|v| !v.is_null() && v != "")
        || matches!(
            error.get("code").and_then(Value::as_str),
            Some(
                "unsupported_parameter"
                    | "invalid_parameter"
                    | "invalid_value"
                    | "content_filter"
                    | "content_policy_violation"
            )
        )
    {
        return false;
    }
    let Some(tail) = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::trim)
        .and_then(|s| s.strip_prefix("当前模型 "))
        .and_then(|s| s.strip_prefix(model))
        .and_then(|s| s.strip_prefix(" 暂不可用，请检查模型名称或切换其他模型。"))
    else {
        return false;
    };
    only_optional_request_id(tail)
}

fn only_optional_request_id(tail: &str) -> bool {
    tail.is_empty()
        || tail
            .strip_prefix(" (request id: ")
            .and_then(|s| s.strip_suffix(')'))
            .is_some_and(|id| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
}

/// 判断上游以 HTTP 400/422 返回的报错是否属于明确的上游临时服务故障。
///
/// 部分兼容 OpenAI / New-API 的中转站在后端渠道临时异常时会返回 400（如
/// `模型服务暂时异常，请稍后重试。`）。若不在此识别，会被归为客户端参数错误
/// 直接终止，既不换渠道重试也不计目标故障。
///
/// 先排除客户端可归因错误，且严禁匹配裸的"请稍后重试 / please retry / try again"，
/// 避免误判图片下载中断等客户端请求问题。
fn is_transient_service_error(status: StatusCode, message: &str) -> bool {
    if !matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
    ) {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    const ATTRIBUTABLE: &[&str] = &[
        "prompt is too long",
        "too long",
        "too many tokens",
        "context length",
        "maximum context",
        "invalid",
        "must be",
        "cannot be",
        "unsupported",
        "not supported",
        "exceeds",
        "exceed",
        "required",
        "missing",
        "unknown",
        "parameter",
        "image_download",
        "failed to download",
        "could not download",
        "image",
        "audio",
        "video",
        "tool",
        "file",
    ];
    if ATTRIBUTABLE.iter().any(|needle| lower.contains(needle)) {
        return false;
    }
    const ATTRIBUTABLE_ZH: &[&str] = &[
        "参数错误",
        "参数无效",
        "无效参数",
        "不能为空",
        "长度超限",
        "超出上下文",
        "不支持",
        "音频",
        "视频",
    ];
    if ATTRIBUTABLE_ZH
        .iter()
        .any(|needle| message.contains(needle))
    {
        return false;
    }
    const TRANSIENT_ZH: &[&str] = &[
        "模型服务暂时异常",
        "模型服务异常",
        "模型服务暂时不可用",
        "服务暂时异常",
        "服务暂时不可用",
        "服务繁忙，请稍后重试",
        "服务繁忙,请稍后重试",
        "系统繁忙，请稍后重试",
        "系统繁忙,请稍后重试",
        "上游服务暂时不可用",
        "上游服务异常",
    ];
    if TRANSIENT_ZH.iter().any(|needle| message.contains(needle)) {
        return true;
    }
    const TRANSIENT_EN: &[&str] = &[
        "service temporarily unavailable",
        "service is temporarily unavailable",
        "model service temporarily",
        "server is overloaded",
        "server is currently overloaded",
        "service is overloaded",
        "system is busy",
        "service unavailable",
        "internal server error",
        "bad gateway",
        "gateway timeout",
    ];
    let subject_temporarily_unavailable = lower.contains("temporarily unavailable")
        && (lower.contains("service")
            || lower.contains("server")
            || lower.contains("model")
            || lower.contains("upstream")
            || lower.contains("backend")
            || lower.contains("system"));
    subject_temporarily_unavailable || TRANSIENT_EN.iter().any(|needle| lower.contains(needle))
}

/// 上游把"历史里有别的渠道的状态"说成了笼统的"检查你的消息历史"。
///
/// 现场（2026-11-22 11:32，supeai.cc-cursor反代，465KB 历史）：
/// `The request could not be processed. Please check the message history,
/// tool results, files, or images and try again.` 这句里的 "message" 命中
/// 可归因词表，会被当成客户端的参数错误直接透传；实际上同一份请求体换一个
/// 账号就是 200（同类历史 72 小时里 3 组同字节数的请求体一败一成）。
fn is_foreign_history_replay(status: StatusCode, message: &str) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("message history") && lower.contains("could not be processed")
}

fn upstream_host_key(base_url: &str) -> Option<String> {
    let trimmed = base_url.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed = reqwest::Url::parse(trimmed)
        .or_else(|_| reqwest::Url::parse(&format!("https://{trimmed}")))
        .ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    match parsed.port_or_known_default() {
        Some(port) => Some(format!("{host}:{port}")),
        None => Some(host),
    }
}

/// 在剩余候选中挑选下一个尝试下标：当已有上游站返回过无法归因的 400 时，
/// 优先选择不同站点的首个候选，仅在异源站点用尽后回退到同站兄弟账号。
fn next_opaque_aware_index(
    remaining: &[&routing::Candidate],
    rejected_hosts: &std::collections::HashSet<String>,
) -> Option<usize> {
    if remaining.is_empty() {
        return None;
    }
    if rejected_hosts.is_empty() {
        return Some(0);
    }
    remaining
        .iter()
        .position(|candidate| {
            upstream_host_key(&candidate.target.account.base_url)
                .is_none_or(|key| !rejected_hosts.contains(&key))
        })
        .or(Some(0))
}

/// 判断上游报错文案是否明确表明"该渠道/路由不支持音频或多模态输入"。
///
/// 先排除客户端音频数据本身有误（损坏、格式不支持、超长/过短、下载失败、解码失败），
/// 避免对换渠道也必败的请求白白重试大请求体。
fn is_upstream_audio_or_modality_unsupported(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    const CLIENT_SIDE_AUDIO_ERRORS: &[&str] = &[
        "invalid audio",
        "invalid_audio",
        "audio_too_large",
        "audio_too_short",
        "audio is too large",
        "audio is too short",
        "too large",
        "too short",
        "missing_audio",
        "sample rate",
        "mime type",
        "unsupported audio format",
        "supported audio formats",
        "does not support audio format",
        "do not support audio format",
        "audio format",
        "for this audio format",
        "with audio output enabled",
        "could not download",
        "failed to download",
        "decode",
        "corrupt",
        "base64",
        "不支持音频格式",
        "不支持该音频格式",
        "不支持此音频格式",
        "音频格式不支持",
        "无效音频",
        "音频无效",
        "音频损坏",
        "音频解码",
        "音频过长",
        "音频过短",
        "音频过大",
        "采样率",
    ];
    if CLIENT_SIDE_AUDIO_ERRORS
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return false;
    }
    const UNSUPPORTED_PATTERNS: &[&str] = &[
        "audio input is not supported",
        "audio input not supported",
        "audio inputs are not supported",
        "input_audio is not supported",
        "audio content is not supported",
        "does not support audio",
        "does not support input_audio",
        "do not support audio",
        "does not support multimodal",
        "multimodal input is not supported",
        "不支持音频",
    ];
    UNSUPPORTED_PATTERNS
        .iter()
        .any(|needle| lower.contains(needle))
}

fn is_opaque_rejection(status: StatusCode, message: &str) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    // 指名道姓的字段/参数：上游已经告诉客户端该改什么了，这不是它的抖动。
    const ATTRIBUTABLE: &[&str] = &[
        "prompt is too long",
        "too long",
        "too many tokens",
        "context length",
        "maximum context",
        "invalid",
        "must be",
        "cannot be",
        "unsupported",
        "not supported",
        "exceeds",
        "exceed",
        "required",
        "missing",
        "unknown",
        "unexpected",
        "reasoningeffort",
        "max_tokens",
        "temperature",
        "top_p",
        "top_k",
        "budget_tokens",
        "output_config",
        "thinking",
        "tool",
        "image",
        "message",
    ];
    if ATTRIBUTABLE.iter().any(|needle| lower.contains(needle)) {
        return false;
    }
    // 还要求它确实是"泛泛的拒绝"，而不是某个我们没见过的具体说法。
    // 现场那句是唯一已知的形态；放宽到"任意短消息"会把未知的参数错误也卷进来。
    const OPAQUE: &[&str] = &[
        "could not be processed",
        "could not process",
        "check the request parameters",
        "bad request",
    ];
    OPAQUE.iter().any(|needle| lower.contains(needle))
}

/// 上游这句 400 是不是"自适应思考的档位/形状不被这个账号接受"（§14.6）。
///
/// 现场形态（supeai.top 的 claude-opus-5-5）：同一个上游站的两个域名实现不同，
/// 一个收 `low/medium/high/max`，另一个只收 `low`，其余档位回同一句
/// `claude-opus-5-5 requires adaptive thinking; omit thinking or use
/// thinking.type=adaptive and output_config.effort`。它和"形状不对"共用一句话，
/// 所以只能连形状一起判：形状已经对了还收到这句话，被拒的就是**档位**。
fn adaptive_effort_rejection(status: StatusCode, message: &str, shape: AdaptiveShape) -> bool {
    status == StatusCode::BAD_REQUEST
        && shape.adaptive
        && shape.effort.is_some()
        && message.contains("adaptive thinking")
}

/// 本次发出去的思考形状（判定"被拒的是档位"要看它）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct AdaptiveShape {
    adaptive: bool,
    effort: Option<crate::protocol::canonical::Effort>,
}

/// 从已经准备好的请求体里读回这次发射的形状。
fn adaptive_shape(body: &serde_json::Value) -> AdaptiveShape {
    let adaptive = body
        .get("thinking")
        .and_then(|thinking| thinking.get("type"))
        .and_then(serde_json::Value::as_str)
        == Some("adaptive");
    AdaptiveShape {
        adaptive,
        effort: body_effort(body),
    }
}

/// 这次真正发出去的思考档位。
///
/// Anthropic 用 `output_config.effort`，OpenAI 两个协议用 `reasoning.effort`
/// 或 `reasoning_effort`。只认第一种时，Chat/Responses 的尝试明细在记录页上
/// 永远是"默认"——档位明明发出去了，人却看不见（§24.1）。
fn body_effort(body: &serde_json::Value) -> Option<crate::protocol::canonical::Effort> {
    let raw = body
        .get("output_config")
        .and_then(|config| config.get("effort"))
        .or_else(|| {
            body.get("reasoning")
                .and_then(|reasoning| reasoning.get("effort"))
        })
        .or_else(|| body.get("reasoning_effort"))?;
    crate::protocol::canonical::Effort::parse(raw.as_str()?)
}

/// 该上游状态码是否意味着"换个目标可能就成了"（§13.2）。
fn is_switchable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::NOT_FOUND
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::PAYMENT_REQUIRED
    ) || status.is_server_error()
}

fn build_response(
    forward: &Forward,
    status: StatusCode,
    headers: &reqwest::header::HeaderMap,
    prepared: &Prepared,
    body: Body,
) -> Response {
    let mut builder = Response::builder().status(status);
    copy_response_headers(headers, &mut builder, FORWARDED_RESPONSE_HEADERS);
    // 发生降级时显式标记，绝不修改响应体去掩盖它（§14.7、§14.8）。
    if !prepared.degraded.is_empty()
        && let Ok(value) = HeaderValue::from_str(&degrade::header_value(&prepared.degraded))
    {
        builder
            .headers_mut()
            .map(|headers| headers.insert("x-akhub-degraded", value));
    }
    builder
        .header("x-akhub-request-id", forward.request_id.as_str())
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn build_raw_response(
    forward: &Forward,
    status: StatusCode,
    headers: &reqwest::header::HeaderMap,
    prepared: &Prepared,
    body: Body,
) -> Response {
    let mut builder = Response::builder().status(status);
    copy_response_headers(headers, &mut builder, RAW_FORWARDED_RESPONSE_HEADERS);
    if !prepared.degraded.is_empty()
        && let Ok(value) = HeaderValue::from_str(&degrade::header_value(&prepared.degraded))
    {
        builder
            .headers_mut()
            .map(|headers| headers.insert("x-akhub-degraded", value));
    }
    builder
        .header("x-akhub-request-id", forward.request_id.as_str())
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

/// 下游这份请求体有没有主动索取 usage（Chat 的 `stream_options.include_usage`）。
///
/// 决定「上游被我们多要来的那个收尾块要不要转发给客户端」：谁要谁得。
fn forward_body_requests_usage(body: &serde_json::Value) -> bool {
    body.get("stream_options")
        .and_then(|options| options.get("include_usage"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

/// 向上游索取 usage：置 `stream_options.include_usage = true`。
///
/// 保留 `stream_options` 里已有的其他字段（供应商扩展），只动这一项。
fn ensure_upstream_usage(body: &mut serde_json::Value) {
    let Some(object) = body.as_object_mut() else {
        return;
    };
    let options = object
        .entry("stream_options")
        .or_insert_with(|| serde_json::json!({}));
    if !options.is_object() {
        // 客户端把 stream_options 写成了非对象（畸形请求）：整个替换掉，
        // 否则加不进去。这属于修复而不是篡改，网关自己需要这一项。
        *options = serde_json::json!({});
    }
    if let Some(map) = options.as_object_mut() {
        map.insert("include_usage".into(), serde_json::json!(true));
    }
}

/// 首个语义事件是否真的送达过客户端（§6.6、§9.3）。
///
/// 流在产出任何语义内容之前就结束（上游断流、或客户端提前断开）时没有
/// 这一项：那种情况下记录里的"首字延迟 0 毫秒"是一句谎话，用量的缺失也
/// 就无从解释。
fn first_token_of(elapsed: Duration) -> Option<Duration> {
    (!elapsed.is_zero()).then_some(elapsed)
}

fn copy_response_headers(
    from: &reqwest::header::HeaderMap,
    to: &mut axum::http::response::Builder,
    allowlist: &[&str],
) {
    for name in allowlist {
        if let Some(value) = from.get(*name)
            && let (Ok(name), Ok(value)) = (
                HeaderName::try_from(*name),
                HeaderValue::from_bytes(value.as_bytes()),
            )
        {
            to.headers_mut().map(|headers| headers.insert(name, value));
        }
    }
}

/// 查询串里是否显式请求了 `alt=sse`（Gemini SSE 流式模式）。
fn query_is_alt_sse(raw_query: Option<&str>) -> bool {
    let Some(query) = raw_query else {
        return false;
    };
    query.split('&').any(|pair| {
        let Some((key, value)) = pair.split_once('=') else {
            return false;
        };
        key.eq_ignore_ascii_case("alt") && value.eq_ignore_ascii_case("sse")
    })
}

/// 上游响应头的 `Content-Type` 是否为 JSON（含 `+json` 变体）。
fn is_json_content_type(response: &reqwest::Response) -> bool {
    response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            let mime = value.split(';').next().unwrap_or("").trim();
            mime.eq_ignore_ascii_case("application/json")
                || mime.to_ascii_lowercase().ends_with("+json")
        })
}

/// 是否为不可重放的计费创建请求（无上游实际接收的 `Idempotency-Key` 的图片/视频/Gemini 计费创建类 POST）。
///
/// 仅 OpenAI 协议族转发 `idempotency-key` 请求头；Gemini 原生端点不会将该头转发给上游，
/// 因此 `GeminiPredict` / `GeminiPredictLongRunning` 即使客户端带了该头也必须禁止自动换号重试。
fn is_non_idempotent_paid_create(forward: &Forward, prepared: &Prepared) -> bool {
    let endpoint = prepared.endpoint;
    let forwards_idempotency_key = matches!(
        endpoint.protocol(),
        Protocol::OpenAiChat | Protocol::OpenAiResponses
    );
    (forward.endpoint.spec().non_idempotent_paid_create
        || endpoint.spec().non_idempotent_paid_create
        || prepared.media_adapter.is_some())
        && !(forwards_idempotency_key && forward.downstream_headers.contains_key("idempotency-key"))
}

/// 按端点的 `ModelSource` 规格安全改写 JSON 请求体中的模型字段。
fn rewrite_body_model_for_endpoint(
    endpoint: Endpoint,
    spec: upstream::EndpointSpec,
    body: &mut serde_json::Value,
    group: &GroupView,
    logical_model: &str,
    upstream_model: &str,
    model_less: bool,
) {
    if model_less {
        return;
    }
    match spec.model_source {
        upstream::ModelSource::None => {}
        upstream::ModelSource::UrlPath => {
            // Gemini URL 路径模型端点绝不随意注入顶层 `model` 字段。
            let normalized = upstream_model
                .trim()
                .strip_prefix("models/")
                .unwrap_or(upstream_model.trim());
            let full_name = format!("models/{normalized}");
            match endpoint {
                Endpoint::GeminiBatchEmbedContents => {
                    if let Some(requests) = body
                        .get_mut("requests")
                        .and_then(serde_json::Value::as_array_mut)
                    {
                        for item in requests {
                            if let Some(obj) = item.as_object_mut()
                                && obj.contains_key("model")
                            {
                                obj.insert(
                                    "model".into(),
                                    serde_json::Value::String(full_name.clone()),
                                );
                            }
                        }
                    }
                }
                Endpoint::GeminiEmbedContent => {
                    if let Some(obj) = body.as_object_mut()
                        && obj.contains_key("model")
                    {
                        obj.insert("model".into(), serde_json::Value::String(full_name));
                    }
                }
                _ => {}
            }
        }
        upstream::ModelSource::Optional => {
            if let Some(obj) = body.as_object_mut()
                && obj.contains_key("model")
            {
                let value = if endpoint == Endpoint::GeminiCachedContents {
                    let normalized = upstream_model
                        .trim()
                        .strip_prefix("models/")
                        .unwrap_or(upstream_model.trim());
                    format!("models/{normalized}")
                } else {
                    upstream_model.to_string()
                };
                obj.insert("model".into(), serde_json::Value::String(value));
            }
        }
        upstream::ModelSource::BatchItems => {
            // Anthropic Message Batches：`requests[*].params.model` 映射到对应上游模型名。
            if let Some(requests) = body
                .get_mut("requests")
                .and_then(serde_json::Value::as_array_mut)
            {
                for item in requests {
                    if let Some(params) = item
                        .get_mut("params")
                        .and_then(serde_json::Value::as_object_mut)
                        && let Some(item_model) = params
                            .get("model")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string)
                    {
                        let trimmed = item_model.trim();
                        let matches_logical = trimmed == logical_model
                            || group
                                .find_model(trimmed)
                                .is_some_and(|m| m.model.name == logical_model);
                        if matches_logical {
                            params.insert(
                                "model".into(),
                                serde_json::Value::String(upstream_model.trim().to_string()),
                            );
                        }
                    }
                }
            }
        }
        upstream::ModelSource::JsonField | upstream::ModelSource::MultipartOrJson => {
            rewrite_model(body, upstream_model);
        }
    }
}

fn neutral_score() -> score::Score {
    score::Score {
        multiplier: score::NEUTRAL,
        reliability: score::NEUTRAL,
        first_token: score::NEUTRAL,
        throughput: score::NEUTRAL,
        cache_hit: score::CACHE_NEUTRAL,
        total: score::NEUTRAL,
        exploration: 0.0,
        core_weight: 1.0,
    }
}

/// 解析价格/倍率复核使用的逻辑模型名：
/// - 有模型请求：沿用 `forward.logical_model`；
/// - 无模型请求（`model_less == true` 或 `forward.logical_model` 为空，如 `POST /v1/media`、
///   `POST /v1/media/import`、`POST /v1/files` 及无模型资源强钉）：按候选目标的
///   `logical_model_id` 反查所属逻辑模型主名，与 `plan_model_less` 保持同一口径。
fn effective_logical_model_for_pricing<'a>(forward: &'a Forward, target: &TargetView) -> &'a str {
    if !forward.chain.meta.model_less && !forward.logical_model.is_empty() {
        forward.logical_model.as_str()
    } else {
        forward
            .group
            .logical_model_name_for_target(target)
            .unwrap_or(forward.logical_model.as_str())
    }
}

/// 为资源强钉请求（如 `POST /v1/batches` 通过 `input_file_id` 或 `POST /v1/audio/tasks`
/// 通过 `mediaId` 关联原账号）构造单候选。
fn resolve_pinned_resource_candidate(
    forward: &Forward,
    context: &routing::Context<'_>,
    pin: &responses::PinnedResource,
) -> Result<routing::Candidate, (ErrorCode, String)> {
    let target_ref = if !forward.chain.meta.model_less && !forward.logical_model.is_empty() {
        let model = forward
            .group
            .find_model(&forward.logical_model)
            .ok_or_else(|| {
                (
                    ErrorCode::ModelNotFound,
                    format!("分组中不存在模型 {}", forward.logical_model),
                )
            })?;
        model
            .targets
            .iter()
            .filter(|t| t.account.enabled && t.target.enabled && t.account.id == pin.account_id)
            .find(|t| !pin.target_id.is_empty() && t.target.id == pin.target_id)
            .or_else(|| {
                model
                    .targets
                    .iter()
                    .filter(|t| {
                        t.account.enabled && t.target.enabled && t.account.id == pin.account_id
                    })
                    .max_by_key(|t| t.priority)
            })
            .map(Arc::as_ref)
    } else {
        forward
            .group
            .resolve_resource_target(&pin.target_id, &pin.account_id)
    };
    let Some(target_ref) = target_ref else {
        return Err((
            ErrorCode::ResourceNotFound,
            "关联资源不存在或所属账号未绑定当前模型".to_string(),
        ));
    };
    let target = Arc::new(target_ref.clone());
    let resolved_model = effective_logical_model_for_pricing(forward, &target);
    let logical_model_arg = (!resolved_model.is_empty()).then_some(resolved_model);
    let scoped = context.with_bound_credential(pin.key_digest.clone());
    let eligibility = if pin.key_digest.is_some() {
        routing::check_eligibility_for_model(&forward.group, &target, logical_model_arg, &scoped)
    } else {
        routing::check_eligibility_for_model(&forward.group, &target, logical_model_arg, context)
    };
    let (multiplier, endpoints) = eligibility.map_err(|reason| {
        let code = match reason {
            routing::Ineligible::MultiplierExceeded
            | routing::Ineligible::CallPriceExceeded(_)
            | routing::Ineligible::DownstreamPriceExceeded(_)
            | routing::Ineligible::DownstreamMissingPrice { .. } => ErrorCode::MultiplierExceeded,
            routing::Ineligible::MultiplierUnknown => ErrorCode::MultiplierUnknown,
            routing::Ineligible::Unsupported(_) => ErrorCode::UnsupportedParameter,
            routing::Ineligible::Unavailable(health::Unavailable::RateLimited, _) => {
                ErrorCode::RateLimited
            }
            _ => ErrorCode::NoEligibleTarget,
        };
        (
            code,
            format!("资源所属账号「{}」当前不可用", target.account.name),
        )
    })?;
    let call_price = context
        .pricing_hint
        .map(|h| h.call_candidates_for(target.upstream_price.billing_mode))
        .and_then(|cands| {
            target
                .effective_call_price_for_candidates(multiplier, cands)
                .map(|(_, p)| p)
        })
        .or_else(|| target.effective_call_price(multiplier));
    Ok(routing::Candidate {
        target,
        multiplier,
        call_price,
        score: neutral_score(),
        endpoints,
        catalog_discouraged: false,
        emergency_probe_pool: None,
        fallback_probe: false,
        fallback_rank: 0,
    })
}

/// 为模型无关入口（如 `POST /v1/files`、`POST /v1beta/files`、省略 model 的 `images/variations` /
/// `batches` / `realtime`）按账号去重构造严格分层计划，层内优先选原生支持该协议的账号。
fn plan_model_less(
    forward: &Forward,
    context: &routing::Context<'_>,
) -> Result<routing::Plan, (ErrorCode, String)> {
    use std::collections::HashMap;

    // 先做资格检查再按账号去重（check_eligibility 只读无副作用），
    // 避免同一账号上某个正在冷却的目标把该账号另一个健康目标提前挤掉。
    let mut best_per_account: HashMap<String, routing::Candidate> = HashMap::new();
    let mut last_error: Option<(ErrorCode, String)> = None;
    for model in forward.group.models.values() {
        for target in &model.targets {
            if !target.account.enabled || !target.target.enabled {
                continue;
            }
            match routing::check_eligibility_for_model(
                &forward.group,
                target,
                Some(&model.model.name),
                context,
            ) {
                Ok((multiplier, endpoints)) => {
                    let replace = match best_per_account.get(&target.account.id) {
                        None => true,
                        Some(existing) => target.priority > existing.target.priority,
                    };
                    if replace {
                        best_per_account.insert(
                            target.account.id.clone(),
                            routing::Candidate {
                                call_price: target.effective_call_price(multiplier),
                                target: Arc::clone(target),
                                multiplier,
                                score: neutral_score(),
                                endpoints,
                                catalog_discouraged: false,
                                emergency_probe_pool: None,
                                fallback_probe: false,
                                fallback_rank: 0,
                            },
                        );
                    }
                }
                Err(reason) => {
                    let code = match reason {
                        routing::Ineligible::MultiplierExceeded
                        | routing::Ineligible::CallPriceExceeded(_)
                        | routing::Ineligible::DownstreamPriceExceeded(_)
                        | routing::Ineligible::DownstreamMissingPrice { .. } => {
                            ErrorCode::MultiplierExceeded
                        }
                        routing::Ineligible::MultiplierUnknown => ErrorCode::MultiplierUnknown,
                        routing::Ineligible::Unsupported(_) => ErrorCode::UnsupportedParameter,
                        routing::Ineligible::Unavailable(health::Unavailable::RateLimited, _) => {
                            ErrorCode::RateLimited
                        }
                        _ => ErrorCode::NoEligibleTarget,
                    };
                    last_error = Some((
                        code,
                        format!("当前分组没有可用于 /{} 的上游账号", forward.endpoint.path()),
                    ));
                }
            }
        }
    }
    let eligible: Vec<routing::Candidate> = best_per_account.into_values().collect();

    if eligible.is_empty() {
        return Err(last_error.unwrap_or_else(|| {
            (
                ErrorCode::NoEligibleTarget,
                format!("当前分组没有可用于 /{} 的上游账号", forward.endpoint.path()),
            )
        }));
    }

    // 按 (is_backup ASC, priority DESC) 严格分层，层内优先选首选协议原生提供该端点的账号。
    let mut grouped: std::collections::BTreeMap<
        (bool, std::cmp::Reverse<i32>),
        Vec<routing::Candidate>,
    > = std::collections::BTreeMap::new();
    for candidate in eligible {
        let key = (
            candidate.target.account.is_backup,
            std::cmp::Reverse(candidate.target.priority),
        );
        grouped.entry(key).or_default().push(candidate);
    }
    let mut layers = Vec::with_capacity(grouped.len());
    for ((is_backup, std::cmp::Reverse(priority)), mut candidates) in grouped {
        candidates.sort_by_key(|c| {
            (
                !endpoints::serves_natively(c.target.account.preferred_protocol, forward.endpoint),
                c.target.account.id.clone(),
            )
        });
        layers.push(routing::Layer {
            priority,
            is_backup,
            candidates,
        });
    }
    let bounds =
        routing::PoolPriceBounds::from_candidates(layers.iter().flat_map(|l| l.candidates.iter()));
    Ok(routing::Plan {
        layers,
        cheapest: bounds.cheapest,
        dearest: bounds.dearest,
        cheapest_call_price: bounds.cheapest_call_price,
        dearest_call_price: bounds.dearest_call_price,
        filtered: Vec::new(),
        missing_price_sync: routing::MissingPriceSyncNeeds::default(),
    })
}

/// 在 `Walk` 创建之前（例如按需补价等待阶段）承接 `client_gone` 记录责任，
/// 避免客户端在同步等待期间断开时丢失请求记录；正常返回后立即解除。
struct PreWalkRecordGuard {
    state: SharedState,
    request_id: String,
    started_unix: i64,
    started_at: Instant,
    protocol: Protocol,
    streaming: bool,
    group_id: String,
    logical_model: String,
    request_bytes: i64,
    config_version: i64,
    armed: bool,
}

impl PreWalkRecordGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PreWalkRecordGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.state.recorder.record(RequestRecord {
            request_id: self.request_id.clone(),
            started_at: self.started_unix,
            duration_ms: self.started_at.elapsed().as_millis() as i64,
            protocol: self.protocol,
            streaming: self.streaming,
            group_id: Some(self.group_id.clone()),
            logical_model: Some(self.logical_model.clone()),
            target_id: None,
            account_id: None,
            upstream_model: None,
            request_bytes: self.request_bytes,
            upstream_status: None,
            http_status: StatusCode::OK.as_u16() as i64,
            error_code: Some(crate::gateway::error::CLIENT_GONE.to_string()),
            endpoint: None,
            degraded: None,
            effective_multiplier: None,
            cheapest_multiplier: None,
            dearest_multiplier: None,
            effective_call_price: None,
            cheapest_call_price: None,
            dearest_call_price: None,
            attempts: 0,
            queued_ms: 0,
            sticky_hit: false,
            sticky_kept: None,
            first_token_ms: None,
            input_tokens: None,
            output_tokens: None,
            config_version: Some(self.config_version),
            sticky_wait_ms: None,
            sticky_freshness: None,
            sticky_origin: None,
            output_tps: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            multiplier_source: None,
            quota_status: None,
            filter_summary: None,
            filter_details: None,
            selected_layer: None,
            key_id: None,
            key_label: None,
            effort_retries: 0,
            attempts_detail: Vec::new(),
        });
    }
}

/// 真实调用进入路由前检查缺价并立即触发按需同步（最多 2 轮，共享 10 秒等待预算与队列容量限制；
/// 若首轮补齐下游后暴露出尚未同步过价格的上游账号，再补一轮，且每侧/每账号至多实际尝试一次）。
#[allow(clippy::too_many_arguments)]
async fn sync_missing_prices_for_call(
    state: &SharedState,
    group: &mut Arc<GroupView>,
    logical_model: &str,
    endpoint: upstream::Endpoint,
    request_bytes: usize,
    translation: &Translation<'_>,
    pricing_hint: &crate::downstream::RequestPricingHint,
    credentials: &mut Arc<crate::credential::CredentialPool>,
    downstream: &mut crate::downstream::View,
    multipliers: &mut multiplier::View,
    now_unix: &mut i64,
    streaming: bool,
    queue_deadline: Instant,
) {
    let mut attempted_downstream = false;
    let mut attempted_accounts: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let sync_deadline = Instant::now() + crate::price_sync::DEFAULT_WAIT_CAP;

    for _round in 0..2 {
        if state.runtime.is_shutting_down() {
            return;
        }
        let Some(model) = group.find_model(logical_model) else {
            return;
        };
        if !model.model.enabled || !model.is_exposed() {
            return;
        }
        let probe_ctx = routing::Context {
            health: &state.runtime.health,
            perf: &state.runtime.perf,
            multipliers,
            downstream: Some(downstream),
            logical_model: Some(logical_model),
            pricing_hint: Some(pricing_hint),
            credentials,
            evidence: &state.runtime.evidence,
            translation,
            endpoint,
            allow_degrade: group.group.allow_degrade,
            protocol: endpoint.protocol(),
            streaming,
            now_unix: *now_unix,
            now: Instant::now(),
            bound_credential: None,
            request_bytes,
        };

        let mut has_eligible = false;
        let mut need_downstream = false;
        let mut missing_up: Vec<(bool, i32, String)> = Vec::new();
        for target in &model.targets {
            match routing::check_eligibility_for_model(
                group,
                target,
                Some(&model.model.name),
                &probe_ctx,
            ) {
                Ok(_) => {
                    has_eligible = true;
                }
                Err(routing::Ineligible::DownstreamMissingPrice { scope, .. }) => {
                    // 仅对具备可用 Key、兼容端点且未硬故障的目标触发按需补价，避免无效请求冲击定价接口。
                    if !routing::is_target_callable_ignoring_price(target, &probe_ctx) {
                        continue;
                    }
                    if scope.needs_downstream() {
                        need_downstream = true;
                    }
                    if scope.needs_upstream() {
                        missing_up.push((
                            target.account.is_backup,
                            target.priority,
                            target.account.id.clone(),
                        ));
                    }
                }
                Err(reason) if reason.is_queueable() => {
                    has_eligible = true;
                }
                Err(_) => {}
            }
        }

        missing_up.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        let mut upstream_account_ids = Vec::new();
        for (_, _, acc_id) in missing_up {
            if !upstream_account_ids.contains(&acc_id) {
                upstream_account_ids.push(acc_id);
            }
        }
        let all_needs = routing::MissingPriceSyncNeeds {
            need_downstream,
            upstream_account_ids,
        };
        if all_needs.is_empty() {
            return;
        }
        if has_eligible {
            // 已有其它合格目标可立即承接本次请求：不增加热路径延迟，后台顺手补齐缺价目标。
            state.price_sync.trigger_background(state, &all_needs);
            return;
        }

        let pending = routing::MissingPriceSyncNeeds {
            need_downstream: all_needs.need_downstream && !attempted_downstream,
            upstream_account_ids: all_needs
                .upstream_account_ids
                .into_iter()
                .filter(|id| !attempted_accounts.contains(id))
                .collect(),
        };
        if pending.is_empty() {
            return;
        }
        let wait_budget = sync_deadline
            .min(queue_deadline)
            .saturating_duration_since(Instant::now());
        if wait_budget.is_zero() {
            return;
        }
        // 补价等待同样受分组排队容量限制；不允许排队或队列已满时转为后台触发并立即返回。
        let Some(ticket) = state
            .runtime
            .queues
            .enter(&group.group.id, group.group.queue_capacity)
        else {
            // 当前没有可用目标，即使不能排队也保留前台补价频率。
            state
                .price_sync
                .sync_missing(state, &pending, Duration::ZERO)
                .await;
            return;
        };

        attempted_downstream |= pending.need_downstream;
        let outcome = state
            .price_sync
            .sync_missing(state, &pending, wait_budget)
            .await;
        drop(ticket);
        // 仅将本轮实际启动或并入的账号记为已尝试，避免未启动的尾部账号在后续轮次被永久跳过。
        for id in &outcome.attempted_upstream_ids {
            attempted_accounts.insert(id.clone());
        }

        // 即使 `any_progressed()` 为 false（例如并发请求刚完成刷新并进入冷却），
        // 也要重载当前快照并成对读取 `(group, credentials)`，消除竞态窗口并保持目标与 Key 同代。
        if pending.need_downstream {
            *downstream = state.runtime.downstream.view();
        }
        if !pending.upstream_account_ids.is_empty() || outcome.downstream_completed {
            let (fresh_group, fresh_credentials) = state
                .load_consistent_group_and_credentials(&group.group.id)
                .await;
            if let Some(fresh_group) = fresh_group {
                *group = fresh_group;
                *credentials = fresh_credentials;
            }
            *multipliers = state.runtime.multipliers.view();
            *now_unix = crate::storage::now_unix();
        }
        if !outcome.any_progressed() {
            return;
        }
    }
}

/// 从上游 JSON 响应体提取需要登记到 `upstream_resources` 的资源 ID。
fn extract_resource_id(kind: upstream::ResourceKind, body: &serde_json::Value) -> Option<String> {
    let pick = |val: Option<&serde_json::Value>| -> Option<String> {
        val.and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    match kind {
        upstream::ResourceKind::GeminiOperation => {
            pick(body.get("name")).or_else(|| pick(body.get("id")))
        }
        upstream::ResourceKind::GeminiFile => pick(body.get("name"))
            .or_else(|| pick(body.pointer("/file/name")))
            .or_else(|| pick(body.get("id"))),
        upstream::ResourceKind::GeminiCachedContent => {
            pick(body.get("name")).or_else(|| pick(body.get("id")))
        }
        upstream::ResourceKind::GeminiInteraction => {
            pick(body.get("id")).or_else(|| pick(body.get("name")))
        }
        upstream::ResourceKind::MinimaxVideoTask => {
            pick(body.get("task_id")).or_else(|| pick(body.get("id")))
        }
        upstream::ResourceKind::MinimaxFile => {
            pick(body.get("file_id")).or_else(|| pick(body.get("id")))
        }
        upstream::ResourceKind::AudioTask | upstream::ResourceKind::Task => pick(body.get("id"))
            .or_else(|| pick(body.get("task_id")))
            .or_else(|| pick(body.get("taskId")))
            .or_else(|| pick(body.pointer("/data/id"))),
        upstream::ResourceKind::MediaAsset => pick(body.get("id"))
            .or_else(|| pick(body.get("mediaId")))
            .or_else(|| pick(body.get("media_id")))
            .or_else(|| pick(body.pointer("/data/id"))),
        upstream::ResourceKind::ImageTask
        | upstream::ResourceKind::Video
        | upstream::ResourceKind::ArkVideoTask
        | upstream::ResourceKind::File
        | upstream::ResourceKind::Batch
        | upstream::ResourceKind::AnthropicBatch => pick(body.get("id"))
            .or_else(|| pick(body.get("task_id")))
            .or_else(|| pick(body.get("request_id"))),
    }
}

/// 将成功创建的有状态/异步资源登记到统一 `upstream_resources` 定位表。
///
/// 写库失败仅记警告日志，绝不把已经成功创建的资源返回改成失败。
async fn remember_upstream_resource_with_meta(
    forward: &Forward,
    target: &Arc<TargetView>,
    key_digest: Option<&str>,
    kind: upstream::ResourceKind,
    body: &serde_json::Value,
    meta_json: Option<String>,
) {
    let Some(resource_id) = extract_resource_id(kind, body) else {
        tracing::warn!(
            request_id = forward.request_id,
            account = target.account.name,
            kind = kind.as_str(),
            "有状态资源创建响应缺少资源 ID，后续查询将无法定位"
        );
        return;
    };
    let now = crate::storage::now_unix();
    let row = crate::storage::store::UpstreamResourceRow {
        group_id: forward.group.group.id.clone(),
        kind: kind.as_str().to_string(),
        resource_id,
        account_id: target.account.id.clone(),
        target_id: target.target.id.clone(),
        key_digest: key_digest.unwrap_or_default().to_string(),
        logical_model: forward.logical_model.clone(),
        upstream_model: target.target.upstream_model.clone(),
        protocol: forward.endpoint.protocol().as_str().to_string(),
        endpoint: forward.endpoint.as_str().to_string(),
        meta_json,
        created_at: now,
        expires_at: now.saturating_add(kind.default_ttl_secs()),
    };
    if let Err(error) = forward.state.store.upsert_upstream_resource(&row).await {
        tracing::warn!(
            %error,
            request_id = forward.request_id,
            kind = kind.as_str(),
            "写入上游资源定位记录失败"
        );
    }
}

/// 处理所有跨协议媒体适配器的上游响应：读取正文、执行协议转换、必要时回填 `b64_json`
/// 并登记有状态资源元数据（保证非幂等计费创建绝不因响应适配失败而重试下单）。
#[allow(clippy::too_many_arguments)]
async fn commit_adapted_media_response(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    adapter: endpoints::MediaAdapter,
    response: reqwest::Response,
    status: StatusCode,
    streaming: bool,
    sent_at: Instant,
    credential: Option<&Arc<crate::credential::Credential>>,
    api_key: &str,
) -> Result<Success, AttemptFailure> {
    let key_digest = credential.map(|c| c.credential_digest.as_str());
    let is_sse = upstream_streams(&response);
    let redactor = crate::security::redact::ErrorRedactor::new(
        &target.account.name,
        &target.account.base_url,
        api_key,
    );
    let accepted_err = |msg: String| AttemptFailure::AcceptedJob {
        error: GatewayError::new(ErrorCode::UpstreamProtocolError, msg.clone())
            .with_public_message(redactor.message(&msg))
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        upstream_status: Some(status),
    };

    let bytes = read_upstream_body(response, MAX_UPSTREAM_BODY_BYTES)
        .await
        .map_err(|reason| {
            accepted_err(format!(
                "账号「{}」的媒体适配响应读取失败：{reason}",
                target.account.name
            ))
        })?;

    match adapter {
        endpoints::MediaAdapter::ImagesToChat => {
            let (images, usage_val) = if is_sse {
                media::extract_images_from_chat_sse(&bytes).map_err(accepted_err)?
            } else {
                let chat_json: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|_| accepted_err("对话生图上游响应不是合法 JSON".into()))?;
                if chat_json.get("error").is_some_and(|error| !error.is_null()) {
                    return Err(accepted_err("对话生图上游返回了错误对象".into()));
                }
                let imgs =
                    media::extract_images_from_chat_json(&chat_json).map_err(accepted_err)?;
                let usage = chat_json.get("usage").cloned();
                (imgs, usage)
            };
            finish_extracted_images_to_openai_response(
                forward, target, prepared, images, usage_val, status, sent_at, key_digest, api_key,
            )
            .await
        }
        endpoints::MediaAdapter::ImagesToGemini => {
            let (images, usage_val) = if is_sse {
                media::extract_images_from_gemini_sse(&bytes).map_err(accepted_err)?
            } else {
                let gemini_json: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|_| accepted_err("Gemini 生图上游响应不是合法 JSON".into()))?;
                if gemini_json
                    .get("error")
                    .is_some_and(|error| !error.is_null())
                {
                    return Err(accepted_err("Gemini 生图上游返回了错误对象".into()));
                }
                media::extract_images_from_gemini_json(&gemini_json).map_err(accepted_err)?
            };
            finish_extracted_images_to_openai_response(
                forward, target, prepared, images, usage_val, status, sent_at, key_digest, api_key,
            )
            .await
        }
        endpoints::MediaAdapter::ImagesToGeminiImagen => {
            let imagen_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("Gemini Imagen 上游响应不是合法 JSON".into()))?;
            if imagen_json
                .get("error")
                .is_some_and(|error| !error.is_null())
            {
                return Err(accepted_err("Gemini Imagen 上游返回了错误对象".into()));
            }
            let images =
                media::extract_images_from_imagen_json(&imagen_json).map_err(accepted_err)?;
            finish_extracted_images_to_openai_response(
                forward, target, prepared, images, None, status, sent_at, key_digest, api_key,
            )
            .await
        }
        endpoints::MediaAdapter::ChatToImages => {
            let parsed: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("上游生图响应不是合法 JSON".into()))?;
            if parsed.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("上游生图接口返回了错误对象".into()));
            }
            finish_chat_to_images_success(
                forward, target, prepared, streaming, &parsed, sent_at, api_key,
            )
        }
        endpoints::MediaAdapter::ChatToGeminiImages => {
            let (images, usage_val) = if is_sse {
                media::extract_images_from_gemini_sse(&bytes).map_err(accepted_err)?
            } else {
                let gemini_json: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|_| accepted_err("Gemini 生图上游响应不是合法 JSON".into()))?;
                if gemini_json
                    .get("error")
                    .is_some_and(|error| !error.is_null())
                {
                    return Err(accepted_err("Gemini 生图上游返回了错误对象".into()));
                }
                media::extract_images_from_gemini_json(&gemini_json).map_err(accepted_err)?
            };
            let images_json = media::build_images_response_from_chat(
                &forward.state,
                target.account.allow_private_network,
                images,
                false,
                usage_val,
                false,
            )
            .await
            .map_err(accepted_err)?;
            finish_chat_to_images_success(
                forward,
                target,
                prepared,
                streaming,
                &images_json,
                sent_at,
                api_key,
            )
        }
        endpoints::MediaAdapter::ChatToGeminiImagen => {
            let imagen_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("Gemini Imagen 上游响应不是合法 JSON".into()))?;
            if imagen_json
                .get("error")
                .is_some_and(|error| !error.is_null())
            {
                return Err(accepted_err("Gemini Imagen 上游返回了错误对象".into()));
            }
            let images =
                media::extract_images_from_imagen_json(&imagen_json).map_err(accepted_err)?;
            let images_json = media::build_images_response_from_chat(
                &forward.state,
                target.account.allow_private_network,
                images,
                false,
                None,
                false,
            )
            .await
            .map_err(accepted_err)?;
            finish_chat_to_images_success(
                forward,
                target,
                prepared,
                streaming,
                &images_json,
                sent_at,
                api_key,
            )
        }
        endpoints::MediaAdapter::GeminiToImages => {
            let parsed: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("上游生图响应不是合法 JSON".into()))?;
            if parsed.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("上游生图接口返回了错误对象".into()));
            }
            finish_gemini_to_images_success(forward, target, prepared, &parsed, sent_at, api_key)
                .await
        }
        endpoints::MediaAdapter::GeminiImagenToImages => {
            let parsed: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("上游生图响应不是合法 JSON".into()))?;
            if parsed.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("上游生图接口返回了错误对象".into()));
            }
            finish_gemini_imagen_to_images_success(
                forward, target, prepared, &parsed, sent_at, api_key,
            )
            .await
        }
        endpoints::MediaAdapter::OpenAiVideosToArk => {
            let ark_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("Ark 视频任务创建响应不是合法 JSON".into()))?;
            if ark_json.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("Ark 视频任务创建返回了错误对象".into()));
            }
            let out_json = media::translate_ark_task_to_openai_video(
                &ark_json,
                &forward.logical_model,
                prepared.video_meta.as_ref(),
            )
            .map_err(accepted_err)?;
            let meta_json = prepared
                .video_meta
                .as_ref()
                .and_then(media::VideoResourceMeta::to_json_string);
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::Video,
                &out_json,
                meta_json,
            )
            .await;
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Ok(Success {
                status: StatusCode::OK,
                streamed: false,
                raw_streamed: false,
                response: build_response(
                    forward,
                    StatusCode::OK,
                    &headers,
                    prepared,
                    Body::from(out_json.to_string()),
                ),
                first_token: Some(sent_at.elapsed()),
                first_byte: None,
                first_content: None,
                output_tokens: stream::output_tokens(&ark_json),
                usage_tokens: stream::usage_tokens(&ark_json),
                usage_parts: stream::usage_parts(&ark_json),
                usage_detail: Some(stream::usage_breakdown(&ark_json)),
                stream_state: None,
                upstream_activity: None,
                translation_report: None,
            })
        }
        endpoints::MediaAdapter::ArkVideosToOpenAi => {
            let openai_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("OpenAI 视频创建响应不是合法 JSON".into()))?;
            if openai_json.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("OpenAI 视频接口返回了错误对象".into()));
            }
            let out_json = media::translate_openai_video_to_ark_task(
                &openai_json,
                &forward.logical_model,
                None,
                prepared.video_meta.as_ref(),
            )
            .map_err(accepted_err)?;
            let meta_json = prepared
                .video_meta
                .as_ref()
                .and_then(media::VideoResourceMeta::to_json_string);
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::ArkVideoTask,
                &out_json,
                meta_json,
            )
            .await;
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Ok(Success {
                status: StatusCode::OK,
                streamed: false,
                raw_streamed: false,
                response: build_response(
                    forward,
                    StatusCode::OK,
                    &headers,
                    prepared,
                    Body::from(out_json.to_string()),
                ),
                first_token: Some(sent_at.elapsed()),
                first_byte: None,
                first_content: None,
                output_tokens: stream::output_tokens(&openai_json),
                usage_tokens: stream::usage_tokens(&openai_json),
                usage_parts: stream::usage_parts(&openai_json),
                usage_detail: Some(stream::usage_breakdown(&openai_json)),
                stream_state: None,
                upstream_activity: None,
                translation_report: None,
            })
        }
        endpoints::MediaAdapter::OpenAiVideosToMinimax => {
            let mm_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("MiniMax 视频创建响应不是合法 JSON".into()))?;
            if let Some(err_msg) = media::check_minimax_base_resp_error(&mm_json) {
                return Err(accepted_err(err_msg));
            }
            if mm_json.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("MiniMax 视频接口返回了错误对象".into()));
            }
            let out_json = media::translate_minimax_task_to_openai_video(
                &mm_json,
                &forward.logical_model,
                None,
                prepared.video_meta.as_ref(),
            )
            .map_err(accepted_err)?;
            let mut next_meta = prepared.video_meta.clone().unwrap_or_default();
            if let Some(fid) = media::extract_minimax_file_id(&mm_json) {
                next_meta.file_id = Some(fid);
            }
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::Video,
                &out_json,
                next_meta.to_json_string(),
            )
            .await;
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Ok(Success {
                status: StatusCode::OK,
                streamed: false,
                raw_streamed: false,
                response: build_response(
                    forward,
                    StatusCode::OK,
                    &headers,
                    prepared,
                    Body::from(out_json.to_string()),
                ),
                first_token: Some(sent_at.elapsed()),
                first_byte: None,
                first_content: None,
                output_tokens: stream::output_tokens(&mm_json),
                usage_tokens: stream::usage_tokens(&mm_json),
                usage_parts: stream::usage_parts(&mm_json),
                usage_detail: Some(stream::usage_breakdown(&mm_json)),
                stream_state: None,
                upstream_activity: None,
                translation_report: None,
            })
        }
        endpoints::MediaAdapter::MinimaxToOpenAiVideos => {
            let openai_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("OpenAI 视频创建响应不是合法 JSON".into()))?;
            if openai_json.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("OpenAI 视频接口返回了错误对象".into()));
            }
            let out_json = media::translate_openai_video_to_minimax_create(&openai_json)
                .map_err(accepted_err)?;
            let meta_json = prepared
                .video_meta
                .as_ref()
                .and_then(media::VideoResourceMeta::to_json_string);
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::MinimaxVideoTask,
                &out_json,
                meta_json,
            )
            .await;
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Ok(Success {
                status: StatusCode::OK,
                streamed: false,
                raw_streamed: false,
                response: build_response(
                    forward,
                    StatusCode::OK,
                    &headers,
                    prepared,
                    Body::from(out_json.to_string()),
                ),
                first_token: Some(sent_at.elapsed()),
                first_byte: None,
                first_content: None,
                output_tokens: stream::output_tokens(&openai_json),
                usage_tokens: stream::usage_tokens(&openai_json),
                usage_parts: stream::usage_parts(&openai_json),
                usage_detail: Some(stream::usage_breakdown(&openai_json)),
                stream_state: None,
                upstream_activity: None,
                translation_report: None,
            })
        }
        endpoints::MediaAdapter::OpenAiVideosToGeminiVeo => {
            let veo_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("Gemini Veo 视频创建响应不是合法 JSON".into()))?;
            if veo_json.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("Gemini Veo 接口返回了错误对象".into()));
            }
            let (out_json, op_name) = media::translate_gemini_veo_op_to_openai_video(
                &veo_json,
                &forward.logical_model,
                None,
                false,
                prepared.video_meta.as_ref(),
            )
            .map_err(accepted_err)?;
            let mut next_meta = prepared.video_meta.clone().unwrap_or_default();
            next_meta.operation_name = Some(op_name);
            if let Some(uri) = media::extract_gemini_veo_video_uri(&veo_json) {
                next_meta.video_url = Some(uri);
            }
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::Video,
                &out_json,
                next_meta.to_json_string(),
            )
            .await;
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Ok(Success {
                status: StatusCode::OK,
                streamed: false,
                raw_streamed: false,
                response: build_response(
                    forward,
                    StatusCode::OK,
                    &headers,
                    prepared,
                    Body::from(out_json.to_string()),
                ),
                first_token: Some(sent_at.elapsed()),
                first_byte: None,
                first_content: None,
                output_tokens: stream::output_tokens(&veo_json),
                usage_tokens: stream::usage_tokens(&veo_json),
                usage_parts: stream::usage_parts(&veo_json),
                usage_detail: Some(stream::usage_breakdown(&veo_json)),
                stream_state: None,
                upstream_activity: None,
                translation_report: None,
            })
        }
        endpoints::MediaAdapter::GeminiVeoToOpenAiVideos => {
            let openai_json: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| accepted_err("OpenAI 视频创建响应不是合法 JSON".into()))?;
            if openai_json.get("error").is_some_and(|e| !e.is_null()) {
                return Err(accepted_err("OpenAI 视频接口返回了错误对象".into()));
            }
            let openai_id = openai_json
                .get("id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| accepted_err("OpenAI 视频创建响应缺少 id 字段".into()))?
                .to_string();
            let op_name = format!("models/{}/operations/{openai_id}", forward.logical_model);
            let completed = openai_json
                .get("status")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| matches!(s, "completed" | "succeeded"));
            let fallback_url = completed.then(|| format!("/v1/videos/{openai_id}/content"));
            let out_json = media::translate_openai_video_to_gemini_veo_op(
                &openai_json,
                &op_name,
                fallback_url.as_deref(),
            )
            .map_err(accepted_err)?;
            let mut next_meta = prepared.video_meta.clone().unwrap_or_default();
            next_meta.upstream_video_id = Some(openai_id);
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::GeminiOperation,
                &out_json,
                next_meta.to_json_string(),
            )
            .await;
            // 同步登记 ResourceKind::Video，确保回落下载 URI `/v1/videos/{id}/content` 可命中原账号下载。
            remember_upstream_resource_with_meta(
                forward,
                target,
                key_digest,
                upstream::ResourceKind::Video,
                &openai_json,
                None,
            )
            .await;
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Ok(Success {
                status: StatusCode::OK,
                streamed: false,
                raw_streamed: false,
                response: build_response(
                    forward,
                    StatusCode::OK,
                    &headers,
                    prepared,
                    Body::from(out_json.to_string()),
                ),
                first_token: Some(sent_at.elapsed()),
                first_byte: None,
                first_content: None,
                output_tokens: stream::output_tokens(&openai_json),
                usage_tokens: stream::usage_tokens(&openai_json),
                usage_parts: stream::usage_parts(&openai_json),
                usage_detail: Some(stream::usage_breakdown(&openai_json)),
                stream_state: None,
                upstream_activity: None,
                translation_report: None,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_extracted_images_to_openai_response(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    images: Vec<media::ExtractedImage>,
    usage_val: Option<serde_json::Value>,
    upstream_status: StatusCode,
    sent_at: Instant,
    key_digest: Option<&str>,
    api_key: &str,
) -> Result<Success, AttemptFailure> {
    let redactor = crate::security::redact::ErrorRedactor::new(
        &target.account.name,
        &target.account.base_url,
        api_key,
    );
    let accepted_err = |msg: String| AttemptFailure::AcceptedJob {
        error: GatewayError::new(ErrorCode::UpstreamProtocolError, msg.clone())
            .with_public_message(redactor.message(&msg))
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        upstream_status: Some(upstream_status),
    };
    let wants_b64 = media::client_wants_b64_json(&forward.body, forward.raw.as_ref());
    let is_async = forward.endpoint.submits_image_task();
    let out_json = media::build_images_response_from_chat(
        &forward.state,
        target.account.allow_private_network,
        images,
        wants_b64,
        usage_val,
        is_async,
    )
    .await
    .map_err(accepted_err)?;

    if is_async {
        let meta_json = serde_json::to_string(&media::ImageTaskMeta {
            response_format: wants_b64.then(|| "b64_json".into()),
            synthetic_result: Some(out_json.clone()),
        })
        .ok();
        remember_upstream_resource_with_meta(
            forward,
            target,
            key_digest,
            upstream::ResourceKind::ImageTask,
            &out_json,
            meta_json,
        )
        .await;
    }

    let out_status = if is_async {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    let usage_src = if is_async {
        out_json.get("result").unwrap_or(&out_json)
    } else {
        &out_json
    };
    Ok(Success {
        status: out_status,
        streamed: false,
        raw_streamed: false,
        response: build_response(
            forward,
            out_status,
            &headers,
            prepared,
            Body::from(out_json.to_string()),
        ),
        first_token: Some(sent_at.elapsed()),
        first_byte: None,
        first_content: None,
        output_tokens: stream::output_tokens(usage_src),
        usage_tokens: stream::usage_tokens(usage_src),
        usage_parts: stream::usage_parts(usage_src),
        usage_detail: Some(stream::usage_breakdown(usage_src)),
        stream_state: None,
        upstream_activity: None,
        translation_report: None,
    })
}

async fn finish_gemini_to_images_success(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    images_json: &serde_json::Value,
    sent_at: Instant,
    api_key: &str,
) -> Result<Success, AttemptFailure> {
    let redactor = crate::security::redact::ErrorRedactor::new(
        &target.account.name,
        &target.account.base_url,
        api_key,
    );
    let accepted_err = |msg: String| AttemptFailure::AcceptedJob {
        error: GatewayError::new(ErrorCode::UpstreamProtocolError, msg.clone())
            .with_public_message(redactor.message(&msg))
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        upstream_status: Some(StatusCode::OK),
    };
    let allow_text = media::gemini_request_allows_text_modality(&forward.body);
    let gemini_json = media::build_gemini_response_from_images(
        &forward.state,
        target.account.allow_private_network,
        images_json,
        &forward.logical_model,
        allow_text,
    )
    .await
    .map_err(accepted_err)?;

    let mut headers = HeaderMap::new();
    let body = if forward.endpoint == Endpoint::GeminiStreamGenerateContent {
        if query_is_alt_sse(forward.chain.meta.raw_query.as_deref()) {
            headers.insert(
                "content-type",
                HeaderValue::from_static("text/event-stream"),
            );
            Body::from(media::build_gemini_sse_from_response(&gemini_json))
        } else {
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            Body::from(serde_json::Value::Array(vec![gemini_json]).to_string())
        }
    } else {
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        Body::from(gemini_json.to_string())
    };
    Ok(Success {
        status: StatusCode::OK,
        streamed: false,
        raw_streamed: false,
        response: build_response(forward, StatusCode::OK, &headers, prepared, body),
        first_token: Some(sent_at.elapsed()),
        first_byte: None,
        first_content: None,
        output_tokens: stream::output_tokens(images_json),
        usage_tokens: stream::usage_tokens(images_json),
        usage_parts: stream::usage_parts(images_json),
        usage_detail: Some(stream::usage_breakdown(images_json)),
        stream_state: None,
        upstream_activity: None,
        translation_report: None,
    })
}

async fn finish_gemini_imagen_to_images_success(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    images_json: &serde_json::Value,
    sent_at: Instant,
    api_key: &str,
) -> Result<Success, AttemptFailure> {
    let redactor = crate::security::redact::ErrorRedactor::new(
        &target.account.name,
        &target.account.base_url,
        api_key,
    );
    let accepted_err = |msg: String| AttemptFailure::AcceptedJob {
        error: GatewayError::new(ErrorCode::UpstreamProtocolError, msg.clone())
            .with_public_message(redactor.message(&msg))
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        upstream_status: Some(StatusCode::OK),
    };
    let imagen_json = media::build_imagen_response_from_images(
        &forward.state,
        target.account.allow_private_network,
        images_json,
    )
    .await
    .map_err(accepted_err)?;
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    Ok(Success {
        status: StatusCode::OK,
        streamed: false,
        raw_streamed: false,
        response: build_response(
            forward,
            StatusCode::OK,
            &headers,
            prepared,
            Body::from(imagen_json.to_string()),
        ),
        first_token: Some(sent_at.elapsed()),
        first_byte: None,
        first_content: None,
        output_tokens: stream::output_tokens(images_json),
        usage_tokens: stream::usage_tokens(images_json),
        usage_parts: stream::usage_parts(images_json),
        usage_detail: Some(stream::usage_breakdown(images_json)),
        stream_state: None,
        upstream_activity: None,
        translation_report: None,
    })
}

fn finish_chat_to_images_success(
    forward: &Forward,
    target: &Arc<TargetView>,
    prepared: &Prepared,
    streaming: bool,
    images_json: &serde_json::Value,
    sent_at: Instant,
    api_key: &str,
) -> Result<Success, AttemptFailure> {
    let redactor = crate::security::redact::ErrorRedactor::new(
        &target.account.name,
        &target.account.base_url,
        api_key,
    );
    let accepted_err = |msg: String| AttemptFailure::AcceptedJob {
        error: GatewayError::new(ErrorCode::UpstreamProtocolError, msg.clone())
            .with_public_message(redactor.message(&msg))
            .with_protocol(forward.endpoint.protocol())
            .with_request_id(forward.request_id.as_str()),
        upstream_status: Some(StatusCode::OK),
    };
    let mut headers = HeaderMap::new();
    let body = if streaming {
        let include_usage = forward_body_requests_usage(&forward.body);
        let sse =
            media::build_chat_sse_from_images(images_json, &forward.logical_model, include_usage)
                .map_err(accepted_err)?;
        headers.insert(
            "content-type",
            HeaderValue::from_static("text/event-stream"),
        );
        Body::from(sse)
    } else {
        let chat = media::build_chat_response_from_images(images_json, &forward.logical_model)
            .map_err(accepted_err)?;
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        Body::from(chat.to_string())
    };
    Ok(Success {
        status: StatusCode::OK,
        streamed: false,
        raw_streamed: false,
        response: build_response(forward, StatusCode::OK, &headers, prepared, body),
        first_token: Some(sent_at.elapsed()),
        first_byte: None,
        first_content: None,
        output_tokens: stream::output_tokens(images_json),
        usage_tokens: stream::usage_tokens(images_json),
        usage_parts: stream::usage_parts(images_json),
        usage_detail: Some(stream::usage_breakdown(images_json)),
        stream_state: None,
        upstream_activity: None,
        translation_report: None,
    })
}

/// 解析并归类 Gemini 结构化错误体（含数组包裹形态 `[{"error": ...}]` 与 gRPC status/details）。
///
/// 特别处理：
/// - HTTP 400 `API_KEY_INVALID` / `UNAUTHENTICATED` -> `Switchable { key_invalid: true }`，触发换 Key；
/// - `USER_LOCATION_NOT_SUPPORTED` -> `Switchable { fault: TargetFault::Structural, key_invalid: false }`，换区不杀 Key；
/// - `RESOURCE_EXHAUSTED` / `DEADLINE_EXCEEDED` / `UNAVAILABLE` / `INTERNAL` -> 对应可切换错误码。
fn classify_gemini_error(
    target: &Arc<TargetView>,
    status: StatusCode,
    bytes: &[u8],
    retry_after: Option<Duration>,
) -> Option<AttemptFailure> {
    let parsed: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let root = parsed
        .as_array()
        .and_then(|arr| arr.first())
        .unwrap_or(&parsed);
    let error = root.get("error")?;
    let grpc_status = error.get("status").and_then(serde_json::Value::as_str);
    let raw_message = error
        .get("message")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let lower_message = raw_message.to_ascii_lowercase();
    let has_reason = |needle: &str| {
        error
            .get("details")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|details| {
                details.iter().any(|detail| {
                    detail
                        .get("reason")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|reason| reason.eq_ignore_ascii_case(needle))
                })
            })
    };

    if has_reason("API_KEY_INVALID")
        || grpc_status == Some("UNAUTHENTICATED")
        || (status == StatusCode::BAD_REQUEST
            && (lower_message.contains("api key not valid")
                || lower_message.contains("api_key_invalid")))
    {
        return Some(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamExhausted,
            message: format!(
                "账号「{}」返回 {}：Gemini API Key 无效",
                target.account.name,
                status.as_u16()
            ),
            upstream_status: Some(status),
            retry_after: None,
            upstream_body: Some(bytes.to_vec()),
            fault: TargetFault::ByStatus,
            key_invalid: true,
            quota_exhausted: false,
        });
    }

    if has_reason("USER_LOCATION_NOT_SUPPORTED")
        || lower_message.contains("user_location_not_supported")
        || lower_message.contains("user location is not supported")
    {
        return Some(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamExhausted,
            message: format!(
                "账号「{}」返回 {}：目标区域不支持当前请求",
                target.account.name,
                status.as_u16()
            ),
            upstream_status: Some(status),
            retry_after: None,
            upstream_body: Some(bytes.to_vec()),
            fault: TargetFault::Structural,
            key_invalid: false,
            quota_exhausted: false,
        });
    }

    match grpc_status {
        Some("RESOURCE_EXHAUSTED") => {
            let quota_exhausted = is_quota_or_balance_exhausted(status, bytes);
            Some(AttemptFailure::Switchable {
                code: if quota_exhausted {
                    ErrorCode::UpstreamExhausted
                } else {
                    ErrorCode::RateLimited
                },
                message: format!(
                    "账号「{}」返回 {}：{}",
                    target.account.name,
                    status.as_u16(),
                    if quota_exhausted {
                        "上游账户余额或配额已耗尽"
                    } else {
                        "上游配额或限流耗尽"
                    }
                ),
                upstream_status: Some(status),
                retry_after: if quota_exhausted { None } else { retry_after },
                upstream_body: Some(bytes.to_vec()),
                fault: TargetFault::ByStatus,
                key_invalid: false,
                quota_exhausted,
            })
        }
        Some("DEADLINE_EXCEEDED") => Some(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamTimeout,
            message: format!(
                "账号「{}」返回 {}：上游处理超时",
                target.account.name,
                status.as_u16()
            ),
            upstream_status: Some(status),
            retry_after,
            upstream_body: Some(bytes.to_vec()),
            fault: TargetFault::ByStatus,
            key_invalid: false,
            quota_exhausted: false,
        }),
        Some("UNAVAILABLE" | "INTERNAL") => Some(AttemptFailure::Switchable {
            code: ErrorCode::UpstreamExhausted,
            message: format!(
                "账号「{}」返回 {}：上游服务暂不可用",
                target.account.name,
                status.as_u16()
            ),
            upstream_status: Some(status),
            retry_after,
            upstream_body: Some(bytes.to_vec()),
            fault: TargetFault::ByStatus,
            key_invalid: false,
            quota_exhausted: false,
        }),
        _ => None,
    }
}

/// 把请求体中的逻辑模型名替换为该目标的真实上游模型名。
///
/// 只改这一个字段，其余字节保持原样——下游看到的永远是逻辑模型名，上游
/// 看到的永远是它自己的模型名（§2.1）。
fn rewrite_model(body: &mut serde_json::Value, upstream_model: &str) {
    if let Some(object) = body.as_object_mut() {
        object.insert(
            "model".into(),
            serde_json::Value::String(upstream_model.to_string()),
        );
    }
}

/// 没有 tokenizer 时的保守 Token 估算（§17.2）。
///
/// 图片端点是例外：它们的工作量在图片本体里，而图片字节不是 Token。按请求体
/// 字节折算会把一张 4 MB 的图记成 130 万 Token——凡是配了 TPM 的分组，一次
/// 图生图就会被判成"超出 TPM 限额"，而且永远等不到窗口释放（单条请求就超过
/// 整个窗口）。图片请求只按**文本字段**估算：JSON 入口数 prompt 一类的短字符串，
/// multipart 入口只数非文件 part。
/// 供 TPM 准入预留使用的总 Token 估算（输入 + 声明的最大输出，偏向保守）。
pub(crate) fn estimate_tokens(
    endpoint: Endpoint,
    request_bytes: usize,
    body: &serde_json::Value,
    raw: Option<&RawBody>,
) -> u64 {
    let input = if endpoint.spec().non_text_token_estimation {
        image_text_bytes(body, raw).div_ceil(BYTES_PER_TOKEN) as u64
    } else {
        let excluded = non_text_payload_bytes(body);
        let effective = request_bytes.saturating_sub(excluded);
        (effective / BYTES_PER_TOKEN) as u64
    };
    let output = body
        .get("max_tokens")
        .or_else(|| body.get("max_completion_tokens"))
        .or_else(|| body.get("max_output_tokens"))
        .or_else(|| body.pointer("/generationConfig/maxOutputTokens"))
        .or_else(|| body.pointer("/generation_config/max_output_tokens"))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    input.saturating_add(output)
}

/// 供异常结束计费/记录兜底使用的**纯输入** Token 估算。
///
/// 与 [`estimate_tokens`]（TPM 保守预留）严格分开：
/// 1. 绝不叠加 `max_tokens` / `max_completion_tokens` / `max_output_tokens`——那是输出
///    上限，不是输入消耗（现场曾把 14 KB 请求平白多加 48,000、把大请求多加 128,000）；
/// 2. 扣除明显非自然语言文本的膨胀字节（Responses 的 `encrypted_content` 推理密文与
///    内联 base64 图片/文档），防止密文或图片本体把输入估算拉高数倍。
pub(crate) fn estimate_input_tokens(
    endpoint: Endpoint,
    request_bytes: usize,
    body: &serde_json::Value,
    raw: Option<&RawBody>,
) -> u64 {
    if endpoint.spec().non_text_token_estimation {
        return image_text_bytes(body, raw).div_ceil(BYTES_PER_TOKEN) as u64;
    }
    if request_bytes == 0 {
        return 0;
    }
    let excluded = non_text_payload_bytes(body);
    let effective = request_bytes.saturating_sub(excluded);
    (effective / BYTES_PER_TOKEN).max(1) as u64
}

/// 不计入自然语言文本密度的非文本大字段长度门槛。
const NON_TEXT_BLOB_MIN_BYTES: usize = 256;

/// 统计请求 JSON 中明显属于密文或内联 base64 媒体的大字段字节数（迭代遍历，避免深层递归）。
fn non_text_payload_bytes(body: &serde_json::Value) -> usize {
    let mut total = 0usize;
    let mut stack = vec![body];
    while let Some(node) = stack.pop() {
        match node {
            serde_json::Value::Object(map) => {
                // 仅当明确声明 type:"base64" 或 Gemini `inlineData`/`inline_data` 携带
                // `mimeType`/`mime_type`（且非纯文本类型）时，才把同对象的 `data` 视为二进制编码，
                // 避免误扣 Anthropic `{"type":"text","media_type":"text/plain","data":"..."}` 纯文本文档。
                let is_base64_source =
                    map.get("type").and_then(serde_json::Value::as_str) == Some("base64");
                let is_gemini_inline_media = map
                    .get("mimeType")
                    .or_else(|| map.get("mime_type"))
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|mime| !mime.to_ascii_lowercase().starts_with("text/"));
                for (key, value) in map {
                    if let Some(text) = value.as_str() {
                        if text.len() > NON_TEXT_BLOB_MIN_BYTES
                            && (key == "encrypted_content"
                                || ((is_base64_source || is_gemini_inline_media) && key == "data")
                                || (text.starts_with("data:") && text.contains(";base64,")))
                        {
                            total = total.saturating_add(text.len());
                        }
                    } else if value.is_object() || value.is_array() {
                        stack.push(value);
                    }
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    if let Some(text) = item.as_str() {
                        if text.len() > NON_TEXT_BLOB_MIN_BYTES
                            && text.starts_with("data:")
                            && text.contains(";base64,")
                        {
                            total = total.saturating_add(text.len());
                        }
                    } else if item.is_object() || item.is_array() {
                        stack.push(item);
                    }
                }
            }
            _ => {}
        }
    }
    total
}

/// 超过这个长度的字符串按内联图片（base64/data URL）处理，不计入 Token 估算。
///
/// 提示词不会写到 4 KiB 以上；宁可少算一次提示词，也不能把图片本体当成 token。
const MAX_TOKEN_TEXT_BYTES: usize = 4 * 1024;

/// 非文本类端点（图片/视频/音频/文件）里的文本字节数：内联 data URL 与超长字符串不计入 Token。
fn image_text_bytes(body: &serde_json::Value, raw: Option<&RawBody>) -> usize {
    if let Some(raw) = raw {
        return raw.summary.non_file_text_bytes;
    }
    let Some(object) = body.as_object() else {
        return 0;
    };
    object
        .values()
        .filter_map(serde_json::Value::as_str)
        .filter(|text| !text.starts_with("data:") && text.len() <= MAX_TOKEN_TEXT_BYTES)
        .map(str::len)
        .sum()
}

/// 从 reqwest 错误中提取安全描述，绝不包含完整 URL 或凭据。
fn safe_reason(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "上游超时"
    } else if error.is_connect() {
        "连接建立失败"
    } else if error.is_body() || error.is_decode() {
        "响应无法解析"
    } else {
        "网络错误"
    }
}

/// 从请求体中取出下游声明的逻辑模型名。
pub fn extract_model(body: &serde_json::Value, protocol: Protocol) -> Result<String, GatewayError> {
    body.get("model")
        .and_then(serde_json::Value::as_str)
        .filter(|m| !m.trim().is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            GatewayError::new(ErrorCode::UnsupportedParameter, "请求体缺少 model 字段")
                .with_protocol(protocol)
        })
}

/// multipart 字段的解析错误。图片端点只需要识别少数几个字段，
/// 不试图实现完整 multipart 语义。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultipartFieldError {
    Missing,
    UnsafeReplacement,
}

/// 从完整 multipart 正文中提取 `Content-Disposition` 的 `name="model"` 字段。
///
/// 解析按 boundary 行与 CRLF/LF 分隔进行，调用方已经把请求体完整读入内存，
/// 因而不会受网络分块边界影响。返回值会去掉字段值两端的空白。
pub fn extract_multipart_model(body: &[u8]) -> Result<String, MultipartFieldError> {
    extract_multipart_field(body, "model")
}

/// 提取 multipart 正文里任意一个普通字段（按 `Content-Disposition` 的 name 匹配）。
///
/// 字段顺序无关紧要：图片端点允许 `model` 出现在图片之后，`stream` 之类的
/// 控制字段同样如此。匹配只看 `name`，所以图片 part（`name="image"`）不会
/// 被当成 `model`；只有客户端把文件 part 也命名为同一个字段时才需要额外区分。
pub fn extract_multipart_field(body: &[u8], field: &str) -> Result<String, MultipartFieldError> {
    let range = multipart_field_range(body, field)?;
    let value = std::str::from_utf8(&body[range])
        .map_err(|_| MultipartFieldError::Missing)?
        .trim();
    if value.is_empty() {
        return Err(MultipartFieldError::Missing);
    }
    Ok(value.to_string())
}

/// multipart 里有没有要求流式返回（`stream: true` 这类表单字段）。
///
/// 图片端点必须认这个字段：`gpt-image-1` 的流式改图把 `stream` 放在
/// multipart 正文里，响应是 SSE。不认它就会把 SSE 当 JSON 解析，整条请求
/// 在上游已经生成图片之后才失败（还要白花一次生成的钱）。
pub fn multipart_requests_stream(body: &[u8]) -> bool {
    extract_multipart_field(body, "stream").is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "true" | "1" | "yes" | "on"
        )
    })
}

/// multipart 正文里**非文件**字段的字节数。
///
/// 用于图片端点的工作量估算：提示词、尺寸这些文本字段算数，图片本体不算。
/// 把几 MB 的图片按 3 字节一个 token 折算，一次图生图会被记成上百万 token，
/// 直接把带 TPM 限额的分组挡在门外。
pub fn multipart_text_bytes(body: &[u8]) -> usize {
    let Ok((boundary, mut cursor)) = multipart_first_boundary(body) else {
        return 0;
    };
    let mut total = 0usize;
    loop {
        if cursor >= body.len() || !body[cursor..].starts_with(&boundary) {
            return total;
        }
        let after_boundary = cursor + boundary.len();
        if body[after_boundary..].starts_with(b"--") {
            return total;
        }
        let Some((_, headers_start)) = multipart_line(body, cursor) else {
            return total;
        };
        let mut line_start = headers_start;
        let mut is_file = false;
        let value_start = loop {
            let Some((line_end, next)) = multipart_line(body, line_start) else {
                return total;
            };
            if line_end == line_start {
                break next;
            }
            if multipart_disposition_has_filename(&body[line_start..line_end]) {
                is_file = true;
            }
            line_start = next;
        };
        let Some(next_boundary) = multipart_find_boundary(body, value_start, &boundary) else {
            return total;
        };
        if !is_file {
            let value_end = multipart_trim_delimiter_newline(body, value_start, next_boundary);
            total = total.saturating_add(value_end.saturating_sub(value_start));
        }
        cursor = next_boundary;
    }
}

/// 这个 header 行是不是带 `filename` 的 `Content-Disposition`（文件 part）。
fn multipart_disposition_has_filename(line: &[u8]) -> bool {
    let Some(colon) = line.iter().position(|byte| *byte == b':') else {
        return false;
    };
    if !trim_ascii(&line[..colon]).eq_ignore_ascii_case(b"content-disposition") {
        return false;
    }
    line[colon + 1..]
        .split(|byte| *byte == b';')
        .any(|segment| {
            segment
                .iter()
                .position(|byte| *byte == b'=')
                .is_some_and(|equal| {
                    trim_ascii(&segment[..equal]).eq_ignore_ascii_case(b"filename")
                })
        })
}

/// 只替换 multipart `model` part 的内容，保留其它字节与 boundary 原样。
///
/// 上游模型名若含控制字符会改变 multipart 的结构（例如注入换行或新的
/// boundary），因此直接拒绝，而不是把不安全字节写进正文。
pub fn rewrite_multipart_model(
    body: &[u8],
    upstream_model: &str,
) -> Result<Vec<u8>, MultipartFieldError> {
    if upstream_model.is_empty() || upstream_model.chars().any(char::is_control) {
        return Err(MultipartFieldError::UnsafeReplacement);
    }
    let range = multipart_field_range(body, "model")?;
    let mut rewritten = Vec::with_capacity(
        body.len()
            .saturating_sub(range.end.saturating_sub(range.start))
            .saturating_add(upstream_model.len()),
    );
    rewritten.extend_from_slice(&body[..range.start]);
    rewritten.extend_from_slice(upstream_model.as_bytes());
    rewritten.extend_from_slice(&body[range.end..]);
    Ok(rewritten)
}

/// 找到某个字段 part 的值范围（不包含值前后的 multipart 分隔换行）。
fn multipart_field_range(body: &[u8], field: &str) -> Result<Range<usize>, MultipartFieldError> {
    let (boundary, mut cursor) = multipart_first_boundary(body)?;

    loop {
        if cursor >= body.len() || !body[cursor..].starts_with(&boundary) {
            return Err(MultipartFieldError::Missing);
        }
        let after_boundary = cursor + boundary.len();
        if body[after_boundary..].starts_with(b"--") {
            return Err(MultipartFieldError::Missing);
        }

        // 当前 boundary 行后面必须紧跟换行，之后才是 part headers。
        let (_, headers_start) =
            multipart_line(body, cursor).ok_or(MultipartFieldError::Missing)?;
        let mut line_start = headers_start;
        let mut is_field = false;
        let value_start = loop {
            let (line_end, next) =
                multipart_line(body, line_start).ok_or(MultipartFieldError::Missing)?;
            if line_end == line_start {
                break next;
            }
            if multipart_field_disposition(&body[line_start..line_end], field) {
                is_field = true;
            }
            line_start = next;
        };

        let next_boundary = multipart_find_boundary(body, value_start, &boundary)
            .ok_or(MultipartFieldError::Missing)?;
        let value_end = multipart_trim_delimiter_newline(body, value_start, next_boundary);
        if is_field {
            return Ok(value_start..value_end);
        }
        cursor = next_boundary;
    }
}

/// 读取一行，返回不含换行的结束位置与下一行起点。兼容 CRLF 与 LF。
fn multipart_line(body: &[u8], start: usize) -> Option<(usize, usize)> {
    let newline = body[start..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map(|offset| start + offset)?;
    let end = if newline > start && body[newline - 1] == b'\r' {
        newline - 1
    } else {
        newline
    };
    Some((end, newline + 1))
}

/// 取出正文首行 boundary 与首个 part 的起点。
fn multipart_first_boundary(body: &[u8]) -> Result<(Vec<u8>, usize), MultipartFieldError> {
    if !body.starts_with(b"--") {
        return Err(MultipartFieldError::Missing);
    }
    let (line_end, _) = multipart_line(body, 0).ok_or(MultipartFieldError::Missing)?;
    if line_end <= 2 {
        return Err(MultipartFieldError::Missing);
    }
    // 从首个 delimiter 行开始处理；循环会从该行读取 headers 起点。
    Ok((body[..line_end].to_vec(), 0))
}

/// 在行首查找下一个 boundary delimiter。
fn multipart_find_boundary(body: &[u8], start: usize, boundary: &[u8]) -> Option<usize> {
    let mut search = start;
    while search <= body.len() {
        let relative = body[search..]
            .windows(boundary.len())
            .position(|window| window == boundary)?;
        let position = search + relative;
        let at_line_start = position == 0 || body[position - 1] == b'\n';
        let after = position + boundary.len();
        let valid_suffix = after == body.len() || matches!(body[after], b'-' | b'\r' | b'\n');
        if at_line_start && valid_suffix {
            return Some(position);
        }
        search = position.saturating_add(1);
    }
    None
}

/// 去掉 boundary 前用于分隔 part 的最后一个 CRLF/LF。
fn multipart_trim_delimiter_newline(body: &[u8], start: usize, boundary: usize) -> usize {
    let mut end = boundary;
    if end > start && body[end - 1] == b'\n' {
        end -= 1;
        if end > start && body[end - 1] == b'\r' {
            end -= 1;
        }
    }
    end
}

/// 判断一个 header 行是否声明了 `name="<field>"` 的 form-data part。
fn multipart_field_disposition(line: &[u8], field: &str) -> bool {
    let Some(colon) = line.iter().position(|byte| *byte == b':') else {
        return false;
    };
    if !trim_ascii(&line[..colon]).eq_ignore_ascii_case(b"content-disposition") {
        return false;
    }
    for segment in line[colon + 1..].split(|byte| *byte == b';') {
        let Some(equal) = segment.iter().position(|byte| *byte == b'=') else {
            continue;
        };
        if !trim_ascii(&segment[..equal]).eq_ignore_ascii_case(b"name") {
            continue;
        }
        let mut value = trim_ascii(&segment[equal + 1..]);
        if value.len() >= 2 && value[0] == b'"' && value[value.len() - 1] == b'"' {
            value = &value[1..value.len() - 1];
        }
        return value == field.as_bytes();
    }
    false
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |position| position + 1);
    &bytes[start..end]
}

/// 请求体在内存里的上限；超过后落临时文件（§17.3、§19.4）。
pub const IN_MEMORY_BODY_LIMIT: usize = 8 * 1024 * 1024;

/// 非流式上游响应体的硬上限（§17.3）。正常推理响应远小于这个数；设置上限
/// 是为了让异常或恶意上游不能把网关内存撑爆。
pub const MAX_UPSTREAM_BODY_BYTES: usize = 64 * 1024 * 1024;

/// 读取并解析请求体，同时施加大小上限（§17.3）。
///
/// 8 MiB 以内直接在内存里解析；超过后先把原始字节写进数据目录下的临时
/// 文件，再用 `serde_json::from_reader` 流式解析——避免同时持有一份完整的
/// 原始字节和解析后的 `Value`。临时文件随 `NamedTempFile` 在解析完成或
/// 出错时自动删除（§1291）。
pub async fn read_body(
    body: Body,
    max_bytes: usize,
    protocol: Protocol,
    temp_dir: &std::path::Path,
) -> Result<(serde_json::Value, usize), GatewayError> {
    use std::io::{Seek as _, Write as _};

    let too_large = || {
        GatewayError::new(
            ErrorCode::RequestTooLarge,
            format!("请求体超过上限 {max_bytes} 字节，或读取中断"),
        )
        .with_protocol(protocol)
    };
    let disk_error = |error: std::io::Error| {
        tracing::warn!(%error, "临时请求体读写失败");
        GatewayError::new(ErrorCode::InternalError, "内部错误，详见服务端日志")
            .with_protocol(protocol)
    };

    let mut stream = body.into_data_stream();
    let mut memory: Vec<u8> = Vec::new();
    let mut file: Option<tempfile::NamedTempFile> = None;
    let mut size = 0usize;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| too_large())?;
        size = size.saturating_add(chunk.len());
        if size > max_bytes {
            return Err(too_large());
        }
        if file.is_none() && memory.len() + chunk.len() > IN_MEMORY_BODY_LIMIT {
            let mut created = tempfile::Builder::new()
                .prefix("body-")
                .tempfile_in(temp_dir)
                .map_err(disk_error)?;
            created
                .write_all(&memory)
                .and_then(|()| created.flush())
                .map_err(disk_error)?;
            memory = Vec::new();
            file = Some(created);
        }
        match &mut file {
            Some(file) => file.write_all(&chunk).map_err(disk_error)?,
            None => memory.extend_from_slice(&chunk),
        }
    }

    let parsed = match file {
        // 大请求体的解析是数十毫秒级的 CPU 工作，放到阻塞线程池，别占住异步
        // 工作线程。临时文件随闭包一起移走，解析完在那边析构删除。
        Some(mut file) => {
            file.flush().map_err(disk_error)?;
            file.as_file_mut().rewind().map_err(disk_error)?;
            tokio::task::spawn_blocking(move || {
                serde_json::from_reader(std::io::BufReader::new(file.as_file_mut()))
            })
            .await
            .map_err(|error| disk_error(std::io::Error::other(error)))?
        }
        None => serde_json::from_slice(&memory),
    };
    let value = parsed.map_err(|error| {
        // 下游 JSON 非法不切换目标，直接快速失败（§13.3）。
        GatewayError::new(
            ErrorCode::UnsupportedParameter,
            format!("请求体不是合法 JSON：{error}"),
        )
        .with_protocol(protocol)
    })?;
    Ok((value, size))
}

/// 读取原始请求体并施加大小上限。multipart 需要保留完整字节以便只改写
/// `model` part，因此不走 JSON 解析或临时文件路径。
pub async fn read_raw_body(
    body: Body,
    max_bytes: usize,
    protocol: Protocol,
) -> Result<(Vec<u8>, usize), GatewayError> {
    let too_large = || {
        GatewayError::new(
            ErrorCode::RequestTooLarge,
            format!("请求体超过上限 {max_bytes} 字节，或读取中断"),
        )
        .with_protocol(protocol)
    };

    let mut stream = body.into_data_stream();
    let mut bytes = Vec::new();
    let mut size = 0usize;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| too_large())?;
        size = size.saturating_add(chunk.len());
        if size > max_bytes {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((bytes, size))
}

/// 读取非流式上游响应体，并施加硬上限（§17.3）。
pub async fn read_upstream_body(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<axum::body::Bytes, String> {
    let mut stream = response.bytes_stream();
    let mut buffer: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "读取上游响应失败".to_string())?;
        append_capped(&mut buffer, &chunk, max_bytes)?;
    }
    Ok(axum::body::Bytes::from(buffer))
}

/// 追加一块响应字节；超限时整块拒绝，不写半块。
fn append_capped(buffer: &mut Vec<u8>, chunk: &[u8], max_bytes: usize) -> Result<(), String> {
    if buffer.len().saturating_add(chunk.len()) > max_bytes {
        return Err(format!("上游响应体超过 {max_bytes} 字节上限"));
    }
    buffer.extend_from_slice(chunk);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test(start_paused = true)]
    async fn local_retry_deadline_discounts_time_spent_waiting_for_other_candidates() {
        let first = tokio::time::Instant::now() + Duration::from_secs(20);
        tokio::time::advance(Duration::from_millis(5200)).await;
        let second = tokio::time::Instant::now() + Duration::from_secs(20);
        let earliest = Some(first.min(second));
        assert_eq!(service_retry_after(earliest, None, None), Some(15));
        tokio::time::advance(Duration::from_secs(15)).await;
        assert_eq!(service_retry_after(earliest, None, None), Some(0));
        assert_eq!(
            service_retry_after(None, None, Some(Duration::from_secs(30))),
            None
        );
    }

    #[test]
    fn an_unattributable_400_is_worth_retrying_on_another_channel() {
        // 现场那句：上游没说是哪个参数，也没说是形状问题。400 发生在开始生成
        // 之前、不消耗 token，所以换渠道重试几乎免费（§13.7）。
        for message in [
            "The request could not be processed. Please check the request parameters.",
            "The request could not be processed",
            "Bad request",
        ] {
            assert!(
                is_opaque_rejection(StatusCode::BAD_REQUEST, message),
                "应当判为可重试：{message}"
            );
        }
    }

    #[test]
    fn a_history_replay_400_is_worth_one_channel_switch() {
        let message = "The request could not be processed. Please check the message \
                       history, tool results, files, or images and try again.";
        assert!(is_foreign_history_replay(StatusCode::BAD_REQUEST, message));
        // 这句里的 "message" 命中可归因词表，单靠它会被当成客户端的参数错误。
        assert!(
            !is_opaque_rejection(StatusCode::BAD_REQUEST, message),
            "可归因词表本来就把它挡在外面，正是这次的缺陷"
        );
        // 别的状态码各有处置；没有那句话的归因错误不受影响。
        assert!(!is_foreign_history_replay(StatusCode::NOT_FOUND, message));
        assert!(!is_foreign_history_replay(
            StatusCode::BAD_REQUEST,
            "prompt is too long"
        ));
    }

    #[test]
    fn a_disabled_upstream_account_is_switched_away_from() {
        // 现场（2026-11-26 06:58:41Z，可达鸭-claude team rt）：Anthropic 把这个
        // 渠道的上游组织停用了。同一时刻同分组另一个渠道正常接单，所以这不是
        // 客户端的问题——换渠道就能过，直接透 400 才会把客户卡死。
        for message in [
            "This organization has been disabled. An organization admin can appeal at \
             https://console.anthropic.com/appeal (Reference: TS-01a9c2)",
            "This workspace has been suspended.",
            "your account has been deactivated",
        ] {
            // 英文判据只认英文；中文那条由上游自己回，不属于这个判据能保证的范围，
            // 这里只断言英文形态，避免测试替生产兜一个不存在的承诺。
            assert!(
                is_account_disabled(StatusCode::BAD_REQUEST, message),
                "应当判为换渠道可过：{message}"
            );
        }
        // 反过来：真的参数错误不能被这个判据放行（换渠道只会白传一遍请求体）。
        for message in [
            "prompt is too long: 210000 tokens > 200000 maximum",
            "messages.3.content.0: Invalid signature in thinking block",
            "invalid_request_error: max_tokens must be greater than 0",
            "This request is disabled for this model", // 结构像"停用"，但主体不是账号
        ] {
            assert!(
                !is_account_disabled(StatusCode::BAD_REQUEST, message),
                "不该判为账号停用：{message}"
            );
        }
        // 别的状态码各有处置：403 由凭据判定接管，不进这条。
        assert!(!is_account_disabled(
            StatusCode::FORBIDDEN,
            "This organization has been disabled"
        ));
    }

    #[test]
    fn a_channel_without_the_model_is_switched_away_from() {
        let message = "unknown provider for model claude-opus-5.5";
        assert!(is_channel_missing_model(StatusCode::BAD_REQUEST, message));
        assert!(!is_channel_missing_model(StatusCode::NOT_FOUND, message));
        assert!(!is_channel_missing_model(
            StatusCode::BAD_REQUEST,
            "unknown parameter: foo"
        ));
    }

    #[test]
    fn named_unavailability_is_exact_and_checked_before_request_id_redaction() {
        let text = "当前模型 service/demo-1 暂不可用，请检查模型名称或切换其他模型。";
        for suffix in [
            "",
            " (request id: sample_1-A)",
            " (request id: 1234567890123456789012345678901234567)",
        ] {
            let payload =
                serde_json::json!({"error":{"message":format!("{text}{suffix}"),"param":null}});
            assert!(named_model_unavailable(
                StatusCode::BAD_REQUEST,
                &payload,
                "service/demo-1"
            ));
            assert!(!named_model_unavailable(
                StatusCode::UNPROCESSABLE_ENTITY,
                &payload,
                "service/demo-1"
            ));
            assert!(!named_model_unavailable(
                StatusCode::BAD_REQUEST,
                &payload,
                "service/demo"
            ));
        }
        for invalid in [
            serde_json::json!({"error":{"message":format!("{text} (request id: )")}}),
            serde_json::json!({"error":{"message":format!("{text} (request id: abc) additional error")}}),
            serde_json::json!({"error":{"message":"当前模型暂不可用，请检查模型名称或切换其他模型。"}}),
            serde_json::json!({"error":{"message":text,"code":"invalid_value"}}),
            serde_json::json!({"error":{"message":text},"id":"accepted"}),
            serde_json::json!({"error":{"message":text},"usage":{"input_tokens":99}}),
            serde_json::json!({"error":{"message":text},"choices":[]}),
        ] {
            assert!(!named_model_unavailable(
                StatusCode::BAD_REQUEST,
                &invalid,
                "service/demo-1"
            ));
        }
    }

    #[test]
    fn a_transient_service_error_400_is_switched_away_from() {
        for status in [StatusCode::BAD_REQUEST, StatusCode::UNPROCESSABLE_ENTITY] {
            for message in [
                "模型服务暂时异常，请稍后重试。 (request id: 202612280603361234567890123456789012345)",
                "模型服务异常，请稍后重试",
                "服务暂时不可用，请稍后重试",
                "系统繁忙，请稍后重试",
                "Service temporarily unavailable",
                "The model is temporarily unavailable, please try again later",
                "The model gpt-6.3-astra is temporarily unavailable",
                "Upstream backend is temporarily unavailable",
                "Server is overloaded, please retry later",
                "Internal server error",
            ] {
                assert!(
                    is_transient_service_error(status, message),
                    "应当判为临时服务异常（status={status}）：{message}"
                );
            }
        }
        for message in [
            "prompt is too long",
            "field ReasoningEffort invalid",
            "max_tokens must be greater than 0",
            "参数错误，请稍后重试",
            "prompt 不能为空",
            "invalid parameter: temperature, service temporarily unavailable",
            "Failed to download the provided image (image_download_error=image_download_interrupted): the connection dropped while downloading the image. Please retry or host the image on a more reliable endpoint.",
            "The requested image is temporarily unavailable",
            "The requested audio is temporarily unavailable",
            "The requested video is temporarily unavailable",
            "请求的音频暂时不可用",
            "该模型已停用，请换一个模型",
            "请稍后重试",
            "Please retry",
        ] {
            assert!(
                !is_transient_service_error(StatusCode::BAD_REQUEST, message),
                "不该判为临时服务异常：{message}"
            );
        }
        for status in [
            StatusCode::FORBIDDEN,
            StatusCode::NOT_FOUND,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            assert!(
                !is_transient_service_error(status, "模型服务暂时异常，请稍后重试。"),
                "非 400/422 状态码不应由此谓词处理：{status}"
            );
        }
        assert_eq!(
            classify_outcome(
                ErrorCode::UpstreamExhausted,
                Some(StatusCode::BAD_REQUEST),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::Fault
        );
    }

    #[test]
    fn an_attributable_400_is_never_retried() {
        // 能归因到请求本身的 400，换到哪个目标都是同一个结果：重试只会白传一遍
        // 请求体，还会把明确的参数错误变成"时好时坏"。
        for message in [
            "prompt is too long: 1520629 tokens > 1000000 maximum",
            "field ReasoningEffort invalid, should be one of: low, medium, high, xhigh, none",
            "max_tokens: must be greater than thinking.budget_tokens",
            "temperature: must be between 0 and 1",
            "invalid x-api-key",
            "messages: at least one message is required",
            "unsupported content type",
            "thinking.type: unknown variant",
            "request exceeds the maximum context length",
        ] {
            assert!(
                !is_opaque_rejection(StatusCode::BAD_REQUEST, message),
                "不该重试：{message}"
            );
        }
    }

    #[test]
    fn upstream_content_moderation_is_recognised_as_such() {
        // 现场那句（2026-10-23，AwsClaude/ccmax）：它既不是"参数写错了"，也不是
        // "上游抽了"，而是这个账号自己的审核策略——必须与那两类分开处置（§13.3）。
        for message in [
            "Request was blocked by upstream content filtering (request id: 202610…)",
            "Request was blocked by upstream content filtering",
            "This request was rejected by our content policy.",
            "Blocked by moderation",
            "Your request was flagged by our safety system",
            // 国内中转站常用中文回同一件事。
            "请求内容未通过内容审核",
            "输入包含敏感词",
        ] {
            assert!(
                is_content_filtered(StatusCode::BAD_REQUEST, message),
                "应当判为内容审核：{message}"
            );
        }
    }

    /// 上游把会话钉在别的渠道上时，必须认出来并换渠道重试（§13.3）。
    ///
    /// 现场（2026-10-25，ccmax / opus-5-5 / wishtoapp）：这句话把 400 透传给了
    /// 用户，而同一段会话在别的账号上是能过的。
    #[test]
    fn a_conversation_pinned_to_another_channel_is_recognized() {
        for message in [
            "This conversation can no longer be routed to its original account. Start a new Claude Code session.",
            "conversation can no longer be routed to its original account",
            "Please Start a new Claude Code session.",
        ] {
            assert!(
                is_session_unroutable(message),
                "应当判为会话不可路由：{message}"
            );
        }
    }

    /// 反过来：普通的参数错误不能被误判成"换渠道就能过"。
    #[test]
    fn a_parameter_error_is_never_mistaken_for_an_unroutable_session() {
        for message in [
            "max_tokens must be greater than 0",
            "prompt is too long",
            "ReasoningEffort invalid",
            "The request could not be processed.",
        ] {
            assert!(
                !is_session_unroutable(message),
                "不该判为会话不可路由：{message}"
            );
        }
    }

    #[test]
    fn a_policy_rejection_is_never_mistaken_for_a_parameter_error() {
        // 反过来也一样：指向具体参数的 4xx 不是审核拒绝，换渠道不会让它变好。
        for message in [
            "content_type is invalid",
            "unsupported content_type: image/x-icon",
            "max_tokens must be greater than 0",
        ] {
            assert!(
                !is_content_filtered(StatusCode::BAD_REQUEST, message),
                "不该判为内容审核：{message}"
            );
        }
    }

    #[test]
    fn a_content_rejection_stays_out_of_the_opaque_bucket() {
        // 两条路径的处置不同（一个清粘性、一个不清），判据重叠会让同一句 400 走错门。
        let message = "Request was blocked by upstream content filtering";
        assert!(!is_opaque_rejection(StatusCode::BAD_REQUEST, message));
    }
    /// 历史思考块的签名只对签发渠道有效时，换渠道就能过（§13.7 现场，2026-10-26）。
    ///
    /// 现场：可达鸭-ccmax 回了 `messages.8.content.0: Invalid \`signature\` in
    /// \`thinking\` block`，同一段 983KB 历史两秒后在别的渠道 200。这句里有
    /// "invalid"，不特判就会被归因成客户端参数错误、直接透传给用户。
    #[test]
    fn a_foreign_thinking_signature_is_worth_switching_channels() {
        for message in [
            "messages.8.content.0: Invalid `signature` in `thinking` block",
            "messages.0.content.0: Invalid signature in thinking block",
            "thinking block signature does not match",
            "messages.0.content.0.thinking.signature: Field required",
            "The encrypted content for item rs_1 could not be verified.",
            "encrypted_content could not be decrypted",
        ] {
            assert!(
                is_foreign_replayed_state(StatusCode::BAD_REQUEST, message),
                "应当判为换渠道可过：{message}"
            );
        }
    }

    /// 反过来：思考的形状错误不是签名问题，换渠道不会变好。
    #[test]
    fn a_thinking_shape_error_is_not_a_signature_rejection() {
        for message in [
            "thinking.type: unknown variant `enabled`, expected `adaptive` or `disabled`",
            "max_tokens: must be greater than thinking.budget_tokens",
        ] {
            assert!(
                !is_foreign_replayed_state(StatusCode::BAD_REQUEST, message),
                "不该判为签名问题：{message}"
            );
        }
        // 只有 400 走这条路：别的状态码各有自己的处置。
        assert!(!is_foreign_replayed_state(
            StatusCode::UNPROCESSABLE_ENTITY,
            "messages.8.content.0: Invalid `signature` in `thinking` block"
        ));
    }

    #[test]
    fn only_a_400_can_be_an_opaque_rejection() {
        // 别的状态码各有自己的处置：429 有 Retry-After，5xx 是可切换失败，
        // 401/403 走凭据判定。只有 400 需要这条"分不清就换一个试试"的规则。
        for status in [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::NOT_FOUND,
        ] {
            assert!(
                !is_opaque_rejection(
                    status,
                    "The request could not be processed. Please check the request parameters."
                ),
                "{status} 不该走这条路"
            );
        }
    }

    #[test]
    fn the_effort_rejection_message_is_not_treated_as_opaque() {
        // 这两句都带 "thinking"，属于可归因（我们知道自己该改什么），必须先被
        // 档位分支接住，不能落进"换渠道重试"——换个渠道并不会让档位被接受。
        let message = "claude-opus-5-5 requires adaptive thinking; omit thinking or use \
                       thinking.type=adaptive and output_config.effort";
        assert!(!is_opaque_rejection(StatusCode::BAD_REQUEST, message));
    }

    #[test]
    fn only_a_correctly_shaped_adaptive_request_counts_as_an_effort_rejection() {
        use crate::protocol::canonical::Effort;
        let shaped = AdaptiveShape {
            adaptive: true,
            effort: Some(Effort::High),
        };
        let message = "claude-opus-5-5 requires adaptive thinking; omit thinking or use thinking.type=adaptive and output_config.effort";
        assert!(adaptive_effort_rejection(
            StatusCode::BAD_REQUEST,
            message,
            shaped
        ));

        // 形状不对时同一句话说的是形状问题，不是档位问题：换档重发没有意义。
        assert!(!adaptive_effort_rejection(
            StatusCode::BAD_REQUEST,
            message,
            AdaptiveShape {
                adaptive: false,
                effort: None
            }
        ));
        // 没发档位就无从降起。
        assert!(!adaptive_effort_rejection(
            StatusCode::BAD_REQUEST,
            message,
            AdaptiveShape {
                adaptive: true,
                effort: None
            }
        ));
        // 别的 400 不是这件事。
        assert!(!adaptive_effort_rejection(
            StatusCode::BAD_REQUEST,
            "max_tokens: must be greater than thinking.budget_tokens",
            shaped
        ));
        assert!(!adaptive_effort_rejection(
            StatusCode::TOO_MANY_REQUESTS,
            message,
            shaped
        ));
    }

    #[test]
    fn the_emitted_shape_is_read_back_from_the_body() {
        use crate::protocol::canonical::Effort;
        let adaptive = json!({
            "thinking": {"type": "adaptive", "display": "summarized"},
            "output_config": {"effort": "xhigh"}
        });
        assert_eq!(adaptive_shape(&adaptive).effort, Some(Effort::XHigh));
        assert!(adaptive_shape(&adaptive).adaptive);

        let manual = json!({"thinking": {"type": "enabled", "budget_tokens": 4096}});
        assert!(!adaptive_shape(&manual).adaptive);
        assert_eq!(adaptive_shape(&manual).effort, None);
        assert_eq!(adaptive_shape(&json!({})).effort, None);

        // OpenAI 两个协议把档位放在别处，记录页的"发出的档位"同样要看得见。
        assert_eq!(
            adaptive_shape(&json!({"reasoning": {"effort": "max"}})).effort,
            Some(Effort::Max)
        );
        assert_eq!(
            adaptive_shape(&json!({"reasoning_effort": "high"})).effort,
            Some(Effort::High)
        );
        assert_eq!(
            adaptive_shape(&json!({"reasoning_effort": "none"})).effort,
            None
        );
    }

    #[test]
    fn model_rewrite_touches_only_the_model_field() {
        let body = json!({
            "model": "claude-sonnet-4-5",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}],
            "厂商扩展": {"保留": true}
        });
        let mut rewritten = body.clone();
        rewrite_model(&mut rewritten, "claude-sonnet-4-5-20250929");

        assert_eq!(rewritten["model"], "claude-sonnet-4-5-20250929");
        assert_eq!(rewritten["stream"], true);
        assert_eq!(rewritten["messages"], body["messages"]);
        assert_eq!(rewritten["厂商扩展"]["保留"], true, "未知字段必须原样保留");
    }

    #[test]
    fn switchable_statuses_match_the_failover_rules() {
        // §13.2 可以切换
        for code in [401, 402, 403, 404, 408, 429, 500, 502, 503, 504] {
            assert!(
                is_switchable_status(StatusCode::from_u16(code).unwrap()),
                "{code} 应当允许切换"
            );
        }
        // §13.3 不切换：这些是下游请求本身的问题
        for code in [400, 413, 422] {
            assert!(
                !is_switchable_status(StatusCode::from_u16(code).unwrap()),
                "{code} 不应当切换"
            );
        }
    }

    #[test]
    fn forbidden_attempt_categories_require_structured_evidence() {
        use serde_json::json;
        for (value, category) in [
            (
                json!({"error":{"code":"api_key_expired"}}),
                "credential_denied",
            ),
            (
                json!({"response":{"error":{"type":"MODEL_ACCESS_DENIED"}}}),
                "model_denied",
            ),
            (
                json!([{"error":{"details":[{"reason":"USER_LOCATION_NOT_SUPPORTED"}]}}]),
                "region_denied",
            ),
            (
                json!({"error":{"message":"API_KEY_INVALID","raw":{"code":"GROUP_DISABLED"}}}),
                "access_denied",
            ),
            (
                json!({"error":{"code":"GROUP_DISABLED","type":"API_KEY_DISABLED"}}),
                "access_denied",
            ),
            (
                json!({"code":"MODEL_NOT_ALLOWED extra text"}),
                "access_denied",
            ),
            (json!({"code":403}), "access_denied"),
            (json!({"type":"insufficient_quota"}), "quota_exhausted"),
            (
                json!({"error":{"code":"rate_limit_exceeded"}}),
                "rate_limited",
            ),
            (
                json!({"error":{"code":"group_deleted"}, "response":{"error":{"type":"invalid_api_key"}}}),
                "access_denied",
            ),
            (
                json!({"error":{"code":"group_deleted"}, "type":"quota_exhausted"}),
                "access_denied",
            ),
            (
                json!([{"code":"group_deleted"}, {"code":"api_key_disabled"}]),
                "access_denied",
            ),
        ] {
            assert_eq!(forbidden_outcome(Some(&value)), category);
        }
        assert_eq!(forbidden_outcome(None), "access_denied");
    }

    /// 401 与 403 不是一个结论：403 只有正文点名凭据才算失效（§12.3）。
    ///
    /// 上游用 403 表达"分组被停用/权限不足"时，把它当 Key 失效会把一把好 Key
    /// 永久钉死——失效标记只可能被一次成功清除，而那把 Key 已经被排除出抽签。
    /// 凭据级失败的健康判定：401/403 有 Retry-After 时算"等一会儿"，否则只有
    /// 正文点名凭据才硬停；402/429 的原判定一字不动（§12.3）。
    ///
    /// 这条判据此前写成"任何非 2xx 且正文没提凭据就降级成故障"，会把上游明确
    /// 给出的额度耗尽与限流一起吞掉——开发中实测踩到过，所以整条分支都钉在这。
    #[test]
    fn credential_failures_map_onto_the_health_state_machine() {
        let names_it = br#"{"error":{"message":"Invalid API key provided"}}"#;
        let group_gone = r#"{"error":{"message":"当前分组已被停用"}}"#.as_bytes();

        // 401：状态码本身就说明问题，不看正文。
        assert!(matches!(
            credential_outcome(StatusCode::UNAUTHORIZED, None, names_it),
            health::Outcome::KeyInvalid
        ));
        // 403 + 正文点名：失效。
        assert!(matches!(
            credential_outcome(StatusCode::FORBIDDEN, None, names_it),
            health::Outcome::KeyInvalid
        ));
        // 403 + 分组被停用：结构性目标权限问题，2 次连续触发长退避。
        assert!(matches!(
            credential_outcome(StatusCode::FORBIDDEN, None, group_gone),
            health::Outcome::StructuralFault
        ));

        // 带 Retry-After：上游说的是"过一会儿再来"，绝不做硬停（§12.3 既有口径）。
        assert!(matches!(
            credential_outcome(
                StatusCode::FORBIDDEN,
                Some(Duration::from_secs(30)),
                names_it
            ),
            health::Outcome::QuotaExhausted { .. }
        ));

        // 402 的额度耗尽与 429 的限流保持原判：它们不是"凭据不对"的信号，
        // 网关也**不会**把它们送进上面那条判据（见 run_attempt 的状态码守卫），
        // 所以这里从真正的入口 `classify_outcome` 断言，而不是从判据本身。
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamExhausted,
                Some(StatusCode::PAYMENT_REQUIRED),
                Some(Duration::from_secs(60)),
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::QuotaExhausted { .. }
        ));
        assert!(matches!(
            classify_outcome(
                ErrorCode::RateLimited,
                Some(StatusCode::TOO_MANY_REQUESTS),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::RateLimited { .. }
        ));
    }

    #[test]
    fn only_certain_403s_prove_the_credential_is_bad() {
        assert!(!auth_proves_key_invalid(
            StatusCode::FORBIDDEN,
            r#"{"error":{"message":"当前分组已被停用"}}"#.as_bytes()
        ));
        // 空体什么都没证明，按临时故障处理。
        assert!(!auth_proves_key_invalid(StatusCode::FORBIDDEN, b""));
        // 正文点名凭据：这才是失效证据，中英文都认。
        assert!(auth_proves_key_invalid(
            StatusCode::FORBIDDEN,
            br#"{"error":{"message":"Invalid API key provided"}}"#
        ));
        assert!(auth_proves_key_invalid(
            StatusCode::FORBIDDEN,
            r#"{"error":{"message":"Key 无效"}}"#.as_bytes()
        ));
        // 401 不看正文：状态码本身已经说清楚了。
        assert!(auth_proves_key_invalid(
            StatusCode::UNAUTHORIZED,
            br#"{"error":{"message":"Unauthorized"}}"#
        ));
        // 其他状态码不参与这条判据。
        assert!(!auth_proves_key_invalid(
            StatusCode::INTERNAL_SERVER_ERROR,
            b""
        ));
    }

    #[test]
    fn upstream_statuses_map_onto_the_health_state_machine() {
        // 401 是"Key 坏了"；403 还要看正文，这里先钉住 401 这一支（§12.1）。
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamExhausted,
                Some(StatusCode::UNAUTHORIZED),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::KeyInvalid
        ));
        assert!(matches!(
            classify_outcome(
                ErrorCode::RateLimited,
                Some(StatusCode::TOO_MANY_REQUESTS),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::RateLimited { .. }
        ));
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamExhausted,
                Some(StatusCode::INTERNAL_SERVER_ERROR),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::Fault
        ));
        // 没能发出去的请求不该算目标的故障。
        assert!(matches!(
            classify_outcome(
                ErrorCode::RateLimited,
                None,
                None,
                TargetFault::ByStatus,
                false
            ),
            health::Outcome::Neutral
        ));
        // 无状态码的超时记为 Outcome::Timeout（连续 3 次短熔断，避免假死上游拖死请求）；
        // 上游自己报 504 记为普通故障。
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamTimeout,
                None,
                None,
                TargetFault::ByStatus,
                false
            ),
            health::Outcome::Timeout
        ));
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamTimeout,
                Some(StatusCode::GATEWAY_TIMEOUT),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::Fault
        ));
        // 推理端点 404/405 或确认缺模型的 400 归为 StructuralFault；
        // 辅助端点（如 count_tokens）404 仅作 Neutral 换候选，绝不冷却推理目标。
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamExhausted,
                Some(StatusCode::NOT_FOUND),
                None,
                TargetFault::ByStatus,
                false,
            ),
            health::Outcome::StructuralFault
        ));
        assert!(matches!(
            classify_outcome(
                ErrorCode::UnsupportedParameter,
                Some(StatusCode::NOT_FOUND),
                None,
                TargetFault::ByStatus,
                true,
            ),
            health::Outcome::Neutral
        ));
        assert!(matches!(
            classify_outcome(
                ErrorCode::UpstreamExhausted,
                Some(StatusCode::BAD_REQUEST),
                None,
                TargetFault::Structural,
                false,
            ),
            health::Outcome::StructuralFault
        ));
    }

    #[test]
    fn balance_and_quota_exhaustion_is_distinguished_from_rate_limits() {
        let user_payload = br#"{"error":{"message":"Insufficient account balance","type":"rate_limit_error","param":"","code":null}}"#;
        assert!(is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            user_payload
        ));
        assert!(is_quota_or_balance_exhausted(
            StatusCode::FORBIDDEN,
            br#"{"error":{"message":"Insufficient account balance"}}"#
        ));
        assert!(is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"code":"insufficient_quota","message":"You exceeded your current quota"}}"#
        ));
        assert!(is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":{"message":"账户余额不足，请充值"}}"#.as_bytes()
        ));
        assert!(is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"[{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Credit balance is too low"}}]"#
        ));
        assert!(is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            b"Insufficient account balance"
        ));

        // 402 走独立分支以保留其 Retry-After；HTML 错误页、普通限流与 403 权限/凭据文案不得误命中。
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::PAYMENT_REQUIRED,
            user_payload
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            b"<html><body>zero balance</body></html>"
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"type":"rate_limit_error","message":"Rate limit exceeded"}}"#
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"message":"Concurrency limit exceeded for account, please retry later"}}"#
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"message":"Insufficient quota for requests per minute"}}"#
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"message":"Quota exhausted for requests per minute"}}"#
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"message":"Not enough quota (RPM limit reached)"}}"#
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":{"message":"每分钟请求额度不足"}}"#.as_bytes()
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":{"message":"并发额度已耗尽"}}"#.as_bytes()
        ));
        assert!(is_quota_or_balance_exhausted(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"message":"Quota exhausted"}}"#
        ));
        assert!(is_quota_or_balance_exhausted_body(
            br#"{"type":"response.failed","response":{"error":{"code":"insufficient_quota","message":"Please check your plan and billing details."}}}"#
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::FORBIDDEN,
            r#"{"error":{"message":"当前分组已被停用"}}"#.as_bytes()
        ));
        assert!(!is_quota_or_balance_exhausted(
            StatusCode::FORBIDDEN,
            br#"{"error":{"message":"Invalid API key provided"}}"#
        ));
    }

    #[test]
    fn token_estimates_stay_on_the_conservative_side() {
        // 宁可高估把自己挡在限流外，也不要低估越过上游的 TPM。
        let body = json!({"max_tokens": 4096});
        let estimate = estimate_tokens(Endpoint::ChatCompletions, 30_000, &body, None);
        assert_eq!(estimate, 10_000 + 4096);
        // 没声明最大输出时只算输入。
        assert_eq!(
            estimate_tokens(Endpoint::ChatCompletions, 3_000, &json!({}), None),
            1_000
        );
    }

    /// 异常计费兜底估算只算输入：绝不能把 max_tokens 加进 input_tokens，且要扣除
    /// Responses 加密推理密文与内联 base64 媒体膨胀字节。
    #[test]
    fn input_token_estimates_exclude_max_tokens_and_opaque_blobs() {
        let chat_body = json!({
            "model": "gpt-6.2-astra",
            "max_tokens": 48_000,
            "max_completion_tokens": 64_000,
            "messages": [{"role": "user", "content": "hello"}]
        });
        assert_eq!(
            estimate_input_tokens(Endpoint::ChatCompletions, 14_639, &chat_body, None),
            14_639 / 3
        );

        let encrypted = "E".repeat(300_000);
        let data_url = format!("data:image/png;base64,{}", "A".repeat(120_000));
        let anthropic_b64 = "B".repeat(90_000);
        let responses_body = json!({
            "model": "gpt-6.2-astra",
            "max_output_tokens": 128_000,
            "input": [
                {"type": "reasoning", "encrypted_content": encrypted},
                {"type": "input_image", "image_url": data_url},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": anthropic_b64}},
                {"type": "message", "role": "user", "content": "hello"}
            ]
        });
        let raw_len = serde_json::to_vec(&responses_body).unwrap().len();
        let est = estimate_input_tokens(Endpoint::Responses, raw_len, &responses_body, None);
        assert!(
            est < 500,
            "扣除密文、base64 与 max_output_tokens 后输入估算应回归文本量，实际 {est}"
        );
        assert!(est >= 1, "非空请求保底至少 1 token");

        // 对照：Anthropic 纯文本文档块（type:"text" + media_type:"text/plain"）不得被当成 base64 扣除。
        let plain_doc = "T".repeat(30_000);
        let text_doc_body = json!({
            "model": "claude-opus-5-5",
            "max_tokens": 8_192,
            "messages": [{
                "role": "user",
                "content": [{
                    "type": "document",
                    "source": {"type": "text", "media_type": "text/plain", "data": plain_doc}
                }]
            }]
        });
        let text_doc_len = serde_json::to_vec(&text_doc_body).unwrap().len();
        let text_doc_est =
            estimate_input_tokens(Endpoint::Messages, text_doc_len, &text_doc_body, None);
        assert!(
            text_doc_est >= 10_000,
            "type:text 纯文本文档的 data 必须计入输入估算，实际 {text_doc_est}"
        );
    }

    /// 图片请求的 token 口径：只数文本字段，绝不把图片字节按 3 字节一个 token
    /// 折算——那会把一次图生图记成上百万 token，带 TPM 的分组直接全灭。
    #[tokio::test]
    async fn image_token_estimates_ignore_image_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let boundary = "b";
        let mut raw = Vec::new();
        raw.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\n一只猫\r\n"
            )
            .as_bytes(),
        );
        raw.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        raw.extend_from_slice(&vec![7_u8; 4 * 1024 * 1024]);
        raw.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        assert!(
            multipart_text_bytes(&raw) < 1024,
            "图片字节被算成了文本字段"
        );
        let raw_body = crate::gateway::multipart::read_multipart_body(
            Body::from(raw.clone()),
            Some("multipart/form-data; boundary=b"),
            16 * 1024 * 1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();
        let image = estimate_tokens(
            Endpoint::ImagesEdits,
            raw.len(),
            &json!({"model": "edit-model"}),
            Some(&raw_body),
        );
        assert!(image < 100, "一次图生图被估成了 {image} 个 token");

        // 同一个正文走文本端点仍是老口径：图片端点那次豁免不能顺手放宽别处。
        let text = estimate_tokens(Endpoint::ChatCompletions, raw.len(), &json!({}), None);
        assert!(text > 1_000_000, "文本端点必须继续按体积保守估算");
    }

    /// JSON 入口的内联图片（data URL / 超长 base64）同样不算 token。
    #[test]
    fn image_token_estimates_skip_inline_data_urls() {
        let body = json!({
            "model": "gpt-image-1",
            "prompt": "一只猫",
            "image": format!("data:image/png;base64,{}", "A".repeat(200_000)),
        });
        let estimate = estimate_tokens(Endpoint::ImagesGenerations, 200_000, &body, None);
        assert!(estimate < 64, "内联图片被算成了 token：{estimate}");
    }

    /// multipart 里 `stream` 字段决定走不走流式；字段顺序无关，非真值不算。
    #[test]
    fn multipart_stream_field_is_read_from_form_data() {
        let with_stream = |value: &str, stream_first: bool| {
            let mut body = Vec::new();
            let model = "--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nm\r\n";
            let stream = format!(
                "--b\r\nContent-Disposition: form-data; name=\"stream\"\r\n\r\n{value}\r\n"
            );
            if stream_first {
                body.extend_from_slice(stream.as_bytes());
                body.extend_from_slice(model.as_bytes());
            } else {
                body.extend_from_slice(model.as_bytes());
                body.extend_from_slice(stream.as_bytes());
            }
            body.extend_from_slice(b"--b--\r\n");
            body
        };

        assert!(multipart_requests_stream(&with_stream("true", false)));
        assert!(multipart_requests_stream(&with_stream("TRUE", true)));
        assert!(multipart_requests_stream(&with_stream("1", true)));
        assert!(!multipart_requests_stream(&with_stream("false", false)));
        assert!(!multipart_requests_stream(b"not multipart"));
        assert_eq!(
            extract_multipart_field(&with_stream("true", true), "stream").unwrap(),
            "true"
        );
        assert_eq!(
            extract_multipart_field(&with_stream("true", false), "model").unwrap(),
            "m"
        );
    }

    #[test]
    fn model_extraction_rejects_missing_and_blank_names() {
        let body = json!({"model": "glm-4.6"});
        assert_eq!(
            extract_model(&body, Protocol::OpenAiChat).unwrap(),
            "glm-4.6"
        );

        for body in [
            json!({}),
            json!({"model": ""}),
            json!({"model": "  "}),
            json!({"model": 7}),
        ] {
            let error = extract_model(&body, Protocol::OpenAiChat).unwrap_err();
            assert_eq!(error.code, ErrorCode::UnsupportedParameter);
        }
    }

    #[tokio::test]
    async fn oversized_bodies_are_rejected_with_413() {
        let dir = tempfile::tempdir().unwrap();
        let body = Body::from(vec![b'x'; 4096]);
        let error = read_body(body, 1024, Protocol::OpenAiChat, dir.path())
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::RequestTooLarge);
        assert_eq!(error.code.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "失败路径也不能留下临时文件"
        );
    }

    #[tokio::test]
    async fn malformed_json_fails_fast_without_failover() {
        let dir = tempfile::tempdir().unwrap();
        let error = read_body(
            Body::from("{不是 JSON"),
            1024,
            Protocol::AnthropicMessages,
            dir.path(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::UnsupportedParameter);
        assert!(!error.code.is_retryable(), "下游请求本身非法，重试没有意义");
    }

    /// 没等到首个语义事件时，首字延迟必须是"未知"而不是 0（§6.6）。
    ///
    /// 线上真实故障：客户端断开后记录里 `first_token_ms = 0`，看起来像
    /// "立刻出字了"，实际上是从来没等到。
    #[test]
    fn an_unreached_first_event_is_unknown_not_zero() {
        assert_eq!(first_token_of(Duration::ZERO), None);
        assert_eq!(
            first_token_of(Duration::from_millis(920)),
            Some(Duration::from_millis(920))
        );
    }

    #[tokio::test]
    async fn body_size_is_reported_for_the_stickiness_budget() {
        let dir = tempfile::tempdir().unwrap();
        let payload = json!({"model": "glm-4.6"});
        let raw = serde_json::to_vec(&payload).unwrap();
        let expected = raw.len();
        let (value, size) = read_body(Body::from(raw), 1024, Protocol::OpenAiChat, dir.path())
            .await
            .unwrap();
        assert_eq!(size, expected);
        assert_eq!(value["model"], "glm-4.6");
    }

    #[tokio::test]
    async fn raw_bodies_keep_bytes_and_share_the_request_size_error() {
        let raw = b"--b\r\nmodel\r\n--b--\r\n".to_vec();
        let (read, size) = read_raw_body(Body::from(raw.clone()), 1024, Protocol::OpenAiChat)
            .await
            .unwrap();
        assert_eq!(read, raw);
        assert_eq!(size, read.len());

        let error = read_raw_body(Body::from(vec![0_u8; 4096]), 1024, Protocol::OpenAiChat)
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::RequestTooLarge);
        assert_eq!(error.code.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    /// 超过 8 MiB 的请求体必须落临时文件解析，且返回前把文件清理掉（§1291）。
    #[tokio::test]
    async fn large_bodies_are_spooled_to_disk_and_still_parse() {
        let dir = tempfile::tempdir().unwrap();
        let blob = "x".repeat(9 * 1024 * 1024);
        let raw = serde_json::to_vec(&json!({"model": "m", "blob": blob})).unwrap();
        let expected = raw.len();
        let (value, size) = read_body(
            Body::from(raw),
            64 * 1024 * 1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();
        assert!(size > IN_MEMORY_BODY_LIMIT, "必须走落盘路径");
        assert_eq!(size, expected);
        assert_eq!(value["blob"].as_str().unwrap().len(), 9 * 1024 * 1024);
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "临时文件必须随请求结束删除"
        );
    }

    /// 上游响应体上限必须真的生效（§17.3）。
    #[test]
    fn upstream_bodies_stop_at_the_cap() {
        let mut buffer = Vec::new();
        assert!(append_capped(&mut buffer, &[0u8; 1024], 2048).is_ok());
        assert_eq!(buffer.len(), 1024);
        let error = append_capped(&mut buffer, &[0u8; 2048], 2048).unwrap_err();
        assert!(error.contains("上限"), "{error}");
        assert_eq!(buffer.len(), 1024, "超限的块不得部分写入");
    }

    #[test]
    fn multipart_model_is_found_and_only_its_value_is_rewritten() {
        let body = b"--boundary\r\n\
Content-Disposition: form-data; name=\"model\"\r\n\
\r\n\
logical-model\r\n\
--boundary\r\n\
Content-Disposition: form-data; name=\"image\"; filename=\"a.bin\"\r\n\
Content-Type: application/octet-stream\r\n\
\r\n\
\x00\x01same-bytes\r\n\
--boundary--\r\n";
        assert_eq!(extract_multipart_model(body).unwrap(), "logical-model");
        let rewritten = rewrite_multipart_model(body, "upstream-model").unwrap();
        assert!(rewritten.starts_with(b"--boundary\r\n"));
        assert!(
            rewritten
                .windows(b"upstream-model".len())
                .any(|window| { window == b"upstream-model" })
        );
        assert!(rewritten.ends_with(b"\x00\x01same-bytes\r\n--boundary--\r\n"));
    }

    #[test]
    fn multipart_parser_accepts_lf_and_rejects_missing_model() {
        let body = b"--b\nContent-Disposition: form-data; name=\"image\"\n\nbytes\n--b--\n";
        assert_eq!(
            extract_multipart_model(body),
            Err(MultipartFieldError::Missing)
        );
        let body = b"--b\nContent-Disposition: form-data; name=\"model\"\n\n m \n--b--\n";
        assert_eq!(extract_multipart_model(body).unwrap(), "m");
    }

    #[test]
    fn multipart_rewrite_rejects_control_characters_in_upstream_model() {
        let body = b"--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nm\r\n--b--\r\n";
        assert_eq!(
            rewrite_multipart_model(body, "bad\r\nvalue"),
            Err(MultipartFieldError::UnsafeReplacement)
        );
    }

    #[test]
    fn gemini_error_unwrapping_and_inline_data_token_exclusion_work() {
        // 数组包裹的 Gemini 错误体应能正确提取 message。
        let array_err = br#"[{"error":{"code":400,"message":"API key not valid. Please pass a valid API key.","status":"INVALID_ARGUMENT"}}]"#;
        assert!(
            upstream_error_message(array_err)
                .unwrap()
                .contains("API key not valid")
        );

        // `USER_LOCATION_NOT_SUPPORTED` 绝不误杀健康 Key。
        let geo_err = br#"{"error":{"code":403,"message":"User location is not supported for the API use.","status":"PERMISSION_DENIED"}}"#;
        assert!(!auth_proves_key_invalid(StatusCode::FORBIDDEN, geo_err));

        // `query_is_alt_sse` 精确识别 alt=sse 且忽略其它参数。
        assert!(query_is_alt_sse(Some("alt=sse")));
        assert!(query_is_alt_sse(Some("key=abc&ALT=SSE")));
        assert!(!query_is_alt_sse(Some("alt=json")));
        assert!(!query_is_alt_sse(None));

        // Gemini inlineData base64 媒体扣除与 generationConfig.maxOutputTokens 累加。
        let gemini_body = json!({
            "contents": [{
                "role": "user",
                "parts": [
                    {"text": "describe this image"},
                    {"inlineData": {"mimeType": "image/png", "data": "A".repeat(120_000)}}
                ]
            }],
            "generationConfig": {"maxOutputTokens": 2048}
        });
        let raw_len = serde_json::to_vec(&gemini_body).unwrap().len();
        let est = estimate_tokens(Endpoint::GeminiGenerateContent, raw_len, &gemini_body, None);
        assert!(
            (2048..2500).contains(&est),
            "Gemini inlineData 媒体字节应被扣除且 maxOutputTokens 应计入，实际 {est}"
        );
    }

    #[test]
    fn upstream_host_key_normalizes_case_and_ports() {
        assert_eq!(
            upstream_host_key("https://Provider-A.example/v1"),
            Some("provider-a.example:443".into())
        );
        assert_eq!(
            upstream_host_key("https://provider-a.example:443/openai/v1"),
            Some("provider-a.example:443".into())
        );
        assert_eq!(
            upstream_host_key("provider-a.example/v1"),
            Some("provider-a.example:443".into())
        );
        assert_ne!(
            upstream_host_key("http://127.0.0.1:18001/v1"),
            upstream_host_key("http://127.0.0.1:18002/v1")
        );
        assert_eq!(
            upstream_host_key("http://[::1]:8080/v1"),
            Some("[::1]:8080".into())
        );
        assert_eq!(upstream_host_key("   "), None);
    }

    #[test]
    fn audio_unsupported_predicate_matches_capability_errors_and_excludes_client_errors() {
        assert!(is_upstream_audio_or_modality_unsupported(
            "Audio input is not supported by this model."
        ));
        assert!(is_upstream_audio_or_modality_unsupported(
            "This route does not support input_audio."
        ));
        assert!(is_upstream_audio_or_modality_unsupported(
            "Multimodal input is not supported."
        ));
        assert!(is_upstream_audio_or_modality_unsupported(
            "当前模型不支持音频输入"
        ));

        for client_error in [
            "invalid_audio_data",
            "The combined audio input is too large (audio_too_large).",
            "Audio input is not supported because it is too short",
            "Audio input is not supported for this audio format",
            "Audio input is not supported with audio output enabled",
            "This model does not support audio format amr.",
            "This model do not support audio format ogg.",
            "Failed to download audio url",
            "Unable to decode base64 audio payload",
            "不支持音频格式：amr，请使用 wav",
            "不支持该音频格式",
            "音频损坏无法解析",
            "音频过长",
        ] {
            assert!(
                !is_upstream_audio_or_modality_unsupported(client_error),
                "should exclude client-side error: {client_error}"
            );
        }
    }

    #[test]
    fn upstream_error_message_full_reads_nested_responses_error_without_truncating() {
        // 使用带空格的普通英文句子，避免连续 450 字符被 `redact::text` 误判为密钥并压缩。
        let padding = "detail text ".repeat(38);
        assert!(padding.len() > 400);
        let nested_payload = serde_json::to_vec(&json!({
            "type": "response.failed",
            "response": {
                "status": "failed",
                "error": {
                    "message": format!("{padding} Audio input is not supported by this model.")
                }
            }
        }))
        .unwrap();
        let nested_full = upstream_error_message_full(&nested_payload).unwrap();
        assert!(is_upstream_audio_or_modality_unsupported(&nested_full));
        assert_eq!(
            upstream_error_message(&nested_payload)
                .unwrap()
                .chars()
                .count(),
            400
        );

        let late_exclusion_payload = serde_json::to_vec(&json!({
            "error": {
                "message": format!("Audio input is not supported. {padding} Unsupported audio format: amr.")
            }
        }))
        .unwrap();
        let late_full = upstream_error_message_full(&late_exclusion_payload).unwrap();
        assert!(
            !is_upstream_audio_or_modality_unsupported(&late_full),
            "late client-side exclusion past 400 chars must still exclude capability failover"
        );
        let late_does_not_support_format = serde_json::to_vec(&json!({
            "error": {
                "message": format!("Audio input is not supported. {padding} This model does not support audio format amr.")
            }
        }))
        .unwrap();
        let late_format_full = upstream_error_message_full(&late_does_not_support_format).unwrap();
        assert!(
            !is_upstream_audio_or_modality_unsupported(&late_format_full),
            "late 'does not support audio format' past 400 chars must still exclude capability failover"
        );
        assert_eq!(
            upstream_error_message(&late_exclusion_payload)
                .unwrap()
                .chars()
                .count(),
            400
        );
    }

    #[test]
    fn content_filtered_precedes_audio_unsupported_for_mixed_http_error() {
        let msg = "请求被内容审核拦截，当前模型不支持音频输入";
        assert!(is_content_filtered(StatusCode::BAD_REQUEST, msg));
        assert!(is_upstream_audio_or_modality_unsupported(msg));
    }
}
