//! Sub2API 与 New API 的倍率探针（§11.2）。
//!
//! 两个探针都遵守 §23.3 对后台请求的约束：独立超时、响应体上限、Content-Type
//! 检查，以及发起前的 DNS Rebinding 复查。任何一项校验不过就返回错误，绝不
//! "猜一个 x1 顶上"——猜错的方向恰好是亏钱的方向。

use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::domain::{Multiplier, MultiplierMode};
use crate::security::url_guard;
use crate::upstream::UpstreamClient;

/// 探针独立超时，不受请求总超时影响。
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// 响应体上限。倍率信息只有几百字节，超过这个量级说明拿错了东西。
pub(crate) const MAX_BODY: usize = 64 * 1024;
/// 站点定价目录响应体上限（4 MiB）。`/api/pricing` 与 `/api/v1/model-plaza`
/// 往往携带全站数百个模型的完整价格表，需要独立于单号倍率探针的上限。
pub(crate) const MAX_PRICING_BODY: usize = 4 * 1024 * 1024;
/// 单次调用基准价格的合理上限（1,000,000 / 次），避免异常脏数据导致定点累加溢出。
const MAX_CALL_PRICE_UNITS: i64 = 1_000_000;

/// 一次成功探测的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reading {
    /// 上游声明的当前有效倍率，尚未乘账号校准系数。
    pub multiplier: Multiplier,
    /// 上游声明的观察时间（Unix 秒）。与 Akhub 自己的拉取时间不是一回事。
    pub observed_at: Option<i64>,
    /// 峰值时段。存在时由 Akhub 本地换算当前倍率，不必等下一轮刷新（§11.3）。
    pub peak: Option<PeakSchedule>,
    /// 这次倍率取自哪个分组。Sub2API 是 Key 级计费，没有分组概念，恒为 `None`。
    pub group: Option<String>,
    /// 分组是从哪来的，供后台说明"这个倍率凭什么可信"。
    pub group_source: Option<GroupSource>,
}

/// 倍率取自哪个分组、这个分组是怎么定下来的。
///
/// New API 的 relay 计费看的是**令牌分组**：`sk-` 令牌自己绑了分组时，它覆盖
/// 用户的默认分组（`middleware/auth.go` 的 TokenAuth）。而 `/api/user/self/groups`
/// 返回的倍率矩阵是按**用户分组**算的。两者在"令牌绑了分组"时不是同一个数，
/// 所以必须把"这个倍率代表哪个分组"一并记下来，后台才能说清它可不可信。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupSource {
    /// 这把 Key 自己在 New API 上绑定的分组（`/api/token/search`）。
    Token,
    /// 令牌没绑分组时，用户的默认分组（`/api/user/self`）。
    User,
    /// 以上都问不出来时的兜底：可用分组里的最高档，保守估高。
    HighestFallback,
}

impl GroupSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Token => "token",
            Self::User => "user",
            Self::HighestFallback => "highest_fallback",
        }
    }

    /// 人话说明，直接进后台提示语。
    pub fn label(self) -> &'static str {
        match self {
            Self::Token => "这把 Key 在 New API 上绑定的分组",
            Self::User => "该用户在 New API 上的默认分组",
            Self::HighestFallback => "可用分组中的最高档（保守估算，可能高于真实档位）",
        }
    }
}

impl Reading {
    /// 结合峰值时段算出此刻应当使用的倍率。
    pub fn current(&self, now_unix: i64) -> Multiplier {
        match &self.peak {
            Some(peak) if peak.covers(now_unix) => peak.multiplier,
            _ => self.multiplier,
        }
    }
}

/// 峰值时段与峰值倍率。
///
/// 时段一律按 UTC 解释：上游不会附带时区，而按 Akhub 所在机器的本地时区解释
/// 会让同一份配置在不同机器上算出不同倍率。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeakSchedule {
    pub multiplier: Multiplier,
    /// 每段的 `[起, 止)` 秒偏移（UTC 当日 0 点起算）。跨零点的段已被拆开。
    windows: Vec<(u32, u32)>,
}

const DAY_SECONDS: u32 = 24 * 60 * 60;

impl PeakSchedule {
    /// 从 `"HH:MM"` 形式的时段构造，跨零点的段拆成两段。
    fn new(multiplier: Multiplier, raw: &[RawWindow]) -> Result<Self> {
        let mut windows = Vec::with_capacity(raw.len());
        for window in raw {
            let start = parse_clock(&window.start)?;
            let end = parse_clock(&window.end)?;
            if start == end {
                bail!("峰值时段的起止时间相同：{}", window.start);
            }
            if start < end {
                windows.push((start, end));
            } else {
                windows.push((start, DAY_SECONDS));
                windows.push((0, end));
            }
        }
        Ok(Self {
            multiplier,
            windows,
        })
    }

    /// 给定 Unix 秒是否落在峰值时段内。
    pub fn covers(&self, now_unix: i64) -> bool {
        let seconds = now_unix.rem_euclid(i64::from(DAY_SECONDS)) as u32;
        self.windows
            .iter()
            .any(|(start, end)| seconds >= *start && seconds < *end)
    }
}

fn parse_clock(raw: &str) -> Result<u32> {
    let (hours, minutes) = raw
        .split_once(':')
        .with_context(|| format!("峰值时段格式必须是 HH:MM：{raw}"))?;
    let hours: u32 = hours
        .parse()
        .with_context(|| format!("峰值时段的小时非法：{raw}"))?;
    let minutes: u32 = minutes
        .parse()
        .with_context(|| format!("峰值时段的分钟非法：{raw}"))?;
    if hours > 23 || minutes > 59 {
        bail!("峰值时段超出合法范围：{raw}");
    }
    Ok(hours * 3600 + minutes * 60)
}

// -------------------------------------------------------------- 站点类型识别

/// 一次识别得出的站点类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Detected {
    Sub2Api,
    NewApi,
}

impl Detected {
    pub fn mode(self) -> MultiplierMode {
        match self {
            Self::Sub2Api => MultiplierMode::Sub2Api,
            Self::NewApi => MultiplierMode::NewApi,
        }
    }

    /// 简短的名字，用于给管理员的提示语。
    pub fn label(self) -> &'static str {
        match self {
            Self::Sub2Api => "Sub2API",
            Self::NewApi => "New API",
        }
    }

    /// 探测这一档"不认"时用的接口名，用于拼装给管理员看的错误。
    #[allow(dead_code)]
    pub fn probe_label(self) -> &'static str {
        match self {
            Self::Sub2Api => "Sub2API 计费接口（/v1/sub2api/billing）",
            Self::NewApi => "New API 分组接口（/api/user/self/groups）",
        }
    }
}

/// 探针响应的 HTTP 状态码。单独成类型是为了让识别动作能可靠地分辨
/// "这个端点不存在"与"这次请求没能到达上游"——用错误文本做判断太脆。
#[derive(Debug)]
struct HttpStatus(u16);

impl std::fmt::Display for HttpStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP {}", self.0)
    }
}

impl std::error::Error for HttpStatus {}

/// 上游回了 200，但响应不是这个管理接口的形状。
///
/// 这类错误与 404 等价：路径后面没有我们要的接口。为了不改动对外错误文本，
/// 它只作为错误链上的一个标记，由 verdict 认领。
#[derive(Debug)]
struct NotThisApi;

impl std::fmt::Display for NotThisApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("响应形状不是这个接口")
    }
}

impl std::error::Error for NotThisApi {}

/// 一次候选探测的裁定。识别动作只允许在 NoMatch 时换下一个候选。
enum Verdict<T> {
    Ok(T),
    /// 明确不是这个接口（HTTP 404/405，或 200 但形状完全不对）。
    NoMatch,
    /// 说不准：网络、TLS、超时、5xx、鉴权失败，或上游返回了自己的错误。
    /// 这种情况必须如实上报，绝不能当成"不是这个站点"而改写来源。
    Inconclusive(anyhow::Error),
}

/// 把一次候选探测的结果归类。
///
/// 401/403 是**有意**归入"说不准"的：它说明路径上确实有这个接口，只是凭据
/// 不被接受。站点类型的判断没有错，错的是凭据，所以要报错而不是换候选。
fn verdict<T>(result: Result<T>) -> Verdict<T> {
    let error = match result {
        Ok(value) => return Verdict::Ok(value),
        Err(error) => error,
    };
    let status = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<HttpStatus>())
        .map(|status| status.0);
    if matches!(status, Some(404 | 405)) || error.chain().any(|cause| cause.is::<NotThisApi>()) {
        return Verdict::NoMatch;
    }
    Verdict::Inconclusive(error)
}

/// 判断一次倍率探测失败是否属于"非瞬时"的鉴权或配置错误（如 401/403/404/缺分组）。
///
/// 这类错误靠 30 秒高频重试几乎不可能自愈，反而会持续打上游并刷屏日志；
/// 识别出来后可跳过短退避直接从长退避起步，同时仍保持定期重试以自动恢复。
pub(crate) fn is_permanent_error(error: &anyhow::Error) -> bool {
    let status = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<HttpStatus>())
        .map(|status| status.0);
    if matches!(status, Some(401 | 403 | 404 | 405))
        || error.chain().any(|cause| cause.is::<NotThisApi>())
    {
        return true;
    }
    let text = format!("{error:#}");
    text.contains("不存在分组")
        || text.contains("缺少 API Key")
        || text.contains("缺少 New API")
        || text.contains("环回、内网或云元数据网段")
}

/// 识别站点类型：先 Sub2API（只要一把 Key），不认再试 New API（要额外凭据）。
///
/// 顺序不能反：绝大多数账号都配了 Key 却没配 New API 的访问令牌与用户 ID，
/// 先试 New API 只会多打一次注定失败的请求。没有凭据的候选**直接跳过**，
/// 不制造探测流量。
///
/// 这个函数不写任何配置：识别成功与否都不改账号，调用方拿到结论后再决定。
/// 探测失败按分类如实报错——猜一个来源写进去，只会让接下来的每一轮刷新都打
/// 在错误的接口上。
///
/// **已知限制**：Sub2API 是 Key 级计费，而这里用的 API Key 是账号 Key 池的第一
/// 把（镜像，§4.2.1）。多 Key 账号识别出的来源对全体 Key 成立，倍率则未必。
pub async fn detect(
    client: &UpstreamClient,
    base_url: &str,
    api_key: &str,
    new_api_credentials: Option<(&str, &str)>,
    allow_private: bool,
) -> Result<Detected> {
    // 1) Sub2API：只要一把 Key，先问它。
    match verdict(sub2api(client, base_url, api_key, allow_private).await) {
        Verdict::Ok(_) => return Ok(Detected::Sub2Api),
        // 说不准就**立刻停**：403 说明路径上确实有这个接口，只是凭据不被接受；
        // 网络失败更是与"这个站是什么"无关。继续换候选会把这些故障悄悄伪装成
        // "识别成功"，代价是之后每一轮刷新都打在错误的接口上。
        Verdict::Inconclusive(error) => bail!(
            "识别失败：{}：{}",
            Detected::Sub2Api.probe_label(),
            sanitize_probe_error(&error)
        ),
        Verdict::NoMatch => {}
    }

    // 2) New API：需要额外的访问令牌与用户 ID。没凭据就如实说明"没问过"，
    //    而不是把"没探测"说成"它也不认"。
    let Some((token, user_id)) = new_api_credentials else {
        bail!(
            "识别未能得出结论：{}不认这个站点；{}需要访问令牌与用户 ID 才能探测（可在账号编辑页填写，或在设置页按站点配置一次）",
            Detected::Sub2Api.probe_label(),
            Detected::NewApi.probe_label()
        )
    };
    // 识别时也带上这把 Key：New API 会用 `api_key` 反查它自己绑的分组，
    // 让"识别成功"与"之后每轮刷新的取值口径"保持一致。
    match verdict(
        new_api(
            client,
            base_url,
            token,
            user_id,
            Some(api_key),
            allow_private,
        )
        .await,
    ) {
        Verdict::Ok(_) => Ok(Detected::NewApi),
        Verdict::Inconclusive(error) => bail!(
            "识别失败：{}：{}",
            Detected::NewApi.probe_label(),
            sanitize_probe_error(&error)
        ),
        // 走到这里说明两个候选都明确回了"没有这个接口"。给管理员两个最可能的
        // 解释，而不是只丢一句"都不认"——地址拼错（比如上游把管理接口放在某个
        // 子路径下）与站点确实不是这两家，处理方式完全不同。
        Verdict::NoMatch => bail!(
            "这个站点既不认{}，也不认{}；如果确认它属于其中之一，请检查 Base URL 的路径部分（探测地址由 Base URL 的站点根加接口路径拼成）",
            Detected::Sub2Api.probe_label(),
            Detected::NewApi.probe_label()
        ),
    }
}

/// 识别路径上的错误文本统一脱敏，避免上游把凭据回显在正文里（§20.2）。
fn sanitize_probe_error(error: &anyhow::Error) -> String {
    let text = crate::security::redact::text(&format!("{error:#}"));
    // 错误链最外层往往只是"探针返回 HTTP 404"，真正的形状错误在里层，
    // 这里整条链一起给出，便于管理员判断到底哪一步不匹配。
    text.trim().chars().take(300).collect()
}

// ------------------------------------------------------------------ Sub2API

#[derive(Debug, Deserialize)]
struct Sub2ApiBillingGroup {
    #[serde(default)]
    id: Option<i64>,
    #[serde(default)]
    name: Option<String>,
}

/// Sub2API 的 Key 级计费响应（兼容两代现场形状）。
///
/// 现场（2026-09，`sub2api:latest`）返回 `sub2api.key_billing`：
/// `schema_version` / `billing_scope` / `effective_rate_multiplier`，观察时间是
/// RFC3339 字符串。早期文档形状是 `billing` / `version` / `scope` /
/// `effective_multiplier`，观察时间是 Unix 秒。两种都接受；字段缺失或取值非法
/// 时报错，绝不退回默认倍率。
#[derive(Debug, Deserialize)]
struct Sub2ApiBilling {
    object: String,
    #[serde(alias = "schema_version")]
    version: u32,
    #[serde(alias = "billing_scope")]
    scope: String,
    /// 早期形状：有效倍率。
    #[serde(default)]
    effective_multiplier: Option<serde_json::Value>,
    /// 现场形状：有效倍率。
    #[serde(default)]
    effective_rate_multiplier: Option<serde_json::Value>,
    /// 现场形状的备用来源：站点解析后的倍率。
    #[serde(default)]
    resolved_rate_multiplier: Option<serde_json::Value>,
    #[serde(default)]
    group_rate_multiplier: Option<serde_json::Value>,
    #[serde(default)]
    group_id: Option<i64>,
    #[serde(default)]
    group_name: Option<String>,
    #[serde(default)]
    group: Option<Sub2ApiBillingGroup>,
    #[serde(default)]
    observed_at: Option<serde_json::Value>,
    #[serde(default)]
    peak_multiplier: Option<serde_json::Value>,
    #[serde(default)]
    peak_windows: Vec<RawWindow>,
}

impl Sub2ApiBilling {
    /// 有效倍率的取值优先级：早期字段 → 现场字段 → 解析后的倍率 → 分组倍率兜底。
    fn effective(&self) -> Option<&serde_json::Value> {
        self.effective_multiplier
            .as_ref()
            .or(self.effective_rate_multiplier.as_ref())
            .or(self.resolved_rate_multiplier.as_ref())
            .or(self.group_rate_multiplier.as_ref())
    }

    /// 观察时间归一成 Unix 秒（两种现场形状都接受）。
    fn observed_unix(&self) -> Result<Option<i64>> {
        let Some(raw) = self.observed_at.as_ref() else {
            return Ok(None);
        };
        if let Some(seconds) = raw.as_i64() {
            return Ok(Some(seconds));
        }
        if let Some(text) = raw.as_str() {
            let parsed =
                time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                    .with_context(|| format!("Sub2API 计费响应的观察时间无法解析：{text}"))?;
            return Ok(Some(parsed.unix_timestamp()));
        }
        bail!("Sub2API 计费响应的观察时间既不是 Unix 秒也不是 RFC3339 字符串")
    }
}

#[derive(Debug, Deserialize)]
struct RawWindow {
    start: String,
    end: String,
}

/// Sub2API 目前唯一被支持的响应版本。
const SUB2API_VERSION: u32 = 1;

/// 仅信任与 HTTP 状态一致的明确拒绝码。不存储供应商的原始消息或凭据回显。
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(super) struct BillingRejected(&'static str);

const BILLING_REJECTIONS: &[(u16, &str, &str)] = &[
    (403, "GROUP_DELETED", "上游分组已删除 (GROUP_DELETED)"),
    (403, "GROUP_DISABLED", "上游分组已停用 (GROUP_DISABLED)"),
    (
        403,
        "GROUP_NOT_ALLOWED",
        "上游分组未授权 (GROUP_NOT_ALLOWED)",
    ),
    (401, "INVALID_API_KEY", "上游密钥无效 (INVALID_API_KEY)"),
    (401, "API_KEY_DISABLED", "上游密钥已停用 (API_KEY_DISABLED)"),
    (403, "API_KEY_EXPIRED", "上游密钥已过期 (API_KEY_EXPIRED)"),
];

/// 只允许把网关生成的固定拒绝码给受限客户端。原错误可能含站点地址。
pub(super) fn rejection_code(message: &str) -> Option<&'static str> {
    let title = message.split(": ").next()?;
    BILLING_REJECTIONS
        .iter()
        .find_map(|&(_, code, label)| (title == label).then_some(code))
}

fn billing_rejection(status: u16, body: &[u8]) -> Option<BillingRejected> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let error = value
        .get("error")
        .filter(|e| e.is_object())
        .unwrap_or(&value);
    let code = error.get("code").or_else(|| error.get("type"))?.as_str()?;
    BILLING_REJECTIONS
        .iter()
        .find_map(|&(http, expected, label)| {
            (status == http && code == expected).then_some(BillingRejected(label))
        })
}

/// 调用 Key 级 `/v1/sub2api/billing`。一把 API Key 即可，不需要额外凭据。
pub async fn sub2api(
    client: &UpstreamClient,
    base_url: &str,
    api_key: &str,
    allow_private: bool,
) -> Result<Reading> {
    let url = probe_url(base_url, "v1/sub2api/billing")?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();

    let response = client
        .http_for(allow_private)
        .get(url)
        .bearer_auth(api_key)
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .context("Sub2API 计费接口请求失败")?;
    let status = response.status().as_u16();
    if matches!(status, 401 | 403) {
        let failure = anyhow::Error::new(HttpStatus(status))
            .context(format!("探针返回 HTTP {status}（GET {endpoint}）"));
        if let Ok(body) = crate::upstream::read_json_payload(response, MAX_BODY).await
            && let Some(reason) = billing_rejection(status, &body)
        {
            return Err(failure.context(reason));
        }
        return Err(failure);
    }
    let body = read_json_body(&endpoint, response).await?;
    let billing: Sub2ApiBilling = serde_json::from_slice(&body).map_err(|error| {
        anyhow::Error::new(error)
            .context(NotThisApi)
            .context("Sub2API 计费响应结构不符合预期")
    })?;

    if billing.object != "billing" && billing.object != "sub2api.key_billing" {
        bail!("Sub2API 计费响应的对象类型非法：{}", billing.object);
    }
    if billing.version != SUB2API_VERSION {
        bail!(
            "Sub2API 计费响应版本 {} 不受支持，只支持 {SUB2API_VERSION}",
            billing.version
        );
    }
    // 只接受 Key 级计费：站点级或用户级的数字回答不了"我这把 Key 多少倍"。
    // 现场把 Key 级写成 `token`，与早期 `key` 是同一层级。
    if billing.scope != "key" && billing.scope != "token" {
        bail!("Sub2API 计费范围不是 Key 级：{}", billing.scope);
    }

    let raw_multiplier = billing
        .effective()
        .context("Sub2API 计费响应缺少有效倍率字段")?;
    let multiplier = to_multiplier(raw_multiplier).context("Sub2API 计费响应中的有效倍率非法")?;
    let observed_at = billing.observed_unix()?;
    let peak = match billing.peak_multiplier {
        Some(raw) if !billing.peak_windows.is_empty() => {
            let value = to_multiplier(&raw).context("Sub2API 计费响应中的峰值倍率非法")?;
            Some(PeakSchedule::new(value, &billing.peak_windows)?)
        }
        _ => None,
    };

    Ok(Reading {
        multiplier,
        observed_at,
        peak,
        // Sub2API 是 Key 级计费，没有"我属于哪个分组"这一层。
        group: None,
        group_source: None,
    })
}

// ------------------------------------------------------------------ New API

/// New API 的分组倍率响应。
#[derive(Debug, Deserialize)]
struct NewApiGroups {
    success: bool,
    #[serde(default)]
    message: String,
    data: Option<std::collections::HashMap<String, serde_json::Value>>,
}

/// 调用 `GET /api/user/self/groups` 取倍率，并每次**自动识别这把 Key 所属的分组**。
///
/// 必须用分组接口而不是 `/api/pricing` 或 `/api/ratio_config`：后两者返回的是
/// 全站倍率表，回答不了"我这把 Key 属于哪一档"（§11.2）。
///
/// **分组自动解析顺序**（每次刷新都会重新核对，与 Sub2API 自动更新口径一致）：
///
/// 1. 这把 Key 自己在 New API 上绑定的分组（`/api/token/search`）；
/// 2. 用户的默认分组（`/api/user/self`）；
/// 3. 以上都问不出来，才退回"可用分组的最高档"保守估算。
///
/// New API 的 relay 计费按 **令牌分组** 走：令牌绑了分组时它覆盖用户默认分组；
/// 而分组接口返回的倍率矩阵是按 **用户分组** 算的。
pub async fn new_api(
    client: &UpstreamClient,
    base_url: &str,
    access_token: &str,
    user_id: &str,
    api_key: Option<&str>,
    allow_private: bool,
) -> Result<Reading> {
    let data = fetch_new_api_groups(client, base_url, access_token, user_id, allow_private).await?;

    // 自动问出这把 Key 实际落在哪一档。两步查询都是**尽力而为**——
    // 老版本 New API 可能没有这些路由，站点也可能限流；问不出来就降级，
    // 绝不让一次倍率刷新整体失败（拿不到准确档位 ≠ 拿不到倍率）。
    if let Some((name, source)) = resolve_new_api_group(
        client,
        base_url,
        access_token,
        user_id,
        api_key,
        allow_private,
    )
    .await
    {
        if let Some(Ok(multiplier)) = data.get(&name).map(group_ratio) {
            return Ok(reading(multiplier, &name, source));
        }
        tracing::warn!(
            group = name,
            "New API 上解析出的分组不在可用分组表里，退回按最高档保守估算"
        );
    }

    // 兜底：不知道自己在哪一档时，把成本估高才是安全方向。
    let (name, raw) = data
        .iter()
        .filter_map(|(name, raw)| group_ratio(raw).ok().map(|ratio| (ratio, name, raw)))
        .max_by_key(|(ratio, _, _)| *ratio)
        .map(|(_, name, raw)| (name.clone(), raw))
        .context("New API 返回的分组中没有一个带合法倍率")?;
    let multiplier = group_ratio(raw).context("New API 最高档分组的倍率非法")?;
    Ok(reading(multiplier, &name, GroupSource::HighestFallback))
}

fn reading(multiplier: Multiplier, group: &str, source: GroupSource) -> Reading {
    Reading {
        multiplier,
        observed_at: None,
        peak: None,
        group: Some(group.to_string()),
        group_source: Some(source),
    }
}

/// 问出这把 Key 实际生效的分组：先看令牌自己绑的分组，再看用户的默认分组。
///
/// 两个接口都要"访问令牌 + `New-Api-User`"这一对凭据。任何一步失败都只是
/// **这一次问不出来**，返回 `None` 让调用方走保守兜底，而不是让倍率刷新失败。
async fn resolve_new_api_group(
    client: &UpstreamClient,
    base_url: &str,
    access_token: &str,
    user_id: &str,
    api_key: Option<&str>,
    allow_private: bool,
) -> Option<(String, GroupSource)> {
    if let Some(key) = api_key.filter(|key| !key.trim().is_empty()) {
        match new_api_key_group(client, base_url, access_token, user_id, key, allow_private).await {
            Ok(TokenGroupLookup::Bound(group)) => {
                return Some((group, GroupSource::Token));
            }
            // 明确确认目标令牌未绑分组时，relay 才使用用户默认分组。
            Ok(TokenGroupLookup::Unbound) => {}
            // 没查到目标令牌或查询失败时，绝不回退到可能偏低的用户默认分组：
            // 退回最高档保守估算，避免把实际高倍率令牌误估成低倍率。
            Ok(TokenGroupLookup::Unknown) => {
                tracing::debug!("未在 New API 令牌列表中确认到该 Key，退回按最高档保守估算");
                return None;
            }
            Err(error) => {
                tracing::debug!(
                    %error,
                    "查不到 New API 令牌分组，退回按最高档保守估算"
                );
                return None;
            }
        }
    }
    match new_api_user_group(client, base_url, access_token, user_id, allow_private).await {
        Ok(Some(group)) if !group.trim().is_empty() => Some((group, GroupSource::User)),
        Ok(_) => None,
        Err(error) => {
            tracing::debug!(%error, "查不到 New API 用户分组，退回按最高档保守估算");
            None
        }
    }
}

/// 令牌查询的三态结果，严格区分"确认未绑定分组"与"未找到/查询未知"。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenGroupLookup {
    /// 目标令牌显式绑定了非空分组。
    Bound(String),
    /// 已在令牌列表中确认目标令牌存在，但其分组为空（此时由用户默认分组接管）。
    Unbound,
    /// 未能确认目标令牌是否存在（例如返回空列表）。
    Unknown,
}

/// 拉取并校验 `/api/user/self/groups` 的原始分组表。
async fn fetch_new_api_groups(
    client: &UpstreamClient,
    base_url: &str,
    access_token: &str,
    user_id: &str,
    allow_private: bool,
) -> Result<std::collections::HashMap<String, serde_json::Value>> {
    let url = probe_url(base_url, "api/user/self/groups")?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();

    let response = client
        .http_for(allow_private)
        .get(url)
        // New API 的访问令牌直接放在 Authorization 里，不带 Bearer 前缀。
        .header(reqwest::header::AUTHORIZATION, access_token)
        .header("New-Api-User", user_id)
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .context("New API 分组接口请求失败")?;
    let body = read_json_body(&endpoint, response).await?;
    let groups: NewApiGroups = serde_json::from_slice(&body).map_err(|error| {
        anyhow::Error::new(error)
            .context(NotThisApi)
            .context("New API 分组响应结构不符合预期")
    })?;

    if !groups.success {
        // 回了一张 success:false 的 JSON：这个站点确实有 New API 的接口，只是
        // 这次没通过鉴权、用户 ID 不对或瞬态异常。绝不标记为 NotThisApi，
        // 避免误触发永久错误退避直接跳到 5–30 分钟并提前耗尽宽限期。
        let reason = if groups.message.is_empty() {
            "未提供原因（通常是访问令牌过期或用户 ID 不匹配）".to_string()
        } else {
            groups.message.clone()
        };
        bail!("New API 分组接口返回失败：{reason}");
    }
    groups
        .data
        .filter(|data| !data.is_empty())
        .context("New API 分组接口没有返回任何可用分组")
}

/// 查这把 Key 在 New API 上**自己绑定的分组**（`GET /api/token/search?token=sk-...`）。
///
/// 这是 relay 计费真正用的分组：令牌绑了分组时它覆盖用户默认分组。返回 `None`
/// 表示令牌存在但没绑分组（正常状态），此时应由用户默认分组接管。
///
/// 为什么用 `search` 而不是列表接口：`GET /api/token/` 只支持分页，无法按 Key
/// 过滤，逐页翻找既慢又会在令牌多时漏掉。`search` 的 `token` 参数正是按 Key 值
/// 精确匹配（服务端自己会剥掉 `sk-` 前缀），且强制限定在本人名下。
///
/// 返回体里 Key 是**掩码**的，但服务端是用完整 Key 匹配的，掩码不影响我们读
/// `group` 字段——它始终是明文。
pub async fn new_api_key_group(
    client: &UpstreamClient,
    base_url: &str,
    access_token: &str,
    user_id: &str,
    api_key: &str,
    allow_private: bool,
) -> Result<TokenGroupLookup> {
    let mut url = probe_url(base_url, "api/token/search")?;
    url.query_pairs_mut().append_pair("token", api_key.trim());
    url_guard::assert_resolvable(&url, allow_private).await?;
    // 报错里**只带路径**，不带查询串：`?token=` 后面就是这把 Key 的明文，而
    // 这条错误会经 sanitize 落进 multiplier_snapshot.last_error 并显示在后台。
    // 脱敏不能当唯一防线——它对全角标点结尾的串判不出来（§23.4）。
    let endpoint = probe_url(base_url, "api/token/search")?.to_string();

    let response = new_api_get(client, url, access_token, user_id, allow_private).await?;
    let body = read_json_body(&endpoint, response).await?;
    let payload: NewApiEnvelope = serde_json::from_slice(&body)
        .map_err(|error| anyhow::Error::new(error).context("New API 令牌查询响应结构不符合预期"))?;
    if !payload.success {
        bail!(
            "New API 令牌查询失败：{}",
            payload.reason("访问令牌或用户 ID 可能不正确")
        );
    }

    // 分页信封里的 items；兼容直接把数组放在 data 上的老形状。
    let items = payload
        .data
        .as_ref()
        .and_then(|data| data.get("items"))
        .and_then(serde_json::Value::as_array)
        .or_else(|| payload.data.as_ref().and_then(serde_json::Value::as_array));
    let Some(items) = items else {
        bail!("New API 令牌查询响应里没有令牌列表");
    };

    // 服务端是按 Key 值精确匹配的，所以命中多条只可能是同名 Key 的极端情况；
    // 取第一条即可，并且**只认真正绑了分组的那条**，避免被空 group 抢先。
    let mut seen_without_group = false;
    for item in items {
        match item.get("group").and_then(serde_json::Value::as_str) {
            Some(group) if !group.trim().is_empty() => {
                return Ok(TokenGroupLookup::Bound(group.to_string()));
            }
            _ => seen_without_group = true,
        }
    }
    if seen_without_group {
        Ok(TokenGroupLookup::Unbound)
    } else {
        Ok(TokenGroupLookup::Unknown)
    }
}

/// 查用户的默认分组（`GET /api/user/self` 的 `data.group`）。
///
/// 令牌没绑分组时，relay 用的就是它。拿不到就返回 `None`，交给保守兜底。
pub async fn new_api_user_group(
    client: &UpstreamClient,
    base_url: &str,
    access_token: &str,
    user_id: &str,
    allow_private: bool,
) -> Result<Option<String>> {
    let url = probe_url(base_url, "api/user/self")?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();

    let response = new_api_get(client, url, access_token, user_id, allow_private).await?;
    let body = read_json_body(&endpoint, response).await?;
    let payload: NewApiEnvelope = serde_json::from_slice(&body)
        .map_err(|error| anyhow::Error::new(error).context("New API 用户信息响应结构不符合预期"))?;
    if !payload.success {
        bail!(
            "New API 用户信息查询失败：{}",
            payload.reason("访问令牌或用户 ID 可能不正确")
        );
    }
    Ok(payload
        .data
        .as_ref()
        .and_then(|data| data.get("group"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .filter(|group| !group.trim().is_empty()))
}

/// 发一次带 New API 双凭据的 GET。
///
/// New API 的访问令牌直接放在 `Authorization` 里，**不带 `Bearer` 前缀**；
/// `New-Api-User` 必须与令牌所属用户一致，否则上游直接 401。
async fn new_api_get(
    client: &UpstreamClient,
    url: reqwest::Url,
    access_token: &str,
    user_id: &str,
    allow_private: bool,
) -> Result<reqwest::Response> {
    client
        .http_for(allow_private)
        .get(url)
        .header(reqwest::header::AUTHORIZATION, access_token)
        .header("New-Api-User", user_id)
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        // 就地脱敏：reqwest 的错误文本里带完整 URL，而令牌查询的 URL 查询串里
        // 就是 Key 的明文。这里脱一次，调用方无论是落库、回后台还是写日志都不会
        // 泄漏——不能指望每个调用点都记得再过一遍（§23.4）。
        .map_err(|error| anyhow::anyhow!("{}", crate::security::redact::text(&error.to_string())))
        .context("New API 请求失败")
}

/// New API 统一的 `{success, message, data}` 信封。
#[derive(Debug, Deserialize)]
struct NewApiEnvelope {
    success: bool,
    #[serde(default)]
    message: String,
    #[serde(default)]
    data: Option<serde_json::Value>,
}

impl NewApiEnvelope {
    fn reason(&self, fallback: &str) -> String {
        if self.message.trim().is_empty() {
            fallback.to_string()
        } else {
            self.message.clone()
        }
    }
}

/// 分组条目既可能是 `{"ratio": 0.5, "desc": "..."}`，也可能直接是数字。
fn group_ratio(raw: &serde_json::Value) -> Result<Multiplier> {
    match raw.get("ratio") {
        Some(value) => to_multiplier(value),
        None => to_multiplier(raw),
    }
}

// --------------------------------------------------------- 按次价格目录拉取

/// 模型计费模式（供上游采集与下游 Sub2API 定价门控共用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PriceBillingMode {
    #[default]
    Unknown,
    Token,
    PerRequest,
    Image,
    Video,
}

impl PriceBillingMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "",
            Self::Token => "token",
            Self::PerRequest => "per_request",
            Self::Image => "image",
            Self::Video => "video",
        }
    }

    pub fn as_opt_str(self) -> Option<&'static str> {
        match self {
            Self::Unknown => None,
            other => Some(other.as_str()),
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "token" | "tokens" | "per_token" => Self::Token,
            "per_request" | "per_call" | "request" | "fixed" | "times" => Self::PerRequest,
            "image" | "images" => Self::Image,
            "video" | "per_second" => Self::Video,
            _ => Self::Unknown,
        }
    }

    pub fn is_per_call(self) -> bool {
        matches!(self, Self::PerRequest | Self::Image)
    }
}

/// 管理员手动设定的 Token 基准单价覆盖（每百万 Token，USD/MTok，未乘账号有效倍率）。
///
/// 任一字段非空时优先于自动拉取的上游对应字段；未填字段继续沿用上游自动报价。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct ManualTokenPrices {
    pub input_per_mtok: Option<Multiplier>,
    pub output_per_mtok: Option<Multiplier>,
    pub cache_read_per_mtok: Option<Multiplier>,
    pub cache_write_per_mtok: Option<Multiplier>,
}

impl ManualTokenPrices {
    pub fn is_empty(&self) -> bool {
        self.input_per_mtok.is_none()
            && self.output_per_mtok.is_none()
            && self.cache_read_per_mtok.is_none()
            && self.cache_write_per_mtok.is_none()
    }

    pub fn is_any_set(&self) -> bool {
        !self.is_empty()
    }
}

/// 手动 Token 基准单价的三态补丁（每个字段：`None` 保留原值，`Some(None)` 清空，`Some(Some(p))` 更新）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ManualTokenPricePatch {
    pub input_per_mtok: Option<Option<Multiplier>>,
    pub output_per_mtok: Option<Option<Multiplier>>,
    pub cache_read_per_mtok: Option<Option<Multiplier>>,
    pub cache_write_per_mtok: Option<Option<Multiplier>>,
}

impl ManualTokenPricePatch {
    pub fn apply_to(self, base: ManualTokenPrices) -> ManualTokenPrices {
        ManualTokenPrices {
            input_per_mtok: self.input_per_mtok.unwrap_or(base.input_per_mtok),
            output_per_mtok: self.output_per_mtok.unwrap_or(base.output_per_mtok),
            cache_read_per_mtok: self.cache_read_per_mtok.unwrap_or(base.cache_read_per_mtok),
            cache_write_per_mtok: self
                .cache_write_per_mtok
                .unwrap_or(base.cache_write_per_mtok),
        }
    }
}

/// 单个模型的基准价格快照（未乘账号或分组倍率）。
///
/// - `call_price`：按次/按张单价（定点 `10^6`）
/// - `call_price_tiers`：按次/按张分档基准单价（如 `"1k"` / `"2k"` / `"4k"` / `"standard"` / `"hd"`）
/// - `video_per_sec`：视频按秒默认基准单价（定点 `10^6`）
/// - `video_price_tiers`：视频分辨率分档按秒基准单价（如 `"480p"` / `"720p"` / `"1080p"` / `"4k"`）
/// - `*_per_mtok`：每百万 Token 单价（定点 `10^6`，对应 `$0.000001/MTok` 精度）
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ModelPriceQuote {
    pub billing_mode: PriceBillingMode,
    /// 币种代码（Token 模型为空或 `"USD"` 视为美元、`"CNY"` 按汇率折算；按次/图片/视频按中转站 1:1 比较）。
    pub currency: Option<String>,
    pub call_price: Option<Multiplier>,
    pub call_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    pub video_per_sec: Option<Multiplier>,
    pub video_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    pub input_per_mtok: Option<Multiplier>,
    pub output_per_mtok: Option<Multiplier>,
    pub cache_read_per_mtok: Option<Multiplier>,
    pub cache_write_per_mtok: Option<Multiplier>,
}

impl ModelPriceQuote {
    pub fn is_empty(&self) -> bool {
        self.billing_mode == PriceBillingMode::Unknown
            && self.call_price.is_none()
            && self.call_price_tiers.is_empty()
            && self.video_per_sec.is_none()
            && self.video_price_tiers.is_empty()
            && self.input_per_mtok.is_none()
            && self.output_per_mtok.is_none()
            && self.cache_read_per_mtok.is_none()
            && self.cache_write_per_mtok.is_none()
    }

    pub fn has_token_prices(&self) -> bool {
        self.input_per_mtok.is_some()
            || self.output_per_mtok.is_some()
            || self.cache_read_per_mtok.is_some()
            || self.cache_write_per_mtok.is_some()
    }

    pub fn has_any_call_price(&self) -> bool {
        self.call_price.is_some() || !self.call_price_tiers.is_empty()
    }

    pub fn has_any_video_price(&self) -> bool {
        self.video_per_sec.is_some() || !self.video_price_tiers.is_empty()
    }

    /// 按候选档位键顺序查找按次基准单价，未命中回退默认 `call_price`。
    pub fn call_price_for_candidates(
        &self,
        candidates: &[String],
    ) -> Option<(Option<&str>, Multiplier)> {
        for cand in candidates {
            let key = normalize_tier_label(cand);
            if !key.is_empty()
                && let Some((matched_key, price)) = self.call_price_tiers.get_key_value(&key)
            {
                return Some((Some(matched_key.as_str()), *price));
            }
        }
        self.call_price.map(|p| (None, p))
    }

    /// 按候选档位键顺序查找视频按秒基准单价，未命中回退默认 `video_per_sec`。
    pub fn video_price_for_candidates(
        &self,
        candidates: &[String],
    ) -> Option<(Option<&str>, Multiplier)> {
        for cand in candidates {
            let key = normalize_tier_label(cand);
            if !key.is_empty()
                && let Some((matched_key, price)) = self.video_price_tiers.get_key_value(&key)
            {
                return Some((Some(matched_key.as_str()), *price));
            }
        }
        self.video_per_sec.map(|p| (None, p))
    }

    pub fn normalized_currency(&self) -> &str {
        match self.currency.as_deref().map(str::trim) {
            Some(c) if !c.is_empty() => c,
            _ => "USD",
        }
    }
}

/// 规范化档位标签：去空白并转小写，对常见分辨率/档位别名保持统一键值。
pub(crate) fn normalize_tier_label(raw: &str) -> String {
    let trimmed = raw.trim().to_ascii_lowercase();
    match trimmed.as_str() {
        "price_1k" | "image_price_1k" | "1k" => "1k".to_string(),
        "price_1.5k" | "image_price_1.5k" | "1.5k" => "1.5k".to_string(),
        "price_2k" | "image_price_2k" | "2k" => "2k".to_string(),
        "price_4k" | "image_price_4k" | "4k" => "4k".to_string(),
        "480" | "480p" => "480p".to_string(),
        "720" | "720p" => "720p".to_string(),
        "1080" | "1080p" => "1080p".to_string(),
        "1440" | "1440p" => "2k".to_string(),
        "2160" | "2160p" => "4k".to_string(),
        "std" => "standard".to_string(),
        "text-to-audio" | "reference-to-audio" => "audio_generation".to_string(),
        "视频重配音" | "视频重配音/分" => "video_dubbing".to_string(),
        "翻译配音" | "翻译配音/分" | "翻译配音/分/语种" | "视频翻译配音" => {
            "video_translation_dubbing".to_string()
        }
        "音频分轨" | "音频分轨/分" => "audio_separation".to_string(),
        _ => trimmed,
    }
}

/// 解析 `WxH` 像素尺寸（如 `1024x1024`、`2048*1152`），返回 `(width, height)`。
fn parse_dimensions(raw: &str) -> Option<(u32, u32)> {
    let lower = raw.trim().to_ascii_lowercase();
    let (w, h) = lower.split_once('x').or_else(|| lower.split_once('*'))?;
    let w: u32 = w.trim().parse().ok()?;
    let h: u32 = h.trim().parse().ok()?;
    (w > 0 && h > 0).then_some((w, h))
}

/// 将图片尺寸或标签映射为通用分辨率档位（`"1k"` / `"1.5k"` / `"2k"` / `"4k"`）。
pub(crate) fn size_to_image_tier(size: &str) -> Option<&'static str> {
    let lower = size.trim().to_ascii_lowercase();
    if matches!(lower.as_str(), "1k" | "1.5k" | "2k" | "4k") {
        return match lower.as_str() {
            "1k" => Some("1k"),
            "1.5k" => Some("1.5k"),
            "2k" => Some("2k"),
            _ => Some("4k"),
        };
    }
    let (w, h) = parse_dimensions(&lower)?;
    let max_side = w.max(h);
    if max_side <= 1792 {
        Some("1k")
    } else if max_side <= 2560 {
        Some("2k")
    } else {
        Some("4k")
    }
}

/// 将视频分辨率或 `WxH` 尺寸映射为通用档位（`"480p"` / `"720p"` / `"1080p"` / `"2k"` / `"4k"`）。
pub(crate) fn size_to_video_tier(raw: &str) -> Option<&'static str> {
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "480" | "480p" => return Some("480p"),
        "720" | "720p" => return Some("720p"),
        "1080" | "1080p" => return Some("1080p"),
        "1440" | "1440p" | "2k" => return Some("2k"),
        "2160" | "2160p" | "4k" => return Some("4k"),
        _ => {}
    }
    let (w, h) = parse_dimensions(&lower)?;
    let short_side = w.min(h);
    if short_side <= 540 {
        Some("480p")
    } else if short_side <= 800 {
        Some("720p")
    } else if short_side <= 1200 {
        Some("1080p")
    } else if short_side <= 1600 {
        Some("2k")
    } else {
        Some("4k")
    }
}

/// 将分档单价表序列化为 JSON 字符串（空表返回 `None`）。
pub(crate) fn serialize_price_tiers(
    tiers: &std::collections::BTreeMap<String, Multiplier>,
) -> Option<String> {
    if tiers.is_empty() {
        return None;
    }
    let map: std::collections::BTreeMap<&str, i64> =
        tiers.iter().map(|(k, v)| (k.as_str(), v.raw())).collect();
    serde_json::to_string(&map).ok()
}

/// 从 JSON 文本反序列化分档单价表（兼容定点整数 `raw` 与十进制字符串/浮点；损坏文本容错返回空表）。
pub(crate) fn parse_price_tiers_json(
    raw: Option<&str>,
) -> std::collections::BTreeMap<String, Multiplier> {
    let mut out = std::collections::BTreeMap::new();
    let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return out;
    };
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(text) else {
        return out;
    };
    for (k, v) in map {
        let key = normalize_tier_label(&k);
        if key.is_empty() {
            continue;
        }
        let price = match &v {
            serde_json::Value::Number(n) => n
                .as_i64()
                .filter(|r| (0..=MAX_CALL_PRICE_UNITS * crate::domain::fixed::SCALE).contains(r))
                .map(Multiplier::from_raw),
            _ => parse_json_price(&v),
        };
        if let Some(p) = price {
            out.insert(key, p);
        }
    }
    out
}

/// 上游站点级模型按次定价目录（New API `/api/pricing`、`/api/ratio_config`
/// 或 Sub2API `/api/v1/model-plaza`）。
///
/// 区分三种状态：
/// - `lookup(m) == Some(Some(p))`：明确为按次计费，基准单价为 `p`（尚未乘账号有效倍率）；
/// - `lookup(m) == Some(None)`：明确在定价表中按倍率/Token 计费，不是按次模型；
/// - `lookup(m) == None`：该模型未出现在站点定价表中。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PricingCatalog {
    exact: std::collections::HashMap<String, (Option<Multiplier>, Option<ModelPriceQuote>)>,
    prefixes: Vec<(String, Option<Multiplier>, Option<ModelPriceQuote>)>,
    /// 该目录是否来自权威或已确认归属的分组匹配（而非模型重叠/多组推测回退）。
    group_confirmed: bool,
}

impl Default for PricingCatalog {
    fn default() -> Self {
        Self {
            exact: std::collections::HashMap::new(),
            prefixes: Vec::new(),
            group_confirmed: true,
        }
    }
}

impl PricingCatalog {
    pub(crate) fn set_group_confirmed(&mut self, confirmed: bool) {
        self.group_confirmed = confirmed;
    }

    pub(crate) fn is_group_confirmed(&self) -> bool {
        self.group_confirmed
    }

    pub fn insert_rule(&mut self, raw_name: &str, call_price: Option<Multiplier>) {
        self.insert_rule_with_quote(raw_name, call_price, None);
    }

    pub fn insert_rule_with_quote(
        &mut self,
        raw_name: &str,
        call_price: Option<Multiplier>,
        quote: Option<ModelPriceQuote>,
    ) {
        let name = raw_name.trim();
        if name.is_empty() {
            return;
        }
        let cleaned_quote = quote.filter(|q| !q.is_empty());
        if name != "*"
            && let Some(prefix) = name.strip_suffix('*')
            && !prefix.is_empty()
        {
            if let Some((_, existing_price, existing_quote)) =
                self.prefixes.iter_mut().find(|(p, _, _)| p == prefix)
            {
                *existing_price = call_price;
                *existing_quote = cleaned_quote;
            } else {
                self.prefixes
                    .push((prefix.to_string(), call_price, cleaned_quote));
                self.prefixes
                    .sort_by_key(|(left, _, _)| std::cmp::Reverse(left.len()));
            }
            return;
        }
        self.exact
            .insert(name.to_string(), (call_price, cleaned_quote));
    }

    pub fn lookup(&self, model: &str) -> Option<Option<Multiplier>> {
        if let Some((price, _)) = self.exact.get(model) {
            return Some(*price);
        }
        for (prefix, price, _) in &self.prefixes {
            if model.starts_with(prefix.as_str()) {
                return Some(*price);
            }
        }
        None
    }

    pub fn lookup_quote(&self, model: &str) -> Option<&ModelPriceQuote> {
        if let Some((_, quote)) = self.exact.get(model) {
            return quote.as_ref();
        }
        for (prefix, _, quote) in &self.prefixes {
            if model.starts_with(prefix.as_str()) {
                return quote.as_ref();
            }
        }
        None
    }

    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.prefixes.is_empty()
    }

    pub fn per_call_count(&self) -> usize {
        self.exact.values().filter(|(v, _)| v.is_some()).count()
            + self.prefixes.iter().filter(|(_, v, _)| v.is_some()).count()
    }

    pub fn token_quote_count(&self) -> usize {
        self.exact
            .values()
            .filter(|(_, q)| {
                q.as_ref()
                    .is_some_and(|q| q.billing_mode == PriceBillingMode::Token)
            })
            .count()
            + self
                .prefixes
                .iter()
                .filter(|(_, _, q)| {
                    q.as_ref()
                        .is_some_and(|q| q.billing_mode == PriceBillingMode::Token)
                })
                .count()
    }
}

/// 拉取 New API 站点的模型按次价格目录：优先 `GET /api/pricing`（支持经典 `quota_type=1`
/// 与 New API v1.0 `tiered_expr` `fixed(...)`），404/405/非此接口时回退 `GET /api/ratio_config`。
///
/// 鉴权策略兼容公开站点与开启了登录鉴权的站点（如 New API `v1.0.0-rc.49`）：
/// 1. 若提供了 `(access_token, user_id)`，先发原生 `Authorization: <token>` + `New-Api-User`，
///    401/403 或 `success:false` 时再试 `Authorization: Bearer <token>` + `New-Api-User`，
///    仍被拒时尝试无鉴权公开请求；
/// 2. 若未提供管理凭据，先试无鉴权公开请求，被拒且提供了 `api_key` 时再试 `Bearer <api_key>`。
pub async fn new_api_pricing(
    client: &UpstreamClient,
    base_url: &str,
    credentials: Option<(&str, &str)>,
    api_key: Option<&str>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    match verdict(
        fetch_new_api_pricing_endpoint(client, base_url, credentials, api_key, allow_private).await,
    ) {
        Verdict::Ok(catalog) => Ok(catalog),
        Verdict::NoMatch => {
            fetch_new_api_ratio_config(client, base_url, credentials, api_key, allow_private).await
        }
        Verdict::Inconclusive(error) => Err(error),
    }
}

#[derive(Clone, Copy)]
enum PricingAuth<'a> {
    RawToken(&'a str, &'a str),
    BearerToken(&'a str, &'a str),
    Anonymous,
    ApiKey(&'a str),
}

async fn send_pricing_get(
    client: &UpstreamClient,
    url: reqwest::Url,
    auth: PricingAuth<'_>,
    allow_private: bool,
) -> Result<reqwest::Response> {
    let mut req = client
        .http_for(allow_private)
        .get(url)
        .timeout(PROBE_TIMEOUT);
    req = match auth {
        PricingAuth::RawToken(token, user_id) => req
            .header(reqwest::header::AUTHORIZATION, token)
            .header("New-Api-User", user_id),
        PricingAuth::BearerToken(token, user_id) => {
            req.bearer_auth(token).header("New-Api-User", user_id)
        }
        PricingAuth::Anonymous => req,
        PricingAuth::ApiKey(key) => req.bearer_auth(key),
    };
    req.send()
        .await
        .map_err(|error| anyhow::anyhow!("{}", crate::security::redact::text(&error.to_string())))
        .context("New API 定价接口请求失败")
}

fn build_pricing_auth_plan<'a>(
    credentials: Option<(&'a str, &'a str)>,
    api_key: Option<&'a str>,
) -> Vec<PricingAuth<'a>> {
    let mut plan = Vec::with_capacity(4);
    if let Some((token, user_id)) = credentials
        && !token.trim().is_empty()
    {
        let trimmed = token.trim();
        if let Some(stripped) = trimmed.strip_prefix("Bearer ").map(str::trim) {
            if !stripped.is_empty() {
                plan.push(PricingAuth::BearerToken(stripped, user_id));
                plan.push(PricingAuth::RawToken(stripped, user_id));
            }
        } else {
            plan.push(PricingAuth::RawToken(trimmed, user_id));
            plan.push(PricingAuth::BearerToken(trimmed, user_id));
        }
        plan.push(PricingAuth::Anonymous);
    } else {
        plan.push(PricingAuth::Anonymous);
        if let Some(key) = api_key.map(str::trim).filter(|k| !k.is_empty()) {
            plan.push(PricingAuth::ApiKey(key));
        }
    }
    plan
}

pub(crate) fn is_auth_error(error: &anyhow::Error) -> bool {
    let status = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<HttpStatus>())
        .map(|s| s.0);
    if matches!(status, Some(401 | 403)) {
        return true;
    }
    let text = format!("{error:#}").to_ascii_lowercase();
    text.contains("unauthorized")
        || text.contains("无权")
        || text.contains("未登录")
        || text.contains("token")
        || text.contains("令牌")
}

async fn fetch_new_api_pricing_endpoint(
    client: &UpstreamClient,
    base_url: &str,
    credentials: Option<(&str, &str)>,
    api_key: Option<&str>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let primary_res =
        fetch_new_api_pricing_single_url(client, base_url, credentials, api_key, allow_private)
            .await;
    match primary_res {
        Ok(catalog) => Ok(catalog),
        Err(primary_err) => {
            // 安全边界：当推理子域（如 api.example.top）的 /api/pricing 返回 404/405/非 JSON 时，
            // 仅以匿名方式尝试主域公开定价（如 example.top/api/pricing），绝不向派生主域发送任何令牌或 Key。
            let fallbackable = is_not_found_error(&primary_err)
                || primary_err.chain().any(|c| {
                    c.is::<NotThisApi>()
                        || c.downcast_ref::<crate::upstream::UpstreamError>()
                            .is_some_and(|e| {
                                matches!(e, crate::upstream::UpstreamError::NotJson(_))
                            })
                });
            if fallbackable && let Some(apex_origin) = derive_apex_origin(base_url) {
                let primary_url = probe_url(base_url, "api/pricing").ok();
                let apex_url = probe_url(&apex_origin, "api/pricing").ok();
                if let (Some(p_url), Some(a_url)) = (primary_url, apex_url)
                    && !a_url.as_str().eq_ignore_ascii_case(p_url.as_str())
                    && let Ok(catalog) = fetch_new_api_pricing_single_url(
                        client,
                        &apex_origin,
                        None,
                        None,
                        allow_private,
                    )
                    .await
                {
                    return Ok(catalog);
                }
            }
            Err(primary_err)
        }
    }
}

async fn fetch_new_api_pricing_single_url(
    client: &UpstreamClient,
    base_url: &str,
    credentials: Option<(&str, &str)>,
    api_key: Option<&str>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let url = probe_url(base_url, "api/pricing")?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();
    let plan = build_pricing_auth_plan(credentials, api_key);
    let mut last_error = None;

    for (idx, auth) in plan.iter().copied().enumerate() {
        let response = send_pricing_get(client, url.clone(), auth, allow_private).await?;
        let body = match read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await {
            Ok(body) => body,
            Err(err) => {
                let retryable_auth = is_auth_error(&err) && idx + 1 < plan.len();
                if retryable_auth {
                    last_error = Some(err);
                    continue;
                }
                return Err(err);
            }
        };
        match parse_new_api_pricing_body(&body) {
            Ok(catalog) => return Ok(catalog),
            Err(err) => {
                let retryable_auth = is_auth_error(&err) && idx + 1 < plan.len();
                if retryable_auth {
                    last_error = Some(err);
                    continue;
                }
                return Err(err);
            }
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("New API 定价接口请求失败")))
}

pub(crate) fn is_not_found_error(error: &anyhow::Error) -> bool {
    let status = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<HttpStatus>())
        .map(|s| s.0);
    matches!(status, Some(404 | 405))
}

async fn fetch_new_api_ratio_config(
    client: &UpstreamClient,
    base_url: &str,
    credentials: Option<(&str, &str)>,
    api_key: Option<&str>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let url = probe_url(base_url, "api/ratio_config")?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();
    let plan = build_pricing_auth_plan(credentials, api_key);
    let mut last_error = None;

    for (idx, auth) in plan.iter().copied().enumerate() {
        let response = send_pricing_get(client, url.clone(), auth, allow_private).await?;
        let body = match read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await {
            Ok(body) => body,
            Err(err) => {
                if is_auth_error(&err) && idx + 1 < plan.len() {
                    last_error = Some(err);
                    continue;
                }
                return Err(err);
            }
        };
        match parse_new_api_ratio_config_body(&body) {
            Ok(catalog) => return Ok(catalog),
            Err(err) => {
                if is_auth_error(&err) && idx + 1 < plan.len() {
                    last_error = Some(err);
                    continue;
                }
                return Err(err);
            }
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("New API ratio_config 接口请求失败")))
}

/// 解析 New API `/api/pricing` 响应体。
pub(crate) fn parse_new_api_pricing_body(body: &[u8]) -> Result<PricingCatalog> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|error| {
        anyhow::Error::new(error)
            .context(NotThisApi)
            .context("New API /api/pricing 响应不是合法 JSON")
    })?;
    if let Some(false) = value.get("success").and_then(serde_json::Value::as_bool) {
        let message = value
            .get("message")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                value
                    .get("code")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("上游拒绝访问 /api/pricing");
        bail!("New API /api/pricing 返回失败：{message}");
    }
    let items = value
        .get("data")
        .and_then(serde_json::Value::as_array)
        .or_else(|| {
            value
                .get("data")
                .and_then(|d| d.get("items").or_else(|| d.get("pricing")))
                .and_then(serde_json::Value::as_array)
        })
        .ok_or_else(|| {
            anyhow::Error::new(NotThisApi).context("New API /api/pricing 缺少 data 数组")
        })?;

    let mut catalog = PricingCatalog::default();
    for item in items {
        let Some(name) = item
            .get("model_name")
            .or_else(|| item.get("model"))
            .or_else(|| item.get("id"))
            .and_then(serde_json::Value::as_str)
        else {
            continue;
        };
        let call_price = extract_new_api_item_call_price(item);
        let quote = extract_new_api_item_quote(item, call_price);
        catalog.insert_rule_with_quote(name, call_price, quote);
    }
    Ok(catalog)
}

/// 解析老版 One-API / New API `/api/ratio_config` 响应体（`data.model_price` + `data.model_ratio`）。
pub(crate) fn parse_new_api_ratio_config_body(body: &[u8]) -> Result<PricingCatalog> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|error| {
        anyhow::Error::new(error)
            .context(NotThisApi)
            .context("New API /api/ratio_config 响应不是合法 JSON")
    })?;
    if let Some(false) = value.get("success").and_then(serde_json::Value::as_bool) {
        let message = value
            .get("message")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("上游拒绝访问 /api/ratio_config");
        bail!("New API /api/ratio_config 返回失败：{message}");
    }
    let data = value
        .get("data")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            anyhow::Error::new(NotThisApi).context("New API /api/ratio_config 缺少 data 对象")
        })?;
    let model_price = data
        .get("model_price")
        .or_else(|| data.get("ModelPrice"))
        .and_then(serde_json::Value::as_object);
    let model_ratio = data
        .get("model_ratio")
        .or_else(|| data.get("ModelRatio"))
        .and_then(serde_json::Value::as_object);
    if model_price.is_none() && model_ratio.is_none() {
        return Err(anyhow::Error::new(NotThisApi)
            .context("New API /api/ratio_config 不含 model_price 或 model_ratio"));
    }

    let mut catalog = PricingCatalog::default();
    if let Some(ratios) = model_ratio {
        let comp_ratios = data
            .get("completion_ratio")
            .or_else(|| data.get("CompletionRatio"))
            .and_then(serde_json::Value::as_object);
        let cache_ratios = data
            .get("cache_ratio")
            .or_else(|| data.get("CacheRatio"))
            .and_then(serde_json::Value::as_object);
        let two = Multiplier::from_raw(2 * crate::domain::fixed::SCALE);
        for (name, raw_ratio) in ratios {
            let quote = parse_json_price(raw_ratio)
                .filter(|r| *r > Multiplier::ZERO)
                .map(|r| {
                    let input = r.mul_ceil(two);
                    let output = comp_ratios
                        .and_then(|m| m.get(name))
                        .and_then(parse_json_price)
                        .filter(|c| *c > Multiplier::ZERO)
                        .map(|c| input.mul_ceil(c));
                    let cache_read = cache_ratios
                        .and_then(|m| m.get(name))
                        .and_then(parse_json_price)
                        .map(|c| input.mul_ceil(c));
                    ModelPriceQuote {
                        billing_mode: PriceBillingMode::Token,
                        currency: None,
                        call_price: None,
                        input_per_mtok: Some(input),
                        output_per_mtok: output,
                        cache_read_per_mtok: cache_read,
                        cache_write_per_mtok: None,
                        ..Default::default()
                    }
                });
            catalog.insert_rule_with_quote(name, None, quote);
        }
    }
    // New API relay 优先查 `model_price`，命中即按次计费，因此后写入覆盖同名 `model_ratio`。
    if let Some(prices) = model_price {
        for (name, raw) in prices {
            if let Some(price) = parse_json_price(raw) {
                let quote = ModelPriceQuote {
                    billing_mode: PriceBillingMode::PerRequest,
                    currency: None,
                    call_price: Some(price),
                    ..Default::default()
                };
                catalog.insert_rule_with_quote(name, Some(price), Some(quote));
            }
        }
    }
    Ok(catalog)
}

/// 从 Sub2API `/v1/sub2api/billing` 顺带提取 Key 所属分组线索（最佳努力，供模型广场消歧）。
#[derive(Debug, Default, Clone)]
pub struct Sub2ApiBillingHint {
    pub group_id: Option<i64>,
    pub group_name: Option<String>,
    pub rate_multiplier: Option<Multiplier>,
}

#[derive(Debug, Deserialize)]
struct Sub2ApiKeyInfoGroup {
    #[serde(default)]
    id: Option<i64>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    primary: bool,
}

#[derive(Debug, Deserialize)]
struct Sub2ApiKeyInfoResponse {
    #[serde(default)]
    groups: Vec<Sub2ApiKeyInfoGroup>,
}

/// 最佳努力探测 Sub2API `GET /v1/sub2api/key` 获取 Key 绑定的精准 `group_id` 与 `group_name`。
async fn sub2api_key_group_hint(
    client: &UpstreamClient,
    base_url: &str,
    api_key: &str,
    allow_private: bool,
) -> Option<(Option<i64>, Option<String>)> {
    let url = probe_url(base_url, "v1/sub2api/key").ok()?;
    url_guard::assert_resolvable(&url, allow_private)
        .await
        .ok()?;
    let endpoint = url.to_string();
    let response = client
        .http_for(allow_private)
        .get(url)
        .bearer_auth(api_key)
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .ok()?;
    let body = read_json_body(&endpoint, response).await.ok()?;
    let info: Sub2ApiKeyInfoResponse = serde_json::from_slice(&body).ok()?;
    let target = info
        .groups
        .iter()
        .find(|g| g.primary)
        .or_else(|| (info.groups.len() == 1).then(|| &info.groups[0]))?;
    let name = target
        .name
        .as_deref()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if target.id.is_none() && name.is_none() {
        return None;
    }
    Some((target.id, name))
}

pub async fn sub2api_billing_hint(
    client: &UpstreamClient,
    base_url: &str,
    api_key: &str,
    allow_private: bool,
) -> Option<Sub2ApiBillingHint> {
    let mut group_id = None;
    let mut group_name = None;
    let mut rate_multiplier = None;

    if let Ok(url) = probe_url(base_url, "v1/sub2api/billing")
        && url_guard::assert_resolvable(&url, allow_private)
            .await
            .is_ok()
    {
        let endpoint = url.to_string();
        if let Ok(response) = client
            .http_for(allow_private)
            .get(url)
            .bearer_auth(api_key)
            .timeout(PROBE_TIMEOUT)
            .send()
            .await
            && let Ok(body) = read_json_body(&endpoint, response).await
            && let Ok(billing) = serde_json::from_slice::<Sub2ApiBilling>(&body)
        {
            group_id = billing
                .group_id
                .or_else(|| billing.group.as_ref().and_then(|g| g.id));
            group_name = billing
                .group_name
                .as_deref()
                .or_else(|| billing.group.as_ref().and_then(|g| g.name.as_deref()))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            rate_multiplier = billing
                .group_rate_multiplier
                .as_ref()
                .or_else(|| billing.effective())
                .and_then(parse_json_price);
        }
    }

    // 标准 Sub2API 的 `/v1/sub2api/billing` 不携带分组 ID/名称；补查 `/v1/sub2api/key` 锁定精准分组。
    if (group_id.is_none() || group_name.is_none())
        && let Some((key_gid, key_gname)) =
            sub2api_key_group_hint(client, base_url, api_key, allow_private).await
    {
        if group_id.is_none() {
            group_id = key_gid;
        }
        if group_name.is_none() {
            group_name = key_gname;
        }
    }

    if group_id.is_none() && group_name.is_none() && rate_multiplier.is_none() {
        return None;
    }
    Some(Sub2ApiBillingHint {
        group_id,
        group_name,
        rate_multiplier,
    })
}

/// 匹配 Sub2API 公开模型广场分组时使用的账号线索。
#[derive(Debug, Default, Clone)]
pub struct Sub2ApiPlazaHint<'a> {
    pub rate_hint: Option<Multiplier>,
    pub group_id: Option<i64>,
    pub group_name: Option<&'a str>,
    pub account_name: Option<&'a str>,
    pub account_models: &'a [String],
}

/// 由子域 `base_url` 推导主域 origin（例如 `https://vip.example.com` → `https://example.com`）。
///
/// 跳过 IP 字面量、少于 3 段标签的域名、`nip.io` / `sslip.io` 与常见多级公共后缀的根域。
pub(crate) fn derive_apex_origin(base_url: &str) -> Option<String> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let url = reqwest::Url::parse(trimmed).ok()?;
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let raw_host = url.host_str()?.trim_end_matches('.');
    let host_unbracketed = raw_host.trim_start_matches('[').trim_end_matches(']');
    if host_unbracketed.is_empty() || host_unbracketed.parse::<std::net::IpAddr>().is_ok() {
        return None;
    }
    let lower = host_unbracketed.to_ascii_lowercase();
    let labels: Vec<&str> = lower.split('.').filter(|s| !s.is_empty()).collect();
    if labels.len() < 3 {
        return None;
    }
    let tail2 = format!("{}.{}", labels[labels.len() - 2], labels[labels.len() - 1]);
    if matches!(tail2.as_str(), "nip.io" | "sslip.io") {
        return None;
    }
    let is_multi_suffix = matches!(
        tail2.as_str(),
        "co.uk"
            | "org.uk"
            | "com.cn"
            | "net.cn"
            | "org.cn"
            | "gov.cn"
            | "edu.cn"
            | "com.hk"
            | "com.tw"
            | "co.jp"
    );
    let apex = if is_multi_suffix {
        if labels.len() <= 3 {
            return None;
        }
        format!(
            "{}.{}.{}",
            labels[labels.len() - 3],
            labels[labels.len() - 2],
            labels[labels.len() - 1]
        )
    } else {
        tail2
    };
    let port_part = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    Some(format!("{scheme}://{apex}{port_part}"))
}

/// 由子域 `base_url` 推导主域公开模型广场 URL（例如 `https://vip.example.com` → `https://example.com/api/v1/model-plaza`）。
pub(crate) fn derive_apex_plaza_url(base_url: &str) -> Option<reqwest::Url> {
    let origin = derive_apex_origin(base_url)?;
    reqwest::Url::parse(&format!("{origin}/api/v1/model-plaza")).ok()
}

/// Sub2API 模型广场/账单测试探测统计（供管理台「测试连接」反馈分组/模型/按次模型数量及数据来源）。
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct Sub2ApiPlazaProbeStats {
    pub groups: usize,
    pub models: usize,
    pub per_call_models: usize,
    /// 数据来源：`"model_plaza"` 或 `"usage_fallback"`（站点关闭模型广场时从账单流水反推）。
    pub source: &'static str,
}

impl Default for Sub2ApiPlazaProbeStats {
    fn default() -> Self {
        Self {
            groups: 0,
            models: 0,
            per_call_models: 0,
            source: "model_plaza",
        }
    }
}

/// 从 Sub2API `/api/v1/settings/public` 自动发现关联推理域名（`api_base_url` + `custom_endpoints[].endpoint`）。
///
/// 匿名、尽力而为、受 SSRF 校验保护；失败时静默返回空列表，不阻塞站点保存或测试。
pub async fn fetch_sub2api_public_aliases(
    client: &UpstreamClient,
    site_base_url: &str,
    allow_private: bool,
) -> Vec<String> {
    let Ok(url) = site_endpoint_url(site_base_url, "api/v1/settings/public") else {
        return Vec::new();
    };
    if url_guard::assert_resolvable(&url, allow_private)
        .await
        .is_err()
    {
        return Vec::new();
    }
    let endpoint = url.to_string();
    let Ok(response) = client
        .http_for(allow_private)
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
    else {
        return Vec::new();
    };
    let Ok(body) = read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await else {
        return Vec::new();
    };
    parse_sub2api_public_aliases(&body, site_base_url)
}

pub(crate) fn parse_sub2api_public_aliases(body: &[u8], site_base_url: &str) -> Vec<String> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Vec::new();
    };
    let data = value.get("data").unwrap_or(&value);
    let mut raw_urls = Vec::new();
    if let Some(api_base) = data.get("api_base_url").and_then(serde_json::Value::as_str) {
        raw_urls.push(api_base.to_string());
    }
    if let Some(endpoints) = data
        .get("custom_endpoints")
        .and_then(serde_json::Value::as_array)
    {
        for item in endpoints {
            if let Some(ep) = item
                .get("endpoint")
                .or_else(|| item.get("url"))
                .and_then(serde_json::Value::as_str)
            {
                raw_urls.push(ep.to_string());
            }
        }
    }
    let valid: Vec<String> = raw_urls
        .into_iter()
        .filter(|raw| {
            let trimmed = raw.trim();
            // 与备份恢复端 `validate_restorable` 保持完全一致的准入规则（拒绝含内嵌凭据/非法协议等 URL）。
            !trimmed.is_empty()
                && matches!(
                    url_guard::validate_base_url(trimmed),
                    Ok(_) | Err(url_guard::UrlGuardError::BlockedAddress(_))
                )
        })
        .collect();
    crate::storage::config::normalize_sub2api_aliases(site_base_url, &valid)
}

/// 携带用户会话 JWT（或个人静态接口密钥 `uak_`）从 Sub2API `GET /api/v1/usage` 反推已结算 Token 模型的真实基础单价。
///
/// 用于关闭了 `/api/v1/model-plaza`（返回 404）的 Sub2API 站点。
/// 最多拉取 3 页（每页 100 条），仅在不足一页或已达总条数时提前结束，确保不漏掉后页同分组/更大 Token 的优选样本。
pub async fn sub2api_usage_prices_with_bearer(
    client: &UpstreamClient,
    site_base_url: &str,
    bearer_token: &str,
    hint: &Sub2ApiPlazaHint<'_>,
    allow_private: bool,
) -> Result<(PricingCatalog, usize)> {
    const MAX_PAGES: usize = 3;
    const PAGE_SIZE: usize = 100;

    let mut all_items: Vec<serde_json::Value> = Vec::new();
    for page in 1..=MAX_PAGES {
        let mut url = site_endpoint_url(site_base_url, "api/v1/usage")?;
        url.query_pairs_mut()
            .append_pair("page", &page.to_string())
            .append_pair("page_size", &PAGE_SIZE.to_string());
        crate::multiplier::sub2api_session::validate_site_transport(&url, Some(allow_private))?;
        url_guard::assert_resolvable(&url, allow_private).await?;
        let endpoint = url.to_string();
        let response = client
            .http_for(allow_private)
            .get(url)
            .header(reqwest::header::ACCEPT, "application/json")
            .bearer_auth(bearer_token.trim())
            .timeout(PROBE_TIMEOUT)
            .send()
            .await
            .map_err(|error| {
                anyhow::anyhow!("{}", crate::security::redact::text(&error.to_string()))
            })
            .context("Sub2API 账单流水接口请求失败")?;
        let body = read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await?;
        let value: serde_json::Value =
            serde_json::from_slice(&body).context("Sub2API /api/v1/usage 响应不是合法 JSON")?;
        if let Some(code) = value.get("code") {
            let ok = code.as_i64() == Some(0) || code.as_str() == Some("0");
            if !ok {
                let msg = value
                    .get("message")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("上游拒绝访问账单流水");
                bail!("Sub2API /api/v1/usage 返回业务错误：{msg}");
            }
        }
        let data = value.get("data").unwrap_or(&value);
        let items = data
            .get("items")
            .or_else(|| data.get("logs"))
            .or_else(|| data.get("records"))
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| anyhow::anyhow!("Sub2API /api/v1/usage 缺少 items 数组"))?;
        let fetched = items.len();
        all_items.extend(items.iter().cloned());
        let total = data
            .get("total")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0) as usize;
        if fetched < PAGE_SIZE || (total > 0 && page * PAGE_SIZE >= total) {
            break;
        }
    }

    let catalog = parse_sub2api_usage_items(&all_items, hint);
    let model_count = catalog.exact.len();
    Ok((catalog, model_count))
}

/// 从 Sub2API `/api/v1/usage` 流水条目反推每个模型的四维 Token 基础单价（USD/MTok，未乘倍率）。
pub(crate) fn parse_sub2api_usage_items(
    items: &[serde_json::Value],
    hint: &Sub2ApiPlazaHint<'_>,
) -> PricingCatalog {
    #[derive(Clone, Copy)]
    struct DimObs {
        group_matched: bool,
        tokens: u64,
        price_per_mtok: f64,
    }
    #[derive(Default)]
    struct ModelObs {
        original_name: String,
        input: Option<DimObs>,
        output: Option<DimObs>,
        cache_read: Option<DimObs>,
        cache_write: Option<DimObs>,
    }

    fn record_dim(slot: &mut Option<DimObs>, cand: DimObs) {
        let replace = match slot {
            None => true,
            Some(prev) => {
                (cand.group_matched && !prev.group_matched)
                    || (cand.group_matched == prev.group_matched && cand.tokens > prev.tokens)
            }
        };
        if replace {
            *slot = Some(cand);
        }
    }

    fn snap_mtok_price(per_mtok: f64) -> Option<Multiplier> {
        if !per_mtok.is_finite() || per_mtok <= 0.0 || per_mtok > 10_000.0 {
            return None;
        }
        // 若接近 4 位小数（如 2.9999998 -> 3.0，0.1250001 -> 0.125，3.7499999 -> 3.75），吸附到干净价；
        // 否则按微单位向上取整，保守不低估成本。
        let rounded_4 = (per_mtok * 10_000.0).round() / 10_000.0;
        let chosen = if rounded_4 > 0.0 && ((per_mtok - rounded_4).abs() / rounded_4) <= 1e-3 {
            rounded_4
        } else {
            (per_mtok * (crate::domain::fixed::SCALE as f64)).ceil()
                / (crate::domain::fixed::SCALE as f64)
        };
        let raw = (chosen * (crate::domain::fixed::SCALE as f64)).round() as i64;
        (raw > 0).then(|| Multiplier::from_raw(raw))
    }

    let mut by_model: std::collections::HashMap<String, ModelObs> =
        std::collections::HashMap::new();
    for item in items {
        // 跳过在途、长上下文溢价、自定义缓存 TTL、非默认档位与图片/按次计费记录。
        if item
            .get("inflight")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
            || item
                .get("long_context_billing_applied")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            || item
                .get("cache_ttl_overridden")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
        {
            continue;
        }
        if let Some(bm) = item.get("billing_mode").and_then(serde_json::Value::as_str) {
            let b = bm.trim().to_ascii_lowercase();
            if !b.is_empty() && b != "token" {
                continue;
            }
        }
        if item
            .get("image_count")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0)
            > 0
            || item
                .get("image_input_tokens")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0)
                > 0
            || item
                .get("image_output_tokens")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0)
                > 0
        {
            continue;
        }
        if let Some(tier) = item.get("service_tier").and_then(serde_json::Value::as_str) {
            let t = tier.trim().to_ascii_lowercase();
            if !t.is_empty() && t != "standard" && t != "default" {
                continue;
            }
        }
        if let Some(stm) = item
            .get("service_tier_multiplier")
            .and_then(serde_json::Value::as_f64)
            && (stm - 1.0).abs() > 1e-6
        {
            continue;
        }

        let Some(model_name) = item
            .get("model")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };

        let in_tok = item
            .get("input_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let out_tok = item
            .get("output_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let cr_tok = item
            .get("cache_read_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let cc_tok = item
            .get("cache_creation_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let cc1h_tok = item
            .get("cache_creation_1h_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);

        let in_cost = item
            .get("input_cost")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let out_cost = item
            .get("output_cost")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let cr_cost = item
            .get("cache_read_cost")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let cc_cost = item
            .get("cache_creation_cost")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let total_cost = item
            .get("total_cost")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let actual_cost = item
            .get("actual_cost")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let rate_mult = item
            .get("rate_multiplier")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(1.0);

        let sum_dims = in_cost + out_cost + cr_cost + cc_cost;
        if sum_dims <= 0.0 {
            continue;
        }
        // 标准 Sub2API 中四维费用之和等于未乘倍率的 total_cost；兼容少数魔改把折后价写入分项的情况。
        // 当 rate_multiplier != 1 时，使用紧密相对容差区分两种口径；若小额样本同时命中两种口径（存在歧义），跳过该样本。
        let within_tol = |target: f64| (sum_dims - target).abs() <= (target * 0.02).max(1e-9);
        let scale = if total_cost == 0.0 && actual_cost == 0.0 {
            1.0
        } else if (rate_mult - 1.0).abs() <= 1e-6 {
            let matches_total = total_cost > 0.0 && within_tol(total_cost);
            let matches_actual = actual_cost > 0.0 && within_tol(actual_cost);
            if matches_total || matches_actual {
                1.0
            } else {
                continue;
            }
        } else {
            let matches_total = total_cost > 0.0 && within_tol(total_cost);
            let matches_actual = actual_cost > 0.0 && rate_mult > 0.0 && within_tol(actual_cost);
            match (matches_total, matches_actual) {
                (true, false) => 1.0,
                (false, true) => 1.0 / rate_mult,
                _ => continue,
            }
        };

        let group_matched = match (
            hint.group_id,
            item.get("group_id").and_then(serde_json::Value::as_i64),
        ) {
            (Some(want), Some(got)) => want == got,
            _ => false,
        };

        let entry = by_model
            .entry(model_name.to_string())
            .or_insert_with(|| ModelObs {
                original_name: model_name.to_string(),
                ..Default::default()
            });
        if in_tok >= 10 && in_cost > 0.0 {
            let candidate = (in_cost * scale / (in_tok as f64)) * 1_000_000.0;
            if snap_mtok_price(candidate).is_some() {
                record_dim(
                    &mut entry.input,
                    DimObs {
                        group_matched,
                        tokens: in_tok,
                        price_per_mtok: candidate,
                    },
                );
            }
        }
        if out_tok >= 10 && out_cost > 0.0 {
            let candidate = (out_cost * scale / (out_tok as f64)) * 1_000_000.0;
            if snap_mtok_price(candidate).is_some() {
                record_dim(
                    &mut entry.output,
                    DimObs {
                        group_matched,
                        tokens: out_tok,
                        price_per_mtok: candidate,
                    },
                );
            }
        }
        if cr_tok >= 10 && cr_cost > 0.0 {
            let candidate = (cr_cost * scale / (cr_tok as f64)) * 1_000_000.0;
            if snap_mtok_price(candidate).is_some() {
                record_dim(
                    &mut entry.cache_read,
                    DimObs {
                        group_matched,
                        tokens: cr_tok,
                        price_per_mtok: candidate,
                    },
                );
            }
        }
        // 仅当未混合 1h 缓存写入时才反推标准 5m 缓存写单价。
        if cc_tok >= 10 && cc1h_tok == 0 && cc_cost > 0.0 {
            let candidate = (cc_cost * scale / (cc_tok as f64)) * 1_000_000.0;
            if snap_mtok_price(candidate).is_some() {
                record_dim(
                    &mut entry.cache_write,
                    DimObs {
                        group_matched,
                        tokens: cc_tok,
                        price_per_mtok: candidate,
                    },
                );
            }
        }
    }

    let mut catalog = PricingCatalog::default();
    for obs in by_model.into_values() {
        let input = obs.input.and_then(|d| snap_mtok_price(d.price_per_mtok));
        let output = obs.output.and_then(|d| snap_mtok_price(d.price_per_mtok));
        let cache_read = obs
            .cache_read
            .and_then(|d| snap_mtok_price(d.price_per_mtok));
        let cache_write = obs
            .cache_write
            .and_then(|d| snap_mtok_price(d.price_per_mtok));
        if input.is_none() && output.is_none() {
            continue;
        }
        catalog.insert_rule_with_quote(
            &obs.original_name,
            None,
            Some(ModelPriceQuote {
                billing_mode: PriceBillingMode::Token,
                currency: Some("USD".into()),
                call_price: None,
                input_per_mtok: input,
                output_per_mtok: output,
                cache_read_per_mtok: cache_read,
                cache_write_per_mtok: cache_write,
                ..Default::default()
            }),
        );
    }

    catalog
}

/// 携带用户会话 JWT（或个人静态接口密钥 `uak_`）请求 Sub2API `/api/v1/model-plaza`。
///
/// 安全边界：用户会话凭据仅发给管理员显式配置的 `base_url`，绝不跟随自动推导的主域回退。
pub async fn sub2api_plaza_call_prices_with_bearer(
    client: &UpstreamClient,
    base_url: &str,
    bearer_token: &str,
    hint: &Sub2ApiPlazaHint<'_>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let body =
        fetch_sub2api_plaza_body_with_bearer(client, base_url, bearer_token, allow_private).await?;
    parse_sub2api_plaza_body(&body, hint)
}

/// 携带用户会话 JWT 测试拉取 `/api/v1/model-plaza`，返回解析出的分组、模型与按次模型计数。
pub async fn sub2api_plaza_stats_with_bearer(
    client: &UpstreamClient,
    base_url: &str,
    bearer_token: &str,
    allow_private: bool,
) -> Result<Sub2ApiPlazaProbeStats> {
    let body =
        fetch_sub2api_plaza_body_with_bearer(client, base_url, bearer_token, allow_private).await?;
    let value: serde_json::Value =
        serde_json::from_slice(&body).context("Sub2API /api/v1/model-plaza 响应不是合法 JSON")?;
    let groups_raw = value
        .get("data")
        .and_then(|d| d.get("groups"))
        .and_then(serde_json::Value::as_array)
        .or_else(|| value.get("groups").and_then(serde_json::Value::as_array))
        .ok_or_else(|| anyhow::anyhow!("Sub2API /api/v1/model-plaza 缺少 groups 数组"))?;

    let mut unique_models = std::collections::HashSet::<String>::new();
    let mut unique_per_call = std::collections::HashSet::<String>::new();
    let mut valid_groups = 0usize;
    for group in groups_raw {
        let Some(models_raw) = group.get("models").and_then(serde_json::Value::as_array) else {
            continue;
        };
        if !models_raw.is_empty() {
            valid_groups += 1;
        }
        for model in models_raw {
            let Some(id) = model
                .get("id")
                .or_else(|| model.get("name"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            unique_models.insert(id.to_string());
            let call_price = extract_sub2api_pricing_object(model.get("pricing").unwrap_or(model));
            if call_price.is_some() {
                unique_per_call.insert(id.to_string());
            }
        }
    }
    Ok(Sub2ApiPlazaProbeStats {
        groups: valid_groups,
        models: unique_models.len(),
        per_call_models: unique_per_call.len(),
        source: "model_plaza",
    })
}

async fn fetch_sub2api_plaza_body_with_bearer(
    client: &UpstreamClient,
    site_base_url: &str,
    bearer_token: &str,
    allow_private: bool,
) -> Result<Vec<u8>> {
    let url = site_endpoint_url(site_base_url, "api/v1/model-plaza")?;
    crate::multiplier::sub2api_session::validate_site_transport(&url, Some(allow_private))?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();
    let response = client
        .http_for(allow_private)
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .bearer_auth(bearer_token.trim())
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .map_err(|error| anyhow::anyhow!("{}", crate::security::redact::text(&error.to_string())))
        .context("Sub2API 模型广场接口请求失败")?;
    read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await
}

/// 生成 Sub2API 公开模型广场候选 URL（去重）：`primary` → `apex_fallback`。
pub(crate) fn candidate_plaza_urls(base_url: &str) -> Result<Vec<reqwest::Url>> {
    let primary = probe_url(base_url, "api/v1/model-plaza")?;
    let mut urls = vec![primary.clone()];
    if let Some(apex) = derive_apex_plaza_url(base_url)
        && !apex.as_str().eq_ignore_ascii_case(primary.as_str())
    {
        urls.push(apex);
    }
    Ok(urls)
}

/// Sub2API 公开模型广场 `GET /api/v1/model-plaza` 的兜底按次与 Token 价格拉取。
///
/// 注意：Sub2API 的 `/api/v1/model-plaza` 使用 `OptionalJWTAuth`（校验用户登录 JWT 而非 `sk-` API Key），
/// 携带 `Authorization: Bearer sk-...` 会直接被拒为 `401 INVALID_TOKEN`；
/// 因此必须**优先发无鉴权公开请求**，仅当站点明确要求鉴权（401/403）时才回退尝试 `api_key`。
/// 当子域广场返回 404/405、非广场 JSON 或空分组时，自动回退尝试主域广场 URL。
pub async fn sub2api_plaza_call_prices(
    client: &UpstreamClient,
    base_url: &str,
    api_key: Option<&str>,
    hint: &Sub2ApiPlazaHint<'_>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let candidates = candidate_plaza_urls(base_url)?;
    sub2api_plaza_call_prices_urls(client, candidates, api_key, hint, allow_private).await
}

async fn sub2api_plaza_call_prices_urls(
    client: &UpstreamClient,
    candidates: Vec<reqwest::Url>,
    api_key: Option<&str>,
    hint: &Sub2ApiPlazaHint<'_>,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let total_candidates = candidates.len();
    let mut last_error = None;
    let mut saw_empty_ok = false;

    for (cand_idx, url) in candidates.into_iter().enumerate() {
        let has_next = cand_idx + 1 < total_candidates;
        if let Err(err) = url_guard::assert_resolvable(&url, allow_private).await {
            if cand_idx > 0 {
                // 主域回退不可解析时保留主 URL 的结果或错误，不覆盖原始诊断。
                break;
            }
            return Err(err.into());
        }
        let endpoint = url.to_string();
        let mut auth_plan = vec![PricingAuth::Anonymous];
        // 安全边界：上游账号 API Key 只允许发给管理员明确配置的主机（cand_idx == 0），
        // 绝不跟随自动推导的主域回退发送，避免跨主体泄漏凭据。
        if cand_idx == 0
            && let Some(key) = api_key.map(str::trim).filter(|k| !k.is_empty())
        {
            auth_plan.push(PricingAuth::ApiKey(key));
        }
        let mut anon_fallbackable = false;
        for (idx, auth) in auth_plan.iter().copied().enumerate() {
            let mut req = client
                .http_for(allow_private)
                .get(url.clone())
                .header(reqwest::header::ACCEPT, "application/json")
                .timeout(PROBE_TIMEOUT);
            if let PricingAuth::ApiKey(key) = auth {
                req = req.bearer_auth(key);
            }
            let response = match req.send().await {
                Ok(resp) => resp,
                Err(error) => {
                    let err =
                        anyhow::anyhow!("{}", crate::security::redact::text(&error.to_string()))
                            .context("Sub2API 模型广场接口请求失败");
                    if idx == 0 {
                        anon_fallbackable = true;
                    }
                    last_error = Some(err);
                    break;
                }
            };
            let body = match read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await {
                Ok(body) => body,
                Err(err) => {
                    if idx == 0 {
                        let status = err
                            .chain()
                            .find_map(|cause| cause.downcast_ref::<HttpStatus>())
                            .map(|s| s.0);
                        anon_fallbackable = matches!(status, Some(403..=405));
                    }
                    if is_auth_error(&err) && idx + 1 < auth_plan.len() {
                        last_error = Some(err);
                        continue;
                    }
                    last_error = Some(err);
                    break;
                }
            };
            match parse_sub2api_plaza_body(&body, hint) {
                Ok(catalog) if !catalog.is_empty() || !has_next => return Ok(catalog),
                Ok(_) => {
                    saw_empty_ok = true;
                    last_error = None;
                    break;
                }
                Err(err) => {
                    if idx == 0 && err.chain().any(|cause| cause.is::<NotThisApi>()) {
                        anon_fallbackable = true;
                    }
                    last_error = Some(err);
                    break;
                }
            }
        }
        // 非 404/405/403/NotThisApi 且不是空结果时直接返回主 URL 错误；
        // 否则尝试主域回退以覆盖子域调用、主域托管公开广场的部署形态。
        if let Some(err) = last_error.as_ref() {
            let status = err
                .chain()
                .find_map(|cause| cause.downcast_ref::<HttpStatus>())
                .map(|s| s.0);
            let is_fallbackable = anon_fallbackable
                || matches!(status, Some(403..=405))
                || err.chain().any(|cause| cause.is::<NotThisApi>())
                || err.to_string().contains("模型广场接口请求失败");
            if !is_fallbackable {
                break;
            }
        }
    }
    if saw_empty_ok {
        return Ok(PricingCatalog::default());
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("Sub2API 模型广场接口请求失败")))
}

struct PlazaGroupParsed {
    id: Option<i64>,
    name: String,
    description: String,
    rate_multiplier: Option<Multiplier>,
    image_rate_independent: bool,
    image_rate_multiplier: Option<Multiplier>,
    models: Vec<(String, Option<Multiplier>, Option<ModelPriceQuote>)>,
}

pub(crate) fn parse_sub2api_plaza_body(
    body: &[u8],
    hint: &Sub2ApiPlazaHint<'_>,
) -> Result<PricingCatalog> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|error| {
        anyhow::Error::new(error)
            .context(NotThisApi)
            .context("Sub2API /api/v1/model-plaza 响应不是合法 JSON")
    })?;
    let groups_raw = value
        .get("data")
        .and_then(|d| d.get("groups"))
        .and_then(serde_json::Value::as_array)
        .or_else(|| value.get("groups").and_then(serde_json::Value::as_array))
        .ok_or_else(|| {
            anyhow::Error::new(NotThisApi).context("Sub2API /api/v1/model-plaza 缺少 groups 数组")
        })?;

    let mut parsed_groups: Vec<PlazaGroupParsed> = Vec::with_capacity(groups_raw.len());
    for group in groups_raw {
        let Some(models_raw) = group.get("models").and_then(serde_json::Value::as_array) else {
            continue;
        };
        let mut models = Vec::with_capacity(models_raw.len());
        for model in models_raw {
            let Some(id) = model
                .get("id")
                .or_else(|| model.get("name"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let pricing_obj = model.get("pricing").unwrap_or(model);
            let call_price = extract_sub2api_pricing_object(pricing_obj);
            let quote = extract_sub2api_model_quote(pricing_obj, call_price);
            models.push((id.to_string(), call_price, quote));
        }
        if models.is_empty() {
            continue;
        }
        parsed_groups.push(PlazaGroupParsed {
            id: group.get("id").and_then(serde_json::Value::as_i64),
            name: group
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string(),
            description: group
                .get("description")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string(),
            rate_multiplier: group
                .get("rate_multiplier")
                .or_else(|| group.get("multiplier"))
                .and_then(parse_json_price),
            image_rate_independent: group
                .get("image_rate_independent")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            image_rate_multiplier: group
                .get("image_rate_multiplier")
                .and_then(parse_json_price),
            models,
        });
    }

    // 当具备明确的分组标识或账号模型集合时，优先锁定最匹配的单个广场分组：
    // 1. 避免同一站点同为 `rate_multiplier=1` 的多个生图分组（如 0.003/张、0.006/张、0.15/张）互相串价；
    // 2. 避免按 Token 计费的普通分组被按次分组（如酒馆 0.05/次）污染。
    let has_specific_hint =
        hint.group_id.is_some() || hint.group_name.is_some() || !hint.account_models.is_empty();
    if has_specific_hint {
        let account_set: std::collections::HashSet<&str> =
            hint.account_models.iter().map(String::as_str).collect();
        let wanted_group_name = hint.group_name.map(normalize_plaza_label);
        let account_name_lower = hint.account_name.map(|s| s.to_ascii_lowercase());
        let account_prices = hint
            .account_name
            .map(extract_account_name_price_hints)
            .unwrap_or_default();

        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        struct PlazaGroupScore {
            id_matched: bool,
            group_name_matched: bool,
            rate_matched: bool,
            no_negation_conflict: bool,
            name_score: usize,
            model_overlap: usize,
            jaccard_permille: usize,
        }

        let mut best_group: Option<(&PlazaGroupParsed, PlazaGroupScore)> = None;
        for group in &parsed_groups {
            let id_matched = hint.group_id.is_some() && group.id == hint.group_id;
            let clean_gname = normalize_plaza_label(&group.name);
            let group_name_matched = wanted_group_name
                .as_ref()
                .is_some_and(|wanted| !wanted.is_empty() && wanted == &clean_gname);
            let model_overlap = if account_set.is_empty() {
                0
            } else {
                group
                    .models
                    .iter()
                    .filter(|(m, _, _)| account_set.contains(m.as_str()))
                    .count()
            };
            if !id_matched && !group_name_matched && model_overlap == 0 {
                continue;
            }
            let union_len = account_set.len() + group.models.len() - model_overlap;
            let jaccard_permille = if union_len > 0 && !account_set.is_empty() {
                model_overlap * 1000 / union_len
            } else {
                0
            };
            let rate_matched = group_matches_rate_hint(group, hint.rate_hint);
            let (name_score, negation_conflict) = score_plaza_group_against_account_name(
                group,
                &clean_gname,
                account_name_lower.as_deref(),
                &account_prices,
            );
            let score = PlazaGroupScore {
                id_matched,
                group_name_matched,
                rate_matched,
                no_negation_conflict: !negation_conflict,
                name_score,
                model_overlap,
                jaccard_permille,
            };
            if best_group
                .as_ref()
                .is_none_or(|(_, prev_score)| score > *prev_score)
            {
                best_group = Some((group, score));
            }
        }

        if let Some((winner, score)) = best_group {
            let mut catalog = PricingCatalog::default();
            catalog.set_group_confirmed(score.id_matched || score.group_name_matched);
            for (id, price, quote) in &winner.models {
                catalog.insert_rule_with_quote(id, *price, quote.clone());
            }
            return Ok(catalog);
        }
    }

    // 兜底：缺少账号模型集合或无重叠分组时，按模型维度合并（优先匹配 `rate_hint` 的分组）。
    let mut best: std::collections::HashMap<
        String,
        (bool, Option<Multiplier>, Option<ModelPriceQuote>),
    > = std::collections::HashMap::new();
    for group in &parsed_groups {
        let rate_matched = group_matches_rate_hint(group, hint.rate_hint);
        for (id, call_price, quote) in &group.models {
            let call_price = *call_price;
            match best.get_mut(id) {
                None => {
                    best.insert(id.clone(), (rate_matched, call_price, quote.clone()));
                }
                Some((prev_matched, prev_price, prev_quote)) => {
                    if rate_matched && !*prev_matched {
                        *prev_matched = true;
                        *prev_price = call_price;
                        *prev_quote = quote.clone();
                    } else if rate_matched == *prev_matched
                        && let (Some(curr), Some(prev)) = (call_price, *prev_price)
                        && curr > prev
                    {
                        // 无法区分具体分组时取较高基准价，保持成本估计的保守方向。
                        *prev_price = Some(curr);
                        *prev_quote = quote.clone();
                    } else if rate_matched == *prev_matched && prev_price.is_none() {
                        *prev_price = call_price;
                        if prev_quote.is_none() {
                            *prev_quote = quote.clone();
                        }
                    }
                }
            }
        }
    }

    let mut catalog = PricingCatalog::default();
    catalog.set_group_confirmed(false);
    for (id, (_, price, quote)) in best {
        catalog.insert_rule_with_quote(&id, price, quote);
    }
    Ok(catalog)
}

fn group_matches_rate_hint(group: &PlazaGroupParsed, rate_hint: Option<Multiplier>) -> bool {
    let Some(wanted) = rate_hint else {
        return false;
    };
    if group.rate_multiplier == Some(wanted) {
        return true;
    }
    group.image_rate_independent && group.image_rate_multiplier == Some(wanted)
}

/// 去掉分组名前导 Emoji 与首尾符号并统一小写，用于账号名与广场分组名的子串匹配。
fn normalize_plaza_label(raw: &str) -> String {
    raw.trim()
        .trim_start_matches(|ch: char| !ch.is_alphanumeric() && !is_cjk(ch))
        .trim_end_matches(|ch: char| !ch.is_alphanumeric() && !is_cjk(ch))
        .to_ascii_lowercase()
}

fn is_cjk(ch: char) -> bool {
    matches!(
        ch as u32,
        0x4E00..=0x9FFF | 0x3400..=0x4DBF | 0xF900..=0xFAFF
    )
}

/// 从账号名称中提取显式价格线索：`(价格定点值, 是否为精确小数写法)`。
///
/// 例如 `"api.78ai.me-GPT-image-0.006/张"` 提取 `(0.006, true)`；
/// `"api.78ai.me-Gemini-酒馆专用005每次"` 提取 `(0.05, false)`。
fn extract_account_name_price_hints(name: &str) -> Vec<(Multiplier, bool)> {
    let mut out = Vec::new();
    let chars: Vec<(usize, char)> = name.char_indices().collect();
    let mut i = 0;
    while i < chars.len() {
        let (byte_start, ch) = chars[i];
        if ch.is_ascii_digit() {
            let mut j = i;
            let mut has_dot = false;
            while j < chars.len() {
                let c = chars[j].1;
                if c.is_ascii_digit() {
                    j += 1;
                } else if c == '.'
                    && !has_dot
                    && j + 1 < chars.len()
                    && chars[j + 1].1.is_ascii_digit()
                {
                    has_dot = true;
                    j += 1;
                } else {
                    break;
                }
            }
            let byte_end = if j < chars.len() {
                chars[j].0
            } else {
                name.len()
            };
            let token = &name[byte_start..byte_end];
            if has_dot {
                if let Ok(m) = Multiplier::parse(token)
                    && m.raw() > 0
                    && m.raw() <= MAX_CALL_PRICE_UNITS * crate::domain::fixed::SCALE
                {
                    out.push((m, true));
                }
            } else if token.starts_with('0') && token.len() >= 2 && token.len() <= 5 {
                let tail = &name[byte_end..];
                let looks_per_call = tail.starts_with("每次")
                    || tail.starts_with("/次")
                    || tail.starts_with("按次")
                    || tail.starts_with("/张")
                    || tail.starts_with("每张");
                if looks_per_call {
                    let as_decimal = format!("0.{}", &token[1..]);
                    if let Ok(m) = Multiplier::parse(&as_decimal)
                        && m.raw() > 0
                    {
                        out.push((m, false));
                    }
                }
            }
            i = j;
            continue;
        }
        i += 1;
    }
    out
}

/// 在文本中检查关键词 `kw` 是否以肯定形式或否定形式（同分句有限窗口内出现 `不`/`非`/`无`/`禁`/`免`）出现。
///
/// 窗口最多向前查看 4 个字符，遇标点/分隔符即截断，从而同时识别 `非超分`、`不超分`、`不支持超分` 等写法，
/// 而不受前一个分句（如 `无附加倍率，支持超分`）影响。
fn keyword_polarity_in_text(haystack: &str, kw: &str) -> (bool, bool) {
    let mut has_positive = false;
    let mut has_negated = false;
    let mut offset = 0;
    while let Some(rel) = haystack[offset..].find(kw) {
        let idx = offset + rel;
        let mut negated = false;
        for ch in haystack[..idx].chars().rev().take(4) {
            if matches!(
                ch,
                '，' | ','
                    | '。'
                    | '.'
                    | '；'
                    | ';'
                    | '：'
                    | ':'
                    | '（'
                    | '('
                    | '）'
                    | ')'
                    | '【'
                    | '】'
                    | '['
                    | ']'
                    | '·'
                    | '|'
                    | '/'
                    | '-'
                    | '\n'
            ) {
                break;
            }
            if matches!(ch, '不' | '非' | '无' | '禁' | '免') {
                negated = true;
                break;
            }
        }
        if negated {
            has_negated = true;
        } else {
            has_positive = true;
        }
        offset = idx + kw.len();
    }
    (has_positive, has_negated)
}

/// 从字符串中提取所有去重后的 2 字中文特征词（跳过通用泛词与带否定前缀的组合）。
fn extract_distinctive_cjk_bigrams(text: &str) -> std::collections::BTreeSet<String> {
    const GENERIC_CJK: &[&str] = &[
        "生图", "图像", "视频", "模型", "分组", "账号", "渠道", "备用", "接口", "代理", "官方",
        "稳定", "专用", "高速", "全网", "统一", "支持", "按次", "按张", "按量", "倍率", "附加",
        "质量", "高质", "高清", "签名", "新模", "出图", "直出", "尺寸", "默认", "通用", "普通",
        "标准", "推荐", "首选", "批量", "全分", "分辨", "辨率", "无附", "加倍", "性价", "价比",
        "多模", "模态", "秒计", "计费",
    ];
    let mut out = std::collections::BTreeSet::new();
    let chars: Vec<char> = text.chars().collect();
    for pair in chars.windows(2) {
        if is_cjk(pair[0]) && is_cjk(pair[1]) {
            if matches!(pair[0], '不' | '非' | '无') {
                continue;
            }
            let bigram: String = pair.iter().collect();
            if !GENERIC_CJK.contains(&bigram.as_str()) {
                out.insert(bigram);
            }
        }
    }
    out
}

fn score_plaza_group_against_account_name(
    group: &PlazaGroupParsed,
    clean_gname: &str,
    account_name_lower: Option<&str>,
    account_prices: &[(Multiplier, bool)],
) -> (usize, bool) {
    let Some(acc_lower) = account_name_lower else {
        return (0, false);
    };
    let mut score = 0usize;
    let mut negation_conflict = false;
    let desc_lower = group.description.to_ascii_lowercase();

    // 1. 完整分组名子串命中（如 `gpt-image-不超分` ⊂ `api.78ai.me-gpt-image-不超分-0.006/张`）。
    if clean_gname.chars().count() >= 3 && acc_lower.contains(clean_gname) {
        score += 2000 + clean_gname.len();
    }

    // 2. 分组名中的非泛型 ASCII/字母数字特征词命中（如 `4k`、`1k`、`adobe`、`c2pa`、`kiro`）。
    const GENERIC_TOKENS: &[&str] = &[
        "gpt", "image", "gemini", "claude", "openai", "grok", "deepseek", "api", "pro", "ultra",
        "max", "mini", "flash", "video", "ai", "v1", "v2", "model", "models",
    ];
    for part in clean_gname.split(|c: char| !c.is_ascii_alphanumeric()) {
        if part.len() < 2 || GENERIC_TOKENS.contains(&part) {
            continue;
        }
        if acc_lower.contains(part) {
            score += 120;
        }
    }

    // 3. 否定词感知的中文特征双字词匹配（如 `超分` vs `非超分`/`不超分`、`原生`、`酒馆`、`香蕉`）。
    //    在账号名中出现的特征词若与分组名/描述同极性命中加分；若极性相反（如账号要 `超分` 而分组写 `非超分`）标记冲突。
    let acc_cjk = extract_distinctive_cjk_bigrams(acc_lower);
    let mut matched_cjk_in_name = 0usize;
    let mut matched_cjk_in_desc = 0usize;
    for kw in &acc_cjk {
        let (acc_pos, acc_neg) = keyword_polarity_in_text(acc_lower, kw);
        let (name_pos, name_neg) = keyword_polarity_in_text(clean_gname, kw);
        let (desc_pos, desc_neg) = keyword_polarity_in_text(&desc_lower, kw);

        let group_pos = name_pos || desc_pos;
        let group_neg = name_neg || desc_neg;
        if !group_pos && !group_neg {
            continue;
        }
        let same_polarity_in_name = (acc_pos && name_pos) || (acc_neg && name_neg);
        let same_polarity_in_desc = (acc_pos && desc_pos) || (acc_neg && desc_neg);
        if same_polarity_in_name {
            matched_cjk_in_name += 1;
        } else if same_polarity_in_desc {
            matched_cjk_in_desc += 1;
        } else if (acc_pos && !acc_neg && group_neg && !group_pos)
            || (acc_neg && !acc_pos && group_pos && !group_neg)
        {
            negation_conflict = true;
        }
    }
    score += matched_cjk_in_name.min(3) * 200 + matched_cjk_in_desc.min(3) * 80;

    // 4. 账号名中的显式单价命中分组内模型的按次基准单价或分组描述（精确区分 0.006/张 vs 0.003/张）。
    if !account_prices.is_empty() {
        let mut exact_price_hit = false;
        let mut shorthand_price_hit = false;
        for &(hint_price, is_exact_decimal) in account_prices {
            let model_hit = group.models.iter().any(|(_, p, _)| *p == Some(hint_price));
            let desc_hit = desc_lower.contains(&hint_price.to_string());
            if model_hit || desc_hit {
                if is_exact_decimal {
                    exact_price_hit = true;
                } else {
                    shorthand_price_hit = true;
                }
            }
        }
        if exact_price_hit {
            score += 600;
        } else if shorthand_price_hit {
            score += 250;
        }
    }

    (score, negation_conflict)
}

/// 从 Sub2API 的 `pricing` / `per_request_pricing` 结构中提取按次基准单价。
pub(crate) fn extract_sub2api_pricing_object(pricing: &serde_json::Value) -> Option<Multiplier> {
    if let Some(prp) = pricing
        .get("per_request_pricing")
        .or_else(|| pricing.get("image_pricing"))
        && !prp.is_null()
        && let Some(p) = extract_per_request_pricing_value(prp)
    {
        return Some(p);
    }
    if let Some(mode) = pricing
        .get("billing_mode")
        .and_then(serde_json::Value::as_str)
    {
        let lower = mode.trim().to_ascii_lowercase();
        // Sub2API 中 `billing_mode = "video"` 是按秒计费（`单价 × 时长 × 条数`），
        // 按次一口价视频在 Sub2API 中使用 `billing_mode = "per_request"`。
        if matches!(
            lower.as_str(),
            "token" | "tokens" | "per_token" | "video" | "per_second" | "second" | "seconds"
        ) {
            return None;
        }
        if matches!(
            lower.as_str(),
            "per_request" | "per_call" | "request" | "image" | "fixed"
        ) {
            if let Some(direct) = pricing
                .get("per_request_price")
                .or_else(|| pricing.get("per_request"))
                .or_else(|| pricing.get("price"))
                .and_then(parse_json_price)
            {
                return Some(direct);
            }
            if let Some(step) = pricing
                .get("audio_pricing")
                .and_then(|ap| ap.get("step_price"))
                .and_then(parse_json_price)
            {
                return Some(step);
            }
            if let Some(intervals) = pricing
                .get("intervals")
                .or_else(|| pricing.get("tiers"))
                .and_then(serde_json::Value::as_array)
                && let Some(p) = select_tier_call_price(intervals)
            {
                return Some(p);
            }
        }
        return None;
    }
    // 未带 billing_mode 时，仅在存在显式 per_request / per_request_price 且没有 token 输入单价时认定为按次。
    let has_token_price = pricing
        .get("input_price")
        .or_else(|| pricing.get("prompt"))
        .is_some_and(|v| !v.is_null());
    if !has_token_price
        && let Some(direct) = pricing
            .get("per_request_price")
            .or_else(|| pricing.get("per_request"))
            .and_then(parse_json_price)
    {
        return Some(direct);
    }
    None
}

pub(crate) fn extract_per_request_pricing_value(prp: &serde_json::Value) -> Option<Multiplier> {
    if prp.is_number() || prp.is_string() {
        return parse_json_price(prp);
    }
    let obj = prp.as_object()?;
    for key in [
        "per_request",
        "per_request_price",
        "price",
        "per_call",
        "default",
        "1k",
        "1K",
        "price_1k",
        "image_price_1k",
        "2k",
        "2K",
        "price_2k",
        "4k",
        "4K",
        "price_4k",
    ] {
        if let Some(val) = obj.get(key)
            && !val.is_null()
            && let Some(price) = parse_json_price(val)
        {
            return Some(price);
        }
    }
    for list_key in ["intervals", "tiers"] {
        if let Some(arr) = obj.get(list_key).and_then(serde_json::Value::as_array)
            && let Some(price) = select_tier_call_price(arr)
        {
            return Some(price);
        }
    }
    // 兼容 `{"by_context": {"default": 0.45, "4k": 0.90}}` 字典形状。
    for map_key in ["by_context", "by_size", "by_tier"] {
        if let Some(map) = obj.get(map_key).and_then(serde_json::Value::as_object) {
            let mut candidates: Vec<(Option<&str>, Multiplier)> = Vec::new();
            for (label, raw) in map {
                if let Some(p) = parse_json_price(raw) {
                    candidates.push((Some(label.as_str()), p));
                }
            }
            if let Some(chosen) = choose_preferred_tier(&candidates) {
                return Some(chosen);
            }
        }
    }
    None
}

fn select_tier_call_price(items: &[serde_json::Value]) -> Option<Multiplier> {
    let mut candidates: Vec<(Option<&str>, Multiplier)> = Vec::new();
    for item in items {
        let price = item
            .get("per_request_price")
            .or_else(|| item.get("per_request"))
            .or_else(|| item.get("price"))
            .and_then(parse_json_price);
        if let Some(p) = price {
            let label = item
                .get("tier_label")
                .or_else(|| item.get("label"))
                .or_else(|| item.get("name"))
                .or_else(|| item.get("tier"))
                .and_then(serde_json::Value::as_str);
            candidates.push((label, p));
        }
    }
    choose_preferred_tier(&candidates)
}

pub(crate) fn choose_preferred_tier(
    candidates: &[(Option<&str>, Multiplier)],
) -> Option<Multiplier> {
    if candidates.is_empty() {
        return None;
    }
    const PREFERRED: &[&str] = &[
        "default",
        "std",
        "standard",
        "request",
        "1k",
        "audio_generation",
        "normal",
        "base",
        "medium",
        "720p",
        "480p",
    ];
    for wanted in PREFERRED {
        if let Some((_, price)) = candidates
            .iter()
            .find(|(label, _)| label.is_some_and(|l| l.trim().eq_ignore_ascii_case(wanted)))
        {
            return Some(*price);
        }
    }
    candidates.iter().map(|(_, p)| *p).min()
}

/// 从 New API `/api/pricing` 单条记录（或兼容形状）中提取按次基准单价。
pub(crate) fn extract_new_api_item_call_price(item: &serde_json::Value) -> Option<Multiplier> {
    // 1. New API v1.0 预估计费单位字段。
    if let Some(unit) = item
        .get("estimated_billing_unit")
        .or_else(|| item.get("billing_unit"))
        .and_then(serde_json::Value::as_str)
    {
        let lower = unit.trim().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "request" | "requests" | "per_call" | "per_request" | "call" | "calls"
        ) {
            if let Some(p) = item
                .get("estimated_fixed_price")
                .or_else(|| item.get("fixed_price"))
                .or_else(|| item.get("model_price"))
                .or_else(|| item.get("price"))
                .and_then(parse_json_price)
            {
                return Some(p);
            }
        } else if matches!(
            lower.as_str(),
            "token" | "tokens" | "second" | "seconds" | "minute" | "minutes"
        ) {
            return None;
        }
    }

    // 2. New API v1.0 `tiered_expr` 计费表达式（如 `fixed(10.5)`、`tier("std", fixed(0.60))`）。
    let is_tiered_expr = item
        .get("billing_mode")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|m| m.trim().eq_ignore_ascii_case("tiered_expr"));
    if let Some(expr) = item
        .get("billing_expr")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return parse_fixed_billing_expr(expr);
    }
    if is_tiered_expr {
        return None;
    }

    // 3. 经典 New API / One-API：`quota_type == 1` + `model_price`（兼容 `image_price_by_size` 分档图价）。
    if item.get("quota_type").is_some_and(is_per_call_quota_type) {
        if let Some(p) = item
            .get("model_price")
            .or_else(|| item.get("price"))
            .and_then(parse_json_price)
            .filter(|p| *p > Multiplier::ZERO)
        {
            return Some(p);
        }
        if let Some(by_size) = item
            .get("image_price_by_size")
            .and_then(serde_json::Value::as_object)
        {
            let mut candidates: Vec<(Option<&str>, Multiplier)> = Vec::new();
            for (label, raw) in by_size {
                if let Some(p) = parse_json_price(raw).filter(|p| *p > Multiplier::ZERO) {
                    candidates.push((Some(label.as_str()), p));
                }
            }
            if let Some(chosen) = choose_preferred_tier(&candidates) {
                return Some(chosen);
            }
        }
        return item
            .get("model_price")
            .or_else(|| item.get("price"))
            .and_then(parse_json_price);
    }

    None
}

/// 将 Sub2API 单 Token 价格（例如 `2e-6`）精确换算为每百万 Token 价格（`2.000000`），定点向上取整。
pub(crate) fn parse_token_price_to_mtok(raw: &serde_json::Value) -> Option<Multiplier> {
    let text = match raw {
        serde_json::Value::String(s) => s.trim().to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => return None,
    };
    let val: f64 = text.parse().ok()?;
    if !val.is_finite() || val < 0.0 {
        return None;
    }
    // 严格按十进制缩放（先转成无浮点误差的小数串，移位 6 位得到 USD/MTok，再向上取整到 10^-6 USD/MTok）。
    let scaled_micros = decimal_shift_to_micros(&text, 6)?;
    (scaled_micros <= MAX_CALL_PRICE_UNITS * crate::domain::fixed::SCALE)
        .then(|| Multiplier::from_raw(scaled_micros))
}

/// 把任意非负十进制/科学计数法字符串乘以 `10^(shift_decimals + 6)` 并向上取整为 `i64`。
fn decimal_shift_to_micros(raw: &str, shift_decimals: i32) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() || s.starts_with('-') {
        return None;
    }
    let s = s.strip_prefix('+').unwrap_or(s);
    let (mantissa, exp) = match s.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.trim().parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
        || (int_part.is_empty() && frac_part.is_empty())
    {
        return None;
    }
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        return Some(0);
    }
    let total_exp = exp + shift_decimals + 6 - frac_part.len() as i32;
    let raw_i128: i128 = if total_exp >= 0 {
        let base = trimmed.parse::<u128>().ok()?;
        let pow = 10u128.checked_pow(total_exp as u32)?;
        i128::try_from(base.checked_mul(pow)?).ok()?
    } else {
        let drop = (-total_exp) as usize;
        if drop >= trimmed.len() {
            1 // 任意极小正数向上取整为 1 micro（保守保护）
        } else {
            let split = trimmed.len() - drop;
            let keep = trimmed[..split].parse::<u128>().ok()?;
            let has_rem = trimmed[split..].bytes().any(|b| b != b'0');
            i128::try_from(keep.checked_add(u128::from(has_rem))?).ok()?
        }
    };
    i64::try_from(raw_i128).ok()
}

/// 从 Sub2API `pricing` 对象提取统一基准价格快照（Token 转为 USD/MTok，按次/图片/视频保留默认价与分档价）。
pub(crate) fn extract_sub2api_model_quote(
    pricing: &serde_json::Value,
    call_price: Option<Multiplier>,
) -> Option<ModelPriceQuote> {
    if !pricing.is_object() {
        return call_price.map(|p| ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            call_price: Some(p),
            ..Default::default()
        });
    }
    let mode = pricing
        .get("billing_mode")
        .and_then(serde_json::Value::as_str)
        .map(PriceBillingMode::parse)
        .unwrap_or(PriceBillingMode::Unknown);
    let currency = pricing
        .get("pricing_currency")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase());

    if matches!(mode, PriceBillingMode::PerRequest | PriceBillingMode::Image) {
        let call_price_tiers = extract_sub2api_call_price_tiers(pricing);
        let chosen_call_price = call_price.or_else(|| {
            if call_price_tiers.is_empty() {
                None
            } else {
                let cands: Vec<(Option<&str>, Multiplier)> = call_price_tiers
                    .iter()
                    .map(|(k, v)| (Some(k.as_str()), *v))
                    .collect();
                choose_preferred_tier(&cands)
            }
        });
        let quote = ModelPriceQuote {
            billing_mode: mode,
            currency,
            call_price: chosen_call_price,
            call_price_tiers,
            ..Default::default()
        };
        return (!quote.is_empty()).then_some(quote);
    }
    if mode == PriceBillingMode::Video {
        let video_unit = pricing
            .get("video_pricing")
            .and_then(|vp| vp.get("unit"))
            .and_then(serde_json::Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase());
        if video_unit.as_deref() == Some("per_request") {
            let call_price_tiers = extract_sub2api_call_price_tiers(pricing);
            let default_res = pricing
                .get("video_pricing")
                .and_then(|vp| vp.get("default_resolution"))
                .and_then(serde_json::Value::as_str)
                .map(normalize_tier_label)
                .filter(|s| !s.is_empty());
            let chosen_call_price = default_res
                .as_deref()
                .and_then(|key| call_price_tiers.get(key).copied())
                .or(call_price)
                .or_else(|| {
                    if call_price_tiers.is_empty() {
                        None
                    } else {
                        let cands: Vec<(Option<&str>, Multiplier)> = call_price_tiers
                            .iter()
                            .map(|(k, v)| (Some(k.as_str()), *v))
                            .collect();
                        choose_preferred_tier(&cands)
                    }
                });
            let quote = ModelPriceQuote {
                billing_mode: PriceBillingMode::PerRequest,
                currency,
                call_price: chosen_call_price,
                call_price_tiers,
                ..Default::default()
            };
            return (!quote.is_empty()).then_some(quote);
        }
        let (video_per_sec, video_price_tiers) = extract_sub2api_video_pricing(pricing);
        let quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::Video,
            currency,
            video_per_sec,
            video_price_tiers,
            ..Default::default()
        };
        return (quote.has_any_video_price()).then_some(quote);
    }

    let read_token = |mtok_key: &str, token_key: &str| -> Option<Multiplier> {
        pricing
            .get(mtok_key)
            .and_then(parse_json_price)
            .or_else(|| pricing.get(token_key).and_then(parse_token_price_to_mtok))
    };
    let input = read_token("input_price_per_million", "input_price");
    let output = read_token("output_price_per_million", "output_price");
    let cache_read = read_token("cache_read_price_per_million", "cache_read_price");
    let cache_write = read_token("cache_write_price_per_million", "cache_write_price");
    if input.is_some() || output.is_some() || cache_read.is_some() || cache_write.is_some() {
        return Some(ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            currency,
            call_price: None,
            input_per_mtok: input,
            output_per_mtok: output,
            cache_read_per_mtok: cache_read,
            cache_write_per_mtok: cache_write,
            ..Default::default()
        });
    }
    let call_price_tiers = extract_sub2api_call_price_tiers(pricing);
    let chosen_call_price = call_price.or_else(|| {
        let cands: Vec<(Option<&str>, Multiplier)> = call_price_tiers
            .iter()
            .map(|(k, v)| (Some(k.as_str()), *v))
            .collect();
        choose_preferred_tier(&cands)
    });
    if chosen_call_price.is_some() || !call_price_tiers.is_empty() {
        return Some(ModelPriceQuote {
            billing_mode: if mode == PriceBillingMode::Unknown {
                PriceBillingMode::PerRequest
            } else {
                mode
            },
            currency,
            call_price: chosen_call_price,
            call_price_tiers,
            ..Default::default()
        });
    }
    None
}

fn collect_call_price_tiers_from_obj(
    obj: &serde_json::Value,
    out: &mut std::collections::BTreeMap<String, Multiplier>,
) {
    let Some(map) = obj.as_object() else {
        return;
    };
    for (k, v) in map {
        let norm = normalize_tier_label(k);
        if matches!(
            norm.as_str(),
            "1k" | "2k" | "4k" | "standard" | "hd" | "low" | "medium" | "high" | "normal" | "base"
        ) && let Some(price) = parse_json_price(v)
        {
            out.entry(norm).or_insert(price);
        }
    }
    for list_key in ["intervals", "tiers"] {
        if let Some(arr) = map.get(list_key).and_then(serde_json::Value::as_array) {
            for item in arr {
                let price = item
                    .get("per_request_price")
                    .or_else(|| item.get("per_request"))
                    .or_else(|| item.get("price"))
                    .and_then(parse_json_price);
                let label = item
                    .get("tier_label")
                    .or_else(|| item.get("label"))
                    .or_else(|| item.get("name"))
                    .or_else(|| item.get("tier"))
                    .and_then(serde_json::Value::as_str);
                if let (Some(raw_label), Some(p)) = (label, price) {
                    let key = normalize_tier_label(raw_label);
                    if !key.is_empty() {
                        out.entry(key).or_insert(p);
                    }
                }
            }
        }
    }
    for dict_key in ["by_size", "by_tier", "by_context", "image_price_by_size"] {
        if let Some(sub) = map.get(dict_key).and_then(serde_json::Value::as_object) {
            for (raw_label, raw_val) in sub {
                if let Some(p) = parse_json_price(raw_val) {
                    let key = normalize_tier_label(raw_label);
                    if !key.is_empty() {
                        out.entry(key).or_insert(p);
                    }
                }
            }
        }
    }
}

fn extract_sub2api_audio_pricing_tiers(
    pricing: &serde_json::Value,
) -> std::collections::BTreeMap<String, Multiplier> {
    let mut tiers = std::collections::BTreeMap::new();
    let Some(audio) = pricing
        .get("audio_pricing")
        .and_then(serde_json::Value::as_object)
    else {
        return tiers;
    };
    for (field, tier_key) in [
        ("step_price", "audio_generation"),
        ("dubbing_price_per_minute", "video_dubbing"),
        ("translation_price_per_minute", "video_translation_dubbing"),
        ("separation_price_per_minute", "audio_separation"),
    ] {
        if let Some(price) = audio.get(field).and_then(parse_json_price) {
            tiers.insert(tier_key.to_string(), price);
        }
    }
    tiers
}

const CANONICAL_AUDIO_TIER_KEYS: &[&str] = &[
    "audio_generation",
    "video_dubbing",
    "video_translation_dubbing",
    "audio_separation",
];

fn extract_sub2api_call_price_tiers(
    pricing: &serde_json::Value,
) -> std::collections::BTreeMap<String, Multiplier> {
    let mut tiers = std::collections::BTreeMap::new();
    for nested_key in ["per_request_pricing", "image_pricing"] {
        if let Some(nested) = pricing.get(nested_key) {
            collect_call_price_tiers_from_obj(nested, &mut tiers);
        }
    }
    collect_call_price_tiers_from_obj(pricing, &mut tiers);
    let audio_tiers = extract_sub2api_audio_pricing_tiers(pricing);
    if !audio_tiers.is_empty() {
        // 先保留其他来源中属于 4 个规范音频键的档位，再用结构化 audio_pricing 覆盖同名键；
        // 同时过滤非规范展示标签（如“每800字”），避免门控与利润审计出现重复行。
        tiers.retain(|key, _| CANONICAL_AUDIO_TIER_KEYS.contains(&key.as_str()));
        for (key, price) in audio_tiers {
            tiers.insert(key, price);
        }
    }
    tiers
}

fn extract_sub2api_video_pricing(
    pricing: &serde_json::Value,
) -> (
    Option<Multiplier>,
    std::collections::BTreeMap<String, Multiplier>,
) {
    let mut tiers = std::collections::BTreeMap::new();
    let sources = [pricing.get("video_pricing"), Some(pricing)];
    let mut direct: Option<Multiplier> = None;
    for src in sources.into_iter().flatten() {
        if direct.is_none() {
            direct = src
                .get("per_second_price")
                .or_else(|| src.get("price_per_second"))
                .or_else(|| src.get("video_price"))
                .or_else(|| src.get("unit_price"))
                .or_else(|| src.get("price"))
                .or_else(|| src.get("per_request_price"))
                .and_then(parse_json_price);
        }
        if let Some(map) = src.as_object() {
            for list_key in ["intervals", "tiers"] {
                if let Some(arr) = map.get(list_key).and_then(serde_json::Value::as_array) {
                    for item in arr {
                        let price = item
                            .get("per_second_price")
                            .or_else(|| item.get("price_per_second"))
                            .or_else(|| item.get("unit_price"))
                            .or_else(|| item.get("price"))
                            .or_else(|| item.get("per_request_price"))
                            .and_then(parse_json_price);
                        let label = item
                            .get("tier_label")
                            .or_else(|| item.get("resolution"))
                            .or_else(|| item.get("label"))
                            .or_else(|| item.get("name"))
                            .or_else(|| item.get("tier"))
                            .and_then(serde_json::Value::as_str);
                        if let Some(p) = price {
                            if let Some(raw_label) = label {
                                let key = size_to_video_tier(raw_label)
                                    .map(str::to_string)
                                    .unwrap_or_else(|| normalize_tier_label(raw_label));
                                if !key.is_empty() {
                                    tiers.entry(key).or_insert(p);
                                }
                            } else if direct.is_none() {
                                direct = Some(p);
                            }
                        }
                    }
                }
            }
            for dict_key in ["by_resolution", "by_tier", "by_size"] {
                if let Some(sub) = map.get(dict_key).and_then(serde_json::Value::as_object) {
                    for (raw_label, raw_val) in sub {
                        if let Some(p) = parse_json_price(raw_val) {
                            let key = size_to_video_tier(raw_label)
                                .map(str::to_string)
                                .unwrap_or_else(|| normalize_tier_label(raw_label));
                            if !key.is_empty() {
                                tiers.entry(key).or_insert(p);
                            }
                        }
                    }
                }
            }
        }
    }
    let default_price = direct.or_else(|| {
        if tiers.is_empty() {
            None
        } else {
            const VIDEO_PREFERRED: &[&str] = &["720p", "480p", "1080p", "standard", "default"];
            for key in VIDEO_PREFERRED {
                if let Some(&p) = tiers.get(*key) {
                    return Some(p);
                }
            }
            tiers.values().copied().min()
        }
    });
    (default_price, tiers)
}

/// 从 New API `/api/pricing` 条目提取统一基准价格快照（`quota_type != 1` 时按 `model_ratio × $2/MTok` 换算）。
pub(crate) fn extract_new_api_item_quote(
    item: &serde_json::Value,
    call_price: Option<Multiplier>,
) -> Option<ModelPriceQuote> {
    let mut call_price_tiers = std::collections::BTreeMap::new();
    if let Some(by_size) = item
        .get("image_price_by_size")
        .and_then(serde_json::Value::as_object)
    {
        for (raw_label, raw_val) in by_size {
            if let Some(p) = parse_json_price(raw_val).filter(|p| *p > Multiplier::ZERO) {
                let key = normalize_tier_label(raw_label);
                if !key.is_empty() {
                    call_price_tiers.entry(key).or_insert(p);
                }
            }
        }
    }
    if call_price.is_some() || !call_price_tiers.is_empty() {
        let billing_mode = if !call_price_tiers.is_empty() {
            PriceBillingMode::Image
        } else {
            PriceBillingMode::PerRequest
        };
        let chosen_call_price = call_price.or_else(|| {
            let cands: Vec<(Option<&str>, Multiplier)> = call_price_tiers
                .iter()
                .map(|(k, v)| (Some(k.as_str()), *v))
                .collect();
            choose_preferred_tier(&cands)
        });
        return Some(ModelPriceQuote {
            billing_mode,
            currency: None,
            call_price: chosen_call_price,
            call_price_tiers,
            ..Default::default()
        });
    }
    let is_tiered_expr = item
        .get("billing_mode")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|m| m.trim().eq_ignore_ascii_case("tiered_expr"));
    if is_tiered_expr {
        let expr = item
            .get("billing_expr")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        return parse_token_billing_expr(expr);
    }
    let two = Multiplier::from_raw(2 * crate::domain::fixed::SCALE);
    let model_ratio = item
        .get("model_ratio")
        .and_then(parse_json_price)
        .filter(|r| *r > Multiplier::ZERO)?;
    let input = model_ratio.mul_ceil(two);
    let output = item
        .get("completion_ratio")
        .and_then(parse_json_price)
        .filter(|c| *c > Multiplier::ZERO)
        .map(|c| input.mul_ceil(c));
    let cache_read = item
        .get("cache_ratio")
        .and_then(parse_json_price)
        .map(|c| input.mul_ceil(c));
    let cache_write = item
        .get("cache_creation_ratio")
        .or_else(|| item.get("create_cache_ratio"))
        .and_then(parse_json_price)
        .map(|c| input.mul_ceil(c));
    Some(ModelPriceQuote {
        billing_mode: PriceBillingMode::Token,
        currency: None,
        call_price: None,
        input_per_mtok: Some(input),
        output_per_mtok: output,
        cache_read_per_mtok: cache_read,
        cache_write_per_mtok: cache_write,
        ..Default::default()
    })
}

fn is_per_call_quota_type(raw: &serde_json::Value) -> bool {
    match raw {
        serde_json::Value::Number(n) => n.as_i64() == Some(1),
        serde_json::Value::String(s) => matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "1" | "per_call" | "per_request" | "request" | "fixed" | "times"
        ),
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExprTok {
    Ident(String),
    Str(String),
    Num(String),
    Punct(char),
}

fn tokenize_billing_expr(expr: &str) -> Option<Vec<ExprTok>> {
    let mut tokens = Vec::new();
    let bytes = expr.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'"' || b == b'\'' {
            let quote = b;
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    s.push(bytes[i + 1] as char);
                    i += 2;
                    continue;
                }
                if bytes[i] == quote {
                    i += 1;
                    closed = true;
                    break;
                }
                // 字符串内容可能包含 UTF-8 字符。
                let ch = expr[i..].chars().next()?;
                s.push(ch);
                i += ch.len_utf8();
            }
            if !closed {
                return None;
            }
            tokens.push(ExprTok::Str(s));
            continue;
        }
        if b.is_ascii_digit() || (b == b'.' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit())
        {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'.' {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
                i += 1;
                if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
                    i += 1;
                }
                let exp_start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if i == exp_start {
                    return None;
                }
            }
            tokens.push(ExprTok::Num(expr[start..i].to_string()));
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(ExprTok::Ident(expr[start..i].to_string()));
            continue;
        }
        if b.is_ascii_punctuation() {
            tokens.push(ExprTok::Punct(b as char));
            i += 1;
            continue;
        }
        return None;
    }
    Some(tokens)
}

/// 解析 New API `tiered_expr` 中的纯按次定价表达式。
///
/// 支持 `fixed(10.5)`、`tier("request", fixed(0.00075))`、多档条件按次表达式
/// `(max(u("width"), u("height")) > 2048 ? tier("4k", fixed(0.90)) : tier("std", fixed(0.60))) * u("image_count")`
/// 以及 `u("request", 0.45)`；任何包含 Token、缓存或时长计费变量/单位（如 `p`、`c`、`cr`、`cc12h`、
/// `u("tokens")`、`u("seconds")`）的表达式一律返回 `None`。
pub(crate) fn parse_fixed_billing_expr(expr: &str) -> Option<Multiplier> {
    const ALLOWED_HELPER_FUNCS: &[&str] = &[
        "max",
        "min",
        "abs",
        "lower",
        "upper",
        "trim",
        "contains",
        "hasprefix",
        "hassuffix",
    ];

    let tokens = tokenize_billing_expr(expr)?;
    if tokens.is_empty() {
        return None;
    }

    let parse_num = |num: &str| -> Option<Multiplier> {
        let normalized = normalize_decimal(num).ok()?;
        let m = Multiplier::parse(&normalized).ok()?;
        (m.raw() <= MAX_CALL_PRICE_UNITS * crate::domain::fixed::SCALE).then_some(m)
    };

    let mut tiers: Vec<(Option<String>, Multiplier)> = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if let ExprTok::Ident(ident) = &tokens[i] {
            let lower = ident.to_ascii_lowercase();
            let is_call = matches!(tokens.get(i + 1), Some(ExprTok::Punct('(')));
            if !is_call && is_non_call_usage_ident(&lower) {
                return None;
            }
            if is_call {
                match lower.as_str() {
                    "tier" => {
                        // `tier("label", fixed(0.60))` 或 `tier("label", u("request", 0.60))`
                        let Some(ExprTok::Str(label)) = tokens.get(i + 2) else {
                            return None;
                        };
                        if !matches!(tokens.get(i + 3), Some(ExprTok::Punct(','))) {
                            return None;
                        }
                        if matches!(tokens.get(i + 4), Some(ExprTok::Ident(f)) if f.eq_ignore_ascii_case("fixed"))
                            && matches!(tokens.get(i + 5), Some(ExprTok::Punct('(')))
                            && let Some(ExprTok::Num(num)) = tokens.get(i + 6)
                            && matches!(tokens.get(i + 7), Some(ExprTok::Punct(')')))
                            && matches!(tokens.get(i + 8), Some(ExprTok::Punct(')')))
                        {
                            tiers.push((Some(label.clone()), parse_num(num)?));
                            i += 9;
                            continue;
                        }
                        if matches!(tokens.get(i + 4), Some(ExprTok::Ident(f)) if f.eq_ignore_ascii_case("u"))
                            && matches!(tokens.get(i + 5), Some(ExprTok::Punct('(')))
                            && let Some(ExprTok::Str(unit)) = tokens.get(i + 6)
                            && is_request_billing_unit(unit)
                            && matches!(tokens.get(i + 7), Some(ExprTok::Punct(',')))
                            && let Some(ExprTok::Num(num)) = tokens.get(i + 8)
                            && matches!(tokens.get(i + 9), Some(ExprTok::Punct(')')))
                            && matches!(tokens.get(i + 10), Some(ExprTok::Punct(')')))
                        {
                            tiers.push((Some(label.clone()), parse_num(num)?));
                            i += 11;
                            continue;
                        }
                        return None;
                    }
                    "fixed" => {
                        let Some(ExprTok::Num(num)) = tokens.get(i + 2) else {
                            return None;
                        };
                        if !matches!(tokens.get(i + 3), Some(ExprTok::Punct(')'))) {
                            return None;
                        }
                        tiers.push((None, parse_num(num)?));
                        i += 4;
                        continue;
                    }
                    "u" => {
                        let Some(ExprTok::Str(key_or_unit)) = tokens.get(i + 2) else {
                            return None;
                        };
                        // 单参数 `u("width")` / `u("image_count")`：属性或张数读取（拦截 `u("tokens")` / `u("seconds")`）。
                        if matches!(tokens.get(i + 3), Some(ExprTok::Punct(')'))) {
                            if is_non_call_usage_ident(key_or_unit) {
                                return None;
                            }
                            i += 4;
                            continue;
                        }
                        // 双参数 `u("request", 0.45)`：显式按次计费单位。
                        if !is_request_billing_unit(key_or_unit) {
                            return None;
                        }
                        if !matches!(tokens.get(i + 3), Some(ExprTok::Punct(','))) {
                            return None;
                        }
                        let Some(ExprTok::Num(num)) = tokens.get(i + 4) else {
                            return None;
                        };
                        if !matches!(tokens.get(i + 5), Some(ExprTok::Punct(')'))) {
                            return None;
                        }
                        tiers.push((None, parse_num(num)?));
                        i += 6;
                        continue;
                    }
                    helper if ALLOWED_HELPER_FUNCS.contains(&helper) => {
                        // 仅跳过函数名与左括号，继续向内扫描所有实参以拦截嵌套的 Token / 时长变量。
                        i += 2;
                        continue;
                    }
                    _ => return None,
                }
            }
        }
        i += 1;
    }

    let borrowed: Vec<(Option<&str>, Multiplier)> = tiers
        .iter()
        .map(|(label, p)| (label.as_deref(), *p))
        .collect();
    choose_preferred_tier(&borrowed)
}

/// 解析 New API `tiered_expr` 中的 Token 计费表达式。
///
/// 支持：
/// - 单档基础表达式：`tier("base", p * 4 + c * 20 + cr * 0.2 + cc * 4 + cc1h * 8)`
/// - 上下文长度分档：`((len <= 272000)) ? (tier("0_272k", ...)) : (tier("272k", ...))`（仅对明确识别的
///   上下文长度条件选取短上下文标准档）
/// - 时段/未知动态条件分档：由于同步结果作为静态单价快照缓存，避免跨峰谷边界（如 08:59→09:00）
///   出现过期低价，一律对两个分支执行**逐维保守上界**合并（`input/output/cache_read/cache_write` 各取较大值）。
///
/// 遇 `fixed(...)` 等按次计费调用或 `tier(...) * 2` 等外侧运算返回 `None`。
pub(crate) fn parse_token_billing_expr(expr: &str) -> Option<ModelPriceQuote> {
    const MAX_EXPR_TOKENS: usize = 2048;

    let tokens = tokenize_billing_expr(expr)?;
    if tokens.is_empty() || tokens.len() > MAX_EXPR_TOKENS {
        return None;
    }
    if tokens.iter().any(|tok| {
        matches!(
            tok,
            ExprTok::Ident(ident) if ident.eq_ignore_ascii_case("fixed")
        )
    }) {
        return None;
    }

    let parse_num = |num: &str| -> Option<Multiplier> {
        let normalized = normalize_decimal(num).ok()?;
        let m = Multiplier::parse(&normalized).ok()?;
        (m >= Multiplier::ZERO && m.raw() <= 10_000 * crate::domain::fixed::SCALE).then_some(m)
    };

    fn strip_balanced_outer_parens(mut slice: &[ExprTok]) -> Option<&[ExprTok]> {
        loop {
            if slice.len() >= 2
                && matches!(slice.first(), Some(ExprTok::Punct('(')))
                && matches!(slice.last(), Some(ExprTok::Punct(')')))
            {
                let mut depth = 0usize;
                let mut wraps_entire = true;
                for (idx, tok) in slice.iter().enumerate() {
                    match tok {
                        ExprTok::Punct('(') => depth += 1,
                        ExprTok::Punct(')') => {
                            if depth == 0 {
                                return None;
                            }
                            depth -= 1;
                            if depth == 0 && idx + 1 < slice.len() {
                                wraps_entire = false;
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                if depth != 0 {
                    return None;
                }
                if wraps_entire {
                    slice = &slice[1..slice.len() - 1];
                    continue;
                }
            }
            return Some(slice);
        }
    }

    fn add_dim(slot: &mut Option<Multiplier>, delta: Multiplier) -> Option<()> {
        let prev = slot.map(Multiplier::raw).unwrap_or(0);
        let next = prev.checked_add(delta.raw())?;
        if next > 10_000 * crate::domain::fixed::SCALE {
            return None;
        }
        *slot = Some(Multiplier::from_raw(next));
        Some(())
    }

    fn max_opt_price(a: Option<Multiplier>, b: Option<Multiplier>) -> Option<Multiplier> {
        match (a, b) {
            (Some(x), Some(y)) => Some(if x >= y { x } else { y }),
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        }
    }

    fn merge_conservative_upper_bound(a: &ModelPriceQuote, b: &ModelPriceQuote) -> ModelPriceQuote {
        ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            currency: a.currency.clone().or_else(|| b.currency.clone()),
            call_price: None,
            input_per_mtok: max_opt_price(a.input_per_mtok, b.input_per_mtok),
            output_per_mtok: max_opt_price(a.output_per_mtok, b.output_per_mtok),
            cache_read_per_mtok: max_opt_price(a.cache_read_per_mtok, b.cache_read_per_mtok),
            cache_write_per_mtok: max_opt_price(a.cache_write_per_mtok, b.cache_write_per_mtok),
            ..Default::default()
        }
    }

    /// 仅当条件切片 `cond` 明确是单变量上下文长度阈值比较（如 `len <= 272000`、`p > 272000`）时，
    /// 返回 `Some(short_context_is_true_branch)`；其余时段/动态/未知条件一律返回 `None`。
    fn match_context_length_condition(cond: &[ExprTok]) -> Option<bool> {
        let slice = strip_balanced_outer_parens(cond)?;
        let (var, op, num) = match slice {
            [
                ExprTok::Ident(v),
                ExprTok::Punct('<'),
                ExprTok::Punct('='),
                ExprTok::Num(n),
            ] => (v.as_str(), "<=", n.as_str()),
            [
                ExprTok::Ident(v),
                ExprTok::Punct('>'),
                ExprTok::Punct('='),
                ExprTok::Num(n),
            ] => (v.as_str(), ">=", n.as_str()),
            [ExprTok::Ident(v), ExprTok::Punct('<'), ExprTok::Num(n)] => {
                (v.as_str(), "<", n.as_str())
            }
            [ExprTok::Ident(v), ExprTok::Punct('>'), ExprTok::Num(n)] => {
                (v.as_str(), ">", n.as_str())
            }
            _ => return None,
        };
        if !matches!(
            var.to_ascii_lowercase().as_str(),
            "len"
                | "p"
                | "prompt"
                | "input"
                | "tokens"
                | "context"
                | "input_tokens"
                | "prompt_tokens"
        ) {
            return None;
        }
        let _threshold = num.parse::<f64>().ok().filter(|v| *v > 0.0)?;
        Some(matches!(op, "<" | "<="))
    }

    /// 严格解析纯线性 Token 计费和式：`term ('+' term)*`，每个 term 必须为 `var * num` 或 `num * var`
    /// （允许项或整体外层包平衡括号）。遇到整体乘除、减法、未知变量或函数调用一律返回 `None`，
    /// 同维度重复项执行有界累加，绝不静默跳过或覆盖。
    fn parse_linear_token_terms(
        slice: &[ExprTok],
        parse_num: &dyn Fn(&str) -> Option<Multiplier>,
    ) -> Option<ModelPriceQuote> {
        let slice = strip_balanced_outer_parens(slice)?;
        if slice.is_empty() {
            return None;
        }

        let mut input: Option<Multiplier> = None;
        let mut output: Option<Multiplier> = None;
        let mut cache_read: Option<Multiplier> = None;
        let mut cache_write: Option<Multiplier> = None;
        let mut cache_write_1h: Option<Multiplier> = None;

        let mut term_start = 0usize;
        let mut depth = 0usize;
        let mut terms: Vec<&[ExprTok]> = Vec::new();
        for (idx, tok) in slice.iter().enumerate() {
            match tok {
                ExprTok::Punct('(') => depth += 1,
                ExprTok::Punct(')') => {
                    if depth == 0 {
                        return None;
                    }
                    depth -= 1;
                }
                ExprTok::Punct('+') if depth == 0 => {
                    if idx == term_start {
                        return None;
                    }
                    terms.push(&slice[term_start..idx]);
                    term_start = idx + 1;
                }
                _ => {}
            }
        }
        if depth != 0 || term_start >= slice.len() {
            return None;
        }
        terms.push(&slice[term_start..]);

        for raw_term in terms {
            let term = strip_balanced_outer_parens(raw_term)?;
            let (var, num) = match term {
                [ExprTok::Ident(var), ExprTok::Punct('*'), ExprTok::Num(num)]
                | [ExprTok::Num(num), ExprTok::Punct('*'), ExprTok::Ident(var)] => {
                    (var.as_str(), num.as_str())
                }
                _ => return None,
            };
            let price = parse_num(num)?;
            match var.to_ascii_lowercase().as_str() {
                "p" | "prompt" | "input" => add_dim(&mut input, price)?,
                "c" | "completion" | "output" => add_dim(&mut output, price)?,
                "cr" | "cache_read" => add_dim(&mut cache_read, price)?,
                "cc" | "cc5m" | "cache_creation" | "cache_write" => {
                    add_dim(&mut cache_write, price)?
                }
                "cc1h" | "cache_creation_1h" => add_dim(&mut cache_write_1h, price)?,
                // 扩展长缓存写入（12h）与音频 Token 附加项（ai/ao/ac）不覆盖标准文本 Token 基准价，
                // 但属于 New API `tiered_expr` 合法线性计费项；仍先校验数值合法性再忽略。
                "cc12h" | "cache_creation_12h" | "ai" | "audio_input" | "ao" | "audio_output"
                | "ac" | "audio_cache" | "audio_cache_read" => {}
                _ => return None,
            }
        }

        if input.is_none() && output.is_none() {
            return None;
        }
        Some(ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            currency: Some("USD".into()),
            call_price: None,
            input_per_mtok: input,
            output_per_mtok: output,
            cache_read_per_mtok: cache_read,
            cache_write_per_mtok: cache_write.or(cache_write_1h),
            ..Default::default()
        })
    }

    /// 解析完整表达式节点（绝不忽略 `tier(...)` 外侧的乘除或额外运算）：
    /// - 顶层三元条件分档 `cond ? true_branch : false_branch`（可嵌套）；
    /// - 单个完整 `tier("label", linear_sum)`；
    /// - 直接线性求和 `p * 4 + c * 20 + ...`。
    fn parse_token_expr_node(
        slice: &[ExprTok],
        parse_num: &dyn Fn(&str) -> Option<Multiplier>,
    ) -> Option<ModelPriceQuote> {
        let slice = strip_balanced_outer_parens(slice)?;
        if slice.is_empty() {
            return None;
        }

        // 查找顶层三元 `?` 与匹配的 `:`。
        let mut depth = 0usize;
        let mut q_pos: Option<usize> = None;
        for (idx, tok) in slice.iter().enumerate() {
            match tok {
                ExprTok::Punct('(') => depth += 1,
                ExprTok::Punct(')') => {
                    if depth == 0 {
                        return None;
                    }
                    depth -= 1;
                }
                ExprTok::Punct('?') if depth == 0 => {
                    q_pos = Some(idx);
                    break;
                }
                _ => {}
            }
        }
        if let Some(q_idx) = q_pos {
            let mut paren_depth = 0usize;
            let mut ternary_depth = 0usize;
            let mut colon_pos: Option<usize> = None;
            for (idx, tok) in slice.iter().enumerate().skip(q_idx + 1) {
                match tok {
                    ExprTok::Punct('(') => paren_depth += 1,
                    ExprTok::Punct(')') => {
                        if paren_depth == 0 {
                            return None;
                        }
                        paren_depth -= 1;
                    }
                    ExprTok::Punct('?') if paren_depth == 0 => ternary_depth += 1,
                    ExprTok::Punct(':') if paren_depth == 0 => {
                        if ternary_depth == 0 {
                            colon_pos = Some(idx);
                            break;
                        }
                        ternary_depth -= 1;
                    }
                    _ => {}
                }
            }
            let c_idx = colon_pos?;
            let cond = &slice[..q_idx];
            let true_slice = &slice[q_idx + 1..c_idx];
            let false_slice = &slice[c_idx + 1..];
            if cond.is_empty() || true_slice.is_empty() || false_slice.is_empty() {
                return None;
            }

            let true_quote = parse_token_expr_node(true_slice, parse_num)?;
            let false_quote = parse_token_expr_node(false_slice, parse_num)?;

            // 仅对明确识别的上下文长度条件选短上下文标准档；
            // 所有时段条件（可能跨峰谷切换）或其他未知条件一律逐维取保守上界，绝不低估成本。
            if let Some(short_is_true) = match_context_length_condition(cond) {
                return Some(if short_is_true {
                    true_quote
                } else {
                    false_quote
                });
            }
            return Some(merge_conservative_upper_bound(&true_quote, &false_quote));
        }

        // 单个完整 `tier("label", <linear_sum>)`：必须精确消耗整个切片，拒绝 `tier(...) * 2` 等外侧运算。
        if let (
            Some(ExprTok::Ident(ident)),
            Some(ExprTok::Punct('(')),
            Some(ExprTok::Str(_)),
            Some(ExprTok::Punct(',')),
            Some(ExprTok::Punct(')')),
        ) = (
            slice.first(),
            slice.get(1),
            slice.get(2),
            slice.get(3),
            slice.last(),
        ) && ident.eq_ignore_ascii_case("tier")
        {
            let mut paren = 0usize;
            for (idx, tok) in slice.iter().enumerate().skip(1) {
                match tok {
                    ExprTok::Punct('(') => paren += 1,
                    ExprTok::Punct(')') => {
                        if paren == 0 {
                            return None;
                        }
                        paren -= 1;
                        if paren == 0 && idx + 1 < slice.len() {
                            return None;
                        }
                    }
                    _ => {}
                }
            }
            if paren != 0 {
                return None;
            }
            return parse_linear_token_terms(&slice[4..slice.len() - 1], parse_num);
        }

        parse_linear_token_terms(slice, parse_num)
    }

    parse_token_expr_node(&tokens, &parse_num)
}

fn is_non_call_usage_ident(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "p" | "c"
            | "cr"
            | "cw"
            | "cc"
            | "cc5m"
            | "cc1h"
            | "cc12h"
            | "ai"
            | "ao"
            | "ac"
            | "in"
            | "out"
            | "sec"
            | "dur"
    ) {
        return true;
    }
    [
        "token", "second", "minute", "hour", "duration", "char", "byte", "cache", "audio",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

fn is_request_billing_unit(unit: &str) -> bool {
    matches!(
        unit.trim().to_ascii_lowercase().as_str(),
        "request" | "requests" | "call" | "calls" | "image" | "images" | "per_call" | "per_request"
    )
}

// ------------------------------------------------------------ 极序工作台定价

/// 极序积分换算：1 积分 = ¥0.01（定点 `SCALE = 10^6` 下即 `credits × 10_000`，向上取整）。
/// 字符串输入保留完整十进制原文；JSON number 受 `serde_json` 默认 `f64` 精度限制（约 17 位有效数字）。
fn credits_to_price(raw: &serde_json::Value) -> Option<Multiplier> {
    let text = match raw {
        serde_json::Value::String(s) => s.trim().to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => return None,
    };
    let (digits, exp10) = parse_positive_decimal_digits(&text)?;
    // 目标单位是 ¥ * 10^6 = (credits / 100) * 10^6 = credits * 10^4。
    let shift = exp10.checked_add(4)?;
    let max_price = i128::from(MAX_CALL_PRICE_UNITS) * i128::from(crate::domain::fixed::SCALE);
    let converted: i128 = if shift >= 0 {
        let mut val: i128 = digits.parse().ok()?;
        for _ in 0..shift {
            val = val.checked_mul(10)?;
            if val > max_price {
                return None;
            }
        }
        val
    } else {
        let frac_len = (-shift) as usize;
        if digits.len() <= frac_len {
            // 严格为正且 < 1 个最小刻度，向上取整为 1。
            1
        } else {
            let split = digits.len() - frac_len;
            let int_part = &digits[..split];
            let frac_part = &digits[split..];
            let mut val: i128 = int_part.parse().ok()?;
            if frac_part.bytes().any(|b| b != b'0') {
                val = val.checked_add(1)?;
            }
            val
        }
    };
    if converted <= 0 || converted > max_price {
        return None;
    }
    Some(Multiplier::from_raw(converted as i64))
}

/// 解析正十进制文本（支持可选科学计数法）为 `(去前导零数字串, 10 的指数)`，
/// 使 `value == digits * 10^exp10`；零、负数或非法文本返回 `None`。
fn parse_positive_decimal_digits(text: &str) -> Option<(String, i32)> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') {
        return None;
    }
    let unsigned = trimmed.strip_prefix('+').unwrap_or(trimmed);
    let (mantissa, explicit_exp) = match unsigned.find(['e', 'E']) {
        Some(idx) => {
            let exp: i32 = unsigned[idx + 1..].parse().ok()?;
            (&unsigned[..idx], exp)
        }
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let combined = format!("{int_part}{frac_part}");
    let stripped = combined.trim_start_matches('0');
    if stripped.is_empty() {
        return None;
    }
    let exp10 = explicit_exp.checked_sub(i32::try_from(frac_part.len()).ok()?)?;
    Some((stripped.to_string(), exp10))
}

fn insert_max_tier(
    tiers: &mut std::collections::BTreeMap<String, Multiplier>,
    raw_label: &str,
    price: Multiplier,
) {
    let key = normalize_tier_label(raw_label);
    if key.is_empty() {
        return;
    }
    tiers
        .entry(key)
        .and_modify(|existing| {
            if price > *existing {
                *existing = price;
            }
        })
        .or_insert(price);
}

fn pick_jixu_default_price(
    tiers: &std::collections::BTreeMap<String, Multiplier>,
    default_res: Option<&str>,
    fallback_values: &[Option<&serde_json::Value>],
) -> Option<Multiplier> {
    if let Some(res) = default_res
        && let Some(price) = tiers.get(res)
    {
        return Some(*price);
    }
    let candidates: Vec<(Option<&str>, Multiplier)> =
        tiers.iter().map(|(k, v)| (Some(k.as_str()), *v)).collect();
    if let Some(price) = choose_preferred_tier(&candidates) {
        return Some(price);
    }
    for val in fallback_values.iter().flatten() {
        if let Some(price) = credits_to_price(val) {
            return Some(price);
        }
    }
    None
}

/// 从极序工作台（`/api/v1/ai/model/listOpenApiModels` 或 `/v1/models`）单条模型记录提取定价快照。
///
/// 仅当 `entry.pricing` 为 JSON 对象且包含 `"creditCost"` 或 `"creditUnit"` 时触发，
/// 避免与 Sub2API / New API 定价格式混淆。
pub(crate) fn extract_jixu_model_pricing(
    entry: &serde_json::Value,
) -> Option<(Option<Multiplier>, ModelPriceQuote)> {
    let pricing = entry.get("pricing")?.as_object()?;
    if !pricing.contains_key("creditCost") && !pricing.contains_key("creditUnit") {
        return None;
    }

    let default_res = entry
        .pointer("/parameters/defaultResolution")
        .and_then(serde_json::Value::as_str)
        .map(normalize_tier_label)
        .filter(|s| !s.is_empty());
    let has_image_cap = entry
        .get("capabilities")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|caps| {
            caps.iter().any(|c| {
                c.as_str()
                    .is_some_and(|s| matches!(s.trim(), "text-to-image" | "image-to-image"))
            })
        });
    let credit_unit = pricing
        .get("creditUnit")
        .and_then(serde_json::Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase());
    let credit_cost_val = pricing.get("creditCost");

    // 1. 视频模型（pricing.video 为对象）
    if let Some(video) = pricing.get("video").and_then(serde_json::Value::as_object) {
        let mut tiers = std::collections::BTreeMap::new();
        if let Some(mode_prices) = video
            .get("modePrices")
            .and_then(serde_json::Value::as_object)
        {
            for mode_map in mode_prices.values() {
                if let Some(res_map) = mode_map.as_object() {
                    for (res, raw_credits) in res_map {
                        if let Some(price) = credits_to_price(raw_credits) {
                            insert_max_tier(&mut tiers, res, price);
                        }
                    }
                }
            }
        }
        if let Some(tier_prices) = video
            .get("tierPrices")
            .and_then(serde_json::Value::as_object)
        {
            for (tier, raw_credits) in tier_prices {
                if let Some(price) = credits_to_price(raw_credits) {
                    insert_max_tier(&mut tiers, tier, price);
                }
            }
        }
        let unit = video
            .get("billingUnit")
            .and_then(serde_json::Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .or_else(|| credit_unit.clone())
            .unwrap_or_else(|| "generation".to_string());
        let default_price = pick_jixu_default_price(
            &tiers,
            default_res.as_deref(),
            &[video.get("baseCredits"), credit_cost_val],
        );
        if unit == "second" {
            let quote = ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                video_per_sec: default_price,
                video_price_tiers: tiers,
                ..Default::default()
            };
            return quote.has_any_video_price().then_some((None, quote));
        }
        let quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            call_price: default_price,
            call_price_tiers: tiers,
            ..Default::default()
        };
        return quote.has_any_call_price().then_some((default_price, quote));
    }

    // 2. 音频模型（pricing.audio 为对象）
    if let Some(audio) = pricing.get("audio").and_then(serde_json::Value::as_object) {
        let base = audio
            .get("baseCredits")
            .and_then(credits_to_price)
            .or_else(|| credit_cost_val.and_then(credits_to_price));
        let mut tiers = std::collections::BTreeMap::new();
        if let Some(p) = base {
            insert_max_tier(&mut tiers, "audio_generation", p);
        }
        if let Some(p) = audio
            .get("dubbingCreditsPerMinute")
            .and_then(credits_to_price)
        {
            insert_max_tier(&mut tiers, "video_dubbing", p);
        }
        if let Some(p) = audio
            .get("translationCreditsPerMinute")
            .and_then(credits_to_price)
        {
            insert_max_tier(&mut tiers, "video_translation_dubbing", p);
        }
        if let Some(p) = audio
            .get("separationCreditsPerMinute")
            .and_then(credits_to_price)
        {
            insert_max_tier(&mut tiers, "audio_separation", p);
        }
        let quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            call_price: base,
            call_price_tiers: tiers,
            ..Default::default()
        };
        return quote.has_any_call_price().then_some((base, quote));
    }

    // 3. 图片模型（pricing.image 存在或 capabilities 包含生图能力）
    if pricing.contains_key("image") || has_image_cap {
        let mut tiers = std::collections::BTreeMap::new();
        if let Some(image) = pricing.get("image").and_then(serde_json::Value::as_object) {
            if let Some(res_prices) = image
                .get("resolutionPrices")
                .and_then(serde_json::Value::as_object)
            {
                for (res, raw_credits) in res_prices {
                    if let Some(price) = credits_to_price(raw_credits) {
                        insert_max_tier(&mut tiers, res, price);
                    }
                }
            }
            if let Some(quality_prices) = image
                .get("qualityPrices")
                .and_then(serde_json::Value::as_object)
            {
                for (quality, raw_credits) in quality_prices {
                    if let Some(price) = credits_to_price(raw_credits) {
                        insert_max_tier(&mut tiers, quality, price);
                    }
                }
            }
        }
        let call_price = credit_cost_val
            .and_then(credits_to_price)
            .or_else(|| pick_jixu_default_price(&tiers, default_res.as_deref(), &[]));
        let quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::Image,
            call_price,
            call_price_tiers: tiers,
            ..Default::default()
        };
        return quote.has_any_call_price().then_some((call_price, quote));
    }

    // 4. 通用兜底
    let fallback_price = credit_cost_val.and_then(credits_to_price)?;
    if credit_unit.as_deref() == Some("second") {
        let quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::Video,
            video_per_sec: Some(fallback_price),
            ..Default::default()
        };
        Some((None, quote))
    } else {
        let quote = ModelPriceQuote {
            billing_mode: PriceBillingMode::PerRequest,
            call_price: Some(fallback_price),
            ..Default::default()
        };
        Some((Some(fallback_price), quote))
    }
}

/// 判断模型列表条目是否具有极序工作台特征签名（用于按需补查公开定价目录，避免误探官方站点）。
pub(crate) fn looks_like_jixu_model_entry(entry: &serde_json::Value) -> bool {
    let Some(obj) = entry.as_object() else {
        return false;
    };
    let has_caps = obj
        .get("capabilities")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|arr| !arr.is_empty() && arr.iter().all(serde_json::Value::is_string));
    let has_family_or_line = obj.get("family").is_some_and(serde_json::Value::is_string)
        || obj.get("line").is_some_and(serde_json::Value::is_string);
    has_caps && has_family_or_line
}

/// 拉取极序工作台公开模型定价目录（`GET /api/v1/ai/model/listOpenApiModels`，无需鉴权）。
pub async fn jixu_openapi_pricing(
    client: &UpstreamClient,
    base_url: &str,
    allow_private: bool,
) -> Result<PricingCatalog> {
    let url = jixu_probe_url(base_url, "api/v1/ai/model/listOpenApiModels")?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();

    let response = client
        .http_for(allow_private)
        .get(url)
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .context("极序模型目录请求失败")?;
    let body = read_json_body_capped(&endpoint, response, MAX_PRICING_BODY).await?;
    parse_jixu_openapi_pricing(&body)
}

fn parse_jixu_openapi_pricing(body: &[u8]) -> Result<PricingCatalog> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|error| {
        anyhow::Error::new(error)
            .context(NotThisApi)
            .context("极序模型目录响应不是合法 JSON")
    })?;
    let code_ok = value.get("code").and_then(serde_json::Value::as_i64) == Some(0);
    let items = value
        .pointer("/data/data")
        .and_then(serde_json::Value::as_array);
    if !code_ok || items.is_none() {
        return Err(anyhow::Error::new(NotThisApi).context("极序模型目录响应结构不符合预期"));
    }
    let mut catalog = PricingCatalog::default();
    for item in items.unwrap_or(&Vec::new()) {
        let Some(id) = item
            .get("id")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if let Some((call_price, quote)) = extract_jixu_model_pricing(item) {
            catalog.insert_rule_with_quote(id, call_price, Some(quote));
        }
    }
    if catalog.is_empty() {
        bail!("极序模型目录未包含任何可用模型定价");
    }
    Ok(catalog)
}

// ---------------------------------------------------------------- 公共辅助

/// 把 JSON 数值或字符串解析为合理范围内的按次单价（`0..=1_000_000`）。
pub(crate) fn parse_json_price(raw: &serde_json::Value) -> Option<Multiplier> {
    to_multiplier(raw)
        .ok()
        .filter(|m| m.raw() <= MAX_CALL_PRICE_UNITS * crate::domain::fixed::SCALE)
}

/// 把 JSON 数值或字符串转成定点倍率，绝不经过浮点比较（§20.3）。
fn to_multiplier(raw: &serde_json::Value) -> Result<Multiplier> {
    let text = match raw {
        serde_json::Value::String(text) => text.trim().to_string(),
        serde_json::Value::Number(number) => number.to_string(),
        other => bail!("倍率必须是数字或字符串，实际是 {other}"),
    };
    // JSON 的浮点字面量可能带指数或超过 6 位小数，先按十进制文本裁剪。
    let normalized = normalize_decimal(&text)?;
    Multiplier::parse(&normalized).map_err(|error| anyhow::anyhow!("{error}"))
}

/// 把任意十进制文本收敛成 `Multiplier::parse` 能接受的形式。
fn normalize_decimal(text: &str) -> Result<String> {
    if text.contains(['e', 'E']) {
        // 指数形式先落到 f64 再定点化。倍率的量级只有 0.01–100，精度足够。
        let value: f64 = text.parse().context("倍率不是合法的十进制数")?;
        if !value.is_finite() || value < 0.0 {
            bail!("倍率必须是非负有限数：{text}");
        }
        return Ok(format!("{value:.6}"));
    }
    match text.split_once('.') {
        Some((int_part, frac)) if frac.len() > 6 => Ok(format!("{int_part}.{}", &frac[..6])),
        _ => Ok(text.to_string()),
    }
}

/// 拼出管理接口的地址：**去掉 Base URL 上的 `/v1` 版本段**，再拼
/// `/api/...` 或 `/v1/sub2api/billing`。
///
/// 与推理端点（[crate::upstream::build_url]）的规则刻意不同。推理端点把
/// `https://host/v1` 读作"已经带上版本段"，所以问模型列表时补的是 `/models`；
/// 而这两条管理接口是**站点级**的：New API 挂在 `/api/...`（不在 `/v1` 之下），
/// sub2api 挂在 `/{base_path}/v1/sub2api/billing`。管理员照面板上的约定把 Base URL
/// 填成 `https://host/v1` 时，照抄推理端点的规则会拼出
/// `https://host/v1/api/user/self/groups`——那是上游**推理网关**在回 404，不是
/// "这个站不认这个接口"，于是识别动作误判成"两种接口都不认"，普通刷新则每一轮
/// 都拿一个 404 回来（现场症状：倍率探测失败：探针返回 HTTP 404）。
///
/// 规则只有一条：末段正好是 `v1` 才剥掉，其余路径原样当作前缀。所以
/// `https://host/proxy` 与 `https://host/api/v1` 都会保留前缀（后者留下 `/api`），
/// 这两种填法本来就少见，而错误文本里带着实际请求的完整地址，猜错一次就能看清。
/// 基于**已规范化**的 Sub2API 站点地址直接拼接路径，保留大小写与已有挂载前缀（不再二次剥离 `/v1`）。
pub(crate) fn site_endpoint_url(site_base_url: &str, path: &str) -> Result<reqwest::Url> {
    let trimmed = site_base_url.trim().trim_end_matches('/');
    let mut url = reqwest::Url::parse(trimmed).context("Sub2API 站点地址非法")?;
    url.set_query(None);
    url.set_fragment(None);
    let prefix = url.path().trim_end_matches('/');
    let suffix = path.trim_start_matches('/');
    url.set_path(&format!("{prefix}/{suffix}"));
    Ok(url)
}

pub(crate) fn probe_url(base_url: &str, path: &str) -> Result<reqwest::Url> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let mut url = reqwest::Url::parse(trimmed).context("账号 Base URL 非法")?;
    // 查询串与片段不属于路径的一部分，在拼之前就去掉。
    url.set_query(None);
    url.set_fragment(None);
    let root = api_root_path(&url);
    url.set_path(&format!("{root}/{path}"));
    Ok(url)
}

/// 极序无鉴权公开目录专用的根地址拼接：在保留鉴权探针基线 `/api/v3` 语义的前提下，
/// 额外剥离尾部 `/api/v3` 以拼出 `.../api/v1/ai/model/listOpenApiModels`。
fn jixu_probe_url(base_url: &str, path: &str) -> Result<reqwest::Url> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let mut url = reqwest::Url::parse(trimmed).context("账号 Base URL 非法")?;
    url.set_query(None);
    url.set_fragment(None);
    let raw_path = url.path().trim_end_matches('/');
    let root = raw_path
        .strip_suffix("/v1beta")
        .or_else(|| raw_path.strip_suffix("/api/v3"))
        .or_else(|| raw_path.strip_suffix("/v1"))
        .unwrap_or(raw_path)
        .trim_end_matches('/');
    url.set_path(&format!("{root}/{path}"));
    Ok(url)
}

/// 去掉末尾版本段后的站点前缀：形如 `` 或 `/api`，**不带结尾斜杠**。
///
/// 末尾为 `/v1` 或 `/v1beta` 时视作推理版本段剥掉：`/v1`、`/v1beta` 剥完就是站点根（空串）；
/// `/api/v1`、`/proxy/v1beta` 剥掉后还剩挂载前缀 `/api`、`/proxy`；其余路径原样保留。
/// 少了最后那次 trim，`/api/v1` 会留下 `/api/`，拼出来就是 `/api//api/user/self/groups`
/// 这种上游肯定不认的地址。
fn api_root_path(url: &reqwest::Url) -> String {
    let path = url.path().trim_end_matches('/');
    path.strip_suffix("/v1beta")
        .or_else(|| path.strip_suffix("/v1"))
        .unwrap_or(path)
        .trim_end_matches('/')
        .to_string()
}

/// 读取响应体，校验状态码与 Content-Type，并施加大小上限（§23.3）。
///
/// 错误里带上探针地址：404 有两种完全不同的成因——“这个站点没有这个接口”
/// 与“地址拼错了”，而管理员能看到的只有这一行文本。给出实际请求的地址，
/// 才能一眼分辨是上游不认还是 Base URL 填得不对。
async fn read_json_body(endpoint: &str, response: reqwest::Response) -> Result<Vec<u8>> {
    read_json_body_capped(endpoint, response, MAX_BODY).await
}

pub(crate) async fn read_json_body_capped(
    endpoint: &str,
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    crate::upstream::read_json_response(response, max_bytes)
        .await
        .map_err(|error| match error {
            // 状态码单独挂一层：识别动作靠它区分“端点不存在”与“这次没到上游”，
            // 用错误文本判断太脆。
            crate::upstream::UpstreamError::BadStatus(code) => anyhow::Error::new(HttpStatus(code))
                .context(format!("探针返回 HTTP {code}（GET {endpoint}）")),
            other => {
                anyhow::Error::new(other).context(format!("读取探针响应失败（GET {endpoint}）"))
            }
        })
}

/// 识别动作的裁定表。这三行是它与普通刷新之间最大的行为差异：
/// 只有“确实不是这个接口”才允许换下一个候选。
#[cfg(test)]
mod detection_tests {
    use super::*;

    #[test]
    fn billing_rejection_uses_only_recognized_codes_with_matching_status() {
        for (status, code) in [
            (403, "GROUP_DELETED"),
            (403, "GROUP_DISABLED"),
            (403, "GROUP_NOT_ALLOWED"),
            (401, "INVALID_API_KEY"),
            (401, "API_KEY_DISABLED"),
            (403, "API_KEY_EXPIRED"),
        ] {
            for value in [
                serde_json::json!({"code":code}),
                serde_json::json!({"error":{"type":code}}),
            ] {
                let bytes = value.to_string();
                let rejection = billing_rejection(status, bytes.as_bytes()).unwrap();
                assert!(rejection.to_string().contains(code));
                assert!(billing_rejection(500, bytes.as_bytes()).is_none());
            }
        }
        assert!(billing_rejection(403, br#"{"code":"INVALID_API_KEY"}"#).is_none());
        assert!(billing_rejection(403, br#"{"message":"GROUP_DELETED"}"#).is_none());
        assert!(billing_rejection(403, b"<html>Forbidden").is_none());
    }

    fn error_with_status(code: u16) -> anyhow::Error {
        anyhow::Error::new(HttpStatus(code)).context(format!("探针返回 HTTP {code}"))
    }

    #[test]
    fn a_missing_endpoint_is_a_no_match() {
        for code in [404, 405] {
            match verdict::<()>(Err(error_with_status(code))) {
                Verdict::NoMatch => {}
                _ => panic!("HTTP {code} 应当判定为“不是这个接口”"),
            }
        }
    }

    #[test]
    fn a_wrong_response_shape_is_a_no_match() {
        // 200 但不是这个接口的 JSON：与 404 等价。
        match verdict::<()>(Err(anyhow::Error::new(NotThisApi).context("形状不对"))) {
            Verdict::NoMatch => {}
            _ => panic!("形状不匹配应当判定为“不是这个接口”"),
        }
    }

    #[test]
    fn authentication_and_transport_failures_are_inconclusive() {
        // 403 说明路径上确实有这个接口，只是凭据不被接受：换候选会掩盖真正的问题。
        for error in [
            error_with_status(403),
            error_with_status(401),
            error_with_status(500),
            anyhow::anyhow!("Sub2API 计费接口请求失败：连接被重置"),
        ] {
            match verdict::<()>(Err(error)) {
                Verdict::Inconclusive(_) => {}
                _ => panic!("鉴权与网络失败不能当成“不是这个接口”"),
            }
        }
    }

    #[test]
    fn inconclusive_errors_keep_their_whole_chain() {
        // 识别失败时管理员要能看到“为什么”，最外层那句 HTTP 状态码远远不够。
        let error = anyhow::Error::new(serde_json::Error::io(std::io::Error::other("boom")))
            .context(NotThisApi)
            .context("Sub2API 计费响应结构不符合预期");
        let text = sanitize_probe_error(&error);
        assert!(text.contains("Sub2API 计费响应结构不符合预期"), "{text}");
        assert!(text.contains("形状不是这个接口"), "{text}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// 令牌查询的分页信封里带 group，且**只认真正绑了分组的那条**。
    #[test]
    fn the_token_search_envelope_exposes_the_bound_group() {
        let envelope: NewApiEnvelope = serde_json::from_value(json!({
            "success": true,
            "message": "",
            "data": {"items": [{"id": 7, "group": "ccmax"}]}
        }))
        .unwrap();
        assert!(envelope.success);
        let items = envelope
            .data
            .as_ref()
            .and_then(|data| data.get("items"))
            .and_then(serde_json::Value::as_array)
            .expect("items");
        assert_eq!(items[0]["group"], "ccmax");
    }

    /// 失败信封要能给出原因，便于把 401/限流如实报给管理员。
    #[test]
    fn a_failed_envelope_reports_its_reason() {
        let envelope: NewApiEnvelope = serde_json::from_value(json!({
            "success": false,
            "message": "无权进行此操作，New-Api-User 与登录用户不匹配"
        }))
        .unwrap();
        assert!(!envelope.success);
        assert!(envelope.reason("兜底").contains("New-Api-User"));

        // 没有 message 时用兜底文案，而不是回一句空话。
        let bare: NewApiEnvelope = serde_json::from_value(json!({"success": false})).unwrap();
        assert_eq!(bare.reason("兜底"), "兜底");
    }

    /// 分组来源的文案要能直接进后台提示语。
    #[test]
    fn group_sources_have_stable_wire_names() {
        assert_eq!(GroupSource::Token.as_str(), "token");
        assert_eq!(GroupSource::User.as_str(), "user");
        assert_eq!(GroupSource::HighestFallback.as_str(), "highest_fallback");
        // 兜底那一档必须自己说清"这是估算"，否则后台会把估高的数当成真值。
        assert!(GroupSource::HighestFallback.label().contains("保守"));
    }

    fn multiplier(raw: &str) -> Multiplier {
        Multiplier::parse(raw).unwrap()
    }

    /// 现场形状（sub2api:latest）：`sub2api.key_billing` + RFC3339 时间。
    #[test]
    fn the_live_sub2api_billing_shape_is_accepted() {
        let billing: Sub2ApiBilling = serde_json::from_value(json!({
            "object": "sub2api.key_billing",
            "schema_version": 1,
            "billing_scope": "token",
            "group_rate_multiplier": 0.16,
            "resolved_rate_multiplier": 0.16,
            "peak_rate_enabled": false,
            "effective_rate_multiplier": 0.16,
            "observed_at": "2026-09-15T17:24:50.924429747Z"
        }))
        .unwrap();
        assert_eq!(billing.version, 1);
        assert_eq!(billing.scope, "token");
        assert_eq!(
            to_multiplier(billing.effective().expect("现场形状的有效倍率")).unwrap(),
            multiplier("0.16")
        );
        let observed = billing.observed_unix().unwrap().expect("观察时间");
        assert_eq!(observed, 1_789_493_090, "RFC3339 必须归一成 Unix 秒");
    }

    /// 早期文档形状继续可用（向后兼容）。
    #[test]
    fn the_legacy_sub2api_billing_shape_still_works() {
        let billing: Sub2ApiBilling = serde_json::from_value(json!({
            "object": "billing",
            "version": 1,
            "scope": "key",
            "effective_multiplier": "0.5",
            "observed_at": 1_700_000_000
        }))
        .unwrap();
        assert_eq!(
            to_multiplier(billing.effective().unwrap()).unwrap(),
            multiplier("0.5")
        );
        assert_eq!(billing.observed_unix().unwrap(), Some(1_700_000_000));
    }

    /// 缺字段时不能悄悄退回默认倍率。
    #[test]
    fn a_billing_response_without_a_multiplier_is_rejected() {
        let billing: Sub2ApiBilling = serde_json::from_value(json!({
            "object": "sub2api.key_billing",
            "schema_version": 1,
            "billing_scope": "token"
        }))
        .unwrap();
        assert!(billing.effective().is_none());
    }

    #[test]
    fn numbers_and_strings_both_become_fixed_point() {
        assert_eq!(to_multiplier(&json!(0.5)).unwrap(), multiplier("0.5"));
        assert_eq!(to_multiplier(&json!("0.35")).unwrap(), multiplier("0.35"));
        assert_eq!(to_multiplier(&json!(1)).unwrap(), Multiplier::ONE);
        // 超过 6 位小数按定点精度截断，而不是整体拒绝。
        assert_eq!(
            to_multiplier(&json!("0.1234567")).unwrap(),
            multiplier("0.123456")
        );
        assert_eq!(to_multiplier(&json!(5e-1)).unwrap(), multiplier("0.5"));
    }

    #[test]
    fn malformed_multipliers_are_rejected_rather_than_defaulted() {
        // 猜一个默认值的方向恰好是亏钱的方向，所以只能报错。
        for raw in [json!("免费"), json!(-1), json!(null), json!({})] {
            assert!(to_multiplier(&raw).is_err(), "{raw} 应当被拒绝");
        }
    }

    #[test]
    fn a_new_api_group_entry_may_be_an_object_or_a_bare_number() {
        assert_eq!(
            group_ratio(&json!({"ratio": 0.5, "desc": "VIP"})).unwrap(),
            multiplier("0.5")
        );
        assert_eq!(group_ratio(&json!(0.25)).unwrap(), multiplier("0.25"));
    }

    #[test]
    fn peak_windows_wrap_around_midnight() {
        let peak = PeakSchedule::new(
            multiplier("1.5"),
            &[RawWindow {
                start: "22:00".into(),
                end: "08:00".into(),
            }],
        )
        .unwrap();

        // 23:00 UTC 与 03:00 UTC 都在峰值内，12:00 UTC 不在。
        assert!(peak.covers(23 * 3600));
        assert!(peak.covers(3 * 3600));
        assert!(!peak.covers(12 * 3600));
    }

    #[test]
    fn a_reading_switches_to_the_peak_multiplier_locally() {
        let reading = Reading {
            multiplier: multiplier("0.5"),
            observed_at: Some(0),
            group: None,
            group_source: None,
            peak: Some(
                PeakSchedule::new(
                    multiplier("1.5"),
                    &[RawWindow {
                        start: "22:00".into(),
                        end: "23:00".into(),
                    }],
                )
                .unwrap(),
            ),
        };
        // 峰值时段内不必等下一轮刷新就切换（§11.3）。
        assert_eq!(reading.current(22 * 3600 + 60), multiplier("1.5"));
        assert_eq!(reading.current(21 * 3600), multiplier("0.5"));
    }

    #[test]
    fn malformed_peak_windows_are_rejected() {
        for (start, end) in [("25:00", "08:00"), ("22:70", "08:00"), ("2200", "0800")] {
            assert!(
                PeakSchedule::new(
                    Multiplier::ONE,
                    &[RawWindow {
                        start: start.into(),
                        end: end.into()
                    }]
                )
                .is_err(),
                "{start}-{end} 应当被拒绝"
            );
        }
    }

    #[test]
    fn probe_urls_respect_an_existing_base_path() {
        assert_eq!(
            probe_url("https://host/proxy/", "v1/sub2api/billing")
                .unwrap()
                .as_str(),
            "https://host/proxy/v1/sub2api/billing"
        );
        assert_eq!(
            probe_url("https://host", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/api/user/self/groups"
        );
        assert_eq!(
            probe_url("https://host/proxy/", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/proxy/api/user/self/groups"
        );
    }

    /// 管理接口是站点级的：Base URL 末尾的 `/v1` 属于推理端点，必须剥掉。
    ///
    /// 现场症状就是这条规则缺失：Base URL 填成 `https://mirageai.vip/v1` 的账号，
    /// New API 探针每天都在打 `/v1/api/user/self/groups`，拿回推理网关的 404，
    /// 探针报"倍率探测失败：探针返回 HTTP 404"，而真正该打的是
    /// `/api/user/self/groups`。
    #[test]
    fn a_v1_base_url_is_stripped_for_site_wide_probe_endpoints() {
        assert_eq!(
            probe_url("https://host/v1", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/api/user/self/groups"
        );
        assert_eq!(
            probe_url("https://host/v1/", "v1/sub2api/billing")
                .unwrap()
                .as_str(),
            "https://host/v1/sub2api/billing"
        );
        // `/api/v1` 去掉版本段后还剩挂载前缀 `/api`（与 `https://host/proxy/`
        // 同一条规则）：前缀是"上游把服务挂在哪里"，而 `api/user/self/groups` 是
        // 应用自身的路由，两者叠加才是真实地址。猜错的代价只是这一次 404，而
        // 错误文本里带着实际请求的完整地址，管理员一眼能看出该把 Base URL 怎么改。
        assert_eq!(
            probe_url("https://host/api/v1", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/api/api/user/self/groups"
        );
        // Gemini 账号的 `/v1beta` 版本段同样剥掉，便于 New API / Sub2API 探针命站点根。
        assert_eq!(
            probe_url("https://host/v1beta", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/api/user/self/groups"
        );
        assert_eq!(
            probe_url("https://host/v1beta/", "v1/sub2api/billing")
                .unwrap()
                .as_str(),
            "https://host/v1/sub2api/billing"
        );
        assert_eq!(
            probe_url("https://host/proxy/v1beta", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/proxy/api/user/self/groups"
        );
        // 其余非版本路径原样保留。
        assert_eq!(
            probe_url("https://host/v2custom", "api/user/self/groups")
                .unwrap()
                .as_str(),
            "https://host/v2custom/api/user/self/groups"
        );
        // 查询串与片段不参与拼接。
        assert_eq!(
            probe_url("https://host/v1?debug=1#x", "v1/sub2api/billing")
                .unwrap()
                .as_str(),
            "https://host/v1/sub2api/billing"
        );
        assert!(probe_url("不是地址", "v1/sub2api/billing").is_err());
    }

    #[test]
    fn parses_new_api_classic_and_rc49_tiered_expr_pricing() {
        let body = serde_json::to_vec(&json!({
            "success": true,
            "data": [
                {
                    "model_name": "gpt-4o",
                    "quota_type": 0,
                    "model_ratio": 1.25,
                    "model_price": 0
                },
                {
                    "model_name": "dall-e-3",
                    "quota_type": 1,
                    "model_price": 0.04
                },
                {
                    "model_name": "sora-2-video",
                    "quota_type": 0,
                    "billing_mode": "tiered_expr",
                    "billing_expr": "fixed(10.5)"
                },
                {
                    "model_name": "web-search-tool",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "tier(\"request\", fixed(0.00075))"
                },
                {
                    "model_name": "gpt-image-1.5",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "(size == \"4k\" ? tier(\"4k\", fixed(0.90)) : tier(\"std\", fixed(0.60))) * image_count"
                },
                {
                    "model_name": "grok-imagine-image-2.0",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "(max(u(\"width\"), u(\"height\")) <= 1536 ? tier(\"1k\", fixed(0.04)) : (max(u(\"width\"), u(\"height\")) <= 2048 ? tier(\"2k\", fixed(0.05)) : tier(\"4k\", fixed(0.06)))) * u(\"image_count\")"
                },
                {
                    "model_name": "doubao-seedance-2.5",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "u(\"resolution\") == \"1080p\" ? tier(\"1080p\", u(\"seconds\") * 3.7422) : tier(\"hd\", u(\"seconds\") * 1.512)"
                },
                {
                    "model_name": "gpt-6-luna",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "cc12h * 5.0 + cr * 0.25"
                },
                {
                    "model_name": "claude-sonnet-4-6",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "p > 200000 ? u(\"tokens\", p * 6 + c * 30) : u(\"tokens\", p * 3 + c * 15)"
                },
                {
                    "model_name": "kling-video-sec",
                    "billing_mode": "tiered_expr",
                    "billing_expr": "u(\"seconds\", duration * 0.15)"
                },
                {
                    "model_name": "gpt-4-gizmo-*",
                    "quota_type": 1,
                    "model_price": 0.12
                }
            ]
        }))
        .unwrap();

        let catalog = parse_new_api_pricing_body(&body).unwrap();
        assert_eq!(catalog.lookup("gpt-4o"), Some(None));
        assert_eq!(catalog.lookup("dall-e-3"), Some(Some(multiplier("0.04"))));
        assert_eq!(
            catalog.lookup("sora-2-video"),
            Some(Some(multiplier("10.5")))
        );
        assert_eq!(
            catalog.lookup("web-search-tool"),
            Some(Some(multiplier("0.00075")))
        );
        assert_eq!(
            catalog.lookup("gpt-image-1.5"),
            Some(Some(multiplier("0.6")))
        );
        assert_eq!(
            catalog.lookup("grok-imagine-image-2.0"),
            Some(Some(multiplier("0.04")))
        );
        assert_eq!(catalog.lookup("doubao-seedance-2.5"), Some(None));
        assert_eq!(catalog.lookup("gpt-6-luna"), Some(None));
        assert_eq!(catalog.lookup("claude-sonnet-4-6"), Some(None));
        assert_eq!(catalog.lookup("kling-video-sec"), Some(None));
        assert_eq!(
            catalog.lookup("gpt-4-gizmo-g-123"),
            Some(Some(multiplier("0.12")))
        );
        assert_eq!(catalog.lookup("unlisted-model"), None);
    }

    #[test]
    fn parses_new_api_ratio_config_and_sub2api_model_plaza() {
        let ratio_body = serde_json::to_vec(&json!({
            "success": true,
            "data": {
                "model_ratio": {"gpt-4o": 1.25, "mj_imagine": 10},
                "model_price": {"mj_imagine": 0.25}
            }
        }))
        .unwrap();
        let ratio_cat = parse_new_api_ratio_config_body(&ratio_body).unwrap();
        assert_eq!(ratio_cat.lookup("gpt-4o"), Some(None));
        assert_eq!(
            ratio_cat.lookup("mj_imagine"),
            Some(Some(multiplier("0.25")))
        );

        let plaza_body = serde_json::to_vec(&json!({
            "code": 0,
            "data": {
                "groups": [
                    {
                        "name": "premium",
                        "rate_multiplier": 1.0,
                        "models": [
                            {
                                "id": "seedream-5-0",
                                "pricing": {"billing_mode": "per_request", "per_request_price": 0.08}
                            }
                        ]
                    },
                    {
                        "name": "discount",
                        "rate_multiplier": 0.5,
                        "models": [
                            {
                                "id": "seedream-5-0",
                                "pricing": {"billing_mode": "per_request", "per_request_price": 0.06}
                            },
                            {
                                "id": "gemini-3-image",
                                "pricing": {
                                    "billing_mode": "image",
                                    "intervals": [
                                        {"tier_label": "4K", "per_request_price": 0.24},
                                        {"tier_label": "1K", "per_request_price": 0.12}
                                    ]
                                }
                            },
                            {
                                "id": "per-second-video",
                                "pricing": {
                                    "billing_mode": "video",
                                    "per_request_price": 0.50
                                }
                            }
                        ]
                    }
                ]
            }
        }))
        .unwrap();
        let plaza_cat = parse_sub2api_plaza_body(
            &plaza_body,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("0.5")),
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            plaza_cat.lookup("seedream-5-0"),
            Some(Some(multiplier("0.06")))
        );
        assert_eq!(
            plaza_cat.lookup("gemini-3-image"),
            Some(Some(multiplier("0.12")))
        );
        assert_eq!(plaza_cat.lookup("per-second-video"), Some(None));

        // 同站点同倍率（1.0x）多生图/酒馆分组精准消歧（真实 api.78ai.me 形状）。
        let multi_78ai = serde_json::to_vec(&json!({
            "code": 0,
            "data": {
                "groups": [
                    {
                        "id": 69,
                        "name": "Gemini【性价比-反重力】",
                        "rate_multiplier": 0.3,
                        "models": [
                            {"name": "gemini-3.8-flash", "pricing": {"billing_mode": "token", "input_price": 7.5e-7}},
                            {"name": "gemini-4-hydrogen", "pricing": {"billing_mode": "token", "input_price": 1.5e-6}}
                        ]
                    },
                    {
                        "id": 59,
                        "name": "Gemini【酒馆按次-稳定】",
                        "description": "全模型0.05/次",
                        "rate_multiplier": 1,
                        "models": [
                            {"name": "gemini-3.8-flash", "pricing": {"billing_mode": "per_request", "per_request_price": 0.05}},
                            {"name": "gemini-4-carbon", "pricing": {"billing_mode": "per_request", "per_request_price": 0.05}},
                            {"name": "gemini-4-hydrogen", "pricing": {"billing_mode": "per_request", "per_request_price": 0.05}},
                            {"name": "gemini-4-neon", "pricing": {"billing_mode": "per_request", "per_request_price": 0.05}}
                        ]
                    },
                    {
                        "id": 46,
                        "name": "🌇GPT-Image-不超分",
                        "description": "不超分-0.006/张",
                        "rate_multiplier": 1,
                        "models": [
                            {"name": "gpt-image-2", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.006}]}},
                            {"name": "gpt-image-2.5", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.006}]}}
                        ]
                    },
                    {
                        "id": 10,
                        "name": "🌇GPT-image-0.003/张",
                        "description": "全网源头低价",
                        "rate_multiplier": 1,
                        "image_rate_independent": true,
                        "image_rate_multiplier": 1,
                        "models": [
                            {"name": "gpt-image-2", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.003}]}},
                            {"name": "gpt-image-2.5", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.003}]}}
                        ]
                    }
                ]
            }
        }))
        .unwrap();

        let tavern_models = vec![
            "gemini-3.8-flash".to_string(),
            "gemini-4-carbon".to_string(),
            "gemini-4-hydrogen".to_string(),
            "gemini-4-neon".to_string(),
        ];
        let tavern = parse_sub2api_plaza_body(
            &multi_78ai,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("1")),
                account_name: Some("api.78ai.me-Gemini-酒馆专用005每次"),
                account_models: &tavern_models,
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            tavern.lookup("gemini-4-carbon"),
            Some(Some(multiplier("0.05")))
        );

        let token_gemini_models = vec![
            "gemini-3.8-flash".to_string(),
            "gemini-4-hydrogen".to_string(),
        ];
        let token_gemini = parse_sub2api_plaza_body(
            &multi_78ai,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("0.3")),
                account_name: Some("api.78ai.me-Gemini反重力"),
                account_models: &token_gemini_models,
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            token_gemini.lookup("gemini-3.8-flash"),
            Some(None),
            "按 Token 计费的低倍率分组绝不能被同站按次分组污染"
        );

        let img_models = vec!["gpt-image-2".to_string(), "gpt-image-2.5".to_string()];
        let img_006 = parse_sub2api_plaza_body(
            &multi_78ai,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("1")),
                account_name: Some("api.78ai.me-GPT-image-0.006/张"),
                account_models: &img_models,
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            img_006.lookup("gpt-image-2"),
            Some(Some(multiplier("0.006")))
        );

        let img_003 = parse_sub2api_plaza_body(
            &multi_78ai,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("1")),
                account_name: Some("api.78ai.me-GPT-image-0.003/张"),
                account_models: &img_models,
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            img_003.lookup("gpt-image-2"),
            Some(Some(multiplier("0.003")))
        );
    }

    #[test]
    fn derives_apex_plaza_urls_safely() {
        assert_eq!(
            derive_apex_plaza_url("https://vip.example.com/v1")
                .unwrap()
                .as_str(),
            "https://example.com/api/v1/model-plaza"
        );
        assert_eq!(
            derive_apex_plaza_url("https://api.sub.example.co.uk:8443/v1")
                .unwrap()
                .as_str(),
            "https://example.co.uk:8443/api/v1/model-plaza"
        );
        assert!(derive_apex_plaza_url("https://example.com/v1").is_none());
        assert!(derive_apex_plaza_url("https://example.co.uk/v1").is_none());
        assert!(derive_apex_plaza_url("http://127.0.0.1:8080/v1").is_none());
        assert!(derive_apex_plaza_url("https://1.2.3.4.nip.io").is_none());
        let cands = candidate_plaza_urls("https://vip.example.com/v1").unwrap();
        assert_eq!(cands.len(), 2);
        assert_eq!(
            cands[0].as_str(),
            "https://vip.example.com/api/v1/model-plaza"
        );
        assert_eq!(cands[1].as_str(), "https://example.com/api/v1/model-plaza");
    }

    #[test]
    fn parses_token_prices_and_image_price_by_size() {
        assert_eq!(
            parse_token_price_to_mtok(&json!(2e-6)),
            Some(multiplier("2"))
        );
        assert_eq!(
            parse_token_price_to_mtok(&json!(4e-8)),
            Some(multiplier("0.04"))
        );
        assert_eq!(
            parse_token_price_to_mtok(&json!("1.5e-7")),
            Some(multiplier("0.15"))
        );
        assert_eq!(
            parse_token_price_to_mtok(&json!("0.0000000000005")),
            Some(Multiplier::from_raw(1))
        );

        let body = serde_json::to_vec(&json!({
            "success": true,
            "data": [
                {
                    "model_name": "img-tiered",
                    "quota_type": 1,
                    "model_price": 0,
                    "image_price_by_size": { "2k": 0.08, "1k": 0.04, "4k": 0.16 }
                },
                {
                    "model_name": "chat-exp",
                    "quota_type": 0,
                    "model_ratio": 1.25,
                    "completion_ratio": 4,
                    "cache_ratio": 0.1
                }
            ]
        }))
        .unwrap();
        let cat = parse_new_api_pricing_body(&body).unwrap();
        assert_eq!(cat.lookup("img-tiered"), Some(Some(multiplier("0.04"))));
        let img_q = cat.lookup_quote("img-tiered").unwrap();
        assert_eq!(img_q.billing_mode, PriceBillingMode::Image);
        assert_eq!(img_q.call_price, Some(multiplier("0.04")));

        let chat_q = cat.lookup_quote("chat-exp").unwrap();
        assert_eq!(chat_q.billing_mode, PriceBillingMode::Token);
        assert_eq!(chat_q.input_per_mtok, Some(multiplier("2.5")));
        assert_eq!(chat_q.output_per_mtok, Some(multiplier("10")));
        assert_eq!(chat_q.cache_read_per_mtok, Some(multiplier("0.25")));
    }

    #[tokio::test]
    async fn sub2api_plaza_urls_falls_back_from_404_to_apex_catalog() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let primary_hits = Arc::new(AtomicUsize::new(0));
        let apex_hits = Arc::new(AtomicUsize::new(0));
        let p_hits = Arc::clone(&primary_hits);
        let a_hits = Arc::clone(&apex_hits);
        let app = axum::Router::new()
            .route(
                "/primary/api/v1/model-plaza",
                axum::routing::get(move || {
                    let h = Arc::clone(&p_hits);
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        (
                            axum::http::StatusCode::NOT_FOUND,
                            axum::Json(serde_json::json!({"error": "not found"})),
                        )
                    }
                }),
            )
            .route(
                "/apex/api/v1/model-plaza",
                axum::routing::get(move || {
                    let h = Arc::clone(&a_hits);
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "data": {
                                    "groups": [{
                                        "id": 1,
                                        "name": "Standard",
                                        "rate_multiplier": 0.5,
                                        "models": [{
                                            "name": "gpt-6",
                                            "pricing": {
                                                "billing_mode": "token",
                                                "input_price": 2e-6,
                                                "output_price": 8e-6
                                            }
                                        }]
                                    }]
                                }
                            })),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = UpstreamClient::new().unwrap();
        let candidates = vec![
            reqwest::Url::parse(&format!("http://{addr}/primary/api/v1/model-plaza")).unwrap(),
            reqwest::Url::parse(&format!("http://{addr}/apex/api/v1/model-plaza")).unwrap(),
        ];
        let hint = Sub2ApiPlazaHint {
            account_models: &["gpt-6".to_string()],
            ..Default::default()
        };
        let cat = sub2api_plaza_call_prices_urls(&client, candidates, None, &hint, true)
            .await
            .unwrap();
        assert_eq!(primary_hits.load(Ordering::SeqCst), 1);
        assert_eq!(apex_hits.load(Ordering::SeqCst), 1);
        assert_eq!(cat.token_quote_count(), 1);
        let q = cat.lookup_quote("gpt-6").unwrap();
        assert_eq!(q.input_per_mtok, Some(multiplier("2")));
        assert_eq!(q.output_per_mtok, Some(multiplier("8")));
    }

    #[test]
    fn pricing_catalog_exact_unquoted_rule_shadows_wildcard_quote() {
        let mut cat = PricingCatalog::default();
        cat.insert_rule_with_quote(
            "gpt-*",
            Some(multiplier("0.05")),
            Some(ModelPriceQuote {
                billing_mode: PriceBillingMode::PerRequest,
                call_price: Some(multiplier("0.05")),
                ..Default::default()
            }),
        );
        // 精确规则存在但无可用报价（例如 tiered_expr），必须遮蔽前缀通配报价。
        cat.insert_rule_with_quote("gpt-special", None, None);
        assert_eq!(cat.lookup("gpt-other"), Some(Some(multiplier("0.05"))));
        assert!(cat.lookup_quote("gpt-other").is_some());
        assert_eq!(cat.lookup("gpt-special"), Some(None));
        assert_eq!(cat.lookup_quote("gpt-special"), None);
    }

    #[tokio::test]
    async fn sub2api_plaza_fallback_never_sends_key_to_apex_and_keeps_anon_403_fallback() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let primary_anon = Arc::new(AtomicUsize::new(0));
        let primary_auth = Arc::new(AtomicUsize::new(0));
        let apex_saw_auth = Arc::new(AtomicBool::new(false));
        let apex_hits = Arc::new(AtomicUsize::new(0));

        let pa = Arc::clone(&primary_anon);
        let pk = Arc::clone(&primary_auth);
        let aa = Arc::clone(&apex_saw_auth);
        let ah = Arc::clone(&apex_hits);

        let app = axum::Router::new()
            .route(
                "/primary/api/v1/model-plaza",
                axum::routing::get(move |headers: axum::http::HeaderMap| {
                    let pa = Arc::clone(&pa);
                    let pk = Arc::clone(&pk);
                    async move {
                        if headers.get(axum::http::header::AUTHORIZATION).is_some() {
                            pk.fetch_add(1, Ordering::SeqCst);
                            (
                                axum::http::StatusCode::UNAUTHORIZED,
                                axum::Json(serde_json::json!({"error": "invalid jwt"})),
                            )
                        } else {
                            pa.fetch_add(1, Ordering::SeqCst);
                            (
                                axum::http::StatusCode::FORBIDDEN,
                                axum::Json(serde_json::json!({"error": "forbidden"})),
                            )
                        }
                    }
                }),
            )
            .route(
                "/apex/api/v1/model-plaza",
                axum::routing::get(move |headers: axum::http::HeaderMap| {
                    let aa = Arc::clone(&aa);
                    let ah = Arc::clone(&ah);
                    async move {
                        ah.fetch_add(1, Ordering::SeqCst);
                        if headers.get(axum::http::header::AUTHORIZATION).is_some() {
                            aa.store(true, Ordering::SeqCst);
                            return (
                                axum::http::StatusCode::BAD_REQUEST,
                                axum::Json(serde_json::json!({"error": "key leaked"})),
                            );
                        }
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "data": {
                                    "groups": [{
                                        "id": 1,
                                        "name": "Standard",
                                        "rate_multiplier": 0.5,
                                        "models": [{
                                            "name": "gpt-6",
                                            "pricing": {
                                                "billing_mode": "token",
                                                "input_price": 2e-6,
                                                "output_price": 8e-6
                                            }
                                        }]
                                    }]
                                }
                            })),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = UpstreamClient::new().unwrap();
        let candidates = vec![
            reqwest::Url::parse(&format!("http://{addr}/primary/api/v1/model-plaza")).unwrap(),
            reqwest::Url::parse(&format!("http://{addr}/apex/api/v1/model-plaza")).unwrap(),
        ];
        let hint = Sub2ApiPlazaHint {
            account_models: &["gpt-6".to_string()],
            ..Default::default()
        };
        let cat = sub2api_plaza_call_prices_urls(
            &client,
            candidates,
            Some("sk-must-not-leak-to-apex"),
            &hint,
            true,
        )
        .await
        .unwrap();
        assert_eq!(primary_anon.load(Ordering::SeqCst), 1);
        assert_eq!(primary_auth.load(Ordering::SeqCst), 1);
        assert_eq!(apex_hits.load(Ordering::SeqCst), 1);
        assert!(!apex_saw_auth.load(Ordering::SeqCst));
        assert_eq!(cat.token_quote_count(), 1);
    }

    #[test]
    fn jixu_tier_and_credit_conversion_cover_all_pricing_shapes() {
        assert_eq!(normalize_tier_label("1.5K"), "1.5k");
        assert_eq!(normalize_tier_label("image_price_1.5k"), "1.5k");
        assert_eq!(normalize_tier_label("1440p"), "2k");
        assert_eq!(normalize_tier_label("text-to-audio"), "audio_generation");
        assert_eq!(
            normalize_tier_label("reference-to-audio"),
            "audio_generation"
        );
        assert_eq!(normalize_tier_label("视频重配音"), "video_dubbing");
        assert_eq!(normalize_tier_label("视频重配音/分"), "video_dubbing");
        assert_eq!(
            normalize_tier_label("翻译配音/分/语种"),
            "video_translation_dubbing"
        );
        assert_eq!(normalize_tier_label("音频分轨/分"), "audio_separation");
        assert_eq!(size_to_image_tier("1.5K"), Some("1.5k"));
        assert_eq!(size_to_video_tier("2K"), Some("2k"));
        assert_eq!(size_to_video_tier("1440p"), Some("2k"));
        assert_eq!(size_to_video_tier("2560x1440"), Some("2k"));

        // 1 积分 = ¥0.01，向上取整防低估成本。
        assert_eq!(credits_to_price(&json!(182)), Some(multiplier("1.82")));
        assert_eq!(credits_to_price(&json!(13)), Some(multiplier("0.13")));
        assert_eq!(credits_to_price(&json!(0)), None);

        // 1) 按次视频（多分辨率 modePrices）
        let (call_price, quote) = extract_jixu_model_pricing(&json!({
            "id": "atria-seedance-2.6-full",
            "capabilities": ["text-to-video", "reference-to-video"],
            "parameters": { "defaultResolution": "720p" },
            "pricing": {
                "creditCost": 0,
                "creditUnit": "generation",
                "video": {
                    "billingUnit": "generation",
                    "modePrices": {
                        "text-to-video": { "720p": 650, "1080p": 910, "2k": 1079, "4k": 1430 },
                        "reference-to-video": { "720p": 650, "1080p": 920, "2k": 1079, "4k": 1430 }
                    }
                }
            }
        }))
        .unwrap();
        assert_eq!(call_price, Some(multiplier("6.5")));
        assert_eq!(quote.billing_mode, PriceBillingMode::PerRequest);
        assert_eq!(quote.call_price, Some(multiplier("6.5")));
        assert_eq!(quote.call_price_tiers.get("720p"), Some(&multiplier("6.5")));
        // 同分辨率跨模式取最大值（保守不低估）
        assert_eq!(
            quote.call_price_tiers.get("1080p"),
            Some(&multiplier("9.2"))
        );
        assert_eq!(quote.call_price_tiers.get("2k"), Some(&multiplier("10.79")));
        assert_eq!(quote.call_price_tiers.get("4k"), Some(&multiplier("14.3")));

        // 2) 单档按次视频
        let (cygnus_call, cygnus_quote) = extract_jixu_model_pricing(&json!({
            "id": "cygnus-happywan-720p",
            "pricing": {
                "creditCost": 0,
                "creditUnit": "generation",
                "video": {
                    "billingUnit": "generation",
                    "modePrices": { "text-to-video": { "720p": 182 } }
                }
            }
        }))
        .unwrap();
        assert_eq!(cygnus_call, Some(multiplier("1.82")));
        assert_eq!(cygnus_quote.billing_mode, PriceBillingMode::PerRequest);

        // 3) 按秒视频
        let (sec_call, sec_quote) = extract_jixu_model_pricing(&json!({
            "id": "antares-happywan",
            "pricing": {
                "creditCost": 0,
                "creditUnit": "second",
                "video": {
                    "billingUnit": "second",
                    "modePrices": {
                        "text-to-video": { "480p": 30, "720p": 54, "1080p": 104 }
                    }
                }
            }
        }))
        .unwrap();
        assert_eq!(sec_call, None);
        assert_eq!(sec_quote.billing_mode, PriceBillingMode::Video);
        assert_eq!(sec_quote.video_per_sec, Some(multiplier("0.54")));
        assert_eq!(
            sec_quote.video_price_tiers.get("480p"),
            Some(&multiplier("0.3"))
        );
        assert_eq!(
            sec_quote.video_price_tiers.get("720p"),
            Some(&multiplier("0.54"))
        );
        assert_eq!(
            sec_quote.video_price_tiers.get("1080p"),
            Some(&multiplier("1.04"))
        );

        // 4) 分档生图（含 1.5K）
        let (img_call, img_quote) = extract_jixu_model_pricing(&json!({
            "id": "denebola-seedream-5-5",
            "capabilities": ["text-to-image", "image-to-image"],
            "pricing": {
                "creditCost": 7,
                "creditUnit": "generation",
                "image": {
                    "isConfigured": true,
                    "resolutionPrices": { "1K": 4, "1.5K": 4, "2K": 7 }
                }
            }
        }))
        .unwrap();
        assert_eq!(img_call, Some(multiplier("0.07")));
        assert_eq!(img_quote.billing_mode, PriceBillingMode::Image);
        assert_eq!(
            img_quote.call_price_tiers.get("1.5k"),
            Some(&multiplier("0.04"))
        );
        assert_eq!(
            img_quote.call_price_tiers.get("2k"),
            Some(&multiplier("0.07"))
        );

        // 5) 画质分档生图
        let (q_call, q_quote) = extract_jixu_model_pricing(&json!({
            "id": "denebola-gpt-image-2.6-sunburst",
            "capabilities": ["text-to-image"],
            "pricing": {
                "creditCost": 0,
                "creditUnit": "generation",
                "image": {
                    "isConfigured": true,
                    "qualityPrices": { "low": 2, "medium": 3, "high": 6, "xhigh": 8, "max": 13 }
                }
            }
        }))
        .unwrap();
        assert_eq!(q_call, Some(multiplier("0.03")));
        assert_eq!(
            q_quote.call_price_tiers.get("low"),
            Some(&multiplier("0.02"))
        );
        assert_eq!(
            q_quote.call_price_tiers.get("max"),
            Some(&multiplier("0.13"))
        );

        // 6) 纯 creditCost 生图
        let (mj_call, mj_quote) = extract_jixu_model_pricing(&json!({
            "id": "castor-midjourney-v7",
            "capabilities": ["text-to-image", "image-to-image"],
            "pricing": {
                "creditCost": 13,
                "creditUnit": "generation",
                "image": null
            }
        }))
        .unwrap();
        assert_eq!(mj_call, Some(multiplier("0.13")));
        assert_eq!(mj_quote.billing_mode, PriceBillingMode::Image);

        // 7) 音频四模式
        let (aud_call, aud_quote) = extract_jixu_model_pricing(&json!({
            "id": "echo-seed-audio-1.5",
            "capabilities": ["text-to-audio", "reference-to-audio"],
            "pricing": {
                "creditCost": 4,
                "creditUnit": "generation",
                "audio": {
                    "baseCredits": 4,
                    "dubbingCreditsPerMinute": 13,
                    "translationCreditsPerMinute": 20,
                    "separationCreditsPerMinute": 8
                }
            }
        }))
        .unwrap();
        assert_eq!(aud_call, Some(multiplier("0.04")));
        assert_eq!(aud_quote.billing_mode, PriceBillingMode::PerRequest);
        assert_eq!(
            aud_quote.call_price_tiers.get("video_dubbing"),
            Some(&multiplier("0.13"))
        );
        assert_eq!(
            aud_quote.call_price_tiers.get("video_translation_dubbing"),
            Some(&multiplier("0.2"))
        );
        assert_eq!(
            aud_quote.call_price_tiers.get("audio_separation"),
            Some(&multiplier("0.08"))
        );
    }

    #[tokio::test]
    async fn jixu_openapi_pricing_fetches_public_catalog_and_strips_api_v3() {
        use axum::{Router, routing::get};

        let app = Router::new().route(
            "/api/v1/ai/model/listOpenApiModels",
            get(|| async {
                axum::Json(json!({
                    "code": 0,
                    "msg": "success",
                    "data": {
                        "object": "list",
                        "data": [
                            {
                                "id": "cygnus-happywan-720p",
                                "pricing": {
                                    "creditCost": 0,
                                    "creditUnit": "generation",
                                    "video": {
                                        "billingUnit": "generation",
                                        "modePrices": { "text-to-video": { "720p": 182 } }
                                    }
                                }
                            },
                            {
                                "id": "antares-happywan",
                                "pricing": {
                                    "creditCost": 0,
                                    "creditUnit": "second",
                                    "video": {
                                        "billingUnit": "second",
                                        "modePrices": { "text-to-video": { "720p": 54 } }
                                    }
                                }
                            }
                        ]
                    }
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = UpstreamClient::new().unwrap();
        // 同时验证 /api/v3 后缀剥离
        let catalog = jixu_openapi_pricing(&client, &format!("http://{addr}/api/v3"), true)
            .await
            .unwrap();
        assert_eq!(
            catalog.lookup("cygnus-happywan-720p"),
            Some(Some(multiplier("1.82")))
        );
        let vid = catalog.lookup_quote("antares-happywan").unwrap();
        assert_eq!(vid.billing_mode, PriceBillingMode::Video);
        assert_eq!(vid.video_per_sec, Some(multiplier("0.54")));
    }

    #[test]
    fn credits_to_price_ceils_without_pre_truncating_and_rejects_empty_quotes() {
        assert_eq!(
            credits_to_price(&json!("0.0001001")),
            Some(Multiplier::from_raw(2))
        );
        assert_eq!(
            credits_to_price(&json!("0.0001")),
            Some(Multiplier::from_raw(1))
        );
        assert_eq!(
            credits_to_price(&json!("1.5e-4")),
            Some(Multiplier::from_raw(2))
        );
        assert_eq!(credits_to_price(&json!("0")), None);
        assert_eq!(credits_to_price(&json!("-1")), None);

        // 各分支价格字段全空/为 0 时必须返回 None，不得写入空报价。
        assert!(
            extract_jixu_model_pricing(&json!({
                "id": "empty-vid-sec",
                "pricing": { "creditCost": 0, "creditUnit": "second", "video": {} }
            }))
            .is_none()
        );
        assert!(
            extract_jixu_model_pricing(&json!({
                "id": "empty-vid-call",
                "pricing": { "creditCost": 0, "creditUnit": "generation", "video": {} }
            }))
            .is_none()
        );
        assert!(
            extract_jixu_model_pricing(&json!({
                "id": "empty-audio",
                "pricing": { "creditCost": 0, "creditUnit": "generation", "audio": {} }
            }))
            .is_none()
        );
        assert!(
            extract_jixu_model_pricing(&json!({
                "id": "empty-img",
                "pricing": { "creditCost": 0, "creditUnit": "image", "image": {} }
            }))
            .is_none()
        );
        let empty_catalog = json!({
            "code": 0,
            "data": {
                "data": [{
                    "id": "empty-vid-sec",
                    "pricing": { "creditCost": 0, "creditUnit": "second", "video": {} }
                }]
            }
        });
        assert!(parse_jixu_openapi_pricing(empty_catalog.to_string().as_bytes()).is_err());
    }

    #[test]
    fn parse_token_billing_expr_handles_tiered_context_peak_and_fixed() {
        // 1. 简单单档 base 表达式
        let simple = parse_token_billing_expr(r#"tier("base", p * 2.5 + c * 15 + cr * 0.25)"#)
            .expect("simple tier");
        assert_eq!(simple.billing_mode, PriceBillingMode::Token);
        assert_eq!(simple.input_per_mtok, Some(multiplier("2.5")));
        assert_eq!(simple.output_per_mtok, Some(multiplier("15")));
        assert_eq!(simple.cache_read_per_mtok, Some(multiplier("0.25")));
        assert_eq!(simple.cache_write_per_mtok, None);

        // 2. 上下文分档（len <= 272000 与反转写法 len > 272000）+ cc1h/cc12h 回退到 cache_write
        let ctx_expr = r#"((len <= 272000)) ? (tier("0_272k", p * 2.5 + c * 15 + cr * 0.25 + cc1h * 3.125 + cc12h * 5)) : (tier("272k", p * 5 + c * 22.5 + cr * 0.5 + cc1h * 6.25))"#;
        let ctx_q = parse_token_billing_expr(ctx_expr).expect("ctx tier");
        assert_eq!(ctx_q.input_per_mtok, Some(multiplier("2.5")));
        assert_eq!(ctx_q.output_per_mtok, Some(multiplier("15")));
        assert_eq!(ctx_q.cache_read_per_mtok, Some(multiplier("0.25")));
        assert_eq!(ctx_q.cache_write_per_mtok, Some(multiplier("3.125")));

        let ctx_rev =
            r#"(len > 272000) ? tier("272k", p * 5 + c * 22.5) : tier("0_272k", p * 2.5 + c * 15)"#;
        let ctx_rev_q = parse_token_billing_expr(ctx_rev).expect("reversed ctx tier");
        assert_eq!(ctx_rev_q.input_per_mtok, Some(multiplier("2.5")));
        assert_eq!(ctx_rev_q.output_per_mtok, Some(multiplier("15")));

        // 2b. 同一维度多项累加 + 整体乘数/未支持运算返回 None + 未闭合 tier( 快速返回 None
        let dup_dim = parse_token_billing_expr(r#"tier("base", p * 1 + p * 2 + c * 8)"#)
            .expect("duplicate dim should accumulate");
        assert_eq!(dup_dim.input_per_mtok, Some(multiplier("3")));
        assert_eq!(dup_dim.output_per_mtok, Some(multiplier("8")));
        assert!(
            parse_token_billing_expr(r#"tier("base", (p * 2 + c * 8) * 2)"#).is_none(),
            "带整体乘数的非线性表达不得低估返回 2/8"
        );
        assert!(
            parse_token_billing_expr(r#"tier("base", p * 2 + c * 8) * 2"#).is_none(),
            "tier(...) 外侧带乘数不得忽略外侧运算返回 2/8"
        );
        assert!(
            parse_token_billing_expr(r#"(tier("base", p * 2 + c * 8)) * 2"#).is_none(),
            "括号包裹 tier(...) 外侧带乘数不得忽略"
        );
        let many_unclosed = r#"tier("a", p * 1 "#.repeat(64);
        assert!(parse_token_billing_expr(&many_unclosed).is_none());

        // 3. 时段分档、交叉价差与未知条件：静态同步一律逐维取保守上界，杜绝跨峰谷边界低估成本
        let peak_expr = r#"weekday("Asia/Shanghai") >= 1 && weekday("Asia/Shanghai") <= 5 && ((hour("Asia/Shanghai") >= 9 && hour("Asia/Shanghai") < 12) || (hour("Asia/Shanghai") >= 14 && hour("Asia/Shanghai") < 18)) ? tier("peak", p * 1.2 + c * 4.8 + cr * 0.24 + cc * 1.5) : tier("off_peak", p * 0.6 + c * 2.4 + cr * 0.12 + cc * 0.75)"#;
        let q_peak = parse_token_billing_expr(peak_expr).expect("peak conservative bound");
        assert_eq!(q_peak.input_per_mtok, Some(multiplier("1.2")));
        assert_eq!(q_peak.output_per_mtok, Some(multiplier("4.8")));
        assert_eq!(q_peak.cache_read_per_mtok, Some(multiplier("0.24")));
        assert_eq!(q_peak.cache_write_per_mtok, Some(multiplier("1.5")));

        // 交叉价格分支：逐维取 max(2,1)=2, max(4,8)=8, max(0.3,0.1)=0.3, max(0.5,1.2)=1.2
        let crossed_expr = r#"minute("Asia/Shanghai") < 30 ? tier("a", p * 2 + c * 4 + cr * 0.3 + cc * 0.5) : tier("b", p * 1 + c * 8 + cr * 0.1 + cc * 1.2)"#;
        let q_cross = parse_token_billing_expr(crossed_expr).expect("crossed dim upper bound");
        assert_eq!(q_cross.input_per_mtok, Some(multiplier("2")));
        assert_eq!(q_cross.output_per_mtok, Some(multiplier("8")));
        assert_eq!(q_cross.cache_read_per_mtok, Some(multiplier("0.3")));
        assert_eq!(q_cross.cache_write_per_mtok, Some(multiplier("1.2")));

        // 未识别布尔条件（如 is_peak）：绝不当作上下文条件选低价真分支，必须逐维保守取上界
        let unknown_cond =
            r#"is_peak ? tier("off_peak", p * 1 + c * 4) : tier("peak", p * 2 + c * 8)"#;
        let q_unknown = parse_token_billing_expr(unknown_cond).expect("unknown cond upper bound");
        assert_eq!(q_unknown.input_per_mtok, Some(multiplier("2")));
        assert_eq!(q_unknown.output_per_mtok, Some(multiplier("8")));

        // 4. 固定按次表达式不应误识别为 Token 单价
        assert!(parse_token_billing_expr("fixed(0.05)").is_none());

        // 5. 完整 New API /api/pricing 中 tiered_expr 优先于占位 model_ratio: 37.5
        let pricing_body = json!({
            "success": true,
            "data": [
                {
                    "model_name": "gpt-5.4",
                    "quota_type": 0,
                    "model_ratio": 37.5,
                    "completion_ratio": 1,
                    "billing_mode": "tiered_expr",
                    "billing_expr": ctx_expr
                }
            ]
        });
        let catalog = parse_new_api_pricing_body(pricing_body.to_string().as_bytes()).unwrap();
        let quote = catalog.lookup_quote("gpt-5.4").expect("gpt-5.4 quote");
        assert_eq!(quote.input_per_mtok, Some(multiplier("2.5")));
        assert_eq!(quote.output_per_mtok, Some(multiplier("15")));
        assert_eq!(quote.cache_read_per_mtok, Some(multiplier("0.25")));
        assert_eq!(quote.cache_write_per_mtok, Some(multiplier("3.125")));

        // 6. 含音频附加项（ai / ao / ac）的多模态线性表达式应正确提取文本与缓存读单价
        let audio_quote = parse_token_billing_expr(
            r#"tier("base", p * 3 + c * 15 + cr * 0.15 + ai * 3 + ao * 12 + ac * 0.15)"#,
        )
        .expect("multimodal token expr");
        assert_eq!(audio_quote.input_per_mtok, Some(multiplier("3")));
        assert_eq!(audio_quote.output_per_mtok, Some(multiplier("15")));
        assert_eq!(audio_quote.cache_read_per_mtok, Some(multiplier("0.15")));
        // 仅有音频项缺少文本输入/输出或系数非法时仍必须拒绝
        assert!(parse_token_billing_expr(r#"tier("base", ai * 3)"#).is_none());
        assert!(parse_token_billing_expr(r#"tier("base", p * 3 + c * 15 + ai * bad)"#).is_none());
    }

    #[test]
    fn parse_sub2api_usage_items_extracts_base_prices_and_filters_outliers() {
        let items = vec![
            // 标准 Sub2API 预乘前日志（group_id=12 命中 hint），精确反推 3 / 15 / 0.3 / 3.75
            json!({
                "model": "claude-sonnet-4-6",
                "group_id": 12,
                "billing_mode": "token",
                "input_tokens": 10_000,
                "output_tokens": 2_000,
                "cache_read_tokens": 50_000,
                "cache_creation_tokens": 4_000,
                "cache_creation_5m_tokens": 4_000,
                "cache_creation_1h_tokens": 0,
                "input_cost": 0.029999998,
                "output_cost": 0.03,
                "cache_read_cost": 0.015,
                "cache_creation_cost": 0.015,
                "total_cost": 0.089999998,
                "actual_cost": 0.044999999,
                "rate_multiplier": 0.5,
                "service_tier_multiplier": 1.0,
                "inflight": false,
                "long_context_billing_applied": false,
                "cache_ttl_overridden": false,
                "image_count": 0
            }),
            // 不同 group_id 的更大数据量记录，不应覆盖同 group_id 的样本
            json!({
                "model": "claude-sonnet-4-6",
                "group_id": 99,
                "billing_mode": "token",
                "input_tokens": 500_000,
                "output_tokens": 100_000,
                "input_cost": 5.0,
                "output_cost": 2.5,
                "total_cost": 7.5,
                "actual_cost": 7.5,
                "rate_multiplier": 1.0
            }),
            // 含 1h 缓存写入的记录：允许采集 input/output，但不应污染 5m cache_write
            json!({
                "model": "claude-opus-4-6",
                "group_id": 12,
                "input_tokens": 20_000,
                "output_tokens": 5_000,
                "cache_creation_tokens": 10_000,
                "cache_creation_1h_tokens": 10_000,
                "input_cost": 0.1,
                "output_cost": 0.125,
                "cache_creation_cost": 0.1,
                "total_cost": 0.325,
                "actual_cost": 0.325,
                "rate_multiplier": 1.0
            }),
            // 各类异常记录必须跳过：inflight / long_context / image / service_tier!=1 / per_request
            json!({
                "model": "should-skip-inflight",
                "input_tokens": 10_000,
                "input_cost": 0.05,
                "total_cost": 0.05,
                "actual_cost": 0.05,
                "rate_multiplier": 1.0,
                "inflight": true
            }),
            json!({
                "model": "should-skip-long-ctx",
                "input_tokens": 300_000,
                "input_cost": 3.0,
                "total_cost": 3.0,
                "actual_cost": 3.0,
                "rate_multiplier": 1.0,
                "long_context_billing_applied": true
            }),
            json!({
                "model": "should-skip-image",
                "input_tokens": 10_000,
                "input_cost": 0.05,
                "total_cost": 0.05,
                "actual_cost": 0.05,
                "rate_multiplier": 1.0,
                "image_count": 1
            }),
            json!({
                "model": "should-skip-priority",
                "input_tokens": 10_000,
                "input_cost": 0.05,
                "total_cost": 0.05,
                "actual_cost": 0.05,
                "rate_multiplier": 1.0,
                "service_tier_multiplier": 2.0
            }),
            // 二开站点（分项成本已是乘后 actual_cost）：按 rate_multiplier=0.5 还原基础单价 2 / 8
            json!({
                "model": "deepseek-v3.2",
                "group_id": 12,
                "input_tokens": 100_000,
                "output_tokens": 50_000,
                "input_cost": 0.1,
                "output_cost": 0.2,
                "total_cost": 0.6,
                "actual_cost": 0.3,
                "rate_multiplier": 0.5
            }),
            // 小额乘后分项样本：不能因宽松绝对容差误判为 scale=1（0.0025/0.025），必须准确还原为 0.005/0.05
            json!({
                "model": "tiny-post-mult",
                "group_id": 12,
                "input_tokens": 100,
                "output_tokens": 10,
                "input_cost": 0.00000025,
                "output_cost": 0.00000025,
                "total_cost": 0.000001,
                "actual_cost": 0.0000005,
                "rate_multiplier": 0.5
            }),
            // 极小歧义样本（同时落在 total_cost 与 actual_cost 容差内）：必须跳过，不得猜测 scale=1
            json!({
                "model": "tiny-ambiguous",
                "group_id": 12,
                "input_tokens": 100,
                "output_tokens": 10,
                "input_cost": 0.00000000025,
                "output_cost": 0.00000000025,
                "total_cost": 0.000000001,
                "actual_cost": 0.0000000005,
                "rate_multiplier": 0.5
            }),
            // 大小写不同的模型 ID 必须分开聚合，互不覆盖
            json!({
                "model": "Model-A",
                "group_id": 12,
                "input_tokens": 1_000,
                "input_cost": 0.003,
                "total_cost": 0.003,
                "actual_cost": 0.003,
                "rate_multiplier": 1.0
            }),
            json!({
                "model": "model-a",
                "group_id": 12,
                "input_tokens": 2_000,
                "input_cost": 0.012,
                "total_cost": 0.012,
                "actual_cost": 0.012,
                "rate_multiplier": 1.0
            }),
            // 先有有效小样本（3 USD/MTok），后有更大 Token 但超限异常样本（20000 USD/MTok）：不得被异常样本覆盖丢弃
            json!({
                "model": "valid-before-outlier",
                "group_id": 12,
                "input_tokens": 1_000,
                "input_cost": 0.003,
                "total_cost": 0.003,
                "actual_cost": 0.003,
                "rate_multiplier": 1.0
            }),
            json!({
                "model": "valid-before-outlier",
                "group_id": 12,
                "input_tokens": 2_000,
                "input_cost": 40.0,
                "total_cost": 40.0,
                "actual_cost": 40.0,
                "rate_multiplier": 1.0
            }),
        ];

        let hint = Sub2ApiPlazaHint {
            group_id: Some(12),
            ..Default::default()
        };
        let catalog = parse_sub2api_usage_items(&items, &hint);

        let sonnet = catalog
            .lookup_quote("claude-sonnet-4-6")
            .expect("sonnet quote");
        assert_eq!(sonnet.input_per_mtok, Some(multiplier("3")));
        assert_eq!(sonnet.output_per_mtok, Some(multiplier("15")));
        assert_eq!(sonnet.cache_read_per_mtok, Some(multiplier("0.3")));
        assert_eq!(sonnet.cache_write_per_mtok, Some(multiplier("3.75")));

        let opus = catalog.lookup_quote("claude-opus-4-6").expect("opus quote");
        assert_eq!(opus.input_per_mtok, Some(multiplier("5")));
        assert_eq!(opus.output_per_mtok, Some(multiplier("25")));
        assert_eq!(opus.cache_write_per_mtok, None);

        let ds = catalog.lookup_quote("deepseek-v3.2").expect("ds quote");
        assert_eq!(ds.input_per_mtok, Some(multiplier("2")));
        assert_eq!(ds.output_per_mtok, Some(multiplier("8")));

        let tiny = catalog
            .lookup_quote("tiny-post-mult")
            .expect("tiny-post-mult quote");
        assert_eq!(tiny.input_per_mtok, Some(multiplier("0.005")));
        assert_eq!(tiny.output_per_mtok, Some(multiplier("0.05")));
        assert!(catalog.lookup_quote("tiny-ambiguous").is_none());

        assert!(catalog.lookup_quote("should-skip-inflight").is_none());
        assert!(catalog.lookup_quote("should-skip-long-ctx").is_none());
        assert!(catalog.lookup_quote("should-skip-image").is_none());
        assert!(catalog.lookup_quote("should-skip-priority").is_none());
        let preserved = catalog
            .lookup_quote("valid-before-outlier")
            .expect("outlier must not overwrite earlier valid sample");
        assert_eq!(preserved.input_per_mtok, Some(multiplier("3")));

        assert_eq!(
            catalog.lookup_quote("Model-A").unwrap().input_per_mtok,
            Some(multiplier("3"))
        );
        assert_eq!(
            catalog.lookup_quote("model-a").unwrap().input_per_mtok,
            Some(multiplier("6"))
        );
    }

    #[test]
    fn plaza_group_disambiguation_handles_cjk_keywords_and_negation() {
        let plaza_body = serde_json::to_vec(&json!({
            "code": 0,
            "data": {
                "groups": [
                    {
                        "id": 363,
                        "name": "AI 图像新模【多源】",
                        "description": "多源生图按张明价（1×无附加倍率）：GPT-Image-2/2.5/2.6 0.06/张",
                        "rate_multiplier": 1,
                        "models": [
                            {"id": "gpt-image-2", "pricing": {"billing_mode": "image", "per_request_price": 0.06}},
                            {"id": "gpt-image-2.5-flare", "pricing": {"billing_mode": "image", "per_request_price": 0.06}},
                            {"id": "gpt-image-2.6-flare", "pricing": {"billing_mode": "image", "per_request_price": 0.06}}
                        ]
                    },
                    {
                        "id": 373,
                        "name": "GPT 原生生图【4K · C2PA 签名】",
                        "description": "OpenAI 原生尺寸直出生图（带 C2PA 官方签名，非超分，1×无附加倍率，统一 0.03/张）",
                        "rate_multiplier": 1,
                        "models": [
                            {"id": "gpt-image-1", "pricing": {"billing_mode": "image", "per_request_price": 0.03}},
                            {"id": "gpt-image-2", "pricing": {"billing_mode": "image", "per_request_price": 0.03}},
                            {"id": "gpt-image-2.5-flare", "pricing": {"billing_mode": "image", "per_request_price": 0.03}},
                            {"id": "gpt-image-2.6-flare", "pricing": {"billing_mode": "image", "per_request_price": 0.03}}
                        ]
                    },
                    {
                        "id": 113,
                        "name": "image 1K(高质量超分",
                        "description": "GPT Image 高质量超分生图（1×无附加倍率，1K/2K/4K 统一 0.012/张）",
                        "rate_multiplier": 1,
                        "models": [
                            {"id": "gpt-image-2", "pricing": {"billing_mode": "image", "per_request_price": 0.012}},
                            {"id": "gpt-image-2.5-flare", "pricing": {"billing_mode": "image", "per_request_price": 0.012}},
                            {"id": "gpt-image-2.6-flare", "pricing": {"billing_mode": "image", "per_request_price": 0.012}}
                        ]
                    }
                ]
            }
        }))
        .unwrap();

        let selected_models = vec![
            "gpt-image-1".to_string(),
            "gpt-image-2".to_string(),
            "gpt-image-2.5-flare".to_string(),
            "gpt-image-2.6-flare".to_string(),
        ];

        // 账号名为「超分生图」：即使 Group 373 多了 1 个 gpt-image-1 重合，也必须命中 Group 113（0.012）而非标明“非超分”的 Group 373（0.03）。
        let upscaled = parse_sub2api_plaza_body(
            &plaza_body,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("1")),
                account_name: Some("relay-超分生图"),
                account_models: &selected_models,
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            upscaled.lookup("gpt-image-2"),
            Some(Some(multiplier("0.012")))
        );
        assert_eq!(
            upscaled.lookup("gpt-image-2.5-flare"),
            Some(Some(multiplier("0.012")))
        );

        // 账号名为「image原生 2/4k」：命中 Group 373（0.03）。
        let native_4k = parse_sub2api_plaza_body(
            &plaza_body,
            &Sub2ApiPlazaHint {
                rate_hint: Some(multiplier("1")),
                account_name: Some("relay-image原生 2/4k"),
                account_models: &selected_models,
                ..Sub2ApiPlazaHint::default()
            },
        )
        .unwrap();
        assert_eq!(
            native_4k.lookup("gpt-image-2"),
            Some(Some(multiplier("0.03")))
        );
        assert_eq!(
            native_4k.lookup("gpt-image-1"),
            Some(Some(multiplier("0.03")))
        );

        // 窗口否定词测试：「支持原生，不支持超分」不得被误判为肯定命中「超分」
        assert_eq!(
            keyword_polarity_in_text("支持原生，不支持超分", "超分"),
            (false, true)
        );
        assert_eq!(
            keyword_polarity_in_text("支持原生，不支持超分", "原生"),
            (true, false)
        );
        assert_eq!(
            keyword_polarity_in_text("1×无附加倍率，支持超分", "超分"),
            (true, false)
        );
    }

    #[test]
    fn parse_sub2api_public_aliases_and_apex_origin() {
        let body = json!({
            "code": 0,
            "data": {
                "api_base_url": "https://panel.example.com/",
                "custom_endpoints": [
                    {"name": "推理主域", "endpoint": "https://edge.example.top/"},
                    {"name": "重复项", "endpoint": "HTTPS://EDGE.EXAMPLE.TOP/v1"},
                    {"name": "子域", "endpoint": "https://api.panel.example.com"},
                    {"name": "含内嵌凭据必须被拒", "endpoint": "https://user:pass@evil.example.com"},
                    {"name": "非法协议必须被拒", "endpoint": "ftp://bad.example.com"}
                ]
            }
        });
        let aliases =
            parse_sub2api_public_aliases(body.to_string().as_bytes(), "https://panel.example.com");
        assert_eq!(
            aliases,
            vec![
                "https://api.panel.example.com".to_string(),
                "https://edge.example.top".to_string(),
            ]
        );

        assert_eq!(
            derive_apex_origin("https://api.example.top/v1"),
            Some("https://example.top".to_string())
        );
        assert_eq!(
            derive_apex_origin("https://api.example.com"),
            Some("https://example.com".to_string())
        );
        assert_eq!(derive_apex_origin("https://example.top"), None);
        assert_eq!(derive_apex_origin("http://127.0.0.1:8080"), None);
        assert!(is_not_found_error(&anyhow::Error::new(HttpStatus(404))));
        assert!(is_not_found_error(&anyhow::Error::new(HttpStatus(405))));
        assert!(!is_not_found_error(&anyhow::Error::new(HttpStatus(401))));
    }

    #[test]
    fn sub2api_audio_pricing_tiers_parse_canonically_without_duplicate_labels() {
        // 1) 同时包含 audio_pricing 与中文展示 intervals：仅保留 4 个规范英文键。
        let pricing_full = json!({
            "billing_mode": "per_request",
            "per_request_price": 0.08,
            "pricing_currency": "USD",
            "audio_pricing": {
                "step_characters": 800,
                "step_price": 0.08,
                "dubbing_price_per_minute": 0.18,
                "translation_price_per_minute": 0.30,
                "separation_price_per_minute": 0.12
            },
            "intervals": [
                {"tier_label": "每800字", "per_request_price": 0.08},
                {"tier_label": "视频重配音/分", "per_request_price": 0.18},
                {"tier_label": "翻译配音/分/语种", "per_request_price": 0.30},
                {"tier_label": "音频分轨/分", "per_request_price": 0.12}
            ]
        });
        let direct = extract_sub2api_pricing_object(&pricing_full);
        let quote_full = extract_sub2api_model_quote(&pricing_full, direct).unwrap();
        assert_eq!(quote_full.call_price, Some(multiplier("0.08")));
        assert_eq!(quote_full.call_price_tiers.len(), 4);
        assert_eq!(
            quote_full.call_price_tiers.get("audio_generation"),
            Some(&multiplier("0.08"))
        );
        assert_eq!(
            quote_full.call_price_tiers.get("video_dubbing"),
            Some(&multiplier("0.18"))
        );
        assert_eq!(
            quote_full.call_price_tiers.get("video_translation_dubbing"),
            Some(&multiplier("0.30"))
        );
        assert_eq!(
            quote_full.call_price_tiers.get("audio_separation"),
            Some(&multiplier("0.12"))
        );
        assert!(!quote_full.call_price_tiers.contains_key("每800字"));
        assert!(!quote_full.call_price_tiers.contains_key("视频重配音/分"));

        // 2) 仅含 audio_pricing（无 per_request_price）：call_price 自动取 step_price。
        let pricing_audio_only = json!({
            "billing_mode": "per_request",
            "pricing_currency": "USD",
            "audio_pricing": {
                "step_characters": 800,
                "step_price": 0.06,
                "dubbing_price_per_minute": 0.18
            }
        });
        let step_default = extract_sub2api_pricing_object(&pricing_audio_only);
        assert_eq!(step_default, Some(multiplier("0.06")));
        let quote_audio_only =
            extract_sub2api_model_quote(&pricing_audio_only, step_default).unwrap();
        assert_eq!(quote_audio_only.call_price, Some(multiplier("0.06")));
        assert_eq!(quote_audio_only.call_price_tiers.len(), 2);

        // 3) 不含 audio_pricing，仅含中文 intervals：经 normalize_tier_label 归一为规范键。
        let pricing_labels_only = json!({
            "billing_mode": "per_request",
            "pricing_currency": "USD",
            "intervals": [
                {"tier_label": "视频重配音/分", "per_request_price": 0.18},
                {"tier_label": "翻译配音/分/语种", "per_request_price": 0.30},
                {"tier_label": "音频分轨/分", "per_request_price": 0.12}
            ]
        });
        let labels_default = extract_sub2api_pricing_object(&pricing_labels_only);
        let quote_labels =
            extract_sub2api_model_quote(&pricing_labels_only, labels_default).unwrap();
        assert_eq!(
            quote_labels.call_price_tiers.get("video_dubbing"),
            Some(&multiplier("0.18"))
        );
        assert_eq!(
            quote_labels
                .call_price_tiers
                .get("video_translation_dubbing"),
            Some(&multiplier("0.30"))
        );
        assert_eq!(
            quote_labels.call_price_tiers.get("audio_separation"),
            Some(&multiplier("0.12"))
        );

        // 4) 部分结构化 audio_pricing（含无效字段）与有效 intervals 共存：
        //    缺失/无效字段从 intervals 补齐，同名键以结构化价格为准，并过滤中文展示标签。
        let pricing_partial = json!({
            "billing_mode": "per_request",
            "per_request_price": 0.08,
            "pricing_currency": "USD",
            "audio_pricing": {
                "step_characters": 800,
                "step_price": 0.09,
                "dubbing_price_per_minute": null,
                "translation_price_per_minute": "not-a-number"
            },
            "intervals": [
                {"tier_label": "每800字", "per_request_price": 0.08},
                {"tier_label": "audio_generation", "per_request_price": 0.07},
                {"tier_label": "video_dubbing", "per_request_price": 0.18},
                {"tier_label": "翻译配音/分/语种", "per_request_price": 0.30},
                {"tier_label": "音频分轨/分", "per_request_price": 0.12}
            ]
        });
        let partial_default = extract_sub2api_pricing_object(&pricing_partial);
        let quote_partial = extract_sub2api_model_quote(&pricing_partial, partial_default).unwrap();
        assert_eq!(quote_partial.call_price_tiers.len(), 4);
        assert_eq!(
            quote_partial.call_price_tiers.get("audio_generation"),
            Some(&multiplier("0.09"))
        );
        assert_eq!(
            quote_partial.call_price_tiers.get("video_dubbing"),
            Some(&multiplier("0.18"))
        );
        assert_eq!(
            quote_partial
                .call_price_tiers
                .get("video_translation_dubbing"),
            Some(&multiplier("0.30"))
        );
        assert_eq!(
            quote_partial.call_price_tiers.get("audio_separation"),
            Some(&multiplier("0.12"))
        );
        assert!(!quote_partial.call_price_tiers.contains_key("每800字"));
        assert!(
            !quote_partial
                .call_price_tiers
                .contains_key("翻译配音/分/语种")
        );
    }
}
