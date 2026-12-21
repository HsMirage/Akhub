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

use std::collections::HashMap;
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
    extract_sub2api_pricing_object, parse_json_price,
};
use crate::security::{Cipher, url_guard};
use crate::storage::Store;
use crate::upstream::UpstreamClient;

/// `app_settings` 中非敏感下游定价配置的键。
pub const SETTINGS_KEY: &str = "downstream_pricing";
/// `app_settings` 中已密封的下游管理员令牌键（与本机主密钥绑定，不随备份导出）。
pub const TOKEN_KEY: &str = "downstream_pricing_token";

/// 下游广场响应体上限（8 MiB）。
const MAX_DOWNSTREAM_BODY: usize = 8 * 1024 * 1024;
/// 拉取超时（秒）。
const FETCH_TIMEOUT: Duration = Duration::from_secs(15);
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

/// 内存中的下游定价不可变快照。
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub enabled: bool,
    pub source_origin: Option<String>,
    pub cny_per_usd: Multiplier,
    pub max_stale_secs: u64,
    pub peak_tz_offset_secs: i64,
    pub groups: Vec<DownstreamGroup>,
    by_id: HashMap<i64, usize>,
    by_name: HashMap<String, usize>,
    pub refreshed_at: Option<i64>,
    pub last_error: Option<String>,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self::disabled()
    }
}

impl Snapshot {
    fn from_groups(cfg: &Config, groups: Vec<DownstreamGroup>, refreshed_at: i64) -> Self {
        let mut by_id = HashMap::with_capacity(groups.len());
        let mut by_name = HashMap::with_capacity(groups.len());
        for (idx, g) in groups.iter().enumerate() {
            if g.id > 0 {
                by_id.insert(g.id, idx);
            }
            let norm = g.name.trim().to_ascii_lowercase();
            if !norm.is_empty() {
                by_name.entry(norm).or_insert(idx);
            }
        }
        Self {
            enabled: cfg.enabled,
            source_origin: origin_key(&cfg.base_url),
            cny_per_usd: cfg.cny_per_usd,
            max_stale_secs: cfg.max_stale_secs,
            peak_tz_offset_secs: cfg.peak_tz_offset_secs(),
            groups,
            by_id,
            by_name,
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
            groups: Vec::new(),
            by_id: HashMap::new(),
            by_name: HashMap::new(),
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

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// 评估单个上游目标在给定逻辑模型上是否高于下游 Sub2API 售价。
    ///
    /// 返回 `Some(可读拒绝原因)` 表示必须停止调用该目标；`None` 表示放行。
    pub fn evaluate_target(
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
            .or_else(|| dg.find_model(&target.target.upstream_model));

        let upstream_call_base = target.base_call_price().map(|(p, _)| p);
        let upstream_quote = &target.upstream_price;
        let is_per_call_model = dm.is_some_and(|m| m.quote.billing_mode.is_per_call())
            || upstream_quote.billing_mode.is_per_call()
            || (upstream_call_base.is_some()
                && dm.is_none_or(|m| m.quote.billing_mode != PriceBillingMode::Token));

        // 1. 非按次/图片模型：上游有效倍率高于下游分组生效倍率时停止调用（含零倍率下游分组）。
        if !is_per_call_model {
            let down_mult = dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
            if upstream_effective_mult > down_mult {
                return Some(format!(
                    "账号「{}」有效倍率 {upstream_effective_mult} 高于下游分组「{}」倍率 {down_mult}",
                    target.account.name, dg.name
                ));
            }
        }

        let dm = dm?;
        let tz = snap.peak_tz_offset_secs;
        let down_model_mult = dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, tz);

        // 2. 按次 / 图片模型绝对单价对比（USD 定点比较：成本向上取整，售价向下取整；零售价视作有效 0 价）。
        if dm.quote.billing_mode.is_per_call()
            && let (Some(up_base), Some(down_base)) = (upstream_call_base, dm.quote.call_price)
            && up_base > Multiplier::ZERO
            && down_base >= Multiplier::ZERO
        {
            let up_eff_raw = up_base.mul_ceil(upstream_effective_mult);
            let up_usd = convert_cost_to_usd(
                up_eff_raw,
                upstream_quote.normalized_currency(),
                snap.cny_per_usd,
            );
            let down_eff_raw = mul_floor(down_base, down_model_mult);
            let down_usd = convert_sell_to_usd(
                down_eff_raw,
                dm.quote.normalized_currency(),
                snap.cny_per_usd,
            );
            if let (Some(cost), Some(sell)) = (up_usd, down_usd)
                && cost > sell
            {
                return Some(format!(
                    "账号「{}」模型 {logical_model_name} 按次价 ${cost} 高于下游「{}」售价 ${sell}",
                    target.account.name, dg.name
                ));
            }
        }

        // 3. Token 模型逐项绝对单价对比（捕获“低倍率但虚高基准价”倒挂陷阱）。
        if dm.quote.billing_mode == PriceBillingMode::Token
            && upstream_quote.billing_mode == PriceBillingMode::Token
        {
            let dims = [
                (
                    "输入价",
                    upstream_quote.input_per_mtok,
                    dm.quote.input_per_mtok,
                ),
                (
                    "输出价",
                    upstream_quote.output_per_mtok,
                    dm.quote.output_per_mtok,
                ),
                (
                    "缓存读价",
                    upstream_quote.cache_read_per_mtok,
                    dm.quote.cache_read_per_mtok,
                ),
                (
                    "缓存写价",
                    upstream_quote.cache_write_per_mtok,
                    dm.quote.cache_write_per_mtok,
                ),
            ];
            for (label, up_opt, down_opt) in dims {
                let (Some(up_base), Some(down_base)) = (up_opt, down_opt) else {
                    continue;
                };
                if up_base <= Multiplier::ZERO || down_base < Multiplier::ZERO {
                    continue;
                }
                let up_eff_raw = up_base.mul_ceil(upstream_effective_mult);
                let down_eff_raw = mul_floor(down_base, down_model_mult);
                let up_usd = convert_cost_to_usd(
                    up_eff_raw,
                    upstream_quote.normalized_currency(),
                    snap.cny_per_usd,
                );
                let down_usd = convert_sell_to_usd(
                    down_eff_raw,
                    dm.quote.normalized_currency(),
                    snap.cny_per_usd,
                );
                if let (Some(cost), Some(sell)) = (up_usd, down_usd)
                    && cost > sell
                {
                    return Some(format!(
                        "账号「{}」模型 {logical_model_name} {label} ${cost}/MTok 高于下游「{}」售价 ${sell}/MTok",
                        target.account.name, dg.name
                    ));
                }
            }
        }

        None
    }
}

/// 进程级下游定价快照注册表（带配置代次防止过期刷新覆盖新决策）。
pub struct Registry {
    current: ArcSwap<Snapshot>,
    generation: std::sync::atomic::AtomicU64,
    commit_lock: Mutex<()>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub fn new() -> Self {
        Self {
            current: ArcSwap::from_pointee(Snapshot::disabled()),
            generation: std::sync::atomic::AtomicU64::new(0),
            commit_lock: Mutex::new(()),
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
        self.replace_success_locked(current_gen, cfg, groups, now_unix);
    }

    pub fn replace_success_if_gen(
        &self,
        expected_gen: u64,
        cfg: &Config,
        groups: Vec<DownstreamGroup>,
        now_unix: i64,
    ) -> bool {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.generation() != expected_gen {
            return false;
        }
        self.replace_success_locked(expected_gen, cfg, groups, now_unix);
        true
    }

    fn replace_success_locked(
        &self,
        _gen: u64,
        cfg: &Config,
        groups: Vec<DownstreamGroup>,
        now_unix: i64,
    ) {
        let next_origin = origin_key(&cfg.base_url);
        let prev = self.current.load_full();
        // 同源刷新若异常返回空分组列表，保留原快照并记录错误，避免静默取消门控保护。
        if groups.is_empty() && prev.source_origin == next_origin && !prev.groups.is_empty() {
            let mut next = (*prev).clone();
            next.enabled = cfg.enabled;
            next.cny_per_usd = cfg.cny_per_usd;
            next.max_stale_secs = cfg.max_stale_secs;
            next.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
            next.last_error = Some("下游 Sub2API 返回空分组列表，已保留原快照".to_string());
            self.current.store(Arc::new(next));
            return;
        }
        self.current
            .store(Arc::new(Snapshot::from_groups(cfg, groups, now_unix)));
    }

    pub fn replace_disabled(&self, cfg: &Config) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.bump_generation();
        let mut snap = Snapshot::disabled();
        snap.cny_per_usd = cfg.cny_per_usd;
        snap.max_stale_secs = cfg.max_stale_secs;
        snap.peak_tz_offset_secs = cfg.peak_tz_offset_secs();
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
        self.current.store(Arc::new(snap));
    }

    pub fn record_error(&self, cfg: &Config, err: String) {
        let _guard = self.commit_lock.lock().unwrap_or_else(|e| e.into_inner());
        let current_gen = self.generation();
        let _ = self.record_error_locked(current_gen, cfg, err);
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

/// 立即拉取下游 Sub2API 分组倍率与模型价格并更新注册表（提交前校验代次避免旧结果覆盖新配置）。
pub async fn refresh_once(
    store: &Store,
    cipher: &Cipher,
    upstream: &UpstreamClient,
    registry: &Registry,
) -> Result<usize> {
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

/// 调用下游 Sub2API 模型广场接口（有令牌走 `/api/v1/admin/model-plaza`，无令牌走公开 `/api/v1/model-plaza`）。
pub async fn fetch_downstream_groups(
    client: &UpstreamClient,
    cfg: &Config,
    admin_token: Option<&str>,
) -> Result<Vec<DownstreamGroup>> {
    let base = cfg.base_url.trim().trim_end_matches('/');
    let base = base
        .strip_suffix("/v1")
        .unwrap_or(base)
        .trim_end_matches('/');
    let token = admin_token.map(str::trim).filter(|s| !s.is_empty());
    ensure_transport_safe_for_token(cfg, token.is_some())?;
    let path = if token.is_some() {
        "api/v1/admin/model-plaza"
    } else {
        "api/v1/model-plaza"
    };
    let url = reqwest::Url::parse(&format!("{base}/{path}")).context("下游 Sub2API 地址非法")?;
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
            .context("请求下游 Sub2API 模型广场失败")?;
        let status = resp.status();
        if matches!(status.as_u16(), 401 | 403) && idx + 1 < auth_modes.len() {
            last_err = Some(anyhow::anyhow!("下游 Sub2API 返回 HTTP {status}"));
            continue;
        }
        if !status.is_success() {
            bail!("下游 Sub2API 模型广场返回 HTTP {status}");
        }
        if let Some(len) = resp.content_length()
            && len as usize > MAX_DOWNSTREAM_BODY
        {
            bail!("下游 Sub2API 模型广场响应体超过上限");
        }
        let bytes = read_body_capped(resp, MAX_DOWNSTREAM_BODY).await?;
        return parse_sub2api_downstream_plaza(&bytes);
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("请求下游 Sub2API 模型广场失败")))
}

async fn read_body_capped(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.context("读取下游 Sub2API 响应流失败")? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            bail!("下游 Sub2API 模型广场响应体超过上限");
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
                let Some(quote) = extract_sub2api_model_quote(pricing, call_price) else {
                    continue;
                };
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

/// 定点乘法向下取整（用于下游售价保守估计，避免把售价高估 1 micro）。
fn mul_floor(a: Multiplier, b: Multiplier) -> Multiplier {
    let product = (a.raw() as i128) * (b.raw() as i128);
    let rounded = product.div_euclid(SCALE as i128);
    Multiplier::from_raw(rounded.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
}

/// 成本币种折算为 USD（向上取整，保守不低估成本）。
fn convert_cost_to_usd(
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
fn convert_sell_to_usd(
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
            .expect("图片单价 0.03 > 下游 0.02 必须停调");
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
                input_per_mtok: None,
                output_per_mtok: Some(m("18")),
                cache_read_per_mtok: None,
                cache_write_per_mtok: None,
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
                input_per_mtok: None,
                output_per_mtok: Some(m("60")),
                cache_read_per_mtok: None,
                cache_write_per_mtok: None,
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
        assert!(
            reg.view()
                .evaluate_target(&group, &target, "gpt-6", m("0.40"), now)
                .is_none(),
            "显式 ID 999 未命中时不能误套用同名分组 ID 10"
        );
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
                            "cache_read_price": 0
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
            },
        );
        assert!(
            reg.view()
                .evaluate_target(&group, &target, "gpt-zero-cache", m("0.20"), now)
                .is_some(),
            "下游缓存读价为 0 时应拦住正成本上游"
        );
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
}
