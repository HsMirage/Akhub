//! 多协议上游余额采集与内存缓存。
//!
//! 探测顺序（按凭据层级与协议特征依次尝试）：
//! 1. Sub2API 账号钱包：`GET /api/v1/auth/me`（使用 `sub2api_sites` 会话令牌）
//! 2. New API / One-API 账号钱包：`GET /api/user/self`（账号或 `new_api_sites` 访问令牌 + `New-Api-User`）
//! 3. Sub2API Key 用量：`GET /v1/usage`（首把启用中的 API Key）
//! 4. New API / One-API 令牌用量：`GET /api/usage/token/`（优先 `user_quota.total_available`，识别 `unlimited_quota`）
//! 5. OpenAI 兼容计费：`GET /v1/dashboard/billing/subscription` + `/usage`（拦截 `1e8` 哨兵值，缺 `total_usage` 不报余额）
//!
//! 安全约束：
//! - 复用 `crate::security::url_guard` 与 `UpstreamClient::http_for(allow_private)`，严防 SSRF 与 DNS Rebinding；
//! - 禁用自动重定向，仅手动跟随同源重定向（最多 3 次，拒绝跳转登录页或跨源泄漏凭据）；
//! - 响应体严格限制在 64 KiB；
//! - 所有错误信息、`reason` 与日志均严禁包含任何凭据或密钥。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures::stream::{self, StreamExt as _};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue, LOCATION};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use sqlx::Row as _;

use crate::app::SharedState;
use crate::domain::{Account, Multiplier, MultiplierMode};
use crate::multiplier::probe::derive_apex_origin;
use crate::multiplier::refresh::interleave_by_site;
use crate::multiplier::sub2api_session::{self, SiteSessionBearer, validate_site_transport};
use crate::security::url_guard;
use crate::storage::config::{canonical_sub2api_site_key, normalize_sub2api_site};
use crate::storage::now_unix;
use crate::upstream::UpstreamClient;

/// 单次余额响应体安全上限（64 KiB）。
const MAX_BALANCE_BODY_BYTES: usize = 64 * 1024;
/// 同源重定向最大跟随次数。
const MAX_SAME_ORIGIN_REDIRECTS: usize = 3;
/// 单次余额请求超时。
const BALANCE_TIMEOUT: Duration = Duration::from_secs(10);
/// 后台 / 手动批量刷新余额的最大并发数。
pub const MAX_CONCURRENT_BALANCE_REFRESHES: usize = 6;
/// 周期性余额刷新默认间隔（10 分钟）。
pub const BALANCE_REFRESH_INTERVAL: Duration = Duration::from_secs(600);
/// 默认低余额告警阈值（USD）。
pub const DEFAULT_BALANCE_THRESHOLD_USD: f64 = 10.0;
/// New API 默认额度换算比例（`/api/status` 缺失时兜底）。
const DEFAULT_NEWAPI_QUOTA_PER_UNIT: f64 = 500_000.0;
/// New API 兼容接口返回的不限额哨兵值。
const NEWAPI_SENTINEL_LIMIT: f64 = 100_000_000.0;

/// 不提供标准余额查询接口的官方直连域名后缀。
const OFFICIAL_PROVIDER_DOMAINS: &[&str] = &[
    "openai.com",
    "anthropic.com",
    "googleapis.com",
    "deepseek.com",
    "bigmodel.cn",
    "moonshot.cn",
    "kimi.com",
    "x.ai",
    "grok.com",
    "ollama.com",
    "stepfun.com",
    "sensenova.cn",
    "unisound.com",
    "weixin.qq.com",
];

/// 单账号余额缓存条目（非 `pending`）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CachedBalance {
    /// `"ok"` | `"unlimited"` | `"unavailable"`
    pub status: String,
    pub amount: Option<String>,
    pub used_amount: Option<String>,
    pub quota_limit: Option<String>,
    pub unit: String,
    /// `"account"` | `"key"` | `""`
    pub scope: String,
    pub source_protocol: String,
    pub reason: String,
    pub fetched_at: i64,
}

/// 面向管理后台返回的账号余额快照。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AccountBalanceSnapshot {
    pub account_id: String,
    pub account_name: String,
    pub group_id: String,
    pub group_name: String,
    /// 归一化后的上游站点键（按 API 地址归并同一网站，避免重复显示）。
    pub site_key: String,
    /// 面向展示的站点标签（剥离协议前缀；空值时回退账号名）。
    pub site_label: String,
    /// `"ok"` | `"unlimited"` | `"unavailable"` | `"pending"`
    pub status: String,
    pub amount: Option<String>,
    pub used_amount: Option<String>,
    pub quota_limit: Option<String>,
    pub unit: String,
    /// `"account"` | `"key"` | `""`
    pub scope: String,
    pub reason: String,
    pub is_low: bool,
    pub fetched_at: Option<i64>,
    /// 单调递增的缓存修订号（未失效 `pending` 为 `0`，失效后为墓碑水位线）。
    pub revision: u64,
    /// 当前进程余额缓存实例 ID，用于区分服务重启前后的响应。
    pub instance_id: String,
    /// 当前进程余额缓存启动时间（Unix 毫秒），用于判定新旧实例。
    pub started_at_ms: i64,
}

/// 余额缓存读取快照（含单调递增修订号及产出该余额时的站点归属）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceCacheRecord {
    pub balance: CachedBalance,
    pub revision: u64,
    pub site_key: Option<String>,
    pub site_label: Option<String>,
}

/// 余额缓存只读视图（含实例标识与失效墓碑水位线）。
#[derive(Debug, Clone)]
pub struct BalanceCacheView {
    pub instance_id: String,
    pub started_at_ms: i64,
    pub entries: HashMap<String, BalanceCacheRecord>,
    applied_gen: HashMap<String, u64>,
    global_fence: u64,
}

impl BalanceCacheView {
    pub fn empty() -> Self {
        Self {
            instance_id: String::new(),
            started_at_ms: 0,
            entries: HashMap::new(),
            applied_gen: HashMap::new(),
            global_fence: 0,
        }
    }

    /// 返回该账号当前应携带的修订号（命中条目取其修订号，未命中取失效墓碑水位线）。
    pub fn revision_for(&self, account_id: &str) -> u64 {
        if let Some(rec) = self.entries.get(account_id) {
            return rec.revision;
        }
        self.applied_gen
            .get(account_id)
            .copied()
            .unwrap_or(0)
            .max(self.global_fence)
    }

    /// 构造带实例 ID、启动时间与墓碑修订号的快照。
    pub fn build_snapshot(
        &self,
        account: &Account,
        group_name: &str,
        threshold_usd: f64,
        cny_per_usd: f64,
    ) -> AccountBalanceSnapshot {
        let rec = self.entries.get(&account.id);
        let revision = rec
            .map(|r| r.revision)
            .unwrap_or_else(|| self.revision_for(&account.id));
        build_snapshot_with_record(
            account,
            group_name,
            rec,
            revision,
            &self.instance_id,
            self.started_at_ms,
            threshold_usd,
            cny_per_usd,
        )
    }
}

/// 批量刷新余额响应载荷。
#[derive(Debug, Clone, Serialize)]
pub struct BalanceRefreshResult {
    pub balances: Vec<AccountBalanceSnapshot>,
    pub refreshed_at: i64,
    pub instance_id: String,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    balance: CachedBalance,
    revision: u64,
    #[allow(dead_code)]
    source_fingerprint: String,
    site_key: Option<String>,
    site_label: Option<String>,
}

#[derive(Default)]
struct BalanceCacheState {
    entries: HashMap<String, CacheEntry>,
    /// 每个账号已提交或已失效的最高修订号水位线（永不随 `retain` / `invalidate` 重置）。
    applied_gen: HashMap<String, u64>,
    /// 全量失效推进的全局水位线（永不重置）。
    global_fence: u64,
}

/// 线程安全的内存余额缓存，供盈利体检非阻塞读取。
///
/// 内置：
/// - 进程级唯一 `instance_id` + `started_at_ms`（重启后前端可识别新实例）；
/// - 缓存级单调递增的 `AtomicU64` 修订号（永不随 `retain` 或失效重置，避免停用/删除/重启用
///   引发旧在途请求覆盖新刷新结果）；
/// - 按账号与全局失效水位线 + 源配置指纹双重校验；
/// - 进程级共享并发信号量（后台 + 手动批量 + 单号合计 ≤ `MAX_CONCURRENT_BALANCE_REFRESHES`）。
pub struct BalanceCache {
    instance_id: String,
    started_at_ms: i64,
    global_seq: AtomicU64,
    state: RwLock<BalanceCacheState>,
    semaphore: Arc<tokio::sync::Semaphore>,
}

impl Default for BalanceCache {
    fn default() -> Self {
        let started_at_ms = (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        Self {
            instance_id: ulid::Ulid::generate().to_string(),
            started_at_ms,
            global_seq: AtomicU64::new(1),
            state: RwLock::new(BalanceCacheState::default()),
            semaphore: Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_BALANCE_REFRESHES,
            )),
        }
    }
}

impl BalanceCache {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn started_at_ms(&self) -> i64 {
        self.started_at_ms
    }

    /// 分配一个缓存级严格单调递增的刷新修订号（从 1 起，永不重置）。
    pub fn begin_refresh(&self, _account_id: &str) -> u64 {
        self.global_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// 仅当修订号严格高于该账号已应用水位线且不低于全局失效水位线时才写入，返回是否实际生效。
    pub fn put_if_current(
        &self,
        account_id: String,
        revision: u64,
        source_fingerprint: String,
        balance: CachedBalance,
    ) -> bool {
        self.put_if_current_with_site(
            account_id,
            revision,
            source_fingerprint,
            None,
            None,
            balance,
        )
    }

    /// 写入余额并绑定产出该余额时的归一化站点键与标签，防止并发改址后响应混用旧站点元数据。
    pub fn put_if_current_with_site(
        &self,
        account_id: String,
        revision: u64,
        source_fingerprint: String,
        site_key: Option<String>,
        site_label: Option<String>,
        balance: CachedBalance,
    ) -> bool {
        let mut guard = crate::sync::write(&self.state);
        if revision == 0 || revision < guard.global_fence {
            return false;
        }
        let applied = guard.applied_gen.get(&account_id).copied().unwrap_or(0);
        if revision <= applied {
            return false;
        }
        guard.applied_gen.insert(account_id.clone(), revision);
        guard.entries.insert(
            account_id,
            CacheEntry {
                balance,
                revision,
                source_fingerprint,
                site_key,
                site_label,
            },
        );
        true
    }

    /// 失效单个账号的余额缓存条目，并推进其水位线拦截此前在途的旧探测结果。
    pub fn invalidate(&self, account_id: &str) {
        let fence = self.global_seq.fetch_add(1, Ordering::Relaxed);
        let mut guard = crate::sync::write(&self.state);
        guard.entries.remove(account_id);
        let applied = guard.applied_gen.entry(account_id.to_string()).or_insert(0);
        if fence > *applied {
            *applied = fence;
        }
    }

    /// 失效全部账号的余额缓存条目并推进全局水位线（绝不重置 `global_seq`）。
    pub fn invalidate_all(&self) {
        let fence = self.global_seq.fetch_add(1, Ordering::Relaxed);
        let mut guard = crate::sync::write(&self.state);
        guard.entries.clear();
        guard.global_fence = guard.global_fence.max(fence);
    }

    /// 返回该账号当前失效墓碑水位线（未失效且无缓存时为 `0`）。
    pub fn tombstone_revision(&self, account_id: &str) -> u64 {
        let guard = crate::sync::read(&self.state);
        guard
            .applied_gen
            .get(account_id)
            .copied()
            .unwrap_or(0)
            .max(guard.global_fence)
    }

    /// 导出只读快照视图（含 `instance_id`、`started_at_ms` 与失效墓碑水位线）。
    pub fn view(&self) -> BalanceCacheView {
        let guard = crate::sync::read(&self.state);
        let entries = guard
            .entries
            .iter()
            .map(|(id, entry)| {
                (
                    id.clone(),
                    BalanceCacheRecord {
                        balance: entry.balance.clone(),
                        revision: entry.revision,
                        site_key: entry.site_key.clone(),
                        site_label: entry.site_label.clone(),
                    },
                )
            })
            .collect();
        BalanceCacheView {
            instance_id: self.instance_id.clone(),
            started_at_ms: self.started_at_ms,
            entries,
            applied_gen: guard.applied_gen.clone(),
            global_fence: guard.global_fence,
        }
    }

    /// 获取全局共享的余额刷新并发许可。
    pub async fn acquire_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .expect("余额刷新信号量不会被关闭")
    }

    pub fn get(&self, account_id: &str) -> Option<CachedBalance> {
        crate::sync::read(&self.state)
            .entries
            .get(account_id)
            .map(|entry| entry.balance.clone())
    }

    pub fn get_record(&self, account_id: &str) -> Option<BalanceCacheRecord> {
        crate::sync::read(&self.state)
            .entries
            .get(account_id)
            .map(|entry| BalanceCacheRecord {
                balance: entry.balance.clone(),
                revision: entry.revision,
                site_key: entry.site_key.clone(),
                site_label: entry.site_label.clone(),
            })
    }

    pub fn put(&self, account_id: String, balance: CachedBalance) {
        let revision = self.begin_refresh(&account_id);
        let _ = self.put_if_current(account_id, revision, String::new(), balance);
    }

    pub fn snapshot(&self) -> HashMap<String, BalanceCacheRecord> {
        self.view().entries
    }

    /// 仅移除非活跃账号的缓存条目，绝不重置 `global_seq` / `global_fence` / `applied_gen` 水位线。
    pub fn retain(&self, live_account_ids: &HashSet<String>) {
        let mut guard = crate::sync::write(&self.state);
        guard.entries.retain(|id, _| live_account_ids.contains(id));
    }
}

/// 归一化低余额阈值：非法值回退默认值，负数归零。
pub fn normalize_threshold(raw: f64) -> f64 {
    if raw.is_finite() {
        raw.max(0.0)
    } else {
        DEFAULT_BALANCE_THRESHOLD_USD
    }
}

/// 将给定币种的余额折算为 USD 用于低余额阈值比较。
/// 空币种与 `USD` 原样返回；`CNY` / `RMB` 按 `cny_per_usd` 折算；
/// 其他未支持币种（如 `EUR`）返回 `None`（不做跨币种误判）。
pub fn balance_to_usd(amount: f64, unit: &str, cny_per_usd: f64) -> Option<f64> {
    if !amount.is_finite() {
        return None;
    }
    let u = unit.trim();
    if u.is_empty() || u.eq_ignore_ascii_case("USD") {
        return Some(amount);
    }
    if u.eq_ignore_ascii_case("CNY") || u.eq_ignore_ascii_case("RMB") {
        return (cny_per_usd.is_finite() && cny_per_usd > 0.0).then_some(amount / cny_per_usd);
    }
    None
}

/// 读取当前生效的 `CNY/USD` 汇率（优先下游定价快照，其次持久化配置，最后默认 `7.2`）。
pub async fn current_cny_per_usd(state: &SharedState) -> f64 {
    let down_view = state.runtime.downstream.view();
    let snap = down_view.snapshot();
    if !snap.groups.is_empty() && snap.cny_per_usd > Multiplier::ZERO {
        return snap.cny_per_usd.to_f64();
    }
    if let Ok((cfg, _)) = crate::downstream::load_config(&state.store, &state.cipher).await
        && cfg.cny_per_usd > Multiplier::ZERO
    {
        return cfg.cny_per_usd.to_f64();
    }
    Multiplier::from_raw(crate::downstream::DEFAULT_CNY_PER_USD_RAW).to_f64()
}

/// 归一化站点过滤参数（剥离 query/fragment、小写 scheme/host、去末尾 `/`），不再二次剥离 `/v1`。
pub fn normalize_site_filter(raw: &str) -> String {
    strip_url_query_fragment(raw)
}

/// 将账号 API 地址归一化为站点键（小写 scheme + host，剥离 query/fragment 及末尾 `/v1`、`/v1beta`）。
pub fn site_key_of(base_url: &str) -> String {
    origin_of(base_url)
}

/// 由归一化站点键生成简洁展示标签（剥离 `https://` / `http://`；为空时回退账号名）。
pub fn site_label_of(site_key: &str, fallback_name: &str) -> String {
    let trimmed = site_key.trim().trim_end_matches('/');
    let lower = trimmed.to_ascii_lowercase();
    let stripped = ["https://", "http://"]
        .into_iter()
        .find_map(|prefix| lower.starts_with(prefix).then(|| &trimmed[prefix.len()..]))
        .unwrap_or(trimmed)
        .trim_end_matches('/');
    if stripped.is_empty() {
        fallback_name.to_string()
    } else {
        stripped.to_string()
    }
}

/// 把账号元数据与可选缓存条目标注成前端快照。
#[allow(clippy::too_many_arguments)]
pub fn build_snapshot(
    account: &Account,
    group_name: &str,
    cached: Option<&CachedBalance>,
    revision: u64,
    instance_id: &str,
    started_at_ms: i64,
    threshold_usd: f64,
    cny_per_usd: f64,
) -> AccountBalanceSnapshot {
    let threshold = normalize_threshold(threshold_usd);
    let group_id = account.group_id.clone().unwrap_or_default();
    let site_key = site_key_of(&account.base_url);
    let site_label = site_label_of(&site_key, &account.name);
    match cached {
        Some(entry) => {
            let is_low = entry.status == "ok"
                && entry
                    .amount
                    .as_deref()
                    .and_then(|s| s.parse::<f64>().ok())
                    .and_then(|val| balance_to_usd(val, &entry.unit, cny_per_usd))
                    .is_some_and(|usd| usd < threshold);
            AccountBalanceSnapshot {
                account_id: account.id.clone(),
                account_name: account.name.clone(),
                group_id,
                group_name: group_name.to_string(),
                site_key,
                site_label,
                status: entry.status.clone(),
                amount: entry.amount.clone(),
                used_amount: entry.used_amount.clone(),
                quota_limit: entry.quota_limit.clone(),
                unit: entry.unit.clone(),
                scope: entry.scope.clone(),
                reason: entry.reason.clone(),
                is_low,
                fetched_at: Some(entry.fetched_at),
                revision,
                instance_id: instance_id.to_string(),
                started_at_ms,
            }
        }
        None => AccountBalanceSnapshot {
            account_id: account.id.clone(),
            account_name: account.name.clone(),
            group_id,
            group_name: group_name.to_string(),
            site_key,
            site_label,
            status: "pending".into(),
            amount: None,
            used_amount: None,
            quota_limit: None,
            unit: "USD".into(),
            scope: String::new(),
            reason: "等待查询".into(),
            is_low: false,
            fetched_at: None,
            revision,
            instance_id: instance_id.to_string(),
            started_at_ms,
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn build_snapshot_with_record(
    account: &Account,
    group_name: &str,
    cached: Option<&BalanceCacheRecord>,
    revision: u64,
    instance_id: &str,
    started_at_ms: i64,
    threshold_usd: f64,
    cny_per_usd: f64,
) -> AccountBalanceSnapshot {
    let mut snapshot = build_snapshot(
        account,
        group_name,
        cached.map(|r| &r.balance),
        revision,
        instance_id,
        started_at_ms,
        threshold_usd,
        cny_per_usd,
    );
    if let Some(rec) = cached {
        if let Some(ref sk) = rec.site_key {
            snapshot.site_key = sk.clone();
        }
        if let Some(ref sl) = rec.site_label {
            snapshot.site_label = sl.clone();
        }
    }
    snapshot
}

#[allow(clippy::too_many_arguments)]
fn build_snapshot_from_meta(
    account: &ProbeAccountMeta,
    group_name: &str,
    cached: Option<&BalanceCacheRecord>,
    revision: u64,
    instance_id: &str,
    started_at_ms: i64,
    threshold_usd: f64,
    cny_per_usd: f64,
) -> AccountBalanceSnapshot {
    let threshold = normalize_threshold(threshold_usd);
    let group_id = account.group_id.clone().unwrap_or_default();
    let fallback_site_key = site_key_of(&account.base_url);
    let fallback_site_label = site_label_of(&fallback_site_key, &account.name);
    let site_key = cached
        .and_then(|r| r.site_key.clone())
        .unwrap_or(fallback_site_key);
    let site_label = cached
        .and_then(|r| r.site_label.clone())
        .unwrap_or(fallback_site_label);
    match cached.map(|r| &r.balance) {
        Some(entry) => {
            let is_low = entry.status == "ok"
                && entry
                    .amount
                    .as_deref()
                    .and_then(|s| s.parse::<f64>().ok())
                    .and_then(|val| balance_to_usd(val, &entry.unit, cny_per_usd))
                    .is_some_and(|usd| usd < threshold);
            AccountBalanceSnapshot {
                account_id: account.id.clone(),
                account_name: account.name.clone(),
                group_id,
                group_name: group_name.to_string(),
                site_key,
                site_label,
                status: entry.status.clone(),
                amount: entry.amount.clone(),
                used_amount: entry.used_amount.clone(),
                quota_limit: entry.quota_limit.clone(),
                unit: entry.unit.clone(),
                scope: entry.scope.clone(),
                reason: entry.reason.clone(),
                is_low,
                fetched_at: Some(entry.fetched_at),
                revision,
                instance_id: instance_id.to_string(),
                started_at_ms,
            }
        }
        None => AccountBalanceSnapshot {
            account_id: account.id.clone(),
            account_name: account.name.clone(),
            group_id,
            group_name: group_name.to_string(),
            site_key,
            site_label,
            status: "pending".into(),
            amount: None,
            used_amount: None,
            quota_limit: None,
            unit: "USD".into(),
            scope: String::new(),
            reason: "等待查询".into(),
            is_low: false,
            fetched_at: None,
            revision,
            instance_id: instance_id.to_string(),
            started_at_ms,
        },
    }
}

/// 余额列表排序：低余额优先 → 可用金额升序 → 待查/不可用/不限额 → 账号名。
pub fn sort_snapshots(items: &mut [AccountBalanceSnapshot]) {
    items.sort_by(|a, b| {
        b.is_low
            .cmp(&a.is_low)
            .then_with(|| snapshot_rank(a).cmp(&snapshot_rank(b)))
            .then_with(|| {
                if a.status == "ok" && b.status == "ok" {
                    let av = a
                        .amount
                        .as_deref()
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(f64::INFINITY);
                    let bv = b
                        .amount
                        .as_deref()
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(f64::INFINITY);
                    av.total_cmp(&bv)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| a.account_name.cmp(&b.account_name))
            .then_with(|| a.group_name.cmp(&b.group_name))
            .then_with(|| a.account_id.cmp(&b.account_id))
    });
}

fn snapshot_rank(s: &AccountBalanceSnapshot) -> u8 {
    match s.status.as_str() {
        "ok" => 0,
        "pending" => 1,
        "unavailable" => 2,
        "unlimited" => 3,
        _ => 4,
    }
}

/// 校验携带凭据的余额探测传输安全：公网拒绝明文 HTTP，内网 HTTP 需显式开启 `allow_private`。
fn validate_credential_transport(url: &Url, allow_private: bool) -> Result<(), &'static str> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("余额接口地址协议不受支持");
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("余额接口地址不能包含用户名或密码");
    }
    validate_site_transport(url, Some(allow_private)).map_err(|_| {
        if url.scheme().eq_ignore_ascii_case("http")
            && !crate::downstream::is_loopback_or_private_host(url)
        {
            "拒绝通过明文公网 HTTP 发送凭据"
        } else {
            "内网 HTTP 余额查询需开启允许内网访问"
        }
    })
}

/// 同一 SQLite 读事务快照内读取出的最小账号元数据。
#[derive(Debug, Clone)]
struct ProbeAccountMeta {
    id: String,
    group_id: Option<String>,
    name: String,
    base_url: String,
    management_url: Option<String>,
    multiplier_mode: MultiplierMode,
    new_api_user_id: Option<String>,
    allow_private_network: bool,
}

impl ProbeAccountMeta {
    fn from_account(account: &Account) -> Self {
        Self {
            id: account.id.clone(),
            group_id: account.group_id.clone(),
            name: account.name.clone(),
            base_url: account.base_url.clone(),
            management_url: account.management_url.clone(),
            multiplier_mode: account.multiplier_mode,
            new_api_user_id: account.new_api_user_id.clone(),
            allow_private_network: account.allow_private_network,
        }
    }

    fn management_url(&self) -> &str {
        self.management_url
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.base_url)
    }
}

/// 单次余额探测绑定的一致的账号快照、凭据与源配置指纹（不含明文凭据）。
struct ProbeSnapshot {
    account: ProbeAccountMeta,
    api_key: Option<String>,
    new_api_creds: Option<(String, String)>,
    sub2api_session: Option<SiteSessionBearer>,
    fingerprint: String,
}

fn compute_source_fingerprint(
    account: &ProbeAccountMeta,
    api_key: Option<&str>,
    new_api_creds: Option<&(String, String)>,
    sub2api_session: Option<&SiteSessionBearer>,
) -> String {
    let mut hasher = Sha256::new();
    let feed = |h: &mut Sha256, tag: &[u8], val: &str| {
        h.update(tag);
        h.update((val.len() as u64).to_be_bytes());
        h.update(val.as_bytes());
    };
    feed(&mut hasher, b"base", account.base_url.trim());
    feed(&mut hasher, b"mgmt", account.management_url().trim());
    feed(&mut hasher, b"mode", account.multiplier_mode.as_str());
    feed(
        &mut hasher,
        b"uid",
        account.new_api_user_id.as_deref().unwrap_or(""),
    );
    hasher.update([u8::from(account.allow_private_network)]);
    feed(&mut hasher, b"key", api_key.unwrap_or(""));
    if let Some((tok, uid)) = new_api_creds {
        feed(&mut hasher, b"nat", tok);
        feed(&mut hasher, b"nau", uid);
    } else {
        feed(&mut hasher, b"nat", "");
    }
    // 对 Sub2API 会话哈希站点根地址与 generation（不哈希轮换的 access_token，
    // 确保正常的后台自动续期不会误判源配置发生变化）。
    if let Some(sess) = sub2api_session {
        feed(&mut hasher, b"s2u", &sess.site_base_url);
        hasher.update(sess.generation.to_be_bytes());
    } else {
        feed(&mut hasher, b"s2u", "");
    }
    hex::encode(hasher.finalize())
}

struct ConsistentReadSnapshot {
    account: ProbeAccountMeta,
    api_key: Option<String>,
    new_api_creds: Option<(String, String)>,
    sub2api_site_ref: Option<(String, i64)>,
}

async fn find_sub2api_site_ref_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    raw_url: &str,
) -> anyhow::Result<Option<(String, i64)>> {
    let canonical = canonical_sub2api_site_key(raw_url);
    let normalized = normalize_sub2api_site(raw_url);
    if let Some((base_url, generation)) = sqlx::query_as::<_, (String, i64)>(
        "SELECT base_url, generation FROM sub2api_sites WHERE base_url = ?",
    )
    .bind(&canonical)
    .fetch_optional(&mut **tx)
    .await?
    {
        return Ok(Some((base_url, generation)));
    }
    if normalized != canonical
        && let Some((base_url, generation)) = sqlx::query_as::<_, (String, i64)>(
            "SELECT base_url, generation FROM sub2api_sites WHERE base_url = ?",
        )
        .bind(&normalized)
        .fetch_optional(&mut **tx)
        .await?
    {
        return Ok(Some((base_url, generation)));
    }
    let apex_key = derive_apex_origin(&canonical).map(|o| normalize_sub2api_site(&o));
    if let Some(ref apex) = apex_key
        && let Some((base_url, generation)) = sqlx::query_as::<_, (String, i64)>(
            "SELECT base_url, generation FROM sub2api_sites WHERE base_url = ?",
        )
        .bind(apex)
        .fetch_optional(&mut **tx)
        .await?
    {
        return Ok(Some((base_url, generation)));
    }
    let rows =
        sqlx::query("SELECT base_url, generation, alias_urls FROM sub2api_sites ORDER BY base_url")
            .fetch_all(&mut **tx)
            .await?;
    for row in rows {
        let base_url: String = row.try_get("base_url")?;
        let generation: i64 = row.try_get("generation")?;
        let alias_raw: Option<String> = row.try_get("alias_urls")?;
        let Some(text) = alias_raw.filter(|s| !s.trim().is_empty()) else {
            continue;
        };
        let aliases: Vec<String> = serde_json::from_str(&text).unwrap_or_default();
        if aliases.iter().any(|raw| {
            let alias = canonical_sub2api_site_key(raw);
            alias == canonical
                || alias == normalized
                || apex_key.as_deref().is_some_and(|a| alias == a)
        }) {
            return Ok(Some((base_url, generation)));
        }
    }
    Ok(None)
}

/// 在单个 SQLite 只读事务快照内原子读取账号、首把启用 API Key、New API 令牌与匹配的
/// Sub2API 站点 `(base_url, generation)`，彻底消除跨事务混用旧 URL 与新密钥的风险（CWE-200）。
async fn read_consistent_account_credentials(
    state: &SharedState,
    account_id: &str,
) -> anyhow::Result<Option<ConsistentReadSnapshot>> {
    let mut tx = state.store.reader_pool().begin().await?;
    let Some(row) = sqlx::query(
        "SELECT a.id, a.group_id, a.name, a.base_url, m.management_url,
                a.multiplier_mode, a.new_api_user_id, a.allow_private_network, a.enabled
         FROM upstream_accounts a
         LEFT JOIN account_management_urls m ON m.account_id = a.id
         WHERE a.id = ?",
    )
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(None);
    };
    let enabled: bool = row.try_get("enabled")?;
    if !enabled {
        return Ok(None);
    }
    let mode_raw: String = row.try_get("multiplier_mode")?;
    let multiplier_mode =
        MultiplierMode::parse(&mode_raw).ok_or_else(|| anyhow::anyhow!("无法识别的倍率模式"))?;
    let account = ProbeAccountMeta {
        id: row.try_get("id")?,
        group_id: row.try_get("group_id")?,
        name: row.try_get("name")?,
        base_url: row.try_get("base_url")?,
        management_url: row.try_get("management_url")?,
        multiplier_mode,
        new_api_user_id: row.try_get("new_api_user_id")?,
        allow_private_network: row.try_get("allow_private_network")?,
    };

    // 首把启用的非空 API Key。
    let sealed_keys: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT sealed_key FROM upstream_account_keys
         WHERE account_id = ? AND enabled = 1
         ORDER BY created_at, id",
    )
    .bind(&account.id)
    .fetch_all(&mut *tx)
    .await?;
    let mut api_key = None;
    for sealed in sealed_keys {
        if let Ok(plain) = state.cipher.open(&sealed)
            && let Ok(text) = String::from_utf8(plain.to_vec())
            && !text.trim().is_empty()
        {
            api_key = Some(text);
            break;
        }
    }

    // 账号级或站点级 New API 凭据（与 `refresh::new_api_credentials` 保持一致）。
    let new_api_creds = if account.multiplier_mode != MultiplierMode::Sub2Api {
        let acct_sealed: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT new_api_token FROM upstream_secrets WHERE account_id = ?")
                .bind(&account.id)
                .fetch_optional(&mut *tx)
                .await?
                .flatten();
        if let Some(sealed) = acct_sealed {
            let uid = account
                .new_api_user_id
                .clone()
                .filter(|id| !id.trim().is_empty());
            if let (Ok(plain), Some(uid)) = (state.cipher.open(&sealed), uid)
                && let Ok(tok) = String::from_utf8(plain.to_vec())
                && !tok.trim().is_empty()
            {
                Some((tok, uid))
            } else {
                None
            }
        } else {
            let site_key = account
                .management_url()
                .trim()
                .trim_end_matches('/')
                .to_ascii_lowercase();
            let site_row = sqlx::query_as::<_, (String, Vec<u8>)>(
                "SELECT user_id, sealed_token FROM new_api_sites WHERE base_url = ?",
            )
            .bind(&site_key)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some((site_uid, sealed)) = site_row
                && let Ok(plain) = state.cipher.open(&sealed)
                && let Ok(tok) = String::from_utf8(plain.to_vec())
                && !tok.trim().is_empty()
            {
                let uid = account
                    .new_api_user_id
                    .clone()
                    .filter(|id| !id.trim().is_empty())
                    .unwrap_or(site_uid);
                (!uid.trim().is_empty()).then_some((tok, uid))
            } else {
                None
            }
        }
    } else {
        None
    };

    // 同一读事务内绑定匹配的 Sub2API 站点根地址与 generation。
    let sub2api_site_ref = if account.multiplier_mode != MultiplierMode::NewApi {
        let first = find_sub2api_site_ref_in_tx(&mut tx, account.management_url()).await?;
        if first.is_some() || account.management_url() == account.base_url {
            first
        } else {
            find_sub2api_site_ref_in_tx(&mut tx, &account.base_url).await?
        }
    } else {
        None
    };

    // 只读事务在任何网络请求前结束，绝不跨 I/O 持有连接。
    let _ = tx.commit().await;
    Ok(Some(ConsistentReadSnapshot {
        account,
        api_key,
        new_api_creds,
        sub2api_site_ref,
    }))
}

async fn load_probe_snapshot(
    state: &SharedState,
    account_id: &str,
    allow_session_refresh: bool,
) -> Option<ProbeSnapshot> {
    let read_snap = match read_consistent_account_credentials(state, account_id).await {
        Ok(Some(s)) => s,
        Ok(None) => return None,
        Err(err) => {
            tracing::debug!(account_id = %account_id, error = %sanitize_reason(&err.to_string(), &[]), "读取一致性余额探测快照失败");
            return None;
        }
    };

    // 仅当解析出的站点地址与代次仍与读事务快照完全一致时才采用该会话令牌。
    let sub2api_session = if let Some((expected_base, expected_gen)) = read_snap.sub2api_site_ref {
        match sub2api_session::resolve_site_session_bearer(
            state,
            &expected_base,
            read_snap.account.allow_private_network,
            allow_session_refresh,
            None,
        )
        .await
        {
            Ok(Some(sess))
                if sess.site_base_url == expected_base && sess.generation == expected_gen =>
            {
                Some(sess)
            }
            Ok(Some(_)) => None,
            Ok(None) => None,
            Err(err) => {
                tracing::debug!(account_id = %read_snap.account.id, error = %sanitize_reason(&err.to_string(), &[]), "读取 Sub2API 站点会话失败，降级使用其他协议探测");
                None
            }
        }
    } else {
        None
    };

    let fingerprint = compute_source_fingerprint(
        &read_snap.account,
        read_snap.api_key.as_deref(),
        read_snap.new_api_creds.as_ref(),
        sub2api_session.as_ref(),
    );
    Some(ProbeSnapshot {
        account: read_snap.account,
        api_key: read_snap.api_key,
        new_api_creds: read_snap.new_api_creds,
        sub2api_session,
        fingerprint,
    })
}

async fn refresh_account_inner(
    state: &SharedState,
    account: &Account,
    revision: u64,
    allow_session_refresh: bool,
    expected_site_key: Option<&str>,
) -> Option<ProbeAccountMeta> {
    let _permit = state.runtime.balances.acquire_permit().await;
    // 获取并发许可后再在单个 SQLite 只读事务快照内重读账号与凭据，绑定目标 URL 与凭据。
    let Some(snap) = load_probe_snapshot(state, &account.id, allow_session_refresh).await else {
        state.runtime.balances.invalidate(&account.id);
        return expected_site_key
            .is_none()
            .then(|| ProbeAccountMeta::from_account(account));
    };

    let snap_site_key = site_key_of(&snap.account.base_url);
    if let Some(expected) = expected_site_key
        && snap_site_key != expected
    {
        return None;
    }
    let snap_site_label = site_label_of(&snap_site_key, &snap.account.name);

    let bal = probe_account_snapshot(state, &snap, allow_session_refresh).await;

    // 提交前再次核对账号启用状态与源配置指纹，拦截探测期间发生的改址/换密/停用。
    let commit_allowed = load_probe_snapshot(state, &snap.account.id, false)
        .await
        .is_some_and(|fresh| fresh.fingerprint == snap.fingerprint);
    if commit_allowed {
        let _ = state.runtime.balances.put_if_current_with_site(
            snap.account.id.clone(),
            revision,
            snap.fingerprint,
            Some(snap_site_key),
            Some(snap_site_label),
            bal,
        );
    }

    Some(snap.account)
}

/// 刷新单个账号余额并写入 `state.runtime.balances`（共享全局并发信号量、修订号与指纹校验）。
pub async fn refresh_account(
    state: &SharedState,
    account: &Account,
    threshold_usd: f64,
    cny_per_usd: f64,
) -> AccountBalanceSnapshot {
    let revision = state.runtime.balances.begin_refresh(&account.id);
    let fresh_acc = refresh_account_inner(state, account, revision, true, None)
        .await
        .unwrap_or_else(|| ProbeAccountMeta::from_account(account));
    let view = state.runtime.balances.view();
    let config = state.config.current();
    let group_name = fresh_acc
        .group_id
        .as_deref()
        .and_then(|gid| {
            config
                .groups
                .iter()
                .find(|g| g.group.id == gid)
                .map(|g| g.group.name.as_str())
        })
        .unwrap_or("");
    let rec = view.entries.get(&fresh_acc.id);
    let snapshot_rev = rec.map_or_else(|| view.revision_for(&fresh_acc.id), |r| r.revision);
    build_snapshot_from_meta(
        &fresh_acc,
        group_name,
        rec,
        snapshot_rev,
        &view.instance_id,
        view.started_at_ms,
        threshold_usd,
        cny_per_usd,
    )
}

fn select_accounts_for_site_filter(
    enabled_accounts: Vec<Account>,
    raw_filter: &str,
) -> Vec<Account> {
    let exact = normalize_site_filter(raw_filter);
    let exact_matches: Vec<Account> = enabled_accounts
        .iter()
        .filter(|a| site_key_of(&a.base_url) == exact)
        .cloned()
        .collect();
    if !exact_matches.is_empty() {
        return exact_matches;
    }
    let stripped = site_key_of(&exact);
    if stripped == exact {
        return Vec::new();
    }
    enabled_accounts
        .into_iter()
        .filter(|a| site_key_of(&a.base_url) == stripped)
        .collect()
}

/// 并发刷新全部已启用账号余额（或按 `site_key_filter` 仅刷新匹配站点的启用账号），
/// 共享全局并发上限 6 并写入缓存；按站点刷新时不会驱逐其他站点的缓存条目。
pub async fn refresh_all_enabled(
    state: &SharedState,
    threshold_usd: f64,
    cny_per_usd: f64,
    allow_session_refresh: bool,
    site_key_filter: Option<&str>,
) -> anyhow::Result<BalanceRefreshResult> {
    let refreshed_at = now_unix();
    let filter_raw = site_key_filter.map(str::trim).filter(|s| !s.is_empty());
    let enabled_accounts: Vec<Account> = state
        .store
        .list_accounts()
        .await?
        .into_iter()
        .filter(|a| a.enabled)
        .collect();

    let has_filter = filter_raw.is_some();
    let accounts: Vec<Account> = if let Some(raw) = filter_raw {
        select_accounts_for_site_filter(enabled_accounts, raw)
    } else {
        let live_ids: HashSet<String> = enabled_accounts.iter().map(|a| a.id.clone()).collect();
        state.runtime.balances.retain(&live_ids);
        enabled_accounts
    };

    let borrowed: Vec<&Account> = accounts.iter().collect();
    let interleaved: Vec<Account> = interleave_by_site(&borrowed, borrowed.len())
        .into_iter()
        .cloned()
        .collect();

    // 在启动流式并发前先分配缓存级单调修订号，确保排队期间发起的新单号刷新拥有更高修订号。
    let planned: Vec<(Account, u64, Option<String>)> = interleaved
        .into_iter()
        .map(|acc| {
            let revision = state.runtime.balances.begin_refresh(&acc.id);
            let expected_site_key = has_filter.then(|| site_key_of(&acc.base_url));
            (acc, revision, expected_site_key)
        })
        .collect();

    let results: Vec<ProbeAccountMeta> = stream::iter(planned.into_iter().map(
        |(acc, revision, expected_site_key)| {
            let state = Arc::clone(state);
            async move {
                refresh_account_inner(
                    &state,
                    &acc,
                    revision,
                    allow_session_refresh,
                    expected_site_key.as_deref(),
                )
                .await
            }
        },
    ))
    .buffer_unordered(MAX_CONCURRENT_BALANCE_REFRESHES)
    .filter_map(|item| async move { item })
    .collect()
    .await;

    if !has_filter && let Ok(latest) = state.store.list_accounts().await {
        let latest_live: HashSet<String> = latest
            .into_iter()
            .filter(|a| a.enabled)
            .map(|a| a.id)
            .collect();
        state.runtime.balances.retain(&latest_live);
    }

    let view = state.runtime.balances.view();
    let config = state.config.current();
    let group_names: HashMap<&str, &str> = config
        .groups
        .iter()
        .map(|g| (g.group.id.as_str(), g.group.name.as_str()))
        .collect();
    let mut snapshots: Vec<AccountBalanceSnapshot> = results
        .iter()
        .map(|acc| {
            let gname = acc
                .group_id
                .as_deref()
                .and_then(|gid| group_names.get(gid).copied())
                .unwrap_or("");
            let rec = view.entries.get(&acc.id);
            let snapshot_rev = rec.map_or_else(|| view.revision_for(&acc.id), |r| r.revision);
            build_snapshot_from_meta(
                acc,
                gname,
                rec,
                snapshot_rev,
                &view.instance_id,
                view.started_at_ms,
                threshold_usd,
                cny_per_usd,
            )
        })
        .collect();
    sort_snapshots(&mut snapshots);

    Ok(BalanceRefreshResult {
        balances: snapshots,
        refreshed_at,
        instance_id: view.instance_id,
        started_at_ms: view.started_at_ms,
    })
}

/// 采集单份一致性快照对应的余额（支持手动刷新时 Sub2API 会话 401 单次续期重试）。
async fn probe_account_snapshot(
    state: &SharedState,
    snap: &ProbeSnapshot,
    allow_session_refresh: bool,
) -> CachedBalance {
    let account = &snap.account;
    let origin_url = account.management_url();
    if is_official_provider_domain(origin_url)
        || (origin_url != account.base_url && is_official_provider_domain(&account.base_url))
    {
        return unavailable("官方直连 API 无余额查询接口");
    }

    let mut all_secrets: Vec<&str> = Vec::new();
    if let Some(k) = snap.api_key.as_deref() {
        all_secrets.push(k);
    }
    if let Some((tok, _)) = snap.new_api_creds.as_ref() {
        all_secrets.push(tok.as_str());
    }
    if let Some(sess) = snap.sub2api_session.as_ref() {
        all_secrets.push(sess.token.as_str());
    }

    let http = state.upstream.http_for(account.allow_private_network);
    let mut last_auth_me_res: Option<FetchResult> = None;
    let mut newapi_hint = account.multiplier_mode == MultiplierMode::NewApi;
    let mut extra_secret_storage: Option<String> = None;

    // 1. Sub2API 账号钱包（优先；手动刷新遇 401 且可续期时单次续期重试）。
    if account.multiplier_mode != MultiplierMode::NewApi
        && let Some(sess) = snap.sub2api_session.as_ref()
    {
        let (bal_opt, res) = try_sub2api_auth_me(
            http,
            &sess.site_base_url,
            &sess.token,
            account.allow_private_network,
            &all_secrets,
        )
        .await;
        if looks_like_newapi_header(&res.headers) || is_newapi_error_body(&res.body) {
            newapi_hint = true;
        }
        if let Some(mut bal) = bal_opt {
            bal.reason = sanitize_reason(&bal.reason, &all_secrets);
            return bal;
        }
        if allow_session_refresh
            && sess.can_refresh
            && res.status == Some(StatusCode::UNAUTHORIZED)
            && let Ok(Some(refreshed)) = sub2api_session::resolve_site_session_bearer(
                state,
                &sess.site_base_url,
                account.allow_private_network,
                true,
                Some(&sess.token),
            )
            .await
            && refreshed.site_base_url == sess.site_base_url
            && refreshed.generation == sess.generation
        {
            extra_secret_storage = Some(refreshed.token.clone());
            let mut retry_secrets = all_secrets.clone();
            if let Some(s) = extra_secret_storage.as_deref() {
                retry_secrets.push(s);
            }
            let (retry_bal, retry_res) = try_sub2api_auth_me(
                http,
                &refreshed.site_base_url,
                &refreshed.token,
                account.allow_private_network,
                &retry_secrets,
            )
            .await;
            if looks_like_newapi_header(&retry_res.headers) || is_newapi_error_body(&retry_res.body)
            {
                newapi_hint = true;
            }
            if let Some(mut bal) = retry_bal {
                bal.reason = sanitize_reason(&bal.reason, &retry_secrets);
                return bal;
            }
            last_auth_me_res = Some(retry_res);
        } else {
            last_auth_me_res = Some(res);
        }
    }

    let new_api_ref = snap
        .new_api_creds
        .as_ref()
        .map(|(tok, uid)| (tok.as_str(), uid.as_str()));
    let mode_after_hint = if newapi_hint && account.multiplier_mode == MultiplierMode::Manual {
        MultiplierMode::NewApi
    } else {
        account.multiplier_mode
    };
    let mut result = collect_balance_with_credentials(
        &state.upstream,
        origin_url,
        account.allow_private_network,
        mode_after_hint,
        None,
        new_api_ref,
        snap.api_key.as_deref(),
    )
    .await;

    // 若后续无可用 API Key / New API 凭据且 `/api/v1/auth/me` 已给出明确失败原因，优先沿用之。
    if result.status == "unavailable"
        && snap.new_api_creds.is_none()
        && snap.api_key.is_none()
        && let Some(ref res) = last_auth_me_res
    {
        result.reason = note_status_reason(res).to_string();
    }

    if let Some(s) = extra_secret_storage.as_deref() {
        all_secrets.push(s);
    }
    result.reason = sanitize_reason(&result.reason, &all_secrets);
    result
}

/// 保留反向代理挂载前缀（如 `/proxy/v1`）并拼接 `/api/v1/auth/me`。
fn sub2api_auth_me_url(site_base_url: &str) -> String {
    let trimmed = site_base_url.trim();
    let cleaned = if let Ok(mut parsed) = Url::parse(trimmed) {
        parsed.set_query(None);
        parsed.set_fragment(None);
        parsed.as_str().trim_end_matches('/').to_string()
    } else {
        let no_frag = trimmed.split('#').next().unwrap_or(trimmed);
        no_frag
            .split('?')
            .next()
            .unwrap_or(no_frag)
            .trim_end_matches('/')
            .to_string()
    };
    format!("{cleaned}/api/v1/auth/me")
}

async fn try_sub2api_auth_me(
    http: &Client,
    site_base_url: &str,
    bearer: &str,
    allow_private: bool,
    secrets: &[&str],
) -> (Option<CachedBalance>, FetchResult) {
    let url = sub2api_auth_me_url(site_base_url);
    let res = get_same_origin(
        http,
        &url,
        AuthHeader::Bearer(bearer),
        None,
        allow_private,
        secrets,
    )
    .await;
    let bal = if res.is_ok() {
        parse_sub2api_auth_me(&res.body)
    } else {
        None
    };
    (bal, res)
}

/// 可离线测试的核心五协议余额采集器。
pub async fn collect_balance_with_credentials(
    upstream: &UpstreamClient,
    origin_url: &str,
    allow_private: bool,
    mode: MultiplierMode,
    sub2api_session: Option<(&str, &str)>,
    new_api_creds: Option<(&str, &str)>,
    api_key: Option<&str>,
) -> CachedBalance {
    if is_official_provider_domain(origin_url) {
        return unavailable("官方直连 API 无余额查询接口");
    }

    let api_key = api_key.map(str::trim).filter(|s| !s.is_empty());
    let new_api_creds = new_api_creds
        .map(|(tok, uid)| (tok.trim(), uid.trim()))
        .filter(|(tok, uid)| !tok.is_empty() && !uid.is_empty());
    let sub2api_session = sub2api_session
        .map(|(url, tok)| (url.trim(), tok.trim()))
        .filter(|(url, tok)| !url.is_empty() && !tok.is_empty());

    if sub2api_session.is_none() && new_api_creds.is_none() && api_key.is_none() {
        return unavailable("未配置 API Key 或管理令牌");
    }

    let origin = origin_of(origin_url);
    let http = upstream.http_for(allow_private);
    let mut last_res: Option<FetchResult> = None;
    let mut newapi_hint = mode == MultiplierMode::NewApi;

    let mut all_secrets: Vec<&str> = Vec::new();
    if let Some((_, tok)) = sub2api_session {
        all_secrets.push(tok);
    }
    if let Some((tok, _)) = new_api_creds {
        all_secrets.push(tok);
    }
    if let Some(k) = api_key {
        all_secrets.push(k);
    }

    // 1. Sub2API 账号钱包：GET {site_base_url}/api/v1/auth/me（保留挂载前缀，仅发往 record.base_url）
    if mode != MultiplierMode::NewApi
        && let Some((sess_base, sess_tok)) = sub2api_session
    {
        let (bal_opt, res) =
            try_sub2api_auth_me(http, sess_base, sess_tok, allow_private, &all_secrets).await;
        if looks_like_newapi_header(&res.headers) || is_newapi_error_body(&res.body) {
            newapi_hint = true;
        }
        if let Some(bal) = bal_opt {
            return bal;
        }
        last_res = Some(res);
    }

    // 2. New API / One-API 账号钱包：GET /api/user/self（访问令牌 + New-Api-User）
    if (mode != MultiplierMode::Sub2Api || newapi_hint)
        && let Some((na_tok, na_uid)) = new_api_creds
    {
        let url = format!("{origin}/api/user/self");
        let res = get_same_origin(
            http,
            &url,
            AuthHeader::Raw(na_tok),
            Some(na_uid),
            allow_private,
            &all_secrets,
        )
        .await;
        if res.is_ok() {
            let (ratio, assumed) = fetch_newapi_quota_per_unit(http, &origin, allow_private).await;
            if let Some(bal) = parse_newapi_user_self(&res.body, ratio, assumed) {
                return bal;
            }
        }
        last_res = Some(res);
    }

    let Some(api_key) = api_key else {
        let reason = last_res
            .as_ref()
            .map(note_status_reason)
            .unwrap_or("管理令牌未能读取余额，且未配置 API Key");
        return unavailable(sanitize_reason(reason, &all_secrets));
    };

    // 3. Sub2API Key 用量：GET /v1/usage
    if !newapi_hint && mode != MultiplierMode::NewApi {
        let url = format!("{origin}/v1/usage");
        let res = get_same_origin(
            http,
            &url,
            AuthHeader::Bearer(api_key),
            None,
            allow_private,
            &all_secrets,
        )
        .await;
        if looks_like_newapi_header(&res.headers) || is_newapi_error_body(&res.body) {
            newapi_hint = true;
        }
        if res.is_ok()
            && let Some(bal) = parse_sub2api_usage(&res.body)
        {
            return bal;
        }
        if mode == MultiplierMode::Sub2Api && res.status == Some(StatusCode::TOO_MANY_REQUESTS) {
            return unavailable("余额接口限流（429）");
        }
        if mode == MultiplierMode::Sub2Api
            && matches!(
                res.status,
                Some(StatusCode::UNAUTHORIZED) | Some(StatusCode::FORBIDDEN)
            )
            && !newapi_hint
        {
            return unavailable("密钥无权限或鉴权被拒（401/403）");
        }
    }

    // 4. New API / One-API 令牌用量：GET /api/usage/token/
    let mut unlimited_newapi: Option<CachedBalance> = None;
    {
        let url = format!("{origin}/api/usage/token/");
        let res = get_same_origin(
            http,
            &url,
            AuthHeader::Bearer(api_key),
            None,
            allow_private,
            &all_secrets,
        )
        .await;
        if looks_like_newapi_header(&res.headers) || is_newapi_error_body(&res.body) {
            newapi_hint = true;
        }
        if res.is_ok() {
            let (ratio, assumed) = fetch_newapi_quota_per_unit(http, &origin, allow_private).await;
            if let Some(bal) = parse_newapi_token_usage(&res.body, ratio, assumed) {
                if bal.status == "ok" {
                    return bal;
                }
                unlimited_newapi = Some(bal);
            }
        } else if res.status == Some(StatusCode::TOO_MANY_REQUESTS) {
            return unavailable("余额接口限流（429）");
        } else if newapi_hint
            && matches!(
                res.status,
                Some(StatusCode::UNAUTHORIZED) | Some(StatusCode::FORBIDDEN)
            )
        {
            return unavailable("密钥无权限或鉴权被拒（401/403）");
        }
        last_res = Some(res);
    }

    // 5. OpenAI 兼容计费：GET /v1/dashboard/billing/subscription + /usage
    let (legacy_bal, legacy_res) =
        try_openai_billing(http, &origin, api_key, allow_private, &all_secrets).await;
    if let Some(b) = legacy_bal {
        if b.status == "ok" {
            return b;
        }
        if let Some(unlim) = unlimited_newapi {
            return unlim;
        }
        return b;
    }
    if let Some(unlim) = unlimited_newapi {
        return unlim;
    }
    if let Some(lr) = legacy_res {
        last_res = Some(lr);
    }

    let reason = last_res
        .as_ref()
        .map(note_status_reason)
        .unwrap_or("上游未开放余额查询接口");
    unavailable(sanitize_reason(reason, &all_secrets))
}

#[derive(Clone, Copy)]
enum AuthHeader<'a> {
    None,
    Bearer(&'a str),
    Raw(&'a str),
}

#[derive(Debug, Clone)]
struct FetchResult {
    status: Option<StatusCode>,
    headers: HeaderMap,
    body: Vec<u8>,
    network_err: Option<String>,
}

impl FetchResult {
    fn is_ok(&self) -> bool {
        self.network_err.is_none() && self.status.is_some_and(|s| s.is_success())
    }
}

fn strip_url_query_fragment(base_url: &str) -> String {
    let trimmed = base_url.trim();
    if let Ok(mut parsed) = Url::parse(trimmed) {
        parsed.set_query(None);
        parsed.set_fragment(None);
        parsed.as_str().trim_end_matches('/').to_string()
    } else {
        let no_frag = trimmed.split('#').next().unwrap_or(trimmed);
        no_frag
            .split('?')
            .next()
            .unwrap_or(no_frag)
            .trim_end_matches('/')
            .to_ascii_lowercase()
    }
}

fn origin_of(base_url: &str) -> String {
    let cleaned = strip_url_query_fragment(base_url);
    let lower = cleaned.to_ascii_lowercase();
    ["/v1beta", "/v1"]
        .into_iter()
        .find_map(|suffix| {
            lower
                .ends_with(suffix)
                .then(|| &cleaned[..cleaned.len() - suffix.len()])
        })
        .unwrap_or(&cleaned)
        .trim_end_matches('/')
        .to_string()
}

fn is_official_provider_domain(base_url: &str) -> bool {
    if crate::downstream::is_official_api_host(base_url) {
        return true;
    }
    let Ok(u) = Url::parse(base_url.trim()) else {
        return false;
    };
    let Some(host) = u.host_str() else {
        return false;
    };
    let h = host.trim_end_matches('.').to_ascii_lowercase();
    OFFICIAL_PROVIDER_DOMAINS
        .iter()
        .any(|d| h == *d || h.ends_with(&format!(".{d}")))
}

fn finite_nonneg(v: Option<&Value>) -> Option<f64> {
    let x = v?;
    let f = x
        .as_f64()
        .or_else(|| x.as_str().and_then(|s| s.trim().parse::<f64>().ok()))?;
    (f.is_finite() && f >= 0.0).then_some(f)
}

fn finite_signed(v: Option<&Value>) -> Option<f64> {
    let x = v?;
    let f = x
        .as_f64()
        .or_else(|| x.as_str().and_then(|s| s.trim().parse::<f64>().ok()))?;
    f.is_finite().then_some(f)
}

fn format_amount(v: f64) -> Option<String> {
    const MAX_SCALED: f64 = 9_000_000_000_000_000_000.0;
    if !v.is_finite() {
        return None;
    }
    let scaled = (v * 10_000.0).round();
    if !scaled.is_finite() || scaled.abs() > MAX_SCALED {
        return None;
    }
    let units = scaled as i64;
    if units == 0 {
        return Some("0.00".into());
    }
    let sign = if units < 0 { "-" } else { "" };
    let abs = units.unsigned_abs();
    let whole = abs / 10_000;
    let frac = abs % 10_000;
    if frac == 0 {
        Some(format!("{sign}{whole}.00"))
    } else if frac.is_multiple_of(100) {
        Some(format!("{sign}{whole}.{:02}", frac / 100))
    } else if frac.is_multiple_of(10) {
        Some(format!("{sign}{whole}.{:03}", frac / 10))
    } else {
        Some(format!("{sign}{whole}.{frac:04}"))
    }
}

fn looks_like_newapi_header(headers: &HeaderMap) -> bool {
    headers.contains_key("x-new-api-version") || headers.contains_key("x-oneapi-request-id")
}

fn is_newapi_error_body(body: &[u8]) -> bool {
    let Ok(v) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    v.get("error")
        .and_then(|e| e.get("type"))
        .and_then(Value::as_str)
        .is_some_and(|t| t == "new_api_error")
}

fn is_newapi_sentinel(v: &Value) -> bool {
    for k in ["hard_limit_usd", "soft_limit_usd", "system_hard_limit_usd"] {
        if let Some(n) = finite_nonneg(v.get(k))
            && n >= NEWAPI_SENTINEL_LIMIT
        {
            return true;
        }
    }
    false
}

fn unavailable(reason: impl Into<String>) -> CachedBalance {
    CachedBalance {
        status: "unavailable".into(),
        amount: None,
        used_amount: None,
        quota_limit: None,
        unit: "USD".into(),
        scope: String::new(),
        source_protocol: "unsupported".into(),
        reason: reason.into(),
        fetched_at: now_unix(),
    }
}

pub(crate) fn sanitize_reason(raw: &str, secrets: &[&str]) -> String {
    let mut s = raw.to_string();
    for secret in secrets {
        let trimmed = secret.trim();
        if !trimmed.is_empty() {
            s = s.replace(trimmed, "[REDACTED]");
        }
    }
    let redacted = crate::security::redact::text(&s);
    redacted.chars().take(200).collect()
}

fn same_origin_redirect(current: &Url, status: StatusCode, headers: &HeaderMap) -> Option<Url> {
    if !status.is_redirection() {
        return None;
    }
    let loc = headers.get(LOCATION)?.to_str().ok()?.trim();
    if loc.is_empty() || loc.contains('\\') {
        return None;
    }
    let next = current.join(loc).ok()?;
    if next.host_str().is_none() || !next.username().is_empty() || next.password().is_some() {
        return None;
    }
    if !next.scheme().eq_ignore_ascii_case(current.scheme())
        || !next
            .host_str()
            .unwrap_or("")
            .eq_ignore_ascii_case(current.host_str().unwrap_or(""))
        || next.port_or_known_default() != current.port_or_known_default()
    {
        return None;
    }
    let p = next.path().to_ascii_lowercase();
    if p.contains("login")
        || p.contains("signin")
        || p.contains("sign-in")
        || p.contains("sign_in")
        || p.contains("/oauth")
        || p.contains("/sso")
    {
        return None;
    }
    Some(next)
}

async fn read_limited(mut resp: reqwest::Response) -> Result<Vec<u8>, String> {
    if let Some(len) = resp.content_length()
        && len > MAX_BALANCE_BODY_BYTES as u64
    {
        return Err("响应体超过 64KiB 安全上限".into());
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|_| "读取响应体失败")? {
        if buf.len().saturating_add(chunk.len()) > MAX_BALANCE_BODY_BYTES {
            return Err("响应体超过 64KiB 安全上限".into());
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

async fn get_same_origin(
    http: &Client,
    url_str: &str,
    auth: AuthHeader<'_>,
    extra_user_id: Option<&str>,
    allow_private: bool,
    secrets: &[&str],
) -> FetchResult {
    let Ok(mut cur) = Url::parse(url_str) else {
        return FetchResult {
            status: None,
            headers: HeaderMap::new(),
            body: Vec::new(),
            network_err: Some("无效的余额接口地址".into()),
        };
    };
    if !matches!(cur.scheme(), "http" | "https")
        || !cur.username().is_empty()
        || cur.password().is_some()
    {
        return FetchResult {
            status: None,
            headers: HeaderMap::new(),
            body: Vec::new(),
            network_err: Some("余额接口地址协议或格式不受支持".into()),
        };
    }

    for _hop in 0..=MAX_SAME_ORIGIN_REDIRECTS {
        let carries_credentials = !matches!(auth, AuthHeader::None) || extra_user_id.is_some();
        if carries_credentials && let Err(msg) = validate_credential_transport(&cur, allow_private)
        {
            return FetchResult {
                status: None,
                headers: HeaderMap::new(),
                body: Vec::new(),
                network_err: Some(msg.into()),
            };
        }
        if let Err(err) = url_guard::assert_resolvable(&cur, allow_private).await {
            let msg = match err {
                url_guard::UrlGuardError::BlockedAddress(_) => "目标地址属于受限内网网段，已拦截",
                url_guard::UrlGuardError::ResolutionFailed { .. } => "域名解析失败",
                _ => "余额接口地址校验未通过",
            };
            return FetchResult {
                status: None,
                headers: HeaderMap::new(),
                body: Vec::new(),
                network_err: Some(msg.into()),
            };
        }

        let mut req = http.get(cur.clone()).timeout(BALANCE_TIMEOUT);
        match auth {
            AuthHeader::None => {}
            AuthHeader::Bearer(tok) => {
                if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {}", tok.trim())) {
                    req = req.header(AUTHORIZATION, hv);
                }
            }
            AuthHeader::Raw(tok) => {
                if let Ok(hv) = HeaderValue::from_str(tok.trim()) {
                    req = req.header(AUTHORIZATION, hv);
                }
            }
        }
        if let Some(uid) = extra_user_id.filter(|s| !s.trim().is_empty())
            && let Ok(hv) = HeaderValue::from_str(uid.trim())
        {
            req = req.header("New-Api-User", hv);
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                let headers = resp.headers().clone();
                if let Some(next) = same_origin_redirect(&cur, status, &headers) {
                    cur = next;
                    continue;
                }
                if status.is_redirection() {
                    return FetchResult {
                        status: Some(status),
                        headers,
                        body: Vec::new(),
                        network_err: Some("余额接口重定向被拦截（仅允许同源且非登录页）".into()),
                    };
                }
                match read_limited(resp).await {
                    Ok(body) => {
                        return FetchResult {
                            status: Some(status),
                            headers,
                            body,
                            network_err: None,
                        };
                    }
                    Err(e) => {
                        return FetchResult {
                            status: Some(status),
                            headers,
                            body: Vec::new(),
                            network_err: Some(sanitize_reason(&e, secrets)),
                        };
                    }
                }
            }
            Err(e) => {
                let msg = if e.is_timeout() {
                    "查询余额超时"
                } else if e.is_connect() {
                    "连接上游失败"
                } else {
                    "网络请求失败"
                };
                return FetchResult {
                    status: None,
                    headers: HeaderMap::new(),
                    body: Vec::new(),
                    network_err: Some(msg.into()),
                };
            }
        }
    }

    FetchResult {
        status: None,
        headers: HeaderMap::new(),
        body: Vec::new(),
        network_err: Some("余额接口重定向次数过多".into()),
    }
}

fn note_status_reason(res: &FetchResult) -> &str {
    if let Some(err) = &res.network_err {
        return err.as_str();
    }
    match res.status {
        Some(StatusCode::UNAUTHORIZED) | Some(StatusCode::FORBIDDEN) => {
            "密钥无权限或鉴权被拒（401/403）"
        }
        Some(StatusCode::TOO_MANY_REQUESTS) => "余额接口限流（429）",
        Some(s) if s.is_server_error() => "上游服务器异常（5xx）",
        _ => "上游未开放余额查询接口",
    }
}

fn billing_window_dates() -> (String, String) {
    let today = time::OffsetDateTime::now_utc().date();
    let start = today - time::Duration::days(90);
    // OpenAI 兼容计费接口的 end_date 可能是开区间，取次日避免漏掉当天消费。
    let end = today + time::Duration::days(1);
    let fmt = |d: time::Date| -> String {
        format!("{:04}-{:02}-{:02}", d.year(), d.month() as u8, d.day())
    };
    (fmt(start), fmt(end))
}

async fn fetch_newapi_quota_per_unit(
    http: &Client,
    origin: &str,
    allow_private: bool,
) -> (f64, bool) {
    let url = format!("{origin}/api/status");
    let res = get_same_origin(http, &url, AuthHeader::None, None, allow_private, &[]).await;
    if res.is_ok()
        && let Ok(v) = serde_json::from_slice::<Value>(&res.body)
        && let Some(q) = v
            .get("data")
            .and_then(|d| d.get("quota_per_unit"))
            .and_then(|x| x.as_f64())
        && q.is_finite()
        && q > 0.0
    {
        return (q, false);
    }
    (DEFAULT_NEWAPI_QUOTA_PER_UNIT, true)
}

fn parse_sub2api_auth_me(body: &[u8]) -> Option<CachedBalance> {
    let v: Value = serde_json::from_slice(body).ok()?;
    if let Some(code) = v.get("code").and_then(Value::as_i64)
        && code != 0
    {
        return None;
    }
    let data = v.get("data").unwrap_or(&v);
    let bal = finite_signed(data.get("balance"))?;
    let amount = format_amount(bal)?;
    Some(CachedBalance {
        status: "ok".into(),
        amount: Some(amount),
        used_amount: None,
        quota_limit: None,
        unit: "USD".into(),
        scope: "account".into(),
        source_protocol: "sub2api_auth_me".into(),
        reason: String::new(),
        fetched_at: now_unix(),
    })
}

fn parse_sub2api_usage(body: &[u8]) -> Option<CachedBalance> {
    let v: Value = serde_json::from_slice(body).ok()?;
    if v.get("isValid").is_none() && v.get("planName").is_none() {
        return None;
    }
    let unit = v
        .get("unit")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("USD")
        .to_ascii_uppercase();
    if let Some(bal) = finite_signed(v.get("balance"))
        && let Some(amount) = format_amount(bal)
    {
        return Some(CachedBalance {
            status: "ok".into(),
            amount: Some(amount),
            used_amount: finite_nonneg(v.get("used")).and_then(format_amount),
            quota_limit: None,
            unit,
            scope: "account".into(),
            source_protocol: "sub2api_usage".into(),
            reason: String::new(),
            fetched_at: now_unix(),
        });
    }
    if let Some(rem) = finite_signed(v.get("remaining"))
        && let Some(amount) = format_amount(rem)
    {
        return Some(CachedBalance {
            status: "ok".into(),
            amount: Some(amount),
            used_amount: finite_nonneg(v.get("used")).and_then(format_amount),
            quota_limit: None,
            unit,
            scope: "key".into(),
            source_protocol: "sub2api_usage".into(),
            reason: String::new(),
            fetched_at: now_unix(),
        });
    }
    None
}

fn parse_newapi_user_self(
    body: &[u8],
    quota_per_unit: f64,
    assumed: bool,
) -> Option<CachedBalance> {
    let v: Value = serde_json::from_slice(body).ok()?;
    if v.get("success").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let data = v.get("data")?;
    let quota = finite_signed(data.get("quota"))?;
    let amount = format_amount(quota / quota_per_unit)?;
    let used =
        finite_nonneg(data.get("used_quota")).and_then(|u| format_amount(u / quota_per_unit));
    let reason = if assumed {
        "按默认 500000 额度/$ 换算".into()
    } else {
        String::new()
    };
    Some(CachedBalance {
        status: "ok".into(),
        amount: Some(amount),
        used_amount: used,
        quota_limit: None,
        unit: "USD".into(),
        scope: "account".into(),
        source_protocol: "newapi_user_self".into(),
        reason,
        fetched_at: now_unix(),
    })
}

fn parse_newapi_token_usage(
    body: &[u8],
    quota_per_unit: f64,
    assumed: bool,
) -> Option<CachedBalance> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let code_ok = v.get("code").and_then(Value::as_bool) == Some(true)
        || v.get("success").and_then(Value::as_bool) == Some(true);
    if !code_ok {
        return None;
    }
    let data = v.get("data")?;
    if data.get("object").and_then(Value::as_str) != Some("token_usage") {
        return None;
    }
    let used =
        finite_nonneg(data.get("total_used")).and_then(|u| format_amount(u / quota_per_unit));
    let granted =
        finite_nonneg(data.get("total_granted")).and_then(|g| format_amount(g / quota_per_unit));
    let note = if assumed {
        "按默认 500000 额度/$ 换算".into()
    } else {
        String::new()
    };

    if let Some(uq) = data.get("user_quota")
        && let Some(wallet_raw) = finite_signed(uq.get("total_available"))
        && let Some(wallet) = format_amount(wallet_raw / quota_per_unit)
    {
        let wallet_used =
            finite_nonneg(uq.get("total_used")).and_then(|u| format_amount(u / quota_per_unit));
        return Some(CachedBalance {
            status: "ok".into(),
            amount: Some(wallet),
            used_amount: wallet_used.or(used),
            quota_limit: None,
            unit: "USD".into(),
            scope: "account".into(),
            source_protocol: "newapi_token_usage".into(),
            reason: note,
            fetched_at: now_unix(),
        });
    }

    if data.get("unlimited_quota").and_then(Value::as_bool) == Some(true) {
        return Some(CachedBalance {
            status: "unlimited".into(),
            amount: None,
            used_amount: used,
            quota_limit: None,
            unit: "USD".into(),
            scope: "key".into(),
            source_protocol: "newapi_token_usage".into(),
            reason: "不限额令牌".into(),
            fetched_at: now_unix(),
        });
    }

    let avail_raw = finite_signed(data.get("total_available"))?;
    let amount = format_amount(avail_raw / quota_per_unit)?;
    Some(CachedBalance {
        status: "ok".into(),
        amount: Some(amount),
        used_amount: used,
        quota_limit: granted,
        unit: "USD".into(),
        scope: "key".into(),
        source_protocol: "newapi_token_usage".into(),
        reason: note,
        fetched_at: now_unix(),
    })
}

async fn try_openai_billing(
    http: &Client,
    origin: &str,
    api_key: &str,
    allow_private: bool,
    secrets: &[&str],
) -> (Option<CachedBalance>, Option<FetchResult>) {
    let sub_url = format!("{origin}/v1/dashboard/billing/subscription");
    let sub_res = get_same_origin(
        http,
        &sub_url,
        AuthHeader::Bearer(api_key),
        None,
        allow_private,
        secrets,
    )
    .await;
    if !sub_res.is_ok() {
        return (None, Some(sub_res));
    }
    let Ok(sub_v) = serde_json::from_slice::<Value>(&sub_res.body) else {
        return (None, Some(sub_res));
    };
    if is_newapi_sentinel(&sub_v) {
        return (
            Some(CachedBalance {
                status: "unlimited".into(),
                amount: None,
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "key".into(),
                source_protocol: "openai_billing".into(),
                reason: "上游返回不限额兼容标记（1e8）".into(),
                fetched_at: now_unix(),
            }),
            Some(sub_res),
        );
    }
    let Some(hard_limit) = finite_nonneg(sub_v.get("hard_limit_usd")).filter(|&v| v > 0.0) else {
        return (None, Some(sub_res));
    };

    let (start_date, end_date) = billing_window_dates();
    let usage_url =
        format!("{origin}/v1/dashboard/billing/usage?start_date={start_date}&end_date={end_date}");
    let usage_res = get_same_origin(
        http,
        &usage_url,
        AuthHeader::Bearer(api_key),
        None,
        allow_private,
        secrets,
    )
    .await;
    if !usage_res.is_ok() {
        return (
            Some(unavailable("仅返回总额度未返回已用量")),
            Some(usage_res),
        );
    }
    let Ok(usage_v) = serde_json::from_slice::<Value>(&usage_res.body) else {
        return (
            Some(unavailable("已用量接口返回非 JSON 内容")),
            Some(usage_res),
        );
    };
    let Some(total_usage_cents) = finite_nonneg(usage_v.get("total_usage")) else {
        return (
            Some(unavailable("仅返回总额度未返回 total_usage")),
            Some(usage_res),
        );
    };
    let used = total_usage_cents / 100.0;
    let remaining = hard_limit - used;
    let Some(amount) = format_amount(remaining) else {
        return (None, Some(usage_res));
    };
    (
        Some(CachedBalance {
            status: "ok".into(),
            amount: Some(amount),
            used_amount: format_amount(used),
            quota_limit: format_amount(hard_limit),
            unit: "USD".into(),
            scope: "key".into(),
            source_protocol: "openai_billing".into(),
            reason: String::new(),
            fetched_at: now_unix(),
        }),
        Some(usage_res),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::header::{CONTENT_LENGTH, LOCATION};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use tokio::net::TcpListener;

    async fn spawn_mock(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://127.0.0.1:{}", addr.port())
    }

    #[tokio::test]
    async fn sub2api_auth_me_takes_highest_priority() {
        let origin = spawn_mock(
            Router::new()
                .route(
                    "/api/v1/auth/me",
                    get(|headers: HeaderMap| async move {
                        assert_eq!(
                            headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()),
                            Some("Bearer sess_jwt_secret")
                        );
                        axum::Json(serde_json::json!({
                            "code": 0,
                            "data": { "balance": 42.5 }
                        }))
                    }),
                )
                .route(
                    "/v1/usage",
                    get(|| async {
                        axum::Json(serde_json::json!({
                            "isValid": true,
                            "remaining": 1.25
                        }))
                    }),
                ),
        )
        .await;

        let upstream = UpstreamClient::new().unwrap();
        let bal = collect_balance_with_credentials(
            &upstream,
            &origin,
            true,
            MultiplierMode::Sub2Api,
            Some((&origin, "sess_jwt_secret")),
            None,
            Some("sk-unused-key"),
        )
        .await;
        assert_eq!(bal.status, "ok");
        assert_eq!(bal.amount.as_deref(), Some("42.50"));
        assert_eq!(bal.scope, "account");
        assert_eq!(bal.source_protocol, "sub2api_auth_me");
    }

    #[tokio::test]
    async fn newapi_user_self_reads_quota_per_unit() {
        let origin = spawn_mock(
            Router::new()
                .route(
                    "/api/user/self",
                    get(|headers: HeaderMap| async move {
                        assert_eq!(
                            headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()),
                            Some("na_mgmt_token")
                        );
                        assert_eq!(
                            headers.get("new-api-user").and_then(|v| v.to_str().ok()),
                            Some("7")
                        );
                        axum::Json(serde_json::json!({
                            "success": true,
                            "data": { "quota": 2500000, "used_quota": 500000 }
                        }))
                    }),
                )
                .route(
                    "/api/status",
                    get(|| async {
                        axum::Json(serde_json::json!({
                            "success": true,
                            "data": { "quota_per_unit": 100000.0 }
                        }))
                    }),
                ),
        )
        .await;

        let upstream = UpstreamClient::new().unwrap();
        let bal = collect_balance_with_credentials(
            &upstream,
            &origin,
            true,
            MultiplierMode::NewApi,
            None,
            Some(("na_mgmt_token", "7")),
            Some("sk-key-123"),
        )
        .await;
        assert_eq!(bal.status, "ok");
        assert_eq!(bal.amount.as_deref(), Some("25.00"));
        assert_eq!(bal.used_amount.as_deref(), Some("5.00"));
        assert_eq!(bal.scope, "account");
        assert_eq!(bal.source_protocol, "newapi_user_self");
    }

    #[tokio::test]
    async fn sub2api_usage_probe_returns_remaining_and_used() {
        let origin = spawn_mock(Router::new().route(
            "/v1/usage",
            get(|| async {
                axum::Json(serde_json::json!({
                    "isValid": true,
                    "planName": "PayG",
                    "remaining": 8.4,
                    "used": 1.6,
                    "unit": "usd"
                }))
            }),
        ))
        .await;

        let upstream = UpstreamClient::new().unwrap();
        let bal = collect_balance_with_credentials(
            &upstream,
            &origin,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-sub2api-test"),
        )
        .await;
        assert_eq!(bal.status, "ok");
        assert_eq!(bal.amount.as_deref(), Some("8.40"));
        assert_eq!(bal.used_amount.as_deref(), Some("1.60"));
        assert_eq!(bal.unit, "USD");
        assert_eq!(bal.scope, "key");
        assert_eq!(bal.source_protocol, "sub2api_usage");
    }

    #[tokio::test]
    async fn newapi_token_usage_prefers_user_quota_and_detects_unlimited() {
        let origin_wallet = spawn_mock(
            Router::new()
                .route(
                    "/api/usage/token/",
                    get(|| async {
                        axum::Json(serde_json::json!({
                            "code": true,
                            "data": {
                                "object": "token_usage",
                                "total_available": 500000,
                                "total_used": 100000,
                                "total_granted": 600000,
                                "unlimited_quota": true,
                                "user_quota": {
                                    "total_available": 7500000,
                                    "total_used": 2500000
                                }
                            }
                        }))
                    }),
                )
                .route(
                    "/api/status",
                    get(|| async {
                        axum::Json(serde_json::json!({
                            "data": { "quota_per_unit": 500000.0 }
                        }))
                    }),
                ),
        )
        .await;

        let upstream = UpstreamClient::new().unwrap();
        let bal = collect_balance_with_credentials(
            &upstream,
            &origin_wallet,
            true,
            MultiplierMode::NewApi,
            None,
            None,
            Some("sk-na-wallet"),
        )
        .await;
        assert_eq!(bal.status, "ok");
        assert_eq!(bal.amount.as_deref(), Some("15.00"));
        assert_eq!(bal.used_amount.as_deref(), Some("5.00"));
        assert_eq!(bal.scope, "account");
        assert_eq!(bal.source_protocol, "newapi_token_usage");

        let origin_unlim = spawn_mock(Router::new().route(
            "/api/usage/token/",
            get(|| async {
                axum::Json(serde_json::json!({
                    "code": true,
                    "data": {
                        "object": "token_usage",
                        "unlimited_quota": true,
                        "total_used": 1000000
                    }
                }))
            }),
        ))
        .await;
        let bal_unlim = collect_balance_with_credentials(
            &upstream,
            &origin_unlim,
            true,
            MultiplierMode::NewApi,
            None,
            None,
            Some("sk-na-unlim"),
        )
        .await;
        assert_eq!(bal_unlim.status, "unlimited");
        assert_eq!(bal_unlim.amount, None);
        assert_eq!(bal_unlim.used_amount.as_deref(), Some("2.00"));
        assert_eq!(bal_unlim.source_protocol, "newapi_token_usage");
    }

    #[tokio::test]
    async fn openai_billing_computes_remaining_intercepts_1e8_and_requires_total_usage() {
        let upstream = UpstreamClient::new().unwrap();

        let ok_origin = spawn_mock(
            Router::new()
                .route(
                    "/v1/dashboard/billing/subscription",
                    get(|| async { axum::Json(serde_json::json!({ "hard_limit_usd": 50.0 })) }),
                )
                .route(
                    "/v1/dashboard/billing/usage",
                    get(|| async { axum::Json(serde_json::json!({ "total_usage": 1250.0 })) }),
                ),
        )
        .await;
        let ok_bal = collect_balance_with_credentials(
            &upstream,
            &ok_origin,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-openai-ok"),
        )
        .await;
        assert_eq!(ok_bal.status, "ok");
        assert_eq!(ok_bal.amount.as_deref(), Some("37.50"));
        assert_eq!(ok_bal.used_amount.as_deref(), Some("12.50"));
        assert_eq!(ok_bal.quota_limit.as_deref(), Some("50.00"));
        assert_eq!(ok_bal.source_protocol, "openai_billing");

        let sentinel_origin = spawn_mock(Router::new().route(
            "/v1/dashboard/billing/subscription",
            get(|| async { axum::Json(serde_json::json!({ "hard_limit_usd": 100_000_000.0 })) }),
        ))
        .await;
        let sentinel_bal = collect_balance_with_credentials(
            &upstream,
            &sentinel_origin,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-openai-1e8"),
        )
        .await;
        assert_eq!(sentinel_bal.status, "unlimited");
        assert_eq!(sentinel_bal.amount, None);
        assert!(sentinel_bal.reason.contains("1e8"));

        let missing_usage_origin = spawn_mock(
            Router::new()
                .route(
                    "/v1/dashboard/billing/subscription",
                    get(|| async { axum::Json(serde_json::json!({ "hard_limit_usd": 20.0 })) }),
                )
                .route(
                    "/v1/dashboard/billing/usage",
                    get(|| async { axum::Json(serde_json::json!({ "daily_costs": [] })) }),
                ),
        )
        .await;
        let missing_bal = collect_balance_with_credentials(
            &upstream,
            &missing_usage_origin,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-openai-nou"),
        )
        .await;
        assert_eq!(missing_bal.status, "unavailable");
        assert_eq!(missing_bal.amount, None);
        assert!(missing_bal.reason.contains("total_usage"));
    }

    #[tokio::test]
    async fn blocks_private_network_when_not_opted_in_and_blocks_login_redirect_and_oversize() {
        let upstream = UpstreamClient::new().unwrap();
        let loopback_origin = spawn_mock(Router::new().route(
            "/v1/usage",
            get(|| async {
                axum::Json(serde_json::json!({
                    "isValid": true,
                    "remaining": 99.0
                }))
            }),
        ))
        .await;
        let blocked = collect_balance_with_credentials(
            &upstream,
            &loopback_origin,
            false,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-should-not-leak"),
        )
        .await;
        assert_eq!(blocked.status, "unavailable");
        assert!(!blocked.reason.contains("sk-should-not-leak"));

        let login_redirect_origin = spawn_mock(Router::new().route(
            "/v1/usage",
            get(|| async { (StatusCode::FOUND, [(LOCATION, "/login?next=/v1/usage")], "") }),
        ))
        .await;
        let redir_bal = collect_balance_with_credentials(
            &upstream,
            &login_redirect_origin,
            true,
            MultiplierMode::Sub2Api,
            None,
            None,
            Some("sk-redir-secret"),
        )
        .await;
        assert_eq!(redir_bal.status, "unavailable");
        assert!(!redir_bal.reason.contains("sk-redir-secret"));

        let oversize_origin = spawn_mock(Router::new().route(
            "/v1/usage",
            get(|| async {
                let big = vec![b'a'; MAX_BALANCE_BODY_BYTES + 1024];
                ([(CONTENT_LENGTH, big.len().to_string())], big).into_response()
            }),
        ))
        .await;
        let big_bal = collect_balance_with_credentials(
            &upstream,
            &oversize_origin,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-big-secret"),
        )
        .await;
        assert_eq!(big_bal.status, "unavailable");
        assert!(!big_bal.reason.contains("sk-big-secret"));
    }

    #[test]
    fn sanitize_reason_redacts_secrets_and_sort_puts_low_balance_first() {
        let secret = "sk-live-very-secret-token-999999";
        let raw = format!("上游返回错误 {secret} 请核对");
        let cleaned = sanitize_reason(&raw, &[secret]);
        assert!(!cleaned.contains(secret));
        assert!(cleaned.contains("[REDACTED]") || cleaned.contains('…'));

        let mk = |id: &str, name: &str, status: &str, amount: Option<&str>, is_low: bool| {
            AccountBalanceSnapshot {
                account_id: id.into(),
                account_name: name.into(),
                group_id: "g1".into(),
                group_name: "G".into(),
                site_key: format!("https://{id}.example.com"),
                site_label: format!("{id}.example.com"),
                status: status.into(),
                amount: amount.map(str::to_string),
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "account".into(),
                reason: String::new(),
                is_low,
                fetched_at: (status != "pending").then_some(100),
                revision: u64::from(status != "pending"),
                instance_id: "inst-test".into(),
                started_at_ms: 1_000,
            }
        };
        let mut items = vec![
            mk("u", "不限额号", "unlimited", None, false),
            mk("p", "待查号", "pending", None, false),
            mk("h", "充裕号", "ok", Some("50.00"), false),
            mk("l2", "低额B", "ok", Some("8.00"), true),
            mk("l1", "低额A", "ok", Some("2.00"), true),
            mk("e", "不可用号", "unavailable", None, false),
        ];
        sort_snapshots(&mut items);
        let order: Vec<&str> = items.iter().map(|i| i.account_id.as_str()).collect();
        assert_eq!(order, vec!["l1", "l2", "h", "p", "e", "u"]);
    }

    #[test]
    fn negative_balances_preserve_sign_and_mark_low_in_usd_only() {
        assert_eq!(format_amount(-2.5).as_deref(), Some("-2.50"));
        assert_eq!(format_amount(-0.00001).as_deref(), Some("0.00"));
        assert_eq!(format_amount(-0.1234).as_deref(), Some("-0.1234"));

        let s2a = parse_sub2api_auth_me(br#"{"code":0,"data":{"balance":-2.5}}"#).unwrap();
        assert_eq!(s2a.status, "ok");
        assert_eq!(s2a.amount.as_deref(), Some("-2.50"));

        let usage =
            parse_sub2api_usage(br#"{"isValid":true,"remaining":-1.25,"unit":"USD"}"#).unwrap();
        assert_eq!(usage.status, "ok");
        assert_eq!(usage.amount.as_deref(), Some("-1.25"));

        let na = parse_newapi_user_self(
            br#"{"success":true,"data":{"quota":-500000,"used_quota":1000000}}"#,
            500_000.0,
            false,
        )
        .unwrap();
        assert_eq!(na.amount.as_deref(), Some("-1.00"));
        assert_eq!(na.used_amount.as_deref(), Some("2.00"));

        let tok = parse_newapi_token_usage(
            br#"{"code":true,"data":{"object":"token_usage","total_available":-250000,"total_used":750000}}"#,
            500_000.0,
            false,
        )
        .unwrap();
        assert_eq!(tok.amount.as_deref(), Some("-0.50"));

        let acc = Account {
            id: "a1".into(),
            group_id: Some("g1".into()),
            name: "测试号".into(),
            base_url: "https://example.com".into(),
            management_url: None,
            preferred_protocol: crate::domain::Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: crate::domain::Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: crate::domain::Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: false,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        assert!(build_snapshot(&acc, "G", Some(&s2a), 1, "inst", 1, 10.0, 7.2).is_low);

        // ¥50 CNY ÷ 7.2 ≈ $6.94 < $10 → 低余额；¥100 RMB ÷ 7.2 ≈ $13.89 >= $10 → 正常。
        let cny_low = CachedBalance {
            status: "ok".into(),
            amount: Some("50.00".into()),
            used_amount: None,
            quota_limit: None,
            unit: "CNY".into(),
            scope: "key".into(),
            source_protocol: "sub2api_usage".into(),
            reason: String::new(),
            fetched_at: 100,
        };
        assert!(
            build_snapshot(&acc, "G", Some(&cny_low), 2, "inst", 1, 10.0, 7.2).is_low,
            "CNY 50 at 7.2 should convert to ~6.94 USD (< 10)"
        );
        let rmb_ok = CachedBalance {
            amount: Some("100.00".into()),
            unit: "RMB".into(),
            ..cny_low.clone()
        };
        assert!(!build_snapshot(&acc, "G", Some(&rmb_ok), 3, "inst", 1, 10.0, 7.2).is_low);

        let eur_bal = CachedBalance {
            amount: Some("5.00".into()),
            unit: "EUR".into(),
            ..cny_low.clone()
        };
        assert!(
            !build_snapshot(&acc, "G", Some(&eur_bal), 4, "inst", 1, 10.0, 7.2).is_low,
            "unsupported non-USD/CNY unit must skip USD threshold comparison"
        );
        let empty_unit_bal = CachedBalance {
            amount: Some("5.00".into()),
            unit: String::new(),
            ..cny_low
        };
        assert!(build_snapshot(&acc, "G", Some(&empty_unit_bal), 5, "inst", 1, 10.0, 7.2).is_low);
    }

    #[test]
    fn tombstone_revision_and_instance_id_on_invalidated_pending_snapshots() {
        let cache = BalanceCache::default();
        assert!(!cache.instance_id().is_empty());
        assert!(cache.started_at_ms() > 0);

        let acc = Account {
            id: "acc-tomb".into(),
            group_id: Some("g1".into()),
            name: "墓碑号".into(),
            base_url: "https://example.com".into(),
            management_url: None,
            preferred_protocol: crate::domain::Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: crate::domain::Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: crate::domain::Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: false,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        // 从未失效/刷新过的账号 revision 为 0。
        let init_snap = cache.view().build_snapshot(&acc, "G", 10.0, 7.2);
        assert_eq!(init_snap.status, "pending");
        assert_eq!(init_snap.revision, 0);
        assert_eq!(init_snap.instance_id, cache.instance_id());
        assert_eq!(init_snap.started_at_ms, cache.started_at_ms());

        let rev = cache.begin_refresh(&acc.id);
        assert!(cache.put_if_current(
            acc.id.clone(),
            rev,
            "fp".into(),
            CachedBalance {
                status: "ok".into(),
                amount: Some("50.00".into()),
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "account".into(),
                source_protocol: "sub2api_auth_me".into(),
                reason: String::new(),
                fetched_at: 100,
            },
        ));
        cache.invalidate(&acc.id);
        let tomb = cache.view().build_snapshot(&acc, "G", 10.0, 7.2);
        assert_eq!(tomb.status, "pending");
        assert!(
            tomb.revision > rev,
            "失效后的 pending 快照必须携带更高墓碑修订号"
        );

        cache.invalidate_all();
        let global_tomb = cache.view().build_snapshot(&acc, "G", 10.0, 7.2);
        assert_eq!(global_tomb.status, "pending");
        assert!(global_tomb.revision > tomb.revision);
    }

    #[tokio::test]
    async fn read_consistent_account_credentials_reads_single_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();
        let group = crate::domain::Group {
            id: "g_snap".into(),
            name: "Snap".into(),
            key_prefix: "ak_s".into(),
            key_digest_hex: "2".repeat(64),
            multiplier_limit: crate::domain::Multiplier::ONE,
            weights: crate::domain::SchedulingWeights::default(),
            queue_capacity: 10,
            max_wait_secs: 0,
            allow_degrade: false,
            allow_managed_background: false,
            downstream_group_id: None,
            downstream_group_name: None,
            enforce_downstream_price: true,
            call_price_limit: None,
            per_call_lowest_price_first: false,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let acc = Account {
            id: "a_snap".into(),
            group_id: Some("g_snap".into()),
            name: "快照号".into(),
            base_url: "https://snap.example.com".into(),
            management_url: None,
            preferred_protocol: crate::domain::Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: crate::domain::Multiplier::ONE,
            multiplier_mode: MultiplierMode::NewApi,
            manual_multiplier: crate::domain::Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: Some("42".into()),
            allow_private_network: false,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let sealed_key = state.cipher.seal(b"sk-consistent-key").unwrap();
        let sealed_na = state.cipher.seal(b"na-consistent-token").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.insert_group(&group).await.unwrap();
        tx.insert_account(&acc, Some(&sealed_na)).await.unwrap();
        tx.replace_account_keys(
            &acc.id,
            &[crate::storage::config::AccountKeyWrite {
                id: "k1".into(),
                label: "主密钥".into(),
                sealed_key,
                credential_digest: String::new(),
                limits: crate::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let snap = read_consistent_account_credentials(&state, &acc.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.account.base_url, "https://snap.example.com");
        assert_eq!(snap.api_key.as_deref(), Some("sk-consistent-key"));
        assert_eq!(
            snap.new_api_creds,
            Some(("na-consistent-token".into(), "42".into()))
        );
    }

    #[test]
    fn balance_cache_rejects_stale_refresh_generation() {
        let cache = BalanceCache::default();
        let gen_slow = cache.begin_refresh("acc-1");
        let gen_fast = cache.begin_refresh("acc-1");
        assert!(gen_fast > gen_slow);

        let fast_bal = CachedBalance {
            status: "ok".into(),
            amount: Some("5.00".into()),
            used_amount: None,
            quota_limit: None,
            unit: "USD".into(),
            scope: "account".into(),
            source_protocol: "sub2api_auth_me".into(),
            reason: String::new(),
            fetched_at: 100,
        };
        let slow_bal = CachedBalance {
            amount: Some("100.00".into()),
            fetched_at: 100,
            ..fast_bal.clone()
        };
        assert!(cache.put_if_current("acc-1".into(), gen_fast, "fp1".into(), fast_bal.clone()));
        assert!(!cache.put_if_current("acc-1".into(), gen_slow, "fp1".into(), slow_bal.clone()));
        assert_eq!(
            cache.get("acc-1").and_then(|b| b.amount).as_deref(),
            Some("5.00")
        );

        // retain 不重置 global_seq / applied_gen：停用再启用后旧在途修订号依然被拦截。
        let old_inflight = cache.begin_refresh("acc-1");
        cache.retain(&HashSet::new());
        let after_reenable = cache.begin_refresh("acc-1");
        assert!(after_reenable > old_inflight);
        assert!(cache.put_if_current(
            "acc-1".into(),
            after_reenable,
            "fp2".into(),
            fast_bal.clone(),
        ));
        assert!(!cache.put_if_current(
            "acc-1".into(),
            old_inflight,
            "fp1".into(),
            slow_bal.clone()
        ));

        // invalidate 推进水位线，拦截失效前启动的探测结果。
        let pre_inv = cache.begin_refresh("acc-1");
        cache.invalidate("acc-1");
        assert!(cache.get("acc-1").is_none());
        assert!(!cache.put_if_current("acc-1".into(), pre_inv, "fp2".into(), slow_bal.clone()));

        let post_inv = cache.begin_refresh("acc-1");
        assert!(cache.put_if_current("acc-1".into(), post_inv, "fp3".into(), fast_bal));
        assert_eq!(
            cache.get_record("acc-1").map(|r| r.revision),
            Some(post_inv)
        );
    }

    #[tokio::test]
    async fn plaintext_public_http_is_blocked_while_private_http_allows_opt_in() {
        let upstream = UpstreamClient::new().unwrap();
        let bal = collect_balance_with_credentials(
            &upstream,
            "http://api.public-relay.example",
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-public-http-secret"),
        )
        .await;
        assert_eq!(bal.status, "unavailable");
        assert!(bal.reason.contains("明文公网 HTTP"), "{}", bal.reason);
        assert!(!bal.reason.contains("sk-public-http-secret"));

        let loopback = spawn_mock(Router::new().route(
            "/v1/usage",
            get(|| async {
                axum::Json(serde_json::json!({
                    "isValid": true,
                    "remaining": 15.0
                }))
            }),
        ))
        .await;
        let denied = collect_balance_with_credentials(
            &upstream,
            &loopback,
            false,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-local"),
        )
        .await;
        assert_eq!(denied.status, "unavailable");
        let allowed = collect_balance_with_credentials(
            &upstream,
            &loopback,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-local"),
        )
        .await;
        assert_eq!(allowed.status, "ok");
        assert_eq!(allowed.amount.as_deref(), Some("15.00"));
    }

    #[test]
    fn sub2api_auth_me_url_preserves_mount_prefix_and_fingerprint_tracks_changes() {
        assert_eq!(
            sub2api_auth_me_url("https://gateway.example.com/proxy/v1/"),
            "https://gateway.example.com/proxy/v1/api/v1/auth/me"
        );
        assert_eq!(
            sub2api_auth_me_url("https://gateway.example.com/proxy/v1?x=1#y"),
            "https://gateway.example.com/proxy/v1/api/v1/auth/me"
        );

        let acc = Account {
            id: "a1".into(),
            group_id: Some("g1".into()),
            name: "测试号".into(),
            base_url: "https://example.com".into(),
            management_url: None,
            preferred_protocol: crate::domain::Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: crate::domain::Multiplier::ONE,
            multiplier_mode: MultiplierMode::Sub2Api,
            manual_multiplier: crate::domain::Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: false,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let sess_a = SiteSessionBearer {
            site_base_url: "https://example.com".into(),
            token: "jwt-1".into(),
            generation: 1,
            can_refresh: true,
        };
        let sess_rotated = SiteSessionBearer {
            token: "jwt-2".into(),
            ..sess_a.clone()
        };
        let sess_replaced = SiteSessionBearer {
            generation: 2,
            ..sess_a.clone()
        };
        let mut meta = ProbeAccountMeta::from_account(&acc);
        let fp1 = compute_source_fingerprint(&meta, Some("sk-1"), None, Some(&sess_a));
        let fp_rot = compute_source_fingerprint(&meta, Some("sk-1"), None, Some(&sess_rotated));
        let fp_rep = compute_source_fingerprint(&meta, Some("sk-1"), None, Some(&sess_replaced));
        let fp_key = compute_source_fingerprint(&meta, Some("sk-2"), None, Some(&sess_a));
        meta.base_url = "https://other.example.com".into();
        let fp_url = compute_source_fingerprint(&meta, Some("sk-1"), None, Some(&sess_a));
        assert_eq!(
            fp1, fp_rot,
            "normal token rotation must preserve fingerprint"
        );
        assert_ne!(fp1, fp_rep);
        assert_ne!(fp1, fp_key);
        assert_ne!(fp1, fp_url);
        assert!(!fp1.contains("sk-1"));
    }

    #[tokio::test]
    async fn sub2api_wallet_retries_once_on_401_and_preserves_mount_prefix() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();

        let refresh_hits = Arc::new(AtomicUsize::new(0));
        let refresh_hits_ref = Arc::clone(&refresh_hits);
        let me_hits = Arc::new(AtomicUsize::new(0));
        let me_hits_ref = Arc::clone(&me_hits);

        let origin = spawn_mock(
            Router::new()
                .route(
                    "/proxy/v1/api/v1/auth/me",
                    get(move |headers: HeaderMap| {
                        let hits = me_hits_ref.fetch_add(1, Ordering::SeqCst);
                        let auth = headers
                            .get(AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        async move {
                            if hits == 0 && auth == "Bearer at_stale" {
                                (
                                    StatusCode::UNAUTHORIZED,
                                    axum::Json(serde_json::json!({"code": 401})),
                                )
                                    .into_response()
                            } else if auth == "Bearer at_refreshed" {
                                axum::Json(
                                    serde_json::json!({"code": 0, "data": {"balance": 66.5}}),
                                )
                                .into_response()
                            } else {
                                (
                                    StatusCode::UNAUTHORIZED,
                                    axum::Json(serde_json::json!({"code": 401})),
                                )
                                    .into_response()
                            }
                        }
                    }),
                )
                .route(
                    "/proxy/v1/api/v1/auth/refresh",
                    axum::routing::post(move || {
                        refresh_hits_ref.fetch_add(1, Ordering::SeqCst);
                        async {
                            axum::Json(serde_json::json!({
                                "code": 0,
                                "data": {
                                    "access_token": "at_refreshed",
                                    "refresh_token": "rt_rotated",
                                    "expires_in": 3600
                                }
                            }))
                        }
                    }),
                ),
        )
        .await;
        let mount = format!("{origin}/proxy/v1");
        let sealed_rt = state.cipher.seal(b"rt_initial").unwrap();
        let sealed_at = state.cipher.seal(b"at_stale").unwrap();
        let now = now_unix();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(&mount, &sealed_rt, Some(&sealed_at), Some(now + 3600), None)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let acc = Account {
            id: "a_mount".into(),
            group_id: Some("g1".into()),
            name: "挂载前缀号".into(),
            base_url: mount.clone(),
            management_url: None,
            preferred_protocol: crate::domain::Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: crate::domain::Multiplier::ONE,
            multiplier_mode: MultiplierMode::Sub2Api,
            manual_multiplier: crate::domain::Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: true,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let mut tx = state.store.begin_config().await.unwrap();
        let mut group = crate::domain::Group {
            id: "g1".into(),
            name: "G".into(),
            key_prefix: "ak_t".into(),
            key_digest_hex: "1".repeat(64),
            multiplier_limit: crate::domain::Multiplier::ONE,
            weights: crate::domain::SchedulingWeights::default(),
            queue_capacity: 10,
            max_wait_secs: 0,
            allow_degrade: false,
            allow_managed_background: false,
            downstream_group_id: None,
            downstream_group_name: None,
            enforce_downstream_price: true,
            call_price_limit: None,
            per_call_lowest_price_first: false,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        group.id = "g1".into();
        tx.insert_group(&group).await.unwrap();
        tx.insert_account(&acc, None).await.unwrap();
        tx.commit().await.unwrap();

        // 后台模式（allow_session_refresh=false）：遇 401 不触发续期轮换。
        let bg_snap = load_probe_snapshot(&state, &acc.id, false).await.unwrap();
        let bg_bal = probe_account_snapshot(&state, &bg_snap, false).await;
        assert_eq!(bg_bal.status, "unavailable");
        assert_eq!(refresh_hits.load(Ordering::SeqCst), 0);

        // 手动模式（allow_session_refresh=true）：遇 401 自动续期一次并命中挂载前缀路径。
        let manual_bal = refresh_account(&state, &acc, 10.0, 7.2).await;
        assert_eq!(manual_bal.status, "ok");
        assert_eq!(manual_bal.amount.as_deref(), Some("66.50"));
        assert!(manual_bal.revision >= 1);
        assert_eq!(refresh_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn balance_cache_semaphore_caps_combined_concurrency_at_six() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let cache = Arc::new(BalanceCache::default());
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..12 {
            let cache = Arc::clone(&cache);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            handles.push(tokio::spawn(async move {
                let _permit = cache.acquire_permit().await;
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                active.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert!(max_active.load(Ordering::SeqCst) <= MAX_CONCURRENT_BALANCE_REFRESHES);
    }

    #[tokio::test]
    async fn site_key_filter_refreshes_only_matching_site_without_evicting_others() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();

        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_a_ref = Arc::clone(&hits_a);
        let site_a = spawn_mock(Router::new().route(
            "/v1/usage",
            get(move || {
                hits_a_ref.fetch_add(1, Ordering::SeqCst);
                async {
                    axum::Json(serde_json::json!({
                        "isValid": true,
                        "remaining": 4.25
                    }))
                }
            }),
        ))
        .await;

        let hits_b = Arc::new(AtomicUsize::new(0));
        let hits_b_ref = Arc::clone(&hits_b);
        let site_b = spawn_mock(Router::new().route(
            "/v1/usage",
            get(move || {
                hits_b_ref.fetch_add(1, Ordering::SeqCst);
                async {
                    axum::Json(serde_json::json!({
                        "isValid": true,
                        "remaining": 99.0
                    }))
                }
            }),
        ))
        .await;

        let group = crate::domain::Group {
            id: "g_site".into(),
            name: "SiteGroup".into(),
            key_prefix: "ak_f".into(),
            key_digest_hex: "3".repeat(64),
            multiplier_limit: crate::domain::Multiplier::ONE,
            weights: crate::domain::SchedulingWeights::default(),
            queue_capacity: 10,
            max_wait_secs: 0,
            allow_degrade: false,
            allow_managed_background: false,
            downstream_group_id: None,
            downstream_group_name: None,
            enforce_downstream_price: true,
            call_price_limit: None,
            per_call_lowest_price_first: false,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let mk_acc = |id: &str, name: &str, url: String| Account {
            id: id.into(),
            group_id: Some("g_site".into()),
            name: name.into(),
            base_url: url,
            management_url: None,
            preferred_protocol: crate::domain::Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: crate::domain::Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: crate::domain::Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: true,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let acc_a = mk_acc("acc_a", "站点A号", format!("{site_a}/v1"));
        let acc_b = mk_acc("acc_b", "站点B号", format!("{site_b}/v1"));
        let sealed_a = state.cipher.seal(b"sk-site-a").unwrap();
        let sealed_b = state.cipher.seal(b"sk-site-b").unwrap();

        let mut tx = state.store.begin_config().await.unwrap();
        tx.insert_group(&group).await.unwrap();
        tx.insert_account(&acc_a, None).await.unwrap();
        tx.insert_account(&acc_b, None).await.unwrap();
        tx.replace_account_keys(
            &acc_a.id,
            &[crate::storage::config::AccountKeyWrite {
                id: "ka".into(),
                label: "ka".into(),
                sealed_key: sealed_a,
                credential_digest: String::new(),
                limits: crate::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
        tx.replace_account_keys(
            &acc_b.id,
            &[crate::storage::config::AccountKeyWrite {
                id: "kb".into(),
                label: "kb".into(),
                sealed_key: sealed_b,
                credential_digest: String::new(),
                limits: crate::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        // 预先在缓存中存入站点 B 的余额。
        state.runtime.balances.put(
            acc_b.id.clone(),
            CachedBalance {
                status: "ok".into(),
                amount: Some("88.00".into()),
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "key".into(),
                source_protocol: "sub2api_usage".into(),
                reason: String::new(),
                fetched_at: 100,
            },
        );

        let filtered =
            refresh_all_enabled(&state, 10.0, 7.2, false, Some(&format!("{site_a}/v1/")))
                .await
                .unwrap();
        assert_eq!(filtered.balances.len(), 1);
        assert_eq!(filtered.balances[0].account_id, "acc_a");
        assert_eq!(filtered.balances[0].site_key, site_a);
        assert_eq!(filtered.balances[0].amount.as_deref(), Some("4.25"));
        assert!(filtered.balances[0].is_low);
        assert_eq!(hits_a.load(Ordering::SeqCst), 1);
        assert_eq!(hits_b.load(Ordering::SeqCst), 0);
        // 站点 B 缓存不得被部分刷新驱逐。
        assert_eq!(
            state
                .runtime
                .balances
                .get(&acc_b.id)
                .and_then(|b| b.amount)
                .as_deref(),
            Some("88.00")
        );

        // 含重复 /proxy/v1/v1 路径的站点：其 site_key 为 /proxy/v1，按该 site_key 回传刷新
        // 必须精确命中嵌套站点且不得顺带刷新同前缀的 /proxy/v1（key 为 /proxy）账号。
        let nested_hits = Arc::new(AtomicUsize::new(0));
        let nested_hits_ref = Arc::clone(&nested_hits);
        let sibling_hits = Arc::new(AtomicUsize::new(0));
        let sibling_hits_ref = Arc::clone(&sibling_hits);
        let fallback_hits = Arc::new(AtomicUsize::new(0));
        let fallback_hits_ref = Arc::clone(&fallback_hits);
        let site_nested = spawn_mock(
            Router::new()
                .route(
                    "/proxy/v1/v1/usage",
                    get(move || {
                        nested_hits_ref.fetch_add(1, Ordering::SeqCst);
                        async {
                            axum::Json(serde_json::json!({
                                "isValid": true,
                                "remaining": 15.5
                            }))
                        }
                    }),
                )
                .route(
                    "/proxy/v1/usage",
                    get(move || {
                        sibling_hits_ref.fetch_add(1, Ordering::SeqCst);
                        async {
                            axum::Json(serde_json::json!({
                                "isValid": true,
                                "remaining": 33.0
                            }))
                        }
                    }),
                )
                .route(
                    "/only-b/v1/usage",
                    get(move || {
                        fallback_hits_ref.fetch_add(1, Ordering::SeqCst);
                        async {
                            axum::Json(serde_json::json!({
                                "isValid": true,
                                "remaining": 22.0
                            }))
                        }
                    }),
                ),
        )
        .await;
        let acc_nested = mk_acc(
            "acc_nested",
            "嵌套V1号",
            format!("{site_nested}/proxy/v1/v1"),
        );
        let acc_sibling = mk_acc("acc_sibling", "单层V1号", format!("{site_nested}/proxy/v1"));
        let acc_only_b = mk_acc("acc_only_b", "回退V1号", format!("{site_nested}/only-b/v1"));
        let nested_site_key = site_key_of(&acc_nested.base_url);
        assert_eq!(nested_site_key, format!("{site_nested}/proxy/v1"));
        assert_eq!(
            site_key_of(&acc_sibling.base_url),
            format!("{site_nested}/proxy")
        );
        let sealed_nested = state.cipher.seal(b"sk-nested").unwrap();
        let sealed_sibling = state.cipher.seal(b"sk-sibling").unwrap();
        let sealed_only_b = state.cipher.seal(b"sk-only-b").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.insert_account(&acc_nested, None).await.unwrap();
        tx.insert_account(&acc_sibling, None).await.unwrap();
        tx.insert_account(&acc_only_b, None).await.unwrap();
        tx.replace_account_keys(
            &acc_nested.id,
            &[crate::storage::config::AccountKeyWrite {
                id: "kn".into(),
                label: "kn".into(),
                sealed_key: sealed_nested,
                credential_digest: String::new(),
                limits: crate::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
        tx.replace_account_keys(
            &acc_sibling.id,
            &[crate::storage::config::AccountKeyWrite {
                id: "ks".into(),
                label: "ks".into(),
                sealed_key: sealed_sibling,
                credential_digest: String::new(),
                limits: crate::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
        tx.replace_account_keys(
            &acc_only_b.id,
            &[crate::storage::config::AccountKeyWrite {
                id: "kb2".into(),
                label: "kb2".into(),
                sealed_key: sealed_only_b,
                credential_digest: String::new(),
                limits: crate::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let nested_res = refresh_all_enabled(&state, 10.0, 7.2, false, Some(&nested_site_key))
            .await
            .unwrap();
        assert_eq!(nested_res.balances.len(), 1);
        assert_eq!(nested_res.balances[0].account_id, "acc_nested");
        assert_eq!(nested_res.balances[0].site_key, nested_site_key);
        assert_eq!(nested_res.balances[0].amount.as_deref(), Some("15.50"));
        assert_eq!(nested_hits.load(Ordering::SeqCst), 1);
        assert_eq!(sibling_hits.load(Ordering::SeqCst), 0);
        assert_eq!(fallback_hits.load(Ordering::SeqCst), 0);
        assert_eq!(hits_a.load(Ordering::SeqCst), 1);
        assert_eq!(hits_b.load(Ordering::SeqCst), 0);

        // 无精确匹配时仍回退到剥离 /v1 后的站点键。
        let fallback_res = refresh_all_enabled(
            &state,
            10.0,
            7.2,
            false,
            Some(&format!("{site_nested}/only-b/v1")),
        )
        .await
        .unwrap();
        assert_eq!(fallback_res.balances.len(), 1);
        assert_eq!(fallback_res.balances[0].account_id, "acc_only_b");
        assert_eq!(
            fallback_res.balances[0].site_key,
            format!("{site_nested}/only-b")
        );
        assert_eq!(fallback_res.balances[0].amount.as_deref(), Some("22.00"));
        assert_eq!(fallback_hits.load(Ordering::SeqCst), 1);
        assert_eq!(sibling_hits.load(Ordering::SeqCst), 0);

        // 并发改址期间，expected_site_key 不一致时必须跳过探测与覆盖。
        let rev_skip = state.runtime.balances.begin_refresh(&acc_nested.id);
        let skipped = refresh_account_inner(
            &state,
            &acc_nested,
            rev_skip,
            false,
            Some("https://other.example.com"),
        )
        .await;
        assert!(skipped.is_none());
        assert_eq!(nested_hits.load(Ordering::SeqCst), 1);

        // 缓存条目绑定的 site_key/site_label 优先于陈旧的 ProbeAccountMeta。
        let stale_meta = ProbeAccountMeta::from_account(&acc_a);
        let rec_b = BalanceCacheRecord {
            balance: CachedBalance {
                status: "ok".into(),
                amount: Some("99.00".into()),
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "key".into(),
                source_protocol: "sub2api_usage".into(),
                reason: String::new(),
                fetched_at: 200,
            },
            revision: 99,
            site_key: Some(site_b.clone()),
            site_label: Some(site_label_of(&site_b, "站点B号")),
        };
        let snap = build_snapshot_from_meta(
            &stale_meta,
            "SiteGroup",
            Some(&rec_b),
            99,
            "inst",
            1,
            10.0,
            7.2,
        );
        assert_eq!(snap.site_key, site_b);
        assert_eq!(snap.site_label, site_label_of(&site_b, "站点B号"));
        assert_eq!(snap.amount.as_deref(), Some("99.00"));
    }

    #[tokio::test]
    async fn openai_billing_allows_negative_remaining_and_uses_tomorrow_end_date() {
        let captured_end = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_ref = Arc::clone(&captured_end);
        let origin = spawn_mock(
            Router::new()
                .route(
                    "/v1/dashboard/billing/subscription",
                    get(|| async { axum::Json(serde_json::json!({ "hard_limit_usd": 10.0 })) }),
                )
                .route(
                    "/v1/dashboard/billing/usage",
                    get(
                        move |axum::extract::Query(params): axum::extract::Query<
                            HashMap<String, String>,
                        >| {
                            let end = params.get("end_date").cloned().unwrap_or_default();
                            *captured_ref.lock().unwrap() = end;
                            async { axum::Json(serde_json::json!({ "total_usage": 1250.0 })) }
                        },
                    ),
                ),
        )
        .await;
        let upstream = UpstreamClient::new().unwrap();
        let bal = collect_balance_with_credentials(
            &upstream,
            &origin,
            true,
            MultiplierMode::Manual,
            None,
            None,
            Some("sk-overdrawn"),
        )
        .await;
        assert_eq!(bal.status, "ok");
        assert_eq!(bal.amount.as_deref(), Some("-2.50"));
        assert_eq!(bal.used_amount.as_deref(), Some("12.50"));
        let expected_end = {
            let tomorrow = time::OffsetDateTime::now_utc().date() + time::Duration::days(1);
            format!(
                "{:04}-{:02}-{:02}",
                tomorrow.year(),
                tomorrow.month() as u8,
                tomorrow.day()
            )
        };
        assert_eq!(*captured_end.lock().unwrap(), expected_end);
    }

    #[test]
    fn origin_of_strips_query_and_fragment_and_redirects_block_oauth_sso() {
        assert_eq!(
            origin_of("https://api.example.com/v1/?foo=bar#frag"),
            "https://api.example.com"
        );
        assert_eq!(
            origin_of("https://api.example.com/v1beta?key=abc"),
            "https://api.example.com"
        );
        assert_eq!(
            origin_of("https://api.example.com/sub/v1#section"),
            "https://api.example.com/sub"
        );
        assert_eq!(
            site_key_of("https://API.SMZ6.COM/v1/"),
            "https://api.smz6.com"
        );
        assert_eq!(site_key_of("https://api.smz6.com"), "https://api.smz6.com");
        assert_eq!(
            site_key_of("https://api.smz6.com/v1beta?x=1"),
            "https://api.smz6.com"
        );
        assert_eq!(
            site_key_of("https://api.smz6.com/V1"),
            "https://api.smz6.com"
        );
        assert_eq!(
            site_key_of("https://api.smz6.com/V1BETA?x=1"),
            "https://api.smz6.com"
        );
        assert_eq!(
            origin_of("https://api.example.com/Sub/V1"),
            "https://api.example.com/Sub"
        );
        assert_eq!(
            site_label_of(&site_key_of("https://API.SMZ6.COM/v1/"), "fallback"),
            "api.smz6.com"
        );
        assert_eq!(
            site_label_of("HTTPS://API.SMZ6.COM/V1/", "fallback"),
            "API.SMZ6.COM/V1"
        );
        assert_eq!(
            site_label_of(&site_key_of("https://relay.example.com/sub/v1"), "fallback"),
            "relay.example.com/sub"
        );
        assert_eq!(site_label_of("", "fallback-name"), "fallback-name");

        let cur = Url::parse("https://api.example.com/v1/usage").unwrap();
        for loc in ["/oauth/authorize", "/auth/oauth2", "/sso/login", "/sso"] {
            let mut headers = HeaderMap::new();
            headers.insert(LOCATION, HeaderValue::from_str(loc).unwrap());
            assert!(
                same_origin_redirect(&cur, StatusCode::FOUND, &headers).is_none(),
                "expected {loc} redirect to be blocked"
            );
        }
        let mut ok_headers = HeaderMap::new();
        ok_headers.insert(LOCATION, HeaderValue::from_static("/v1/usage/v2"));
        assert!(same_origin_redirect(&cur, StatusCode::FOUND, &ok_headers).is_some());
    }
}
