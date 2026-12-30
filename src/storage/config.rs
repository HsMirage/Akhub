//! 配置表的读写：分组、账号、Key 池、模型目录、逻辑模型、调度目标与站点凭据。
//!
//! 写操作只有一个入口：[`ConfigTx`]，一次 `BEGIN IMMEDIATE` 事务（§21）。管理端
//! 的每一次保存都在同一个事务里完成"改行 → 调和目标 → 装配候选配置 → 提交"，
//! 中途失败整体回滚，不会留下"账号搬了、目标没搬"的中间态。读操作同一份 SQL
//! 同时服务连接池（[`Store`] 上的 `list_*`）与事务（[`ConfigTx`] 上的同名方法）。

use anyhow::{Context, Result};
use sqlx::{Row, Sqlite, SqliteConnection, SqliteExecutor, SqlitePool, Transaction};
use time::OffsetDateTime;

use super::now_unix;
use super::store::{CalibrationRecord, Store};
use crate::domain::{
    Account, DispatchTarget, Group, Limits, LogicalModel, MediaCapabilities, Multiplier,
    MultiplierMode, Protocol, SchedulingWeights,
};

/// 配置修订号在 `app_settings` 里的键（§7.4 的乐观锁）。
const REVISION_KEY: &str = "config_revision";

/// 一把已落库的 Key 的元数据与密文（§4.2.1）。**不含明文**。
#[derive(Debug, Clone)]
pub struct AccountKeyRow {
    pub id: String,
    pub label: String,
    pub sealed_key: Vec<u8>,
    /// Key 级限额覆盖，逐项盖住账号默认值。
    pub limits: Limits,
    pub enabled: bool,
}

/// 准备写入 Key 池的一把 Key。密封与摘要都由调用方完成。
#[derive(Debug, Clone)]
pub struct AccountKeyWrite {
    pub id: String,
    pub label: String,
    pub sealed_key: Vec<u8>,
    /// 明文凭据的稳定摘要（hex）。空串表示"沿用旧行"，真正的摘要在凭据快照
    /// 装载时按明文现算（见 `crate::credential`）。
    pub credential_digest: String,
    pub limits: Limits,
    pub enabled: bool,
}

/// 账号模型目录里的一条记录：上游真名、对外名与选择状态（§16.2）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountModelRow {
    /// 上游真名（规范化后，保留大小写）。
    pub upstream_model: String,
    /// 对外名；未设置别名时等于上游真名。
    pub public_name: String,
    pub selected: bool,
    /// 管理员亲手把这一行从启用改成停用过（§16.2）。重新启用时清零。
    pub excluded: bool,
    /// 上游列表里已经消失但仍在选择集内（§16.5）。
    pub missing: bool,
    /// 上游 API（Sub2API `/v1/models` 或 New API `/api/pricing`）探测到的按次基准单价。
    pub upstream_call_price: Option<Multiplier>,
    /// 管理员手动配置的按次基准单价覆盖；非空时优先于 `upstream_call_price`。
    pub manual_call_price: Option<Multiplier>,
    /// 管理员手动配置的 Token 基准单价覆盖（USD/MTok，未乘有效倍率）；非空字段优先于 `upstream_price`。
    pub manual_token_prices: crate::multiplier::probe::ManualTokenPrices,
    /// 模型级媒体端点能力覆盖；非空时优先于账号级 `media_capabilities`。
    pub media_capabilities: Option<MediaCapabilities>,
    /// 上游模型基准价格快照（含 Token 计费模式与单价，供下游定价门控逐维比对）。
    pub upstream_price: crate::multiplier::probe::ModelPriceQuote,
    pub discovered_at: i64,
}

impl AccountModelRow {
    /// 管理员从没表达过态度的行：没启用、也没亲手停用过。只有这样的行才会
    /// 被"同组已有同名模型 → 默认勾选"改写（§16.2）。
    pub fn untouched(&self) -> bool {
        !self.selected && !self.excluded
    }

    /// 生效中的按次基准单价（尚未乘账号有效倍率）：手填优先于上游 API 值。
    pub fn configured_call_price(&self) -> Option<(Multiplier, &'static str)> {
        self.manual_call_price
            .map(|price| (price, "manual"))
            .or_else(|| self.upstream_call_price.map(|price| (price, "upstream")))
    }
}

/// 校准助手的用量汇总（§6.8）。
#[derive(Debug, Default, Clone, Copy)]
pub struct CalibrationUsage {
    pub requests: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    by_tokens: i128,
    by_requests: i128,
}

impl CalibrationUsage {
    /// Token 加权均倍率：站点按 Token 扣费，大请求理应占更大权重。上游完全没
    /// 上报用量时退回按请求数加权；没有样本时为 `None`。
    pub fn weighted_multiplier(&self) -> Option<Multiplier> {
        let tokens = i128::from(self.input_tokens + self.output_tokens);
        let (sum, weight) = if tokens > 0 {
            (self.by_tokens, tokens)
        } else {
            (self.by_requests, i128::from(self.requests))
        };
        (weight > 0).then(|| Multiplier::from_raw(((sum + weight / 2) / weight) as i64))
    }
}

fn to_time(raw: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(raw).unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

/// Sub2API 站点级登录会话凭据的完整持久化记录（含密封令牌）。
#[derive(Debug, Clone)]
pub struct Sub2ApiSiteRecord {
    pub base_url: String,
    pub sealed_refresh_token: Vec<u8>,
    pub sealed_access_token: Option<Vec<u8>>,
    pub access_expires_at: Option<i64>,
    pub generation: i64,
    pub last_refreshed_at: Option<i64>,
    pub last_error: Option<String>,
    /// 关联的推理域名/别名地址列表（已规范化，绝不向这些地址发送站点会话令牌）。
    pub alias_urls: Vec<String>,
    pub updated_at: i64,
}

/// Sub2API 站点级登录会话凭据的对外摘要（绝不包含令牌明文或密文）。
#[derive(Debug, Clone, serde::Serialize)]
pub struct Sub2ApiSiteSummary {
    pub base_url: String,
    pub has_refresh_token: bool,
    pub has_access_token: bool,
    pub access_expires_at: Option<i64>,
    pub last_refreshed_at: Option<i64>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub alias_urls: Vec<String>,
    pub updated_at: i64,
}

/// 规范化并去重原始外部输入的 Sub2API 关联推理域名列表（最多剥离一次末尾 `/v1` / `/v1beta`，
/// 保留路径大小写，并自动剔除空串与站点自身 `base_url`）。
///
/// 仅用于原始外部输入入口（如首次保存表单或公开接口发现）；已规范化持久键的编码/读取/备份往返
/// 请使用 [`canonical_sub2api_aliases`] 以避免对 `/proxy/v1` 等路径二次剥离。
pub fn normalize_sub2api_aliases(site_base_url: &str, raw_aliases: &[String]) -> Vec<String> {
    let self_key = canonical_sub2api_site_key(site_base_url);
    let mut seen = std::collections::BTreeSet::new();
    for raw in raw_aliases {
        let norm = normalize_sub2api_site(raw);
        if norm.is_empty() || norm == self_key {
            continue;
        }
        seen.insert(norm);
    }
    seen.into_iter().collect()
}

/// 去重并轻量规范化已处于规范键形态的 Sub2API 关联推理域名列表（保留路径大小写，绝不剥离 `/v1`）。
pub fn canonical_sub2api_aliases(site_base_url: &str, canonical_aliases: &[String]) -> Vec<String> {
    let self_key = canonical_sub2api_site_key(site_base_url);
    let mut seen = std::collections::BTreeSet::new();
    for item in canonical_aliases {
        let key = canonical_sub2api_site_key(item);
        if key.is_empty() || key == self_key {
            continue;
        }
        seen.insert(key);
    }
    seen.into_iter().collect()
}

fn parse_alias_urls_col(raw: Option<String>, site_base_url: &str) -> Vec<String> {
    let Some(text) = raw.filter(|s| !s.trim().is_empty()) else {
        return Vec::new();
    };
    let parsed: Vec<String> = serde_json::from_str(&text).unwrap_or_default();
    canonical_sub2api_aliases(site_base_url, &parsed)
}

fn encode_alias_urls_col(site_base_url: &str, aliases: &[String]) -> Option<String> {
    let canonical = canonical_sub2api_aliases(site_base_url, aliases);
    if canonical.is_empty() {
        None
    } else {
        serde_json::to_string(&canonical).ok()
    }
}

/// 跨删除/重建/备份恢复保持单调递增的 Sub2API 站点代次序列键（永不随备份回退）。
pub const SUB2API_SITE_GEN_SEQ_KEY: &str = "sub2api_site_gen_seq";

/// 站点级凭据的匹配键：去掉首尾空白与结尾斜杠，大小写不敏感。
fn normalize_site(base_url: &str) -> String {
    base_url.trim().trim_end_matches('/').to_ascii_lowercase()
}

/// 已规范化 Sub2API 站点键的轻量规范化：仅规范化 scheme/host、去除 query/fragment 与尾部斜杠，
/// **保留路径大小写，且不再剥离末尾 `/v1` 或 `/v1beta`**（避免 `/proxy/v1/v1` 等路径被重复剥离）。
pub fn canonical_sub2api_site_key(base_url: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if let Ok(mut url) = reqwest::Url::parse(trimmed) {
        url.set_query(None);
        url.set_fragment(None);
        let path = url.path().trim_end_matches('/').to_string();
        url.set_path(&path);
        return url.as_str().trim_end_matches('/').to_string();
    }
    trimmed.to_string()
}

/// 原始外部地址 → Sub2API 站点键（仅在原始输入入口调用**一次**）：
/// 规范化 scheme/host、去除 query/fragment、保留路径大小写，并最多剥离一次末尾 `/v1beta` 或 `/v1`。
pub fn normalize_sub2api_site(base_url: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if let Ok(mut url) = reqwest::Url::parse(trimmed) {
        url.set_query(None);
        url.set_fragment(None);
        let path = url.path().trim_end_matches('/').to_string();
        let stripped = path
            .strip_suffix("/v1beta")
            .or_else(|| path.strip_suffix("/v1"))
            .unwrap_or(&path)
            .trim_end_matches('/');
        url.set_path(stripped);
        return url.as_str().trim_end_matches('/').to_string();
    }
    trimmed.to_string()
}

/// 在事务内为新建/覆盖/重建的 `sub2api_sites` 记录分配跨删除单调递增的 `generation`。
pub(super) async fn next_sub2api_site_generation(conn: &mut SqliteConnection) -> Result<i64> {
    let seq_raw: Option<String> =
        sqlx::query_scalar("SELECT value FROM app_settings WHERE key = ?")
            .bind(SUB2API_SITE_GEN_SEQ_KEY)
            .fetch_optional(&mut *conn)
            .await?;
    let seq = seq_raw.and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
    let max_existing: i64 =
        sqlx::query_scalar("SELECT COALESCE(MAX(generation), 0) FROM sub2api_sites")
            .fetch_one(&mut *conn)
            .await?;
    let next = seq.max(max_existing).saturating_add(1);
    sqlx::query(
        "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                                        updated_at = excluded.updated_at",
    )
    .bind(SUB2API_SITE_GEN_SEQ_KEY)
    .bind(next.to_string())
    .bind(now_unix())
    .execute(&mut *conn)
    .await?;
    Ok(next)
}

// ------------------------------------------------------------------ 共享读

async fn read_groups<'e>(e: impl SqliteExecutor<'e>) -> Result<Vec<Group>> {
    let rows = sqlx::query("SELECT * FROM groups ORDER BY created_at")
        .fetch_all(e)
        .await?;
    rows.iter().map(row_to_group).collect()
}

async fn read_accounts<'e>(e: impl SqliteExecutor<'e>) -> Result<Vec<Account>> {
    let rows = sqlx::query("SELECT a.*, m.management_url FROM upstream_accounts a LEFT JOIN account_management_urls m ON m.account_id = a.id ORDER BY a.created_at, a.id")
        .fetch_all(e)
        .await?;
    rows.iter().map(row_to_account).collect()
}

async fn read_account<'e>(e: impl SqliteExecutor<'e>, id: &str) -> Result<Option<Account>> {
    sqlx::query("SELECT a.*, m.management_url FROM upstream_accounts a LEFT JOIN account_management_urls m ON m.account_id = a.id WHERE a.id = ?")
        .bind(id)
        .fetch_optional(e)
        .await?
        .as_ref()
        .map(row_to_account)
        .transpose()
}

/// 排序必须稳定：Key 池的抽签顺序、界面展示顺序与快照重建后的顺序都要一致，
/// 否则"同一份配置"会因为行序不同而给出不同的分配（§4.2.1）。
async fn read_account_keys<'e>(
    e: impl SqliteExecutor<'e>,
    account_id: &str,
) -> Result<Vec<AccountKeyRow>> {
    let rows = sqlx::query(
        "SELECT id, label, sealed_key, limit_rpm, limit_tpm, limit_concurrency, enabled
           FROM upstream_account_keys
          WHERE account_id = ?
          ORDER BY created_at, id",
    )
    .bind(account_id)
    .fetch_all(e)
    .await
    .context("读取账号 Key 池失败")?;
    rows.iter().map(row_to_account_key).collect()
}

fn row_to_account_key(row: &sqlx::sqlite::SqliteRow) -> Result<AccountKeyRow> {
    Ok(AccountKeyRow {
        id: row.try_get("id")?,
        label: row.try_get("label")?,
        sealed_key: row.try_get("sealed_key")?,
        limits: row_to_limits(row)?,
        enabled: row.try_get::<i64, _>("enabled")? != 0,
    })
}

fn parse_media_capabilities_column(raw: Option<String>) -> Result<Option<MediaCapabilities>> {
    match raw {
        Some(text) if !text.trim().is_empty() => Ok(Some(
            MediaCapabilities::parse_json(&text)
                .with_context(|| format!("数据库中的 media_capabilities JSON 无法解析：{text}"))?,
        )),
        _ => Ok(None),
    }
}

fn row_to_account_model(row: &sqlx::sqlite::SqliteRow) -> Result<AccountModelRow> {
    let upstream_call_price = row
        .try_get::<Option<i64>, _>("upstream_call_price")?
        .map(Multiplier::from_raw);
    let billing_mode = row
        .try_get::<Option<String>, _>("upstream_billing_mode")?
        .as_deref()
        .map(crate::multiplier::probe::PriceBillingMode::parse)
        .unwrap_or_default();
    let currency = row
        .try_get::<Option<String>, _>("upstream_price_currency")?
        .filter(|s| !s.trim().is_empty());
    let call_price_tiers = crate::multiplier::probe::parse_price_tiers_json(
        row.try_get::<Option<String>, _>("upstream_call_price_tiers")?
            .as_deref(),
    );
    let video_per_sec = row
        .try_get::<Option<i64>, _>("upstream_video_price")?
        .map(Multiplier::from_raw);
    let video_price_tiers = crate::multiplier::probe::parse_price_tiers_json(
        row.try_get::<Option<String>, _>("upstream_video_price_tiers")?
            .as_deref(),
    );
    let upstream_price = crate::multiplier::probe::ModelPriceQuote {
        billing_mode,
        currency,
        call_price: upstream_call_price,
        call_price_tiers,
        video_per_sec,
        video_price_tiers,
        input_per_mtok: row
            .try_get::<Option<i64>, _>("upstream_input_price")?
            .map(Multiplier::from_raw),
        output_per_mtok: row
            .try_get::<Option<i64>, _>("upstream_output_price")?
            .map(Multiplier::from_raw),
        cache_read_per_mtok: row
            .try_get::<Option<i64>, _>("upstream_cache_read_price")?
            .map(Multiplier::from_raw),
        cache_write_per_mtok: row
            .try_get::<Option<i64>, _>("upstream_cache_write_price")?
            .map(Multiplier::from_raw),
    };
    let manual_token_prices = crate::multiplier::probe::ManualTokenPrices {
        input_per_mtok: row
            .try_get::<Option<i64>, _>("manual_input_price")?
            .map(Multiplier::from_raw),
        output_per_mtok: row
            .try_get::<Option<i64>, _>("manual_output_price")?
            .map(Multiplier::from_raw),
        cache_read_per_mtok: row
            .try_get::<Option<i64>, _>("manual_cache_read_price")?
            .map(Multiplier::from_raw),
        cache_write_per_mtok: row
            .try_get::<Option<i64>, _>("manual_cache_write_price")?
            .map(Multiplier::from_raw),
    };
    Ok(AccountModelRow {
        upstream_model: row.try_get("upstream_model")?,
        public_name: row.try_get("public_name")?,
        selected: row.try_get("selected")?,
        excluded: row.try_get("excluded")?,
        missing: row.try_get("missing")?,
        upstream_call_price,
        manual_call_price: row
            .try_get::<Option<i64>, _>("manual_call_price")?
            .map(Multiplier::from_raw),
        manual_token_prices,
        media_capabilities: parse_media_capabilities_column(
            row.try_get::<Option<String>, _>("media_capabilities")?,
        )?,
        upstream_price,
        discovered_at: row.try_get("discovered_at")?,
    })
}

async fn read_account_models<'e>(
    e: impl SqliteExecutor<'e>,
    account_id: &str,
) -> Result<Vec<AccountModelRow>> {
    let rows =
        sqlx::query("SELECT * FROM account_models WHERE account_id = ? ORDER BY public_name")
            .bind(account_id)
            .fetch_all(e)
            .await?;
    rows.iter().map(row_to_account_model).collect()
}

async fn read_all_account_models<'e>(
    e: impl SqliteExecutor<'e>,
) -> Result<Vec<(String, AccountModelRow)>> {
    let rows = sqlx::query("SELECT * FROM account_models ORDER BY account_id, public_name")
        .fetch_all(e)
        .await?;
    rows.iter()
        .map(|row| Ok((row.try_get("account_id")?, row_to_account_model(row)?)))
        .collect()
}

async fn read_logical_models<'e>(e: impl SqliteExecutor<'e>) -> Result<Vec<LogicalModel>> {
    let rows = sqlx::query("SELECT * FROM logical_models ORDER BY created_at")
        .fetch_all(e)
        .await?;
    rows.iter().map(row_to_logical_model).collect()
}

async fn read_targets<'e>(e: impl SqliteExecutor<'e>) -> Result<Vec<DispatchTarget>> {
    let rows = sqlx::query("SELECT * FROM dispatch_targets ORDER BY created_at")
        .fetch_all(e)
        .await?;
    rows.iter().map(row_to_target).collect()
}

async fn read_new_api_site<'e>(
    e: impl SqliteExecutor<'e>,
    base_url: &str,
) -> Result<Option<(String, Vec<u8>)>> {
    let row = sqlx::query("SELECT user_id, sealed_token FROM new_api_sites WHERE base_url = ?")
        .bind(normalize_site(base_url))
        .fetch_optional(e)
        .await?;
    row.map(|row| Ok((row.try_get("user_id")?, row.try_get("sealed_token")?)))
        .transpose()
}

fn row_to_sub2api_site(row: &sqlx::sqlite::SqliteRow) -> Result<Sub2ApiSiteRecord> {
    let base_url: String = row.try_get("base_url")?;
    let alias_raw: Option<String> = row.try_get("alias_urls")?;
    let alias_urls = parse_alias_urls_col(alias_raw, &base_url);
    Ok(Sub2ApiSiteRecord {
        base_url,
        sealed_refresh_token: row.try_get("sealed_refresh_token")?,
        sealed_access_token: row.try_get("sealed_access_token")?,
        access_expires_at: row.try_get("access_expires_at")?,
        generation: row.try_get("generation")?,
        last_refreshed_at: row.try_get("last_refreshed_at")?,
        last_error: row.try_get("last_error")?,
        alias_urls,
        updated_at: row.try_get("updated_at")?,
    })
}

async fn read_sub2api_site<'e>(
    e: impl SqliteExecutor<'e>,
    base_url: &str,
) -> Result<Option<Sub2ApiSiteRecord>> {
    let key = canonical_sub2api_site_key(base_url);
    let row = sqlx::query(
        "SELECT base_url, sealed_refresh_token, sealed_access_token, access_expires_at,
                generation, last_refreshed_at, last_error, alias_urls, updated_at
         FROM sub2api_sites WHERE base_url = ?",
    )
    .bind(&key)
    .fetch_optional(e)
    .await?;
    row.as_ref().map(row_to_sub2api_site).transpose()
}

async fn read_revision<'e>(e: impl SqliteExecutor<'e>) -> Result<u64> {
    let stored: Option<String> = sqlx::query_scalar("SELECT value FROM app_settings WHERE key = ?")
        .bind(REVISION_KEY)
        .fetch_optional(e)
        .await?;
    // 从 1 起步：0 在客户端是"还没读到过版本"的意思（web/src/lib/api.ts）。
    Ok(stored.and_then(|v| v.parse().ok()).unwrap_or(1))
}

// ------------------------------------------------------------- 连接池上的读

impl Store {
    pub async fn list_groups(&self) -> Result<Vec<Group>> {
        read_groups(self.pool()).await
    }

    pub async fn list_accounts(&self) -> Result<Vec<Account>> {
        read_accounts(self.pool()).await
    }

    pub async fn account(&self, id: &str) -> Result<Option<Account>> {
        read_account(self.pool(), id).await
    }

    /// 一个账号的 Key 池，按创建时间稳定排序。
    pub async fn list_account_key_rows(&self, account_id: &str) -> Result<Vec<AccountKeyRow>> {
        read_account_keys(self.pool(), account_id).await
    }

    /// 加载整份运行时快照只需一次查询。每个账号内的顺序与单账号接口一致。
    pub(crate) async fn account_keys_by_account(
        &self,
    ) -> Result<std::collections::HashMap<String, Vec<AccountKeyRow>>> {
        let rows = sqlx::query(
            "SELECT account_id, id, label, sealed_key, limit_rpm, limit_tpm, limit_concurrency, enabled
             FROM upstream_account_keys ORDER BY account_id, created_at, id",
        ).fetch_all(self.pool()).await?;
        let mut grouped = std::collections::HashMap::<String, Vec<AccountKeyRow>>::new();
        for row in rows {
            grouped
                .entry(row.try_get("account_id")?)
                .or_default()
                .push(row_to_account_key(&row)?);
        }
        Ok(grouped)
    }

    /// 读取 New API 倍率探针的访问令牌信封。
    pub async fn account_sealed_new_api_token(&self, account_id: &str) -> Result<Option<Vec<u8>>> {
        Ok(
            sqlx::query_scalar("SELECT new_api_token FROM upstream_secrets WHERE account_id = ?")
                .bind(account_id)
                .fetch_optional(self.pool())
                .await?
                .flatten(),
        )
    }

    pub async fn list_account_models(&self, account_id: &str) -> Result<Vec<AccountModelRow>> {
        read_account_models(self.pool(), account_id).await
    }

    pub async fn list_all_account_models(&self) -> Result<Vec<(String, AccountModelRow)>> {
        read_all_account_models(self.pool()).await
    }

    /// 分组内所有账号目录里可选的模型（§6.5）。返回（对外名, 账号名），
    /// 已标记缺失的模型不出现。
    pub async fn group_available_models(&self, group_id: &str) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(
            "SELECT am.public_name AS public_name, a.name AS account_name
             FROM account_models am
             JOIN upstream_accounts a ON a.id = am.account_id
             WHERE a.group_id = ? AND am.missing = 0
             ORDER BY am.public_name, a.name",
        )
        .bind(group_id)
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|row| Ok((row.try_get("public_name")?, row.try_get("account_name")?)))
            .collect()
    }

    pub async fn list_logical_models(&self) -> Result<Vec<LogicalModel>> {
        read_logical_models(self.pool()).await
    }

    pub async fn list_targets(&self) -> Result<Vec<DispatchTarget>> {
        read_targets(self.pool()).await
    }

    /// 读取某个 Base URL 的站点级 New API 凭据（§6.4）。返回 (用户 ID, 密封令牌)。
    pub async fn new_api_site(&self, base_url: &str) -> Result<Option<(String, Vec<u8>)>> {
        read_new_api_site(self.pool(), base_url).await
    }

    /// 站点级凭据列表（不回吐令牌本身）。
    pub async fn list_new_api_sites(&self) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query("SELECT base_url, user_id FROM new_api_sites ORDER BY base_url")
            .fetch_all(self.pool())
            .await?;
        rows.iter()
            .map(|row| Ok((row.try_get("base_url")?, row.try_get("user_id")?)))
            .collect()
    }

    /// 读取某个管理地址的 Sub2API 站点级登录会话凭据（自动剥离末尾 `/v1`）。
    pub async fn sub2api_site(&self, base_url: &str) -> Result<Option<Sub2ApiSiteRecord>> {
        read_sub2api_site(self.pool(), base_url).await
    }

    /// 读取全部 Sub2API 站点级登录会话完整记录（供跨域名别名匹配使用）。
    pub async fn list_sub2api_site_records(&self) -> Result<Vec<Sub2ApiSiteRecord>> {
        let rows = sqlx::query(
            "SELECT base_url, sealed_refresh_token, sealed_access_token, access_expires_at,
                    generation, last_refreshed_at, last_error, alias_urls, updated_at
             FROM sub2api_sites
             ORDER BY base_url",
        )
        .fetch_all(self.pool())
        .await?;
        rows.iter().map(row_to_sub2api_site).collect()
    }

    /// 列出已配置的 Sub2API 站点级登录会话摘要（绝不回吐令牌）。
    pub async fn list_sub2api_sites(&self) -> Result<Vec<Sub2ApiSiteSummary>> {
        let rows = sqlx::query(
            "SELECT base_url,
                    (length(sealed_refresh_token) > 0) AS has_refresh_token,
                    (sealed_access_token IS NOT NULL AND length(sealed_access_token) > 0) AS has_access_token,
                    access_expires_at,
                    last_refreshed_at,
                    last_error,
                    alias_urls,
                    updated_at
             FROM sub2api_sites
             ORDER BY base_url",
        )
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|row| {
                let base_url: String = row.try_get("base_url")?;
                let alias_raw: Option<String> = row.try_get("alias_urls")?;
                let alias_urls = parse_alias_urls_col(alias_raw, &base_url);
                Ok(Sub2ApiSiteSummary {
                    base_url,
                    has_refresh_token: row.try_get::<i64, _>("has_refresh_token")? != 0,
                    has_access_token: row.try_get::<i64, _>("has_access_token")? != 0,
                    access_expires_at: row.try_get("access_expires_at")?,
                    last_refreshed_at: row.try_get("last_refreshed_at")?,
                    last_error: row.try_get("last_error")?,
                    alias_urls,
                    updated_at: row.try_get("updated_at")?,
                })
            })
            .collect()
    }

    /// 在单个 `BEGIN IMMEDIATE` 事务内按 `generation` CAS 原子合并写入自动发现的关联推理域名：
    /// 绝不覆盖管理员并发重建的新站点，也避免与并发 `update_sub2api_site_aliases` 交错丢失修改。
    /// 调用方传入的 `discovered` 应已完成入口规范化。
    pub async fn merge_sub2api_site_aliases_cas(
        &self,
        base_url: &str,
        expected_generation: i64,
        discovered: &[String],
    ) -> Result<bool> {
        if discovered.is_empty() {
            return Ok(false);
        }
        let key = canonical_sub2api_site_key(base_url);
        let mut tx = self.pool().begin_with("BEGIN IMMEDIATE").await?;
        let Some(current) = read_sub2api_site(&mut *tx, &key).await? else {
            return Ok(false);
        };
        if current.generation != expected_generation {
            return Ok(false);
        }
        let mut merged = current.alias_urls.clone();
        merged.extend(discovered.iter().cloned());
        let canonical = canonical_sub2api_aliases(&current.base_url, &merged);
        if canonical == current.alias_urls {
            return Ok(false);
        }
        let encoded = encode_alias_urls_col(&current.base_url, &canonical);
        let affected = sqlx::query(
            "UPDATE sub2api_sites
             SET alias_urls = ?,
                 updated_at = ?
             WHERE base_url = ? AND generation = ?",
        )
        .bind(encoded)
        .bind(now_unix())
        .bind(&key)
        .bind(expected_generation)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(affected > 0)
    }

    /// 自动续期成功后按 `generation` CAS 回写轮换后的 `refresh_token` 与 `access_token`。
    ///
    /// 不走配置版本锁：即使后台自动同步触发刷新也不会因并发配置修改而丢失轮换出的新令牌；
    /// 若管理员期间手工覆盖或删除了该站点，CAS 命中 0 行，旧刷新结果被安全丢弃。
    pub async fn update_sub2api_site_tokens_cas(
        &self,
        base_url: &str,
        expected_generation: i64,
        sealed_refresh_token: &[u8],
        sealed_access_token: &[u8],
        access_expires_at: Option<i64>,
        refreshed_at: i64,
    ) -> Result<bool> {
        let affected = sqlx::query(
            "UPDATE sub2api_sites
             SET sealed_refresh_token = ?,
                 sealed_access_token  = ?,
                 access_expires_at    = ?,
                 last_refreshed_at    = ?,
                 last_error           = NULL,
                 updated_at           = ?
             WHERE base_url = ? AND generation = ?",
        )
        .bind(sealed_refresh_token)
        .bind(sealed_access_token)
        .bind(access_expires_at)
        .bind(refreshed_at)
        .bind(refreshed_at)
        .bind(canonical_sub2api_site_key(base_url))
        .bind(expected_generation)
        .execute(self.pool())
        .await?
        .rows_affected();
        Ok(affected > 0)
    }

    /// 续期或验证失败时按 `generation` CAS 记录脱敏错误信息，供设置页提示管理员及时更新。
    pub async fn record_sub2api_site_error_cas(
        &self,
        base_url: &str,
        expected_generation: i64,
        error_text: Option<&str>,
    ) -> Result<bool> {
        let affected = sqlx::query(
            "UPDATE sub2api_sites
             SET last_error = ?,
                 updated_at = ?
             WHERE base_url = ? AND generation = ?",
        )
        .bind(error_text)
        .bind(now_unix())
        .bind(canonical_sub2api_site_key(base_url))
        .bind(expected_generation)
        .execute(self.pool())
        .await?
        .rows_affected();
        Ok(affected > 0)
    }

    /// 静态个人密钥（如 `uak_`）验证或拉取成功后按 `generation` CAS 清错并更新 `last_refreshed_at`。
    pub async fn record_sub2api_site_verified_cas(
        &self,
        base_url: &str,
        expected_generation: i64,
        verified_at: i64,
    ) -> Result<bool> {
        let affected = sqlx::query(
            "UPDATE sub2api_sites
             SET last_refreshed_at = ?,
                 last_error        = NULL,
                 updated_at        = ?
             WHERE base_url = ? AND generation = ?",
        )
        .bind(verified_at)
        .bind(verified_at)
        .bind(canonical_sub2api_site_key(base_url))
        .bind(expected_generation)
        .execute(self.pool())
        .await?
        .rows_affected();
        Ok(affected > 0)
    }

    /// 一次性返回所有已配置独立 New API 令牌的账号 ID 集合，消除 `list_accounts` 的 N+1 查询。
    pub async fn accounts_with_new_api_token(&self) -> Result<std::collections::HashSet<String>> {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT account_id FROM upstream_secrets WHERE new_api_token IS NOT NULL",
        )
        .fetch_all(self.pool())
        .await?;
        Ok(ids.into_iter().collect())
    }

    /// 校准助手的样本（§6.8）：这个账号自己在这个模型上的成功请求，按当时的
    /// 有效倍率分桶。
    pub async fn calibration_usage(
        &self,
        account_id: &str,
        logical_model: &str,
        since: i64,
    ) -> Result<CalibrationUsage> {
        let rows = sqlx::query(
            "SELECT effective_multiplier, COUNT(*) AS requests,
                    COALESCE(SUM(input_tokens), 0) AS input_tokens,
                    COALESCE(SUM(output_tokens), 0) AS output_tokens
               FROM request_records
              WHERE account_id = ? AND logical_model = ? AND started_at >= ?
                AND http_status >= 200 AND http_status < 300 AND error_code IS NULL
                AND effective_multiplier IS NOT NULL
              GROUP BY effective_multiplier",
        )
        .bind(account_id)
        .bind(logical_model)
        .bind(since)
        .fetch_all(self.pool())
        .await
        .context("读取校准样本失败")?;
        let mut usage = CalibrationUsage::default();
        for row in &rows {
            let requests: i64 = row.try_get("requests")?;
            let input: i64 = row.try_get("input_tokens")?;
            let output: i64 = row.try_get("output_tokens")?;
            let multiplier: i64 = row.try_get("effective_multiplier")?;
            usage.requests += requests;
            usage.input_tokens += input;
            usage.output_tokens += output;
            usage.by_tokens += i128::from(multiplier) * i128::from(input + output);
            usage.by_requests += i128::from(multiplier) * i128::from(requests);
        }
        Ok(usage)
    }

    /// 开一个配置写事务。生产路径请走 `AppState::write_config`：它负责乐观锁、
    /// 修订号、候选配置校验与快照切换；这里直接暴露是为了测试夹具。
    pub async fn begin_config(&self) -> Result<ConfigTx> {
        ConfigTx::begin(self.pool()).await
    }

    // 下面几个是测试夹具的便捷写法：各自一个事务，不推进修订号、不重载配置。

    pub async fn insert_group(&self, group: &Group) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.insert_group(group).await?;
        tx.commit().await
    }

    pub async fn delete_group(&self, id: &str) -> Result<bool> {
        let mut tx = self.begin_config().await?;
        let deleted = tx.delete_group(id).await?;
        tx.commit().await?;
        Ok(deleted)
    }

    pub async fn insert_account(&self, account: &Account) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.insert_account(account, None).await?;
        tx.commit().await
    }

    pub async fn update_account(
        &self,
        account: &Account,
        new_api_token: Option<&[u8]>,
    ) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.update_account(account, new_api_token).await?;
        tx.commit().await
    }

    pub async fn replace_account_keys(
        &self,
        account_id: &str,
        keys: &[AccountKeyWrite],
    ) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.replace_account_keys(account_id, keys).await?;
        tx.commit().await
    }

    pub async fn upsert_account_model(
        &self,
        account_id: &str,
        row: &AccountModelRow,
    ) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.upsert_account_models(account_id, std::slice::from_ref(row))
            .await?;
        tx.commit().await
    }

    pub async fn insert_logical_model(&self, model: &LogicalModel) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.apply_config_delta(std::slice::from_ref(model), &[], &[], &[])
            .await?;
        tx.commit().await
    }

    pub async fn insert_target(&self, target: &DispatchTarget) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.apply_config_delta(&[], std::slice::from_ref(target), &[], &[])
            .await?;
        tx.commit().await
    }
}

// ------------------------------------------------------------------ 写事务

/// 一次配置写事务（§21）。
///
/// 以 `BEGIN IMMEDIATE` 开始：一开事务就拿到写锁，"先读后写"的两个并发写者
/// 不会在提交时才发现撞车。丢弃而不提交即回滚。
///
/// **事务里只能用这里的方法读写**：在事务进行中再去用连接池读，读到的是提交
/// 前的旧状态；测试用的内存库只有一条连接，那样做会直接卡死。
pub struct ConfigTx {
    tx: Transaction<'static, Sqlite>,
}

impl ConfigTx {
    pub(crate) async fn begin(pool: &SqlitePool) -> Result<Self> {
        let tx = pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .context("开始配置写事务失败")?;
        Ok(Self { tx })
    }

    pub async fn commit(self) -> Result<()> {
        self.tx.commit().await.context("提交配置写事务失败")
    }

    fn conn(&mut self) -> &mut SqliteConnection {
        &mut self.tx
    }

    /// 仅比较同一事务独占连接上两次读数的差值，连接池中之前的写入不参与判定。
    pub(crate) async fn total_changes(&mut self) -> Result<i64> {
        sqlx::query_scalar("SELECT total_changes()")
            .fetch_one(self.conn())
            .await
            .context("读取配置连接累计变更数失败")
    }

    // -------------------------------------------------------------- 修订号

    /// 当前配置修订号。每一次管理端写入都会推进它（§7.4）。
    /// 授权和维护操作的审计与配置变更一起提交。
    pub(crate) async fn audit(&mut self, actor: &str, action: &str, object: &str) -> Result<()> {
        super::store::insert_audit(self.conn(), actor, action, object, "ok").await
    }

    pub async fn revision(&mut self) -> Result<u64> {
        read_revision(self.conn()).await
    }

    pub async fn set_revision(&mut self, revision: u64) -> Result<()> {
        self.set_app_setting(REVISION_KEY, &revision.to_string())
            .await
    }

    pub async fn get_app_setting(&mut self, key: &str) -> Result<Option<String>> {
        let value: Option<String> =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = ?")
                .bind(key)
                .fetch_optional(self.conn())
                .await?;
        Ok(value)
    }

    pub async fn set_app_setting(&mut self, key: &str, value: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        )
        .bind(key)
        .bind(value)
        .bind(now_unix())
        .execute(self.conn())
        .await?;
        Ok(())
    }

    // ------------------------------------------------------------------ 读

    pub async fn list_groups(&mut self) -> Result<Vec<Group>> {
        read_groups(self.conn()).await
    }

    pub async fn list_accounts(&mut self) -> Result<Vec<Account>> {
        read_accounts(self.conn()).await
    }

    pub async fn account(&mut self, id: &str) -> Result<Option<Account>> {
        read_account(self.conn(), id).await
    }

    pub async fn list_account_key_rows(&mut self, account_id: &str) -> Result<Vec<AccountKeyRow>> {
        read_account_keys(self.conn(), account_id).await
    }

    /// 上游查询结束后在写事务内确认启用凭据和顺序没有改变。
    pub(crate) async fn enabled_keys_match(
        &mut self,
        account_id: &str,
        original: &[AccountKeyRow],
    ) -> Result<bool> {
        fn enabled(rows: &[AccountKeyRow]) -> impl Iterator<Item = (&str, &[u8])> {
            rows.iter()
                .filter(|row| row.enabled)
                .map(|row| (row.id.as_str(), row.sealed_key.as_slice()))
        }
        let current = self.list_account_key_rows(account_id).await?;
        Ok(enabled(original).eq(enabled(&current)))
    }

    /// 记录账号上次完成模型同步的时间。与目录更新一起提交。
    pub(crate) async fn touch_model_sync(&mut self, account_id: &str, at: i64) -> Result<()> {
        sqlx::query("UPDATE upstream_accounts SET model_synced_at = ? WHERE id = ?")
            .bind(at)
            .bind(account_id)
            .execute(self.conn())
            .await?;
        Ok(())
    }

    pub async fn list_account_models(&mut self, account_id: &str) -> Result<Vec<AccountModelRow>> {
        read_account_models(self.conn(), account_id).await
    }

    pub async fn list_all_account_models(&mut self) -> Result<Vec<(String, AccountModelRow)>> {
        read_all_account_models(self.conn()).await
    }

    pub async fn list_logical_models(&mut self) -> Result<Vec<LogicalModel>> {
        read_logical_models(self.conn()).await
    }

    pub async fn list_targets(&mut self) -> Result<Vec<DispatchTarget>> {
        read_targets(self.conn()).await
    }

    /// 补价仅需当前账号尚未建档的启用目标，按创建顺序保留对外名的选择规则。
    pub(crate) async fn uncatalogued_targets(
        &mut self,
        account_id: &str,
    ) -> Result<Vec<(String, String)>> {
        sqlx::query_as(
            "SELECT t.upstream_model, m.name
             FROM dispatch_targets t JOIN logical_models m ON m.id = t.logical_model_id
             WHERE t.account_id = ? AND t.enabled = 1
               AND NOT EXISTS (
                   SELECT 1 FROM account_models a
                   WHERE a.account_id = t.account_id AND a.upstream_model = t.upstream_model
               )
             ORDER BY t.created_at, t.rowid",
        )
        .bind(account_id)
        .fetch_all(self.conn())
        .await
        .context("读取当前账号待补价的调度目标失败")
    }

    pub async fn new_api_site(&mut self, base_url: &str) -> Result<Option<(String, Vec<u8>)>> {
        read_new_api_site(self.conn(), base_url).await
    }

    pub async fn has_new_api_token(&mut self, account_id: &str) -> Result<bool> {
        let token: Option<Option<Vec<u8>>> =
            sqlx::query_scalar("SELECT new_api_token FROM upstream_secrets WHERE account_id = ?")
                .bind(account_id)
                .fetch_optional(self.conn())
                .await?;
        Ok(token.flatten().is_some())
    }

    // ---------------------------------------------------------------- 分组

    pub async fn insert_group(&mut self, group: &Group) -> Result<()> {
        sqlx::query(
            "INSERT INTO groups (id, name, key_prefix, key_digest_hex, multiplier_limit,
                weight_multiplier, weight_reliability, weight_first_token, weight_throughput,
                weight_cache_hit, queue_capacity, max_wait_secs, allow_degrade,
                allow_managed_background, downstream_group_id, downstream_group_name,
                enforce_downstream_price, call_price_limit, per_call_lowest_price_first,
                created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&group.id)
        .bind(&group.name)
        .bind(&group.key_prefix)
        .bind(&group.key_digest_hex)
        .bind(group.multiplier_limit.raw())
        .bind(group.weights.multiplier)
        .bind(group.weights.reliability)
        .bind(group.weights.first_token)
        .bind(group.weights.throughput)
        .bind(group.weights.cache_hit)
        .bind(group.queue_capacity)
        .bind(group.max_wait_secs)
        .bind(group.allow_degrade)
        .bind(group.allow_managed_background)
        .bind(group.downstream_group_id)
        .bind(&group.downstream_group_name)
        .bind(group.enforce_downstream_price)
        .bind(group.call_price_limit.map(Multiplier::raw))
        .bind(group.per_call_lowest_price_first)
        .bind(group.created_at.unix_timestamp())
        .execute(self.conn())
        .await
        .context("写入分组失败")?;
        Ok(())
    }

    pub async fn update_group(&mut self, group: &Group) -> Result<()> {
        sqlx::query(
            "UPDATE groups SET name = ?, key_prefix = ?, key_digest_hex = ?, multiplier_limit = ?,
                weight_multiplier = ?, weight_reliability = ?, weight_first_token = ?,
                weight_throughput = ?, weight_cache_hit = ?, queue_capacity = ?,
                max_wait_secs = ?, allow_degrade = ?, allow_managed_background = ?,
                downstream_group_id = ?, downstream_group_name = ?,
                enforce_downstream_price = ?, call_price_limit = ?,
                per_call_lowest_price_first = ? WHERE id = ?",
        )
        .bind(&group.name)
        .bind(&group.key_prefix)
        .bind(&group.key_digest_hex)
        .bind(group.multiplier_limit.raw())
        .bind(group.weights.multiplier)
        .bind(group.weights.reliability)
        .bind(group.weights.first_token)
        .bind(group.weights.throughput)
        .bind(group.weights.cache_hit)
        .bind(group.queue_capacity)
        .bind(group.max_wait_secs)
        .bind(group.allow_degrade)
        .bind(group.allow_managed_background)
        .bind(group.downstream_group_id)
        .bind(&group.downstream_group_name)
        .bind(group.enforce_downstream_price)
        .bind(group.call_price_limit.map(Multiplier::raw))
        .bind(group.per_call_lowest_price_first)
        .bind(&group.id)
        .execute(self.conn())
        .await
        .context("更新分组失败")?;
        Ok(())
    }

    /// 删除分组。账号经外键 SET NULL 回到未分配，逻辑模型与目标随分组级联删除。
    pub async fn delete_group(&mut self, id: &str) -> Result<bool> {
        let affected = sqlx::query("DELETE FROM groups WHERE id = ?")
            .bind(id)
            .execute(self.conn())
            .await?
            .rows_affected();
        Ok(affected > 0)
    }

    // ---------------------------------------------------------------- 账号

    /// 在核对管理地址和分组的同一事务内写回，防止旧站点的慢响应覆盖新价格。
    pub(crate) async fn upsert_multiplier_snapshot(
        &mut self,
        snapshot: &super::store::MultiplierSnapshotRow,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO multiplier_snapshots (account_id, multiplier, source, status,
                observed_at, refreshed_at, stale_since, last_error)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&snapshot.account_id)
        .bind(snapshot.multiplier.raw())
        .bind(snapshot.source.as_str())
        .bind(&snapshot.status)
        .bind(snapshot.observed_at)
        .bind(snapshot.refreshed_at)
        .bind(snapshot.stale_since)
        .bind(&snapshot.last_error)
        .execute(self.conn())
        .await
        .context("写入倍率状态失败")?;
        Ok(())
    }

    async fn save_management_url(&mut self, account: &Account) -> Result<()> {
        if let Some(url) = &account.management_url {
            sqlx::query(
                "INSERT INTO account_management_urls (account_id, management_url) VALUES (?, ?)
                ON CONFLICT(account_id) DO UPDATE SET management_url = excluded.management_url",
            )
            .bind(&account.id)
            .bind(url)
            .execute(self.conn())
            .await?;
        } else {
            sqlx::query("DELETE FROM account_management_urls WHERE account_id = ?")
                .bind(&account.id)
                .execute(self.conn())
                .await?;
        }
        Ok(())
    }

    /// 写入账号行与账号级凭据行。Key 池由 [`Self::replace_account_keys`] 另写。
    ///
    /// **同组内账号名唯一**由部分唯一索引 `idx_accounts_group_name` 兜底（见
    /// schema.sql）；管理端写入前的检查只为给出可读的报错。
    pub async fn insert_account(
        &mut self,
        account: &Account,
        new_api_token: Option<&[u8]>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO upstream_accounts (id, group_id, name, base_url,
                preferred_protocol, adaptive_protocol, media_capabilities, default_priority, calibration,
                multiplier_mode, manual_multiplier, new_api_user_id, new_api_group,
                limit_rpm, limit_tpm, limit_concurrency, allow_private_network, enabled,
                is_backup, auto_sync, hide_original, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&account.id)
        .bind(account.group_id.as_deref())
        .bind(&account.name)
        .bind(&account.base_url)
        .bind(account.preferred_protocol.as_str())
        .bind(account.adaptive_protocol)
        .bind(
            account
                .media_capabilities
                .as_ref()
                .map(MediaCapabilities::to_json_string),
        )
        .bind(account.default_priority)
        .bind(account.calibration.raw())
        .bind(account.multiplier_mode.as_str())
        .bind(account.manual_multiplier.raw())
        .bind(&account.new_api_user_id)
        .bind(&account.new_api_group)
        .bind(account.limits.rpm)
        .bind(account.limits.tpm)
        .bind(account.limits.max_concurrency)
        .bind(account.allow_private_network)
        .bind(account.enabled)
        .bind(account.is_backup)
        .bind(account.auto_sync)
        .bind(account.hide_original)
        .bind(account.created_at.unix_timestamp())
        .execute(self.conn())
        .await
        .context("写入账号失败")?;
        self.save_management_url(account).await?;
        sqlx::query(
            "INSERT INTO upstream_secrets (account_id, new_api_token, updated_at) VALUES (?, ?, ?)",
        )
        .bind(&account.id)
        .bind(new_api_token)
        .bind(now_unix())
        .execute(self.conn())
        .await
        .context("写入账号凭据失败")?;
        Ok(())
    }

    /// 更新账号行；`new_api_token` 为 `None` 表示保持原令牌不变。
    pub async fn update_account(
        &mut self,
        account: &Account,
        new_api_token: Option<&[u8]>,
    ) -> Result<()> {
        let previous = self.account(&account.id).await?.context("账号不存在")?;
        sqlx::query(
            "UPDATE upstream_accounts SET group_id = ?, name = ?, base_url = ?,
                preferred_protocol = ?, adaptive_protocol = ?, media_capabilities = ?, default_priority = ?,
                calibration = ?, multiplier_mode = ?, manual_multiplier = ?, new_api_user_id = ?,
                new_api_group = ?, limit_rpm = ?, limit_tpm = ?, limit_concurrency = ?,
                allow_private_network = ?, enabled = ?, is_backup = ?, auto_sync = ?, hide_original = ?
             WHERE id = ?",
        )
        .bind(account.group_id.as_deref())
        .bind(&account.name)
        .bind(&account.base_url)
        .bind(account.preferred_protocol.as_str())
        .bind(account.adaptive_protocol)
        .bind(
            account
                .media_capabilities
                .as_ref()
                .map(MediaCapabilities::to_json_string),
        )
        .bind(account.default_priority)
        .bind(account.calibration.raw())
        .bind(account.multiplier_mode.as_str())
        .bind(account.manual_multiplier.raw())
        .bind(&account.new_api_user_id)
        .bind(&account.new_api_group)
        .bind(account.limits.rpm)
        .bind(account.limits.tpm)
        .bind(account.limits.max_concurrency)
        .bind(account.allow_private_network)
        .bind(account.enabled)
        .bind(account.is_backup)
        .bind(account.auto_sync)
        .bind(account.hide_original)
        .bind(&account.id)
        .execute(self.conn())
        .await
        .context("更新账号失败")?;
        if account.management_url != previous.management_url {
            self.save_management_url(account).await?;
        }
        if !account.same_pricing_source(&previous) {
            sqlx::query("DELETE FROM multiplier_snapshots WHERE account_id = ?")
                .bind(&account.id)
                .execute(self.conn())
                .await?;
        }
        if let Some(token) = new_api_token {
            sqlx::query(
                "UPDATE upstream_secrets SET new_api_token = ?, updated_at = ? WHERE account_id = ?",
            )
            .bind(token)
            .bind(now_unix())
            .bind(&account.id)
            .execute(self.conn())
            .await
            .context("更新账号凭据失败")?;
        }
        Ok(())
    }

    /// 清掉没有任何目标的逻辑模型（§16.3）。
    pub async fn delete_orphan_logical_models(&mut self) -> Result<()> {
        sqlx::query(
            "DELETE FROM logical_models
              WHERE id NOT IN (SELECT logical_model_id FROM dispatch_targets)",
        )
        .execute(self.conn())
        .await?;
        Ok(())
    }

    pub async fn delete_account(&mut self, id: &str) -> Result<bool> {
        let affected = sqlx::query("DELETE FROM upstream_accounts WHERE id = ?")
            .bind(id)
            .execute(self.conn())
            .await?
            .rows_affected();
        Ok(affected > 0)
    }

    /// 把一个账号的 Key 池写成给定列表（§4.2.1）。
    ///
    /// 按 ID 对齐：已有的行原地更新（创建时间不变，池内顺序因此不会因为改了
    /// 标签而重排），新 ID 插入，列表里没有的删除。列表为空就是清空 Key 池。
    pub async fn replace_account_keys(
        &mut self,
        account_id: &str,
        keys: &[AccountKeyWrite],
    ) -> Result<()> {
        let existing: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM upstream_account_keys WHERE account_id = ? ORDER BY created_at, id",
        )
        .bind(account_id)
        .fetch_all(self.conn())
        .await
        .context("读取账号 Key 池失败")?;
        for id in existing
            .iter()
            .filter(|id| !keys.iter().any(|key| key.id == **id))
        {
            sqlx::query("DELETE FROM upstream_account_keys WHERE id = ? AND account_id = ?")
                .bind(id)
                .bind(account_id)
                .execute(self.conn())
                .await
                .context("删除账号 Key 失败")?;
        }
        for (index, key) in keys.iter().enumerate() {
            if existing.contains(&key.id) {
                sqlx::query(
                    "UPDATE upstream_account_keys
                        SET label = ?, sealed_key = ?,
                            credential_digest = CASE WHEN ? = '' THEN credential_digest ELSE ? END,
                            limit_rpm = ?, limit_tpm = ?, limit_concurrency = ?, enabled = ?
                      WHERE id = ? AND account_id = ?",
                )
                .bind(&key.label)
                .bind(&key.sealed_key)
                .bind(&key.credential_digest)
                .bind(&key.credential_digest)
                .bind(key.limits.rpm)
                .bind(key.limits.tpm)
                .bind(key.limits.max_concurrency)
                .bind(key.enabled)
                .bind(&key.id)
                .bind(account_id)
                .execute(self.conn())
                .await
                .context("更新账号 Key 失败")?;
            } else {
                insert_account_key(self.conn(), account_id, key, index).await?;
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------ 模型目录

    /// 整体替换一个账号的模型目录（§16.1）。
    pub async fn replace_account_models(
        &mut self,
        account_id: &str,
        rows: &[AccountModelRow],
    ) -> Result<()> {
        sqlx::query("DELETE FROM account_models WHERE account_id = ?")
            .bind(account_id)
            .execute(self.conn())
            .await?;
        self.upsert_account_models(account_id, rows).await
    }

    /// 改写（或新增）多行目录记录。
    pub async fn upsert_account_models(
        &mut self,
        account_id: &str,
        rows: &[AccountModelRow],
    ) -> Result<()> {
        for row in rows {
            sqlx::query(
                "INSERT INTO account_models (account_id, upstream_model, public_name,
                    selected, excluded, missing, upstream_call_price, manual_call_price,
                    media_capabilities, upstream_billing_mode, upstream_price_currency,
                    upstream_input_price, upstream_output_price, upstream_cache_read_price,
                    upstream_cache_write_price, upstream_call_price_tiers,
                    upstream_video_price, upstream_video_price_tiers,
                    manual_input_price, manual_output_price, manual_cache_read_price,
                    manual_cache_write_price, discovered_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(account_id, upstream_model) DO UPDATE SET
                    public_name = excluded.public_name,
                    selected = excluded.selected,
                    excluded = excluded.excluded,
                    missing = excluded.missing,
                    upstream_call_price = excluded.upstream_call_price,
                    manual_call_price = excluded.manual_call_price,
                    media_capabilities = excluded.media_capabilities,
                    upstream_billing_mode = excluded.upstream_billing_mode,
                    upstream_price_currency = excluded.upstream_price_currency,
                    upstream_input_price = excluded.upstream_input_price,
                    upstream_output_price = excluded.upstream_output_price,
                    upstream_cache_read_price = excluded.upstream_cache_read_price,
                    upstream_cache_write_price = excluded.upstream_cache_write_price,
                    upstream_call_price_tiers = excluded.upstream_call_price_tiers,
                    upstream_video_price = excluded.upstream_video_price,
                    upstream_video_price_tiers = excluded.upstream_video_price_tiers,
                    manual_input_price = excluded.manual_input_price,
                    manual_output_price = excluded.manual_output_price,
                    manual_cache_read_price = excluded.manual_cache_read_price,
                    manual_cache_write_price = excluded.manual_cache_write_price",
            )
            .bind(account_id)
            .bind(&row.upstream_model)
            .bind(&row.public_name)
            .bind(row.selected)
            .bind(row.excluded)
            .bind(row.missing)
            .bind(row.upstream_call_price.map(Multiplier::raw))
            .bind(row.manual_call_price.map(Multiplier::raw))
            .bind(
                row.media_capabilities
                    .as_ref()
                    .map(MediaCapabilities::to_json_string),
            )
            .bind(row.upstream_price.billing_mode.as_opt_str())
            .bind(
                row.upstream_price
                    .currency
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
            )
            .bind(row.upstream_price.input_per_mtok.map(Multiplier::raw))
            .bind(row.upstream_price.output_per_mtok.map(Multiplier::raw))
            .bind(row.upstream_price.cache_read_per_mtok.map(Multiplier::raw))
            .bind(row.upstream_price.cache_write_per_mtok.map(Multiplier::raw))
            .bind(crate::multiplier::probe::serialize_price_tiers(
                &row.upstream_price.call_price_tiers,
            ))
            .bind(row.upstream_price.video_per_sec.map(Multiplier::raw))
            .bind(crate::multiplier::probe::serialize_price_tiers(
                &row.upstream_price.video_price_tiers,
            ))
            .bind(row.manual_token_prices.input_per_mtok.map(Multiplier::raw))
            .bind(row.manual_token_prices.output_per_mtok.map(Multiplier::raw))
            .bind(
                row.manual_token_prices
                    .cache_read_per_mtok
                    .map(Multiplier::raw),
            )
            .bind(
                row.manual_token_prices
                    .cache_write_per_mtok
                    .map(Multiplier::raw),
            )
            .bind(row.discovered_at)
            .execute(self.conn())
            .await
            .context("写入账号模型目录失败")?;
        }
        Ok(())
    }

    /// 删除多行目录记录。对应的调度目标由随后的调和收走。
    pub async fn delete_account_models(
        &mut self,
        account_id: &str,
        upstream_models: &[String],
    ) -> Result<()> {
        for upstream in upstream_models {
            sqlx::query("DELETE FROM account_models WHERE account_id = ? AND upstream_model = ?")
                .bind(account_id)
                .bind(upstream)
                .execute(self.conn())
                .await?;
        }
        Ok(())
    }

    // ------------------------------------------------------ 逻辑模型与目标

    /// 落库一次"配置调和"的全部增删改（§16.3）。新模型先于目标写入（外键），
    /// 逻辑模型最后删（目标先消失，外键才放行）。
    pub async fn apply_config_delta(
        &mut self,
        models: &[LogicalModel],
        targets: &[DispatchTarget],
        target_deletes: &[String],
        model_deletes: &[String],
    ) -> Result<()> {
        for model in models {
            sqlx::query(
                "INSERT INTO logical_models (id, group_id, name, enabled, call_price_limit, created_at)
                 VALUES (?, ?, ?, ?, ?, ?)
                 ON CONFLICT(id) DO NOTHING",
            )
            .bind(&model.id)
            .bind(&model.group_id)
            .bind(&model.name)
            .bind(model.enabled)
            .bind(model.call_price_limit.map(Multiplier::raw))
            .bind(model.created_at.unix_timestamp())
            .execute(self.conn())
            .await
            .context("写入逻辑模型失败")?;
        }
        for target in targets {
            sqlx::query(
                "INSERT INTO dispatch_targets (id, logical_model_id, account_id, upstream_model,
                    limit_rpm, limit_tpm, limit_concurrency, enabled, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(id) DO UPDATE SET
                    logical_model_id = excluded.logical_model_id,
                    upstream_model = excluded.upstream_model,
                    limit_rpm = excluded.limit_rpm,
                    limit_tpm = excluded.limit_tpm,
                    limit_concurrency = excluded.limit_concurrency,
                    enabled = excluded.enabled",
            )
            .bind(&target.id)
            .bind(&target.logical_model_id)
            .bind(&target.account_id)
            .bind(&target.upstream_model)
            .bind(target.limits.rpm)
            .bind(target.limits.tpm)
            .bind(target.limits.max_concurrency)
            .bind(target.enabled)
            .bind(target.created_at.unix_timestamp())
            .execute(self.conn())
            .await
            .context("写入调度目标失败")?;
        }
        for id in target_deletes {
            sqlx::query("DELETE FROM dispatch_targets WHERE id = ?")
                .bind(id)
                .execute(self.conn())
                .await?;
        }
        for id in model_deletes {
            sqlx::query("DELETE FROM logical_models WHERE id = ?")
                .bind(id)
                .execute(self.conn())
                .await?;
        }
        Ok(())
    }

    /// 更新逻辑模型级独立按次单价上限（`None` 表示清空并恢复继承分组级上限）。
    pub async fn update_logical_model_call_price_limit(
        &mut self,
        id: &str,
        call_price_limit: Option<Multiplier>,
    ) -> Result<bool> {
        let affected = sqlx::query("UPDATE logical_models SET call_price_limit = ? WHERE id = ?")
            .bind(call_price_limit.map(Multiplier::raw))
            .bind(id)
            .execute(self.conn())
            .await
            .context("更新逻辑模型按次单价上限失败")?
            .rows_affected();
        Ok(affected > 0)
    }

    // ---------------------------------------------------- 站点凭据与校准

    /// 覆盖写入站点级 New API 凭据（§6.4）。
    pub async fn upsert_new_api_site(
        &mut self,
        base_url: &str,
        user_id: &str,
        sealed_token: &[u8],
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO new_api_sites (base_url, user_id, sealed_token, updated_at)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(base_url) DO UPDATE SET
                user_id = excluded.user_id,
                sealed_token = excluded.sealed_token,
                updated_at = excluded.updated_at",
        )
        .bind(normalize_site(base_url))
        .bind(user_id)
        .bind(sealed_token)
        .bind(now_unix())
        .execute(self.conn())
        .await?;
        Ok(())
    }

    pub async fn delete_new_api_site(&mut self, base_url: &str) -> Result<bool> {
        let affected = sqlx::query("DELETE FROM new_api_sites WHERE base_url = ?")
            .bind(normalize_site(base_url))
            .execute(self.conn())
            .await?
            .rows_affected();
        Ok(affected > 0)
    }

    /// 写入或覆盖 Sub2API 站点级会话凭据，并分配跨删除单调递增的 `generation` 使在途旧刷新失效。
    /// 调用方传入的 `base_url` 应为已通过 `normalize_sub2api_site` 或精确查找规范化后的站点键。
    /// `alias_urls` 为 `None` 时在更新已有站点时保留既有 `alias_urls`；为 `Some` 时归一化覆盖。
    pub async fn upsert_sub2api_site(
        &mut self,
        base_url: &str,
        sealed_refresh_token: &[u8],
        sealed_access_token: Option<&[u8]>,
        access_expires_at: Option<i64>,
        alias_urls: Option<&[String]>,
    ) -> Result<(Sub2ApiSiteSummary, i64)> {
        let key = canonical_sub2api_site_key(base_url);
        let canonical_aliases = match alias_urls {
            Some(list) => canonical_sub2api_aliases(&key, list),
            None => {
                let existing_raw: Option<Option<String>> =
                    sqlx::query_scalar("SELECT alias_urls FROM sub2api_sites WHERE base_url = ?")
                        .bind(&key)
                        .fetch_optional(self.conn())
                        .await?;
                parse_alias_urls_col(existing_raw.flatten(), &key)
            }
        };
        let encoded_aliases = encode_alias_urls_col(&key, &canonical_aliases);
        let now = now_unix();
        let next_gen = next_sub2api_site_generation(self.conn()).await?;
        sqlx::query(
            "INSERT INTO sub2api_sites (
                base_url, sealed_refresh_token, sealed_access_token, access_expires_at,
                generation, last_refreshed_at, last_error, alias_urls, updated_at
             )
             VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?)
             ON CONFLICT(base_url) DO UPDATE SET
                sealed_refresh_token = excluded.sealed_refresh_token,
                sealed_access_token  = excluded.sealed_access_token,
                access_expires_at    = excluded.access_expires_at,
                generation           = excluded.generation,
                last_refreshed_at    = NULL,
                last_error           = NULL,
                alias_urls           = excluded.alias_urls,
                updated_at           = excluded.updated_at",
        )
        .bind(&key)
        .bind(sealed_refresh_token)
        .bind(sealed_access_token)
        .bind(access_expires_at)
        .bind(next_gen)
        .bind(encoded_aliases)
        .bind(now)
        .execute(self.conn())
        .await?;
        Ok((
            Sub2ApiSiteSummary {
                base_url: key,
                has_refresh_token: !sealed_refresh_token.is_empty(),
                has_access_token: sealed_access_token.is_some_and(|b| !b.is_empty()),
                access_expires_at,
                last_refreshed_at: None,
                last_error: None,
                alias_urls: canonical_aliases,
                updated_at: now,
            },
            next_gen,
        ))
    }

    /// 仅更新已存在 Sub2API 站点的关联推理域名（`alias_urls`），不动令牌与 `generation`，
    /// 避免与后台并发 `refresh_token` 轮换竞态。站点不存在时返回 `Ok(None)`。
    pub async fn update_sub2api_site_aliases(
        &mut self,
        base_url: &str,
        alias_urls: &[String],
    ) -> Result<Option<Sub2ApiSiteSummary>> {
        let key = canonical_sub2api_site_key(base_url);
        let canonical_aliases = canonical_sub2api_aliases(&key, alias_urls);
        let encoded_aliases = encode_alias_urls_col(&key, &canonical_aliases);
        let now = now_unix();
        let affected = sqlx::query(
            "UPDATE sub2api_sites SET alias_urls = ?, updated_at = ? WHERE base_url = ?",
        )
        .bind(encoded_aliases)
        .bind(now)
        .bind(&key)
        .execute(self.conn())
        .await?
        .rows_affected();
        if affected == 0 {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT base_url, sealed_refresh_token, sealed_access_token, access_expires_at,
                    generation, last_refreshed_at, last_error, alias_urls, updated_at
             FROM sub2api_sites
             WHERE base_url = ?",
        )
        .bind(&key)
        .fetch_optional(self.conn())
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let rec = row_to_sub2api_site(&row)?;
        Ok(Some(Sub2ApiSiteSummary {
            base_url: rec.base_url,
            has_refresh_token: !rec.sealed_refresh_token.is_empty(),
            has_access_token: rec
                .sealed_access_token
                .as_deref()
                .is_some_and(|b| !b.is_empty()),
            access_expires_at: rec.access_expires_at,
            last_refreshed_at: rec.last_refreshed_at,
            last_error: rec.last_error,
            alias_urls: rec.alias_urls,
            updated_at: rec.updated_at,
        }))
    }

    /// 删除 Sub2API 站点级会话凭据，并返回被删除记录的 `generation`（未命中返回 `None`）。
    pub async fn delete_sub2api_site(&mut self, base_url: &str) -> Result<Option<i64>> {
        let key = canonical_sub2api_site_key(base_url);
        let deleted_gen: Option<i64> =
            sqlx::query_scalar("SELECT generation FROM sub2api_sites WHERE base_url = ?")
                .bind(&key)
                .fetch_optional(self.conn())
                .await?;
        if deleted_gen.is_some() {
            sqlx::query("DELETE FROM sub2api_sites WHERE base_url = ?")
                .bind(&key)
                .execute(self.conn())
                .await?;
        }
        Ok(deleted_gen)
    }

    /// 写一条校准对账记录（§6.8）。与改账号校准系数同一事务。
    pub async fn insert_calibration_record(&mut self, record: &CalibrationRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO calibration_records (id, account_id, logical_model, period_start,
                period_end, gateway_requests, reported, calibration, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&record.id)
        .bind(&record.account_id)
        .bind(&record.logical_model)
        .bind(record.period_start)
        .bind(record.period_end)
        .bind(record.gateway_requests)
        .bind(&record.reported)
        .bind(&record.calibration)
        .bind(record.created_at)
        .execute(self.conn())
        .await
        .context("写入校准记录失败")?;
        Ok(())
    }
}

/// 插入一行 Key 池记录。
///
/// 用序号错开创建时间，保证同一个 Key 池内部的顺序稳定可复现：排序键是
/// `created_at, id`，而一次写入的所有行时间相同，只有错开才能让列表顺序
/// 等于界面顺序。
pub(super) async fn insert_account_key(
    conn: &mut SqliteConnection,
    account_id: &str,
    key: &AccountKeyWrite,
    index: usize,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO upstream_account_keys
            (id, account_id, label, sealed_key, credential_digest,
             limit_rpm, limit_tpm, limit_concurrency, enabled, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&key.id)
    .bind(account_id)
    .bind(&key.label)
    .bind(&key.sealed_key)
    .bind(&key.credential_digest)
    .bind(key.limits.rpm)
    .bind(key.limits.tpm)
    .bind(key.limits.max_concurrency)
    .bind(key.enabled)
    .bind(now_unix() + index as i64)
    .execute(conn)
    .await
    .context("写入账号 Key 池失败")?;
    Ok(())
}

// ------------------------------------------------------------------ 行映射

fn row_to_group(row: &sqlx::sqlite::SqliteRow) -> Result<Group> {
    Ok(Group {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        key_prefix: row.try_get("key_prefix")?,
        key_digest_hex: row.try_get("key_digest_hex")?,
        multiplier_limit: Multiplier::from_raw(row.try_get("multiplier_limit")?),
        weights: SchedulingWeights {
            multiplier: row.try_get::<i64, _>("weight_multiplier")? as u32,
            reliability: row.try_get::<i64, _>("weight_reliability")? as u32,
            first_token: row.try_get::<i64, _>("weight_first_token")? as u32,
            throughput: row.try_get::<i64, _>("weight_throughput")? as u32,
            cache_hit: row.try_get::<i64, _>("weight_cache_hit")? as u32,
        },
        queue_capacity: row.try_get::<i64, _>("queue_capacity")? as u32,
        max_wait_secs: row.try_get::<i64, _>("max_wait_secs")? as u32,
        allow_degrade: row.try_get("allow_degrade")?,
        allow_managed_background: row.try_get("allow_managed_background")?,
        downstream_group_id: row.try_get("downstream_group_id")?,
        downstream_group_name: row.try_get("downstream_group_name")?,
        enforce_downstream_price: row
            .try_get::<Option<bool>, _>("enforce_downstream_price")?
            .unwrap_or(true),
        call_price_limit: row
            .try_get::<Option<i64>, _>("call_price_limit")?
            .map(Multiplier::from_raw),
        per_call_lowest_price_first: row
            .try_get::<Option<bool>, _>("per_call_lowest_price_first")?
            .unwrap_or(false),
        created_at: to_time(row.try_get("created_at")?),
    })
}

/// 从三个可空列还原限制组。
fn row_to_limits(row: &sqlx::sqlite::SqliteRow) -> Result<Limits> {
    Ok(Limits {
        rpm: row
            .try_get::<Option<i64>, _>("limit_rpm")?
            .map(|v| v as u32),
        tpm: row
            .try_get::<Option<i64>, _>("limit_tpm")?
            .map(|v| v as u32),
        max_concurrency: row
            .try_get::<Option<i64>, _>("limit_concurrency")?
            .map(|v| v as u32),
    })
}

fn row_to_account(row: &sqlx::sqlite::SqliteRow) -> Result<Account> {
    let protocol: String = row.try_get("preferred_protocol")?;
    let mode: String = row.try_get("multiplier_mode")?;
    Ok(Account {
        id: row.try_get("id")?,
        // NULL 表示未分配（§4.2.3），不是一个叫 NULL 的分组。
        group_id: row.try_get("group_id")?,
        name: row.try_get("name")?,
        base_url: row.try_get("base_url")?,
        management_url: row.try_get("management_url")?,
        preferred_protocol: Protocol::parse(&protocol)
            .with_context(|| format!("数据库中的协议无法识别：{protocol}"))?,
        adaptive_protocol: row.try_get("adaptive_protocol")?,
        media_capabilities: parse_media_capabilities_column(
            row.try_get::<Option<String>, _>("media_capabilities")?,
        )?,
        default_priority: row.try_get::<i64, _>("default_priority")? as i32,
        calibration: Multiplier::from_raw(row.try_get("calibration")?),
        multiplier_mode: MultiplierMode::parse(&mode)
            .with_context(|| format!("数据库中的倍率来源无法识别：{mode}"))?,
        manual_multiplier: Multiplier::from_raw(row.try_get("manual_multiplier")?),
        new_api_user_id: row.try_get("new_api_user_id")?,
        new_api_group: row.try_get("new_api_group")?,
        limits: row_to_limits(row)?,
        allow_private_network: row.try_get("allow_private_network")?,
        enabled: row.try_get("enabled")?,
        is_backup: row.try_get("is_backup")?,
        auto_sync: row.try_get("auto_sync")?,
        hide_original: row.try_get("hide_original")?,
        model_synced_at: row.try_get("model_synced_at")?,
        created_at: to_time(row.try_get("created_at")?),
    })
}

fn row_to_logical_model(row: &sqlx::sqlite::SqliteRow) -> Result<LogicalModel> {
    Ok(LogicalModel {
        id: row.try_get("id")?,
        group_id: row.try_get("group_id")?,
        name: row.try_get("name")?,
        enabled: row.try_get("enabled")?,
        call_price_limit: row
            .try_get::<Option<i64>, _>("call_price_limit")?
            .map(Multiplier::from_raw),
        created_at: to_time(row.try_get("created_at")?),
    })
}

fn row_to_target(row: &sqlx::sqlite::SqliteRow) -> Result<DispatchTarget> {
    Ok(DispatchTarget {
        id: row.try_get("id")?,
        logical_model_id: row.try_get("logical_model_id")?,
        account_id: row.try_get("account_id")?,
        upstream_model: row.try_get("upstream_model")?,
        limits: row_to_limits(row)?,
        enabled: row.try_get("enabled")?,
        created_at: to_time(row.try_get("created_at")?),
    })
}

#[cfg(test)]
mod sub2api_site_tests {
    use super::*;

    #[test]
    fn normalize_preserves_path_case_and_canonical_does_not_double_strip_v1() {
        assert_eq!(
            normalize_sub2api_site("HTTPS://Example.COM:443/Proxy/v1/"),
            "https://example.com/Proxy"
        );
        assert_eq!(
            normalize_sub2api_site("https://Example.COM/proxy/v1/v1"),
            "https://example.com/proxy/v1"
        );
        assert_eq!(
            canonical_sub2api_site_key("https://Example.COM/proxy/v1/"),
            "https://example.com/proxy/v1"
        );
        assert_eq!(
            canonical_sub2api_site_key("https://Example.COM/Proxy"),
            "https://example.com/Proxy"
        );
    }

    #[tokio::test]
    async fn sub2api_site_generation_is_monotonic_across_delete_and_recreate() {
        let pool = crate::storage::open_in_memory().await.unwrap();
        let store = Store::new(pool);

        let mut tx = store.begin_config().await.unwrap();
        tx.upsert_sub2api_site("https://example.com/Proxy", b"rt1", None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let g1 = store
            .sub2api_site("https://example.com/Proxy")
            .await
            .unwrap()
            .unwrap()
            .generation;

        let mut tx = store.begin_config().await.unwrap();
        tx.delete_sub2api_site("https://example.com/Proxy")
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let mut tx = store.begin_config().await.unwrap();
        tx.upsert_sub2api_site("https://example.com/Proxy", b"rt2", None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let g2 = store
            .sub2api_site("https://example.com/Proxy")
            .await
            .unwrap()
            .unwrap()
            .generation;

        assert!(g2 > g1, "重建后代次必须严格递增（g1={g1}, g2={g2}）");
    }
}
