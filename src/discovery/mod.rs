//! 模型发现与选择集（§16 的修订版）。
//!
//! 账号目录（`account_models`）是"上游列表 + 别名 + 启用状态"的唯一真相。模型
//! 管理不要求管理员另外创建"逻辑模型"：目录里的一行 `上游真名 → 对外名` 自动
//! 映射到一个同组逻辑模型；多行对外名相同，就归并到同一个逻辑模型下成为多个
//! 候选目标（§16.3、§16.4）。目标由目录行调和生成，优先级继承账号人工优先级。
//!
//! 分两层：`pub async fn xxx(state, ...)` 是一次完整的配置写入（网络请求放在事务
//! 之前）；`*_in_tx` 只在调用方已开的 [`ConfigTx`] 里干活，让账号保存能把改行、
//! 搬家与调和放进同一个事务（§21）。

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use time::OffsetDateTime;

use crate::app::SharedState;
use crate::config::Revision;
use crate::domain::{
    Account, DispatchTarget, Limits, LogicalModel, MediaCapabilities, Multiplier, MultiplierMode,
    Protocol,
};
use crate::multiplier::probe::{self, PricingCatalog};
use crate::storage::ConfigTx;
use crate::storage::now_unix;
use crate::storage::store::{AccountKeyRow, AccountModelRow, ids};
use crate::upstream::{UpstreamError, UpstreamModelCatalog, UpstreamModelEntry};

/// 取消勾选前的二次确认信息（§16.3）：该模型最近 24 小时的调用次数。
#[derive(Debug, Clone)]
pub struct UnselectWarning {
    pub public_name: String,
    pub calls: i64,
}

/// 停用 / 删除有流量的模型未确认：事务回滚，什么都没改。
///
/// 做成错误是因为它必须让写事务回滚、且不能推进修订号；调用方用
/// `downcast_ref` 取出来展示。
#[derive(Debug)]
pub struct NeedsConfirm(pub Vec<UnselectWarning>);

impl std::fmt::Display for NeedsConfirm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} 个模型最近 24 小时有流量，需要确认", self.0.len())
    }
}

impl std::error::Error for NeedsConfirm {}

/// 模型管理对话框里的一行。
#[derive(Debug, Clone)]
pub struct CatalogEntry {
    pub row: AccountModelRow,
    /// 本次拉取新出现的模型，前端用"只看新增"过滤。
    pub is_new: bool,
}

/// "最近有流量"的判定窗口（§16.3）。
const TRAFFIC_WINDOW_SECS: i64 = 24 * 3600;

/// 按次价格同步结果摘要，供后台提示与日志使用。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallPriceSyncReport {
    /// 当前账号目录中的模型总数。
    pub total_models: usize,
    /// 同步完成后带有上游按次基准价的模型数。
    pub priced_models: usize,
    /// 本次实际写入更新的模型行数。
    pub updated_models: usize,
    /// 命中的上游定价来源（`"sub2api_models"` / `"sub2api_plaza"` / `"new_api_pricing"`）。
    pub source: &'static str,
}

/// 一次上游模型目录拉取与按次定价补全的合并输入。
struct FetchedCatalog {
    /// 只跨网络等待保留密文，提交前核对当时可用的账号凭据与顺序。
    source_keys: Vec<AccountKeyRow>,
    entries: Vec<UpstreamModelEntry>,
    /// 本次是否拿到了权威定价元数据（来自 `/v1/models` 内嵌定价或站点定价表）。
    /// 为 `false` 时，若某行此前已存有 `upstream_call_price`，不会因纯 `{id}` 列表刷新而误抹掉。
    authoritative_pricing: bool,
    site_pricing: Option<PricingCatalog>,
}

impl FetchedCatalog {
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn resolve_call_price(
        &self,
        entry: &UpstreamModelEntry,
        previous: Option<&AccountModelRow>,
    ) -> Option<Multiplier> {
        if entry.call_price.is_some() {
            return entry.call_price;
        }
        if let Some(site) = &self.site_pricing
            && let Some(verdict) = site.lookup(&entry.id)
        {
            return verdict;
        }
        if self.authoritative_pricing {
            return None;
        }
        previous.and_then(|row| row.upstream_call_price)
    }

    fn resolve_price_quote(
        &self,
        entry: &UpstreamModelEntry,
        previous: Option<&AccountModelRow>,
        call_price: Option<Multiplier>,
    ) -> crate::multiplier::probe::ModelPriceQuote {
        let entry_quote = entry.price_quote.as_ref().filter(|q| !q.is_empty());
        if let Some(site) = &self.site_pricing
            && let Some(site_quote) = site.lookup_quote(&entry.id)
        {
            let mut next = match entry_quote {
                Some(eq) => merge_price_quote_fields(site_quote, eq),
                None => site_quote.clone(),
            };
            if next.call_price.is_none() {
                next.call_price = call_price;
            }
            return next;
        }
        if let Some(quote) = entry_quote {
            let mut next = quote.clone();
            if next.call_price.is_none() {
                next.call_price = call_price;
            }
            return next;
        }
        if let Some(price) = entry.call_price {
            return crate::multiplier::probe::ModelPriceQuote {
                billing_mode: crate::multiplier::probe::PriceBillingMode::PerRequest,
                call_price: Some(price),
                ..Default::default()
            };
        }
        if self.authoritative_pricing {
            return crate::multiplier::probe::ModelPriceQuote {
                call_price,
                ..Default::default()
            };
        }
        previous
            .map(|row| {
                let mut prev = row.upstream_price.clone();
                prev.call_price = call_price;
                prev
            })
            .unwrap_or_else(|| crate::multiplier::probe::ModelPriceQuote {
                call_price,
                ..Default::default()
            })
    }
}

fn merge_price_quote_fields(
    primary: &crate::multiplier::probe::ModelPriceQuote,
    fallback: &crate::multiplier::probe::ModelPriceQuote,
) -> crate::multiplier::probe::ModelPriceQuote {
    if primary.billing_mode != fallback.billing_mode
        || !primary
            .normalized_currency()
            .eq_ignore_ascii_case(fallback.normalized_currency())
    {
        return primary.clone();
    }
    let mut call_price_tiers = primary.call_price_tiers.clone();
    for (k, v) in &fallback.call_price_tiers {
        call_price_tiers.entry(k.clone()).or_insert(*v);
    }
    let mut video_price_tiers = primary.video_price_tiers.clone();
    for (k, v) in &fallback.video_price_tiers {
        video_price_tiers.entry(k.clone()).or_insert(*v);
    }
    crate::multiplier::probe::ModelPriceQuote {
        billing_mode: primary.billing_mode,
        currency: primary
            .currency
            .clone()
            .or_else(|| fallback.currency.clone()),
        call_price: primary.call_price.or(fallback.call_price),
        call_price_tiers,
        video_per_sec: primary.video_per_sec.or(fallback.video_per_sec),
        video_price_tiers,
        input_per_mtok: primary.input_per_mtok.or(fallback.input_per_mtok),
        output_per_mtok: primary.output_per_mtok.or(fallback.output_per_mtok),
        cache_read_per_mtok: primary.cache_read_per_mtok.or(fallback.cache_read_per_mtok),
        cache_write_per_mtok: primary
            .cache_write_per_mtok
            .or(fallback.cache_write_per_mtok),
    }
}

// -------------------------------------------------------------- 拉取与合并

/// Gemini `/v1beta/models` 分页拉取的最大页数上限，防止异常上游循环返回 `nextPageToken`。
const MAX_GEMINI_MODEL_PAGES: usize = 10;
const MODELS_MAX_BYTES: usize = 8 * 1024 * 1024;

/// 用账号 Key 池拉上游模型目录并自动补全按次价格（§4.2.1）：第一把启用的 Key，401/403 换下一把。
///
/// 只有"这把 Key 不被接受"才换：超时与 5xx 是站点的问题，换 Key 只会把同一个
/// 故障重放一遍。
async fn fetch_upstream_models(state: &SharedState, account: &Account) -> Result<FetchedCatalog> {
    let (mut catalog, working_key, source_keys) = fetch_upstream_catalog_raw(
        state,
        account,
        account.preferred_protocol,
        account.adaptive_protocol,
    )
    .await?;
    let site_pricing =
        enrich_catalog_call_prices(state, account, &mut catalog, Some(&working_key)).await;
    let authoritative_pricing = catalog.has_pricing_metadata || site_pricing.is_some();
    Ok(FetchedCatalog {
        source_keys,
        entries: catalog.entries,
        authoritative_pricing,
        site_pricing,
    })
}

async fn fetch_upstream_catalog_raw(
    state: &SharedState,
    account: &Account,
    preferred_protocol: Protocol,
    adaptive_protocol: bool,
) -> Result<(UpstreamModelCatalog, String, Vec<AccountKeyRow>)> {
    let keys = state.store.list_account_key_rows(&account.id).await?;
    let mut last_error = None;
    for row in keys.iter().filter(|row| row.enabled) {
        let plaintext = state.cipher.open(&row.sealed_key)?;
        let api_key = String::from_utf8_lossy(&plaintext).into_owned();
        if api_key.trim().is_empty() {
            continue;
        }
        let http = state.upstream.http_for(account.allow_private_network);
        let result = fetch_catalog_with_fallback(
            http,
            &account.base_url,
            preferred_protocol,
            adaptive_protocol,
            &api_key,
        )
        .await;
        match result {
            Ok(catalog) => return Ok((catalog, api_key, keys)),
            Err(error @ UpstreamError::BadStatus(401 | 403)) => last_error = Some(error),
            Err(error) => return Err(error).context("上游模型列表请求失败"),
        }
    }
    match last_error {
        Some(error) => Err(error).context("上游模型列表请求失败"),
        None => bail!("账号还没有启用的 API Key"),
    }
}

/// 按账号类型补全上游按次价格元数据（最佳努力：定价旁路失败绝不阻塞模型发现主流程）。
async fn enrich_catalog_call_prices(
    state: &SharedState,
    account: &Account,
    catalog: &mut UpstreamModelCatalog,
    working_key: Option<&str>,
) -> Option<PricingCatalog> {
    let context = crate::multiplier::refresh::Context {
        store: state.store.clone(),
        cipher: state.cipher.clone(),
        upstream: state.upstream.clone(),
        registry: std::sync::Arc::clone(&state.runtime.multipliers),
    };
    let new_api_creds = crate::multiplier::refresh::new_api_credentials(&context, account)
        .await
        .ok()
        .flatten();

    match account.multiplier_mode {
        MultiplierMode::Sub2Api => {
            // Gemini `/v1beta/models` 不携带 Sub2API 的 `per_request_pricing`，补查一次 `/v1/models`。
            if account.preferred_protocol == Protocol::Gemini
                && !catalog.has_pricing_metadata
                && let Some(key) = working_key
            {
                let http = state.upstream.http_for(account.allow_private_network);
                if let Ok(openai_cat) = crate::upstream::fetch_model_catalog(
                    http,
                    &account.base_url,
                    Protocol::OpenAiChat,
                    key,
                )
                .await
                    && openai_cat.has_pricing_metadata
                {
                    let by_id: HashMap<
                        String,
                        (
                            Option<Multiplier>,
                            Option<crate::multiplier::probe::ModelPriceQuote>,
                        ),
                    > = openai_cat
                        .entries
                        .into_iter()
                        .map(|e| (e.id, (e.call_price, e.price_quote)))
                        .collect();
                    for entry in &mut catalog.entries {
                        if let Some((price, quote)) = by_id.get(&entry.id) {
                            if entry.call_price.is_none() {
                                entry.call_price = *price;
                            }
                            if entry.price_quote.is_none() {
                                entry.price_quote = quote.clone();
                            }
                        }
                    }
                    catalog.has_pricing_metadata = true;
                }
            }
            let has_call_prices_in_catalog = catalog.entries.iter().any(|e| e.call_price.is_some());
            let has_token_quotes_in_catalog = catalog.entries.iter().any(|e| {
                e.price_quote.as_ref().is_some_and(|q| {
                    q.billing_mode == crate::multiplier::probe::PriceBillingMode::Token
                })
            });
            // 只要 /v1/models 缺按次价或 Token 基准价，就继续尝试公开模型广场补齐 Token 单价。
            if !catalog.has_pricing_metadata
                || !has_call_prices_in_catalog
                || !has_token_quotes_in_catalog
            {
                let model_ids: Vec<String> = catalog.entries.iter().map(|e| e.id.clone()).collect();
                if let Ok(plaza) =
                    fetch_sub2api_plaza_with_hints(state, account, working_key, &model_ids).await
                    && !plaza.is_empty()
                    && (!catalog.has_pricing_metadata
                        || plaza.per_call_count() > 0
                        || plaza.token_quote_count() > 0)
                {
                    return Some(plaza);
                }
            }
            None
        }
        MultiplierMode::NewApi => probe::new_api_pricing(
            &state.upstream,
            account.management_url(),
            new_api_creds
                .as_ref()
                .map(|(t, u)| (t.as_str(), u.as_str())),
            working_key,
            account.allow_private_network,
        )
        .await
        .ok()
        .filter(|cat| !cat.is_empty()),
        MultiplierMode::Manual => {
            // 手动倍率账号若站点已在设置页或账号页配过 New API 凭据，顺带拉取 `/api/pricing`；
            // 若响应带有极序工作台特征签名且缺内嵌定价，则补查公开 `/api/v1/ai/model/listOpenApiModels`；
            // 纯手动站点不额外盲打旁路接口，避免向官方 OpenAI/Anthropic 制造 404 噪音。
            if let Some((token, user_id)) = new_api_creds.as_ref() {
                return probe::new_api_pricing(
                    &state.upstream,
                    account.management_url(),
                    Some((token.as_str(), user_id.as_str())),
                    working_key,
                    account.allow_private_network,
                )
                .await
                .ok()
                .filter(|cat| !cat.is_empty());
            }
            if !catalog.has_pricing_metadata && catalog.is_jixu_like {
                return probe::jixu_openapi_pricing(
                    &state.upstream,
                    account.management_url(),
                    account.allow_private_network,
                )
                .await
                .ok()
                .filter(|cat| !cat.is_empty());
            }
            None
        }
    }
}

/// 按首选协议拉取模型目录；当首选 Gemini 且开启自适应协议时，若 `/v1beta/models`
/// 返回 401/403/404/405 或空列表（双协议中转站常见），优雅回退到 `GET /v1/models`（Bearer）。
async fn fetch_catalog_with_fallback(
    http: &reqwest::Client,
    base_url: &str,
    preferred_protocol: Protocol,
    adaptive_protocol: bool,
    api_key: &str,
) -> std::result::Result<UpstreamModelCatalog, UpstreamError> {
    if preferred_protocol != Protocol::Gemini {
        return crate::upstream::fetch_model_catalog(http, base_url, preferred_protocol, api_key)
            .await;
    }

    match fetch_gemini_model_catalog_tracked(http, base_url, api_key).await {
        Ok(cat) if !cat.entries.is_empty() || !adaptive_protocol => Ok(cat),
        Ok(empty) => {
            match crate::upstream::fetch_model_catalog(
                http,
                base_url,
                Protocol::OpenAiChat,
                api_key,
            )
            .await
            {
                Ok(fallback_cat) if !fallback_cat.entries.is_empty() => Ok(fallback_cat),
                // 回退端点明确拒绝凭据时传递给外层，让多 Key 轮换继续尝试下一把 Key。
                Err(fallback_err @ UpstreamError::BadStatus(401 | 403)) => Err(fallback_err),
                _ => Ok(empty),
            }
        }
        // 仅在首请求（page == 0）遇 401/403/404/405 时回退到 OpenAI `/v1/models`；
        // 后续分页中途失败说明上游支持 Gemini 分页端点，应直接传播错误（401/403 由外层换 Key 重试）。
        Err((primary_err @ UpstreamError::BadStatus(401 | 403 | 404 | 405), true))
            if adaptive_protocol =>
        {
            match crate::upstream::fetch_model_catalog(
                http,
                base_url,
                Protocol::OpenAiChat,
                api_key,
            )
            .await
            {
                Ok(cat) => Ok(cat),
                // 若回退端点明确报告 Key 鉴权失败，保留 401/403 以便外层继续轮换下一把 Key。
                Err(fallback_err @ UpstreamError::BadStatus(401 | 403)) => Err(fallback_err),
                Err(_) => Err(primary_err),
            }
        }
        Err((err, _)) => Err(err),
    }
}

#[cfg(test)]
async fn fetch_models_with_fallback(
    http: &reqwest::Client,
    base_url: &str,
    preferred_protocol: Protocol,
    adaptive_protocol: bool,
    api_key: &str,
) -> std::result::Result<Vec<String>, UpstreamError> {
    let cat = fetch_catalog_with_fallback(
        http,
        base_url,
        preferred_protocol,
        adaptive_protocol,
        api_key,
    )
    .await?;
    Ok(cat.entries.into_iter().map(|e| e.id).collect())
}

/// 分页拉取 Gemini `/v1beta/models`（支持 `nextPageToken`，最多 [`MAX_GEMINI_MODEL_PAGES`] 页）。
#[cfg(test)]
async fn fetch_gemini_model_list(
    http: &reqwest::Client,
    base_url: &str,
    api_key: &str,
) -> std::result::Result<Vec<String>, UpstreamError> {
    fetch_gemini_model_catalog_tracked(http, base_url, api_key)
        .await
        .map(|cat| cat.entries.into_iter().map(|e| e.id).collect())
        .map_err(|(err, _)| err)
}

/// 分页拉取 Gemini `/v1beta/models`，错误时附带是否发生在首请求（`page == 0`）。
async fn fetch_gemini_model_catalog_tracked(
    http: &reqwest::Client,
    base_url: &str,
    api_key: &str,
) -> std::result::Result<UpstreamModelCatalog, (UpstreamError, bool)> {
    let base = crate::upstream::models_url_for_protocol(base_url, Protocol::Gemini)
        .map_err(|err| (err, true))?;
    let headers = crate::upstream::headers_for_protocol(Protocol::Gemini, api_key)
        .map_err(|err| (err, true))?;
    let mut index_by_id: HashMap<String, usize> = HashMap::new();
    let mut seen_tokens = HashSet::new();
    let mut entries: Vec<UpstreamModelEntry> = Vec::new();
    let mut has_pricing_metadata = false;
    let mut is_jixu_like = false;
    let mut page_token: Option<String> = None;

    for page in 0..MAX_GEMINI_MODEL_PAGES {
        let is_first_page = page == 0;
        let mut url = base.clone();
        if let Some(token) = page_token.as_deref() {
            url.query_pairs_mut().append_pair("pageToken", token);
        }
        let response = http
            .get(url)
            .headers(headers.clone())
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .map_err(|error| {
                let reason = if error.is_timeout() {
                    "请求超时".to_string()
                } else if error.is_connect() {
                    "连接上游失败".to_string()
                } else {
                    crate::security::redact::text(&error.to_string())
                };
                (UpstreamError::Transport(reason), is_first_page)
            })?;
        let bytes = crate::upstream::read_json_response(response, MODELS_MAX_BYTES)
            .await
            .map_err(|err| (err, is_first_page))?;
        let (page_cat, next_token) =
            parse_gemini_model_catalog_page(&bytes).map_err(|err| (err, is_first_page))?;
        has_pricing_metadata |= page_cat.has_pricing_metadata;
        is_jixu_like |= page_cat.is_jixu_like;
        for entry in page_cat.entries {
            if let Some(&idx) = index_by_id.get(&entry.id) {
                if entries[idx].call_price.is_none() && entry.call_price.is_some() {
                    entries[idx].call_price = entry.call_price;
                }
                if entries[idx].price_quote.is_none() && entry.price_quote.is_some() {
                    entries[idx].price_quote = entry.price_quote;
                }
            } else {
                index_by_id.insert(entry.id.clone(), entries.len());
                entries.push(entry);
            }
        }
        match next_token {
            None => {
                return Ok(UpstreamModelCatalog {
                    entries,
                    has_pricing_metadata,
                    is_jixu_like,
                });
            }
            Some(token) => {
                if !seen_tokens.insert(token.clone()) {
                    return Err((
                        UpstreamError::BadResponse(
                            "上游 Gemini 模型列表返回重复的 nextPageToken，已拒绝不完整目录".into(),
                        ),
                        false,
                    ));
                }
                if page + 1 >= MAX_GEMINI_MODEL_PAGES {
                    return Err((
                        UpstreamError::BadResponse(format!(
                            "上游 Gemini 模型列表超过 {MAX_GEMINI_MODEL_PAGES} 页上限仍未结束，已拒绝不完整目录"
                        )),
                        false,
                    ));
                }
                page_token = Some(token);
            }
        }
    }
    Ok(UpstreamModelCatalog {
        entries,
        has_pricing_metadata,
        is_jixu_like,
    })
}

fn parse_gemini_model_catalog_page(
    bytes: &[u8],
) -> std::result::Result<(UpstreamModelCatalog, Option<String>), UpstreamError> {
    let body: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| UpstreamError::BadResponse(e.to_string()))?;
    let next_token = body
        .get("nextPageToken")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_string);
    if body
        .get("models")
        .and_then(serde_json::Value::as_array)
        .is_none()
        && body
            .get("data")
            .and_then(serde_json::Value::as_array)
            .is_none()
    {
        return Err(UpstreamError::BadResponse(
            "缺少 models 或 data 数组".into(),
        ));
    }
    let catalog = crate::upstream::parse_model_catalog(bytes)?;
    Ok((catalog, next_token))
}

#[cfg(test)]
fn parse_gemini_model_page(
    bytes: &[u8],
) -> std::result::Result<(Vec<String>, Option<String>), UpstreamError> {
    let (cat, next) = parse_gemini_model_catalog_page(bytes)?;
    Ok((cat.entries.into_iter().map(|e| e.id).collect(), next))
}

/// 拉取上游模型列表并合并进账号目录（§16.1 第 1–5 步、§16.5）。
///
/// 成功后整体替换目录快照、调和调度目标并返回对话框数据；请求失败时这里
/// 直接返回错误，调用方保留原目录与选择集，只把错误展示出来。
pub async fn refresh_catalog(
    state: &SharedState,
    account: &Account,
    revision: Revision,
) -> Result<Vec<CatalogEntry>> {
    let fetched = fetch_upstream_models(state, account).await?;
    // 0 个有效模型与请求失败同等对待：保留原列表和选择集，只报错（§16.1）。
    // 否则上游一次抽风返回空列表就会把整份目录和选择集清空。
    if fetched.is_empty() {
        bail!("上游返回 0 个有效模型，已保留原目录");
    }
    state
        .write_config(revision, async |tx| -> Result<Vec<CatalogEntry>> {
            let account = verified_catalog_account(tx, account, &fetched).await?;
            let entries = merge_catalog_in_tx(tx, &account, &fetched).await?;
            reconcile_in_tx(tx, &account, account.auto_sync).await?;
            tx.touch_model_sync(&account.id, now_unix()).await?;
            Ok(entries)
        })
        .await
}

fn catalog_keys(keys: &[AccountKeyRow]) -> impl Iterator<Item = (&str, &[u8])> {
    keys.iter()
        .filter(|k| k.enabled)
        .map(|k| (k.id.as_str(), k.sealed_key.as_slice()))
}

/// 只比较决定上游目录来源的配置，避免其他账号的编辑中断同步。
async fn verified_catalog_account(
    tx: &mut ConfigTx,
    account: &Account,
    fetched: &FetchedCatalog,
) -> Result<Account> {
    let current = current_account(tx, &account.id).await?;
    if account.auto_sync != current.auto_sync
        || account.enabled != current.enabled
        || account.base_url != current.base_url
        || account.preferred_protocol != current.preferred_protocol
        || account.adaptive_protocol != current.adaptive_protocol
        || account.allow_private_network != current.allow_private_network
        || account.group_id != current.group_id
        || !account.same_pricing_source(&current)
        || !catalog_keys(&fetched.source_keys)
            .eq(catalog_keys(&tx.list_account_key_rows(&account.id).await?))
    {
        bail!("同步期间账号配置或凭据已改变，已丢弃旧目录");
    }
    Ok(current)
}

/// 事务开始前读到的账号可能已经过期；事务里以库为准。
async fn current_account(tx: &mut ConfigTx, id: &str) -> Result<Account> {
    tx.account(id).await?.context("账号不存在")
}

/// 把一次拉取结果合并进目录。
async fn merge_catalog_in_tx(
    tx: &mut ConfigTx,
    account: &Account,
    fetched: &FetchedCatalog,
) -> Result<Vec<CatalogEntry>> {
    let previous = tx.list_account_models(&account.id).await?;
    let previous_by_name: HashMap<&str, &AccountModelRow> = previous
        .iter()
        .map(|row| (row.upstream_model.as_str(), row))
        .collect();

    // 多账号行为（§16.2）：全新账号的列表里，分组内已存在的同名逻辑模型
    // 默认勾选——你已经表达过"我要这个模型"。未分配账号在被分配进分组时
    // 由 [`default_select_in_tx`] 补上同一件事。
    let group_models = if previous.is_empty() {
        group_model_names(tx, account).await?
    } else {
        HashSet::new()
    };

    let now = now_unix();
    let upstream_set: HashSet<&str> = fetched
        .entries
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    let mut entries = Vec::with_capacity(fetched.entries.len());
    for entry in &fetched.entries {
        let name = &entry.id;
        let known = previous_by_name.get(name.as_str()).copied();
        let upstream_call_price = fetched.resolve_call_price(entry, known);
        let upstream_price = fetched.resolve_price_quote(entry, known, upstream_call_price);
        let row = match known {
            // 已启用的保持启用，曾明确取消的保持停用，手动覆盖的按次单价原样保留（§16.2）。
            Some(prev) => AccountModelRow {
                missing: false,
                upstream_call_price,
                upstream_price,
                ..prev.clone()
            },
            None => AccountModelRow {
                upstream_model: name.clone(),
                public_name: name.clone(),
                selected: group_models.contains(name),
                excluded: false,
                missing: false,
                discovered_at: now,
                upstream_call_price,
                manual_call_price: None,
                manual_token_prices: crate::multiplier::probe::ManualTokenPrices::default(),
                media_capabilities: None,
                upstream_price,
            },
        };
        entries.push(CatalogEntry {
            row,
            is_new: known.is_none(),
        });
    }
    // 消失的模型（§16.5）：已启用的保留记录并标记 missing；停用的移出目录。
    //
    // 托管（`auto_sync`）换一套口径：它的定义就是"上游有什么就调度什么"，没有
    // 选择集概念，所以消失的行直接移出目录。留成 missing 占位既不会被调度、
    // 也不会自己消失，只能一直挂在那里等人点「移除消失模型」——那正是"开了自动
    // 同步却只增不删"的现场（2026-11-14）。
    //
    // 但改过下游模型名或亲手填过手动按次单价的行必须留：那是管理员亲手敲的本地意图，
    // 目录行是它唯一的家，删掉就再也找不回来。
    for prev in &previous {
        if upstream_set.contains(prev.upstream_model.as_str()) {
            continue;
        }
        let has_manual_override = prev.public_name != prev.upstream_model
            || prev.manual_call_price.is_some()
            || prev.manual_token_prices.is_any_set()
            || prev.media_capabilities.is_some();
        let keep = if account.auto_sync {
            has_manual_override
        } else {
            prev.selected
                || prev.manual_call_price.is_some()
                || prev.manual_token_prices.is_any_set()
                || prev.media_capabilities.is_some()
        };
        if !keep {
            continue;
        }
        entries.push(CatalogEntry {
            row: AccountModelRow {
                missing: true,
                ..prev.clone()
            },
            is_new: false,
        });
    }
    // 同步只写新增、价格变化、消失或重新出现的行，不重写未变化的整个目录。
    let changed: Vec<_> = entries
        .iter()
        .filter(|entry| {
            previous_by_name
                .get(entry.row.upstream_model.as_str())
                .copied()
                != Some(&entry.row)
        })
        .map(|entry| entry.row.clone())
        .collect();
    let retained: HashSet<_> = entries
        .iter()
        .map(|entry| entry.row.upstream_model.as_str())
        .collect();
    let removed: Vec<_> = previous
        .iter()
        .filter(|row| !retained.contains(row.upstream_model.as_str()))
        .map(|row| row.upstream_model.clone())
        .collect();
    tx.upsert_account_models(&account.id, &changed).await?;
    tx.delete_account_models(&account.id, &removed).await?;
    Ok(entries)
}

/// 账号所在分组已有的逻辑模型名。未分配账号没有分组，返回空集。
async fn group_model_names(tx: &mut ConfigTx, account: &Account) -> Result<HashSet<String>> {
    let Some(group_id) = account.group_id.as_deref() else {
        return Ok(HashSet::new());
    };
    Ok(tx
        .list_logical_models()
        .await?
        .into_iter()
        .filter(|model| model.group_id == group_id)
        .map(|model| model.name)
        .collect())
}

/// 账号被分配进分组时，补上"同组已有的同名模型默认勾选"（§16.2）。
///
/// 只动管理员从没碰过的行：启用的本来就启用，亲手停用过的（`excluded`）必须
/// 保持停用。要在调和之前调用，勾选才会变成目标。
pub async fn default_select_in_tx(tx: &mut ConfigTx, account: &Account) -> Result<usize> {
    let names = group_model_names(tx, account).await?;
    let rows: Vec<AccountModelRow> = tx
        .list_account_models(&account.id)
        .await?
        .into_iter()
        .filter(|row| row.untouched() && names.contains(&row.public_name))
        .map(|row| AccountModelRow {
            selected: true,
            ..row
        })
        .collect();
    tx.upsert_account_models(&account.id, &rows).await?;
    Ok(rows.len())
}

/// 托管模式的一轮模型同步（§16.2）。
///
/// 拉取成功后把上游全部模型纳入调度——忽略启用标记；拉取失败时什么都不改。
/// 与手动选择的关键区别：托管不写选择集标记，关闭托管后立即回到管理员
/// 之前启用的那几个模型。这是后台行为，不推进配置修订号（§7.4）。
pub async fn sync_managed(state: &SharedState, account: &Account) -> Result<usize> {
    let fetched = fetch_upstream_models(state, account).await?;
    apply_managed_catalog(state, account, &fetched).await
}

/// 带站点并发闸门的托管模型同步：仅在网络拉取阶段持有 `ProbeGate`，进入写库与
/// 配置切换前立即释放，避免本地落盘阻塞同站点的其他探测与同步任务。
pub(crate) async fn sync_managed_with_gate(
    state: &SharedState,
    account: &Account,
    gate: &crate::multiplier::refresh::ProbeGate,
) -> Result<usize> {
    let fetched = {
        let _permit = gate.acquire(&account.base_url).await;
        fetch_upstream_models(state, account).await?
    };
    apply_managed_catalog(state, account, &fetched).await
}

async fn apply_managed_catalog(
    state: &SharedState,
    account: &Account,
    fetched: &FetchedCatalog,
) -> Result<usize> {
    if fetched.is_empty() {
        bail!("上游返回 0 个有效模型，已保留原目录");
    }
    state
        .write_config(Revision::Background, async |tx| -> Result<usize> {
            let current = verified_catalog_account(tx, account, fetched).await?;
            let entries = merge_catalog_in_tx(tx, &current, fetched).await?;
            let count = entries.iter().filter(|entry| !entry.row.missing).count();
            let catalog = entries.into_iter().map(|entry| entry.row).collect();
            reconcile_catalogs(tx, &[(&current, true, catalog)]).await?;
            tx.touch_model_sync(&account.id, now_unix()).await?;
            Ok(count)
        })
        .await
}

type ModelCatalogPricingMap = HashMap<
    String,
    (
        Option<Multiplier>,
        Option<crate::multiplier::probe::ModelPriceQuote>,
    ),
>;

enum PricingResolution {
    ModelCatalog(ModelCatalogPricingMap),
    SiteCatalog(PricingCatalog),
    Combined {
        models: ModelCatalogPricingMap,
        site: PricingCatalog,
    },
}

/// 同步该账号已有模型目录的上游按次基准价格（不增删目录行、不改勾选状态、不覆盖手动按次价）。
///
/// 同时支持：
/// - Sub2API：`GET /v1/models`（`per_request_pricing` / `pricing`），老版本回退 `/api/v1/model-plaza`；
/// - New API：`GET /api/pricing`（`quota_type=1` 与 v1.0 `tiered_expr` `fixed(...)`），老版本回退 `/api/ratio_config`；
/// - 手动倍率账号：依次探测 `/v1/models` 定价元数据、`/api/pricing` 与 `/api/v1/model-plaza`。
pub async fn refresh_call_prices(
    state: &SharedState,
    account: &Account,
    revision: Revision,
) -> Result<CallPriceSyncReport> {
    let (resolution, source) = fetch_call_price_resolution(state, account).await?;
    apply_call_price_resolution(state, account, revision, resolution, source).await
}

/// 带站点并发闸门的按次价格同步：仅在网络请求期间持有闸门，写库前立即释放。
pub(crate) async fn refresh_call_prices_with_gate(
    state: &SharedState,
    account: &Account,
    revision: Revision,
    gate: &crate::multiplier::refresh::ProbeGate,
) -> Result<CallPriceSyncReport> {
    let permit = gate.acquire(account.management_url()).await;
    refresh_call_prices_with_permit(state, account, revision, permit).await
}

/// 持有已获取的站点许可执行按次价格同步：避免对已开始的 Sub2API `refresh_token` 轮换施加整任务超时，
/// 在拉取及 `PendingRotation` 落库完成后、写库前释放许可。
pub(crate) async fn refresh_call_prices_with_permit(
    state: &SharedState,
    account: &Account,
    revision: Revision,
    permit: crate::multiplier::refresh::ProbePermit,
) -> Result<CallPriceSyncReport> {
    let (resolution, source) = {
        let _permit = permit;
        fetch_call_price_resolution(state, account).await?
    };
    apply_call_price_resolution(state, account, revision, resolution, source).await
}

async fn apply_call_price_resolution(
    state: &SharedState,
    account: &Account,
    revision: Revision,
    resolution: PricingResolution,
    source: &'static str,
) -> Result<CallPriceSyncReport> {
    state
        .write_config(revision, async |tx| -> Result<CallPriceSyncReport> {
            let current = current_account(tx, &account.id).await?;
            if current.base_url != account.base_url || !current.same_pricing_source(account) {
                bail!("账号定价来源已改变，已丢弃旧价格");
            }
            let account = current;
            let catalog = tx.list_account_models(&account.id).await?;
            let mut writes: Vec<AccountModelRow> = Vec::new();
            let mut priced_models = 0usize;
            let mut seen_models: std::collections::HashSet<String> = catalog
                .iter()
                .map(|row| row.upstream_model.clone())
                .collect();

            let resolve_for_model =
                |upstream_model: &str,
                 prev_call: Option<Multiplier>,
                 prev_quote: &crate::multiplier::probe::ModelPriceQuote| {
                    let next_upstream = match &resolution {
                        PricingResolution::ModelCatalog(map) => map
                            .get(upstream_model)
                            .and_then(|(price, _)| *price)
                            .or(prev_call),
                        PricingResolution::SiteCatalog(site) => {
                            site.lookup(upstream_model).unwrap_or(prev_call)
                        }
                        PricingResolution::Combined { models, site } => models
                            .get(upstream_model)
                            .and_then(|(price, _)| *price)
                            .or_else(|| site.lookup(upstream_model).flatten())
                            .or(prev_call),
                    };
                    let next_quote = match &resolution {
                        PricingResolution::ModelCatalog(map) => match map.get(upstream_model) {
                            Some((_, Some(q))) => {
                                let mut next = q.clone();
                                if next.call_price.is_none() {
                                    next.call_price = next_upstream;
                                }
                                next
                            }
                            // 模型明确存在于权威 /v1/models 返回中但没有可用报价：清空旧报价。
                            Some((_, None)) => crate::multiplier::probe::ModelPriceQuote {
                                call_price: next_upstream,
                                ..Default::default()
                            },
                            // 模型不在本次结果中：保留旧报价。
                            None => {
                                let mut q = prev_quote.clone();
                                q.call_price = next_upstream;
                                q
                            }
                        },
                        PricingResolution::SiteCatalog(site) => {
                            match (
                                site.lookup(upstream_model),
                                site.lookup_quote(upstream_model),
                            ) {
                                (_, Some(q)) => {
                                    let mut next = q.clone();
                                    if next.call_price.is_none() {
                                        next.call_price = next_upstream;
                                    }
                                    next
                                }
                                // 权威站点目录包含该模型但无可用报价（例如 tiered_expr）：清空旧报价。
                                (Some(_), None) => crate::multiplier::probe::ModelPriceQuote {
                                    call_price: next_upstream,
                                    ..Default::default()
                                },
                                (None, None) => {
                                    let mut q = prev_quote.clone();
                                    q.call_price = next_upstream;
                                    q
                                }
                            }
                        }
                        PricingResolution::Combined { models, site } => {
                            let model_entry = models.get(upstream_model);
                            let model_quote = model_entry.and_then(|(_, q)| q.as_ref());
                            let site_lookup = site.lookup(upstream_model);
                            let site_quote = site.lookup_quote(upstream_model);
                            match (site_quote, model_quote) {
                                (Some(sq), Some(mq)) => {
                                    let mut next = merge_price_quote_fields(sq, mq);
                                    if next.call_price.is_none() {
                                        next.call_price = next_upstream;
                                    }
                                    next
                                }
                                (Some(q), None) | (None, Some(q)) => {
                                    let mut next = q.clone();
                                    if next.call_price.is_none() {
                                        next.call_price = next_upstream;
                                    }
                                    next
                                }
                                (None, None) if site_lookup.is_some() || model_entry.is_some() => {
                                    crate::multiplier::probe::ModelPriceQuote {
                                        call_price: next_upstream,
                                        ..Default::default()
                                    }
                                }
                                (None, None) => {
                                    let mut q = prev_quote.clone();
                                    q.call_price = next_upstream;
                                    q
                                }
                            }
                        }
                    };
                    (next_upstream, next_quote)
                };

            for row in &catalog {
                let (next_upstream, next_quote) = resolve_for_model(
                    &row.upstream_model,
                    row.upstream_call_price,
                    &row.upstream_price,
                );
                if next_upstream.is_some()
                    || next_quote.has_any_call_price()
                    || next_quote.has_any_video_price()
                {
                    priced_models += 1;
                }
                if next_upstream != row.upstream_call_price || next_quote != row.upstream_price {
                    writes.push(AccountModelRow {
                        upstream_call_price: next_upstream,
                        upstream_price: next_quote,
                        ..row.clone()
                    });
                }
            }

            // 仅对已启用且尚无 `account_models` 目录行的调度目标，使用**权威/分组已确认**的报价补写；
            // 严禁扫描停用目标，严禁把模糊广场回退当成确认成本；若本次至少有一条新目标拿到确认价，
            // 同时为该账号其余尚无目录行的启用目标补建空价目录行，避免后续启动核对将它们误删。
            let targets = tx.list_targets().await?;
            let missing_target_models: Vec<(String, String)> = targets
                .into_iter()
                .filter(|t| {
                    t.enabled
                        && t.account_id == account.id
                        && !seen_models.contains(&t.upstream_model)
                })
                .map(|t| (t.logical_model_id, t.upstream_model))
                .collect();
            if !missing_target_models.is_empty() {
                let logical_names: HashMap<String, String> = tx
                    .list_logical_models()
                    .await?
                    .into_iter()
                    .map(|m| (m.id, m.name))
                    .collect();
                let empty_quote = crate::multiplier::probe::ModelPriceQuote::default();
                let discovered_at = now_unix();
                let resolve_confirmed_for_new = |upstream_model: &str| match &resolution {
                    PricingResolution::ModelCatalog(_) => {
                        resolve_for_model(upstream_model, None, &empty_quote)
                    }
                    PricingResolution::SiteCatalog(site) if site.is_group_confirmed() => {
                        resolve_for_model(upstream_model, None, &empty_quote)
                    }
                    PricingResolution::SiteCatalog(_) => (None, empty_quote.clone()),
                    PricingResolution::Combined { site, .. } if site.is_group_confirmed() => {
                        resolve_for_model(upstream_model, None, &empty_quote)
                    }
                    PricingResolution::Combined { models, .. } => {
                        let next_upstream =
                            models.get(upstream_model).and_then(|(price, _)| *price);
                        let next_quote = match models.get(upstream_model) {
                            Some((_, Some(q))) => {
                                let mut next = q.clone();
                                if next.call_price.is_none() {
                                    next.call_price = next_upstream;
                                }
                                next
                            }
                            _ => crate::multiplier::probe::ModelPriceQuote {
                                call_price: next_upstream,
                                ..Default::default()
                            },
                        };
                        (next_upstream, next_quote)
                    }
                };
                let mut staged = Vec::with_capacity(missing_target_models.len());
                let mut any_confirmed_price = false;
                let mut staged_seen = std::collections::HashSet::new();
                for (lm_id, upstream_model) in missing_target_models {
                    if !staged_seen.insert(upstream_model.clone()) {
                        continue;
                    }
                    let (next_upstream, next_quote) = resolve_confirmed_for_new(&upstream_model);
                    let has_price = next_upstream.is_some()
                        || next_quote.has_token_prices()
                        || next_quote.has_any_call_price()
                        || next_quote.has_any_video_price();
                    if has_price {
                        any_confirmed_price = true;
                    }
                    let public_name = logical_names
                        .get(&lm_id)
                        .cloned()
                        .unwrap_or_else(|| upstream_model.clone());
                    staged.push((
                        upstream_model,
                        public_name,
                        next_upstream,
                        next_quote,
                        has_price,
                    ));
                }
                if any_confirmed_price {
                    for (upstream_model, public_name, next_upstream, next_quote, has_price) in
                        staged
                    {
                        seen_models.insert(upstream_model.clone());
                        if has_price
                            && (next_upstream.is_some()
                                || next_quote.has_any_call_price()
                                || next_quote.has_any_video_price())
                        {
                            priced_models += 1;
                        }
                        writes.push(AccountModelRow {
                            upstream_model,
                            public_name,
                            selected: true,
                            excluded: false,
                            missing: false,
                            upstream_call_price: next_upstream,
                            manual_call_price: None,
                            manual_token_prices: Default::default(),
                            media_capabilities: None,
                            upstream_price: next_quote,
                            discovered_at,
                        });
                    }
                }
            }
            if !writes.is_empty() {
                tx.upsert_account_models(&account.id, &writes).await?;
            }
            Ok(CallPriceSyncReport {
                total_models: seen_models.len(),
                priced_models,
                updated_models: writes.len(),
                source,
            })
        })
        .await
}

async fn fetch_call_price_resolution(
    state: &SharedState,
    account: &Account,
) -> Result<(PricingResolution, &'static str)> {
    let context = crate::multiplier::refresh::Context {
        store: state.store.clone(),
        cipher: state.cipher.clone(),
        upstream: state.upstream.clone(),
        registry: std::sync::Arc::clone(&state.runtime.multipliers),
    };
    let new_api_creds = crate::multiplier::refresh::new_api_credentials(&context, account).await?;
    let first_key = crate::multiplier::refresh::account_api_key(&context, account)
        .await
        .ok()
        .flatten();

    let catalog_protocol = if account.preferred_protocol == Protocol::Gemini {
        Protocol::OpenAiChat
    } else {
        account.preferred_protocol
    };

    match account.multiplier_mode {
        MultiplierMode::NewApi => {
            match probe::new_api_pricing(
                &state.upstream,
                account.management_url(),
                new_api_creds
                    .as_ref()
                    .map(|(t, u)| (t.as_str(), u.as_str())),
                first_key.as_deref(),
                account.allow_private_network,
            )
            .await
            {
                Ok(site) if !site.is_empty() => {
                    Ok((PricingResolution::SiteCatalog(site), "new_api_pricing"))
                }
                Ok(_) => bail!("New API 定价接口返回的模型价格表为空"),
                Err(primary_err) => {
                    if let Ok((cat, _, _)) =
                        fetch_upstream_catalog_raw(state, account, catalog_protocol, true).await
                        && cat.has_pricing_metadata
                    {
                        let map = cat
                            .entries
                            .into_iter()
                            .map(|e| (e.id, (e.call_price, e.price_quote)))
                            .collect();
                        return Ok((PricingResolution::ModelCatalog(map), "sub2api_models"));
                    }
                    Err(primary_err)
                }
            }
        }
        MultiplierMode::Sub2Api => {
            let mut models_had_meta: Option<ModelCatalogPricingMap> = None;
            let stored_rows = state
                .store
                .list_account_models(&account.id)
                .await
                .unwrap_or_default();
            let mut account_models = plaza_hint_models_for_account(&stored_rows, account.auto_sync);
            for model in target_hint_models_for_account(state, &account.id) {
                if !account_models.contains(&model) {
                    account_models.push(model);
                }
            }

            if let Ok((cat, _, _)) =
                fetch_upstream_catalog_raw(state, account, catalog_protocol, true).await
            {
                if account_models.is_empty() {
                    account_models = cat.entries.iter().map(|e| e.id.clone()).collect();
                }
                if cat.has_pricing_metadata {
                    let models_has_call = cat.entries.iter().any(|e| {
                        e.call_price.is_some()
                            || e.price_quote
                                .as_ref()
                                .is_some_and(|q| q.has_any_call_price())
                    });
                    let models_has_token = cat.entries.iter().any(|e| {
                        e.price_quote.as_ref().is_some_and(|q| {
                            q.billing_mode == crate::multiplier::probe::PriceBillingMode::Token
                        })
                    });
                    let map: ModelCatalogPricingMap = cat
                        .entries
                        .into_iter()
                        .map(|e| (e.id, (e.call_price, e.price_quote)))
                        .collect();
                    if models_has_call && models_has_token {
                        return Ok((PricingResolution::ModelCatalog(map), "sub2api_models"));
                    }
                    models_had_meta = Some(map);
                }
            }

            match fetch_sub2api_plaza_with_hints(
                state,
                account,
                first_key.as_deref(),
                &account_models,
            )
            .await
            {
                Ok(plaza) if !plaza.is_empty() => {
                    if let Some(models) = models_had_meta {
                        if plaza.per_call_count() > 0 || plaza.token_quote_count() > 0 {
                            return Ok((
                                PricingResolution::Combined {
                                    models,
                                    site: plaza,
                                },
                                "sub2api_models+plaza",
                            ));
                        }
                        return Ok((PricingResolution::ModelCatalog(models), "sub2api_models"));
                    }
                    Ok((PricingResolution::SiteCatalog(plaza), "sub2api_plaza"))
                }
                Ok(_) => {
                    if let Some(map) = models_had_meta {
                        return Ok((PricingResolution::ModelCatalog(map), "sub2api_models"));
                    }
                    bail!(
                        "上游 Sub2API 的 /v1/models 与 /api/v1/model-plaza 均未返回按次价格元数据"
                    )
                }
                Err(plaza_err) => {
                    if let Some(map) = models_had_meta {
                        return Ok((PricingResolution::ModelCatalog(map), "sub2api_models"));
                    }
                    let detail = crate::security::redact::text(&format!("{plaza_err:#}"));
                    bail!(
                        "上游 Sub2API 的 /v1/models 未携带按次定价且 /api/v1/model-plaza 拉取失败：{detail}（可在模型列表中直接手动填写单次价格）"
                    )
                }
            }
        }
        MultiplierMode::Manual => {
            let mut models_map: Option<ModelCatalogPricingMap> = None;
            let mut last_transient_err: Option<String> = None;
            let mut note_err = |err: &anyhow::Error| {
                if is_transient_price_probe_error(err) && last_transient_err.is_none() {
                    last_transient_err = Some(crate::security::redact::text(&format!("{err:#}")));
                }
            };
            match fetch_upstream_catalog_raw(state, account, catalog_protocol, true).await {
                Ok((cat, _, _)) if cat.has_pricing_metadata => {
                    let models_has_call = cat.entries.iter().any(|e| {
                        e.call_price.is_some()
                            || e.price_quote
                                .as_ref()
                                .is_some_and(|q| q.has_any_call_price())
                    });
                    let models_has_video = cat.entries.iter().any(|e| {
                        e.price_quote
                            .as_ref()
                            .is_some_and(|q| q.has_any_video_price())
                    });
                    let models_has_token = cat.entries.iter().any(|e| {
                        e.price_quote.as_ref().is_some_and(|q| {
                            q.billing_mode == crate::multiplier::probe::PriceBillingMode::Token
                        })
                    });
                    let map: ModelCatalogPricingMap = cat
                        .entries
                        .into_iter()
                        .map(|e| (e.id, (e.call_price, e.price_quote)))
                        .collect();
                    if (models_has_call || models_has_video) && models_has_token {
                        return Ok((PricingResolution::ModelCatalog(map), "sub2api_models"));
                    }
                    if models_has_call || models_has_video || models_has_token {
                        models_map = Some(map);
                    }
                }
                Ok(_) => {}
                Err(err) => note_err(&err),
            }
            if new_api_creds.is_none()
                && crate::downstream::is_official_api_host(account.management_url())
            {
                if let Some(models) = models_map {
                    return Ok((PricingResolution::ModelCatalog(models), "sub2api_models"));
                }
                if let Some(detail) = last_transient_err {
                    bail!("自动探测上游价格临时失败：{detail}");
                }
                bail!(
                    "未能从上游自动获取按次价格（官方直连域名已跳过中转站定价接口探测）；可在模型列表中直接手动填写单次价格"
                );
            }
            match probe::new_api_pricing(
                &state.upstream,
                account.management_url(),
                new_api_creds
                    .as_ref()
                    .map(|(t, u)| (t.as_str(), u.as_str())),
                first_key.as_deref(),
                account.allow_private_network,
            )
            .await
            {
                Ok(site) if !site.is_empty() => {
                    return match models_map {
                        Some(models) => Ok((
                            PricingResolution::Combined { models, site },
                            "sub2api_models+new_api_pricing",
                        )),
                        None => Ok((PricingResolution::SiteCatalog(site), "new_api_pricing")),
                    };
                }
                Ok(_) => {}
                Err(err) => note_err(&err),
            }
            let stored_rows = state
                .store
                .list_account_models(&account.id)
                .await
                .unwrap_or_default();
            let mut account_models = plaza_hint_models_for_account(&stored_rows, account.auto_sync);
            for model in target_hint_models_for_account(state, &account.id) {
                if !account_models.contains(&model) {
                    account_models.push(model);
                }
            }
            match fetch_sub2api_plaza_with_hints(
                state,
                account,
                first_key.as_deref(),
                &account_models,
            )
            .await
            {
                Ok(plaza) if !plaza.is_empty() => {
                    return match models_map {
                        Some(models) => Ok((
                            PricingResolution::Combined {
                                models,
                                site: plaza,
                            },
                            "sub2api_models+plaza",
                        )),
                        None => Ok((PricingResolution::SiteCatalog(plaza), "sub2api_plaza")),
                    };
                }
                Ok(_) => {}
                Err(err) => note_err(&err),
            }
            match probe::jixu_openapi_pricing(
                &state.upstream,
                account.management_url(),
                account.allow_private_network,
            )
            .await
            {
                Ok(jixu) if !jixu.is_empty() => {
                    return match models_map {
                        Some(models) => Ok((
                            PricingResolution::Combined { models, site: jixu },
                            "sub2api_models+jixu_openapi_models",
                        )),
                        None => Ok((PricingResolution::SiteCatalog(jixu), "jixu_openapi_models")),
                    };
                }
                Ok(_) => {}
                Err(err) => note_err(&err),
            }
            if let Some(models) = models_map {
                return Ok((PricingResolution::ModelCatalog(models), "sub2api_models"));
            }
            if let Some(detail) = last_transient_err {
                bail!("自动探测上游价格临时失败：{detail}");
            }
            bail!(
                "未能从上游自动获取按次价格（已尝试 /v1/models 定价字段、New API /api/pricing、Sub2API 模型广场与极序模型目录）；可在模型列表中直接手动填写单次价格"
            )
        }
    }
}

/// 判断一次上游价格探测错误是否属于瞬态故障（网络抖动、超时、429、5xx）。
///
/// 先按明确 HTTP 状态区分瞬态（429/5xx）与非瞬态（4xx，如 404 端点不存在），再检查
/// 传输/超时错误，避免把带通用“请求失败”包装文案的 404 误判为瞬态故障。
fn is_transient_price_probe_error(err: &anyhow::Error) -> bool {
    if err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<crate::security::url_guard::UrlGuardError>(),
            Some(crate::security::url_guard::UrlGuardError::ResolutionFailed { .. })
        )
    }) {
        return true;
    }
    let text = format!("{err:#}");
    let lower = text.to_ascii_lowercase();
    if text.contains("状态码 429")
        || text.contains("HTTP 429")
        || text.contains("状态码 5")
        || text.contains("HTTP 5")
    {
        return true;
    }
    if text.contains("状态码 4") || text.contains("HTTP 4") {
        return false;
    }
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("dns error")
        || lower.contains("broken pipe")
        || lower.contains("error sending request")
        || text.contains("超时")
        || text.contains("连接失败")
}

/// 为 Sub2API 模型广场分组匹配挑选账号模型线索：
/// 非自动同步（手动选模）账号优先只传管理员实际选中的非缺失模型，避免 `/v1/models` 中大量未选中的
/// 通用文本模型（如 GPT-5/6）把生图/专用账号的广场分组匹配劫持到错误分组。
fn target_hint_models_for_account(state: &SharedState, account_id: &str) -> Vec<String> {
    let config = state.config.current();
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for group in &config.groups {
        for model in group.models.values() {
            for target in &model.targets {
                if target.account.id == account_id
                    && target.target.enabled
                    && seen.insert(target.target.upstream_model.clone())
                {
                    out.push(target.target.upstream_model.clone());
                }
            }
        }
    }
    out
}

fn plaza_hint_models_for_account(
    rows: &[crate::storage::store::AccountModelRow],
    auto_sync: bool,
) -> Vec<String> {
    if !auto_sync {
        let selected: Vec<String> = rows
            .iter()
            .filter(|row| row.selected && !row.missing)
            .map(|row| row.upstream_model.clone())
            .collect();
        if !selected.is_empty() {
            return selected;
        }
    }
    let active: Vec<String> = rows
        .iter()
        .filter(|row| !row.missing)
        .map(|row| row.upstream_model.clone())
        .collect();
    if !active.is_empty() {
        return active;
    }
    rows.iter().map(|row| row.upstream_model.clone()).collect()
}

async fn fetch_sub2api_plaza_with_hints(
    state: &SharedState,
    account: &Account,
    api_key: Option<&str>,
    account_models: &[String],
) -> Result<PricingCatalog> {
    let mut rate_hint = if account.multiplier_mode == MultiplierMode::Sub2Api {
        state
            .runtime
            .multipliers
            .get(&account.id)
            .map(|entry| entry.upstream)
    } else {
        None
    };
    let billing_hint = if account.multiplier_mode == MultiplierMode::Sub2Api
        && let Some(key) = api_key
    {
        probe::sub2api_billing_hint(
            &state.upstream,
            account.management_url(),
            key,
            account.allow_private_network,
        )
        .await
    } else {
        None
    };
    if rate_hint.is_none() {
        rate_hint = billing_hint.as_ref().and_then(|h| h.rate_multiplier);
    }
    let detected_group = state
        .runtime
        .multipliers
        .view()
        .get(&account.id)
        .and_then(|entry| entry.group.clone());
    // Sub2API 的 `Reading.group` 恒为 None：账单提示未返回分组时，保留历史兼容提示
    // 以免已有 Sub2API 账号在模型广场同名不同价分组间选错低价。
    let legacy_sub2api_group = (account.multiplier_mode == MultiplierMode::Sub2Api)
        .then_some(account.new_api_group.as_deref())
        .flatten();
    let group_name = billing_hint
        .as_ref()
        .and_then(|h| h.group_name.as_deref())
        .or(detected_group.as_deref())
        .or(legacy_sub2api_group);
    let hint = probe::Sub2ApiPlazaHint {
        rate_hint,
        group_id: billing_hint.as_ref().and_then(|h| h.group_id),
        group_name,
        account_name: Some(account.name.as_str()),
        account_models,
    };
    match crate::multiplier::sub2api_session::fetch_plaza_with_site_session(
        state,
        account.management_url(),
        &hint,
        account.allow_private_network,
    )
    .await
    {
        Ok(Some(catalog)) => return Ok(catalog),
        Ok(None) => {}
        Err(session_err) => {
            tracing::warn!(
                account = %account.name,
                error = %session_err,
                "Sub2API 站点会话拉取模型广场失败，隔离回退至公开/API Key 探测路径"
            );
            // 仅走基线公开/API Key 路径，绝不将用户会话令牌传入回退请求。
            if let Ok(catalog) = probe::sub2api_plaza_call_prices(
                &state.upstream,
                account.management_url(),
                api_key,
                &hint,
                account.allow_private_network,
            )
            .await
            {
                return Ok(catalog);
            }
            return Err(session_err);
        }
    }
    probe::sub2api_plaza_call_prices(
        &state.upstream,
        account.management_url(),
        api_key,
        &hint,
        account.allow_private_network,
    )
    .await
}

/// 一键移除目录里所有"上游已消失"的行（§16.5，2026-10-15 修订）。
///
/// 不逐行校验名字：这个方法存在的意义就是**把清理做完**，目录里一条历史遗留的
/// 非法名字不该让整批清理失败（它本来就是待清理的对象）。
pub async fn remove_missing(
    state: &SharedState,
    account: &Account,
    revision: Revision,
) -> Result<usize> {
    state
        .write_config(revision, async |tx| -> Result<usize> {
            let account = current_account(tx, &account.id).await?;
            let missing: Vec<String> = tx
                .list_account_models(&account.id)
                .await?
                .into_iter()
                .filter(|row| row.missing)
                .map(|row| row.upstream_model)
                .collect();
            tx.delete_account_models(&account.id, &missing).await?;
            reconcile_in_tx(tx, &account, account.auto_sync).await?;
            Ok(missing.len())
        })
        .await
}

/// 手动添加一个上游模型并立即纳入调度（§16.5）。
///
/// 指定的对外名写入目录行，因此后续刷新会保住这个名字；已存在的记录只会
/// 被重新启用并更新对外配置，不会被整表拉取覆盖。
#[allow(clippy::too_many_arguments)]
pub async fn add_manual_model(
    state: &SharedState,
    account: &Account,
    upstream_model: &str,
    public_name: Option<&str>,
    manual_call_price: Option<Option<Multiplier>>,
    manual_token_prices: crate::multiplier::probe::ManualTokenPricePatch,
    media_capabilities: Option<Option<MediaCapabilities>>,
    revision: Revision,
) -> Result<()> {
    let upstream = validate_model_id(upstream_model)?;
    let public = match public_name {
        Some(alias) if !alias.trim().is_empty() => normalize_alias(&upstream, alias)?,
        _ => upstream.clone(),
    };
    state
        .write_config(revision, async |tx| -> Result<()> {
            let account = current_account(tx, &account.id).await?;
            let existing = tx
                .list_account_models(&account.id)
                .await?
                .into_iter()
                .find(|row| row.upstream_model == upstream);
            let discovered_at = existing
                .as_ref()
                .map_or_else(now_unix, |row| row.discovered_at);
            let upstream_call_price = existing.as_ref().and_then(|row| row.upstream_call_price);
            let resolved_manual_price = match manual_call_price {
                Some(override_price) => override_price,
                None => existing.as_ref().and_then(|row| row.manual_call_price),
            };
            let resolved_manual_token_prices = manual_token_prices.apply_to(
                existing
                    .as_ref()
                    .map(|row| row.manual_token_prices)
                    .unwrap_or_default(),
            );
            let resolved_media_capabilities = match &media_capabilities {
                Some(override_caps) => override_caps.clone(),
                None => existing
                    .as_ref()
                    .and_then(|row| row.media_capabilities.clone()),
            };
            let row = AccountModelRow {
                upstream_model: upstream.clone(),
                public_name: public.clone(),
                selected: true,
                excluded: false,
                missing: false,
                discovered_at,
                upstream_call_price,
                manual_call_price: resolved_manual_price,
                manual_token_prices: resolved_manual_token_prices,
                media_capabilities: resolved_media_capabilities,
                upstream_price: existing
                    .as_ref()
                    .map(|row| row.upstream_price.clone())
                    .unwrap_or_default(),
            };
            tx.upsert_account_models(&account.id, std::slice::from_ref(&row))
                .await?;
            reconcile_in_tx(tx, &account, account.auto_sync).await?;
            Ok(())
        })
        .await
}

// ------------------------------------------------------------------ 批量应用

/// 一次批量应用里的单行改动（§16.3）。
///
/// 界面的勾选是"本地草稿 + 防抖提交"：连点十几个复选框只发一次请求，服务端
/// 也只调和一遍目标、只切换一次配置。
#[derive(Debug, Clone)]
pub struct ModelChange {
    pub upstream_model: String,
    /// `None` 表示不改下游模型名；空字符串表示清空、回到上游原名。
    pub alias: Option<String>,
    pub selected: Option<bool>,
    /// `None` 表示不改手动按次价；`Some(None)` 清空手动覆盖；`Some(Some(p))` 设定手动按次基准价。
    pub manual_call_price: Option<Option<Multiplier>>,
    /// `None` 表示不改手动 Token 输入基准价；`Some(None)` 清空；`Some(Some(p))` 设定（USD/MTok）。
    pub manual_input_price: Option<Option<Multiplier>>,
    /// `None` 表示不改手动 Token 输出基准价；`Some(None)` 清空；`Some(Some(p))` 设定（USD/MTok）。
    pub manual_output_price: Option<Option<Multiplier>>,
    /// `None` 表示不改手动 Token 缓存读基准价；`Some(None)` 清空；`Some(Some(p))` 设定（USD/MTok）。
    pub manual_cache_read_price: Option<Option<Multiplier>>,
    /// `None` 表示不改手动 Token 缓存写基准价；`Some(None)` 清空；`Some(Some(p))` 设定（USD/MTok）。
    pub manual_cache_write_price: Option<Option<Multiplier>>,
    /// `None` 表示不改媒体能力覆盖；`Some(None)` 清空覆盖（继承账号）；`Some(Some(caps))` 设定覆盖。
    pub media_capabilities: Option<Option<MediaCapabilities>>,
    /// 从目录里删除这一行（连同它的调度目标）。
    pub delete: bool,
}

/// 批量应用模型目录改动：模型的唯一写路径（§16.3、§16.8）。
///
/// 停用 / 删除有流量的模型未确认时返回 [`NeedsConfirm`] 错误，整体回滚。
pub async fn apply_changes(
    state: &SharedState,
    account: &Account,
    changes: &[ModelChange],
    force: bool,
    revision: Revision,
) -> Result<usize> {
    if changes.is_empty() {
        return Ok(0);
    }
    // 请求记录不是配置，事务开始前读，不占写锁。
    let traffic = if !force
        && changes
            .iter()
            .any(|change| change.delete || change.selected == Some(false))
    {
        recent_traffic(state, account).await?
    } else {
        HashMap::new()
    };
    state
        .write_config(revision, async |tx| -> Result<usize> {
            let account = current_account(tx, &account.id).await?;
            let catalog = tx.list_account_models(&account.id).await?;
            let by_name: HashMap<&str, &AccountModelRow> = catalog
                .iter()
                .map(|row| (row.upstream_model.as_str(), row))
                .collect();

            let mut seen: HashSet<String> = HashSet::with_capacity(changes.len());
            let mut writes: Vec<AccountModelRow> = Vec::new();
            let mut deletes: Vec<String> = Vec::new();
            let mut warnings: Vec<UnselectWarning> = Vec::new();
            for change in changes {
                let upstream = validate_model_id(&change.upstream_model)?;
                if !seen.insert(upstream.clone()) {
                    bail!("模型 {upstream} 在同一次请求里出现了两次");
                }
                let Some(row) = by_name.get(upstream.as_str()).copied() else {
                    bail!("模型不在当前目录里：{upstream}");
                };
                let turning_off = row.selected && (change.delete || change.selected == Some(false));
                if turning_off
                    && let Some(calls) = traffic.get(&row.public_name).copied()
                    && calls > 0
                {
                    warnings.push(UnselectWarning {
                        public_name: row.public_name.clone(),
                        calls,
                    });
                }
                if change.delete {
                    deletes.push(upstream);
                    continue;
                }
                let mut updated = row.clone();
                if let Some(alias) = &change.alias {
                    updated.public_name = normalize_alias(&upstream, alias)?;
                }
                if let Some(selected) = change.selected {
                    // 只有"启用 → 停用"才算管理员亲手排除过；从没启用过的行被
                    // 提交一个 false 不改变它"没碰过"的身份。
                    if selected {
                        updated.excluded = false;
                    } else if row.selected {
                        updated.excluded = true;
                    }
                    updated.selected = selected;
                }
                if let Some(manual_call_price) = change.manual_call_price {
                    updated.manual_call_price = manual_call_price;
                }
                if let Some(p) = change.manual_input_price {
                    updated.manual_token_prices.input_per_mtok = p;
                }
                if let Some(p) = change.manual_output_price {
                    updated.manual_token_prices.output_per_mtok = p;
                }
                if let Some(p) = change.manual_cache_read_price {
                    updated.manual_token_prices.cache_read_per_mtok = p;
                }
                if let Some(p) = change.manual_cache_write_price {
                    updated.manual_token_prices.cache_write_per_mtok = p;
                }
                if let Some(media_capabilities) = &change.media_capabilities {
                    updated.media_capabilities = media_capabilities.clone();
                }
                if updated != *row {
                    writes.push(updated);
                }
            }
            if !warnings.is_empty() {
                return Err(NeedsConfirm(warnings).into());
            }
            tx.upsert_account_models(&account.id, &writes).await?;
            tx.delete_account_models(&account.id, &deletes).await?;
            reconcile_in_tx(tx, &account, account.auto_sync).await?;
            Ok(writes.len() + deletes.len())
        })
        .await
}

// -------------------------------------------------------------- 目标调和核心

/// 启动时一次读取全部目录、模型和目标，统一核对后只切换一次配置快照。
pub(crate) async fn reconcile_all(state: &SharedState) -> Result<()> {
    state
        .write_config(Revision::Background, async |tx| -> Result<()> {
            let accounts = tx.list_accounts().await?;
            if accounts.is_empty() {
                return Ok(());
            }
            let mut catalogs: HashMap<String, Vec<AccountModelRow>> = HashMap::new();
            for (id, row) in tx.list_all_account_models().await? {
                catalogs.entry(id).or_default().push(row);
            }
            let batch: Vec<_> = accounts
                .iter()
                .map(|account| {
                    (
                        account,
                        account.auto_sync,
                        catalogs.remove(&account.id).unwrap_or_default(),
                    )
                })
                .collect();
            reconcile_catalogs(tx, &batch).await
        })
        .await
}

/// 单账号目录调和，不推进管理员配置修订号。
pub async fn reconcile_account(
    state: &SharedState,
    account: &Account,
    include_all: bool,
) -> Result<()> {
    state
        .write_config(Revision::Background, async |tx| -> Result<()> {
            reconcile_in_tx(tx, account, include_all).await
        })
        .await
}

/// 把账号目录里的每一行调和成对应的调度目标。
///
/// `include_all = true` 用于自动同步（托管）：忽略启用标记，所有未消失的
/// 模型都参与调度；`false` 用于手动选择：只有启用且未消失的模型有目标。
/// 目录里已经没有的目标（删除行、被上游移出）一并撤下，零目标的逻辑模型随之
/// 清理（§16.3）。
pub async fn reconcile_in_tx(
    tx: &mut ConfigTx,
    account: &Account,
    include_all: bool,
) -> Result<()> {
    let catalog = tx.list_account_models(&account.id).await?;
    reconcile_catalogs(tx, &[(account, include_all, catalog)]).await
}

/// 以 (账号, 上游名) 匹配已有目标，以 (分组, 下游名) 归并模型。
/// 同批内最后一个账号也可能使用前面账号刚撤下的模型，必须等全批核对完才清孤儿。
async fn reconcile_catalogs(
    tx: &mut ConfigTx,
    batch: &[(&Account, bool, Vec<AccountModelRow>)],
) -> Result<()> {
    let targets = tx.list_targets().await?;
    let mut models = tx.list_logical_models().await?;
    let mut model_index: HashMap<(String, String), usize> = models
        .iter()
        .enumerate()
        .map(|(index, model)| ((model.group_id.clone(), model.name.clone()), index))
        .collect();
    let scope: HashSet<_> = batch
        .iter()
        .map(|(account, _, _)| account.id.as_str())
        .collect();
    let mut live = HashSet::new();
    let mut owned = HashMap::new();
    for target in &targets {
        if scope.contains(target.account_id.as_str()) {
            owned.insert(
                (target.account_id.as_str(), target.upstream_model.as_str()),
                target,
            );
        } else {
            live.insert(target.logical_model_id.clone());
        }
    }
    let mut target_writes = Vec::new();
    let mut model_writes = Vec::new();
    for (account, include_all, catalog) in batch {
        // 未分配账号只撤下目标，保留目录和勾选状态。
        let Some(group_id) = account.group_id.as_deref() else {
            continue;
        };
        for row in catalog.iter().filter(|row| *include_all || row.selected) {
            let existing = owned.remove(&(account.id.as_str(), row.upstream_model.as_str()));
            if existing.is_none() && row.missing {
                continue;
            }
            let index = ensure_logical_model(
                &mut models,
                &mut model_writes,
                &mut model_index,
                group_id,
                &row.public_name,
            );
            let desired_id = &models[index].id;
            live.insert(desired_id.clone());
            let enabled = !row.missing;
            match existing {
                Some(target)
                    if target.logical_model_id == *desired_id && target.enabled == enabled => {}
                Some(target) => target_writes.push(DispatchTarget {
                    logical_model_id: desired_id.clone(),
                    enabled,
                    ..target.clone()
                }),
                None => target_writes.push(DispatchTarget {
                    id: ids::target(),
                    logical_model_id: desired_id.clone(),
                    account_id: account.id.clone(),
                    upstream_model: row.upstream_model.clone(),
                    limits: Limits::default(),
                    enabled,
                    created_at: OffsetDateTime::now_utc(),
                }),
            }
        }
    }
    let target_deletes: Vec<_> = owned
        .into_values()
        .map(|target| target.id.clone())
        .collect();
    // 零目标的逻辑模型随最后一个目标一起清理（§16.3）。
    let model_deletes: Vec<String> = models
        .iter()
        .filter(|model| !live.contains(&model.id))
        .map(|model| model.id.clone())
        .collect();

    tx.apply_config_delta(
        &model_writes,
        &target_writes,
        &target_deletes,
        &model_deletes,
    )
    .await
}

/// 按分组与对外名定位逻辑模型；不存在时登记待创建并返回它在 models 里的下标。
///
/// 新建的模型同时写进 pending 与内存索引，所以同一次调和里多个目录行要同一个
/// 对外名时只会建一个——"两个上游名归并到同一个下游名"正是靠这一点才成为同一
/// 个逻辑模型（§16.4）。
fn ensure_logical_model(
    models: &mut Vec<LogicalModel>,
    pending: &mut Vec<LogicalModel>,
    index: &mut HashMap<(String, String), usize>,
    group_id: &str,
    name: &str,
) -> usize {
    let key = (group_id.to_string(), name.to_string());
    if let Some(existing) = index.get(&key) {
        return *existing;
    }
    let model = LogicalModel {
        id: ids::logical_model(),
        group_id: group_id.to_string(),
        name: name.to_string(),
        enabled: true,
        call_price_limit: None,
        created_at: OffsetDateTime::now_utc(),
    };
    models.push(model.clone());
    pending.push(model);
    let position = models.len() - 1;
    index.insert(key, position);
    position
}

/// 该账号各逻辑模型最近 24 小时的调用次数（§16.3）。
async fn recent_traffic(state: &SharedState, account: &Account) -> Result<HashMap<String, i64>> {
    let since = now_unix() - TRAFFIC_WINDOW_SECS;
    Ok(state
        .store
        .recent_request_counts_by_account(&account.id, since)
        .await?
        .into_iter()
        .collect())
}

// ------------------------------------------------------------------ 校验

/// 手动输入与别名都要过的模型名校验，与拉取时的清洗规则一致（§16.1）。
fn validate_model_id(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("模型名不能为空");
    }
    if trimmed.chars().any(char::is_whitespace) {
        bail!("模型名不能包含空白字符");
    }
    if trimmed.len() > 256 {
        bail!("模型名不能超过 256 个字符");
    }
    Ok(trimmed.to_string())
}

/// 对外名的校验：允许清除（空串表示跟随上游真名）。
fn normalize_alias(upstream: &str, raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(upstream.to_string());
    }
    if trimmed.chars().any(char::is_whitespace) {
        bail!("对外名不能包含空白字符");
    }
    if trimmed.chars().count() > 100 {
        bail!("对外名不能超过 100 个字符");
    }
    Ok(trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_ids_reject_empty_whitespace_and_oversized_names() {
        assert!(validate_model_id(" gpt-4o ").is_ok());
        assert!(validate_model_id("").is_err());
        assert!(validate_model_id("  ").is_err());
        assert!(validate_model_id("a b").is_err());
        assert!(validate_model_id(&"x".repeat(257)).is_err());
    }

    #[test]
    fn clearing_an_alias_falls_back_to_the_upstream_name() {
        assert_eq!(normalize_alias("gpt-5.6-sol", "").unwrap(), "gpt-5.6-sol");
        assert_eq!(
            normalize_alias("gpt-5.6-sol", " gpt-5.6-sol-openai ").unwrap(),
            "gpt-5.6-sol-openai"
        );
    }

    #[test]
    fn parse_gemini_model_page_strips_prefix_and_reads_next_page_token() {
        let raw = serde_json::json!({
            "models": [
                {"name": "models/gemini-2.5-pro"},
                {"name": "models/gemini-2.5-flash"},
                {"name": "invalid name with spaces"}
            ],
            "nextPageToken": "tok_2"
        });
        let (names, token) =
            parse_gemini_model_page(raw.to_string().as_bytes()).expect("valid page");
        assert_eq!(names, vec!["gemini-2.5-pro", "gemini-2.5-flash"]);
        assert_eq!(token.as_deref(), Some("tok_2"));
    }

    #[tokio::test]
    async fn fetch_gemini_model_list_paginates_and_caps_pages() {
        use axum::{Router, extract::Query, routing::get};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 1) Normal 2-page pagination with deduplication
        let app = Router::new().route(
            "/v1beta/models",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                match params.get("pageToken").map(String::as_str) {
                    None => axum::Json(serde_json::json!({
                        "models": [{"name": "models/gemini-2.5-pro"}, {"name": "models/gemini-2.5-flash"}],
                        "nextPageToken": "page2"
                    })),
                    Some("page2") => axum::Json(serde_json::json!({
                        "models": [{"name": "models/gemini-2.5-flash"}, {"name": "models/gemini-3-pro-image"}]
                    })),
                    _ => axum::Json(serde_json::json!({"models": []})),
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        let models = fetch_gemini_model_list(&client, &format!("http://{addr}"), "test-key")
            .await
            .unwrap();
        assert_eq!(
            models,
            vec!["gemini-2.5-pro", "gemini-2.5-flash", "gemini-3-pro-image"]
        );
        server.abort();

        // 2) Infinite pagination server is capped at MAX_GEMINI_MODEL_PAGES and returns error
        //    instead of replacing the catalog with an incomplete slice.
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let loop_app = Router::new().route(
            "/v1beta/models",
            get(move || {
                let hits = Arc::clone(&hits_clone);
                async move {
                    let n = hits.fetch_add(1, Ordering::SeqCst) + 1;
                    axum::Json(serde_json::json!({
                        "models": [{"name": format!("models/gemini-page-{n}")}],
                        "nextPageToken": format!("next-{n}")
                    }))
                }
            }),
        );
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let server2 = tokio::spawn(async move { axum::serve(listener2, loop_app).await.unwrap() });
        let capped = fetch_gemini_model_list(&client, &format!("http://{addr2}"), "test-key")
            .await
            .unwrap_err();
        assert_eq!(hits.load(Ordering::SeqCst), MAX_GEMINI_MODEL_PAGES);
        assert!(matches!(capped, UpstreamError::BadResponse(_)), "{capped}");
        server2.abort();
    }

    #[tokio::test]
    async fn gemini_model_discovery_falls_back_to_openai_v1_models_when_adaptive() {
        use axum::{Router, http::HeaderMap, http::StatusCode, routing::get};

        // 1) `/v1beta/models` 返回 404，`/v1/models` 接受 Bearer 并返回模型列表
        let app_404 = Router::new()
            .route("/v1beta/models", get(|| async { StatusCode::NOT_FOUND }))
            .route(
                "/v1/models",
                get(|headers: HeaderMap| async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok());
                    if auth == Some("Bearer relay-key") {
                        (
                            StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "data": [{"id": "gemini-2.5-pro"}, {"id": "gemini-3-pro"}]
                            })),
                        )
                    } else {
                        (
                            StatusCode::UNAUTHORIZED,
                            axum::Json(serde_json::json!({"error": "missing bearer"})),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app_404).await.unwrap() });
        let client = reqwest::Client::new();
        let base = format!("http://{addr}");

        let fallback =
            fetch_models_with_fallback(&client, &base, Protocol::Gemini, true, "relay-key")
                .await
                .unwrap();
        assert_eq!(fallback, vec!["gemini-2.5-pro", "gemini-3-pro"]);

        // 关闭 adaptive_protocol 时不回退，直接返回 404。
        let strict =
            fetch_models_with_fallback(&client, &base, Protocol::Gemini, false, "relay-key")
                .await
                .unwrap_err();
        assert!(matches!(strict, UpstreamError::BadStatus(404)));
        server.abort();

        // 2) `/v1beta/models` 返回 401（拒绝 x-goog-api-key）或空列表时同样回退到 `/v1/models`
        for status_or_empty in [Some(StatusCode::UNAUTHORIZED), None] {
            let app = Router::new()
                .route(
                    "/v1beta/models",
                    get(move || async move {
                        match status_or_empty {
                            Some(code) => (code, axum::Json(serde_json::json!({"error": "no"}))),
                            None => (
                                StatusCode::OK,
                                axum::Json(serde_json::json!({"models": []})),
                            ),
                        }
                    }),
                )
                .route(
                    "/v1/models",
                    get(|| async {
                        axum::Json(serde_json::json!({"data": [{"id": "gemini-4-argon"}]}))
                    }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let names = fetch_models_with_fallback(
                &client,
                &format!("http://{addr}"),
                Protocol::Gemini,
                true,
                "relay-key",
            )
            .await
            .unwrap();
            assert_eq!(names, vec!["gemini-4-argon"]);
            srv.abort();
        }
    }

    #[test]
    fn transient_price_probe_error_distinguishes_4xx_from_429_5xx_and_transport() {
        assert!(!is_transient_price_probe_error(&anyhow::anyhow!(
            "上游模型列表请求失败: 上游返回状态码 404"
        )));
        assert!(!is_transient_price_probe_error(&anyhow::anyhow!(
            "探测定价接口失败: HTTP 404 Not Found"
        )));
        assert!(!is_transient_price_probe_error(&anyhow::anyhow!(
            "上游模型列表请求失败: 上游返回状态码 401"
        )));
        assert!(is_transient_price_probe_error(&anyhow::anyhow!(
            "上游模型列表请求失败: 上游返回状态码 429"
        )));
        assert!(is_transient_price_probe_error(&anyhow::anyhow!(
            "上游模型列表请求失败: 上游返回状态码 503"
        )));
        assert!(is_transient_price_probe_error(&anyhow::anyhow!(
            "上游模型列表请求失败: HTTP 502 Bad Gateway"
        )));
        assert!(is_transient_price_probe_error(&anyhow::anyhow!(
            "上游模型列表请求失败: operation timed out"
        )));
        assert!(is_transient_price_probe_error(&anyhow::anyhow!(
            "上游连接失败"
        )));
        let dns_err: anyhow::Error = anyhow::Error::new(
            crate::security::url_guard::UrlGuardError::ResolutionFailed {
                host: "example.invalid".into(),
                source: std::io::Error::other("temporary dns failure"),
            },
        )
        .context("探测定价接口失败");
        assert!(is_transient_price_probe_error(&dns_err));
        let blocked_err: anyhow::Error =
            anyhow::Error::new(crate::security::url_guard::UrlGuardError::BlockedAddress(
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            ));
        assert!(!is_transient_price_probe_error(&blocked_err));
    }
}
