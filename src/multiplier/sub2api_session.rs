//! Sub2API 站点级登录会话凭据管理与自动续期。
//!
//! 针对开启了 `model_plaza_require_auth: true` 的 Sub2API 上游站点：
//! `/api/v1/model-plaza` 拒绝匿名访问与 `sk-...` API Key，仅接受用户登录态 JWT
//! （或部分新版支持的 `uak_...` 个人静态密钥）。
//!
//! 本模块维护：
//! 1. 按归一化站点地址分片的异步互斥锁 [`SiteLocks`]，保证同一站点多个账号并发同步时
//!    绝不对同一个 `refresh_token` 发起并发 `/api/v1/auth/refresh`（避免触发上游轮换复用吊销）；
//! 2. 缓存 `access_token` 并在临近过期（提前 60 秒）或遇 401 时调用 `POST /api/v1/auth/refresh`；
//! 3. 刷新后立即经主密钥密封并以 `generation` CAS 原子回写数据库，确保轮换出的新
//!    `refresh_token` 绝不丢失，也不会覆盖管理员期间手动更新的新凭据。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use zeroize::Zeroizing;

use crate::app::SharedState;
use crate::multiplier::probe::{
    self, MAX_BODY, PROBE_TIMEOUT, PricingCatalog, Sub2ApiPlazaHint, Sub2ApiPlazaProbeStats,
    is_auth_error, is_not_found_error, read_json_body_capped, site_endpoint_url,
};
use crate::security::url_guard;
use crate::storage::config::{
    Sub2ApiSiteRecord, Sub2ApiSiteSummary, canonical_sub2api_site_key, normalize_sub2api_site,
};
use crate::storage::now_unix;
use crate::upstream::UpstreamClient;

/// 提前刷新缓冲期（秒）：距离 `access_expires_at` 不足此时间即主动续期。
const EXPIRY_SKEW_SECS: i64 = 60;
/// 存入 `last_error` 的最大长度，避免异常响应体撑大数据库。
const MAX_ERROR_LEN: usize = 300;
/// 轮换后持久化首次失败时的短暂重试等待（毫秒）。
const PERSIST_RETRY_DELAY_MS: u64 = 50;

/// 上游已轮换但尚未成功落库的令牌暂存条目（内存清零保护）。
#[derive(Clone)]
struct PendingRotation {
    generation: i64,
    refresh_token: Zeroizing<String>,
    access_token: Zeroizing<String>,
    expires_at: Option<i64>,
    refreshed_at: i64,
}

/// 按站点规范化键分片的异步互斥锁与待提交轮换缓存，序列化同一站点的 `/api/v1/auth/refresh` 调用。
#[derive(Default)]
pub struct SiteLocks {
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pending: Mutex<HashMap<String, PendingRotation>>,
}

impl SiteLocks {
    pub fn lock_for(&self, site_key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let key = canonical_sub2api_site_key(site_key);
        let mut guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// 仅当没有其他在途或排队请求持有该锁 `Arc` 时才移除条目，避免重新保存后产生双锁并发。
    pub fn remove(&self, site_key: &str) {
        let key = canonical_sub2api_site_key(site_key);
        let mut guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lock) = guard.get(&key)
            && Arc::strong_count(lock) == 1
        {
            guard.remove(&key);
        }
    }

    fn set_pending(&self, site_key: &str, pending: PendingRotation) {
        let key = canonical_sub2api_site_key(site_key);
        let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(key, pending);
    }

    fn get_pending(&self, site_key: &str) -> Option<PendingRotation> {
        let key = canonical_sub2api_site_key(site_key);
        let guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(&key).cloned()
    }

    /// 仅移除代次严格小于 `min_valid_generation` 的旧待提交轮换，绝不误清提交后新产生的轮换结果。
    pub fn clear_pending_before(&self, site_key: &str, min_valid_generation: i64) {
        let key = canonical_sub2api_site_key(site_key);
        let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(&key)
            .is_some_and(|pending| pending.generation < min_valid_generation)
        {
            guard.remove(&key);
        }
    }

    /// 仅移除代次不高于 `max_stale_generation` 的旧待提交轮换（用于删除与备份恢复）。
    pub fn clear_pending_up_to(&self, site_key: &str, max_stale_generation: i64) {
        let key = canonical_sub2api_site_key(site_key);
        let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(&key)
            .is_some_and(|pending| pending.generation <= max_stale_generation)
        {
            guard.remove(&key);
        }
    }

    /// 仅移除代次不高于 `max_stale_generation` 的全部站点旧待提交轮换（备份恢复使用）。
    pub fn clear_all_pending_up_to(&self, max_stale_generation: i64) {
        let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, pending| pending.generation > max_stale_generation);
    }
}

/// 校验 Sub2API 站点会话凭据传输安全性：
/// - `https://` 始终允许；
/// - `http://` 仅允许 `localhost` 或回环/私有/链路本地字面量 IP，且发送阶段要求显式开启 `allow_private`；
/// - 公网 `http://` 一律拒绝，防止明文传输 `refresh_token` / `access_token` / `uak_`。
pub fn validate_site_transport(url: &reqwest::Url, allow_private: Option<bool>) -> Result<()> {
    match url.scheme() {
        "https" => Ok(()),
        "http" => {
            if !crate::downstream::is_loopback_or_private_host(url) {
                bail!(
                    "拒绝通过公网 HTTP 传输 Sub2API 站点登录凭据，请改用 HTTPS（仅回环/私有内网地址允许 HTTP）"
                );
            }
            if allow_private == Some(false) {
                bail!(
                    "HTTP 内网 Sub2API 站点会话必须显式开启「允许内网访问」（allow_private_network）"
                );
            }
            Ok(())
        }
        other => bail!("Sub2API 站点地址协议不受支持：{other}（仅允许 https 或内网 http）"),
    }
}

/// 清理管理员从浏览器 DevTools 复制令牌时可能附带的空白、成对引号或 `Bearer ` 前缀。
pub fn sanitize_pasted_token(raw: &str) -> String {
    let mut s = raw.trim();
    if let Some(rest) = s
        .strip_prefix("Bearer ")
        .or_else(|| s.strip_prefix("bearer "))
    {
        s = rest.trim();
    }
    if (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
    {
        s = &s[1..s.len() - 1];
    }
    s.trim().to_string()
}

/// 个人静态接口密钥（部分新版 Sub2API 的 `uak_`）：直接作为 Bearer 发送，无需走 `/auth/refresh`。
fn is_static_personal_key(token: &str) -> bool {
    token.starts_with("uak_")
}

/// 解析 JWT payload 中的 `exp`（Unix 秒）。仅用于估算本地缓存过期时间，不作签名验证。
pub fn decode_jwt_exp(token: &str) -> Option<i64> {
    let mut parts = token.split('.');
    let _header = parts.next()?;
    let payload_b64 = parts.next()?;
    let _sig = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64.as_bytes())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64.as_bytes()))
        .ok()?;
    let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    value
        .get("exp")
        .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        .filter(|&exp| exp > 0)
}

#[derive(Debug, Clone)]
struct ResolvedBearer {
    site_base_url: String,
    token: String,
    generation: i64,
    can_refresh: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct RefreshedSession {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: Option<i64>,
}

/// 调用 `POST {site_base_url}/api/v1/auth/refresh` 换取新的 `access_token`（及轮换后的 `refresh_token`）。
pub(crate) async fn refresh_session_token(
    client: &UpstreamClient,
    site_base_url: &str,
    refresh_token: &str,
    allow_private: bool,
) -> Result<RefreshedSession> {
    let url = site_endpoint_url(site_base_url, "api/v1/auth/refresh")?;
    validate_site_transport(&url, Some(allow_private))?;
    url_guard::assert_resolvable(&url, allow_private).await?;
    let endpoint = url.to_string();

    let response = client
        .http_for(allow_private)
        .post(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .json(&serde_json::json!({ "refresh_token": refresh_token }))
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .map_err(|error| anyhow::anyhow!("{}", crate::security::redact::text(&error.to_string())))
        .context("Sub2API 刷新接口请求失败")?;

    let body = read_json_body_capped(&endpoint, response, MAX_BODY)
        .await
        .context("Sub2API /api/v1/auth/refresh 拒绝刷新")?;

    parse_refresh_response(&body, now_unix())
}

pub(crate) fn parse_refresh_response(body: &[u8], now: i64) -> Result<RefreshedSession> {
    let value: serde_json::Value =
        serde_json::from_slice(body).context("Sub2API /api/v1/auth/refresh 响应不是合法 JSON")?;

    // Sub2API 标准包壳 `{code: 0, message: "success", data: {...}}`：非 0 视为业务失败。
    if let Some(code) = value.get("code") {
        let is_ok = code.as_i64() == Some(0) || code.as_str() == Some("0");
        if !is_ok {
            let msg = value
                .get("message")
                .or_else(|| value.get("error"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("上游拒绝刷新令牌");
            bail!("Sub2API 刷新接口返回业务错误：{msg}");
        }
    }

    let container = value
        .get("data")
        .filter(|d| d.is_object())
        .unwrap_or(&value);
    let access_token = container
        .get("access_token")
        .or_else(|| container.get("token"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("Sub2API /api/v1/auth/refresh 响应缺少 access_token"))?
        .to_string();

    let refresh_token = container
        .get("refresh_token")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let expires_in = container
        .get("expires_in")
        .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        .filter(|&secs| secs > 0);
    let expires_at = expires_in
        .map(|secs| now.saturating_add(secs))
        .or_else(|| decode_jwt_exp(&access_token));

    Ok(RefreshedSession {
        access_token,
        refresh_token,
        expires_at,
    })
}

fn open_cached_access_token(
    state: &SharedState,
    record: &Sub2ApiSiteRecord,
    now: i64,
    failed_token: Option<&str>,
) -> Option<String> {
    let sealed = record.sealed_access_token.as_deref()?;
    if sealed.is_empty() {
        return None;
    }
    if let Some(exp) = record.access_expires_at
        && exp <= now.saturating_add(EXPIRY_SKEW_SECS)
    {
        return None;
    }
    let plain = state.cipher.open(sealed).ok()?;
    let token = String::from_utf8_lossy(&plain).trim().to_string();
    if token.is_empty() || failed_token.is_some_and(|failed| failed == token) {
        return None;
    }
    Some(token)
}

fn truncate_error(err: &anyhow::Error, secrets: &[&str]) -> String {
    let mut sanitized = format!("{err:#}");
    for secret in secrets {
        let trimmed = secret.trim();
        if !trimmed.is_empty() {
            sanitized = sanitized.replace(trimmed, "[REDACTED]");
        }
    }
    let redacted = crate::security::redact::text(&sanitized);
    if redacted.chars().count() <= MAX_ERROR_LEN {
        redacted
    } else {
        let mut out: String = redacted.chars().take(MAX_ERROR_LEN).collect();
        out.push('…');
        out
    }
}

async fn mark_session_ok(state: &SharedState, bearer: &ResolvedBearer) {
    if bearer.can_refresh {
        let _ = state
            .store
            .record_sub2api_site_error_cas(&bearer.site_base_url, bearer.generation, None)
            .await;
    } else {
        let _ = state
            .store
            .record_sub2api_site_verified_cas(&bearer.site_base_url, bearer.generation, now_unix())
            .await;
    }
}

/// 尝试将待提交轮换加密并按 `generation` CAS 落库（失败短暂重试一次）。
/// - `Ok(true)`：落库成功，已清除 `pending`；
/// - `Ok(false)`：CAS 命中 0 行（管理员期间已覆盖/删除/恢复），已清除 `pending`；
/// - `Err(err)`：加密或数据库写入失败，**保留 `pending`** 以防后续复用已消费旧令牌。
async fn persist_pending_rotation(
    state: &SharedState,
    site_base_url: &str,
    pending: &PendingRotation,
) -> Result<bool> {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..2 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(PERSIST_RETRY_DELAY_MS)).await;
        }
        let sealed_rt = match state
            .cipher
            .seal(pending.refresh_token.as_bytes())
            .context("加密轮换后的 refresh_token 失败")
        {
            Ok(bytes) => bytes,
            Err(err) => {
                last_err = Some(err);
                continue;
            }
        };
        let sealed_at = match state
            .cipher
            .seal(pending.access_token.as_bytes())
            .context("加密刷新后的 access_token 失败")
        {
            Ok(bytes) => bytes,
            Err(err) => {
                last_err = Some(err);
                continue;
            }
        };
        match state
            .store
            .update_sub2api_site_tokens_cas(
                site_base_url,
                pending.generation,
                &sealed_rt,
                &sealed_at,
                pending.expires_at,
                pending.refreshed_at,
            )
            .await
        {
            Ok(updated) => {
                state
                    .runtime
                    .sub2api_sessions
                    .clear_pending_up_to(site_base_url, pending.generation);
                return Ok(updated);
            }
            Err(db_err) => {
                last_err = Some(db_err.context("保存续期后的 Sub2API 站点会话令牌失败"));
            }
        }
    }
    let err = last_err.unwrap_or_else(|| anyhow::anyhow!("保存续期后的 Sub2API 站点会话令牌失败"));
    tracing::error!(
        base_url = %site_base_url,
        generation = pending.generation,
        error = %err,
        "持久化轮换后的 Sub2API 站点会话令牌失败，已保留待提交结果避免重复消费旧令牌"
    );
    Err(err)
}

/// 仅按规范键做精确查询（不做主域回退与别名扫描）。
async fn find_exact_sub2api_site(
    state: &SharedState,
    raw_key: &str,
) -> Result<Option<Sub2ApiSiteRecord>> {
    let canonical_target = canonical_sub2api_site_key(raw_key);
    state.store.sub2api_site(&canonical_target).await
}

/// 按优先级匹配账号对应的 Sub2API 站点会话（调用方传入已规范化的 `site_key`）：
///
/// 1. 精确匹配 `sub2api_sites.base_url`；
/// 2. 子域回退匹配已保存的主域站点（如 `https://api.example.com` → `https://example.com`）；
/// 3. 别名匹配：扫描已保存站点的 `alias_urls`（如 `https://edge.example.top` → `https://panel.example.cc`）。
///
/// 安全边界：无论通过哪种方式命中，会话令牌只发送到管理员显式配置的 `record.base_url`。
async fn find_matching_sub2api_site(
    state: &SharedState,
    site_key: &str,
) -> Result<Option<Sub2ApiSiteRecord>> {
    let canonical_target = canonical_sub2api_site_key(site_key);
    if let Some(exact) = state.store.sub2api_site(&canonical_target).await? {
        return Ok(Some(exact));
    }
    let apex_key = probe::derive_apex_origin(&canonical_target).map(|o| normalize_sub2api_site(&o));
    if let Some(ref apex) = apex_key
        && let Some(by_apex) = state.store.sub2api_site(apex).await?
    {
        return Ok(Some(by_apex));
    }
    let records = state.store.list_sub2api_site_records().await?;
    for rec in records {
        let matched = rec.alias_urls.iter().any(|alias| {
            alias == &canonical_target || apex_key.as_deref().is_some_and(|apex| alias == apex)
        });
        if matched {
            return Ok(Some(rec));
        }
    }
    Ok(None)
}

/// 目录拉取前只解析实际面板地址，沿用会话的精确匹配、主域与别名规则。
/// 不解密令牌，不执行网络请求，也不触发会话续期。
pub(crate) async fn matching_plaza_site(
    state: &SharedState,
    raw_url: &str,
) -> Result<Option<String>> {
    let key = normalize_sub2api_site(raw_url);
    Ok(find_matching_sub2api_site(state, &key)
        .await?
        .map(|r| r.base_url))
}

/// 为已选定的 Sub2API 站点解析 Bearer 令牌。只读该站点，不能在等待或续期中改投其他面板。
///
/// - 未配置该站点凭据时返回 `Ok(None)`；
/// - `failed_token` 非空表示该令牌刚遭遇 401，要求绕过同一缓存令牌执行续期；
/// - 多协程并发续期同一站点时会串行进入站内锁并在锁内复检，避免重复消费轮换型 `refresh_token`。
async fn resolve_plaza_bearer(
    state: &SharedState,
    site_key: &str,
    allow_private: bool,
    failed_token: Option<&str>,
) -> Result<Option<ResolvedBearer>> {
    let Some(record) = find_exact_sub2api_site(state, site_key).await? else {
        return Ok(None);
    };
    let rt_plain = state
        .cipher
        .open(&record.sealed_refresh_token)
        .context("解密 Sub2API 站点会话令牌失败")?;
    let rt = String::from_utf8_lossy(&rt_plain).trim().to_string();
    if rt.is_empty() {
        return Ok(None);
    }
    if is_static_personal_key(&rt) {
        return Ok(Some(ResolvedBearer {
            site_base_url: record.base_url,
            token: rt,
            generation: record.generation,
            can_refresh: false,
        }));
    }

    // 若存在同代待提交轮换结果，先进入站内锁完成落库重试，严禁绕过待提交结果直接使用旧缓存。
    let has_same_gen_pending = state
        .runtime
        .sub2api_sessions
        .get_pending(&record.base_url)
        .is_some_and(|p| p.generation == record.generation);

    let now = now_unix();
    if !has_same_gen_pending
        && let Some(cached) = open_cached_access_token(state, &record, now, failed_token)
    {
        return Ok(Some(ResolvedBearer {
            site_base_url: record.base_url,
            token: cached,
            generation: record.generation,
            can_refresh: true,
        }));
    }

    // 序列化同一站点的 `/api/v1/auth/refresh`，防止轮换型 refresh_token 被并发复用。
    let site_lock = state.runtime.sub2api_sessions.lock_for(&record.base_url);
    let _guard = site_lock.lock().await;

    // 拿锁后二次核对：如果前一个持锁协程已经刷新成功或管理员已变更配置，按最新记录决定。
    let Some(latest) = state.store.sub2api_site(&record.base_url).await? else {
        state
            .runtime
            .sub2api_sessions
            .clear_pending_up_to(&record.base_url, record.generation);
        return Ok(None);
    };
    let latest_rt_plain = state
        .cipher
        .open(&latest.sealed_refresh_token)
        .context("解密 Sub2API 站点会话令牌失败")?;
    let latest_rt = String::from_utf8_lossy(&latest_rt_plain).trim().to_string();
    if latest_rt.is_empty() {
        return Ok(None);
    }
    if is_static_personal_key(&latest_rt) {
        state
            .runtime
            .sub2api_sessions
            .clear_pending_up_to(&latest.base_url, latest.generation);
        return Ok(Some(ResolvedBearer {
            site_base_url: latest.base_url,
            token: latest_rt,
            generation: latest.generation,
            can_refresh: false,
        }));
    }

    let mut refresh_rt = Zeroizing::new(latest_rt);
    if let Some(pending) = state.runtime.sub2api_sessions.get_pending(&latest.base_url) {
        if pending.generation != latest.generation {
            state
                .runtime
                .sub2api_sessions
                .clear_pending_up_to(&latest.base_url, pending.generation);
        } else {
            let committed = persist_pending_rotation(state, &latest.base_url, &pending).await?;
            if !committed {
                bail!("Sub2API 站点凭据已在续期期间被修改或删除，请重试");
            }
            let now = now_unix();
            let not_expired = pending
                .expires_at
                .is_none_or(|exp| exp > now.saturating_add(EXPIRY_SKEW_SECS));
            let not_failed = failed_token.is_none_or(|f| f != pending.access_token.as_str());
            if !pending.access_token.is_empty() && not_expired && not_failed {
                return Ok(Some(ResolvedBearer {
                    site_base_url: latest.base_url,
                    token: pending.access_token.to_string(),
                    generation: latest.generation,
                    can_refresh: true,
                }));
            }
            // 若待提交的 access_token 已过期或同样返回 401，使用其较新的 refresh_token 继续续期。
            refresh_rt = pending.refresh_token;
        }
    }

    let now = now_unix();
    if let Some(cached) = open_cached_access_token(state, &latest, now, failed_token) {
        return Ok(Some(ResolvedBearer {
            site_base_url: latest.base_url,
            token: cached,
            generation: latest.generation,
            can_refresh: true,
        }));
    }

    match refresh_session_token(
        &state.upstream,
        &latest.base_url,
        &refresh_rt,
        allow_private,
    )
    .await
    {
        Ok(refreshed) => {
            let next_rt = refreshed
                .refresh_token
                .as_deref()
                .unwrap_or(refresh_rt.as_str());
            let pending = PendingRotation {
                generation: latest.generation,
                refresh_token: Zeroizing::new(next_rt.to_string()),
                access_token: Zeroizing::new(refreshed.access_token.clone()),
                expires_at: refreshed.expires_at,
                refreshed_at: now_unix(),
            };
            // 先暂存轮换结果再尝试密封落库，保证即使加密或写库失败也不丢失新令牌。
            state
                .runtime
                .sub2api_sessions
                .set_pending(&latest.base_url, pending.clone());
            let committed = persist_pending_rotation(state, &latest.base_url, &pending).await?;
            if !committed {
                bail!("Sub2API 站点凭据已在续期期间被修改或删除，已丢弃过期续期结果");
            }
            Ok(Some(ResolvedBearer {
                site_base_url: latest.base_url,
                token: refreshed.access_token,
                generation: latest.generation,
                can_refresh: true,
            }))
        }
        Err(err) => {
            let summary = truncate_error(&err, &[refresh_rt.as_str()]);
            let _ = state
                .store
                .record_sub2api_site_error_cas(&latest.base_url, latest.generation, Some(&summary))
                .await;
            Err(err).context(
                "Sub2API 站点会话自动续期失败（请检查「设置 → 站点凭据」中保存的 refresh_token 是否已过期或被登出）",
            )
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SiteSessionBearer {
    pub site_base_url: String,
    pub token: String,
    pub generation: i64,
    pub can_refresh: bool,
}

/// 为余额采集等非模型广场场景复用站点会话解析、轮换暂存（`PendingRotation`）、
/// 密封落库与 `generation` CAS 重试路径。
///
/// - `allow_refresh == false`（无人值守后台刷新）：仅复用未过期的缓存 `access_token` 或静态
///   `uak_` 密钥，绝不触发 `refresh_token` 轮换（避免干扰前台业务或消耗单次轮换令牌）；
/// - `allow_refresh == true`（显式手动刷新）：走共享 `resolve_plaza_bearer` 路径并支持传入
///   `failed_token` 在遭遇 401 后单次续期；
/// - 安全边界：调用前与返回前均执行传输安全校验（公网拒绝明文 HTTP，内网 HTTP 需显式开启
///   `allow_private`），且返回的 `site_base_url` 始终是管理员显式配置的站点根地址。
pub(crate) async fn resolve_site_session_bearer(
    state: &SharedState,
    raw_base_url: &str,
    allow_private: bool,
    allow_refresh: bool,
    failed_token: Option<&str>,
) -> Result<Option<SiteSessionBearer>> {
    // 1. 优先对保留挂载前缀的规范键（如 `/proxy/v1`）做精确匹配；
    // 2. 再对剥离末尾 `/v1` 后的规范键（如 `/proxy`）做精确匹配；
    // 3. 只有两次精确查找均未命中时，才回退到主域与别名匹配。
    let canonical = canonical_sub2api_site_key(raw_base_url);
    let normalized = normalize_sub2api_site(raw_base_url);
    let record = if let Some(rec) = find_exact_sub2api_site(state, &canonical).await? {
        rec
    } else if normalized != canonical
        && let Some(rec) = find_exact_sub2api_site(state, &normalized).await?
    {
        rec
    } else if let Some(rec) = find_matching_sub2api_site(state, &canonical).await? {
        rec
    } else {
        return Ok(None);
    };
    let site_url = reqwest::Url::parse(&record.base_url)?;
    validate_site_transport(&site_url, Some(allow_private))?;

    if !allow_refresh {
        let rt_plain = state
            .cipher
            .open(&record.sealed_refresh_token)
            .context("解密 Sub2API 站点会话令牌失败")?;
        let rt = String::from_utf8_lossy(&rt_plain).trim().to_string();
        if rt.is_empty() {
            return Ok(None);
        }
        if is_static_personal_key(&rt) {
            return Ok(Some(SiteSessionBearer {
                site_base_url: record.base_url,
                token: rt,
                generation: record.generation,
                can_refresh: false,
            }));
        }
        let has_same_gen_pending = state
            .runtime
            .sub2api_sessions
            .get_pending(&record.base_url)
            .is_some_and(|p| p.generation == record.generation);
        if has_same_gen_pending {
            return Ok(None);
        }
        let now = now_unix();
        return Ok(
            open_cached_access_token(state, &record, now, failed_token).map(|cached| {
                SiteSessionBearer {
                    site_base_url: record.base_url,
                    token: cached,
                    generation: record.generation,
                    can_refresh: false,
                }
            }),
        );
    }

    let Some(resolved) =
        resolve_plaza_bearer(state, &record.base_url, allow_private, failed_token).await?
    else {
        return Ok(None);
    };
    let resolved_url = reqwest::Url::parse(&resolved.site_base_url)?;
    validate_site_transport(&resolved_url, Some(allow_private))?;
    Ok(Some(SiteSessionBearer {
        site_base_url: resolved.site_base_url,
        token: resolved.token,
        generation: resolved.generation,
        can_refresh: resolved.can_refresh,
    }))
}

/// 若该站点配置了 Sub2API 会话凭据，使用会话 JWT（含 401 自动续期重试）拉取 `/api/v1/model-plaza`；
/// 若站方关闭了模型广场（返回 404/405），自动回退拉取 `/api/v1/usage`
/// 从已结算账单流水反推各模型四维基础单价。
///
/// 返回 `Ok(None)` 表示站点未配置会话凭据，调用方应走原有的公开/API Key 探测路径。
pub(crate) async fn fetch_plaza_with_site_session(
    state: &SharedState,
    raw_base_url: &str,
    hint: &Sub2ApiPlazaHint<'_>,
    allow_private: bool,
    permit: &super::refresh::ProbePermit,
) -> Result<Option<PricingCatalog>> {
    let Some(site_key) = matching_plaza_site(state, raw_base_url).await? else {
        return Ok(None);
    };
    if !permit.covers(&site_key) {
        bail!("排队期间站点关联已改变，取消本次面板请求");
    }
    let Some(first) = resolve_plaza_bearer(state, &site_key, allow_private, None).await? else {
        return Ok(None);
    };

    async fn fetch_plaza_or_usage(
        state: &SharedState,
        bearer: &ResolvedBearer,
        hint: &Sub2ApiPlazaHint<'_>,
        allow_private: bool,
    ) -> Result<PricingCatalog> {
        match probe::sub2api_plaza_call_prices_with_bearer(
            &state.upstream,
            &bearer.site_base_url,
            &bearer.token,
            hint,
            allow_private,
        )
        .await
        {
            Ok(catalog) => Ok(catalog),
            Err(err) if is_not_found_error(&err) => {
                let (catalog, _) = probe::sub2api_usage_prices_with_bearer(
                    &state.upstream,
                    &bearer.site_base_url,
                    &bearer.token,
                    hint,
                    allow_private,
                )
                .await?;
                Ok(catalog)
            }
            Err(err) => Err(err),
        }
    }

    match fetch_plaza_or_usage(state, &first, hint, allow_private).await {
        Ok(catalog) => {
            mark_session_ok(state, &first).await;
            Ok(Some(catalog))
        }
        Err(err) if is_auth_error(&err) && first.can_refresh => {
            let Some(refreshed) = resolve_plaza_bearer(
                state,
                &first.site_base_url,
                allow_private,
                Some(&first.token),
            )
            .await?
            else {
                return Err(err);
            };
            match fetch_plaza_or_usage(state, &refreshed, hint, allow_private).await {
                Ok(catalog) => {
                    mark_session_ok(state, &refreshed).await;
                    Ok(Some(catalog))
                }
                Err(retry_err) => {
                    let summary = truncate_error(&retry_err, &[&refreshed.token]);
                    let _ = state
                        .store
                        .record_sub2api_site_error_cas(
                            &refreshed.site_base_url,
                            refreshed.generation,
                            Some(&summary),
                        )
                        .await;
                    Err(retry_err)
                }
            }
        }
        Err(err) => {
            if is_auth_error(&err) {
                let summary = truncate_error(&err, &[&first.token]);
                let _ = state
                    .store
                    .record_sub2api_site_error_cas(
                        &first.site_base_url,
                        first.generation,
                        Some(&summary),
                    )
                    .await;
            }
            Err(err)
        }
    }
}

/// 管理台「测试连接」：验证已保存的 Sub2API 站点会话凭据（必要时立即续期）并试拉一次模型广场；
/// 若站方未开启模型广场（HTTP 404/405），自动回退验证 `/api/v1/usage` 账单反推，并自动发现 `custom_endpoints` 别名域名。
/// 调用方传入的 `site_key` 应为已定位的 `sub2api_sites.base_url` 规范键（避免对 `/proxy/v1/v1` 等二次剥离）。
pub async fn test_site_session(
    state: &SharedState,
    site_key: &str,
    allow_private: bool,
) -> Result<(Sub2ApiSiteSummary, Sub2ApiPlazaProbeStats)> {
    let key = canonical_sub2api_site_key(site_key);
    let Some(first) = resolve_plaza_bearer(state, &key, allow_private, None).await? else {
        bail!("未找到该站点的 Sub2API 会话凭据，请先保存后再测试");
    };

    async fn probe_stats_or_usage(
        state: &SharedState,
        bearer: &ResolvedBearer,
        allow_private: bool,
    ) -> Result<Sub2ApiPlazaProbeStats> {
        match probe::sub2api_plaza_stats_with_bearer(
            &state.upstream,
            &bearer.site_base_url,
            &bearer.token,
            allow_private,
        )
        .await
        {
            Ok(stats) => Ok(stats),
            Err(err) if is_not_found_error(&err) => {
                let empty_hint = Sub2ApiPlazaHint {
                    rate_hint: None,
                    group_id: None,
                    group_name: None,
                    account_name: None,
                    account_models: &[],
                };
                let (_catalog, model_count) = probe::sub2api_usage_prices_with_bearer(
                    &state.upstream,
                    &bearer.site_base_url,
                    &bearer.token,
                    &empty_hint,
                    allow_private,
                )
                .await?;
                Ok(Sub2ApiPlazaProbeStats {
                    groups: 0,
                    models: model_count,
                    per_call_models: 0,
                    source: "usage_fallback",
                })
            }
            Err(err) => Err(err),
        }
    }

    let (verified, stats) = match probe_stats_or_usage(state, &first, allow_private).await {
        Ok(stats) => {
            mark_session_ok(state, &first).await;
            (first, stats)
        }
        Err(err) if is_auth_error(&err) && first.can_refresh => {
            let Some(refreshed) = resolve_plaza_bearer(
                state,
                &first.site_base_url,
                allow_private,
                Some(&first.token),
            )
            .await?
            else {
                return Err(err);
            };
            match probe_stats_or_usage(state, &refreshed, allow_private).await {
                Ok(stats) => {
                    mark_session_ok(state, &refreshed).await;
                    (refreshed, stats)
                }
                Err(retry_err) => {
                    let summary = truncate_error(&retry_err, &[&refreshed.token]);
                    let _ = state
                        .store
                        .record_sub2api_site_error_cas(
                            &refreshed.site_base_url,
                            refreshed.generation,
                            Some(&summary),
                        )
                        .await;
                    return Err(retry_err);
                }
            }
        }
        Err(err) => {
            let summary = truncate_error(&err, &[&first.token]);
            let _ = state
                .store
                .record_sub2api_site_error_cas(
                    &first.site_base_url,
                    first.generation,
                    Some(&summary),
                )
                .await;
            return Err(err);
        }
    };

    // 尽力自动发现站点的 `custom_endpoints` / `api_base_url` 别名（例如面板域 -> 独立推理域）。
    let discovered_aliases = probe::fetch_sub2api_public_aliases(
        &state.upstream,
        &verified.site_base_url,
        allow_private,
    )
    .await;
    if !discovered_aliases.is_empty() {
        let _ = state
            .store
            .merge_sub2api_site_aliases_cas(
                &verified.site_base_url,
                verified.generation,
                &discovered_aliases,
            )
            .await;
    }

    let rec = state
        .store
        .sub2api_site(&verified.site_base_url)
        .await?
        .ok_or_else(|| anyhow::anyhow!("该站点会话凭据已被删除"))?;
    if rec.generation != verified.generation {
        bail!("测试期间站点凭据已被修改，请重新测试");
    }
    let summary = Sub2ApiSiteSummary {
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
    };

    Ok((summary, stats))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_pasted_token_strips_quotes_spaces_and_bearer_prefix() {
        assert_eq!(sanitize_pasted_token("  \"rt_abc123\"  "), "rt_abc123");
        assert_eq!(sanitize_pasted_token("'rt_abc123'"), "rt_abc123");
        assert_eq!(
            sanitize_pasted_token("Bearer eyJhbGciOi.e30.sig"),
            "eyJhbGciOi.e30.sig"
        );
        assert_eq!(
            sanitize_pasted_token("uak_personal_key"),
            "uak_personal_key"
        );
    }

    #[test]
    fn decode_jwt_exp_extracts_unix_timestamp() {
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"sub":"42","exp":1800000000}"#);
        let jwt = format!("eyJhbGciOiJIUzI1NiJ9.{payload}.signature");
        assert_eq!(decode_jwt_exp(&jwt), Some(1800000000));
        assert_eq!(decode_jwt_exp("not-a-jwt"), None);
    }

    #[test]
    fn parse_refresh_response_handles_sub2api_envelope_and_errors() {
        let ok_body = br#"{"code":0,"message":"success","data":{"access_token":"at_new","refresh_token":"rt_new","expires_in":3600}}"#;
        let parsed = parse_refresh_response(ok_body, 1_700_000_000).unwrap();
        assert_eq!(parsed.access_token, "at_new");
        assert_eq!(parsed.refresh_token.as_deref(), Some("rt_new"));
        assert_eq!(parsed.expires_at, Some(1_700_003_600));

        let err_body =
            br#"{"code":"REFRESH_TOKEN_REUSE","message":"refresh token has already been used"}"#;
        let err = parse_refresh_response(err_body, 1_700_000_000)
            .unwrap_err()
            .to_string();
        assert!(err.contains("refresh token has already been used"), "{err}");
    }

    #[test]
    fn validate_site_transport_blocks_public_http_and_allows_https_or_private_http() {
        let https_pub = reqwest::Url::parse("https://sub2api.example.com").unwrap();
        assert!(validate_site_transport(&https_pub, None).is_ok());
        assert!(validate_site_transport(&https_pub, Some(false)).is_ok());

        let http_pub = reqwest::Url::parse("http://sub2api.example.com").unwrap();
        assert!(validate_site_transport(&http_pub, None).is_err());
        assert!(validate_site_transport(&http_pub, Some(true)).is_err());

        let http_local = reqwest::Url::parse("http://127.0.0.1:8080").unwrap();
        assert!(validate_site_transport(&http_local, None).is_ok());
        assert!(validate_site_transport(&http_local, Some(true)).is_ok());
        assert!(validate_site_transport(&http_local, Some(false)).is_err());
    }

    #[test]
    fn site_locks_remove_keeps_lock_while_referenced() {
        let locks = SiteLocks::default();
        let first = locks.lock_for("https://example.com/Proxy");
        // 有活跃引用时 remove 不应移除映射，保证重新获取仍是同一把锁。
        locks.remove("https://example.com/Proxy");
        let second = locks.lock_for("https://example.com/Proxy");
        assert!(Arc::ptr_eq(&first, &second));
        drop(first);
        drop(second);
        // 所有引用释放后允许清理。
        locks.remove("https://example.com/Proxy");
        assert!(locks.locks.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn pending_rotation_is_committed_before_reusing_old_refresh_token() {
        let dir = tempfile::tempdir().unwrap();
        let settings = crate::app::Settings::default();
        let state = crate::app::AppState::bootstrap(dir.path(), settings)
            .await
            .unwrap();

        let site = "https://sub2api.example.com/Proxy";
        let sealed_old = state.cipher.seal(b"rt_old_consumed").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(site, &sealed_old, None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let generation = state
            .store
            .sub2api_site(site)
            .await
            .unwrap()
            .unwrap()
            .generation;

        // 模拟：上游已返回轮换后的 rt_new / at_new，先暂存于 pending。
        let now = now_unix();
        state.runtime.sub2api_sessions.set_pending(
            site,
            PendingRotation {
                generation,
                refresh_token: Zeroizing::new("rt_new_rotated".to_string()),
                access_token: Zeroizing::new("at_new_valid".to_string()),
                expires_at: Some(now + 3600),
                refreshed_at: now,
            },
        );

        // 下一次解析必须优先落库 pending 并直接返回 at_new_valid，不得触碰上游 /auth/refresh。
        let bearer = resolve_plaza_bearer(&state, site, false, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bearer.token, "at_new_valid");
        assert_eq!(bearer.site_base_url, site);
        assert!(state.runtime.sub2api_sessions.get_pending(site).is_none());

        let persisted = state.store.sub2api_site(site).await.unwrap().unwrap();
        let persisted_rt = state.cipher.open(&persisted.sealed_refresh_token).unwrap();
        assert_eq!(persisted_rt.as_slice(), b"rt_new_rotated");
    }

    #[test]
    fn clear_pending_guards_preserve_newer_generations() {
        let locks = SiteLocks::default();
        let now = now_unix();
        locks.set_pending(
            "https://sub2api.example.com/Proxy",
            PendingRotation {
                generation: 5,
                refresh_token: Zeroizing::new("rt5".into()),
                access_token: Zeroizing::new("at5".into()),
                expires_at: Some(now + 3600),
                refreshed_at: now,
            },
        );
        // 旧代清理不得误删 generation=5 的新缓存。
        locks.clear_pending_before("https://sub2api.example.com/Proxy", 5);
        assert!(
            locks
                .get_pending("https://sub2api.example.com/Proxy")
                .is_some()
        );
        locks.clear_pending_up_to("https://sub2api.example.com/Proxy", 4);
        assert!(
            locks
                .get_pending("https://sub2api.example.com/Proxy")
                .is_some()
        );
        locks.clear_all_pending_up_to(4);
        assert!(
            locks
                .get_pending("https://sub2api.example.com/Proxy")
                .is_some()
        );
        // 目标代次本身或更高水位才允许清除。
        locks.clear_pending_up_to("https://sub2api.example.com/Proxy", 5);
        assert!(
            locks
                .get_pending("https://sub2api.example.com/Proxy")
                .is_none()
        );
    }

    #[tokio::test]
    async fn panel_added_after_catalog_lock_is_not_contacted_without_a_permit() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();
        let origin = "http://127.0.0.1:32001";
        let gate = crate::multiplier::refresh::ProbeGate::new(1);
        let permit = gate.acquire(origin).await;
        let sealed = state.cipher.seal(b"uak_local_test_fixture").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(
            "http://127.0.0.1:32002",
            &sealed,
            None,
            None,
            Some(&[origin.to_owned()]),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let result = fetch_plaza_with_site_session(
            &state,
            origin,
            &Sub2ApiPlazaHint::default(),
            true,
            &permit,
        )
        .await;
        assert!(result.is_err_and(|e| e.to_string().contains("取消本次面板请求")));
    }

    #[tokio::test]
    async fn alias_matching_preserves_path_case_and_never_matches_wrong_case() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();

        let panel = "https://panel.example.com";
        let sealed = state.cipher.seal(b"rt_case_test").unwrap();
        let aliases = vec![
            "https://edge.example.org/Proxy".to_string(),
            "https://edge.example.org/Proxy/v1".to_string(),
        ];
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(panel, &sealed, None, None, Some(&aliases))
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let normalized_ok = normalize_sub2api_site("https://EDGE.EXAMPLE.ORG/Proxy/v1");
        let matched = find_matching_sub2api_site(&state, &normalized_ok)
            .await
            .unwrap();
        assert_eq!(matched.as_ref().map(|r| r.base_url.as_str()), Some(panel));

        let normalized_nested = normalize_sub2api_site("https://edge.example.org/Proxy/v1/v1");
        assert_eq!(normalized_nested, "https://edge.example.org/Proxy/v1");
        let matched_nested = find_matching_sub2api_site(&state, &normalized_nested)
            .await
            .unwrap();
        assert_eq!(
            matched_nested.as_ref().map(|r| r.base_url.as_str()),
            Some(panel),
            "已规范化的 /Proxy/v1 不得在别名匹配时二次剥离为 /Proxy"
        );

        let normalized_wrong = normalize_sub2api_site("https://edge.example.org/proxy/v1");
        let wrong_case = find_matching_sub2api_site(&state, &normalized_wrong)
            .await
            .unwrap();
        assert!(
            wrong_case.is_none(),
            "URL 路径大小写不同不得误命中另一站点别名"
        );
    }

    #[tokio::test]
    async fn resolve_site_session_bearer_reuses_pending_rotation_and_enforces_transport() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();

        let site = "https://balance-sess.example.com";
        let sealed_old = state.cipher.seal(b"rt_old_consumed_bal").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(site, &sealed_old, None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let generation = state
            .store
            .sub2api_site(site)
            .await
            .unwrap()
            .unwrap()
            .generation;

        let now = now_unix();
        state.runtime.sub2api_sessions.set_pending(
            site,
            PendingRotation {
                generation,
                refresh_token: Zeroizing::new("rt_new_bal".to_string()),
                access_token: Zeroizing::new("at_new_bal".to_string()),
                expires_at: Some(now + 3600),
                refreshed_at: now,
            },
        );

        // allow_refresh=false 遇到过期/缺失 access_token 且非 uak_ 时绝不触发续期轮换。
        let uncached_site = "https://no-rotate.example.com";
        let sealed_uncached = state.cipher.seal(b"rt_never_rotate").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(uncached_site, &sealed_uncached, None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert!(
            resolve_site_session_bearer(&state, uncached_site, false, false, None)
                .await
                .unwrap()
                .is_none(),
            "allow_refresh=false 必须跳过无缓存令牌的续期轮换"
        );

        let resolved = resolve_site_session_bearer(&state, site, false, true, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resolved.site_base_url, site);
        assert_eq!(resolved.token, "at_new_bal");
        assert!(resolved.can_refresh);
        assert!(state.runtime.sub2api_sessions.get_pending(site).is_none());

        // 缓存已就绪后 allow_refresh=false 可直接复用且不轮换。
        let reused = resolve_site_session_bearer(&state, site, false, false, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reused.token, "at_new_bal");
        assert!(!reused.can_refresh);

        let persisted = state.store.sub2api_site(site).await.unwrap().unwrap();
        let persisted_rt = state.cipher.open(&persisted.sealed_refresh_token).unwrap();
        assert_eq!(persisted_rt.as_slice(), b"rt_new_bal");

        // 内网 HTTP 未显式开启 allow_private 时必须拒绝发送会话令牌。
        let http_site = "http://127.0.0.1:18080";
        let sealed_http = state.cipher.seal(b"uak_static_local").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(http_site, &sealed_http, None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert!(
            resolve_site_session_bearer(&state, http_site, false, true, None)
                .await
                .is_err()
        );
        let local = resolve_site_session_bearer(&state, http_site, true, true, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(local.token, "uak_static_local");
        assert!(!local.can_refresh);

        // 精确路径 `/proxy` 必须优先于主域 `example.com` 回退（输入 `/proxy/v1`）。
        let apex = "https://sub.prefer-exact.example.com";
        let exact_path = "https://sub.prefer-exact.example.com/proxy";
        let sealed_apex = state.cipher.seal(b"uak_apex").unwrap();
        let sealed_exact = state.cipher.seal(b"uak_exact_proxy").unwrap();
        let mut tx = state.store.begin_config().await.unwrap();
        tx.upsert_sub2api_site(apex, &sealed_apex, None, None, None)
            .await
            .unwrap();
        tx.upsert_sub2api_site(exact_path, &sealed_exact, None, None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let picked = resolve_site_session_bearer(
            &state,
            "https://sub.prefer-exact.example.com/proxy/v1",
            false,
            false,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(picked.site_base_url, exact_path);
        assert_eq!(picked.token, "uak_exact_proxy");
    }
}
