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

use crate::app::SharedState;
use crate::multiplier::probe::{
    self, MAX_BODY, PROBE_TIMEOUT, PricingCatalog, Sub2ApiPlazaHint, Sub2ApiPlazaProbeStats,
    is_auth_error, probe_url, read_json_body_capped,
};
use crate::security::url_guard;
use crate::storage::config::{Sub2ApiSiteRecord, Sub2ApiSiteSummary, normalize_sub2api_site};
use crate::storage::now_unix;
use crate::upstream::UpstreamClient;

/// 提前刷新缓冲期（秒）：距离 `access_expires_at` 不足此时间即主动续期。
const EXPIRY_SKEW_SECS: i64 = 60;
/// 存入 `last_error` 的最大长度，避免异常响应体撑大数据库。
const MAX_ERROR_LEN: usize = 300;

/// 按站点归一化 URL 分片的异步互斥锁，序列化同一站点的 `/api/v1/auth/refresh` 调用。
#[derive(Default)]
pub struct SiteLocks {
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl SiteLocks {
    pub fn lock_for(&self, base_url: &str) -> Arc<tokio::sync::Mutex<()>> {
        let key = normalize_sub2api_site(base_url);
        let mut guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    pub fn remove(&self, base_url: &str) {
        let key = normalize_sub2api_site(base_url);
        let mut guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&key);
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

/// 调用 `POST {base_url}/api/v1/auth/refresh` 换取新的 `access_token`（及轮换后的 `refresh_token`）。
pub(crate) async fn refresh_session_token(
    client: &UpstreamClient,
    base_url: &str,
    refresh_token: &str,
    allow_private: bool,
) -> Result<RefreshedSession> {
    let url = probe_url(base_url, "api/v1/auth/refresh")?;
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

async fn mark_session_ok(state: &SharedState, base_url: &str, bearer: &ResolvedBearer) {
    if bearer.can_refresh {
        let _ = state
            .store
            .record_sub2api_site_error_cas(base_url, bearer.generation, None)
            .await;
    } else {
        let _ = state
            .store
            .record_sub2api_site_verified_cas(base_url, bearer.generation, now_unix())
            .await;
    }
}

/// 为指定 Sub2API 管理地址解析一个当前可用的 Bearer 令牌。
///
/// - 未配置该站点凭据时返回 `Ok(None)`；
/// - `failed_token` 非空表示该令牌刚遭遇 401，要求绕过同一缓存令牌执行续期；
/// - 多协程并发续期同一站点时会串行进入站内锁并在锁内复检，避免重复消费轮换型 `refresh_token`。
async fn resolve_plaza_bearer(
    state: &SharedState,
    base_url: &str,
    allow_private: bool,
    failed_token: Option<&str>,
) -> Result<Option<ResolvedBearer>> {
    let Some(record) = state.store.sub2api_site(base_url).await? else {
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
            token: rt,
            generation: record.generation,
            can_refresh: false,
        }));
    }

    let now = now_unix();
    if let Some(cached) = open_cached_access_token(state, &record, now, failed_token) {
        return Ok(Some(ResolvedBearer {
            token: cached,
            generation: record.generation,
            can_refresh: true,
        }));
    }

    // 序列化同一站点的 `/api/v1/auth/refresh`，防止轮换型 refresh_token 被并发复用。
    let site_lock = state.runtime.sub2api_sessions.lock_for(&record.base_url);
    let _guard = site_lock.lock().await;

    // 拿锁后二次核对：如果前一个持锁协程已经刷新成功，直接复用最新 access_token。
    let Some(latest) = state.store.sub2api_site(&record.base_url).await? else {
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
        return Ok(Some(ResolvedBearer {
            token: latest_rt,
            generation: latest.generation,
            can_refresh: false,
        }));
    }

    let now = now_unix();
    if let Some(cached) = open_cached_access_token(state, &latest, now, failed_token) {
        return Ok(Some(ResolvedBearer {
            token: cached,
            generation: latest.generation,
            can_refresh: true,
        }));
    }

    match refresh_session_token(&state.upstream, &latest.base_url, &latest_rt, allow_private).await
    {
        Ok(refreshed) => {
            let next_rt = refreshed.refresh_token.as_deref().unwrap_or(&latest_rt);
            let sealed_rt = state
                .cipher
                .seal(next_rt.as_bytes())
                .context("加密轮换后的 refresh_token 失败")?;
            let sealed_at = state
                .cipher
                .seal(refreshed.access_token.as_bytes())
                .context("加密刷新后的 access_token 失败")?;
            let refreshed_at = now_unix();
            // 立即落库，哪怕后续模型广场请求失败也不会丢失轮换后的新 refresh_token。
            // 若数据库写入本身报错，绝不能静默丢弃轮换出的新令牌；CAS 命中 0 行则表示管理员期间手工更新/删除了凭据。
            if let Err(db_err) = state
                .store
                .update_sub2api_site_tokens_cas(
                    &latest.base_url,
                    latest.generation,
                    &sealed_rt,
                    &sealed_at,
                    refreshed.expires_at,
                    refreshed_at,
                )
                .await
            {
                tracing::error!(
                    base_url = %latest.base_url,
                    error = %db_err,
                    "持久化轮换后的 Sub2API 站点会话令牌失败"
                );
                return Err(db_err).context("保存续期后的 Sub2API 站点会话令牌失败");
            }
            Ok(Some(ResolvedBearer {
                token: refreshed.access_token,
                generation: latest.generation,
                can_refresh: true,
            }))
        }
        Err(err) => {
            let summary = truncate_error(&err, &[&latest_rt]);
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

/// 若该站点配置了 Sub2API 会话凭据，使用会话 JWT（含 401 自动续期重试）拉取 `/api/v1/model-plaza`。
///
/// 返回 `Ok(None)` 表示站点未配置会话凭据，调用方应走原有的公开/API Key 探测路径。
pub async fn fetch_plaza_with_site_session(
    state: &SharedState,
    base_url: &str,
    hint: &Sub2ApiPlazaHint<'_>,
    allow_private: bool,
) -> Result<Option<PricingCatalog>> {
    let Some(first) = resolve_plaza_bearer(state, base_url, allow_private, None).await? else {
        return Ok(None);
    };

    match probe::sub2api_plaza_call_prices_with_bearer(
        &state.upstream,
        base_url,
        &first.token,
        hint,
        allow_private,
    )
    .await
    {
        Ok(catalog) => {
            mark_session_ok(state, base_url, &first).await;
            Ok(Some(catalog))
        }
        Err(err) if is_auth_error(&err) && first.can_refresh => {
            let Some(refreshed) =
                resolve_plaza_bearer(state, base_url, allow_private, Some(&first.token)).await?
            else {
                return Err(err);
            };
            match probe::sub2api_plaza_call_prices_with_bearer(
                &state.upstream,
                base_url,
                &refreshed.token,
                hint,
                allow_private,
            )
            .await
            {
                Ok(catalog) => {
                    mark_session_ok(state, base_url, &refreshed).await;
                    Ok(Some(catalog))
                }
                Err(retry_err) => {
                    let summary = truncate_error(&retry_err, &[&refreshed.token]);
                    let _ = state
                        .store
                        .record_sub2api_site_error_cas(
                            base_url,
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
                    .record_sub2api_site_error_cas(base_url, first.generation, Some(&summary))
                    .await;
            }
            Err(err)
        }
    }
}

/// 管理台「测试连接」：验证已保存的 Sub2API 站点会话凭据（必要时立即续期）并试拉一次模型广场。
pub async fn test_site_session(
    state: &SharedState,
    base_url: &str,
    allow_private: bool,
) -> Result<(Sub2ApiSiteSummary, Sub2ApiPlazaProbeStats)> {
    let Some(first) = resolve_plaza_bearer(state, base_url, allow_private, None).await? else {
        bail!("未找到该站点的 Sub2API 会话凭据，请先保存后再测试");
    };

    let stats = match probe::sub2api_plaza_stats_with_bearer(
        &state.upstream,
        base_url,
        &first.token,
        allow_private,
    )
    .await
    {
        Ok(stats) => {
            mark_session_ok(state, base_url, &first).await;
            stats
        }
        Err(err) if is_auth_error(&err) && first.can_refresh => {
            let Some(refreshed) =
                resolve_plaza_bearer(state, base_url, allow_private, Some(&first.token)).await?
            else {
                return Err(err);
            };
            match probe::sub2api_plaza_stats_with_bearer(
                &state.upstream,
                base_url,
                &refreshed.token,
                allow_private,
            )
            .await
            {
                Ok(stats) => {
                    mark_session_ok(state, base_url, &refreshed).await;
                    stats
                }
                Err(retry_err) => {
                    let summary = truncate_error(&retry_err, &[&refreshed.token]);
                    let _ = state
                        .store
                        .record_sub2api_site_error_cas(
                            base_url,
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
                .record_sub2api_site_error_cas(base_url, first.generation, Some(&summary))
                .await;
            return Err(err);
        }
    };

    let summary = state
        .store
        .sub2api_site(base_url)
        .await?
        .map(|rec| Sub2ApiSiteSummary {
            base_url: rec.base_url,
            has_refresh_token: !rec.sealed_refresh_token.is_empty(),
            has_access_token: rec
                .sealed_access_token
                .as_deref()
                .is_some_and(|b| !b.is_empty()),
            access_expires_at: rec.access_expires_at,
            last_refreshed_at: rec.last_refreshed_at,
            last_error: rec.last_error,
            updated_at: rec.updated_at,
        })
        .ok_or_else(|| anyhow::anyhow!("该站点会话凭据已被删除"))?;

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
}
