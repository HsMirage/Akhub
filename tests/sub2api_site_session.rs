//! Sub2API 站点级登录会话凭据（`sub2api_sites`）端到端验收测试。
//!
//! 覆盖：
//! 1. 开启 `model_plaza_require_auth: true` 的 Sub2API 上游（匿名 401、`sk-...` 401 `INVALID_TOKEN`、
//!    `/v1/models` 无按次定价元数据）在未配置站点会话时同步按次失败；
//! 2. 配置 `refresh_token` 后通过 `POST /admin/api/sub2api-sites/test` 触发首次 `/api/v1/auth/refresh`
//!    轮换并成功拉取 `/api/v1/model-plaza`，同时验证 API 绝不回吐明文令牌；
//! 3. 缓存 `access_token` 复用（不重复调 `/auth/refresh`）与 401 过期自动续期轮换（携带最新轮换出的
//!    `refresh_token`，严禁复用已消费旧 token）；
//! 4. 同站点 4 个账号并发同步时经站点互斥锁严格只触发 1 次 `/api/v1/auth/refresh`；
//! 5. 静态个人密钥 `uak_...` 直连免刷新、备份导出恢复保留 `sub2api_sites`、删除后恢复 502。

mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use common::{Akhub, spawn_akhub_with};
use serde_json::{Value, json};
use tokio::sync::Mutex;

#[derive(Clone)]
struct ProtectedSub2ApiState {
    inner: Arc<Mutex<ProtectedSub2ApiInner>>,
    refresh_calls: Arc<AtomicUsize>,
    plaza_calls: Arc<AtomicUsize>,
}

struct ProtectedSub2ApiInner {
    active_refresh_token: String,
    consumed_refresh_tokens: HashSet<String>,
    active_access_token: String,
    static_personal_key: Option<String>,
    per_call_price: f64,
    next_seq: usize,
    revoked_family: bool,
}

impl ProtectedSub2ApiState {
    fn new(initial_rt: &str, price: f64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ProtectedSub2ApiInner {
                active_refresh_token: initial_rt.to_string(),
                consumed_refresh_tokens: HashSet::new(),
                active_access_token: String::new(),
                static_personal_key: None,
                per_call_price: price,
                next_seq: 1,
                revoked_family: false,
            })),
            refresh_calls: Arc::new(AtomicUsize::new(0)),
            plaza_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

async fn spawn_protected_sub2api(state: ProtectedSub2ApiState) -> String {
    let app = Router::new()
        .route("/v1/sub2api/billing", get(handle_billing))
        .route("/v1/models", get(handle_models))
        .route("/api/v1/auth/refresh", post(handle_refresh))
        .route("/api/v1/model-plaza", get(handle_plaza))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

async fn handle_billing() -> Json<Value> {
    Json(json!({
        "object": "sub2api.key_billing",
        "schema_version": 1,
        "billing_scope": "token",
        "group_id": 7,
        "group_name": "Gemini按次",
        "effective_rate_multiplier": 1.0,
        "observed_at": "2026-12-21T12:00:00Z"
    }))
}

async fn handle_models() -> Json<Value> {
    // 模拟 standard Sub2API v1.0.x：只返回模型 ID，不含 per_request_pricing / pricing 字段。
    Json(json!({
        "object": "list",
        "data": [
            {"id": "gemini-3.1-pro", "object": "model"},
            {"id": "gemini-4-neon", "object": "model"}
        ]
    }))
}

async fn handle_refresh(
    State(state): State<ProtectedSub2ApiState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    state.refresh_calls.fetch_add(1, Ordering::SeqCst);
    // 故意制造 40ms 延迟，确保并发测试中多个协程确实会撞在一起竞争锁。
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;

    let provided = body
        .get("refresh_token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();

    let mut inner = state.inner.lock().await;
    if inner.revoked_family {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"code": "REFRESH_TOKEN_REUSE", "message": "session has been revoked"})),
        );
    }
    if inner.consumed_refresh_tokens.contains(provided) {
        inner.revoked_family = true;
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "code": "REFRESH_TOKEN_REUSE",
                "message": "refresh token has already been used; the session has been revoked"
            })),
        );
    }
    if provided != inner.active_refresh_token {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"code": "REFRESH_TOKEN_INVALID", "message": "invalid refresh token"})),
        );
    }

    inner.consumed_refresh_tokens.insert(provided.to_string());
    let seq = inner.next_seq;
    inner.next_seq += 1;
    let next_rt = format!("rt_rotated_{seq}");
    let next_at = format!("jwt_access_{seq}");
    inner.active_refresh_token = next_rt.clone();
    inner.active_access_token = next_at.clone();

    (
        StatusCode::OK,
        Json(json!({
            "code": 0,
            "message": "success",
            "data": {
                "access_token": next_at,
                "refresh_token": next_rt,
                "expires_in": 3600,
                "token_type": "Bearer"
            }
        })),
    )
}

async fn handle_plaza(
    State(state): State<ProtectedSub2ApiState>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    state.plaza_calls.fetch_add(1, Ordering::SeqCst);
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(bearer) = auth.strip_prefix("Bearer ").map(str::trim) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"code": 401, "message": "Authentication required"})),
        );
    };
    if bearer.starts_with("sk-") {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"code": "INVALID_TOKEN", "message": "Invalid token"})),
        );
    }

    let inner = state.inner.lock().await;
    let static_ok = inner
        .static_personal_key
        .as_deref()
        .is_some_and(|key| key == bearer);
    if !static_ok && (inner.active_access_token.is_empty() || bearer != inner.active_access_token) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"code": "TOKEN_EXPIRED", "message": "Token expired"})),
        );
    }
    let price = inner.per_call_price;

    (
        StatusCode::OK,
        Json(json!({
            "code": 0,
            "message": "success",
            "data": {
                "groups": [
                    {
                        "id": 7,
                        "name": "Gemini按次",
                        "rate_multiplier": 1.0,
                        "models": [
                            {
                                "id": "gemini-3.1-pro",
                                "pricing": {
                                    "billing_mode": "per_request",
                                    "per_request_price": price
                                }
                            },
                            {
                                "id": "gemini-4-neon",
                                "pricing": {
                                    "billing_mode": "per_request",
                                    "per_request_price": price * 2.0
                                }
                            }
                        ]
                    }
                ]
            }
        })),
    )
}

async fn spawn_admin() -> (Akhub, reqwest::Client) {
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), |_| {}).await;
    let client = reqwest::Client::builder()
        .cookie_store(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(
                std::fs::read_to_string(akhub.data_dir().join("setup-token"))
                    .unwrap_or_default()
                    .trim(),
            )
            .unwrap(),
        )]))
        .build()
        .unwrap();
    let res = client
        .post(format!("{}/admin/api/setup", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    (akhub, client)
}

async fn admin_post(client: &reqwest::Client, url: String, payload: Value) -> reqwest::Response {
    client
        .post(url)
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&payload)
        .send()
        .await
        .unwrap()
}

async fn create_sub2api_account(
    client: &reqwest::Client,
    akhub: &Akhub,
    group_id: &str,
    name: &str,
    upstream_url: &str,
) -> String {
    let res = admin_post(
        client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": group_id,
            "name": name,
            "base_url": upstream_url,
            "keys": [{"api_key": "sk-sub2api-key-1"}],
            "preferred_protocol": "gemini",
            "adaptive_protocol": true,
            "multiplier_mode": "sub2api",
            "allow_private_network": true,
            "enabled": true
        }),
    )
    .await;
    assert_eq!(
        res.status(),
        201,
        "创建账号失败: {}",
        res.text().await.unwrap()
    );
    let body: Value = res.json().await.unwrap();
    let account_id = body["id"].as_str().unwrap().to_string();

    // 先发现模型目录（此时模型广场未登录，目录仍能从 /v1/models 拉出，但没有按次单价）。
    let discover = admin_post(
        client,
        format!(
            "{}/admin/api/accounts/{account_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(discover.status(), 200);
    account_id
}

#[tokio::test]
async fn sub2api_site_session_refresh_rotation_concurrency_and_backup_end_to_end() {
    let (akhub, client) = spawn_admin().await;
    let group_id = akhub.group_id.clone();

    let upstream_state = ProtectedSub2ApiState::new("rt_initial_0", 0.05);
    let upstream_url = spawn_protected_sub2api(upstream_state.clone()).await;

    let acc1 =
        create_sub2api_account(&client, &akhub, &group_id, "sub2api-site-1", &upstream_url).await;

    // 1. 未配置站点会话时：同步按次价格必须返回 502。
    let fail_res = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc1}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(fail_res.status(), 502);

    // 2. 保存站点会话凭据（故意带 /v1 尾缀和双引号，验证归一化与清理）。
    let save_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": format!("{upstream_url}/v1/"),
            "refresh_token": "  \"rt_initial_0\"  "
        }),
    )
    .await;
    assert_eq!(
        save_res.status(),
        200,
        "保存站点会话失败: {}",
        save_res.text().await.unwrap()
    );
    let saved_body: Value = save_res.json().await.unwrap();
    assert_eq!(saved_body["base_url"], upstream_url);
    assert_eq!(saved_body["has_refresh_token"], true);

    // 列表接口绝不回吐明文 token。
    let list_text = client
        .get(format!("{}/admin/api/sub2api-sites", akhub.base_url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        !list_text.contains("rt_initial_0"),
        "列表接口不得泄露明文 refresh_token"
    );

    // 3. 测试连接：触发第 1 次 /auth/refresh，并验证返回统计。
    let test_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites/test", akhub.base_url),
        json!({"base_url": upstream_url}),
    )
    .await;
    assert_eq!(
        test_res.status(),
        200,
        "测试连接失败: {}",
        test_res.text().await.unwrap()
    );
    let test_body: Value = test_res.json().await.unwrap();
    assert_eq!(test_body["groups"], 1);
    assert_eq!(test_body["models"], 2);
    assert_eq!(test_body["per_call_models"], 2);
    assert_eq!(upstream_state.refresh_calls.load(Ordering::SeqCst), 1);

    // 4. 同步按次价格：直接复用已缓存 JWT，不再重复调用 /auth/refresh。
    let sync1 = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc1}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(sync1.status(), 200);
    let sync1_body: Value = sync1.json().await.unwrap();
    assert_eq!(sync1_body["priced_models"], 2);
    assert_eq!(sync1_body["source"], "sub2api_plaza");
    assert_eq!(
        upstream_state.refresh_calls.load(Ordering::SeqCst),
        1,
        "缓存 access_token 有效期内不应重复调用 /auth/refresh"
    );
    let pro_row = sync1_body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "gemini-3.1-pro")
        .unwrap();
    assert_eq!(pro_row["upstream_call_price"], "0.05");

    // 5. 模拟上游旧 access_token 失效并改价为 0.08：应自动用轮换落库的 rt_rotated_1 刷新并重试成功。
    {
        let mut inner = upstream_state.inner.lock().await;
        inner.active_access_token = "invalidated_on_server".to_string();
        inner.per_call_price = 0.08;
    }
    let sync2 = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc1}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(
        sync2.status(),
        200,
        "401 自动续期失败: {}",
        sync2.text().await.unwrap()
    );
    let sync2_body: Value = sync2.json().await.unwrap();
    assert_eq!(upstream_state.refresh_calls.load(Ordering::SeqCst), 2);
    let pro_row2 = sync2_body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "gemini-3.1-pro")
        .unwrap();
    assert_eq!(pro_row2["upstream_call_price"], "0.08");

    // 6. 并发防重刷测试：同站点下 4 个账号在 access_token 失效后同时同步，
    //    必须由站点互斥锁串行化，上游 /auth/refresh 严格只多调 1 次（总计 3 次），绝不触发 REFRESH_TOKEN_REUSE。
    let acc2 =
        create_sub2api_account(&client, &akhub, &group_id, "sub2api-site-2", &upstream_url).await;
    let acc3 =
        create_sub2api_account(&client, &akhub, &group_id, "sub2api-site-3", &upstream_url).await;
    let acc4 =
        create_sub2api_account(&client, &akhub, &group_id, "sub2api-site-4", &upstream_url).await;
    {
        let mut inner = upstream_state.inner.lock().await;
        inner.active_access_token = "invalidated_before_burst".to_string();
        inner.per_call_price = 0.12;
    }
    let futs = [&acc1, &acc2, &acc3, &acc4].into_iter().map(|acc_id| {
        let client = client.clone();
        let url = format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh-call-prices",
            akhub.base_url
        );
        async move { admin_post(&client, url, json!({})).await }
    });
    let results = futures::future::join_all(futs).await;
    for res in results {
        let status = res.status();
        let body: Value = res.json().await.unwrap();
        assert_eq!(status, 200, "并发同步失败: {body}");
        assert_eq!(body["priced_models"], 2);
        let pro = body["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["upstream_model"] == "gemini-3.1-pro")
            .unwrap();
        assert_eq!(pro["upstream_call_price"], "0.12");
    }
    assert_eq!(
        upstream_state.refresh_calls.load(Ordering::SeqCst),
        3,
        "4 个同站点账号并发续期时 /auth/refresh 必须严格只执行 1 次"
    );

    // 7. 备份导出与恢复必须完整保留 sub2api_sites 凭据。
    let export_res = admin_post(
        &client,
        format!("{}/admin/api/backup/export", akhub.base_url),
        json!({"password": "backup-secret-password"}),
    )
    .await;
    assert_eq!(export_res.status(), 200);
    let backup_bytes = export_res.bytes().await.unwrap();

    // 删除站点凭据后再次同步应失败。
    let del_url = reqwest::Url::parse_with_params(
        &format!("{}/admin/api/sub2api-sites", akhub.base_url),
        &[("base_url", upstream_url.as_str())],
    )
    .unwrap();
    let del_res = client
        .delete(del_url)
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(del_res.status(), 204);
    let after_del = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc1}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(after_del.status(), 502);

    // 从备份恢复后，sub2api_sites 应重新生效。
    let import_res = admin_post(
        &client,
        format!("{}/admin/api/backup/import", akhub.base_url),
        json!({
            "password": "backup-secret-password",
            "content": String::from_utf8(backup_bytes.to_vec()).unwrap()
        }),
    )
    .await;
    assert_eq!(
        import_res.status(),
        200,
        "备份恢复失败: {}",
        import_res.text().await.unwrap()
    );
    let after_restore = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc1}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(after_restore.status(), 200);
}

#[tokio::test]
async fn sub2api_site_session_supports_static_uak_personal_key_without_refresh() {
    let (akhub, client) = spawn_admin().await;
    let upstream_state = ProtectedSub2ApiState::new("unused_rt", 0.25);
    {
        let mut inner = upstream_state.inner.lock().await;
        inner.static_personal_key = Some("uak_personal_static_999".to_string());
    }
    let upstream_url = spawn_protected_sub2api(upstream_state.clone()).await;

    let save_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": upstream_url,
            "refresh_token": "uak_personal_static_999"
        }),
    )
    .await;
    assert_eq!(save_res.status(), 200);

    let test_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites/test", akhub.base_url),
        json!({
            "base_url": upstream_url,
            "allow_private_network": true
        }),
    )
    .await;
    assert_eq!(
        test_res.status(),
        200,
        "uak_ 静态密钥测试失败: {}",
        test_res.text().await.unwrap()
    );
    let body: Value = test_res.json().await.unwrap();
    assert_eq!(body["per_call_models"], 2);
    assert!(
        body["site"]["last_refreshed_at"].is_number(),
        "uak_ 静态个人密钥测试成功后应记录最近验证时间"
    );
    assert_eq!(
        upstream_state.refresh_calls.load(Ordering::SeqCst),
        0,
        "uak_ 静态个人密钥不应调用 /api/v1/auth/refresh"
    );
}

#[tokio::test]
async fn sub2api_site_rejects_public_http_and_keeps_generation_monotonic_on_restore() {
    let (akhub, client) = spawn_admin().await;
    let upstream_state = ProtectedSub2ApiState::new("rt_mono_1", 0.05);
    let upstream_url = spawn_protected_sub2api(upstream_state).await;

    // 1. 公网 HTTP 管理地址必须被拒绝。
    let bad_http = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": "http://sub2api.example.com",
            "refresh_token": "rt_should_reject"
        }),
    )
    .await;
    assert_eq!(bad_http.status(), 400);

    // 2. 保存、导出、删除、重建、再恢复后 generation 必须持续递增（不回退到 1）。
    let save1 = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": upstream_url,
            "refresh_token": "rt_mono_1"
        }),
    )
    .await;
    assert_eq!(save1.status(), 200);
    let g1 = akhub
        .state
        .store
        .sub2api_site(&upstream_url)
        .await
        .unwrap()
        .unwrap()
        .generation;

    let export_res = admin_post(
        &client,
        format!("{}/admin/api/backup/export", akhub.base_url),
        json!({"password": "mono-backup-password"}),
    )
    .await;
    assert_eq!(export_res.status(), 200);
    let backup_bytes = export_res.bytes().await.unwrap();

    let del_url = reqwest::Url::parse_with_params(
        &format!("{}/admin/api/sub2api-sites", akhub.base_url),
        &[("base_url", upstream_url.as_str())],
    )
    .unwrap();
    let del_res = client
        .delete(del_url)
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(del_res.status(), 204);

    let save2 = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": upstream_url,
            "refresh_token": "rt_mono_2"
        }),
    )
    .await;
    assert_eq!(save2.status(), 200);
    let g2 = akhub
        .state
        .store
        .sub2api_site(&upstream_url)
        .await
        .unwrap()
        .unwrap()
        .generation;
    assert!(g2 > g1, "删除后重建 generation 必须递增：g1={g1}, g2={g2}");

    let import_res = admin_post(
        &client,
        format!("{}/admin/api/backup/import", akhub.base_url),
        json!({
            "password": "mono-backup-password",
            "content": String::from_utf8(backup_bytes.to_vec()).unwrap()
        }),
    )
    .await;
    assert_eq!(import_res.status(), 200);
    let g3 = akhub
        .state
        .store
        .sub2api_site(&upstream_url)
        .await
        .unwrap()
        .unwrap()
        .generation;
    assert!(
        g3 > g2,
        "备份恢复后 generation 必须严格递增：g2={g2}, g3={g3}"
    );

    // 3. `/proxy/v1/v1` 首次保存为 `/proxy/v1`，更新保存与备份恢复均不得二次剥离为 `/proxy`。
    let nested_raw = format!("{upstream_url}/proxy/v1/v1");
    let nested_expected = format!("{upstream_url}/proxy/v1");
    let save_nested = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": nested_raw,
            "refresh_token": "rt_nested_1"
        }),
    )
    .await;
    assert_eq!(save_nested.status(), 200);
    let body_nested: Value = save_nested.json().await.unwrap();
    assert_eq!(body_nested["base_url"], nested_expected);

    let update_nested = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": nested_expected,
            "refresh_token": "rt_nested_2"
        }),
    )
    .await;
    assert_eq!(update_nested.status(), 200);
    let body_updated: Value = update_nested.json().await.unwrap();
    assert_eq!(body_updated["base_url"], nested_expected);

    let export_nested = admin_post(
        &client,
        format!("{}/admin/api/backup/export", akhub.base_url),
        json!({"password": "nested-backup-password"}),
    )
    .await;
    assert_eq!(export_nested.status(), 200);
    let nested_backup = export_nested.bytes().await.unwrap();
    let import_nested = admin_post(
        &client,
        format!("{}/admin/api/backup/import", akhub.base_url),
        json!({
            "password": "nested-backup-password",
            "content": String::from_utf8(nested_backup.to_vec()).unwrap()
        }),
    )
    .await;
    assert_eq!(import_nested.status(), 200);
    assert!(
        akhub
            .state
            .store
            .sub2api_site(&nested_expected)
            .await
            .unwrap()
            .is_some(),
        "备份恢复后 `/proxy/v1` 站点键必须完整保留"
    );
}
