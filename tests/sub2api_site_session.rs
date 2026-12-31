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

/// 端到端验证：
/// 1. 面板域名（`panel_url`）未开启模型广场（`/api/v1/model-plaza` 返回 404），且推理域名（`inference_url`）
///    是完全不同的主机/端口（模拟面板域与独立推理域分离的 Sub2API 站点）；
/// 2. `POST /admin/api/sub2api-sites/test` 自动回退 `/api/v1/usage` 账单反推返回 `source: "usage_fallback"`，
///    同时通过 `/api/v1/settings/public` 的 `custom_endpoints` 自动发现并持久化 `alias_urls`；
/// 3. 仅更新 `alias_urls`（不传 `refresh_token`）时保持 `generation` 与已有令牌不变，避免与轮换竞态；
/// 4. 指向推理域名的账号同步价格时自动复用面板站点会话从 `/api/v1/usage` 反推 Token 单价，
///    且绝不向推理域名发送面板会话令牌。
#[tokio::test]
async fn sub2api_usage_fallback_and_cross_domain_alias_sync_end_to_end() {
    let (akhub, client) = spawn_admin().await;
    let group_id = akhub.group_id.clone();

    // 1. 先起推理域名 Mock（不暴露模型广场，并严格断言绝不收到面板 JWT）。
    let leaked_session_token = Arc::new(AtomicUsize::new(0));
    let leaked_flag = leaked_session_token.clone();
    let inference_app = Router::new()
        .route(
            "/v1/sub2api/billing",
            get(|| async {
                Json(json!({
                    "object": "sub2api.key_billing",
                    "schema_version": 1,
                    "billing_scope": "token",
                    "group_id": 7,
                    "group_name": "Claude标准",
                    "effective_rate_multiplier": 0.5,
                    "observed_at": "2026-12-22T12:00:00Z"
                }))
            }),
        )
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [
                        {"id": "claude-sonnet-4-6", "object": "model"}
                    ]
                }))
            }),
        )
        .route(
            "/api/v1/model-plaza",
            get(move |headers: HeaderMap| {
                let leaked_flag = leaked_flag.clone();
                async move {
                    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok())
                        && auth.contains("jwt_panel_")
                    {
                        leaked_flag.fetch_add(1, Ordering::SeqCst);
                    }
                    (StatusCode::NOT_FOUND, Json(json!({"message": "not found"})))
                }
            }),
        );
    let inf_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let inference_url = format!("http://{}", inf_listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(inf_listener, inference_app).await;
    });

    // 2. 起面板域名 Mock：model-plaza 404，/api/v1/settings/public 公布 custom_endpoints，/api/v1/usage 返回账单。
    let usage_calls = Arc::new(AtomicUsize::new(0));
    let usage_calls_ref = usage_calls.clone();
    let inf_url_for_public = inference_url.clone();
    let panel_app = Router::new()
        .route(
            "/api/v1/settings/public",
            get(move || {
                let ep = inf_url_for_public.clone();
                async move {
                    Json(json!({
                        "code": 0,
                        "data": {
                            "model_plaza_enabled": false,
                            "custom_endpoints": [
                                {"name": "推理入口", "endpoint": format!("{ep}/")}
                            ]
                        }
                    }))
                }
            }),
        )
        .route(
            "/api/v1/auth/refresh",
            post(|Json(body): Json<Value>| async move {
                let rt = body["refresh_token"].as_str().unwrap_or("");
                if rt != "rt_panel_init" {
                    return (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({"code": "INVALID_REFRESH_TOKEN"})),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "data": {
                            "access_token": "jwt_panel_active",
                            "refresh_token": "rt_panel_rotated",
                            "expires_in": 3600
                        }
                    })),
                )
            }),
        )
        .route(
            "/api/v1/model-plaza",
            get(|| async {
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({"code": "MODEL_PLAZA_DISABLED", "message": "disabled"})),
                )
            }),
        )
        .route(
            "/api/v1/usage",
            get(move |headers: HeaderMap| {
                let usage_calls_ref = usage_calls_ref.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != "Bearer jwt_panel_active" {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"code": "UNAUTHORIZED"})),
                        );
                    }
                    usage_calls_ref.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "data": {
                                "items": [
                                    {
                                        "model": "claude-sonnet-4-6",
                                        "group_id": 7,
                                        "billing_mode": "token",
                                        "input_tokens": 10_000,
                                        "output_tokens": 2_000,
                                        "cache_read_tokens": 40_000,
                                        "cache_creation_tokens": 4_000,
                                        "input_cost": 0.03,
                                        "output_cost": 0.03,
                                        "cache_read_cost": 0.012,
                                        "cache_creation_cost": 0.015,
                                        "total_cost": 0.087,
                                        "actual_cost": 0.0435,
                                        "rate_multiplier": 0.5,
                                        "service_tier_multiplier": 1.0,
                                        "inflight": false,
                                        "long_context_billing_applied": false,
                                        "cache_ttl_overridden": false,
                                        "image_count": 0
                                    }
                                ],
                                "total": 1
                            }
                        })),
                    )
                }
            }),
        );
    let panel_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let panel_url = format!("http://{}", panel_listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(panel_listener, panel_app).await;
    });

    // 3. 保存面板站点会话（不手填 alias_urls），再点击测试连接。
    let save_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": panel_url,
            "refresh_token": "rt_panel_init"
        }),
    )
    .await;
    assert_eq!(save_res.status(), 200);

    let test_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites/test", akhub.base_url),
        json!({
            "base_url": panel_url,
            "allow_private_network": true
        }),
    )
    .await;
    assert_eq!(test_res.status(), 200);
    let test_body: Value = test_res.json().await.unwrap();
    assert_eq!(test_body["source"], "usage_fallback");
    assert_eq!(test_body["models"], 1);
    let discovered_aliases: Vec<String> = test_body["site"]["alias_urls"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    assert_eq!(
        discovered_aliases,
        vec![inference_url.clone()],
        "测试连接必须自动发现 custom_endpoints 关联推理域名"
    );

    // 4. 仅更新 alias_urls（留空 refresh_token）时不得推进 generation 或破坏既有令牌。
    let gen_before = akhub
        .state
        .store
        .sub2api_site(&panel_url)
        .await
        .unwrap()
        .unwrap()
        .generation;
    let patch_alias = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": panel_url,
            "alias_urls": [inference_url, "https://extra-edge.example.net/v1"]
        }),
    )
    .await;
    assert_eq!(patch_alias.status(), 200);
    let gen_after = akhub
        .state
        .store
        .sub2api_site(&panel_url)
        .await
        .unwrap()
        .unwrap()
        .generation;
    assert_eq!(gen_before, gen_after);

    // 5. 账号指向推理域名（inference_url），刷新价格应通过别名命中 panel_url 会话并反推出四维 Token 单价。
    let acc_id =
        create_sub2api_account(&client, &akhub, &group_id, "跨域名账号", &inference_url).await;
    let sync_res = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(
        sync_res.status(),
        200,
        "账单反推同步失败: {}",
        sync_res.text().await.unwrap()
    );
    let sync_body: Value = sync_res.json().await.unwrap();
    let row = sync_body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "claude-sonnet-4-6")
        .expect("claude-sonnet-4-6 row");
    assert_eq!(row["upstream_input_price"], "3");
    assert_eq!(row["upstream_output_price"], "15");
    assert_eq!(row["upstream_cache_read_price"], "0.3");
    assert_eq!(row["upstream_cache_write_price"], "3.75");
    assert!(usage_calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        leaked_session_token.load(Ordering::SeqCst),
        0,
        "面板会话 JWT 绝不能被发送到推理别名域名"
    );
}

/// 端到端验证：New API `billing_mode: "tiered_expr"` 表达式定价通过模型单价刷新正确落库，
/// 不被占位 `model_ratio: 37.5` 污染。
#[tokio::test]
async fn new_api_tiered_expr_pricing_syncs_token_prices_end_to_end() {
    let (akhub, client) = spawn_admin().await;
    let group_id = akhub.group_id.clone();

    let new_api_app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [
                        {"id": "gpt-5.4", "object": "model"}
                    ]
                }))
            }),
        )
        .route(
            "/api/pricing",
            get(|| async {
                Json(json!({
                    "success": true,
                    "data": [
                        {
                            "model_name": "gpt-5.4",
                            "quota_type": 0,
                            "model_ratio": 37.5,
                            "completion_ratio": 1,
                            "billing_mode": "tiered_expr",
                            "billing_expr": r#"((len <= 272000)) ? (tier("0_272k", p * 2.5 + c * 15 + cr * 0.25 + cc1h * 3.125)) : (tier("272k", p * 5 + c * 22.5 + cr * 0.5 + cc1h * 6.25))"#
                        }
                    ]
                }))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new_api_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, new_api_app).await;
    });

    let create_res = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": group_id,
            "name": "tiered-expr-newapi",
            "base_url": new_api_url,
            "keys": [{"api_key": "sk-newapi-1"}],
            "preferred_protocol": "openai_chat",
            "adaptive_protocol": true,
            "multiplier_mode": "new_api",
            "new_api_user_id": "1",
            "new_api_token": "tok-newapi-1",
            "allow_private_network": true,
            "enabled": true
        }),
    )
    .await;
    assert_eq!(
        create_res.status(),
        201,
        "创建 new_api 账号失败: {}",
        create_res.text().await.unwrap()
    );
    let acc_id = create_res.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let discover = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(discover.status(), 200);

    let sync_res = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(
        sync_res.status(),
        200,
        "New API tiered_expr 价格同步失败: {}",
        sync_res.text().await.unwrap()
    );
    let sync_body: Value = sync_res.json().await.unwrap();
    let row = sync_body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "gpt-5.4")
        .expect("gpt-5.4 row");
    assert_eq!(row["upstream_input_price"], "2.5");
    assert_eq!(row["upstream_output_price"], "15");
    assert_eq!(row["upstream_cache_read_price"], "0.25");
    assert_eq!(row["upstream_cache_write_price"], "3.125");
}

/// 端到端验证：
/// 1. 保存 / 测试 Sub2API 站点会话后自动唤醒匹配该站点的全部启用账号（含托管与手动选模）完成价格同步；
/// 2. 批量同步接口 `POST /admin/api/accounts/sync-models` 同时同步托管账号模型+价格、刷新手动选模账号上游价格（不改选模）并刷新下游 Sub2API 定价。
#[tokio::test]
async fn sub2api_site_auto_triggers_sync_and_bulk_sync_refreshes_manual_and_downstream() {
    let (akhub, client) = spawn_admin().await;
    akhub::app::tasks::spawn(&akhub.state);
    let group_id = akhub.group_id.clone();
    let group_name = akhub
        .state
        .store
        .list_groups()
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.id == group_id)
        .unwrap()
        .name;

    let up_input_price = Arc::new(std::sync::Mutex::new(0.000003_f64)); // $3/M -> later $4/M
    let down_input_price = Arc::new(std::sync::Mutex::new(0.000005_f64)); // $5/M -> later $6/M
    let down_plaza_hits = Arc::new(AtomicUsize::new(0));

    let up_router = Router::new()
        .route(
            "/api/v1/auth/refresh",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "access_token": "jwt_auto_sync_1",
                        "refresh_token": "rt_auto_sync_2",
                        "expires_in": 3600
                    }
                }))
            }),
        )
        .route(
            "/api/v1/settings/public",
            get(|| async { Json(json!({ "code": 0, "data": { "custom_endpoints": [] } })) }),
        )
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "data": [
                        { "id": "model-a" },
                        { "id": "model-b" }
                    ]
                }))
            }),
        )
        .route(
            "/v1/sub2api/key",
            get(|| async { Json(json!({ "group_id": 10 })) }),
        )
        .route(
            "/api/v1/model-plaza",
            get({
                let up_input_price = Arc::clone(&up_input_price);
                move |headers: HeaderMap| {
                    let up_input_price = Arc::clone(&up_input_price);
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth != "Bearer jwt_auto_sync_1" {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({"code": 401, "message": "Authentication required"})),
                            );
                        }
                        let price = *up_input_price.lock().unwrap();
                        (
                            StatusCode::OK,
                            Json(json!({
                                "code": 0,
                                "data": {
                                    "groups": [{
                                        "id": 10,
                                        "name": "主分组",
                                        "rate_multiplier": 1.0,
                                        "models": [
                                            {
                                                "name": "model-a",
                                                "pricing": {
                                                    "billing_mode": "token",
                                                    "input_price": price,
                                                    "output_price": price * 5.0
                                                }
                                            },
                                            {
                                                "name": "model-b",
                                                "pricing": {
                                                    "billing_mode": "token",
                                                    "input_price": price,
                                                    "output_price": price * 5.0
                                                }
                                            }
                                        ]
                                    }]
                                }
                            })),
                        )
                    }
                }
            }),
        );
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_url = format!("http://{}", up_listener.local_addr().unwrap());
    let up_server = tokio::spawn(async move { axum::serve(up_listener, up_router).await.unwrap() });

    let down_router = Router::new().route(
        "/api/v1/model-plaza",
        get({
            let down_input_price = Arc::clone(&down_input_price);
            let down_plaza_hits = Arc::clone(&down_plaza_hits);
            let group_name = group_name.clone();
            move || {
                let down_input_price = Arc::clone(&down_input_price);
                let down_plaza_hits = Arc::clone(&down_plaza_hits);
                let group_name = group_name.clone();
                async move {
                    down_plaza_hits.fetch_add(1, Ordering::SeqCst);
                    let price = *down_input_price.lock().unwrap();
                    Json(json!({
                        "code": 0,
                        "data": {
                            "groups": [{
                                "id": 101,
                                "name": group_name,
                                "rate_multiplier": 0.8,
                                "models": [{
                                    "name": "model-a",
                                    "pricing": {
                                        "billing_mode": "token",
                                        "input_price": price,
                                        "output_price": price * 5.0
                                    }
                                }]
                            }]
                        }
                    }))
                }
            }
        }),
    );
    let down_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down_url = format!("http://{}", down_listener.local_addr().unwrap());
    let down_server =
        tokio::spawn(async move { axum::serve(down_listener, down_router).await.unwrap() });

    // 开启下游定价
    let set_down = client
        .put(format!("{}/admin/api/downstream-pricing", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "enabled": true,
            "base_url": down_url,
            "allow_private_network": true,
            "refresh_secs": 3600
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(set_down.status(), 200);

    // 1. 创建一个托管账号 + 一个手动选模账号（手动账号先只勾选 model-a）
    let managed_res = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": group_id,
            "name": "托管账号",
            "base_url": up_url,
            "keys": [{"api_key": "sk-managed-key"}],
            "preferred_protocol": "gemini",
            "adaptive_protocol": true,
            "multiplier_mode": "sub2api",
            "allow_private_network": true,
            "auto_sync": true,
            "enabled": true
        }),
    )
    .await;
    assert_eq!(
        managed_res.status(),
        201,
        "创建托管账号失败: {}",
        managed_res.text().await.unwrap()
    );
    let managed_id = managed_res.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let manual_res = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": group_id,
            "name": "手动选模账号",
            "base_url": up_url,
            "keys": [{"api_key": "sk-manual-key"}],
            "preferred_protocol": "gemini",
            "adaptive_protocol": true,
            "multiplier_mode": "sub2api",
            "allow_private_network": true,
            "auto_sync": false,
            "enabled": true
        }),
    )
    .await;
    assert_eq!(
        manual_res.status(),
        201,
        "创建手动账号失败: {}",
        manual_res.text().await.unwrap()
    );
    let manual_id = manual_res.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 为手动选模账号先拉一次模型目录并仅选中 model-a（此时未配会话，上游价为 NULL）
    let refresh_manual = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{manual_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(refresh_manual.status(), 200);
    let apply_manual = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{manual_id}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                { "upstream_model": "model-a", "public_name": "model-a", "selected": true },
                { "upstream_model": "model-b", "public_name": "model-b", "selected": false }
            ]
        }),
    )
    .await;
    assert_eq!(
        apply_manual.status(),
        200,
        "应用手动选模失败: {}",
        apply_manual.text().await.unwrap()
    );

    // 2. 保存 Sub2API 站点会话并测试连接：应报告触发 2 个关联启用账号，且后台自动把两个账号的上游单价都同步落库
    let save_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", akhub.base_url),
        json!({
            "base_url": up_url,
            "refresh_token": "rt_auto_sync_init"
        }),
    )
    .await;
    assert_eq!(save_res.status(), 200);

    let test_res = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites/test", akhub.base_url),
        json!({
            "base_url": up_url,
            "allow_private_network": true
        }),
    )
    .await;
    assert_eq!(test_res.status(), 200);
    let test_body: Value = test_res.json().await.unwrap();
    assert_eq!(test_body["triggered_accounts"], 2);

    // 等待后台自动同步完成（无需任何手工点刷新）
    let mut auto_synced = false;
    for _ in 0..50 {
        let managed_rows = akhub
            .state
            .store
            .list_account_models(&managed_id)
            .await
            .unwrap();
        let manual_rows = akhub
            .state
            .store
            .list_account_models(&manual_id)
            .await
            .unwrap();
        let m1_ok = managed_rows
            .iter()
            .any(|r| r.upstream_model == "model-a" && r.upstream_price.input_per_mtok.is_some());
        let m2_ok = manual_rows
            .iter()
            .any(|r| r.upstream_model == "model-a" && r.upstream_price.input_per_mtok.is_some());
        if m1_ok && m2_ok {
            auto_synced = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        auto_synced,
        "保存/测试站点会话后应自动完成关联启用账号的价格同步"
    );

    // 3. 上游涨价到 $4/M、下游涨价到 $6/M，调用批量「同步全部模型」应同时更新托管号、手动号价格与下游定价
    *up_input_price.lock().unwrap() = 0.000004_f64;
    *down_input_price.lock().unwrap() = 0.000006_f64;
    let hits_before = down_plaza_hits.load(Ordering::SeqCst);

    let bulk_res = admin_post(
        &client,
        format!("{}/admin/api/accounts/sync-models", akhub.base_url),
        json!({}),
    )
    .await;
    assert_eq!(bulk_res.status(), 200);
    let bulk_body: Value = bulk_res.json().await.unwrap();
    assert_eq!(bulk_body["managed_total"], 1);
    assert_eq!(bulk_body["managed_synced"], 1);
    assert_eq!(bulk_body["price_total"], 1);
    assert_eq!(bulk_body["price_refreshed"], 1);
    assert_eq!(bulk_body["failed"], 0);
    assert_eq!(bulk_body["downstream_synced"], true);
    assert!(
        down_plaza_hits.load(Ordering::SeqCst) > hits_before,
        "批量同步模型必须触发下游 Sub2API 定价刷新"
    );

    // 手动选模账号价格应已更新到 $4/M，且 model-b 仍保持未选中
    let manual_after = akhub
        .state
        .store
        .list_account_models(&manual_id)
        .await
        .unwrap();
    let row_a = manual_after
        .iter()
        .find(|r| r.upstream_model == "model-a")
        .unwrap();
    assert_eq!(
        row_a.upstream_price.input_per_mtok.map(|m| m.to_string()),
        Some("4".to_string())
    );
    assert!(row_a.selected);
    let row_b = manual_after
        .iter()
        .find(|r| r.upstream_model == "model-b")
        .unwrap();
    assert!(
        !row_b.selected,
        "批量刷新价格绝不能改动手动选模账号的勾选状态"
    );

    // 下游快照已更新到 $6/M * 0.8 = $4.8/M
    let group = akhub
        .state
        .store
        .list_groups()
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.id == group_id)
        .unwrap();
    let down_view = akhub.state.runtime.downstream.view();
    let sell = down_view
        .effective_sell_quote(&group, "model-a", "model-a", 1_798_000_000)
        .expect("downstream sell quote");
    assert_eq!(
        sell.input_per_mtok.map(|m| m.to_string()),
        Some("4.8".to_string())
    );

    up_server.abort();
    down_server.abort();
}

#[tokio::test]
async fn catalog_sync_serializes_two_alias_origins_sharing_a_static_panel() {
    use std::time::Duration;
    use tokio::sync::Notify;
    let (hub, client) = spawn_admin().await;
    let a = spawn_protected_sub2api(ProtectedSub2ApiState::new("a", 0.1)).await;
    let b = spawn_protected_sub2api(ProtectedSub2ApiState::new("b", 0.1)).await;
    let id_a = create_sub2api_account(&client, &hub, &hub.group_id, "first", &a).await;
    let id_b = create_sub2api_account(&client, &hub, &hub.group_id, "second", &b).await;
    let state = ProtectedSub2ApiState::new("unused", 0.07);
    let personal = "uak_fixture_catalog_alias_key";
    state.inner.lock().await.static_personal_key = Some(personal.to_string());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let router = Router::new().route(
        "/api/v1/model-plaza",
        get({
            let entered = entered.clone();
            let release = release.clone();
            let state = state.clone();
            move |headers: HeaderMap| {
                let state = state.clone();
                let release = release.clone();
                let entered = entered.clone();
                async move {
                    let result = handle_plaza(State(state.clone()), headers).await;
                    assert_eq!(result.0, StatusCode::OK);
                    entered.notify_one();
                    if state.plaza_calls.load(Ordering::SeqCst) == 1 {
                        release.notified().await;
                    }
                    result
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let panel = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let save = admin_post(
        &client,
        format!("{}/admin/api/sub2api-sites", hub.base_url),
        json!({"base_url":panel,"refresh_token":personal,"alias_urls":[a,b]}),
    )
    .await;
    assert_eq!(save.status(), 200);
    let fetch = |id: &str| {
        let url = format!("{}/admin/api/accounts/{id}/models/refresh", hub.base_url);
        let client = client.clone();
        tokio::spawn(async move { admin_post(&client, url, json!({})).await })
    };
    let first = fetch(&id_a);
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let second = fetch(&id_b);
    let overlap = tokio::time::timeout(Duration::from_millis(300), entered.notified())
        .await
        .is_ok();
    release.notify_one();
    for task in [first, second] {
        let response = tokio::time::timeout(Duration::from_secs(6), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), 200);
    }
    assert!(!overlap, "两个推理地址映射到同一个面板时也必须串行请求");
    assert_eq!(state.plaza_calls.load(Ordering::SeqCst), 2);
    assert_eq!(state.refresh_calls.load(Ordering::SeqCst), 0);
    server.abort();
}
