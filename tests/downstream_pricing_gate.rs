//! 下游 Sub2API 定价门控端到端测试：
//! 1. 验证 `downstream_pricing_token` 经主密钥加密落库，且不会随便携备份导出；
//! 2. 验证 Akhub 从模拟 Sub2API `/api/v1/admin/model-plaza` 同步分组倍率与模型价格；
//! 3. 验证上游倍率超限或 Token 绝对价倒挂时，热路径自动停调贵渠道并切换到便宜渠道；
//! 4. 验证全部候选都高于下游售价时返回 403 `multiplier_exceeded` 且 `/v1/models` 隐藏该模型。

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use akhub::app::Settings;
use akhub::domain::{Multiplier, MultiplierMode, Protocol};
use akhub::downstream;
use akhub::multiplier::probe::{ModelPriceQuote, PriceBillingMode};
use akhub::storage::store::AccountModelRow;
use axum::Json;
use axum::Router;
use axum::http::HeaderMap;
use axum::routing::get;
use common::{Behavior, FakeUpstream, TargetSpec, client, spawn_akhub_with, wire_target};
use serde_json::{Value, json};
use tokio::net::TcpListener;

async fn spawn_mock_sub2api(admin_hits: Arc<AtomicUsize>) -> String {
    let app = Router::new().route(
        "/api/v1/admin/model-plaza",
        get(move |headers: HeaderMap| {
            let hits = Arc::clone(&admin_hits);
            async move {
                let auth_ok = headers
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v == "adm-secret-token");
                if !auth_ok {
                    return (
                        axum::http::StatusCode::UNAUTHORIZED,
                        Json(json!({"error": "unauthorized"})),
                    );
                }
                hits.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::OK,
                    Json(json!({
                        "data": {
                            "groups": [
                                {
                                    "id": 77,
                                    "name": "主力",
                                    "platform": "openai",
                                    "rate_multiplier": 0.30,
                                    "models": [
                                        {
                                            "name": "gpt-test-token",
                                            "pricing": {
                                                "billing_mode": "token",
                                                "input_price": 2e-6,
                                                "output_price": 8e-6
                                            }
                                        },
                                        {
                                            "name": "gpt-test-overpriced",
                                            "pricing": {
                                                "billing_mode": "token",
                                                "input_price": 1e-6,
                                                "output_price": 2e-6
                                            }
                                        }
                                    ]
                                }
                            ]
                        }
                    })),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn downstream_sub2api_gate_filters_and_fails_over() {
    let trap = FakeUpstream::spawn().await;
    trap.fallback(Behavior::Json(
        200,
        json!({
            "id": "cmpl-trap",
            "object": "chat.completion",
            "model": "gpt-test-token",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "trap"}, "finish_reason": "stop"}]
        }),
    ));
    let cheap = FakeUpstream::spawn().await;
    cheap.fallback(Behavior::Json(
        200,
        json!({
            "id": "cmpl-cheap",
            "object": "chat.completion",
            "model": "gpt-test-token",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "cheap"}, "finish_reason": "stop"}]
        }),
    ));
    let overpriced = FakeUpstream::spawn().await;
    overpriced.fallback(Behavior::Ok);

    let admin_hits = Arc::new(AtomicUsize::new(0));
    let sub2api_url = spawn_mock_sub2api(Arc::clone(&admin_hits)).await;

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.multiplier_limit = Multiplier::parse("0.80").unwrap();
        g.downstream_group_id = Some(77);
        g.enforce_downstream_price = true;
    })
    .await;

    // 配置下游 Sub2API 定价同步（令牌必须密封且不进便携备份）。
    let cfg = downstream::Config {
        enabled: true,
        base_url: sub2api_url,
        allow_private_network: true,
        refresh_secs: 300,
        cny_per_usd: Multiplier::parse("7.2").unwrap(),
        max_stale_secs: 3600,
        peak_tz_offset_hours: 8,
        ..downstream::Config::default()
    };
    downstream::save_config(
        &hub.state.store,
        &hub.state.cipher,
        &cfg,
        Some(Some("adm-secret-token")),
    )
    .await
    .unwrap();
    let exported_settings = hub.state.store.backup_app_settings().await.unwrap();
    assert!(
        exported_settings
            .iter()
            .all(|item| item["key"] != downstream::TOKEN_KEY),
        "密封的下游管理员令牌绝不能进入便携备份"
    );

    let synced_groups = downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();
    assert_eq!(synced_groups, 1);
    assert_eq!(admin_hits.load(Ordering::SeqCst), 1);

    // 账号 A（高优先级 100，倍率 0.25 < 下游 0.30，但基准输出价 36/MTok -> 实付 9 > 下游 2.4）必须被拦。
    let trap_wired = wire_target(
        &hub,
        TargetSpec::new(
            "trap-low-mult-high-base",
            &trap.base_url,
            Protocol::OpenAiChat,
            "gpt-test-token",
            "gpt-test-token",
            100,
        )
        .multiplier(MultiplierMode::Manual, "0.25"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &trap_wired.account_id,
            &AccountModelRow {
                upstream_model: "gpt-test-token".into(),
                public_name: "gpt-test-token".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    call_price: None,
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("36").unwrap()),
                    cache_read_per_mtok: None,
                    cache_write_per_mtok: None,
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 账号 B（低优先级 50，倍率 0.25，正常基准价 2/8）应接住流量。
    let cheap_wired = wire_target(
        &hub,
        TargetSpec::new(
            "cheap-healthy",
            &cheap.base_url,
            Protocol::OpenAiChat,
            "gpt-test-token",
            "gpt-test-token",
            50,
        )
        .multiplier(MultiplierMode::Manual, "0.25"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &cheap_wired.account_id,
            &AccountModelRow {
                upstream_model: "gpt-test-token".into(),
                public_name: "gpt-test-token".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    call_price: None,
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("8").unwrap()),
                    cache_read_per_mtok: None,
                    cache_write_per_mtok: None,
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 账号 C（仅有高倍率 0.50 > 下游 0.30，虽然 < Akhub 手动上限 0.80）必须被停调。
    let _over_wired = wire_target(
        &hub,
        TargetSpec::new(
            "over-rate",
            &overpriced.base_url,
            Protocol::OpenAiChat,
            "gpt-test-overpriced",
            "gpt-test-overpriced",
            50,
        )
        .multiplier(MultiplierMode::Manual, "0.50"),
    )
    .await;

    hub.state.reload_config().await.unwrap();

    let http = client();
    // 1. 请求 gpt-test-token：必须跳过高优先级 trap，直接落到 cheap。
    let resp = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "gpt-test-token",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "cheap");
    assert_eq!(trap.requests(), 0);
    assert_eq!(cheap.requests(), 1);

    // 2. 请求 gpt-test-overpriced：唯一候选缺失上游价格（且倍率高于下游 0.30），
    //    真实调用时会先尝试按需同步上游价格（探测 `/v1/models`），仍无价后返回 403 且零推理转发。
    let resp2 = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "gpt-test-overpriced",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 403);
    let over_inference_hits = overpriced
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.path == "/v1/chat/completions")
        .count();
    assert_eq!(over_inference_hits, 0, "缺价拦截绝不能发出任何上游推理调用");
    assert!(
        overpriced
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.path == "/v1/models"),
        "真实调用命中上游缺价时应立即触发按需拉价探测"
    );

    // 3. `/v1/models` 在分组倍率上限尚未收紧前（0.50 <= 0.80）对仅因缺价被拦的模型保持放行，
    //    避免与下游 Sub2API 自动同步形成死锁；调用侧已在上方返回 403 阻止。
    let models_body: Value = http
        .get(format!("{}/v1/models", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<&str> = models_body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(names.contains(&"gpt-test-token"));
    assert!(names.contains(&"gpt-test-overpriced"));

    // 4. 管理台 API 必须准确报告被下游门控拦截的目标状态、暂停原因、份额 0 与上游 Token 单价。
    let setup_token = std::fs::read_to_string(hub.data_dir().join("setup-token"))
        .unwrap()
        .trim()
        .to_string();
    let admin = reqwest::Client::builder()
        .cookie_store(true)
        .build()
        .unwrap();
    let setup_resp = admin
        .post(format!("{}/admin/api/setup", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .header("x-akhub-setup-token", &setup_token)
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(setup_resp.status(), 200);

    let dp_get: Value = admin
        .get(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dp_get["enabled"], true);
    assert_eq!(dp_get["has_admin_token"], true);
    assert_eq!(dp_get["groups"].as_array().unwrap().len(), 1);
    assert_eq!(dp_get["groups"][0]["id"], 77);

    // PUT 更新周期但省略 admin_token 时必须保留原有密封令牌，随后 refresh 可正常拉取。
    let dp_put = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"refresh_secs": 180}))
        .send()
        .await
        .unwrap();
    assert_eq!(dp_put.status(), 200);
    let dp_put_body: Value = dp_put.json().await.unwrap();
    assert_eq!(dp_put_body["refresh_secs"], 180);
    assert_eq!(dp_put_body["has_admin_token"], true);

    let dp_refresh = admin
        .post(format!(
            "{}/admin/api/downstream-pricing/refresh",
            hub.base_url
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(dp_refresh.status(), 200);
    assert_eq!(admin_hits.load(Ordering::SeqCst), 2);

    let targets_body: Value = admin
        .get(format!(
            "{}/admin/api/targets?limit=50&offset=0",
            hub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let targets = targets_body["data"].as_array().unwrap();
    let find_target = |model: &str, acc_id: &str| {
        targets
            .iter()
            .find(|t| t["upstream_model"] == model && t["account_id"] == acc_id)
            .unwrap()
    };
    let trap_t = find_target("gpt-test-token", &trap_wired.account_id);
    assert_eq!(trap_t["status"], "downstream_price_exceeded");
    assert!(
        trap_t["pause_reason"]
            .as_str()
            .is_some_and(|s| s.contains("输出价"))
    );
    assert_eq!(trap_t["share"].as_f64().unwrap(), 0.0);

    let cheap_t = find_target("gpt-test-token", &cheap_wired.account_id);
    assert_eq!(cheap_t["status"], "active");
    assert!(cheap_t["pause_reason"].is_null());
    assert_eq!(cheap_t["share"].as_f64().unwrap(), 1.0);

    let groups_after = hub.state.store.list_groups().await.unwrap();
    assert_eq!(
        groups_after[0].multiplier_limit,
        Multiplier::parse("0.30").unwrap(),
        "启用下游门控并刷新后，分组倍率上限应自动同步为下游 0.30"
    );

    // 分组倍率上限同步为 0.30 后，0.50 > 0.30 属于明确倍率超限，`/v1/models` 必须隐藏它。
    let models_after_sync: Value = http
        .get(format!("{}/v1/models", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names_after_sync: Vec<&str> = models_after_sync["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(names_after_sync.contains(&"gpt-test-token"));
    assert!(!names_after_sync.contains(&"gpt-test-overpriced"));

    let over_t = targets
        .iter()
        .find(|t| t["upstream_model"] == "gpt-test-overpriced")
        .unwrap();
    assert_eq!(over_t["status"], "downstream_missing_price");
    assert!(
        over_t["pause_reason"]
            .as_str()
            .is_some_and(|s| s.contains("缺价严格停调"))
    );
    assert_eq!(over_t["share"].as_f64().unwrap(), 0.0);

    let overview: Value = admin
        .get(format!("{}/admin/api/overview", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(overview["target_status"]["downstream_price_exceeded"], 1);
    assert_eq!(overview["target_status"]["downstream_missing_price"], 1);
    assert_eq!(overview["target_status"]["active"], 1);

    let trap_models: Value = admin
        .get(format!(
            "{}/admin/api/accounts/{}/models",
            hub.base_url, trap_wired.account_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tm = trap_models
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "gpt-test-token")
        .unwrap();
    assert_eq!(tm["upstream_billing_mode"], "token");
    assert_eq!(tm["upstream_price_currency"], "USD");
    assert_eq!(tm["upstream_input_price"], "2");
    assert_eq!(tm["upstream_output_price"], "36");
}

#[tokio::test]
async fn mixed_v1_models_and_plaza_preserves_token_quotes() {
    let app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "data": [
                        { "id": "img-one", "per_request_pricing": { "1k": 0.04 } },
                        { "id": "gpt-mixed-token" }
                    ]
                }))
            }),
        )
        .route(
            "/api/v1/model-plaza",
            get(|| async {
                Json(json!({
                    "data": {
                        "groups": [{
                            "id": 1,
                            "name": "MixedGroup",
                            "rate_multiplier": 0.25,
                            "models": [
                                {
                                    "name": "gpt-mixed-token",
                                    "pricing": {
                                        "billing_mode": "token",
                                        "input_price": 2e-6,
                                        "output_price": 1e-5,
                                        "cache_read_price": 2e-7
                                    }
                                },
                                {
                                    "name": "img-one",
                                    "pricing": {
                                        "billing_mode": "image",
                                        "per_request_price": 0.09
                                    }
                                }
                            ]
                        }]
                    }
                }))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let base_url = format!("http://{addr}");

    let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "mixed-sub2api",
            &base_url,
            Protocol::OpenAiChat,
            "gpt-mixed-token",
            "gpt-mixed-token",
            50,
        )
        .multiplier(MultiplierMode::Sub2Api, "0.25"),
    )
    .await;
    for model in ["img-one", "gpt-mixed-token"] {
        hub.state
            .store
            .upsert_account_model(
                &wired.account_id,
                &AccountModelRow {
                    upstream_model: model.into(),
                    public_name: model.into(),
                    selected: true,
                    excluded: false,
                    missing: false,
                    upstream_call_price: None,
                    manual_call_price: None,
                    manual_token_prices: Default::default(),
                    media_capabilities: None,
                    upstream_price: ModelPriceQuote::default(),
                    discovered_at: 1,
                },
            )
            .await
            .unwrap();
    }
    hub.state.reload_config().await.unwrap();
    let account = hub
        .state
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    let report =
        akhub::discovery::refresh_call_prices(&hub.state, &account, akhub::config::Revision::Any)
            .await
            .unwrap();
    assert_eq!(report.source, "sub2api_models+plaza");

    let rows = hub
        .state
        .store
        .list_account_models(&wired.account_id)
        .await
        .unwrap();
    let img_row = rows.iter().find(|r| r.upstream_model == "img-one").unwrap();
    assert_eq!(
        img_row.upstream_call_price,
        Some(Multiplier::parse("0.04").unwrap())
    );
    let tok_row = rows
        .iter()
        .find(|r| r.upstream_model == "gpt-mixed-token")
        .unwrap();
    assert_eq!(tok_row.upstream_price.billing_mode, PriceBillingMode::Token);
    assert_eq!(
        tok_row.upstream_price.input_per_mtok,
        Some(Multiplier::parse("2").unwrap())
    );
    assert_eq!(
        tok_row.upstream_price.output_per_mtok,
        Some(Multiplier::parse("10").unwrap())
    );
    assert_eq!(
        tok_row.upstream_price.cache_read_per_mtok,
        Some(Multiplier::parse("0.2").unwrap())
    );
}

#[tokio::test]
async fn downstream_origin_change_revision_conflict_and_backup_roundtrip() {
    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.enforce_downstream_price = false;
    })
    .await;
    let setup_token = std::fs::read_to_string(hub.data_dir().join("setup-token"))
        .unwrap()
        .trim()
        .to_string();
    let admin = reqwest::Client::builder()
        .cookie_store(true)
        .build()
        .unwrap();
    let setup_resp = admin
        .post(format!("{}/admin/api/setup", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .header("x-akhub-setup-token", &setup_token)
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(setup_resp.status(), 200);

    // 1. 首次保存带 HTTPS 来源 + 令牌。
    let r1 = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "enabled": true,
            "base_url": "https://site-a.example.com",
            "admin_token": "tok-site-a"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let rev1 = r1
        .headers()
        .get("x-akhub-config-version")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let body1: Value = r1.json().await.unwrap();
    assert_eq!(body1["has_admin_token"], true);

    // 2. 用同一旧版本并发保存（未带 "*"）必须推进修订号：先保存成功，再用旧 rev1 必返 409。
    let r2 = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", &rev1)
        .json(&json!({ "refresh_secs": 120 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let r_stale = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", &rev1)
        .json(&json!({ "enabled": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_stale.status(), 409);

    // 3. 切换 base_url 到站点 B 且未传新令牌：必须自动清空旧站点令牌。
    let r_switch = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({ "base_url": "https://site-b.example.com" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_switch.status(), 200);
    let switch_body: Value = r_switch.json().await.unwrap();
    assert_eq!(switch_body["has_admin_token"], false);

    // 4. 备份恢复：保留 enforce_downstream_price=false（备份 JSON 为数字 0），且跨站恢复清除本机旧令牌。
    downstream::save_config(
        &hub.state.store,
        &hub.state.cipher,
        &downstream::Config {
            enabled: true,
            base_url: "https://site-b.example.com".into(),
            ..downstream::Config::default()
        },
        Some(Some("tok-site-b")),
    )
    .await
    .unwrap();
    let mut backup = akhub::security::backup::BackupData {
        format_version: akhub::security::backup::BACKUP_FORMAT_VERSION,
        created_at: akhub::storage::now_unix(),
        groups: hub.state.store.backup_groups().await.unwrap(),
        accounts: hub.state.store.backup_accounts().await.unwrap(),
        secrets: hub
            .state
            .store
            .backup_secrets(&hub.state.cipher)
            .await
            .unwrap(),
        account_keys: hub
            .state
            .store
            .backup_account_keys(&hub.state.cipher)
            .await
            .unwrap(),
        logical_models: hub.state.store.backup_logical_models().await.unwrap(),
        dispatch_targets: hub.state.store.backup_targets().await.unwrap(),
        account_models: hub.state.store.backup_account_models().await.unwrap(),
        app_settings: hub.state.store.backup_app_settings().await.unwrap(),
        new_api_sites: hub
            .state
            .store
            .backup_new_api_sites(&hub.state.cipher)
            .await
            .unwrap(),
        sub2api_sites: hub
            .state
            .store
            .backup_sub2api_sites(&hub.state.cipher)
            .await
            .unwrap(),
        group_key_pepper: None,
    };
    assert_eq!(backup.groups[0]["enforce_downstream_price"], json!(0));
    for item in &mut backup.app_settings {
        if item["key"] == downstream::SETTINGS_KEY {
            item["value"] = json!(
                serde_json::to_string(&downstream::Config {
                    enabled: true,
                    base_url: "https://site-c.example.com".into(),
                    ..downstream::Config::default()
                })
                .unwrap()
            );
        }
    }
    hub.state
        .store
        .import_backup(&backup, &hub.state.cipher)
        .await
        .unwrap();
    let groups = hub.state.store.list_groups().await.unwrap();
    assert!(!groups[0].enforce_downstream_price);
    let (restored_cfg, restored_tok) = downstream::load_config(&hub.state.store, &hub.state.cipher)
        .await
        .unwrap();
    assert_eq!(restored_cfg.base_url, "https://site-c.example.com");
    assert_eq!(restored_tok, None);
}

#[tokio::test]
async fn multi_tier_4k_failover_preview_while_disabled_and_strict_toggles() {
    use std::collections::BTreeMap;

    let app = Router::new().route(
        "/api/v1/model-plaza",
        get(|| async {
            Json(json!({
                "data": {
                    "groups": [{
                        "id": 88,
                        "name": "主力",
                        "platform": "gemini",
                        "rate_multiplier": 1.0,
                        "image_price_1k": 0.04,
                        "image_price_4k": 0.08,
                        "models": [
                            {
                                "name": "img-tier-e2e",
                                "pricing": {
                                    "billing_mode": "image",
                                    "per_request": 0.04
                                }
                            },
                            {
                                "name": "img-cny-e2e",
                                "pricing": {
                                    "billing_mode": "image",
                                    "per_request": 0.05
                                }
                            }
                        ]
                    }]
                }
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let plaza_url = format!("http://{addr}");

    let up_1k_only = FakeUpstream::spawn().await;
    up_1k_only.fallback(Behavior::Json(
        200,
        json!({"id": "from-1k-cheap", "choices": [{"index": 0, "message": {"role": "assistant", "content": "1k"}, "finish_reason": "stop"}]}),
    ));
    let up_4k_safe = FakeUpstream::spawn().await;
    up_4k_safe.fallback(Behavior::Json(
        200,
        json!({"id": "from-4k-safe", "choices": [{"index": 0, "message": {"role": "assistant", "content": "4k"}, "finish_reason": "stop"}]}),
    ));
    let up_cny_hi = FakeUpstream::spawn().await;
    up_cny_hi.fallback(Behavior::Json(
        200,
        json!({"id": "from-cny-hi", "choices": [{"index": 0, "message": {"role": "assistant", "content": "cny"}, "finish_reason": "stop"}]}),
    ));

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.multiplier_limit = Multiplier::parse("2.0").unwrap();
        g.downstream_group_id = Some(88);
        g.enforce_downstream_price = true;
    })
    .await;

    // 账号 A：优先级高（80），1K=0.03（合格），4K=0.10（倒挂 > 下游 0.08）。
    let a = wire_target(
        &hub,
        TargetSpec::new(
            "cheap-1k-bad-4k",
            &up_1k_only.base_url,
            Protocol::OpenAiChat,
            "img-tier-e2e",
            "img-tier-e2e",
            80,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &a.account_id,
            &AccountModelRow {
                upstream_model: "img-tier-e2e".into(),
                public_name: "img-tier-e2e".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.03").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Image,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.03").unwrap()),
                    call_price_tiers: BTreeMap::from([
                        ("1k".into(), Multiplier::parse("0.03").unwrap()),
                        ("4k".into(), Multiplier::parse("0.10").unwrap()),
                    ]),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 账号 B：优先级低（40），1K=0.04，4K=0.07（全档安全）。
    let b = wire_target(
        &hub,
        TargetSpec::new(
            "safe-4k",
            &up_4k_safe.base_url,
            Protocol::OpenAiChat,
            "img-tier-e2e",
            "img-tier-e2e",
            40,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &b.account_id,
            &AccountModelRow {
                upstream_model: "img-tier-e2e".into(),
                public_name: "img-tier-e2e".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Image,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.04").unwrap()),
                    call_price_tiers: BTreeMap::from([
                        ("1k".into(), Multiplier::parse("0.04").unwrap()),
                        ("4k".into(), Multiplier::parse("0.07").unwrap()),
                    ]),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 账号 C：CNY 0.06 vs 下游 USD 0.05（按 1:1 必拦）。
    let c = wire_target(
        &hub,
        TargetSpec::new(
            "cny-overpriced",
            &up_cny_hi.base_url,
            Protocol::OpenAiChat,
            "img-cny-e2e",
            "img-cny-e2e",
            80,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &c.account_id,
            &AccountModelRow {
                upstream_model: "img-cny-e2e".into(),
                public_name: "img-cny-e2e".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.06").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Image,
                    currency: Some("CNY".into()),
                    call_price: Some(Multiplier::parse("0.06").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 账号 D：缺失按次价格（测试 fail_closed_on_missing_price）。
    let _d = wire_target(
        &hub,
        TargetSpec::new(
            "missing-price-acc",
            &up_cny_hi.base_url,
            Protocol::OpenAiChat,
            "img-cny-e2e",
            "img-cny-e2e",
            20,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state.reload_config().await.unwrap();

    // 登录管理台。
    let admin = reqwest::Client::builder()
        .cookie_store(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(
                std::fs::read_to_string(hub.data_dir().join("setup-token"))
                    .unwrap_or_default()
                    .trim(),
            )
            .unwrap(),
        )]))
        .build()
        .unwrap();
    let setup = admin
        .post(format!("{}/admin/api/setup", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(setup.status(), 200);

    // 1. 门控未启用时保存地址并刷新 → 返回 preview_blocked，但线上流量不拦。
    let put_disabled = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "enabled": false,
            "base_url": plaza_url,
            "allow_private_network": true,
            "fail_closed_on_missing_price": true,
            "fail_closed_on_stale": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_disabled.status(), 200);

    let refreshed: Value = admin
        .post(format!(
            "{}/admin/api/downstream-pricing/refresh",
            hub.base_url
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(refreshed["enabled"], false);
    assert_eq!(refreshed["groups"].as_array().unwrap().len(), 1);
    let preview = refreshed["preview_blocked"].as_array().unwrap();
    assert!(
        preview
            .iter()
            .any(|p| p["account_name"] == "cny-overpriced" && p["kind"] == "price_exceeded"),
        "preview_blocked 应包含 CNY 1:1 超价项: {preview:?}"
    );
    assert!(
        preview
            .iter()
            .any(|p| p["account_name"] == "missing-price-acc" && p["kind"] == "missing_price"),
        "preview_blocked 应包含缺价项: {preview:?}"
    );

    // 未启用时不拦 cny-overpriced。
    let resp_off: Value = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "img-cny-e2e",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp_off["id"], "from-cny-hi");

    // 2. 启用门控（严格默认 true）→ 1K 命中 A，4K 绕过 A 命中 B；img-cny-e2e 两渠道全拦返回 403。
    let put_enabled = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "enabled": true,
            "base_url": plaza_url,
            "allow_private_network": true,
            "fail_closed_on_missing_price": true,
            "fail_closed_on_stale": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_enabled.status(), 200);

    let r1k: Value = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "img-tier-e2e",
            "size": "1024x1024",
            "messages": [{"role": "user", "content": "1k"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1k["id"], "from-1k-cheap");

    let r4k: Value = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "img-tier-e2e",
            "generationConfig": {"imageConfig": {"imageSize": "4K"}},
            "messages": [{"role": "user", "content": "4k"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r4k["id"], "from-4k-safe");

    let r_cny_strict = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "img-cny-e2e",
            "messages": [{"role": "user", "content": "cny"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_cny_strict.status(), 403);

    // 3. 关闭 fail_closed_on_missing_price → 缺价账号可放行（超价账号仍拦）。
    let put_loose_missing = admin
        .put(format!("{}/admin/api/downstream-pricing", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "fail_closed_on_missing_price": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_loose_missing.status(), 200);
    let r_cny_loose = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "img-cny-e2e",
            "messages": [{"role": "user", "content": "cny"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_cny_loose.status(), 200);
}

#[tokio::test]
async fn targets_view_blocks_overpriced_per_call_and_exposes_downstream_price() {
    let up = FakeUpstream::spawn().await;
    up.fallback(Behavior::Ok);

    let plaza_app = Router::new().route(
        "/api/v1/model-plaza",
        get(|| async {
            Json(json!({
                "data": {
                    "groups": [{
                        "id": 46,
                        "name": "openai超分生图",
                        "platform": "openai",
                        "rate_multiplier": 1.0,
                        "image_rate_independent": true,
                        "image_rate_multiplier": 1.0,
                        "image_price_1k": 0.01,
                        "image_price_2k": 0.01,
                        "image_price_4k": 0.02,
                        "models": [{
                            "name": "gpt-image-2.6",
                            "pricing": {
                                "billing_mode": "image",
                                "per_request_price": 0.06,
                                "intervals": [
                                    {"tier_label": "1K", "per_request_price": 0.01},
                                    {"tier_label": "2K", "per_request_price": 0.01},
                                    {"tier_label": "4K", "per_request_price": 0.02}
                                ]
                            }
                        }]
                    }]
                }
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plaza_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, plaza_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "openai超分生图".into();
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
        g.enforce_downstream_price = true;
    })
    .await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "极序-openai超分生图",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-image-2.6",
            "rigel-gpt-image-2.6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "rigel-gpt-image-2.6".into(),
                public_name: "gpt-image-2.6".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.03").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Image,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.03").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let cfg = downstream::Config {
        enabled: true,
        base_url: plaza_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();

    let admin = reqwest::Client::builder()
        .cookie_store(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(
                std::fs::read_to_string(hub.data_dir().join("setup-token"))
                    .unwrap_or_default()
                    .trim(),
            )
            .unwrap(),
        )]))
        .build()
        .unwrap();
    let setup = admin
        .post(format!("{}/admin/api/setup", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(setup.status(), 200);

    let targets_resp: Value = admin
        .get(format!("{}/admin/api/targets", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let row = targets_resp["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["upstream_model"] == "rigel-gpt-image-2.6")
        .expect("应返回目标行");
    assert_eq!(row["status"], "downstream_price_exceeded", "{row}");
    assert_eq!(row["downstream_call_price"], "0.01", "{row}");
}

#[tokio::test]
async fn group_multiplier_limit_auto_syncs_with_downstream_in_both_directions() {
    let rate_bps = Arc::new(std::sync::atomic::AtomicU32::new(30));
    let rate_ref = Arc::clone(&rate_bps);
    let plaza_app = Router::new().route(
        "/api/v1/model-plaza",
        get(move || {
            let r = f64::from(rate_ref.load(Ordering::SeqCst)) / 100.0;
            async move {
                Json(json!({
                    "data": {
                        "groups": [
                            {
                                "id": 11,
                                "name": "auto-sync-grp",
                                "platform": "openai",
                                "rate_multiplier": r,
                                "models": []
                            },
                            {
                                "id": 12,
                                "name": "manual-grp",
                                "platform": "openai",
                                "rate_multiplier": r,
                                "models": []
                            }
                        ]
                    }
                }))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plaza_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, plaza_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "auto-sync-grp".into();
        g.multiplier_limit = Multiplier::parse("0.80").unwrap();
        g.enforce_downstream_price = true;
    })
    .await;

    // 额外插入一个关闭下游门控的分组，验证其 multiplier_limit 不被自动覆盖。
    let manual_group = akhub::domain::Group {
        id: "grp_manual_no_sync".into(),
        name: "manual-grp".into(),
        key_prefix: "ak_m".into(),
        key_digest_hex: "deadbeef01".into(),
        multiplier_limit: Multiplier::parse("0.90").unwrap(),
        weights: akhub::domain::SchedulingWeights::default(),
        queue_capacity: 100,
        max_wait_secs: 60,
        allow_degrade: true,
        allow_managed_background: false,
        downstream_group_id: None,
        downstream_group_name: None,
        enforce_downstream_price: false,
        call_price_limit: None,
        per_call_lowest_price_first: false,
        created_at: time::OffsetDateTime::now_utc(),
    };
    hub.state.store.insert_group(&manual_group).await.unwrap();
    hub.state.reload_config().await.unwrap();

    let cfg = downstream::Config {
        enabled: true,
        base_url: plaza_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();

    // 1. 调低：0.80 → 0.30
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();
    let changed_down = downstream::sync_group_multipliers_from_downstream(&hub.state).await;
    assert_eq!(changed_down, 1);
    let groups = hub.state.store.list_groups().await.unwrap();
    assert_eq!(
        groups
            .iter()
            .find(|g| g.name == "auto-sync-grp")
            .unwrap()
            .multiplier_limit,
        Multiplier::parse("0.30").unwrap()
    );
    assert_eq!(
        groups
            .iter()
            .find(|g| g.name == "manual-grp")
            .unwrap()
            .multiplier_limit,
        Multiplier::parse("0.90").unwrap()
    );

    // 2. 调高：0.30 → 0.55
    rate_bps.store(55, Ordering::SeqCst);
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();
    let changed_up = downstream::sync_group_multipliers_from_downstream(&hub.state).await;
    assert_eq!(changed_up, 1);
    let groups = hub.state.store.list_groups().await.unwrap();
    assert_eq!(
        groups
            .iter()
            .find(|g| g.name == "auto-sync-grp")
            .unwrap()
            .multiplier_limit,
        Multiplier::parse("0.55").unwrap()
    );
    assert_eq!(
        groups
            .iter()
            .find(|g| g.name == "manual-grp")
            .unwrap()
            .multiplier_limit,
        Multiplier::parse("0.90").unwrap()
    );
}

#[tokio::test]
async fn manual_non_autosync_account_with_models_gets_auto_price_synced() {
    let up_app = Router::new().route(
        "/v1/models",
        get(|| async {
            Json(json!({
                "object": "list",
                "data": [{
                    "id": "rigel-gpt-image-2.6",
                    "object": "model",
                    "pricing": {
                        "billing_mode": "image",
                        "per_request_price": 0.03
                    }
                }]
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, up_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "openai超分生图".into();
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
    })
    .await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "manual-no-autosync",
            &up_url,
            Protocol::OpenAiChat,
            "gpt-image-2.6",
            "rigel-gpt-image-2.6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    // 确保目录里有模型但没有任何上游报价。
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "rigel-gpt-image-2.6".into(),
                public_name: "gpt-image-2.6".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote::default(),
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    let with_models = hub.state.store.account_ids_with_models().await.unwrap();
    assert!(
        with_models.contains(&wired.account_id),
        "已有模型目录但缺单价的手动账号应纳入自动价格同步集合"
    );
    let with_prices_before = hub
        .state
        .store
        .account_ids_with_upstream_prices()
        .await
        .unwrap();
    assert!(!with_prices_before.contains(&wired.account_id));

    let account = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired.account_id)
        .unwrap();
    assert!(!account.auto_sync);
    let before = Arc::clone(&hub.state.config.current());
    let report = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account,
        akhub::config::Revision::Background,
    )
    .await
    .unwrap();
    assert_eq!(report.priced_models, 1);
    assert_eq!(report.updated_models, 1);
    let installed = Arc::clone(&hub.state.config.current());
    assert!(!Arc::ptr_eq(&before, &installed));
    assert_eq!(before.version, installed.version);

    // 再拉到同一报价，不能重建快照、解密整池凭据或抹掉刚学到的端点能力。
    let keys = Arc::clone(&hub.state.runtime.credentials.current());
    let evidence = &hub.state.runtime.evidence;
    let endpoint = akhub::upstream::Endpoint::ChatCompletions;
    evidence.note_supported(&account.id, endpoint, std::time::Instant::now());
    let unchanged = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account,
        akhub::config::Revision::Background,
    )
    .await
    .unwrap();
    assert_eq!(unchanged.updated_models, 0);
    assert_eq!(unchanged.priced_models, 1);
    assert!(Arc::ptr_eq(&installed, &hub.state.config.current()));
    assert!(Arc::ptr_eq(&keys, &hub.state.runtime.credentials.current()));
    assert!(evidence.is_supported(&account.id, endpoint, std::time::Instant::now()));

    // 管理员显式同步即使报价不变，也必须校验并推进修订号。
    let expected = akhub::config::Revision::Expect(installed.version);
    let manual = akhub::discovery::refresh_call_prices(&hub.state, &account, expected)
        .await
        .unwrap();
    assert_eq!(manual.updated_models, 0);
    assert_eq!(hub.state.config.version(), installed.version + 1);
    assert!(
        akhub::discovery::refresh_call_prices(&hub.state, &account, expected)
            .await
            .is_err()
    );

    let rows = hub
        .state
        .store
        .list_account_models(&wired.account_id)
        .await
        .unwrap();
    assert_eq!(
        rows[0].upstream_call_price,
        Some(Multiplier::parse("0.03").unwrap())
    );
}

#[tokio::test]
async fn independent_image_rate_survives_group_multiplier_sync_and_patch_realigns_limit() {
    let up = FakeUpstream::spawn().await;
    up.fallback(Behavior::Json(
        200,
        json!({
            "id": "cmpl-img-ok",
            "object": "chat.completion",
            "model": "gpt-image-2",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]
        }),
    ));

    let plaza_app = Router::new().route(
        "/api/v1/model-plaza",
        get(|| async {
            Json(json!({
                "data": {
                    "groups": [{
                        "id": 91,
                        "name": "mixed-img-grp",
                        "platform": "openai",
                        "rate_multiplier": 0.20,
                        "image_rate_independent": true,
                        "image_rate_multiplier": 1.0,
                        "models": [{
                            "name": "gpt-image-2",
                            "pricing": {
                                "billing_mode": "image",
                                "per_request_price": 0.02,
                                "intervals": [
                                    {"tier_label": "1K", "per_request_price": 0.02},
                                    {"tier_label": "4K", "per_request_price": 0.06}
                                ]
                            }
                        }]
                    }]
                }
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plaza_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, plaza_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "mixed-img-grp".into();
        g.multiplier_limit = Multiplier::parse("1.50").unwrap();
        g.enforce_downstream_price = true;
    })
    .await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "img-1x-acc",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-image-2",
            "gpt-image-2",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "gpt-image-2".into(),
                public_name: "gpt-image-2".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.015").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Image,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.015").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let cfg = downstream::Config {
        enabled: true,
        base_url: plaza_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();
    assert_eq!(
        downstream::sync_group_multipliers_from_downstream(&hub.state).await,
        1
    );
    let group_id = hub.state.store.list_groups().await.unwrap()[0].id.clone();
    assert_eq!(
        hub.state.store.list_groups().await.unwrap()[0].multiplier_limit,
        Multiplier::parse("0.20").unwrap(),
        "普通分组倍率应已自动同步为 0.20"
    );

    // 1. 路由转发：1.0x 图片账号（单价 0.015 <= 0.02）不得被普通倍率 0.20 拦截。
    let resp: Value = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "gpt-image-2",
            "messages": [{"role": "user", "content": "draw"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["id"], "cmpl-img-ok");

    // 2. /v1/models 应正常列出 gpt-image-2。
    let models_body: Value = client()
        .get(format!("{}/v1/models", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        models_body["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "gpt-image-2"),
        "独立图片倍率模型应在 /v1/models 中可见: {models_body}"
    );

    // 3. 管理台目标状态应为 active；且仅改 multiplier_limit 保存时仍保持与下游 0.20 对齐。
    let admin = reqwest::Client::builder()
        .cookie_store(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(
                std::fs::read_to_string(hub.data_dir().join("setup-token"))
                    .unwrap_or_default()
                    .trim(),
            )
            .unwrap(),
        )]))
        .build()
        .unwrap();
    assert_eq!(
        admin
            .post(format!("{}/admin/api/setup", hub.base_url))
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", "*")
            .json(&json!({"username": "admin", "password": "correct horse battery"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let targets: Value = admin
        .get(format!("{}/admin/api/targets", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let row = targets["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["upstream_model"] == "gpt-image-2")
        .unwrap();
    assert_eq!(row["status"], "active", "{row}");

    // 3b. 分组列表告警不得把独立图片倍率的可用目标误判为"调度目标当前全部不可用"。
    let groups_resp: Value = admin
        .get(format!("{}/admin/api/groups", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let group_row = groups_resp["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["id"] == group_id)
        .expect("应返回分组行");
    let alert_texts: Vec<&str> = group_row["alerts"]
        .as_array()
        .expect("分组行应包含 alerts 数组")
        .iter()
        .map(|a| a["text"].as_str().expect("告警对象应包含字符串字段 text"))
        .collect();
    assert!(
        !alert_texts
            .iter()
            .any(|msg| msg.contains("全部不可用") || msg.contains("倍率")),
        "独立图片倍率可用目标不应触发分组不可用或倍率告警: {alert_texts:?}"
    );

    // 3c. 无关字段 PATCH（如 queue_capacity）不应覆盖后台已同步的 multiplier_limit。
    let patched_queue: Value = admin
        .patch(format!("{}/admin/api/groups/{group_id}", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({ "queue_capacity": 88 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched_queue["queue_capacity"], 88);
    assert_eq!(
        patched_queue["multiplier_limit"], "0.2",
        "无关字段 PATCH 应保留最新同步的 multiplier_limit"
    );

    let patched: Value = admin
        .patch(format!("{}/admin/api/groups/{group_id}", hub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({ "multiplier_limit": "0.99" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        patched["multiplier_limit"], "0.2",
        "开启下游门控且命中下游分组时，保存 multiplier_limit 应立即对齐下游有效倍率"
    );
}

#[tokio::test]
async fn manual_probe_transient_503_is_not_classified_as_unsupported_pricing() {
    let flaky_app =
        Router::new().fallback(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, flaky_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "flaky-grp".into();
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
    })
    .await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "flaky-manual",
            &up_url,
            Protocol::OpenAiChat,
            "gpt-image-2.6",
            "gpt-image-2.6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    let account = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired.account_id)
        .unwrap();
    let err = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account,
        akhub::config::Revision::Background,
    )
    .await
    .expect_err("全部探测 503 应返回错误");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("自动探测上游价格临时失败") && !msg.contains("未能从上游自动获取按次价格"),
        "503 临时故障不得归类为不支持定价接口: {msg}"
    );
}

#[tokio::test]
async fn manual_probe_404_is_unsupported_and_tiered_only_v1_models_pricing_succeeds() {
    // 1) 全部端点返回 404 时，应判定为不支持自动定价，不得误归类为瞬态故障。
    let app_404 = Router::new().fallback(|| async { axum::http::StatusCode::NOT_FOUND });
    let listener_404 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_404 = format!("http://{}", listener_404.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener_404, app_404).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "probe-404-grp".into();
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
    })
    .await;

    let wired_404 = wire_target(
        &hub,
        TargetSpec::new(
            "manual-404",
            &url_404,
            Protocol::OpenAiChat,
            "gpt-image-2.6",
            "gpt-image-2.6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    let account_404 = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired_404.account_id)
        .unwrap();
    let err = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account_404,
        akhub::config::Revision::Background,
    )
    .await
    .expect_err("全部 404 应返回不支持定价错误");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("未能从上游自动获取按次价格") && !msg.contains("自动探测上游价格临时失败"),
        "404 不得被包装文案误判为瞬态失败: {msg}"
    );

    // 2) `/v1/models` 仅返回按尺寸分档（无顶层 per_request_price）时，Manual 模式也必须识别为已含按次价并保存。
    let tiered_only_app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [{
                        "id": "tiered-img-model",
                        "object": "model",
                        "pricing": {
                            "billing_mode": "image",
                            "by_size": {
                                "1K": 0.015,
                                "4K": 0.04
                            }
                        }
                    }]
                }))
            }),
        )
        .fallback(|| async { axum::http::StatusCode::NOT_FOUND });
    let listener_tiered = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_tiered = format!("http://{}", listener_tiered.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener_tiered, tiered_only_app).await;
    });

    let wired_tiered = wire_target(
        &hub,
        TargetSpec::new(
            "manual-tiered-only",
            &url_tiered,
            Protocol::OpenAiChat,
            "tiered-img-model",
            "tiered-img-model",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired_tiered.account_id,
            &AccountModelRow {
                upstream_model: "tiered-img-model".into(),
                public_name: "tiered-img-model".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote::default(),
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    let account_tiered = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired_tiered.account_id)
        .unwrap();
    let report = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account_tiered,
        akhub::config::Revision::Background,
    )
    .await
    .unwrap();
    assert_eq!(report.priced_models, 1);
    let rows = hub
        .state
        .store
        .list_account_models(&wired_tiered.account_id)
        .await
        .unwrap();
    assert_eq!(
        rows[0].upstream_price.call_price_tiers.get("1k").copied(),
        Some(Multiplier::parse("0.015").unwrap())
    );
    assert_eq!(
        rows[0].upstream_price.call_price_tiers.get("4k").copied(),
        Some(Multiplier::parse("0.04").unwrap())
    );

    // 3) 当 `/v1/models` 同时包含纯分档按次模型与按 token 模型时，应直接短路，不打后续回退探测端点。
    let fallback_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fallback_hits_ref = Arc::clone(&fallback_hits);
    let tiered_plus_token_app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [
                        {
                            "id": "tiered-img-model",
                            "object": "model",
                            "pricing": {
                                "billing_mode": "image",
                                "by_size": {
                                    "1K": 0.015,
                                    "4K": 0.04
                                }
                            }
                        },
                        {
                            "id": "gpt-4o",
                            "object": "model",
                            "pricing": {
                                "billing_mode": "token",
                                "input_price_per_million": 2.5,
                                "output_price_per_million": 10.0
                            }
                        }
                    ]
                }))
            }),
        )
        .fallback(move || {
            let hits = Arc::clone(&fallback_hits_ref);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                axum::http::StatusCode::NOT_FOUND
            }
        });
    let listener_combo = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_combo = format!("http://{}", listener_combo.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener_combo, tiered_plus_token_app).await;
    });
    let wired_combo = wire_target(
        &hub,
        TargetSpec::new(
            "manual-tiered-combo",
            &url_combo,
            Protocol::OpenAiChat,
            "tiered-img-model",
            "tiered-img-model",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired_combo.account_id,
            &AccountModelRow {
                upstream_model: "tiered-img-model".into(),
                public_name: "tiered-img-model".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote::default(),
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    let account_combo = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired_combo.account_id)
        .unwrap();
    let report_combo = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account_combo,
        akhub::config::Revision::Background,
    )
    .await
    .unwrap();
    assert_eq!(report_combo.priced_models, 1);
    assert_eq!(
        fallback_hits.load(Ordering::SeqCst),
        0,
        "同时具备纯分档按次价与 token 价时应直接短路，不再打后续探测端点"
    );
}

#[tokio::test]
async fn token_missing_price_fail_closed_manual_override_and_effective_price_allow_e2e() {
    let up = FakeUpstream::spawn().await;
    up.fallback(Behavior::Json(
        200,
        json!({
            "id": "cmpl-ds-manual-ok",
            "object": "chat.completion",
            "model": "deepseek-v4.1-flash-1017",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]
        }),
    ));

    // 下游 DeepSeek教学（0.60x）：基础入 $2 / 出 $8 / 缓读 $0.04 -> 折后售价 入 $1.20 / 出 $4.80 / 缓读 $0.024。
    let plaza_app = Router::new().route(
        "/api/v1/model-plaza",
        get(|| async {
            Json(json!({
                "data": {
                    "groups": [{
                        "id": 52,
                        "name": "DeepSeek教学",
                        "platform": "deepseek",
                        "rate_multiplier": 0.60,
                        "models": [{
                            "name": "deepseek-v4.1-flash-1017",
                            "pricing": {
                                "billing_mode": "token",
                                "pricing_currency": "USD",
                                "input_price": 2e-6,
                                "output_price": 8e-6,
                                "cache_read_price": 4e-8
                            }
                        }]
                    }]
                }
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plaza_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, plaza_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "DeepSeek教学".into();
        g.multiplier_limit = Multiplier::parse("0.60").unwrap();
        g.enforce_downstream_price = true;
    })
    .await;

    // 账号倍率 1.0x（高于分组倍率 0.60x），初始无任何上游 Token 报价。
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "pojia-manual-rescue",
            &up.base_url,
            Protocol::OpenAiChat,
            "deepseek-v4.1-flash-1017",
            "deepseek-v4.1-flash-1017",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "deepseek-v4.1-flash-1017".into(),
                public_name: "deepseek-v4.1-flash-1017".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote::default(),
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let cfg = downstream::Config {
        enabled: true,
        base_url: plaza_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    assert!(cfg.fail_closed_on_missing_price);
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();

    let admin = reqwest::Client::builder()
        .cookie_store(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(
                std::fs::read_to_string(hub.data_dir().join("setup-token"))
                    .unwrap_or_default()
                    .trim(),
            )
            .unwrap(),
        )]))
        .build()
        .unwrap();
    assert_eq!(
        admin
            .post(format!("{}/admin/api/setup", hub.base_url))
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", "*")
            .json(&json!({"username": "admin", "password": "correct horse battery"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // 1. 缺失上游 Token 基础价时：调度视图与模型管理均标记缺价严格停调，且网关拒绝路由。
    let models_before: Value = admin
        .get(format!(
            "{}/admin/api/accounts/{}/models",
            hub.base_url, wired.account_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mrow_before = models_before
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "deepseek-v4.1-flash-1017")
        .unwrap();
    assert_eq!(
        mrow_before["downstream_price_status"], "missing_price",
        "{mrow_before}"
    );
    assert_eq!(
        mrow_before["downstream_input_price"], "1.2",
        "{mrow_before}"
    );
    assert_eq!(
        mrow_before["downstream_output_price"], "4.8",
        "{mrow_before}"
    );

    // 1b. 再接入一个低倍率（0.25x <= 0.60x）但同样缺上游 Token 价的账号（模拟 pojia.cc），
    //     确认调度视图直接显示 `downstream_missing_price`（缺价严格停调）。
    let wired_low = wire_target(
        &hub,
        TargetSpec::new(
            "pojia-low-mult-unpriced",
            &up.base_url,
            Protocol::OpenAiChat,
            "deepseek-v4.1-flash-1017",
            "deepseek-v4.1-flash-1017",
            20,
        )
        .multiplier(MultiplierMode::Manual, "0.25"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired_low.account_id,
            &AccountModelRow {
                upstream_model: "deepseek-v4.1-flash-1017".into(),
                public_name: "deepseek-v4.1-flash-1017".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote::default(),
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let targets_before: Value = admin
        .get(format!("{}/admin/api/targets", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let trow_low = targets_before["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["account_id"] == wired_low.account_id)
        .unwrap();
    assert_eq!(trow_low["status"], "downstream_missing_price", "{trow_low}");
    assert!(
        trow_low["price_block_reason"]
            .as_str()
            .unwrap_or_default()
            .contains("缺价严格停调"),
        "{trow_low}"
    );

    let blocked_resp = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "deepseek-v4.1-flash-1017",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_resp.status(), 403);

    // 2. 管理员通过模型管理手动填写上游 Token 基准价（入 $0.8 / 出 $3.2 / 缓读 $0.02），
    //    尽管账号倍率 1.0x > 分组倍率 0.60x，但折后实付 $0.8/$3.2/$0.02 <= 下游 $1.2/$4.8/$0.024，必须放行！
    let apply_resp = admin
        .post(format!(
            "{}/admin/api/accounts/{}/models/apply",
            hub.base_url, wired.account_id
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "changes": [{
                "upstream_model": "deepseek-v4.1-flash-1017",
                "manual_input_price": "0.8",
                "manual_output_price": "3.2",
                "manual_cache_read_price": "0.02"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), 200);
    let models_after: Value = apply_resp.json().await.unwrap();
    let mrow_after = models_after
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "deepseek-v4.1-flash-1017")
        .unwrap();
    assert_eq!(mrow_after["downstream_price_status"], "ok", "{mrow_after}");
    assert_eq!(mrow_after["manual_input_price"], "0.8", "{mrow_after}");
    assert_eq!(mrow_after["effective_input_price"], "0.8", "{mrow_after}");
    assert_eq!(mrow_after["effective_output_price"], "3.2", "{mrow_after}");

    let targets_after: Value = admin
        .get(format!("{}/admin/api/targets", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let trow = targets_after["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["account_id"] == wired.account_id)
        .unwrap();
    assert_eq!(trow["status"], "active", "{trow}");
    assert_eq!(trow["token_price_source"], "manual", "{trow}");
    assert_eq!(trow["effective_input_price"], "0.8", "{trow}");
    assert_eq!(trow["effective_output_price"], "3.2", "{trow}");
    assert_eq!(trow["downstream_input_price"], "1.2", "{trow}");
    assert_eq!(trow["downstream_output_price"], "4.8", "{trow}");

    // 3. 真实请求必须通过倍率终检并成功返回 200。
    let ok_resp: Value = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "deepseek-v4.1-flash-1017",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ok_resp["id"], "cmpl-ds-manual-ok");

    // 4. 若管理员调高手动输出价至 $5.5（实付 $5.5 > 下游 $4.8），调度视图应立即标为超下游售价并停调。
    let over_apply = admin
        .post(format!(
            "{}/admin/api/accounts/{}/models/apply",
            hub.base_url, wired.account_id
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "changes": [{
                "upstream_model": "deepseek-v4.1-flash-1017",
                "manual_output_price": "5.5"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(over_apply.status(), 200);
    let targets_over: Value = admin
        .get(format!("{}/admin/api/targets", hub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let trow_over = targets_over["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["account_id"] == wired.account_id)
        .unwrap();
    assert_eq!(
        trow_over["status"], "downstream_price_exceeded",
        "{trow_over}"
    );
    assert!(
        trow_over["price_block_reason"]
            .as_str()
            .unwrap_or_default()
            .contains("输出价"),
        "{trow_over}"
    );

    // 5. POST /admin/api/accounts/:id/models 局部更新手动 Token 单价时，
    //    省略的维度必须保留既有覆盖，仅显式传 null/"" 时清空。
    let partial_post = admin
        .post(format!(
            "{}/admin/api/accounts/{}/models",
            hub.base_url, wired.account_id
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "upstream_model": "deepseek-v4.1-flash-1017",
            "manual_input_price": "0.75"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(partial_post.status(), 204);
    let models_after_partial: Value = admin
        .get(format!(
            "{}/admin/api/accounts/{}/models",
            hub.base_url, wired.account_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mrow_partial = models_after_partial
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "deepseek-v4.1-flash-1017")
        .unwrap();
    assert_eq!(mrow_partial["manual_input_price"], "0.75", "{mrow_partial}");
    assert_eq!(
        mrow_partial["manual_output_price"], "5.5",
        "省略 manual_output_price 时必须保留原有覆盖: {mrow_partial}"
    );
    assert_eq!(
        mrow_partial["manual_cache_read_price"], "0.02",
        "省略 manual_cache_read_price 时必须保留原有覆盖: {mrow_partial}"
    );

    let clear_output_post = admin
        .post(format!(
            "{}/admin/api/accounts/{}/models",
            hub.base_url, wired.account_id
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "upstream_model": "deepseek-v4.1-flash-1017",
            "manual_output_price": null
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(clear_output_post.status(), 204);
    let models_after_clear: Value = admin
        .get(format!(
            "{}/admin/api/accounts/{}/models",
            hub.base_url, wired.account_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mrow_cleared = models_after_clear
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "deepseek-v4.1-flash-1017")
        .unwrap();
    assert_eq!(mrow_cleared["manual_input_price"], "0.75", "{mrow_cleared}");
    assert!(
        mrow_cleared["manual_output_price"].is_null(),
        "显式传 null 时必须清空 manual_output_price: {mrow_cleared}"
    );
    assert_eq!(
        mrow_cleared["manual_cache_read_price"], "0.02",
        "{mrow_cleared}"
    );
}

#[tokio::test]
async fn missing_price_listed_in_v1_models_blocked_on_call_and_no_cross_group_fallback() {
    use std::sync::Mutex;

    let up = FakeUpstream::spawn().await;
    up.fallback(Behavior::Ok);

    // 模拟 Sub2API 有两个同名异价的生图分组 + 一个文本分组：
    // - group 46 (`openai超分生图`): gpt-image-2.5-flare = $0.01
    // - group 47 (`openai原生生图`): 暂未收录 gpt-image-2.5-flare（严禁借用 group 46 的 $0.01！）
    // - group 61 (`claude-vibecoding`): 仅有 claude-sonnet-5（缺少 claude-sonnet-5-6），
    //   另有 gpt-known-overpriced 与 gpt-missing-upstream。
    let plaza_payload = Arc::new(Mutex::new(json!({
        "data": {
            "groups": [
                {
                    "id": 46,
                    "name": "openai超分生图",
                    "platform": "openai",
                    "rate_multiplier": 1.0,
                    "models": [
                        {
                            "name": "gpt-image-2.5-flare",
                            "pricing": {
                                "billing_mode": "image",
                                "per_request_price": 0.01
                            }
                        }
                    ]
                },
                {
                    "id": 47,
                    "name": "openai原生生图",
                    "platform": "openai",
                    "rate_multiplier": 1.0,
                    "models": []
                },
                {
                    "id": 61,
                    "name": "claude-vibecoding",
                    "platform": "anthropic",
                    "rate_multiplier": 0.78,
                    "models": [
                        {
                            "name": "gpt-missing-upstream",
                            "pricing": {
                                "billing_mode": "token",
                                "input_price": 2e-6,
                                "output_price": 10e-6
                            }
                        },
                        {
                            "name": "gpt-known-overpriced",
                            "pricing": {
                                "billing_mode": "token",
                                "input_price": 2e-6,
                                "output_price": 10e-6
                            }
                        }
                    ]
                }
            ]
        }
    })));
    let plaza_state = Arc::clone(&plaza_payload);
    let app = Router::new().route(
        "/api/v1/model-plaza",
        get(move || {
            let p = Arc::clone(&plaza_state);
            async move { Json(p.lock().unwrap().clone()) }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sub2api_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "claude-vibecoding".into();
        g.multiplier_limit = Multiplier::parse("0.78").unwrap();
        g.downstream_group_id = Some(61);
        g.enforce_downstream_price = true;
    })
    .await;

    let cfg = downstream::Config {
        enabled: true,
        base_url: sub2api_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();

    // 1. 下游缺价模型 claude-sonnet-5-6（上游已有合理价，倍率 0.55 <= 0.78）
    let w_down_miss = wire_target(
        &hub,
        TargetSpec::new(
            "acc-down-miss",
            &up.base_url,
            Protocol::OpenAiChat,
            "claude-sonnet-5-6",
            "claude-sonnet-5-6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &w_down_miss.account_id,
            &AccountModelRow {
                upstream_model: "claude-sonnet-5-6".into(),
                public_name: "claude-sonnet-5-6".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("10").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 2. 上游缺价模型 gpt-missing-upstream（下游有价，上游无价，倍率 0.55 <= 0.78）
    let _w_up_miss = wire_target(
        &hub,
        TargetSpec::new(
            "acc-up-miss",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-missing-upstream",
            "gpt-missing-upstream",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;

    // 3. 已知倒挂模型 gpt-known-overpriced（上下游均有价，但上游实付 0.55*40=22 > 下游 0.78*10=7.8）
    let w_over = wire_target(
        &hub,
        TargetSpec::new(
            "acc-known-over",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-known-overpriced",
            "gpt-known-overpriced",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &w_over.account_id,
            &AccountModelRow {
                upstream_model: "gpt-known-overpriced".into(),
                public_name: "gpt-known-overpriced".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("40").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 4. 同名异价验证：在 Akhub 中构造指向 group 47（openai原生生图）的 Group，
    //    确认绝不会跨组借用 group 46（openai超分生图）的 $0.01 价格。
    let mut native_img_group = hub.state.config.current().groups[0].group.clone();
    native_img_group.name = "openai原生生图".into();
    native_img_group.downstream_group_id = Some(47);
    assert!(
        hub.state
            .runtime
            .downstream
            .view()
            .display_sell_quote(
                &native_img_group,
                "gpt-image-2.5-flare",
                "gpt-image-2.5-flare",
                1_798_000_000,
            )
            .is_none(),
        "不得跨组借用同名异价分组的价格"
    );

    hub.state.reload_config().await.unwrap();

    let http = client();
    // `/v1/models` 必须放行下游缺价与上游缺价模型，同时隐藏已知倒挂模型。
    let models_body: Value = http
        .get(format!("{}/v1/models", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<&str> = models_body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(
        names.contains(&"claude-sonnet-5-6"),
        "下游缺价模型必须在 /v1/models 放行: {names:?}"
    );
    assert!(
        names.contains(&"gpt-missing-upstream"),
        "上游缺价模型必须在 /v1/models 放行: {names:?}"
    );
    assert!(
        !names.contains(&"gpt-known-overpriced"),
        "已知价格倒挂模型仍须在 /v1/models 隐藏: {names:?}"
    );

    // 真实调用时：同步后仍缺价，必须阻止（403）且发出 0 次推理请求。
    for model in [
        "claude-sonnet-5-6",
        "gpt-missing-upstream",
        "gpt-known-overpriced",
    ] {
        let resp = http
            .post(format!("{}/v1/chat/completions", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&json!({
                "model": model,
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403, "模型 {model} 调用时应被阻止");
    }
    let chat_hits = up
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.path == "/v1/chat/completions")
        .count();
    assert_eq!(chat_hits, 0, "缺价与倒挂模型绝不能发出上游推理请求");
}

#[tokio::test]
async fn real_call_triggers_on_demand_sync_for_downstream_upstream_both_and_coalesces() {
    use std::sync::Mutex;
    use std::time::Duration;

    let up = FakeUpstream::spawn().await;
    up.fallback(Behavior::Json(
        200,
        json!({
            "id": "cmpl-ok",
            "object": "chat.completion",
            "model": "ok",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "synced-ok"}, "finish_reason": "stop"}]
        }),
    ));

    let plaza_hits = Arc::new(AtomicUsize::new(0));
    let plaza_delay_ms = Arc::new(AtomicUsize::new(0));
    let plaza_models = Arc::new(Mutex::new(vec![json!({
        "name": "claude-opus-5-6",
        "pricing": {
            "billing_mode": "token",
            "input_price": 4e-6,
            "output_price": 20e-6
        }
    })]));

    let hits_c = Arc::clone(&plaza_hits);
    let delay_c = Arc::clone(&plaza_delay_ms);
    let models_c = Arc::clone(&plaza_models);
    let sub2api_app = Router::new().route(
        "/api/v1/model-plaza",
        get(move || {
            let hits = Arc::clone(&hits_c);
            let delay = Arc::clone(&delay_c);
            let models = Arc::clone(&models_c);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let ms = delay.load(Ordering::SeqCst);
                if ms > 0 {
                    tokio::time::sleep(Duration::from_millis(ms as u64)).await;
                }
                let list = models.lock().unwrap().clone();
                Json(json!({
                    "data": {
                        "groups": [{
                            "id": 61,
                            "name": "claude-vibecoding",
                            "platform": "anthropic",
                            "rate_multiplier": 0.78,
                            "models": list
                        }]
                    }
                }))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sub2api_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, sub2api_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "claude-vibecoding".into();
        g.multiplier_limit = Multiplier::parse("0.78").unwrap();
        g.downstream_group_id = Some(61);
        g.enforce_downstream_price = true;
    })
    .await;
    // 测试内用可控冷却，既能验证冷却防抖又能快速跑完多场景。
    hub.state
        .price_sync
        .set_cooldowns(Duration::from_secs(60), Duration::from_secs(60));

    let cfg = downstream::Config {
        enabled: true,
        base_url: sub2api_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();
    downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();
    assert_eq!(plaza_hits.load(Ordering::SeqCst), 1);

    // 场景 A：仅下游缺价（claude-sonnet-5-6 上游已有价，下游广场随后补齐）
    let w_a = wire_target(
        &hub,
        TargetSpec::new(
            "acc-down-only",
            &up.base_url,
            Protocol::OpenAiChat,
            "claude-sonnet-5-6",
            "claude-sonnet-5-6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &w_a.account_id,
            &AccountModelRow {
                upstream_model: "claude-sonnet-5-6".into(),
                public_name: "claude-sonnet-5-6".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("10").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    // 场景 B：仅上游缺价（claude-opus-5-6 下游已有价，上游无 account_models 报价）
    let w_b = wire_target(
        &hub,
        TargetSpec::new(
            "acc-up-only",
            &up.base_url,
            Protocol::OpenAiChat,
            "claude-opus-5-6",
            "claude-opus-5-6",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;

    // 场景 C：上下游双侧缺价（claude-fable-5-2）
    let w_c = wire_target(
        &hub,
        TargetSpec::new(
            "acc-both-miss",
            &up.base_url,
            Protocol::OpenAiChat,
            "claude-fable-5-2",
            "claude-fable-5-2",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;

    // 场景 D：真无价模型（验证并发单飞合并 + 冷却防抖）
    let _w_d = wire_target(
        &hub,
        TargetSpec::new(
            "acc-truly-unpriced",
            &up.base_url,
            Protocol::OpenAiChat,
            "model-truly-unpriced",
            "model-truly-unpriced",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;

    hub.state.reload_config().await.unwrap();
    let http = client();

    // --- 验证场景 A：下游广场刚刚新增 claude-sonnet-5-6，首次真实调用必须立即同步并成功 ---
    plaza_models.lock().unwrap().push(json!({
        "name": "claude-sonnet-5-6",
        "pricing": {
            "billing_mode": "token",
            "input_price": 2e-6,
            "output_price": 10e-6
        }
    }));
    let resp_a = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "claude-sonnet-5-6",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_a.status(), 200, "下游按需同步后首次调用应直接成功");
    assert_eq!(plaza_hits.load(Ordering::SeqCst), 2);

    // --- 验证场景 B：仅上游缺价，上游 `/v1/models` 有价，首次真实调用必须立即同步并成功 ---
    up.set_models(Some(json!({
        "data": [
            {
                "id": "claude-opus-5-6",
                "pricing": {
                    "billing_mode": "token",
                    "input_price": 4e-6,
                    "output_price": 20e-6
                }
            },
            {
                "id": "claude-fable-5-2",
                "pricing": {
                    "billing_mode": "token",
                    "input_price": 8e-6,
                    "output_price": 40e-6
                }
            }
        ]
    })));
    let resp_b = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "claude-opus-5-6",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_b.status(), 200, "上游按需同步后首次调用应直接成功");
    // 确认同步到的上游报价已落库进 account_models（哪怕原目标是手动绑定的）。
    let b_rows = hub
        .state
        .store
        .list_account_models(&w_b.account_id)
        .await
        .unwrap();
    assert!(
        b_rows
            .iter()
            .any(|r| r.upstream_model == "claude-opus-5-6" && r.upstream_price.has_token_prices()),
        "按需上游同步应将手动目标的价格写入 account_models: {b_rows:?}"
    );

    // --- 验证场景 C：上下游双侧缺价，清冷却后翻转下游广场，首次真实调用并行同步双侧并直接成功 ---
    hub.state.price_sync.clear_downstream_cooldown();
    plaza_models.lock().unwrap().push(json!({
        "name": "claude-fable-5-2",
        "pricing": {
            "billing_mode": "token",
            "input_price": 8e-6,
            "output_price": 40e-6
        }
    }));
    let resp_c = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "claude-fable-5-2",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp_c.status(),
        200,
        "双侧缺价并行按需同步后首次调用应直接成功"
    );
    let c_rows = hub
        .state
        .store
        .list_account_models(&w_c.account_id)
        .await
        .unwrap();
    assert!(
        c_rows
            .iter()
            .any(|r| r.upstream_model == "claude-fable-5-2" && r.upstream_price.has_token_prices())
    );

    // --- 验证场景 D：5 并发真无价请求 -> 单飞合并（只打 1 次下游广场）+ 随后冷却期内 0 次重复探测 ---
    hub.state.price_sync.clear_downstream_cooldown();
    hub.state.price_sync.clear_all_upstream_cooldowns();
    let hits_before_burst = plaza_hits.load(Ordering::SeqCst);
    plaza_delay_ms.store(80, Ordering::SeqCst);
    let burst: Vec<_> = (0..5)
        .map(|_| {
            let http = http.clone();
            let url = format!("{}/v1/chat/completions", hub.base_url);
            let key = hub.key.clone();
            async move {
                http.post(url)
                    .bearer_auth(key)
                    .json(&json!({
                        "model": "model-truly-unpriced",
                        "messages": [{"role": "user", "content": "hi"}]
                    }))
                    .send()
                    .await
                    .unwrap()
                    .status()
            }
        })
        .collect();
    let statuses = futures::future::join_all(burst).await;
    assert!(
        statuses.iter().all(|s| *s == 403),
        "真无价模型同步后仍须全部拦截: {statuses:?}"
    );
    assert_eq!(
        plaza_hits.load(Ordering::SeqCst) - hits_before_burst,
        1,
        "5 并发缺价请求必须单飞合并为恰好 1 次下游广场拉取"
    );

    // 冷却期内再来第 6 次请求：立即返回 403，不再打下游广场。
    let resp_6 = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "model-truly-unpriced",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_6.status(), 403);
    assert_eq!(
        plaza_hits.load(Ordering::SeqCst) - hits_before_burst,
        1,
        "冷却期内不应重复触发下游广场同步"
    );
}

#[tokio::test]
async fn queue_capacity_zero_skips_sync_wait_and_triggers_background() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    let plaza_hits = Arc::new(AtomicUsize::new(0));
    let plaza_hits_srv = Arc::clone(&plaza_hits);
    let sub2api_app = axum::Router::new().route(
        "/api/v1/model-plaza",
        axum::routing::get(move || {
            let hits = Arc::clone(&plaza_hits_srv);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(300)).await;
                axum::Json(json!({
                    "data": {
                        "groups": [{
                            "id": 71,
                            "name": "claude-noqueue",
                            "rate_multiplier": 0.78,
                            "models": [{
                                "id": "claude-queue-zero",
                                "pricing": {
                                    "billing_mode": "token",
                                    "input_price": 0.000003,
                                    "output_price": 0.000015
                                }
                            }]
                        }]
                    }
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sub2api_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, sub2api_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "claude-noqueue".into();
        g.multiplier_limit = Multiplier::parse("0.78").unwrap();
        g.downstream_group_id = Some(71);
        g.enforce_downstream_price = true;
        g.queue_capacity = 0;
    })
    .await;
    let cfg = downstream::Config {
        enabled: true,
        base_url: sub2api_url,
        allow_private_network: true,
        ..downstream::Config::default()
    };
    downstream::save_config(&hub.state.store, &hub.state.cipher, &cfg, None)
        .await
        .unwrap();
    // 预设一个不含 claude-queue-zero 的下游快照（避免依赖初始 refresh 耗时）。
    let dg = downstream::DownstreamGroup {
        id: 71,
        name: "claude-noqueue".into(),
        platform: String::new(),
        rate_multiplier: Multiplier::parse("0.78").unwrap(),
        peak: None,
        image_rate_independent: false,
        image_rate_multiplier: None,
        video_rate_independent: false,
        video_rate_multiplier: None,
        tool_rate_independent: false,
        tool_rate_multiplier: None,
        models: std::collections::HashMap::new(),
    };
    hub.state
        .runtime
        .downstream
        .replace_success(&cfg, vec![dg], akhub::storage::now_unix());

    let up = FakeUpstream::spawn().await;
    let w = wire_target(
        &hub,
        TargetSpec::new(
            "acc-q0",
            &up.base_url,
            Protocol::OpenAiChat,
            "claude-queue-zero",
            "claude-queue-zero",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.55"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &w.account_id,
            &AccountModelRow {
                upstream_model: "claude-queue-zero".into(),
                public_name: "claude-queue-zero".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: akhub::multiplier::probe::ManualTokenPrices {
                    input_per_mtok: Some(Multiplier::parse("3").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("15").unwrap()),
                    cache_read_per_mtok: None,
                    cache_write_per_mtok: None,
                },
                media_capabilities: None,
                upstream_price: akhub::multiplier::probe::ModelPriceQuote::default(),
                discovered_at: akhub::storage::now_unix(),
            },
        )
        .await
        .unwrap();
    hub.state.config.reload().await.unwrap();

    let http = reqwest::Client::new();
    let started = std::time::Instant::now();
    let resp = http
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "claude-queue-zero",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(
        resp.status(),
        403,
        "queue_capacity=0 不阻塞等待，当下仍缺价应拦截"
    );
    assert!(
        elapsed < Duration::from_millis(200),
        "queue_capacity=0 时应立即返回而不是等待 300ms 同步: {elapsed:?}"
    );
    // 等待后台触发完成并确认下游广场确实收到 1 次请求。
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert_eq!(plaza_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn disabled_uncataloged_target_not_backfilled_and_unconfirmed_plaza_ignored() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let plaza_hits = Arc::new(AtomicUsize::new(0));
    let confirm_group = Arc::new(AtomicBool::new(false));
    let plaza_hits_srv = Arc::clone(&plaza_hits);
    let confirm_group_srv = Arc::clone(&confirm_group);
    let sub2api_app = axum::Router::new().route(
        "/api/v1/model-plaza",
        axum::routing::get(move || {
            let hits = Arc::clone(&plaza_hits_srv);
            let confirmed = confirm_group_srv.load(Ordering::SeqCst);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let first_name = if confirmed {
                    "confirmed-group"
                } else {
                    "other-group-a"
                };
                // 未确认阶段：无精确分组名/ID 命中，迫使解析器走模型重叠/多组推测回退 (group_confirmed=false)。
                // 确认阶段：first_name 与账号 new_api_group 精确匹配 (group_confirmed=true)。
                axum::Json(json!({
                    "data": {
                        "groups": [
                            {
                                "id": 901,
                                "name": first_name,
                                "rate_multiplier": 1,
                                "models": [
                                    {
                                        "id": "shared-ambiguous-model",
                                        "pricing": { "billing_mode": "per_request", "per_request_price": 0.01 }
                                    },
                                    {
                                        "id": "disabled-manual-model",
                                        "pricing": { "billing_mode": "per_request", "per_request_price": 0.02 }
                                    }
                                ]
                            },
                            {
                                "id": 902,
                                "name": "other-group-b",
                                "rate_multiplier": 1,
                                "models": [{
                                    "id": "shared-ambiguous-model",
                                    "pricing": { "billing_mode": "per_request", "per_request_price": 0.16 }
                                }]
                            }
                        ]
                    }
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plaza_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, sub2api_app).await;
    });

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "g-amb".into();
    })
    .await;
    let w_enabled = wire_target(
        &hub,
        TargetSpec::new(
            "acc-sub-amb",
            &plaza_url,
            Protocol::OpenAiChat,
            "shared-ambiguous-model",
            "shared-ambiguous-model",
            10,
        )
        .multiplier(MultiplierMode::Sub2Api, "1"),
    )
    .await;
    // 在同一账号下额外添加一个停用的、无目录行的手动目标，以及一个启用的、无目录行的手动目标。
    let lm_disabled = akhub::domain::LogicalModel {
        id: akhub::storage::store::ids::logical_model(),
        group_id: hub.group_id.clone(),
        name: "disabled-manual-model".into(),
        enabled: true,
        call_price_limit: None,
        created_at: time::OffsetDateTime::now_utc(),
    };
    let disabled_target = akhub::domain::DispatchTarget {
        id: akhub::storage::store::ids::target(),
        logical_model_id: lm_disabled.id.clone(),
        account_id: w_enabled.account_id.clone(),
        upstream_model: "disabled-manual-model".into(),
        limits: akhub::domain::Limits::default(),
        enabled: false,
        created_at: time::OffsetDateTime::now_utc(),
    };
    let lm_uncataloged = akhub::domain::LogicalModel {
        id: akhub::storage::store::ids::logical_model(),
        group_id: hub.group_id.clone(),
        name: "uncataloged-ambiguous-model".into(),
        enabled: true,
        call_price_limit: None,
        created_at: time::OffsetDateTime::now_utc(),
    };
    let uncataloged_target = akhub::domain::DispatchTarget {
        id: akhub::storage::store::ids::target(),
        logical_model_id: lm_uncataloged.id.clone(),
        account_id: w_enabled.account_id.clone(),
        upstream_model: "shared-ambiguous-model".into(),
        limits: akhub::domain::Limits::default(),
        enabled: true,
        created_at: time::OffsetDateTime::now_utc(),
    };
    hub.state
        .write_config(
            akhub::config::Revision::Any,
            async |tx| -> anyhow::Result<()> {
                let mut acc = tx.account(&w_enabled.account_id).await?.unwrap();
                acc.new_api_group = Some("confirmed-group".into());
                tx.update_account(&acc, None).await?;
                tx.delete_account_models(&w_enabled.account_id, &["shared-ambiguous-model".into()])
                    .await?;
                tx.apply_config_delta(
                    &[lm_disabled.clone(), lm_uncataloged.clone()],
                    &[disabled_target.clone(), uncataloged_target.clone()],
                    &[],
                    &[],
                )
                .await
            },
        )
        .await
        .unwrap();

    let account = hub
        .state
        .store
        .account(&w_enabled.account_id)
        .await
        .unwrap()
        .unwrap();
    // 第一轮：分组未确认，refresh_call_prices 必须成功执行但不得写入任何猜测价或停用目标。
    let report_unconfirmed = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account,
        akhub::config::Revision::Background,
    )
    .await
    .unwrap();
    assert!(plaza_hits.load(Ordering::SeqCst) >= 1, "广场应实际被请求");
    assert_eq!(report_unconfirmed.updated_models, 0);

    let rows_unconfirmed = hub
        .state
        .store
        .list_account_models(&w_enabled.account_id)
        .await
        .unwrap();
    assert!(
        !rows_unconfirmed
            .iter()
            .any(|r| r.upstream_model == "disabled-manual-model"),
        "停用的无目录行目标绝不能被补价写入 account_models: {rows_unconfirmed:?}"
    );
    assert!(
        !rows_unconfirmed.iter().any(|r| {
            r.upstream_model == "shared-ambiguous-model"
                && (r.upstream_call_price.is_some() || r.upstream_price.has_any_call_price())
        }),
        "未确认分组归属的广场回退报价绝不能被补写为确认成本: {rows_unconfirmed:?}"
    );

    // 第二轮：切换为分组精确匹配（confirmed-group），启用目标应补写确认价，停用目标仍不得写入。
    confirm_group.store(true, Ordering::SeqCst);
    let report_confirmed = akhub::discovery::refresh_call_prices(
        &hub.state,
        &account,
        akhub::config::Revision::Background,
    )
    .await
    .unwrap();
    assert!(
        report_confirmed.updated_models >= 1,
        "确认分组后应补写启用目标"
    );

    let rows_confirmed = hub
        .state
        .store
        .list_account_models(&w_enabled.account_id)
        .await
        .unwrap();
    assert!(
        rows_confirmed.iter().any(|r| {
            r.upstream_model == "shared-ambiguous-model"
                && r.upstream_call_price == Some(Multiplier::parse("0.01").unwrap())
        }),
        "确认分组归属后应补写启用目标的确认单价: {rows_confirmed:?}"
    );
    assert!(
        !rows_confirmed
            .iter()
            .any(|r| r.upstream_model == "disabled-manual-model"),
        "即使同账号有确认价补写，停用的无目录行目标也绝不能被写入: {rows_confirmed:?}"
    );
}

async fn spawn_mock_sub2api_models(group_id: i64, models: Value) -> String {
    let app = Router::new().route(
        "/api/v1/admin/model-plaza",
        get(move |headers: HeaderMap| {
            let models = models.clone();
            async move {
                let auth_ok = headers
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v == "adm-secret-token");
                if !auth_ok {
                    return (
                        axum::http::StatusCode::UNAUTHORIZED,
                        Json(json!({"error": "unauthorized"})),
                    );
                }
                (
                    axum::http::StatusCode::OK,
                    Json(json!({
                        "data": {
                            "groups": [
                                {
                                    "id": group_id,
                                    "name": "media-test-group",
                                    "platform": "openai",
                                    "rate_multiplier": 1.0,
                                    "models": models
                                }
                            ]
                        }
                    })),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

async fn spawn_mock_model_less_upstream() -> (String, Arc<AtomicUsize>) {
    use axum::routing::post;
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_media = Arc::clone(&hits);
    let hits_import = Arc::clone(&hits);
    let hits_files = Arc::clone(&hits);
    let hits_batches = Arc::clone(&hits);
    let app = Router::new()
        .route(
            "/v1/media",
            post(move || {
                let hits = Arc::clone(&hits_media);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({"id": "med_up_1", "durationMs": 4200})),
                    )
                }
            }),
        )
        .route(
            "/v1/media/import",
            post(move || {
                let hits = Arc::clone(&hits_import);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({"mediaId": "med_imp_1", "durationMs": 5500})),
                    )
                }
            }),
        )
        .route(
            "/v1/files",
            post(move || {
                let hits = Arc::clone(&hits_files);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({
                            "id": "file_alias_1",
                            "object": "file",
                            "purpose": "batch",
                            "filename": "input.jsonl",
                            "bytes": 12
                        })),
                    )
                }
            }),
        )
        .route(
            "/v1/batches",
            post(move || {
                let hits = Arc::clone(&hits_batches);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({
                            "id": "batch_alias_1",
                            "object": "batch",
                            "endpoint": "/v1/chat/completions",
                            "status": "validating",
                            "input_file_id": "file_alias_1"
                        })),
                    )
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), hits)
}

async fn setup_strict_downstream_pricing(
    hub: &common::Akhub,
    sub2api_url: String,
    expected_groups: usize,
) {
    let cfg = downstream::Config {
        enabled: true,
        base_url: sub2api_url,
        allow_private_network: true,
        refresh_secs: 300,
        cny_per_usd: Multiplier::parse("1").unwrap(),
        max_stale_secs: 3600,
        peak_tz_offset_hours: 8,
        fail_closed_on_missing_price: true,
        fail_closed_on_stale: true,
    };
    downstream::save_config(
        &hub.state.store,
        &hub.state.cipher,
        &cfg,
        Some(Some("adm-secret-token")),
    )
    .await
    .unwrap();
    let synced = downstream::refresh_once(
        &hub.state.store,
        &hub.state.cipher,
        &hub.state.upstream,
        &hub.state.runtime.downstream,
    )
    .await
    .unwrap();
    assert_eq!(synced, expected_groups);
}

fn multipart_file_request(boundary: &str, name: &str, filename: &str, data: &str) -> Vec<u8> {
    format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n{data}\r\n--{boundary}--\r\n"
    )
    .into_bytes()
}

#[tokio::test]
async fn model_less_media_upload_and_import_pass_downstream_gate_with_aliased_upstream_model() {
    let (upstream_url, upstream_hits) = spawn_mock_model_less_upstream().await;
    // 下游仅公开逻辑模型名 seed-audio-1.5，不包含上游真实模型名 echo-seed-audio-1.5。
    let sub2api_url = spawn_mock_sub2api_models(
        76,
        json!([
            {
                "name": "seed-audio-1.5",
                "pricing": {
                    "billing_mode": "per_request",
                    "per_request_price": 0.08
                }
            }
        ]),
    )
    .await;

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
        g.downstream_group_id = Some(76);
        g.enforce_downstream_price = true;
    })
    .await;
    setup_strict_downstream_pricing(&hub, sub2api_url, 1).await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "audio-aliased-ok",
            &upstream_url,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            100,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "echo-seed-audio-1.5".into(),
                public_name: "seed-audio-1.5".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::PerRequest,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.04").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let boundary = "akhub-media-boundary";
    let up_resp = client()
        .post(format!("{}/v1/media", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(multipart_file_request(
            boundary, "file", "demo.mp4", "fake-mp4",
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(up_resp.status(), reqwest::StatusCode::OK);
    let up_json: Value = up_resp.json().await.unwrap();
    assert_eq!(up_json["id"], "med_up_1");

    let imp_resp = client()
        .post(format!("{}/v1/media/import", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"url": "https://example.com/demo.mp4", "type": "video"}))
        .send()
        .await
        .unwrap();
    assert_eq!(imp_resp.status(), reqwest::StatusCode::OK);
    let imp_json: Value = imp_resp.json().await.unwrap();
    assert_eq!(imp_json["mediaId"], "med_imp_1");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 2);
    // 报价参与准入，但上传和导入本身没有调用该生成模型。
    hub.state.recorder.flush().await;
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_records WHERE endpoint IN ('media_upload','media_import')
           AND account_id = ? AND attempts = 1 AND logical_model IS NULL
           AND upstream_model IS NULL AND effective_multiplier IS NULL
           AND effective_call_price IS NULL AND cheapest_call_price IS NULL
           AND dearest_call_price IS NULL",
    )
    .bind(&wired.account_id)
    .fetch_one(hub.state.store.reader_pool())
    .await
    .unwrap();
    assert_eq!(rows, 2);
}

#[tokio::test]
async fn model_less_media_upload_still_fail_closes_when_upstream_overpriced_or_unpriced() {
    // 场景 1：上游按次价 0.12 高于下游售价 0.08，仍应返回 403 且不得请求上游。
    {
        let (upstream_url, upstream_hits) = spawn_mock_model_less_upstream().await;
        let sub2api_url = spawn_mock_sub2api_models(
            76,
            json!([
                {
                    "name": "seed-audio-1.5",
                    "pricing": {
                        "billing_mode": "per_request",
                        "per_request_price": 0.08
                    }
                }
            ]),
        )
        .await;

        let hub = spawn_akhub_with(Settings::default(), |g| {
            g.multiplier_limit = Multiplier::parse("1.0").unwrap();
            g.downstream_group_id = Some(76);
            g.enforce_downstream_price = true;
        })
        .await;
        setup_strict_downstream_pricing(&hub, sub2api_url, 1).await;

        let wired = wire_target(
            &hub,
            TargetSpec::new(
                "audio-aliased-overpriced",
                &upstream_url,
                Protocol::OpenAiChat,
                "seed-audio-1.5",
                "echo-seed-audio-1.5",
                100,
            )
            .multiplier(MultiplierMode::Manual, "1.0"),
        )
        .await;
        hub.state
            .store
            .upsert_account_model(
                &wired.account_id,
                &AccountModelRow {
                    upstream_model: "echo-seed-audio-1.5".into(),
                    public_name: "seed-audio-1.5".into(),
                    selected: true,
                    excluded: false,
                    missing: false,
                    upstream_call_price: Some(Multiplier::parse("0.12").unwrap()),
                    manual_call_price: None,
                    manual_token_prices: Default::default(),
                    media_capabilities: None,
                    upstream_price: ModelPriceQuote {
                        billing_mode: PriceBillingMode::PerRequest,
                        currency: Some("USD".into()),
                        call_price: Some(Multiplier::parse("0.12").unwrap()),
                        ..Default::default()
                    },
                    discovered_at: 1,
                },
            )
            .await
            .unwrap();
        hub.state.reload_config().await.unwrap();

        let boundary = "akhub-media-over";
        let resp = client()
            .post(format!("{}/v1/media", hub.base_url))
            .bearer_auth(&hub.key)
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(multipart_file_request(
                boundary, "file", "demo.mp4", "fake-mp4",
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], "multiplier_exceeded");
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);
    }

    // 场景 2：下游分组完全缺失该模型售价，fail_closed_on_missing_price=true 仍应返回 403 且不打上游。
    {
        let (upstream_url, upstream_hits) = spawn_mock_model_less_upstream().await;
        let sub2api_url = spawn_mock_sub2api_models(76, json!([])).await;

        let hub = spawn_akhub_with(Settings::default(), |g| {
            g.multiplier_limit = Multiplier::parse("1.0").unwrap();
            g.downstream_group_id = Some(76);
            g.enforce_downstream_price = true;
        })
        .await;
        setup_strict_downstream_pricing(&hub, sub2api_url, 1).await;

        let wired = wire_target(
            &hub,
            TargetSpec::new(
                "audio-downstream-missing",
                &upstream_url,
                Protocol::OpenAiChat,
                "seed-audio-1.5",
                "echo-seed-audio-1.5",
                100,
            )
            .multiplier(MultiplierMode::Manual, "1.0"),
        )
        .await;
        hub.state
            .store
            .upsert_account_model(
                &wired.account_id,
                &AccountModelRow {
                    upstream_model: "echo-seed-audio-1.5".into(),
                    public_name: "seed-audio-1.5".into(),
                    selected: true,
                    excluded: false,
                    missing: false,
                    upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                    manual_call_price: None,
                    manual_token_prices: Default::default(),
                    media_capabilities: None,
                    upstream_price: ModelPriceQuote {
                        billing_mode: PriceBillingMode::PerRequest,
                        currency: Some("USD".into()),
                        call_price: Some(Multiplier::parse("0.04").unwrap()),
                        ..Default::default()
                    },
                    discovered_at: 1,
                },
            )
            .await
            .unwrap();
        hub.state.reload_config().await.unwrap();

        let boundary = "akhub-media-missing";
        let resp = client()
            .post(format!("{}/v1/media", hub.base_url))
            .bearer_auth(&hub.key)
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(multipart_file_request(
                boundary, "file", "demo.mp4", "fake-mp4",
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], "multiplier_exceeded");
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn model_less_media_upload_selects_priced_target_when_account_also_has_unpriced_model() {
    let (upstream_url, upstream_hits) = spawn_mock_model_less_upstream().await;
    let sub2api_url = spawn_mock_sub2api_models(
        76,
        json!([
            {
                "name": "seed-audio-1.5",
                "pricing": {
                    "billing_mode": "per_request",
                    "per_request_price": 0.08
                }
            }
        ]),
    )
    .await;

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
        g.downstream_group_id = Some(76);
        g.enforce_downstream_price = true;
    })
    .await;
    setup_strict_downstream_pricing(&hub, sub2api_url, 1).await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "audio-mixed-account",
            &upstream_url,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            100,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    common::wire_extra_target(&hub, &wired.account_id, "unpriced-model", "echo-unpriced").await;
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "echo-seed-audio-1.5".into(),
                public_name: "seed-audio-1.5".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::PerRequest,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.04").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let boundary = "akhub-media-mixed";
    let resp = client()
        .post(format!("{}/v1/media", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(multipart_file_request(
            boundary, "file", "demo.mp4", "fake-mp4",
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["id"], "med_up_1");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn model_less_pinned_resource_passes_downstream_gate_with_aliased_upstream_model() {
    let (upstream_url, upstream_hits) = spawn_mock_model_less_upstream().await;
    let sub2api_url = spawn_mock_sub2api_models(
        76,
        json!([
            {
                "name": "batch-public",
                "pricing": {
                    "billing_mode": "per_request",
                    "per_request_price": 0.08
                }
            }
        ]),
    )
    .await;

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
        g.downstream_group_id = Some(76);
        g.enforce_downstream_price = true;
    })
    .await;
    setup_strict_downstream_pricing(&hub, sub2api_url, 1).await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "batch-aliased-ok",
            &upstream_url,
            Protocol::OpenAiChat,
            "batch-public",
            "upstream-batch-alias",
            100,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "upstream-batch-alias".into(),
                public_name: "batch-public".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::PerRequest,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.04").unwrap()),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    // 先上传无模型文件，登记归属资源 file_alias_1。
    let boundary = "akhub-files-boundary";
    let file_resp = client()
        .post(format!("{}/v1/files", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(multipart_file_request(
            boundary,
            "file",
            "input.jsonl",
            "{\"id\":1}\n",
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(file_resp.status(), reqwest::StatusCode::OK);
    let file_json: Value = file_resp.json().await.unwrap();
    assert_eq!(file_json["id"], "file_alias_1");

    // 省略 model、仅凭 input_file_id 创建批处理，命中 model_less + resolve_pinned_resource_candidate + recheck_multiplier。
    let batch_resp = client()
        .post(format!("{}/v1/batches", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "input_file_id": "file_alias_1",
            "endpoint": "/v1/chat/completions",
            "completion_window": "24h"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), reqwest::StatusCode::OK);
    let batch_json: Value = batch_resp.json().await.unwrap();
    assert_eq!(batch_json["id"], "batch_alias_1");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn audio_tasks_all_modes_match_sub2api_audio_pricing_tiers_and_block_real_inversion() {
    use axum::routing::post;
    use std::collections::BTreeMap;

    let hits = Arc::new(AtomicUsize::new(0));
    let media_hits = Arc::clone(&hits);
    let task_hits = Arc::clone(&hits);
    let app = Router::new()
        .route(
            "/v1/media",
            post(move || {
                let hits = Arc::clone(&media_hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({"id": "video:media_audio_1", "durationMs": 5000})),
                    )
                }
            }),
        )
        .route(
            "/v1/tasks",
            post(move || {
                let hits = Arc::clone(&task_hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::ACCEPTED,
                        Json(json!({"id": "task_audio_1", "status": "queued"})),
                    )
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 模拟 Sub2API 模型广场下发结构化 audio_pricing + 中文展示 intervals。
    let sub2api_url = spawn_mock_sub2api_models(
        76,
        json!([
            {
                "name": "seed-audio-1.5",
                "pricing": {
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
                }
            }
        ]),
    )
    .await;

    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
        g.downstream_group_id = Some(76);
        g.enforce_downstream_price = true;
    })
    .await;
    setup_strict_downstream_pricing(&hub, sub2api_url, 1).await;

    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "audio-tiers-acc",
            &upstream_url,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            100,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    let initial_tiers = BTreeMap::from([
        (
            "audio_generation".into(),
            Multiplier::parse("0.04").unwrap(),
        ),
        ("video_dubbing".into(), Multiplier::parse("0.13").unwrap()),
        (
            "video_translation_dubbing".into(),
            Multiplier::parse("0.20").unwrap(),
        ),
        (
            "audio_separation".into(),
            Multiplier::parse("0.08").unwrap(),
        ),
    ]);
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "echo-seed-audio-1.5".into(),
                public_name: "seed-audio-1.5".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::PerRequest,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.04").unwrap()),
                    call_price_tiers: initial_tiers,
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    // 先经 /v1/media 上传并登记素材归属，再发起强钉 mediaId 的 video_dubbing 任务。
    let boundary = "akhub-audio-tier-boundary";
    let up_resp = client()
        .post(format!("{}/v1/media", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(multipart_file_request(
            boundary, "file", "demo.mp4", "fake-mp4",
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(up_resp.status(), reqwest::StatusCode::OK);

    let payloads = [
        json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "video_dubbing",
            "prompt": "dubbing",
            "inputs": {"videos": ["video:media_audio_1"]}
        }),
        json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "video_translation_dubbing",
            "prompt": "translate",
            "parameters": {"targetLanguages": ["en"]}
        }),
        json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "audio_separation"
        }),
        json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "audio_generation",
            "prompt": "hello"
        }),
        json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "prompt": "nested dubbing",
            "parameters": {"mode": "video_dubbing"}
        }),
    ];
    for payload in &payloads {
        let resp = client()
            .post(format!("{}/v1/tasks", hub.base_url))
            .bearer_auth(&hub.key)
            .json(payload)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::ACCEPTED,
            "payload={payload}"
        );
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1 + payloads.len());

    // 将上游 video_dubbing 成本调高至 0.25（> 下游 0.18）：video_dubbing 必须严格拦截，audio_generation 仍放行。
    let inverted_tiers = BTreeMap::from([
        (
            "audio_generation".into(),
            Multiplier::parse("0.04").unwrap(),
        ),
        ("video_dubbing".into(), Multiplier::parse("0.25").unwrap()),
        (
            "video_translation_dubbing".into(),
            Multiplier::parse("0.20").unwrap(),
        ),
        (
            "audio_separation".into(),
            Multiplier::parse("0.08").unwrap(),
        ),
    ]);
    hub.state
        .store
        .upsert_account_model(
            &wired.account_id,
            &AccountModelRow {
                upstream_model: "echo-seed-audio-1.5".into(),
                public_name: "seed-audio-1.5".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.04").unwrap()),
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::PerRequest,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.04").unwrap()),
                    call_price_tiers: inverted_tiers,
                    ..Default::default()
                },
                discovered_at: 2,
            },
        )
        .await
        .unwrap();
    hub.state.reload_config().await.unwrap();

    let hits_before_block = hits.load(Ordering::SeqCst);
    let blocked_resp = client()
        .post(format!("{}/v1/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "video_dubbing",
            "prompt": "too expensive"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_resp.status(), reqwest::StatusCode::FORBIDDEN);
    let blocked_json: Value = blocked_resp.json().await.unwrap();
    assert_eq!(blocked_json["error"]["code"], "multiplier_exceeded");
    assert_eq!(hits.load(Ordering::SeqCst), hits_before_block);

    let ok_gen_resp = client()
        .post(format!("{}/v1/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "audio_generation",
            "prompt": "still profitable"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_gen_resp.status(), reqwest::StatusCode::ACCEPTED);
    assert_eq!(hits.load(Ordering::SeqCst), hits_before_block + 1);
}
