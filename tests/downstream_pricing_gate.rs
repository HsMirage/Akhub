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
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    call_price: None,
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("36").unwrap()),
                    cache_read_per_mtok: None,
                    cache_write_per_mtok: None,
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
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Token,
                    currency: Some("USD".into()),
                    call_price: None,
                    input_per_mtok: Some(Multiplier::parse("2").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("8").unwrap()),
                    cache_read_per_mtok: None,
                    cache_write_per_mtok: None,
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

    // 2. 请求 gpt-test-overpriced：唯一候选倍率高于下游 0.30，必须返回 403 且零上游调用。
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
    assert_eq!(overpriced.requests(), 0);

    // 3. `/v1/models` 只应列出 gpt-test-token，隐藏 gpt-test-overpriced。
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
    assert!(!names.contains(&"gpt-test-overpriced"));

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

    let over_t = targets
        .iter()
        .find(|t| t["upstream_model"] == "gpt-test-overpriced")
        .unwrap();
    assert_eq!(over_t["status"], "downstream_price_exceeded");
    assert!(
        over_t["pause_reason"]
            .as_str()
            .is_some_and(|s| s.contains("倍率"))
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
    assert_eq!(overview["target_status"]["downstream_price_exceeded"], 2);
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
