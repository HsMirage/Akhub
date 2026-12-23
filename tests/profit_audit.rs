//! 盈利总览管理后台接口集成测试：验证 `GET /admin/api/profit-audit` 鉴权、
//! 严格仅统计已启用账号与分组、以及 `thin_margin_pct` 查询参数生效。

mod common;

use akhub::app::Settings;
use akhub::domain::{Multiplier, MultiplierMode, Protocol};
use akhub::downstream;
use akhub::multiplier::probe::{ModelPriceQuote, PriceBillingMode};
use akhub::storage::store::AccountModelRow;
use axum::Json;
use axum::Router;
use axum::routing::get;
use common::{FakeUpstream, TargetSpec, spawn_akhub_with, wire_target};
use serde_json::{Value, json};
use tokio::net::TcpListener;

async fn spawn_admin_hub() -> (common::Akhub, reqwest::Client) {
    let akhub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "主力".into();
        g.multiplier_limit = Multiplier::parse("1.0").unwrap();
        g.enforce_downstream_price = true;
    })
    .await;
    let setup_tok = std::fs::read_to_string(akhub.data_dir().join("setup-token"))
        .unwrap_or_default()
        .trim()
        .to_string();
    let client = reqwest::Client::builder()
        .cookie_store(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(&setup_tok).unwrap(),
        )]))
        .build()
        .unwrap();
    let resp = client
        .post(format!("{}/admin/api/setup", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    (akhub, client)
}

async fn spawn_mock_plaza() -> String {
    let app = Router::new().route(
        "/api/v1/model-plaza",
        get(|| async {
            Json(json!({
                "data": {
                    "groups": [
                        {
                            "id": 7,
                            "name": "主力",
                            "platform": "openai",
                            "rate_multiplier": 1.0,
                            "models": [
                                {
                                    "name": "gpt-loss",
                                    "pricing": {
                                        "billing_mode": "token",
                                        "input_price": 2e-6,
                                        "output_price": 8e-6
                                    }
                                },
                                {
                                    "name": "gpt-thin",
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
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

async fn set_model_quote(
    akhub: &common::Akhub,
    account_id: &str,
    upstream_model: &str,
    input: &str,
    output: &str,
) {
    let quote = ModelPriceQuote {
        billing_mode: PriceBillingMode::Token,
        currency: Some("USD".into()),
        input_per_mtok: Some(Multiplier::parse(input).unwrap()),
        output_per_mtok: Some(Multiplier::parse(output).unwrap()),
        ..ModelPriceQuote::default()
    };
    let row = AccountModelRow {
        upstream_model: upstream_model.into(),
        public_name: upstream_model.into(),
        selected: true,
        excluded: false,
        missing: false,
        discovered_at: akhub::storage::now_unix(),
        upstream_call_price: None,
        manual_call_price: None,
        manual_token_prices: Default::default(),
        media_capabilities: None,
        upstream_price: quote,
    };
    akhub
        .state
        .store
        .upsert_account_model(account_id, &row)
        .await
        .unwrap();
    akhub.state.reload_config().await.unwrap();
}

#[tokio::test]
async fn profit_audit_api_requires_auth_filters_disabled_and_respects_threshold() {
    let (akhub, client) = spawn_admin_hub().await;

    // 未登录访问必须被 401 拦截
    let anon = reqwest::Client::new()
        .get(format!("{}/admin/api/profit-audit", akhub.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(anon.status(), 401);

    let up = FakeUpstream::spawn().await;
    let enabled_loss = wire_target(
        &akhub,
        TargetSpec::new(
            "启用号",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-loss",
            "gpt-loss",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    let enabled_thin = wire_target(
        &akhub,
        TargetSpec::new(
            "启用薄利号",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-thin",
            "gpt-thin",
            10,
        )
        .multiplier(MultiplierMode::Manual, "1.0"),
    )
    .await;
    let disabled_acc = wire_target(
        &akhub,
        TargetSpec::new(
            "停用亏本号",
            &up.base_url,
            Protocol::OpenAiChat,
            "gpt-loss",
            "gpt-loss",
            10,
        )
        .multiplier(MultiplierMode::Manual, "9.0"),
    )
    .await;

    // 停用第三个账号
    let patch_resp = client
        .patch(format!(
            "{}/admin/api/accounts/{}",
            akhub.base_url, disabled_acc.account_id
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({ "enabled": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), 200);

    // 写入模型报价
    set_model_quote(&akhub, &enabled_loss.account_id, "gpt-loss", "4.0", "10.0").await;
    set_model_quote(&akhub, &enabled_thin.account_id, "gpt-thin", "1.8", "8.0").await;
    set_model_quote(
        &akhub,
        &disabled_acc.account_id,
        "gpt-loss",
        "100.0",
        "200.0",
    )
    .await;

    // 接入模拟下游广场并刷新快照
    let plaza_url = spawn_mock_plaza().await;
    let dcfg = downstream::Config {
        enabled: true,
        base_url: plaza_url,
        allow_private_network: true,
        cny_per_usd: Multiplier::parse("7.2").unwrap(),
        ..downstream::Config::default()
    };
    downstream::save_config(&akhub.state.store, &akhub.state.cipher, &dcfg, None)
        .await
        .unwrap();
    downstream::refresh_once(
        &akhub.state.store,
        &akhub.state.cipher,
        &akhub.state.upstream,
        &akhub.state.runtime.downstream,
    )
    .await
    .unwrap();

    // 默认阈值 10%：gpt-thin (毛利 10.0%) 不算薄利
    let resp = client
        .get(format!("{}/admin/api/profit-audit", akhub.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["health_status"], "critical");
    assert_eq!(body["counts"]["groups_checked"], 1);
    assert_eq!(body["counts"]["accounts_checked"], 2);
    assert_eq!(body["counts"]["loss_count"], 1);
    assert_eq!(body["counts"]["thin_margin_count"], 0);
    let items = body["items"].as_array().unwrap();
    assert!(
        items
            .iter()
            .all(|i| i["account_id"] != disabled_acc.account_id),
        "disabled account must not appear in profit audit: {items:?}"
    );
    assert_eq!(items[0]["account_id"], enabled_loss.account_id);
    assert_eq!(items[0]["action_kind"], "stop_loss_model");

    // 调高阈值至 15%：gpt-thin (毛利 10.0%) 进入薄利列表
    let resp2 = client
        .get(format!(
            "{}/admin/api/profit-audit?thin_margin_pct=15",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 200);
    let body2: Value = resp2.json().await.unwrap();
    assert_eq!(body2["counts"]["thin_margin_count"], 1);
}

#[tokio::test]
async fn account_models_and_targets_expose_official_prices() {
    let (akhub, client) = spawn_admin_hub().await;
    let up = FakeUpstream::spawn().await;
    let wired = wire_target(
        &akhub,
        TargetSpec::new(
            "官方价测试号",
            &up.base_url,
            Protocol::OpenAiChat,
            "deepseek-v4.1-flash-1214",
            "deepseek-v4.1-flash-1214",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;
    set_model_quote(
        &akhub,
        &wired.account_id,
        "deepseek-v4.1-flash-1214",
        "0.2",
        "0.8",
    )
    .await;

    // 1) /admin/api/accounts/{id}/models
    let models_resp = client
        .get(format!(
            "{}/admin/api/accounts/{}/models",
            akhub.base_url, wired.account_id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(models_resp.status(), 200);
    let models: Value = models_resp.json().await.unwrap();
    let row = models
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["upstream_model"] == "deepseek-v4.1-flash-1214")
        .unwrap();
    assert_eq!(row["official_price_source"], "builtin_domestic");
    assert_eq!(row["official_matched_model"], "deepseek-v4.1-flash");
    assert_eq!(row["official_input_price"], "0.2778");
    assert_eq!(row["official_output_price"], "1.1111");

    // 2) /admin/api/targets
    let targets_resp = client
        .get(format!("{}/admin/api/targets", akhub.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(targets_resp.status(), 200);
    let targets_body: Value = targets_resp.json().await.unwrap();
    let tgt = targets_body["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == wired.target_id)
        .unwrap();
    assert_eq!(tgt["official_price_source"], "builtin_domestic");
    assert_eq!(tgt["official_matched_model"], "deepseek-v4.1-flash");
    assert_eq!(tgt["official_input_price"], "0.2778");
    assert_eq!(tgt["official_output_price"], "1.1111");
}
