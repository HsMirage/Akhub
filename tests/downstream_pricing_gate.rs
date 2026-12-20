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
}
