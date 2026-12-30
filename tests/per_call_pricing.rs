//! 按次收费模型拉取、评分对比、请求结算与成本对比端到端验收测试。

mod common;

use akhub::domain::Protocol;
use common::{Akhub, FakeUpstream, spawn_akhub_with};
use serde_json::{Value, json};

async fn spawn_admin_with_settings(settings: akhub::app::Settings) -> (Akhub, reqwest::Client) {
    let akhub = spawn_akhub_with(settings, |_| {}).await;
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
    let response = client
        .post(format!("{}/admin/api/setup", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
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

/// 端到端覆盖：
/// 1. Sub2API `/v1/models` `per_request_pricing` 自动识别按次价格（`1.0x × 0.30 = 0.30/次`）；
/// 2. New API `/api/pricing` 经典 `quota_type=1`（`0.5x × 1.20 = 0.60/次`）与 `v1.0` `tiered_expr` `fixed(...)` 自动识别；
/// 3. 手动覆盖与清除恢复；
/// 4. 调度评分对比（`1.0x @ 0.30/次` 击败倍率更低但单次更贵的 `0.5x @ 1.20 = 0.60/次`）；
/// 5. 网关请求记录（`effective_call_price` / `cheapest_call_price` / `dearest_call_price`）与成本页对比（`billing_mode=per_call`、均单次价、累计花费、可再省比例）。
#[tokio::test]
async fn sub2api_and_new_api_per_call_pricing_end_to_end_comparison() {
    let (akhub, client) = spawn_admin_with_settings(akhub::app::Settings::default()).await;

    // 上游 A：Sub2API 站点，Key 倍率 1.0x，seedream-5-0 按次单价 0.30/次，gpt-4o 为普通 Token 模型。
    let sub2 = FakeUpstream::spawn().await;
    sub2.set_billing(Some(json!({
        "object": "sub2api.key_billing",
        "schema_version": 1,
        "billing_scope": "token",
        "effective_rate_multiplier": 1.0,
        "observed_at": "2026-12-09T00:00:00Z"
    })));
    sub2.set_models(Some(json!({
        "object": "list",
        "data": [
            {
                "id": "seedream-5-0",
                "per_request_pricing": {"per_request": 0.30, "unit": "USD/request"},
                "metadata_source": "channel"
            },
            {
                "id": "gpt-4o",
                "input_price": 2.5,
                "output_price": 10.0,
                "metadata_source": "channel"
            }
        ]
    })));

    // 上游 B：New API 站点，分组倍率 0.5x，seedream-5-0 在 `/api/pricing` 基准 1.20/次（有效 0.60/次），
    // gpt-image-1.5 为 v1.0 `tiered_expr` 多档按次表达式（std 0.60 × 0.5x = 0.30/次）。
    let newapi = FakeUpstream::spawn().await;
    newapi.set_groups(Some(json!({
        "success": true,
        "data": {
            "vip": {"ratio": 0.5, "desc": "半价分组"}
        }
    })));
    newapi.set_models(Some(json!({
        "object": "list",
        "data": [
            {"id": "seedream-5-0"},
            {"id": "gpt-image-1.5"},
            {"id": "gpt-4o"}
        ]
    })));
    newapi.set_pricing(Some(json!({
        "success": true,
        "data": [
            {
                "model_name": "seedream-5-0",
                "quota_type": 1,
                "model_price": 1.20
            },
            {
                "model_name": "gpt-image-1.5",
                "quota_type": 0,
                "billing_mode": "tiered_expr",
                "billing_expr": "(size == \"4k\" ? tier(\"4k\", fixed(0.90)) : tier(\"std\", fixed(0.60))) * image_count"
            },
            {
                "model_name": "gpt-4o",
                "quota_type": 0,
                "model_ratio": 1.25,
                "model_price": 0
            }
        ]
    })));

    // 创建两个账号并立即刷新各自倍率。
    let resp_a = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": akhub.group_id,
            "name": "Sub2API站",
            "base_url": sub2.base_url,
            "keys": [{"api_key": "sk-sub2"}],
            "preferred_protocol": Protocol::OpenAiChat.as_str(),
            "multiplier_mode": "sub2api",
            "manual_multiplier": "1",
            "allow_private_network": true,
        }),
    )
    .await;
    assert_eq!(resp_a.status(), 201);
    let acc_sub2 = resp_a.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let resp_b = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": akhub.group_id,
            "name": "NewAPI半价站",
            "base_url": newapi.base_url,
            "keys": [{"api_key": "sk-newapi"}],
            "preferred_protocol": Protocol::OpenAiChat.as_str(),
            "multiplier_mode": "new_api",
            "manual_multiplier": "0.5",
            "new_api_token": "na-access-token",
            "new_api_user_id": "42",
            "allow_private_network": true,
        }),
    )
    .await;
    assert_eq!(resp_b.status(), 201);
    let acc_newapi = resp_b.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    for id in [&acc_sub2, &acc_newapi] {
        let r = admin_post(
            &client,
            format!(
                "{}/admin/api/accounts/{id}/refresh-multiplier",
                akhub.base_url
            ),
            json!({}),
        )
        .await;
        assert_eq!(r.status(), 200);
    }

    // 1. 拉取两个账号的模型目录，验证自动识别的按次基准价与折算有效单次价。
    let sub2_models: Vec<Value> = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_sub2}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await
    .json()
    .await
    .unwrap();
    let sub2_seedream = sub2_models
        .iter()
        .find(|m| m["upstream_model"] == "seedream-5-0")
        .expect("sub2 seedream");
    assert_eq!(sub2_seedream["upstream_call_price"], json!("0.3"));
    assert_eq!(sub2_seedream["effective_call_price"], json!("0.3"));
    assert_eq!(sub2_seedream["call_price_source"], json!("upstream"));
    let sub2_gpt4o = sub2_models
        .iter()
        .find(|m| m["upstream_model"] == "gpt-4o")
        .expect("sub2 gpt-4o");
    assert!(sub2_gpt4o["effective_call_price"].is_null());

    let newapi_models: Vec<Value> = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_newapi}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await
    .json()
    .await
    .unwrap();
    let na_seedream = newapi_models
        .iter()
        .find(|m| m["upstream_model"] == "seedream-5-0")
        .expect("newapi seedream");
    assert_eq!(na_seedream["upstream_call_price"], json!("1.2"));
    assert_eq!(
        na_seedream["effective_call_price"],
        json!("0.6"),
        "1.20 基准价 × 0.5 分组倍率 = 0.60/次"
    );
    let na_gpt_img = newapi_models
        .iter()
        .find(|m| m["upstream_model"] == "gpt-image-1.5")
        .expect("newapi gpt-image-1.5");
    assert_eq!(na_gpt_img["upstream_call_price"], json!("0.6"));
    assert_eq!(na_gpt_img["effective_call_price"], json!("0.3"));

    // 2. 启用两个账号的 seedream-5-0，并验证手动覆盖与清除。
    let apply_a = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_sub2}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                {"upstream_model": "seedream-5-0", "selected": true, "manual_call_price": "0.25"}
            ]
        }),
    )
    .await;
    assert_eq!(apply_a.status(), 200);
    let applied_a: Vec<Value> = apply_a.json().await.unwrap();
    let overridden = applied_a
        .iter()
        .find(|m| m["upstream_model"] == "seedream-5-0")
        .unwrap();
    assert_eq!(overridden["manual_call_price"], json!("0.25"));
    assert_eq!(overridden["effective_call_price"], json!("0.25"));
    assert_eq!(overridden["call_price_source"], json!("manual"));

    // 清除手动按次价后恢复跟随上游 API 的 0.30/次。
    let clear_a = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_sub2}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                {"upstream_model": "seedream-5-0", "manual_call_price": null}
            ]
        }),
    )
    .await;
    assert_eq!(clear_a.status(), 200);

    let apply_b = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_newapi}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                {"upstream_model": "seedream-5-0", "selected": true}
            ]
        }),
    )
    .await;
    assert_eq!(apply_b.status(), 200);

    // 3. 验证调度目标视图 `/admin/api/targets`：
    // Sub2API（1.0x @ 0.30/次）的按次评分与预计分配必须高于 New API（0.5x @ 1.20 = 0.60/次）！
    let targets_page: Value = client
        .get(format!("{}/admin/api/targets", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let targets = targets_page["data"].as_array().unwrap();
    assert_eq!(targets.len(), 2);
    let t_sub2 = targets
        .iter()
        .find(|t| t["account_id"] == acc_sub2)
        .unwrap();
    let t_newapi = targets
        .iter()
        .find(|t| t["account_id"] == acc_newapi)
        .unwrap();
    assert_eq!(t_sub2["effective_call_price"], json!("0.3"));
    assert_eq!(t_newapi["effective_call_price"], json!("0.6"));
    assert_eq!(t_sub2["score"]["pricing_basis"], json!("per_call"));
    assert_eq!(t_newapi["score"]["pricing_basis"], json!("per_call"));
    assert_eq!(t_sub2["score"]["multiplier"], json!(1.0));
    assert_eq!(t_newapi["score"]["multiplier"], json!(0.5));
    assert!(
        t_sub2["share"].as_f64().unwrap() > t_newapi["share"].as_f64().unwrap(),
        "0.30/次 的期望流量份额必须高于 0.60/次：{t_sub2} vs {t_newapi}"
    );

    // 4. 第一单有两档合格价格。停用低价目标后第二单只能使用 0.60。
    let gw_client = reqwest::Client::new();
    let r1 = gw_client
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({
            "model": "seedream-5-0",
            "messages": [{"role": "user", "content": "draw a cat"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);

    // 停用 Sub2API 账号后发第二单，随后恢复。
    client
        .patch(format!("{}/admin/api/accounts/{acc_sub2}", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "name": "Sub2API站",
            "base_url": sub2.base_url,
            "preferred_protocol": "openai_chat",
            "enabled": false,
            "allow_private_network": true,
        }))
        .send()
        .await
        .unwrap();
    let r2 = gw_client
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({
            "model": "seedream-5-0",
            "messages": [{"role": "user", "content": "draw a dog"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    client
        .patch(format!("{}/admin/api/accounts/{acc_sub2}", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "name": "Sub2API站",
            "base_url": sub2.base_url,
            "preferred_protocol": "openai_chat",
            "enabled": true,
            "allow_private_network": true,
        }))
        .send()
        .await
        .unwrap();

    // 刷入请求记录队列。
    akhub.state.recorder.flush().await;

    let reqs: Value = client
        .get(format!("{}/admin/api/requests", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let req_items = reqs["data"].as_array().unwrap();
    assert!(req_items.len() >= 2);
    assert!(
        req_items
            .iter()
            .any(|r| r["effective_call_price"] == json!("0.3")
                || r["effective_call_price"] == json!("0.6")),
        "请求记录必须包含有效按次单价：{req_items:?}"
    );

    let cost_view: Value = client
        .get(format!("{}/admin/api/cost?period=day", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let model_cost = cost_view["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["logical_model"] == "seedream-5-0")
        .expect("seedream-5-0 cost block");
    assert_eq!(model_cost["billing_mode"], json!("per_call"));
    assert_eq!(model_cost["cheapest_call_price"], json!("0.3"));
    assert_eq!(model_cost["dearest_call_price"], json!("0.6"));
    // 一次 0.30 或两次请求的加权均价与累计按次花费必须精确。
    let total_cost: f64 = model_cost["total_call_cost"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (total_cost - 0.9).abs() < 1e-6 || (total_cost - 1.2).abs() < 1e-6,
        "累计按次花费异常：{model_cost}"
    );
    // 两单当时可选的最低价格之和为 0.90，第二单无法使用已经停用的目标。
    assert_eq!(model_cost["call_comparable_requests"], 2);
    let floors: Vec<_> = req_items
        .iter()
        .map(|r| r["cheapest_call_price"].as_str().unwrap())
        .collect();
    assert!(
        floors.contains(&"0.3") && floors.contains(&"0.6"),
        "{floors:?}"
    );
    if (total_cost - 0.9).abs() < 1e-6 {
        assert_eq!(model_cost["saving_vs_cheapest"], Value::Null);
    } else {
        assert_eq!(model_cost["saving_vs_cheapest"], 0.25);
    }

    // 5. 验证「同步按次价格」接口在上游改价后原地更新 `upstream_call_price`，以及备份导出/恢复保留按次单价。
    newapi.set_pricing(Some(json!({
        "success": true,
        "data": [
            {"model_name": "seedream-5-0", "quota_type": 1, "model_price": 0.80}
        ]
    })));
    let sync_res = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_newapi}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await;
    assert_eq!(sync_res.status(), 200);
    let sync_json: Value = sync_res.json().await.unwrap();
    assert_eq!(sync_json["source"], json!("new_api_pricing"));
    let updated_na = sync_json["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "seedream-5-0")
        .unwrap();
    assert_eq!(updated_na["upstream_call_price"], json!("0.8"));
    assert_eq!(updated_na["effective_call_price"], json!("0.4"));

    // 导出加密备份并恢复到全新实例，确认 upstream_call_price 与 manual_call_price 完整保留。
    admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_sub2}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                {"upstream_model": "seedream-5-0", "manual_call_price": "0.28"}
            ]
        }),
    )
    .await;
    let backup_text = admin_post(
        &client,
        format!("{}/admin/api/backup/export", akhub.base_url),
        json!({"password": "backup-password-123"}),
    )
    .await
    .text()
    .await
    .unwrap();

    let (fresh, fresh_client) = spawn_admin_with_settings(akhub::app::Settings::default()).await;
    let import_res = admin_post(
        &fresh_client,
        format!("{}/admin/api/backup/import", fresh.base_url),
        json!({"password": "backup-password-123", "content": backup_text}),
    )
    .await;
    assert_eq!(import_res.status(), 200);

    let restored_sub2: Vec<Value> = fresh_client
        .get(format!(
            "{}/admin/api/accounts/{acc_sub2}/models",
            fresh.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let restored_row = restored_sub2
        .iter()
        .find(|m| m["upstream_model"] == "seedream-5-0")
        .unwrap();
    assert_eq!(restored_row["upstream_call_price"], json!("0.3"));
    assert_eq!(restored_row["manual_call_price"], json!("0.28"));
    assert_eq!(restored_row["call_price_source"], json!("manual"));
}

/// 验证老版 Sub2API（`/v1/models` 无定价字段、靠 `/api/v1/model-plaza` 兜底）以及
/// `retention_days = 0`（内存实时统计模式）下的按次计费聚合与对比。
#[tokio::test]
async fn sub2api_model_plaza_fallback_and_zero_retention_live_per_call_cost() {
    let settings = akhub::app::Settings {
        retention_days: 0,
        ..Default::default()
    };
    let (akhub, client) = spawn_admin_with_settings(settings).await;

    let sub2 = FakeUpstream::spawn().await;
    sub2.set_billing(Some(json!({
        "object": "sub2api.key_billing",
        "schema_version": 1,
        "billing_scope": "token",
        "effective_rate_multiplier": 0.5,
        "observed_at": "2026-12-09T00:00:00Z"
    })));
    // `/v1/models` 不带任何定价元数据，迫使走 `/api/v1/model-plaza` 兜底。
    sub2.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "taco-2.0-video"}]
    })));
    sub2.set_model_plaza(Some(json!({
        "code": 0,
        "data": {
            "groups": [
                {
                    "name": "video-half",
                    "rate_multiplier": 0.5,
                    "models": [
                        {
                            "id": "taco-2.0-video",
                            "pricing": {
                                "billing_mode": "per_request",
                                "per_request_price": 0.80
                            }
                        }
                    ]
                }
            ]
        }
    })));

    let acc_resp = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": akhub.group_id,
            "name": "Sub2API广场站",
            "base_url": sub2.base_url,
            "keys": [{"api_key": "sk-plaza"}],
            "preferred_protocol": Protocol::OpenAiChat.as_str(),
            "multiplier_mode": "sub2api",
            "manual_multiplier": "0.5",
            "allow_private_network": true,
        }),
    )
    .await;
    assert_eq!(acc_resp.status(), 201);
    let acc_id = acc_resp.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/refresh-multiplier",
            akhub.base_url
        ),
        json!({}),
    )
    .await;

    let models: Vec<Value> = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(models[0]["upstream_call_price"], json!("0.8"));
    assert_eq!(
        models[0]["effective_call_price"],
        json!("0.4"),
        "0.80 基准单价 × 0.5 倍率 = 0.40/次"
    );

    admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/apply",
            akhub.base_url
        ),
        json!({"changes": [{"upstream_model": "taco-2.0-video", "selected": true}]}),
    )
    .await;

    let gw = reqwest::Client::new();
    for _ in 0..2 {
        let res = gw
            .post(format!("{}/v1/chat/completions", akhub.base_url))
            .bearer_auth(&akhub.key)
            .json(&json!({
                "model": "taco-2.0-video",
                "messages": [{"role": "user", "content": "ocean wave"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
    }
    akhub.state.recorder.flush().await;

    let cost: Value = client
        .get(format!("{}/admin/api/cost?period=day", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cost["retention_off"], json!(true));
    let m = &cost["models"][0];
    assert_eq!(m["billing_mode"], json!("per_call"));
    assert_eq!(m["weighted_avg_call_price"], json!("0.4"));
    assert_eq!(m["total_call_cost"], json!("0.8"));
}

/// 回归验证：
/// 1. 开启 `auto_sync`（托管模式）的账号若管理员为某模型手动配置了 `manual_call_price`，
///    当上游短暂漏报该模型时保留 `missing=true` 与手动按次单价，恢复上报后手动按次单价不丢失；
/// 2. 成本页 `call_saving_vs_cheapest` 严格基于请求发生时的反事实候选区间，事后把单价调低不会虚增历史请求的可再省比例。
#[tokio::test]
async fn auto_sync_manual_call_price_survives_upstream_blip_and_cost_counterfactual_is_historical()
{
    let (akhub, client) = spawn_admin_with_settings(akhub::app::Settings::default()).await;

    let up = FakeUpstream::spawn().await;
    up.set_models(Some(json!({
        "object": "list",
        "data": [
            {"id": "flux-pro-image"},
            {"id": "gpt-4o"}
        ]
    })));

    let acc_resp = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        json!({
            "group_id": akhub.group_id,
            "name": "Managed-Relay",
            "base_url": up.base_url,
            "keys": [{"api_key": "sk-managed-test"}],
            "preferred_protocol": Protocol::OpenAiChat.as_str(),
            "multiplier_mode": "manual",
            "manual_multiplier": "1",
            "allow_private_network": true,
            "auto_sync": true,
        }),
    )
    .await;
    assert_eq!(acc_resp.status(), 201);
    let acc_id = acc_resp.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await;

    // 托管模式下设置手动按次基准单价 0.50/次（不传 selected/delete，托管模式允许保存本地价格覆盖）。
    let apply_resp = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                {"upstream_model": "flux-pro-image", "manual_call_price": "0.5"}
            ]
        }),
    )
    .await;
    assert_eq!(apply_resp.status(), 200);

    // 上游短暂抽风只返回 `gpt-4o`，漏掉 `flux-pro-image`。
    up.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "gpt-4o"}]
    })));
    let during_blip: Vec<Value> = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await
    .json()
    .await
    .unwrap();
    let missing_flux = during_blip
        .iter()
        .find(|m| m["upstream_model"] == "flux-pro-image")
        .expect("设置了 manual_call_price 的托管模型在上游短暂漏报时应保留 missing 占位");
    assert_eq!(missing_flux["missing"], json!(true));
    assert_eq!(missing_flux["manual_call_price"], json!("0.5"));

    // 上游恢复返回 `flux-pro-image`，手动按次单价完好无损并重新生效。
    up.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "flux-pro-image"}, {"id": "gpt-4o"}]
    })));
    let recovered: Vec<Value> = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/refresh",
            akhub.base_url
        ),
        json!({}),
    )
    .await
    .json()
    .await
    .unwrap();
    let flux = recovered
        .iter()
        .find(|m| m["upstream_model"] == "flux-pro-image")
        .unwrap();
    assert_eq!(flux["missing"], json!(false));
    assert_eq!(flux["manual_call_price"], json!("0.5"));
    assert_eq!(flux["effective_call_price"], json!("0.5"));

    // 发送 1 次请求（按当时唯一候选 0.50/次结算）。
    let gw = reqwest::Client::new();
    let res = gw
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({
            "model": "flux-pro-image",
            "messages": [{"role": "user", "content": "draw"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    akhub.state.recorder.flush().await;

    // 事后把该模型的手动按次单价下调为 0.10/次：历史请求发生时没有 0.10/次 候选，不能虚构历史可省比例。
    let lower_resp = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_id}/models/apply",
            akhub.base_url
        ),
        json!({
            "changes": [
                {"upstream_model": "flux-pro-image", "manual_call_price": "0.1"}
            ]
        }),
    )
    .await;
    assert_eq!(lower_resp.status(), 200);

    let cost: Value = client
        .get(format!("{}/admin/api/cost?period=day", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let flux_cost = cost["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["logical_model"] == "flux-pro-image")
        .unwrap();
    assert_eq!(flux_cost["weighted_avg_call_price"], json!("0.5"));
    assert_eq!(flux_cost["cheapest_call_price"], json!("0.5"));
    assert_eq!(flux_cost["call_saving_vs_cheapest"], Value::Null);
}

/// 回归验证真实 `api.78ai.me` 现场场景：
/// 1. `/v1/models` 不含定价元数据，回退 `/api/v1/model-plaza`（上游拒绝携带 `Bearer sk-...`，
///    必须匿名请求才能返回 200）；
/// 2. 同一 Sub2API 站点存在多个同倍率（`rate_multiplier = 1`）的按次/生图分组
///    （`Gemini【酒馆按次-稳定】` 0.05/次、`🌇GPT-Image-不超分` 0.006/张、`🌇GPT-image-0.003/张` 0.003/张），
///    点击「同步按次价格」后每个账号都能精确命中各自所属分组的按次单价，互不串价。
#[tokio::test]
async fn sub2api_plaza_anonymous_auth_and_multi_group_disambiguation_78ai_shape() {
    let (akhub, client) = spawn_admin_with_settings(akhub::app::Settings::default()).await;

    let up_tavern = FakeUpstream::spawn().await;
    let up_img_006 = FakeUpstream::spawn().await;
    let up_img_003 = FakeUpstream::spawn().await;

    let plaza_payload = json!({
        "code": 0,
        "message": "ok",
        "data": {
            "groups": [
                {
                    "id": 69,
                    "name": "Gemini【性价比-反重力】",
                    "rate_multiplier": 0.3,
                    "models": [
                        {"name": "gemini-3.8-flash", "pricing": {"billing_mode": "token", "input_price": 7.5e-7}}
                    ]
                },
                {
                    "id": 59,
                    "name": "Gemini【酒馆按次-稳定】",
                    "description": "全模型0.05/次",
                    "rate_multiplier": 1,
                    "models": [
                        {"name": "gemini-3.8-flash", "pricing": {"billing_mode": "per_request", "per_request_price": 0.05}},
                        {"name": "gemini-4-carbon", "pricing": {"billing_mode": "per_request", "per_request_price": 0.05}}
                    ]
                },
                {
                    "id": 46,
                    "name": "🌇GPT-Image-不超分",
                    "description": "不超分-0.006/张",
                    "rate_multiplier": 1,
                    "models": [
                        {"name": "gpt-image-2", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.006}]}},
                        {"name": "gpt-image-2.5", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.006}]}}
                    ]
                },
                {
                    "id": 10,
                    "name": "🌇GPT-image-0.003/张",
                    "description": "全网源头低价",
                    "rate_multiplier": 1,
                    "models": [
                        {"name": "gpt-image-2", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.003}]}},
                        {"name": "gpt-image-2.5", "pricing": {"billing_mode": "image", "intervals": [{"tier_label": "1K", "per_request_price": 0.003}]}}
                    ]
                }
            ]
        }
    });

    for up in [&up_tavern, &up_img_006, &up_img_003] {
        up.set_billing(Some(json!({
            "object": "sub2api.key_billing",
            "schema_version": 1,
            "billing_scope": "token",
            "effective_rate_multiplier": 1.0,
            "observed_at": "2026-12-11T00:00:00Z"
        })));
        up.set_model_plaza(Some(plaza_payload.clone()));
    }
    up_tavern.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "gemini-3.8-flash"}, {"id": "gemini-4-carbon"}]
    })));
    for up in [&up_img_006, &up_img_003] {
        up.set_models(Some(json!({
            "object": "list",
            "data": [{"id": "gpt-image-2"}, {"id": "gpt-image-2.5"}]
        })));
    }

    let create = |name: &str, base_url: &str| {
        json!({
            "group_id": akhub.group_id,
            "name": name,
            "base_url": base_url,
            "keys": [{"api_key": "sk-78ai-test"}],
            "preferred_protocol": Protocol::OpenAiResponses.as_str(),
            "multiplier_mode": "sub2api",
            "manual_multiplier": "1",
            "allow_private_network": true,
        })
    };

    let cases = [
        (
            "api.78ai.me-Gemini-酒馆专用005每次",
            &up_tavern.base_url,
            "gemini-4-carbon",
            "0.05",
        ),
        (
            "api.78ai.me-GPT-image-0.006/张",
            &up_img_006.base_url,
            "gpt-image-2",
            "0.006",
        ),
        (
            "api.78ai.me-GPT-image-0.003/张",
            &up_img_003.base_url,
            "gpt-image-2",
            "0.003",
        ),
    ];

    for (acc_name, base_url, check_model, expected_price) in cases {
        let resp = admin_post(
            &client,
            format!("{}/admin/api/accounts", akhub.base_url),
            create(acc_name, base_url),
        )
        .await;
        assert_eq!(resp.status(), 201);
        let acc_id = resp.json::<Value>().await.unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();

        let refresh_m = admin_post(
            &client,
            format!(
                "{}/admin/api/accounts/{acc_id}/models/refresh",
                akhub.base_url
            ),
            json!({}),
        )
        .await;
        assert_eq!(refresh_m.status(), 200);

        let sync_res = admin_post(
            &client,
            format!(
                "{}/admin/api/accounts/{acc_id}/models/refresh-call-prices",
                akhub.base_url
            ),
            json!({}),
        )
        .await;
        assert_eq!(sync_res.status(), 200, "{acc_name} 同步按次价格应成功");
        let body: Value = sync_res.json().await.unwrap();
        assert_eq!(body["source"], json!("sub2api_plaza"));
        let model = body["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["upstream_model"] == check_model)
            .unwrap();
        assert_eq!(
            model["upstream_call_price"],
            json!(expected_price),
            "{acc_name} 的 {check_model} 应命中精确按次价 {expected_price}"
        );
    }
}

#[tokio::test]
async fn call_price_limit_lowest_first_and_video_pricing_closed_loop() {
    let (akhub, client) = spawn_admin_with_settings(akhub::app::Settings::default()).await;

    // 建分组：开启按次最低价严格优先，并设置分组级按次单价上限 0.05。
    let g_resp = admin_post(
        &client,
        format!("{}/admin/api/groups", akhub.base_url),
        json!({
            "name": "按次闭环组",
            "multiplier_limit": "2.0",
            "call_price_limit": "0.05",
            "per_call_lowest_price_first": true
        }),
    )
    .await;
    assert_eq!(g_resp.status(), 201);
    let g_body: Value = g_resp.json().await.unwrap();
    let group_id = g_body["group"]["id"].as_str().unwrap().to_string();
    let group_key = g_body["key"].as_str().unwrap().to_string();
    assert_eq!(g_body["group"]["call_price_limit"], "0.05");
    assert_eq!(g_body["group"]["per_call_lowest_price_first"], true);

    // 上游 A（0.03/次 + 视频 0.12/s），上游 B（0.04/次），上游 C（0.08/次，超分组上限 0.05）。
    let up_a = FakeUpstream::spawn().await;
    up_a.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "img-loop"}, {"id": "vid-loop"}]
    })));
    up_a.set_billing(Some(json!({
        "object": "sub2api.key_billing",
        "schema_version": 1,
        "effective_rate_multiplier": 1.0
    })));
    up_a.set_model_plaza(Some(json!({
        "data": {
            "groups": [{
                "id": 1,
                "name": "default",
                "rate_multiplier": 1.0,
                "models": [
                    {"name": "img-loop", "pricing": {"billing_mode": "image", "per_request": 0.03}},
                    {"name": "vid-loop", "pricing": {"billing_mode": "video", "intervals": [{"min_seconds": 0, "per_second_price": 0.12}]}}
                ]
            }]
        }
    })));
    up_a.fallback(common::Behavior::Json(
        200,
        json!({"id": "from-a-003", "choices": [{"index": 0, "message": {"role": "assistant", "content": "a"}, "finish_reason": "stop"}]}),
    ));

    let up_b = FakeUpstream::spawn().await;
    up_b.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "img-loop"}]
    })));
    up_b.fallback(common::Behavior::Json(
        200,
        json!({"id": "from-b-004", "choices": [{"index": 0, "message": {"role": "assistant", "content": "b"}, "finish_reason": "stop"}]}),
    ));

    let up_c = FakeUpstream::spawn().await;
    up_c.set_models(Some(json!({
        "object": "list",
        "data": [{"id": "img-loop"}]
    })));
    up_c.fallback(common::Behavior::Json(
        200,
        json!({"id": "from-c-008", "choices": [{"index": 0, "message": {"role": "assistant", "content": "c"}, "finish_reason": "stop"}]}),
    ));

    let create_acc = |name: &str, url: &str| {
        json!({
            "group_id": group_id,
            "name": name,
            "base_url": url,
            "preferred_protocol": Protocol::OpenAiChat,
            "default_priority": 50,
            "multiplier_mode": "manual",
            "manual_multiplier": "1.0",
            "allow_private_network": true,
            "keys": [{"label": "k", "api_key": "sk-test", "enabled": true}]
        })
    };

    let acc_a: Value = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        create_acc("acc-a-003", &up_a.base_url),
    )
    .await
    .json()
    .await
    .unwrap();
    let acc_a_id = acc_a["id"].as_str().unwrap().to_string();

    let acc_b: Value = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        create_acc("acc-b-004", &up_b.base_url),
    )
    .await
    .json()
    .await
    .unwrap();
    let acc_b_id = acc_b["id"].as_str().unwrap().to_string();

    let acc_c: Value = admin_post(
        &client,
        format!("{}/admin/api/accounts", akhub.base_url),
        create_acc("acc-c-008", &up_c.base_url),
    )
    .await
    .json()
    .await
    .unwrap();
    let acc_c_id = acc_c["id"].as_str().unwrap().to_string();

    for id in [&acc_a_id, &acc_b_id, &acc_c_id] {
        assert_eq!(
            admin_post(
                &client,
                format!("{}/admin/api/accounts/{id}/models/refresh", akhub.base_url),
                json!({})
            )
            .await
            .status(),
            200
        );
    }

    // 同步上游 A（含图片按次与视频按秒）。
    let sync_a: Value = admin_post(
        &client,
        format!(
            "{}/admin/api/accounts/{acc_a_id}/models/refresh-call-prices",
            akhub.base_url
        ),
        json!({}),
    )
    .await
    .json()
    .await
    .unwrap();
    let vid_row = sync_a["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["upstream_model"] == "vid-loop")
        .unwrap();
    assert_eq!(vid_row["upstream_video_price"], "0.12");
    assert_eq!(vid_row["effective_video_price"], "0.12");

    // 启用三个账号的 img-loop（B 手动 0.04，C 手动 0.08），A 同步已拿到 0.03。
    assert_eq!(
        admin_post(
            &client,
            format!(
                "{}/admin/api/accounts/{acc_a_id}/models/apply",
                akhub.base_url
            ),
            json!({"changes": [{"upstream_model": "img-loop", "selected": true}]})
        )
        .await
        .status(),
        200
    );
    assert_eq!(
        admin_post(
            &client,
            format!("{}/admin/api/accounts/{acc_b_id}/models/apply", akhub.base_url),
            json!({"changes": [{"upstream_model": "img-loop", "selected": true, "manual_call_price": "0.04"}]})
        )
        .await
        .status(),
        200
    );
    assert_eq!(
        admin_post(
            &client,
            format!("{}/admin/api/accounts/{acc_c_id}/models/apply", akhub.base_url),
            json!({"changes": [{"upstream_model": "img-loop", "selected": true, "manual_call_price": "0.08"}]})
        )
        .await
        .status(),
        200
    );

    // 1. per_call_lowest_price_first=true：连续 5 次请求全部严格命中 0.03 的 A。
    for _ in 0..5 {
        let body: Value = common::client()
            .post(format!("{}/v1/chat/completions", akhub.base_url))
            .bearer_auth(&group_key)
            .json(&json!({
                "model": "img-loop",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(body["id"], "from-a-003");
    }

    // 2. 通过 PATCH /admin/api/logical-models/{id} 收紧模型按次上限到 0.02：
    //    /v1/models 必须隐藏 img-loop，直接请求返回 403。
    let models_list: Value = client
        .get(format!("{}/admin/api/logical-models", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let img_lm_id = models_list["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "img-loop" && m["group_id"] == group_id)
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let patch_res = client
        .patch(format!(
            "{}/admin/api/logical-models/{img_lm_id}",
            akhub.base_url
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"call_price_limit": "0.02"}))
        .send()
        .await
        .unwrap();
    assert_eq!(patch_res.status(), 200);
    let patched: Value = patch_res.json().await.unwrap();
    assert_eq!(patched["call_price_limit"], "0.02");
    assert_eq!(patched["effective_call_price_limit"], "0.02");
    let blocked_group: Value = client
        .get(format!("{}/admin/api/groups/{group_id}", akhub.base_url))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let alerts = blocked_group["alerts"].as_array().unwrap();
    assert!(
        alerts.iter().any(|a| a["level"] == "danger"
            && a["text"].as_str().is_some_and(|s| s.contains("全部不可用"))),
        "超过按次上限的目标不能再算作可用：{alerts:?}"
    );

    let v1_models: Value = common::client()
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&group_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !v1_models["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "img-loop"),
        "全部目标超过模型按次上限时 /v1/models 必须隐藏 img-loop: {v1_models}"
    );

    let blocked = common::client()
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .bearer_auth(&group_key)
        .json(&json!({
            "model": "img-loop",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 403);

    // 3. 传 null 清空模型按次上限 → 恢复继承分组上限 0.05，/v1/models 重新列出 img-loop。
    let clear_model_res = client
        .patch(format!(
            "{}/admin/api/logical-models/{img_lm_id}",
            akhub.base_url
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"call_price_limit": null}))
        .send()
        .await
        .unwrap();
    assert_eq!(clear_model_res.status(), 200);
    let cleared_model: Value = clear_model_res.json().await.unwrap();
    assert!(
        cleared_model["call_price_limit"].is_null(),
        "模型上限应被 null 清空: {cleared_model}"
    );
    assert_eq!(cleared_model["effective_call_price_limit"], "0.05");

    let v1_models_after: Value = common::client()
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&group_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        v1_models_after["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "img-loop"),
        "清空模型上限并恢复继承分组 0.05 后 /v1/models 应重新列出 img-loop: {v1_models_after}"
    );

    // 4. 传 null 清空分组按次上限。
    let clear_group_res = client
        .patch(format!("{}/admin/api/groups/{group_id}", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"call_price_limit": null}))
        .send()
        .await
        .unwrap();
    assert_eq!(clear_group_res.status(), 200);
    let cleared_group: Value = clear_group_res.json().await.unwrap();
    assert!(
        cleared_group["call_price_limit"].is_null(),
        "分组上限应被 null 清空: {cleared_group}"
    );
}
