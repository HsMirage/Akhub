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
    save_quote(akhub, account_id, upstream_model, quote).await;
}

async fn save_quote(
    akhub: &common::Akhub,
    account_id: &str,
    upstream_model: &str,
    quote: ModelPriceQuote,
) {
    let row = AccountModelRow {
        upstream_model: upstream_model.into(),
        public_name: upstream_model.into(),
        selected: true,
        excluded: false,
        missing: false,
        discovered_at: akhub::storage::now_unix(),
        upstream_call_price: quote.call_price,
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

#[tokio::test]
async fn daily_earnings_uses_sub2api_debits_and_freezes_prices_at_dispatch() {
    use axum::extract::Query;
    use axum::http::HeaderMap;
    use std::collections::HashMap;

    let (hub, admin) = spawn_admin_hub().await;
    let url = format!("{}/admin/api/daily-earnings", hub.base_url);
    let date = "2026-01-02";
    let day = format!("{url}?date={date}");
    let model_url = format!("{url}/models?date={date}&group_id=7");
    for path in [&day, &model_url] {
        assert_eq!(reqwest::get(path).await.unwrap().status(), 401);
    }
    for query in [
        "?date=2026-02-29",
        "?date=9999-01-01",
        "/models?date=2026-01-02&group_id=0",
    ] {
        assert_eq!(
            admin
                .get(format!("{url}{query}"))
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }

    let read = |url: &str| {
        let req = admin.get(url);
        async move {
            let res = req.send().await.unwrap();
            assert_eq!(res.status(), 200);
            res.json::<Value>().await.unwrap()
        }
    };
    let no_token = read(&day).await;
    assert!(
        no_token["sales_error"]
            .as_str()
            .unwrap()
            .contains("管理员令牌")
    );

    let directory = std::sync::Arc::new(std::sync::Mutex::new(json!({
        "code":0, "data":[{"id":7,"name":" 主力 "}]
    })));
    let responder = directory.clone();
    let mock = Router::new().route(
        "/api/v1/admin/groups/all",
        get(move |headers: HeaderMap, Query(q): Query<HashMap<String,String>>| {
            let responder = responder.clone();
            async move {
                assert_eq!(headers["x-api-key"],"test-dashboard-key");
                assert_eq!(q["include_inactive"],"true");
                Json(responder.lock().unwrap().clone())
            }
        }),
    ).route(
        "/api/v1/admin/dashboard/{kind}",
        get(
            |axum::extract::Path(kind): axum::extract::Path<String>,
             headers: HeaderMap,
             Query(q): Query<HashMap<String, String>>| async move {
                assert_eq!(headers["x-api-key"], "test-dashboard-key");
                assert_eq!(q["timezone"], "Asia/Shanghai");
                assert_eq!(q["start_date"], q["end_date"]);
                let mut data = json!({"start_date":q["start_date"],"end_date":q["end_date"]});
                if q["start_date"] == "2026-01-04" {
                    return Json(json!({"code":0,"data":{"groups":[], "start_date":"2026-01-03", "end_date":"2026-01-03"}}));
                }
                if q["start_date"] == "2026-01-05" {
                    data["groups"] = Value::Null;
                    return Json(json!({"code":0, "data":data}));
                }
                if kind == "groups" {
                    assert!(!q.contains_key("group_id"));
                    data["groups"] = json!([{"group_id":7, "group_name":"主力", "requests":2,
                    "cost":10.0, "actual_cost":1.25, "account_cost":99.0}]);
                } else {
                    assert_eq!(kind, "models");
                    assert_eq!(q["group_id"], "7");
                    assert_eq!(q["model_source"], "upstream");
                    data["models"] = json!([{"model":"demo","requests":2,"actual_cost":1.25}]);
                }
                Json(json!({"code":0, "data":data}))
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let cfg = downstream::Config {
        base_url: format!("http://{addr}/v1/"),
        allow_private_network: true,
        ..Default::default()
    };
    downstream::save_config(
        &hub.state.store,
        &hub.state.cipher,
        &cfg,
        Some(Some("test-dashboard-key")),
    )
    .await
    .unwrap();

    let up = FakeUpstream::spawn().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "测试账号",
            &up.base_url,
            Protocol::OpenAiChat,
            "demo",
            "demo",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;
    set_model_quote(&hub, &wired.account_id, "demo", "2", "8").await;
    let mut ids = Vec::new();
    for stream in [false, true] {
        if stream {
            up.script([common::Behavior::RawSse(vec![
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\n".into(),
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n".into(),
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}\n\n".into(),
                "data: [DONE]\n\n".into()
            ])]);
        }
        let res = common::chat(
            &hub,
            json!({"model":"demo","stream":stream,
            "messages":[{"role":"user","content":"test"}]}),
        )
        .await;
        assert_eq!(res.status(), 200);
        ids.push(
            res.headers()["x-akhub-request-id"]
                .to_str()
                .unwrap()
                .to_owned(),
        );
        let _ = res.bytes().await.unwrap();
    }
    hub.state.recorder.flush().await;
    set_model_quote(&hub, &wired.account_id, "demo", "20", "80").await;
    let start = time::macros::datetime!(2026-01-01 16:00 UTC).unix_timestamp();
    let store = &hub.state.store;
    for (id, ts) in ids.iter().zip([start, start + 86399]) {
        sqlx::query("UPDATE request_records SET started_at = ? WHERE request_id = ?")
            .bind(ts)
            .bind(id)
            .execute(store.pool())
            .await
            .unwrap();
    }
    let report = read(&day).await;
    assert_eq!(report["sales_error"], Value::Null, "{report}");
    assert_eq!(report["groups"][0]["actual_cost"], 1.25);
    assert!(report["groups"][0].get("account_cost").is_none());
    assert!(!report.to_string().contains("test-dashboard-key"));
    assert_eq!(
        report["costs"],
        json!([{"group_id":7,"group_name":"主力","ambiguous_name":false,"model":"demo",
        "requests":2,"priced":2,"reference":0,"cost_nanos":36000}])
    );
    // 仅有一个分组产生销售，也要识别同名的未交易分组。无法取得目录时保留金额。
    *directory.lock().unwrap() =
        json!({"code":0,"data":[{"id":7,"name":"主力"},{"id":8,"name":" 主力 "}]});
    let duplicate = read(&day).await;
    assert!(duplicate["costs"][0]["group_id"].is_null());
    assert_eq!(duplicate["costs"][0]["ambiguous_name"], true);
    *directory.lock().unwrap() = json!({"code":403,"message":"not authorized"});
    let unavailable = read(&day).await;
    assert!(unavailable["costs"][0]["group_id"].is_null());
    assert_eq!(unavailable["costs"][0]["cost_nanos"], 36000);
    assert_eq!(unavailable["directory_unavailable"], true);
    assert_eq!(unavailable["groups"][0]["actual_cost"], 1.25);

    // 已明确绑定 ID 的记录不依赖目录权限。
    sqlx::query("UPDATE request_costs SET downstream_group_id = 7")
        .execute(store.pool())
        .await
        .unwrap();
    let bound = read(&day).await;
    assert_eq!(bound["directory_unavailable"], false);
    assert_eq!(bound["costs"][0]["group_id"], 7);
    sqlx::query("UPDATE request_costs SET downstream_group_id = NULL, observed_group_id = 9")
        .execute(store.pool())
        .await
        .unwrap();
    *directory.lock().unwrap() = json!({"code":0, "data":[{"id":7,"name":"主力"}]});
    let recycled = read(&day).await;
    assert!(
        recycled["costs"][0]["group_id"].is_null(),
        "不能将已知原 ID 的成本计入复用名称的新分组"
    );
    sqlx::query("UPDATE request_costs SET observed_group_id = NULL")
        .execute(store.pool())
        .await
        .unwrap();

    let models = read(&model_url).await;
    assert_eq!(models[0]["actual_cost"], 1.25);
    let wrong_day = read(&format!("{url}?date=2026-01-04")).await;
    assert!(wrong_day["sales_error"].is_string());
    let empty = read(&format!("{url}?date=2026-01-05")).await;
    assert!(empty["sales_error"].is_null());
    assert_eq!(empty["groups"], json!([]));
    for adjacent in ["2026-01-01", "2026-01-03"] {
        assert_eq!(
            read(&format!("{url}?date={adjacent}")).await["costs"],
            json!([])
        );
    }

    // 同一 ID 覆写应清掉旧快照。无历史报价时，当前单价估算单独标记。
    let mut old = store.list_request_records(1, 0).await.unwrap().remove(0);
    old.request_id = ids[0].clone();
    old.started_at = start;
    store.insert_request_records(&[old.clone()]).await.unwrap();
    let revalued = read(&day).await;
    assert_eq!(revalued["costs"][0]["group_id"], 7);
    assert_eq!(revalued["costs"][0]["reference"], 1);
    assert_eq!(revalued["costs"][0]["cost_nanos"], 198000);
    old.error_code = Some("client_gone".into());
    store.insert_request_records(&[old]).await.unwrap();
    assert_eq!(read(&day).await["costs"][0]["requests"], 1);
    store
        .prune_request_records(start + 86400, 10)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_costs")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn earnings_counts_images_and_video_seconds_at_the_chosen_tier() {
    let (hub, _) = spawn_admin_hub().await;
    let up = FakeUpstream::spawn().await;
    let price = |s: &str| Multiplier::parse(s).unwrap();
    let target = wire_target(
        &hub,
        TargetSpec::new(
            "媒体账号",
            &up.base_url,
            Protocol::OpenAiChat,
            "media-primary",
            "media",
            10,
        )
        .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;
    let send = |mut body: Value| {
        body["model"] = json!("media");
        body["messages"] = json!([{"role":"user", "content":"test"}]);
        common::chat(&hub, body)
    };

    // 按张或按秒均按中转站记账单位，不能误用 Token 的人民币换汇规则。
    save_quote(
        &hub,
        &target.account_id,
        "media",
        ModelPriceQuote {
            currency: Some("CNY".into()),
            billing_mode: PriceBillingMode::Image,
            call_price: Some(price("0.1")),
            call_price_tiers: [("2k".into(), price("0.25"))].into_iter().collect(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(send(json!({"n":3, "resolution":"2k"})).await.status(), 200);
    save_quote(
        &hub,
        &target.account_id,
        "media",
        ModelPriceQuote {
            currency: Some("CNY".into()),
            billing_mode: PriceBillingMode::Video,
            video_per_sec: Some(price("0.1")),
            video_price_tiers: [("1080p".into(), price("0.5"))].into_iter().collect(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        send(json!({"resolution":"1080p","seconds":"5"}))
            .await
            .status(),
        200
    );
    assert_eq!(send(json!({"resolution":"1080p"})).await.status(), 200);
    save_quote(
        &hub,
        &target.account_id,
        "media",
        ModelPriceQuote {
            currency: Some("CNY".into()),
            billing_mode: PriceBillingMode::Token,
            input_per_mtok: Some(price("14.4")),
            output_per_mtok: Some(price("57.6")),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(send(json!({})).await.status(), 200);
    hub.state.recorder.flush().await;
    let values: Vec<Option<i64>> = sqlx::query_scalar(
        "SELECT cost_nanos FROM request_costs WHERE requested_alias = 'media' ORDER BY cost_nanos",
    )
    .fetch_all(hub.state.store.pool())
    .await
    .unwrap();
    assert_eq!(
        values,
        [None, Some(18_000), Some(375_000_000), Some(1_250_000_000)]
    );
}

#[tokio::test]
async fn earnings_keeps_dispatch_group_and_fx_while_waiting_for_upstream() {
    let hub = spawn_akhub_with(Settings::default(), |g| {
        g.name = "日报".into();
        g.enforce_downstream_price = false;
    })
    .await;
    let up = FakeUpstream::spawn().await;
    let target = wire_target(
        &hub,
        TargetSpec::new(
            "quote",
            &up.base_url,
            Protocol::OpenAiChat,
            "demo",
            "demo",
            10,
        ),
    )
    .await;
    save_quote(
        &hub,
        &target.account_id,
        "demo",
        ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            currency: Some("CNY".into()),
            input_per_mtok: Some(Multiplier::parse("7.2").unwrap()),
            output_per_mtok: Some(Multiplier::parse("28.8").unwrap()),
            ..Default::default()
        },
    )
    .await;
    let publish = |id: i64, fx: &str| {
        let cfg = downstream::Config {
            enabled: true,
            cny_per_usd: Multiplier::parse(fx).unwrap(),
            ..Default::default()
        };
        let body = json!({"groups":[{"name":"日报","id":id}]});
        let groups =
            downstream::parse_sub2api_downstream_plaza(body.to_string().as_bytes()).unwrap();
        hub.state
            .runtime
            .downstream
            .replace_success(&cfg, groups, akhub::storage::now_unix());
    };
    let send = || {
        common::chat(
            &hub,
            json!({"model":"demo","messages":[{"role":"user","content":"test"}]}),
        )
    };
    publish(7, "7.2");
    up.script([common::Behavior::Hang]);
    let first = tokio::spawn(send());
    up.wait_for_requests(1).await;
    // 终检已通过，上游尚未返回。后续刷新只应影响下一笔账。
    publish(8, "3.6");
    up.release();
    assert_eq!(first.await.unwrap().status(), 200);
    assert_eq!(send().await.status(), 200);
    hub.state.recorder.flush().await;
    let costs: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT observed_group_id, cost_nanos FROM request_costs ORDER BY observed_group_id",
    )
    .fetch_all(hub.state.store.pool())
    .await
    .unwrap();
    assert_eq!(costs, [(7, 18_000), (8, 36_000)]);
}

#[tokio::test]
async fn earnings_sums_only_individually_priceable_history() {
    let (hub, admin) = spawn_admin_hub().await;
    let up = FakeUpstream::spawn().await;
    let target = wire_target(
        &hub,
        TargetSpec::new(
            "历史",
            &up.base_url,
            Protocol::OpenAiChat,
            "legacy",
            "legacy",
            10,
        ),
    )
    .await;
    let price = |n| Multiplier::from_raw(n);
    save_quote(
        &hub,
        &target.account_id,
        "legacy",
        ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            input_per_mtok: Some(Multiplier::ONE),
            cache_read_per_mtok: Some(price(100_000)),
            ..Default::default()
        },
    )
    .await;
    let res = common::chat(
        &hub,
        json!({"model":"legacy","messages":[{"role":"user","content":"test"}]}),
    )
    .await;
    assert_eq!(res.status(), 200);
    hub.state.recorder.flush().await;
    let store = &hub.state.store;
    let mut base = store.list_request_records(1, 0).await.unwrap().remove(0);
    base.started_at = time::macros::datetime!(2026-01-02 04:00 UTC).unix_timestamp();
    let mut records = Vec::new();
    for (id, input, output, read) in [
        ("known-input", 10, 0, 0),
        ("missing-output-price", 10, 1, 0),
        ("known-cache", 100, 0, 10),
        ("invalid-cache", 1, 0, 10),
    ] {
        let mut row = base.clone();
        row.request_id = id.into();
        row.input_tokens = Some(input);
        row.output_tokens = Some(output);
        row.cache_read_tokens = Some(read);
        records.push(row);
    }
    for (name, mode) in [
        ("photo", PriceBillingMode::Image),
        ("once", PriceBillingMode::PerRequest),
    ] {
        let wired = wire_target(
            &hub,
            TargetSpec::new(name, &up.base_url, Protocol::OpenAiChat, name, name, 10),
        )
        .await;
        save_quote(
            &hub,
            &wired.account_id,
            name,
            ModelPriceQuote {
                billing_mode: mode,
                call_price: Some(price(100_000)),
                ..Default::default()
            },
        )
        .await;
        let mut row = base.clone();
        row.request_id = name.into();
        row.logical_model = Some(name.into());
        row.upstream_model = Some(name.into());
        row.account_id = Some(wired.account_id);
        row.target_id = Some(wired.target_id);
        row.effective_call_price = Some(price(100_000));
        records.push(row.clone());
        if name == "once" {
            row.request_id = "removed".into();
            row.target_id = Some("gone".into());
            records.push(row);
        }
    }
    store.insert_request_records(&records).await.unwrap();
    let report: Value = admin
        .get(format!(
            "{}/admin/api/daily-earnings?date=2026-01-02",
            hub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let by_model = |name: &str| {
        report["costs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["model"] == name)
            .unwrap()
    };
    assert_eq!(by_model("legacy")["requests"], 4);
    assert_eq!(by_model("legacy")["priced"], 2);
    assert_eq!(by_model("legacy")["cost_nanos"], 101_000);
    assert_eq!(by_model("photo")["priced"], 0);
    assert_eq!(by_model("once")["requests"], 2);
    assert_eq!(by_model("once")["priced"], 1);
    assert_eq!(by_model("once")["cost_nanos"], 100_000_000);
    assert_eq!(by_model("once")["reference"], 1);
}

#[tokio::test]
async fn earnings_requires_an_explicit_id_when_group_names_collide() {
    let up = FakeUpstream::spawn().await;
    for binding in [None, Some(9)] {
        let hub = spawn_akhub_with(Settings::default(), move |g| {
            g.name = "api".into();
            g.downstream_group_id = binding;
            g.enforce_downstream_price = false;
        })
        .await;
        wire_target(
            &hub,
            TargetSpec::new(
                "报价",
                &up.base_url,
                Protocol::OpenAiChat,
                "demo",
                "demo",
                10,
            ),
        )
        .await;
        let groups = downstream::parse_sub2api_downstream_plaza(
            br#"{"groups":[{"id":7,"name":"API"},{"id":9,"name":" api "}]}"#,
        )
        .unwrap();
        hub.state.runtime.downstream.replace_success(
            &Default::default(),
            groups,
            akhub::storage::now_unix(),
        );
        let response = common::chat(
            &hub,
            json!({"model":"demo","messages":[{"role":"user","content":"test"}]}),
        )
        .await;
        assert_eq!(response.status(), 200);
        hub.state.recorder.flush().await;
        let (id, ambiguous): (Option<i64>, bool) =
            sqlx::query_as("SELECT downstream_group_id, ambiguous_name FROM request_costs")
                .fetch_one(hub.state.store.pool())
                .await
                .unwrap();
        assert_eq!((id, ambiguous), (binding, binding.is_none()));
    }
}

#[tokio::test]
async fn earnings_honors_manual_call_then_manual_token_over_retained_media_prices() {
    let hub = common::spawn_akhub().await;
    let up = FakeUpstream::spawn().await;
    let target = wire_target(
        &hub,
        TargetSpec::new(
            "手动报价",
            &up.base_url,
            Protocol::OpenAiChat,
            "demo",
            "demo",
            10,
        ),
    )
    .await;
    let store = &hub.state.store;
    let mut row = store
        .list_account_models(&target.account_id)
        .await
        .unwrap()
        .remove(0);
    row.manual_token_prices.input_per_mtok = Some(Multiplier::ONE);
    row.manual_token_prices.output_per_mtok = Some(Multiplier::parse("4").unwrap());
    for (mode, manual) in [
        (PriceBillingMode::PerRequest, None),
        (PriceBillingMode::Image, None),
        (PriceBillingMode::Video, None),
        (
            PriceBillingMode::PerRequest,
            Some(Multiplier::parse("0.25").unwrap()),
        ),
    ] {
        row.manual_call_price = manual;
        row.upstream_call_price = mode
            .is_per_call()
            .then_some(Multiplier::parse("0.1").unwrap());
        row.upstream_price = ModelPriceQuote {
            billing_mode: mode,
            call_price: row.upstream_call_price,
            video_per_sec: (mode == PriceBillingMode::Video).then_some(Multiplier::ONE),
            ..Default::default()
        };
        store
            .upsert_account_model(&target.account_id, &row)
            .await
            .unwrap();
        hub.state.reload_config().await.unwrap();
        let res = common::chat(
            &hub,
            json!({"model":"demo","messages":[{"role":"user","content":"test"}],
            "n":2,"seconds":5}),
        )
        .await;
        assert_eq!(res.status(), 200);
    }
    hub.state.recorder.flush().await;
    // 假上游每次返回 10 个输入、2 个输出，手动按量单价下每次 0.000018 美元。
    let costs: Vec<i64> =
        sqlx::query_scalar("SELECT cost_nanos FROM request_costs ORDER BY cost_nanos")
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert_eq!(costs, [18_000, 18_000, 18_000, 250_000_000]);
}

#[tokio::test]
async fn earnings_prices_token_only_inputs_but_not_missing_chat_usage_or_search_units() {
    use axum::routing::post;
    let (hub, admin) = spawn_admin_hub().await;
    let mock = Router::new()
        .route("/v1/embeddings", post(|| async {
            Json(json!({"object":"list","data":[{"embedding":[0.2]}],"usage":{"prompt_tokens":10,"total_tokens":10}}))
        }))
        .route("/v1/rerank", post(|Json(body): Json<Value>| async move {
            let meta = if body["query"] == "units" {
                json!({"billed_units":{"search_units":3}})
            } else {
                json!({"tokens":{"input_tokens":18}})
            };
            Json(json!({"results":[{"index":0,"relevance_score":1}],"meta":meta}))
        }))
        .route("/v1/chat/completions", post(|| async {
            Json(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                        "usage":{"prompt_tokens":20}}))
        }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let target = wire_target(
        &hub,
        TargetSpec::new(
            "按量",
            &format!("http://{addr}"),
            Protocol::OpenAiChat,
            "sample",
            "sample",
            10,
        ),
    )
    .await;
    set_model_quote(&hub, &target.account_id, "sample", "1", "4").await;
    for (path, body) in [
        ("embeddings", json!({"model":"sample","input":"a"})),
        (
            "rerank",
            json!({"model":"sample","query":"tokens","documents":["a"]}),
        ),
        (
            "rerank",
            json!({"model":"sample","query":"units","documents":["a"]}),
        ),
        (
            "chat/completions",
            json!({"model":"sample","messages":[{"role":"user","content":"a"}]}),
        ),
    ] {
        let response = common::client()
            .post(format!("{}/v1/{path}", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{path}");
    }
    hub.state.recorder.flush().await;
    let store = &hub.state.store;
    let costs:Vec<(i64,Option<i64>,Option<i64>)>=sqlx::query_as(
        "SELECT r.input_tokens, r.output_tokens, c.cost_nanos FROM request_records r JOIN request_costs c USING(request_id) ORDER BY r.input_tokens"
    ).fetch_all(store.pool()).await.unwrap();
    // 计价不篡改请求记录。搜索单位和缺输出的聊天均不按 Token 推算。
    assert_eq!(
        costs,
        [
            (3, None, None),
            (10, None, Some(10_000)),
            (18, None, Some(18_000)),
            (20, None, None)
        ]
    );

    sqlx::query("UPDATE request_records SET started_at=?")
        .bind(time::macros::datetime!(2026-01-02 04:00 UTC).unix_timestamp())
        .execute(store.pool())
        .await
        .unwrap();
    let daily = || async {
        let report: Value = admin
            .get(format!(
                "{}/admin/api/daily-earnings?date=2026-01-02",
                hub.base_url
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let cost = &report["costs"][0];
        assert_eq!(cost["requests"], 4);
        (
            cost["priced"].as_i64().unwrap(),
            cost["reference"].as_i64().unwrap(),
            cost["cost_nanos"].as_i64().unwrap(),
        )
    };
    assert_eq!(daily().await, (2, 0, 28_000));

    // 仅去掉搜索次数的快照，它也不能成为一笔按 Token 估算的参考成本。
    sqlx::query("DELETE FROM request_costs WHERE request_id IN (SELECT request_id FROM request_records WHERE input_tokens = 3)")
        .execute(store.pool()).await.unwrap();
    assert_eq!(daily().await, (2, 0, 28_000));

    // 模拟没有快照的旧数据。两笔重排的输入单位此时均不可辨，仅向量请求可核实。
    sqlx::query("DELETE FROM request_costs")
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(daily().await, (1, 1, 10_000));
}
