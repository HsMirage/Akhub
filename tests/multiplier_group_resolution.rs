//! 阶段验收：New API 这把 Key 的**真实档位**（§11.2）。
//!
//! 现场缺陷（用户报告）：ccmax 分组的账号填了访问令牌与用户 ID，刷新出的倍率是
//! 1X，而实际是 0.85x。根因不是"取不到倍率"，而是**取错了分组**：
//!
//! * New API 的 relay 计费按 **令牌分组** 走：`sk-` 令牌自己绑了分组时，它覆盖
//!   用户的默认分组（`middleware/auth.go` 的 TokenAuth）。
//! * 而 `/api/user/self/groups` 返回的倍率矩阵是按 **用户分组** 算的。
//!
//! 本文件锁死自动识别与自动更新解析链（与 Sub2API 一致，不再提供手动固定分组与「拉取分组」）：
//!
//! 1. 自动查令牌自己绑定的分组（`/api/token/search`），并随每次刷新自动更新；
//! 2. 令牌没绑分组（正常状态）才用用户默认分组（`/api/user/self`）；
//! 3. 两步都问不出来，才退回"最高档"保守估算——宁可估高，不能估低。
//! 4. 历史入参 `new_api_group` 会被忽略；原「拉取分组」与「预览分组」接口已移除（404）。

mod common;

use std::net::SocketAddr;
use std::sync::Arc;

use akhub::app::{AppState, Settings};
use common::FakeUpstream;
use serde_json::{Value, json};

async fn spawn_with_akhub() -> (String, reqwest::Client, common::Akhub) {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::bootstrap(dir.path(), Settings::default())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let router = akhub::server::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let client = reqwest::Client::builder()
        .cookie_store(true)
        // 首次设置必须带口令（§23.2）：测试直接读数据目录里的口令文件。
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-akhub-setup-token"),
            reqwest::header::HeaderValue::from_str(
                std::fs::read_to_string(dir.path().join("setup-token"))
                    .unwrap_or_default()
                    .trim(),
            )
            .unwrap(),
        )]))
        .build()
        .unwrap();
    let akhub = common::spawn_akhub_on(state, dir).await;
    (format!("http://{addr}"), client, akhub)
}

fn write(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
) -> reqwest::RequestBuilder {
    client
        .request(method, url)
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
}

async fn setup_admin(base: &str, client: &reqwest::Client) {
    let response = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/setup"),
    )
    .json(&json!({"username": "admin", "password": "correct horse battery"}))
    .send()
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
}

async fn create_group(base: &str, client: &reqwest::Client) -> String {
    let created: Value = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "主力", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    created["group"]["id"].as_str().unwrap().to_string()
}

/// 现场形状：ccmax=0.85 与 default=1.0 两个分组，最高档是 1.0。
///
/// 这正是缺陷的温床——"取最高档"会拿到 1.0，而令牌实际绑在 ccmax。
fn ccmax_groups() -> Value {
    json!({
        "success": true,
        "message": "",
        "data": {
            "ccmax": {"ratio": 0.85, "desc": "无限制可蒸馏"},
            "default": {"ratio": 1.0, "desc": ""}
        }
    })
}

/// 建一个 New API 自动倍率的账号，凭据齐备。
async fn create_new_api_account(
    base: &str,
    client: &reqwest::Client,
    upstream: &FakeUpstream,
    group_id: &str,
) -> String {
    let created: Value = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "冰峰-ccmax",
        "base_url": upstream.base_url,
        "keys": [{"api_key": "sk-ccmax-key"}],
        "preferred_protocol": "openai_chat",
        "multiplier_mode": "new_api",
        "manual_multiplier": "1",
        "new_api_token": "tok-绝密",
        "new_api_user_id": "42",
        "allow_private_network": true,
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    created["id"].as_str().unwrap().to_string()
}

async fn refresh(base: &str, client: &reqwest::Client, id: &str) -> (reqwest::StatusCode, Value) {
    let response = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{id}/refresh-multiplier"),
    )
    .send()
    .await
    .unwrap();
    let status = response.status();
    (status, response.json().await.unwrap())
}

/// **核心回归**：令牌绑在 ccmax（0.85）时，倍率必须是 0.85，而不是可用分组里的
/// 最高档 1.0。
///
/// 这条断言就是用户报的那个 bug：旧实现取 `max()`，必然回 1。
#[tokio::test]
async fn a_token_bound_to_a_group_uses_that_groups_ratio_not_the_highest() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(ccmax_groups()));
    // 这把 Key 在 New API 上自己绑定了 ccmax。
    upstream.set_token_search(Some(json!({
        "success": true,
        "message": "",
        "data": {"items": [{"id": 7, "name": "ccmax", "key": "sk-c****************key", "group": "ccmax"}]}
    })));

    let (base, client, _akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;

    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(
        payload["effective_multiplier"], "0.85",
        "令牌绑在 ccmax 就必须用 ccmax 的 0.85，而不是可用分组最高档：{payload}"
    );
}

/// 令牌没绑分组是**正常状态**（New API 里 `group` 默认空串），此时 relay 用用户
/// 默认分组，倍率必须跟着它走。
#[tokio::test]
async fn an_unbound_token_falls_back_to_the_users_default_group() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(ccmax_groups()));
    upstream.set_token_search(Some(json!({
        "success": true,
        "message": "",
        "data": {"items": [{"id": 7, "name": "未绑分组", "key": "sk-c****************key", "group": ""}]}
    })));
    upstream.set_user_self(Some(json!({
        "success": true,
        "message": "",
        "data": {"id": 42, "username": "u", "group": "ccmax"}
    })));

    let (base, client, _akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;

    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(payload["effective_multiplier"], "0.85", "{payload}");
}

/// 即使传入或数据库残留历史 `new_api_group` 字段，刷新也应自动识别实时分组，
/// 且当上游令牌分组变更时自动更新分组与倍率；已删除的拉取/预览分组接口返回 404。
#[tokio::test]
async fn new_api_group_auto_detects_and_auto_updates_on_change() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(ccmax_groups()));
    // 令牌实际绑定 ccmax（0.85）。
    upstream.set_token_search(Some(json!({
        "success": true,
        "data": {"items": [{"id": 7, "group": "ccmax"}]}
    })));

    let (base, client, akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;

    // 1) 传入历史字段 new_api_group 应被忽略并清空，刷新仍按 Key 实际分组识别为 ccmax (0.85)。
    let patched: Value = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{id}"),
    )
    .json(&json!({"new_api_group": "default"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert!(patched["new_api_group"].is_null(), "{patched}");
    let stored = akhub.state.store.account(&id).await.unwrap().unwrap();
    assert_eq!(stored.new_api_group, None);

    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(payload["effective_multiplier"], "0.85", "{payload}");

    // 2) 上游把这把 Key 的分组改为 default（1.0），下次刷新应自动更新为 default (1.0)。
    upstream.set_token_search(Some(json!({
        "success": true,
        "data": {"items": [{"id": 7, "group": "default"}]}
    })));
    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(payload["effective_multiplier"], "1", "{payload}");

    let list: Value = client
        .get(format!("{base}/admin/api/accounts"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let account = list["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["id"] == id.as_str())
        .expect("账号应当在列表里");
    assert_eq!(account["multiplier_group"], "default", "{account}");
    assert_eq!(account["multiplier_group_source"], "token", "{account}");
    assert_eq!(account["effective_multiplier"], "1", "{account}");

    // 3) 移除的拉取/预览分组接口不再注册（POST 返回 405；未知 GET 回落到管理端 SPA HTML 而非 JSON API）。
    let preview_resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/new-api/preview-groups"),
    )
    .json(&json!({"base_url": upstream.base_url, "allow_private_network": true}))
    .send()
    .await
    .unwrap();
    assert_eq!(
        preview_resp.status(),
        405,
        "removed POST preview-groups should be rejected with 405"
    );
    let list_groups_resp = client
        .get(format!("{base}/admin/api/accounts/{id}/multiplier-groups"))
        .send()
        .await
        .unwrap();
    let ct = list_groups_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    assert!(
        list_groups_resp.status() == 404 || ct.contains("text/html"),
        "removed GET multiplier-groups must not return JSON API, got status={} content-type={ct}",
        list_groups_resp.status()
    );
}

/// 解析不出来时必须**保守估高**（最高档），绝不能猜一个偏低的数——猜低是亏钱方向。
#[tokio::test]
async fn an_unresolvable_group_stays_conservative() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(ccmax_groups()));
    // 令牌接口回失败、用户接口 404（老版本 New API 的常见形态）。
    upstream.set_token_search(Some(json!({"success": false, "message": "令牌搜索被限流"})));
    // user_self 未设置 -> 404。

    let (base, client, _akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;

    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "问不出分组不该让整次刷新失败：{payload}");
    assert_eq!(
        payload["effective_multiplier"], "1",
        "解析不出档位就按最高档保守估算：{payload}"
    );
}

/// 令牌查询失败或返回空列表时，不得回退到可能偏低的用户默认分组，必须走最高档保守估算。
#[tokio::test]
async fn token_search_failure_uses_highest_fallback_instead_of_user_default() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(ccmax_groups()));
    // 令牌接口失败（例如上游限流/503），但用户默认分组是更便宜的 ccmax (0.85)。
    upstream.set_token_search(Some(json!({"success": false, "message": "令牌搜索被限流"})));
    upstream.set_user_self(Some(json!({
        "success": true,
        "message": "",
        "data": {"id": 42, "username": "u", "group": "ccmax"}
    })));

    let (base, client, _akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;

    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(
        payload["effective_multiplier"], "1",
        "令牌查询失败时不得用偏低的用户默认分组 0.85 替代最高档 1.0：{payload}"
    );

    // 未在搜索结果中确认到目标令牌（items 为空）同样不得回退用户默认分组。
    upstream.set_token_search(Some(json!({
        "success": true,
        "message": "",
        "data": {"items": []}
    })));
    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(
        payload["effective_multiplier"], "1",
        "令牌查询结果为空时不得用偏低的用户默认分组 0.85：{payload}"
    );
}

/// 分组归属要能在账号列表里看到，管理员才说得清"这个数凭什么可信"。
#[tokio::test]
async fn the_account_reports_which_group_the_ratio_came_from() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(ccmax_groups()));
    upstream.set_token_search(Some(json!({
        "success": true,
        "data": {"items": [{"id": 7, "group": "ccmax"}]}
    })));

    let (base, client, _akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;
    refresh(&base, &client, &id).await;

    let list: Value = client
        .get(format!("{base}/admin/api/accounts"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let account = list["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["id"] == id.as_str())
        .expect("账号应当在列表里");
    assert_eq!(account["multiplier_group"], "ccmax", "{account}");
    assert_eq!(account["multiplier_group_source"], "token", "{account}");
    assert_eq!(
        account["effective_multiplier"], "0.85",
        "列表上的数必须与刷新结果一致：{account}"
    );
}

/// **现场复现**：用 2026-10-12 从 newaicxy.xyz（用户报告的那台上游）实测抓到的
/// 真实分组表跑一遍，锁死"冰峰-ccmax"这个账号必须得到 0.85。
///
/// 这份数据的特点是：所有分组倍率都 < 1，唯一能产出 1 的途径就是**取错了档**
/// 或上游对未知分组回落 1。所以这条断言同时守住了两个方向。
#[tokio::test]
async fn the_live_ccmax_group_table_yields_0_85() {
    let upstream = FakeUpstream::spawn().await;
    upstream.set_groups(Some(json!({
        "success": true,
        "message": "",
        "data": {
            "ccmax": {"ratio": 0.85, "desc": "无限制可蒸馏"},
            "heavy-grok": {"ratio": 0.2, "desc": "无限制"},
            "kiro个人号按次": {"ratio": 0.28, "desc": "默认90缓"},
            "kiro按次": {"ratio": 0.03, "desc": "华强北按次"},
            "kiro正价": {"ratio": 0.3, "desc": ""},
            "kiro稳定高缓": {"ratio": 0.13, "desc": "华强北"},
            "kiro高缓": {"ratio": 0.06, "desc": "华强北"},
            "pro 特价组": {"ratio": 0.13, "desc": "gpt-pro号池，不降智特价"},
            "pro满血智商": {"ratio": 0.2, "desc": "gpt-pro，100%不降智组"}
        }
    })));
    // 这把 Key 绑在 ccmax。
    upstream.set_token_search(Some(json!({
        "success": true,
        "message": "",
        "data": {"items": [{"id": 7, "name": "冰峰-ccmax", "key": "sk-c********ccmax", "group": "ccmax"}]}
    })));

    let (base, client, _akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let id = create_new_api_account(&base, &client, &upstream, &group_id).await;

    let (status, payload) = refresh(&base, &client, &id).await;
    assert_eq!(status, 200, "{payload}");
    assert_eq!(
        payload["effective_multiplier"], "0.85",
        "冰峰-ccmax 必须是 0.85x：{payload}"
    );
}

/// 两台独立站点分别接收模型请求与管理查询，两个地址不得混用。
#[tokio::test]
async fn separate_management_site_handles_groups_tokens_and_prices_only() {
    let api = FakeUpstream::spawn().await;
    let site = FakeUpstream::spawn().await;
    api.set_models(Some(json!({"data":[{"id":"split-model"}]})));
    site.set_groups(Some(ccmax_groups()));
    site.set_token_search(Some(
        json!({"success":true,"data":{"items":[{"id":7,"group":"ccmax"}]}}),
    ));
    site.set_pricing(Some(json!({"success":true,"data":[{"model_name":"split-model","quota_type":1,"model_price":0.2}]})));
    let (base, client, akhub) = spawn_with_akhub().await;
    setup_admin(&base, &client).await;
    let group_id = create_group(&base, &client).await;
    let post = |path: &str| {
        write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/{path}"),
        )
    };
    let saved = post("new-api-sites")
        .json(&json!({"base_url":site.base_url,"user_id":"42","access_token":"test-site-token"}))
        .send()
        .await
        .unwrap();
    assert_eq!(saved.status(), 200);
    let created: Value = post("accounts").json(&json!({
        "name":"split", "group_id":group_id,"base_url":api.base_url,"management_url":format!("{}/",site.base_url),
        "keys":[{"api_key":"sk-test-split"}],"preferred_protocol":"openai_chat","multiplier_mode":"new_api","allow_private_network":true
    })).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(created["management_url"], site.base_url);
    assert_eq!(created["base_url"], api.base_url);
    assert_eq!(created["uses_site_credentials"], true);
    let id = created["id"].as_str().unwrap();
    let (status, reading) = refresh(&base, &client, id).await;
    assert_eq!(status, 200, "{reading}");
    assert_eq!(reading["effective_multiplier"], "0.85");
    let catalog: Value = post(&format!("accounts/{id}/models/refresh"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(catalog[0]["upstream_model"], "split-model");
    assert_eq!(catalog[0]["upstream_call_price"], "0.2", "{catalog}");
    let tested: Value = post(&format!("accounts/{id}/test"))
        .json(&json!({"model":"split-model"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tested["ok"], true, "{tested}");
    let paths = |server: &FakeUpstream| {
        server
            .seen
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.path.clone())
            .collect::<Vec<_>>()
    };
    let api_calls = paths(&api);
    let site_calls = paths(&site);
    assert!(
        api_calls.iter().any(|p| p == "/v1/chat/completions"),
        "{api_calls:?}"
    );
    assert!(
        api_calls.iter().all(|path| path.starts_with("/v1/")),
        "{api_calls:?}"
    );
    assert!(
        site_calls.iter().all(|path| path.starts_with("/api/")),
        "{site_calls:?}"
    );
    assert!(site_calls.iter().any(|p| p == "/api/token/search"));
    let copy: Value = post(&format!("accounts/{id}/copy"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(copy["management_url"], site.base_url);
    let patch = |body: Value| {
        write(
            &client,
            reqwest::Method::PATCH,
            format!("{base}/admin/api/accounts/{id}"),
        )
        .json(&body)
        .send()
    };
    let renamed: Value = patch(json!({"name":"split-renamed"}))
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(renamed["management_url"], site.base_url);
    let backup = akhub.state.store.backup_accounts().await.unwrap();
    assert!(backup.iter().all(|a| a["management_url"] == site.base_url));
    for url in [
        "ftp://invalid.example",
        "https://invalid:pass@invalid.example",
    ] {
        assert_eq!(
            patch(json!({"management_url":url})).await.unwrap().status(),
            400
        );
    }
    let cleared: Value = patch(json!({"management_url":null,"multiplier_mode":"manual"}))
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cleared["management_url"].is_null());
    let loaded = akhub.state.store.account(id).await.unwrap().unwrap();
    assert_eq!(loaded.management_url(), api.base_url);
    assert!(
        !akhub
            .state
            .store
            .list_multiplier_snapshots()
            .await
            .unwrap()
            .iter()
            .any(|s| s.account_id == id)
    );
}
