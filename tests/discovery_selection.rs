//! 阶段 4 验收（§26.2、§27 阶段 4）：模型发现与选择集。
//!
//! 核心验收点：8 账号 × 20 模型的配置从约 170 次手工操作降到约 10 次——
//! 建账号、点一次"获取模型"、批量勾选，调度目标自动生成与归并（§16.3）。
//! 别名归并、消失标记、手动模型与流量确认也在本文件覆盖。

mod common;

use akhub::domain::Protocol;
use common::{Akhub, FakeUpstream, TargetSpec, spawn_akhub_with, wire_target};
use serde_json::{Value, json};
use std::collections::HashMap;

/// 起一台 Akhub 并登录管理员会话，返回 (地址, 带 Cookie 的客户端)。
async fn spawn_admin() -> (Akhub, reqwest::Client) {
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), |_| {}).await;
    let client = reqwest::Client::builder()
        .cookie_store(true)
        // 首次设置必须带口令（§23.2）：测试直接读数据目录里的口令文件。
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
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/setup", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"username": "admin", "password": "correct horse battery"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    (akhub, client)
}

/// 建一个指向假上游的账号，返回账号 ID。
async fn create_account(
    akhub: &Akhub,
    client: &reqwest::Client,
    upstream: &FakeUpstream,
    name: &str,
) -> String {
    let response = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/accounts", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "group_id": akhub.group_id,
            "name": name,
            "base_url": upstream.base_url,
            "keys": [{"api_key": format!("key-{name}")}],
            "preferred_protocol": Protocol::OpenAiChat.as_str(),
            "allow_private_network": true,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        201,
        "建账号失败：{}",
        response.text().await.unwrap()
    );
    let body: Value = response.json().await.unwrap();
    body["id"].as_str().unwrap().to_string()
}

/// 调"获取模型"并断言成功。
async fn refresh(client: &reqwest::Client, akhub: &Akhub, account_id: &str) -> Vec<Value> {
    let response = client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/refresh",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        200,
        "拉取模型失败：{}",
        response.text().await.unwrap()
    );
    response.json().await.unwrap()
}

/// 直接提交一批目录改动。
async fn apply(
    client: &reqwest::Client,
    akhub: &Akhub,
    account_id: &str,
    changes: Value,
) -> reqwest::Response {
    client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/apply",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"changes": changes}))
        .send()
        .await
        .unwrap()
}

/// 把目录勾选成期望集合：全部走唯一的写路径 `models/apply`。
async fn select(
    client: &reqwest::Client,
    akhub: &Akhub,
    account_id: &str,
    selected: &[&str],
    force: bool,
) -> reqwest::Response {
    let rows = akhub
        .state
        .store
        .list_account_models(account_id)
        .await
        .unwrap();
    let changes: Vec<Value> = rows
        .iter()
        .map(|row| {
            let want = selected.contains(&row.upstream_model.as_str())
                || selected.contains(&row.public_name.as_str());
            json!({"upstream_model": row.upstream_model, "selected": want})
        })
        .collect();
    client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/apply",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"changes": changes, "force": force}))
        .send()
        .await
        .unwrap()
}

async fn logical_models(akhub: &Akhub) -> HashMap<String, Vec<(String, String)>> {
    // 从存储直读，保证断言的是落库结果而不是视图缓存。
    let models = akhub.state.store.list_logical_models().await.unwrap();
    let targets = akhub.state.store.list_targets().await.unwrap();
    let mut map: HashMap<String, Vec<(String, String)>> = HashMap::new();
    for model in &models {
        for target in &targets {
            if target.logical_model_id == model.id {
                map.entry(model.name.clone())
                    .or_default()
                    .push((target.account_id.clone(), target.upstream_model.clone()));
            }
        }
    }
    map
}

#[tokio::test]
async fn fetching_models_then_selecting_builds_merged_dispatch_targets() {
    let (akhub, client) = spawn_admin().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    // 两个站点都有 glm-4.6；A 独有 claude-sonnet-4-5。
    a.set_models(Some(json!({
        "data": [{"id": "glm-4.6"}, {"id": "claude-sonnet-4-5"}]
    })));
    b.set_models(Some(json!({
        "data": [{"id": "glm-4.6"}, {"id": "gpt-4o"}]
    })));

    let account_a = create_account(&akhub, &client, &a, "站点A").await;
    let account_b = create_account(&akhub, &client, &b, "站点B").await;

    let entries = refresh(&client, &akhub, &account_a).await;
    assert_eq!(entries.len(), 2);

    // A 全选。
    let response = select(
        &client,
        &akhub,
        &account_a,
        &["glm-4.6", "claude-sonnet-4-5"],
        false,
    )
    .await;
    assert_eq!(response.status(), 200);

    // B 勾选 glm-4.6 时，同名逻辑模型已存在 → 归并为新候选目标（§16.3）。
    refresh(&client, &akhub, &account_b).await;
    let response = select(&client, &akhub, &account_b, &["glm-4.6"], false).await;
    assert_eq!(response.status(), 200);

    let models = logical_models(&akhub).await;
    let glm = models.get("glm-4.6").expect("glm-4.6 逻辑模型应自动创建");
    assert_eq!(
        glm.len(),
        2,
        "两个账号的 glm-4.6 应归并到同一逻辑模型：{models:?}"
    );
    let sonnet = models.get("claude-sonnet-4-5").expect("独有模型也要建");
    assert_eq!(sonnet.len(), 1);
    assert!(!models.contains_key("gpt-4o"), "没勾的不建目标");

    // 目标优先级继承账号默认人工优先级（§16.3）：默认 0。
    let config = akhub.state.config.current();
    let view = config
        .groups
        .iter()
        .find(|g| g.group.id == akhub.group_id)
        .unwrap()
        .models
        .get("glm-4.6")
        .unwrap();
    assert_eq!(view.targets.len(), 2);
    assert!(view.targets.iter().all(|t| t.priority == 0));
}

#[tokio::test]
async fn aliases_merge_the_same_model_from_different_sites() {
    let (akhub, client) = spawn_admin().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    a.set_models(Some(
        json!({"data": [{"id": "claude-sonnet-4-5-20250929"}]}),
    ));
    b.set_models(Some(
        json!({"data": [{"id": "anthropic/claude-sonnet-4.5"}]}),
    ));

    let account_a = create_account(&akhub, &client, &a, "站点A").await;
    let account_b = create_account(&akhub, &client, &b, "站点B").await;

    // 别名写在目录行上，刷新也保得住（§16.4）。
    refresh(&client, &akhub, &account_a).await;
    refresh(&client, &akhub, &account_b).await;
    let renamed = apply(
        &client,
        &akhub,
        &account_a,
        json!([{"upstream_model": "claude-sonnet-4-5-20250929", "alias": "claude-sonnet-4-5"}]),
    )
    .await;
    assert_eq!(renamed.status(), 200, "{}", renamed.text().await.unwrap());
    let renamed = apply(
        &client,
        &akhub,
        &account_b,
        json!([{"upstream_model": "anthropic/claude-sonnet-4.5", "alias": "claude-sonnet-4-5"}]),
    )
    .await;
    assert_eq!(renamed.status(), 200);
    for (account, name) in [(&account_a, "站点A"), (&account_b, "站点B")] {
        let entries = refresh(&client, &akhub, account).await;
        assert_eq!(entries[0]["public_name"], "claude-sonnet-4-5", "{name}");
    }

    // 各自勾选，归并到同一个逻辑模型。
    select(&client, &akhub, &account_a, &["claude-sonnet-4-5"], false).await;
    select(&client, &akhub, &account_b, &["claude-sonnet-4-5"], false).await;
    let models = logical_models(&akhub).await;
    let merged = models
        .get("claude-sonnet-4-5")
        .expect("别名应归并到同一逻辑模型");
    assert_eq!(merged.len(), 2, "{merged:?}");
    assert!(!models.contains_key("claude-sonnet-4-5-20250929"));

    // 下游看到的是对外名（§16.4）。
    let response = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    let body: Value = response.json().await.unwrap();
    let names: Vec<&str> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    // 默认不隐藏原始模型：对外名与两个上游真名都能请求到同一组目标。
    assert_eq!(
        names,
        vec![
            "anthropic/claude-sonnet-4.5",
            "claude-sonnet-4-5",
            "claude-sonnet-4-5-20250929"
        ]
    );
}

#[tokio::test]
async fn model_manager_merges_aliases_and_toggles_original_exposure() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [
            {"id": "gpt-5.6-sol-openai"},
            {"id": "gpt-5.6-sol-old"}
        ]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account_id).await;

    // 两个上游真名一键归并到同一个下游模型名。
    let response = apply(
        &client,
        &akhub,
        &account_id,
        json!([
            {"upstream_model": "gpt-5.6-sol-openai", "alias": "gpt-5.6-sol", "selected": true},
            {"upstream_model": "gpt-5.6-sol-old", "alias": "gpt-5.6-sol", "selected": true},
        ]),
    )
    .await;
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    let rows: Vec<Value> = response.json().await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row["public_name"] == "gpt-5.6-sol"));
    assert!(
        rows.iter()
            .all(|row| row["exposed_names"] == json!(["gpt-5.6-sol", row["upstream_model"]]))
    );

    let merged = logical_models(&akhub).await;
    assert_eq!(merged.get("gpt-5.6-sol").map(Vec::len), Some(2));

    // 打开账号级"隐藏原始模型名"：两个上游真名同时从 /v1/models 消失。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"hide_original": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());

    let rows: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account_id}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        rows.iter()
            .all(|row| row["exposed_names"] == json!(["gpt-5.6-sol"]))
    );

    let body: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let hidden_names: Vec<&str> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|model| model["id"].as_str())
        .collect();
    assert_eq!(hidden_names, vec!["gpt-5.6-sol"]);

    // 关闭后，两个上游真名重新出现在 /v1/models 里。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"hide_original": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());

    let body: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<&str> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|model| model["id"].as_str())
        .collect();
    assert_eq!(
        names,
        vec!["gpt-5.6-sol", "gpt-5.6-sol-old", "gpt-5.6-sol-openai"]
    );

    // 删除其中一行，只移除它自己的目标。
    let response = apply(
        &client,
        &akhub,
        &account_id,
        json!([{"upstream_model": "gpt-5.6-sol-old", "delete": true}]),
    )
    .await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        logical_models(&akhub)
            .await
            .get("gpt-5.6-sol")
            .map(Vec::len),
        Some(1)
    );
}

#[tokio::test]
async fn account_hide_original_blocks_models_without_downstream_name() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "plain-model"}]})));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account_id).await;
    select(&client, &akhub, &account_id, &["plain-model"], false).await;

    // 默认没有隐藏原始名：模型可见、可请求。
    let listed: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["data"][0]["id"], "plain-model");

    // 打开账号级隐藏后，这个没有下游模型名的模型整体不可见、不可请求。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"hide_original": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());

    let listed: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["data"].as_array().map(Vec::len), Some(0));

    let response = client
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "plain-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn a_failed_fetch_keeps_the_existing_catalog() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;
    select(&client, &akhub, &account, &["glm-4.6"], false).await;

    // 上游挂了：保留原列表和选择集，只报错（§16.1）。
    upstream.set_models(None);
    let response = client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account}/models/refresh",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);

    let catalog: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0]["selected"], true);
    assert_eq!(
        logical_models(&akhub).await.get("glm-4.6").map(Vec::len),
        Some(1)
    );
}

#[tokio::test]
async fn vanished_models_are_marked_and_manual_models_survive() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "glm-4.6"}, {"id": "gpt-4o"}]
    })));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;
    select(&client, &akhub, &account, &["glm-4.6", "gpt-4o"], false).await;

    // glm-4.6 从上游消失（§16.5）：保留记录、标记 missing、目标停用。
    upstream.set_models(Some(json!({"data": [{"id": "gpt-4o"}]})));
    let entries = refresh(&client, &akhub, &account).await;
    let glm = entries
        .iter()
        .find(|e| e["upstream_model"] == "glm-4.6")
        .expect("已选的消失模型必须保留");
    assert_eq!(glm["missing"], true);
    assert_eq!(glm["selected"], true);

    let targets = akhub.state.store.list_targets().await.unwrap();
    let glm_target = targets
        .iter()
        .find(|t| t.upstream_model == "glm-4.6")
        .unwrap();
    assert!(!glm_target.enabled, "消失的模型必须停止新请求");

    // 重新出现自动解除（§16.5）。
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}, {"id": "gpt-4o"}]})));
    let entries = refresh(&client, &akhub, &account).await;
    let glm = entries
        .iter()
        .find(|e| e["upstream_model"] == "glm-4.6")
        .unwrap();
    assert_eq!(glm["missing"], false);
    let targets = akhub.state.store.list_targets().await.unwrap();
    let glm_target = targets
        .iter()
        .find(|t| t.upstream_model == "glm-4.6")
        .unwrap();
    assert!(glm_target.enabled, "重现后自动恢复");

    // 模型列表接口不可用时手动添加（§16.5）。
    upstream.set_models(None);
    let response = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/accounts/{account}/models", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"upstream_model": "自定义-内部模型"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204, "{}", response.text().await.unwrap());
    let targets = akhub.state.store.list_targets().await.unwrap();
    assert!(
        targets
            .iter()
            .any(|t| t.upstream_model == "自定义-内部模型"),
        "手动模型立即成为调度目标"
    );

    // 再拉取失败不会覆盖手动模型；恢复后手动模型也不该被一次拉取删掉。
    let response = client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account}/models/refresh",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);
    upstream.set_models(Some(json!({"data": [{"id": "gpt-4o"}]})));
    refresh(&client, &akhub, &account).await;
    let targets = akhub.state.store.list_targets().await.unwrap();
    assert!(
        targets
            .iter()
            .any(|t| t.upstream_model == "自定义-内部模型"),
        "真实拉取不认识的手动模型不能被覆盖删除"
    );
}

#[tokio::test]
async fn unselecting_a_traffic_heavy_model_requires_confirmation() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}]})));
    let wired = wire_target(
        &akhub,
        TargetSpec::new(
            "旧目标",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "glm-4.6",
            "glm-4.6",
            50,
        ),
    )
    .await;
    let account = wired.account_id.clone();

    // 最近 24 小时有一条成功流量（§16.3 的警告窗口）。
    let now = akhub::storage::now_unix();
    akhub
        .state
        .store
        .insert_request_records(&[akhub::storage::store::RequestRecord {
            request_id: "req-1".into(),
            started_at: now - 60,
            duration_ms: 10,
            protocol: Protocol::OpenAiChat,
            streaming: false,
            group_id: Some(akhub.group_id.clone()),
            logical_model: Some("glm-4.6".into()),
            target_id: Some(wired.target_id.clone()),
            account_id: Some(account.clone()),
            upstream_model: Some("glm-4.6".into()),
            request_bytes: 100,
            upstream_status: Some(200),
            http_status: 200,
            error_code: None,
            endpoint: Some("chat_completions".into()),
            degraded: None,
            effective_multiplier: None,
            cheapest_multiplier: None,
            dearest_multiplier: None,
            effective_call_price: None,
            cheapest_call_price: None,
            dearest_call_price: None,
            cost_quote: None,
            attempts: 1,
            queued_ms: 0,
            sticky_hit: false,

            sticky_kept: None,
            first_token_ms: None,
            input_tokens: None,
            output_tokens: None,
            config_version: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            sticky_wait_ms: None,
            sticky_freshness: None,
            sticky_origin: None,
            output_tps: None,
            multiplier_source: None,
            quota_status: None,
            filter_summary: None,
            filter_details: None,
            selected_layer: None,
            key_id: None,
            key_label: None,
            effort_retries: 0,
            attempts_detail: Vec::new(),
        }])
        .await
        .unwrap();

    // 目录里先有这条记录。
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}]})));
    refresh(&client, &akhub, &account).await;

    // 取消勾选：409 + 调用次数，目录不变。
    let response = select(&client, &akhub, &account, &[], false).await;
    assert_eq!(response.status(), 409);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["warnings"][0]["public_name"], "glm-4.6");
    assert_eq!(body["warnings"][0]["calls"], 1);
    assert_eq!(
        logical_models(&akhub).await.get("glm-4.6").map(Vec::len),
        Some(1),
        "未确认前绝不改动"
    );

    // force 确认后目标移除。
    let response = select(&client, &akhub, &account, &[], true).await;
    assert_eq!(response.status(), 200);
    assert!(!logical_models(&akhub).await.contains_key("glm-4.6"));
}

/// 批量接口的辅助：一次提交多行改动。
async fn apply_changes(
    client: &reqwest::Client,
    akhub: &Akhub,
    account_id: &str,
    changes: Value,
    force: bool,
) -> reqwest::Response {
    client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/apply",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({ "changes": changes, "force": force }))
        .send()
        .await
        .unwrap()
}

/// 一键清掉"上游已消失"的目录行（连同它们的调度目标）。
async fn remove_missing(
    client: &reqwest::Client,
    akhub: &Akhub,
    account_id: &str,
) -> reqwest::Response {
    client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/remove-missing",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_batch_apply_reconciles_and_reloads_the_config_only_once() {
    // 界面勾选走批量接口：一次请求提交整批改动，服务端只调和一遍目标、
    // 只重载一遍配置。逐行接口在几百个模型时会让每一次勾选都重建整个快照。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(
        json!({"data": [{"id": "a1"}, {"id": "a2"}, {"id": "a3"}]}),
    ));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;

    let version_before = akhub.state.config.version();
    let response = apply_changes(
        &client,
        &akhub,
        &account,
        json!([
            {"upstream_model": "a1", "selected": true},
            {"upstream_model": "a2", "selected": true},
            {"upstream_model": "a3", "alias": "merged-name", "selected": true, "delete": false},
        ]),
        false,
    )
    .await;
    assert_eq!(
        response.status(),
        200,
        "批量应用失败：{}",
        response.text().await.unwrap()
    );
    // 一次调和 = 一次版本推进（不是每行一次）。
    assert_eq!(
        akhub.state.config.version(),
        version_before + 1,
        "整批改动只允许重载一次配置"
    );

    let models = logical_models(&akhub).await;
    assert!(models.contains_key("a1") && models.contains_key("a2"));
    assert_eq!(
        models.get("merged-name").map(Vec::len),
        Some(1),
        "改名后归到新的下游模型名"
    );

    // 删除走同一个入口：目录行与目标一起消失。
    let response = apply_changes(
        &client,
        &akhub,
        &account,
        json!([{"upstream_model": "a2", "delete": true}]),
        false,
    )
    .await;
    assert_eq!(response.status(), 200);
    let models = logical_models(&akhub).await;
    assert!(!models.contains_key("a2"), "删除后目标与逻辑模型都要收走");
    let catalog: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(catalog.len(), 2);

    // 同一行在一次请求里出现两次：拒绝，且整体不动。
    let before = logical_models(&akhub).await;
    let response = apply_changes(
        &client,
        &akhub,
        &account,
        json!([
            {"upstream_model": "a1", "selected": false},
            {"upstream_model": "a1", "selected": true},
        ]),
        false,
    )
    .await;
    assert_eq!(response.status(), 400);
    assert_eq!(logical_models(&akhub).await, before, "校验失败时整批不动");
}

#[tokio::test]
async fn a_batch_unselect_of_a_traffic_heavy_model_needs_confirmation() {
    // 二次确认在批量接口上同样成立：未确认时 409，确认后一次生效。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}]})));
    let wired = wire_target(
        &akhub,
        TargetSpec::new(
            "旧目标",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "glm-4.6",
            "glm-4.6",
            50,
        ),
    )
    .await;
    let account = wired.account_id.clone();
    akhub
        .state
        .store
        .insert_request_records(&[akhub::storage::store::RequestRecord {
            request_id: "req-batch-1".into(),
            started_at: akhub::storage::now_unix() - 60,
            duration_ms: 10,
            protocol: Protocol::OpenAiChat,
            streaming: false,
            group_id: Some(akhub.group_id.clone()),
            logical_model: Some("glm-4.6".into()),
            target_id: Some(wired.target_id.clone()),
            account_id: Some(account.clone()),
            upstream_model: Some("glm-4.6".into()),
            request_bytes: 100,
            upstream_status: Some(200),
            http_status: 200,
            error_code: None,
            endpoint: Some("chat_completions".into()),
            degraded: None,
            effective_multiplier: None,
            cheapest_multiplier: None,
            dearest_multiplier: None,
            effective_call_price: None,
            cheapest_call_price: None,
            dearest_call_price: None,
            cost_quote: None,
            attempts: 1,
            queued_ms: 0,
            sticky_hit: false,

            sticky_kept: None,
            first_token_ms: None,
            input_tokens: None,
            output_tokens: None,
            config_version: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            sticky_wait_ms: None,
            sticky_freshness: None,
            sticky_origin: None,
            output_tps: None,
            multiplier_source: None,
            quota_status: None,
            filter_summary: None,
            filter_details: None,
            selected_layer: None,
            key_id: None,
            key_label: None,
            effort_retries: 0,
            attempts_detail: Vec::new(),
        }])
        .await
        .unwrap();
    refresh(&client, &akhub, &account).await;

    let response = apply_changes(
        &client,
        &akhub,
        &account,
        json!([{"upstream_model": "glm-4.6", "selected": false}]),
        false,
    )
    .await;
    assert_eq!(response.status(), 409);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["warnings"][0]["calls"], 1);
    assert_eq!(
        logical_models(&akhub).await.get("glm-4.6").map(Vec::len),
        Some(1)
    );

    let response = apply_changes(
        &client,
        &akhub,
        &account,
        json!([{"upstream_model": "glm-4.6", "selected": false}]),
        true,
    )
    .await;
    assert_eq!(response.status(), 200);
    assert!(!logical_models(&akhub).await.contains_key("glm-4.6"));
}

#[tokio::test]
async fn renaming_and_enabling_a_row_in_one_change() {
    // 逐行接口是旧前端与脚本的兼容路径：它复用批量核心，所以响应形状、
    // 校验与调和行为都必须和批量完全一致（不能回退成“本次新增”为真）。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "solo"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;

    let response = apply(
        &client,
        &akhub,
        &account,
        json!([{"upstream_model": "solo", "alias": "solo-alias", "selected": true}]),
    )
    .await;
    assert_eq!(
        response.status(),
        200,
        "逐行改名失败：{}",
        response.text().await.unwrap()
    );
    let rows: Vec<Value> = response.json().await.unwrap();
    assert_eq!(rows[0]["public_name"], "solo-alias");
    assert_eq!(rows[0]["is_new"], false, "重新读取的目录不再标“本次新增”");
    assert!(logical_models(&akhub).await.contains_key("solo-alias"));
}

#[tokio::test]
async fn eight_accounts_times_twenty_models_take_about_ten_operations() {
    // §16.3 验收：8 账号 × 20 模型的配置从约 170 次手工操作降到约 10 次。
    // 每个账号：建账号(1) + 拉取(1) + 全选(1)；最后断言 8 × 20 个目标全部就位，
    // 且同名模型正确归并到同一个逻辑模型。
    let (akhub, client) = spawn_admin().await;
    let mut upstreams = Vec::new();
    for _ in 0..8 {
        let upstream = FakeUpstream::spawn().await;
        upstream.set_models(Some(json!({
            "data": (0..20).map(|i| json!({"id": format!("model-{i:02}")})).collect::<Vec<_>>()
        })));
        upstreams.push(upstream);
    }

    for (index, upstream) in upstreams.iter().enumerate() {
        let account = create_account(&akhub, &client, upstream, &format!("站点{index}")).await;
        refresh(&client, &akhub, &account).await;
        let names: Vec<String> = (0..20).map(|i| format!("model-{i:02}")).collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let response = select(&client, &akhub, &account, &refs, false).await;
        assert_eq!(response.status(), 200);
    }

    let models = logical_models(&akhub).await;
    assert_eq!(models.len(), 20, "20 个逻辑模型，每个归并 8 个目标");
    for (name, targets) in &models {
        assert_eq!(targets.len(), 8, "{name} 应有 8 个账号的目标：{targets:?}");
    }
    let config = akhub.state.config.current();
    let group = config
        .groups
        .iter()
        .find(|g| g.group.id == akhub.group_id)
        .unwrap();
    assert_eq!(group.models.len(), 20);
    assert!(group.models.values().all(|m| m.targets.len() == 8));
}

#[tokio::test]
async fn unselecting_the_last_target_of_an_auto_model_cleans_it_up() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;
    select(&client, &akhub, &account, &["glm-4.6"], false).await;
    assert!(logical_models(&akhub).await.contains_key("glm-4.6"));

    // 自动创建的逻辑模型失去最后一个目标后被清理（§16.3）。
    let response = select(&client, &akhub, &account, &[], false).await;
    assert_eq!(response.status(), 200);
    assert!(
        !logical_models(&akhub).await.contains_key("glm-4.6"),
        "零目标的自动模型要清理"
    );
    let catalog: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(catalog[0]["selected"], false, "取消勾选要写回目录");
}

async fn find_account(akhub: &Akhub, id: &str) -> akhub::domain::Account {
    akhub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == id)
        .unwrap()
}

#[tokio::test]
async fn managed_sync_hosts_everything_without_touching_the_selection_set() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "m1"}, {"id": "m2"}, {"id": "m3"}]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;

    // 先用对话框勾好选择集：只要 m1。
    refresh(&client, &akhub, &account_id).await;
    select(&client, &akhub, &account_id, &["m1"], false).await;

    // 打开自动同步并立即触发一轮托管（§16.2）。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"auto_sync": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let response = client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/sync",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());

    // 全部模型进入调度。
    let models = logical_models(&akhub).await;
    for name in ["m1", "m2", "m3"] {
        assert_eq!(models.get(name).map(Vec::len), Some(1), "{name} 应被托管");
    }
    // 界面读到的是"有效状态"（§16.2，2026-10-15 修订）：托管下上游有什么就
    // 调度什么，所以三行都显示已启用；但存储里的手动选择集没被污染，仍是只有
    // m1 —— 关掉托管后要能原样回到 m1。
    let catalog: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account_id}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let flags: HashMap<String, bool> = catalog
        .iter()
        .map(|e| {
            (
                e["upstream_model"].as_str().unwrap().to_string(),
                e["selected"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        flags,
        HashMap::from([
            ("m1".into(), true),
            ("m2".into(), true),
            ("m3".into(), true)
        ]),
        "托管下界面必须显示有效状态，而不是陈旧的选择集"
    );
    assert!(
        catalog.iter().all(|e| e["managed"] == true),
        "托管行要标记 managed，界面据此渲染只读徽标"
    );
    assert!(
        catalog.iter().all(|e| e["excluded"] == false),
        "托管下不该出现「你停用过」"
    );
    let stored = akhub
        .state
        .store
        .list_account_models(&account_id)
        .await
        .unwrap();
    assert_eq!(
        stored
            .iter()
            .filter(|row| row.selected)
            .map(|row| row.upstream_model.as_str())
            .collect::<Vec<_>>(),
        vec!["m1"],
        "存储里的手动选择集不能被托管改写"
    );

    // 同步时间已记录。
    let account = find_account(&akhub, &account_id).await;
    assert!(account.model_synced_at.is_some());

    // 上游新增 m4 后，下一轮托管自动跟上。
    upstream.set_models(Some(json!({
        "data": [{"id": "m1"}, {"id": "m2"}, {"id": "m3"}, {"id": "m4"}]
    })));
    client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/sync",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert!(logical_models(&akhub).await.contains_key("m4"));

    // 关闭托管：调度目标收回选择集，回到只有 m1（§16.2）。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"auto_sync": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    let models = logical_models(&akhub).await;
    assert_eq!(models.get("m1").map(Vec::len), Some(1), "m1 回到选择集");
    assert!(!models.contains_key("m2"), "托管期间的全量目标要收回");
    assert!(!models.contains_key("m3"));
    assert!(!models.contains_key("m4"));

    // 托管中的账号不能用对话框勾选。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"auto_sync": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let response = select(&client, &akhub, &account_id, &["m2"], false).await;
    assert_eq!(response.status(), 409, "托管中勾选对话框应被拒绝");
}

#[tokio::test]
async fn managed_sync_drops_vanished_models_and_their_targets() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "m1"}, {"id": "m2"}, {"id": "m3"}]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;
    let account = find_account(&akhub, &account_id).await;
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();
    assert_eq!(logical_models(&akhub).await.len(), 3);

    // m3 从上游消失：托管把它移出调度，并直接移出目录（2026-11-14 修订）。
    // 托管是"上游有什么就调度什么"，没有选择集，所以没有理由留一条永远不会
    // 自己消失的占位——那正是"开了自动同步却只增不删"的现场。
    upstream.set_models(Some(json!({"data": [{"id": "m1"}, {"id": "m2"}]})));
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();
    let models = logical_models(&akhub).await;
    assert_eq!(models.get("m1").map(Vec::len), Some(1));
    assert!(!models.contains_key("m3"), "消失模型的目标必须停止");
    let catalog = akhub
        .state
        .store
        .list_account_models(&account_id)
        .await
        .unwrap();
    assert!(
        catalog.iter().all(|r| r.upstream_model != "m3"),
        "托管下消失的模型要移出目录，而不是留成 missing 占位"
    );
    let listed: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        listed["data"]
            .as_array()
            .is_some_and(|rows| rows.iter().all(|row| row["id"] != "m3")),
        "消失的模型不能继续出现在下游 /v1/models 里：{listed}"
    );

    // m3 重现后自动恢复托管。
    upstream.set_models(Some(
        json!({"data": [{"id": "m1"}, {"id": "m2"}, {"id": "m3"}]}),
    ));
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();
    assert_eq!(
        logical_models(&akhub).await.get("m3").map(Vec::len),
        Some(1)
    );
}

/// 托管下消失的模型：自己改过下游模型名的保留占位，其余直接清掉。
///
/// 现场症状（2026-11-14）：打开模型自动同步后，模型只会越加越多，上游已经下架的
/// 那些一条也不会自己消失，只能在列表里一直挂着等人点「移除消失模型」。
///
/// 直接删有两处不能碰：改过的下游模型名是管理员亲手录的本地意图，跟着行一起没了
/// 就再也找不回来；所以这类行保留成"上游已消失"占位，由管理员决定何时清。
#[tokio::test]
async fn managed_sync_deletes_vanished_models_but_keeps_renamed_ones() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "plain"}, {"id": "renamed"}, {"id": "live"}]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"auto_sync": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let account = find_account(&akhub, &account_id).await;
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();
    assert_eq!(logical_models(&akhub).await.len(), 3);

    // 给 renamed 这一行填一个下游模型名（托管下改名是放行的）。
    let response = apply_changes(
        &client,
        &akhub,
        &account_id,
        json!([{"upstream_model": "renamed", "alias": "mine-renamed"}]),
        false,
    )
    .await;
    assert_eq!(
        response.status(),
        200,
        "托管下改名应放行：{}",
        response.text().await.unwrap()
    );

    // 上游把两个都下架了。
    upstream.set_models(Some(json!({"data": [{"id": "live"}]})));
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();

    let catalog = akhub
        .state
        .store
        .list_account_models(&account_id)
        .await
        .unwrap();
    assert!(
        catalog.iter().all(|row| row.upstream_model != "plain"),
        "没改过名的消失模型要直接移出目录：{catalog:?}"
    );
    let renamed = catalog
        .iter()
        .find(|row| row.upstream_model == "renamed")
        .expect("改过下游模型名的行必须保留，SQL 里没有第二份这个名字");
    assert!(renamed.missing, "保留下来的行要标记成上游已消失");
    assert_eq!(
        renamed.public_name, "mine-renamed",
        "管理员填的下游模型名必须原样保住"
    );
    // 保留下来的那一行停止承接新请求：目标被停用，只剩占位。
    let targets = akhub.state.store.list_targets().await.unwrap();
    let renamed_target = targets
        .iter()
        .find(|target| target.upstream_model == "renamed")
        .expect("占位行仍然有目标，否则它连恢复的落点都没了");
    assert!(!renamed_target.enabled, "上游已消失的模型不能再被调度");
    let live_target = targets
        .iter()
        .find(|target| target.upstream_model == "live")
        .unwrap();
    assert!(live_target.enabled, "在售模型照常调度");
}

#[tokio::test]
async fn managed_rename_is_allowed_but_toggling_is_not() {
    // 别名是管理员的本地意图，不因托管失效（2026-10-15 修订）：托管下改名放行，
    // 启用 / 停用与删除照旧拒绝。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "m1"}, {"id": "m2"}]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account_id).await;
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"auto_sync": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    // 批量接口只带别名 → 200，且目标立刻指向新的下游名。
    let response = apply_changes(
        &client,
        &akhub,
        &account_id,
        json!([{"upstream_model": "m1", "alias": "m1-alias"}]),
        false,
    )
    .await;
    assert_eq!(
        response.status(),
        200,
        "托管下改名应放行：{}",
        response.text().await.unwrap()
    );
    assert!(
        logical_models(&akhub).await.contains_key("m1-alias"),
        "改名后目标要指向新的下游名"
    );

    // 启用 / 停用（带 selected）→ 409。
    let response = apply_changes(
        &client,
        &akhub,
        &account_id,
        json!([{"upstream_model": "m2", "selected": true}]),
        false,
    )
    .await;
    assert_eq!(response.status(), 409, "托管下勾选仍应被拒绝");

    // 删除 → 409。
    let response = apply_changes(
        &client,
        &akhub,
        &account_id,
        json!([{"upstream_model": "m2", "delete": true}]),
        true,
    )
    .await;
    assert_eq!(response.status(), 409, "托管下删除仍应被拒绝");
}

#[tokio::test]
async fn one_click_removes_vanished_models_and_their_targets() {
    // §16.5（2026-10-15 修订）：上游下架的模型会以"上游已消失"长期占位，它们的
    // 调度目标虽然停用、名字却仍然留在下游 /v1/models 里。一键清理把目录行与
    // 目标一起收走。托管账号不靠这个：它在每轮同步里自己清（见下一条用例）。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "m1"}, {"id": "m2"}, {"id": "m3"}]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;
    // 手动勾上三个：只有选择集里的行才会留下"上游已消失"占位。
    refresh(&client, &akhub, &account_id).await;
    let response = select(&client, &akhub, &account_id, &["m1", "m2", "m3"], false).await;
    assert_eq!(response.status(), 200);
    assert_eq!(logical_models(&akhub).await.len(), 3);

    // 上游下架 m2 / m3：目录里保留 missing 标记，目标停用。
    upstream.set_models(Some(json!({"data": [{"id": "m1"}]})));
    let response = client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account_id}/models/refresh",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    let catalog: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account_id}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let missing: Vec<&str> = catalog
        .iter()
        .filter(|e| e["missing"] == true)
        .map(|e| e["upstream_model"].as_str().unwrap())
        .collect();
    assert_eq!(missing, vec!["m2", "m3"], "下架的模型保留 missing 标记");
    // 目标已因上游消失被停用：目录里仍保留 missing 占位，但下游 /v1/models 不再暴露它们。
    let listed: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listed["data"].as_array().map(Vec::len),
        Some(1),
        "停用的目标不能继续出现在下游列表里：{listed}"
    );

    // 一键移除。
    let response = remove_missing(&client, &akhub, &account_id).await;
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert_eq!(status, 200, "一键移除失败：{body}");
    assert_eq!(body["removed"], 2, "两个消失模型一起清掉：{body}");

    let catalog: Vec<Value> = client
        .get(format!(
            "{}/admin/api/accounts/{account_id}/models",
            akhub.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        catalog
            .iter()
            .all(|e| e["upstream_model"] != "m2" && e["upstream_model"] != "m3"),
        "消失模型的目录行要清掉：{catalog:?}"
    );
    let models = logical_models(&akhub).await;
    assert_eq!(models.len(), 1, "只剩 m1：{models:?}");
    assert_eq!(models.get("m1").map(Vec::len), Some(1));
    let listed: Value = client
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listed["data"].as_array().map(Vec::len),
        Some(1),
        "下游只剩在售模型：{listed}"
    );

    // 再点一次是空操作，不能误伤在售模型。
    let body: Value = remove_missing(&client, &akhub, &account_id)
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["removed"], 0, "没有消失模型时是空操作：{body}");
    assert_eq!(logical_models(&akhub).await.len(), 1);
}

#[tokio::test]
async fn empty_or_invalid_model_lists_never_wipe_the_catalog() {
    // §26.5：0 个模型不覆盖，错误 JSON 不覆盖。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "glm-4.6"}, {"id": "m2"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;
    select(&client, &akhub, &account, &["glm-4.6"], false).await;

    for bad in [
        json!({"data": []}),
        json!({"models": "不是模型列表"}),
        json!("字符串"),
    ] {
        let bad_display = format!("{bad}");
        upstream.set_models(Some(bad));
        let response = client
            .request(
                reqwest::Method::POST,
                format!(
                    "{}/admin/api/accounts/{account}/models/refresh",
                    akhub.base_url
                ),
            )
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", "*")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 502, "无效列表必须报错：{bad_display}");
        let catalog: Vec<Value> = client
            .get(format!(
                "{}/admin/api/accounts/{account}/models",
                akhub.base_url
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(catalog.len(), 2, "原目录必须原样保留：{bad_display}");
        assert_eq!(
            logical_models(&akhub).await.get("glm-4.6").map(Vec::len),
            Some(1),
            "选择集与目标不受影响：{bad_display}"
        );
    }
}

#[tokio::test]
async fn the_selection_set_survives_a_second_fetch_with_new_models_unchecked() {
    // §26.5：选择集持久——二次拉取时已选保持选中，新增默认不勾。
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "a1"}, {"id": "a2"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;
    // 勾 a1，明确排除 a2。
    select(&client, &akhub, &account, &["a1"], false).await;

    // 二次拉取：a3 新出现。
    upstream.set_models(Some(
        json!({"data": [{"id": "a1"}, {"id": "a2"}, {"id": "a3"}]}),
    ));
    let entries = refresh(&client, &akhub, &account).await;
    let by_name: HashMap<String, Value> = entries
        .iter()
        .map(|e| (e["upstream_model"].as_str().unwrap().to_string(), e.clone()))
        .collect();
    assert_eq!(by_name["a1"]["selected"], true, "已选的保持选中");
    assert_eq!(by_name["a1"]["is_new"], false);
    assert_eq!(by_name["a2"]["selected"], false, "明确排除的保持不勾");
    assert_eq!(by_name["a3"]["selected"], false, "新出现的默认不勾");
    assert_eq!(by_name["a3"]["is_new"], true);

    // 三次拉取：a3 已经不是"新出现"。
    let entries = refresh(&client, &akhub, &account).await;
    let a3 = entries
        .iter()
        .find(|e| e["upstream_model"] == "a3")
        .unwrap();
    assert_eq!(a3["is_new"], false, "见过一次就不再标记新增");
}

/// 乐观锁的误报回归（§7.4，2026-10-15 修订）。
///
/// 现场症状：管理员在表单里刚填完内容，点保存却收到"配置已被其他会话修改，
/// 另一个标签页或管理员刚刚修改了配置"——可现场从来没有第二个人在操作。
///
/// 根因是版本号曾经按"服务端重建快照的次数"前进：后台托管模型同步
/// （`tasks::model_sync`，默认 30 分钟一轮）每轮都会 `reconcile_account`，
/// 于是哪怕目录一个字都没改，它也会把管理员手上的版本号顶掉。
///
/// 这条用例钉住修好之后的行为：**一轮什么都没改的托管同步，不能让客户端
/// 手上的版本号失效**——它带着那个版本号保存，必须照常成功。
#[tokio::test]
async fn a_no_op_managed_sync_does_not_invalidate_the_clients_version() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "m1"}, {"id": "m2"}]
    })));
    let account_id = create_account(&akhub, &client, &upstream, "站点A").await;

    // 打开托管并同步一轮，把目录与目标都收敛好。
    let response = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"auto_sync": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let account = find_account(&akhub, &account_id).await;
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();

    // 管理员此刻读到的版本号（表单打开时的那一次 GET 就会带上它）。
    let version: u64 = client
        .get(format!("{}/admin/api/accounts", akhub.base_url))
        .send()
        .await
        .unwrap()
        .headers()
        .get("x-akhub-config-version")
        .expect("每个响应都要回带配置版本")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();

    // 后台又跑了一轮托管同步：上游目录没变，什么都不该被改动。
    let account = find_account(&akhub, &account_id).await;
    akhub::discovery::sync_managed(&akhub.state, &account)
        .await
        .unwrap();

    // 版本号本身必须原地不动。这一条是根因的直接断言：旧实现里
    // `sync_managed` 结尾那次 `reload_config()` 会无条件 `fetch_add`，
    // 哪怕配置一个字都没改。
    let after_sync: u64 = client
        .get(format!("{}/admin/api/accounts", akhub.base_url))
        .send()
        .await
        .unwrap()
        .headers()
        .get("x-akhub-config-version")
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        after_sync, version,
        "一轮什么都没改的托管同步不该推进配置版本（否则客户端手上的版本立刻过期）"
    );

    // 管理员现在点保存：带着刚才那个版本号，必须成功——而不是 409。
    let saved = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account_id}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", version.to_string())
        .json(&json!({"default_priority": 42}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        saved.status(),
        200,
        "后台跑了一轮什么都没改的托管同步，不该让管理员的保存变成冲突：{}",
        saved.text().await.unwrap()
    );
    assert_eq!(
        find_account(&akhub, &account_id).await.default_priority,
        42,
        "保存的内容必须真的落库"
    );
}

/// 反过来：真有别人改了配置时，乐观锁必须照常拦下（§7.4 不能修坏）。
#[tokio::test]
async fn a_real_concurrent_change_still_conflicts() {
    let (akhub, client) = spawn_admin().await;

    // 管理员 A 手上的版本号。
    let stale: u64 = client
        .get(format!("{}/admin/api/groups", akhub.base_url))
        .send()
        .await
        .unwrap()
        .headers()
        .get("x-akhub-config-version")
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();

    // 另一个会话真的改了配置：新建一个分组。
    let created = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/groups", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"name": "别人建的分组", "multiplier_limit": "1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    // A 拿着旧版本号保存：必须 409，且错误里点明是版本冲突。
    let conflict = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/groups", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", stale.to_string())
        .json(&json!({"name": "A 要建的分组", "multiplier_limit": "1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        conflict.status(),
        409,
        "别人真的改过配置时必须拦下，否则乐观锁就失效了"
    );
    let body: Value = conflict.json().await.unwrap();
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|text| text.contains("config_conflict")),
        "错误里要能认出是版本冲突：{body}"
    );
}

/// 上游下架的模型有自己的状态，不能被说成"管理员已停用"（§12.2、§16.5）。
#[tokio::test]
async fn a_vanished_model_reports_missing_model_not_admin_disabled() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "m1"}, {"id": "m2"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    refresh(&client, &akhub, &account).await;
    select(&client, &akhub, &account, &["m1", "m2"], false).await;
    upstream.set_models(Some(json!({"data": [{"id": "m1"}]})));
    refresh(&client, &akhub, &account).await;

    let listed: Value = client
        .get(format!("{}/admin/api/targets", akhub.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let row = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["upstream_model"] == "m2")
        .unwrap();
    assert_eq!(row["status"], "missing_model", "{row}");
    assert_eq!(row["pause_reason"], "上游已不再提供该模型", "{row}");
}

/// "你停用过"只给亲手停用的行；从没碰过的未启用行不算（§16.2）。
#[tokio::test]
async fn excluded_is_only_set_by_turning_a_row_off() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "on"}, {"id": "never"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    let rows = refresh(&client, &akhub, &account).await;
    assert!(rows.iter().all(|row| row["excluded"] == false), "{rows:?}");

    select(&client, &akhub, &account, &["on"], false).await;
    apply(
        &client,
        &akhub,
        &account,
        json!([{"upstream_model": "on", "selected": false}]),
    )
    .await;
    let rows = refresh(&client, &akhub, &account).await;
    let excluded = |name: &str| {
        rows.iter()
            .find(|row| row["upstream_model"] == name)
            .unwrap()["excluded"]
            .clone()
    };
    assert_eq!(excluded("on"), true);
    assert_eq!(excluded("never"), false);
}

/// 账号被分配进分组时，同组已有的同名模型默认勾选；亲手停用过的不动（§16.2）。
#[tokio::test]
async fn assigning_an_account_preselects_models_the_group_already_has() {
    let (akhub, client) = spawn_admin().await;
    let resident_up = FakeUpstream::spawn().await;
    resident_up.set_models(Some(json!({"data": [{"id": "shared"}, {"id": "off"}]})));
    let resident = create_account(&akhub, &client, &resident_up, "老账号").await;
    refresh(&client, &akhub, &resident).await;
    select(&client, &akhub, &resident, &["shared", "off"], false).await;

    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({
        "data": [{"id": "shared"}, {"id": "off"}, {"id": "other"}]
    })));
    let response = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/accounts", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "group_id": null,
            "name": "新账号",
            "base_url": upstream.base_url,
            "keys": [{"api_key": "key-new"}],
            "preferred_protocol": "openai_chat",
            "allow_private_network": true,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let account = response.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    refresh(&client, &akhub, &account).await;
    select(&client, &akhub, &account, &["off"], false).await;
    apply(
        &client,
        &akhub,
        &account,
        json!([{"upstream_model": "off", "selected": false}]),
    )
    .await;

    let moved = client
        .request(
            reqwest::Method::PATCH,
            format!("{}/admin/api/accounts/{account}", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({"group_id": akhub.group_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(moved.status(), 200);

    let rows = akhub
        .state
        .store
        .list_account_models(&account)
        .await
        .unwrap();
    let selected = |name: &str| {
        rows.iter()
            .find(|r| r.upstream_model == name)
            .unwrap()
            .selected
    };
    assert!(selected("shared"), "同组已有的同名模型默认勾选");
    assert!(!selected("off"), "亲手停用过的保持停用");
    assert!(!selected("other"), "同组没有的不勾选");
}

/// 只有一个分组时，没说放哪儿的新账号直接进去（§4.2.3）。
#[tokio::test]
async fn a_new_account_joins_the_only_group_by_default() {
    let (akhub, client) = spawn_admin().await;
    let response = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/accounts", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "name": "新账号",
            "base_url": "https://upstream.example.com",
            "preferred_protocol": "openai_chat",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["group_id"], akhub.group_id.as_str());
}

/// 拉模型只认 Key 池：池清空后不能再从任何旁路读到旧 Key（§4.2.1）。
#[tokio::test]
async fn fetching_models_requires_a_key_in_the_pool() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data": [{"id": "m1"}]})));
    let account = create_account(&akhub, &client, &upstream, "站点A").await;
    assert_eq!(refresh(&client, &akhub, &account).await.len(), 1);

    akhub
        .state
        .store
        .replace_account_keys(&account, &[])
        .await
        .unwrap();
    let response = client
        .request(
            reqwest::Method::POST,
            format!(
                "{}/admin/api/accounts/{account}/models/refresh",
                akhub.base_url
            ),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502, "Key 池清空就是没有凭据");
}

/// 写操作中途失败必须整体回滚：改名撞车时，同一请求里的其它改动都不落库（§21）。
#[tokio::test]
async fn a_failed_account_save_changes_nothing() {
    let (akhub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    let account = create_account(&akhub, &client, &upstream, "甲").await;
    create_account(&akhub, &client, &upstream, "乙").await;
    let before = akhub.state.config.version();
    // 校验抓不住的失败：两个账号同名的唯一索引在事务里才炸。这里直接走写路径。
    let result = akhub
        .state
        .write_config(
            akhub::config::Revision::Any,
            async |tx| -> anyhow::Result<()> {
                let mut row = tx.account(&account).await?.unwrap();
                row.default_priority = 77;
                tx.update_account(&row, None).await?;
                row.name = "乙".into();
                tx.update_account(&row, None).await
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(find_account(&akhub, &account).await.default_priority, 0);
    assert_eq!(akhub.state.config.version(), before, "失败的写入不推进版本");
}

/// 版本检查覆盖配置快照以外的写入：两个标签页改未分配账号的 Key 池也要冲突（§7.4）。
#[tokio::test]
async fn editing_an_unassigned_account_bumps_the_revision() {
    let (akhub, client) = spawn_admin().await;
    let version = |response: &reqwest::Response| -> u64 {
        response.headers()["x-akhub-config-version"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap()
    };
    let created = client
        .request(
            reqwest::Method::POST,
            format!("{}/admin/api/accounts", akhub.base_url),
        )
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&json!({
            "group_id": null,
            "name": "暂存",
            "base_url": "https://upstream.example.com",
            "preferred_protocol": "openai_chat",
        }))
        .send()
        .await
        .unwrap();
    let stale = version(&created);
    let id = created.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let patch = |revision: String, key: &'static str| {
        client
            .request(
                reqwest::Method::PATCH,
                format!("{}/admin/api/accounts/{id}", akhub.base_url),
            )
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", revision)
            .json(&json!({"keys": [{"api_key": key}]}))
            .send()
    };
    assert_eq!(
        patch(stale.to_string(), "sk-a").await.unwrap().status(),
        200
    );
    let conflict = patch(stale.to_string(), "sk-b").await.unwrap();
    assert_eq!(conflict.status(), 409, "第二个标签页不能静默覆盖 Key 池");
}
