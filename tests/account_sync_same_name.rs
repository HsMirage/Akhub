//! 阶段验收：跨分组同名账号配置联动同步。
//!
//! 修改某一已分配分组内的账号配置时，勾选 `sync_same_name` 后，其他已分配分组里
//! 同名账号的核心配置（URL、Key 池、协议、倍率/校准/New API 配置、限额、自动同步
//! 与隐藏原始模型开关，以及可选同步改名）在同一事务内原子同步；各分组的所属分组、
//! 启停状态与默认人工优先级保持独立，不同名账号及未分配账号不受影响。

use std::net::SocketAddr;
use std::sync::Arc;

use akhub::app::{AppState, Settings};
use serde_json::{Value, json};

async fn spawn_with_state() -> (String, reqwest::Client, Arc<AppState>, tempfile::TempDir) {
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
    (format!("http://{addr}"), client, state, dir)
}

async fn spawn() -> (String, reqwest::Client, tempfile::TempDir) {
    let (base, client, _state, dir) = spawn_with_state().await;
    (base, client, dir)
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

async fn create_group(base: &str, client: &reqwest::Client, name: &str) -> String {
    let created: Value = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": name, "multiplier_limit": "2"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    created["group"]["id"].as_str().unwrap().to_string()
}

async fn create_account(base: &str, client: &reqwest::Client, payload: Value) -> Value {
    let resp = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&payload)
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 201);
    resp.json().await.unwrap()
}

async fn get_account(base: &str, client: &reqwest::Client, id: &str) -> Value {
    let resp = client
        .get(format!("{base}/admin/api/accounts/{id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    resp.json().await.unwrap()
}

async fn reveal_key(
    base: &str,
    client: &reqwest::Client,
    account_id: &str,
    key_id: &str,
) -> String {
    let resp = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{account_id}/keys/{key_id}/reveal"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    body["api_key"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn sync_only_changes_the_individual_limits_edited_on_the_source_account() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let mut ids = Vec::new();
    for (group, rpm, tpm, concurrency) in [("甲", 10, 100, 2), ("乙", 20, 200, 4)] {
        let group_id = create_group(&base, &client, group).await;
        let account = create_account(
            &base,
            &client,
            json!({
                "group_id":group_id, "name":"shared", "base_url":"https://mock.example.com",
                "keys":[{"api_key":"fixture-only"}], "preferred_protocol":"openai_chat",
                "limits":{"rpm":rpm,"tpm":tpm,"max_concurrency":concurrency}
            }),
        )
        .await;
        ids.push(account["id"].as_str().unwrap().to_owned());
    }
    let limits = |rpm: u32, tpm: Option<u32>, concurrency: u32| json!({"rpm":rpm,"tpm":tpm,"max_concurrency":concurrency});
    for (patch, source, expected) in [
        (
            limits(11, Some(100), 2),
            limits(11, Some(100), 2),
            limits(11, Some(200), 4),
        ),
        (
            json!({"rpm":12}),
            limits(12, Some(100), 2),
            limits(12, Some(200), 4),
        ),
        (
            json!({"tpm":null}),
            limits(12, None, 2),
            limits(12, None, 4),
        ),
        (
            json!({"max_concurrency":5}),
            limits(12, None, 5),
            limits(12, None, 5),
        ),
    ] {
        let response = write(
            &client,
            reqwest::Method::PATCH,
            format!("{base}/admin/api/accounts/{}", ids[0]),
        )
        .json(&json!({"limits":patch,"sync_same_name":true}))
        .send()
        .await
        .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(get_account(&base, &client, &ids[0]).await["limits"], source);
        assert_eq!(
            get_account(&base, &client, &ids[1]).await["limits"],
            expected
        );
    }
}

#[tokio::test]
async fn sync_updates_same_name_peers_and_isolates_others() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "分组一").await;
    let g2 = create_group(&base, &client, "分组二").await;
    let g3 = create_group(&base, &client, "分组三").await;

    let acc1 = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "上游甲",
            "base_url": "https://old.example.com",
            "keys": [
                {"api_key": "sk-shared-1", "label": "原标签1"},
                {"api_key": "sk-shared-2", "label": "原标签2"}
            ],
            "preferred_protocol": "openai_chat",
            "default_priority": 10,
            "enabled": true,
        }),
    )
    .await;
    let acc2 = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "上游甲",
            "base_url": "https://old.example.com",
            "keys": [
                {"api_key": "sk-shared-1", "label": "组二标签1"},
                {"api_key": "sk-shared-2", "label": "组二标签2"}
            ],
            "preferred_protocol": "openai_chat",
            "default_priority": 5,
            "enabled": false,
        }),
    )
    .await;
    let acc3 = create_account(
        &base,
        &client,
        json!({
            "group_id": g3,
            "name": "上游乙",
            "base_url": "https://other.example.com",
            "keys": [{"api_key": "sk-other"}],
            "preferred_protocol": "openai_chat",
            "default_priority": 3,
            "enabled": true,
        }),
    )
    .await;
    let acc_unassigned = create_account(
        &base,
        &client,
        json!({
            "group_id": null,
            "name": "上游甲",
            "base_url": "https://unassigned.example.com",
            "keys": [{"api_key": "sk-unassigned"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;

    let acc1_id = acc1["id"].as_str().unwrap();
    let acc2_id = acc2["id"].as_str().unwrap();
    let acc3_id = acc3["id"].as_str().unwrap();
    let unassigned_id = acc_unassigned["id"].as_str().unwrap();

    let acc1_key1_id = acc1["keys"][0]["id"].as_str().unwrap().to_string();
    let acc2_key1_id = acc2["keys"][0]["id"].as_str().unwrap().to_string();

    let resp = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "base_url": "https://new.example.com",
        "preferred_protocol": "openai_responses",
        "adaptive_protocol": false,
        "manual_multiplier": "0.8",
        "calibration": "1.25",
        "limits": {"rpm": 120, "tpm": 60000, "max_concurrency": 4},
        "allow_private_network": true,
        "auto_sync": true,
        "hide_original": true,
        "default_priority": 88,
        "enabled": false,
        "keys": [
            {"id": acc1_key1_id, "label": "主Key", "limits": {"rpm": 60, "tpm": null, "max_concurrency": 2}, "enabled": true},
            {"api_key": "sk-brand-new", "label": "新增Key", "enabled": true}
        ],
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let updated: Value = resp.json().await.unwrap();

    // 返回里应精确列出同步了分组二的同名账号，不包含不同名与未分配。
    let synced = updated["synced_accounts"].as_array().unwrap();
    assert_eq!(synced.len(), 1);
    assert_eq!(synced[0]["id"], acc2_id);
    assert_eq!(synced[0]["group_name"], "分组二");

    // 分组二同名账号：核心配置全部同步，但所属分组、启停与优先级保持各自独立。
    let after2 = get_account(&base, &client, acc2_id).await;
    assert_eq!(after2["group_id"], g2);
    assert_eq!(after2["name"], "上游甲");
    assert_eq!(after2["base_url"], "https://new.example.com");
    assert_eq!(after2["preferred_protocol"], "openai_responses");
    assert_eq!(after2["adaptive_protocol"], false);
    assert_eq!(after2["manual_multiplier"], "0.8");
    assert_eq!(after2["calibration"], "1.25");
    assert_eq!(after2["limits"]["rpm"], 120);
    assert_eq!(after2["limits"]["tpm"], 60000);
    assert_eq!(after2["limits"]["max_concurrency"], 4);
    assert_eq!(after2["allow_private_network"], true);
    assert_eq!(after2["auto_sync"], true);
    assert_eq!(after2["hide_original"], true);
    // 独立字段未被覆盖
    assert_eq!(after2["default_priority"], 5);
    assert_eq!(after2["enabled"], false);

    // Key 池：保留原 key1 的 id、删除 key2、新增 key3（且明文可独立解密）。
    let keys2 = after2["keys"].as_array().unwrap();
    assert_eq!(keys2.len(), 2);
    assert_eq!(keys2[0]["id"], acc2_key1_id);
    assert_eq!(keys2[0]["label"], "主Key");
    assert_eq!(keys2[0]["limits"]["rpm"], 60);
    assert_eq!(
        reveal_key(&base, &client, acc2_id, keys2[0]["id"].as_str().unwrap()).await,
        "sk-shared-1"
    );
    assert_eq!(keys2[1]["label"], "新增Key");
    assert_ne!(keys2[1]["id"], updated["keys"][1]["id"]);
    assert_eq!(
        reveal_key(&base, &client, acc2_id, keys2[1]["id"].as_str().unwrap()).await,
        "sk-brand-new"
    );

    // 不同名账号不受影响。
    let after3 = get_account(&base, &client, acc3_id).await;
    assert_eq!(after3["base_url"], "https://other.example.com");
    assert_eq!(after3["preferred_protocol"], "openai_chat");
    assert_eq!(after3["keys"].as_array().unwrap().len(), 1);

    // 未分配同名账号不受影响。
    let after_unassigned = get_account(&base, &client, unassigned_id).await;
    assert_eq!(
        after_unassigned["base_url"],
        "https://unassigned.example.com"
    );
    assert_eq!(after_unassigned["keys"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn rename_sync_toggle_and_conflict_rollback() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "A组").await;
    let g2 = create_group(&base, &client, "B组").await;

    let acc1 = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "站点A",
            "base_url": "https://a.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let acc2 = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "站点A",
            "base_url": "https://a.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let _blocker = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "已占用名",
            "base_url": "https://blocker.example.com",
            "keys": [{"api_key": "sk-b"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;

    let acc1_id = acc1["id"].as_str().unwrap();
    let acc2_id = acc2["id"].as_str().unwrap();

    // 1) 同步改名撞上 B 组已有账号：整体 409 回滚，A 组与 B 组均保持原状。
    let conflict = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "name": "已占用名",
        "base_url": "https://should-not-save.example.com",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(conflict.status(), 409);
    let err: Value = conflict.json().await.unwrap();
    let msg = err["error"].as_str().unwrap();
    assert!(msg.contains("B组"), "错误信息应包含冲突分组名: {msg}");
    assert!(msg.contains("已占用名"), "错误信息应包含冲突账号名: {msg}");
    assert_eq!(
        get_account(&base, &client, acc1_id).await["base_url"],
        "https://a.example.com"
    );
    assert_eq!(get_account(&base, &client, acc2_id).await["name"], "站点A");

    // 2) 勾选同步改名为无冲突的新名：两个分组一起改名并同步配置。
    let ok_rename = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "name": "站点A-新版",
        "base_url": "https://v2.example.com",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(ok_rename.status(), 200);
    assert_eq!(
        get_account(&base, &client, acc1_id).await["name"],
        "站点A-新版"
    );
    let after2 = get_account(&base, &client, acc2_id).await;
    assert_eq!(after2["name"], "站点A-新版");
    assert_eq!(after2["base_url"], "https://v2.example.com");

    // 3) 不勾选同步改名：只改 A 组，B 组保持原名与原配置，之后再修改不再联动。
    let detach = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "name": "站点A-独立",
        "base_url": "https://solo.example.com",
        "sync_same_name": false
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(detach.status(), 200);
    let detach_body: Value = detach.json().await.unwrap();
    assert!(detach_body.get("synced_accounts").is_none());
    assert_eq!(
        get_account(&base, &client, acc2_id).await["name"],
        "站点A-新版"
    );
    assert_eq!(
        get_account(&base, &client, acc2_id).await["base_url"],
        "https://v2.example.com"
    );

    // 名字已经不同后，即便 sync_same_name=true 也不再影响 B 组。
    let after_detach = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "base_url": "https://solo-2.example.com",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(after_detach.status(), 200);
    let body: Value = after_detach.json().await.unwrap();
    assert!(body.get("synced_accounts").is_none());
    assert_eq!(
        get_account(&base, &client, acc2_id).await["base_url"],
        "https://v2.example.com"
    );
}

#[tokio::test]
async fn sync_new_api_token_and_reconciles_peer_targets() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "生产组").await;
    let g2 = create_group(&base, &client, "灰度组").await;

    let acc1 = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "公共站",
            "base_url": "https://api.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let acc2 = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "公共站",
            "base_url": "https://api.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let acc1_id = acc1["id"].as_str().unwrap();
    let acc2_id = acc2["id"].as_str().unwrap();

    // 给灰度组同名账号手动添加一个无别名的上游模型并停用它，确认此时无调度目标。
    let added = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{acc2_id}/models"),
    )
    .json(&json!({"upstream_model": "gpt-4o"}))
    .send()
    .await
    .unwrap();
    assert_eq!(added.status(), 204);

    let unselected = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{acc2_id}/models/apply"),
    )
    .json(&json!({
        "changes": [{"upstream_model": "gpt-4o", "selected": false}],
        "force": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(unselected.status(), 200);

    let targets_before: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        targets_before["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t["account_id"] == acc2_id)
            .count(),
        0
    );

    // 在生产组开启 New API 自动倍率、模型自动同步与隐藏原始模型名，并同步到同名账号。
    let resp = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "multiplier_mode": "new_api",
        "new_api_token": "newapi-secret-token",
        "new_api_user_id": "42",
        "auto_sync": true,
        "hide_original": true,
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);

    let after2 = get_account(&base, &client, acc2_id).await;
    assert_eq!(after2["multiplier_mode"], "new_api");
    assert_eq!(after2["has_new_api_token"], true);
    assert_eq!(after2["new_api_user_id"], "42");
    assert_eq!(after2["auto_sync"], true);
    assert_eq!(after2["hide_original"], true);

    // 灰度组开启 auto_sync 后应在同一事务内完成目标调和，重新生成调度目标。
    let targets_after: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        targets_after["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t["account_id"] == acc2_id)
            .count(),
        1
    );

    // 灰度组同步 hide_original=true 后，未设别名的 gpt-4o 对下游不可见。
    let models2: Value = client
        .get(format!("{base}/admin/api/accounts/{acc2_id}/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(models2[0]["exposed_names"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn sync_rejects_private_url_when_peer_disallows_private_network() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "内网组").await;
    let g2 = create_group(&base, &client, "公网组").await;

    let acc1 = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "共享站",
            "base_url": "https://public.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "allow_private_network": true,
        }),
    )
    .await;
    let acc2 = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "共享站",
            "base_url": "https://public.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "allow_private_network": false,
        }),
    )
    .await;
    let acc1_id = acc1["id"].as_str().unwrap();
    let acc2_id = acc2["id"].as_str().unwrap();

    // 仅同步 base_url 到内网地址时，必须按公网组目标账号的 allow_private_network=false 校验并整批拒绝。
    let resp = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "base_url": "http://127.0.0.1:8080",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 400);
    let body: Value = resp.json().await.unwrap();
    assert!(
        body["error"].as_str().unwrap().contains("公网组"),
        "错误信息应指明失败分组: {body}"
    );
    assert_eq!(
        get_account(&base, &client, acc1_id).await["base_url"],
        "https://public.example.com"
    );
    assert_eq!(
        get_account(&base, &client, acc2_id).await["base_url"],
        "https://public.example.com"
    );
}

#[tokio::test]
async fn sync_keeps_new_api_user_id_and_token_paired() {
    let (base, client, state, _dir) = spawn_with_state().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "主组").await;
    let g2 = create_group(&base, &client, "从组").await;

    let read_token = |account_id: String, state: Arc<AppState>| async move {
        let sealed = state
            .store
            .account_sealed_new_api_token(&account_id)
            .await
            .unwrap();
        sealed.map(|bytes| {
            let plain = state.cipher.open(&bytes).unwrap();
            (bytes, String::from_utf8(plain.to_vec()).unwrap())
        })
    };

    // 场景 A：源账号无独立令牌，从组有独立令牌 + user_id=99；同步 user_id=42 时不应破坏从组已有组合。
    let acc_no_tok = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "无令牌站",
            "base_url": "https://notok.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let peer_with_tok = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "无令牌站",
            "base_url": "https://notok.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "new_api",
            "new_api_token": "peer-own-token",
            "new_api_user_id": "99",
        }),
    )
    .await;
    let resp = write(
        &client,
        reqwest::Method::PATCH,
        format!(
            "{base}/admin/api/accounts/{}",
            acc_no_tok["id"].as_str().unwrap()
        ),
    )
    .json(&json!({
        "new_api_user_id": "42",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let peer_after = get_account(&base, &client, peer_with_tok["id"].as_str().unwrap()).await;
    assert_eq!(peer_after["has_new_api_token"], true);
    assert_eq!(peer_after["new_api_user_id"], "99");
    let (_, peer_a_plain) = read_token(
        peer_with_tok["id"].as_str().unwrap().to_string(),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(peer_a_plain, "peer-own-token");

    // 场景 B：源账号已存令牌 + user_id=42，从组有旧令牌 + user_id=99；同步 user_id=42 时连同源令牌一并独立密封同步。
    let acc_with_tok = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "有令牌站",
            "base_url": "https://tok.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "new_api",
            "new_api_token": "source-token-a",
            "new_api_user_id": "42",
        }),
    )
    .await;
    let peer_old_tok = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "有令牌站",
            "base_url": "https://tok.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "new_api",
            "new_api_token": "peer-token-b",
            "new_api_user_id": "99",
        }),
    )
    .await;
    let src_id = acc_with_tok["id"].as_str().unwrap();
    let peer_id = peer_old_tok["id"].as_str().unwrap();
    let resp2 = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{src_id}"),
    )
    .json(&json!({
        "new_api_user_id": "42",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp2.status(), 200);
    let peer_after2 = get_account(&base, &client, peer_id).await;
    assert_eq!(peer_after2["has_new_api_token"], true);
    assert_eq!(peer_after2["new_api_user_id"], "42");
    let (src_ct, src_pt) = read_token(src_id.to_string(), Arc::clone(&state))
        .await
        .unwrap();
    let (peer_ct, peer_pt) = read_token(peer_id.to_string(), Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(src_pt, "source-token-a");
    assert_eq!(peer_pt, "source-token-a");
    assert_ne!(src_ct, peer_ct, "源与目标不得共享密文");

    // 场景 C：仅轮换源令牌（PATCH 不含 new_api_user_id）时，目标一并写入与新令牌配对的源 user_id。
    let resp3 = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{peer_id}"),
    )
    .json(&json!({
        "new_api_token": "peer-token-c",
        "new_api_user_id": "99",
        "sync_same_name": false
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp3.status(), 200);

    let rotate_tok = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{src_id}"),
    )
    .json(&json!({
        "new_api_token": "source-token-a-prime",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(rotate_tok.status(), 200);
    let peer_after3 = get_account(&base, &client, peer_id).await;
    assert_eq!(peer_after3["new_api_user_id"], "42");
    let (_, peer_pt3) = read_token(peer_id.to_string(), Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(peer_pt3, "source-token-a-prime");

    // 场景 D：目标与源指向不同站点时，不得将源站点的 New API 令牌复制到不同站点。
    let diff_src = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "异站同名",
            "base_url": "https://site-a.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "new_api",
            "new_api_token": "site-a-secret",
            "new_api_user_id": "10",
        }),
    )
    .await;
    let diff_peer = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "异站同名",
            "base_url": "https://site-b.example.com",
            "keys": [{"api_key": "sk-2"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "manual",
        }),
    )
    .await;
    let resp4 = write(
        &client,
        reqwest::Method::PATCH,
        format!(
            "{base}/admin/api/accounts/{}",
            diff_src["id"].as_str().unwrap()
        ),
    )
    .json(&json!({
        "new_api_token": "site-a-secret-2",
        "new_api_user_id": "10",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp4.status(), 200);
    let diff_peer_id = diff_peer["id"].as_str().unwrap();
    assert!(
        read_token(diff_peer_id.to_string(), Arc::clone(&state))
            .await
            .is_none(),
        "不得把 site-a 的令牌复制到 site-b"
    );

    // 场景 E：目标正使用站点级凭据时，源的残缺令牌（无 user_id）不得覆盖目标。
    let site_resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/new-api-sites"),
    )
    .json(&json!({
        "base_url": "https://sitecred.example.com",
        "user_id": "77",
        "access_token": "site-wide-token"
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(site_resp.status(), 200);

    let manual_leftover = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "站点凭据号",
            "base_url": "https://sitecred.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "manual",
            "new_api_token": "orphan-token-no-uid",
        }),
    )
    .await;
    let site_peer = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "站点凭据号",
            "base_url": "https://sitecred.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
            "multiplier_mode": "new_api",
        }),
    )
    .await;
    let resp5 = write(
        &client,
        reqwest::Method::PATCH,
        format!(
            "{base}/admin/api/accounts/{}",
            manual_leftover["id"].as_str().unwrap()
        ),
    )
    .json(&json!({
        "calibration": "1.1",
        "sync_same_name": true
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp5.status(), 200);
    let site_peer_id = site_peer["id"].as_str().unwrap();
    let site_peer_after = get_account(&base, &client, site_peer_id).await;
    assert_eq!(site_peer_after["calibration"], "1.1");
    assert_eq!(site_peer_after["has_new_api_token"], false);
    assert_eq!(site_peer_after["uses_site_credentials"], true);
}

#[tokio::test]
async fn sync_rejects_when_expected_preview_scope_changed() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "一组").await;
    let g2 = create_group(&base, &client, "二组").await;
    let g3 = create_group(&base, &client, "三组").await;

    let acc1 = create_account(
        &base,
        &client,
        json!({
            "group_id": g1,
            "name": "站点X",
            "base_url": "https://x.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let acc2 = create_account(
        &base,
        &client,
        json!({
            "group_id": g2,
            "name": "站点X",
            "base_url": "https://x.example.com",
            "keys": [{"api_key": "sk-1"}],
            "preferred_protocol": "openai_chat",
        }),
    )
    .await;
    let acc1_id = acc1["id"].as_str().unwrap();
    let acc2_id = acc2["id"].as_str().unwrap();

    // 1) 预览源账号名已过期：返回 409 sync_scope_changed，不写入。
    let stale_name = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "base_url": "https://changed.example.com",
        "sync_same_name": true,
        "sync_expected_name": "过期原名",
        "sync_expected_group_id": g1,
        "sync_expected_peers": [{"id": acc2_id, "group_id": g2}]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(stale_name.status(), 409);
    let body: Value = stale_name.json().await.unwrap();
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("sync_scope_changed")
    );

    // 2) 预览目标所属分组已过期（即使账号 ID 相同但目标已迁到其他分组）：返回 409 sync_scope_changed。
    let stale_peer_group = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "base_url": "https://changed.example.com",
        "sync_same_name": true,
        "sync_expected_name": "站点X",
        "sync_expected_group_id": g1,
        "sync_expected_peers": [{"id": acc2_id, "group_id": g3}]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(stale_peer_group.status(), 409);
    let body2: Value = stale_peer_group.json().await.unwrap();
    assert!(
        body2["error"]
            .as_str()
            .unwrap()
            .contains("sync_scope_changed")
    );
    assert_eq!(
        get_account(&base, &client, acc2_id).await["base_url"],
        "https://x.example.com"
    );

    // 3) 传入与当前一致的预览源名、源分组与目标列表：成功同步。
    let matched = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{acc1_id}"),
    )
    .json(&json!({
        "base_url": "https://changed.example.com",
        "sync_same_name": true,
        "sync_expected_name": "站点X",
        "sync_expected_group_id": g1,
        "sync_expected_peers": [{"id": acc2_id, "group_id": g2}]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(matched.status(), 200);
    assert_eq!(
        get_account(&base, &client, acc2_id).await["base_url"],
        "https://changed.example.com"
    );
}
