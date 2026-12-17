//! 账号多选批量操作与跨分组同名账号联动删除端到端测试。

use std::net::SocketAddr;
use std::sync::Arc;

use akhub::app::{AppState, Settings};
use serde_json::{Value, json};

async fn spawn() -> (String, reqwest::Client, Arc<AppState>, tempfile::TempDir) {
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
    let resp = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/setup"),
    )
    .json(&json!({"username": "admin", "password": "correct horse battery"}))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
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

async fn create_account(
    base: &str,
    client: &reqwest::Client,
    group_id: Option<&str>,
    name: &str,
) -> String {
    let resp = write(
        client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": name,
        "base_url": "https://api.example.com",
        "preferred_protocol": "openai_chat",
        "multiplier_mode": "manual",
        "manual_multiplier": "1.0",
        "keys": [{"label": "k1", "api_key": "sk-test-1234567890", "enabled": true}],
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 201, "create_account failed");
    let body: Value = resp.json().await.unwrap();
    body["id"].as_str().unwrap().to_string()
}

async fn list_accounts(base: &str, client: &reqwest::Client) -> Vec<Value> {
    let body: Value = client
        .get(format!("{base}/admin/api/accounts?limit=200&offset=0"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["data"].as_array().unwrap().clone()
}

#[tokio::test]
async fn single_delete_defaults_to_only_target_and_can_delete_same_name_peers() {
    let (base, client, _state, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "Group A").await;
    let g2 = create_group(&base, &client, "Group B").await;
    let g3 = create_group(&base, &client, "Group C").await;

    let a1 = create_account(&base, &client, Some(&g1), "shared-upstream").await;
    let a2 = create_account(&base, &client, Some(&g2), "shared-upstream").await;
    let a3 = create_account(&base, &client, Some(&g3), "shared-upstream").await;
    let unassigned = create_account(&base, &client, None, "shared-upstream").await;
    let other = create_account(&base, &client, Some(&g2), "other-upstream").await;

    // 1. 默认不传 delete_same_name：只删目标账号，返回 204，其余同名账号不动。
    let resp = write(
        &client,
        reqwest::Method::DELETE,
        format!("{base}/admin/api/accounts/{a1}"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 204);

    let remaining_ids: Vec<String> = list_accounts(&base, &client)
        .await
        .into_iter()
        .map(|a| a["id"].as_str().unwrap().to_string())
        .collect();
    assert!(!remaining_ids.contains(&a1));
    assert!(remaining_ids.contains(&a2));
    assert!(remaining_ids.contains(&a3));
    assert!(remaining_ids.contains(&unassigned));
    assert!(remaining_ids.contains(&other));

    // 2. 并发防漂移保护：expected_peer_ids 不匹配时返回 409，不删除任何账号。
    let conflict = write(
        &client,
        reqwest::Method::DELETE,
        format!(
            "{base}/admin/api/accounts/{a2}?delete_same_name=true&expected_name=shared-upstream&expected_group_id={g2}&expected_peer_ids=stale_id"
        ),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(conflict.status(), 409);
    let err_body: Value = conflict.json().await.unwrap();
    assert!(
        err_body["error"]
            .as_str()
            .unwrap()
            .contains("delete_scope_changed"),
        "{err_body}"
    );
    assert_eq!(list_accounts(&base, &client).await.len(), 4);

    // 3. 携带正确预览快照且勾选 delete_same_name=true：联动删除其他已分配分组的同名账号，
    //    但未分配账号和不同名账号保持完好。
    let resp = write(
        &client,
        reqwest::Method::DELETE,
        format!(
            "{base}/admin/api/accounts/{a2}?delete_same_name=true&expected_name=shared-upstream&expected_group_id={g2}&expected_peer_ids={a3}"
        ),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    let deleted_ids: Vec<&str> = body["deleted_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(deleted_ids.contains(&a2.as_str()));
    assert!(deleted_ids.contains(&a3.as_str()));
    assert_eq!(body["deleted_peers"].as_array().unwrap().len(), 1);
    assert_eq!(body["deleted_peers"][0]["id"], a3);
    assert_eq!(body["deleted_peers"][0]["group_name"], "Group C");

    let remaining_ids: Vec<String> = list_accounts(&base, &client)
        .await
        .into_iter()
        .map(|a| a["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(remaining_ids.len(), 2);
    assert!(remaining_ids.contains(&unassigned));
    assert!(remaining_ids.contains(&other));
}

#[tokio::test]
async fn batch_accounts_supports_toggle_backup_move_clear_faults_and_delete() {
    let (base, client, _state, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let g1 = create_group(&base, &client, "Group 1").await;
    let g2 = create_group(&base, &client, "Group 2").await;
    let g3 = create_group(&base, &client, "Group 3").await;

    let acc1 = create_account(&base, &client, Some(&g1), "alpha").await;
    let acc2 = create_account(&base, &client, Some(&g1), "beta").await;
    let peer_alpha = create_account(&base, &client, Some(&g3), "alpha").await;
    let dup_in_g2 = create_account(&base, &client, Some(&g2), "beta").await;

    // 批量停用
    let resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/batch"),
    )
    .json(&json!({ "ids": [&acc1, &acc2], "action": "disable" }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let list = list_accounts(&base, &client).await;
    for id in [&acc1, &acc2] {
        let item = list.iter().find(|a| a["id"] == id.as_str()).unwrap();
        assert_eq!(item["enabled"], false);
    }

    // 批量启用 + 设为备用 + 取消备用
    for (action, field, expected) in [
        ("enable", "enabled", true),
        ("set_backup", "is_backup", true),
        ("unset_backup", "is_backup", false),
    ] {
        let resp = write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/accounts/batch"),
        )
        .json(&json!({ "ids": [&acc1, &acc2], "action": action }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let list = list_accounts(&base, &client).await;
        for id in [&acc1, &acc2] {
            let item = list.iter().find(|a| a["id"] == id.as_str()).unwrap();
            assert_eq!(item[field], expected, "action={action}");
        }
    }

    // 批量迁移冲突必须整体回滚（g2 已有同名 beta，acc1 也不应被部分迁走）
    let conflict = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/batch"),
    )
    .json(&json!({ "ids": [&acc1, &acc2], "action": "move_group", "group_id": &g2 }))
    .send()
    .await
    .unwrap();
    assert_eq!(conflict.status(), 409);
    let list = list_accounts(&base, &client).await;
    assert_eq!(
        list.iter().find(|a| a["id"] == acc1.as_str()).unwrap()["group_id"],
        g1
    );

    // 批量迁移到无冲突目标分组 + 取消分配
    let resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/batch"),
    )
    .json(&json!({ "ids": [&acc1], "action": "move_group", "group_id": &g2 }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let list = list_accounts(&base, &client).await;
    assert_eq!(
        list.iter().find(|a| a["id"] == acc1.as_str()).unwrap()["group_id"],
        g2
    );

    // 批量清除冷却/故障
    let resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/batch"),
    )
    .json(&json!({ "ids": [&acc1, &acc2], "action": "clear_faults" }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);

    // 批量删除默认不删其他分组同名账号
    let resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/batch"),
    )
    .json(&json!({ "ids": [&acc2], "action": "delete" }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let ids_after: Vec<String> = list_accounts(&base, &client)
        .await
        .into_iter()
        .map(|a| a["id"].as_str().unwrap().to_string())
        .collect();
    assert!(!ids_after.contains(&acc2));
    assert!(ids_after.contains(&dup_in_g2));

    // 批量删除勾选 delete_same_name=true 时联动删除其他分组同名账号（acc1 在 g2，peer_alpha 在 g3）
    let resp = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/batch"),
    )
    .json(&json!({
        "ids": [&acc1],
        "action": "delete",
        "delete_same_name": true,
        "expected_peer_ids": [&peer_alpha]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["deleted_peers"].as_array().unwrap().len(), 1);
    assert_eq!(body["deleted_peers"][0]["id"], peer_alpha);

    let remaining: Vec<String> = list_accounts(&base, &client)
        .await
        .into_iter()
        .map(|a| a["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(remaining, vec![dup_in_g2]);
}
