//! 管理后台接口的端到端验收：首次设置、登录、CSRF 与资源 CRUD（§7.4、§23.2）。

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use akhub::app::{AppState, Settings};
use akhub::domain::Protocol;
use akhub::routing::score::Dimension;
use serde_json::{Value, json};

/// 启动一台空数据目录的 Akhub。
async fn spawn() -> (String, reqwest::Client, tempfile::TempDir) {
    let (base, client, dir, _state) = spawn_with_state().await;
    (base, client, dir)
}

/// 同上，但把状态句柄一并交出来。
///
/// 性能样本只能从进程内喂（`perf.observe`）：这条路径没有 HTTP 入口，而真实
/// 请求攒够 20 个样本又太慢——见 tests/routing_e2e.rs 的同名做法。
async fn spawn_with_state() -> (String, reqwest::Client, tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::bootstrap(dir.path(), Settings::default())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let router = akhub::server::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    // cookie_store 让会话 Cookie 在后续请求中自动携带。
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
    (format!("http://{addr}"), client, dir, state)
}

/// 带上 CSRF 头的写请求。
fn write(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
) -> reqwest::RequestBuilder {
    write_raw(client, method, url).header("x-akhub-config-version", "*")
}

/// 只带 CSRF 头、不带配置版本的写请求，供乐观锁用例自己决定版本头。
fn write_raw(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
) -> reqwest::RequestBuilder {
    client.request(method, url).header("x-akhub-csrf", "1")
}

/// 把账号的一个上游模型纳入调度（唯一的入口是账号的模型目录，§零之一）。
async fn bind_model_raw(
    base: &str,
    client: &reqwest::Client,
    account: impl std::fmt::Display,
    upstream: &str,
    public: &str,
) -> reqwest::Response {
    write(
        client,
        reqwest::Method::POST,
        format!(
            "{base}/admin/api/accounts/{}/models",
            account.to_string().trim_matches('"')
        ),
    )
    .json(&json!({"upstream_model": upstream, "public_name": public}))
    .send()
    .await
    .unwrap()
}

/// 同上，返回生成的调度目标。
async fn bind_model(
    base: &str,
    client: &reqwest::Client,
    account: impl std::fmt::Display,
    upstream: &str,
    public: &str,
) -> Value {
    let account = account.to_string().trim_matches('"').to_string();
    let response = bind_model_raw(base, client, &account, upstream, public).await;
    assert_eq!(response.status(), 204, "{}", response.text().await.unwrap());
    let listed: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["account_id"] == account.as_str() && row["upstream_model"] == upstream)
        .expect("目录行应当生成调度目标")
        .clone()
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

#[tokio::test]
async fn first_run_requires_setup_and_only_accepts_it_once() {
    let (base, client, _dir) = spawn().await;

    let status: Value = client
        .get(format!("{base}/admin/api/setup/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["needs_setup"], true);

    setup_admin(&base, &client).await;

    let status: Value = client
        .get(format!("{base}/admin/api/setup/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["needs_setup"], false);

    // 第二次设置必须被拒绝，否则任何人都能顶掉管理员。
    let again = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/setup"),
    )
    .json(&json!({"username": "攻击者", "password": "another password"}))
    .send()
    .await
    .unwrap();
    assert_eq!(again.status(), 409);
}

#[tokio::test]
async fn weak_passwords_are_rejected() {
    let (base, client, _dir) = spawn().await;
    let response = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/setup"),
    )
    .json(&json!({"username": "admin", "password": "short"}))
    .send()
    .await
    .unwrap();
    assert_eq!(response.status(), 400);
}

#[tokio::test]
async fn protected_endpoints_reject_anonymous_and_wrong_passwords() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    // 另开一个没有会话的客户端。
    let anonymous = reqwest::Client::builder()
        .cookie_store(true)
        .build()
        .unwrap();
    let response = anonymous
        .get(format!("{base}/admin/api/groups"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    let bad_login = write(
        &anonymous,
        reqwest::Method::POST,
        format!("{base}/admin/api/auth/login"),
    )
    .json(&json!({"username": "admin", "password": "错误的密码"}))
    .send()
    .await
    .unwrap();
    assert_eq!(bad_login.status(), 401);
    let body: Value = bad_login.json().await.unwrap();
    // 不能泄漏"用户存在但密码错"。
    assert_eq!(body["error"], "用户名或密码错误");

    let good_login = write(
        &anonymous,
        reqwest::Method::POST,
        format!("{base}/admin/api/auth/login"),
    )
    .json(&json!({"username": "admin", "password": "correct horse battery"}))
    .send()
    .await
    .unwrap();
    assert_eq!(good_login.status(), 200);
    assert_eq!(
        anonymous
            .get(format!("{base}/admin/api/groups"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
}

#[tokio::test]
async fn writes_without_the_csrf_header_are_refused() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    // 没有 CSRF 头的写请求：模拟跨站表单提交。
    let response = client
        .post(format!("{base}/admin/api/groups"))
        .json(&json!({"name": "偷偷建的组", "multiplier_limit": "1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);

    // 读请求不受影响。
    assert_eq!(
        client
            .get(format!("{base}/admin/api/groups"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
}

#[tokio::test]
async fn logout_invalidates_the_session_immediately() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/auth/logout"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        client
            .get(format!("{base}/admin/api/groups"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn the_full_configuration_path_works_end_to_end() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    // 1. 建分组，拿到只显示一次的完整 Key。
    let created: Value = write(
        &client,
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
    let group_id = created["group"]["id"].as_str().unwrap().to_string();
    let key = created["key"].as_str().unwrap().to_string();
    assert!(key.starts_with("akh-"));
    assert_eq!(
        created["group"]["weights"],
        json!({"multiplier":20,"reliability":20,"cache_hit":20,"throughput":20,"first_token":20}),
        "创建分组未指定权重时应采用均衡预设"
    );
    // 队列总容量默认不限（v1.1.37 的产品决定，哨兵值 u32::MAX）。
    assert_eq!(created["group"]["queue_capacity"], u64::from(u32::MAX));

    // 列表接口只返回前缀，绝不返回完整 Key。
    let groups: Value = client
        .get(format!("{base}/admin/api/groups"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!groups.to_string().contains(&key), "列表接口泄漏了完整 Key");

    // 2. 建账号。
    let account: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "账号A",
        "base_url": "https://api.anthropic.com",
        "keys": [{"api_key": "sk-上游真Key"}],
        "preferred_protocol": "anthropic_messages",
        "manual_multiplier": "0.5",
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let account_id = account["id"].as_str().unwrap().to_string();
    assert_eq!(account["effective_multiplier"], "0.5");

    // 账号接口在任何形态下都不能回吐上游 Key（§23.2，2026-11-14 修订后
    // 仍然成立：列表里给的是掩码，真值只走单独的 reveal 接口）。
    let accounts: Value = client
        .get(format!("{base}/admin/api/accounts"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!accounts.to_string().contains("sk-上游真Key"));
    let masked = accounts["data"][0]["keys"][0]["masked"]
        .as_str()
        .expect("列表必须给出可展示的掩码");
    // 这把 Key 只有 8 个字符：短 Key 露得更少（首尾各 2 位），
    // 中间那一段绝不能出现在掩码里。
    assert_eq!(masked, "sk****ey", "默认展示首尾可见、中间打星：{masked}");
    assert!(!masked.contains("游真K"), "掩码不能露出中间：{masked}");

    // 3. 在账号目录里纳入一个上游模型：逻辑模型与调度目标由调和自动生成。
    let target = bind_model_raw(
        &base,
        &client,
        &account_id,
        "claude-sonnet-4-5-20250929",
        "claude-sonnet-4-5",
    )
    .await;
    assert_eq!(target.status(), 204);

    // 5. 配置快照已切换，模型此时可对外提供服务。
    let models: Value = client
        .get(format!("{base}/admin/api/logical-models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // 列表接口现在是分页信封（§7.4）。
    assert_eq!(models["data"][0]["dispatch_targets"], 1);
    assert_eq!(models["data"][0]["listed"], true);

    // 用刚拿到的下游 Key 真的能取到模型列表。
    let listed: Value = reqwest::Client::new()
        .get(format!("{base}/v1/models"))
        .bearer_auth(&key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["data"][0]["id"], "claude-sonnet-4-5");
}

/// 已保存 Key 的明文：默认只给掩码，点「显示」才经 reveal 接口取真值（§23.2）。
///
/// 2026-11-14 修订：管理员要看得到完整 Key（核对、抄到别处），但列表接口不该
/// 顺手把整池明文铺出去。所以拆成两半：列表给"首尾可见、中间打星"的掩码，
/// 真值要单独 POST 一次，而且每次都写审计。
#[tokio::test]
async fn saved_keys_are_masked_by_default_and_revealed_on_demand() {
    let (base, client, _dir, state) = spawn_with_state().await;
    setup_admin(&base, &client).await;
    let created: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "分组", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let group_id = created["group"]["id"].as_str().unwrap().to_string();
    let secret = "sk-live-0123456789abcdef";
    let account: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "账号A",
        "base_url": "https://api.example.com",
        "keys": [{"api_key": secret, "label": "主号"}],
        "preferred_protocol": "openai_chat",
        "multiplier_mode": "manual",
        "manual_multiplier": "1",
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let account_id = account["id"].as_str().unwrap().to_string();
    let key_id = account["keys"][0]["id"].as_str().unwrap().to_string();

    // 列表：有掩码、没有明文。
    let listed: Value = client
        .get(format!("{base}/admin/api/accounts/{account_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !listed.to_string().contains(secret),
        "列表接口不能回吐明文：{listed}"
    );
    assert_eq!(
        listed["keys"][0]["masked"].as_str().unwrap(),
        "sk-liv****cdef",
        "默认展示首尾可见、中间打星"
    );

    // reveal：拿得到真值，且写了一条审计。
    let revealed: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{account_id}/keys/{key_id}/reveal"),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(revealed["api_key"], secret, "点了「显示」必须给完整 Key");
    assert_eq!(revealed["label"], "主号");
    // 审计表里必须有一条；而"最近配置变化"不该被它挤占。
    let logged: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM admin_audit_log WHERE action = 'reveal_account_key'",
    )
    .fetch_one(state.store.pool())
    .await
    .unwrap();
    assert_eq!(logged, 1, "每次查看明文都必须留痕");
    let changes = state.store.recent_audit(20).await.unwrap();
    assert!(
        !changes.iter().any(|row| row.action == "reveal_account_key"),
        "查看明文不是配置变更，不能混进概览那 5 行"
    );

    // 别的账号的 Key ID 取不到：作用域精确到这把 Key。
    let other = "sk-not-in-this-account";
    let response = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{account_id}/keys/kl_missing/reveal"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(response.status(), 404);
    let body = response.text().await.unwrap();
    assert!(!body.contains(other));
}

#[tokio::test]
async fn invalid_configuration_is_rejected_with_useful_messages() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    // 权重之和不为 100。
    let bad_weights = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({
        "name": "权重错的组",
        "multiplier_limit": "1",
        "weights": {"multiplier": 50, "reliability": 25, "first_token": 20, "throughput": 15},
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(bad_weights.status(), 400);

    // 倍率不是合法数值。
    let bad_multiplier = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "倍率错的组", "multiplier_limit": "免费"}))
    .send()
    .await
    .unwrap();
    assert_eq!(bad_multiplier.status(), 422);

    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    // SSRF：默认阻止环回地址（§23.3）。
    let ssrf = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "内网账号",
        "base_url": "http://169.254.169.254",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(ssrf.status(), 400);

    // 重名分组返回 409 而不是 500。
    let duplicate = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "主力", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap();
    assert_eq!(duplicate.status(), 409);
}

#[tokio::test]
async fn regenerating_a_key_invalidates_the_previous_one() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let created: Value = write(
        &client,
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
    let group_id = created["group"]["id"].as_str().unwrap();
    let old_key = created["key"].as_str().unwrap().to_string();

    let regenerated: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups/{group_id}/regenerate-key"),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let new_key = regenerated["key"].as_str().unwrap().to_string();
    assert_ne!(old_key, new_key);

    let downstream = reqwest::Client::new();
    let with_old = downstream
        .get(format!("{base}/v1/models"))
        .bearer_auth(&old_key)
        .send()
        .await
        .unwrap();
    assert_eq!(with_old.status(), 401, "旧 Key 必须立即失效");

    let with_new = downstream
        .get(format!("{base}/v1/models"))
        .bearer_auth(&new_key)
        .send()
        .await
        .unwrap();
    assert_eq!(with_new.status(), 200);
}

#[tokio::test]
async fn the_admin_spa_is_served_from_the_binary() {
    let (base, client, _dir) = spawn().await;

    let page = client.get(format!("{base}/admin")).send().await.unwrap();
    assert_eq!(page.status(), 200);
    assert_eq!(
        page.headers()["cache-control"],
        "no-cache",
        "外壳不能被缓存"
    );
    let html = page.text().await.unwrap();
    assert!(html.contains("<div id=\"root\">"), "应当返回单页应用外壳");

    // 从外壳里取出真实的资源路径，确认它也是从二进制里出来的。
    let asset = html
        .split("src=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("外壳里应当有入口脚本");
    assert!(
        asset.starts_with("/admin/assets/"),
        "资源路径应当带 /admin 前缀：{asset}"
    );

    let script = client.get(format!("{base}{asset}")).send().await.unwrap();
    assert_eq!(script.status(), 200);
    assert!(
        script.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("javascript")
    );
    assert!(
        script.headers()["cache-control"]
            .to_str()
            .unwrap()
            .contains("immutable"),
        "带内容哈希的资源应当长期缓存"
    );
}

#[tokio::test]
async fn unknown_admin_paths_fall_back_to_the_spa_not_the_gateway() {
    let (base, client, _dir) = spawn().await;

    // 直接访问深层路径不该 404，也不该落到网关的错误体上。
    let page = client
        .get(format!("{base}/admin/anything/deep"))
        .send()
        .await
        .unwrap();
    assert_eq!(page.status(), 200);
    assert!(page.text().await.unwrap().contains("<div id=\"root\">"));

    // 但 API 路径必须仍由 API 处理，不能被静态资源通配吞掉。
    let api = client
        .get(format!("{base}/admin/api/setup/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(api.status(), 200);
    assert!(api.text().await.unwrap().contains("needs_setup"));
}

#[tokio::test]
async fn phase_two_account_fields_are_validated_and_never_leak_the_token() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    // New API 自动倍率没有访问令牌就不能保存：写进去只会让探针每 5 分钟失败一次。
    let missing_token = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "缺令牌",
        "base_url": "https://newapi.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
        "multiplier_mode": "new_api",
        "new_api_user_id": "42",
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(missing_token.status(), 400);

    // 限制写 0 是陷阱：看起来像不限，实际会把目标永久锁死。
    let zero_limit = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "零并发",
        "base_url": "https://api.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
        "limits": {"max_concurrency": 0},
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(zero_limit.status(), 400);

    let created: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "自动倍率",
        "base_url": "https://newapi.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
        "multiplier_mode": "new_api",
        "manual_multiplier": "0.5",
        "new_api_token": "tok-绝密",
        "new_api_user_id": "42",
        "limits": {"rpm": 600, "tpm": null, "max_concurrency": 4},
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(created["has_new_api_token"], true);
    assert_eq!(created["multiplier_mode"], "new_api");
    assert_eq!(created["limits"]["rpm"], 600);
    assert_eq!(created["limits"]["max_concurrency"], 4);
    // 首次刷新成功前用手填值顶着，并立即进入宽限期（§11.4）。
    assert_eq!(created["effective_multiplier"], "0.5");
    assert_eq!(created["multiplier_status"], "multiplier_stale");
    assert!(
        !created.to_string().contains("tok-绝密"),
        "访问令牌绝不能回吐"
    );

    // 编辑时不重填令牌也能保存：后台不提供读取凭据的接口，"没填"必须是"不变"。
    let id = created["id"].as_str().unwrap();
    let patched = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{id}"),
    )
    .json(&json!({"name": "自动倍率·改名"}))
    .send()
    .await
    .unwrap();
    assert_eq!(patched.status(), 200);
    let patched: Value = patched.json().await.unwrap();
    assert_eq!(patched["has_new_api_token"], true);

    // 手动刷新按钮：自动来源会真的去探测（示例域名探不到就如实报 502），
    // 手动来源没有意义、直接 400。
    let probed = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{id}/refresh-multiplier"),
    )
    .send()
    .await
    .unwrap();
    assert_ne!(probed.status(), 400, "自动来源不能被当成手动倍率拒绝");
    assert_eq!(probed.status(), 502, "示例域名探测失败必须如实报错");
    let probed: Value = probed.json().await.unwrap();
    assert!(
        probed["error"]
            .as_str()
            .unwrap_or_default()
            .contains("倍率探测失败"),
        "错误信息要说明是探测失败：{probed}"
    );

    let manual: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "手动",
        "base_url": "https://api.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(manual["multiplier_status"], "known");
    let manual_id = manual["id"].as_str().unwrap();
    let refused = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{manual_id}/refresh-multiplier"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(refused.status(), 400);

    // 概览带上告警：过期的自动倍率账号出现在黄色告警里。
    let overview: Value = client
        .get(format!("{base}/admin/api/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(overview["probe_systemic_failure"], false);
    assert!(overview["multiplier_stale"].is_array());
}

#[tokio::test]
async fn targets_expose_runtime_status_scores_and_effective_limits() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({
        "name": "主力",
        "multiplier_limit": "1",
        "weights": {"multiplier": 70, "reliability": 10, "first_token": 10, "throughput": 5, "cache_hit": 5},
        "queue_capacity": 0,
        "allow_degrade": false,
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let group_id = group["group"]["id"].as_str().unwrap().to_string();
    assert_eq!(group["group"]["weights"]["multiplier"], 70);
    assert_eq!(group["group"]["queue_capacity"], 0);
    // 降级开关是分组级设置：关掉之后宁可失败也不丢任何能力（§14.8）。
    assert_eq!(group["group"]["allow_degrade"], false);

    let account: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "账号A",
        "base_url": "https://api.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
        "manual_multiplier": "0.5",
        "limits": {"rpm": 600, "tpm": 100000, "max_concurrency": 8},
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();

    let target: Value = bind_model(&base, &client, &account["id"], "glm-4.6", "glm-4.6").await;
    // 目标不再有独立优先级：payload 里的旧字段被忽略，统一继承账号默认 0。
    assert_eq!(target["priority"], 0, "目标优先级统一来自账号默认值");
    assert_eq!(target["share"], 1.0, "层内只有它，预计拿走全部流量");
    assert_eq!(target["status"], "active");
    assert_eq!(target["inflight"], 0);
    // 目标没有自己的覆盖时，实际限制就是账号的。
    assert_eq!(target["effective_limits"]["rpm"], 600);
    // 没有样本时性能三维是中性分；倍率维按 50% 上限余量（1 - 0.5/1 = 0.5）
    // + 50% 同层比价（0.5/0.5 = 1.0）融合，应为 0.75。
    assert_eq!(target["score"]["multiplier"], 0.75);
    assert_eq!(target["score"]["warm"], false);
    assert_eq!(target["score"]["samples"], 0);

    // 调度视图是只读的：目标的写接口已经删除（§零之一）。
    let id = target["id"].as_str().unwrap();
    let removed = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/targets/{id}"),
    )
    .json(&json!({"limits": {"rpm": 0}}))
    .send()
    .await
    .unwrap();
    assert_eq!(removed.status(), 405);
}

/// 列表接口必须按行给出与调度器一致的评分（§9.4）。
///
/// `/targets` 现在是"按逻辑模型预计算一次、每行只取自己那份"的；预计算与
/// 逐行计算必须给出同一个数字，否则后台看到的分数就不再是调度器用的那个。
#[tokio::test]
async fn list_target_scores_are_per_row_not_shared() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    // 一个逻辑模型，三个账号接上去：同层、同模型，倍率不同，评分必须不同。

    for (index, multiplier) in ["0.5", "1", "0.25"].iter().enumerate() {
        let account: Value = write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/accounts"),
        )
        .json(&json!({
            "group_id": group_id,
            "name": format!("账号{index}"),
            "base_url": "https://api.example.com",
            "keys": [{"api_key": "sk-x"}],
            "preferred_protocol": "openai_chat",
            "manual_multiplier": multiplier,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let response = bind_model_raw(&base, &client, &account["id"], "glm-4.6", "glm-4.6").await;
        assert_eq!(response.status(), 204, "{}", response.text().await.unwrap());
    }

    let listed: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rows = listed["data"].as_array().unwrap();
    assert_eq!(rows.len(), 3, "三个目标都要出现");

    let totals: Vec<f64> = rows
        .iter()
        .map(|row| row["score"]["total"].as_f64().unwrap())
        .collect();
    assert!(
        totals
            .windows(2)
            .any(|pair| (pair[0] - pair[1]).abs() > f64::EPSILON),
        "不同倍率的行必须拿到不同评分（而不是共享同一个兜底分）：{totals:?}"
    );
    for row in rows {
        assert!(
            row["logical_model_id"].is_string(),
            "每行都要能定位到自己的逻辑模型"
        );
        assert_eq!(row["score"]["warm"], false);
        assert!(
            row["score"]["contribution"]["multiplier"]
                .as_f64()
                .is_some()
        );
        assert!(row["score"]["samples"].is_number());
    }
}

/// 分组参照系必须与调度器同一把尺子：只统计**启用**的账号与目标（§9.4）。
///
/// 停用账号留在分组里是常态（换号、比价、临时下线）。它的低价如果进了参照系，
/// 后台每一行评分都会比调度器实际用的低一截，管理员看到的就是一套无从解释的数字
/// ——现场 gpt-boom 的 `sub2api-gpt账号`（停用、倍率 0.01）正是这样把五个在用
/// 目标的倍率分压到 0.2 以下的。
#[tokio::test]
async fn the_group_reference_ignores_disabled_accounts() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    // 两个账号接同一个模型：在用的 0.5 与停用的 0.1。参照系只能由前者定义。
    let mut account_ids = Vec::new();
    for (index, multiplier) in ["0.5", "0.1"].iter().enumerate() {
        let account: Value = write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/accounts"),
        )
        .json(&json!({
            "group_id": group_id,
            "name": format!("账号{index}"),
            "base_url": "https://api.example.com",
            "keys": [{"api_key": "sk-x"}],
            "preferred_protocol": "openai_chat",
            "manual_multiplier": multiplier,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let response = bind_model_raw(&base, &client, &account["id"], "glm-4.6", "glm-4.6").await;
        assert_eq!(response.status(), 204, "{}", response.text().await.unwrap());
        account_ids.push(account["id"].as_str().unwrap().to_string());
    }

    // 停用那个便宜账号：它已经拿不到流量，也就不该再决定全组的参照系。
    let disabled = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{}", account_ids[1]),
    )
    .json(&json!({"enabled": false}))
    .send()
    .await
    .unwrap();
    assert_eq!(disabled.status(), 200, "{}", disabled.text().await.unwrap());

    let listed: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rows = listed["data"].as_array().unwrap();

    let live = rows
        .iter()
        .find(|row| row["account_id"] == account_ids[0].as_str())
        .expect("在用账号的目标行必须在列表里");
    let dead = rows
        .iter()
        .find(|row| row["account_id"] == account_ids[1].as_str())
        .expect("停用账号的目标行照常显示");

    // 在用的 0.5 是参照系里最便宜的，按上限 1.0 融合计算：
    // 0.5 × (1 - 0.5/1.0) + 0.5 × (0.5/0.5) = 0.75。
    // 若停用账号的 0.1 混进参照系，这里会被拉低到 0.5 × 0.5 + 0.5 × 0.2 = 0.35。
    assert_eq!(live["score"]["multiplier"], 0.75, "{live}");
    // 停用行（0.1）按同一个参照系算：0.5 × (1 - 0.1/1.0) + 0.5 × 1.0 = 0.95，
    // 但它在界面上占 0% 权重。
    assert_eq!(dead["score"]["multiplier"], 0.95, "{dead}");
}
/// 参照系只由**能参与调度**的目标定义，性能三维也不例外（§9.4）。
///
/// 现场形状：一个已经停用、但历史样本很快的账号，会把全部在用目标的首字与
/// 吞吐按"帧内最优"压到 0.05 量级——而调度器根本没把它算进候选。倍率分被拉低
/// 只是"分偏低"，性能分被拉低是直接乘在归一化比值上的，量级差一二十倍。
#[tokio::test]
async fn the_score_frame_ignores_targets_that_cannot_be_scheduled() {
    let (base, client, _dir, state) = spawn_with_state().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    // 三个账号接同一个模型、同层同倍率：倍率与可靠性对三方完全一样，差别只在
    // 速度。最快那个一会儿会被停用——它不能当参照系。
    let mut targets = Vec::new();
    let mut accounts = Vec::new();
    for (name, first_token_ms, output_tokens) in [
        ("快但停用", 100u64, 240u64),
        ("在用A", 2000, 80),
        ("在用B", 4000, 40),
    ] {
        let account: Value = write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/accounts"),
        )
        .json(&json!({
            "group_id": group_id,
            "name": format!("账号{name}"),
            "base_url": "https://api.example.com",
            "keys": [{"api_key": "sk-x"}],
            "preferred_protocol": "openai_chat",
            "manual_multiplier": "1",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let target: Value = bind_model(&base, &client, &account["id"], "glm-4.6", "glm-4.6").await;
        let target_id = target["id"].as_str().unwrap().to_string();
        prime_target(
            &state,
            &target_id,
            Protocol::OpenAiChat,
            true,
            30,
            first_token_ms,
            output_tokens,
            akhub::storage::now_unix(),
        );
        targets.push(target_id);
        accounts.push(account["id"].as_str().unwrap().to_string());
    }

    // 停用最快的那个账号：它已经拿不到流量，也就不该再定义参照系。
    let disabled = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{}", accounts[0]),
    )
    .json(&json!({"enabled": false}))
    .send()
    .await
    .unwrap();
    assert_eq!(disabled.status(), 200, "{}", disabled.text().await.unwrap());

    let listed: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rows = listed["data"].as_array().unwrap();
    let row = |id: &str| {
        rows.iter()
            .find(|row| row["id"].as_str() == Some(id))
            .unwrap_or_else(|| panic!("目标 {id} 必须出现在列表里"))
    };
    let live = row(&targets[1]);
    let slower = row(&targets[2]);

    // 在用最快的是 A（2000ms / 10 tok/s），参照系里就该是它：性能两项满分。
    // 停用那个 100ms / 100 tok/s 若混进参照系，这里会变成 0.05 / 0.1。
    // 三方倍率均为 1.0 且分组上限为 1.0：上限余量 0.0、同层比价 1.0 → 融合倍率分 0.5。
    assert_eq!(live["score"]["first_token"], 1.0, "{live}");
    assert_eq!(live["score"]["throughput"], 1.0, "{live}");
    assert_eq!(live["score"]["multiplier"], 0.5, "{live}");
    // 缓存命中率维没有样本（这里的样本不带 usage），按未上报中性分 0.5 计。
    assert_eq!(live["score"]["cache_hit"], 0.5, "{live}");
    // 贡献值也要下发：界面靠它算「这一维占总分百分之几」，缺了会显示 NaN。
    // 配置权重下缓存贡献为 0.5 × 20%。未激活时只对另外四项等权归一。
    assert_eq!(live["score"]["contribution"]["cache_hit"], 0.1, "{live}");
    assert_eq!(
        live["score"]["effective_contribution"]["cache_hit"], 0.0,
        "{live}"
    );
    assert_eq!(live["score"]["total"], 0.875, "{live}");
    // B 的比值必须相对**在用**的那一个算：2000/4000 与 40/80。
    assert_eq!(slower["score"]["first_token"], 0.5, "{slower}");
    assert_eq!(slower["score"]["throughput"], 0.5, "{slower}");
    // 停用行照常给一个参考分（重新启用大概什么水平），只是不参与参照系。
    let dead = row(&targets[0]);
    assert_eq!(dead["score"]["multiplier"], 0.5, "{dead}");
}

/// 配置版本乐观锁（§7.4）：带上对不上的版本写 → 409，带上当前版本 → 成功，
/// 每次响应都回带最新版本，不带头部时保持兼容。
#[tokio::test]
async fn writes_carry_config_version_and_conflict_is_reported() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    // 读一次拿到当前版本（响应头里就有）。客户端开了 cookie_store，
    // 会话 Cookie 会自动带上，不需要手动传。
    let listed = client
        .get(format!("{base}/admin/api/groups"))
        .send()
        .await
        .unwrap();
    let header = listed
        .headers()
        .get("x-akhub-config-version")
        .expect("响应必须回带配置版本")
        .to_str()
        .unwrap()
        .to_string();
    let version: u64 = header.parse().unwrap();

    let create = |expected: Option<u64>, name: &str| {
        let mut builder = write_raw(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/groups"),
        );
        if let Some(value) = expected {
            builder = builder.header("x-akhub-config-version", value.to_string());
        }
        builder.json(&json!({"name": name, "multiplier_limit": "1"}))
    };

    // 带一个对不上的版本号：必须 409，且错误里点明是版本冲突。
    // 刻意用 version + 1000 而不是 version - 1：版本号可能本来就是 0/1，
    // 减一之后容易撞上当前值，那条用例就白测了。
    let stale = create(Some(version + 1000), "不该写进去")
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), 409, "对不上的版本必须被拒绝");
    let body: Value = stale.json().await.unwrap();
    let message = body["error"].as_str().unwrap();
    assert!(
        message.contains("config_conflict"),
        "错误里要能认出是版本冲突：{message}"
    );

    // 被拒绝的写入不能真的落库。
    let groups: Value = client
        .get(format!("{base}/admin/api/groups"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        groups["data"].as_array().unwrap().is_empty(),
        "冲突的写入不该产生分组：{groups}"
    );

    // 带当前版本：成功，并且响应头里的版本已经前进。
    let ok = create(Some(version), "主力").send().await.unwrap();
    assert_eq!(ok.status(), 201, "当前版本应当允许写入");
    let after: u64 = ok
        .headers()
        .get("x-akhub-config-version")
        .expect("写响应也要回带版本")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        after > version,
        "写成功后版本号必须前进：{version} → {after}"
    );

    // 不带版本头：拒绝。没有头不再等于"跳过检查"——那会让漏带头的客户端
    // 静默覆盖别人的修改。脚本要无条件写入就显式带 `*`。
    let no_header = write_raw(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "脚本建的", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap();
    assert_eq!(no_header.status(), 400, "写操作必须带版本头");
    let wildcard = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "脚本建的", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap();
    assert_eq!(wildcard.status(), 201, "显式的 * 表示无条件写入");

    // 版本号不是数字时明确报错，而不是当成"没带"。
    let malformed = write_raw(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .header("x-akhub-config-version", "不是数字")
    .json(&json!({"name": "坏的", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap();
    assert_eq!(malformed.status(), 400, "非法版本号要明确拒绝");
}

/// 空库首启时版本必须是 1，不能是 0。
///
/// 客户端把 0 当作"还没读到过版本"，因而**不带**乐观锁头（§7.4 的兼容模式）。
/// 若首启停在 0，管理员在第一次配置变更之前保存时，锁是静默关闭的——
/// 这正是复审时发现并修掉的一个回归。
#[tokio::test]
async fn a_fresh_install_starts_at_version_one_not_zero() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let version: u64 = client
        .get(format!("{base}/admin/api/groups"))
        .send()
        .await
        .unwrap()
        .headers()
        .get("x-akhub-config-version")
        .expect("响应必须回带配置版本")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        version, 1,
        "空库首启的版本必须是 1：0 会让客户端认为「还没读到过」而关掉乐观锁"
    );
}

/// 版本冲突后必须重新加载才能再写：同一份陈旧版本重试仍然 409（§7.4）。
///
/// 这条钉住的是"提示重新加载"到底有没有约束力——如果冲突响应把新版本号
/// 回带并被客户端采纳，用户再点一次保存就会成功并覆盖别人的修改。
#[tokio::test]
async fn a_stale_version_keeps_failing_until_a_read_refreshes_it() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let current: u64 = client
        .get(format!("{base}/admin/api/groups"))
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
    let stale = current + 1000;

    let attempt = |version: u64, name: &str| {
        write_raw(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/groups"),
        )
        .header("x-akhub-config-version", version.to_string())
        .json(&json!({"name": name, "multiplier_limit": "1"}))
    };

    // 连续两次用同一个陈旧版本：都必须是 409。
    for round in 0..2 {
        let response = attempt(stale, "覆盖尝试").send().await.unwrap();
        assert_eq!(response.status(), 409, "第 {round} 次重试也应当被拒绝");
    }

    // 冲突响应里仍然带着当前版本（客户端可以据此提示用户），只是客户端
    // 不该采纳它去写。
    let conflict = attempt(stale, "再看一次").send().await.unwrap();
    let advertised: u64 = conflict
        .headers()
        .get("x-akhub-config-version")
        .expect("冲突响应也要说明当前版本")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(advertised, current);

    // 重新读一次拿到最新版本，再用它写就成功——这就是"重新加载后保存"。
    let refreshed: u64 = client
        .get(format!("{base}/admin/api/groups"))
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
    let ok = attempt(refreshed, "重新加载后写入").send().await.unwrap();
    assert_eq!(ok.status(), 201, "用最新版本应当写入成功");
}

/// 账号健康摘要（§6.9）：正常、无目标、停用三种情况都要有明确状态与原因。
#[tokio::test]
async fn accounts_report_a_health_summary() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();
    let account: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "账号A",
        "base_url": "https://api.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let account_id = account["id"].as_str().unwrap().to_string();

    // 还没有目标：状态正常但原因要说清"没有目标"。
    assert_eq!(account["health"]["status"], "active", "{account}");
    assert_eq!(account["health"]["target_total"], 0, "{account}");
    assert!(
        account["health"]["reason"]
            .as_str()
            .unwrap()
            .contains("没有任何调度目标"),
        "{account}"
    );

    // 加一个目标后：正常，没有原因，目标计数为 1。
    bind_model_raw(&base, &client, &account_id, "glm-4.6", "glm-4.6").await;

    let listed: Value = client
        .get(format!("{base}/admin/api/accounts"))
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
        .find(|a| a["id"] == account_id.as_str())
        .unwrap();
    assert_eq!(row["health"]["status"], "active", "{row}");
    assert_eq!(row["health"]["target_total"], 1, "{row}");
    assert_eq!(row["health"]["targets"]["active"], 1, "{row}");
    assert!(row["health"]["reason"].is_null(), "{row}");

    // 停用账号：状态与原因都要立刻反映出来。
    let disabled: Value = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{account_id}"),
    )
    .json(&json!({"enabled": false}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(disabled["health"]["status"], "disabled", "{disabled}");
    assert!(
        disabled["health"]["reason"]
            .as_str()
            .unwrap()
            .contains("已停用"),
        "{disabled}"
    );
}

/// 分组告警（§6.3）：没有目标的分组要明说 "/v1/models 会返回空列表"。
#[tokio::test]
async fn groups_report_their_own_alerts() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;
    let group: Value = write(
        &client,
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
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    let listed: Value = client
        .get(format!("{base}/admin/api/groups"))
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
        .find(|g| g["id"] == group_id.as_str())
        .unwrap();
    let alerts = row["alerts"].as_array().unwrap();
    assert!(!alerts.is_empty(), "空分组必须有告警：{row}");
    assert!(
        alerts
            .iter()
            .any(|a| a["text"].as_str().unwrap().contains("/v1/models")),
        "要明说模型列表会为空：{row}"
    );
    assert!(
        alerts
            .iter()
            .all(|a| a["level"] == "warn" || a["level"] == "danger"),
        "{row}"
    );

    // 建好账号与目标之后，告警应当清空。
    let account: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "账号A",
        "base_url": "https://api.example.com",
        "keys": [{"api_key": "sk-x"}],
        "preferred_protocol": "openai_chat",
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    bind_model_raw(&base, &client, &account["id"], "glm-4.6", "glm-4.6").await;

    let listed: Value = client
        .get(format!("{base}/admin/api/groups"))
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
        .find(|g| g["id"] == group_id.as_str())
        .unwrap();
    assert!(
        row["alerts"].as_array().unwrap().is_empty(),
        "配好之后不该还有告警：{row}"
    );
}

/// 配置列表的分页契约（§7.4）：后台靠 offset 翻页把列表取全。
///
/// 前端 `requestAllPages` 用 `limit=<上限>&offset=<已取条数>` 一直翻到
/// `data.length >= total`。这条测试把服务端那一半钉死：`total` 永远是全量、
/// `offset` 真的跳过前面的行、`limit` 超上限时被夹住而不是报错。
///
/// 背景：调度视图曾经只拉第一页就在本地过滤，配置超过单次上限（200 条）之后
/// 出现"配置里明明有、界面却搜不到"的假结果，还提示用户"先筛选"——而筛选根本
/// 够不到没取回来的那些行。翻页取全是修复这件事的另一半。
#[tokio::test]
async fn configuration_lists_page_with_a_stable_total() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    for name in ["甲", "乙", "丙"] {
        let created = write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/groups"),
        )
        .json(&json!({"name": name, "multiplier_limit": "1"}))
        .send()
        .await
        .unwrap();
        assert_eq!(created.status(), 201);
    }

    let page = |query: &'static str| {
        let client = client.clone();
        let base = base.clone();
        async move {
            client
                .get(format!("{base}/admin/api/groups?{query}"))
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };

    // 第一页：2 条，但 total 是全量。
    let first = page("limit=2&offset=0").await;
    assert_eq!(first["total"], 3);
    assert_eq!(first["limit"], 2);
    assert_eq!(first["offset"], 0);
    let first_ids: Vec<String> = first["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(first_ids.len(), 2);

    // 第二页：接着 offset 取剩下的，两页合起来正好是全量且不重叠。
    let second = page("limit=2&offset=2").await;
    assert_eq!(second["total"], 3);
    let second_ids: Vec<String> = second["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(second_ids.len(), 1);
    assert!(!first_ids.contains(&second_ids[0]));

    // limit 超过上限被夹到 1000：不报错，也不放任无上限。
    let huge = page("limit=100000").await;
    assert_eq!(huge["limit"], 1000);
    assert_eq!(huge["data"].as_array().unwrap().len(), 3);

    // offset 超出总数：空页 + 仍然是全量 total，前端据此停下。
    let beyond = page("limit=2&offset=99").await;
    assert_eq!(beyond["total"], 3);
    assert!(beyond["data"].as_array().unwrap().is_empty());
}

/// 直接喂性能样本，把某个目标在指定维度上喂热（同 tests/routing_e2e.rs 的做法）。
///
/// 首字后的生成窗口固定为 1 秒，`output_tokens` 即持续输出速度。
#[allow(clippy::too_many_arguments)]
fn prime_target(
    state: &Arc<AppState>,
    target_id: &str,
    protocol: Protocol,
    streaming: bool,
    samples: usize,
    first_token_ms: u64,
    output_tokens: u64,
    at: i64,
) {
    for _ in 0..samples {
        state.runtime.perf.observe(
            target_id,
            Dimension {
                protocol,
                streaming,
            },
            &akhub::routing::score::Sample {
                kind: akhub::routing::score::SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(first_token_ms)),
                total: Duration::from_millis(first_token_ms) + Duration::from_secs(1),
                output_tokens: Some(output_tokens),
                cache_hit: None,
                sticky_kept: false,
            },
            at,
        );
    }
}

/// 调度视图的「首字 / 速度」必须逐目标取样本（§6.5）。
///
/// 现场形状：同一个逻辑模型下，跑得最多的那个账号决定了"模型维度"，其余账号
/// 只要请求落在别的维度上（换了入口协议、或只跑非流式），首字 / 速度就永远留白，
/// 看起来像这些账号没有数据。它们的样本一直都在，只是取错了维度。
#[tokio::test]
async fn target_ewma_columns_are_per_target_not_per_model() {
    let (base, client, _dir, state) = spawn_with_state().await;
    setup_admin(&base, &client).await;

    let group: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "主力", "multiplier_limit": "10"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let group_id = group["group"]["id"].as_str().unwrap().to_string();

    // 两个账号接同一个逻辑模型，同层同倍率——只有"请求落在哪个维度"不同。
    let mut targets = Vec::new();
    for name in ["A", "B"] {
        let account: Value = write(
            &client,
            reqwest::Method::POST,
            format!("{base}/admin/api/accounts"),
        )
        .json(&json!({
            "group_id": group_id,
            "name": format!("账号{name}"),
            "base_url": "https://api.example.com",
            "keys": [{"api_key": "sk-x"}],
            "preferred_protocol": "openai_chat",
            "manual_multiplier": "1",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let target: Value = bind_model(
            &base,
            &client,
            &account["id"],
            &format!("glm-4.6-{name}"),
            "glm-4.6",
        )
        .await;
        targets.push(target["id"].as_str().unwrap().to_string());
    }

    // A 只跑 OpenAI Chat 流式，样本最多 → 它就是整个模型的统一维度。
    // B 只跑 Anthropic Messages 流式：同样够热，但落在另一个维度上。
    let now = akhub::storage::now_unix();
    prime_target(
        &state,
        &targets[0],
        Protocol::OpenAiChat,
        true,
        30,
        900,
        40,
        now,
    );
    prime_target(
        &state,
        &targets[1],
        Protocol::AnthropicMessages,
        true,
        24,
        300,
        80,
        now,
    );

    let listed: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rows = listed["data"].as_array().unwrap();
    let row = |id: &str| {
        rows.iter()
            .find(|row| row["id"].as_str() == Some(id))
            .unwrap_or_else(|| panic!("目标 {id} 必须出现在列表里"))
    };
    let (a, b) = (row(&targets[0]), row(&targets[1]));

    // 两个账号都有样本，两行都必须显示出数字——这正是原先只显示一个账号的地方。
    // 首字后各生成一秒，持续速度与全程平均分开。
    assert_eq!(a["score"]["signals"]["protocol"], "openai_chat");
    assert_eq!(b["score"]["signals"]["protocol"], "openai_chat");
    assert_eq!(a["score"]["signals"]["streaming"], true);
    assert_eq!(a["score"]["signals"]["output_tps"], 40.0);
    assert_eq!(a["score"]["speed_warm"], true);
    assert!(a["score"]["effective_speed_samples"].as_f64().unwrap() >= 10.0);
    assert_eq!(b["score"]["signals"]["output_tps"], 80.0);
    assert_eq!(b["score"]["signals"]["cache_samples"], 0);
    assert!(b["score"]["signals"]["cache_hit_rate"].is_null());
    assert_eq!(a["first_token_ms"], 900.0, "{a}");
    assert!(
        (a["output_tps"].as_f64().unwrap() - 40.0).abs() < 1e-6,
        "{a}"
    );
    assert_eq!(
        b["first_token_ms"], 300.0,
        "另一个维度的账号也必须显示首字：{b}"
    );
    assert!(
        (b["output_tps"].as_f64().unwrap() - 80.0).abs() < 1e-6,
        "另一个维度的账号也必须显示持续输出速度：{b}"
    );

    // 数字来自哪一批请求要说清楚，否则没人知道它和评分是不是一个口径。
    assert_eq!(a["stats"]["protocol"], "openai_chat", "{a}");
    assert_eq!(a["stats"]["streaming"], true, "{a}");
    assert_eq!(a["stats"]["samples"], 30, "{a}");
    assert_eq!(a["stats"]["warm"], true, "{a}");
    assert_eq!(b["stats"]["protocol"], "anthropic_messages", "{b}");
    assert_eq!(b["stats"]["samples"], 24, "{b}");
    assert_eq!(b["stats"]["warm"], true, "{b}");

    // 评分仍统一走模型维度（跨行可比），所以 B 在评分口径里没有样本。
    // 这是有意的：归一化分数共用一套参照系，原始测量值各看各的。
    assert_eq!(a["score"]["samples"], 30, "{a}");
    assert_eq!(b["score"]["samples"], 0, "{b}");
}

#[tokio::test]
async fn admin_api_media_capabilities_accepts_gemini_veo() {
    let (base, client, _dir) = spawn().await;
    setup_admin(&base, &client).await;

    let group: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "media-grp", "multiplier_limit": "1"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let group_id = group["group"]["id"]
        .as_str()
        .or_else(|| group["id"].as_str())
        .expect("group id");

    let created: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": group_id,
        "name": "veo-acct",
        "base_url": "https://generativelanguage.googleapis.com",
        "preferred_protocol": "gemini",
        "media_capabilities": ["gemini_veo", "minimax_video"]
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let account_id = created["id"].as_str().unwrap();
    assert_eq!(
        created["media_capabilities"],
        json!(["minimax_video", "gemini_veo"])
    );

    // 清空账号级能力后，通过模型目录单独设置 gemini_veo 覆盖。
    let clear_resp = write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{account_id}"),
    )
    .json(&json!({"media_capabilities": null}))
    .send()
    .await
    .unwrap();
    assert_eq!(clear_resp.status(), reqwest::StatusCode::OK);
    let cleared: Value = clear_resp.json().await.unwrap();
    assert_eq!(cleared.get("media_capabilities"), Some(&Value::Null));

    bind_model(&base, &client, account_id, "veo-3-real", "veo-3").await;
    let applied: Value = write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts/{account_id}/models/apply"),
    )
    .json(&json!({
        "changes": [{
            "upstream_model": "veo-3-real",
            "media_capabilities": ["gemini_veo"]
        }]
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let models = applied.as_array().unwrap();
    assert_eq!(models[0]["media_capabilities"], json!(["gemini_veo"]));

    let targets: Value = client
        .get(format!("{base}/admin/api/targets"))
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
        .find(|item| item["account_id"] == account_id)
        .unwrap();
    assert_eq!(row["media_capabilities"], json!(["gemini_veo"]));
    assert_eq!(row["effective_media_capabilities"], json!(["gemini_veo"]));
}
