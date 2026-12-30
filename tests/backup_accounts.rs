//! 分组备用账号体系端到端验收测试。
//!
//! 覆盖：
//! 1. 被设为备用账号的号日常不参与调度（即便优先级更高、倍率更低）；
//! 2. 所有正常号全部不可用（报错/冷却/停用）时自动切换到备用账号；
//! 3. 正常号恢复后立即切回正常号（包括打破备用号上的会话粘性），备用号继续保持待命；
//! 4. 备用账号有效倍率超过分组上限时依旧不允许调用；
//! 5. 管理端 API 增改查、跨分组独立性（`sync_same_name` 不联动 `is_backup`）、
//!    目标视图份额隔离、分组备用接管告警，以及便携备份导入导出持久化。

mod common;

use std::net::SocketAddr;
use std::sync::Arc;

use akhub::app::{AppState, Settings};
use akhub::domain::{MultiplierMode, Protocol};
use akhub::health::{Caller, Outcome};
use common::{Behavior, FakeUpstream, TargetSpec, spawn_akhub, wire_target};
use serde_json::{Value, json};

const CHAT: Protocol = Protocol::OpenAiChat;
const MODEL: &str = "glm-4.6";

fn chat_body(user: &str) -> Value {
    json!({
        "model": MODEL,
        "messages": [
            {"role": "system", "content": "you are a helpful assistant"},
            {"role": "user", "content": user},
        ],
    })
}

async fn send_session_chat(
    akhub: &common::Akhub,
    session_id: &str,
    user: &str,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .header("authorization", format!("Bearer {}", akhub.key))
        .header("x-session-id", session_id)
        .json(&chat_body(user))
        .send()
        .await
        .unwrap()
}

fn hits(upstream: &FakeUpstream) -> usize {
    upstream.seen.lock().unwrap().len()
}

fn admin_write(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
) -> reqwest::RequestBuilder {
    client
        .request(method, url)
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
}

async fn spawn_admin() -> (String, reqwest::Client, Arc<AppState>, tempfile::TempDir) {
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
    let base = format!("http://{addr}");
    let setup = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/setup"),
    )
    .json(&json!({"username": "admin", "password": "correct horse battery"}))
    .send()
    .await
    .unwrap();
    assert_eq!(setup.status(), 200);
    (base, client, state, dir)
}

#[tokio::test]
async fn backup_stays_idle_during_normal_traffic_takes_over_on_outage_and_reverts_on_recovery() {
    let normal_up = FakeUpstream::spawn().await;
    let backup_up = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;

    // 备用账号故意配更高优先级（100 vs 0）与更低倍率（0.2 vs 0.8），
    // 验证正常号可用时备用号绝对不会抢流量。
    let normal = wire_target(
        &akhub,
        TargetSpec::new("normal", &normal_up.base_url, CHAT, MODEL, MODEL, 0)
            .multiplier(MultiplierMode::Manual, "0.8"),
    )
    .await;
    let backup = wire_target(
        &akhub,
        TargetSpec::new("backup", &backup_up.base_url, CHAT, MODEL, MODEL, 100)
            .multiplier(MultiplierMode::Manual, "0.2")
            .backup(),
    )
    .await;

    // 1. 正常阶段：连续 5 次请求全部命中正常号，备用号 0 次命中。
    for i in 0..5 {
        let resp = send_session_chat(&akhub, "sess-1", &format!("hello-{i}")).await;
        assert_eq!(resp.status(), 200);
    }
    assert_eq!(hits(&normal_up), 5, "正常号应承接全部日常流量");
    assert_eq!(hits(&backup_up), 0, "正常号可用时备用号绝不能被调用");

    // 2. 正常号突发 502 故障：当前请求即无缝切到备用号返回 200。
    normal_up.fallback(Behavior::Status(502, None));
    let failover = send_session_chat(&akhub, "sess-1", "during-first-failure").await;
    assert_eq!(failover.status(), 200);
    assert_eq!(hits(&backup_up), 1, "正常号故障时应切换到备用号");

    // 3. 补足剩余连续故障使正常号进入冷却后，请求直接命中备用号（不再白打冷却中的正常号），
    //    且会话粘性落在备用号上。
    while let Ok(adm) = akhub.state.runtime.health.try_admit(
        Caller {
            account_id: &normal.account_id,
            key_id: None,
            target_id: &normal.target_id,
        },
        akhub::health::AdmissionLimits::default(),
        0,
    ) {
        adm.settle(Outcome::Fault, None);
    }
    let normal_hits_before_cooling = hits(&normal_up);
    for i in 0..3 {
        let resp = send_session_chat(&akhub, "sess-1", &format!("on-backup-{i}")).await;
        assert_eq!(resp.status(), 200);
    }
    assert_eq!(
        hits(&normal_up),
        normal_hits_before_cooling,
        "正常号冷却期间不应继续被打"
    );
    assert_eq!(hits(&backup_up), 4, "正常号全部不可用时应持续由备用号接管");
    let bindings_on_backup = akhub.state.runtime.sticky.export();
    assert!(
        bindings_on_backup
            .iter()
            .any(|b| b.target_id == backup.target_id),
        "恢复前会话 sess-1 必须确实已粘性绑定到备用目标：{bindings_on_backup:?}"
    );

    // 4. 正常号恢复（上游返回 200 + 解除熔断）：即便带着同一会话粘性头，也立即切回正常号，
    //    随后备用号回到待命状态不再接收任何流量。
    normal_up.fallback(Behavior::Ok);
    akhub
        .state
        .runtime
        .health
        .clear_target_faults(&normal.target_id);

    let backup_hits_at_recovery = hits(&backup_up);
    let normal_hits_at_recovery = hits(&normal_up);
    for i in 0..5 {
        let resp = send_session_chat(&akhub, "sess-1", &format!("after-recovery-{i}")).await;
        assert_eq!(resp.status(), 200);
        if i == 0 {
            akhub.state.recorder.flush().await;
            let records = akhub.state.store.list_request_records(30, 0).await.unwrap();
            assert!(
                records
                    .iter()
                    .any(|r| r.account_id.as_ref() == Some(&normal.account_id)
                        && !r.sticky_hit
                        && r.sticky_freshness.is_some()
                        && r.attempts == 1),
                "从备用恢复到主用的首次重选必须有已失效的绑定证据"
            );
        }
    }
    assert_eq!(
        hits(&normal_up),
        normal_hits_at_recovery + 5,
        "正常号恢复后必须立刻切回正常号"
    );
    assert_eq!(
        hits(&backup_up),
        backup_hits_at_recovery,
        "切回正常号后备用号必须继续保持备用待命状态"
    );
}

#[tokio::test]
async fn backup_account_exceeding_group_multiplier_limit_is_never_called() {
    let normal_up = FakeUpstream::spawn().await;
    let backup_up = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await; // 默认分组倍率上限 1.0

    let normal = wire_target(
        &akhub,
        TargetSpec::new("normal", &normal_up.base_url, CHAT, MODEL, MODEL, 0)
            .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("backup", &backup_up.base_url, CHAT, MODEL, MODEL, 100)
            .multiplier(MultiplierMode::Manual, "1.5")
            .backup(),
    )
    .await;

    // 1. 停用正常号，仅剩倍率 1.5（> 分组上限 1.0）的备用号：必须拒绝并报 multiplier_exceeded。
    let mut acc = akhub
        .state
        .store
        .account(&normal.account_id)
        .await
        .unwrap()
        .unwrap();
    acc.enabled = false;
    akhub.state.store.update_account(&acc, None).await.unwrap();
    akhub.state.reload_config().await.unwrap();

    let denied = send_session_chat(&akhub, "sess-mult", "hi").await;
    assert_eq!(denied.status(), 403);
    let body: Value = denied.json().await.unwrap();
    assert_eq!(body["error"]["code"], "multiplier_exceeded");
    assert_eq!(hits(&backup_up), 0, "倍率超限的备用号绝不能被调用");

    // 2. 即使正常号启用但上游持续 502，也不会落到倍率超限的备用号。
    acc.enabled = true;
    akhub.state.store.update_account(&acc, None).await.unwrap();
    akhub.state.reload_config().await.unwrap();
    normal_up.fallback(Behavior::Status(502, None));

    let failed = send_session_chat(&akhub, "sess-mult", "hi-again").await;
    assert_ne!(failed.status(), 200);
    assert_eq!(hits(&backup_up), 0, "故障切换同样不能越过备用号的倍率红线");

    // 3. 把分组倍率上限提到 2.0 后，备用号才被允许接管。
    let mut group = akhub
        .state
        .store
        .list_groups()
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.id == akhub.group_id)
        .unwrap();
    group.multiplier_limit = akhub::domain::Multiplier::parse("2.0").unwrap();
    let mut tx = akhub.state.store.begin_config().await.unwrap();
    tx.update_group(&group).await.unwrap();
    tx.commit().await.unwrap();
    akhub.state.reload_config().await.unwrap();

    let allowed = send_session_chat(&akhub, "sess-mult", "now-allowed").await;
    assert_eq!(allowed.status(), 200);
    assert_eq!(hits(&backup_up), 1, "倍率落回分组上限内后备用号可正常接管");
}

#[tokio::test]
async fn admin_api_backup_flags_per_group_independence_alerts_and_backup_restore() {
    let (base, client, state, _dir) = spawn_admin().await;

    // 创建两个分组。
    let g1: Value = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "主分组", "multiplier_limit": "2"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let g1_id = g1["group"]["id"].as_str().unwrap().to_string();

    let g2: Value = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/groups"),
    )
    .json(&json!({"name": "副分组", "multiplier_limit": "2"}))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let g2_id = g2["group"]["id"].as_str().unwrap().to_string();

    // 在 g1 建正常号 normal-1 和备用号 shared-acc；在 g2 建同名正常号 shared-acc。
    let normal1: Value = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": g1_id,
        "name": "normal-1",
        "base_url": "https://normal.example.com",
        "preferred_protocol": "openai_chat",
        "manual_multiplier": "1.0",
        "keys": [{"api_key": "sk-normal-1"}],
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(normal1["is_backup"], false);
    let normal1_id = normal1["id"].as_str().unwrap().to_string();

    let shared_g1: Value = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": g1_id,
        "name": "shared-acc",
        "base_url": "https://backup.example.com",
        "preferred_protocol": "openai_chat",
        "manual_multiplier": "0.5",
        "is_backup": false,
        "keys": [{"api_key": "sk-shared-1"}],
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(shared_g1["is_backup"], false);
    let shared_g1_id = shared_g1["id"].as_str().unwrap().to_string();

    let shared_g2: Value = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": g2_id,
        "name": "shared-acc",
        "base_url": "https://backup.example.com",
        "preferred_protocol": "openai_chat",
        "manual_multiplier": "0.5",
        "is_backup": false,
        "keys": [{"api_key": "sk-shared-2"}],
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(shared_g2["is_backup"], false);
    let shared_g2_id = shared_g2["id"].as_str().unwrap().to_string();

    // 勾选 sync_same_name 将 g1 的 shared-acc 从正常(false)切换为备用(true)：
    // URL 同步过去，源账号角色持久化为 true，且 g2 的 is_backup 保持独立（false）。
    let patched: Value = admin_write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{shared_g1_id}"),
    )
    .json(&json!({
        "base_url": "https://backup-v2.example.com",
        "is_backup": true,
        "sync_same_name": true,
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(patched["is_backup"], true);

    let g1_after: Value = client
        .get(format!("{base}/admin/api/accounts/{shared_g1_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g1_after["is_backup"], true, "PATCH 切换备用角色必须持久化");

    let g2_after: Value = client
        .get(format!("{base}/admin/api/accounts/{shared_g2_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g2_after["base_url"], "https://backup-v2.example.com");
    assert_eq!(
        g2_after["is_backup"], false,
        "每个分组的备用账号角色必须独立，不被同名同步覆盖"
    );

    // 给 g1 两个账号挂上同一模型，检查 targets 接口的 is_backup、share 隔离及分组接管告警。
    for acc_id in [&normal1_id, &shared_g1_id] {
        state
            .store
            .upsert_account_model(
                acc_id,
                &akhub::storage::store::AccountModelRow {
                    upstream_model: MODEL.into(),
                    public_name: MODEL.into(),
                    selected: true,
                    excluded: false,
                    missing: false,
                    upstream_call_price: None,
                    manual_call_price: None,
                    manual_token_prices: Default::default(),
                    media_capabilities: None,
                    upstream_price: akhub::multiplier::probe::ModelPriceQuote::default(),
                    discovered_at: 1,
                },
            )
            .await
            .unwrap();
        let acc = state.store.account(acc_id).await.unwrap().unwrap();
        akhub::discovery::reconcile_account(&state, &acc, false)
            .await
            .unwrap();
    }
    state.reload_config().await.unwrap();

    let targets_page: Value = client
        .get(format!("{base}/admin/api/targets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let targets = targets_page["data"].as_array().unwrap();
    let normal_tgt = targets
        .iter()
        .find(|t| t["account_id"] == normal1_id)
        .unwrap();
    let backup_tgt = targets
        .iter()
        .find(|t| t["account_id"] == shared_g1_id)
        .unwrap();
    assert_eq!(normal_tgt["is_backup"], false);
    assert_eq!(backup_tgt["is_backup"], true);
    assert_eq!(
        normal_tgt["share"].as_f64().unwrap(),
        1.0,
        "备用账号不应瓜分正常层的份额"
    );

    // 停用正常号 normal-1 后，分组告警应明确提示已切换至备用账号接管。
    let disable_resp = admin_write(
        &client,
        reqwest::Method::PATCH,
        format!("{base}/admin/api/accounts/{normal1_id}"),
    )
    .json(&json!({"enabled": false}))
    .send()
    .await
    .unwrap();
    assert_eq!(disable_resp.status(), 200);

    let g1_view: Value = client
        .get(format!("{base}/admin/api/groups/{g1_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let alerts = g1_view["alerts"].as_array().unwrap();
    assert!(
        alerts.iter().any(|a| {
            a["level"] == "warn"
                && a["text"]
                    .as_str()
                    .is_some_and(|t| t.contains("已切换至备用账号接管"))
        }),
        "正常目标全不可用且备用可用时应提示备用接管：{alerts:?}"
    );

    // 同组内另一模型（gpt-other）仍有正常号可用时，不能掩盖 gpt-5 的备用接管告警。
    let normal2: Value = admin_write(
        &client,
        reqwest::Method::POST,
        format!("{base}/admin/api/accounts"),
    )
    .json(&json!({
        "group_id": g1_id,
        "name": "normal-2",
        "base_url": "https://normal-2.example.com",
        "preferred_protocol": "openai_chat",
        "manual_multiplier": "1.0",
        "keys": [{"api_key": "sk-normal-2"}],
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let normal2_id = normal2["id"].as_str().unwrap().to_string();
    state
        .store
        .upsert_account_model(
            &normal2_id,
            &akhub::storage::store::AccountModelRow {
                upstream_model: "gpt-other".into(),
                public_name: "gpt-other".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities: None,
                upstream_price: akhub::multiplier::probe::ModelPriceQuote::default(),
                discovered_at: 1,
            },
        )
        .await
        .unwrap();
    let normal2_acc = state.store.account(&normal2_id).await.unwrap().unwrap();
    akhub::discovery::reconcile_account(&state, &normal2_acc, false)
        .await
        .unwrap();
    state.reload_config().await.unwrap();

    let g1_partial_view: Value = client
        .get(format!("{base}/admin/api/groups/{g1_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let partial_alerts = g1_partial_view["alerts"].as_array().unwrap();
    assert!(
        partial_alerts.iter().any(|a| {
            a["level"] == "warn"
                && a["text"]
                    .as_str()
                    .is_some_and(|t| t.contains(MODEL) && t.contains("已切换至备用账号接管"))
        }),
        "同组其他模型仍有正常号可用时，单模型备用接管仍应展示：{partial_alerts:?}"
    );

    // 便携备份导出再导入新实例，验证 is_backup 字段完整保留。
    let bytes = akhub::security::backup::export_backup(&state.store, &state.cipher, "backup-pw")
        .await
        .unwrap();
    let restored_dir = tempfile::tempdir().unwrap();
    let restored = AppState::bootstrap(restored_dir.path(), Settings::default())
        .await
        .unwrap();
    let data = akhub::security::backup::decrypt_backup(&bytes, "backup-pw").unwrap();
    restored
        .store
        .import_backup(&data, &restored.cipher)
        .await
        .unwrap();
    let restored_backup = restored
        .store
        .account(&shared_g1_id)
        .await
        .unwrap()
        .unwrap();
    let restored_normal = restored
        .store
        .account(&shared_g2_id)
        .await
        .unwrap()
        .unwrap();
    assert!(restored_backup.is_backup, "恢复后备用标记必须保持为 true");
    assert!(!restored_normal.is_backup, "恢复后正常标记必须保持为 false");
}
