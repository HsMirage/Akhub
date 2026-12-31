//! 回归验证：
//! 1. 因各种原因停用/硬停的账号，其模型与独占别名不再出现在下游 `/v1/models` 与 `/v1beta/models`；
//!    瞬时冷却目标仍保留在列表中；恢复后立即重新暴露。
//! 2. 批量同步模型（`POST /admin/api/accounts/sync-models`）与后台即时唤醒（启用自动同步、换 Key、
//!    缩短刷新/同步间隔）能够及时更新上游模型与倍率。

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use akhub::domain::{Limits, Protocol};
use akhub::health::{Caller, Outcome};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use common::{Akhub, FakeUpstream, spawn_akhub_with};
use serde_json::{Value, json};

async fn spawn_admin() -> (Akhub, reqwest::Client) {
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), |_| {}).await;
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

async fn create_account(
    akhub: &Akhub,
    client: &reqwest::Client,
    base_url: &str,
    name: &str,
    extra: Value,
) -> String {
    let mut payload = json!({
        "group_id": akhub.group_id,
        "name": name,
        "base_url": base_url,
        "keys": [{"api_key": format!("sk-{name}")}],
        "preferred_protocol": Protocol::OpenAiChat.as_str(),
        "allow_private_network": true,
    });
    if let (Some(dst), Some(src)) = (payload.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    let response = client
        .post(format!("{}/admin/api/accounts", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&payload)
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

async fn patch_account(akhub: &Akhub, client: &reqwest::Client, account_id: &str, patch: Value) {
    let response = client
        .patch(format!(
            "{}/admin/api/accounts/{account_id}",
            akhub.base_url
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .json(&patch)
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        200,
        "更新账号失败：{}",
        response.text().await.unwrap()
    );
}

async fn list_openai_models(akhub: &Akhub) -> Vec<String> {
    let body: Value = reqwest::Client::new()
        .get(format!("{}/v1/models", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap().to_string())
        .collect()
}

async fn list_gemini_models(akhub: &Akhub) -> Vec<String> {
    let body: Value = reqwest::Client::new()
        .get(format!("{}/v1beta/models", akhub.base_url))
        .header("x-goog-api-key", &akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            entry["name"]
                .as_str()
                .unwrap()
                .trim_start_matches("models/")
                .to_string()
        })
        .collect()
}

#[tokio::test]
async fn model_list_never_transfers_an_alias_when_its_owner_loses_access() {
    let (hub, client) = spawn_admin().await;
    let up = FakeUpstream::spawn().await;
    for (name, model) in [("a", "z-name"), ("b", "a-name")] {
        common::wire_target(
            &hub,
            common::TargetSpec::new(
                name,
                &up.base_url,
                Protocol::OpenAiChat,
                model,
                "shared-raw",
                50,
            ),
        )
        .await;
    }
    let cfg = hub.state.config.current();
    let group = cfg.group_by_id(&hub.group_id).unwrap();
    let owner = group.find_model("shared-raw").unwrap();
    let listing = akhub::gateway::models::listable_model_names_by_model(&hub.state, group);
    assert!(listing[&owner.model.name].contains(&"shared-raw".to_string()));
    let target = &owner.targets[0];
    let keys = hub.state.runtime.credentials.current();
    let key = &keys.keys_of(&target.account.id)[0];
    for _ in 0..2 {
        hub.state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &target.account.id,
                    key_id: Some(&key.credential_digest),
                    target_id: &target.target.id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::KeyInvalid, None);
    }
    let names = list_openai_models(&hub).await;
    assert_eq!(names.len(), 1);
    assert!(!names.iter().any(|s| s == "shared-raw"));
    assert_eq!(names, list_gemini_models(&hub).await);
    let actual = client
        .get(format!("{}/admin/api/logical-models", hub.base_url))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let models = actual["data"].as_array().unwrap();
    assert_eq!(models.len(), 2);
    for model in models {
        assert_eq!(model["aliases"], json!([]));
        assert_eq!(model["listed"], model["name"] == names[0]);
    }
    assert_eq!(up.requests(), 0);
}

#[tokio::test]
async fn stopped_accounts_hide_models_and_aliases_from_downstream_lists() {
    let (akhub, client) = spawn_admin().await;
    let upstream_a = FakeUpstream::spawn().await;
    let upstream_b = FakeUpstream::spawn().await;
    upstream_a.set_models(Some(json!({
        "data": [{"id": "only-a"}, {"id": "shared-a-raw"}]
    })));
    upstream_b.set_models(Some(json!({
        "data": [{"id": "only-b"}, {"id": "shared-b-raw"}]
    })));

    let acc_a = create_account(&akhub, &client, &upstream_a.base_url, "acc-a", json!({})).await;
    let acc_b = create_account(&akhub, &client, &upstream_b.base_url, "acc-b", json!({})).await;

    for (acc, raw) in [(&acc_a, "shared-a-raw"), (&acc_b, "shared-b-raw")] {
        let r = client
            .post(format!(
                "{}/admin/api/accounts/{acc}/models/refresh",
                akhub.base_url
            ))
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", "*")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let only = if acc == &acc_a { "only-a" } else { "only-b" };
        let a = client
            .post(format!(
                "{}/admin/api/accounts/{acc}/models/apply",
                akhub.base_url
            ))
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", "*")
            .json(&json!({
                "changes": [
                    {"upstream_model": only, "selected": true},
                    {"upstream_model": raw, "selected": true, "alias": "shared"}
                ]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(a.status(), 200);
    }

    assert_eq!(
        list_openai_models(&akhub).await,
        vec!["only-a", "only-b", "shared", "shared-a-raw", "shared-b-raw"]
    );

    // 1) 管理员手动停用 acc-a：only-a 与 acc-a 的别名 shared-a-raw 立即消失，shared 仍由 acc-b 支撑。
    patch_account(&akhub, &client, &acc_a, json!({"enabled": false})).await;
    assert_eq!(
        list_openai_models(&akhub).await,
        vec!["only-b", "shared", "shared-b-raw"]
    );
    assert_eq!(
        list_gemini_models(&akhub).await,
        vec!["only-b", "shared", "shared-b-raw"]
    );
    let get_disabled = reqwest::Client::new()
        .get(format!("{}/v1/models/only-a", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(get_disabled.status(), 404, "停用账号独占模型单查应返回 404");

    // 重新启用 acc-a：立即恢复可见。
    patch_account(&akhub, &client, &acc_a, json!({"enabled": true})).await;
    assert_eq!(
        list_openai_models(&akhub).await,
        vec!["only-a", "only-b", "shared", "shared-a-raw", "shared-b-raw"]
    );

    // 2) 倍率超过分组上限（分组默认上限 1.0，改为 1.5）：only-a 与 shared-a-raw 立即隐藏。
    patch_account(&akhub, &client, &acc_a, json!({"manual_multiplier": "1.5"})).await;
    assert_eq!(
        list_openai_models(&akhub).await,
        vec!["only-b", "shared", "shared-b-raw"]
    );
    // 调回上限内后立刻恢复。
    patch_account(&akhub, &client, &acc_a, json!({"manual_multiplier": "1.0"})).await;
    assert!(
        list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string())
    );

    // 3) 账号移除全部启用 Key（no_key）：立即隐藏；恢复 Key 后立即恢复。
    patch_account(&akhub, &client, &acc_a, json!({"keys": []})).await;
    assert!(
        !list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string())
    );
    patch_account(
        &akhub,
        &client,
        &acc_a,
        json!({"keys": [{"api_key": "sk-acc-a-new"}]}),
    )
    .await;
    assert!(
        list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string())
    );

    // 4) Key 连续两次判定失效硬停（key_invalid）与额度耗尽硬停（quota_exhausted）：立即隐藏；清除后恢复。
    let (target_id, key_digest) = {
        let cfg = akhub.state.config.current();
        let group = cfg.group_by_id(&akhub.group_id).unwrap();
        let tid = group.models["only-a"].targets[0].target.id.clone();
        let cred = akhub.state.runtime.credentials.current();
        let digest = cred.keys_of(&acc_a)[0].credential_digest.clone();
        (tid, digest)
    };
    let caller = Caller {
        account_id: &acc_a,
        key_id: Some(&key_digest),
        target_id: &target_id,
    };
    let settle_outcome = |outcome: Outcome| {
        akhub
            .state
            .runtime
            .health
            .try_admit(caller, Limits::default(), 0)
            .unwrap()
            .settle(outcome, None);
    };
    settle_outcome(Outcome::KeyInvalid);
    settle_outcome(Outcome::KeyInvalid);
    assert!(
        !list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string()),
        "全部启用 Key 失效硬停时模型不应出现在下游列表中"
    );
    akhub.state.runtime.health.clear_account_faults(&acc_a);
    assert!(
        list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string())
    );

    settle_outcome(Outcome::QuotaExhausted {
        retry_after: Some(Duration::from_secs(600)),
    });
    assert!(
        !list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string()),
        "额度耗尽硬停时模型不应出现在下游列表中"
    );
    akhub.state.runtime.health.clear_account_faults(&acc_a);
    assert!(
        list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string())
    );

    // 5) 瞬时故障冷却（cooldown）：保留在列表中，防止下游因短暂抖动缓存缺模型列表（§7.3）。
    for _ in 0..5 {
        settle_outcome(Outcome::Fault);
    }
    assert!(
        list_openai_models(&akhub)
            .await
            .contains(&"only-a".to_string()),
        "瞬时冷却不应把模型从下游列表中移除"
    );
}

#[tokio::test]
async fn batch_sync_models_and_auto_wake_update_models_and_multipliers_promptly() {
    let (akhub, client) = spawn_admin().await;
    // 启动后台任务，验证编辑/改密/开托管能立刻唤醒而不是等待 30 分钟或 10 秒 tick。
    akhub::app::tasks::spawn(&akhub.state);

    let billing_mult = Arc::new(Mutex::new("0.5".to_string()));
    let model_list = Arc::new(Mutex::new(vec!["model-v1".to_string()]));
    let expected_key = Arc::new(Mutex::new("sk-valid".to_string()));

    let bm = Arc::clone(&billing_mult);
    let ml = Arc::clone(&model_list);
    let ek = Arc::clone(&expected_key);
    let app = Router::new()
        .route(
            "/v1/sub2api/billing",
            get({
                let bm = Arc::clone(&bm);
                let ek = Arc::clone(&ek);
                move |headers: axum::http::HeaderMap| {
                    let bm = Arc::clone(&bm);
                    let ek = Arc::clone(&ek);
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default();
                        let want = format!("Bearer {}", ek.lock().unwrap());
                        if auth != want {
                            return (StatusCode::UNAUTHORIZED, Json(json!({"error": "bad key"})));
                        }
                        let rate = bm.lock().unwrap().clone();
                        (
                            StatusCode::OK,
                            Json(json!({
                                "object": "sub2api.key_billing",
                                "schema_version": 1,
                                "billing_scope": "token",
                                "effective_rate_multiplier": rate,
                                "observed_at": "2026-12-12T00:00:00Z"
                            })),
                        )
                    }
                }
            }),
        )
        .route(
            "/v1/models",
            get({
                let ml = Arc::clone(&ml);
                let ek = Arc::clone(&ek);
                move |headers: axum::http::HeaderMap| {
                    let ml = Arc::clone(&ml);
                    let ek = Arc::clone(&ek);
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default();
                        let want = format!("Bearer {}", ek.lock().unwrap());
                        if auth != want {
                            return (StatusCode::UNAUTHORIZED, Json(json!({"error": "bad key"})));
                        }
                        let data: Vec<Value> = ml
                            .lock()
                            .unwrap()
                            .iter()
                            .map(|id| json!({"id": id}))
                            .collect();
                        (
                            StatusCode::OK,
                            Json(json!({"object": "list", "data": data})),
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let upstream_url = format!("http://{addr}");

    // 先建一个带坏 Key 的自动倍率 + 自动同步账号，让它失败并进入退避。
    let acc_id = create_account(
        &akhub,
        &client,
        &upstream_url,
        "sub2-auto",
        json!({
            "keys": [{"api_key": "sk-wrong"}],
            "multiplier_mode": "sub2api",
            "manual_multiplier": "0.9",
            "auto_sync": true
        }),
    )
    .await;

    // 稍等片刻让首次失败发生，再把 Key 换成正确的：应立即唤醒倍率刷新与模型同步（远快于 30 分钟退避）。
    tokio::time::sleep(Duration::from_millis(200)).await;
    patch_account(
        &akhub,
        &client,
        &acc_id,
        json!({"keys": [{"api_key": "sk-valid"}]}),
    )
    .await;

    let synced_ok = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let models = list_openai_models(&akhub).await;
            let mult = akhub.state.runtime.multipliers.view();
            let entry = mult.get(&acc_id);
            if models.contains(&"model-v1".to_string())
                && entry.is_some_and(|e| e.stale_since.is_none() && e.upstream.to_string() == "0.5")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        synced_ok.is_ok(),
        "更换有效 Key 后应在数秒内同时完成倍率刷新与模型自动同步"
    );

    // 上游新增 model-v2、下架 model-v1，同时倍率变为 0.7：验证批量同步模型与批量刷新倍率接口。
    *model_list.lock().unwrap() = vec!["model-v2".to_string()];
    *billing_mult.lock().unwrap() = "0.7".to_string();

    let sync_res = client
        .post(format!("{}/admin/api/accounts/sync-models", akhub.base_url))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(sync_res.status(), 200);
    let sync_body: Value = sync_res.json().await.unwrap();
    assert_eq!(sync_body["total"], 1);
    assert_eq!(sync_body["synced"], 1);
    assert_eq!(sync_body["failed"], 0);
    assert_eq!(list_openai_models(&akhub).await, vec!["model-v2"]);

    let mult_res = client
        .post(format!(
            "{}/admin/api/accounts/refresh-multipliers",
            akhub.base_url
        ))
        .header("x-akhub-csrf", "1")
        .header("x-akhub-config-version", "*")
        .send()
        .await
        .unwrap();
    assert_eq!(mult_res.status(), 200);
    let mult_body: Value = mult_res.json().await.unwrap();
    assert_eq!(mult_body["refreshed"], 1);
    assert_eq!(mult_body["results"][0]["effective_multiplier"], "0.7");

    srv.abort();
}

#[tokio::test]
async fn delayed_catalog_cannot_overwrite_a_rotated_credential() {
    let (akhub, client) = spawn_admin().await;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let router = Router::new().route(
        "/v1/models",
        get({
            let started = started.clone();
            let release = release.clone();
            move || {
                let started = started.clone();
                let release = release.clone();
                async move {
                    started.notify_one();
                    release.notified().await;
                    Json(json!({"data":[{"id":"old-only"}]}))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let id = create_account(&akhub, &client, &base, "rotation", json!({})).await;
    let store = &akhub.state.store;
    let account = store.account(&id).await.unwrap().unwrap();
    let key = store.list_account_key_rows(&id).await.unwrap().remove(0);
    let state = akhub.state.clone();
    let sync = tokio::spawn(async move { akhub::discovery::sync_managed(&state, &account).await });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    patch_account(
        &akhub,
        &client,
        &id,
        json!({"keys":[{"id":key.id,"api_key":"new-credential"}]}),
    )
    .await;
    release.notify_one();
    let error = sync.await.unwrap().unwrap_err();
    assert!(format!("{error:#}").contains("丢弃旧目录"), "{error:#}");
    assert!(store.list_account_models(&id).await.unwrap().is_empty());
    assert!(
        store
            .account(&id)
            .await
            .unwrap()
            .unwrap()
            .model_synced_at
            .is_none()
    );
    server.abort();
}

#[tokio::test]
async fn single_and_bulk_sync_serialize_catalog_fetches_per_origin_and_recheck_the_source() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (hub, client) = spawn_admin().await;
    let visits = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let app = Router::new().route(
        "/v1/models",
        get({
            let visits = visits.clone();
            let entered = entered.clone();
            let release = release.clone();
            move || {
                let count = visits.fetch_add(1, Ordering::SeqCst);
                let release = release.clone();
                entered.notify_one();
                async move {
                    if count == 0 {
                        release.notified().await;
                    }
                    Json(json!({"data":[{"id":"same-site"}]}))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let first = create_account(&hub, &client, &origin, "managed", json!({"auto_sync":true})).await;
    let second = create_account(&hub, &client, &origin, "manual", json!({})).await;
    let other = FakeUpstream::spawn().await;
    other.set_models(Some(json!({"data":[{"id":"other-site"}]})));
    let outside = create_account(&hub, &client, &other.base_url, "other", json!({})).await;
    let run = |path: String| {
        let request = client
            .post(format!("{}/admin/api/accounts/{path}", hub.base_url))
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", "*");
        tokio::spawn(async move { request.send().await.unwrap() })
    };
    // 批量同步先占住同站点的许可，另一个站点不应被它阻塞。
    let batch = run("sync-models".into());
    tokio::time::timeout(Duration::from_secs(4), entered.notified())
        .await
        .unwrap();
    let manual = run(format!("{second}/models/refresh"));
    let separate = run(format!("{outside}/models/refresh"));
    let response = tokio::time::timeout(Duration::from_secs(4), separate)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(
        tokio::time::timeout(Duration::from_millis(150), entered.notified())
            .await
            .is_err(),
        "同站点的手动获取与批量同步发生重叠"
    );
    // 等待时切换了第二个账号的地址和凭据，不能把新凭据发往旧地址。
    patch_account(
        &hub,
        &client,
        &second,
        json!({"base_url":other.base_url,"keys":[{"api_key":"new-fixture"}]}),
    )
    .await;
    release.notify_one();
    let batch_response = tokio::time::timeout(Duration::from_secs(5), batch)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch_response.status(), 200);
    let manual_response = tokio::time::timeout(Duration::from_secs(5), manual)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(manual_response.status().as_u16(), 409 | 502));
    assert_eq!(visits.load(Ordering::SeqCst), 1);
    assert!(
        hub.state
            .store
            .account(&first)
            .await
            .unwrap()
            .unwrap()
            .model_synced_at
            .is_some()
    );
    assert!(
        hub.state
            .store
            .list_account_models(&second)
            .await
            .unwrap()
            .is_empty()
    );
    server.abort();
}

#[tokio::test]
async fn enabling_an_existing_key_retries_a_managed_catalog_without_waiting_for_backoff() {
    let (hub, client) = spawn_admin().await;
    let upstream = FakeUpstream::spawn().await;
    upstream.set_models(Some(json!({"data":[{"id":"available"}]})));
    let id = create_account(
        &hub,
        &client,
        &upstream.base_url,
        "recovery",
        json!({
            "auto_sync":true, "keys":[{"api_key":"assignment-fixture","enabled":false}]
        }),
    )
    .await;
    let read = || {
        client
            .get(format!("{}/admin/api/accounts/{id}", hub.base_url))
            .send()
    };
    let key = hub
        .state
        .store
        .list_account_key_rows(&id)
        .await
        .unwrap()
        .remove(0);
    akhub::app::tasks::spawn(&hub.state);
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let state: Value = read().await.unwrap().json().await.unwrap();
            if state["model_sync_failure"]["code"] == "no_key" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("缺少可用密钥应在首次自动同步后显示");
    patch_account(
        &hub,
        &client,
        &id,
        json!({"keys":[{"id":key.id,"enabled":true}]}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let state: Value = read().await.unwrap().json().await.unwrap();
            if state["model_synced_at"].is_number() {
                assert!(state["model_sync_failure"].is_null());
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("重新启用同一把密钥也应立即唤醒目录同步");
    assert_eq!(list_openai_models(&hub).await, vec!["available"]);
}
