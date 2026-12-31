//! 倍率不亏本保护：系统性探针故障要按真实调度路径判定（§11.4、§26.4）。
//!
//! 刷新任务每 10 秒一个 tick，账号按各自的抖动与退避错开到期，一批里通常只有
//! 一个账号。这里用真实的 [`refresh::Scheduler`] 与 [`refresh::run_round`]
//! 逐 tick 推进，而不是把全部账号塞进同一批。

mod common;

use std::time::Duration;

use akhub::domain::{Multiplier, MultiplierMode, Protocol};
use akhub::multiplier::{Status, refresh};
use common::{FakeUpstream, TargetSpec, spawn_akhub, wire_target};
use serde_json::json;
use tokio::time::Instant;

const CHAT: Protocol = Protocol::OpenAiChat;
const MODEL: &str = "glm-4.6";
const INTERVAL: Duration = Duration::from_secs(300);
const TICK: Duration = Duration::from_secs(10);

fn billing(multiplier: f64) -> serde_json::Value {
    json!({
        "object": "billing",
        "version": 1,
        "scope": "key",
        "effective_multiplier": multiplier,
        "observed_at": 1_700_000_000,
    })
}

#[tokio::test]
async fn explicit_billing_rejection_stops_old_price_until_confirmed_recovery() {
    use axum::{Json, Router, http::StatusCode, routing::get};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let next = std::sync::Arc::new(AtomicUsize::new(0));
    let app = Router::new().route("/v1/sub2api/billing",get(move || {
        let step = next.fetch_add(1, Ordering::SeqCst);
        async move {
            match step {
                0 | 4 => (StatusCode::OK, Json(billing(0.25))),
                2 => (StatusCode::FORBIDDEN, Json(json!({"error":{"code":"GROUP_DELETED","message":"hidden-provider-value"}}))),
                _ => (StatusCode::FORBIDDEN, Json(json!({"message":"GROUP_DELETED hidden-provider-value"}))),
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new("price", &base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Sub2Api, "1"),
    )
    .await;
    let account = hub.state.store.list_accounts().await.unwrap().remove(0);
    let registry = &hub.state.runtime.multipliers;
    let now = akhub::storage::now_unix();
    let mut before_rejection = Vec::new();
    let mut before_recovery = Vec::new();
    for (i, status) in [
        Status::Known,
        Status::Stale,
        Status::Unknown,
        Status::Unknown,
        Status::Known,
    ]
    .into_iter()
    .enumerate()
    {
        let res = refresh::refresh_account_now(&hub.state, &account).await;
        assert_eq!(res.is_ok(), status == Status::Known);
        let view = registry.view();
        assert_eq!(
            view.effective(&account, Multiplier::ONE, now).status,
            status,
            "step {i}"
        );
        let rows = hub.state.store.list_multiplier_snapshots().await.unwrap();
        let reason = rows[0].last_error.as_deref().unwrap_or("");
        assert!(!reason.contains("hidden-provider-value"));
        // 第一次不带结构化拒绝码的 403 不能猜原因。确认删除后，后续同样的
        // 403 也不能抹掉仍在生效的原因。只有第 4 步拿到新报价才解除。
        assert_eq!(reason.contains("GROUP_DELETED"), matches!(i, 2 | 3));
        if i == 3 {
            assert!(reason.starts_with("上游分组已删除 (GROUP_DELETED): 后续刷新失败"));
            assert_eq!(reason.matches("GROUP_DELETED").count(), 1);
            assert!(reason.contains("HTTP 403"));
            let restored = akhub::multiplier::Registry::new();
            restored.seed(std::slice::from_ref(&account), &rows, now);
            let restored = restored.view();
            assert_eq!(
                restored.effective(&account, Multiplier::ONE, now).status,
                Status::Unknown
            );
            assert_eq!(
                restored.get(&account.id).unwrap().last_error.as_deref(),
                Some(reason)
            );
        }
        if i == 4 {
            assert!(rows[0].last_error.is_none());
            assert!(view.get(&account.id).unwrap().last_error.is_none());
        }
        if i == 0 {
            before_rejection = rows;
            continue;
        }
        if i == 2 {
            assert!(reason.contains("403"));
            let restarted = akhub::multiplier::Registry::new();
            restarted.seed(std::slice::from_ref(&account), &rows, now);
            assert_eq!(
                restarted
                    .view()
                    .effective(&account, Multiplier::ONE, now)
                    .status,
                Status::Unknown
            );
            before_recovery = rows;
        }
        if i >= 2 {
            // 配置重载先读库，等探测结果落库并发布后才重建内存表。
            let snapshot = if i == 4 {
                &before_recovery
            } else {
                &before_rejection
            };
            registry.seed(std::slice::from_ref(&account), snapshot, now);
            assert_eq!(
                registry
                    .view()
                    .effective(&account, Multiplier::ONE, now)
                    .status,
                status,
                "旧快照不能撤销已发布的拒绝或恢复，step {i}"
            );
        }
    }
}

#[tokio::test]
async fn key_specific_rejection_does_not_block_a_healthy_key_or_overwrite_a_rotation() {
    use axum::{
        Json, Router,
        http::{HeaderMap, StatusCode},
        routing::get,
    };
    use std::sync::Arc;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let route = Router::new().route(
        "/v1/sub2api/billing",
        get({
            let started = started.clone();
            let release = release.clone();
            move |headers: HeaderMap| {
                let started = started.clone();
                let release = release.clone();
                async move {
                    match headers["authorization"].to_str().unwrap() {
                        "Bearer valid" => return (StatusCode::OK, Json(billing(0.3))),
                        "Bearer delayed" => {
                            started.notify_one();
                            release.notified().await;
                        }
                        _ => {}
                    }
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({"code":"INVALID_API_KEY"})),
                    )
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, route).await.unwrap();
    });
    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new("keys", &base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Sub2Api, "1"),
    )
    .await;
    let state = &hub.state;
    let account = state
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    let make = |id: &str, value: &str| akhub::storage::store::AccountKeyWrite {
        id: id.into(),
        label: String::new(),
        sealed_key: state.cipher.seal(value.as_bytes()).unwrap(),
        credential_digest: akhub::security::credential_digest(value),
        limits: Default::default(),
        enabled: true,
    };
    state
        .store
        .replace_account_keys(&account.id, &[make("a", "expired"), make("b", "valid")])
        .await
        .unwrap();
    let reading = refresh::refresh_account_now(state, &account).await.unwrap();
    assert_eq!(reading.multiplier, Multiplier::parse("0.3").unwrap());
    state
        .store
        .replace_account_keys(&account.id, &[make("a", "delayed")])
        .await
        .unwrap();
    let old = tokio::spawn({
        let account = account.clone();
        let state = state.clone();
        async move { refresh::refresh_account_now(&state, &account).await }
    });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    state
        .store
        .replace_account_keys(&account.id, &[make("a", "valid")])
        .await
        .unwrap();
    refresh::refresh_account_now(state, &account).await.unwrap();
    release.notify_one();
    assert!(
        old.await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("已丢弃")
    );
    assert_eq!(
        state.store.list_multiplier_snapshots().await.unwrap()[0].status,
        "known"
    );
    assert_eq!(
        state
            .runtime
            .multipliers
            .view()
            .effective(&account, Multiplier::ONE, akhub::storage::now_unix())
            .status,
        Status::Known
    );
}

#[tokio::test]
async fn slow_billing_rejection_cannot_overwrite_a_newer_success_on_the_same_key() {
    use axum::{Json, Router, http::StatusCode, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let route = Router::new().route(
        "/v1/sub2api/billing",
        get({
            let calls = Arc::new(AtomicUsize::new(0));
            let started = started.clone();
            let release = release.clone();
            move || {
                let seq = calls.fetch_add(1, Ordering::SeqCst);
                let started = started.clone();
                let release = release.clone();
                async move {
                    if seq == 0 {
                        started.notify_one();
                        release.notified().await;
                        return (StatusCode::FORBIDDEN, Json(json!({"code":"GROUP_DELETED"})));
                    }
                    (StatusCode::OK, Json(billing(0.4)))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, route).await.unwrap();
    });
    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new("order", &url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Sub2Api, "1"),
    )
    .await;
    let account = hub
        .state
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    let slow = tokio::spawn({
        let state = hub.state.clone();
        let account = account.clone();
        async move { refresh::refresh_account_now(&state, &account).await }
    });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    refresh::refresh_account_now(&hub.state, &account)
        .await
        .unwrap();
    release.notify_one();
    assert!(
        slow.await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("已丢弃")
    );
    let saved = hub
        .state
        .store
        .list_multiplier_snapshots()
        .await
        .unwrap()
        .remove(0);
    let current = hub.state.runtime.multipliers.view().effective(
        &account,
        Multiplier::ONE,
        akhub::storage::now_unix(),
    );
    assert_eq!(saved.status, "known");
    assert!(saved.last_error.is_none());
    assert_eq!(current.status, Status::Known);
    assert_eq!(current.value, Multiplier::parse("0.4").unwrap());
    assert_eq!(saved.multiplier, current.value);
}

#[tokio::test]
async fn a_systemic_failure_is_detected_and_held_across_staggered_ticks() {
    let broken = FakeUpstream::spawn().await;
    let healthy = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    // 三个账号挂在探针会坏掉的站点上，一个挂在始终正常的站点上。
    // 0.75 / 1 落在 60%–90%：正常只有 15 分钟宽限。
    for (name, upstream) in [
        ("A", &broken),
        ("B", &broken),
        ("C", &broken),
        ("D", &healthy),
    ] {
        // 刷新偏移由账号 ID 决定。四个随机 ID 合法地同时到期时，
        // 无法保证这个用例真正覆盖了分批判定和单个成功批次。
        common::wire_target_with_id(
            &akhub,
            TargetSpec::new(name, &upstream.base_url, CHAT, MODEL, MODEL, 50)
                .multiplier(MultiplierMode::Sub2Api, "1"),
            format!("acc_staggered_{name}"),
        )
        .await;
    }
    broken.set_billing(Some(billing(0.75)));
    healthy.set_billing(Some(billing(0.75)));

    let accounts = akhub.state.store.list_accounts().await.unwrap();
    let context = refresh::Context {
        store: akhub.state.store.clone(),
        cipher: akhub.state.cipher.clone(),
        upstream: akhub.state.upstream.clone(),
        registry: akhub.state.runtime.multipliers.clone(),
    };
    let registry = &akhub.state.runtime.multipliers;
    let mut scheduler = refresh::Scheduler::new(INTERVAL);
    let start = Instant::now();
    let start_unix = akhub::storage::now_unix();

    // 与 `app::tasks` 的刷新循环同一套步骤：取到期账号 → 刷新 → 记录结果。
    let mut batches = Vec::new();
    let mut protected_since = None;
    let mut saw_healthy_alone = false;
    let mut failing = std::collections::HashSet::new();
    let mut offset = Duration::ZERO;
    while offset <= Duration::from_secs(1200) {
        let due: Vec<_> = scheduler
            .due(&accounts, start + offset)
            .into_iter()
            .cloned()
            .collect();
        let now_unix = start_unix + offset.as_secs() as i64;
        if offset.is_zero() {
            // 启动后第一个 tick 就刷新全部自动账号，不等一个间隔。
            assert_eq!(due.len(), accounts.len(), "首轮必须立即刷新全部自动账号");
        }
        if !due.is_empty() {
            let stats =
                refresh::run_round(&context, &due.iter().collect::<Vec<_>>(), now_unix).await;
            for (id, ok) in &stats.outcomes {
                scheduler.record(id, *ok, start + offset);
                if *ok {
                    failing.remove(id);
                } else {
                    failing.insert(id.clone());
                }
            }
            if offset.is_zero() {
                assert_eq!(stats.failed, 0);
                // 探针侧故障：broken 站点的计费接口从此全部失败。
                broken.set_billing(None);
            } else {
                if protected_since.is_some() && due.len() == 1 && due[0].name == "D" {
                    assert_eq!(stats.failed, 0);
                    saw_healthy_alone = true;
                }
                batches.push(due.len());
            }
        }
        // 一旦过半失败，之后任何一个批次（包括 D 单独成功的批次）都不能解除。
        let protected = registry.view().systemic_failure(now_unix);
        assert_eq!(
            protected,
            failing.len() > accounts.len() / 2,
            "保护只能在各账号的最新结果过半失败时生效，时刻 {offset:?}"
        );
        if protected {
            protected_since.get_or_insert(offset);
        } else {
            assert!(
                protected_since.is_none(),
                "保护在 {offset:?} 被单个批次误解除"
            );
        }
        offset += TICK;
    }
    assert!(
        protected_since.is_some(),
        "错开的逐个失败也必须判定为系统性故障"
    );

    assert!(
        batches.iter().all(|size| *size < accounts.len()),
        "账号应当错开到期，否则测不到按批次判定的缺陷：{batches:?}"
    );
    assert!(saw_healthy_alone, "保护期内必须实际观察到独立的成功批次");
    let end_unix = start_unix + 1200;
    let view = registry.view();
    assert!(
        view.systemic_failure(end_unix),
        "3/4 账号的最新结果是失败，即便 D 的批次全成功也必须保持保护"
    );
    // 15 分钟宽限早已用完，但系统性故障下统一按 60 分钟算：仍可用。
    let a = accounts.iter().find(|a| a.name == "A").unwrap();
    let effective = view.effective(a, Multiplier::ONE, end_unix);
    assert_eq!(
        effective.status,
        Status::Stale,
        "探针自己坏了不该把网关打死"
    );

    // A 恢复时失败占比降到 2/4，保护应立即解除。B 再恢复时仍保持解除。
    broken.set_billing(Some(billing(0.75)));
    for name in ["A", "B"] {
        let account = accounts.iter().find(|a| a.name == name).unwrap();
        let outcome = refresh::run_round(&context, &[account], end_unix).await;
        assert_eq!(outcome.failed, 0);
        assert!(!registry.view().systemic_failure(end_unix));
    }
}
