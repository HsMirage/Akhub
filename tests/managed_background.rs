//! 网关托管后台任务的验收（计划 §29.1）。
//!
//! 这里验证三件"参考实现没做对、我们必须做对"的事：
//! 1. 取消是真的——会中断正在执行的 future（从而断开上游连接）；
//! 2. 重启不骗人——遗留任务被标记为 interrupted，绝不停留在 in_progress；
//! 3. 默认关闭——没打开分组开关时不会托管任何任务。

mod common;

use std::sync::Arc;
use std::time::Duration;

use akhub::app::Settings;
use akhub::gateway::background;
use akhub::storage::store::BackgroundTaskRow;
use common::spawn_akhub_with;
use serde_json::json;

/// 造一条任务记录（模拟"上次进程留下的"）。
fn task_response(id: &str) -> akhub::storage::store::ResponseStateRow {
    let now = akhub::storage::now_unix();
    akhub::storage::store::ResponseStateRow {
        gateway_id: id.to_owned(),
        group_id: "grp_test".to_string(),
        logical_model: "m1".to_string(),
        account_id: None,
        target_id: None,
        key_id: None,
        endpoint: None,
        upstream_id: None,
        sealed_body: None,
        protocol: None,
        created_at: now,
        expires_at: now + 86400,
    }
}

async fn insert_task(state: &akhub::app::SharedState, id: &str, status: &str, heartbeat_at: i64) {
    let now = akhub::storage::now_unix();
    state
        .store
        .insert_background_task(&BackgroundTaskRow {
            id: id.to_string(),
            group_id: "grp_test".into(),
            logical_model: "m1".into(),
            account_id: Some("acc_1".into()),
            target_id: Some("tgt_1".into()),
            status: status.to_string(),
            upstream_id: None,
            created_at: now - 120,
            heartbeat_at,
            finished_at: None,
            error_code: None,
            sealed_output: None,
            expires_at: now + 3600,
        })
        .await
        .unwrap();
}

/// ID 前缀把"网关托管"与"原生代理"分开（计划 §29.1）。
#[test]
fn managed_ids_use_their_own_prefix() {
    let id = background::new_id();
    assert!(background::is_managed(&id), "{id}");
    assert!(id.starts_with("bg_akh_"), "{id}");
    assert!(
        !background::is_managed("resp_akh_123"),
        "原生 ID 不能被当成托管"
    );
}

/// **真取消**：取消一个正在执行的任务会打断它的 future，而不是只改状态。
#[tokio::test]
async fn cancelling_a_running_task_actually_interrupts_it() {
    let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let id = background::new_id();
    insert_task(
        &akhub.state,
        &id,
        background::status::QUEUED,
        akhub::storage::now_unix(),
    )
    .await;

    let runner = background::TaskRunner::new(Arc::clone(&akhub.state));
    let started = Arc::new(tokio::sync::Notify::new());
    let started_inner = Arc::clone(&started);
    let task_id = id.clone();
    akhub.state.runtime.background.spawn(&id, async move {
        let _ = runner
            .run(&task_id, "grp_test", || async move {
                started_inner.notify_one();
                // 一个"永不上报结果"的上游调用：只有被真正打断才会结束。
                std::future::pending().await
            })
            .await;
    });

    started.notified().await;
    assert_eq!(akhub.state.runtime.background.len(), 1);

    let aborted = akhub.state.runtime.background.cancel(&id);
    assert!(aborted, "取消必须命中正在执行的任务");
    assert_eq!(
        akhub.state.runtime.background.len(),
        0,
        "取消后要移除登记，不能留下僵尸句柄"
    );
}

/// 取消一个不在跑的任务要返回 false——调用方据此区分"真取消"与"只改状态"。
#[tokio::test]
async fn cancelling_an_unknown_task_reports_false() {
    let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
    assert!(!akhub.state.runtime.background.cancel("bg_akh_不存在"));
}

/// **重启不骗人**：心跳停滞的 queued/running 任务被标记为 interrupted。
#[tokio::test]
async fn stale_tasks_become_interrupted_instead_of_staying_in_progress() {
    let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let now = akhub::storage::now_unix();
    // 一条"40 秒没心跳"的 running 任务与一条新鲜任务。
    insert_task(
        &akhub.state,
        "bg_akh_stale",
        background::status::RUNNING,
        now - 40,
    )
    .await;
    insert_task(
        &akhub.state,
        "bg_akh_fresh",
        background::status::RUNNING,
        now,
    )
    .await;

    let recovered = background::recover_stale(&akhub.state.store, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(recovered, 1, "只有心跳停滞的那条该被中断");

    let stale = akhub
        .state
        .store
        .background_task("bg_akh_stale", "grp_test")
        .await
        .unwrap()
        .expect("任务还在");
    assert_eq!(stale.status, background::status::INTERRUPTED);
    assert_eq!(stale.error_code.as_deref(), Some("gateway_restart"));

    let fresh = akhub
        .state
        .store
        .background_task("bg_akh_fresh", "grp_test")
        .await
        .unwrap()
        .expect("任务还在");
    assert_eq!(
        fresh.status,
        background::status::RUNNING,
        "还在心跳的任务不能被误杀"
    );
}

/// 对客户端暴露的状态映射：中断与失败都表现为 failed，避免假的 in_progress。
#[test]
fn public_status_never_fakes_progress() {
    assert_eq!(
        background::public_status(background::status::QUEUED),
        "queued"
    );
    assert_eq!(
        background::public_status(background::status::RUNNING),
        "in_progress"
    );
    assert_eq!(
        background::public_status(background::status::COMPLETED),
        "completed"
    );
    assert_eq!(
        background::public_status(background::status::CANCELLED),
        "cancelled"
    );
    assert_eq!(
        background::public_status(background::status::INTERRUPTED),
        "failed"
    );
    assert_eq!(
        background::public_status(background::status::FAILED),
        "failed"
    );
}

/// 取消过的任务在对外对象里明确提示"上游可能已计费"。
#[test]
fn a_cancelled_task_tells_the_client_it_may_have_cost_money() {
    let now = akhub::storage::now_unix();
    let task = BackgroundTaskRow {
        id: "bg_akh_x".into(),
        group_id: "g".into(),
        logical_model: "m".into(),
        account_id: None,
        target_id: None,
        status: background::status::CANCELLED.into(),
        upstream_id: None,
        created_at: now,
        heartbeat_at: now,
        finished_at: Some(now),
        error_code: None,
        sealed_output: None,
        expires_at: now + 60,
    };
    let object = background::public_object(&task, "bg_akh_x");
    assert_eq!(object["status"], "cancelled");
    assert!(
        object["cancellation_note"]
            .as_str()
            .unwrap()
            .contains("可能已经产生费用"),
        "{object}"
    );
}

/// 托管任务默认关闭：分组开关为 false 时不应生成托管任务。
#[tokio::test]
async fn managed_background_is_off_by_default() {
    let akhub = spawn_akhub_with(Settings::default(), |group| {
        // 默认值由 domain 层给出，这里显式断言它不会被误设为 true。
        assert!(!group.allow_managed_background, "默认必须是关闭");
    })
    .await;
    assert!(
        !akhub.state.config.current().groups[0]
            .group
            .allow_managed_background
    );
    let _ = json!({});
}

/// 任务终态会写进库，且输出以加密形式保存（不外泄明文）。
#[tokio::test]
async fn a_completed_task_stores_its_output_encrypted() {
    let akhub = spawn_akhub_with(Settings::default(), |group| {
        group.allow_managed_background = true;
    })
    .await;
    let id = background::new_id();
    insert_task(
        &akhub.state,
        &id,
        background::status::QUEUED,
        akhub::storage::now_unix(),
    )
    .await;

    let runner = background::TaskRunner::new(Arc::clone(&akhub.state));
    let task_id = id.clone();
    runner
        .run(&task_id, "grp_test", || async move {
            Ok((task_response("resp_akh_test"), json!({"output": ["hello"]})))
        })
        .await
        .unwrap();

    let task = akhub
        .state
        .store
        .background_task(&id, "grp_test")
        .await
        .unwrap()
        .expect("任务还在");
    assert_eq!(task.status, background::status::COMPLETED);
    assert_eq!(task.upstream_id.as_deref(), Some("resp_akh_test"));
    let inner = akhub
        .state
        .store
        .response_state("resp_akh_test", "grp_test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inner.expires_at, task.expires_at);
    let sealed = task.sealed_output.expect("输出要保存");
    assert!(
        !String::from_utf8_lossy(&sealed).contains("hello"),
        "落库的输出必须是密文"
    );
    let plaintext = akhub.state.cipher.open(&sealed).unwrap();
    assert!(String::from_utf8_lossy(&plaintext).contains("hello"));
}

/// 启动时要连「刚创建 30 秒内」的遗留任务一起中断。
///
/// 只按心跳年龄判定会漏掉这一批：进程在任务创建后 30 秒内被杀，心跳就在宽限期
/// 内，`recover_stale` 不碰它；此后没有任何清理路径会改写它的状态，客户端轮询
/// 永远拿到 `queued`，既不变 `interrupted` 也不变 `failed`。
#[tokio::test]
async fn startup_recovery_interrupts_even_a_freshly_created_task() {
    let dir = tempfile::tempdir().unwrap();
    let first = common::spawn_akhub_at(dir.path(), None).await.unwrap();
    let downstream_key = first.key.clone();
    let now = akhub::storage::now_unix();
    // 心跳就是此刻：宽限期内的任务，按旧逻辑会被放过。
    insert_task(
        &first.state,
        "bg_akh_fresh",
        background::status::QUEUED,
        now,
    )
    .await;
    // 模拟进程被杀：不经过任何清理流程，直接放弃这个实例并重启。
    std::mem::forget(first);

    // 第二次启动走真实的启动流程（`AppState::bootstrap`），这才是要验的那条路。
    let second = common::spawn_akhub_at(dir.path(), Some(&downstream_key))
        .await
        .unwrap();
    let task = second
        .state
        .store
        .background_task("bg_akh_fresh", "grp_test")
        .await
        .unwrap()
        .expect("任务还在");
    assert_eq!(
        task.status,
        background::status::INTERRUPTED,
        "启动时必须连宽限期内的遗留任务一起中断，否则客户端永远看到 queued"
    );
    assert_eq!(task.error_code.as_deref(), Some("gateway_restart"));
}

#[tokio::test]
async fn cancelled_and_deleted_jobs_cannot_be_restored_by_late_results() {
    for delete in [false, true] {
        let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
        let id = background::new_id();
        insert_task(
            &hub.state,
            &id,
            background::status::QUEUED,
            akhub::storage::now_unix(),
        )
        .await;
        let runner = background::TaskRunner::new(hub.state.clone());
        runner
            .run(&id, "grp_test", || async {
                if delete {
                    assert!(
                        background::destroy(&hub.state, "grp_test", &id)
                            .await
                            .unwrap()
                    );
                } else {
                    let result = background::cancel(&hub.state, "grp_test", &id)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(result.0["status"], "cancelled");
                }
                Ok((task_response("resp_akh_late"), json!({"output":["late"]})))
            })
            .await
            .unwrap();
        let row = hub
            .state
            .store
            .background_task(&id, "grp_test")
            .await
            .unwrap();
        assert!(
            hub.state
                .store
                .response_state("resp_akh_late", "grp_test")
                .await
                .unwrap()
                .is_none()
        );
        if delete {
            assert!(row.is_none())
        } else {
            let row = row.unwrap();
            assert_eq!(row.status, background::status::CANCELLED);
            assert!(row.sealed_output.is_none());
        }
    }
}

#[tokio::test]
async fn only_the_owning_group_can_end_managed_work() {
    let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let id = background::new_id();
    insert_task(
        &hub.state,
        &id,
        background::status::RUNNING,
        akhub::storage::now_unix(),
    )
    .await;
    hub.state
        .runtime
        .background
        .spawn(&id, std::future::pending());
    assert!(!background::destroy(&hub.state, "other", &id).await.unwrap());
    assert_eq!(hub.state.runtime.background.len(), 1);
    assert!(
        background::destroy(&hub.state, "grp_test", &id)
            .await
            .unwrap()
    );
    assert!(hub.state.runtime.background.is_empty());
}

#[tokio::test]
async fn expired_jobs_are_unavailable_even_before_the_next_cleanup() {
    let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let id = background::new_id();
    insert_task(
        &hub.state,
        &id,
        background::status::QUEUED,
        akhub::storage::now_unix(),
    )
    .await;
    sqlx::query("UPDATE background_tasks SET expires_at=0 WHERE id=?")
        .bind(&id)
        .execute(hub.state.store.pool())
        .await
        .unwrap();
    assert!(
        background::lookup(&hub.state, "grp_test", &id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        background::cancel(&hub.state, "grp_test", &id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !background::destroy(&hub.state, "grp_test", &id)
            .await
            .unwrap()
    );
    assert_eq!(
        hub.state
            .store
            .prune_background_tasks(akhub::storage::now_unix(), 50)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rapid_finishes_cannot_leave_cancellable_handles_or_remove_a_replacement() {
    let jobs = background::RunningTasks::new();
    let (done, mut finished) = tokio::sync::mpsc::channel(64);
    for n in 0..64 {
        let sender = done.clone();
        jobs.spawn(&format!("job-{n}"), async move {
            sender.send(()).await.unwrap();
        });
    }
    drop(done);
    while finished.recv().await.is_some() {}
    tokio::time::timeout(Duration::from_secs(3), async {
        while !jobs.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for n in 0..64 {
        assert!(!jobs.cancel(&format!("job-{n}")));
    }
    for _ in 0..64 {
        jobs.spawn("new", async {});
    }
    jobs.spawn("new", std::future::pending());
    tokio::task::yield_now().await;
    assert_eq!(jobs.len(), 1);
    assert!(jobs.cancel("new"));
    assert!(jobs.is_empty());
}

#[test]
fn unknown_error_text_is_not_a_public_task_code() {
    let task = BackgroundTaskRow {
        id: "bg_akh_test".into(),
        group_id: "lab".into(),
        logical_model: "m1".into(),
        account_id: None,
        target_id: None,
        status: background::status::FAILED.into(),
        upstream_id: None,
        created_at: 1,
        heartbeat_at: 1,
        finished_at: Some(1),
        error_code: Some("unexpected fixture error".into()),
        sealed_output: None,
        expires_at: 2,
    };
    let result = background::public_object(&task, &task.id);
    assert_eq!(result["error"]["code"], "task_execution_failed");
    assert!(!result.to_string().contains("fixture"));
}
