//! 托管后台任务的端到端验收（计划 §29.1）。
//!
//! 覆盖"上游不支持原生后台 + 分组开了开关"这条链路：
//! 提交 `background:true` → 拿到 `bg_akh_*` → 任务在后台真的打到上游 →
//! 查询得到 completed 与完整输出 → 取消时真的中断连接。

mod common;

use akhub::domain::{Limits, MultiplierMode, Protocol};
use akhub::gateway::background;
use common::{FakeUpstream, TargetSpec, client, spawn_akhub_with, wire_target};
use serde_json::{Value, json};
use std::time::Duration;

/// Chat 类假上游：`wire_target` 里用 `openai_chat` 协议 + `pinned`，
/// 这样账号的 Responses 端点会被判定为"没有原生后台能力"，从而走托管。
async fn managed_setup(allow_managed: bool) -> (common::Akhub, FakeUpstream, String) {
    let upstream = FakeUpstream::spawn().await;
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), move |group| {
        group.allow_managed_background = allow_managed;
    })
    .await;
    let wired = wire_target(
        &akhub,
        TargetSpec::new(
            "账号A",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "gpt-5",
            "glm-4.6",
            50,
        )
        .pinned(),
    )
    .await;
    (akhub, upstream, wired.account_id)
}

/// 开关关闭时，`background:true` 不会托管：走正常转发路径
///（这里上游是 Chat，跨协议转成 Responses，仍然拿到普通响应而不是 bg_ 任务）。
#[tokio::test]
async fn managed_background_stays_off_until_the_group_enables_it() {
    let (akhub, _upstream, _account) = managed_setup(false).await;
    let response = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap();
    // 关键断言：没有拿到托管任务 ID。
    let body: Value = response.json().await.unwrap();
    assert!(
        body["id"]
            .as_str()
            .is_none_or(|id| !id.starts_with("bg_akh_")),
        "开关关闭时不该托管：{body}"
    );
    assert!(
        !background::is_managed(body["id"].as_str().unwrap_or_default()),
        "开关关闭时 ID 不能是托管前缀：{body}"
    );
}

/// 开关打开时，提交 `background:true` 立刻拿到 `bg_akh_*`，
/// 后台真的执行完，查询能拿到 completed 与完整输出。
#[tokio::test]
async fn an_enabled_group_returns_a_managed_task_that_finishes_with_output() {
    let (akhub, upstream, _account) = managed_setup(true).await;
    let response = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let created: Value = response.json().await.unwrap();
    let id = created["id"].as_str().expect("必须返回任务 ID").to_string();
    assert!(
        id.starts_with("bg_akh_"),
        "托管任务要用自己的前缀：{created}"
    );
    assert_eq!(created["background"], true, "{created}");

    // 任务在后台执行；等到 completed（上游是本地假上游，很快）。
    let mut latest = created.clone();
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let body: Value = client()
            .get(format!("{}/v1/responses/{id}", akhub.base_url))
            .bearer_auth(&akhub.key)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        latest = body;
        if latest["status"] == "completed" {
            break;
        }
    }
    assert_eq!(latest["status"], "completed", "任务最终要完成：{latest}");
    // 上游确实收到了请求，且任务里存下了真实响应对象。
    assert!(upstream.requests() >= 1, "托管任务必须真的打到上游");
    assert!(
        latest["content"].is_array() || latest["output"].is_array(),
        "查询要带回上游的真实响应内容：{latest}"
    );
    assert_eq!(
        latest["id"].as_str(),
        Some(id.as_str()),
        "对外只暴露网关 ID"
    );
    // 客户端只看得到托管任务 ID，后续调用无需猜测内部生成的响应 ID。
    let next = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model":"gpt-5","input":"继续回答","previous_response_id":id}))
        .send()
        .await
        .unwrap();
    assert_eq!(next.status(), 200);
    let sent = upstream.seen.lock().unwrap().last().unwrap().body.clone();
    assert!(sent["messages"].as_array().is_some_and(|m| m.len() >= 3));
    assert!(sent.to_string().contains("继续回答"));
    assert!(sent.get("previous_response_id").is_none());
    let row = akhub
        .state
        .store
        .background_task(&id, &akhub.group_id)
        .await
        .unwrap()
        .unwrap();
    let internal = row.upstream_id.unwrap();
    // 在测试库中让关联状态清理失败，托管记录也必须回滚，客户端可重试。
    akhub.state.response_writer.flush().await;
    let pool = akhub.state.store.pool();
    sqlx::query("CREATE TRIGGER reject_delete BEFORE DELETE ON response_states BEGIN SELECT RAISE(ABORT, 'fixture'); END")
        .execute(pool).await.unwrap();
    let rejected = client()
        .delete(format!("{}/v1/responses/{id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 500);
    assert!(
        akhub
            .state
            .store
            .background_task(&id, &akhub.group_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        akhub
            .state
            .store
            .response_state(&internal, &akhub.group_id)
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("DROP TRIGGER reject_delete")
        .execute(pool)
        .await
        .unwrap();
    let deleted = client()
        .delete(format!("{}/v1/responses/{id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    akhub.state.response_writer.flush().await;
    assert!(
        akhub
            .state
            .store
            .response_state(&internal, &akhub.group_id)
            .await
            .unwrap()
            .is_none()
    );
    let expired = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model":"gpt-5","input":"expired","previous_response_id":id}))
        .send()
        .await
        .unwrap();
    assert_eq!(expired.status(), 404);
}

/// 取消一个还在跑的任务：必须真的中断执行，并如实报告是否打断了连接。
#[tokio::test]
async fn cancelling_a_managed_task_reports_whether_it_aborted_a_connection() {
    let upstream = FakeUpstream::spawn().await;
    // 上游一直挂起：任务会停在 running，好让我们取消一个"确实在跑"的任务。
    upstream.fallback(common::Behavior::Hang);
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), |group| {
        group.allow_managed_background = true;
    })
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "账号A",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "gpt-5",
            "glm-4.6",
            50,
        )
        .pinned(),
    )
    .await;

    let created: Value = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    // 等任务真的进入执行（上游收到请求）。
    for _ in 0..60 {
        if upstream.requests() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(upstream.requests() >= 1, "任务应当已经打到挂起的上游");

    let cancelled: Value = client()
        .post(format!("{}/v1/responses/{id}/cancel", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cancelled["status"], "cancelled", "{cancelled}");
    assert_eq!(
        cancelled["upstream_connection_aborted"], true,
        "必须真的中断在跑的上游连接：{cancelled}"
    );
    assert!(
        cancelled["cancellation_note"]
            .as_str()
            .unwrap_or_default()
            .contains("可能已经产生费用"),
        "要如实提示可能已计费：{cancelled}"
    );
    assert_eq!(
        akhub.state.runtime.background.len(),
        0,
        "取消后句柄表必须清空"
    );
}

/// 删除成功后中断仍在跑的执行，避免任务继续投递。
#[tokio::test]
async fn deleting_a_managed_task_also_stops_the_execution() {
    let upstream = FakeUpstream::spawn().await;
    upstream.fallback(common::Behavior::Hang);
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), |group| {
        group.allow_managed_background = true;
    })
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "账号A",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "gpt-5",
            "glm-4.6",
            50,
        )
        .pinned(),
    )
    .await;

    let created: Value = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();
    for _ in 0..60 {
        if upstream.requests() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let deleted = client()
        .delete(format!("{}/v1/responses/{id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    assert_eq!(akhub.state.runtime.background.len(), 0);

    // 记录已删：再查就是过期。
    let again: Value = client()
        .get(format!("{}/v1/responses/{id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(again["error"]["code"], "response_state_expired", "{again}");
}

/// 托管任务同样受分组隔离：别的分组查不到它。
#[tokio::test]
async fn a_managed_task_is_not_visible_from_another_group() {
    let (akhub, _upstream, _account) = managed_setup(true).await;
    let created: Value = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    // 另建一个分组，用它的 Key 去查。
    let (other_key, prefix) = akhub::security::generate_group_key().unwrap();
    let other = akhub::domain::Group {
        id: akhub::storage::store::ids::group(),
        name: "另一组".into(),
        key_prefix: prefix,
        key_digest_hex: akhub.state.key_digest.digest_hex(&other_key),
        multiplier_limit: akhub::domain::Multiplier::ONE,
        weights: Default::default(),
        queue_capacity: 10,
        max_wait_secs: 60,
        allow_degrade: true,
        allow_managed_background: false,
        downstream_group_id: None,
        downstream_group_name: None,
        enforce_downstream_price: true,
        call_price_limit: None,
        per_call_lowest_price_first: false,
        created_at: time::OffsetDateTime::now_utc(),
    };
    akhub.state.store.insert_group(&other).await.unwrap();
    akhub.state.reload_config().await.unwrap();

    let body: Value = client()
        .get(format!("{}/v1/responses/{id}", akhub.base_url))
        .bearer_auth(other_key.to_string())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body["error"]["code"], "response_state_expired", "{body}");
    let _ = Limits::default();
    let _ = MultiplierMode::Manual;
}

/// 任务开始执行时必须进入 running，而不是一直显示 queued（§29.1）。
#[tokio::test]
async fn a_running_task_reports_in_progress_not_queued() {
    let upstream = FakeUpstream::spawn().await;
    upstream.fallback(common::Behavior::Hang);
    let akhub = spawn_akhub_with(akhub::app::Settings::default(), |group| {
        group.allow_managed_background = true;
    })
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "账号A",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "gpt-5",
            "glm-4.6",
            50,
        )
        .pinned(),
    )
    .await;

    let created: Value = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    // 上游已经收到请求时，任务状态必须是 in_progress。
    for _ in 0..60 {
        if upstream.requests() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let body: Value = client()
        .get(format!("{}/v1/responses/{id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        body["status"], "in_progress",
        "开始执行后必须显示 in_progress：{body}"
    );
}

/// 上游挂起超过请求总超时后，任务必须以失败收场，不能永远停在 running。
#[tokio::test]
async fn a_hung_upstream_ends_the_task_with_a_timeout_failure() {
    let upstream = FakeUpstream::spawn().await;
    upstream.fallback(common::Behavior::Hang);
    let settings = akhub::app::Settings {
        // 用一个很短的超时把等待压到测试能接受的长度。
        request_timeout: Duration::from_millis(600),
        ..akhub::app::Settings::default()
    };
    let akhub = spawn_akhub_with(settings, |group| {
        group.allow_managed_background = true;
    })
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "账号A",
            &upstream.base_url,
            Protocol::OpenAiChat,
            "gpt-5",
            "glm-4.6",
            50,
        )
        .pinned(),
    )
    .await;

    let created: Value = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&json!({"model": "gpt-5", "input": "你好", "background": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    let mut latest = created.clone();
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        latest = client()
            .get(format!("{}/v1/responses/{id}", akhub.base_url))
            .bearer_auth(&akhub.key)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if latest["status"] == "failed" {
            break;
        }
    }
    assert_eq!(
        latest["status"], "failed",
        "超时后必须是明确失败而不是永远 running：{latest}"
    );
    assert_eq!(latest["error"]["code"], "upstream_timeout");
    assert!(
        latest["error"]["message"]
            .as_str()
            .is_some_and(|s| s.contains("超时"))
    );
}

#[tokio::test]
async fn managed_jobs_require_permission_to_store_a_result_before_dispatch() {
    for days in [0, 30] {
        let hub = spawn_akhub_with(
            akhub::app::Settings {
                response_state_days: days,
                ..Default::default()
            },
            |g| g.allow_managed_background = true,
        )
        .await;
        let up = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new(
                "chat",
                &up.base_url,
                Protocol::OpenAiChat,
                "gpt-5",
                "glm-4.6",
                50,
            )
            .pinned(),
        )
        .await;
        let response = client()
            .post(format!("{}/v1/responses", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&json!({"model":"gpt-5","input":"test","background":true,"store":days==0}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "unsupported_parameter"
        );
        assert_eq!(up.requests(), 0);
        assert_eq!(hub.state.runtime.activity().managed_tasks, 0);
    }
}

async fn submit_and_wait(hub: &common::Akhub) -> String {
    let response = client()
        .post(format!("{}/v1/responses", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model":"gpt-5","input":"lab","background":true}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let id = response["id"].as_str().unwrap().to_owned();
    assert!(background::is_managed(&id));
    tokio::time::timeout(Duration::from_secs(4), async {
        while hub.state.runtime.activity().managed_tasks > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("不能遗留无执行器的任务");
    hub.state.response_writer.flush().await;
    id
}

#[tokio::test]
async fn a_failed_start_does_not_leave_a_queued_job_without_a_worker() {
    let (hub, up, _) = managed_setup(true).await;
    sqlx::query(
        "CREATE TRIGGER blocked_start BEFORE UPDATE OF status ON background_tasks
      WHEN NEW.status = 'running' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .execute(hub.state.store.pool())
    .await
    .unwrap();
    let id = submit_and_wait(&hub).await;
    let task = hub
        .state
        .store
        .background_task(&id, &hub.group_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.status, background::status::FAILED);
    assert_eq!(task.error_code.as_deref(), Some("task_start_failed"));
    let reply = background::lookup(&hub.state, &hub.group_id, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("尚未发送")
    );
    assert!(!reply.to_string().contains("fixture"));
    assert!(task.finished_at.is_some());
    assert_eq!(up.requests(), 0);
}

#[tokio::test]
async fn deleting_before_final_commit_leaves_no_response_or_replay_data() {
    let (hub, up, _) = managed_setup(true).await;
    // 在准备提交完成状态的时间点模拟删除先到，任务已经执行，结果不可再保存。
    sqlx::query("CREATE TRIGGER delete_first BEFORE UPDATE OF status ON background_tasks
       WHEN NEW.status='completed' BEGIN DELETE FROM background_tasks WHERE id=OLD.id; SELECT RAISE(IGNORE); END")
       .execute(hub.state.store.pool()).await.unwrap();
    let id = submit_and_wait(&hub).await;
    assert_eq!(up.requests(), 1);
    assert!(
        hub.state
            .store
            .background_task(&id, &hub.group_id)
            .await
            .unwrap()
            .is_none()
    );
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM response_states")
        .fetch_one(hub.state.store.pool())
        .await
        .unwrap();
    assert_eq!(n, 0, "被删除的托管任务不应遗留任何内部响应记录");
}

#[tokio::test]
async fn a_failed_result_write_is_terminal_without_a_second_delivery() {
    let (hub, up, _) = managed_setup(true).await;
    sqlx::query(
        "CREATE TRIGGER blocked_result BEFORE INSERT ON response_states
       BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .execute(hub.state.store.pool())
    .await
    .unwrap();
    let id = submit_and_wait(&hub).await;
    assert_eq!(up.requests(), 1);
    let task = hub
        .state
        .store
        .background_task(&id, &hub.group_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.status, background::status::FAILED);
    assert_eq!(task.error_code.as_deref(), Some("task_result_failed"));
    let reply = background::lookup(&hub.state, &hub.group_id, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("避免重复提交")
    );
    assert!(!reply.to_string().contains("fixture"));
    assert!(task.upstream_id.is_none() && task.sealed_output.is_none());
}

#[tokio::test]
async fn temporary_failure_to_write_the_end_state_retries_storage_only() {
    let (hub, up, _) = managed_setup(true).await;
    let pool = hub.state.store.pool();
    sqlx::query(
        "CREATE TRIGGER block_result BEFORE UPDATE OF status ON background_tasks
        WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER block_failure BEFORE UPDATE OF status ON background_tasks
        WHEN NEW.status='failed' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let task = client()
        .post(format!("{}/v1/responses", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model":"gpt-5","input":"test","background":true}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let id = task["id"].as_str().unwrap().to_string();
    up.wait_for_requests(1).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(hub.state.runtime.activity().managed_tasks, 1);
    sqlx::query("DROP TRIGGER block_failure")
        .execute(pool)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        while hub.state.runtime.activity().managed_tasks != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(up.requests(), 1);
    let row = hub
        .state
        .store
        .background_task(&id, &hub.group_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "failed");
    assert_eq!(row.error_code.as_deref(), Some("task_result_failed"));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM response_states")
            .fetch_one(pool)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn registration_failure_does_not_fall_through_to_a_paid_synchronous_call() {
    let (hub, up, _) = managed_setup(true).await;
    sqlx::query("CREATE TRIGGER block_task BEFORE INSERT ON background_tasks BEGIN SELECT RAISE(ABORT, 'fixture'); END")
      .execute(hub.state.store.pool()).await.unwrap();
    let response = client()
        .post(format!("{}/v1/responses", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model":"gpt-5","input":"test","background":true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 500);
    assert_eq!(up.requests(), 0);
    assert_eq!(hub.state.runtime.activity().managed_tasks, 0);
}

#[tokio::test]
async fn finished_job_keeps_the_truncated_response_status_and_can_continue() {
    let (hub, up, _) = managed_setup(true).await;
    up.script([common::Behavior::Json(200,json!({
        "id":"chatcmpl-truncated","object":"chat.completion","model":"glm-4.6",
        "choices":[{"index":0,"message":{"role":"assistant","content":"前半句"},"finish_reason":"length"}],
        "usage":{"prompt_tokens":8,"completion_tokens":3}
    }))]);
    let id = submit_and_wait(&hub).await;
    let result = client()
        .get(format!("{}/v1/responses/{id}", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(result["id"], id);
    assert_eq!(result["background"], true);
    assert_eq!(result["status"], "incomplete");
    assert_eq!(result["incomplete_details"]["reason"], "max_output_tokens");
    let unchanged = client()
        .post(format!("{}/v1/responses/{id}/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(unchanged["upstream_connection_aborted"], false);
    for field in ["id", "status", "incomplete_details", "output"] {
        assert_eq!(unchanged[field], result[field], "{field}");
    }
    let next = client()
        .post(format!("{}/v1/responses", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"input":"继续","model":"gpt-5","previous_response_id":id}))
        .send()
        .await
        .unwrap();
    assert_eq!(next.status(), 200);
    let sent = up.seen.lock().unwrap().last().unwrap().body.clone();
    assert!(sent["messages"].as_array().is_some_and(|m| m.len() == 3));
    assert!(
        sent["messages"][1]["content"]
            .to_string()
            .contains("前半句")
    );
}

#[tokio::test]
async fn a_lost_result_does_not_report_a_successful_empty_answer() {
    let (hub, up, _) = managed_setup(true).await;
    let id = submit_and_wait(&hub).await;
    for statement in [
        "UPDATE background_tasks SET sealed_output=x'00'",
        "UPDATE background_tasks SET sealed_output=NULL",
        "ALTER TABLE background_tasks RENAME TO offline_jobs",
    ] {
        sqlx::query(statement)
            .execute(hub.state.store.pool())
            .await
            .unwrap();
        let url = format!("{}/v1/responses/{id}", hub.base_url);
        let res = client()
            .get(&url)
            .bearer_auth(&hub.key)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 500);
        assert_eq!(
            res.json::<Value>().await.unwrap()["error"]["code"],
            "internal_error"
        );
        let cancelled = client()
            .post(format!("{url}/cancel"))
            .bearer_auth(&hub.key)
            .send()
            .await
            .unwrap();
        assert_eq!(cancelled.status(), 500);
    }
    assert_eq!(up.requests(), 1);
}

#[tokio::test]
async fn failed_cancellation_storage_does_not_report_a_missing_task_or_stop_the_call() {
    let (hub, up, _) = managed_setup(true).await;
    up.fallback(common::Behavior::Hang);
    let job: Value = client()
        .post(format!("{}/v1/responses", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model":"gpt-5","input":"lab","background":true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = job["id"].as_str().unwrap();
    up.wait_for_requests(1).await;
    sqlx::query(
        "CREATE TRIGGER deny_cancel BEFORE UPDATE OF status ON background_tasks
        WHEN NEW.status='cancelled' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .execute(hub.state.store.pool())
    .await
    .unwrap();
    let res = client()
        .post(format!("{}/v1/responses/{id}/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 500);
    assert_eq!(hub.state.runtime.activity().managed_tasks, 1);
    up.release();
    tokio::time::timeout(Duration::from_secs(4), async {
        while hub.state.runtime.activity().managed_tasks > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        hub.state
            .store
            .background_task(id, &hub.group_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    assert_eq!(up.requests(), 1);
}

#[tokio::test]
async fn failed_job_returns_a_stable_code_instead_of_the_provider_message() {
    let (hub, up, _) = managed_setup(true).await;
    up.fallback(common::Behavior::Json(400,json!({"error":{"code":"demo","message":"Lab: incompatible request option (fixture marker)"}})));
    let id = submit_and_wait(&hub).await;
    let row = hub
        .state
        .store
        .background_task(&id, &hub.group_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "failed");
    let code = row.error_code.unwrap();
    assert!(
        akhub::gateway::error::ErrorCode::is_record_code(&code),
        "{code}"
    );
    let result: Value = client()
        .get(format!("{}/v1/responses/{id}", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(result["error"]["code"], code);
    assert!(!result.to_string().contains("fixture marker"));
    assert_eq!(up.requests(), 1);
}

#[tokio::test]
async fn foreground_model_outage_delay_does_not_reject_a_managed_task() {
    let (hub, up, _) = managed_setup(true).await;
    up.fallback(common::Behavior::Json(
        400,
        json!({"error":{"message":"模型服务暂时异常，请稍后重试。"}}),
    ));
    let submit = |background: bool| {
        client()
            .post(format!("{}/v1/responses", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&json!({"model":"gpt-5","input":"hello","background":background}))
            .send()
    };
    for _ in 0..6 {
        assert_eq!(submit(false).await.unwrap().status(), 503);
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
    for _ in 0..3 {
        assert_eq!(submit(false).await.unwrap().status(), 503);
    }
    assert_eq!(up.requests(), 8);

    // 托管任务执行时已去除 background，仍不能被前台的短暂退避误拦。
    up.fallback(common::Behavior::Ok);
    let created: Value = submit(true)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap();
    assert!(background::is_managed(id));
    for _ in 0..80 {
        let result: Value = client()
            .get(format!("{}/v1/responses/{id}", hub.base_url))
            .bearer_auth(&hub.key)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        match result["status"].as_str() {
            Some("completed") => {
                assert_eq!(up.requests(), 9);
                return;
            }
            Some("failed") => panic!("托管任务误用前台等待窗口"),
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
    panic!("托管任务未完成");
}
