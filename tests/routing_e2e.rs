//! 阶段 2 验收：严格阶梯、层内排队、粘性、熔断范围、倍率门与重启恢复
//! （§26.3、§26.4、§26.7）。
//!
//! 全部通过真实 HTTP 打到可编排的假上游，不 mock 网关内部。

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use akhub::app::{AppState, Settings};
use akhub::domain::{Limits, Multiplier, MultiplierMode, Protocol};
use akhub::health::{Caller, Outcome, Unavailable};
use akhub::multiplier::{Status, refresh};
use akhub::routing::score::Dimension;
use akhub::storage::store::MultiplierSnapshotRow;
use common::{
    Akhub, Behavior, FakeUpstream, TargetSpec, chat, chat_at, messages, serve, spawn_akhub,
    spawn_akhub_with, wire_extra_target, wire_target,
};
use serde_json::{Value, json};

const CHAT: Protocol = Protocol::OpenAiChat;
const MODEL: &str = "glm-4.6";

fn one_slot() -> Limits {
    Limits {
        max_concurrency: Some(1),
        ..Limits::default()
    }
}

fn small_body(system: &str, user: &str) -> Value {
    json!({
        "model": MODEL,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    })
}

/// 带显式 `prompt_cache_key` 的请求体：粘性键落在第 3 级，属于**强身份**。
///
/// 与 `small_body`（只有 system prompt，落在第 4 级稳定前缀）刻意区分：后者是
/// "弱身份"，绑定只做软亲和、不短路抽签（§10.1 修订）。排队预算、Retry-After
/// 与重启恢复这些**硬粘性机制**的验收必须用强身份键来测。
fn strong_body(system: &str, user: &str, cache_key: &str) -> Value {
    json!({
        "model": MODEL,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
        "prompt_cache_key": cache_key,
    })
}

/// 同 `strong_body`，但请求体足够大以驱动粘性等待预算的体积档位（§10.3）。
fn strong_bulky_body(system: &str, user: &str, cache_key: &str) -> Value {
    json!({
        "model": MODEL,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": format!("{user}{}", "字".repeat(12 * 1024))},
        ],
        "prompt_cache_key": cache_key,
    })
}

async fn error_code(response: reqwest::Response) -> String {
    let body: Value = response.json().await.unwrap();
    body["error"]["code"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

// ------------------------------------------------------------ 严格阶梯与排队

#[tokio::test]
async fn a_busy_top_layer_queues_instead_of_sinking_to_the_next_layer() {
    let top = FakeUpstream::spawn().await;
    let low = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &top.base_url, CHAT, MODEL, MODEL, 100).limits(one_slot()),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("B", &low.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // 占住 A 唯一的并发名额，模拟一个还没结束的慢请求。
    let held = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &a.account_id,
                key_id: None,
                target_id: &a.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap();

    let waiting = tokio::spawn(chat(&akhub, small_body("s", "u")));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "第 1 层只是忙，请求应当在本层排队");
    assert_eq!(
        low.requests(),
        0,
        "第 1 层还有合格目标时，第 2 层绝不能拿到流量"
    );

    // 名额释放，排队的请求立刻走 A。
    drop(held);
    let response = waiting.await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(top.requests(), 1);
    assert_eq!(low.requests(), 0);
}

fn hold_slot(akhub: &Akhub, target: &common::Wired) -> akhub::health::Admission {
    akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &target.account_id,
                key_id: None,
                target_id: &target.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap()
}

async fn wait_until_queued(akhub: &Akhub) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while akhub.state.runtime.queues.waiting() != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("请求应进入等待位");
}

/// 等待名额只给尚未获准投递的请求。首条开始执行后，下一条就能入队。
#[tokio::test]
async fn admitted_call_frees_the_waiting_slot_before_upstream_headers() {
    let top = FakeUpstream::spawn().await;
    top.fallback(Behavior::Hang);
    let akhub = spawn_akhub_with(Settings::default(), |g| g.queue_capacity = 1).await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &top.base_url, CHAT, MODEL, MODEL, 100).limits(one_slot()),
    )
    .await;
    let runtime = &akhub.state.runtime;
    let held = hold_slot(&akhub, &a);
    let first = tokio::spawn(chat(&akhub, small_body("first", "wait")));
    wait_until_queued(&akhub).await;
    drop(held);
    top.wait_for_requests(1).await;
    assert_eq!(runtime.queues.waiting(), 0, "已投递的请求仍占用等待位");
    assert_eq!(runtime.activity().in_flight, 1);
    let second = tokio::spawn(chat(&akhub, small_body("second", "wait")));
    wait_until_queued(&akhub).await;
    assert_eq!(runtime.activity().in_flight, 2);
    assert_eq!(top.requests(), 1);
    let full = chat(&akhub, small_body("third", "full")).await;
    assert_eq!(full.status(), 429);
    assert_eq!(error_code(full).await, "queue_full");
    top.release();
    for req in [first, second] {
        assert_eq!(req.await.unwrap().status(), 200);
    }
    assert_eq!(top.requests(), 2);
    assert_eq!(runtime.queues.waiting(), 0);
}

#[tokio::test]
async fn queued_sticky_request_also_honours_a_short_retry_after() {
    let bound = FakeUpstream::spawn().await;
    let other = FakeUpstream::spawn().await;
    let hub = spawn_akhub_with(Settings::default(), |g| g.queue_capacity = 1).await;
    let a = wire_target(
        &hub,
        TargetSpec::new("A", &bound.base_url, CHAT, MODEL, MODEL, 50).limits(one_slot()),
    )
    .await;
    let body = |msg| strong_bulky_body("warm", msg, "queue-rate-limit");
    assert_eq!(chat(&hub, body("first")).await.status(), 200);
    wire_target(
        &hub,
        TargetSpec::new("B", &other.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let held = hold_slot(&hub, &a);
    bound.script([Behavior::Status(429, Some(1)), Behavior::Ok]);
    let call = tokio::spawn(chat(&hub, body("second")));
    wait_until_queued(&hub).await;
    drop(held);
    bound.wait_for_requests(2).await;
    assert_eq!(call.await.unwrap().status(), 200);
    assert_eq!(
        bound.requests(),
        3,
        "已经等过并发名额，短时限流仍应在剩余预算内保留会话"
    );
    assert_eq!(other.requests(), 0);
    assert_eq!(hub.state.runtime.queues.waiting(), 0);
    hub.state.recorder.flush().await;
    let records = hub.state.store.list_request_records(10, 0).await.unwrap();
    let row = records.iter().find(|r| r.sticky_hit).unwrap();
    assert_eq!(row.attempts, 2);
    assert_eq!(row.queued_ms, 0);
    assert!(row.sticky_wait_ms.is_some_and(|t| t >= 1_000));
}

/// 再次限流必须让出原绑定，避免把所有时间花在一个账号上。
#[tokio::test]
async fn sticky_rate_limit_retries_only_once() {
    let hub = spawn_akhub().await;
    let primary = FakeUpstream::spawn().await;
    let other = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("A", &primary.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let body = strong_bulky_body("cache", "question", "retry-once");
    assert_eq!(chat(&hub, body.clone()).await.status(), 200);
    wire_target(
        &hub,
        TargetSpec::new("B", &other.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    primary.fallback(Behavior::Status(429, Some(1)));
    let response = chat(&hub, body).await;
    assert_eq!(response.status(), 200);
    assert_eq!(primary.requests(), 3, "预热、首发、一次原地重试");
    assert_eq!(other.requests(), 1);
    assert_eq!(hub.state.runtime.queues.waiting(), 0);
}

#[tokio::test]
async fn a_full_retry_queue_does_not_hide_a_ready_sibling() {
    let hub = spawn_akhub_with(Settings::default(), |g| g.queue_capacity = 1).await;
    let primary = FakeUpstream::spawn().await;
    let sibling = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("A", &primary.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let body = strong_bulky_body("cache", "question", "retry-queue-full");
    assert_eq!(chat(&hub, body.clone()).await.status(), 200);
    wire_target(
        &hub,
        TargetSpec::new("B", &sibling.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let occupied = hub.state.runtime.queues.enter(&hub.group_id, 1).unwrap();
    primary.script([Behavior::Status(429, Some(1))]);
    let response = chat(&hub, body).await;
    assert_eq!(
        response.status(),
        200,
        "没有空余等待位时仍应尝试可立即接手的同层目标"
    );
    assert_eq!(primary.requests(), 2);
    assert_eq!(sibling.requests(), 1);
    assert_eq!(hub.state.runtime.queues.waiting(), 1);
    drop(occupied);
    assert_eq!(hub.state.runtime.queues.waiting(), 0);
}

#[tokio::test]
async fn shutdown_cancels_a_sticky_retry_without_another_delivery() {
    let hub = spawn_akhub().await;
    let up = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("A", &up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let body = strong_bulky_body("cache", "question", "stop-before-retry");
    assert_eq!(chat(&hub, body.clone()).await.status(), 200);
    up.script([Behavior::Status(429, Some(5)), Behavior::Ok]);
    let call = tokio::spawn(chat(&hub, body));
    up.wait_for_requests(2).await;
    wait_until_queued(&hub).await;
    hub.state.runtime.begin_shutdown();
    let response = tokio::time::timeout(Duration::from_secs(2), call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error_code(response).await, "queue_timeout");
    assert_eq!(up.requests(), 2);
    assert_eq!(hub.state.runtime.queues.waiting(), 0);
}

#[tokio::test]
async fn queue_full_when_the_group_forbids_waiting() {
    let top = FakeUpstream::spawn().await;
    let akhub = spawn_akhub_with(Settings::default(), |group| group.queue_capacity = 0).await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &top.base_url, CHAT, MODEL, MODEL, 100).limits(one_slot()),
    )
    .await;
    let _held = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &a.account_id,
                key_id: None,
                target_id: &a.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap();

    let started = Instant::now();
    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 429);
    assert!(response.headers().contains_key("retry-after"));
    assert_eq!(error_code(response).await, "queue_full");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "容量为 0 的分组不该等待，必须立即拒绝"
    );
    assert_eq!(top.requests(), 0);
}

/// 全部目标都在冷却时，网关要**等冷却过去再重排**，而不是立刻回 503（§13.6）。
///
/// 冷却不像并发名额那样有信号量可等，只随时间推进；早先计划为空就立刻返回
/// `no_eligible_target` 503，于是"这个模型的账号恰好都在冷却几秒"被报成
/// "服务暂不可用"——客户端只看到网关挂了，而真正只差几秒。
#[tokio::test]
async fn a_model_whose_targets_are_all_cooling_waits_instead_of_failing() {
    let up = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // 打进冷却：最后一次故障的退避是 5 秒，落在等待预算之内。
    for _ in 0..5 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &a.account_id,
                    key_id: None,
                    target_id: &a.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::Fault, None);
    }
    assert_eq!(
        akhub.state.runtime.health.check(
            Caller {
                account_id: &a.account_id,
                key_id: None,
                target_id: &a.target_id
            },
            Limits::default()
        ),
        Err(Unavailable::Cooling),
        "前提：唯一的账号此刻在冷却"
    );

    // 冷却结束后请求必须成功：网关自己等过了这段冷却。
    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(
        response.status(),
        200,
        "冷却只是暂时的，网关要等它过去，而不是回 503 让客户端重来"
    );
    assert_eq!(up.requests(), 1);
}

/// 全员冷却时即使冷却时长大于请求预算，也直接试探上游而非盲等或 0ms 拒绝。
#[tokio::test]
async fn a_cooling_wait_never_outlives_the_request_budget() {
    let up = FakeUpstream::spawn().await;
    let settings = Settings {
        // 总超时比冷却本身（5 秒）还短。
        request_timeout: Duration::from_millis(400),
        ..Settings::default()
    };
    let akhub = spawn_akhub_with(settings, |_| {}).await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    for _ in 0..5 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &a.account_id,
                    key_id: None,
                    target_id: &a.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::Fault, None);
    }

    let started = Instant::now();
    let response = chat(&akhub, small_body("s", "u")).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "不能为冷却干等：实际 {:?}",
        started.elapsed()
    );
    assert_eq!(response.status(), 200, "上游已恢复时兜底试探应直接成功");
    assert_eq!(up.requests(), 1, "兜底试探应实际打一次上游验证");
}

/// 深冷却（例如 429 Retry-After 120s）下不再直接 0ms 拒回，而是实际试探上游；
/// 若上游依然 429 则快速如实返回，不盲等排队。
#[tokio::test]
async fn a_long_cooldown_fails_fast_instead_of_burning_the_queue() {
    let up = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // 上游一个 429 把目标打进 120 秒的冷却。
    up.fallback(Behavior::Status(429, Some(120)));
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 429);
    let cooldown = akhub
        .state
        .runtime
        .health
        .target(&a.target_id)
        .cooldown_remaining(tokio::time::Instant::now())
        .expect("前提：目标处于冷却中");
    assert!(
        cooldown > Duration::from_secs(30),
        "前提：冷却要长到等不起，实际 {cooldown:?}"
    );

    let before = up.requests();
    let started = Instant::now();
    let response = chat(&akhub, small_body("s", "u")).await;
    let waited = started.elapsed();
    assert!(
        waited < Duration::from_secs(5),
        "长冷却下不能盲等到预算耗尽：实际 {waited:?}"
    );
    assert_eq!(
        response.status(),
        429,
        "实际试探上游仍 429 时应快速返回真实状态"
    );
    assert_eq!(up.requests(), before + 1, "全员异常时必须实际试探一次上游");
}

#[tokio::test]
async fn exhausted_service_unavailable_preserves_bounded_retry_after_only_on_failure() {
    let up = FakeUpstream::spawn().await;
    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new("primary", &up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    for (hint, expected) in [
        (Some(30), "30"),
        (Some(86400), "300"),
        (Some(0), "2"),
        (None, "2"),
    ] {
        up.script([Behavior::Status(503, hint)]);
        let response = chat(&hub, small_body("s", "u")).await;
        assert_eq!(response.status(), 503);
        assert_eq!(response.headers()["retry-after"], expected);
        assert_eq!(error_code(response).await, "upstream_exhausted");
        if hint.is_some_and(|seconds| seconds > 0) {
            let before = up.requests();
            let blocked = chat(&hub, small_body("s", "u")).await;
            assert_eq!(blocked.status(), 503);
            assert_eq!(up.requests(), before, "指定的等待期内不能重复投递");
            let wait = blocked.headers()["retry-after"]
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!((1..=expected.parse::<u64>().unwrap()).contains(&wait));
            hub.state
                .runtime
                .health
                .clear_target_faults(&wired.target_id);
        }
    }

    // 另一候选可用时立即切换，不能将前一跳的等待提示带到成功响应。
    let next = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("secondary", &next.base_url, CHAT, MODEL, MODEL, 10),
    )
    .await;
    up.script([Behavior::Status(503, Some(30))]);
    let response = chat(&hub, small_body("s", "u")).await;
    assert_eq!(response.status(), 200);
    assert!(!response.headers().contains_key("retry-after"));
    assert_eq!(up.requests(), 5);
    assert_eq!(next.requests(), 1);
}

#[tokio::test]
async fn queue_timeout_when_the_layer_stays_busy_past_the_deadline() {
    let top = FakeUpstream::spawn().await;
    let settings = Settings {
        request_timeout: Duration::from_millis(600),
        ..Settings::default()
    };
    let akhub = spawn_akhub_with(settings, |_| {}).await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &top.base_url, CHAT, MODEL, MODEL, 100).limits(one_slot()),
    )
    .await;
    let _held = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &a.account_id,
                key_id: None,
                target_id: &a.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap();

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 429);
    assert!(response.headers().contains_key("retry-after"));
    assert_eq!(error_code(response).await, "queue_timeout");
    assert_eq!(top.requests(), 0);
}

/// 分组的"队列最长等待"要比请求总超时更早生效（§6.3）：
/// 用户最多按分组设置等这么久就拿到可重试的 429，而不是干等请求总超时。
#[tokio::test]
async fn the_group_max_wait_caps_queue_waiting_before_the_request_timeout() {
    let top = FakeUpstream::spawn().await;
    let settings = Settings {
        // 请求总超时远大于分组的最长等待。
        request_timeout: Duration::from_secs(30),
        ..Settings::default()
    };
    let akhub = spawn_akhub_with(settings, |group| {
        group.max_wait_secs = 1;
    })
    .await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &top.base_url, CHAT, MODEL, MODEL, 100).limits(one_slot()),
    )
    .await;
    let _held = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &a.account_id,
                key_id: None,
                target_id: &a.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap();

    let started = std::time::Instant::now();
    let response = chat(&akhub, small_body("s", "u")).await;
    let waited = started.elapsed();

    assert_eq!(response.status(), 429);
    assert_eq!(error_code(response).await, "queue_timeout");
    assert!(
        waited < Duration::from_secs(10),
        "必须按分组的最长等待（1s）退出，而不是等满请求总超时：实际 {waited:?}"
    );
    assert_eq!(top.requests(), 0);
}

#[tokio::test]
async fn a_slow_upstream_is_neither_retried_nor_tripped() {
    let slow = FakeUpstream::spawn().await;
    slow.fallback(Behavior::Hang);
    let backup = FakeUpstream::spawn().await;
    let settings = Settings {
        request_timeout: Duration::from_millis(500),
        ..Settings::default()
    };
    let akhub = spawn_akhub_with(settings, |_| {}).await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &slow.base_url, CHAT, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("B", &backup.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 504);
    assert_eq!(error_code(response).await, "upstream_timeout");
    // 总超时后不向第二个目标重放，避免两个上游同时生成（§13.5）。
    assert_eq!(backup.requests(), 0, "慢请求不切换");
    assert_eq!(slow.requests(), 1);
    // 单纯变慢只降评分，不熔断（§12.1）。
    assert!(
        akhub
            .state
            .runtime
            .health
            .check(
                Caller {
                    account_id: &a.account_id,
                    key_id: None,
                    target_id: &a.target_id
                },
                Limits::default()
            )
            .is_ok()
    );
    slow.release();
}

#[tokio::test]
async fn streaming_responses_hold_the_concurrency_slot_until_upstream_finishes() {
    let upstream = FakeUpstream::spawn().await;
    upstream.script([Behavior::StreamThenHang]);
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("stream", &upstream.base_url, CHAT, MODEL, MODEL, 50).limits(one_slot()),
    )
    .await;

    let first = messages(
        &akhub,
        json!({
            "model": MODEL,
            "stream": true,
            "messages": [{"role": "user", "content": "first"}]
        }),
    )
    .await;
    assert_eq!(first.status(), 200);

    let second = tokio::spawn(messages(
        &akhub,
        json!({"model": MODEL, "messages": [{"role": "user", "content": "second"}]}),
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let still_waiting = !second.is_finished();
    let requests_before_release = upstream.requests();
    upstream.release();

    let _ = first.text().await;
    assert_eq!(second.await.unwrap().status(), 200);
    assert!(still_waiting, "流式响应未完成前不能释放并发名额");
    assert_eq!(requests_before_release, 1);
    assert_eq!(upstream.requests(), 2);
}

#[tokio::test]
async fn cheap_failures_do_not_count_against_any_attempt_limit() {
    // §26.3：第 1 层 5 个目标，3 个连接失败，第 4 个仍被尝试且成功。
    //
    // "必然拒绝连接"用固定特权端口：早期实现是 bind(:0) 后立刻 drop，赌端口
    // 不会被别人占用；CI 上并行跑用例时这个赌注会输——另一个用例的假上游
    // 正好绑到同一个临时端口，于是"死目标"活了过来，请求落到别人的上游上，
    // 同进程并行跑的 queue_timeout 用例也会被串扰。特权端口非 root 绑不了，
    // 连接必然 ECONNREFUSED，结果稳定。
    let dead: Vec<String> = (1..=3)
        .map(|port| format!("http://127.0.0.1:{port}"))
        .collect();
    let healthy = [FakeUpstream::spawn().await, FakeUpstream::spawn().await];

    let akhub = spawn_akhub().await;
    for (index, url) in dead.iter().enumerate() {
        let name = format!("dead{index}");
        wire_target(&akhub, TargetSpec::new(&name, url, CHAT, MODEL, MODEL, 50)).await;
    }
    for (index, upstream) in healthy.iter().enumerate() {
        let name = format!("ok{index}");
        wire_target(
            &akhub,
            TargetSpec::new(&name, &upstream.base_url, CHAT, MODEL, MODEL, 50),
        )
        .await;
    }

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        healthy[0].requests() + healthy[1].requests(),
        1,
        "恰好一个健康目标承接了请求"
    );
}

// ------------------------------------------------------------------ 粘性

/// 找出粘性绑定到了哪台假上游。
fn bound_side<'a>(
    x: &'a FakeUpstream,
    y: &'a FakeUpstream,
) -> (&'a FakeUpstream, &'a FakeUpstream) {
    if x.requests() > 0 { (x, y) } else { (y, x) }
}

#[tokio::test]
async fn sticky_requests_follow_the_first_target_and_move_when_it_breaks() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let system = "你是项目 Alpha 的编码助手";
    assert_eq!(
        chat(&akhub, strong_body(system, "第一问", "alpha"))
            .await
            .status(),
        200
    );
    let (bound, other) = bound_side(&x, &y);

    // 同一个强身份会话：粘性命中不参与抽签，直接走绑定（§9.5、§10.1）。
    for round in 0..6 {
        let body = strong_body(system, &format!("第 {round} 轮，时间 {round}:00"), "alpha");
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert_eq!(bound.requests(), 7);
    assert_eq!(other.requests(), 0);
    assert_eq!(akhub.state.runtime.sticky.len(), 1);

    // 原目标失败一次：切换并把绑定挪到新目标，之后不再抢回（§10.2）。
    bound.script([Behavior::Status(500, None)]);
    assert_eq!(
        chat(&akhub, strong_body(system, "再问", "alpha"))
            .await
            .status(),
        200
    );
    assert_eq!(other.requests(), 1);
    for _ in 0..3 {
        assert_eq!(
            chat(&akhub, strong_body(system, "继续", "alpha"))
                .await
                .status(),
            200
        );
    }
    assert_eq!(other.requests(), 4);
    assert_eq!(bound.requests(), 8, "旧目标不再被强制抢回");
}

/// 软亲和只提高项目锚点的首选概率，其他账号仍可接单。短时间内连续请求
/// 共用同一个锚点，另一账号偶尔中选不会立即迁移锚点。应比较请求发出前
/// 的实际绑定与本次落点，相邻两次是否相同衡量的是另一件事。
#[tokio::test]
async fn stable_prefix_stickiness_is_soft_and_still_allows_redistribution() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    // 固定为同倍率、只比较倍率，隔离假上游在不同 CI 负载下的延迟波动。
    let mut group = akhub
        .state
        .config
        .current()
        .group_by_id(&akhub.group_id)
        .unwrap()
        .group
        .clone();
    group.weights = akhub::domain::SchedulingWeights {
        multiplier: 100,
        reliability: 0,
        throughput: 0,
        first_token: 0,
        cache_hit: 0,
    };
    let mut tx = akhub.state.store.begin_config().await.unwrap();
    tx.update_group(&group).await.unwrap();
    tx.commit().await.unwrap();
    let tx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let ty = wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    const ROUNDS: usize = 480;
    let system = "你是项目 Gamma 的编码助手";
    let seed = small_body(system, "开始");
    let key = akhub::routing::sticky::stable_prefix_key(
        &akhub.state.key_digest,
        &akhub.group_id,
        MODEL,
        &seed,
    )
    .unwrap();
    assert_eq!(chat(&akhub, seed).await.status(), 200);
    let mut kept = 0;
    for round in 0..ROUNDS {
        let bound = akhub
            .state
            .runtime
            .sticky
            .get(&key, akhub::storage::now_unix())
            .expect("项目应有软绑定");
        let before = x.requests();
        let body = small_body(system, &format!("第 {round} 轮"));
        assert_eq!(chat(&akhub, body).await.status(), 200);
        let winner = if x.requests() > before {
            &tx.target_id
        } else {
            &ty.target_id
        };
        kept += usize::from(&bound.target_id == winner);
    }
    let (nx, ny) = (x.requests(), y.requests());
    assert_eq!(nx + ny, ROUNDS + 1);
    let retention = kept as f64 / ROUNDS as f64;
    assert!(
        (0.70..0.90).contains(&retention),
        "等分小请求应约有八成留在实际锚点，实测 {retention:.3}，X={nx} Y={ny}"
    );
    assert!(
        nx.min(ny) * 10 > ROUNDS + 1,
        "少数侧不应饿死，X={nx} Y={ny}"
    );
}

/// 同一项目里的**一条**会话（第一轮输入不变）在缓存热的时候不许换号。
///
/// 只认前缀时它和项目里其他会话共用绑定、走软亲和抽签，现场约 10% 的请求在
/// 缓存仍热时被抽到别的账号，缓存读比腰斩（§10.1 修订）。
#[tokio::test]
async fn one_conversation_stays_on_one_target_while_the_project_still_spreads() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let system = "你是项目 Delta 的编码助手";
    let mut messages = vec![
        json!({"role": "system", "content": system}),
        json!({"role": "user", "content": "第一轮"}),
    ];
    for round in 0..40 {
        let body = json!({"model": MODEL, "messages": messages.clone()});
        assert_eq!(chat(&akhub, body).await.status(), 200);
        messages.push(json!({"role": "assistant", "content": "好"}));
        messages.push(json!({"role": "user", "content": format!("第 {round} 次追问")}));
    }
    let (nx, ny) = (x.requests(), y.requests());
    assert!(nx == 0 || ny == 0, "同一条会话不该换号（X={nx} Y={ny}）");

    // 新会话各自抽签：两个账号都拿得到流量。
    for round in 0..60 {
        let body = small_body(system, &format!("新会话 {round}"));
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert!(
        x.requests() > nx && y.requests() > ny,
        "新会话仍应分摊（X={} Y={}）",
        x.requests(),
        y.requests()
    );
}

/// 把一个 `prompt_cache_key` 直接绑到某个目标上，绑定时间由调用方指定。
///
/// 用来制造"绑定还在（没到 TTL）、但上游缓存已经凉了"的现场：真实时间没法在
/// 测试里快进 6 分钟，所以直接把 `last_used_at` 写成过去。
fn bind_cache_key(
    akhub: &common::Akhub,
    logical_model: &str,
    cache_key: &str,
    target_id: &str,
    at: i64,
) {
    let state = Arc::clone(&akhub.state);
    let (key, origin) = akhub::routing::sticky::derive(
        &state.key_digest,
        &akhub.group_id,
        logical_model,
        &axum::http::HeaderMap::new(),
        &json!({"prompt_cache_key": cache_key}),
    )
    .expect("prompt_cache_key 必须能推导出粘性键");
    assert_eq!(origin, akhub::routing::sticky::Origin::CacheKey);
    state.runtime.sticky.bind(
        key,
        &akhub.group_id,
        logical_model,
        target_id,
        None,
        at,
        4096,
    );
}

/// 缓存已凉的绑定不再钉住会话（§10.1 修订）。
///
/// 现场形态：一条 `prompt_cache_key` 连续跑了 520 次，首次抽签落在谁身上就再也
/// 没变过——上游后来变慢变贵，流量一分都挪不动。上游缓存的 TTL 只有 5–10 分钟，
/// 凉掉之后钉住保护不了任何东西，此时必须允许重新抽签。
#[tokio::test]
async fn a_cold_binding_stops_pinning_the_conversation() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let stale_at = akhub::storage::now_unix() - 10 * 60;
    // 每个前缀各绑一次、都是凉的：于是每一次首请求都会重新抽签。
    // 修之前这里 40 次全部硬钉在 X 上，Y 一次都拿不到。
    for index in 0..40 {
        let cache_key = format!("会话-冷绑定-{index}");
        bind_cache_key(&akhub, MODEL, &cache_key, &wx.target_id, stale_at);
        let body = strong_body("项目", &format!("第 {index} 轮"), &cache_key);
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert!(
        y.requests() > 0,
        "凉掉的绑定不该继续独占（X={} Y={}）",
        x.requests(),
        y.requests()
    );
    assert_eq!(
        x.requests() + y.requests(),
        40,
        "每次调用都必须只打一个上游"
    );
}

/// 新鲜的绑定仍然照旧硬钉住（上一条的护栏，防止矫枉过正）。
#[tokio::test]
async fn a_fresh_binding_still_pins_the_conversation() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let now = akhub::storage::now_unix();
    for index in 0..12 {
        let cache_key = format!("会话-热绑定-{index}");
        bind_cache_key(&akhub, MODEL, &cache_key, &wx.target_id, now);
        let body = strong_body("项目", &format!("第 {index} 轮"), &cache_key);
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert_eq!(
        y.requests(),
        0,
        "新鲜的绑定必须继续钉在原目标上（X={} Y={}）",
        x.requests(),
        y.requests()
    );
    assert_eq!(x.requests(), 12);
}

/// 直接喂性能样本，把某个目标的分数固化成"很快"或"很慢"。
///
/// 走 `perf.observe` 而不是真发慢请求：评分是 EWMA，喂够 `MIN_SAMPLES` 个样本
/// 就等价于"这个目标已经稳定跑了这么久"，比在测试里真等 800ms × 24 次快得多。
fn prime_target(akhub: &common::Akhub, target_id: &str, first_token_ms: u64, tokens: u64, at: i64) {
    let state = Arc::clone(&akhub.state);
    for _ in 0..akhub::routing::score::MIN_SAMPLES + 4 {
        state.runtime.perf.observe(
            target_id,
            Dimension {
                protocol: CHAT,
                streaming: false,
            },
            &akhub::routing::score::Sample {
                kind: akhub::routing::score::SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(first_token_ms)),
                total: Duration::from_millis(1000),
                output_tokens: Some(tokens),
                cache_hit: None,
                sticky_kept: false,
            },
            at,
        );
    }
}

/// 装一条粘性绑定，绑定时刻与"最近一次迁移时刻"都由调用方指定。
///
/// 用 `restore` 而不是 `bind`：`bind` 会把迁移时刻写成"现在"，那样永远在
/// 冷却期里，测不到守门放行。
fn install_binding(
    akhub: &common::Akhub,
    logical_model: &str,
    cache_key: &str,
    target_id: &str,
    migrated_at: Option<i64>,
    context_bytes: Option<i64>,
) {
    let state = Arc::clone(&akhub.state);
    let (key, origin) = akhub::routing::sticky::derive(
        &state.key_digest,
        &akhub.group_id,
        logical_model,
        &axum::http::HeaderMap::new(),
        &json!({"prompt_cache_key": cache_key}),
    )
    .expect("prompt_cache_key 必须能推导出粘性键");
    assert_eq!(origin, akhub::routing::sticky::Origin::CacheKey);
    let now = akhub::storage::now_unix();
    state
        .runtime
        .sticky
        .restore(&[akhub::storage::store::StickyBindingRow {
            sticky_key: key.as_str().to_string(),
            group_id: akhub.group_id.clone(),
            logical_model: logical_model.to_string(),
            target_id: target_id.to_string(),
            credential_digest: None,
            bound_at: now - 600,
            // 新鲜：不能被"缓存已凉"那条规则先收走。
            last_used_at: now,
            migrated_at,
            context_bytes,
        }]);
}

/// ③ 被钉住的目标一旦明显落后，这一次请求就放弃钉住（§10.1 修订）。
///
/// 现场形态：一条 prompt_cache_key 连打 520 次全在同一个账号上，那个账号后来
/// 慢了一倍也不会换。守门之后，钉住只在"它还守得住分数"时保留。
#[tokio::test]
async fn a_pin_yields_when_another_target_is_clearly_better() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let wy = wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // X 慢、Y 快，两边都 warm：倍率分相同，差距全在性能上。
    prime_target(&akhub, &wx.target_id, 800, 40, akhub::storage::now_unix());
    prime_target(&akhub, &wy.target_id, 120, 900, akhub::storage::now_unix());

    let now = akhub::storage::now_unix();
    install_binding(
        &akhub,
        MODEL,
        "会话-守门",
        &wx.target_id,
        // 冷却（10 分钟）与"刚搬完"的沉降窗口（60 分钟）都过了。
        Some(now - 4000),
        None,
    );

    for round in 0..8 {
        // 每轮都重新喂一遍样本：假上游是亚毫秒的，一旦它真的服务了几次，
        // 它的实测延迟就会把"参考系最快/最高吞吐"抢过去（X 反而成了标杆），
        // 于是 Y 的归一分崩塌、"X 明显更差"这个前提就不成立了。
        // 测试要验证的是守门判定本身，所以把前提按住。
        prime_target(&akhub, &wx.target_id, 800, 40, akhub::storage::now_unix());
        prime_target(&akhub, &wy.target_id, 120, 900, akhub::storage::now_unix());
        let body = strong_body("项目", &format!("第 {round} 轮"), "会话-守门");
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert!(
        y.requests() > 0,
        "明显更快的目标该拿到流量（X={} Y={}）",
        x.requests(),
        y.requests()
    );
}

/// ③ 的护栏：冷却期内的绑定不许再翻盘（迟滞）。
///
/// 与上一条同样的分数格局，只把"最近一次迁移"设成刚刚——于是守门不放行，
/// 全程仍然钉在 X 上。没有这条，分数一抖就会来回搬家、把缓存反复重建。
#[tokio::test]
async fn a_recent_migration_blocks_another_one() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let wy = wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    prime_target(&akhub, &wx.target_id, 800, 40, akhub::storage::now_unix());
    prime_target(&akhub, &wy.target_id, 120, 900, akhub::storage::now_unix());

    let now = akhub::storage::now_unix();
    install_binding(&akhub, MODEL, "会话-冷却", &wx.target_id, Some(now), None);

    for round in 0..8 {
        let body = strong_body("项目", &format!("第 {round} 轮"), "会话-冷却");
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert_eq!(
        y.requests(),
        0,
        "冷却期内不该翻盘（X={} Y={}）",
        x.requests(),
        y.requests()
    );
    assert_eq!(x.requests(), 8);
}

/// ⑤ 的接线：真实请求必须把"最近采样时刻"推到真实时间。
///
/// 这条守的是整条 ⑤ 的前提。如果 `observe` 拿到的时间是 0（或任何常量），
/// 每个目标都会被算成"几百万秒没采样过"，探索口粮全部给满，流量会被平均
/// 撒开。所以它必须是一个真钱的时间戳。
#[tokio::test]
async fn serving_a_request_refreshes_the_sample_clock() {
    let x = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let before = akhub::storage::now_unix();
    assert_eq!(chat(&akhub, small_body("项目", "你好")).await.status(), 200);
    let after = akhub::storage::now_unix();

    let stats = akhub.state.runtime.perf.stats(
        &wx.target_id,
        Dimension {
            protocol: CHAT,
            streaming: false,
        },
    );
    assert!(stats.samples > 0, "这次调用必须留下样本");
    assert!(
        stats.last_sample_at >= before && stats.last_sample_at <= after,
        "采样时刻必须是真实时间（before={before} after={after} got={}）",
        stats.last_sample_at
    );
}

/// ② 上下文被压缩过 → 换号是免费的，迁移冷却不再挡着（§10.1 修订）。
///
/// 与"冷却期内不许翻盘"用完全相同的分数格局与迁移时刻，唯一的差别是绑定时
/// 记录的请求体积：一个是 None（不知道），一个是 1MB（而这次请求只有几百字节）。
/// 后者说明上下文刚被 /compact 砍过，上游那份前缀缓存整段失效。
#[tokio::test]
async fn a_context_rewrite_makes_migration_free() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wx = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let wy = wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    prime_target(&akhub, &wx.target_id, 2000, 20, akhub::storage::now_unix());
    prime_target(&akhub, &wy.target_id, 120, 900, akhub::storage::now_unix());

    let now = akhub::storage::now_unix();
    // 刚迁移过（在冷却里），但绑定时记录的是一个 1MB 的上下文。
    for round in 0..8 {
        // 每轮都把绑定重置成"刚压缩完"的状态。
        //
        // 这不是在迁就实现：重写只在**压缩后的第一次请求**上成立——那一次成功
        // 之后 `bind()` 会把 context_bytes 刷新成新的（小）体积，之后就不再是
        // "刚压缩过"了。所以只发一轮的话，结论取决于那一次抽签（约 6% 会正常
        // 抽回原目标），测出来的就是随机数。这里每轮重建前提，让判据本身可测。
        install_binding(
            &akhub,
            MODEL,
            "会话-压缩",
            &wx.target_id,
            Some(now),
            Some(1_000_000),
        );
        // 同时按住"X 明显更差"这个前提，否则假上游的亚毫秒延迟会把参考系
        // 抢过去，守门判定就测不到了。
        prime_target(&akhub, &wx.target_id, 2000, 20, akhub::storage::now_unix());
        prime_target(&akhub, &wy.target_id, 120, 900, akhub::storage::now_unix());
        let body = strong_body("项目", &format!("第 {round} 轮"), "会话-压缩");
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    assert!(
        y.requests() > 0,
        "压缩之后迁移应当是免费的（X={} Y={}）",
        x.requests(),
        y.requests()
    );
}

/// 一个持续失败的账号必须被流量真正绕开：软粘性不能妨碍故障切换（§10.2）。
#[tokio::test]
async fn a_failing_bound_target_is_abandoned_by_soft_stickiness() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let system = "你是项目 Delta 的编码助手";
    assert_eq!(chat(&akhub, small_body(system, "首问")).await.status(), 200);

    // 让 X 从此刻起每次都 500。软粘性必须让请求落到 Y 上并成功。
    x.fallback(Behavior::Status(500, None));
    for round in 0..6 {
        let body = small_body(system, &format!("第 {round} 轮"));
        assert_eq!(
            chat(&akhub, body).await.status(),
            200,
            "绑定目标失败时必须能换到健康账号"
        );
    }
    assert!(
        y.requests() >= 6,
        "健康的账号必须接到全部流量（Y={}）",
        y.requests()
    );
}

#[tokio::test]
async fn a_sticky_request_waits_for_a_busy_target_according_to_its_budget() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wired_x = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50).limits(one_slot()),
    )
    .await;
    let wired_y = wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50).limits(one_slot()),
    )
    .await;

    let system = "你是项目 Beta 的编码助手";
    assert_eq!(
        chat(&akhub, strong_bulky_body(system, "首问", "beta"))
            .await
            .status(),
        200
    );
    let (bound, other) = bound_side(&x, &y);
    let bound_wired = if std::ptr::eq(bound, &x) {
        &wired_x
    } else {
        &wired_y
    };

    // 占住绑定目标的唯一名额。30 KB 的请求愿意等 12 秒，绝不立刻换号。
    let held = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &bound_wired.account_id,
                key_id: None,
                target_id: &bound_wired.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap();
    let waiting = tokio::spawn(chat(&akhub, strong_bulky_body(system, "大请求", "beta")));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!waiting.is_finished(), "粘性请求应当在原目标的队列里等待");
    assert_eq!(other.requests(), 0, "等待期间不能换号");
    drop(held);
    assert_eq!(waiting.await.unwrap().status(), 200);
    assert_eq!(bound.requests(), 2);

    // 小请求的等待预算是 0：重建缓存几乎不花钱，直接换号并重绑（§10.3）。
    let _held = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &bound_wired.account_id,
                key_id: None,
                target_id: &bound_wired.target_id,
            },
            akhub::health::AdmissionLimits {
                account: one_slot(),
                key: Limits::default(),
                target: Limits::default(),
            },
            0,
        )
        .unwrap();
    let started = Instant::now();
    assert_eq!(
        chat(&akhub, strong_body(system, "小请求", "beta"))
            .await
            .status(),
        200
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(other.requests(), 1);
    // 绑定已经挪到新目标：原目标空出来之后也不再抢回。
    drop(_held);
    assert_eq!(
        chat(&akhub, strong_body(system, "又一个小请求", "beta"))
            .await
            .status(),
        200
    );
    assert_eq!(other.requests(), 2);
    assert_eq!(bound.requests(), 2);
}

#[tokio::test]
async fn a_sticky_request_honours_retry_after_within_its_budget() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let system = "你是项目 Gamma 的编码助手";
    assert_eq!(
        chat(&akhub, strong_bulky_body(system, "首问", "gamma"))
            .await
            .status(),
        200
    );
    let (bound, other) = bound_side(&x, &y);

    // Retry-After 1 秒 ≤ 12 秒预算：原地等待并重试同一目标（§10.3）。
    bound.script([Behavior::Status(429, Some(1))]);
    let started = Instant::now();
    assert_eq!(
        chat(&akhub, strong_bulky_body(system, "大请求", "gamma"))
            .await
            .status(),
        200
    );
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "必须真的等过 Retry-After"
    );
    assert_eq!(bound.requests(), 3, "429 之后应当重试同一目标");
    assert_eq!(other.requests(), 0);

    // 小请求预算为 0，Retry-After 等不起：立即换号。
    bound.script([Behavior::Status(429, Some(1))]);
    let started = Instant::now();
    assert_eq!(
        chat(&akhub, strong_body(system, "小请求", "gamma"))
            .await
            .status(),
        200
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(bound.requests(), 4);
    assert_eq!(other.requests(), 1);
}

// ------------------------------------------------------------ 流式切换边界

#[tokio::test]
async fn an_error_event_before_content_switches_but_a_delta_does_not() {
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let anthropic = Protocol::AnthropicMessages;
    wire_target(
        &akhub,
        TargetSpec::new("A", &a.base_url, anthropic, "claude", "claude-up", 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("B", &b.base_url, anthropic, "claude", "claude-up", 50),
    )
    .await;
    let body = json!({"model": "claude", "stream": true, "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]});

    // 只收到开始标记与错误事件：上游还没产生任何成本，可以切换（§13.4）。
    a.script([Behavior::StreamErrorEvent]);
    let response = messages(&akhub, body.clone()).await;
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    assert!(text.contains("content_block_delta"), "{text}");
    assert!(
        !text.contains("overloaded_error"),
        "错误事件不该泄漏给客户端：{text}"
    );
    assert_eq!(a.requests(), 1);
    assert_eq!(b.requests(), 1);

    // 已经送出语义增量后中断：禁止拼接第二个上游。中断要在错误事件**之前**补一帧
    // 带用量的帧：下游 sub2api / newapi 读到错误就停止解析，排在后面的用量帧永远
    // 进不了计费统计。补帧不带终止信号（不补 message_stop）：那会与错误自相矛盾。
    a.script([Behavior::StreamThenAbort]);
    let response = messages(&akhub, body).await;
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap_or_default();
    let usage_at = text.find(r#""usage":"#);
    let error_at = text.find(r#""type":"error""#);
    assert!(
        usage_at.is_some() && error_at.is_some() && usage_at < error_at,
        "用量帧必须排在错误事件之前：{text}"
    );
    // 错误之后照上游 newapi 的做法补协议终止帧，下游靠它清掉"非计费错误"标记。
    let stop_at = text.find("message_stop");
    assert!(
        stop_at.is_some() && error_at < stop_at,
        "错误之后必须补 message_stop：{text}"
    );
    assert_eq!(a.requests(), 2);
    assert_eq!(b.requests(), 1, "第一个语义事件之后不得切换");
}

// ------------------------------------------------------------ 熔断范围

/// 401 只停**那一把 Key**，429 只停那个模型（§4.2.1、§12.1）。
///
/// 这是 Key 池带来的行为修正：单 Key 账号里账号与 Key 的作用域恰好重合，表现
/// 与"一 Key 一账号"时代一致；多 Key 账号里一把 Key 被封不该让整号停摆。
///
/// 判定要连续确认两次（§12.3）：单次 401 不得把 Key 钉死，所以这里打两次。
#[tokio::test]
async fn an_invalid_key_pauses_that_key_but_a_429_only_the_model() {
    let up1 = FakeUpstream::spawn().await;
    let up2 = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a1 = wire_target(
        &akhub,
        TargetSpec::new("A1", &up1.base_url, CHAT, "glm-4.6", "glm-4.6", 100),
    )
    .await;
    wire_extra_target(&akhub, &a1.account_id, "glm-4.5", "glm-4.5").await;
    let a2 = wire_target(
        &akhub,
        TargetSpec::new("A2", &up2.base_url, CHAT, "glm-4.6", "glm-4.6", 50),
    )
    .await;
    wire_extra_target(&akhub, &a2.account_id, "glm-4.5", "glm-4.5").await;

    // 401 连续两次证明这把 Key 失效。第一次只是一次怀疑：同账号的另一个模型
    // 照常发上游；第二次确认之后，整个账号（它的每一把 Key 都已被判失效）不再
    // 被尝试。
    up1.script([Behavior::Status(401, None), Behavior::Status(401, None)]);
    for model in ["glm-4.6", "glm-4.5"] {
        assert_eq!(
            chat(&akhub, json!({"model": model, "messages": []}))
                .await
                .status(),
            200
        );
    }
    assert_eq!(
        (up1.requests(), up2.requests()),
        (2, 2),
        "第二次确认之前，账号还在被尝试"
    );
    assert_eq!(
        chat(&akhub, json!({"model": "glm-4.5", "messages": []}))
            .await
            .status(),
        200
    );
    assert_eq!(
        (up1.requests(), up2.requests()),
        (2, 3),
        "Key 失效的账号不该再被尝试"
    );
    // 这条断言刻意**带上凭据**：401 归因到具体哪把 Key，查它就必须报失效。
    // 不填 key_id 的查询问的是账号级状态，那把 Key 坏了不影响账号本身。
    // 凭据快照里的归类键必须与测试自己算出来的摘要一致：不一致就意味着
    // "换一次部署就丢掉全部熔断状态"（§4.2.1）。
    let pool = akhub.state.runtime.credentials.current();
    let keys: Vec<_> = pool
        .keys_of(&a1.account_id)
        .iter()
        .map(|k| (k.credential_digest.clone(), k.enabled))
        .collect();
    assert_eq!(
        keys,
        vec![(a1.credential_digest.clone(), true)],
        "凭据快照里应当有且只有这把 Key"
    );
    let key_id = Caller {
        account_id: &a1.account_id,
        key_id: Some(&a1.credential_digest),
        target_id: &a1.target_id,
    };
    assert_eq!(
        akhub.state.runtime.health.check(key_id, Limits::default()),
        Err(Unavailable::KeyInvalid)
    );

    // 管理员换了凭据：硬停解除。
    akhub
        .state
        .runtime
        .health
        .clear_account_faults(&a1.account_id);
    assert!(
        akhub
            .state
            .runtime
            .health
            .check(key_id, Limits::default())
            .is_ok(),
        "换过凭据之后这把 Key 必须重新可用"
    );

    // 429 只影响"账号 + 模型"：另一个模型照常走原账号（§12.3）。先清掉 401
    // 留下的硬停，否则这一轮测的是失效标记而不是限流。
    akhub
        .state
        .runtime
        .health
        .clear_account_faults(&a1.account_id);
    up1.script([Behavior::Status(429, Some(30))]);
    assert_eq!(
        chat(&akhub, json!({"model": "glm-4.6", "messages": []}))
            .await
            .status(),
        200
    );
    assert_eq!((up1.requests(), up2.requests()), (3, 4));
    assert_eq!(
        chat(&akhub, json!({"model": "glm-4.5", "messages": []}))
            .await
            .status(),
        200
    );
    assert_eq!((up1.requests(), up2.requests()), (4, 4));
}

#[tokio::test]
async fn a_run_of_faults_trips_the_breaker_and_the_next_request_skips_the_target() {
    let bad = FakeUpstream::spawn().await;
    let good = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &bad.base_url, CHAT, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("B", &good.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    bad.fallback(Behavior::Status(500, None));
    // 没有 system prompt 就没有粘性键：每个请求都独立走阶梯。
    let one_off = json!({"model": MODEL, "messages": [{"role": "user", "content": "u"}]});

    for _ in 0..5 {
        assert_eq!(chat(&akhub, one_off.clone()).await.status(), 200);
    }
    assert_eq!(bad.requests(), 5, "熔断前每次都先试高优先级目标");
    assert_eq!(
        akhub.state.runtime.health.check(
            Caller {
                account_id: &a.account_id,
                key_id: None,
                target_id: &a.target_id
            },
            Limits::default()
        ),
        Err(Unavailable::Cooling)
    );
    // 熔断后不再碰它：请求直接落到下一层。
    assert_eq!(chat(&akhub, one_off).await.status(), 200);
    assert_eq!(bad.requests(), 5);
    assert_eq!(good.requests(), 6);
}

// ------------------------------------------------------------ 倍率门

fn snapshot(
    account_id: &str,
    multiplier: &str,
    status: Status,
    stale_since: Option<i64>,
) -> MultiplierSnapshotRow {
    MultiplierSnapshotRow {
        account_id: account_id.into(),
        multiplier: Multiplier::parse(multiplier).unwrap(),
        source: MultiplierMode::Sub2Api,
        status: status.as_str().into(),
        observed_at: None,
        // 刚刷新过：超过一个刷新间隔的快照重启后不再被当作新鲜（§11.4）。
        refreshed_at: akhub::storage::now_unix(),
        stale_since,
        last_error: None,
    }
}

#[tokio::test]
async fn stale_multipliers_stay_usable_until_the_grace_period_ends() {
    let upstream = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &upstream.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Sub2Api, "0.5"),
    )
    .await;
    let now = akhub::storage::now_unix();

    // 还没刷新过：用手填值顶着，可用但已在宽限期内。
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);

    // 过期 30 分钟、余量充足（0.5 / 1）：仍在 60 分钟宽限期内。
    akhub
        .state
        .store
        .upsert_multiplier_snapshot(&snapshot(
            &a.account_id,
            "0.5",
            Status::Stale,
            Some(now - 30 * 60),
        ))
        .await
        .unwrap();
    akhub.state.reseed_multipliers().await.unwrap();
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);

    // 过期 2 小时：宽限期结束，硬停，且不可重试。
    akhub
        .state
        .store
        .upsert_multiplier_snapshot(&snapshot(
            &a.account_id,
            "0.5",
            Status::Stale,
            Some(now - 2 * 3600),
        ))
        .await
        .unwrap();
    akhub.state.reseed_multipliers().await.unwrap();
    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 403);
    assert!(!response.headers().contains_key("retry-after"));
    assert_eq!(error_code(response).await, "multiplier_unknown");

    // 余量不足 10%（0.95 / 1）：刷新一失败就立即硬停。
    akhub
        .state
        .store
        .upsert_multiplier_snapshot(&snapshot(
            &a.account_id,
            "0.95",
            Status::Stale,
            Some(now - 1),
        ))
        .await
        .unwrap();
    akhub.state.reseed_multipliers().await.unwrap();
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 403);

    // 刷新恢复：自动恢复调度，不需要手动启用（§11.4）。
    akhub
        .state
        .store
        .upsert_multiplier_snapshot(&snapshot(&a.account_id, "0.5", Status::Known, None))
        .await
        .unwrap();
    akhub.state.reseed_multipliers().await.unwrap();
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);
    assert_eq!(upstream.requests(), 3);
}

fn refresh_context(akhub: &Akhub) -> refresh::Context {
    refresh::Context {
        store: akhub.state.store.clone(),
        cipher: akhub.state.cipher.clone(),
        upstream: akhub.state.upstream.clone(),
        registry: Arc::clone(&akhub.state.runtime.multipliers),
    }
}

fn billing(multiplier: f64) -> Value {
    json!({
        "object": "billing",
        "version": 1,
        "scope": "key",
        "effective_multiplier": multiplier,
        "observed_at": 1_700_000_000,
    })
}

#[tokio::test]
async fn sub2api_probe_results_drive_the_multiplier_gate() {
    let upstream = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &upstream.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Sub2Api, "1"),
    )
    .await;
    let account = akhub.state.store.list_accounts().await.unwrap().remove(0);
    let context = refresh_context(&akhub);
    let now = akhub::storage::now_unix();

    upstream.set_billing(Some(billing(0.5)));
    let stats = refresh::run_round(&context, &[&account], now).await;
    assert_eq!((stats.attempted, stats.failed), (1, 0));
    let effective =
        akhub
            .state
            .runtime
            .multipliers
            .view()
            .effective(&account, Multiplier::ONE, now);
    assert_eq!(effective.status, Status::Known);
    assert_eq!(effective.value, Multiplier::parse("0.5").unwrap());
    let probe = upstream.seen.lock().unwrap().last().unwrap().clone();
    assert_eq!(probe.path, "/v1/sub2api/billing");
    assert_eq!(
        probe.headers["authorization"],
        format!("Bearer {}", a.api_key)
    );

    // 上游改价到 1.5，超过分组上限 1：硬停，且不可重试（§11.5）。
    upstream.set_billing(Some(billing(1.5)));
    refresh::run_round(&context, &[&account], now).await;
    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 403);
    assert_eq!(error_code(response).await, "multiplier_exceeded");

    // 价格回落：自动恢复。
    upstream.set_billing(Some(billing(0.5)));
    refresh::run_round(&context, &[&account], now).await;
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);

    // 探针失败：保留最后已知值并进入宽限期，请求不中断（§11.4）。
    upstream.set_billing(None);
    let stats = refresh::run_round(&context, &[&account], now).await;
    assert_eq!(stats.failed, 1);
    let effective =
        akhub
            .state
            .runtime
            .multipliers
            .view()
            .effective(&account, Multiplier::ONE, now);
    assert_eq!(effective.status, Status::Stale);
    assert_eq!(effective.value, Multiplier::parse("0.5").unwrap());
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);

    // 状态已持久化，重启后从这里继续。
    let rows = akhub.state.store.list_multiplier_snapshots().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "multiplier_stale");
    assert_eq!(rows[0].multiplier, Multiplier::parse("0.5").unwrap());

    // 格式错误的响应同样按失败处理，绝不猜一个默认值。
    upstream.set_billing(Some(
        json!({"object": "billing", "version": 1, "scope": "site", "effective_multiplier": 0.1}),
    ));
    let stats = refresh::run_round(&context, &[&account], now).await;
    assert_eq!(stats.failed, 1, "站点级计费范围回答不了这把 Key 的倍率");
}

#[tokio::test]
async fn new_api_probe_uses_the_groups_endpoint_with_both_credentials() {
    let vip_upstream = FakeUpstream::spawn().await;
    let unknown_upstream = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("vip", &vip_upstream.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::NewApi, "1")
            .new_api("tok-123", "42", None),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "unknown-group",
            &unknown_upstream.base_url,
            CHAT,
            MODEL,
            MODEL,
            50,
        )
        .multiplier(MultiplierMode::NewApi, "1")
        .new_api("tok-456", "43", None),
    )
    .await;
    let accounts = akhub.state.store.list_accounts().await.unwrap();
    let context = refresh_context(&akhub);
    let now = akhub::storage::now_unix();

    let groups_body = json!({
        "success": true,
        "data": {
            "default": {"ratio": 1, "desc": "默认"},
            "vip": {"ratio": 0.3, "desc": "VIP"},
        },
    });
    vip_upstream.set_groups(Some(groups_body.clone()));
    vip_upstream.set_token_search(Some(json!({
        "success": true,
        "data": {"items": [{"id": 7, "group": "vip"}]}
    })));
    unknown_upstream.set_groups(Some(groups_body));
    let stats = refresh::run_round(&context, &accounts.iter().collect::<Vec<_>>(), now).await;
    assert_eq!(stats.failed, 0);

    let view = akhub.state.runtime.multipliers.view();
    assert_eq!(
        view.effective(&accounts[0], Multiplier::ONE, now).value,
        Multiplier::parse("0.3").unwrap()
    );
    // 不知道自己在哪一档时取最高倍率：把成本估高才是安全方向。
    assert_eq!(
        view.effective(&accounts[1], Multiplier::ONE, now).value,
        Multiplier::ONE
    );

    let vip_probes: Vec<_> = vip_upstream
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|seen| seen.path == "/api/user/self/groups")
        .cloned()
        .collect();
    assert_eq!(vip_probes.len(), 1);
    assert_eq!(vip_probes[0].headers["new-api-user"], "42");
    // 访问令牌直接放在 Authorization 里，不是推理用的 sk-xxx（§11.2）。
    assert_eq!(vip_probes[0].headers["authorization"], "tok-123");

    let unknown_probes: Vec<_> = unknown_upstream
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|seen| seen.path == "/api/user/self/groups")
        .cloned()
        .collect();
    assert_eq!(unknown_probes.len(), 1);
    assert_eq!(unknown_probes[0].headers["new-api-user"], "43");

    // 令牌过期：探针失败，进入宽限期，错误原因可见但不含凭据。
    vip_upstream.set_groups(Some(json!({"success": false, "message": "unauthorized"})));
    unknown_upstream.set_groups(Some(json!({"success": false, "message": "unauthorized"})));
    let stats = refresh::run_round(&context, &accounts.iter().collect::<Vec<_>>(), now).await;
    assert_eq!(stats.failed, 2);
    let view = akhub.state.runtime.multipliers.view();
    let (_, entry) = view
        .entries()
        .find(|(id, _)| **id == accounts[0].id)
        .unwrap();
    let error = entry.last_error.clone().unwrap();
    assert!(error.contains("unauthorized"), "{error}");
    assert!(!error.contains("tok-123"));
}

/// 管理接口是**站点级**的：Base URL 末尾的 `/v1` 属于推理端点，必须剥掉。
///
/// 现场症状（2026-09-21 迁移后的实测）：账号 Base URL 按面板约定填成
/// `https://mirageai.vip/v1`，New API 探针于是每一轮都在打
/// `/v1/api/user/self/groups` —— 那是上游**推理网关**的 404，不是"这个站不认
/// 这个接口"。探针如实报"倍率探测失败：探针返回 HTTP 404"，识别动作也会因为
/// 两个候选都 404 而误判成"两种接口都不认"。真正该打的是 `/api/user/self/groups`。
#[tokio::test]
async fn probe_endpoints_do_not_inherit_the_inference_version_segment() {
    let upstream = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    // 与现场一致：Base URL 带上推理端点需要的版本段。
    let base_url = format!("{}/v1", upstream.base_url);
    wire_target(
        &akhub,
        TargetSpec::new("带版本段", &base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Sub2Api, "1"),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("带版本段-NewAPI", &base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::NewApi, "1")
            .new_api("tok-123", "42", None),
    )
    .await;
    let accounts = akhub.state.store.list_accounts().await.unwrap();
    let context = refresh_context(&akhub);
    let now = akhub::storage::now_unix();

    upstream.set_billing(Some(billing(0.5)));
    upstream.set_groups(Some(
        json!({"success": true, "data": {"vip": {"ratio": 0.3}}}),
    ));
    let stats = refresh::run_round(&context, &accounts.iter().collect::<Vec<_>>(), now).await;
    assert_eq!(
        (stats.attempted, stats.failed),
        (2, 0),
        "带 /v1 的 Base URL 不该影响探测"
    );

    let paths: Vec<String> = upstream
        .seen
        .lock()
        .unwrap()
        .iter()
        .map(|seen| seen.path.clone())
        .collect();
    assert!(
        paths.contains(&"/v1/sub2api/billing".to_string()),
        "{paths:?}"
    );
    assert!(
        paths.contains(&"/api/user/self/groups".to_string()),
        "版本段必须剥掉，不能拼出 /v1/api/user/self/groups：{paths:?}"
    );

    // 404 也许只是地址拼错了。错误文本里要给出**实际请求的地址**，否则管理员
    // 只能看到一句"探针返回 HTTP 404"，无从判断该改上游还是改 Base URL。
    let mut stray = accounts
        .iter()
        .find(|a| a.multiplier_mode == MultiplierMode::Sub2Api)
        .unwrap()
        .clone();
    stray.management_url = Some(format!("{}/v9", upstream.base_url));
    akhub
        .state
        .store
        .update_account(&stray, None)
        .await
        .unwrap();
    let stats = refresh::run_round(&context, &[&stray], now).await;
    assert_eq!(stats.failed, 1);
    let view = akhub.state.runtime.multipliers.view();
    let (_, entry) = view.entries().find(|(id, _)| **id == stray.id).unwrap();
    let error = entry.last_error.clone().unwrap();
    assert!(error.contains("404"), "{error}");
    assert!(
        error.contains("/v9/v1/sub2api/billing"),
        "错误里要带实际请求的地址：{error}"
    );
}

#[tokio::test]
async fn a_systemic_probe_failure_extends_every_grace_period() {
    let upstream = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    // 两个薄余量账号：正常情况下刷新一失败就立即硬停。
    for name in ["A", "B"] {
        wire_target(
            &akhub,
            TargetSpec::new(name, &upstream.base_url, CHAT, MODEL, MODEL, 50)
                .multiplier(MultiplierMode::Sub2Api, "0.95"),
        )
        .await;
    }
    let accounts = akhub.state.store.list_accounts().await.unwrap();
    let context = refresh_context(&akhub);
    let now = akhub::storage::now_unix();

    upstream.set_billing(Some(billing(0.95)));
    refresh::run_round(&context, &accounts.iter().collect::<Vec<_>>(), now).await;
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);

    // 两个账号同一轮全部失败：判定为探针侧故障，宽限期统一延长到 60 分钟。
    upstream.set_billing(None);
    let stats = refresh::run_round(&context, &accounts.iter().collect::<Vec<_>>(), now).await;
    assert_eq!(stats.failed, 2);
    let view = akhub.state.runtime.multipliers.view();
    assert!(view.systemic_failure(now));
    assert_eq!(
        view.effective(&accounts[0], Multiplier::ONE, now + 30 * 60)
            .status,
        Status::Stale,
        "探针自己坏了不该把整个网关打死"
    );
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);
}

// ------------------------------------------------------------ 重启恢复

#[tokio::test]
async fn sticky_bindings_and_perf_snapshots_survive_a_restart() {
    let x = FakeUpstream::spawn().await;
    let y = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wired_x = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let wired_y = wire_target(
        &akhub,
        TargetSpec::new("Y", &y.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let system = "你是项目 Delta 的编码助手";
    for round in 0..25 {
        let body = strong_body(system, &format!("第 {round} 轮"), "delta");
        assert_eq!(chat(&akhub, body).await.status(), 200);
    }
    let (bound, other) = bound_side(&x, &y);
    assert_eq!(bound.requests(), 25);
    let bound_target = if std::ptr::eq(bound, &x) {
        &wired_x.target_id
    } else {
        &wired_y.target_id
    };
    let dimension = Dimension {
        protocol: CHAT,
        streaming: false,
    };
    assert!(
        akhub
            .state
            .runtime
            .perf
            .stats(bound_target, dimension)
            .is_warm(akhub::storage::now_unix())
    );

    // 60 秒快照任务的工作在关闭前也会做一次。
    akhub::app::tasks::flush_snapshots(&akhub.state).await;

    // "重启"：同一数据目录上再起一个进程。
    let restarted = AppState::bootstrap(akhub.data_dir(), Settings::default())
        .await
        .unwrap();
    assert_eq!(restarted.runtime.sticky.len(), 1, "粘性绑定重启后恢复");
    let stats = restarted.runtime.perf.stats(bound_target, dimension);
    assert!(
        stats.is_warm(akhub::storage::now_unix()),
        "评分从快照继续，不从零开始（有效样本 {}）",
        stats.effective_samples(akhub::storage::now_unix())
    );
    assert_eq!(stats.samples, 25);

    // 同一个强身份会话重启后仍打到原目标（§26.7）。
    let base_url = serve(Arc::clone(&restarted)).await;
    assert_eq!(
        chat_at(
            &base_url,
            &akhub.key,
            strong_body(system, "重启后", "delta")
        )
        .await
        .status(),
        200
    );
    assert_eq!(bound.requests(), 26);
    assert_eq!(other.requests(), 0);

    // 超过 24 小时的性能快照与超过 1 小时的粘性绑定都被丢弃。
    sqlx::query("UPDATE target_perf_snapshot SET updated_at = 0")
        .execute(akhub.state.store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE sticky_bindings SET last_used_at = 0")
        .execute(akhub.state.store.pool())
        .await
        .unwrap();
    let stale = AppState::bootstrap(akhub.data_dir(), Settings::default())
        .await
        .unwrap();
    assert!(
        !stale
            .runtime
            .perf
            .stats(bound_target, dimension)
            .is_warm(akhub::storage::now_unix())
    );
    assert_eq!(stale.runtime.sticky.len(), 0);
}

/// 全部目标都不合格时，请求记录里必须留下**每个目标为什么不合格**（§24.1）。
///
/// 现场（2026-10-24，ccmax）：组内只有两个账号启用，两个被上游 502 同时打进冷却，
/// 75 条 503 全部 `attempts=0`、`filter_summary`/`filter_details` 皆 NULL。事后
/// 只能靠一条挤进过计划的 200 记录反推原因——这正是"记录里没有原因"的代价。
#[tokio::test]
async fn a_rejected_request_records_why_every_target_was_filtered() {
    let x = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    let wired = wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;
    // 把唯一的账号停用：一个目标都不合格，请求在 plan() 里就失败，绝不发往上游。
    let account = akhub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired.account_id)
        .unwrap();
    akhub
        .state
        .store
        .update_account(
            &akhub::domain::Account {
                enabled: false,
                ..account
            },
            None,
        )
        .await
        .unwrap();
    akhub.state.reload_config().await.unwrap();

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 503);
    assert_eq!(x.requests(), 0, "没有合格目标时绝不该把请求打到上游");

    let mut records = Vec::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        records = akhub.state.store.list_request_records(10, 0).await.unwrap();
        if !records.is_empty() {
            break;
        }
    }
    let record = records.first().expect("失败也要留一条请求记录");
    assert_eq!(record.error_code.as_deref(), Some("no_eligible_target"));
    assert_eq!(record.attempts, 0);
    assert_eq!(
        record.filter_summary.as_deref(),
        Some("已停用×1"),
        "计划直接失败时，过滤原因也必须入库：{record:?}"
    );
    let details = record.filter_details.as_deref().unwrap_or_default();
    assert!(details.contains("已停用"), "要有具体说明：{details}");
}

#[tokio::test]
async fn request_records_capture_scheduling_telemetry() {
    let x = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;

    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 200);

    let mut records = Vec::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        records = akhub.state.store.list_request_records(10, 0).await.unwrap();
        if records.len() == 2 {
            break;
        }
    }
    assert_eq!(records.len(), 2);
    // 列表按时间倒序；同一秒内按写入顺序倒序，后完成的在前。
    let latest = &records[0];
    assert_eq!(latest.attempts, 1);
    assert!(latest.sticky_hit, "第二个请求应当命中粘性");
    assert!(!records[1].sticky_hit, "第一个请求是首次绑定，不算命中");
    assert_eq!(
        latest.effective_multiplier,
        Some(Multiplier::parse("0.5").unwrap())
    );
    // 成本反事实基准只能在请求发生时记录（§11.6）。
    assert_eq!(
        latest.cheapest_multiplier,
        Some(Multiplier::parse("0.5").unwrap())
    );
    assert_eq!(
        latest.dearest_multiplier,
        Some(Multiplier::parse("0.5").unwrap())
    );
    // §24.1 的诊断字段：倍率来源、额度状态、候选过滤原因、选中的层。
    assert_eq!(latest.multiplier_source.as_deref(), Some("manual"));
    assert_eq!(latest.quota_status.as_deref(), Some("active"));
    assert_eq!(latest.selected_layer, Some(50), "目标在优先级 50 这一层");
    assert_eq!(
        latest.filter_summary.as_deref(),
        Some("无"),
        "唯一目标全合格时不该有过滤原因"
    );
    // 会话粘性：这几个要素齐全才能解释"这次为什么换了号"（§24.1）。
    // latest 是命中的那一条，records[1] 是首次绑定（没绑定可等）。
    assert!(
        latest.sticky_wait_ms.is_some(),
        "粘性命中的记录要写下等待时长"
    );
    assert!(
        latest.sticky_freshness.is_some(),
        "粘性命中的记录要写下缓存新鲜度系数"
    );
    assert!(
        records[1].sticky_wait_ms.is_none(),
        "首次绑定没有可复用的绑定，不该有粘性等待"
    );
    assert!(records[1].sticky_freshness.is_none());
}

#[tokio::test]
async fn admissions_settle_correctly_through_the_public_api() {
    // 健康状态机的公开接口在网关之外也要能独立使用（后台"测试"按钮会用到）。
    let akhub = spawn_akhub().await;
    let admission = akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: "acc",
                key_id: None,
                target_id: "tgt",
            },
            Limits::default(),
            0,
        )
        .unwrap();
    admission.settle(Outcome::Success, Some(10));
    assert!(
        akhub
            .state
            .runtime
            .health
            .check(
                Caller {
                    account_id: "acc",
                    key_id: None,
                    target_id: "tgt"
                },
                Limits::default()
            )
            .is_ok()
    );
}

/// 软亲和下 `sticky_hit` 会高估粘性：必须在记录里补一个"到底粘住了没有"
/// 的字段（§24.1）。
///
/// 现场（AwsClaude / opus-5-5，2026-10-25）：`sticky_hit` 看着 82.8%，可实测
/// 相邻请求仍有 35% 换了账号。原因是软亲和路径在**重新抽签之前**就把
/// `sticky_hit` 置位了——它只说明"找到了一条绑定"，不说明"用上了它"。
///
/// 现场（AwsClaude / opus-5-5，2026-10-25）：`sticky_hit` 看着 82.8%，可实测
/// 相邻请求仍有 35% 换了账号。补上 `sticky_kept` 之后，
/// `hit=true, kept=false` 才让"有绑定但被抽签抽走了"第一次可见。
#[tokio::test]
async fn a_soft_affinity_hit_records_whether_the_binding_was_actually_kept() {
    let x = FakeUpstream::spawn().await;
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("X", &x.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;

    // 同一个稳定前缀连发两次：第一次建绑定，第二次命中软亲和。
    let body = small_body("s", "hi");
    for _ in 0..2 {
        let response = chat(&akhub, body.clone()).await;
        assert_eq!(response.status(), 200);
    }

    let mut records = Vec::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        records = akhub.state.store.list_request_records(10, 0).await.unwrap();
        if records.len() >= 2 {
            break;
        }
    }
    assert!(
        records.len() >= 2,
        "两次请求都要留下记录：{}",
        records.len()
    );
    // 记录按时间倒序：latest 是第二次。
    let latest = &records[0];
    assert!(latest.sticky_hit, "同一前缀第二次应当命中软亲和");
    assert_eq!(
        latest.sticky_kept,
        Some(true),
        "只有一个候选时，绑定目标必然被用上：{latest:?}"
    );
    // 第一次请求还没有绑定，不该记 kept。
    assert_eq!(records[1].sticky_kept, None, "首次请求没有绑定可谈");
}

/// 请求记录里的配置版本必须是**请求进入网关那一刻**的版本（§24.1）。
///
/// 现场（2026-10-25 09:15–09:18）：同一秒内并存的记录带着两个版本号 v=2 与 v=3。
/// 原因是 `record_for()` 在**结算时**才读 `config.current().version`，而一次请求
/// 最长能跑两百多秒、跨过任意多次配置变更。这个字段存在的全部意义就是回答
/// "这条请求用的是哪份配置"，结算时读等于回答"结束时是哪份"，答非所问。
#[tokio::test]
async fn the_recorded_config_version_is_the_one_the_request_started_with() {
    let upstream = FakeUpstream::spawn().await;
    // 上游挂住，好让请求在途期间推进配置版本。
    upstream.script([Behavior::Hang]);
    let akhub = spawn_akhub().await;
    wire_target(
        &akhub,
        TargetSpec::new("slow", &upstream.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let entered = akhub.state.config.version();

    let request = tokio::spawn(chat(
        &akhub,
        json!({"model": MODEL, "messages": [{"role": "user", "content": "in flight"}]}),
    ));
    upstream.wait_for_requests(1).await;

    // 请求在途：一次管理端写入把修订号推到入口版本之后。
    akhub
        .state
        .write_config(
            akhub::config::Revision::Any,
            async |_| -> anyhow::Result<()> { Ok(()) },
        )
        .await
        .unwrap();
    let after_reload = akhub.state.config.version();
    assert!(
        after_reload > entered,
        "管理端写入后版本必须前进：{entered} → {after_reload}"
    );

    upstream.release();
    assert_eq!(request.await.unwrap().status(), 200);

    let mut records = Vec::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        records = akhub.state.store.list_request_records(10, 0).await.unwrap();
        if !records.is_empty() {
            break;
        }
    }
    assert_eq!(records.len(), 1, "请求记录未落盘");
    assert_eq!(
        records[0].config_version,
        Some(entered as i64),
        "记录必须是入口时的版本 {entered}，不能是在途重载之后的 {after_reload}"
    );
}

/// 分组内全部账号均处于结构性 403 / 瞬时 503 冷却时，新请求进来不应直接拒回 503，
/// 而应挨个尝试直到找到已经恢复正常的账号，并将其立刻治愈为健康状态。
#[tokio::test]
async fn all_unhealthy_accounts_are_swept_sequentially_until_one_recovers() {
    let dead_403 = FakeUpstream::spawn().await;
    dead_403.fallback(Behavior::Status(503, None));
    let recovered_403 = FakeUpstream::spawn().await; // 默认 200（模拟站点已恢复）
    let dead_503 = FakeUpstream::spawn().await;
    dead_503.fallback(Behavior::Status(503, None));

    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("mdkj-1", &dead_403.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let b = wire_target(
        &akhub,
        TargetSpec::new("mdkj-2", &recovered_403.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let c = wire_target(
        &akhub,
        TargetSpec::new("kedaya", &dead_503.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // A、B 全部打入结构性 403 冷却，C 打入瞬时 503 冷却
    for w in [&a, &b] {
        for _ in 0..2 {
            akhub
                .state
                .runtime
                .health
                .try_admit(
                    Caller {
                        account_id: &w.account_id,
                        key_id: None,
                        target_id: &w.target_id,
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(Outcome::StructuralFault, None);
        }
    }
    for _ in 0..5 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &c.account_id,
                    key_id: None,
                    target_id: &c.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::Fault, None);
    }

    // 第一笔请求进来：不能直接 0ms 拒绝，必须挨个尝试并命中已恢复的 B 返回 200
    let first = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(first.status(), 200, "全员冷却但 B 已恢复，应挨个尝试并成功");
    assert_eq!(recovered_403.requests(), 1);
    assert_eq!(
        akhub.state.runtime.health.check(
            Caller {
                account_id: &b.account_id,
                key_id: None,
                target_id: &b.target_id,
            },
            Limits::default()
        ),
        Ok(()),
        "B 试探成功后必须立刻治愈"
    );

    // 第二笔请求：B 已恢复健康，直接路由到 B，不再打仍处冷却的 A 和 C
    let dead_a_before = dead_403.requests();
    let dead_c_before = dead_503.requests();
    let second = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(second.status(), 200);
    assert_eq!(recovered_403.requests(), 2);
    assert_eq!(dead_403.requests(), dead_a_before);
    assert_eq!(dead_503.requests(), dead_c_before);
}

/// 分组内全部账号均处于冷却/Key 失效且上游确实仍全部失败时，必须把所有账号挨个试完才返回 503。
#[tokio::test]
async fn all_unhealthy_accounts_are_all_tried_before_returning_503() {
    let u1 = FakeUpstream::spawn().await;
    let u2 = FakeUpstream::spawn().await;
    let u3 = FakeUpstream::spawn().await;
    u1.fallback(Behavior::Status(503, None));
    u2.fallback(Behavior::Status(503, None));
    u3.fallback(Behavior::Status(401, None));

    let akhub = spawn_akhub().await;
    let t1 = wire_target(
        &akhub,
        TargetSpec::new("A1", &u1.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let t2 = wire_target(
        &akhub,
        TargetSpec::new("A2", &u2.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let t3 = wire_target(
        &akhub,
        TargetSpec::new("A3", &u3.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // t1: 403 结构性冷却；t2: 503 瞬时冷却；t3: KeyInvalid 硬停
    for _ in 0..2 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &t1.account_id,
                    key_id: None,
                    target_id: &t1.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::StructuralFault, None);
    }
    for _ in 0..5 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &t2.account_id,
                    key_id: None,
                    target_id: &t2.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::Fault, None);
    }
    let creds = akhub.state.runtime.credentials.current();
    let t3_digest = creds.keys_of(&t3.account_id)[0].credential_digest.clone();
    drop(creds);
    for _ in 0..2 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &t3.account_id,
                    key_id: Some(t3_digest.as_str()),
                    target_id: &t3.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::KeyInvalid, None);
    }

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 503);
    assert_eq!(u1.requests(), 1, "t1 必须被试探 1 次");
    assert_eq!(u2.requests(), 1, "t2 必须被试探 1 次");
    assert_eq!(u3.requests(), 1, "t3（KeyInvalid）也必须被试探 1 次");
}

/// 分组内有超过常规尝试上限（10 > 8）个账号且全部处于冷却时，兜底试探应持续遍历直到命中唯一恢复的账号。
#[tokio::test]
async fn fallback_sweep_tries_all_targets_beyond_normal_attempt_cap() {
    let akhub = spawn_akhub().await;
    let mut upstreams = Vec::new();
    let mut wired = Vec::new();
    for i in 0..10 {
        let up = FakeUpstream::spawn().await;
        if i < 9 {
            up.fallback(Behavior::Status(503, None));
        }
        // 将前 9 个失败目标优先级设为高于第 10 个恢复目标，确保第 10 个固定排在最后尝试
        let priority = if i < 9 { 60 } else { 50 };
        let w = wire_target(
            &akhub,
            TargetSpec::new(&format!("T{i}"), &up.base_url, CHAT, MODEL, MODEL, priority),
        )
        .await;
        for _ in 0..2 {
            akhub
                .state
                .runtime
                .health
                .try_admit(
                    Caller {
                        account_id: &w.account_id,
                        key_id: None,
                        target_id: &w.target_id,
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(Outcome::StructuralFault, None);
        }
        upstreams.push(up);
        wired.push(w);
    }

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(
        response.status(),
        200,
        "10 个全冷却目标中仅有 1 个恢复时，兜底遍历不应在第 8 个被截断"
    );
    for up in &upstreams[..9] {
        assert_eq!(up.requests(), 1, "前 9 个失败目标必须确定地先各被试探 1 次");
    }
    assert_eq!(
        upstreams[9].requests(),
        1,
        "唯一恢复的第 10 个账号必须被命中"
    );
    let _ = wired;
}

/// 当目标 A 处于目标冷却且其 Key 正好达到并发上限时，不得因 Key 级 `ConcurrencyFull`
/// 掩盖目标冷却而阻止同组其他冷却但已恢复的账号 B 进入兜底遍历。
#[tokio::test]
async fn cooling_target_with_busy_key_does_not_block_fallback_sweep_to_other_targets() {
    let up_a = FakeUpstream::spawn().await;
    up_a.fallback(Behavior::Status(503, None));
    let up_b = FakeUpstream::spawn().await;

    let akhub = spawn_akhub().await;
    let a = wire_target(
        &akhub,
        TargetSpec::new("A", &up_a.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let b = wire_target(
        &akhub,
        TargetSpec::new("B", &up_b.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    // 给 A 的唯一 Key 设置并发上限 = 1 并重载配置
    let one_slot = Limits {
        max_concurrency: Some(1),
        ..Limits::default()
    };
    let a_digest = akhub
        .state
        .runtime
        .credentials
        .current()
        .keys_of(&a.account_id)[0]
        .credential_digest
        .clone();
    let existing_keys = akhub
        .state
        .store
        .list_account_key_rows(&a.account_id)
        .await
        .unwrap();
    let updated_keys: Vec<akhub::storage::store::AccountKeyWrite> = existing_keys
        .into_iter()
        .map(|k| akhub::storage::store::AccountKeyWrite {
            id: k.id,
            label: k.label,
            sealed_key: k.sealed_key,
            credential_digest: a_digest.clone(),
            limits: one_slot,
            enabled: k.enabled,
        })
        .collect();
    akhub
        .state
        .store
        .replace_account_keys(&a.account_id, &updated_keys)
        .await
        .unwrap();
    akhub.state.reload_config().await.unwrap();

    // 把 A、B 都打入结构性 403 冷却
    for w in [&a, &b] {
        for _ in 0..2 {
            akhub
                .state
                .runtime
                .health
                .try_admit(
                    Caller {
                        account_id: &w.account_id,
                        key_id: None,
                        target_id: &w.target_id,
                    },
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(Outcome::StructuralFault, None);
        }
    }

    // 占住 A 的 Key 级唯一并发名额（使其 Key 处于 ConcurrencyFull）
    let _held = akhub
        .state
        .runtime
        .health
        .try_admit_fallback_probe(
            Caller {
                account_id: &a.account_id,
                key_id: Some(a_digest.as_str()),
                target_id: &a.target_id,
            },
            akhub::health::AdmissionLimits {
                key: one_slot,
                ..Default::default()
            },
            0,
        )
        .unwrap();

    // 即使 A 的 Key 并发满且目标 A 冷却，也不得把 A 归为“仅忙”从而阻止 B 进入兜底试探
    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 200);
    assert_eq!(up_b.requests(), 1);
}

/// 兜底试探绝不触碰已停用或超倍率上限的账号。
#[tokio::test]
async fn fallback_sweep_never_touches_disabled_or_over_multiplier_accounts() {
    let disabled_up = FakeUpstream::spawn().await;
    let expensive_up = FakeUpstream::spawn().await;
    let cooling_up = FakeUpstream::spawn().await;
    cooling_up.fallback(Behavior::Status(503, None));

    let akhub = spawn_akhub().await;
    let disabled = wire_target(
        &akhub,
        TargetSpec::new("off", &disabled_up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;
    let _expensive = wire_target(
        &akhub,
        TargetSpec::new("exp", &expensive_up.base_url, CHAT, MODEL, MODEL, 50)
            .multiplier(akhub::domain::MultiplierMode::Manual, "2.0"),
    )
    .await;
    let cooling = wire_target(
        &akhub,
        TargetSpec::new("cool", &cooling_up.base_url, CHAT, MODEL, MODEL, 50),
    )
    .await;

    let account = akhub
        .state
        .store
        .account(&disabled.account_id)
        .await
        .unwrap()
        .unwrap();
    akhub
        .state
        .store
        .update_account(
            &akhub::domain::Account {
                enabled: false,
                ..account
            },
            None,
        )
        .await
        .unwrap();
    akhub.state.reload_config().await.unwrap();

    for _ in 0..2 {
        akhub
            .state
            .runtime
            .health
            .try_admit(
                Caller {
                    account_id: &cooling.account_id,
                    key_id: None,
                    target_id: &cooling.target_id,
                },
                Limits::default(),
                0,
            )
            .unwrap()
            .settle(Outcome::StructuralFault, None);
    }

    let response = chat(&akhub, small_body("s", "u")).await;
    assert_eq!(response.status(), 503);
    assert_eq!(disabled_up.requests(), 0, "已停用账号绝不可被兜底试探");
    assert_eq!(expensive_up.requests(), 0, "超倍率账号绝不可被兜底试探");
    assert_eq!(cooling_up.requests(), 1, "仅冷却账号应被实际试探 1 次");
}

/// 首个上游返回前，另一个目标已经恢复，不能仍按旧计划直接返回 503。
#[tokio::test]
async fn exhaustion_rechecks_a_recovered_target_once() {
    let akhub = spawn_akhub().await;
    let first = FakeUpstream::spawn().await;
    first.fallback(Behavior::HangThenJson(502, json!({"error":"retry"})));
    let recovered = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new("primary", &first.base_url, CHAT, MODEL, MODEL, 100),
    )
    .await;
    let b = wire_target(
        &akhub,
        TargetSpec::new("reserve", &recovered.base_url, CHAT, MODEL, MODEL, 20)
            .multiplier(MultiplierMode::Manual, "0.5"),
    )
    .await;
    let health = &akhub.state.runtime.health;
    health
        .try_admit(
            Caller {
                account_id: &b.account_id,
                target_id: &b.target_id,
                key_id: None,
            },
            Limits::default(),
            0,
        )
        .unwrap()
        .settle(
            Outcome::RateLimited {
                retry_after: Some(Duration::from_secs(60)),
            },
            None,
        );
    let call = chat(&akhub, small_body("s", "u"));
    let (result, _) = tokio::join!(call, async {
        first.wait_for_requests(1).await;
        assert_eq!(recovered.requests(), 0);
        health.clear_target_faults(&b.target_id);
        first.release();
    });
    assert_eq!(result.status(), 200);
    assert_eq!(first.requests(), 1);
    assert_eq!(recovered.requests(), 1);
    akhub.state.recorder.flush().await;
    let record = &akhub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.attempts, 2);
    assert_eq!(record.selected_layer, Some(20));
    let effective = Some(Multiplier::parse("0.5").unwrap());
    assert_eq!(record.effective_multiplier, effective);
    assert_eq!(record.cheapest_multiplier, effective);
    assert_eq!(record.dearest_multiplier, effective);
    assert!(
        record
            .filter_details
            .as_deref()
            .unwrap()
            .contains("复查已恢复")
    );
}

#[tokio::test]
async fn exhaustion_respects_unexpired_retry_after() {
    let akhub = spawn_akhub().await;
    let first = FakeUpstream::spawn().await;
    first.fallback(Behavior::Status(502, None));
    let limited = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new("primary", &first.base_url, CHAT, MODEL, MODEL, 100),
    )
    .await;
    let b = wire_target(
        &akhub,
        TargetSpec::new("limited", &limited.base_url, CHAT, MODEL, MODEL, 90),
    )
    .await;
    akhub
        .state
        .runtime
        .health
        .try_admit(
            Caller {
                account_id: &b.account_id,
                target_id: &b.target_id,
                key_id: None,
            },
            Limits::default(),
            0,
        )
        .unwrap()
        .settle(
            Outcome::RateLimited {
                retry_after: Some(Duration::from_secs(120)),
            },
            None,
        );
    assert_eq!(chat(&akhub, small_body("s", "u")).await.status(), 503);
    assert_eq!(limited.requests(), 0);
    assert_eq!(first.requests(), 1);
}
