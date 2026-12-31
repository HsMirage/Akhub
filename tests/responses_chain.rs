//! 阶段 4 验收（§26.2、§27 阶段 4）：Responses 状态链。
//!
//! 覆盖三个验收点：`previous_response_id` 在允许保存状态时可跨同组上游重建；
//! `store:false` 行为符合 §15.2 的边界说明；状态过期明确报错而不是被当作
//! 新对话发送。全部通过真实 HTTP 打到假上游。

mod common;

use akhub::app::Settings;
use akhub::domain::Protocol;
use common::{Akhub, FakeUpstream, TargetSpec, client, spawn_akhub_with, wire_target};
use serde_json::{Value, json};

const MODEL: &str = "m1";

fn turn_body(input: Value, extra: Option<Value>) -> Value {
    let mut body = json!({
        "model": MODEL,
        "input": input,
        "max_output_tokens": 128,
    });
    if let (Some(extra), Some(object)) = (extra, body.as_object_mut())
        && let Some(map) = extra.as_object()
    {
        for (key, value) in map {
            object.insert(key.clone(), value.clone());
        }
    }
    body
}

/// 起一台 Akhub，接两个 Responses 账号：A 优先级 60，B 优先级 50。
/// 正常时 A 拿走全部流量；A 失败后轮到 B。
async fn spawn_two_targets() -> (Akhub, FakeUpstream, FakeUpstream) {
    let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "A",
            &a.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up-a",
            60,
        )
        .pinned(),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "B",
            &b.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up-b",
            50,
        )
        .pinned(),
    )
    .await;
    (akhub, a, b)
}

/// 第一轮：发起新对话，返回客户端看到的响应。
async fn first_turn(akhub: &Akhub, body: Value) -> reqwest::Response {
    client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&body)
        .send()
        .await
        .unwrap()
}

fn context_request() -> common::Behavior {
    common::Behavior::Json(
        400,
        json!({"error":{
            "message":"The upstream could not validate the saved context. Please rebuild the conversation context in the client.",
            "type":"invalid_request_error"
        }}),
    )
}

#[tokio::test]
async fn responses_upstream_classification_preserves_the_downstream_format() {
    for downstream in [Protocol::OpenAiChat, Protocol::AnthropicMessages] {
        let (hub, a, b) = spawn_two_targets().await;
        a.fallback(context_request());
        let payload = json!({
            "model":MODEL,"max_tokens":128,
            "messages":[{"role":"user","content":"test"}]
        });
        let response = common::request(&hub, downstream, payload).await;
        assert_eq!(response.status(), 400);
        assert!(response.headers().get("retry-after").is_none());
        let body = response.json::<Value>().await.unwrap();
        if downstream == Protocol::AnthropicMessages {
            assert_eq!(body["type"], "error");
            assert_eq!(body["akhub_error_code"], "session_unroutable");
            assert!(body["error"].get("code").is_none());
        } else {
            assert_eq!(body["error"]["code"], "session_unroutable");
        }
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(a.requests(), 1);
        assert_eq!(a.seen.lock().unwrap()[0].path, "/v1/responses");
        assert_eq!(b.requests(), 0);
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(1, 0).await.unwrap();
        assert_eq!(rows[0].attempts, 1);
        assert_eq!(rows[0].upstream_status, Some(400));
        assert_eq!(rows[0].error_code.as_deref(), Some("session_unroutable"));
        assert_eq!(
            rows[0].attempts_detail[0].error_code.as_deref(),
            Some("session_unroutable")
        );
    }
}

#[tokio::test]
async fn responses_client_alone_does_not_imply_a_responses_provider() {
    let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let up = FakeUpstream::spawn().await;
    up.fallback(context_request());
    wire_target(
        &hub,
        TargetSpec::new("chat", &up.base_url, Protocol::OpenAiChat, MODEL, "up", 50).pinned(),
    )
    .await;
    let response = first_turn(&hub, turn_body("test".into(), None)).await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "unsupported_parameter"
    );
    assert_eq!(up.requests(), 1);
    assert_eq!(up.seen.lock().unwrap()[0].path, "/v1/chat/completions");
}

#[tokio::test]
async fn an_explicit_request_to_rebuild_client_context_is_terminal_and_searchable() {
    let (hub, a, b) = spawn_two_targets().await;
    a.script([common::Behavior::Json(400,json!({"error":{
        "message":"Upstream could not validate the saved context. Please rebuild the conversation context in the client.",
        "type":"invalid_request_error"
    }}))]);
    let response = first_turn(&hub, turn_body("question".into(), None)).await;
    assert_eq!(response.status(), 400);
    let value = response.json::<Value>().await.unwrap();
    assert_eq!(value["error"]["code"], "session_unroutable");
    assert!(
        value["error"]["message"]
            .as_str()
            .unwrap()
            .contains("新会话")
    );
    assert_eq!(a.requests(), 1);
    assert_eq!(b.requests(), 0);
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(1, 0).await.unwrap();
    assert_eq!(rows[0].error_code.as_deref(), Some("session_unroutable"));
    assert_eq!(rows[0].upstream_status, Some(400));
    assert_eq!(rows[0].attempts, 1);
    assert_eq!(rows[0].attempts_detail.len(), 1);
    assert_eq!(rows[0].attempts_detail[0].outcome, "session_unroutable");
    assert_eq!(
        rows[0].attempts_detail[0].error_code.as_deref(),
        Some("session_unroutable")
    );
}

#[tokio::test]
async fn a_field_validation_error_is_not_a_session_failure() {
    let (hub, a, b) = spawn_two_targets().await;
    a.script([common::Behavior::Json(
        400,
        json!({"error":{
            "message":"Upstream could not validate the input. Field temperature is invalid.",
            "param":"temperature",
            "type":"invalid_request_error"
        }}),
    )]);
    let response = first_turn(&hub, turn_body("test".into(), None)).await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "unsupported_parameter"
    );
    assert_eq!(a.requests(), 1);
    assert_eq!(b.requests(), 0);
}

#[tokio::test]
async fn the_client_only_ever_sees_gateway_response_ids() {
    let (akhub, _upstream, _b) = spawn_two_targets().await;
    let response = first_turn(&akhub, turn_body("第一轮问题".into(), None)).await;
    let body: Value = response.json().await.unwrap();
    let gateway_id = body["id"].as_str().unwrap();
    assert!(
        gateway_id.starts_with("resp_akh_"),
        "客户端必须拿到网关 ID：{gateway_id}"
    );
    assert!(
        !body.to_string().contains("resp_1"),
        "上游 ID 泄漏了：{body}"
    );

    // 定位映射已经保存：网关 ID 能查到上游 ID。
    let now = akhub::storage::now_unix();
    // 落库在后台进行（§28）：引用立即可用靠内存表，库里稍后才有。
    let mut row = None;
    for _ in 0..100 {
        row = akhub
            .state
            .store
            .response_state(gateway_id, &akhub.group_id)
            .await
            .unwrap();
        if row.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let row = row.expect("状态行必须已保存");
    assert_eq!(row.upstream_id.as_deref(), Some("resp_1"));
    assert!(row.expires_at > now);
    assert!(row.sealed_body.is_some(), "store 默认开启，正文必须保存");
}

#[tokio::test]
async fn a_stored_reference_rebuilds_the_conversation_on_another_upstream() {
    let (akhub, a, b) = spawn_two_targets().await;
    let first = first_turn(&akhub, turn_body("第一轮问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();

    // A 硬失败，迫使调度走到 B。
    a.fallback(common::Behavior::Status(500, None));
    let second = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第二轮问题".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200, "保存了正文就必须能在 B 上重建");
    let second_body: Value = second.json().await.unwrap();
    assert!(second_body["id"].as_str().unwrap().starts_with("resp_akh_"));

    // B 收到的是完整对话：第一轮的问题与答案 + 第二轮的新问题。
    let seen = b.seen.lock().unwrap().last().unwrap().body.clone();
    let text = seen.to_string();
    assert!(text.contains("第一轮问题"), "丢了第一轮输入：{text}");
    assert!(text.contains("你好"), "丢了第一轮输出：{text}");
    assert!(text.contains("第二轮问题"), "丢了第二轮输入：{text}");
    assert!(
        seen.get("previous_response_id").is_none(),
        "跨上游重建后引用字段必须消失：{seen}"
    );
}

#[tokio::test]
async fn a_native_reference_is_rewritten_and_pinned_to_the_original_account() {
    let (akhub, a, _b) = spawn_two_targets().await;
    let first = first_turn(&akhub, turn_body("第一轮问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();

    // A 正常：请求粘回原账号，引用改写成上游真 ID。
    let second = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第二轮问题".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let seen = a.seen.lock().unwrap().last().unwrap().body.clone();
    assert_eq!(
        seen["previous_response_id"].as_str(),
        Some("resp_1"),
        "原生续链应该用上游自己的 ID：{seen}"
    );
    assert!(seen.to_string().contains("第二轮问题"));
    // 原生续链时上游自己掌握历史，Akhub 不重放第一轮内容。
    assert!(
        !seen.to_string().contains("第一轮问题"),
        "原生续链不应重放历史：{seen}"
    );
}

#[tokio::test]
async fn store_false_keeps_native_continuation_but_never_switches() {
    let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "A",
            &a.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up-a",
            60,
        )
        .pinned(),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "B",
            &b.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up-b",
            50,
        )
        .pinned(),
    )
    .await;

    let first = first_turn(
        &akhub,
        turn_body("第一轮问题".into(), Some(json!({"store": false}))),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();
    let row = saved_state(&akhub, &gateway_id)
        .await
        .expect("store:false 仍要保存最小定位映射");
    assert!(row.sealed_body.is_none(), "store:false 不保存正文");

    // 同账号续链照常。
    let second = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第二轮问题".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let seen = a.seen.lock().unwrap().last().unwrap().body.clone();
    assert_eq!(seen["previous_response_id"].as_str(), Some("resp_1"));

    // A 失败后不能把缺历史的请求丢给 B：明确报状态过期。
    a.fallback(common::Behavior::Status(500, None));
    let third = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第三轮问题".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(third.status(), 404, "store:false 不能跨上游，必须明确报错");
    let body: Value = third.json().await.unwrap();
    assert_eq!(body["error"]["code"], "response_state_expired");
    // 第三轮绝不曾发给 B。
    assert_eq!(b.requests(), 0, "缺历史的请求不能当作新对话发送");
}

#[tokio::test]
async fn an_unknown_reference_fails_with_response_state_expired() {
    let (akhub, a, b) = spawn_two_targets().await;
    let response = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "问题".into(),
            Some(json!({"previous_response_id": "resp_akh_不存在的"})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "response_state_expired");
    assert_eq!(a.requests() + b.requests(), 0, "缺失历史的请求绝不外发");
}

#[tokio::test]
async fn another_group_cannot_reference_our_states() {
    let (akhub, _a, _b) = spawn_two_targets().await;
    let first = first_turn(&akhub, turn_body("第一轮问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();

    // 第二个分组：自己的 Key，共享同一台 Akhub。
    let (other_key, prefix) = akhub::security::generate_group_key().unwrap();
    let other_group = akhub::domain::Group {
        id: "grp_other".into(),
        name: "其他组".into(),
        key_prefix: prefix,
        key_digest_hex: akhub.state.key_digest.digest_hex(&other_key),
        multiplier_limit: akhub::domain::Multiplier::ONE,
        weights: Default::default(),
        queue_capacity: 10,
        max_wait_secs: 60,
        allow_managed_background: false,
        allow_degrade: true,
        downstream_group_id: None,
        downstream_group_name: None,
        enforce_downstream_price: true,
        call_price_limit: None,
        per_call_lowest_price_first: false,
        created_at: time::OffsetDateTime::now_utc(),
    };
    akhub.state.store.insert_group(&other_group).await.unwrap();
    akhub.state.reload_config().await.unwrap();

    let response = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(other_key.to_string())
        .json(&turn_body(
            "偷看".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404, "跨组引用一律按不存在处理");
}

#[tokio::test]
async fn expired_states_report_response_state_expired() {
    let akhub = spawn_akhub_with(
        Settings {
            response_state_days: 1,
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let upstream = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "A",
            &upstream.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up",
            50,
        )
        .pinned(),
    )
    .await;

    let first = first_turn(&akhub, turn_body("问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();

    // 落库在后台进行，等它写完并移出内存表，再改库里的过期时间。
    for _ in 0..100 {
        let row = akhub
            .state
            .store
            .response_state(&gateway_id, &akhub.group_id)
            .await
            .unwrap();
        if row.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // 直接把过期时间拨到过去：模拟保留期流逝。
    sqlx::query("UPDATE response_states SET expires_at = 0")
        .execute(akhub.state.store.pool())
        .await
        .unwrap();

    let second = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "续问".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 404);
    let body: Value = second.json().await.unwrap();
    assert_eq!(body["error"]["code"], "response_state_expired");
    // 过期引用不当作新对话：上游没有收到第二次请求。
    assert_eq!(upstream.requests(), 1);
}

#[tokio::test]
async fn streamed_responses_carry_gateway_ids_and_support_the_chain() {
    let (akhub, upstream, _b) = spawn_two_targets().await;
    let response = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第一轮问题".into(),
            Some(json!({"stream": true})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    assert!(text.contains("event: response.created"));
    // 流里每个 response.id 都是网关 ID，且数量一致。
    assert!(
        text.contains("\"id\":\"resp_akh_"),
        "流式响应的 id 必须是网关 ID：{text}"
    );
    assert!(!text.contains("\"id\":\"resp_1\""), "上游 ID 泄漏：{text}");

    // 网关 ID 已登记，正文已保存。
    let created = text
        .split("data: ")
        .find_map(|frame| {
            let value: Value = serde_json::from_str(frame.trim()).ok()?;
            let id = value.get("response")?.get("id")?.as_str()?;
            Some(id.to_string())
        })
        .expect("response.created 必须携带 id");
    let row = saved_state(&akhub, &created)
        .await
        .expect("流式响应的状态必须已保存");
    assert!(row.sealed_body.is_some());

    // 第二轮走原生续链。
    let second = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第二轮问题".into(),
            Some(json!({"previous_response_id": created})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let seen = upstream.seen.lock().unwrap().last().unwrap().body.clone();
    assert_eq!(seen["previous_response_id"].as_str(), Some("resp_1"));
}

#[tokio::test]
async fn retrieve_and_delete_work_through_gateway_ids() {
    let (akhub, _a, _b) = spawn_two_targets().await;
    let first = first_turn(&akhub, turn_body("第一轮问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();
    let http = client();

    // 查询：返回上游真实响应对象（输出项与 usage 都在），ID 换成网关 ID。
    let got = http
        .get(format!("{}/v1/responses/{gateway_id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(got.status(), 200);
    let body: Value = got.json().await.unwrap();
    assert_eq!(body["id"].as_str(), Some(gateway_id.as_str()));
    assert!(body["output"].as_array().is_some(), "{body}");
    assert!(body["usage"].is_object(), "{body}");
    assert!(
        !body.to_string().contains("resp_1"),
        "上游 ID 不得泄漏：{body}"
    );

    // 删除：本地状态随之消失，之后的引用按过期处理。
    let deleted = http
        .delete(format!("{}/v1/responses/{gateway_id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    let body: Value = deleted.json().await.unwrap();
    assert_eq!(body["deleted"], true);
    assert!(
        akhub
            .state
            .store
            .response_state(&gateway_id, &akhub.group_id)
            .await
            .unwrap()
            .is_none()
    );

    let again = http
        .get(format!("{}/v1/responses/{gateway_id}", akhub.base_url))
        .bearer_auth(&akhub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), 404);
}

#[tokio::test]
async fn cross_protocol_failover_rebuilds_the_history_into_the_other_protocol() {
    // 入口 Responses（A 账号 Responses 上游），第二目标 B 是 Chat 上游：
    // A 失败后重建的历史要转换成 Chat 形状发出去。
    let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new(
            "A",
            &a.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up-a",
            60,
        )
        .pinned(),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("B", &b.base_url, Protocol::OpenAiChat, MODEL, "up-b", 50).pinned(),
    )
    .await;

    let first = first_turn(&akhub, turn_body("第一轮问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let gateway_id = first["id"].as_str().unwrap().to_string();

    a.fallback(common::Behavior::Status(500, None));
    let second = client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .bearer_auth(&akhub.key)
        .json(&turn_body(
            "第二轮问题".into(),
            Some(json!({"previous_response_id": gateway_id})),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);

    let seen = b.seen.lock().unwrap().last().unwrap().body.clone();
    let text = seen.to_string();
    assert!(
        seen.get("messages").and_then(Value::as_array).is_some(),
        "{seen}"
    );
    assert!(
        text.contains("第一轮问题"),
        "Chat 请求丢了第一轮输入：{text}"
    );
    assert!(
        text.contains("第二轮问题"),
        "Chat 请求丢了第二轮输入：{text}"
    );
}

/// 状态记录在后台落库（§28）：轮询等它写进库里。
async fn saved_state(
    akhub: &Akhub,
    gateway_id: &str,
) -> Option<akhub::storage::store::ResponseStateRow> {
    for _ in 0..100 {
        let row = akhub
            .state
            .store
            .response_state(gateway_id, &akhub.group_id)
            .await
            .unwrap();
        if row.is_some() {
            return row;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    None
}

/// 第三轮才需要重建时，前两轮各自的输入和输出都必须保留，且按顺序只出现一次。
#[tokio::test]
async fn switching_on_the_third_turn_replays_both_turns_and_current_options() {
    let (hub, a, b) = spawn_two_targets().await;
    let first = first_turn(
        &hub,
        turn_body(
            "第一问".into(),
            Some(json!({
                "instructions":"旧指令", "metadata":{"tag":"old"}, "temperature":0.1,
            })),
        ),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    let second = first_turn(
        &hub,
        turn_body(
            "第二问".into(),
            Some(json!({
                "previous_response_id":first["id"],"instructions":"只用于第二轮",
            })),
        ),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    assert_eq!(a.requests(), 2);
    a.fallback(common::Behavior::Status(500, None));
    let third = first_turn(
        &hub,
        turn_body(
            "第三问".into(),
            Some(json!({
                "previous_response_id":second["id"], "store":false,"temperature":0.7,
                "metadata":{"tag":"new"},"include":["message.output_text.logprobs"],
            })),
        ),
    )
    .await;
    assert_eq!(third.status(), 200);
    let result = third.json::<Value>().await.unwrap();
    let sent = b.seen.lock().unwrap().last().unwrap().body.clone();
    let input = sent["input"].as_array().unwrap();
    let turns: Vec<_> = input
        .iter()
        .map(|item| item["content"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(turns, ["第一问", "你好", "第二问", "你好", "第三问"]);
    assert_eq!(sent["store"], false);
    assert_eq!(sent["metadata"]["tag"], "new");
    assert_eq!(sent["include"], json!(["message.output_text.logprobs"]));
    assert_eq!(sent["temperature"], 0.7);
    for key in [
        "previous_response_id",
        "conversation",
        "instructions",
        "__akhub_response",
    ] {
        assert!(sent.get(key).is_none(), "{key} 不该被携带到新一轮");
    }
    let row = saved_state(&hub, result["id"].as_str().unwrap())
        .await
        .unwrap();
    assert!(row.sealed_body.is_none());
}

#[tokio::test]
async fn a_native_only_ancestor_cannot_turn_into_a_partial_replay() {
    let (hub, a, b) = spawn_two_targets().await;
    let first = first_turn(&hub, turn_body("首问".into(), Some(json!({"store":false}))))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let second = first_turn(
        &hub,
        turn_body(
            "第二问".into(),
            Some(json!({"previous_response_id":first["id"]})),
        ),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    assert_eq!(a.requests(), 2);
    a.fallback(common::Behavior::Status(500, None));
    let third = first_turn(
        &hub,
        turn_body(
            "第三问".into(),
            Some(json!({"previous_response_id":second["id"]})),
        ),
    )
    .await;
    assert_eq!(third.status(), 404);
    assert_eq!(
        third.json::<Value>().await.unwrap()["error"]["code"],
        "response_state_expired"
    );
    assert_eq!(
        b.requests(),
        0,
        "没有第一轮历史时不能发出一条看似完整的新对话"
    );
}

#[tokio::test]
async fn zero_body_retention_keeps_a_bounded_native_mapping() {
    let hub = spawn_akhub_with(
        Settings {
            response_state_days: 0,
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let up = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "native",
            &up.base_url,
            Protocol::OpenAiResponses,
            MODEL,
            "up",
            50,
        )
        .pinned(),
    )
    .await;
    let first = first_turn(
        &hub,
        turn_body("question".into(), Some(json!({"store":true}))),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    let id = first["id"].as_str().unwrap();
    let row = saved_state(&hub, id).await.unwrap();
    assert!(row.sealed_body.is_none());
    assert_eq!(row.expires_at - row.created_at, 86_400);
    let next = first_turn(
        &hub,
        turn_body("continued".into(), Some(json!({"previous_response_id":id}))),
    )
    .await;
    assert_eq!(next.status(), 200);
    assert_eq!(
        up.seen.lock().unwrap().last().unwrap().body["previous_response_id"],
        "resp_1"
    );
}

/// 两个工具结果作为第二轮输入，第二轮流式完结后第三轮改走另一站。
#[tokio::test]
async fn a_streamed_continuation_preserves_parallel_tool_calls_and_results() {
    let (hub, a, b) = spawn_two_targets().await;
    let calls = json!([
      {"type":"function_call","call_id":"call_a","name":"alpha","arguments":"{}"},
      {"type":"function_call","call_id":"call_b","name":"beta","arguments":"{}"}
    ]);
    let outputs = json!([
      {"type":"function_call_output","call_id":"call_a","output":"alpha-result"},
      {"type":"function_call_output","call_id":"call_b","output":"beta-result"}
    ]);
    let answer = json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]});
    let completed = json!({"type":"response.completed","response":{"id":"resp_tools2","status":"completed","output":[answer],"usage":{"output_tokens":1}}});
    a.script([
        common::Behavior::Json(200,json!({"object":"response","id":"resp_tools1","status":"completed","output":calls})),
        common::Behavior::RawSse(vec![
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_tools2\"}}\n\n".into(),
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n".into(),
            format!("event: response.completed\ndata: {completed}\n\n"),
        ]),
        common::Behavior::Status(500,None),
    ]);
    let first = first_turn(&hub, turn_body("开始".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let stream = first_turn(
        &hub,
        turn_body(
            outputs.clone(),
            Some(json!({"stream":true,"previous_response_id":first["id"]})),
        ),
    )
    .await
    .text()
    .await
    .unwrap();
    let id = stream
        .lines()
        .find_map(|line| {
            let frame: Value = serde_json::from_str(line.strip_prefix("data: ")?).ok()?;
            frame["response"]["id"].as_str().map(str::to_owned)
        })
        .unwrap();
    assert!(id.starts_with("resp_akh_"));
    let third = first_turn(
        &hub,
        turn_body("继续".into(), Some(json!({"previous_response_id":id}))),
    )
    .await;
    assert_eq!(third.status(), 200);
    let sent = b.seen.lock().unwrap().last().unwrap().body.clone();
    let items = sent["input"].as_array().unwrap();
    assert_eq!(items.len(), 7);
    assert_eq!(items[0]["content"][0]["text"], "开始");
    assert_eq!(&items[1..3], calls.as_array().unwrap().as_slice());
    assert_eq!(&items[3..5], outputs.as_array().unwrap().as_slice());
    assert_eq!(items[5], answer);
    assert_eq!(items[6]["content"][0]["text"], "继续");
    assert!(sent.get("stream").is_none());
    assert!(sent.get("previous_response_id").is_none());
}

#[tokio::test]
async fn a_queued_native_response_does_not_supply_a_finished_history() {
    let (hub, a, b) = spawn_two_targets().await;
    a.script([
        common::Behavior::Json(
            200,
            json!({"object":"response","id":"resp_queued","status":"queued","output":[]}),
        ),
        common::Behavior::Status(500, None),
    ]);
    let first = first_turn(
        &hub,
        turn_body("start".into(), Some(json!({"background":true}))),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    assert_eq!(first["status"], "queued");
    let second = first_turn(
        &hub,
        turn_body(
            "continue".into(),
            Some(json!({"previous_response_id":first["id"]})),
        ),
    )
    .await;
    assert_eq!(second.status(), 404);
    assert_eq!(b.requests(), 0);
}

#[tokio::test]
async fn deleting_a_stream_while_open_prevents_restoring_it_at_completion() {
    let (hub, up, _) = spawn_two_targets().await;
    up.script([common::Behavior::StreamThenHang]);
    let mut response = first_turn(
        &hub,
        turn_body("start".into(), Some(json!({"stream":true}))),
    )
    .await;
    let id = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut prefix = Vec::new();
        while let Some(chunk) = response.chunk().await.unwrap() {
            prefix.extend_from_slice(&chunk);
            if let Some(id) = String::from_utf8_lossy(&prefix).lines().find_map(|line| {
                let event: Value = serde_json::from_str(line.strip_prefix("data: ")?).ok()?;
                event["response"]["id"].as_str().map(str::to_owned)
            }) {
                return id;
            }
        }
        panic!("未收到公开的网关 ID")
    })
    .await
    .unwrap();
    assert!(id.starts_with("resp_akh_"));
    let url = format!("{}/v1/responses/{id}", hub.base_url);
    let deleted = client()
        .delete(&url)
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    up.release();
    let tail = response.text().await.unwrap();
    assert!(tail.contains("response.completed"));
    hub.state.response_writer.flush().await;
    assert!(
        hub.state
            .store
            .response_state(&id, &hub.group_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        client()
            .get(url)
            .bearer_auth(&hub.key)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
}

#[tokio::test]
async fn a_truncated_chat_answer_can_continue_through_responses() {
    let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
    let chat = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "chat",
            &chat.base_url,
            Protocol::OpenAiChat,
            MODEL,
            "up",
            50,
        )
        .pinned(),
    )
    .await;
    chat.script([common::Behavior::Json(200,json!({
        "object":"chat.completion","id":"chatcmpl-length","model":"up",
        "choices":[{"index":0,"message":{"role":"assistant","content":"先说到这里"},"finish_reason":"length"}],
        "usage":{"prompt_tokens":8,"completion_tokens":5}
    }))]);
    let first = first_turn(&hub, turn_body("从头讲".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(first["status"], "incomplete");
    assert_eq!(first["incomplete_details"]["reason"], "max_output_tokens");
    let second = first_turn(
        &hub,
        turn_body(
            "继续".into(),
            Some(json!({"previous_response_id":first["id"]})),
        ),
    )
    .await;
    assert_eq!(second.status(), 200);
    let sent = chat.seen.lock().unwrap().last().unwrap().body.clone();
    let messages = sent["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    for (msg, (role, text)) in messages.iter().zip([
        ("user", "从头讲"),
        ("assistant", "先说到这里"),
        ("user", "继续"),
    ]) {
        assert_eq!(msg["role"], role);
        assert!(msg["content"].to_string().contains(text));
    }
    assert!(sent.get("previous_response_id").is_none());
}

fn limited_response() -> Value {
    json!({"object":"response","id":"resp_limit","status":"incomplete",
        "incomplete_details":{"reason":"max_output_tokens"},
        "output":[{"type":"message","role":"assistant","status":"incomplete",
                   "content":[{"type":"output_text","text":"已保存片段"}]}]})
}

#[tokio::test]
async fn an_output_limited_native_answer_can_continue_on_another_account() {
    let (hub, a, b) = spawn_two_targets().await;
    a.script([
        common::Behavior::Json(200, limited_response()),
        common::Behavior::Status(500, None),
    ]);
    let first = first_turn(&hub, turn_body("原问题".into(), None))
        .await
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(first["status"], "incomplete");
    let id = first["id"].as_str().unwrap();
    let _ = saved_state(&hub, id).await.unwrap();
    let next = first_turn(
        &hub,
        turn_body("继续".into(), Some(json!({"previous_response_id":id}))),
    )
    .await;
    assert_eq!(next.status(), 200);
    assert_eq!(a.requests(), 2);
    assert_eq!(b.requests(), 1);
    let sent = b.seen.lock().unwrap().last().unwrap().body.clone();
    let items = sent["input"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0]["content"][0]["text"], "原问题");
    assert_eq!(items[1], first["output"][0]);
    assert_eq!(items[2]["content"][0]["text"], "继续");
    assert!(sent.get("previous_response_id").is_none());
}

#[tokio::test]
async fn an_unfinished_tool_call_never_becomes_replayable_history() {
    for status in ["completed", "incomplete"] {
        let (hub, a, b) = spawn_two_targets().await;
        let mut partial = limited_response();
        if status == "completed" {
            partial["status"] = json!("completed");
            partial
                .as_object_mut()
                .unwrap()
                .remove("incomplete_details");
            partial["output"][0]["status"] = json!("completed");
        }
        partial["output"].as_array_mut().unwrap().push(json!({
            "type":"function_call","name":"search","call_id":"call_1",
            "status":"completed","arguments":"{\"term\":"
        }));
        a.script([
            common::Behavior::Json(200, partial),
            common::Behavior::Status(500, None),
        ]);
        let first = first_turn(&hub, turn_body("查一下".into(), None))
            .await
            .json::<Value>()
            .await
            .unwrap();
        assert!(first["id"].is_string());
        let next = first_turn(
            &hub,
            turn_body(
                "继续".into(),
                Some(json!({"previous_response_id":first["id"]})),
            ),
        )
        .await;
        assert_eq!(next.status(), 404);
        assert_eq!(
            next.json::<Value>().await.unwrap()["error"]["code"],
            "response_state_expired"
        );
        assert_eq!(b.requests(), 0);
    }
}

#[tokio::test]
async fn a_limited_stream_preserves_the_exact_text_for_the_next_site() {
    let (hub, a, b) = spawn_two_targets().await;
    let terminal = json!({"type":"response.incomplete","response":limited_response()});
    a.script([common::Behavior::RawSse(vec![
        "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_limit\"}}\n\n".into(),
        "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"已保存片段\"}\n\n".into(),
        format!("event: response.incomplete\ndata: {terminal}\n\n"),
    ]),common::Behavior::Status(500,None)]);
    let text = first_turn(
        &hub,
        turn_body("原问题".into(), Some(json!({"stream":true}))),
    )
    .await
    .text()
    .await
    .unwrap();
    let id = text
        .lines()
        .find_map(|line| {
            let frame: Value = serde_json::from_str(line.strip_prefix("data: ")?).ok()?;
            frame["response"]["id"].as_str().map(str::to_owned)
        })
        .unwrap();
    assert!(id.starts_with("resp_akh_"));
    assert!(text.contains("response.incomplete"));
    let next = first_turn(
        &hub,
        turn_body("继续".into(), Some(json!({"previous_response_id":id}))),
    )
    .await;
    assert_eq!(next.status(), 200);
    let seen = b.seen.lock().unwrap();
    let input = seen[0].body["input"].as_array().unwrap();
    assert_eq!(input.len(), 3);
    assert_eq!(input[1]["content"][0]["text"], "已保存片段");
    assert!(seen[0].body.get("previous_response_id").is_none());
}

#[tokio::test]
async fn a_pre_upgrade_record_cannot_forward_just_the_last_turn_to_another_account() {
    for native in [true, false] {
        let (hub, a, b) = spawn_two_targets().await;
        let first = first_turn(&hub, turn_body("旧记录".into(), None))
            .await
            .json::<Value>()
            .await
            .unwrap();
        let id = first["id"].as_str().unwrap();
        hub.state.response_writer.flush().await;
        let state = saved_state(&hub, id).await.unwrap();
        let mut old = json!({
            "model": MODEL,
            "input":[{"type":"message","role":"user","content":"last question only"},
                     {"type":"message","role":"assistant","content":"last answer only"}],
            "__akhub_response":{"status":"completed","output":[{"type":"message","role":"assistant","content":"last answer only"}]}
        });
        // 旧记录的顶层字段能来自客户端。普通布尔标记或另一个响应的标记不构成凭证。
        if !native {
            old["__akhub_history_for"] = json!("resp_akh_other");
            old["__akhub_history_complete"] = json!(true);
        }
        let sealed = hub
            .state
            .cipher
            .seal(&serde_json::to_vec(&old).unwrap())
            .unwrap();
        sqlx::query("UPDATE response_states SET sealed_body=?,upstream_id=? WHERE gateway_id=?")
            .bind(sealed)
            .bind(if native {
                state.upstream_id.as_deref()
            } else {
                None
            })
            .bind(id)
            .execute(hub.state.store.pool())
            .await
            .unwrap();
        akhub::gateway::responses::forget_pending(&hub.group_id, id);
        let body = turn_body(
            "续聊".into(),
            Some(json!({"previous_response_id":id,"__akhub_history_for":id})),
        );
        if native {
            let next = first_turn(&hub, body.clone()).await;
            assert_eq!(next.status(), 200);
            let v = next.json::<Value>().await.unwrap();
            hub.state.response_writer.flush().await;
            assert!(
                saved_state(&hub, v["id"].as_str().unwrap())
                    .await
                    .unwrap()
                    .sealed_body
                    .is_none()
            );
            assert_eq!(a.requests(), 2);
        }
        a.fallback(common::Behavior::Status(500, None));
        let refused = first_turn(&hub, body).await;
        assert_eq!(refused.status(), 404);
        assert_eq!(
            refused.json::<Value>().await.unwrap()["error"]["code"],
            "response_state_expired"
        );
        assert_eq!(b.requests(), 0);
        if !native {
            assert_eq!(a.requests(), 1);
        }
    }
}

#[tokio::test]
async fn the_replay_proof_is_set_by_the_gateway_and_stays_out_of_forwarded_history() {
    let (hub, a, b) = spawn_two_targets().await;
    let first = first_turn(
        &hub,
        turn_body(
            "第一问".into(),
            Some(json!({"__akhub_history_for":"caller","__akhub_response":{"output":[]}})),
        ),
    )
    .await
    .json::<Value>()
    .await
    .unwrap();
    let id = first["id"].as_str().unwrap();
    hub.state.response_writer.flush().await;
    let saved = saved_state(&hub, id).await.unwrap();
    let plain = akhub::gateway::responses::open_response_body(
        &hub.state.cipher,
        saved.sealed_body.as_ref().unwrap(),
    )
    .unwrap();
    let value: Value = serde_json::from_slice(&plain).unwrap();
    assert_eq!(value["__akhub_history_for"], id);
    let original = a.seen.lock().unwrap()[0].body.clone();
    assert!(original.get("__akhub_history_for").is_none());
    assert!(original.get("__akhub_response").is_none());
    a.fallback(common::Behavior::Status(500, None));
    let next = first_turn(
        &hub,
        turn_body(
            "第二问".into(),
            Some(json!({"previous_response_id":id,"__akhub_history_for":true})),
        ),
    )
    .await;
    assert_eq!(next.status(), 200);
    assert_eq!(b.requests(), 1);
    let sent = b.seen.lock().unwrap().last().unwrap().body.clone();
    assert!(sent.get("__akhub_history_for").is_none());
    assert!(sent.get("__akhub_response").is_none());
    assert_eq!(sent["input"].as_array().unwrap().len(), 3);
}
