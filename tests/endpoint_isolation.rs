//! 一个模型的 404/405 不能封掉同账号其他模型的原生接口或共用 Key。
mod common;

use akhub::domain::Protocol;
use common::{
    Behavior, FakeUpstream, TargetSpec, responses, spawn_akhub, wire_extra_target, wire_target,
};
use serde_json::{Value, json};

const BAD: &str = "gpt-6-luna";
const GOOD: &str = "gpt-6.1-sol";

fn native_only(model: &str, streaming: bool) -> Value {
    // 自定义工具没有 Chat 等价物，不能为绕过错误而删除或改写工具。
    json!({
        "model": model, "input": "hi", "stream": streaming,
        "tools": [{"type": "custom", "name": "exec", "format": {"type": "text"}}],
    })
}

#[tokio::test]
async fn one_model_rejection_never_blocks_another_models_native_stream() {
    for status in [404, 405] {
        let up = FakeUpstream::spawn().await;
        let hub = spawn_akhub().await;
        let wired = wire_target(
            &hub,
            TargetSpec::new("A", &up.base_url, Protocol::OpenAiChat, BAD, BAD, 50),
        )
        .await;
        wire_extra_target(&hub, &wired.account_id, GOOD, GOOD).await;

        let warm = responses(&hub, native_only(GOOD, false)).await;
        assert_eq!(warm.status(), 200);
        warm.bytes().await.unwrap();
        up.script([Behavior::Status(status, None)]);
        let rejected = responses(&hub, native_only(BAD, false)).await;
        assert!(rejected.status().is_client_error() || rejected.status().is_server_error());
        rejected.bytes().await.unwrap();

        let payload = native_only(GOOD, true);
        let result = responses(&hub, payload.clone()).await;
        assert_eq!(
            result.status(),
            200,
            "另一模型的 {status} 不能连带屏蔽 Responses"
        );
        let stream = result.text().await.unwrap();
        assert!(
            stream.contains("response.completed"),
            "必须完整送达流式结束事件"
        );
        let seen = up.seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "不能转换或重放原生专用请求");
        assert!(seen.iter().all(|r| r.path == "/v1/responses"));
        assert_eq!(seen.last().unwrap().body, payload);
    }
}

#[tokio::test]
async fn repeated_route_rejections_never_cool_the_shared_account_or_key() {
    for preferred in [Protocol::OpenAiChat, Protocol::OpenAiResponses] {
        for status in [404, 405] {
            let up = FakeUpstream::spawn().await;
            let hub = spawn_akhub().await;
            let wired = wire_target(
                &hub,
                TargetSpec::new("A", &up.base_url, preferred, BAD, BAD, 50),
            )
            .await;
            let good_target_id = wire_extra_target(&hub, &wired.account_id, GOOD, GOOD).await;
            let key_digest = hub
                .state
                .runtime
                .credentials
                .current()
                .keys_of(&wired.account_id)[0]
                .credential_digest
                .clone();
            // 持续返回 404/405：连续 2 次目标级路由拒绝应让 BAD 目标进入冷却状态，
            // 且即使后续全员兜底继续试探 BAD，也绝不连累共用账号或 Key 的 GOOD 模型。
            up.fallback(Behavior::Status(status, None));
            for _ in 1..=2 {
                let result = responses(&hub, native_only(BAD, false)).await;
                assert!(result.status().is_client_error() || result.status().is_server_error());
                result.bytes().await.unwrap();
            }
            assert_eq!(
                hub.state.runtime.health.check(
                    akhub::health::Caller {
                        account_id: &wired.account_id,
                        key_id: Some(key_digest.as_str()),
                        target_id: &wired.target_id,
                    },
                    akhub::domain::Limits::default(),
                ),
                Err(akhub::health::Unavailable::Cooling),
                "连续 2 次 {status} 后应熔断坏目标"
            );
            // 先给一次兜底恢复机会。相同路由仍返回 404/405，短时间内不再重复投递。
            let before_probe = up.requests();
            for n in 3..=6 {
                let result = responses(&hub, native_only(BAD, false)).await;
                assert_eq!(result.status(), 503);
                if n > 3 {
                    let delay: u64 = result.headers()["retry-after"]
                        .to_str()
                        .unwrap()
                        .parse()
                        .unwrap();
                    assert!((1..=20).contains(&delay), "按实际剩余时间提示重试");
                }
                result.bytes().await.unwrap();
            }
            assert_eq!(up.requests(), before_probe + 1, "只发一次实际兜底试探");
            // 在恢复上游之前先直接核验 GOOD 目标、共用账号与共用 Key 均保持健康（未受兜底掩盖）
            assert_eq!(
                hub.state.runtime.health.check(
                    akhub::health::Caller {
                        account_id: &wired.account_id,
                        key_id: Some(key_digest.as_str()),
                        target_id: &good_target_id,
                    },
                    akhub::domain::Limits::default(),
                ),
                Ok(()),
                "单模型 {status} 结构性熔断绝不能在恢复前污染共用账号或 Key 的 health 状态"
            );
            // 恢复上游返回 200，验证 GOOD 模型完全未受 BAD 的 404/405 影响
            up.fallback(Behavior::Ok);
            let before_good = up.requests();
            let response = responses(&hub, native_only(GOOD, false)).await;
            assert_eq!(
                response.status(),
                200,
                "单模型 {status} 结构性熔断绝不能连累共用账号或 Key 的其它模型"
            );
            response.bytes().await.unwrap();
            assert_eq!(up.requests(), before_good + 1);
            hub.state
                .runtime
                .health
                .clear_target_faults(&wired.target_id);
            let recovered = responses(&hub, native_only(BAD, false)).await;
            assert_eq!(recovered.status(), 200, "管理员放行后立即重新试探");
        }
    }
}

#[tokio::test]
async fn refused_native_only_fallback_does_not_block_a_convertible_request() {
    for status in [404, 405] {
        let up = FakeUpstream::spawn().await;
        let hub = spawn_akhub().await;
        wire_target(
            &hub,
            TargetSpec::new("A", &up.base_url, Protocol::OpenAiChat, GOOD, GOOD, 50),
        )
        .await;
        up.script((0..4).map(|_| Behavior::Status(status, None)));
        for _ in 0..3 {
            let failed = responses(&hub, native_only(GOOD, false)).await;
            assert_eq!(failed.status(), 503);
            failed.bytes().await.unwrap();
        }
        let converted = responses(&hub, json!({"model": GOOD, "input": "hi"})).await;
        assert_eq!(
            converted.status(),
            200,
            "普通输入应能在原生接口被拒后转到 Chat"
        );
        converted.bytes().await.unwrap();
        let seen = up.seen.lock().unwrap();
        let paths: Vec<_> = seen.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(
            paths,
            [
                "/v1/responses",
                "/v1/responses",
                "/v1/responses",
                "/v1/responses",
                "/v1/chat/completions"
            ]
        );
    }
}

#[tokio::test]
async fn preferred_responses_recovery_tries_chat_only_for_lossless_adaptive_calls() {
    for adaptive in [true, false] {
        let up = FakeUpstream::spawn().await;
        let hub = spawn_akhub().await;
        let spec = TargetSpec::new("A", &up.base_url, Protocol::OpenAiResponses, GOOD, GOOD, 50);
        wire_target(&hub, if adaptive { spec } else { spec.pinned() }).await;
        up.script((0..3).map(|_| Behavior::Status(404, None)));
        let payload = json!({"model": GOOD, "input": "hi"});
        for _ in 0..2 {
            assert_eq!(responses(&hub, payload.clone()).await.status(), 503);
        }
        let response = responses(&hub, payload).await;
        assert_eq!(response.status(), if adaptive { 200 } else { 503 });
        let seen = up.seen.lock().unwrap();
        assert_eq!(seen.len(), if adaptive { 4 } else { 3 });
        assert!(seen[..3].iter().all(|r| r.path == "/v1/responses"));
        if adaptive {
            assert_eq!(seen[3].path, "/v1/chat/completions");
            assert_eq!(seen[3].body["model"], GOOD);
        }
    }
}

#[tokio::test]
async fn conversion_is_local_to_the_request_and_each_endpoint_is_tried_once() {
    for status in [404, 405] {
        let up = FakeUpstream::spawn().await;
        let hub = spawn_akhub().await;
        wire_target(
            &hub,
            TargetSpec::new("A", &up.base_url, Protocol::OpenAiChat, GOOD, GOOD, 50),
        )
        .await;
        let payload = json!({"model": GOOD, "input": "hi"});
        up.script([Behavior::Status(status, None)]);
        let converted = responses(&hub, payload.clone()).await;
        assert_eq!(converted.status(), 200, "仍应尝试本次请求的可用转换端点");
        converted.bytes().await.unwrap();
        let recovered = responses(&hub, payload.clone()).await;
        assert_eq!(recovered.status(), 200);
        recovered.bytes().await.unwrap();
        let seen = up.seen.lock().unwrap();
        let paths: Vec<_> = seen.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(
            paths,
            ["/v1/responses", "/v1/chat/completions", "/v1/responses"]
        );
        assert_eq!(seen.last().unwrap().body, payload);
    }
}

#[tokio::test]
async fn exhausted_endpoints_hide_provider_details_and_do_not_loop() {
    for status in [404, 405] {
        let up = FakeUpstream::spawn().await;
        let hub = spawn_akhub().await;
        wire_target(
            &hub,
            TargetSpec::new("A", &up.base_url, Protocol::OpenAiChat, BAD, BAD, 50),
        )
        .await;
        up.fallback(Behavior::Status(status, None));
        let response = responses(&hub, native_only(BAD, false)).await;
        let error: Value = response.json().await.unwrap();
        let message = error["error"]["message"].as_str().unwrap();
        assert_eq!(error["error"]["code"], "upstream_exhausted");
        assert!(!message.contains("账号"), "不得暴露渠道详情：{error}");
        assert_eq!(up.requests(), 1, "无法转换时不应改写原生请求");

        // 可转换请求遇到所有端点都被拒绝，也必须有界结束。
        let response = responses(&hub, json!({"model": BAD, "input": "hi"})).await;
        assert!(response.status().is_client_error() || response.status().is_server_error());
        response.bytes().await.unwrap();
        let seen = up.seen.lock().unwrap();
        let paths: Vec<_> = seen[1..].iter().map(|r| r.path.as_str()).collect();
        assert_eq!(paths, ["/v1/responses", "/v1/chat/completions"]);
    }
}

#[tokio::test]
async fn a_model_rejection_still_switches_to_another_target_without_changing_tools() {
    let first = FakeUpstream::spawn().await;
    let second = FakeUpstream::spawn().await;
    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "first",
            &first.base_url,
            Protocol::OpenAiChat,
            GOOD,
            GOOD,
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "second",
            &second.base_url,
            Protocol::OpenAiResponses,
            GOOD,
            GOOD,
            50,
        ),
    )
    .await;
    first.fallback(Behavior::Json(
        404,
        json!({"error": {"message": "model not found"}}),
    ));
    let payload = native_only(GOOD, true);
    let response = responses(&hub, payload.clone()).await;
    assert_eq!(response.status(), 200);
    assert!(
        response
            .text()
            .await
            .unwrap()
            .contains("response.completed")
    );
    assert_eq!(first.requests(), 1);
    let seen = second.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].path, "/v1/responses");
    assert_eq!(seen[0].body, payload);
}
