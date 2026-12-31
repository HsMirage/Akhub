//! 长思考不会撞总时长上限；无数据仍超时，开场用量不冒充最终用量。
mod common;

use akhub::app::Settings;
use akhub::domain::Protocol;
use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    response::IntoResponse,
    routing::post,
};
use common::{Behavior, FakeUpstream, TargetSpec, request, spawn_akhub_with, wire_target};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[derive(Clone)]
struct Script {
    frames: Vec<String>,
    delay: Duration,
    hang: bool,
    hits: Arc<AtomicUsize>,
}

async fn scripted(script: Script) -> String {
    async fn handler(State(script): State<Script>) -> impl IntoResponse {
        script.hits.fetch_add(1, Ordering::SeqCst);
        let stream = async_stream::stream! {
            for frame in script.frames {
                yield Ok::<_, std::io::Error>(Bytes::from(frame));
                tokio::time::sleep(script.delay).await;
            }
            if script.hang { std::future::pending::<()>().await; }
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }
    let app = Router::new()
        .route("/v1/messages", post(handler))
        .route("/v1/chat/completions", post(handler))
        .route("/v1/responses", post(handler))
        .route("/v1beta/models/{*rest}", post(handler))
        .with_state(script);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

fn frame(kind: &str, value: Value) -> String {
    format!("event: {kind}\ndata: {value}\n\n")
}

fn anthropic_frames(output: Option<u64>) -> Vec<String> {
    let mut frames = vec![
        frame(
            "message_start",
            json!({"type":"message_start","message":{"id":"msg_test","model":"claude-sonnet-4-5","role":"assistant","usage":{"input_tokens":100,"output_tokens":0,"cache_read_input_tokens":20}}}),
        ),
        frame(
            "content_block_start",
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        ),
    ];
    for _ in 0..8 {
        frames.push(frame("content_block_delta", json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"continued thought"}})));
    }
    frames.push(frame(
        "content_block_stop",
        json!({"type":"content_block_stop","index":0}),
    ));
    let usage = output
        .map(|n| json!({"output_tokens":n}))
        .unwrap_or(json!({}));
    frames.push(frame(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":usage}),
    ));
    frames.push(frame("message_stop", json!({"type":"message_stop"})));
    frames
}

fn body(protocol: Protocol, streaming: bool) -> Value {
    if protocol == Protocol::OpenAiResponses {
        json!({"model":"claude-sonnet-4-5","stream":streaming,"input":"hello"})
    } else {
        json!({"model":"claude-sonnet-4-5","stream":streaming,"max_tokens":100,"messages":[{"role":"user","content":"hello"}]})
    }
}

async fn record(akhub: &common::Akhub) -> akhub::storage::store::RequestRecord {
    for _ in 0..100 {
        if let Some(record) = akhub
            .state
            .store
            .list_request_records(1, 0)
            .await
            .unwrap()
            .pop()
        {
            return record;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("missing request record");
}

async fn wire(akhub: &common::Akhub, url: &str, protocol: Protocol) -> common::Wired {
    wire_target(
        akhub,
        TargetSpec::new(
            "stream",
            url,
            protocol,
            "claude-sonnet-4-5",
            "claude-sonnet-4-5",
            50,
        )
        .pinned(),
    )
    .await
}

#[tokio::test]
async fn active_thinking_outlives_total_timeout_for_native_and_translated_streams() {
    for downstream in [
        Protocol::AnthropicMessages,
        Protocol::OpenAiChat,
        Protocol::OpenAiResponses,
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let url = scripted(Script {
            frames: anthropic_frames(Some(42)),
            delay: Duration::from_millis(80),
            hang: false,
            hits: hits.clone(),
        })
        .await;
        let akhub = spawn_akhub_with(
            Settings {
                request_timeout: Duration::from_millis(400),
                stream_idle_timeout: Duration::from_millis(400),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let wired = wire(&akhub, &url, Protocol::AnthropicMessages).await;
        let response = request(&akhub, downstream, body(downstream, true)).await;
        assert_eq!(response.status(), 200, "{downstream:?}");
        let text = tokio::time::timeout(Duration::from_secs(5), response.text())
            .await
            .unwrap()
            .unwrap();
        assert!(text.contains("continued thought"), "{downstream:?}: {text}");
        assert!(!text.contains("\"error\""), "{downstream:?}: {text}");
        if downstream == Protocol::OpenAiChat {
            assert!(
                !text.contains("\"usage\""),
                "未索取 usage 的下游不能多收到统计帧：{text}"
            );
        }
        let r = record(&akhub).await;
        assert!(r.duration_ms > 800, "{r:?}");
        assert_eq!(r.error_code, None, "{r:?}");
        assert_eq!(r.output_tokens, Some(42), "{r:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            akhub
                .state
                .runtime
                .health
                .target(&wired.target_id)
                .inflight(),
            0
        );
    }
}

#[tokio::test]
async fn idle_stream_times_out_once_without_replay_or_placeholder_usage() {
    for downstream in [
        Protocol::AnthropicMessages,
        Protocol::OpenAiChat,
        Protocol::OpenAiResponses,
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let mut frames = anthropic_frames(None);
        frames.truncate(3);
        let url = scripted(Script {
            frames,
            delay: Duration::ZERO,
            hang: true,
            hits: hits.clone(),
        })
        .await;
        let akhub = spawn_akhub_with(
            Settings {
                request_timeout: Duration::from_secs(3),
                stream_idle_timeout: Duration::from_millis(150),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let wired = wire(&akhub, &url, Protocol::AnthropicMessages).await;
        let response = request(&akhub, downstream, body(downstream, true)).await;
        assert_eq!(response.status(), 200);
        let text = tokio::time::timeout(Duration::from_secs(2), response.text())
            .await
            .unwrap()
            .unwrap();
        // 超时要保留用量，记录仍记 upstream_timeout，不能虚构输出。
        // Responses 的超时事件必须跟在用量之后，不能把失败信号覆盖为成功。
        let terminal = match downstream {
            Protocol::AnthropicMessages => "message_stop",
            Protocol::OpenAiChat => "[DONE]",
            Protocol::OpenAiResponses => {
                assert!(!text.contains("response.completed"));
                assert_eq!(text.matches("event: error").count(), 1);
                let before = text.split_once("event: error").unwrap().0;
                assert!(before.contains(r#""input_tokens":"#), "{text}");
                assert!(!before.contains(r#""output_tokens":"#), "{text}");
                "upstream_timeout"
            }
            Protocol::Gemini => "usageMetadata",
        };
        assert!(text.contains(terminal), "超时要补终止帧供下游计费：{text}");
        let r = record(&akhub).await;
        assert_eq!(r.error_code.as_deref(), Some("upstream_timeout"), "{r:?}");
        assert_eq!(r.output_tokens, None, "{r:?}");
        if downstream == Protocol::AnthropicMessages {
            assert_eq!(r.input_tokens, Some(120));
        }
        assert_eq!(r.output_tps, None);
        assert_eq!(hits.load(Ordering::SeqCst), 1, "超时不得重放上游");
        assert_eq!(
            akhub
                .state
                .runtime
                .health
                .target(&wired.target_id)
                .inflight(),
            0
        );
    }
}

#[tokio::test]
async fn responses_closure_keeps_one_outcome_and_does_not_invent_completion() {
    for terminal in [Some("response.completed"), Some("response.failed"), None] {
        let hits = Arc::new(AtomicUsize::new(0));
        let mut frames = vec![
            frame(
                "response.created",
                json!({"type":"response.created","response":{"id":"resp_up","status":"in_progress"}}),
            ),
            frame(
                "response.output_text.delta",
                json!({"type":"response.output_text.delta","delta":"hello","output_index":0,"content_index":0}),
            ),
        ];
        if let Some(kind) = terminal {
            let mut result = json!({"id":"resp_up","usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":64},"output_tokens":20}});
            if kind == "response.completed" {
                result["status"] = json!("completed");
                result["output"] = json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}]);
            } else {
                result["status"] = json!("failed");
                result["error"] = json!({"message":"Upstream response stream was interrupted"});
            }
            frames.push(frame(kind, json!({"type":kind,"response":result})));
        }
        // 收到明确终态后连接保持打开，另测没有终态就直接关闭。
        let url = scripted(Script {
            frames,
            delay: Duration::from_millis(10),
            hang: terminal.is_some(),
            hits: hits.clone(),
        })
        .await;
        let hub = spawn_akhub_with(
            Settings {
                request_timeout: Duration::from_secs(3),
                // 收到携带最终用量的完成事件后，不能一直等到空闲超时。
                stream_idle_timeout: if terminal == Some("response.completed") {
                    Duration::from_secs(10)
                } else {
                    Duration::from_millis(250)
                },
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let protocol = Protocol::OpenAiResponses;
        wire(&hub, &url, protocol).await;
        let reply = request(&hub, protocol, body(protocol, true)).await;
        assert_eq!(reply.status(), 200);
        let text = tokio::time::timeout(Duration::from_secs(3), reply.text())
            .await
            .unwrap()
            .unwrap();
        assert!(text.contains("hello"));
        let completed = text.matches("event: response.completed").count();
        let failed = text.matches("event: response.failed").count();
        let error = text.matches("event: error").count();
        let row = record(&hub).await;
        match terminal {
            Some("response.completed") => {
                assert_eq!((completed, failed, error), (1, 0, 0));
                assert_eq!(row.error_code, None);
            }
            Some(_) => {
                assert_eq!((completed, failed, error), (0, 1, 0));
                assert_eq!(
                    row.error_code.as_deref(),
                    Some("upstream_connection_aborted")
                );
                assert!(
                    text.split_once("event: response.failed")
                        .unwrap()
                        .0
                        .contains(r#""input_tokens":100"#)
                );
            }
            None => {
                assert_eq!((completed, failed, error), (0, 0, 1));
                assert!(
                    text.split_once("event: error")
                        .unwrap()
                        .0
                        .contains(r#""input_tokens":"#)
                );
                assert_eq!(row.error_code.as_deref(), Some("upstream_exhausted"));
            }
        }
        if terminal.is_some() {
            assert_eq!(
                (row.input_tokens, row.output_tokens, row.cache_read_tokens),
                (Some(100), Some(20), Some(64))
            );
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn pre_stream_and_non_stream_waits_still_have_a_total_deadline() {
    for streaming in [true, false] {
        let upstream = FakeUpstream::spawn().await;
        upstream.fallback(Behavior::Hang);
        let hits = Arc::new(AtomicUsize::new(0));
        let url = if streaming {
            scripted(Script {
                frames: anthropic_frames(None).into_iter().take(1).collect(),
                delay: Duration::ZERO,
                hang: true,
                hits: hits.clone(),
            })
            .await
        } else {
            upstream.base_url.clone()
        };
        let akhub = spawn_akhub_with(
            Settings {
                request_timeout: Duration::from_millis(150),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let wired = wire(&akhub, &url, Protocol::AnthropicMessages).await;
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            request(
                &akhub,
                Protocol::AnthropicMessages,
                body(Protocol::AnthropicMessages, streaming),
            ),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), 504);
        let payload: Value = response.json().await.unwrap();
        assert!(
            payload.to_string().contains("upstream_timeout"),
            "{payload}"
        );
        assert_eq!(
            if streaming {
                hits.load(Ordering::SeqCst)
            } else {
                upstream.requests()
            },
            1,
            "超时不重放"
        );
        assert_eq!(
            akhub
                .state
                .runtime
                .health
                .target(&wired.target_id)
                .inflight(),
            0
        );
    }
}

#[tokio::test]
async fn native_chat_and_responses_streams_outlive_the_start_deadline() {
    for protocol in [Protocol::OpenAiChat, Protocol::OpenAiResponses] {
        let upstream = FakeUpstream::spawn().await;
        upstream.fallback(Behavior::StreamThenHang);
        let akhub = spawn_akhub_with(
            Settings {
                request_timeout: Duration::from_millis(150),
                stream_idle_timeout: Duration::from_secs(2),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        wire(&akhub, &upstream.base_url, protocol).await;
        let response = request(&akhub, protocol, body(protocol, true)).await;
        assert_eq!(response.status(), 200);
        tokio::time::sleep(Duration::from_millis(400)).await;
        upstream.release();
        let text = response.text().await.unwrap();
        assert!(!text.contains("\"error\""), "{protocol:?}: {text}");
        let r = record(&akhub).await;
        assert_eq!(r.error_code, None, "{r:?}");
        assert!(r.duration_ms >= 400, "{r:?}");
        assert_eq!(upstream.requests(), 1);
    }
}

#[tokio::test]
async fn missing_final_usage_is_unknown_but_a_real_zero_is_preserved() {
    for output in [None, Some(0), Some(42)] {
        for downstream in [
            Protocol::AnthropicMessages,
            Protocol::OpenAiChat,
            Protocol::OpenAiResponses,
        ] {
            let url = scripted(Script {
                frames: anthropic_frames(output),
                delay: Duration::ZERO,
                hang: false,
                hits: Arc::new(AtomicUsize::new(0)),
            })
            .await;
            let akhub = spawn_akhub_with(Settings::default(), |_| {}).await;
            wire(&akhub, &url, Protocol::AnthropicMessages).await;
            let response = request(&akhub, downstream, body(downstream, true)).await;
            assert_eq!(response.status(), 200);
            response.text().await.unwrap();
            let r = record(&akhub).await;
            assert_eq!(r.error_code, None, "{r:?}");
            assert_eq!(
                r.output_tokens,
                output.map(|n| n as i64),
                "{downstream:?}: {r:?}"
            );
        }
    }
}

#[tokio::test]
async fn native_gemini_sse_idle_timeout_emits_usage_then_deadline_exceeded_without_stop() {
    let hits = Arc::new(AtomicUsize::new(0));
    let url = scripted(Script {
        frames: vec![
            "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hello\"}]}}],\"usageMetadata\":{\"promptTokenCount\":120}}\n\n"
                .to_string(),
        ],
        delay: Duration::ZERO,
        hang: true,
        hits: hits.clone(),
    })
    .await;
    let akhub = spawn_akhub_with(
        Settings {
            request_timeout: Duration::from_secs(3),
            stream_idle_timeout: Duration::from_millis(150),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let wired = wire(&akhub, &url, Protocol::Gemini).await;
    let response = reqwest::Client::new()
        .post(format!(
            "{}/v1beta/models/claude-sonnet-4-5:streamGenerateContent?alt=sse",
            akhub.base_url
        ))
        .header("x-goog-api-key", &akhub.key)
        .json(&serde_json::json!({
            "contents": [{"role": "user", "parts": [{"text": "hi"}]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(2), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(text.contains("usageMetadata"), "应先发用量帧：{text}");
    assert!(
        text.contains("DEADLINE_EXCEEDED"),
        "Gemini 空闲超时应发 DEADLINE_EXCEEDED 错误帧：{text}"
    );
    assert!(
        !text.contains("\"finishReason\":\"STOP\""),
        "Gemini 超时绝不能伪造 finishReason: STOP：{text}"
    );
    let r = record(&akhub).await;
    assert_eq!(r.error_code.as_deref(), Some("upstream_timeout"), "{r:?}");
    assert_eq!(r.input_tokens, Some(120), "{r:?}");
    assert_eq!(r.output_tokens, None, "{r:?}");
    assert_eq!(hits.load(Ordering::SeqCst), 1, "超时不得重放上游");
    assert_eq!(
        akhub
            .state
            .runtime
            .health
            .target(&wired.target_id)
            .inflight(),
        0
    );
}
