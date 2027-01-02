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
    scripted_end(script, false).await
}

async fn scripted_end(script: Script, abort: bool) -> String {
    async fn handler(State((script, abort)): State<(Script, bool)>) -> impl IntoResponse {
        script.hits.fetch_add(1, Ordering::SeqCst);
        let stream = async_stream::stream! {
            for frame in script.frames {
                yield Ok::<_, std::io::Error>(Bytes::from(frame));
                tokio::time::sleep(script.delay).await;
            }
            if script.hang { std::future::pending::<()>().await; }
            if abort { yield Err(std::io::Error::other("simulated stream interruption")); }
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
        .with_state((script, abort));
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
async fn empty_responses_completion_is_replaced_not_followed_by_an_error() {
    for (event_name, separator, empty) in [
        (true, "\n\n", true),
        (false, "\n\n", true),
        (true, "", true),
        (true, "\n\n", false),
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let status = if empty { "completed" } else { "incomplete" };
        let kind = format!("response.{status}");
        let mut result = json!({"type":kind,"response":{"id":"resp_empty","status":status,"output":[],"usage":{"input_tokens":8,"output_tokens":0}}});
        if !empty {
            result["response"]["incomplete_details"] = json!({"reason":"max_output_tokens"});
        }
        let event = if event_name {
            format!("event: {kind}\n")
        } else {
            String::new()
        };
        let url=scripted(Script{
            frames:vec![
                frame("response.created",json!({"type":"response.created","response":{"id":"resp_empty","status":"in_progress"}})),
                frame("response.output_item.added",json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_a","role":"assistant","content":[],"status":"in_progress"}})),
                format!("{event}data: {result}{separator}"),
            ],delay:Duration::from_millis(15),hang:false,hits:hits.clone(),
        }).await;
        let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
        let protocol = Protocol::OpenAiResponses;
        wire(&hub, &url, protocol).await;
        let reply = request(&hub, protocol, body(protocol, true)).await;
        assert_eq!(reply.status(), 200);
        let text = reply.text().await.unwrap();
        let row = record(&hub).await;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        if empty {
            assert!(!text.contains("response.completed"), "{text}");
            assert_eq!(text.matches("event: error").count(), 1);
            assert!(text.contains("upstream_protocol_error"), "{text}");
            assert_eq!(row.error_code.as_deref(), Some("upstream_protocol_error"));
        } else {
            assert_eq!(text.matches("event: response.incomplete").count(), 1);
            assert!(!text.contains("event: error"));
            assert_eq!(row.error_code, None);
        }
    }
}

fn parallel_chat_frames() -> Vec<String> {
    let mut frames = vec![format!(
        "data: {}\n\n",
        json!({"id":"chat_test","model":"demo","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[
            {"index":0,"id":"call_a","type":"function","function":{"name":"first","arguments":"{}"}},
            {"index":1,"id":"call_b","type":"function","function":{"name":"second","arguments":"{\"id\":"}}
        ]}}]})
    )];
    for val in ["1", "2", "3", "4", "5", "6", "7", "8", "9", "}"] {
        frames.push(format!("data: {}\n\n",json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":val}}]}}]})));
    }
    frames
}

async fn parallel_messages_reply(script: Script) -> (String, akhub::storage::store::RequestRecord) {
    let hits = script.hits.clone();
    let url = scripted(script).await;
    let hub = spawn_akhub_with(
        Settings {
            request_timeout: Duration::from_secs(4),
            stream_idle_timeout: Duration::from_millis(350),
            keep_alive_interval: Duration::from_millis(55),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&hub, &url, Protocol::OpenAiChat).await;
    let protocol = Protocol::AnthropicMessages;
    let reply = request(&hub, protocol, body(protocol, true)).await;
    assert_eq!(reply.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(4), reply.text())
        .await
        .unwrap()
        .unwrap();
    let row = record(&hub).await;
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    (text, row)
}

#[tokio::test]
async fn parallel_tool_activity_prevents_only_false_stream_timeouts() {
    let mut frames = parallel_chat_frames();
    frames.push(format!("data: {}\n\n",json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":32}})));
    frames.push("data: [DONE]\n\n".into());
    let (text, row) = parallel_messages_reply(Script {
        frames,
        delay: Duration::from_millis(80),
        hang: false,
        hits: Arc::new(AtomicUsize::new(0)),
    })
    .await;
    assert_eq!(row.error_code, None, "{text}");
    assert!(text.contains("call_b") && text.contains("123456789"));
    assert_eq!(text.matches("event: message_stop").count(), 1);
    assert_eq!(row.output_tokens, Some(32));
}

#[tokio::test]
async fn interrupted_parallel_tools_flush_received_fragments_before_error() {
    for (hang, eof) in [(true, false), (false, false), (false, true)] {
        let mut frames = parallel_chat_frames();
        frames.truncate(4);
        if !hang {
            let error = format!(
                "data: {}",
                json!({"error":{"message":"Upstream response stream was interrupted"}})
            );
            frames.push(if eof { error } else { format!("{error}\n\n") });
        }
        let (text, row) = parallel_messages_reply(Script {
            frames,
            delay: Duration::from_millis(20),
            hang,
            hits: Arc::new(AtomicUsize::new(0)),
        })
        .await;
        let (before, after) = text.split_once("event: error").expect("缺少错误结局");
        assert!(
            before.contains("call_a") && before.contains("call_b") && before.contains("123"),
            "{text}"
        );
        assert!(
            !before.contains("message_stop") && !text.contains("end_turn"),
            "{text}"
        );
        assert_eq!(after.matches("event: ").count(), 1, "{text}");
        assert!(
            after.contains("event: message_stop") && !after.contains(r#""usage":"#),
            "{text}"
        );
        assert_eq!(
            row.error_code.as_deref(),
            Some(if hang {
                "upstream_timeout"
            } else {
                "upstream_connection_aborted"
            })
        );
    }
}

#[tokio::test]
async fn clean_eof_without_a_tool_stop_keeps_partial_arguments_but_fails_the_request() {
    for downstream in [Protocol::AnthropicMessages, Protocol::OpenAiResponses] {
        for (count, tail) in [
            (1, ""),
            (2, ""),
            (1, "data: [DONE]\n\n"),
            (2, "data: [DONE]\n\n"),
        ] {
            let hits = Arc::new(AtomicUsize::new(0));
            let calls:Vec<_>=(0..count).map(|index|json!({
                "index":index,"type":"function","id":format!("call_{index}"),
                "function":{"name":"sample","arguments":if index==count-1{"{\"id\":123"}else{"{}"}}
            })).collect();
            let part = json!({"model":"demo","id":"chat","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":calls}}]});
            let url = scripted(Script {
                frames: vec![format!("data: {part}\n\n{tail}")],
                delay: Duration::ZERO,
                hang: false,
                hits: hits.clone(),
            })
            .await;
            let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
            wire(&hub, &url, Protocol::OpenAiChat).await;
            let reply = request(&hub, downstream, body(downstream, true)).await;
            assert_eq!(reply.status(), 200);
            let text = reply.text().await.unwrap();
            let (before, _) = text
                .split_once("event: error")
                .expect("残缺参数不能视为完成");
            assert!(before.contains("123") && before.contains(&format!("call_{}", count - 1)));
            assert!(
                !text.contains("response.completed")
                    && !text.contains("function_call_arguments.done")
                    && !text.contains("end_turn")
            );
            let row = record(&hub).await;
            assert_eq!(row.error_code.as_deref(), Some("upstream_exhausted"));
            assert_eq!(hits.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn plain_text_or_explicitly_stopped_tools_can_finish_at_eof() {
    let normal = json!({"choices":[{"delta":{"role":"assistant","content":"visible"}}]});
    let tool = json!({"choices":[{"delta":{"role":"assistant","tool_calls":[{"index":0,"type":"function","id":"call_x","function":{"name":"f","arguments":"{}"}}]},"finish_reason":"tool_calls"}]});
    for (value, marker) in [(normal, "visible"), (tool, "call_x")] {
        let hits = Arc::new(AtomicUsize::new(0));
        let url = scripted(Script {
            frames: vec![format!("data: {value}\n\n")],
            delay: Duration::ZERO,
            hang: false,
            hits: hits.clone(),
        })
        .await;
        let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
        wire(&hub, &url, Protocol::OpenAiChat).await;
        let reply = request(
            &hub,
            Protocol::OpenAiResponses,
            body(Protocol::OpenAiResponses, true),
        )
        .await;
        let text = reply.text().await.unwrap();
        assert!(text.contains(marker));
        assert!(text.contains("event: response.completed") && !text.contains("event: error"));
        assert_eq!(record(&hub).await.error_code, None);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn native_chat_warns_before_the_required_billing_trailer_on_a_cutoff() {
    for mode in ["eof", "timeout", "abort", "marker"] {
        let hits = Arc::new(AtomicUsize::new(0));
        let hang = mode == "timeout";
        let abort = mode == "abort";
        let mut frames: Vec<_> = parallel_chat_frames().into_iter().take(2).collect();
        if mode == "marker" {
            frames.push("data: [DONE]\n\n".to_string());
        }
        let url = scripted_end(
            Script {
                frames,
                delay: Duration::from_millis(30),
                hang,
                hits: hits.clone(),
            },
            abort,
        )
        .await;
        let hub = spawn_akhub_with(
            Settings {
                stream_idle_timeout: Duration::from_millis(250),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let p = Protocol::OpenAiChat;
        wire(&hub, &url, p).await;
        let mut payload = body(p, true);
        payload["stream_options"] = json!({"include_usage":true});
        let reply = request(&hub, p, payload).await;
        assert_eq!(reply.status(), 200);
        let text = tokio::time::timeout(Duration::from_secs(3), reply.text())
            .await
            .unwrap()
            .unwrap();
        let (before, after) = text.split_once(r#""error":"#).expect("Chat 未明确报告中断");
        assert!(before.contains("call_a") && before.contains("call_b"));
        assert!(!before.contains("[DONE]"));
        assert_eq!(text.matches("[DONE]").count(), 1);
        assert!(!before.contains(r#""finish_reason":"stop""#));
        assert_eq!(text.matches(r#""usage":"#).count(), 1, "{text}");
        assert!(before.contains(r#""prompt_tokens":"#));
        assert!(after.contains(r#""finish_reason":"stop""#) && after.contains("[DONE]"));
        assert!(!after.contains(r#""error":"#));
        let row = record(&hub).await;
        assert!(row.error_code.is_some());
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn native_messages_unfinished_tool_ends_with_usage_error_and_one_stop() {
    for (hang, abort) in [(false, false), (true, false), (false, true)] {
        let hits = Arc::new(AtomicUsize::new(0));
        let frames = vec![
            frame(
                "message_start",
                json!({"type":"message_start","message":{"id":"msg_a","role":"assistant","usage":{"input_tokens":16,"cache_read_input_tokens":48,"output_tokens":1}}}),
            ),
            frame(
                "content_block_start",
                json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tool_a","name":"check","input":{}}}),
            ),
            frame(
                "content_block_delta",
                json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"id\":123"}}),
            ),
        ];
        let url = scripted_end(
            Script {
                frames,
                delay: Duration::from_millis(30),
                hang,
                hits: hits.clone(),
            },
            abort,
        )
        .await;
        let hub = spawn_akhub_with(
            Settings {
                stream_idle_timeout: Duration::from_millis(250),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let p = Protocol::AnthropicMessages;
        wire(&hub, &url, p).await;
        let reply = request(&hub, p, body(p, true)).await;
        assert_eq!(reply.status(), 200);
        let text = tokio::time::timeout(Duration::from_secs(3), reply.text())
            .await
            .unwrap()
            .unwrap();
        assert!(!text.contains("end_turn"), "{text}");
        assert_eq!(text.matches("event: error").count(), 1, "{text}");
        assert_eq!(text.matches("event: message_start").count(), 1);
        assert_eq!(text.matches("event: message_stop").count(), 1);
        let (before, after) = text.split_once("event: error").unwrap();
        assert!(before.contains("123") && before.contains(r#""input_tokens":64"#));
        assert!(before.contains(r#""cache_read_input_tokens":0"#));
        assert!(!before.contains("message_stop"));
        assert!(after.contains("event: message_stop") && !after.contains(r#""usage":"#));
        let row = record(&hub).await;
        let code = if hang {
            "upstream_timeout"
        } else {
            "upstream_exhausted"
        };
        assert!(after.contains(code), "{text}");
        assert_eq!(row.error_code.as_deref(), Some(code));
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(64), Some(48), None)
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1)
    }
}

#[tokio::test]
async fn native_messages_does_not_send_a_second_result_after_a_real_stop() {
    let hits = Arc::new(AtomicUsize::new(0));
    let url = scripted(Script {
        frames: anthropic_frames(Some(12)),
        delay: Duration::ZERO,
        hang: true,
        hits: hits.clone(),
    })
    .await;
    let hub = spawn_akhub_with(
        Settings {
            stream_idle_timeout: Duration::from_millis(250),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let p = Protocol::AnthropicMessages;
    wire(&hub, &url, p).await;
    let reply = request(&hub, p, body(p, true)).await;
    let text = tokio::time::timeout(Duration::from_secs(3), reply.text())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(text.matches("event: message_stop").count(), 1, "{text}");
    assert!(!text.contains("event: error"));
    let row = record(&hub).await;
    assert_eq!(row.error_code, None);
    assert_eq!(row.output_tokens, Some(12));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

async fn native_stop_tail(protocol: Protocol, error: bool, marker: bool, hang: bool) {
    let hits = Arc::new(AtomicUsize::new(0));
    let chat = protocol == Protocol::OpenAiChat;
    let mut frames = if chat {
        vec![
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n".into(),
            "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n".into(),
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":12,\"prompt_tokens_details\":{\"cached_tokens\":20}}}\n\n".into(),
        ]
    } else {
        let mut frames = anthropic_frames(Some(12));
        frames.pop();
        frames
    };
    if error {
        frames.push(frame(
            "error",
            json!({"type":"error","error":{"type":"api_error","message":"late error"}}),
        ));
    }
    let end = if chat {
        "data: [DONE]\n\n".to_string()
    } else {
        frame("message_stop", json!({"type":"message_stop"}))
    };
    if marker {
        frames.push(end.clone());
    } else if !hang && !error {
        // 结束前最后一段 JSON 可能连换行也没有，不能让封尾粘在同一行。
        let last = frames.last_mut().unwrap();
        last.truncate(last.trim_end().len());
    }
    let url = scripted(Script {
        frames,
        delay: Duration::ZERO,
        hang,
        hits: hits.clone(),
    })
    .await;
    let hub = spawn_akhub_with(
        Settings {
            stream_idle_timeout: Duration::from_millis(250),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&hub, &url, protocol).await;
    let mut payload = body(protocol, true);
    if chat {
        payload["stream_options"] = json!({"include_usage":true});
    }
    let reply = request(&hub, protocol, payload).await;
    assert_eq!(reply.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(3), reply.text())
        .await
        .unwrap()
        .unwrap();
    let reason = if chat { "finish_reason" } else { "stop_reason" };
    assert!(text.ends_with(&format!("\n\n{end}")), "{text}");
    assert_eq!(text.matches(&end).count(), 1, "{text}");
    assert_eq!(text.matches(reason).count(), 1, "{text}");
    assert_eq!(
        text.matches(r#""usage":"#).count(),
        if chat { 1 } else { 2 },
        "{text}"
    );
    let error_tag = if chat { r#""error":"# } else { "event: error" };
    assert_eq!(
        text.matches(error_tag).count(),
        usize::from(error),
        "{text}"
    );
    let row = record(&hub).await;
    assert_eq!(row.error_code.is_some(), error, "{text}");
    assert_eq!(
        (row.input_tokens, row.cache_read_tokens, row.output_tokens),
        (Some(120), Some(20), Some(12))
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn native_stop_before_a_missing_marker_preserves_the_answer() {
    for protocol in [Protocol::AnthropicMessages, Protocol::OpenAiChat] {
        for (marker, hang) in [(false, true), (false, false), (true, true), (true, false)] {
            native_stop_tail(protocol, false, marker, hang).await;
        }
    }
}

#[tokio::test]
async fn native_stop_before_an_error_only_adds_the_missing_marker() {
    for protocol in [Protocol::OpenAiChat, Protocol::AnthropicMessages] {
        for marker in [false, true] {
            native_stop_tail(protocol, true, marker, false).await;
        }
    }
}

#[tokio::test]
async fn chat_done_follows_the_stop_and_usage_even_when_early_or_repeated() {
    let content = "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n";
    let stop = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
    let usage = "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":12,\"prompt_tokens_details\":{\"cached_tokens\":20}}}\n\n";
    let done = "data: [DONE]\n\n";
    let protocol = Protocol::OpenAiChat;
    for frames in [
        vec![format!("{content}{done}{stop}{usage}")],
        vec![format!("{content}{stop}{done}{usage}{done}{done}")],
        vec![
            format!("{content}data: [DO"),
            format!("NE]\n\n{stop}"),
            usage.into(),
        ],
        vec![
            format!("{content}{stop}{done}"),
            format!("{usage}data: [DONE]"),
        ],
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let url = scripted(Script {
            frames,
            delay: Duration::from_millis(15),
            hang: false,
            hits: hits.clone(),
        })
        .await;
        let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
        wire(&hub, &url, protocol).await;
        let mut payload = body(protocol, true);
        payload["stream_options"] = json!({"include_usage":true});
        let reply = request(&hub, protocol, payload).await;
        assert_eq!(reply.status(), 200);
        let text = reply.text().await.unwrap();
        assert_eq!(text, format!("{content}{stop}{usage}{done}"));
        let row = record(&hub).await;
        assert_eq!(row.error_code, None);
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(120), Some(20), Some(12))
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn chat_partial_usage_before_stop_does_not_replace_the_final_counts() {
    let content = "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n";
    let progress =
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":1}}\n\n";
    let stop = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
    let done = "data: [DONE]\n\n";
    let usage = "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"prompt_tokens_details\":{\"cached_tokens\":64}}}\n\n";
    for (downstream, disconnect) in [
        (Protocol::OpenAiChat, false),
        (Protocol::OpenAiChat, true),
        (Protocol::AnthropicMessages, false),
        (Protocol::OpenAiResponses, false),
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let url = scripted(Script {
            frames: vec![
                content.into(),
                format!("{progress}{done}{stop}"),
                usage.into(),
            ],
            delay: Duration::from_millis(if disconnect { 200 } else { 15 }),
            hang: false,
            hits: hits.clone(),
        })
        .await;
        let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
        wire(&hub, &url, Protocol::OpenAiChat).await;
        let mut payload = body(downstream, true);
        if downstream == Protocol::OpenAiChat {
            payload["stream_options"] = json!({"include_usage":true});
        }
        let mut reply = request(&hub, downstream, payload).await;
        assert_eq!(reply.status(), 200);
        if disconnect {
            assert!(reply.chunk().await.unwrap().is_some());
            drop(reply);
        } else {
            let text = reply.text().await.unwrap();
            if downstream == Protocol::OpenAiChat {
                assert_eq!(text, format!("{content}{progress}{stop}{usage}{done}"));
            } else {
                assert!(text.contains(r#""output_tokens":20"#), "{text}");
                assert!(!text.contains("event: error"), "{text}");
            }
        }
        let row = record(&hub).await;
        assert_eq!(
            row.error_code.as_deref(),
            disconnect.then_some("client_gone")
        );
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(100), Some(64), Some(20)),
            "{downstream:?}, disconnect={disconnect}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn translated_chat_stops_reading_after_the_late_final_usage() {
    for downstream in [Protocol::AnthropicMessages, Protocol::OpenAiResponses] {
        for hang in [false, true] {
            let hits = Arc::new(AtomicUsize::new(0));
            let url = scripted_end(
                Script {
                    frames: vec![
                        "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n".into(),
                        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".into(),
                        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"prompt_tokens_details\":{\"cached_tokens\":64}}}\n\n".into(),
                    ],
                    delay: Duration::from_millis(25),
                    hang,
                    hits: hits.clone(),
                },
                !hang,
            )
            .await;
            let hub = spawn_akhub_with(
                Settings {
                    stream_idle_timeout: Duration::from_millis(250),
                    ..Settings::default()
                },
                |_| {},
            )
            .await;
            wire(&hub, &url, Protocol::OpenAiChat).await;
            let reply = request(&hub, downstream, body(downstream, true)).await;
            assert_eq!(reply.status(), 200);
            let text = reply.text().await.unwrap();
            let end = if downstream == Protocol::AnthropicMessages {
                "event: message_stop"
            } else {
                "event: response.completed"
            };
            assert!(!text.contains("event: error"), "{downstream:?} hang={hang}");
            assert_eq!(text.matches(end).count(), 1, "{text}");
            let row = record(&hub).await;
            assert_eq!(row.error_code, None);
            assert_eq!(
                (row.input_tokens, row.cache_read_tokens, row.output_tokens),
                (Some(100), Some(64), Some(20))
            );
            assert_eq!(hits.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn chat_done_without_usage_does_not_wait_for_an_open_connection() {
    let protocol = Protocol::OpenAiChat;
    for stopped in [true, false] {
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = if stopped {
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"
        } else {
            ""
        };
        let url = scripted(Script {
            frames: vec![format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"answer\"}}}}]}}\n\n{stop}data: [DONE]\n\n"
            )],
            delay: Duration::ZERO,
            hang: true,
            hits: hits.clone(),
        })
        .await;
        let hub = spawn_akhub_with(Settings::default(), |_| {}).await;
        wire(&hub, &url, protocol).await;
        let reply = request(&hub, protocol, body(protocol, true)).await;
        assert_eq!(reply.status(), 200);
        let text = tokio::time::timeout(Duration::from_secs(3), reply.text())
            .await
            .unwrap()
            .unwrap();
        assert!(text.ends_with("data: [DONE]\n\n"));
        assert_eq!(text.matches("[DONE]").count(), 1);
        assert_eq!(text.matches("finish_reason").count(), 1);
        assert_eq!(text.contains(r#""error":"#), !stopped);
        let row = record(&hub).await;
        assert_eq!(
            row.error_code.as_deref(),
            (!stopped).then_some("upstream_exhausted")
        );
        assert_eq!(row.cache_read_tokens, None);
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
