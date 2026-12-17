//! 首个语义事件到达之前必须向下游发心跳：否则 CDN 会把"零字节"判成源站无响应，
//! Cloudflare 约 100 秒后回 524、EdgeOne 的长挂连接放大 522（§13.4 修订）。
//!
//! 现场：opus-5-5 的首字延迟动辄几十秒到几分钟，中间任何一层 CDN 都撑不住。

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
use common::{TargetSpec, request, spawn_akhub_with, wire_target};
use futures::StreamExt as _;
use serde_json::{Value, json};
use std::time::Duration;

/// 上游先沉默 `silence`，之后才吐一个语义事件。
#[derive(Clone)]
struct Slow {
    silence: Duration,
}

async fn slow_upstream(State(slow): State<Slow>) -> impl IntoResponse {
    let stream = async_stream::stream! {
        // 协议开始标记（不算语义内容）——和真实上游一样先给个开场。
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n",
        ));
        tokio::time::sleep(slow.silence).await;
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n",
        ));
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ));
    };
    (
        [("content-type", "text/event-stream")],
        Body::from_stream(stream),
    )
}

/// 上游先沉默 `headers` 才交出响应头，再沉默 `silence` 才吐语义事件。
///
/// 与 `Slow` 分开是必要的：心跳路径要测的正是"响应头之前 + 之后"两段等待
/// 合起来有多长，只有把响应头也推迟，才量得出基准有没有丢掉前一段。
#[derive(Clone)]
struct SlowHeaders {
    headers: Duration,
    silence: Duration,
}

async fn slow_headers_upstream(State(slow): State<SlowHeaders>) -> impl IntoResponse {
    tokio::time::sleep(slow.headers).await;
    let silence = slow.silence;
    let stream = async_stream::stream! {
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n",
        ));
        tokio::time::sleep(silence).await;
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n",
        ));
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ));
    };
    (
        [("content-type", "text/event-stream")],
        Body::from_stream(stream),
    )
}

async fn spawn_headers_upstream(headers: Duration, silence: Duration) -> String {
    let app = Router::new()
        .route("/v1/messages", post(slow_headers_upstream))
        .route("/v1/chat/completions", post(slow_headers_upstream))
        .with_state(SlowHeaders { headers, silence });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

async fn spawn_upstream(silence: Duration) -> String {
    let app = Router::new()
        .route("/v1/messages", post(slow_upstream))
        .route("/v1/chat/completions", post(slow_upstream))
        .with_state(Slow { silence });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

fn body(protocol: Protocol) -> Value {
    if protocol == Protocol::OpenAiResponses {
        json!({"model":"claude-sonnet-4-5","stream":true,"input":"hello"})
    } else {
        json!({"model":"claude-sonnet-4-5","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hello"}]})
    }
}

async fn wire(akhub: &common::Akhub, url: &str, protocol: Protocol) {
    wire_target(
        akhub,
        TargetSpec::new(
            "slow",
            url,
            protocol,
            "claude-sonnet-4-5",
            "claude-sonnet-4-5",
            50,
        )
        .pinned(),
    )
    .await;
}

/// 上游沉默 3 秒（远大于测试用的宽限期），下游必须在语义内容之前先收到注释帧。
///
/// 判据是**响应头与首个字节的到达时间**，不是最终状态码：CDN 看的是"源站在
/// 首字之前有没有发过东西"，524 就是在这一段时间里判出来的。
#[tokio::test]
async fn a_silent_upstream_still_produces_bytes_before_the_first_semantic_event() {
    let url = spawn_upstream(Duration::from_millis(3000)).await;
    // 宽限期压到 300ms，让"等不到语义事件"这条路在测试里真的走到。
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_millis(300),
            keep_alive_interval: Duration::from_millis(200),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();

    // 在 3 秒沉默结束之前，必须已经收到过心跳；而且到那一刻为止都还没有
    // 语义内容。CDN 判的就是这一段：首字之前有没有字节。
    let started = tokio::time::Instant::now();
    let mut seen = String::new();
    let mut saw_keepalive = false;
    while started.elapsed() < Duration::from_millis(2500) {
        let remaining = Duration::from_millis(2500).saturating_sub(started.elapsed());
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                seen.push_str(&String::from_utf8_lossy(&chunk));
                if seen.contains("keep-alive") {
                    saw_keepalive = true;
                    break;
                }
            }
            Ok(Some(Err(error))) => panic!("流不应该报错：{error}"),
            Ok(None) => break,
            Err(_) => break,
        }
    }
    assert!(
        saw_keepalive,
        "首字之前必须收到心跳，否则 CDN 会判源站无响应（实际收到：{seen:?}）"
    );
    assert!(
        !seen.contains("text_delta"),
        "心跳到达时上游还没产出语义内容：{seen:?}"
    );

    // 语义内容随后照常到达，客户端拿到完整回答。
    let mut text = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while let Ok(Some(item)) = tokio::time::timeout_at(deadline, stream.next()).await {
        text.push_str(&String::from_utf8_lossy(&item.expect("流不应该报错")));
        if text.contains("message_stop") {
            break;
        }
    }
    assert!(text.contains("hello"), "语义内容不能丢：{text:?}");
    assert!(!text.contains("\"error\""), "不该出现错误帧：{text:?}");
}

/// 心跳只发生在语义内容之前：一旦真内容到了就停，不能污染下游的流。
#[tokio::test]
async fn heartbeats_stop_once_semantic_content_arrives() {
    let url = spawn_upstream(Duration::from_millis(1200)).await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_millis(300),
            keep_alive_interval: Duration::from_millis(200),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    let text = tokio::time::timeout(Duration::from_secs(8), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(text.contains("hello"), "{text:?}");
    // 心跳后面不应再有注释帧：语义内容之后网关是纯透传。
    if let Some(position) = text.find("text_delta") {
        let after = &text[position..];
        assert!(
            !after.contains("keep-alive"),
            "语义内容之后不该再补心跳：{after:?}"
        );
    }
}

/// 客户端等不下去提前断开时，首字延迟不能被心跳时间冒充。
///
/// 现场：opus-5-5 首字 100–400 秒，客户端先超时（client_gone 366 条）。
/// 那时"用户等到内容"的时刻根本没出现，记录里必须留空。
#[tokio::test]
async fn a_client_that_gives_up_before_content_records_no_first_token() {
    let url = spawn_upstream(Duration::from_secs(30)).await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_millis(300),
            keep_alive_interval: Duration::from_millis(200),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    let mut stream = response.bytes_stream();
    // 收到心跳（说明响应头已下发）之后立刻断开。
    let _ = tokio::time::timeout(Duration::from_millis(2500), stream.next()).await;
    drop(stream);

    let mut record = None;
    for _ in 0..200 {
        if let Some(found) = akhub
            .state
            .store
            .list_request_records(1, 0)
            .await
            .unwrap()
            .pop()
        {
            record = Some(found);
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let record = record.expect("应该有请求记录");
    assert_eq!(
        record.first_token_ms, None,
        "真内容没来就不能把心跳的时间写成首字延迟：{record:?}"
    );
    assert_eq!(
        record.error_code.as_deref(),
        Some("client_gone"),
        "{record:?}"
    );
}

/// 心跳路径的首字延迟必须是"用户等到内容"的**全部**时长。
///
/// 现场（2026-10-14）：opus-5-5 首字 100–400 秒，其中"上游响应头之前"那一段
/// 常常占大头。心跳路径把响应头提前交出去了，如果计时从"开始转发响应体"起算，
/// 前一段等待就被整段丢掉——请求记录会显示一个远小于用户体感的数字，
/// 性能评分与容量规划跟着失真（§6.6、§9.3）。
#[tokio::test]
async fn the_heartbeat_path_reports_the_whole_wait_not_just_its_tail() {
    // 1.2s 等响应头 + 1.2s 等语义事件 = 用户真正等了约 2.4s。
    let url =
        spawn_headers_upstream(Duration::from_millis(1200), Duration::from_millis(1200)).await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_millis(300),
            keep_alive_interval: Duration::from_millis(200),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(15), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(text.contains("hello"), "语义内容不能丢：{text:?}");

    let mut record = None;
    for _ in 0..200 {
        if let Some(found) = akhub
            .state
            .store
            .list_request_records(1, 0)
            .await
            .unwrap()
            .pop()
        {
            record = Some(found);
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let record = record.expect("应该有请求记录");
    let ms = record.first_token_ms.expect("语义内容到了就该有首字延迟");
    assert!(
        (2000..=3400).contains(&ms),
        "首字延迟要覆盖等响应头的那一段（约 2400ms），实际 {ms}ms"
    );
}

/// 语义帧被切在两次读取之间时，心跳路径不能把它当成噪声。
///
/// 上游按 TCP 分片，切点由不得我们：一个 content_block_delta 完全可能被切成
/// "前半段先到、后半段后到"。心跳提交时如果把已发出的字节从嗅探缓冲区里
/// 清掉，那个帧的尾巴就再也拼不回来——整条流被判成"没有语义内容"，
/// 客户端最终拿到的是一个凭空捏造的"上游在产生内容前就结束"错误帧。
#[tokio::test]
async fn a_semantic_frame_split_across_chunks_survives_the_handover() {
    let url = spawn_split_frame_upstream().await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_millis(200),
            keep_alive_interval: Duration::from_millis(150),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(text.contains("hello"), "被切开的语义帧不能丢：{text:?}");
    assert!(
        !text.contains("产生内容前就结束"),
        "不该补一个假的断流错误帧：{text:?}"
    );
    // 心跳不能插进一个没收全的帧里：那会把 data 行截断，下游解析出坏 JSON。
    for line in text.lines() {
        if line.trim_start().starts_with("data:") {
            let payload = line.trim_start().trim_start_matches("data:").trim();
            assert!(
                serde_json::from_str::<Value>(payload).is_ok(),
                "下游收到的每个 data 行都必须是完整 JSON（心跳插进了帧中间？）：{payload:?}"
            );
        }
    }
}

/// 上游：送出一个**语义帧的前半段**（帧没结束，嗅探器只能把它留在缓冲区），
/// 然后沉默到宽限期之后才补上后半段。
///
/// 这样"开始发心跳"的那一刻，缓冲区里正躺着一个被切开的帧。心跳是独立的
/// SSE 注释帧，只能落在帧边界上——插进这个帧中间会把它的 data 行截断，
/// 客户端拿到的 JSON 就是坏的。
async fn split_frame_upstream() -> impl IntoResponse {
    let stream = async_stream::stream! {
        let frame = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n";
        let (head, tail) = frame.split_at(40);
        // 前半段在宽限期之内到达：帧没结束，只能进缓冲区。
        yield Ok::<_, std::io::Error>(Bytes::from(head.to_string()));
        // 沉默超过宽限期：网关在这里开始发心跳。
        tokio::time::sleep(Duration::from_millis(600)).await;
        // 后半段在心跳之后才到：必须能跟缓冲区里的前半段拼回一个完整帧。
        yield Ok::<_, std::io::Error>(Bytes::from(tail.to_string()));
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ));
    };
    (
        [("content-type", "text/event-stream")],
        Body::from_stream(stream),
    )
}

async fn spawn_split_frame_upstream() -> String {
    let app = Router::new()
        .route("/v1/messages", post(split_frame_upstream))
        .route("/v1/chat/completions", post(split_frame_upstream));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

/// 收流直到看到 `needle`；断言在它之前先收到过心跳，且心跳时还没有语义内容。
async fn assert_keepalive_before(response: reqwest::Response, semantic: &str, needle: &str) {
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    let mut seen = String::new();
    let mut before_content: Option<String> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while let Ok(Some(item)) = tokio::time::timeout_at(deadline, stream.next()).await {
        seen.push_str(&String::from_utf8_lossy(&item.expect("流不应该报错")));
        if before_content.is_none() && seen.contains("keep-alive") {
            before_content = Some(seen.clone());
        }
        if seen.contains(needle) {
            break;
        }
    }
    let before = before_content.unwrap_or_else(|| panic!("首字之前必须收到心跳：{seen:?}"));
    assert!(
        !before.contains(semantic),
        "心跳必须在语义内容之前：{before:?}"
    );
    assert!(seen.contains(needle), "语义内容不能丢：{seen:?}");
}

fn keepalive_settings() -> Settings {
    Settings {
        first_content_grace: Duration::from_millis(300),
        keep_alive_interval: Duration::from_millis(200),
        ..Settings::default()
    }
}

/// 跨协议转换流同样要有首字前心跳：Chat 入口、Anthropic 上游沉默 2 秒。
#[tokio::test]
async fn a_cross_protocol_stream_also_sends_heartbeats() {
    let url = spawn_upstream(Duration::from_millis(2000)).await;
    let akhub = spawn_akhub_with(keepalive_settings(), |_| {}).await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(&akhub, Protocol::OpenAiChat, body(Protocol::OpenAiChat)).await;
    assert_keepalive_before(response, "hello", "[DONE]").await;
}

/// Responses 上游：先 `response.created`，沉默 `silence` 后才吐正文。
async fn slow_responses_upstream(State(slow): State<Slow>) -> impl IntoResponse {
    let stream = async_stream::stream! {
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_up_1\",\"object\":\"response\",\"status\":\"in_progress\",\"output\":[]}}\n\n",
        ));
        tokio::time::sleep(slow.silence).await;
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"hello\"}\n\n",
        ));
        yield Ok::<_, std::io::Error>(Bytes::from(
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_up_1\",\"object\":\"response\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"hello\"}]}],\"usage\":{\"input_tokens\":5,\"output_tokens\":1,\"total_tokens\":6}}}\n\n",
        ));
    };
    (
        [("content-type", "text/event-stream")],
        Body::from_stream(stream),
    )
}

/// Responses 入口（同协议、改写网关 ID 的那条路）同样要有首字前心跳，且
/// 客户端看到的仍然只有网关 ID。
#[tokio::test]
async fn a_responses_stream_also_sends_heartbeats() {
    let app = Router::new()
        .route("/v1/responses", post(slow_responses_upstream))
        .with_state(Slow {
            silence: Duration::from_millis(2000),
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let url = format!("http://{address}");

    let akhub = spawn_akhub_with(keepalive_settings(), |_| {}).await;
    wire(&akhub, &url, Protocol::OpenAiResponses).await;

    let response = request(
        &akhub,
        Protocol::OpenAiResponses,
        body(Protocol::OpenAiResponses),
    )
    .await;
    assert_keepalive_before(response, "output_text.delta", "response.completed").await;
}

// ---------------------------------------------------------------------------
// 2026-11-26：上游连**响应头**都不给时，源站也必须先开口
//
// 现场：claude-opus-5-5 经可达鸭渠道 122.7 秒才出第一个字节，这 122 秒全花在
// "上游还没回响应头"上面。心跳原来只覆盖"响应头之后"那一段，于是 Cloudflare
// 在 120 秒整判 524（源站 nginx 记 499 + 0 字节）。下面的用例把等待响应头的
// 那一段单独拉长，验证宽限期一过就有字节出去。
// ---------------------------------------------------------------------------

/// 迟迟不回响应头、最后回一个 400 的上游。
#[derive(Clone)]
struct DelayedError {
    delay: Duration,
}

async fn delayed_error_upstream(State(state): State<DelayedError>) -> impl IntoResponse {
    tokio::time::sleep(state.delay).await;
    (
        axum::http::StatusCode::BAD_REQUEST,
        [("content-type", "application/json")],
        serde_json::json!({
            "type": "error",
            "error": {"type": "invalid_request_error", "message": "prompt is too long"}
        })
        .to_string(),
    )
}

/// 迟迟不回响应头、最后回普通 JSON 的上游（给非流式用例）。
#[derive(Clone)]
struct DelayedJson {
    delay: Duration,
}

async fn delayed_json_upstream(State(state): State<DelayedJson>) -> impl IntoResponse {
    tokio::time::sleep(state.delay).await;
    axum::Json(json!({
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-sonnet-4-5",
        "content": [{"type": "text", "text": "hello"}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 5, "output_tokens": 1}
    }))
}

async fn spawn_router<S: Clone + Send + Sync + 'static>(routes: Router<S>, state: S) -> String {
    let app = routes.with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

/// 上游 3 秒才交出响应头：宽限期（300ms）一过就必须有字节下来，
/// 而且那一刻上游还没开始回应本身。
#[tokio::test]
async fn an_upstream_that_withholds_its_headers_still_produces_bytes_in_time() {
    let url = spawn_headers_upstream(Duration::from_millis(3000), Duration::ZERO).await;
    let akhub = spawn_akhub_with(keepalive_settings(), |_| {}).await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200);
    assert!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream")),
        "早提交必须按 SSE 交出去"
    );

    let mut stream = response.bytes_stream();
    let started = tokio::time::Instant::now();
    let mut seen = String::new();
    while started.elapsed() < Duration::from_millis(2000) {
        let remaining = Duration::from_millis(2000).saturating_sub(started.elapsed());
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                seen.push_str(&String::from_utf8_lossy(&chunk));
                if seen.contains("keep-alive") {
                    break;
                }
            }
            Ok(Some(Err(error))) => panic!("流不应该报错：{error}"),
            Ok(None) => break,
            Err(_) => break,
        }
    }
    assert!(
        seen.contains("keep-alive"),
        "上游不给响应头时，宽限期一过就必须发心跳：{seen:?}"
    );
    assert!(
        !seen.contains("message_start") && !seen.contains("text_delta"),
        "此刻上游连响应头都还没交出来，下游不该看到任何语义内容：{seen:?}"
    );

    // 上游响应头到达之后，真正的语义内容照常接上。
    let mut text = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while let Ok(Some(item)) = tokio::time::timeout_at(deadline, stream.next()).await {
        text.push_str(&String::from_utf8_lossy(&item.expect("流不应该报错")));
        if text.contains("message_stop") {
            break;
        }
    }
    assert!(text.contains("hello"), "语义内容不能丢：{text:?}");
    assert!(
        !text.contains("event: error"),
        "健康上游不该出现错误帧：{text:?}"
    );
}

/// 早提交之后上游才失败：失败只能以流内错误帧收尾（状态码已经发出去了）。
///
/// 帧必须是下游协议认得的那一种，而且每个 data 行都得是完整 JSON。
#[tokio::test]
async fn a_failure_after_the_early_commit_arrives_as_an_error_frame() {
    let url = spawn_router(
        Router::new().route("/v1/messages", post(delayed_error_upstream)),
        DelayedError {
            delay: Duration::from_millis(1200),
        },
    )
    .await;
    let akhub = spawn_akhub_with(keepalive_settings(), |_| {}).await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200, "响应头已经交出，状态码不能再改");
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(
        text.contains("keep-alive"),
        "失败之前应当先有心跳：{text:?}"
    );
    assert!(
        text.contains("event: error"),
        "上游失败必须转成流内错误帧：{text:?}"
    );
    for line in text.lines() {
        if let Some(payload) = line.trim_start().strip_prefix("data:") {
            let payload = payload.trim();
            assert!(
                serde_json::from_str::<Value>(payload).is_ok(),
                "错误帧的 data 必须是完整 JSON：{payload:?}"
            );
        }
    }
}

/// 非流式请求不能被改成 SSE：它没有合法的保活形式，提前交 200 只会把
/// 一个 JSON 响应变成客户端解析不了的东西。
#[tokio::test]
async fn a_non_streaming_request_keeps_its_own_content_type() {
    let url = spawn_router(
        Router::new().route("/v1/messages", post(delayed_json_upstream)),
        DelayedJson {
            delay: Duration::from_millis(800),
        },
    )
    .await;
    let akhub = spawn_akhub_with(keepalive_settings(), |_| {}).await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        json!({"model":"claude-sonnet-4-5","max_tokens":100,"messages":[{"role":"user","content":"hello"}]}),
    )
    .await;
    assert_eq!(response.status(), 200);
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(
        !content_type.starts_with("text/event-stream"),
        "非流式请求不该被改成 SSE：{content_type}"
    );
    let text = tokio::time::timeout(Duration::from_secs(5), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(text.contains("hello"), "{text:?}");
}

/// **线上回归（v1.1.61）**：上游交出 200 头后在首字前沉默超过 `first_content_grace`
/// （客户端已收到保活心跳），随后未吐出任何语义内容就报错或断流时，
/// 仍必须无缝切换到下一个健康候选并返回完整回答。
#[tokio::test]
async fn a_pre_content_failure_after_keepalive_still_fails_over_to_next_target() {
    async fn silent_then_error() -> impl IntoResponse {
        let stream = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n",
            ));
            tokio::time::sleep(Duration::from_millis(700)).await;
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"server_error\",\"message\":\"The service is temporarily unavailable.\"}}\n\n",
            ));
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }

    async fn healthy_backup() -> impl IntoResponse {
        let stream = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m2\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"recovered\"}}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ));
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }

    let bad_url = spawn_router(
        Router::new().route("/v1/messages", post(silent_then_error)),
        (),
    )
    .await;
    let good_url = spawn_router(
        Router::new().route("/v1/messages", post(healthy_backup)),
        (),
    )
    .await;

    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_millis(200),
            keep_alive_interval: Duration::from_millis(150),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    // 主力层放 bad（priority 50），备用层放 good（priority 1），保证先打 bad 再切 good。
    let primary = TargetSpec::new(
        "bad-primary",
        &bad_url,
        Protocol::AnthropicMessages,
        "claude-sonnet-4-5",
        "claude-sonnet-4-5",
        50,
    )
    .pinned();
    wire_target(&akhub, primary).await;
    let mut backup = TargetSpec::new(
        "good-backup",
        &good_url,
        Protocol::AnthropicMessages,
        "claude-sonnet-4-5",
        "claude-sonnet-4-5",
        50,
    )
    .pinned();
    backup.priority = 1;
    wire_target(&akhub, backup).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(text.contains("keep-alive"), "宽限期后应先发心跳：{text:?}");
    assert!(
        text.contains("recovered"),
        "首字前沉默超宽限期后报错必须自动切到备用目标并返回正文：{text:?}"
    );
    assert!(
        !text.contains("event: error"),
        "成功切号后客户端不应看到错误帧：{text:?}"
    );
}

/// **线上回归（v1.1.61）**：持续发送非语义帧（如 SSE 心跳/状态帧）的长推理在临近
/// `request_timeout` 时必须平滑交接给响应体（由 `stream_idle_timeout` 守护），
/// 不得被 `attempt()` 总超时提前掐断。
#[tokio::test]
async fn active_non_semantic_stream_hands_over_before_request_timeout() {
    async fn chatty_then_semantic() -> impl IntoResponse {
        let stream = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n",
            ));
            // 持续 2.2s 每 150ms 发送一条非语义 ping 帧（超过 request_timeout=1.5s）
            for _ in 0..15 {
                tokio::time::sleep(Duration::from_millis(150)).await;
                yield Ok::<_, std::io::Error>(Bytes::from(
                    "event: ping\ndata: {\"type\":\"ping\"}\n\n",
                ));
            }
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"still-alive\"}}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ));
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }

    let url = spawn_router(
        Router::new().route("/v1/messages", post(chatty_then_semantic)),
        (),
    )
    .await;
    let akhub = spawn_akhub_with(
        Settings {
            request_timeout: Duration::from_millis(1500),
            first_content_grace: Duration::from_millis(200),
            keep_alive_interval: Duration::from_millis(150),
            stream_idle_timeout: Duration::from_secs(5),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::AnthropicMessages).await;

    let response = request(
        &akhub,
        Protocol::AnthropicMessages,
        body(Protocol::AnthropicMessages),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .unwrap()
        .unwrap();
    assert!(
        text.contains("still-alive"),
        "持续发非语义帧的长推理不得在 request_timeout 处被强杀：{text:?}"
    );
    assert!(
        !text.contains("event: error"),
        "平滑交接后不应产出错误帧：{text:?}"
    );
}

// ---------------------------------------------------------------------------
// 2026-12-17：首字之后的流中静默期保活（防 EdgeOne / NAT / 代理空闲断流）
// ---------------------------------------------------------------------------

async fn wait_request_record(akhub: &common::Akhub) -> akhub::storage::store::RequestRecord {
    for _ in 0..200 {
        if let Some(found) = akhub
            .state
            .store
            .list_request_records(1, 0)
            .await
            .unwrap()
            .pop()
        {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("应该有请求记录");
}

/// 首个语义事件已到达后，若上游进入长思考静默期（超过 `keep_alive_interval`），
/// 网关仍应按帧边界补发 `: keep-alive\n\n` 保活，且不破坏后续事件与最终用量结算。
#[tokio::test]
async fn mid_stream_silence_emits_keepalive_without_corrupting_responses_stream() {
    async fn mid_pause_responses() -> impl IntoResponse {
        let stream = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_mid_1\",\"object\":\"response\",\"status\":\"in_progress\",\"output\":[]}}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"part-1\"}\n\n",
            ));
            // 超过 keep_alive_interval（120ms）的流中静默期。
            tokio::time::sleep(Duration::from_millis(500)).await;
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"part-2\"}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_mid_1\",\"object\":\"response\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"part-1part-2\"}]}],\"usage\":{\"input_tokens\":11,\"output_tokens\":7,\"total_tokens\":18}}}\n\n",
            ));
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }

    let url = spawn_router(
        Router::new().route("/v1/responses", post(mid_pause_responses)),
        (),
    )
    .await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_secs(2),
            keep_alive_interval: Duration::from_millis(120),
            stream_idle_timeout: Duration::from_secs(5),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::OpenAiResponses).await;

    let response = request(
        &akhub,
        Protocol::OpenAiResponses,
        body(Protocol::OpenAiResponses),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .unwrap()
        .unwrap();

    let first_pos = text.find("part-1").expect("应包含首段正文");
    let second_pos = text.find("part-2").expect("应包含续段正文");
    assert!(first_pos < second_pos, "正文顺序不能错：{text:?}");
    let between = &text[first_pos..second_pos];
    assert!(
        between.contains(": keep-alive"),
        "流中静默期必须在两段正文之间发出保活心跳：{between:?}"
    );
    for line in text.lines() {
        if let Some(payload) = line.trim_start().strip_prefix("data:") {
            let payload = payload.trim();
            assert!(
                serde_json::from_str::<Value>(payload).is_ok(),
                "每条 data 行都必须是完整 JSON：{payload:?}"
            );
        }
    }

    let record = wait_request_record(&akhub).await;
    assert_eq!(record.error_code, None, "{record:?}");
    assert_eq!(record.input_tokens, Some(11), "{record:?}");
    assert_eq!(record.output_tokens, Some(7), "{record:?}");
}

/// 流中保活心跳绝不能刷新 `stream_idle_timeout`：上游卡死时仍须按时以 `upstream_timeout` 收尾。
#[tokio::test]
async fn mid_stream_keepalive_does_not_defeat_stream_idle_timeout() {
    async fn hang_after_first_delta() -> impl IntoResponse {
        let stream = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_hang_1\",\"object\":\"response\",\"status\":\"in_progress\",\"output\":[]}}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"hello\"}\n\n",
            ));
            std::future::pending::<()>().await;
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }

    let url = spawn_router(
        Router::new().route("/v1/responses", post(hang_after_first_delta)),
        (),
    )
    .await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_secs(2),
            keep_alive_interval: Duration::from_millis(80),
            stream_idle_timeout: Duration::from_millis(320),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::OpenAiResponses).await;

    let started = tokio::time::Instant::now();
    let response = request(
        &akhub,
        Protocol::OpenAiResponses,
        body(Protocol::OpenAiResponses),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(3), response.text())
        .await
        .expect("流中保活不得把卡死上游续命成僵尸流")
        .unwrap();
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_millis(1500),
        "空闲超时应及时生效，实际耗时 {elapsed:?}"
    );
    let hello_pos = text.find("hello").expect("应先收到首段内容");
    assert!(
        text[hello_pos..].contains(": keep-alive"),
        "超时前的静默期应已发出流中保活心跳：{text:?}"
    );

    let record = wait_request_record(&akhub).await;
    assert_eq!(
        record.error_code.as_deref(),
        Some("upstream_timeout"),
        "流中保活不得抵消空闲超时：{record:?}"
    );
}

/// 当上游一个 SSE 帧被 TCP 分片切在静默期两端时，流中保活心跳必须作为独立帧发在
/// 未收全帧之前，绝不能插进半截 JSON 中间破坏下游解析。
#[tokio::test]
async fn mid_stream_keepalive_does_not_split_an_in_flight_sse_frame() {
    async fn split_mid_stream_frame() -> impl IntoResponse {
        let stream = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_split_1\",\"object\":\"response\",\"status\":\"in_progress\",\"output\":[]}}\n\n",
            ));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"first\"}\n\n",
            ));
            let second_frame = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"second\"}\n\n";
            let (head, tail) = second_frame.split_at(72);
            yield Ok::<_, std::io::Error>(Bytes::from(head.to_string()));
            // 在半帧滞留 frame_buf 期间触发多次流中保活心跳。
            tokio::time::sleep(Duration::from_millis(350)).await;
            yield Ok::<_, std::io::Error>(Bytes::from(tail.to_string()));
            yield Ok::<_, std::io::Error>(Bytes::from(
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_split_1\",\"object\":\"response\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"firstsecond\"}]}],\"usage\":{\"input_tokens\":8,\"output_tokens\":4,\"total_tokens\":12}}}\n\n",
            ));
        };
        (
            [("content-type", "text/event-stream")],
            Body::from_stream(stream),
        )
    }

    let url = spawn_router(
        Router::new().route("/v1/responses", post(split_mid_stream_frame)),
        (),
    )
    .await;
    let akhub = spawn_akhub_with(
        Settings {
            first_content_grace: Duration::from_secs(2),
            keep_alive_interval: Duration::from_millis(100),
            stream_idle_timeout: Duration::from_secs(5),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    wire(&akhub, &url, Protocol::OpenAiResponses).await;

    let response = request(
        &akhub,
        Protocol::OpenAiResponses,
        body(Protocol::OpenAiResponses),
    )
    .await;
    assert_eq!(response.status(), 200);
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .unwrap()
        .unwrap();

    let first_pos = text.find("first").expect("应包含首帧");
    let second_pos = text.find("second").expect("应包含跨块续帧");
    assert!(
        text[first_pos..second_pos].contains(": keep-alive"),
        "半帧等待期间应发出独立保活帧：{text:?}"
    );
    for line in text.lines() {
        if let Some(payload) = line.trim_start().strip_prefix("data:") {
            let payload = payload.trim();
            assert!(
                serde_json::from_str::<Value>(payload).is_ok(),
                "流中保活不得插入未收全的 SSE 帧内部：{payload:?}"
            );
        }
    }

    let record = wait_request_record(&akhub).await;
    assert_eq!(record.error_code, None, "{record:?}");
}
