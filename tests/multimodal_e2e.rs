//! 多模态、音频、标准 OpenAI、Files/Batches、Anthropic Batches 与路由/CORS 端到端验收：
//! - 流式生图 `POST /v1/images/generations`（`stream: true`）含 >2.5 MiB `b64_json` 与
//!   `event: image_generation.completed` 正确结算为成功且保持目标健康
//! - 异步生图 `complete_job` 支持 `object: "image.task"` + `status: "queued"`，并保留
//!   `background` / `output_format` / `quality` / `size`
//! - `POST /v1/audio/speech` 二进制 MP3 流零 JSON 解析报错、零重复重试
//! - `POST /v1/audio/transcriptions`（multipart + `response_format=srt`）返回 `text/plain` SRT 零报错零重试
//! - `POST /v1/embeddings` / `/v1/rerank` / `/v1/moderations` / `/v1/completions`（断言不注入 `stream_options`）
//! - `POST /v1/files`（无 model multipart）-> `GET /v1/files/{id}/content` ->
//!   `POST /v1/batches`（通过 `input_file_id` 钉死双账号组内原账号）-> `GET /v1/batches/{id}` -> `POST /v1/batches/{id}/cancel`
//! - Anthropic `POST /v1/messages/batches`（`requests[*].params.model` 别名改写）->
//!   `GET .../results`（JSONL 流）-> `POST .../cancel`
//! - `GET /v1/models/deepseek-ai/DeepSeek-V3`、`OPTIONS /v1/images/edits` CORS 预检（确认 `/admin` 无通配 CORS）、
//!   未知路径返回 404 `route_not_found`

mod common;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use akhub::domain::Protocol;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use common::{TargetSpec, api_key_of, client, spawn_akhub, wire_target};
use serde_json::{Value, json};

#[derive(Debug, Clone)]
struct SeenRequest {
    method: String,
    path: String,
    headers: HeaderMap,
    body: Vec<u8>,
}

type Responder = Arc<dyn Fn(&SeenRequest) -> Response + Send + Sync>;

#[derive(Clone)]
struct MockUpstream {
    seen: Arc<Mutex<Vec<SeenRequest>>>,
    responder: Responder,
}

impl MockUpstream {
    async fn spawn(
        responder: impl Fn(&SeenRequest) -> Response + Send + Sync + 'static,
    ) -> (String, Arc<Mutex<Vec<SeenRequest>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let state = Self {
            seen: Arc::clone(&seen),
            responder: Arc::new(responder),
        };
        async fn handler(
            State(upstream): State<MockUpstream>,
            method: Method,
            uri: Uri,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            let rec = SeenRequest {
                method: method.to_string(),
                path: uri.path().to_string(),
                headers,
                body: body.to_vec(),
            };
            let resp = (upstream.responder)(&rec);
            upstream.seen.lock().unwrap().push(rec);
            resp
        }

        let app = Router::new()
            .fallback(handler)
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), seen)
    }
}

async fn wait_for_record(
    akhub: &common::Akhub,
    endpoint: &str,
) -> akhub::storage::store::RequestRecord {
    akhub.state.recorder.flush().await;
    for _ in 0..80 {
        let records = akhub.state.store.list_request_records(30, 0).await.unwrap();
        if let Some(rec) = records
            .into_iter()
            .find(|r| r.endpoint.as_deref() == Some(endpoint))
        {
            return rec;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        akhub.state.recorder.flush().await;
    }
    panic!("未在预期时间内找到 endpoint={endpoint} 的请求记录");
}

#[tokio::test]
async fn streaming_image_generation_with_large_b64_settles_succeeded_and_keeps_target_healthy() {
    let large_b64 = "B".repeat(2_800_000);
    let large_b64_clone = large_b64.clone();

    let (url, seen) = MockUpstream::spawn(move |_| {
        let partial = "event: image_generation.partial_image\ndata: {\"type\":\"image_generation.partial_image\",\"partial_image_index\":0,\"b64_json\":\"QUJD\"}\n\n".to_string();
        let completed = format!(
            "event: image_generation.completed\ndata: {{\"type\":\"image_generation.completed\",\"b64_json\":\"{large_b64_clone}\",\"usage\":{{\"input_tokens\":20,\"output_tokens\":1024,\"total_tokens\":1044}}}}\n\n"
        );
        let stream = async_stream::stream! {
            yield Ok::<Bytes, std::io::Error>(Bytes::from(partial));
            tokio::task::yield_now().await;
            yield Ok::<Bytes, std::io::Error>(Bytes::from(completed));
        };
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            Body::from_stream(stream),
        )
            .into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "img-stream",
            &url,
            Protocol::OpenAiChat,
            "gpt-image-1",
            "gpt-image-1",
            100,
        ),
    )
    .await;

    let resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "gpt-image-1", "prompt": "neon skyline", "stream": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let text = resp.text().await.unwrap();
    assert!(text.len() > 2_800_000);
    assert!(text.contains("image_generation.completed"));
    assert!(text.contains(&large_b64));

    let record = wait_for_record(&hub, "images_generations").await;
    assert_eq!(record.http_status, 200);
    assert_eq!(
        record.error_code, None,
        "流式生图以 image_generation.completed 结束时必须记为成功，不得记为 upstream_exhausted"
    );
    assert_eq!(record.input_tokens, Some(20));
    assert_eq!(record.output_tokens, Some(1024));

    // 目标保持健康：无故障退避，第二次请求立即成功命中同一目标。
    let target_state = hub.state.runtime.health.target(&wired.target_id);
    let account_state = hub.state.runtime.health.account(&wired.account_id);
    assert_eq!(
        target_state.status(&account_state, None),
        akhub::health::TargetStatus::Active,
        "成功结算后的流式生图不得把上游目标标成故障"
    );

    let resp2 = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "gpt-image-1", "prompt": "second image", "stream": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let _ = resp2.text().await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn async_image_complete_job_accepts_image_task_queued_and_preserves_metadata() {
    let polls = Arc::new(Mutex::new(VecDeque::from(vec![
        (
            StatusCode::OK,
            json!({
                "id": "task_q_1",
                "object": "image.task",
                "status": "queued"
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "id": "task_q_1",
                "object": "image.task",
                "status": "completed",
                "background": "transparent",
                "output_format": "png",
                "quality": "high",
                "size": "1024x1024",
                "result": {
                    "created": 1700000123,
                    "data": [{"b64_json": "QUJDRA=="}]
                }
            }),
        ),
    ])));

    let polls_clone = Arc::clone(&polls);
    let (url, seen) = MockUpstream::spawn(move |req| {
        if req.method == "POST" {
            return (
                StatusCode::ACCEPTED,
                [(header::RETRY_AFTER, "1")],
                axum::Json(json!({
                    "id": "task_q_1",
                    "object": "image.task",
                    "status": "queued"
                })),
            )
                .into_response();
        }
        let (status, val) = polls_clone.lock().unwrap().pop_front().unwrap();
        (status, [(header::RETRY_AFTER, "1")], axum::Json(val)).into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "img-task-queued",
            &url,
            Protocol::OpenAiChat,
            "gpt-image-1",
            "gpt-image-1",
            100,
        ),
    )
    .await;

    let resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "gpt-image-1", "prompt": "transparent icon"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["created"], 1700000123);
    assert_eq!(body["data"][0]["b64_json"], "QUJDRA==");
    assert_eq!(body["background"], "transparent");
    assert_eq!(body["output_format"], "png");
    assert_eq!(body["quality"], "high");
    assert_eq!(body["size"], "1024x1024");

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].path, "/v1/images/generations");
    assert_eq!(seen[1].path, "/v1/images/tasks/task_q_1");
    assert_eq!(seen[2].path, "/v1/images/tasks/task_q_1");
}

#[tokio::test]
async fn audio_speech_returns_binary_mp3_stream_with_zero_json_errors_and_zero_retries() {
    let mp3_bytes: Vec<u8> = vec![
        b'I', b'D', b'3', 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0xff, 0xfb, 0x90, 0x00, 0xfe,
        0xde, 0xad, 0xbe, 0xef,
    ];
    let mp3_clone = mp3_bytes.clone();
    let (url_a, seen_a) = MockUpstream::spawn(move |_| {
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "audio/mpeg")
            .header(header::CONTENT_LENGTH, mp3_clone.len().to_string())
            .body(Body::from(mp3_clone.clone()))
            .unwrap()
    })
    .await;
    let (url_b, seen_b) =
        MockUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "tts-a",
            &url_a,
            Protocol::OpenAiChat,
            "tts-1",
            "tts-1-upstream",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "tts-b",
            &url_b,
            Protocol::OpenAiChat,
            "tts-1",
            "tts-1-upstream",
            10,
        ),
    )
    .await;

    let resp = client()
        .post(format!("{}/v1/audio/speech", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "tts-1", "input": "hello akhub", "voice": "alloy"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("audio/mpeg")
    );
    let returned = resp.bytes().await.unwrap();
    assert_eq!(returned.as_ref(), mp3_bytes.as_slice());

    {
        let seen = seen_a.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].path, "/v1/audio/speech");
        assert_eq!(
            serde_json::from_slice::<Value>(&seen[0].body).unwrap()["model"],
            "tts-1-upstream"
        );
    }
    assert!(seen_b.lock().unwrap().is_empty(), "二进制响应不得触发重试");

    let record = wait_for_record(&hub, "audio_speech").await;
    assert_eq!(record.http_status, 200);
    assert_eq!(record.error_code, None);
    assert_eq!(record.attempts, 1);
}

#[tokio::test]
async fn audio_transcriptions_multipart_srt_returns_plain_text_without_errors_or_retries() {
    let srt_body = "1\n00:00:00,000 --> 00:00:02,500\nHello from Akhub.\n";
    let (url_a, seen_a) = MockUpstream::spawn(move |_| {
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(srt_body))
            .unwrap()
    })
    .await;
    let (url_b, seen_b) =
        MockUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "stt-a",
            &url_a,
            Protocol::OpenAiChat,
            "whisper-1",
            "whisper-1-upstream",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "stt-b",
            &url_b,
            Protocol::OpenAiChat,
            "whisper-1",
            "whisper-1-upstream",
            10,
        ),
    )
    .await;

    let boundary = "srt-boundary";
    let mut mp = Vec::new();
    mp.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nwhisper-1\r\n"
        )
        .as_bytes(),
    );
    mp.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"response_format\"\r\n\r\nsrt\r\n"
        )
        .as_bytes(),
    );
    mp.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\nContent-Type: audio/wav\r\n\r\nRIFF\x00\x01\x02WAVE\r\n--{boundary}--\r\n"
        )
        .as_bytes(),
    );

    let resp = client()
        .post(format!("{}/v1/audio/transcriptions", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("text/plain"))
    );
    assert_eq!(resp.text().await.unwrap(), srt_body);

    {
        let seen = seen_a.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].path, "/v1/audio/transcriptions");
        assert!(
            String::from_utf8_lossy(&seen[0].body).contains("whisper-1-upstream"),
            "multipart 中的 model 字段应被改写为上游名"
        );
    }
    assert!(seen_b.lock().unwrap().is_empty());

    let record = wait_for_record(&hub, "audio_transcriptions").await;
    assert_eq!(record.http_status, 200);
    assert_eq!(record.error_code, None);
    assert_eq!(record.attempts, 1);
}

#[tokio::test]
async fn standard_openai_embeddings_rerank_moderations_and_completions_without_stream_options() {
    let (url, seen) = MockUpstream::spawn(|req| match req.path.as_str() {
        "/v1/embeddings" => (
            StatusCode::OK,
            axum::Json(json!({
                "object": "list",
                "data": [{"object": "embedding", "index": 0, "embedding": [0.1, 0.2]}],
                "model": "embed-upstream",
                "usage": {"prompt_tokens": 5, "total_tokens": 5}
            })),
        )
            .into_response(),
        "/v1/rerank" => (
            StatusCode::OK,
            axum::Json(json!({
                "results": [{"index": 0, "relevance_score": 0.99}],
                "meta": {"tokens": {"input_tokens": 18}}
            })),
        )
            .into_response(),
        "/v1/moderations" => (
            StatusCode::OK,
            axum::Json(json!({
                "id": "modr-1",
                "model": "omni-mod-upstream",
                "results": [{"flagged": false}]
            })),
        )
            .into_response(),
        "/v1/completions" => {
            let parsed: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
            if parsed.get("stream").and_then(Value::as_bool) == Some(true) {
                let sse = concat!(
                    "data: {\"id\":\"cmpl-1\",\"object\":\"text_completion\",\"choices\":[{\"text\":\" world\",\"index\":0,\"finish_reason\":null}]}\n\n",
                    "data: {\"id\":\"cmpl-1\",\"object\":\"text_completion\",\"choices\":[{\"text\":\"\",\"index\":0,\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    sse,
                )
                    .into_response()
            } else {
                (
                    StatusCode::OK,
                    axum::Json(json!({
                        "id": "cmpl-1",
                        "object": "text_completion",
                        "choices": [{"text": " world", "index": 0, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4}
                    })),
                )
                    .into_response()
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "std-openai",
            &url,
            Protocol::OpenAiChat,
            "embed-model",
            "embed-upstream",
            100,
        ),
    )
    .await;
    common::wire_extra_target(&hub, &wired.account_id, "rerank-model", "rerank-upstream").await;
    common::wire_extra_target(&hub, &wired.account_id, "mod-model", "omni-mod-upstream").await;
    common::wire_extra_target(&hub, &wired.account_id, "cmpl-model", "cmpl-upstream").await;

    // 1. /v1/embeddings
    let r_emb = client()
        .post(format!("{}/v1/embeddings", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "embed-model", "input": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_emb.status(), StatusCode::OK);
    assert_eq!(
        r_emb.json::<Value>().await.unwrap()["data"][0]["embedding"],
        json!([0.1, 0.2])
    );

    // 2. /v1/rerank
    let r_rerank = client()
        .post(format!("{}/v1/rerank", hub.base_url))
        .bearer_auth(&hub.key)
        .json(
            &json!({"model": "rerank-model", "query": "rust", "documents": ["rust lang", "java"]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r_rerank.status(), StatusCode::OK);
    assert_eq!(
        r_rerank.json::<Value>().await.unwrap()["results"][0]["index"],
        0
    );

    // 3. /v1/moderations
    let r_mod = client()
        .post(format!("{}/v1/moderations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "mod-model", "input": "have a nice day"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_mod.status(), StatusCode::OK);
    assert_eq!(
        r_mod.json::<Value>().await.unwrap()["results"][0]["flagged"],
        false
    );

    // 4. /v1/completions (stream: true) -> 绝不能注入 stream_options！
    let r_cmpl_stream = client()
        .post(format!("{}/v1/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "cmpl-model", "prompt": "hello", "stream": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_cmpl_stream.status(), StatusCode::OK);
    let sse_text = r_cmpl_stream.text().await.unwrap();
    assert!(sse_text.contains("\" world\""));
    assert!(sse_text.contains("[DONE]"));

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 4);
    assert_eq!(
        serde_json::from_slice::<Value>(&seen[0].body).unwrap()["model"],
        "embed-upstream"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&seen[1].body).unwrap()["model"],
        "rerank-upstream"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&seen[2].body).unwrap()["model"],
        "omni-mod-upstream"
    );
    let cmpl_req: Value = serde_json::from_slice(&seen[3].body).unwrap();
    assert_eq!(cmpl_req["model"], "cmpl-upstream");
    assert!(
        cmpl_req.get("stream_options").is_none(),
        "/v1/completions 绝不得自动注入 stream_options：{cmpl_req}"
    );
}

#[tokio::test]
async fn files_and_batches_lifecycle_pins_batch_to_file_owner_in_two_account_group() {
    let jsonl_file = b"{\"custom_id\":\"req-1\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{\"model\":\"gpt-4o\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}}\n".to_vec();
    let jsonl_clone = jsonl_file.clone();

    let (url_a, seen_a) =
        MockUpstream::spawn(move |req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/files") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "file-owner-a-1",
                    "object": "file",
                    "purpose": "batch",
                    "bytes": jsonl_clone.len(),
                    "filename": "batch.jsonl"
                })),
            )
                .into_response(),
            ("GET", "/v1/files/file-owner-a-1/content") => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/jsonl")
                .body(Body::from(jsonl_clone.clone()))
                .unwrap(),
            ("POST", "/v1/batches") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "batch-owner-a-1",
                    "object": "batch",
                    "input_file_id": "file-owner-a-1",
                    "status": "in_progress"
                })),
            )
                .into_response(),
            ("GET", "/v1/batches/batch-owner-a-1") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "batch-owner-a-1",
                    "object": "batch",
                    "status": "in_progress"
                })),
            )
                .into_response(),
            ("POST", "/v1/batches/batch-owner-a-1/cancel") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "batch-owner-a-1",
                    "object": "batch",
                    "status": "cancelling"
                })),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let (url_b, seen_b) =
        MockUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    let wired_a = wire_target(
        &hub,
        TargetSpec::new(
            "files-acct-a",
            &url_a,
            Protocol::OpenAiChat,
            "gpt-4o",
            "gpt-4o",
            100,
        ),
    )
    .await;
    let wired_b = wire_target(
        &hub,
        TargetSpec::new(
            "files-acct-b",
            &url_b,
            Protocol::OpenAiChat,
            "gpt-4o",
            "gpt-4o",
            10,
        ),
    )
    .await;

    // 1. POST /v1/files（无 model 字段的 multipart）-> 落在高优先级账号 A
    let boundary = "files-boundary";
    let mut mp = Vec::new();
    mp.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nbatch\r\n"
        )
        .as_bytes(),
    );
    mp.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"batch.jsonl\"\r\nContent-Type: application/jsonl\r\n\r\n"
        )
        .as_bytes(),
    );
    mp.extend_from_slice(&jsonl_file);
    mp.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let upload = client()
        .post(format!("{}/v1/files", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(upload.status(), StatusCode::OK);
    assert_eq!(
        upload.json::<Value>().await.unwrap()["id"],
        "file-owner-a-1"
    );

    // 2. GET /v1/files/{id}/content -> 命中账号 A 并流式返回原字节
    let download = client()
        .get(format!("{}/v1/files/file-owner-a-1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(
        download.bytes().await.unwrap().as_ref(),
        jsonl_file.as_slice()
    );

    // 反转优先级：把账号 B 抬到最高优先级 500，验证 POST /v1/batches 仍通过 input_file_id 严格钉死账号 A！
    let mut acct_b = hub
        .state
        .store
        .account(&wired_b.account_id)
        .await
        .unwrap()
        .unwrap();
    acct_b.default_priority = 500;
    hub.state.store.update_account(&acct_b, None).await.unwrap();
    hub.state.reload_config().await.unwrap();

    // 3. POST /v1/batches -> 必须命中账号 A，不得漂移到更高优先级的账号 B
    let batch_create = client()
        .post(format!("{}/v1/batches", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "input_file_id": "file-owner-a-1",
            "endpoint": "/v1/chat/completions",
            "completion_window": "24h"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_create.status(), StatusCode::OK);
    assert_eq!(
        batch_create.json::<Value>().await.unwrap()["id"],
        "batch-owner-a-1"
    );

    // 4. GET /v1/batches/{id}
    let batch_get = client()
        .get(format!("{}/v1/batches/batch-owner-a-1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(batch_get.status(), StatusCode::OK);
    assert_eq!(
        batch_get.json::<Value>().await.unwrap()["status"],
        "in_progress"
    );

    // 5. POST /v1/batches/{id}/cancel
    let batch_cancel = client()
        .post(format!(
            "{}/v1/batches/batch-owner-a-1/cancel",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(batch_cancel.status(), StatusCode::OK);
    assert_eq!(
        batch_cancel.json::<Value>().await.unwrap()["status"],
        "cancelling"
    );

    {
        let seen = seen_a.lock().unwrap();
        assert_eq!(seen.len(), 5);
        for req in seen.iter() {
            assert_eq!(
                api_key_of(&req.headers).as_deref(),
                Some(wired_a.api_key.as_str())
            );
        }
    }
    assert!(
        seen_b.lock().unwrap().is_empty(),
        "即使账号 B 优先级更高，input_file_id 钉死与 batch 生命周期也绝不能命中账号 B"
    );
}

#[tokio::test]
async fn anthropic_message_batches_rewrites_item_models_and_streams_jsonl_results() {
    let jsonl_results = concat!(
        "{\"custom_id\":\"r1\",\"result\":{\"type\":\"succeeded\",\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"ok 1\"}]}}}\n",
        "{\"custom_id\":\"r2\",\"result\":{\"type\":\"succeeded\",\"message\":{\"id\":\"msg_2\",\"content\":[{\"type\":\"text\",\"text\":\"ok 2\"}]}}}\n"
    );

    let (url_a, seen_a) =
        MockUpstream::spawn(move |req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/messages/batches") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "msgbatch_01",
                    "type": "message_batch",
                    "processing_status": "in_progress"
                })),
            )
                .into_response(),
            ("GET", "/v1/messages/batches/msgbatch_01/results") => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/x-jsonl")
                .body(Body::from(jsonl_results))
                .unwrap(),
            ("POST", "/v1/messages/batches/msgbatch_01/cancel") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "msgbatch_01",
                    "type": "message_batch",
                    "processing_status": "canceling"
                })),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let (url_b, seen_b) =
        MockUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "anth-batch-a",
            &url_a,
            Protocol::AnthropicMessages,
            "claude-alias",
            "claude-sonnet-4-5-upstream",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "anth-batch-b",
            &url_b,
            Protocol::AnthropicMessages,
            "claude-alias",
            "claude-sonnet-4-5-upstream",
            10,
        ),
    )
    .await;

    // 1. POST /v1/messages/batches（带 requests[*].params.model 别名改写）
    let create = client()
        .post(format!("{}/v1/messages/batches", hub.base_url))
        .header("x-api-key", &hub.key)
        .header("anthropic-version", "2023-06-01")
        .json(&json!({
            "requests": [
                {
                    "custom_id": "r1",
                    "params": {
                        "model": "claude-alias",
                        "max_tokens": 64,
                        "messages": [{"role": "user", "content": "one"}]
                    }
                },
                {
                    "custom_id": "r2",
                    "params": {
                        "model": "claude-alias",
                        "max_tokens": 64,
                        "messages": [{"role": "user", "content": "two"}]
                    }
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    assert_eq!(create.json::<Value>().await.unwrap()["id"], "msgbatch_01");

    // 2. GET /v1/messages/batches/{id}/results（JSONL 流式下载）
    let results = client()
        .get(format!(
            "{}/v1/messages/batches/msgbatch_01/results",
            hub.base_url
        ))
        .header("x-api-key", &hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(results.status(), StatusCode::OK);
    let results_text = results.text().await.unwrap();
    assert_eq!(results_text, jsonl_results);
    let lines: Vec<Value> = results_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["custom_id"], "r1");
    assert_eq!(lines[1]["custom_id"], "r2");

    // 3. POST /v1/messages/batches/{id}/cancel
    let cancel = client()
        .post(format!(
            "{}/v1/messages/batches/msgbatch_01/cancel",
            hub.base_url
        ))
        .header("x-api-key", &hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel.status(), StatusCode::OK);
    assert_eq!(
        cancel.json::<Value>().await.unwrap()["processing_status"],
        "canceling"
    );

    let seen = seen_a.lock().unwrap();
    assert_eq!(seen.len(), 3);
    let req_body: Value = serde_json::from_slice(&seen[0].body).unwrap();
    assert_eq!(
        req_body["requests"][0]["params"]["model"],
        "claude-sonnet-4-5-upstream"
    );
    assert_eq!(
        req_body["requests"][1]["params"]["model"],
        "claude-sonnet-4-5-upstream"
    );
    assert!(seen_b.lock().unwrap().is_empty());
}

#[tokio::test]
async fn slash_model_id_cors_preflight_isolation_and_unknown_route_404() {
    let (url, _seen) =
        MockUpstream::spawn(|_| (StatusCode::OK, axum::Json(json!({"ok": true}))).into_response())
            .await;
    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "slash-acct",
            &url,
            Protocol::OpenAiChat,
            "deepseek-ai/DeepSeek-V3",
            "deepseek-ai/DeepSeek-V3-real",
            100,
        ),
    )
    .await;

    // 1. 含斜杠模型 ID：GET /v1/models/deepseek-ai/DeepSeek-V3
    let model_resp = client()
        .get(format!(
            "{}/v1/models/deepseek-ai/DeepSeek-V3",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(model_resp.status(), StatusCode::OK);
    let model_body: Value = model_resp.json().await.unwrap();
    assert_eq!(model_body["id"], "deepseek-ai/DeepSeek-V3");
    assert_eq!(model_body["object"], "model");
    assert_eq!(model_body["owned_by"], "akhub");

    // 2. 网关路由 CORS 预检：OPTIONS /v1/images/edits（含 @google/genai 默认头 x-goog-api-client）
    let cors_gateway = client()
        .request(
            reqwest::Method::OPTIONS,
            format!("{}/v1/images/edits", hub.base_url),
        )
        .header(header::ORIGIN, "https://client.example.com")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
        .header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            "authorization, content-type, x-goog-api-key, x-goog-api-client",
        )
        .send()
        .await
        .unwrap();
    assert!(
        cors_gateway.status().is_success(),
        "OPTIONS /v1/images/edits 预检应成功，实际状态={}",
        cors_gateway.status()
    );
    assert_eq!(
        cors_gateway
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("*")
    );
    let allowed_headers: Vec<String> = cors_gateway
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(',')
        .map(|h| h.trim().to_ascii_lowercase())
        .filter(|h| !h.is_empty())
        .collect();
    for expected in [
        "authorization",
        "content-type",
        "x-goog-api-key",
        "x-goog-api-client",
    ] {
        assert!(
            allowed_headers.iter().any(|h| h == expected),
            "CORS Access-Control-Allow-Headers 缺少完整请求头 {expected}: {allowed_headers:?}"
        );
    }

    // 3. 确认 /admin 不返回网关通配 CORS
    for (method, path) in [
        (reqwest::Method::OPTIONS, "/admin"),
        (reqwest::Method::GET, "/admin"),
    ] {
        let admin_resp = client()
            .request(method, format!("{}{path}", hub.base_url))
            .header(header::ORIGIN, "https://evil.example.com")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .send()
            .await
            .unwrap();
        assert!(
            admin_resp
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none(),
            "/admin 绝不得返回通配 CORS 头，实际 headers={:?}",
            admin_resp.headers()
        );
    }

    // 4. 未知路由返回 404 route_not_found
    let missing = client()
        .get(format!("{}/v1/totally-unknown-route", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let missing_body: Value = missing.json().await.unwrap();
    assert_eq!(missing_body["error"]["code"], "route_not_found");
}

#[tokio::test]
async fn deepseek_tools_search_fetch_asr_tts_ocr_end_to_end() {
    let asr_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ocr_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let asr_calls_for_mock = Arc::clone(&asr_calls);
    let ocr_calls_for_mock = Arc::clone(&ocr_calls);

    let wav_payload: Vec<u8> = vec![
        b'R', b'I', b'F', b'F', 0x24, 0x00, 0x00, 0x00, b'W', b'A', b'V', b'E', 0x00, 0xFF, 0x10,
        0x20,
    ];
    let wav_for_mock = wav_payload.clone();

    let (upstream_url, seen) = MockUpstream::spawn(move |req| match req.path.as_str() {
        "/v1/tools/search" => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            json!({
                "results": [
                    {"title": "Rust Tokio", "url": "https://tokio.rs", "snippet": "Async runtime"}
                ]
            })
            .to_string(),
        )
            .into_response(),
        "/v1/tools/fetch" => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            json!({
                "title": "Tokio Docs",
                "content": "# Tokio\nGraceful shutdown"
            })
            .to_string(),
        )
            .into_response(),
        "/v1/tools/tts" => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "audio/wav")
            .header(header::CONTENT_LENGTH, wav_for_mock.len())
            .body(Body::from(wav_for_mock.clone()))
            .unwrap(),
        "/v1/tools/asr" => {
            let n = asr_calls_for_mock.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let body = if n == 0 {
                json!({"request_id": "asr-1", "text": "hello world", "duration_ms": 2400})
            } else {
                // DeepSeek ASR 允许 HTTP 200 返回内嵌 error，网关须原样透传而非改写 502。
                json!({"error": {"code": "silent_audio", "message": "no speech detected"}})
            };
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                body.to_string(),
            )
                .into_response()
        }
        "/v1/tools/ocr" => {
            let n = ocr_calls_for_mock.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let payload = if n == 0 {
                format!(
                    "\n\n{}",
                    json!({
                        "id": "ocr-1",
                        "object": "ocr.result",
                        "page_count": 2,
                        "pages": [{"index": 0, "markdown": "Page 1"}]
                    })
                )
            } else {
                format!(
                    "\n{}",
                    json!({"error": {"code": "corrupt_pdf", "message": "failed to parse pdf"}})
                )
            };
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                payload,
            )
                .into_response()
        }
        other => (StatusCode::NOT_FOUND, format!("unexpected {other}")).into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "deepseek-official",
            &upstream_url,
            Protocol::OpenAiChat,
            "deepseek-chat",
            "deepseek-chat",
            100,
        ),
    )
    .await;

    // 1. POST /v1/tools/search（无 model 字段，原样透传）
    let search_resp = client()
        .post(format!("{}/v1/tools/search", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"query": "Rust tokio graceful shutdown", "count": 5, "need_content": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(search_resp.status(), StatusCode::OK);
    let search_json: Value = search_resp.json().await.unwrap();
    assert_eq!(search_json["results"][0]["title"], "Rust Tokio");
    let _ = wait_for_record(&hub, "tools_search").await;

    // 2. POST /v1/tools/fetch（无 model 字段，原样透传）
    let fetch_resp = client()
        .post(format!("{}/v1/tools/fetch", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"url": "https://tokio.rs"}))
        .send()
        .await
        .unwrap();
    assert_eq!(fetch_resp.status(), StatusCode::OK);
    let fetch_json: Value = fetch_resp.json().await.unwrap();
    assert_eq!(fetch_json["title"], "Tokio Docs");
    let _ = wait_for_record(&hub, "tools_fetch").await;

    // 3. POST /v1/tools/tts（无 model 字段，二进制音频流直通）
    let tts_resp = client()
        .post(format!("{}/v1/tools/tts", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"text": "你好 DeepSeek", "voice_id": "stella", "format": "wav"}))
        .send()
        .await
        .unwrap();
    assert_eq!(tts_resp.status(), StatusCode::OK);
    assert_eq!(
        tts_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("audio/wav")
    );
    let tts_bytes = tts_resp.bytes().await.unwrap();
    assert_eq!(tts_bytes.as_ref(), wav_payload.as_slice());
    let _ = wait_for_record(&hub, "tools_tts").await;

    // 4. POST /v1/tools/asr（multipart 音频上传，覆盖正常 200 与 200 内嵌 error）
    let asr_boundary = "----AkhubAsrBoundary";
    let asr_body = format!(
        "--{asr_boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\nContent-Type: audio/wav\r\n\r\nRIFFDATA\r\n--{asr_boundary}--\r\n"
    );
    let asr_ok = client()
        .post(format!("{}/v1/tools/asr", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={asr_boundary}"),
        )
        .body(asr_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(asr_ok.status(), StatusCode::OK);
    let asr_ok_json: Value = asr_ok.json().await.unwrap();
    assert_eq!(asr_ok_json["text"], "hello world");
    let _ = wait_for_record(&hub, "tools_asr").await;

    let asr_embedded_err = client()
        .post(format!("{}/v1/tools/asr", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={asr_boundary}"),
        )
        .body(asr_body)
        .send()
        .await
        .unwrap();
    assert_eq!(asr_embedded_err.status(), StatusCode::OK);
    let asr_err_json: Value = asr_embedded_err.json().await.unwrap();
    assert_eq!(asr_err_json["error"]["code"], "silent_audio");

    // 5. POST /v1/tools/ocr（multipart 文档上传，覆盖前导 \n 保活与 200 内嵌 error 原样透传）
    let ocr_boundary = "----AkhubOcrBoundary";
    let ocr_body = format!(
        "--{ocr_boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"doc.pdf\"\r\nContent-Type: application/pdf\r\n\r\n%PDF-1.7\r\n--{ocr_boundary}\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nrich_layout_recognition\r\n--{ocr_boundary}--\r\n"
    );
    let ocr_ok = client()
        .post(format!("{}/v1/tools/ocr", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={ocr_boundary}"),
        )
        .body(ocr_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(ocr_ok.status(), StatusCode::OK);
    let ocr_raw = ocr_ok.text().await.unwrap();
    assert!(
        ocr_raw.starts_with("\n\n{"),
        "OCR 前导 keepalive 换行应零缓冲原样透传，实际={ocr_raw:?}"
    );
    let ocr_json: Value = serde_json::from_str(ocr_raw.trim()).unwrap();
    assert_eq!(ocr_json["page_count"], 2);
    let _ = wait_for_record(&hub, "tools_ocr").await;

    let ocr_embedded_err = client()
        .post(format!("{}/v1/tools/ocr", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={ocr_boundary}"),
        )
        .body(ocr_body)
        .send()
        .await
        .unwrap();
    assert_eq!(ocr_embedded_err.status(), StatusCode::OK);
    let ocr_err_raw = ocr_embedded_err.text().await.unwrap();
    let ocr_err_json: Value = serde_json::from_str(ocr_err_raw.trim()).unwrap();
    assert_eq!(ocr_err_json["error"]["code"], "corrupt_pdf");

    // 校验发往上游的所有请求：均替换成上游凭据，无 model 注入，multipart 保留 boundary。
    let records = seen.lock().unwrap();
    assert_eq!(
        records.len(),
        7,
        "五个工具端点共 7 次上游请求，不应多发重试"
    );
    for rec in records.iter() {
        assert_eq!(
            api_key_of(&rec.headers).as_deref(),
            Some(wired.api_key.as_str())
        );
    }
    for json_path in ["/v1/tools/search", "/v1/tools/fetch", "/v1/tools/tts"] {
        let req = records.iter().find(|r| r.path == json_path).unwrap();
        let sent: Value = serde_json::from_slice(&req.body).unwrap();
        assert!(
            sent.get("model").is_none(),
            "{json_path} 无 model 请求不得被注入 model 字段：{sent}"
        );
        assert!(
            sent.get("stream_options").is_none(),
            "{json_path} 不得被注入 stream_options：{sent}"
        );
    }
    for (mp_path, expected_boundary) in [
        ("/v1/tools/asr", asr_boundary),
        ("/v1/tools/ocr", ocr_boundary),
    ] {
        let req = records.iter().find(|r| r.path == mp_path).unwrap();
        let ct = req
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            ct.contains(expected_boundary),
            "{mp_path} 应保留原始 multipart boundary，实际 Content-Type={ct}"
        );
    }
}

#[tokio::test]
async fn deepseek_tools_search_failover_on_404_and_optional_model_routing() {
    let (unsupported_url, seen_unsupported) = MockUpstream::spawn(|req| {
        if req.path == "/v1/tools/search" {
            return (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"error": {"message": "not found"}}).to_string(),
            )
                .into_response();
        }
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            json!({
                "id": "chatcmpl-a",
                "object": "chat.completion",
                "model": "gpt-5",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]
            })
            .to_string(),
        )
            .into_response()
    })
    .await;

    let (deepseek_url, seen_deepseek) = MockUpstream::spawn(|req| {
        if req.path == "/v1/tools/search" {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"results": [{"title": "From DeepSeek"}]}).to_string(),
            )
                .into_response();
        }
        (StatusCode::NOT_FOUND, "not found").into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    // 高优先级账号 A（普通 OpenAI 渠道，无 /v1/tools/search 返回 404）
    let acc_a = wire_target(
        &hub,
        TargetSpec::new(
            "openai-no-tools",
            &unsupported_url,
            Protocol::OpenAiChat,
            "gpt-5",
            "gpt-5",
            100,
        ),
    )
    .await;
    // 低优先级账号 B（DeepSeek 官号，提供 /v1/tools/search）
    let _acc_b = wire_target(
        &hub,
        TargetSpec::new(
            "deepseek-tools-capable",
            &deepseek_url,
            Protocol::OpenAiChat,
            "deepseek-chat",
            "deepseek-v3-upstream",
            50,
        ),
    )
    .await;

    // 1. 无 model 请求：先命中高优先级 A（404），自动故障切换到 B 并成功返回。
    let failover_resp = client()
        .post(format!("{}/v1/tools/search", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"query": "akhub deepseek search"}))
        .send()
        .await
        .unwrap();
    assert_eq!(failover_resp.status(), StatusCode::OK);
    let body: Value = failover_resp.json().await.unwrap();
    assert_eq!(body["results"][0]["title"], "From DeepSeek");
    assert_eq!(seen_unsupported.lock().unwrap().len(), 1);
    assert_eq!(seen_deepseek.lock().unwrap().len(), 1);
    let acc_a_target = hub.state.runtime.health.target(&acc_a.target_id);
    let acc_a_account = hub.state.runtime.health.account(&acc_a.account_id);
    assert_eq!(
        acc_a_target.status(&acc_a_account, None),
        akhub::health::TargetStatus::Active,
        "工具端点 404 切号不得触发原账号熔断，以免影响常规推理流量"
    );

    // 2. 携带可选 model 请求：直接精准路由到 deepseek-chat 对应账号 B，不再打到 A。
    let targeted_resp = client()
        .post(format!("{}/v1/tools/search", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "deepseek-chat", "query": "direct route"}))
        .send()
        .await
        .unwrap();
    assert_eq!(targeted_resp.status(), StatusCode::OK);
    assert_eq!(
        seen_unsupported.lock().unwrap().len(),
        1,
        "指定 model 后不应再访问无关账号 A"
    );
    {
        let deepseek_reqs = seen_deepseek.lock().unwrap();
        assert_eq!(deepseek_reqs.len(), 2);
        let sent: Value = serde_json::from_slice(&deepseek_reqs[1].body).unwrap();
        assert_eq!(sent["model"], "deepseek-v3-upstream");
    }

    // 3. 账号 A 的常规推理流量未受工具 404 影响，继续 200 成功。
    let chat_resp = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "gpt-5", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(chat_resp.status(), StatusCode::OK);
}
