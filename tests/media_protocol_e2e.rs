//! 生图与生视频媒体能力路由、跨协议适配与响应归一化端到端验收（Issue #19）：
//! 1. 账号/目标级 `media_capabilities` 精准选路与混池隔离，以及 Admin API / 便携备份持久化；
//! 2. `POST /v1/images/generations`（含 multipart `/edits`、`/generations/async`）→ 上游
//!    `POST /v1/chat/completions`（JSON 与 SSE 响应提取 + 异步任务可轮询）；
//! 3. 显式配置模型（目标级 `chat_to_images`）`POST /v1/chat/completions` → 上游
//!    `POST /v1/images/generations`（非流式 JSON 与流式 SSE 包装，且不影响同账号普通对话模型）；
//! 4. 原生生图参数规范化（`reference_images` / `aspect_ratio` / `resolution`）与
//!    `response_format = "b64_json"` 安全拉取回填（含 SSRF 拦截与体积上限保护）；
//! 5. OpenAI `/v1/videos*` → Ark `/api/v3/contents/generations/tasks*` 完整生命周期
//!    （multipart → Ark JSON `content[]`、状态轮询翻译、302 公网重定向与内网流式回落下载、
//!    DELETE 映射与 504 计费防重）；
//! 6. Ark `/api/v3/contents/generations/tasks*` → OpenAI `/v1/videos*` 完整生命周期
//!    （Ark JSON + Base64 首帧 → OpenAI multipart `input_reference`、轮询探测公网 302 与
//!    网关 `/v1/videos/{id}/content` 回落下载、DELETE 映射）。

mod common;

use std::sync::{Arc, Mutex};

use akhub::domain::{MediaCapability, Protocol};
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use common::{TargetSpec, client, spawn_akhub, wire_extra_target_with_media, wire_target};
use serde_json::{Value, json};

#[derive(Debug, Clone)]
struct SeenRequest {
    method: String,
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl SeenRequest {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("upstream body should be valid JSON")
    }
}

fn tiny_png_bytes() -> Vec<u8> {
    // 合法 PNG 魔数头（供 sniff_media_mime / sniff_base64_image_mime 识别为 image/png）。
    vec![
        0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D',
        b'R', 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00,
    ]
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
            State(up): State<MockUpstream>,
            method: Method,
            uri: Uri,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            let rec = SeenRequest {
                method: method.to_string(),
                path: uri.path().to_string(),
                query: uri.query().map(str::to_string),
                headers,
                body: body.to_vec(),
            };
            let resp = (up.responder)(&rec);
            up.seen.lock().unwrap().push(rec);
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

fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

fn push_mp_field(out: &mut Vec<u8>, boundary: &str, name: &str, value: &str) {
    out.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
        )
        .as_bytes(),
    );
}

fn push_mp_file(
    out: &mut Vec<u8>,
    boundary: &str,
    name: &str,
    filename: &str,
    content_type: &str,
    bytes: &[u8],
) {
    out.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

fn finish_mp(out: &mut Vec<u8>, boundary: &str) {
    out.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
}

/// 1. 混池媒体能力隔离选路：不同媒体能力账号不会错打 404，只命中具备对应能力的账号。
#[tokio::test]
async fn media_capabilities_isolate_mixed_pool_routing() {
    let (ark_url, ark_seen) = MockUpstream::spawn(|req| {
        if req.path == "/api/v3/contents/generations/tasks" {
            return axum::Json(json!({"id": "cgt-route-1", "status": "queued"})).into_response();
        }
        StatusCode::NOT_FOUND.into_response()
    })
    .await;
    let (img_url, img_seen) = MockUpstream::spawn(|req| {
        if req.path == "/v1/images/generations" {
            return axum::Json(json!({
                "created": 100,
                "data": [{"url": "https://cdn.example/route.png"}]
            }))
            .into_response();
        }
        StatusCode::NOT_FOUND.into_response()
    })
    .await;
    let (mm_url, mm_seen) = MockUpstream::spawn(|req| {
        if req.path == "/v1/video_generation" {
            return axum::Json(json!({"task_id": "mm-task-1"})).into_response();
        }
        StatusCode::NOT_FOUND.into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    // 刻意把 Ark 账号优先级设最高（100）、Images 次之（50）、MiniMax 最低（10），
    // 验证生图与 MiniMax 请求直接跳过更高优先级的 Ark 账号，绝不错打 404。
    wire_target(
        &hub,
        TargetSpec::new(
            "ark-only",
            &ark_url,
            Protocol::OpenAiChat,
            "mix-m",
            "mix-m",
            100,
        )
        .media_capabilities([MediaCapability::ArkVideoTasks]),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "img-only",
            &img_url,
            Protocol::OpenAiChat,
            "mix-m",
            "mix-m",
            50,
        )
        .media_capabilities([MediaCapability::NativeImages]),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "mm-only",
            &mm_url,
            Protocol::OpenAiChat,
            "mix-m",
            "mix-m",
            10,
        )
        .media_capabilities([MediaCapability::MinimaxVideo]),
    )
    .await;

    // 生图请求直达 img-only，不打 ark-only 与 mm-only。
    let r1 = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "mix-m", "prompt": "a cat"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(img_seen.lock().unwrap().len(), 1);
    assert!(
        ark_seen.lock().unwrap().is_empty(),
        "Ark 账号不应被生图请求命中"
    );
    assert!(
        mm_seen.lock().unwrap().is_empty(),
        "MiniMax 账号不应被生图请求命中"
    );

    // MiniMax 请求直达 mm-only，不打 ark-only 与 img-only。
    let r2 = client()
        .post(format!("{}/v1/video_generation", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "mix-m", "prompt": "waves"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(mm_seen.lock().unwrap().len(), 1);
    assert!(ark_seen.lock().unwrap().is_empty());

    // Ark 请求直达 ark-only。
    let r3 = client()
        .post(format!(
            "{}/api/v3/contents/generations/tasks",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "mix-m", "content": [{"type": "text", "text": "sunset"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(ark_seen.lock().unwrap().len(), 1);
}

/// 2. 生图 → 对话适配（ImagesToChat）：覆盖 JSON、SSE 流式提取、multipart `/edits`、
///    `/generations/async` 同步包装 + 轮询回放，以及 `b64_json` 安全回填。
#[tokio::test]
async fn images_to_chat_adapter_handles_json_sse_multipart_edits_and_async() {
    let sample_png = b"\x89PNG\r\n\x1a\nfake-png-bytes-123456";
    let sample_png_b64 = base64::engine::general_purpose::STANDARD.encode(sample_png);

    let (cdn_url, cdn_seen) = MockUpstream::spawn(move |_| {
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "image/png")
            .body(axum::body::Body::from(sample_png.to_vec()))
            .unwrap()
    })
    .await;

    let cdn_for_chat = cdn_url.clone();
    let (chat_url, chat_seen) = MockUpstream::spawn(move |req| {
        assert_eq!(req.path, "/v1/chat/completions");
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        let content = &body["messages"][0]["content"];
        let text = content
            .as_str()
            .or_else(|| content[0]["text"].as_str())
            .unwrap_or("");

        if text.contains("sse-mode") {
            let sse = format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"![out]({cdn_for_chat}/\"}}}}]}}\n\n\
                 data: {{\"choices\":[{{\"delta\":{{\"content\":\"pic.png)\"}}}}]}}\n\n\
                 data: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":5,\"completion_tokens\":10,\"total_tokens\":15}}}}\n\n\
                 data: [DONE]\n\n"
            );
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(axum::body::Body::from(sse))
                .unwrap();
        }
        axum::Json(json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": format!("生成完成：\n![img]({cdn_for_chat}/gen.png)")
                },
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 8, "completion_tokens": 12, "total_tokens": 20}
        }))
        .into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "chat-img-acct",
            &chat_url,
            Protocol::OpenAiChat,
            "nano-banana",
            "nano-banana-chat",
            100,
        )
        .media_capabilities([MediaCapability::ChatImages]),
    )
    .await;

    // 2a. POST /v1/images/generations + response_format=b64_json -> Chat 返回 URL -> 安全下载回填 b64_json
    let resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "nano-banana",
            "prompt": "画一只星空猫",
            "response_format": "b64_json"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["data"][0]["b64_json"], sample_png_b64);
    assert!(body["data"][0].get("url").is_none());
    assert_eq!(cdn_seen.lock().unwrap().len(), 1);

    // 2b. 上游返回 SSE 流式 Chat 响应 -> 提取出标准 Images URL 响应
    let sse_resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "nano-banana", "prompt": "sse-mode 霓虹城市"}))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_body: Value = sse_resp.json().await.unwrap();
    assert_eq!(sse_body["data"][0]["url"], format!("{cdn_url}/pic.png"));

    // 2c. multipart POST /v1/images/edits -> 转换为 Chat 多模态 image_url (data:image/png;base64,...)
    let boundary = "img-edit-chat-b";
    let mut mp = Vec::new();
    push_mp_field(&mut mp, boundary, "model", "nano-banana");
    push_mp_field(&mut mp, boundary, "prompt", "换成雪景背景");
    push_mp_file(
        &mut mp,
        boundary,
        "image",
        "cat.png",
        "image/png",
        sample_png,
    );
    finish_mp(&mut mp, boundary);
    let edit_resp = client()
        .post(format!("{}/v1/images/edits", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(edit_resp.status(), StatusCode::OK);
    {
        let seen = chat_seen.lock().unwrap();
        let last_chat: Value = serde_json::from_slice(&seen.last().unwrap().body).unwrap();
        assert_eq!(last_chat["model"], "nano-banana-chat");
        let parts = last_chat["messages"][0]["content"].as_array().unwrap();
        assert_eq!(parts[0]["text"], "换成雪景背景");
        assert_eq!(
            parts[1]["image_url"]["url"],
            format!("data:image/png;base64,{sample_png_b64}")
        );
    }

    // 2d. POST /v1/images/generations/async -> 202 completed + GET /v1/images/tasks/{id} 直接回放
    let async_resp = client()
        .post(format!("{}/v1/images/generations/async", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "nano-banana", "prompt": "异步测试"}))
        .send()
        .await
        .unwrap();
    assert_eq!(async_resp.status(), StatusCode::ACCEPTED);
    let task: Value = async_resp.json().await.unwrap();
    let task_id = task["id"].as_str().unwrap().to_string();
    assert_eq!(task["status"], "completed");
    assert_eq!(
        task["result"]["data"][0]["url"],
        format!("{cdn_url}/gen.png")
    );

    let before_poll = chat_seen.lock().unwrap().len();
    let poll_resp = client()
        .get(format!("{}/v1/images/tasks/{task_id}", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll_resp.status(), StatusCode::OK);
    let polled: Value = poll_resp.json().await.unwrap();
    assert_eq!(polled["id"], task_id);
    assert_eq!(polled["status"], "completed");
    assert_eq!(
        chat_seen.lock().unwrap().len(),
        before_poll,
        "合成异步任务轮询不应再打上游"
    );
    hub.state.recorder.flush().await;
    let replay = hub
        .state
        .store
        .list_request_records(20, 0)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.endpoint.as_deref() == Some("images_tasks"))
        .unwrap();
    assert!(replay.account_id.is_some(), "保留原任务归属");
    assert_eq!(replay.attempts, 0);
    assert!(replay.attempts_detail.is_empty());
    assert!(replay.upstream_status.is_none());
}

/// 3. 对话 → 生图适配（ChatToImages）：仅对显式声明 `chat_to_images` 的模型生效，
///    同时兼容非流式 JSON 与流式 SSE 响应，不影响同账号下的普通对话模型。
#[tokio::test]
async fn chat_to_images_adapter_works_for_explicit_model_streaming_and_non_streaming() {
    let (up_url, seen) = MockUpstream::spawn(|req| match req.path.as_str() {
        "/v1/chat/completions" => axum::Json(json!({
            "id": "chatcmpl-normal",
            "object": "chat.completion",
            "created": 100,
            "model": "gpt-normal-up",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}]
        }))
        .into_response(),
        "/v1/images/generations" => axum::Json(json!({
            "created": 1_700_000_000,
            "data": [{"url": "https://cdn.example/z-image.png"}],
            "usage": {"input_tokens": 10, "output_tokens": 20}
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "shared-acct",
            &up_url,
            Protocol::OpenAiChat,
            "gpt-normal",
            "gpt-normal-up",
            100,
        ),
    )
    .await;
    // 同一账号上为 `z-image-turbo` 单独配置目标级 `chat_to_images` 覆盖。
    wire_extra_target_with_media(
        &hub,
        &wired.account_id,
        "z-image-turbo",
        "achernar-z-image-turbo",
        Some(akhub::domain::MediaCapabilities::from_iter([
            MediaCapability::NativeImages,
            MediaCapability::ChatToImages,
        ])),
    )
    .await;

    // 3a. 普通对话模型仍走原生 /v1/chat/completions。
    let normal = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "gpt-normal",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(normal.status(), StatusCode::OK);
    assert_eq!(
        normal.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "hello"
    );

    // 3b. 显式配置模型非流式 Chat -> 上游 /v1/images/generations -> 包装标准 Chat JSON。
    let non_stream = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "z-image-turbo",
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "赛博朋克雨夜"},
                    {"type": "image_url", "image_url": {"url": "https://cdn.example/ref.png"}}
                ]
            }],
            "aspect_ratio": "16:9",
            "resolution": "2K"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(non_stream.status(), StatusCode::OK);
    let non_stream_json: Value = non_stream.json().await.unwrap();
    assert_eq!(non_stream_json["model"], "z-image-turbo");
    assert_eq!(
        non_stream_json["choices"][0]["message"]["content"],
        "![image](https://cdn.example/z-image.png)"
    );

    // 3c. 流式 Chat (`stream: true`) -> 上游 /v1/images/generations -> 包装标准 Chat SSE。
    let stream_resp = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "z-image-turbo",
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "日出雪山"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(stream_resp.status(), StatusCode::OK);
    assert!(
        stream_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let sse_text = stream_resp.text().await.unwrap();
    assert!(sse_text.contains("![image](https://cdn.example/z-image.png)"));
    assert!(sse_text.contains("\"total_tokens\":30"));
    assert!(sse_text.contains("data: [DONE]"));

    let recs = seen.lock().unwrap();
    assert_eq!(recs[0].path, "/v1/chat/completions");
    assert_eq!(recs[1].path, "/v1/images/generations");
    let img_req: Value = serde_json::from_slice(&recs[1].body).unwrap();
    assert_eq!(img_req["model"], "achernar-z-image-turbo");
    assert_eq!(img_req["prompt"], "赛博朋克雨夜");
    assert_eq!(img_req["image"], "https://cdn.example/ref.png");
    assert_eq!(img_req["size"], "2560x1440");
    assert_eq!(recs[2].path, "/v1/images/generations");
}

/// 4. 原生生图参数归一化与 `b64_json` 安全回填（含 SSRF 拦截与体积上限保护）。
#[tokio::test]
async fn native_images_normalize_params_and_enforce_b64_backfill_security() {
    let tiny_png = b"\x89PNG\r\n\x1a\nok-bytes";
    let (cdn_url, _) = MockUpstream::spawn(move |req| {
        if req.path == "/huge.png" {
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "image/png")
                .body(axum::body::Body::from(vec![0xABu8; 2048]))
                .unwrap();
        }
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "image/png")
            .body(axum::body::Body::from(tiny_png.to_vec()))
            .unwrap()
    })
    .await;

    let cdn_for_up = cdn_url.clone();
    let (up_url, seen) = MockUpstream::spawn(move |req| {
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        let prompt = body["prompt"].as_str().unwrap_or("");
        let img_url = if prompt.contains("ssrf") {
            "file:///etc/passwd".to_string()
        } else {
            format!("{cdn_for_up}/ok.png")
        };
        axum::Json(json!({
            "created": 1234,
            "data": [{"url": img_url}]
        }))
        .into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "native-img",
            &up_url,
            Protocol::OpenAiChat,
            "sd-5",
            "sd-5-up",
            100,
        )
        .media_capabilities([MediaCapability::NativeImages]),
    )
    .await;

    // 4a. 参数归一化 + b64_json 回填成功
    let ok = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "sd-5",
            "prompt": "normal",
            "reference_images": ["https://cdn.example/ref1.png"],
            "aspect_ratio": "16:9",
            "resolution": "2K",
            "response_format": "b64_json"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let ok_json: Value = ok.json().await.unwrap();
    assert_eq!(
        ok_json["data"][0]["b64_json"],
        base64::engine::general_purpose::STANDARD.encode(tiny_png)
    );
    assert!(ok_json["data"][0].get("url").is_none());
    let sent: Value = serde_json::from_slice(&seen.lock().unwrap()[0].body).unwrap();
    assert_eq!(sent["image"], "https://cdn.example/ref1.png");
    assert_eq!(sent["size"], "2560x1440");

    // 4b. 危险协议 URL 触发安全拦截（502）且不重复下单
    let blocked = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "sd-5",
            "prompt": "ssrf-test",
            "response_format": "b64_json"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(seen.lock().unwrap().len(), 2, "安全拦截后不得重试下单");

    // 4c. 直接校验 `backfill_b64_json` 的内网 SSRF 拦截（allow_private = false）与体积上限保护
    let mut private_payload = json!({"data": [{"url": format!("{cdn_url}/ok.png")}]});
    let ssrf_err = akhub::gateway::media::backfill_b64_json(
        &hub.state,
        false,
        &mut private_payload,
        1024 * 1024,
    )
    .await
    .unwrap_err();
    assert!(
        ssrf_err.contains("安全策略拒绝") || ssrf_err.contains("环回"),
        "应拦截内网地址，实际：{ssrf_err}"
    );

    let mut huge_payload = json!({"data": [{"url": format!("{cdn_url}/huge.png")}]});
    let size_err =
        akhub::gateway::media::backfill_b64_json(&hub.state, true, &mut huge_payload, 512)
            .await
            .unwrap_err();
    assert!(
        size_err.contains("体积超过上限"),
        "应拦截超限响应，实际：{size_err}"
    );
}

/// 5. OpenAI `/v1/videos*` → Ark `/api/v3/contents/generations/tasks*` 完整生命周期：
///    multipart 首帧 → Ark JSON、轮询翻译、302 公网重定向 & 内网流式回落、DELETE 与 504 防重。
#[tokio::test]
async fn openai_videos_to_ark_full_lifecycle_and_paid_safety() {
    let sample_png = b"\x89PNG\r\n\x1a\nfirst-frame-png";
    let sample_mp4 = b"\x00\x00\x00\x18ftypmp42ark-stream-video-bytes";

    let (private_cdn_url, private_cdn_seen) = MockUpstream::spawn(move |req| {
        assert!(
            !req.headers.contains_key(header::AUTHORIZATION),
            "内网回落流代取不得泄漏上游鉴权头"
        );
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "video/mp4")
            .header(header::CONTENT_LENGTH, sample_mp4.len().to_string())
            .body(axum::body::Body::from(sample_mp4.to_vec()))
            .unwrap()
    })
    .await;

    let private_cdn_for_ark = private_cdn_url.clone();
    let (ark_url, ark_seen) =
        MockUpstream::spawn(move |req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/api/v3/contents/generations/tasks") => {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                let text = body["content"][0]["text"].as_str().unwrap_or("");
                if text.contains("timeout-504") {
                    return StatusCode::GATEWAY_TIMEOUT.into_response();
                }
                let id = if text.contains("public-302") {
                    "cgt-pub-1"
                } else {
                    "cgt-priv-1"
                };
                axum::Json(json!({"id": id, "status": "queued", "created_at": 2000}))
                    .into_response()
            }
            ("GET", "/api/v3/contents/generations/tasks/cgt-priv-1") => axum::Json(json!({
                "id": "cgt-priv-1",
                "model": "ark-seedance-up",
                "status": "succeeded",
                "created_at": 2000,
                "updated_at": 2050,
                "duration": 5,
                "resolution": "1080p",
                "ratio": "16:9",
                "content": {"video_url": format!("{private_cdn_for_ark}/cgt-priv-1.mp4")}
            }))
            .into_response(),
            ("GET", "/api/v3/contents/generations/tasks/cgt-pub-1") => axum::Json(json!({
                "id": "cgt-pub-1",
                "model": "ark-seedance-up",
                "status": "succeeded",
                "created_at": 2000,
                "updated_at": 2050,
                "content": {"video_url": "https://1.1.1.1/public-ark-video.mp4"}
            }))
            .into_response(),
            ("DELETE", "/api/v3/contents/generations/tasks/cgt-priv-1") => {
                StatusCode::NO_CONTENT.into_response()
            }
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let (backup_url, backup_seen) =
        MockUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "ark-primary",
            &ark_url,
            Protocol::OpenAiChat,
            "seedance",
            "ark-seedance-up",
            100,
        )
        .media_capabilities([MediaCapability::ArkVideoTasks]),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "ark-backup",
            &backup_url,
            Protocol::OpenAiChat,
            "seedance",
            "ark-seedance-up",
            10,
        )
        .media_capabilities([MediaCapability::ArkVideoTasks]),
    )
    .await;

    // 5a. multipart POST /v1/videos -> 适配为 Ark JSON
    let boundary = "oai-to-ark-b";
    let mut mp = Vec::new();
    push_mp_field(&mut mp, boundary, "model", "seedance");
    push_mp_field(&mut mp, boundary, "prompt", "海浪拍岸");
    push_mp_field(&mut mp, boundary, "seconds", "5");
    push_mp_field(&mut mp, boundary, "size", "1920x1080");
    push_mp_field(&mut mp, boundary, "generate_audio", "true");
    push_mp_file(
        &mut mp,
        boundary,
        "input_reference",
        "frame.png",
        "image/png",
        sample_png,
    );
    finish_mp(&mut mp, boundary);

    let created = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let created_json: Value = created.json().await.unwrap();
    assert_eq!(created_json["id"], "cgt-priv-1");
    assert_eq!(created_json["object"], "video");
    assert_eq!(created_json["model"], "seedance");
    assert_eq!(created_json["status"], "queued");

    {
        let sent: Value = serde_json::from_slice(&ark_seen.lock().unwrap()[0].body).unwrap();
        assert_eq!(sent["model"], "ark-seedance-up");
        assert_eq!(sent["duration"], 5);
        assert_eq!(sent["resolution"], "1080p");
        assert_eq!(sent["ratio"], "16:9");
        assert_eq!(sent["generate_audio"], true);
        assert_eq!(sent["content"][0]["text"], "海浪拍岸");
        assert_eq!(sent["content"][1]["role"], "first_frame");
        assert!(
            sent["content"][1]["image_url"]["url"]
                .as_str()
                .unwrap()
                .starts_with("data:image/png;base64,")
        );
    }

    // 5b. GET /v1/videos/cgt-priv-1 -> Ark 轮询翻译回 OpenAI Video
    let status_resp = client()
        .get(format!("{}/v1/videos/cgt-priv-1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Value = status_resp.json().await.unwrap();
    assert_eq!(status_json["status"], "completed");
    assert_eq!(status_json["progress"], 100);
    assert_eq!(status_json["model"], "seedance");
    assert_eq!(status_json["seconds"], "5");
    assert_eq!(status_json["size"], "1920x1080");

    // 5c. GET /v1/videos/cgt-priv-1/content -> 内网 URL 回落流式代取 MP4
    let dl = client()
        .get(format!("{}/v1/videos/cgt-priv-1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(dl.status(), StatusCode::OK);
    assert_eq!(dl.bytes().await.unwrap().as_ref(), sample_mp4);
    assert_eq!(private_cdn_seen.lock().unwrap().len(), 1);

    // 5d. 公网 video_url -> 302 Found + Location 零双倍带宽重定向
    let pub_create = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "seedance", "prompt": "public-302 test", "seconds": "4"}))
        .send()
        .await
        .unwrap();
    assert_eq!(pub_create.status(), StatusCode::OK);
    let pub_dl = no_redirect_client()
        .get(format!("{}/v1/videos/cgt-pub-1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(pub_dl.status(), StatusCode::FOUND);
    assert_eq!(
        pub_dl.headers().get(header::LOCATION).unwrap(),
        "https://1.1.1.1/public-ark-video.mp4"
    );

    // 5e. DELETE /v1/videos/cgt-priv-1 -> 映射到 Ark DELETE 并返回标准 OpenAI 删除 JSON
    let del = client()
        .delete(format!("{}/v1/videos/cgt-priv-1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
    assert_eq!(del.json::<Value>().await.unwrap()["deleted"], true);

    // 5f. 504 计费创建单次防重：绝不故障转移到 backup 账号
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(30, 0).await.unwrap();
    let del = rows
        .iter()
        .find(|r| r.endpoint.as_deref() == Some("videos_delete"))
        .unwrap();
    assert_eq!(
        del.attempts_detail[0].endpoint.as_deref(),
        Some("ark_video_tasks_delete")
    );
    let download = rows
        .iter()
        .find(|r| r.endpoint.as_deref() == Some("videos_content") && r.http_status == 200)
        .unwrap();
    assert!(
        download.attempts_detail.last().unwrap().key_id.is_none(),
        "脱鉴权获取视频不能把凭据记在该跳上"
    );
    let t504 = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "seedance", "prompt": "timeout-504"}))
        .send()
        .await
        .unwrap();
    assert_eq!(t504.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(
        backup_seen.lock().unwrap().is_empty(),
        "504 后严禁换号二次下单"
    );
}

/// 6. Ark `/api/v3/contents/generations/tasks*` → OpenAI `/v1/videos*` 完整生命周期：
///    Base64 首帧转 multipart `input_reference`、轮询探测 302 与回落流、DELETE 映射。
#[tokio::test]
async fn ark_videos_to_openai_full_lifecycle() {
    let sample_png = b"\x89PNG\r\n\x1a\nark-first-frame";
    let sample_png_b64 = base64::engine::general_purpose::STANDARD.encode(sample_png);
    let sample_mp4 = b"\x00\x00\x00\x18ftypmp42openai-direct-stream";

    let (oai_url, oai_seen) =
        MockUpstream::spawn(move |req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => {
                let is_mp = req
                    .headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.contains("multipart/form-data"));
                let id = if is_mp {
                    "vid-from-ark-mp"
                } else {
                    "vid-from-ark-pub"
                };
                axum::Json(json!({
                    "id": id,
                    "object": "video",
                    "model": "oai-video-up",
                    "status": "queued",
                    "created_at": 3000
                }))
                .into_response()
            }
            ("GET", "/v1/videos/vid-from-ark-mp") => axum::Json(json!({
                "id": "vid-from-ark-mp",
                "object": "video",
                "model": "oai-video-up",
                "status": "completed",
                "seconds": "4",
                "size": "1280x720",
                "created_at": 3000,
                "completed_at": 3040
            }))
            .into_response(),
            ("GET", "/v1/videos/vid-from-ark-mp/content") => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "video/mp4")
                .body(axum::body::Body::from(sample_mp4.to_vec()))
                .unwrap(),
            ("GET", "/v1/videos/vid-from-ark-pub") => axum::Json(json!({
                "id": "vid-from-ark-pub",
                "object": "video",
                "model": "oai-video-up",
                "status": "completed",
                "created_at": 3000
            }))
            .into_response(),
            ("GET", "/v1/videos/vid-from-ark-pub/content") => Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, "https://1.1.1.1/oai-public.mp4")
                .body(axum::body::Body::empty())
                .unwrap(),
            ("DELETE", "/v1/videos/vid-from-ark-mp") => {
                axum::Json(json!({"id": "vid-from-ark-mp", "deleted": true})).into_response()
            }
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "oai-vid",
            &oai_url,
            Protocol::OpenAiChat,
            "happywan",
            "oai-video-up",
            100,
        )
        .media_capabilities([MediaCapability::OpenAiVideos]),
    )
    .await;

    // 6a. Ark 带 Base64 首帧 -> 上游 OpenAI multipart/form-data (含 input_reference 文件)
    let create_mp = client()
        .post(format!(
            "{}/api/v3/contents/generations/tasks",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "happywan",
            "content": [
                {"type": "text", "text": "火箭升空 --dur 4 --rs 720p --rt 16:9"},
                {
                    "type": "image_url",
                    "image_url": {"url": format!("data:image/png;base64,{sample_png_b64}")},
                    "role": "first_frame"
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_mp.status(), StatusCode::OK);
    let task_mp: Value = create_mp.json().await.unwrap();
    assert_eq!(task_mp["id"], "vid-from-ark-mp");
    assert_eq!(task_mp["status"], "queued");

    {
        let rec = &oai_seen.lock().unwrap()[0];
        let ct = rec
            .headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(ct.starts_with("multipart/form-data; boundary="));
        let body_str = String::from_utf8_lossy(&rec.body);
        assert!(body_str.contains("name=\"model\"\r\n\r\noai-video-up"));
        assert!(body_str.contains("name=\"prompt\"\r\n\r\n火箭升空"));
        assert!(body_str.contains("name=\"seconds\"\r\n\r\n4"));
        assert!(body_str.contains("name=\"size\"\r\n\r\n1280x720"));
        assert!(body_str.contains("name=\"input_reference\"; filename=\"input_reference.png\""));
        assert!(rec.body.windows(sample_png.len()).any(|w| w == sample_png));
    }

    // 6b. 轮询 Ark 任务：上游 OpenAI /content 直接返回 200 流 -> 回填网关路径 /v1/videos/{id}/content 且可下载
    let poll_mp = client()
        .get(format!(
            "{}/api/v3/contents/generations/tasks/vid-from-ark-mp",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll_mp.status(), StatusCode::OK);
    let poll_mp_json: Value = poll_mp.json().await.unwrap();
    assert_eq!(poll_mp_json["status"], "succeeded");
    assert_eq!(poll_mp_json["duration"], 4);
    assert_eq!(poll_mp_json["resolution"], "720p");
    assert_eq!(poll_mp_json["ratio"], "16:9");
    assert_eq!(
        poll_mp_json["content"]["video_url"],
        "/v1/videos/vid-from-ark-mp/content"
    );

    let fallback_stream = client()
        .get(format!(
            "{}/v1/videos/vid-from-ark-mp/content",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(fallback_stream.status(), StatusCode::OK);
    assert_eq!(fallback_stream.bytes().await.unwrap().as_ref(), sample_mp4);

    // 6c. 轮询 Ark 任务：上游 OpenAI /content 返回公网 302 -> Ark content.video_url 直接拿到公网地址
    let create_pub = client()
        .post(format!(
            "{}/api/v3/contents/generations/tasks",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "happywan",
            "content": [{"type": "text", "text": "纯文生测试"}],
            "duration": 5,
            "resolution": "720p",
            "ratio": "16:9"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_pub.status(), StatusCode::OK);
    let poll_pub = client()
        .get(format!(
            "{}/api/v3/contents/generations/tasks/vid-from-ark-pub",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll_pub.status(), StatusCode::OK);
    let poll_pub_json: Value = poll_pub.json().await.unwrap();
    assert_eq!(
        poll_pub_json["content"]["video_url"],
        "https://1.1.1.1/oai-public.mp4"
    );

    // 6d. DELETE Ark 任务 -> 映射到 OpenAI DELETE /v1/videos/{id}
    let del = client()
        .delete(format!(
            "{}/api/v3/contents/generations/tasks/vid-from-ark-mp",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
}

/// 7. 双能力账号（`native_images` + `chat_images`）在原生 `/v1/images/generations` 返回 404 时，
///    同一目标自动回退到 `/v1/chat/completions` 生图适配；且 `media_capabilities` 经便携备份导出恢复后完整保留。
#[tokio::test]
async fn dual_image_capability_falls_back_on_404_and_backup_preserves_media_capabilities() {
    let (up_url, seen) = MockUpstream::spawn(|req| match req.path.as_str() {
        "/v1/images/generations" => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"error": {"message": "not found"}})),
        )
            .into_response(),
        "/v1/chat/completions" => axum::Json(json!({
            "id": "chatcmpl-fb",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "![ok](https://cdn.example/fallback.png)"},
                "finish_reason": "stop"
            }]
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "dual-img",
            &up_url,
            Protocol::OpenAiChat,
            "img-fb",
            "img-fb-up",
            100,
        )
        .media_capabilities([MediaCapability::NativeImages, MediaCapability::ChatImages])
        .target_media_capabilities([MediaCapability::NativeImages, MediaCapability::ChatImages]),
    )
    .await;

    let resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "img-fb", "prompt": "fallback test"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["data"][0]["url"], "https://cdn.example/fallback.png");
    {
        let recs = seen.lock().unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].path, "/v1/images/generations");
        assert_eq!(recs[1].path, "/v1/chat/completions");
    }

    // 便携备份导出再导入新实例，验证账号级与模型级 `media_capabilities` 完整保留。
    let bytes =
        akhub::security::backup::export_backup(&hub.state.store, &hub.state.cipher, "media-pw")
            .await
            .unwrap();
    let restored_dir = tempfile::tempdir().unwrap();
    let restored =
        akhub::app::AppState::bootstrap(restored_dir.path(), akhub::app::Settings::default())
            .await
            .unwrap();
    let data = akhub::security::backup::decrypt_backup(&bytes, "media-pw").unwrap();
    restored
        .store
        .import_backup(&data, &restored.cipher)
        .await
        .unwrap();
    let restored_account = restored
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    let expected = akhub::domain::MediaCapabilities::from_iter([
        MediaCapability::NativeImages,
        MediaCapability::ChatImages,
    ]);
    assert_eq!(
        restored_account.media_capabilities.as_ref(),
        Some(&expected)
    );
    let restored_models = restored
        .store
        .list_account_models(&wired.account_id)
        .await
        .unwrap();
    assert_eq!(
        restored_models[0].media_capabilities.as_ref(),
        Some(&expected)
    );
}

/// 8. `ImagesToGemini` 与 `ImagesToGeminiImagen`：
///    - OpenAI `POST /v1/images/generations`（含远程参考图 URL 与 `aspect_ratio`+`resolution`）→
///      上游 Gemini `:generateContent`（自动下载参考图转为 `inlineData`、过滤 `thought: true` 中间图）；
///    - OpenAI `POST /v1/images/edits` multipart 上传 → 上游 Gemini `:generateContent`；
///    - OpenAI `POST /v1/images/generations/async` → 合成完成态异步任务 + `GET /v1/images/tasks/{id}`；
///    - OpenAI `POST /v1/images/generations` → 上游 Gemini Imagen `:predict`。
#[tokio::test]
async fn images_to_gemini_and_imagen_adapters_e2e() {
    let ref_png = tiny_png_bytes();
    let ref_png_b64 = base64::engine::general_purpose::STANDARD.encode(&ref_png);
    let final_png = tiny_png_bytes();
    let final_png_b64 = base64::engine::general_purpose::STANDARD.encode(&final_png);
    let final_b64_for_gemini = final_png_b64.clone();
    let final_b64_for_imagen = final_png_b64.clone();
    let ref_png_for_cdn = ref_png.clone();

    let (cdn_url, _) = MockUpstream::spawn(move |req| match req.path.as_str() {
        "/ref.png" => (
            StatusCode::OK,
            [("content-type", "image/png")],
            ref_png_for_cdn.clone(),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let (gemini_url, gemini_seen) = MockUpstream::spawn(move |req| {
        if req.path == "/v1beta/models/gemini-3-pro-image-preview:generateContent" {
            return axum::Json(json!({
                "candidates": [{
                    "content": {
                        "role": "model",
                        "parts": [
                            {"thought": true, "inlineData": {"mimeType": "image/png", "data": "dGhvdWdodC1kcmFmdA=="}},
                            {"text": "Generated your image."},
                            {"inlineData": {"mimeType": "image/png", "data": final_b64_for_gemini}}
                        ]
                    },
                    "finishReason": "STOP"
                }],
                "usageMetadata": {
                    "promptTokenCount": 20,
                    "candidatesTokenCount": 1290,
                    "totalTokenCount": 1310
                }
            }))
            .into_response();
        }
        if req.path == "/v1beta/models/imagen-4.0-generate-001:predict" {
            return axum::Json(json!({
                "predictions": [{
                    "bytesBase64Encoded": final_b64_for_imagen,
                    "mimeType": "image/png"
                }]
            }))
            .into_response();
        }
        StatusCode::NOT_FOUND.into_response()
    })
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-banana",
            &gemini_url,
            Protocol::Gemini,
            "nano-banana",
            "gemini-3-pro-image-preview",
            100,
        )
        .media_capabilities([MediaCapability::GeminiImages]),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-imagen",
            &gemini_url,
            Protocol::Gemini,
            "imagen-4",
            "imagen-4.0-generate-001",
            100,
        )
        .media_capabilities([MediaCapability::GeminiImagen]),
    )
    .await;

    // 8a. JSON /v1/images/generations + 远程参考图 URL + aspect_ratio/resolution -> Gemini :generateContent
    let resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "nano-banana",
            "prompt": "turn this into watercolor",
            "reference_images": [format!("{cdn_url}/ref.png")],
            "aspect_ratio": "16:9",
            "resolution": "2K"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["data"][0]["b64_json"], final_png_b64);
    assert_eq!(body["usage"]["input_tokens"], 20);
    assert_eq!(body["usage"]["output_tokens"], 1290);
    assert_eq!(body["usage"]["total_tokens"], 1310);

    {
        let recs = gemini_seen.lock().unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(
            recs[0].path,
            "/v1beta/models/gemini-3-pro-image-preview:generateContent"
        );
        assert!(recs[0].headers.contains_key("x-goog-api-key"));
        let body = recs[0].json();
        assert!(body.get("model").is_none());
        assert_eq!(
            body["generationConfig"]["responseModalities"],
            json!(["TEXT", "IMAGE"])
        );
        assert_eq!(
            body["generationConfig"]["imageConfig"]["aspectRatio"],
            "16:9"
        );
        assert_eq!(body["generationConfig"]["imageConfig"]["imageSize"], "2K");
        let parts = body["contents"][0]["parts"].as_array().unwrap();
        assert_eq!(parts[0]["text"], "turn this into watercolor");
        assert_eq!(parts[1]["inlineData"]["mimeType"], "image/png");
        assert_eq!(parts[1]["inlineData"]["data"], ref_png_b64);
    }

    // 8b. Multipart /v1/images/edits -> Gemini :generateContent
    let boundary = "----akhubGeminiEditBoundary";
    let mut mp = Vec::new();
    mp.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nnano-banana\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nadd a rainbow\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"image\"; filename=\"src.png\"\r\nContent-Type: image/png\r\n\r\n"
        )
        .as_bytes(),
    );
    mp.extend_from_slice(&ref_png);
    mp.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    let edit_resp = client()
        .post(format!("{}/v1/images/edits", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(edit_resp.status(), StatusCode::OK);
    let edit_json: Value = edit_resp.json().await.unwrap();
    assert_eq!(edit_json["data"][0]["b64_json"], final_png_b64);

    // 8c. Async /v1/images/generations/async -> 完成态任务 + GET /v1/images/tasks/{id}
    let async_resp = client()
        .post(format!("{}/v1/images/generations/async", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "nano-banana",
            "prompt": "async banana art"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(async_resp.status(), StatusCode::ACCEPTED);
    let async_json: Value = async_resp.json().await.unwrap();
    let task_id = async_json["id"].as_str().unwrap().to_string();
    assert_eq!(async_json["status"], "completed");
    assert_eq!(async_json["result"]["data"][0]["b64_json"], final_png_b64);
    let calls_before_poll = gemini_seen.lock().unwrap().len();
    let poll_resp = client()
        .get(format!("{}/v1/images/tasks/{task_id}", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll_resp.status(), StatusCode::OK);
    let poll_json: Value = poll_resp.json().await.unwrap();
    assert_eq!(poll_json["result"]["data"][0]["b64_json"], final_png_b64);
    assert_eq!(gemini_seen.lock().unwrap().len(), calls_before_poll);

    // 8d. OpenAI /v1/images/generations -> Gemini Imagen :predict
    let imagen_resp = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "imagen-4",
            "prompt": "photorealistic snow leopard",
            "size": "1344x768",
            "n": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(imagen_resp.status(), StatusCode::OK);
    let imagen_json: Value = imagen_resp.json().await.unwrap();
    assert_eq!(imagen_json["data"][0]["b64_json"], final_png_b64);
    {
        let recs = gemini_seen.lock().unwrap();
        let last = recs.last().unwrap();
        let last_json = last.json();
        assert_eq!(last.path, "/v1beta/models/imagen-4.0-generate-001:predict");
        assert_eq!(
            last_json["instances"][0]["prompt"],
            "photorealistic snow leopard"
        );
        assert_eq!(last_json["parameters"]["aspectRatio"], "16:9");
        assert_eq!(last_json["parameters"]["sampleCount"], 1);
    }
}

/// 9. `ChatToGeminiImages` 与 `ChatToGeminiImagen`：
///    显式声明 `chat_to_images` + `gemini_images` / `gemini_imagen` 时，
///    OpenAI `/v1/chat/completions`（非流式 & 流式 SSE）适配到 Gemini `:generateContent` / `:predict`，
///    并将生成的 `inlineData` / `predictions` 包装为标准 Markdown `data:image/png;base64,...`。
#[tokio::test]
async fn chat_to_gemini_images_and_imagen_e2e() {
    let png_b64 = base64::engine::general_purpose::STANDARD.encode(tiny_png_bytes());
    let b64_gemini = png_b64.clone();
    let b64_imagen = png_b64.clone();

    let (up_url, seen) = MockUpstream::spawn(move |req| match req.path.as_str() {
        "/v1beta/models/gemini-2.5-flash-image:generateContent" => axum::Json(json!({
            "candidates": [{
                "content": {
                    "role": "model",
                    "parts": [{"inlineData": {"mimeType": "image/png", "data": b64_gemini}}]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 9,
                "candidatesTokenCount": 512,
                "totalTokenCount": 521
            }
        }))
        .into_response(),
        "/v1beta/models/imagen-3.0-generate-002:predict" => axum::Json(json!({
            "predictions": [{"bytesBase64Encoded": b64_imagen, "mimeType": "image/png"}]
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "chat-gemini-img",
            &up_url,
            Protocol::Gemini,
            "banana-chat",
            "gemini-2.5-flash-image",
            100,
        )
        .target_media_capabilities([MediaCapability::GeminiImages, MediaCapability::ChatToImages]),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "chat-imagen",
            &up_url,
            Protocol::Gemini,
            "imagen-chat",
            "imagen-3.0-generate-002",
            100,
        )
        .target_media_capabilities([MediaCapability::GeminiImagen, MediaCapability::ChatToImages]),
    )
    .await;

    let expected_md = format!("![image](data:image/png;base64,{png_b64})");

    // 9a. Chat 非流式 -> Gemini :generateContent
    let resp = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "banana-chat",
            "messages": [{"role": "user", "content": "draw a sunny beach"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "banana-chat");
    assert_eq!(body["choices"][0]["message"]["content"], expected_md);
    assert_eq!(body["usage"]["total_tokens"], 521);

    // 9b. Chat 流式 SSE -> Gemini :generateContent
    let sse_resp = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "banana-chat",
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "draw a sunny beach"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_text = sse_resp.text().await.unwrap();
    assert!(sse_text.contains(&expected_md));
    assert!(sse_text.contains("\"total_tokens\":521"));
    assert!(sse_text.contains("data: [DONE]"));

    // 9c. Chat 非流式 -> Gemini Imagen :predict
    let imagen_chat = client()
        .post(format!("{}/v1/chat/completions", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "imagen-chat",
            "messages": [{"role": "user", "content": "draw a lighthouse"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(imagen_chat.status(), StatusCode::OK);
    let imagen_body: Value = imagen_chat.json().await.unwrap();
    assert_eq!(imagen_body["choices"][0]["message"]["content"], expected_md);
    assert_eq!(seen.lock().unwrap().len(), 3);
}

/// 10. `GeminiToImages` 与 `GeminiImagenToImages`：
///     OpenAI-only（`adaptive_protocol: false`、`native_images`）账号承接下游 Gemini
///     `:generateContent` / `:streamGenerateContent?alt=sse` / `:streamGenerateContent`（JSON 数组）
///     以及 Imagen `:predict` 请求，安全拉取上游返回的图片 URL 并包装为 Gemini `inlineData` / `predictions`；
///     同时验证不带 IMAGE 模态的普通 Gemini 文本对话绝不会被误劫持。
#[tokio::test]
async fn gemini_to_openai_images_and_imagen_e2e() {
    let generated_png = tiny_png_bytes();
    let generated_b64 = base64::engine::general_purpose::STANDARD.encode(&generated_png);
    let png_for_cdn = generated_png.clone();

    let (cdn_url, _) = MockUpstream::spawn(move |req| match req.path.as_str() {
        "/generated.png" => (
            StatusCode::OK,
            [("content-type", "image/png")],
            png_for_cdn.clone(),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let img_url_for_up = format!("{cdn_url}/generated.png");
    let (up_url, up_seen) = MockUpstream::spawn(move |req| match req.path.as_str() {
        "/v1/images/generations" => axum::Json(json!({
            "created": 1_730_000_999,
            "data": [{
                "url": img_url_for_up,
                "revised_prompt": "A cinematic red panda on Mars"
            }],
            "usage": {
                "input_tokens": 15,
                "output_tokens": 64,
                "total_tokens": 79
            }
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "oai-only-images",
            &up_url,
            Protocol::OpenAiChat,
            "gemini-img-alias",
            "gpt-image-1",
            100,
        )
        .pinned()
        .media_capabilities([MediaCapability::NativeImages]),
    )
    .await;

    // 10a. 下游 Gemini :generateContent (TEXT+IMAGE + inlineData 参考图 + imageConfig) -> OpenAI /v1/images/generations
    let ref_b64 = base64::engine::general_purpose::STANDARD.encode(tiny_png_bytes());
    let resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-img-alias:generateContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "contents": [{
                "role": "user",
                "parts": [
                    {"text": "red panda on Mars"},
                    {"inlineData": {"mimeType": "image/png", "data": ref_b64}}
                ]
            }],
            "generationConfig": {
                "responseModalities": ["TEXT", "IMAGE"],
                "imageConfig": {"aspectRatio": "16:9", "imageSize": "2K"}
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["modelVersion"], "gemini-img-alias");
    assert_eq!(body["candidates"][0]["finishReason"], "STOP");
    let parts = body["candidates"][0]["content"]["parts"]
        .as_array()
        .unwrap();
    assert_eq!(parts[0]["text"], "A cinematic red panda on Mars");
    assert_eq!(parts[1]["inlineData"]["mimeType"], "image/png");
    assert_eq!(parts[1]["inlineData"]["data"], generated_b64);
    assert_eq!(body["usageMetadata"]["promptTokenCount"], 15);
    assert_eq!(body["usageMetadata"]["candidatesTokenCount"], 64);
    assert_eq!(body["usageMetadata"]["totalTokenCount"], 79);

    {
        let recs = up_seen.lock().unwrap();
        assert_eq!(recs.len(), 1);
        let req_json = recs[0].json();
        assert_eq!(recs[0].path, "/v1/images/generations");
        assert!(recs[0].query.is_none());
        assert_eq!(req_json["model"], "gpt-image-1");
        assert_eq!(req_json["prompt"], "red panda on Mars");
        assert_eq!(req_json["size"], "2560x1440");
        assert_eq!(req_json["response_format"], "b64_json");
        assert_eq!(
            req_json["image"],
            format!("data:image/png;base64,{ref_b64}")
        );
    }

    // 10b. 下游 Gemini :streamGenerateContent?alt=sse (仅 IMAGE 模态) -> SSE，且不把 ?alt=sse 透传给 OpenAI
    let sse_resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-img-alias:streamGenerateContent?alt=sse",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "contents": [{"role": "user", "parts": [{"text": "minimalist logo"}]}],
            "generationConfig": {"responseModalities": ["IMAGE"]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert!(
        sse_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .contains("text/event-stream")
    );
    let sse_text = sse_resp.text().await.unwrap();
    assert!(sse_text.starts_with("data: "));
    assert!(sse_text.contains(&generated_b64));
    assert!(!sse_text.contains("A cinematic red panda on Mars"));
    {
        let recs = up_seen.lock().unwrap();
        assert_eq!(recs.len(), 2);
        assert!(recs[1].query.is_none());
    }

    // 10c. 下游 Gemini :streamGenerateContent (不带 alt=sse) -> JSON 数组
    let arr_resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-img-alias:streamGenerateContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "contents": [{"role": "user", "parts": [{"text": "array logo"}]}],
            "generationConfig": {"imageConfig": {"aspectRatio": "1:1"}}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(arr_resp.status(), StatusCode::OK);
    let arr_body: Value = arr_resp.json().await.unwrap();
    assert!(arr_body.is_array());
    assert_eq!(
        arr_body[0]["candidates"][0]["content"]["parts"][1]["inlineData"]["data"],
        generated_b64
    );

    // 10d. 下游 Gemini Imagen :predict -> OpenAI /v1/images/generations -> predictions[]
    let pred_resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-img-alias:predict",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "instances": [{"prompt": "snowy pine forest"}],
            "parameters": {"sampleCount": 1, "aspectRatio": "16:9"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pred_resp.status(), StatusCode::OK);
    let pred_body: Value = pred_resp.json().await.unwrap();
    assert_eq!(
        pred_body["predictions"][0]["bytesBase64Encoded"],
        generated_b64
    );
    assert_eq!(pred_body["predictions"][0]["mimeType"], "image/png");

    // 10e. 普通 Gemini 文本请求（无 IMAGE 模态也无 imageConfig）绝不被劫持到 /v1/images/generations
    let calls_before_text = up_seen.lock().unwrap().len();
    let text_resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-img-alias:generateContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "contents": [{"role": "user", "parts": [{"text": "just say hi"}]}]
        }))
        .send()
        .await
        .unwrap();
    assert!(!text_resp.status().is_success());
    assert_eq!(up_seen.lock().unwrap().len(), calls_before_text);
}

/// 11. OpenAI `/v1/videos*` → MiniMax `/v1/video_generation` 完整生命周期与 504 计费防重。
#[tokio::test]
async fn openai_videos_adapt_to_minimax_create_poll_content_delete_and_no_504_failover() {
    let (mm_url, mm_seen) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/video_generation") => (
                StatusCode::OK,
                axum::Json(json!({"task_id": "mm-adapted-1", "base_resp": {"status_code": 0}})),
            )
                .into_response(),
            ("GET", "/v1/query/video_generation") => (
                StatusCode::OK,
                axum::Json(json!({
                    "task_id": "mm-adapted-1",
                    "status": "Success",
                    "file_id": "mm-file-1",
                    "video_width": 1280,
                    "video_height": 720,
                    "base_resp": {"status_code": 0}
                })),
            )
                .into_response(),
            ("GET", "/v1/files/retrieve") => (
                StatusCode::OK,
                axum::Json(json!({
                    "file": {
                        "file_id": "mm-file-1",
                        "download_url": "https://1.1.1.1/mm-adapted.mp4"
                    },
                    "base_resp": {"status_code": 0}
                })),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "mm-primary",
            &mm_url,
            Protocol::OpenAiChat,
            "hailuo-oai",
            "MiniMax-Hailuo-02",
            100,
        )
        .media_capabilities([MediaCapability::MinimaxVideo]),
    )
    .await;

    // 11a. 创建（multipart 携带参考图 -> JSON first_frame_image data URI）
    let boundary = "----mm-e2e";
    let mut mp = Vec::new();
    push_mp_field(&mut mp, boundary, "model", "hailuo-oai");
    push_mp_field(&mut mp, boundary, "prompt", "rain on neon street");
    push_mp_field(&mut mp, boundary, "seconds", "6");
    push_mp_field(&mut mp, boundary, "size", "1280x720");
    push_mp_file(
        &mut mp,
        boundary,
        "input_reference",
        "frame.png",
        "image/png",
        &tiny_png_bytes(),
    );
    finish_mp(&mut mp, boundary);
    let create = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let created: Value = create.json().await.unwrap();
    assert_eq!(created["id"], "mm-adapted-1");
    assert_eq!(created["object"], "video");
    assert_eq!(created["status"], "queued");
    assert_eq!(created["seconds"], "6");
    let up_create = mm_seen.lock().unwrap()[0].json();
    assert_eq!(up_create["model"], "MiniMax-Hailuo-02");
    assert_eq!(up_create["duration"], 6);
    assert_eq!(up_create["resolution"], "720P");
    assert!(
        up_create["first_frame_image"]
            .as_str()
            .unwrap()
            .starts_with("data:image/png;base64,")
    );

    // 11b. 轮询 GET /v1/videos/{id} -> GET /v1/query/video_generation?task_id=...
    let poll = client()
        .get(format!("{}/v1/videos/mm-adapted-1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll.status(), StatusCode::OK);
    let polled: Value = poll.json().await.unwrap();
    assert_eq!(polled["status"], "completed");
    assert_eq!(polled["progress"], 100);
    assert_eq!(polled["size"], "1280x720");

    // 11c. 内容下载 GET /v1/videos/{id}/content -> GET /v1/files/retrieve?file_id=... -> 302
    let content = no_redirect_client()
        .get(format!("{}/v1/videos/mm-adapted-1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(content.status(), StatusCode::FOUND);
    assert_eq!(
        content
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
        "https://1.1.1.1/mm-adapted.mp4"
    );

    // 11d. DELETE /v1/videos/{id} 清理本地定位表，后续轮询返回 404。
    let before_repeat = mm_seen.lock().unwrap().len();
    let cached = no_redirect_client()
        .get(format!("{}/v1/videos/mm-adapted-1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(cached.status(), StatusCode::FOUND);
    assert_eq!(mm_seen.lock().unwrap().len(), before_repeat);
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(20, 0).await.unwrap();
    let redirects = rows
        .iter()
        .filter(|r| r.endpoint.as_deref() == Some("videos_content"))
        .collect::<Vec<_>>();
    assert_eq!(redirects.len(), 2);
    let poll_record = rows
        .iter()
        .find(|r| r.endpoint.as_deref() == Some("videos_retrieve"))
        .unwrap();
    assert_eq!(
        poll_record.attempts_detail[0].endpoint.as_deref(),
        Some("minimax_video_query")
    );
    assert!(redirects.iter().any(|r| r.attempts == 1
        && r.upstream_status == Some(200)
        && r.attempts_detail.len() == 1
        && r.attempts_detail[0].endpoint.as_deref() == Some("minimax_file_retrieve")));
    assert!(
        redirects.iter().any(|r| r.attempts == 0
            && r.upstream_status.is_none()
            && r.attempts_detail.is_empty())
    );

    let deleted = client()
        .delete(format!("{}/v1/videos/mm-adapted-1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::OK);
    assert_eq!(deleted.json::<Value>().await.unwrap()["deleted"], true);

    let after_del = client()
        .get(format!("{}/v1/videos/mm-adapted-1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    hub.state.recorder.flush().await;
    let deletion = hub
        .state
        .store
        .list_request_records(20, 0)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.endpoint.as_deref() == Some("videos_delete"))
        .unwrap();
    assert_eq!(deletion.attempts, 0);
    assert!(deletion.attempts_detail.is_empty());
    assert!(deletion.upstream_status.is_none());
    assert!(deletion.key_id.is_none());

    // 11e. 非幂等创建 504 不得换号重发。
    let (fail_url, _) = MockUpstream::spawn(|_| StatusCode::GATEWAY_TIMEOUT.into_response()).await;
    let (backup_url, backup_seen) = MockUpstream::spawn(|_| {
        axum::Json(json!({"task_id": "should-not-run", "base_resp": {"status_code": 0}}))
            .into_response()
    })
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "mm-timeout",
            &fail_url,
            Protocol::OpenAiChat,
            "hailuo-guard",
            "MiniMax-Hailuo-02",
            100,
        )
        .media_capabilities([MediaCapability::MinimaxVideo]),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "mm-backup",
            &backup_url,
            Protocol::OpenAiChat,
            "hailuo-guard",
            "MiniMax-Hailuo-02",
            50,
        )
        .media_capabilities([MediaCapability::MinimaxVideo]),
    )
    .await;
    let guarded = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "hailuo-guard", "prompt": "no dup"}))
        .send()
        .await
        .unwrap();
    assert!(!guarded.status().is_success());
    assert!(
        backup_seen.lock().unwrap().is_empty(),
        "504 后不得换号重发 MiniMax 计费创建请求"
    );
}

/// 12. MiniMax `/v1/video_generation` → OpenAI `/v1/videos*` 完整生命周期。
#[tokio::test]
async fn minimax_video_adapts_to_openai_videos_create_query_and_file_retrieve() {
    let (oai_url, oai_seen) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "vid_mm_src_1",
                    "object": "video",
                    "status": "queued",
                    "progress": 0,
                    "created_at": 1_700_000_000
                })),
            )
                .into_response(),
            ("GET", "/v1/videos/vid_mm_src_1") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "vid_mm_src_1",
                    "object": "video",
                    "status": "completed",
                    "progress": 100,
                    "size": "1280x768"
                })),
            )
                .into_response(),
            ("GET", "/v1/videos/vid_mm_src_1/content") => (
                StatusCode::FOUND,
                [(header::LOCATION, "https://1.1.1.1/oai-for-mm.mp4")],
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "oai-vid-for-mm",
            &oai_url,
            Protocol::OpenAiChat,
            "mm-via-oai",
            "sora-2",
            100,
        )
        .media_capabilities([MediaCapability::OpenAiVideos]),
    )
    .await;

    let create = client()
        .post(format!("{}/v1/video_generation", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "mm-via-oai",
            "prompt": "paper lantern festival",
            "duration": 5,
            "resolution": "768P"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let created: Value = create.json().await.unwrap();
    assert_eq!(created["task_id"], "vid_mm_src_1");
    let up_create = oai_seen.lock().unwrap()[0].json();
    assert_eq!(up_create["model"], "sora-2");
    assert_eq!(up_create["size"], "1280x768");
    assert_eq!(up_create["seconds"], "5");

    let query = client()
        .get(format!(
            "{}/v1/query/video_generation?task_id=vid_mm_src_1",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(query.status(), StatusCode::OK);
    let queried: Value = query.json().await.unwrap();
    assert_eq!(queried["status"], "Success");
    assert_eq!(queried["file_id"], "vid_mm_src_1");
    assert_eq!(queried["video_width"], 1280);
    assert_eq!(queried["video_height"], 768);

    let file = client()
        .get(format!(
            "{}/v1/files/retrieve?file_id=vid_mm_src_1",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(file.status(), StatusCode::OK);
    assert_eq!(
        file.json::<Value>().await.unwrap()["file"]["download_url"],
        "https://1.1.1.1/oai-for-mm.mp4"
    );
    hub.state.recorder.flush().await;
    let probe = hub
        .state
        .store
        .list_request_records(20, 0)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.endpoint.as_deref() == Some("minimax_file_retrieve"))
        .unwrap();
    assert_eq!(probe.http_status, 200);
    assert_eq!(probe.upstream_status, Some(302));
    assert_eq!(probe.attempts, 1);
    assert_eq!(probe.attempts_detail[0].upstream_status, Some(302));
    assert_eq!(
        probe.attempts_detail[0].endpoint.as_deref(),
        Some("videos_content")
    );

    let content = no_redirect_client()
        .get(format!("{}/v1/videos/vid_mm_src_1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(content.status(), StatusCode::FOUND);
    assert_eq!(
        content
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
        "https://1.1.1.1/oai-for-mm.mp4"
    );
}

/// 13. OpenAI `/v1/videos*` → Gemini Veo `:predictLongRunning` 完整生命周期（含同源鉴权流下载）。
#[tokio::test]
async fn openai_videos_adapt_to_gemini_veo_create_poll_content_and_delete() {
    let base_holder: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let base_for_handler = Arc::clone(&base_holder);
    let (veo_url, veo_seen) = MockUpstream::spawn(move |req| {
        let own_base = base_for_handler.lock().unwrap().clone();
        match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1beta/models/veo-3-real:predictLongRunning") => (
                StatusCode::OK,
                axum::Json(json!({
                    "name": "models/veo-3-real/operations/op-adapt-9",
                    "done": false
                })),
            )
                .into_response(),
            ("GET", "/v1beta/models/veo-3-real/operations/op-adapt-9") => (
                StatusCode::OK,
                axum::Json(json!({
                    "name": "models/veo-3-real/operations/op-adapt-9",
                    "done": true,
                    "response": {
                        "generateVideoResponse": {
                            "generatedSamples": [
                                {"video": {"uri": format!("{own_base}/v1beta/files/veo9:download")}}
                            ]
                        }
                    }
                })),
            )
                .into_response(),
            ("GET", "/v1beta/files/veo9:download") => {
                assert!(
                    req.headers.get("x-goog-api-key").is_some(),
                    "同源 Gemini 视频下载必须携带 x-goog-api-key"
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "video/mp4")],
                    b"FAKE-MP4-BYTES".to_vec(),
                )
                    .into_response()
            }
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    })
    .await;
    *base_holder.lock().unwrap() = veo_url.clone();

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "veo-up",
            &veo_url,
            Protocol::Gemini,
            "veo-oai",
            "veo-3-real",
            100,
        )
        .media_capabilities([MediaCapability::GeminiVeo]),
    )
    .await;

    let create = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "veo-oai",
            "prompt": "alpine glacier sunrise",
            "seconds": "8",
            "size": "1280x720"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let created: Value = create.json().await.unwrap();
    let vid = created["id"].as_str().unwrap().to_string();
    assert!(vid.starts_with("veo_") && !vid.contains('/'));
    assert_eq!(created["status"], "queued");
    assert!(
        veo_seen.lock().unwrap()[0]
            .headers
            .get("x-goog-api-key")
            .is_some()
    );
    let up_body = veo_seen.lock().unwrap()[0].json();
    assert_eq!(up_body["instances"][0]["prompt"], "alpine glacier sunrise");
    assert_eq!(up_body["parameters"]["durationSeconds"], 8);
    assert_eq!(up_body["parameters"]["aspectRatio"], "16:9");

    let poll = client()
        .get(format!("{}/v1/videos/{vid}", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll.status(), StatusCode::OK);
    assert_eq!(poll.json::<Value>().await.unwrap()["status"], "completed");

    let content = client()
        .get(format!("{}/v1/videos/{vid}/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(content.status(), StatusCode::OK);
    assert_eq!(content.bytes().await.unwrap().as_ref(), b"FAKE-MP4-BYTES");
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(20, 0).await.unwrap();
    let read = rows
        .iter()
        .find(|r| r.endpoint.as_deref() == Some("videos_content"))
        .unwrap();
    let last = read.attempts_detail.last().unwrap();
    assert_eq!(last.endpoint.as_deref(), Some("gemini_files"));
    assert!(last.key_id.is_some());

    let del = client()
        .delete(format!("{}/v1/videos/{vid}", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
    assert_eq!(del.json::<Value>().await.unwrap()["deleted"], true);
}

/// 14. Gemini Veo `:predictLongRunning` → OpenAI `/v1/videos*` 完整生命周期。
#[tokio::test]
async fn gemini_veo_adapts_to_openai_videos_create_poll_and_content() {
    let (oai_url, oai_seen) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => {
                assert!(
                    req.headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|s| s.starts_with("Bearer ")),
                    "适配到 OpenAI /v1/videos 时必须使用 Bearer 鉴权"
                );
                (
                    StatusCode::OK,
                    axum::Json(json!({
                        "id": "vid_for_veo_1",
                        "object": "video",
                        "status": "queued",
                        "progress": 0
                    })),
                )
                    .into_response()
            }
            ("GET", "/v1/videos/vid_for_veo_1") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "vid_for_veo_1",
                    "object": "video",
                    "status": "completed",
                    "progress": 100
                })),
            )
                .into_response(),
            ("GET", "/v1/videos/vid_for_veo_1/content") => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "video/mp4")],
                b"OPENAI-MP4".to_vec(),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "oai-for-veo",
            &oai_url,
            Protocol::OpenAiChat,
            "veo-via-oai",
            "sora-2",
            100,
        )
        .media_capabilities([MediaCapability::OpenAiVideos]),
    )
    .await;

    let create = client()
        .post(format!(
            "{}/v1beta/models/veo-via-oai:predictLongRunning",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "instances": [{"prompt": "desert dunes wind"}],
            "parameters": {"durationSeconds": 6, "aspectRatio": "16:9", "resolution": "720p"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let created: Value = create.json().await.unwrap();
    assert_eq!(
        created["name"],
        "models/veo-via-oai/operations/vid_for_veo_1"
    );
    assert_eq!(created["done"], false);
    assert_eq!(oai_seen.lock().unwrap()[0].json()["model"], "sora-2");

    // 同时支持 /v1beta/models/{model}/operations/{op} 与 /v1beta/operations/{op} 轮询。
    let poll_scoped = client()
        .get(format!(
            "{}/v1beta/models/veo-via-oai/operations/vid_for_veo_1",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll_scoped.status(), StatusCode::OK);
    let scoped_body: Value = poll_scoped.json().await.unwrap();
    assert_eq!(scoped_body["done"], true);
    assert_eq!(
        scoped_body["response"]["generateVideoResponse"]["generatedSamples"][0]["video"]["uri"],
        "/v1/videos/vid_for_veo_1/content"
    );

    let poll_plain = client()
        .get(format!("{}/v1beta/operations/vid_for_veo_1", hub.base_url))
        .header("x-goog-api-key", &hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll_plain.status(), StatusCode::OK);
    assert_eq!(poll_plain.json::<Value>().await.unwrap()["done"], true);

    let stream = client()
        .get(format!("{}/v1/videos/vid_for_veo_1/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    assert_eq!(stream.bytes().await.unwrap().as_ref(), b"OPENAI-MP4");
}

#[tokio::test]
async fn veo_to_openai_rejects_last_frame_and_falls_back_to_local_content_uri() {
    let (oai_url, oai_seen) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_fb_1", "status": "completed"})),
            )
                .into_response(),
            ("GET", "/v1/videos/vid_fb_1") => (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_fb_1", "status": "completed"})),
            )
                .into_response(),
            // 模拟下载地址探测失败（502），确保仍返回可用本地代理 URI。
            ("GET", "/v1/videos/vid_fb_1/content") => {
                if req.headers.get("x-test-dl").is_some() {
                    (StatusCode::OK, "FALLBACK-MP4").into_response()
                } else {
                    StatusCode::BAD_GATEWAY.into_response()
                }
            }
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "oai-fb",
            &oai_url,
            Protocol::OpenAiChat,
            "veo-fb",
            "sora-2",
            100,
        )
        .media_capabilities([MediaCapability::OpenAiVideos]),
    )
    .await;

    // 1. 携带 lastFrame 必须在下单前被明确拒绝，不发上游请求。
    let tiny_b64 = base64::engine::general_purpose::STANDARD.encode(tiny_png_bytes());
    let rejected = client()
        .post(format!(
            "{}/v1beta/models/veo-fb:predictLongRunning",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "instances": [{
                "prompt": "frame interpolation",
                "image": {"bytesBase64Encoded": tiny_b64, "mimeType": "image/png"},
                "lastFrame": {"bytesBase64Encoded": tiny_b64, "mimeType": "image/png"}
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    assert!(oai_seen.lock().unwrap().is_empty());

    // 2. 创建响应即 completed 且轮询探测失败时，都必须给出本地回落 URI `/v1/videos/vid_fb_1/content`。
    let create = client()
        .post(format!(
            "{}/v1beta/models/veo-fb:predictLongRunning",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "instances": [{"prompt": "fast video"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let created: Value = create.json().await.unwrap();
    assert_eq!(created["done"], true);
    assert_eq!(
        created["response"]["generateVideoResponse"]["generatedSamples"][0]["video"]["uri"],
        "/v1/videos/vid_fb_1/content"
    );

    let poll = client()
        .get(format!(
            "{}/v1beta/models/veo-fb/operations/vid_fb_1",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll.status(), StatusCode::OK);
    let polled: Value = poll.json().await.unwrap();
    assert_eq!(polled["done"], true);
    assert_eq!(
        polled["response"]["generateVideoResponse"]["generatedSamples"][0]["video"]["uri"],
        "/v1/videos/vid_fb_1/content"
    );
}

#[tokio::test]
async fn minimax_base_resp_error_is_redacted_before_returning() {
    let (mm_url, _mm_seen) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/video_generation") => (
                StatusCode::OK,
                axum::Json(json!({"task_id": "mm_err_1", "base_resp": {"status_code": 0}})),
            )
                .into_response(),
            ("GET", "/v1/query/video_generation") => (
                StatusCode::OK,
                axum::Json(json!({
                    "task_id": "mm_err_1",
                    "status": "Fail",
                    "base_resp": {
                        "status_code": 1004,
                        "status_msg": "bad secret key-mm-redact-acct leaked"
                    }
                })),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "mm-redact-acct",
            &mm_url,
            Protocol::OpenAiChat,
            "hailuo-err",
            "MiniMax-Hailuo-02",
            100,
        )
        .media_capabilities([MediaCapability::MinimaxVideo]),
    )
    .await;

    let create = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "hailuo-err", "prompt": "trigger err"}))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);

    let poll = client()
        .get(format!("{}/v1/videos/mm_err_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(poll.status(), StatusCode::OK);
    let body: Value = poll.json().await.unwrap();
    assert_eq!(body["status"], "failed");
    let msg = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        !msg.contains("key-mm-redact-acct"),
        "upstream secret leaked in MiniMax error message: {msg}"
    );
}

/// 使用实际的资源入口，核对每个投递阶段。每个样本都使用新账号，避免故障冷却串扰。
async fn recorded_video_download(
    base: &str,
    meta: Value,
    expected: StatusCode,
) -> akhub::storage::store::RequestRecord {
    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "adapter",
            base,
            Protocol::OpenAiChat,
            "movie",
            "movie-up",
            50,
        )
        .media_capabilities([MediaCapability::MinimaxVideo]),
    )
    .await;
    let now = akhub::storage::now_unix();
    hub.state
        .store
        .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
            group_id: hub.group_id.clone(),
            kind: "video".into(),
            resource_id: "vid_77".into(),
            account_id: wired.account_id.clone(),
            target_id: wired.target_id,
            key_digest: String::new(),
            logical_model: "movie".into(),
            upstream_model: "movie-up".into(),
            protocol: "openai_chat".into(),
            endpoint: "videos_create".into(),
            meta_json: Some(meta.to_string()),
            created_at: now,
            expires_at: now + 3600,
        })
        .await
        .unwrap();
    let reply = no_redirect_client()
        .get(format!("{}/v1/videos/vid_77/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), expected);
    let _ = reply.bytes().await;
    hub.state.recorder.flush().await;
    let mut rows = hub.state.store.list_request_records(10, 0).await.unwrap();
    assert_eq!(rows.len(), 1, "每次下载应只产生一条请求记录");
    let record = rows.pop().unwrap();
    assert_eq!(record.endpoint.as_deref(), Some("videos_content"));
    assert_eq!(
        record.account_id.as_deref(),
        Some(wired.account_id.as_str())
    );
    assert_eq!(record.http_status, i64::from(expected.as_u16()));
    record
}

#[tokio::test]
async fn video_download_retains_real_query_and_failed_file_retrieval() {
    let (base, seen) = MockUpstream::spawn(|req| match req.path.as_str() {
        "/v1/query/video_generation" => {
            axum::Json(json!({"status":"Success","file_id":"file-77"})).into_response()
        }
        "/v1/files/retrieve" => (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({"error":{"message":"later"}})),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let r = recorded_video_download(
        &base,
        json!({"upstream_adapter":"openai_videos_to_minimax"}),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(r.attempts, 1, "两个接口仍属于一个固定目标");
    assert_eq!(r.upstream_status, Some(503));
    let steps = r.attempts_detail;
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0].seq, 1);
    assert_eq!(steps[0].endpoint.as_deref(), Some("minimax_video_query"));
    assert_eq!(steps[0].upstream_status, Some(200));
    assert_eq!(steps[0].outcome, "ok");
    assert_eq!(steps[1].seq, 2);
    assert_eq!(steps[1].endpoint.as_deref(), Some("minimax_file_retrieve"));
    assert_eq!(steps[1].upstream_status, Some(503));
    assert_eq!(steps[1].outcome, "failed");
    assert!(r.key_id.is_some());
    assert!(steps.iter().all(|s| s.key_id == r.key_id));
}

#[tokio::test]
async fn video_download_separates_local_rejection_from_real_connection_failure() {
    let (base, seen) = MockUpstream::spawn(|_| StatusCode::NOT_FOUND.into_response()).await;
    let r = recorded_video_download(
        &base,
        json!({"upstream_adapter":"openai_videos_to_minimax","video_url":"invalid:location"}),
        StatusCode::BAD_GATEWAY,
    )
    .await;
    assert_eq!(r.attempts, 0);
    assert!(r.key_id.is_none() && r.upstream_status.is_none() && r.attempts_detail.is_empty());
    assert!(seen.lock().unwrap().is_empty());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let offline = format!("http://{}", socket.local_addr().unwrap());
    drop(socket);
    let r = recorded_video_download(
        &offline,
        json!({"upstream_adapter":"openai_videos_to_minimax"}),
        StatusCode::BAD_GATEWAY,
    )
    .await;
    assert_eq!(r.attempts, 1);
    assert_eq!(r.error_code.as_deref(), Some("upstream_exhausted"));
    assert_eq!(r.attempts_detail.len(), 1);
    assert_eq!(
        r.attempts_detail[0].endpoint.as_deref(),
        Some("minimax_video_query")
    );
    assert!(r.upstream_status.is_none() && r.attempts_detail[0].upstream_status.is_none());
    assert!(r.key_id.is_some());
    let r=recorded_video_download(
        &offline,json!({
            "upstream_adapter":"openai_videos_to_gemini_veo",
            "operation_name":"operations/demo","video_url":format!("{offline}/v1beta/files/demo:download")
        }),StatusCode::SERVICE_UNAVAILABLE
    ).await;
    assert_eq!(r.attempts, 1);
    assert_eq!(r.error_code.as_deref(), Some("upstream_exhausted"));
    assert!(r.upstream_status.is_none());
    assert_eq!(
        r.attempts_detail[0].endpoint.as_deref(),
        Some("gemini_files")
    );
    assert!(r.attempts_detail[0].key_id.is_some());
}

#[tokio::test]
async fn video_download_keeps_upstream_status_on_invalid_media_url() {
    let (base, seen) = MockUpstream::spawn(|_| {
        axum::Json(json!({
            "file":{"file_id":"x","download_url":"invalid:location"}
        }))
        .into_response()
    })
    .await;
    let r = recorded_video_download(
        &base,
        json!({"upstream_adapter":"openai_videos_to_minimax","file_id":"x"}),
        StatusCode::BAD_GATEWAY,
    )
    .await;
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(r.attempts, 1);
    assert_eq!(r.upstream_status, Some(200));
    assert_eq!(r.error_code.as_deref(), Some("upstream_protocol_error"));
    assert_eq!(
        r.attempts_detail[0].endpoint.as_deref(),
        Some("minimax_file_retrieve")
    );
}

/// 成本按投递后的张数、时长和档位核算。原生文件表单不应重复扫描或把文件当数量。
#[tokio::test]
async fn earnings_uses_native_multipart_fields_and_the_converted_imagen_count() {
    use akhub::domain::Multiplier;
    use akhub::multiplier::probe::{ModelPriceQuote, PriceBillingMode};
    use akhub::storage::store::AccountModelRow;

    let png = base64::engine::general_purpose::STANDARD.encode(tiny_png_bytes());
    let (up, seen) = MockUpstream::spawn(move |req| {
        let response = match req.path.as_str() {
            "/v1/images/edits" => json!({"data":[{"b64_json":png}]}),
            "/v1/videos" => json!({"id":"video_demo","status":"queued","object":"video"}),
            "/v1beta/models/imagen:predict" => {
                json!({"predictions":[{"bytesBase64Encoded":png,"mimeType":"image/png"}]})
            }
            _ => return StatusCode::NOT_FOUND.into_response(),
        };
        axum::Json(response).into_response()
    })
    .await;
    let hub = spawn_akhub().await;
    for (model, protocol, cap) in [
        (
            "native",
            Protocol::OpenAiChat,
            MediaCapability::NativeImages,
        ),
        ("video", Protocol::OpenAiChat, MediaCapability::OpenAiVideos),
        ("imagen", Protocol::Gemini, MediaCapability::GeminiImagen),
    ] {
        let target = wire_target(
            &hub,
            TargetSpec::new(model, &up, protocol, model, model, 10).media_capabilities([cap]),
        )
        .await;
        let unit = Multiplier::from_raw(100_000);
        let quote = if model == "video" {
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                video_per_sec: Some(unit),
                video_price_tiers: [("1080p".into(), Multiplier::from_raw(300_000))]
                    .into_iter()
                    .collect(),
                ..Default::default()
            }
        } else {
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(unit),
                call_price_tiers: [("2k".into(), Multiplier::from_raw(200_000))]
                    .into_iter()
                    .collect(),
                ..Default::default()
            }
        };
        hub.state
            .store
            .upsert_account_model(
                &target.account_id,
                &AccountModelRow {
                    upstream_model: model.into(),
                    public_name: model.into(),
                    selected: true,
                    excluded: false,
                    missing: false,
                    discovered_at: akhub::storage::now_unix(),
                    upstream_call_price: quote.call_price,
                    manual_call_price: None,
                    manual_token_prices: Default::default(),
                    media_capabilities: None,
                    upstream_price: quote,
                },
            )
            .await
            .unwrap();
    }
    hub.state.reload_config().await.unwrap();
    for (path, model, fields) in [
        ("images/edits", "native", [("n", "2"), ("resolution", "2k")]),
        ("videos", "video", [("seconds", "5"), ("size", "1920x1080")]),
    ] {
        let mut form = Vec::new();
        let boundary = "pricing-boundary";
        push_mp_field(&mut form, boundary, "model", model);
        push_mp_file(&mut form, boundary, "n", "n.txt", "text/plain", b"99");
        for (key, value) in fields {
            push_mp_field(&mut form, boundary, key, value);
        }
        finish_mp(&mut form, boundary);
        let res = client()
            .post(format!("{}/v1/{path}", hub.base_url))
            .bearer_auth(&hub.key)
            .header(
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(form)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "{path}");
    }
    let res = client()
        .post(format!("{}/v1/images/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model":"imagen","prompt":"snow","n":8,"resolution":"2k"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let submitted = seen.lock().unwrap().last().unwrap().json();
    assert_eq!(submitted["parameters"]["sampleCount"], 4);
    assert_eq!(submitted["parameters"]["imageSize"], "2K");
    hub.state.recorder.flush().await;
    let costs:Vec<(String,Option<i64>)>=sqlx::query_as(
        "SELECT r.logical_model,c.cost_nanos FROM request_costs c JOIN request_records r USING(request_id) ORDER BY r.logical_model"
    ).fetch_all(hub.state.store.pool()).await.unwrap();
    assert_eq!(
        costs,
        [
            ("imagen".into(), Some(800_000_000)),
            ("native".into(), Some(400_000_000)),
            ("video".into(), Some(1_500_000_000))
        ]
    );
}
