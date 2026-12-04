//! Gemini 原生端点端到端验收：
//! - `POST /v1beta/models/{model}:generateContent`（路径模型改写、不注入 body.model、剥离 `?key=`）
//! - `x-goog-api-key` / `?key=` 鉴权及冲突凭据拒绝（401）
//! - `:streamGenerateContent?alt=sse`（含 >2.5 MiB inlineData 帧 + `usageMetadata` 记账）
//! - `:streamGenerateContent` 无 `?alt=sse`（JSON 数组流原样透传、不注入 SSE keep-alive）
//! - `:countTokens` / `:embedContent` / `:batchEmbedContents`（含 `requests[*].model` 改写）
//! - `:predictLongRunning` -> `GET /v1beta/operations/{*op}` & `GET /v1beta/models/{model}/operations/{*op}`
//!   在双账号多 Key 分组中严格钉死到原创建账号与原 Key
//! - `GET /v1beta/models` & `GET /v1beta/models/{model}` 返回 Gemini 原生格式
//! - HTTP 400 `API_KEY_INVALID` 触发 Key 轮换与目标故障转移
//! - 数组包裹错误 `[{"error":{"code":429,"status":"RESOURCE_EXHAUSTED"}}]` 正确归类并故障转移

mod common;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use akhub::domain::Protocol;
use akhub::storage::store::AccountKeyWrite;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use common::{TargetSpec, client, spawn_akhub, wire_target};
use serde_json::{Value, json};

#[derive(Debug, Clone)]
struct SeenGeminiRequest {
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl SeenGeminiRequest {
    fn goog_api_key(&self) -> Option<String> {
        self.headers
            .get("x-goog-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    }

    fn json_body(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }
}

#[derive(Clone)]
enum GeminiReply {
    Json(StatusCode, Value),
    Sse(Vec<String>),
    JsonArrayStream(Vec<Vec<u8>>),
}

#[derive(Clone)]
struct GeminiUpstream {
    seen: Arc<Mutex<Vec<SeenGeminiRequest>>>,
    script: Arc<Mutex<VecDeque<GeminiReply>>>,
    per_key: Arc<Mutex<std::collections::HashMap<String, GeminiReply>>>,
    fallback: Arc<Mutex<GeminiReply>>,
}

impl GeminiUpstream {
    async fn spawn(fallback: GeminiReply) -> (String, Self) {
        let state = Self {
            seen: Arc::new(Mutex::new(Vec::new())),
            script: Arc::new(Mutex::new(VecDeque::new())),
            per_key: Arc::new(Mutex::new(std::collections::HashMap::new())),
            fallback: Arc::new(Mutex::new(fallback)),
        };

        async fn handler(
            State(upstream): State<GeminiUpstream>,
            uri: Uri,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            let api_key = headers
                .get("x-goog-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            upstream.seen.lock().unwrap().push(SeenGeminiRequest {
                path: uri.path().to_string(),
                query: uri.query().map(str::to_string),
                headers,
                body: body.to_vec(),
            });

            let reply = if let Some(key) = api_key.as_deref()
                && let Some(r) = upstream.per_key.lock().unwrap().get(key).cloned()
            {
                r
            } else {
                upstream
                    .script
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| upstream.fallback.lock().unwrap().clone())
            };

            match reply {
                GeminiReply::Json(status, val) => (status, axum::Json(val)).into_response(),
                GeminiReply::Sse(frames) => {
                    let stream = async_stream::stream! {
                        for frame in frames {
                            yield Ok::<Bytes, std::io::Error>(Bytes::from(frame));
                            tokio::task::yield_now().await;
                        }
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
                GeminiReply::JsonArrayStream(chunks) => {
                    let stream = async_stream::stream! {
                        for (idx, chunk) in chunks.into_iter().enumerate() {
                            if idx > 0 {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                            yield Ok::<Bytes, std::io::Error>(Bytes::from(chunk));
                        }
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
            }
        }

        let app = Router::new()
            .fallback(handler)
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), state)
    }

    fn script(&self, replies: impl IntoIterator<Item = GeminiReply>) {
        self.script.lock().unwrap().extend(replies);
    }

    fn set_key_reply(&self, api_key: &str, reply: GeminiReply) {
        self.per_key
            .lock()
            .unwrap()
            .insert(api_key.to_string(), reply);
    }
}

fn ok_generate_content(text: &str) -> Value {
    json!({
        "candidates": [{
            "content": {"role": "model", "parts": [{"text": text}]},
            "finishReason": "STOP"
        }],
        "usageMetadata": {
            "promptTokenCount": 12,
            "candidatesTokenCount": 5,
            "totalTokenCount": 17
        }
    })
}

async fn wait_for_record(
    akhub: &common::Akhub,
    endpoint: &str,
) -> akhub::storage::store::RequestRecord {
    akhub.state.recorder.flush().await;
    for _ in 0..80 {
        let records = akhub.state.store.list_request_records(20, 0).await.unwrap();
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
async fn generate_content_rewrites_url_model_strips_query_key_and_never_injects_body_model() {
    let (url, upstream) = GeminiUpstream::spawn(GeminiReply::Json(
        StatusCode::OK,
        ok_generate_content("hello"),
    ))
    .await;
    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "gemini-a",
            &url,
            Protocol::Gemini,
            "gemini-logical",
            "gemini-2.5-pro-upstream",
            100,
        ),
    )
    .await;

    let resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-logical:generateContent?key={}",
            hub.base_url, hub.key
        ))
        .json(&json!({
            "contents": [{"role": "user", "parts": [{"text": "ping"}]}],
            "generationConfig": {"maxOutputTokens": 64}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["candidates"][0]["content"]["parts"][0]["text"],
        "hello"
    );

    let seen = upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].path,
        "/v1beta/models/gemini-2.5-pro-upstream:generateContent"
    );
    assert_eq!(
        seen[0].goog_api_key().as_deref(),
        Some(wired.api_key.as_str())
    );
    assert!(
        seen[0].query.as_deref().is_none_or(|q| !q.contains("key=")),
        "下游 ?key= 必须剥离，实际 query={:?}",
        seen[0].query
    );
    let req_body = seen[0].json_body();
    assert!(
        req_body.get("model").is_none(),
        "Gemini generateContent 正文不得被注入 model 字段：{req_body}"
    );
    assert_eq!(req_body["contents"][0]["parts"][0]["text"], "ping");
}

#[tokio::test]
async fn gemini_auth_accepts_header_or_query_and_rejects_conflicting_keys() {
    let (url, upstream) =
        GeminiUpstream::spawn(GeminiReply::Json(StatusCode::OK, ok_generate_content("ok"))).await;
    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-auth",
            &url,
            Protocol::Gemini,
            "gemini-2.5-flash",
            "gemini-2.5-flash",
            100,
        ),
    )
    .await;

    // 1. x-goog-api-key header
    let resp_header = client()
        .post(format!(
            "{}/v1beta/models/gemini-2.5-flash:generateContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"contents": [{"parts": [{"text": "via header"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_header.status(), StatusCode::OK);

    // 2. ?key= query param
    let resp_query = client()
        .post(format!(
            "{}/v1beta/models/gemini-2.5-flash:generateContent?key={}",
            hub.base_url, hub.key
        ))
        .json(&json!({"contents": [{"parts": [{"text": "via query"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_query.status(), StatusCode::OK);
    assert_eq!(upstream.seen.lock().unwrap().len(), 2);

    // 3. Conflicting x-goog-api-key + ?key= -> 401
    let resp_conflict = client()
        .post(format!(
            "{}/v1beta/models/gemini-2.5-flash:generateContent?key=akh-different-key",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"contents": [{"parts": [{"text": "conflict"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_conflict.status(), StatusCode::UNAUTHORIZED);
    let err_body: Value = resp_conflict.json().await.unwrap();
    assert_eq!(err_body["error"]["code"], 401);
    assert_eq!(err_body["error"]["status"], "UNAUTHENTICATED");
    assert_eq!(
        upstream.seen.lock().unwrap().len(),
        2,
        "冲突凭据必须在入口拦截，不得转发上游"
    );
}

#[tokio::test]
async fn stream_generate_content_sse_records_usage_metadata_and_large_inline_data_frame() {
    // 构造超过 2.5 MiB（2.8 MiB）的 base64 inlineData 帧，验证 64 MiB 媒体帧上限生效。
    let large_b64 = "A".repeat(2_800_000);
    let frame1 = format!(
        "data: {{\"candidates\":[{{\"content\":{{\"role\":\"model\",\"parts\":[{{\"inlineData\":{{\"mimeType\":\"image/png\",\"data\":\"{large_b64}\"}}}}]}}}}]}}\n\n"
    );
    let frame2 = concat!(
        "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"done\"}]},\"finishReason\":\"STOP\"}],",
        "\"usageMetadata\":{\"promptTokenCount\":120,\"candidatesTokenCount\":45,\"thoughtsTokenCount\":30,\"cachedContentTokenCount\":50,\"totalTokenCount\":195}}\n\n"
    )
    .to_string();

    let (url, upstream) = GeminiUpstream::spawn(GeminiReply::Sse(vec![frame1, frame2])).await;
    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-sse",
            &url,
            Protocol::Gemini,
            "gemini-image",
            "gemini-3-pro-image",
            100,
        ),
    )
    .await;

    let resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-image:streamGenerateContent?alt=sse&key={}",
            hub.base_url, hub.key
        ))
        .json(&json!({"contents": [{"role": "user", "parts": [{"text": "draw a cat"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let text = resp.text().await.unwrap();
    assert!(
        text.len() > 2_800_000,
        "超过 2.5 MiB 的 inlineData 帧应完整送达，实际长度={}",
        text.len()
    );
    assert!(text.contains(&large_b64));
    assert!(text.contains("\"finishReason\":\"STOP\""));

    {
        let seen = upstream.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(
            seen[0].path,
            "/v1beta/models/gemini-3-pro-image:streamGenerateContent"
        );
        assert_eq!(seen[0].query.as_deref(), Some("alt=sse"));
    }

    let record = wait_for_record(&hub, "gemini_stream_generate_content").await;
    assert_eq!(record.http_status, 200);
    assert_eq!(record.error_code, None);
    assert_eq!(record.input_tokens, Some(120));
    // Gemini 规范：candidatesTokenCount(45) + thoughtsTokenCount(30) = 75
    assert_eq!(record.output_tokens, Some(75));
    assert_eq!(record.reasoning_tokens, Some(30));
    assert_eq!(record.cache_read_tokens, Some(50));
}

#[tokio::test]
async fn stream_generate_content_without_alt_sse_passes_json_array_uncorrupted() {
    let chunks = vec![
        b"[{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"part1\"}]}}]}".to_vec(),
        b",{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"part2\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":8,\"totalTokenCount\":18}}]".to_vec(),
    ];
    let (url, upstream) = GeminiUpstream::spawn(GeminiReply::JsonArrayStream(chunks)).await;
    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-json-array",
            &url,
            Protocol::Gemini,
            "gemini-2.5-pro",
            "gemini-2.5-pro",
            100,
        ),
    )
    .await;

    let resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-2.5-pro:streamGenerateContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"contents": [{"role": "user", "parts": [{"text": "array stream"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = resp.text().await.unwrap();
    assert!(
        !raw.contains(": ") && !raw.contains("data:"),
        "非 SSE JSON 数组流不得混入 SSE keep-alive 或 data 前缀：{raw}"
    );
    let parsed: Value =
        serde_json::from_str(&raw).expect("无 ?alt=sse 的 JSON 数组流必须能被完整解析为合法 JSON");
    let arr = parsed.as_array().expect("应返回 JSON 数组");
    assert_eq!(arr.len(), 2);
    assert_eq!(
        arr[0]["candidates"][0]["content"]["parts"][0]["text"],
        "part1"
    );
    assert_eq!(
        arr[1]["candidates"][0]["content"]["parts"][0]["text"],
        "part2"
    );

    {
        let seen = upstream.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].query.is_none());
    }
    let record = wait_for_record(&hub, "gemini_stream_generate_content").await;
    assert_eq!(record.http_status, 200);
    assert_eq!(record.error_code, None);
    assert_eq!(record.input_tokens, Some(10));
    assert_eq!(record.output_tokens, Some(8));
}

#[tokio::test]
async fn count_tokens_embed_content_and_batch_embed_contents_rewrite_models() {
    let (url, upstream) = GeminiUpstream::spawn(GeminiReply::Json(
        StatusCode::OK,
        json!({"totalTokens": 42}),
    ))
    .await;
    upstream.script([
        GeminiReply::Json(StatusCode::OK, json!({"totalTokens": 42})),
        GeminiReply::Json(StatusCode::OK, json!({"embedding": {"values": [0.1, 0.2]}})),
        GeminiReply::Json(
            StatusCode::OK,
            json!({"embeddings": [{"values": [0.1]}, {"values": [0.2]}]}),
        ),
    ]);

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-embed",
            &url,
            Protocol::Gemini,
            "embed-logical",
            "text-embedding-004-real",
            100,
        ),
    )
    .await;

    // 1. :countTokens
    let r1 = client()
        .post(format!(
            "{}/v1beta/models/embed-logical:countTokens",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"contents": [{"parts": [{"text": "hello world"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.json::<Value>().await.unwrap()["totalTokens"], 42);

    // 2. :embedContent
    let r2 = client()
        .post(format!(
            "{}/v1beta/models/embed-logical:embedContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "model": "models/embed-logical",
            "content": {"parts": [{"text": "hello"}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(
        r2.json::<Value>().await.unwrap()["embedding"]["values"],
        json!([0.1, 0.2])
    );

    // 3. :batchEmbedContents
    let r3 = client()
        .post(format!(
            "{}/v1beta/models/embed-logical:batchEmbedContents",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({
            "requests": [
                {"model": "models/embed-logical", "content": {"parts": [{"text": "a"}]}},
                {"model": "embed-logical", "content": {"parts": [{"text": "b"}]}}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(
        r3.json::<Value>().await.unwrap()["embeddings"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let seen = upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert_eq!(
        seen[0].path,
        "/v1beta/models/text-embedding-004-real:countTokens"
    );
    assert_eq!(
        seen[1].path,
        "/v1beta/models/text-embedding-004-real:embedContent"
    );
    assert_eq!(
        seen[1].json_body()["model"],
        "models/text-embedding-004-real"
    );
    assert_eq!(
        seen[2].path,
        "/v1beta/models/text-embedding-004-real:batchEmbedContents"
    );
    let batch_body = seen[2].json_body();
    assert_eq!(
        batch_body["requests"][0]["model"],
        "models/text-embedding-004-real"
    );
    assert_eq!(
        batch_body["requests"][1]["model"],
        "models/text-embedding-004-real"
    );
}

#[tokio::test]
async fn predict_long_running_and_operations_pin_to_exact_creating_account_and_key() {
    let (url_a, upstream_a) = GeminiUpstream::spawn(GeminiReply::Json(
        StatusCode::OK,
        json!({"name": "models/veo-3-real/operations/op-veo-1", "done": true}),
    ))
    .await;
    let (url_b, upstream_b) = GeminiUpstream::spawn(GeminiReply::Json(
        StatusCode::OK,
        json!({"name": "models/veo-3-real/operations/op-wrong", "done": true}),
    ))
    .await;

    upstream_a.script([
        GeminiReply::Json(
            StatusCode::OK,
            json!({"name": "models/veo-3-real/operations/op-veo-1", "done": false}),
        ),
        GeminiReply::Json(
            StatusCode::OK,
            json!({"name": "models/veo-3-real/operations/op-veo-1", "done": true, "response": {"ok": true}}),
        ),
        GeminiReply::Json(
            StatusCode::OK,
            json!({"name": "operations/op-plain-2", "done": false}),
        ),
        GeminiReply::Json(
            StatusCode::OK,
            json!({"name": "operations/op-plain-2", "done": true}),
        ),
    ]);

    let hub = spawn_akhub().await;
    let wired_a = wire_target(
        &hub,
        TargetSpec::new(
            "gemini-acct-a",
            &url_a,
            Protocol::Gemini,
            "veo-3",
            "veo-3-real",
            100,
        ),
    )
    .await;
    // 给账号 A 配 2 把 Key，验证轮询严格钉回建单时实际命中的那一把 Key。
    hub.state
        .store
        .replace_account_keys(
            &wired_a.account_id,
            &[
                AccountKeyWrite {
                    id: "key-a-1".into(),
                    label: "primary".into(),
                    sealed_key: hub.state.cipher.seal(b"AIza-acct-a-key-1").unwrap(),
                    credential_digest: akhub::security::credential_digest("AIza-acct-a-key-1"),
                    limits: akhub::domain::Limits::default(),
                    enabled: true,
                },
                AccountKeyWrite {
                    id: "key-a-2".into(),
                    label: "secondary".into(),
                    sealed_key: hub.state.cipher.seal(b"AIza-acct-a-key-2").unwrap(),
                    credential_digest: akhub::security::credential_digest("AIza-acct-a-key-2"),
                    limits: akhub::domain::Limits::default(),
                    enabled: true,
                },
            ],
        )
        .await
        .unwrap();
    hub.state.reload_credentials().await.unwrap();

    // 账号 B 优先级更低，建单会落在账号 A。
    let _wired_b = wire_target(
        &hub,
        TargetSpec::new(
            "gemini-acct-b",
            &url_b,
            Protocol::Gemini,
            "veo-3",
            "veo-3-real",
            10,
        ),
    )
    .await;

    // 1. 创建 model-scoped operation（models/{model}/operations/{op}）
    let create1 = client()
        .post(format!(
            "{}/v1beta/models/veo-3:predictLongRunning",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"instances": [{"prompt": "a drone shot"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(create1.status(), StatusCode::OK);
    let created1_body: Value = create1.json().await.unwrap();
    assert_eq!(
        created1_body["name"],
        "models/veo-3-real/operations/op-veo-1"
    );
    let create1_key = upstream_a.seen.lock().unwrap()[0]
        .goog_api_key()
        .expect("创建请求必须携带 x-goog-api-key");

    // 轮询 GET /v1beta/models/{model}/operations/{*op}
    let poll1 = client()
        .get(format!(
            "{}/v1beta/models/veo-3/operations/op-veo-1?key={}",
            hub.base_url, hub.key
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(poll1.status(), StatusCode::OK);
    assert_eq!(poll1.json::<Value>().await.unwrap()["done"], true);

    // 2. 创建顶层 operation（operations/{op}）
    let create2 = client()
        .post(format!(
            "{}/v1beta/models/veo-3:predictLongRunning",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"instances": [{"prompt": "ocean waves"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(create2.status(), StatusCode::OK);
    let create2_key = upstream_a.seen.lock().unwrap()[2]
        .goog_api_key()
        .expect("第二次创建请求必须携带 x-goog-api-key");

    // 轮询 GET /v1beta/operations/{*op}
    let poll2 = client()
        .get(format!(
            "{}/v1beta/operations/op-plain-2?key={}",
            hub.base_url, hub.key
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(poll2.status(), StatusCode::OK);
    assert_eq!(poll2.json::<Value>().await.unwrap()["done"], true);

    let seen_a = upstream_a.seen.lock().unwrap();
    assert_eq!(seen_a.len(), 4);
    assert_eq!(
        seen_a[1].path,
        "/v1beta/models/veo-3-real/operations/op-veo-1"
    );
    assert_eq!(
        seen_a[1].goog_api_key().as_deref(),
        Some(create1_key.as_str()),
        "model operation 轮询必须钉死在建单所用的同一把 Key"
    );
    assert!(
        seen_a[1]
            .query
            .as_deref()
            .is_none_or(|q| !q.contains("key=")),
        "轮询上游时必须剥离 ?key="
    );
    assert_eq!(seen_a[3].path, "/v1beta/operations/op-plain-2");
    assert_eq!(
        seen_a[3].goog_api_key().as_deref(),
        Some(create2_key.as_str()),
        "顶层 operation 轮询必须钉死在建单所用的同一把 Key"
    );
    assert!(
        upstream_b.seen.lock().unwrap().is_empty(),
        "轮询绝不得漂移到同组其它账号"
    );
}

#[tokio::test]
async fn gemini_models_list_and_get_return_gemini_format() {
    let (url, _upstream) =
        GeminiUpstream::spawn(GeminiReply::Json(StatusCode::OK, ok_generate_content("ok"))).await;
    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "gemini-list",
            &url,
            Protocol::Gemini,
            "gemini-2.5-pro",
            "secret-upstream-gemini",
            100,
        ),
    )
    .await;
    // 打开 hide_original，验证模型列表只暴露逻辑模型名且不泄漏上游真名。
    let mut acct = hub
        .state
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    acct.hide_original = true;
    hub.state.store.update_account(&acct, None).await.unwrap();
    hub.state.reload_config().await.unwrap();

    let list_resp = client()
        .get(format!("{}/v1beta/models?key={}", hub.base_url, hub.key))
        .send()
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_body: Value = list_resp.json().await.unwrap();
    let models = list_body["models"].as_array().expect("应返回 models 数组");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["name"], "models/gemini-2.5-pro");
    assert_eq!(models[0]["displayName"], "gemini-2.5-pro");
    assert!(
        models[0]["supportedGenerationMethods"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m == "generateContent")
    );
    assert!(
        !list_body.to_string().contains("secret-upstream-gemini"),
        "不得泄漏上游真实模型名"
    );

    let get_resp = client()
        .get(format!("{}/v1beta/models/gemini-2.5-pro", hub.base_url))
        .header("x-goog-api-key", &hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_body: Value = get_resp.json().await.unwrap();
    assert_eq!(get_body["name"], "models/gemini-2.5-pro");
    assert_eq!(get_body["displayName"], "gemini-2.5-pro");
}

#[tokio::test]
async fn gemini_400_api_key_invalid_rotates_key_and_fails_over_to_healthy_target() {
    let invalid_key_err = json!({
        "error": {
            "code": 400,
            "message": "API key not valid. Please pass a valid API key.",
            "status": "INVALID_ARGUMENT",
            "details": [{
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": "API_KEY_INVALID",
                "domain": "googleapis.com"
            }]
        }
    });

    // 场景 A：单账号双 Key（坏 Key 回 400 API_KEY_INVALID -> 同账号轮换到健康 Key 成功）
    {
        let (url, upstream) = GeminiUpstream::spawn(GeminiReply::Json(
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": {"code": 500, "message": "unexpected unregistered key"}}),
        ))
        .await;
        upstream.set_key_reply(
            "AIza-bad-key",
            GeminiReply::Json(StatusCode::OK, ok_generate_content("warmup-bad-key")),
        );
        upstream.set_key_reply(
            "AIza-good-key",
            GeminiReply::Json(StatusCode::OK, ok_generate_content("from-good-key")),
        );

        let hub = spawn_akhub().await;
        let wired = wire_target(
            &hub,
            TargetSpec::new(
                "gemini-multi-key",
                &url,
                Protocol::Gemini,
                "gemini-2.5-flash",
                "gemini-2.5-flash",
                100,
            ),
        )
        .await;
        // 先只启用 bad-key 并用显式会话预热粘性，确保下一次请求确定性先打到 AIza-bad-key。
        hub.state
            .store
            .replace_account_keys(
                &wired.account_id,
                &[
                    AccountKeyWrite {
                        id: "k-bad".into(),
                        label: "bad".into(),
                        sealed_key: hub.state.cipher.seal(b"AIza-bad-key").unwrap(),
                        credential_digest: akhub::security::credential_digest("AIza-bad-key"),
                        limits: akhub::domain::Limits::default(),
                        enabled: true,
                    },
                    AccountKeyWrite {
                        id: "k-good".into(),
                        label: "good".into(),
                        sealed_key: hub.state.cipher.seal(b"AIza-good-key").unwrap(),
                        credential_digest: akhub::security::credential_digest("AIza-good-key"),
                        limits: akhub::domain::Limits::default(),
                        enabled: false,
                    },
                ],
            )
            .await
            .unwrap();
        hub.state.reload_credentials().await.unwrap();

        let warmup = client()
            .post(format!(
                "{}/v1beta/models/gemini-2.5-flash:generateContent",
                hub.base_url
            ))
            .header("x-goog-api-key", &hub.key)
            .header("x-session-id", "pin-bad-key-first")
            .json(&json!({"contents": [{"parts": [{"text": "warmup"}]}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(warmup.status(), StatusCode::OK);
        upstream.seen.lock().unwrap().clear();

        // 启用 good-key 并让 bad-key 返回 400 API_KEY_INVALID，验证确定性先试坏 Key 再轮换到好 Key。
        upstream.set_key_reply(
            "AIza-bad-key",
            GeminiReply::Json(StatusCode::BAD_REQUEST, invalid_key_err.clone()),
        );
        hub.state
            .store
            .replace_account_keys(
                &wired.account_id,
                &[
                    AccountKeyWrite {
                        id: "k-bad".into(),
                        label: "bad".into(),
                        sealed_key: hub.state.cipher.seal(b"AIza-bad-key").unwrap(),
                        credential_digest: akhub::security::credential_digest("AIza-bad-key"),
                        limits: akhub::domain::Limits::default(),
                        enabled: true,
                    },
                    AccountKeyWrite {
                        id: "k-good".into(),
                        label: "good".into(),
                        sealed_key: hub.state.cipher.seal(b"AIza-good-key").unwrap(),
                        credential_digest: akhub::security::credential_digest("AIza-good-key"),
                        limits: akhub::domain::Limits::default(),
                        enabled: true,
                    },
                ],
            )
            .await
            .unwrap();
        hub.state.reload_credentials().await.unwrap();

        let resp = client()
            .post(format!(
                "{}/v1beta/models/gemini-2.5-flash:generateContent",
                hub.base_url
            ))
            .header("x-goog-api-key", &hub.key)
            .header("x-session-id", "pin-bad-key-first")
            .json(&json!({"contents": [{"parts": [{"text": "rotate key"}]}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["candidates"][0]["content"]["parts"][0]["text"],
            "from-good-key"
        );
        let seen_keys: Vec<Option<String>> = upstream
            .seen
            .lock()
            .unwrap()
            .iter()
            .map(|r| {
                r.headers
                    .get("x-goog-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            })
            .collect();
        assert_eq!(
            seen_keys,
            vec![
                Some("AIza-bad-key".to_string()),
                Some("AIza-good-key".to_string())
            ],
            "必须确定性先观测到坏 Key 被拒绝，再轮换到好 Key"
        );
    }

    // 场景 B：双账号（账号 A 唯一 Key 回 400 API_KEY_INVALID -> 故障转移到账号 B 成功）
    {
        let (url_a, upstream_a) =
            GeminiUpstream::spawn(GeminiReply::Json(StatusCode::BAD_REQUEST, invalid_key_err))
                .await;
        let (url_b, upstream_b) = GeminiUpstream::spawn(GeminiReply::Json(
            StatusCode::OK,
            ok_generate_content("from-backup-target"),
        ))
        .await;

        let hub = spawn_akhub().await;
        wire_target(
            &hub,
            TargetSpec::new(
                "gemini-bad-acct",
                &url_a,
                Protocol::Gemini,
                "gemini-2.5-pro",
                "gemini-2.5-pro",
                100,
            ),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new(
                "gemini-good-acct",
                &url_b,
                Protocol::Gemini,
                "gemini-2.5-pro",
                "gemini-2.5-pro",
                50,
            ),
        )
        .await;

        let resp = client()
            .post(format!(
                "{}/v1beta/models/gemini-2.5-pro:generateContent",
                hub.base_url
            ))
            .header("x-goog-api-key", &hub.key)
            .json(&json!({"contents": [{"parts": [{"text": "failover"}]}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["candidates"][0]["content"]["parts"][0]["text"],
            "from-backup-target"
        );
        assert_eq!(upstream_a.seen.lock().unwrap().len(), 1);
        assert_eq!(upstream_b.seen.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn gemini_array_wrapped_429_resource_exhausted_fails_over() {
    let array_429 = json!([{
        "error": {
            "code": 429,
            "message": "Resource has been exhausted (e.g. check quota).",
            "status": "RESOURCE_EXHAUSTED"
        }
    }]);

    let (url_a, upstream_a) =
        GeminiUpstream::spawn(GeminiReply::Json(StatusCode::TOO_MANY_REQUESTS, array_429)).await;
    let (url_b, upstream_b) = GeminiUpstream::spawn(GeminiReply::Json(
        StatusCode::OK,
        ok_generate_content("recovered-after-array-429"),
    ))
    .await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-429-a",
            &url_a,
            Protocol::Gemini,
            "gemini-2.5-pro",
            "gemini-2.5-pro",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "gemini-healthy-b",
            &url_b,
            Protocol::Gemini,
            "gemini-2.5-pro",
            "gemini-2.5-pro",
            50,
        ),
    )
    .await;

    let resp = client()
        .post(format!(
            "{}/v1beta/models/gemini-2.5-pro:generateContent",
            hub.base_url
        ))
        .header("x-goog-api-key", &hub.key)
        .json(&json!({"contents": [{"parts": [{"text": "quota test"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["candidates"][0]["content"]["parts"][0]["text"],
        "recovered-after-array-429"
    );
    assert_eq!(upstream_a.seen.lock().unwrap().len(), 1);
    assert_eq!(upstream_b.seen.lock().unwrap().len(), 1);
}
