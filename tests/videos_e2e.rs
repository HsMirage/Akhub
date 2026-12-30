//! 视频生成与有状态资源代理端到端验收：
//! - OpenAI Videos 全生命周期（JSON & multipart `input_reference` 含 `filename="model"` 不误改、
//!   `GET /v1/videos/{id}` 逻辑模型归一化、`GET /v1/videos/{id}/content?variant=video` Range 二进制流透传、
//!   `POST /v1/videos/{id}/remix` 衍生 ID 链式绑定、`DELETE /v1/videos/{id}` 清理本地定位）
//! - `GET /v1/videos/{id}/content` 302 重定向处理（公网 `https://...` 原样 302 + Location 透传；
//!   内网重定向脱鉴权代取；`allow_private_network=false` 拦截内网访问；危险协议拒绝）
//! - 安全隔离：跨分组访问返回 404 `resource_not_found`；停用归属账号拒绝轮询
//! - 计费安全：非幂等 `POST /v1/videos` 收到 504 不得换号重发（账号 2 命中 == 0），而 429 可正常故障转移
//! - Grok `POST /v1/videos/generations`、Ark `POST/GET/DELETE /api/v3/contents/generations/tasks/{id}`、
//!   MiniMax `POST /v1/video_generation` -> `GET /v1/query/video_generation?task_id=...` -> `GET /v1/files/retrieve?file_id=...`

mod common;

use std::sync::{Arc, Mutex};

use akhub::domain::{Group, Multiplier, Protocol, SchedulingWeights};
use akhub::storage::store::ids;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use common::{TargetSpec, api_key_of, client, spawn_akhub, wire_target};
use serde_json::{Value, json};
use time::OffsetDateTime;

#[tokio::test]
async fn local_resource_list_does_not_count_as_upstream_traffic() {
    let hub = spawn_akhub().await;
    let response = client()
        .get(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    hub.state.recorder.flush().await;
    let records = hub.state.store.list_request_records(5, 0).await.unwrap();
    let row = &records[0];
    assert_eq!(row.endpoint.as_deref(), Some("videos_list"));
    assert_eq!(row.attempts, 0);
    assert!(row.attempts_detail.is_empty());
    assert!(row.upstream_status.is_none());
    assert!(row.account_id.is_none());
}

#[derive(Debug, Clone)]
struct SeenVideoRequest {
    method: String,
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: Vec<u8>,
}

type VideoResponder = Arc<dyn Fn(&SeenVideoRequest) -> Response + Send + Sync>;

#[derive(Clone)]
struct VideoUpstream {
    seen: Arc<Mutex<Vec<SeenVideoRequest>>>,
    responder: VideoResponder,
}

impl VideoUpstream {
    async fn spawn(
        responder: impl Fn(&SeenVideoRequest) -> Response + Send + Sync + 'static,
    ) -> (String, Arc<Mutex<Vec<SeenVideoRequest>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let state = Self {
            seen: Arc::clone(&seen),
            responder: Arc::new(responder),
        };
        async fn handler(
            State(upstream): State<VideoUpstream>,
            method: Method,
            uri: Uri,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            let rec = SeenVideoRequest {
                method: method.to_string(),
                path: uri.path().to_string(),
                query: uri.query().map(str::to_string),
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

fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

fn parse_multipart_parts(
    body: &[u8],
    content_type: &str,
) -> Vec<(String, Option<String>, Vec<u8>)> {
    let boundary = content_type
        .split("boundary=")
        .nth(1)
        .unwrap()
        .trim_matches('"');
    let delimiter = format!("--{boundary}").into_bytes();
    let mut parts = Vec::new();
    let mut cursor = 0;
    while let Some(rel) = body[cursor..]
        .windows(delimiter.len())
        .position(|w| w == delimiter)
    {
        let boundary_start = cursor + rel;
        let after = boundary_start + delimiter.len();
        if body.get(after..).is_some_and(|r| r.starts_with(b"--")) {
            break;
        }
        let mut part_start = after;
        if body
            .get(part_start..)
            .is_some_and(|r| r.starts_with(b"\r\n"))
        {
            part_start += 2;
        } else if body.get(part_start..).is_some_and(|r| r.starts_with(b"\n")) {
            part_start += 1;
        }
        let header_end = find_bytes(body, b"\r\n\r\n", part_start)
            .map(|p| (p, p + 4))
            .or_else(|| find_bytes(body, b"\n\n", part_start).map(|p| (p, p + 2)))
            .unwrap();
        let hdrs = String::from_utf8_lossy(&body[part_start..header_end.0]);
        let name = hdrs
            .lines()
            .find_map(|l| l.split_once("name=\"").map(|(_, v)| v))
            .and_then(|v| v.split('"').next())
            .unwrap_or_default()
            .to_string();
        let filename = hdrs
            .lines()
            .find_map(|l| l.split_once("filename=\"").map(|(_, v)| v))
            .and_then(|v| v.split('"').next())
            .map(str::to_string);
        let data_start = header_end.1;
        let next = find_bytes(body, &delimiter, data_start).unwrap();
        let mut data_end = next;
        if data_end >= 2 && &body[data_end - 2..data_end] == b"\r\n" {
            data_end -= 2;
        } else if data_end >= 1 && body[data_end - 1] == b'\n' {
            data_end -= 1;
        }
        parts.push((name, filename, body[data_start..data_end].to_vec()));
        cursor = next;
    }
    parts
}

fn find_bytes(haystack: &[u8], needle: &[u8], start: usize) -> Option<usize> {
    haystack[start..]
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|off| start + off)
}

#[tokio::test]
async fn openai_videos_lifecycle_json_multipart_content_range_remix_and_delete() {
    let sample_mp4: Vec<u8> = vec![
        0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', b'm', b'p', b'4', b'2', 0x00, 0x00, 0x00,
        0x00, 0xff, 0xfe, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06,
    ];
    let sample_mp4_clone = sample_mp4.clone();

    let (url_a, seen_a) =
        VideoUpstream::spawn(move |req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => {
                let is_multipart = req
                    .headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.contains("multipart/form-data"));
                let id = if is_multipart {
                    "vid_mp_1"
                } else {
                    "vid_json_1"
                };
                (
                    StatusCode::OK,
                    axum::Json(json!({
                        "id": id,
                        "object": "video",
                        "model": "sora-2-upstream",
                        "status": "queued"
                    })),
                )
                    .into_response()
            }
            ("GET", "/v1/videos/vid_mp_1") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "vid_mp_1",
                    "object": "video",
                    "model": "sora-2-upstream",
                    "status": "completed"
                })),
            )
                .into_response(),
            ("GET", "/v1/videos/vid_mp_1/content") => {
                let slice = &sample_mp4_clone[0..16];
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_TYPE, "video/mp4")
                    .header(header::CONTENT_LENGTH, slice.len().to_string())
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes 0-15/{}", sample_mp4_clone.len()),
                    )
                    .header(
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"vid_mp_1.mp4\"",
                    )
                    .header(header::ACCEPT_RANGES, "bytes")
                    .body(axum::body::Body::from(slice.to_vec()))
                    .unwrap()
            }
            ("POST", "/v1/videos/vid_mp_1/remix") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "vid_remix_2",
                    "object": "video",
                    "model": "sora-2-upstream",
                    "status": "queued"
                })),
            )
                .into_response(),
            ("GET", "/v1/videos/vid_remix_2") => (
                StatusCode::OK,
                axum::Json(json!({
                    "id": "vid_remix_2",
                    "object": "video",
                    "model": "sora-2-upstream",
                    "status": "completed"
                })),
            )
                .into_response(),
            ("DELETE", "/v1/videos/vid_mp_1") => (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_mp_1", "deleted": true})),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let (url_b, seen_b) =
        VideoUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "video-acct-a",
            &url_a,
            Protocol::OpenAiChat,
            "sora-2",
            "sora-2-upstream",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "video-acct-b",
            &url_b,
            Protocol::OpenAiChat,
            "sora-2",
            "sora-2-upstream",
            10,
        ),
    )
    .await;

    // 1. JSON POST /v1/videos
    let create_json = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "sora-2", "prompt": "a sunset timelapse", "seconds": "4"}))
        .send()
        .await
        .unwrap();
    assert_eq!(create_json.status(), StatusCode::OK);
    assert_eq!(
        create_json.json::<Value>().await.unwrap()["id"],
        "vid_json_1"
    );

    // 2. multipart/form-data POST /v1/videos with `input_reference` file part having `filename="model"`
    let boundary = "video-mp-boundary";
    let file_bytes = b"\x89PNG\r\n\x1a\nsora-2-binary-payload\x00\xff";
    let mut mp_body = Vec::new();
    mp_body.extend_from_slice(
        format!("--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nsora-2\r\n")
            .as_bytes(),
    );
    mp_body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nanimate this\r\n"
        )
        .as_bytes(),
    );
    mp_body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"input_reference\"; filename=\"model\"\r\nContent-Type: image/png\r\n\r\n"
        )
        .as_bytes(),
    );
    mp_body.extend_from_slice(file_bytes);
    mp_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let create_mp = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp_body)
        .send()
        .await
        .unwrap();
    assert_eq!(create_mp.status(), StatusCode::OK);
    assert_eq!(create_mp.json::<Value>().await.unwrap()["id"], "vid_mp_1");

    // 校验 multipart 上游接收情况：name="model" 被改写为 sora-2-upstream，但 filename="model" 的文件 part 字节原封不动。
    {
        let seen = seen_a.lock().unwrap();
        let json_req: Value = serde_json::from_slice(&seen[0].body).unwrap();
        assert_eq!(json_req["model"], "sora-2-upstream");

        let mp_ct = seen[1]
            .headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap();
        let parts = parse_multipart_parts(&seen[1].body, mp_ct);
        assert_eq!(parts[0].0, "model");
        assert_eq!(parts[0].1, None);
        assert_eq!(parts[0].2, b"sora-2-upstream");
        assert_eq!(parts[2].0, "input_reference");
        assert_eq!(parts[2].1.as_deref(), Some("model"));
        assert_eq!(
            parts[2].2, file_bytes,
            "filename=\"model\" 的文件 part 内容绝不能被误改"
        );
    }

    // 3. GET /v1/videos/{id} -> 逻辑模型名归一化回 sora-2
    let retrieve = client()
        .get(format!("{}/v1/videos/vid_mp_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(retrieve.status(), StatusCode::OK);
    let retrieve_body: Value = retrieve.json().await.unwrap();
    assert_eq!(retrieve_body["model"], "sora-2");
    assert_eq!(retrieve_body["status"], "completed");

    // 4. GET /v1/videos/{id}/content?variant=video + Range 二进制流透传
    let content = client()
        .get(format!(
            "{}/v1/videos/vid_mp_1/content?variant=video",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .header(header::RANGE, "bytes=0-15")
        .send()
        .await
        .unwrap();
    assert_eq!(content.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        content
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("video/mp4")
    );
    assert_eq!(
        content
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        Some("16")
    );
    assert_eq!(
        content
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok()),
        Some("bytes 0-15/24")
    );
    assert_eq!(
        content
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok()),
        Some("attachment; filename=\"vid_mp_1.mp4\"")
    );
    let content_bytes = content.bytes().await.unwrap();
    assert_eq!(content_bytes.as_ref(), &sample_mp4[0..16]);

    // 确认带 Content-Length 的二进制流式下载按正常成功结算，不被误记成 client_gone。
    hub.state.recorder.flush().await;
    let content_rec = hub
        .state
        .store
        .list_request_records(20, 0)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.endpoint.as_deref() == Some("videos_content"))
        .expect("videos_content 请求应落库");
    assert_eq!(content_rec.http_status, 206);
    assert_eq!(content_rec.attempts, 1);
    assert_eq!(content_rec.attempts_detail.len(), 1);
    let download = &content_rec.attempts_detail[0];
    assert_eq!(download.account_id, content_rec.account_id);
    assert_eq!(download.upstream_status, Some(206));
    assert_eq!(download.outcome, "ok");
    assert_eq!(
        content_rec.error_code, None,
        "带 Content-Length 的视频内容流正常读完后不得误记为 client_gone"
    );

    // 5. POST /v1/videos/{id}/remix -> 衍生 vid_remix_2 自动链式绑定到同一账号
    let remix = client()
        .post(format!("{}/v1/videos/vid_mp_1/remix", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"prompt": "add golden hour lighting"}))
        .send()
        .await
        .unwrap();
    assert_eq!(remix.status(), StatusCode::OK);
    assert_eq!(remix.json::<Value>().await.unwrap()["id"], "vid_remix_2");

    let remix_get = client()
        .get(format!("{}/v1/videos/vid_remix_2", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(remix_get.status(), StatusCode::OK);
    assert_eq!(remix_get.json::<Value>().await.unwrap()["model"], "sora-2");

    // 6. DELETE /v1/videos/{id} -> 清理本地资源定位，再次 GET 直接回 404 resource_not_found
    let del = client()
        .delete(format!("{}/v1/videos/vid_mp_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);

    let count_before = seen_a.lock().unwrap().len();
    let after_del = client()
        .get(format!("{}/v1/videos/vid_mp_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    let after_del_body: Value = after_del.json().await.unwrap();
    assert_eq!(after_del_body["error"]["code"], "resource_not_found");
    assert_eq!(
        seen_a.lock().unwrap().len(),
        count_before,
        "删除本地资源后再次查询不得再打上游"
    );

    // 验证 content 请求确实透传了 variant=video 与 Range 头，且账号 B 从未被触及。
    {
        let seen = seen_a.lock().unwrap();
        let content_req = seen
            .iter()
            .find(|r| r.path == "/v1/videos/vid_mp_1/content")
            .unwrap();
        assert_eq!(content_req.query.as_deref(), Some("variant=video"));
        assert_eq!(
            content_req
                .headers
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok()),
            Some("bytes=0-15")
        );
    }
    assert!(seen_b.lock().unwrap().is_empty());
}

#[tokio::test]
async fn videos_content_redirect_passes_public_302_and_protects_private_locations() {
    // 内部 blob 服务：用来验证内网重定向时网关会剥离 Authorization 头。
    let (blob_url, blob_seen) = VideoUpstream::spawn(|_| {
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "video/mp4")
            .body(axum::body::Body::from(b"internal-mp4-bytes".to_vec()))
            .unwrap()
    })
    .await;

    let blob_target = format!("{blob_url}/secret-blob.mp4");
    let (url, _seen) =
        VideoUpstream::spawn(move |req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                let id = body["prompt"].as_str().unwrap_or("vid_pub");
                (
                    StatusCode::OK,
                    axum::Json(json!({"id": id, "object": "video", "status": "completed"})),
                )
                    .into_response()
            }
            ("GET", "/v1/videos/vid_pub/content") => Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, "https://1.1.1.1/cdn/vid_pub.mp4")
                .body(axum::body::Body::empty())
                .unwrap(),
            ("GET", "/v1/videos/vid_priv/content") => Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, blob_target.as_str())
                .body(axum::body::Body::empty())
                .unwrap(),
            ("GET", "/v1/videos/vid_badscheme/content") => Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, "file:///etc/passwd")
                .body(axum::body::Body::empty())
                .unwrap(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "vid-redir",
            &url,
            Protocol::OpenAiChat,
            "sora-2",
            "sora-2",
            100,
        ),
    )
    .await;

    for id in ["vid_pub", "vid_priv", "vid_badscheme"] {
        let r = client()
            .post(format!("{}/v1/videos", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&json!({"model": "sora-2", "prompt": id}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }

    let raw_client = no_redirect_client();

    // 1. 公网 302 Location 直接透传 302 + Location 给客户端（零双倍带宽）
    let pub_resp = raw_client
        .get(format!("{}/v1/videos/vid_pub/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(pub_resp.status(), StatusCode::FOUND);
    assert_eq!(
        pub_resp
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok()),
        Some("https://1.1.1.1/cdn/vid_pub.mp4")
    );

    // 2. 非法协议 Location（file://）被拒绝，返回 502 upstream_protocol_error
    let bad_resp = raw_client
        .get(format!("{}/v1/videos/vid_badscheme/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_GATEWAY);
    let bad_body: Value = bad_resp.json().await.unwrap();
    assert_eq!(bad_body["error"]["code"], "upstream_protocol_error");

    // 3. allow_private_network=true 时内网 302 由网关剥离鉴权头代取，不把内网 Location 暴露给客户端
    let priv_proxy_resp = raw_client
        .get(format!("{}/v1/videos/vid_priv/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(priv_proxy_resp.status(), StatusCode::OK);
    assert_eq!(
        priv_proxy_resp.bytes().await.unwrap().as_ref(),
        b"internal-mp4-bytes"
    );
    {
        let bs = blob_seen.lock().unwrap();
        assert_eq!(bs.len(), 1);
        assert!(
            bs[0].headers.get(header::AUTHORIZATION).is_none(),
            "跟随内网重定向代取时必须剥离 Authorization 头"
        );
    }

    // 4. 将账号改为 allow_private_network=false 后，访问内网目标被 SSRF 防护拦截
    let mut acct = hub
        .state
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    acct.allow_private_network = false;
    hub.state.store.update_account(&acct, None).await.unwrap();
    hub.state.reload_config().await.unwrap();

    let blocked_resp = raw_client
        .get(format!("{}/v1/videos/vid_priv/content", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert!(
        blocked_resp.status().is_server_error() || blocked_resp.status() == StatusCode::BAD_GATEWAY,
        "allow_private_network=false 时内网资源请求应被安全拦截，实际状态={}",
        blocked_resp.status()
    );
    assert_eq!(
        blob_seen.lock().unwrap().len(),
        1,
        "被 SSRF 拦截后绝不能再访问内网 blob 地址"
    );
}

#[tokio::test]
async fn videos_security_isolation_blocks_cross_group_and_disabled_account() {
    let (url, seen) = VideoUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/v1/videos") => (
            StatusCode::OK,
            axum::Json(json!({"id": "vid_iso_1", "object": "video", "status": "queued"})),
        )
            .into_response(),
        ("GET", "/v1/videos/vid_iso_1") => (
            StatusCode::OK,
            axum::Json(json!({"id": "vid_iso_1", "object": "video", "status": "completed"})),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "iso-acct",
            &url,
            Protocol::OpenAiChat,
            "sora-2",
            "sora-2",
            100,
        ),
    )
    .await;

    // 建第二个隔离分组
    let (group2_key, group2_prefix) = akhub::security::generate_group_key().unwrap();
    let group2 = Group {
        id: ids::group(),
        name: "另一分组".into(),
        key_prefix: group2_prefix,
        key_digest_hex: hub.state.key_digest.digest_hex(&group2_key),
        multiplier_limit: Multiplier::ONE,
        weights: SchedulingWeights::default(),
        queue_capacity: 100,
        max_wait_secs: 60,
        allow_managed_background: false,
        allow_degrade: true,
        downstream_group_id: None,
        downstream_group_name: None,
        enforce_downstream_price: true,
        call_price_limit: None,
        per_call_lowest_price_first: false,
        created_at: OffsetDateTime::now_utc(),
    };
    hub.state.store.insert_group(&group2).await.unwrap();
    hub.state.reload_config().await.unwrap();

    // 分组 1 创建视频
    let created = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "sora-2", "prompt": "private video"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    assert_eq!(seen.lock().unwrap().len(), 1);

    // 分组 2 跨组查询 / 下载 / 删除必须全部返回 404 resource_not_found 且零上游调用
    for (method, path) in [
        (reqwest::Method::GET, "/v1/videos/vid_iso_1"),
        (reqwest::Method::GET, "/v1/videos/vid_iso_1/content"),
        (reqwest::Method::DELETE, "/v1/videos/vid_iso_1"),
    ] {
        let resp = client()
            .request(method, format!("{}{path}", hub.base_url))
            .bearer_auth(&*group2_key)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], "resource_not_found");
    }
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "跨组访问必须在本地定位阶段拦截，不得触达上游"
    );

    // 分组 1 正常轮询成功
    let ok_poll = client()
        .get(format!("{}/v1/videos/vid_iso_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_poll.status(), StatusCode::OK);
    assert_eq!(seen.lock().unwrap().len(), 2);

    // 停用归属账号后，分组 1 轮询被干净拒绝（404 resource_not_found，零上游调用）
    let mut acct = hub
        .state
        .store
        .account(&wired.account_id)
        .await
        .unwrap()
        .unwrap();
    acct.enabled = false;
    hub.state.store.update_account(&acct, None).await.unwrap();
    hub.state.reload_config().await.unwrap();

    let disabled_poll = client()
        .get(format!("{}/v1/videos/vid_iso_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(disabled_poll.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        disabled_poll.json::<Value>().await.unwrap()["error"]["code"],
        "resource_not_found"
    );
    assert_eq!(
        seen.lock().unwrap().len(),
        2,
        "停用归属账号后不得再向上游发轮询请求"
    );
}

#[tokio::test]
async fn non_idempotent_video_create_504_does_not_failover_but_429_does() {
    // 场景 1：账号 1 返回 504 -> 不得向账号 2 重发（避免双倍扣费）
    {
        let (url_a, seen_a) = VideoUpstream::spawn(|_| {
            (
                StatusCode::GATEWAY_TIMEOUT,
                axum::Json(json!({"error": {"message": "upstream gateway timeout"}})),
            )
                .into_response()
        })
        .await;
        let (url_b, seen_b) = VideoUpstream::spawn(|_| {
            (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_dup", "object": "video", "status": "queued"})),
            )
                .into_response()
        })
        .await;

        let hub = spawn_akhub().await;
        wire_target(
            &hub,
            TargetSpec::new(
                "vid-504-a",
                &url_a,
                Protocol::OpenAiChat,
                "sora-2",
                "sora-2",
                100,
            ),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new(
                "vid-504-b",
                &url_b,
                Protocol::OpenAiChat,
                "sora-2",
                "sora-2",
                50,
            ),
        )
        .await;

        let resp = client()
            .post(format!("{}/v1/videos", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&json!({"model": "sora-2", "prompt": "expensive video"}))
            .send()
            .await
            .unwrap();
        assert!(
            !resp.status().is_success(),
            "504 后不得静默成功，实际状态={}",
            resp.status()
        );
        assert_eq!(seen_a.lock().unwrap().len(), 1);
        assert_eq!(
            seen_b.lock().unwrap().len(),
            0,
            "非幂等 POST /v1/videos 遇到 504 严禁故障转移到账号 2"
        );
    }

    // 场景 2：账号 1 返回 429 -> 上游尚未受理扣费，允许故障转移到账号 2 并成功
    {
        let (url_a, seen_a) = VideoUpstream::spawn(|_| {
            (
                StatusCode::TOO_MANY_REQUESTS,
                axum::Json(json!({"error": {"message": "rate limit exceeded"}})),
            )
                .into_response()
        })
        .await;
        let (url_b, seen_b) = VideoUpstream::spawn(|_| {
            (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_failover_ok", "object": "video", "status": "queued"})),
            )
                .into_response()
        })
        .await;

        let hub = spawn_akhub().await;
        wire_target(
            &hub,
            TargetSpec::new(
                "vid-429-a",
                &url_a,
                Protocol::OpenAiChat,
                "sora-2",
                "sora-2",
                100,
            ),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new(
                "vid-429-b",
                &url_b,
                Protocol::OpenAiChat,
                "sora-2",
                "sora-2",
                50,
            ),
        )
        .await;

        let resp = client()
            .post(format!("{}/v1/videos", hub.base_url))
            .bearer_auth(&hub.key)
            .json(&json!({"model": "sora-2", "prompt": "retryable on 429"}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.json::<Value>().await.unwrap()["id"], "vid_failover_ok");
        assert_eq!(seen_a.lock().unwrap().len(), 1);
        assert_eq!(seen_b.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn grok_ark_and_minimax_video_lifecycles_route_and_chain_correctly() {
    let (url_a, seen_a) = VideoUpstream::spawn(|req| {
        match (req.method.as_str(), req.path.as_str()) {
        // Grok
        ("POST", "/v1/videos/generations") => (
            StatusCode::OK,
            axum::Json(json!({"request_id": "grok_req_1", "status": "pending"})),
        )
            .into_response(),
        // Ark
        ("POST", "/api/v3/contents/generations/tasks") => (
            StatusCode::OK,
            axum::Json(json!({"id": "cgt-ark-100", "status": "queued"})),
        )
            .into_response(),
        ("GET", "/api/v3/contents/generations/tasks/cgt-ark-100") => (
            StatusCode::OK,
            axum::Json(json!({
                "id": "cgt-ark-100",
                "model": "seedance-upstream",
                "status": "succeeded",
                "content": {"video_url": "https://cdn.example/ark.mp4"}
            })),
        )
            .into_response(),
        ("DELETE", "/api/v3/contents/generations/tasks/cgt-ark-100") => {
            StatusCode::NO_CONTENT.into_response()
        }
        // MiniMax
        ("POST", "/v1/video_generation") => (
            StatusCode::OK,
            axum::Json(json!({"task_id": "mm-task-42", "base_resp": {"status_code": 0}})),
        )
            .into_response(),
        ("GET", "/v1/query/video_generation") => (
            StatusCode::OK,
            axum::Json(json!({
                "task_id": "mm-task-42",
                "status": "Success",
                "file_id": "mm-file-777",
                "base_resp": {"status_code": 0}
            })),
        )
            .into_response(),
        ("GET", "/v1/files/retrieve") => (
            StatusCode::OK,
            axum::Json(json!({
                "file": {"file_id": "mm-file-777", "download_url": "https://cdn.example/mm.mp4"},
                "base_resp": {"status_code": 0}
            })),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
    })
    .await;

    let (url_b, seen_b) =
        VideoUpstream::spawn(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()).await;

    let hub = spawn_akhub().await;
    let wired_a = wire_target(
        &hub,
        TargetSpec::new(
            "multi-vid-a",
            &url_a,
            Protocol::OpenAiChat,
            "grok-video",
            "grok-video-upstream",
            100,
        ),
    )
    .await;
    common::wire_extra_target(&hub, &wired_a.account_id, "seedance", "seedance-upstream").await;
    common::wire_extra_target(&hub, &wired_a.account_id, "hailuo", "hailuo-upstream").await;

    let wired_b = wire_target(
        &hub,
        TargetSpec::new(
            "multi-vid-b",
            &url_b,
            Protocol::OpenAiChat,
            "grok-video",
            "grok-video-upstream",
            10,
        ),
    )
    .await;
    common::wire_extra_target(&hub, &wired_b.account_id, "seedance", "seedance-upstream").await;
    common::wire_extra_target(&hub, &wired_b.account_id, "hailuo", "hailuo-upstream").await;

    // 1. Grok POST /v1/videos/generations
    let grok = client()
        .post(format!("{}/v1/videos/generations", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "grok-video", "prompt": "cyberpunk city"}))
        .send()
        .await
        .unwrap();
    assert_eq!(grok.status(), StatusCode::OK);
    assert_eq!(
        grok.json::<Value>().await.unwrap()["request_id"],
        "grok_req_1"
    );

    // 2. Ark POST -> GET -> DELETE /api/v3/contents/generations/tasks/{id}
    let ark_create = client()
        .post(format!(
            "{}/api/v3/contents/generations/tasks",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "seedance",
            "content": [{"type": "text", "text": "dancing robot"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ark_create.status(), StatusCode::OK);
    assert_eq!(
        ark_create.json::<Value>().await.unwrap()["id"],
        "cgt-ark-100"
    );

    let ark_get = client()
        .get(format!(
            "{}/api/v3/contents/generations/tasks/cgt-ark-100",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(ark_get.status(), StatusCode::OK);
    let ark_get_body: Value = ark_get.json().await.unwrap();
    assert_eq!(ark_get_body["status"], "succeeded");
    assert_eq!(ark_get_body["model"], "seedance");

    let ark_del = client()
        .delete(format!(
            "{}/api/v3/contents/generations/tasks/cgt-ark-100",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(ark_del.status(), StatusCode::NO_CONTENT);

    let ark_after_del = client()
        .get(format!(
            "{}/api/v3/contents/generations/tasks/cgt-ark-100",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(ark_after_del.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        ark_after_del.json::<Value>().await.unwrap()["error"]["code"],
        "resource_not_found"
    );

    // 3. MiniMax POST /v1/video_generation -> GET /v1/query/video_generation?task_id=... -> GET /v1/files/retrieve?file_id=...
    let mm_create = client()
        .post(format!("{}/v1/video_generation", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "hailuo", "prompt": "mountain sunrise"}))
        .send()
        .await
        .unwrap();
    assert_eq!(mm_create.status(), StatusCode::OK);
    assert_eq!(
        mm_create.json::<Value>().await.unwrap()["task_id"],
        "mm-task-42"
    );

    let mm_query = client()
        .get(format!(
            "{}/v1/query/video_generation?task_id=mm-task-42",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(mm_query.status(), StatusCode::OK);
    assert_eq!(
        mm_query.json::<Value>().await.unwrap()["file_id"],
        "mm-file-777"
    );

    let mm_file = client()
        .get(format!(
            "{}/v1/files/retrieve?file_id=mm-file-777",
            hub.base_url
        ))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(mm_file.status(), StatusCode::OK);
    assert_eq!(
        mm_file.json::<Value>().await.unwrap()["file"]["file_id"],
        "mm-file-777"
    );

    // 校验所有请求都命中账号 A（带正确上游模型名与 Key），账号 B 零命中。
    {
        let seen = seen_a.lock().unwrap();
        assert_eq!(seen.len(), 7);
        assert_eq!(
            serde_json::from_slice::<Value>(&seen[0].body).unwrap()["model"],
            "grok-video-upstream"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&seen[1].body).unwrap()["model"],
            "seedance-upstream"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&seen[4].body).unwrap()["model"],
            "hailuo-upstream"
        );
        assert_eq!(seen[5].query.as_deref(), Some("task_id=mm-task-42"));
        assert_eq!(seen[6].query.as_deref(), Some("file_id=mm-file-777"));
        for req in seen.iter() {
            assert_eq!(
                api_key_of(&req.headers).as_deref(),
                Some(wired_a.api_key.as_str())
            );
        }
    }
    assert!(seen_b.lock().unwrap().is_empty());
}
