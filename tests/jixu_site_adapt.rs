//! 极序工作台端到端适配验收测试：
//! - `POST /v1/videos` -> `POST /v1/videos/{id}/cancel` 钉死原建单账号
//! - `POST /v1/media`（multipart）与 `POST /v1/media/import`（JSON） -> `POST /v1/audio/tasks`
//!   跨模型强钉回同账号同 API Key（且模型名正确映射、跨账号混用返回 400、不存在返回 404）
//!   -> `GET /v1/audio/tasks/{id}` -> `POST /v1/audio/tasks/{id}/cancel`
//! - `Manual` 倍率账号通过极序公开 `/api/v1/ai/model/listOpenApiModels` 自动同步按次/按秒价格，
//!   且 `account_ids_with_upstream_prices()` 正确纳入该账号用于后台周期复刷。

mod common;

use std::sync::{Arc, Mutex};

use akhub::config::Revision;
use akhub::discovery;
use akhub::domain::{Multiplier, Protocol};
use akhub::multiplier::probe::PriceBillingMode;
use akhub::storage::store::AccountModelRow;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use common::{TargetSpec, client, spawn_akhub, wire_target};
use serde_json::{Value, json};

#[derive(Debug, Clone)]
struct SeenReq {
    method: String,
    path: String,
    auth: Option<String>,
    body: Vec<u8>,
}

type Responder = Arc<dyn Fn(&SeenReq) -> Response + Send + Sync>;

#[derive(Clone)]
struct MockUpstream {
    seen: Arc<Mutex<Vec<SeenReq>>>,
    responder: Responder,
}

impl MockUpstream {
    async fn spawn(
        responder: impl Fn(&SeenReq) -> Response + Send + Sync + 'static,
    ) -> (String, Arc<Mutex<Vec<SeenReq>>>) {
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
            let auth = headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let rec = SeenReq {
                method: method.to_string(),
                path: uri.path().to_string(),
                auth,
                body: body.to_vec(),
            };
            let resp = (upstream.responder)(&rec);
            upstream.seen.lock().unwrap().push(rec);
            resp
        }

        let app = Router::new().fallback(handler).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), seen)
    }
}

#[tokio::test]
async fn videos_cancel_pins_back_to_original_account() {
    let (url_a, seen_a) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/videos") => (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_jixu_1", "object": "video", "status": "queued"})),
            )
                .into_response(),
            ("POST", "/v1/videos/vid_jixu_1/cancel") => (
                StatusCode::OK,
                axum::Json(json!({"id": "vid_jixu_1", "status": "cancelled"})),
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
            "jixu-a",
            &url_a,
            Protocol::OpenAiChat,
            "muse-video-2.0",
            "alpheratz-muse-video-2.0",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "jixu-b",
            &url_b,
            Protocol::OpenAiChat,
            "muse-video-2.0",
            "alpheratz-muse-video-2.0",
            10,
        ),
    )
    .await;

    let created = client()
        .post(format!("{}/v1/videos", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"model": "muse-video-2.0", "prompt": "a cat running"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);

    let cancelled = client()
        .post(format!("{}/v1/videos/vid_jixu_1/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(cancelled.status(), StatusCode::OK);
    let body: Value = cancelled.json().await.unwrap();
    assert_eq!(body["status"], "cancelled");

    assert!(
        seen_a
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.method == "POST" && r.path == "/v1/videos/vid_jixu_1/cancel")
    );
    assert!(seen_b.lock().unwrap().is_empty());
}

#[tokio::test]
async fn media_upload_and_import_pin_audio_task_to_same_account_and_key() {
    let (url_a, seen_a) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/media") => (
                StatusCode::OK,
                axum::Json(json!({"id": "med_up_a", "durationMs": 4200})),
            )
                .into_response(),
            ("POST", "/v1/media/import") => (
                StatusCode::OK,
                axum::Json(json!({"mediaId": "med_imp_a", "durationMs": 5500})),
            )
                .into_response(),
            ("POST", "/v1/audio/tasks") => {
                let v: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(v["model"], "echo-seed-audio-1.5");
                (
                    StatusCode::OK,
                    axum::Json(json!({"id": "aud_task_1", "status": "queued"})),
                )
                    .into_response()
            }
            ("GET", "/v1/audio/tasks/aud_task_1") => (
                StatusCode::OK,
                axum::Json(json!({"id": "aud_task_1", "status": "completed"})),
            )
                .into_response(),
            ("POST", "/v1/audio/tasks/aud_task_1/cancel") => (
                StatusCode::OK,
                axum::Json(json!({"id": "aud_task_1", "status": "cancelled"})),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let (url_b, seen_b) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/media/import") => (
                StatusCode::OK,
                axum::Json(json!({"id": "med_imp_b", "durationMs": 3000})),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    let account_a = wire_target(
        &hub,
        TargetSpec::new(
            "audio-acct-a",
            &url_a,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            100,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "audio-acct-b",
            &url_b,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            50,
        ),
    )
    .await;

    // 1. multipart POST /v1/media -> 落到高优先级账号 A（手拼 multipart 避免依赖 reqwest multipart feature）
    let boundary = "jixu-boundary";
    let multipart_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"clip.mp4\"\r\nContent-Type: video/mp4\r\n\r\nfake-mp4\r\n--{boundary}--\r\n"
    );
    let up_resp = client()
        .post(format!("{}/v1/media", hub.base_url))
        .bearer_auth(&hub.key)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(multipart_body)
        .send()
        .await
        .unwrap();
    assert_eq!(up_resp.status(), StatusCode::OK);
    let up_json: Value = up_resp.json().await.unwrap();
    assert_eq!(up_json["id"], "med_up_a");

    // 2. JSON POST /v1/media/import -> 同样落到高优先级账号 A
    let imp_resp = client()
        .post(format!("{}/v1/media/import", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({"url": "https://example.com/a.mp4"}))
        .send()
        .await
        .unwrap();
    assert_eq!(imp_resp.status(), StatusCode::OK);
    let imp_json: Value = imp_resp.json().await.unwrap();
    assert_eq!(imp_json["mediaId"], "med_imp_a");

    // 上传与导入按账号路由。借用模型进行准入不能生成一次模型费用或测速样本。
    hub.state.recorder.flush().await;
    let records = hub.state.store.list_request_records(4, 0).await.unwrap();
    assert_eq!(records.len(), 2);
    for r in records {
        assert_eq!(r.account_id.as_deref(), Some(account_a.account_id.as_str()));
        assert_eq!(r.attempts, 1);
        assert_eq!(r.attempts_detail.len(), 1);
        assert!(r.logical_model.is_none());
        assert!(r.upstream_model.is_none());
        assert!(r.attempts_detail[0].upstream_model.is_none());
        assert!(r.effective_multiplier.is_none());
        assert!(r.effective_call_price.is_none());
    }
    assert!(
        hub.state
            .runtime
            .perf
            .stats_map(&account_a.target_id)
            .is_empty()
    );

    // 模拟无模型上传时落到了同账号的另一模型 target_id，验证 audio/tasks 按请求 model 精准解析到 echo-seed-audio-1.5。
    if let Some(mut row) = hub
        .state
        .store
        .lookup_upstream_resource(
            &hub.group_id,
            "media_asset",
            "med_imp_a",
            akhub::storage::now_unix(),
        )
        .await
        .unwrap()
    {
        row.target_id = "other-model-target".into();
        hub.state
            .store
            .upsert_upstream_resource(&row)
            .await
            .unwrap();
    }

    // 3. POST /v1/audio/tasks 引用两个账号 A 的 mediaId（以及公网 URL 应忽略强钉检查）
    let task_resp = client()
        .post(format!("{}/v1/audio/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "seed-audio-1.5",
            "mode": "video_dubbing",
            "inputs": {
                "videos": ["med_up_a", {"mediaId": "med_imp_a"}],
                "audios": ["https://example.com/bgm.mp3"]
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(task_resp.status(), StatusCode::OK);
    let task_json: Value = task_resp.json().await.unwrap();
    assert_eq!(task_json["id"], "aud_task_1");

    // 4. GET /v1/audio/tasks/{id} 与 POST /v1/audio/tasks/{id}/cancel 强钉账号 A
    let get_resp = client()
        .get(format!("{}/v1/audio/tasks/aud_task_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);

    let cancel_resp = client()
        .post(format!("{}/v1/audio/tasks/aud_task_1/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_resp.status(), StatusCode::OK);
    assert_eq!(
        cancel_resp.json::<Value>().await.unwrap()["status"],
        "cancelled"
    );

    let a_reqs = seen_a.lock().unwrap().clone();
    assert!(a_reqs.iter().any(
        |r| r.path == "/v1/audio/tasks" && r.auth.as_deref() == Some("Bearer key-audio-acct-a")
    ));
    assert!(
        a_reqs
            .iter()
            .any(|r| r.method == "GET" && r.path == "/v1/audio/tasks/aud_task_1")
    );
    assert!(
        a_reqs
            .iter()
            .any(|r| r.method == "POST" && r.path == "/v1/audio/tasks/aud_task_1/cancel")
    );
    assert!(seen_b.lock().unwrap().is_empty());

    // 5. 引用不存在的 mediaId -> 404
    let missing_resp = client()
        .post(format!("{}/v1/audio/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "seed-audio-1.5",
            "mode": "video_dubbing",
            "inputs": { "videos": ["med_missing"] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

    // 6. 写入一条属于账号 B 的 media_asset 并与账号 A 的 media_asset 混用 -> 400
    let acct_b_id = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.name == "audio-acct-b")
        .unwrap()
        .id;
    let now = akhub::storage::now_unix();
    hub.state
        .store
        .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
            group_id: hub.group_id.clone(),
            kind: "media_asset".into(),
            resource_id: "med_imp_b".into(),
            account_id: acct_b_id,
            target_id: String::new(),
            key_digest: "digest-b".into(),
            logical_model: String::new(),
            upstream_model: String::new(),
            protocol: "openai_chat".into(),
            endpoint: "media_import".into(),
            meta_json: None,
            created_at: now,
            expires_at: now + 3600,
        })
        .await
        .unwrap();
    let mismatch_resp = client()
        .post(format!("{}/v1/audio/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "model": "seed-audio-1.5",
            "mode": "video_dubbing",
            "inputs": { "videos": ["med_up_a", "med_imp_b"] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mismatch_resp.status(), StatusCode::BAD_REQUEST);
    let _ = url_b;
}

#[tokio::test]
async fn manual_account_syncs_jixu_openapi_pricing_and_registers_for_refresh() {
    let (url, _seen) = MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/v1/models") => (
            StatusCode::OK,
            axum::Json(json!({
                "object": "list",
                "data": [
                    { "id": "cygnus-happywan-720p" },
                    { "id": "antares-happywan" }
                ]
            })),
        )
            .into_response(),
        ("GET", "/api/v1/ai/model/listOpenApiModels") => (
            StatusCode::OK,
            axum::Json(json!({
                "code": 0,
                "msg": "success",
                "data": {
                    "object": "list",
                    "data": [
                        {
                            "id": "cygnus-happywan-720p",
                            "pricing": {
                                "creditCost": 0,
                                "creditUnit": "generation",
                                "video": {
                                    "billingUnit": "generation",
                                    "modePrices": { "text-to-video": { "720p": 182 } }
                                }
                            }
                        },
                        {
                            "id": "antares-happywan",
                            "pricing": {
                                "creditCost": 0,
                                "creditUnit": "second",
                                "video": {
                                    "billingUnit": "second",
                                    "modePrices": {
                                        "text-to-video": { "480p": 30, "720p": 54, "1080p": 104 }
                                    }
                                }
                            }
                        }
                    ]
                }
            })),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "jixu-manual",
            &url,
            Protocol::OpenAiChat,
            "cygnus-happywan-720p",
            "cygnus-happywan-720p",
            100,
        ),
    )
    .await;
    let account = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == wired.account_id)
        .unwrap();

    // 预置两个目录行
    let now = akhub::storage::now_unix();
    for model_name in ["cygnus-happywan-720p", "antares-happywan"] {
        hub.state
            .store
            .upsert_account_model(
                &account.id,
                &AccountModelRow {
                    upstream_model: model_name.into(),
                    public_name: model_name.into(),
                    selected: true,
                    excluded: false,
                    missing: false,
                    upstream_call_price: None,
                    manual_call_price: None,
                    manual_token_prices: Default::default(),
                    media_capabilities: None,
                    upstream_price: Default::default(),
                    discovered_at: now,
                },
            )
            .await
            .unwrap();
    }

    let report = discovery::refresh_call_prices(&hub.state, &account, Revision::Background)
        .await
        .unwrap();
    assert_eq!(report.source, "jixu_openapi_models");
    assert_eq!(report.priced_models, 2);
    assert_eq!(report.updated_models, 2);

    let rows = hub
        .state
        .store
        .list_account_models(&account.id)
        .await
        .unwrap();
    let cygnus = rows
        .iter()
        .find(|r| r.upstream_model == "cygnus-happywan-720p")
        .unwrap();
    assert_eq!(
        cygnus.upstream_call_price,
        Some(Multiplier::parse("1.82").unwrap())
    );
    assert_eq!(
        cygnus.upstream_price.billing_mode,
        PriceBillingMode::PerRequest
    );

    let antares = rows
        .iter()
        .find(|r| r.upstream_model == "antares-happywan")
        .unwrap();
    assert_eq!(antares.upstream_call_price, None);
    assert_eq!(antares.upstream_price.billing_mode, PriceBillingMode::Video);
    assert_eq!(
        antares.upstream_price.video_per_sec,
        Some(Multiplier::parse("0.54").unwrap())
    );
    assert_eq!(
        antares.upstream_price.video_price_tiers.get("1080p"),
        Some(&Multiplier::parse("1.04").unwrap())
    );

    let priced_ids = hub
        .state
        .store
        .account_ids_with_upstream_prices()
        .await
        .unwrap();
    assert!(priced_ids.contains(&account.id));
}

#[tokio::test]
async fn ark_backed_videos_cancel_checks_queued_state_preserves_mapping_and_normalizes_empty_object()
 {
    let (url, seen) = MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/api/v3/contents/generations/tasks/ark_done") => (
            StatusCode::OK,
            axum::Json(json!({"id": "ark_done", "status": "succeeded"})),
        )
            .into_response(),
        ("GET", "/api/v3/contents/generations/tasks/ark_queued") => (
            StatusCode::OK,
            axum::Json(json!({"id": "ark_queued", "status": "queued"})),
        )
            .into_response(),
        ("DELETE", "/api/v3/contents/generations/tasks/ark_queued") => {
            (StatusCode::OK, axum::Json(json!({}))).into_response()
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let hub = spawn_akhub().await;
    let wired = wire_target(
        &hub,
        TargetSpec::new(
            "ark-acct",
            &url,
            Protocol::OpenAiChat,
            "ark-video",
            "ark-video-upstream",
            100,
        ),
    )
    .await;
    let now = akhub::storage::now_unix();
    let meta = serde_json::to_string(&json!({
        "upstream_adapter": "openai_videos_to_ark"
    }))
    .unwrap();
    for rid in ["ark_done", "ark_queued"] {
        hub.state
            .store
            .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
                group_id: hub.group_id.clone(),
                kind: "video".into(),
                resource_id: rid.into(),
                account_id: wired.account_id.clone(),
                target_id: wired.target_id.clone(),
                key_digest: String::new(),
                logical_model: "ark-video".into(),
                upstream_model: "ark-video-upstream".into(),
                protocol: "openai_chat".into(),
                endpoint: "videos_create".into(),
                meta_json: Some(meta.clone()),
                created_at: now,
                expires_at: now + 3600,
            })
            .await
            .unwrap();
    }

    // 1. 已完成（succeeded）任务取消必须被拦截为 409，绝不向 Ark 发 DELETE，且保留定位。
    let done_cancel = client()
        .post(format!("{}/v1/videos/ark_done/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(done_cancel.status(), StatusCode::CONFLICT);
    assert!(
        !seen
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.method == "DELETE" && r.path.contains("ark_done"))
    );
    assert!(
        hub.state
            .store
            .lookup_upstream_resource(&hub.group_id, "video", "ark_done", now)
            .await
            .unwrap()
            .is_some()
    );

    // 2. 排队中（queued）任务取消：Ark 返回 {} 仍要规范化为 video/cancelled，且保留本地定位供后续 GET。
    let queued_cancel = client()
        .post(format!("{}/v1/videos/ark_queued/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(queued_cancel.status(), StatusCode::OK);
    let body: Value = queued_cancel.json().await.unwrap();
    assert_eq!(body["id"], "ark_queued");
    assert_eq!(body["object"], "video");
    assert_eq!(body["status"], "cancelled");
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .any(|r| r.method == "DELETE"
                && r.path == "/api/v3/contents/generations/tasks/ark_queued")
    );
    assert!(
        hub.state
            .store
            .lookup_upstream_resource(&hub.group_id, "video", "ark_queued", now)
            .await
            .unwrap()
            .is_some(),
        "Ark 取消成功后应保留本地定位，保证后续 GET /v1/videos/{{id}} 可查"
    );
}

#[tokio::test]
async fn v1_tasks_pins_media_including_images_and_forwards_cancel_body() {
    let (url_a, seen_a) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/v1/media") => (
                StatusCode::OK,
                axum::Json(json!({"id": "med_aud_a", "durationMs": 3200})),
            )
                .into_response(),
            ("POST", "/v1/media/import") => (
                StatusCode::OK,
                axum::Json(json!({"id": "med_img_a", "type": "image"})),
            )
                .into_response(),
            ("POST", "/v1/tasks") => {
                let v: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(v["model"], "echo-seed-audio-1.5");
                (
                    StatusCode::OK,
                    axum::Json(json!({"id": "jixu_task_1", "status": "queued"})),
                )
                    .into_response()
            }
            ("GET", "/v1/tasks/jixu_task_1") => (
                StatusCode::OK,
                axum::Json(json!({"id": "jixu_task_1", "status": "success"})),
            )
                .into_response(),
            ("POST", "/v1/tasks/jixu_task_1/cancel") => (
                StatusCode::OK,
                axum::Json(json!({"id": "jixu_task_1", "status": "cancelled"})),
            )
                .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        })
        .await;

    let (url_b, seen_b) =
        MockUpstream::spawn(|req| match (req.method.as_str(), req.path.as_str()) {
            ("GET", "/v1/audio/tasks/jixu_task_1") => (
                StatusCode::OK,
                axum::Json(json!({"id": "jixu_task_1", "source": "audio_tasks_b"})),
            )
                .into_response(),
            _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        })
        .await;

    let hub = spawn_akhub().await;
    // 刻意让媒体归属账号 A 优先级低于 B（10 vs 100），确保成功路径真正覆盖 resource_pin。
    wire_target(
        &hub,
        TargetSpec::new(
            "tasks-acct-a",
            &url_a,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            10,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "tasks-acct-b",
            &url_b,
            Protocol::OpenAiChat,
            "seed-audio-1.5",
            "echo-seed-audio-1.5",
            100,
        ),
    )
    .await;

    let acct_a_id = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.name == "tasks-acct-a")
        .unwrap()
        .id;
    let acct_b_id = hub
        .state
        .store
        .list_accounts()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.name == "tasks-acct-b")
        .unwrap()
        .id;

    // 预置属于低优先级账号 A 的音频与图片 media_asset（以及属于高优先级账号 B 的同 ID audio_task）。
    let now = akhub::storage::now_unix();
    for (rid, ep) in [("med_aud_a", "media_upload"), ("med_img_a", "media_import")] {
        hub.state
            .store
            .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
                group_id: hub.group_id.clone(),
                kind: "media_asset".into(),
                resource_id: rid.into(),
                account_id: acct_a_id.clone(),
                target_id: String::new(),
                key_digest: String::new(),
                logical_model: String::new(),
                upstream_model: String::new(),
                protocol: "openai_chat".into(),
                endpoint: ep.into(),
                meta_json: None,
                created_at: now,
                expires_at: now + 3600,
            })
            .await
            .unwrap();
    }
    hub.state
        .store
        .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
            group_id: hub.group_id.clone(),
            kind: "audio_task".into(),
            resource_id: "jixu_task_1".into(),
            account_id: acct_b_id.clone(),
            target_id: String::new(),
            key_digest: String::new(),
            logical_model: "seed-audio-1.5".into(),
            upstream_model: "echo-seed-audio-1.5".into(),
            protocol: "openai_chat".into(),
            endpoint: "audio_tasks_create".into(),
            meta_json: None,
            created_at: now,
            expires_at: now + 3600,
        })
        .await
        .unwrap();

    // 携带 data: 内联图片 URI，应被忽略而不触发 media_asset 404；真实 mediaId 应强钉到低优先级账号 A。
    let create_resp = client()
        .post(format!("{}/v1/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "audio_generation",
            "prompt": "hello world",
            "inputs": {
                "audios": [{"mediaId": "med_aud_a"}],
                "images": [{"mediaId": "med_img_a"}, "data:image/png;base64,iVBORw0KGgo="]
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::OK);
    assert_eq!(
        create_resp.json::<Value>().await.unwrap()["id"],
        "jixu_task_1"
    );

    // 验证 /v1/tasks/jixu_task_1 查到账号 A，且未覆盖 /v1/audio/tasks/jixu_task_1（仍指向账号 B）。
    let get_resp = client()
        .get(format!("{}/v1/tasks/jixu_task_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(get_resp.json::<Value>().await.unwrap()["status"], "success");

    let audio_get_resp = client()
        .get(format!("{}/v1/audio/tasks/jixu_task_1", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(audio_get_resp.status(), StatusCode::OK);
    assert_eq!(
        audio_get_resp.json::<Value>().await.unwrap()["source"],
        "audio_tasks_b"
    );

    // 取消透传测试：空体、{}、以及含非空字段的 JSON 体均应原样透传到账号 A。
    let cancel_empty = client()
        .post(format!("{}/v1/tasks/jixu_task_1/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_empty.status(), StatusCode::OK);

    let cancel_empty_obj = client()
        .post(format!("{}/v1/tasks/jixu_task_1/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_empty_obj.status(), StatusCode::OK);
    assert_eq!(
        cancel_empty_obj.json::<Value>().await.unwrap()["status"],
        "cancelled"
    );

    let cancel_reason_body = br#"{"reason":"user_cancelled"}"#;
    let cancel_reason = client()
        .post(format!("{}/v1/tasks/jixu_task_1/cancel", hub.base_url))
        .bearer_auth(&hub.key)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(cancel_reason_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_reason.status(), StatusCode::OK);

    let a_reqs = seen_a.lock().unwrap().clone();
    assert!(
        a_reqs
            .iter()
            .any(|r| r.method == "POST" && r.path == "/v1/tasks")
    );
    assert!(
        a_reqs
            .iter()
            .any(|r| r.method == "GET" && r.path == "/v1/tasks/jixu_task_1")
    );
    let cancel_bodies: Vec<&[u8]> = a_reqs
        .iter()
        .filter(|r| r.method == "POST" && r.path == "/v1/tasks/jixu_task_1/cancel")
        .map(|r| r.body.as_slice())
        .collect();
    assert_eq!(
        cancel_bodies,
        vec![
            b"".as_slice(),
            b"{}".as_slice(),
            cancel_reason_body.as_slice(),
        ]
    );
    // 账号 B 不应收到任何 /v1/tasks 请求（仅收到独立的 /v1/audio/tasks 查询）。
    let b_reqs = seen_b.lock().unwrap().clone();
    assert!(
        b_reqs
            .iter()
            .all(|r| r.path == "/v1/audio/tasks/jixu_task_1")
    );

    // 跨账号混用 images mediaId -> 400
    hub.state
        .store
        .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
            group_id: hub.group_id.clone(),
            kind: "media_asset".into(),
            resource_id: "med_img_b".into(),
            account_id: acct_b_id,
            target_id: String::new(),
            key_digest: "digest-b".into(),
            logical_model: String::new(),
            upstream_model: String::new(),
            protocol: "openai_chat".into(),
            endpoint: "media_import".into(),
            meta_json: None,
            created_at: now,
            expires_at: now + 3600,
        })
        .await
        .unwrap();
    let mismatch_resp = client()
        .post(format!("{}/v1/tasks", hub.base_url))
        .bearer_auth(&hub.key)
        .json(&json!({
            "type": "audio",
            "model": "seed-audio-1.5",
            "mode": "audio_generation",
            "prompt": "hello",
            "inputs": {
                "audios": [{"mediaId": "med_aud_a"}],
                "images": [{"mediaId": "med_img_b"}]
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mismatch_resp.status(), StatusCode::BAD_REQUEST);
    let _ = url_b;
}
