//! 无法归因的 400（`opaque_rejection`）跨站优先切换与重试上限验收测试。
//!
//! 覆盖：
//! 1. 同层存在同站兄弟账号与异源账号时，命中无法归因的 400 后优先跨站切换；
//! 2. 异源站点同样拒收时，仍可回退到同站兄弟账号兜底；
//! 3. 主层 3 个账号全部返回无法归因的 400 时，重试预算足以越过主层进入备用层；
//! 4. 超过 `MAX_OPAQUE_REJECTION_RETRIES`（4 次额外切换，共 5 次尝试）时有界止损
//!    返回 400，且请求记录与尝试明细完整落盘。

mod common;

use akhub::domain::Protocol;
use common::{Behavior, FakeUpstream, TargetSpec, spawn_akhub, wire_target};
use serde_json::{Value, json};

const RESPONSES: Protocol = Protocol::OpenAiResponses;
const MODEL: &str = "gpt-5.4";

fn opaque_400() -> Behavior {
    Behavior::Json(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "code": "unsupported_parameter",
                "message": "The request could not be processed. Please check the request parameters."
            }
        }),
    )
}

async fn send_responses(
    akhub: &common::Akhub,
    session_id: Option<&str>,
    prompt: &str,
) -> reqwest::Response {
    let mut req = common::client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .header("authorization", format!("Bearer {}", akhub.key))
        .json(&json!({
            "model": MODEL,
            "input": prompt,
        }));
    if let Some(sid) = session_id {
        req = req.header("x-session-id", sid);
    }
    req.send().await.unwrap()
}

#[tokio::test]
async fn opaque_rejection_prefers_different_upstream_host_before_same_host_sibling() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    // 先仅挂载 site-a-1，用一次成功请求把会话粘性绑定到它身上，保证后续
    // 请求确定性地先打到 site-a-1。
    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    let warmup = send_responses(&akhub, Some("sess-cross-host"), "warmup").await;
    assert_eq!(warmup.status(), 200);
    assert_eq!(site_a.requests(), 1);

    // 接着挂上同站兄弟号 site-a-2（复用 site_a 同一 host:port）以及异源站 site-b。
    wire_target(
        &akhub,
        TargetSpec::new("site-a-2", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    // site-a 开始返回无法归因的 400，site-b 正常返回 200。
    site_a.fallback(opaque_400());
    site_b.fallback(Behavior::Ok);

    let resp = send_responses(&akhub, Some("sess-cross-host"), "trigger-400").await;
    assert_eq!(resp.status(), 200, "跨站切换到 site-b 后应当成功返回 200");
    assert_eq!(
        site_a.requests(),
        2,
        "site-a-1 被拒后应优先跨站切到 site-b，不得先白打同站兄弟号 site-a-2（1 次预热 + 1 次 400）"
    );
    assert_eq!(site_b.requests(), 1, "异源站 site-b 应直接接管成功");
}

#[tokio::test]
async fn opaque_rejection_falls_back_to_same_host_sibling_when_other_hosts_fail() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    // 预热把会话粘性固定到 site-a-1。
    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    let warmup = send_responses(&akhub, Some("sess-fallback-sibling"), "warmup").await;
    assert_eq!(warmup.status(), 200);

    // 挂载同站兄弟号 site-a-2 与异源站 site-b。
    wire_target(
        &akhub,
        TargetSpec::new("site-a-2", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    // 本轮：site-a 第 1 次（site-a-1）回 400 -> 跨站试 site-b 也回 400 ->
    // 异源耗尽后回退到 site-a-2（site-a 第 2 次）返回 200。
    site_a.script([opaque_400(), Behavior::Ok]);
    site_b.fallback(opaque_400());

    let resp = send_responses(&akhub, Some("sess-fallback-sibling"), "try-all").await;
    assert_eq!(
        resp.status(),
        200,
        "异源站失败后仍应回退尝试同站兄弟账号并成功返回 200"
    );
    assert_eq!(site_b.requests(), 1, "必须先跨站尝试 site-b");
    assert_eq!(
        site_a.requests(),
        3,
        "site-a 应依次经历 1 次预热 + 1 次 site-a-1 400 + 1 次 site-a-2 回退成功"
    );
}

#[tokio::test]
async fn opaque_rejection_retries_past_three_normal_targets_to_reach_backup() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;
    let backup = FakeUpstream::spawn().await;

    site_a.fallback(opaque_400());
    site_b.fallback(opaque_400());
    backup.fallback(Behavior::Ok);

    // 主层 3 个账号（其中 2 个同站、1 个异站）全返回无法归因的 400；
    // 备用层 1 个账号可正常响应 200。
    wire_target(
        &akhub,
        TargetSpec::new("normal-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("normal-a-2", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("normal-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("backup-c-1", &backup.base_url, RESPONSES, MODEL, MODEL, 100).backup(),
    )
    .await;

    let resp = send_responses(&akhub, None, "reach-backup").await;
    assert_eq!(
        resp.status(),
        200,
        "放宽重试预算后应能越过 3 个主层 400 并切到备用层成功返回 200"
    );
    assert_eq!(site_a.requests(), 2);
    assert_eq!(site_b.requests(), 1);
    assert_eq!(backup.requests(), 1, "备用层账号必须被调用并兜底成功");

    akhub.state.recorder.flush().await;
    let record = &akhub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.http_status, 200);
    assert_eq!(record.attempts, 4);
}

#[tokio::test]
async fn opaque_rejection_stops_at_retry_limit_and_persists_record() {
    let akhub = spawn_akhub().await;
    let mut upstreams = Vec::new();
    for i in 0..6 {
        let up = FakeUpstream::spawn().await;
        up.fallback(opaque_400());
        wire_target(
            &akhub,
            TargetSpec::new(
                &format!("site-{i}"),
                &up.base_url,
                RESPONSES,
                MODEL,
                MODEL,
                100,
            ),
        )
        .await;
        upstreams.push(up);
    }

    let resp = send_responses(&akhub, None, "exhaust-limit").await;
    assert_eq!(resp.status(), 400);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["error"]["message"].as_str(),
        Some("The request could not be processed. Please check the request parameters.")
    );

    let total_hits: usize = upstreams.iter().map(FakeUpstream::requests).sum();
    assert_eq!(
        total_hits, 5,
        "首次 + MAX_OPAQUE_REJECTION_RETRIES(4) 最多尝试 5 个目标，第 6 个不应被调用"
    );

    akhub.state.recorder.flush().await;
    let records = akhub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(
        records.len(),
        1,
        "达到重试上限返回 400 时同样必须落盘请求记录"
    );
    assert_eq!(records[0].http_status, 400);
    assert_eq!(records[0].upstream_status, Some(400));
    assert_eq!(records[0].attempts, 5);
}

fn payload_too_large_413() -> Behavior {
    Behavior::Json(
        413,
        json!({
            "error": {
                "type": "invalid_request_error",
                "code": "request_too_large",
                "message": "Request entity too large"
            }
        }),
    )
}

fn audio_unsupported_400() -> Behavior {
    Behavior::Json(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "message": "Audio input is not supported by this model."
            }
        }),
    )
}

async fn send_responses_stream(
    akhub: &common::Akhub,
    session_id: Option<&str>,
    prompt: &str,
) -> reqwest::Response {
    let mut req = common::client()
        .post(format!("{}/v1/responses", akhub.base_url))
        .header("authorization", format!("Bearer {}", akhub.key))
        .json(&json!({
            "model": MODEL,
            "stream": true,
            "input": prompt,
        }));
    if let Some(sid) = session_id {
        req = req.header("x-session-id", sid);
    }
    req.send().await.unwrap()
}

#[tokio::test]
async fn upstream_413_fails_over_to_other_host_without_penalizing_health() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    let site_a_1 = wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    let warmup = send_responses(&akhub, Some("sess-413-failover"), "warmup").await;
    assert_eq!(warmup.status(), 200);
    assert_eq!(site_a.requests(), 1);

    wire_target(
        &akhub,
        TargetSpec::new("site-a-2", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    // site-a 对大请求返回 413，site-b 正常返回 200。
    site_a.fallback(payload_too_large_413());
    site_b.fallback(Behavior::Ok);

    let resp = send_responses(&akhub, Some("sess-413-failover"), "large-payload").await;
    assert_eq!(resp.status(), 200, "413 后应跨站切到 site-b 并成功返回 200");
    assert_eq!(
        site_a.requests(),
        2,
        "site-a-1 返回 413 后应优先跨站切到 site-b，不先打同站兄弟号（1 次预热 + 1 次 413）"
    );
    assert_eq!(site_b.requests(), 1);

    // 确认 site-a-1 健康状态保持 Neutral（未进入冷却/故障）。
    let target_state = akhub.state.runtime.health.target(&site_a_1.target_id);
    let account_state = akhub.state.runtime.health.account(&site_a_1.account_id);
    let diag = target_state.diagnostics();
    assert_eq!(
        diag.consecutive_failures, 0,
        "413 不应计入账号故障：{diag:?}"
    );
    assert_eq!(
        target_state.status(&account_state, None),
        akhub::health::TargetStatus::Active
    );
}

#[tokio::test]
async fn all_upstreams_413_returns_413_request_too_large() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;
    site_a.fallback(payload_too_large_413());
    site_b.fallback(payload_too_large_413());

    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    let resp = send_responses(&akhub, None, "too-large-everywhere").await;
    assert_eq!(resp.status(), 413);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"].as_str(), Some("request_too_large"));
    assert_eq!(site_a.requests(), 1);
    assert_eq!(site_b.requests(), 1);

    akhub.state.recorder.flush().await;
    let record = &akhub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.http_status, 413);
    assert_eq!(record.upstream_status, Some(413));
    assert_eq!(record.error_code.as_deref(), Some("request_too_large"));
    assert_eq!(record.attempts, 2);
}

#[tokio::test]
async fn audio_unsupported_400_fails_over_to_other_host() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    let warmup = send_responses(&akhub, Some("sess-audio-400"), "warmup").await;
    assert_eq!(warmup.status(), 200);

    wire_target(
        &akhub,
        TargetSpec::new("site-a-2", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    site_a.fallback(audio_unsupported_400());
    site_b.fallback(Behavior::Ok);

    let resp = send_responses(&akhub, Some("sess-audio-400"), "audio-prompt").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(site_a.requests(), 2);
    assert_eq!(site_b.requests(), 1);
}

#[tokio::test]
async fn large_responses_sse_audio_unsupported_fails_over_to_other_host() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    let warmup = send_responses(&akhub, Some("sess-audio-sse"), "warmup").await;
    assert_eq!(warmup.status(), 200);

    wire_target(
        &akhub,
        TargetSpec::new("site-a-2", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    let instructions = "x".repeat(48 * 1024);
    let created = format!(
        "event: response.created\ndata: {{\"type\":\"response.created\",\"response\":{{\"id\":\"resp_a\",\"status\":\"in_progress\",\"instructions\":\"{instructions}\"}}}}\n\n"
    );
    let in_progress = format!(
        "event: response.in_progress\ndata: {{\"type\":\"response.in_progress\",\"response\":{{\"id\":\"resp_a\",\"status\":\"in_progress\",\"instructions\":\"{instructions}\"}}}}\n\n"
    );
    let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_a\",\"status\":\"failed\",\"error\":{\"message\":\"Audio input is not supported by this model.\"}}}\n\n".to_string();
    assert!(created.len() + in_progress.len() > 64 * 1024);

    site_a.fallback(Behavior::RawSse(vec![created, in_progress, failed]));
    site_b.fallback(Behavior::Ok);

    let resp = send_responses_stream(&akhub, Some("sess-audio-sse"), "audio-sse").await;
    assert_eq!(
        resp.status(),
        200,
        "超过 64 KiB 首包前缀的 SSE response.failed 仍应嗅探到错误并跨站切到 site-b"
    );
    let body = resp.text().await.unwrap();
    assert!(
        !body.contains("Audio input is not supported by this model."),
        "成功切到 site-b 后不得把 site-a 的流内报错透给客户端：{body}"
    );
    assert_eq!(site_a.requests(), 2);
    assert_eq!(site_b.requests(), 1);
}

#[tokio::test]
async fn sse_cyber_policy_with_audio_text_preserves_cyber_policy_code() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_a\",\"status\":\"failed\",\"error\":{\"code\":\"cyber_policy\",\"message\":\"Audio input is not supported by this model.\"}}}\n\n".to_string();
    site_a.fallback(Behavior::RawSse(vec![failed]));

    let resp = send_responses_stream(&akhub, None, "cyber-audio").await;
    assert_eq!(resp.status(), 422);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["error"]["code"].as_str(),
        Some("cyber_policy"),
        "结构化 cyber_policy 不得被音频拒收文案覆盖为 unsupported_parameter：{body}"
    );
}

#[tokio::test]
async fn sse_quota_exhausted_with_audio_text_isolates_credential_and_fails_over() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    let site_a_1 = wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;

    let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_a\",\"status\":\"failed\",\"error\":{\"code\":\"insufficient_quota\",\"message\":\"Audio input is not supported by this model.\"}}}\n\n".to_string();
    site_a.fallback(Behavior::RawSse(vec![failed]));
    site_b.fallback(Behavior::Ok);

    let resp = send_responses_stream(&akhub, None, "quota-audio").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(site_a.requests(), 1);
    assert_eq!(site_b.requests(), 1);

    let key_id =
        akhub::credential::credential_id(&site_a_1.account_id, &site_a_1.credential_digest);
    assert_eq!(
        akhub.state.runtime.health.key(&key_id).status(),
        akhub::health::TargetStatus::QuotaExhausted,
        "同时带 insufficient_quota 的 SSE 错误必须隔离凭据进入冷却"
    );
}

#[tokio::test]
async fn cross_protocol_chat_to_responses_sse_audio_unsupported_fails_over_neutrally() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    let site_a_1 = wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100).pinned(),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 50).pinned(),
    )
    .await;

    let instructions = "x".repeat(48 * 1024);
    let created = format!(
        "event: response.created\ndata: {{\"type\":\"response.created\",\"response\":{{\"id\":\"resp_a\",\"status\":\"in_progress\",\"instructions\":\"{instructions}\"}}}}\n\n"
    );
    let in_progress = format!(
        "event: response.in_progress\ndata: {{\"type\":\"response.in_progress\",\"response\":{{\"id\":\"resp_a\",\"status\":\"in_progress\",\"instructions\":\"{instructions}\"}}}}\n\n"
    );
    let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_a\",\"status\":\"failed\",\"error\":{\"message\":\"Audio input is not supported by this model.\"}}}\n\n".to_string();
    assert!(created.len() + in_progress.len() > 64 * 1024);

    site_a.fallback(Behavior::RawSse(vec![created, in_progress, failed]));
    site_b.fallback(Behavior::Ok);

    let resp = common::client()
        .post(format!("{}/v1/chat/completions", akhub.base_url))
        .header("authorization", format!("Bearer {}", akhub.key))
        .json(&json!({
            "model": MODEL,
            "stream": true,
            "messages": [{"role": "user", "content": "audio-xproto"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(
        !body.contains("Audio input is not supported by this model."),
        "跨协议流式切到 site-b 后不得透出 site-a 错误：{body}"
    );
    assert_eq!(site_a.requests(), 1);
    assert_eq!(site_b.requests(), 1);
    assert_eq!(site_a.seen.lock().unwrap()[0].path, "/v1/responses");
    assert_eq!(site_b.seen.lock().unwrap()[0].path, "/v1/responses");

    let target_state = akhub.state.runtime.health.target(&site_a_1.target_id);
    let account_state = akhub.state.runtime.health.account(&site_a_1.account_id);
    assert_eq!(target_state.diagnostics().consecutive_failures, 0);
    assert_eq!(
        target_state.status(&account_state, None),
        akhub::health::TargetStatus::Active
    );
}

#[tokio::test]
async fn http_400_long_message_with_late_audio_format_exclusion_is_terminal() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    let msg = format!(
        "Audio input is not supported. {} Unsupported audio format: amr.",
        "detail text ".repeat(38)
    );
    let err = Behavior::Json(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "message": msg,
            }
        }),
    );
    site_a.fallback(err);
    site_b.fallback(Behavior::Ok);

    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;

    let resp = send_responses(&akhub, None, "bad-format-long").await;
    assert_eq!(resp.status(), 400);
    assert_eq!(
        site_a.requests() + site_b.requests(),
        1,
        "400 完整消息尾部包含客户端格式排除词时必须终止，不得跨站重发"
    );
}

#[tokio::test]
async fn sse_cyber_policy_with_quota_text_preserves_cyber_policy_and_does_not_quarantine() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    let site_a_1 = wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;

    let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_a\",\"status\":\"failed\",\"error\":{\"code\":\"cyber_policy\",\"message\":\"Insufficient quota remaining on account.\"}}}\n\n".to_string();
    site_a.fallback(Behavior::RawSse(vec![failed.clone()]));
    site_b.fallback(Behavior::RawSse(vec![failed]));

    let resp = send_responses_stream(&akhub, None, "cyber-quota").await;
    assert_eq!(resp.status(), 422);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["error"]["code"].as_str(),
        Some("cyber_policy"),
        "cyber_policy 必须优先于额度文本信号，确保下游计费识别：{body}"
    );
    let key_id =
        akhub::credential::credential_id(&site_a_1.account_id, &site_a_1.credential_digest);
    assert_ne!(
        akhub.state.runtime.health.key(&key_id).status(),
        akhub::health::TargetStatus::QuotaExhausted,
        "cyber_policy 不应被当成额度耗尽隔离凭据"
    );
}

#[tokio::test]
async fn http_400_content_filtered_and_audio_unsupported_keeps_content_filtered() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;
    let site_c = FakeUpstream::spawn().await;

    let mixed_err = Behavior::Json(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "message": "请求被内容审核拦截，当前模型不支持音频输入"
            }
        }),
    );
    site_a.fallback(mixed_err.clone());
    site_b.fallback(mixed_err.clone());
    site_c.fallback(mixed_err);

    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-c-1", &site_c.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    let resp = send_responses(&akhub, None, "mixed-filter-audio").await;
    assert_eq!(resp.status(), 422);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["error"]["code"].as_str(),
        Some("content_filtered"),
        "同时命中内容审核与音频能力拒收时必须保留 content_filtered：{body}"
    );
    assert_eq!(
        site_a.requests() + site_b.requests() + site_c.requests(),
        2,
        "content_filtered 只允许换站一次（共 2 次尝试），不得走普通能力拒收继续扩散请求体"
    );
}

#[tokio::test]
async fn all_candidates_sse_audio_unsupported_returns_400_and_records_upstream_200() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    let failed = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_a\",\"status\":\"failed\",\"error\":{\"message\":\"Audio input is not supported by this model.\"}}}\n\n".to_string();
    site_a.fallback(Behavior::RawSse(vec![failed.clone()]));
    site_b.fallback(Behavior::RawSse(vec![failed]));

    wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    let resp = send_responses_stream(&akhub, None, "audio-sse-everywhere").await;
    assert_eq!(
        resp.status(),
        400,
        "候选全部在 SSE 返回音频能力拒收时客户端仍应收到 HTTP 400"
    );
    assert_eq!(site_a.requests(), 1);
    assert_eq!(site_b.requests(), 1);

    akhub.state.recorder.flush().await;
    let record = &akhub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.http_status, 400);
    assert_eq!(
        record.upstream_status,
        Some(200),
        "请求记录必须保留真实的 HTTP 200 上游状态，不得失真为 400"
    );
    assert_eq!(record.attempts_detail.len(), 2);
    for attempt in &record.attempts_detail {
        assert_eq!(attempt.outcome, "modality_rejected");
        assert_eq!(
            attempt.upstream_status,
            Some(200),
            "尝试明细必须保留真实的 HTTP 200 上游状态：{attempt:?}"
        );
    }
}

#[tokio::test]
async fn pinned_resource_413_does_not_leak_internal_account_name() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let internal_name = "secret-internal-account-413";

    let wired = wire_target(
        &akhub,
        TargetSpec::new(
            internal_name,
            &site_a.base_url,
            Protocol::OpenAiChat,
            MODEL,
            MODEL,
            100,
        ),
    )
    .await;
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    akhub
        .state
        .store
        .upsert_upstream_resource(&akhub::storage::store::UpstreamResourceRow {
            group_id: akhub.group_id.clone(),
            kind: "file".into(),
            resource_id: "file-pin-413".into(),
            account_id: wired.account_id.clone(),
            target_id: wired.target_id.clone(),
            key_digest: wired.credential_digest.clone(),
            logical_model: MODEL.into(),
            upstream_model: MODEL.into(),
            protocol: Protocol::OpenAiChat.as_str().into(),
            endpoint: "files_create".into(),
            meta_json: None,
            created_at: now,
            expires_at: now + 3600,
        })
        .await
        .unwrap();
    site_a.fallback(payload_too_large_413());

    let resp = common::client()
        .post(format!("{}/v1/batches", akhub.base_url))
        .header("authorization", format!("Bearer {}", akhub.key))
        .json(&json!({
            "input_file_id": "file-pin-413",
            "endpoint": "/v1/chat/completions",
            "completion_window": "24h"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);
    let body = resp.text().await.unwrap();
    assert!(
        !body.contains(internal_name),
        "固定资源 413 响应不得泄露内部账号名：{body}"
    );
    assert!(
        body.contains("request_too_large"),
        "固定资源 413 响应应保留 request_too_large 错误码：{body}"
    );
}

fn transient_service_error_400() -> Behavior {
    Behavior::Json(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "message": "模型服务暂时异常，请稍后重试。 (request id: 202612280603361234567890123456789012345)"
            }
        }),
    )
}

fn transient_service_error_400_with_account(account: &str) -> Behavior {
    Behavior::Json(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "message": format!("模型服务暂时异常 [{account}]，请稍后重试。 (request id: 202612280603361234567890123456789012345)")
            }
        }),
    )
}

#[tokio::test]
async fn transient_service_error_400_switches_to_healthy_target_and_records_fault() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;

    // 预热将会话粘性绑定到 site-a，确保后续请求确定性地先命中 site-a。
    let site_a_1 = wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    let warmup = send_responses(&akhub, Some("sess-transient-400"), "warmup").await;
    assert_eq!(warmup.status(), 200);
    assert_eq!(site_a.requests(), 1);

    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    site_a.fallback(transient_service_error_400());
    site_b.fallback(Behavior::Ok);

    let resp = send_responses(&akhub, Some("sess-transient-400"), "trigger-transient-400").await;
    assert_eq!(
        resp.status(),
        200,
        "上游以 400 返回临时服务异常后应自动切换到健康渠道"
    );
    assert_eq!(site_a.requests(), 2);
    assert_eq!(site_b.requests(), 1);

    akhub.state.recorder.flush().await;
    let record = &akhub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.http_status, 200);
    assert_eq!(record.attempts_detail.len(), 2);
    assert_eq!(record.attempts_detail[0].outcome, "failed");
    assert_eq!(record.attempts_detail[0].upstream_status, Some(400));
    assert_eq!(
        record.attempts_detail[0].error_code.as_deref(),
        Some("upstream_exhausted")
    );

    let target_state = akhub.state.runtime.health.target(&site_a_1.target_id);
    let account_state = akhub.state.runtime.health.account(&site_a_1.account_id);
    let diag = target_state.diagnostics();
    assert_eq!(diag.consecutive_failures, 1);
    assert_eq!(diag.last_error_code.as_deref(), Some("upstream_exhausted"));
    assert_eq!(diag.last_upstream_status, Some(400));
    assert_eq!(
        target_state.status(&account_state, None),
        akhub::health::TargetStatus::Active
    );
}

#[tokio::test]
async fn transient_service_error_400_on_all_targets_returns_503_with_redacted_detail() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;
    let internal_a = "internal-upstream-a";
    let internal_b = "internal-upstream-b";
    let raw_request_id = "202612280603361234567890123456789012345";

    wire_target(
        &akhub,
        TargetSpec::new(internal_a, &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new(internal_b, &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    site_a.fallback(transient_service_error_400_with_account(internal_a));
    site_b.fallback(transient_service_error_400_with_account(internal_b));

    let resp = send_responses(&akhub, None, "all-transient-400").await;
    assert_eq!(
        resp.status(),
        503,
        "全部候选都以 400 返回临时服务异常时应返回 503"
    );
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("upstream_exhausted"),
        "响应应包含 upstream_exhausted 错误码：{body}"
    );
    assert!(
        body.contains("模型服务暂时异常"),
        "响应应包含脱敏后的上游故障原因：{body}"
    );
    assert!(
        !body.contains(raw_request_id),
        "响应不得泄露原始 39 位 request id：{body}"
    );
    assert!(
        !body.contains(internal_a) && !body.contains(internal_b),
        "响应不得泄露内部账号名：{body}"
    );

    akhub.state.recorder.flush().await;
    let record = &akhub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.http_status, 503);
    assert_eq!(record.upstream_status, Some(400));
    assert_eq!(record.error_code.as_deref(), Some("upstream_exhausted"));
    assert_eq!(record.attempts_detail.len(), 2);
}

#[tokio::test]
async fn http_400_content_filtered_and_transient_service_text_keeps_content_filtered() {
    let akhub = spawn_akhub().await;
    let site_a = FakeUpstream::spawn().await;
    let site_b = FakeUpstream::spawn().await;
    let site_c = FakeUpstream::spawn().await;

    let site_a_1 = wire_target(
        &akhub,
        TargetSpec::new("site-a-1", &site_a.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-1", &site_b.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-c-1", &site_c.base_url, RESPONSES, MODEL, MODEL, 100),
    )
    .await;

    let mixed = Behavior::Json(
        400,
        json!({
            "error": {
                "message": "Request was blocked by upstream content filtering; 模型服务暂时异常，请稍后重试。"
            }
        }),
    );
    site_a.fallback(mixed.clone());
    site_b.fallback(mixed.clone());
    site_c.fallback(mixed);

    let resp = send_responses(&akhub, None, "mixed-content-and-transient").await;
    assert_eq!(
        resp.status(),
        422,
        "混合内容审核与临时服务异常文案时应保留 content_filtered 的 422"
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["error"]["code"].as_str(),
        Some("content_filtered"),
        "混合文案不得被临时服务故障覆盖为 upstream_exhausted：{body}"
    );
    assert_eq!(
        site_a.requests() + site_b.requests() + site_c.requests(),
        2,
        "content_filtered 仍只允许换站一次（共 2 次尝试）"
    );
    assert_eq!(
        akhub
            .state
            .runtime
            .health
            .target(&site_a_1.target_id)
            .diagnostics()
            .consecutive_failures,
        0,
        "混合内容审核拒绝应保持中性结算，不得计为 Fault"
    );
}

async fn spawn_image_mock(
    status: u16,
    body: Value,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use axum::{Router, http::StatusCode, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let app = Router::new().route(
        "/v1/images/generations",
        post(move || {
            let hits = Arc::clone(&hits_clone);
            let body = body.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::from_u16(status).unwrap(), axum::Json(body))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, hits)
}

#[tokio::test]
async fn non_idempotent_image_create_transient_400_does_not_failover() {
    assert_no_image_replay(
        "模型服务暂时异常，请稍后重试。 (request id: 202612280603361234567890123456789012345)",
    )
    .await;
    assert_no_image_replay(&format!(
        "当前模型 {MODEL} 暂不可用，请检查模型名称或切换其他模型。"
    ))
    .await;
}

async fn assert_no_image_replay(message: &str) {
    use std::sync::atomic::Ordering;
    let akhub = spawn_akhub().await;
    let (url_a, hits_a) = spawn_image_mock(
        400,
        json!({
            "error": {
                "type": "invalid_request_error",
                "message": message
            }
        }),
    )
    .await;
    let (url_b, hits_b) = spawn_image_mock(
        200,
        json!({"created": 123, "data": [{"url": "https://images.example/test.png"}]}),
    )
    .await;

    wire_target(
        &akhub,
        TargetSpec::new(
            "site-a-img",
            &url_a,
            Protocol::OpenAiChat,
            MODEL,
            MODEL,
            100,
        ),
    )
    .await;
    wire_target(
        &akhub,
        TargetSpec::new("site-b-img", &url_b, Protocol::OpenAiChat, MODEL, MODEL, 50),
    )
    .await;

    let resp = common::client()
        .post(format!("{}/v1/images/generations", akhub.base_url))
        .header("authorization", format!("Bearer {}", akhub.key))
        .json(&json!({
            "model": MODEL,
            "prompt": "a cat"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        400,
        "无幂等键的不可重放生图创建收到临时服务异常 400 时不得自动重发"
    );
    assert_eq!(hits_a.load(Ordering::SeqCst), 1);
    assert_eq!(hits_b.load(Ordering::SeqCst), 0);
}

const UNAVAILABLE: &str = "当前模型 demo-alias 暂不可用，请检查模型名称或切换其他模型。";

async fn model_unavailable_lab() -> (common::Akhub, FakeUpstream, FakeUpstream, common::Wired) {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    let primary = wire_target(
        &hub,
        TargetSpec::new(
            "primary",
            &a.base_url,
            Protocol::OpenAiChat,
            MODEL,
            "demo-alias",
            90,
        ),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new(
            "alternate",
            &b.base_url,
            Protocol::OpenAiChat,
            MODEL,
            "demo-alias",
            50,
        ),
    )
    .await;
    (hub, a, b, primary)
}

async fn named_model_chat(hub: &common::Akhub) -> reqwest::Response {
    common::chat(
        hub,
        json!({"model":MODEL,"messages":[{"role":"user","content":"hello"}]}),
    )
    .await
}

#[tokio::test]
async fn named_unavailability_uses_the_actual_model_and_records_a_target_fault() {
    let (hub, a, b, primary) = model_unavailable_lab().await;
    a.fallback(Behavior::Json(400,json!({"error":{"type":"invalid_request_error","message":format!("{UNAVAILABLE} (request id: 012345678901234567890123456789012345678)")}})));
    let reply = named_model_chat(&hub).await;
    assert_eq!(reply.status(), 200);
    assert_eq!((a.requests(), b.requests()), (1, 1));
    hub.state.recorder.flush().await;
    let row = &hub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(row.attempts_detail.len(), 2);
    assert_eq!(row.attempts_detail[0].upstream_status, Some(400));
    assert_eq!(
        row.attempts_detail[0].error_code.as_deref(),
        Some("upstream_exhausted")
    );
    assert_eq!(row.attempts_detail[1].outcome, "ok");
    assert_eq!(
        hub.state
            .runtime
            .health
            .target(&primary.target_id)
            .diagnostics()
            .consecutive_failures,
        1
    );
}

#[tokio::test]
async fn named_unavailability_on_every_candidate_does_not_return_a_parameter_error() {
    let (hub, a, b, _) = model_unavailable_lab().await;
    let failure = Behavior::Json(400, json!({"error":{"message":UNAVAILABLE}}));
    a.fallback(failure.clone());
    b.fallback(failure);
    let reply = named_model_chat(&hub).await;
    assert_eq!(reply.status(), 503);
    assert_eq!(
        reply.json::<Value>().await.unwrap()["error"]["code"],
        "upstream_exhausted"
    );
    assert_eq!((a.requests(), b.requests()), (1, 1));
}

#[tokio::test]
async fn named_unavailability_cannot_turn_mixed_or_metered_errors_into_retries() {
    for payload in [
        json!({"error":{"message":UNAVAILABLE.replace("demo-alias",MODEL)}}),
        json!({"error":{"message":format!("参数无效。{UNAVAILABLE}")}}),
        json!({"error":{"message":format!("{UNAVAILABLE} (request id: abc) invalid temperature")}}),
        json!({"error":{"message":format!("{UNAVAILABLE}{}工具参数有误"," ".repeat(410))}}),
        json!({"error":{"message":UNAVAILABLE,"param":"messages"}}),
        json!({"error":{"message":UNAVAILABLE},"usage":{"prompt_tokens":100,"completion_tokens":10}}),
    ] {
        let (hub, a, b, _) = model_unavailable_lab().await;
        a.fallback(Behavior::Json(400, payload));
        let response = named_model_chat(&hub).await;
        assert_eq!(response.status(), 400);
        assert_eq!((a.requests(), b.requests()), (1, 0));
    }
}

#[tokio::test]
async fn named_unavailability_does_not_retry_per_call_models() {
    let (hub, a, b, primary) = model_unavailable_lab().await;
    let updated=sqlx::query("UPDATE account_models SET manual_call_price=1000 WHERE account_id=? AND upstream_model='demo-alias'")
        .bind(&primary.account_id).execute(hub.state.store.pool()).await.unwrap();
    assert_eq!(updated.rows_affected(), 1);
    hub.state.reload_config().await.unwrap();
    for message in [UNAVAILABLE, "当前分组不支持非流式请求"] {
        a.fallback(Behavior::Json(400, json!({"error":{"message":message}})));
        let response = named_model_chat(&hub).await;
        assert_eq!(response.status(), 400);
    }
    assert_eq!((a.requests(), b.requests()), (2, 0));
}

async fn advance_outage_clock(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

async fn cooled_model_outage() -> (common::Akhub, FakeUpstream, FakeUpstream) {
    let (hub, a, b, primary) = model_unavailable_lab().await;
    a.fallback(Behavior::Json(
        400,
        json!({"error":{"message":UNAVAILABLE}}),
    ));
    b.fallback(transient_service_error_400());
    let health = &hub.state.runtime.health;
    // 首轮连续故障之后，仍给短暂故障立即恢复的机会。
    for _ in 0..6 {
        assert_eq!(named_model_chat(&hub).await.status(), 503);
    }
    assert_eq!((a.requests(), b.requests()), (6, 6));
    assert_eq!(
        health
            .target(&primary.target_id)
            .diagnostics()
            .cooldown_level,
        1
    );
    advance_outage_clock(11).await;
    // 半开再失败后，保留第一次兜底。只有兜底也明确报告服务不可用才限频。
    for _ in 0..2 {
        assert_eq!(named_model_chat(&hub).await.status(), 503);
    }
    assert_eq!(
        health
            .target(&primary.target_id)
            .diagnostics()
            .cooldown_level,
        2
    );
    assert_eq!((a.requests(), b.requests()), (8, 8));
    (hub, a, b)
}

#[tokio::test]
async fn repeated_model_outage_in_a_second_cooldown_delays_only_redundant_probes() {
    let (hub, a, b) = cooled_model_outage().await;
    let blocked = named_model_chat(&hub).await;
    assert_eq!(blocked.status(), 503);
    assert_eq!((a.requests(), b.requests()), (8, 8));
    let wait = blocked.headers()["retry-after"]
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!((1..=5).contains(&wait));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(1, 0).await.unwrap();
    assert!(rows[0].attempts_detail.is_empty());
    assert!(rows[0].upstream_status.is_none());
    assert!(
        rows[0]
            .filter_details
            .as_deref()
            .unwrap_or_default()
            .contains("模型服务")
    );
    a.fallback(Behavior::Ok);
    b.fallback(Behavior::Ok);
    advance_outage_clock(5).await;
    let recovered = named_model_chat(&hub).await;
    assert_eq!(recovered.status(), 200);
    assert!(!recovered.headers().contains_key("retry-after"));
    assert_eq!(a.requests() + b.requests(), 17);
}

#[tokio::test]
async fn nonstreaming_model_outage_does_not_block_streams_or_a_new_healthy_alternative() {
    let (hub, a, b) = cooled_model_outage().await;
    a.fallback(Behavior::Ok);
    b.fallback(Behavior::Ok);
    let response = common::chat(
        &hub,
        json!({"model":MODEL,"stream":true,"messages":[{"role":"user","content":"hello"}]}),
    )
    .await;
    assert_eq!(response.status(), 200);
    assert!(response.text().await.unwrap().contains("[DONE]"));
    assert_eq!(a.requests() + b.requests(), 17);
    assert_eq!(named_model_chat(&hub).await.status(), 200);

    let (hub, a, b) = cooled_model_outage().await;
    let c = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new(
            "new",
            &c.base_url,
            Protocol::OpenAiChat,
            MODEL,
            "demo-alias",
            1,
        ),
    )
    .await;
    let reply = named_model_chat(&hub).await;
    assert_eq!(reply.status(), 200);
    assert!(!reply.headers().contains_key("retry-after"));
    assert_eq!((a.requests(), b.requests(), c.requests()), (8, 8, 1));
}

#[tokio::test]
async fn stream_only_target_keeps_nonstreaming_requests_on_the_same_model_and_mode() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    let first = wire_target(
        &hub,
        TargetSpec::new("first", &a.base_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("second", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reject = Behavior::Json(
        400,
        json!({"error":{"message":"当前分组不支持非流式请求","type":"invalid_request_error"}}),
    );
    a.fallback(reject.clone());
    assert_eq!(send_responses(&hub, None, "one").await.status(), 200);
    assert_eq!((a.requests(), b.requests()), (1, 1));
    hub.state.recorder.flush().await;
    let record = &hub.state.store.list_request_records(1, 0).await.unwrap()[0];
    assert_eq!(record.attempts_detail[0].outcome, "stream_required");
    assert_eq!(record.attempts_detail[1].outcome, "ok");
    for site in [&a, &b] {
        let seen = site.seen.lock().unwrap();
        assert_eq!(seen[0].body["model"], MODEL);
        assert_ne!(seen[0].body["stream"], true);
    }
    assert_eq!(
        hub.state
            .runtime
            .health
            .target(&first.target_id)
            .diagnostics()
            .consecutive_failures,
        0
    );
    b.fallback(reject);
    assert_eq!(send_responses(&hub, None, "two").await.status(), 400);
    assert_eq!((a.requests(), b.requests()), (2, 2));
}

#[tokio::test]
async fn stream_only_notice_never_replays_unrelated_or_metered_rejections() {
    let text = "当前分组不支持非流式请求";
    let (hub, a, b, _) = model_unavailable_lab().await;
    for (body, extra) in [
        (json!({"error":{"message":text}}), json!({"stream":true})),
        (
            json!({"error":{"message":text}}),
            json!({"background":true}),
        ),
        (
            json!({"error":{"message":text,"param":"stream"}}),
            json!({}),
        ),
        (
            json!({"error":{"message":text,"type":"permission_error"}}),
            json!({}),
        ),
        (
            json!({"error":{"message":text},"usage":{"prompt_tokens":42}}),
            json!({}),
        ),
        (
            json!({"error":{"message":text,"usage":{"total_tokens":42}}}),
            json!({}),
        ),
        (
            json!({"error":{"message":format!("{text}{}invalid parameter"," ".repeat(480))}}),
            json!({}),
        ),
    ] {
        a.fallback(Behavior::Json(400, body));
        let mut request = json!({"model":MODEL,"messages":[{"role":"user","content":"test"}]});
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert_eq!(common::chat(&hub, request).await.status(), 400);
    }
    assert_eq!((a.requests(), b.requests()), (7, 0));
}

#[tokio::test]
async fn explicit_parameters_and_limits_do_not_arm_model_outage_holds() {
    for body in [
        json!({"error":{"message":"模型服务暂时异常","code":"invalid_parameter","param":"temperature"}}),
        json!({"error":{"message":"模型服务暂时异常","type":"rate_limit_error"}}),
        json!({"error":{"message":"模型服务暂时异常","code":"rate_limit_exceeded"}}),
        json!({"error":{"message":UNAVAILABLE,"code":"gateway_concurrency_limit"}}),
    ] {
        let (hub, a, b, _) = model_unavailable_lab().await;
        let reject = Behavior::Json(400, body);
        a.fallback(reject.clone());
        b.fallback(reject);
        for _ in 0..6 {
            assert_eq!(named_model_chat(&hub).await.status(), 503);
        }
        advance_outage_clock(11).await;
        for _ in 0..2 {
            assert_eq!(named_model_chat(&hub).await.status(), 503);
        }
        assert_eq!((a.requests(), b.requests()), (8, 8));
        a.fallback(Behavior::Ok);
        b.fallback(Behavior::Ok);
        assert_eq!(named_model_chat(&hub).await.status(), 200);
        assert_eq!(a.requests() + b.requests(), 17);
    }
}

const RESPONSES_TOOLS: &str = "The selected model and tools require a Responses-capable route. Use a group with Responses support or omit the incompatible tools.";
const SAFETY_REJECTION: &str =
    "Your request violates our safety policy. Please revise your request and try again.";

fn with_tools() -> Value {
    json!({"model": MODEL,"stream":true,"input":"hello","tools":[{"type":"function","name":"test_fn","parameters":{"type":"object","properties":{}}}]})
}

#[tokio::test]
async fn responses_tools_can_move_before_acceptance_without_losing_tools_or_charging_twice() {
    for (notice, status) in [
        (
            Behavior::Json(
                400,
                json!({"error":{"type":"invalid_request_error", "message": format!("{RESPONSES_TOOLS} (request id: example-1)")}}),
            ),
            400,
        ),
        (
            Behavior::RawSse(vec![format!(
                "event: response.failed\ndata: {}\n\n",
                json!({"type":"response.failed","response":{"status":"failed","error":{"message":RESPONSES_TOOLS}}})
            )]),
            200,
        ),
    ] {
        let hub = spawn_akhub().await;
        let a = FakeUpstream::spawn().await;
        let b = FakeUpstream::spawn().await;
        let first = wire_target(
            &hub,
            TargetSpec::new("route-a", &a.base_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        a.fallback(notice);
        let request = with_tools();
        let reply = common::responses(&hub, request.clone()).await;
        assert_eq!(reply.status(), 200);
        let text = reply.text().await.unwrap();
        assert!(text.contains("response.completed") && !text.contains("incompatible tools"));
        assert_eq!((a.requests(), b.requests()), (1, 1));
        for site in [&a, &b] {
            let seen = site.seen.lock().unwrap();
            for key in ["model", "stream", "input", "tools"] {
                assert_eq!(seen[0].body[key], request[key], "{key}");
            }
        }
        hub.state.recorder.flush().await;
        let records = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(records.len(), 1);
        let row = &records[0];
        assert_eq!(row.attempts_detail.len(), 2);
        assert_eq!(row.attempts_detail[0].upstream_status, Some(status));
        assert_eq!(row.attempts_detail[0].outcome, "responses_tools_required");
        assert_eq!(row.attempts_detail[1].outcome, "ok");
        assert!(row.error_code.is_none());
        assert!(row.output_tokens.is_some_and(|v| v > 0));
        assert_eq!(
            hub.state
                .runtime
                .health
                .target(&first.target_id)
                .diagnostics()
                .consecutive_failures,
            0
        );
    }
}

#[tokio::test]
async fn responses_tools_notice_does_not_replay_metered_ambiguous_or_unrelated_requests() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("a", &a.base_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let text = RESPONSES_TOOLS;
    let rejected = json!({"error":{"message":text}});
    let cases = [
        (rejected.clone(), json!({"tools":[]})),
        (rejected.clone(), json!({"background":true,"stream":false})),
        (json!({"error":{"message":text,"param":"tools"}}), json!({})),
        (
            json!({"error":{"message":text,"code":"invalid_tool"}}),
            json!({}),
        ),
        (
            json!({"error":{"message":text,"type":"permission_error"}}),
            json!({}),
        ),
        (
            json!({"error":{"message":text},"usage":{"output_tokens":1}}),
            json!({}),
        ),
        (
            json!({"error":{"message":text},"id":"resp_test"}),
            json!({}),
        ),
        (
            json!({"error":{"message":format!("{text}{}invalid parameter", " ".repeat(480))}}),
            json!({}),
        ),
        (
            json!({"error":{"message":"Invalid tools[0].name"}}),
            json!({}),
        ),
    ];
    let n = cases.len();
    for (reply, extra) in cases {
        let mut request = with_tools();
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        a.fallback(Behavior::Json(400, reply));
        let response = common::responses(&hub, request).await;
        assert_eq!(response.status(), 400);
    }
    assert_eq!((a.requests(), b.requests()), (n, 0));
}

#[tokio::test]
async fn explicit_400_safety_and_context_refusals_remain_terminal_and_neutral() {
    for (text, code) in [
        (SAFETY_REJECTION, "content_filtered"),
        (
            "This model's maximum context length is 8192 tokens. However, your messages resulted in 8420 tokens.",
            "context_length_exceeded",
        ),
    ] {
        let (hub, a, b, _) = model_unavailable_lab().await;
        a.fallback(Behavior::Json(
            400,
            json!({"error":{"type":"invalid_request_error","message":text}}),
        ));
        let reply = named_model_chat(&hub).await;
        assert_eq!(reply.status(), 400);
        let body: Value = reply.json().await.unwrap();
        assert_eq!(body["error"]["code"], code);
        assert_eq!((a.requests(), b.requests()), (1, 0));
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].http_status, 400);
        assert_eq!(rows[0].error_code.as_deref(), Some(code));
        assert_eq!(rows[0].attempts_detail[0].upstream_status, Some(400));
        assert_eq!(rows[0].attempts_detail[0].error_code.as_deref(), Some(code));
        assert_eq!(rows[0].attempts_detail[0].outcome, code);
    }
}

#[tokio::test]
async fn a_metered_responses_failure_is_settled_once_even_before_text() {
    for prefix in [
        "",
        "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n",
    ] {
        let hub = spawn_akhub().await;
        let a = FakeUpstream::spawn().await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a.base_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let failure = json!({"type":"response.failed","response":{"id":"resp_example","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}});
        a.fallback(Behavior::RawSse(vec![format!(
            "{prefix}event: response.failed\ndata: {failure}\n\n"
        )]));
        let reply = common::responses(&hub, with_tools()).await;
        let text = reply.text().await.unwrap();
        assert_eq!((a.requests(), b.requests()), (1, 0));
        assert!(!text.contains("response.completed"));
        assert!(text.contains("response.failed"));
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.error_code.is_some());
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(240), Some(200), Some(8))
        );
        assert_eq!(row.attempts_detail.len(), 1);
        if prefix.is_empty() {
            assert!(row.first_token_ms.is_none());
        }
    }
}

#[tokio::test]
async fn a_conflicting_or_unrelated_tool_event_is_not_retried_as_a_generic_stream_failure() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    for (site, priority) in [(&a, 90), (&b, 50)] {
        wire_target(
            &hub,
            TargetSpec::new(
                &format!("site-{priority}"),
                &site.base_url,
                RESPONSES,
                MODEL,
                MODEL,
                priority,
            ),
        )
        .await;
    }
    for (request, extra) in [
        (
            json!({"model":MODEL,"stream":true,"input":"without tools"}),
            json!({}),
        ),
        (with_tools(), json!({"param":"tools[0]"})),
        (with_tools(), json!({"code":"invalid_tool"})),
    ] {
        let mut error = json!({"message":RESPONSES_TOOLS});
        error
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let failure =
            json!({"type":"response.failed","response":{"status":"failed","error":error}});
        a.fallback(Behavior::RawSse(vec![format!(
            "event: response.failed\ndata: {failure}\n\n"
        )]));
        let response = common::responses(&hub, request).await;
        assert_eq!(response.status(), 400);
        assert_eq!(b.requests(), 0);
    }
    assert_eq!(a.requests(), 3);
    hub.state.recorder.flush().await;
    for row in hub.state.store.list_request_records(3, 0).await.unwrap() {
        assert_eq!(row.upstream_status, Some(200));
        assert_eq!(row.http_status, 400);
        assert_eq!(row.attempts_detail[0].outcome, "failed");
    }
}

async fn spawn_chunked_responses_upstream(
    chunks: Vec<(u64, Vec<u8>)>,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use axum::{Router, body::Body, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let hits = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&hits);
    let app = Router::new().route(
        "/v1/responses",
        post(move || {
            let hits = Arc::clone(&seen);
            let chunks = chunks.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let stream = async_stream::stream! {
                    for (delay_ms, bytes) in chunks {
                        if delay_ms > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                        }
                        yield Ok::<axum::body::Bytes, std::io::Error>(axum::body::Bytes::from(bytes));
                    }
                };
                axum::response::Response::builder()
                    .status(200)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), hits)
}

#[tokio::test]
async fn split_metered_responses_failure_and_eof_after_usage_are_settled_once() {
    let single_failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_split","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    let split_chunks: Vec<(u64, Vec<u8>)> = single_failure
        .as_bytes()
        .chunks(17)
        .map(|part| (0, part.to_vec()))
        .collect();
    let progress_with_usage = format!(
        "event: response.in_progress\ndata: {}\n\n",
        json!({"type":"response.in_progress","response":{"id":"resp_prog","status":"in_progress","usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":0}}})
    );
    let plain_failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_prog","status":"failed","error":{"message":RESPONSES_TOOLS}}})
    );
    for (chunks, want_output) in [
        (split_chunks, Some(8)),
        (
            vec![
                (0, progress_with_usage.clone().into_bytes()),
                (10, plain_failure.into_bytes()),
            ],
            Some(0),
        ),
        (vec![(0, progress_with_usage.into_bytes())], Some(0)),
    ] {
        let hub = spawn_akhub().await;
        let (a_url, a_hits) = spawn_chunked_responses_upstream(chunks).await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = common::responses(&hub, with_tools()).await;
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0);
        assert!(!body.contains("response.completed"));
        assert!(!body.contains("resp_split") && !body.contains("resp_prog"));
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.error_code.is_some());
        assert_eq!(row.input_tokens, Some(240));
        assert_eq!(row.cache_read_tokens, Some(200));
        assert_eq!(row.output_tokens, want_output);
        assert!(row.first_token_ms.is_none());
        assert_eq!(row.attempts_detail.len(), 1);
    }
}

#[tokio::test]
async fn responses_tool_output_item_before_failure_prevents_retry() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a.base_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let progress = format!(
        "event: response.in_progress\ndata: {}\n\n",
        json!({"type":"response.in_progress","response":{"id":"resp_tool","status":"in_progress","output":[{"type":"web_search_call","id":"ws_1","status":"completed"}]}})
    );
    let failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_tool","status":"failed","error":{"message":RESPONSES_TOOLS}}})
    );
    a.fallback(Behavior::RawSse(vec![progress, failure]));
    let reply = common::responses(&hub, with_tools()).await;
    let body = reply.text().await.unwrap();
    assert_eq!((a.requests(), b.requests()), (1, 0));
    assert!(body.contains("response.failed") && !body.contains("resp_tool"));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn cross_protocol_chat_to_responses_settles_metered_failure_once() {
    let failure_frame = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_xp","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    let progress_frame = format!(
        "event: response.in_progress\ndata: {}\n\n",
        json!({"type":"response.in_progress","response":{"id":"resp_xp_eof","status":"in_progress","usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    for chunks in [
        vec![(0, failure_frame.into_bytes())],
        vec![(0, progress_frame.into_bytes())],
    ] {
        let hub = spawn_akhub().await;
        let (a_url, a_hits) = spawn_chunked_responses_upstream(chunks).await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let chat_req = json!({
            "model": MODEL,
            "stream": true,
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        });
        let reply = common::chat(&hub, chat_req).await;
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0);
        let frames = parse_sse_frames(&body);
        let err_idx = frames
            .iter()
            .position(|(ev, data)| {
                ev.as_deref() == Some("error")
                    || serde_json::from_str::<Value>(data)
                        .ok()
                        .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
            })
            .expect("expected error frame in SSE stream");
        for (_, data) in &frames[..err_idx] {
            assert_ne!(data, "[DONE]", "saw [DONE] before error frame");
            if let Ok(v) = serde_json::from_str::<Value>(data) {
                if let Some(choices) = v.get("choices").and_then(Value::as_array) {
                    for choice in choices {
                        assert!(
                            !matches!(
                                choice.get("finish_reason").and_then(Value::as_str),
                                Some("stop" | "tool_calls" | "length")
                            ),
                            "saw success finish_reason before error frame: {v}"
                        );
                    }
                }
                assert_ne!(
                    v.get("type").and_then(Value::as_str),
                    Some("response.completed")
                );
            }
        }
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.error_code.is_some());
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(240), Some(200), Some(8))
        );
        assert!(row.first_token_ms.is_none());
    }
}

#[tokio::test]
async fn stateful_responses_tool_refusal_is_not_retried() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a.base_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let seed = common::responses(&hub, json!({"model": MODEL, "input": "seed"})).await;
    assert_eq!(seed.status(), 200);
    let seed_body: Value = seed.json().await.unwrap();
    let gw_id = seed_body["id"].as_str().unwrap().to_string();
    assert_eq!((a.requests(), b.requests()), (1, 0));

    let sse_failure = Behavior::RawSse(vec![format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"status":"failed","error":{"message":RESPONSES_TOOLS}}})
    )]);
    let http_failure = Behavior::Json(
        400,
        json!({"error":{"type":"invalid_request_error","message":RESPONSES_TOOLS}}),
    );
    let mut expected_a = 1usize;
    for (state_key, state_val) in [
        ("conversation", json!(gw_id)),
        ("previous_response_id", json!(gw_id)),
    ] {
        for behavior in [http_failure.clone(), sse_failure.clone()] {
            a.fallback(behavior);
            let mut req = with_tools();
            req.as_object_mut()
                .unwrap()
                .insert(state_key.into(), state_val.clone());
            let reply = common::responses(&hub, req).await;
            expected_a += 1;
            assert_eq!(reply.status(), 400, "{state_key}");
            assert_eq!((a.requests(), b.requests()), (expected_a, 0));
        }
    }
}

#[tokio::test]
async fn nonstreaming_responses_200_failure_guards_usage_and_classifies_tools() {
    // 1. 已计量的非流式 200 status=failed 不重试并记账
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    let target_a = wire_target(
        &hub,
        TargetSpec::new("route-a", &a.base_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let mut nonstream = with_tools();
    nonstream["stream"] = json!(false);
    a.fallback(Behavior::Json(
        200,
        json!({"id":"resp_ns","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":300,"input_tokens_details":{"cached_tokens":250},"output_tokens":12}}),
    ));
    let reply = common::responses(&hub, nonstream.clone()).await;
    assert_ne!(reply.status(), 200);
    assert_eq!((a.requests(), b.requests()), (1, 0));
    let perf = hub.state.runtime.perf.stats(
        &target_a.target_id,
        akhub::routing::score::Dimension {
            protocol: RESPONSES,
            streaming: false,
        },
    );
    assert_eq!(perf.samples, 1);
    assert_eq!(perf.success_rate, 0.0);
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            rows[0].input_tokens,
            rows[0].cache_read_tokens,
            rows[0].output_tokens
        ),
        (Some(300), Some(250), Some(12))
    );
    assert!(rows[0].error_code.is_some());

    // 2. 无用量的非流式 200 tool refusal 中性换线
    a.fallback(Behavior::Json(
        200,
        json!({"id":"resp_ns2","status":"failed","error":{"message":RESPONSES_TOOLS}}),
    ));
    let reply2 = common::responses(&hub, nonstream.clone()).await;
    assert_eq!(reply2.status(), 200);
    assert_eq!((a.requests(), b.requests()), (2, 1));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(
        rows[0].attempts_detail[0].outcome,
        "responses_tools_required"
    );
    assert_eq!(rows[0].attempts_detail[0].upstream_status, Some(200));

    // 3. 带冲突字段的非流式 200 tool refusal 直接 400 不换线
    a.fallback(Behavior::Json(
        200,
        json!({"id":"resp_ns3","status":"failed","error":{"message":RESPONSES_TOOLS,"param":"tools"}}),
    ));
    let reply3 = common::responses(&hub, nonstream).await;
    assert_eq!(reply3.status(), 400);
    assert_eq!((a.requests(), b.requests()), (3, 1));
}

#[tokio::test]
async fn responses_ready_after_keepalive_preserves_metered_failure_without_fake_ttft() {
    use akhub::app::Settings;
    let hub = common::spawn_akhub_with(
        Settings {
            request_timeout: std::time::Duration::from_millis(500),
            first_content_grace: std::time::Duration::from_millis(120),
            keep_alive_interval: std::time::Duration::from_millis(80),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_up_ka","status":"in_progress"}})
    );
    let failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_up_ka","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
        (0, created.into_bytes()),
        (380, failure.into_bytes()),
    ])
    .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::responses(&hub, with_tools()).await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    assert!(body.contains(": keep-alive"));
    assert!(body.contains("response.failed"));
    assert!(!body.contains("resp_up_ka"));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert!(row.error_code.is_some());
    assert_eq!(
        (row.input_tokens, row.cache_read_tokens, row.output_tokens),
        (Some(240), Some(200), Some(8))
    );
    assert!(row.first_token_ms.is_none());
}

fn parse_sse_frames(body: &str) -> Vec<(Option<String>, String)> {
    body.split("\n\n")
        .filter_map(|raw| {
            let mut event = None;
            let mut data = Vec::new();
            for line in raw.lines() {
                let line = line.trim_end_matches('\r');
                if line.is_empty() || line.starts_with(':') {
                    continue;
                }
                if let Some(v) = line.strip_prefix("event:") {
                    event = Some(v.trim().to_string());
                } else if let Some(v) = line.strip_prefix("data:") {
                    data.push(v.trim().to_string());
                }
            }
            (!data.is_empty() || event.is_some()).then(|| (event, data.join("\n")))
        })
        .collect()
}

#[tokio::test]
async fn cross_protocol_keepalive_and_trailing_usage_after_metered_failure() {
    use akhub::app::Settings;
    let hub = common::spawn_akhub_with(
        Settings {
            request_timeout: std::time::Duration::from_millis(500),
            first_content_grace: std::time::Duration::from_millis(120),
            keep_alive_interval: std::time::Duration::from_millis(80),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_xp_ka","status":"in_progress"}})
    );
    let failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_xp_ka","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200}}}})
    );
    let trailing = format!(
        "event: response.in_progress\ndata: {}\n\n",
        json!({"type":"response.in_progress","response":{"id":"resp_xp_ka","status":"in_progress","usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
        (0, created.into_bytes()),
        (380, failure.into_bytes()),
        (80, trailing.into_bytes()),
    ])
    .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let chat_req = json!({
        "model": MODEL,
        "stream": true,
        "messages": [{"role": "user", "content": "hello"}],
        "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
    });
    let reply = common::chat(&hub, chat_req).await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    assert!(body.contains(": keep-alive"));
    assert!(parse_sse_frames(&body).iter().any(|(ev, data)| {
        ev.as_deref() == Some("error")
            || serde_json::from_str::<Value>(data)
                .ok()
                .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
    }));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert!(row.error_code.is_some());
    assert_eq!(
        (row.input_tokens, row.cache_read_tokens, row.output_tokens),
        (Some(240), Some(200), Some(8))
    );
    assert!(row.first_token_ms.is_none());
}

#[tokio::test]
async fn empty_completed_responses_with_usage_becomes_error_without_retry() {
    use akhub::app::Settings;
    for delay_ms in [0u64, 380u64] {
        let hub = common::spawn_akhub_with(
            Settings {
                request_timeout: std::time::Duration::from_millis(500),
                first_content_grace: std::time::Duration::from_millis(120),
                keep_alive_interval: std::time::Duration::from_millis(80),
                ..Settings::default()
            },
            |_| {},
        )
        .await;
        let created = format!(
            "event: response.created\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":"resp_empty_ok","status":"in_progress"}})
        );
        let empty_done = format!(
            "event: response.completed\ndata: {}\n\n",
            json!({"type":"response.completed","response":{"id":"resp_empty_ok","status":"completed","output":[],"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
        );
        let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
            (0, created.into_bytes()),
            (delay_ms, empty_done.into_bytes()),
        ])
        .await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = common::responses(&hub, with_tools()).await;
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0);
        let frames = parse_sse_frames(&body);
        assert!(
            !frames.iter().any(|(ev, data)| {
                ev.as_deref() == Some("response.completed")
                    || serde_json::from_str::<Value>(data).ok().is_some_and(|v| {
                        v.get("type").and_then(Value::as_str) == Some("response.completed")
                    })
            }),
            "empty response.completed must not leak downstream (delay={delay_ms}): {body}"
        );
        assert!(
            frames.iter().any(|(ev, data)| {
                ev.as_deref() == Some("error")
                    || ev.as_deref() == Some("response.failed")
                    || serde_json::from_str::<Value>(data)
                        .ok()
                        .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
            }),
            "expected explicit error frame (delay={delay_ms}): {body}"
        );
        assert!(!body.contains("resp_empty_ok"));
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.error_code.as_deref(), Some("upstream_protocol_error"));
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(240), Some(200), Some(8))
        );
        assert!(row.first_token_ms.is_none());
    }
}

#[tokio::test]
async fn eof_without_blank_line_after_metered_failure_is_settled_once() {
    let no_blank_tail = format!(
        "event: response.failed\ndata: {}",
        json!({"type":"response.failed","response":{"id":"resp_eof_noblank","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    for is_chat in [false, true] {
        let hub = spawn_akhub().await;
        let (a_url, a_hits) =
            spawn_chunked_responses_upstream(vec![(0, no_blank_tail.clone().into_bytes())]).await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = if is_chat {
            common::chat(
                &hub,
                json!({
                    "model": MODEL,
                    "stream": true,
                    "messages": [{"role": "user", "content": "hello"}],
                    "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
                }),
            )
            .await
        } else {
            common::responses(&hub, with_tools()).await
        };
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0, "is_chat={is_chat}");
        assert!(!body.contains("resp_eof_noblank"));
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.error_code.is_some());
        assert_eq!(
            (row.input_tokens, row.cache_read_tokens, row.output_tokens),
            (Some(240), Some(200), Some(8))
        );
        assert!(row.first_token_ms.is_none());
    }
}

#[tokio::test]
async fn cross_protocol_null_nested_usage_falls_back_to_top_level_usage() {
    for nested in [json!(null), json!({})] {
        let payload = json!({
            "type": "response.failed",
            "usage": {"input_tokens": 240, "output_tokens": 8},
            "response": {
                "id": "resp_null_usage",
                "status": "failed",
                "usage": nested,
                "error": {"message": RESPONSES_TOOLS}
            }
        });
        let frame = format!("event: response.failed\ndata: {payload}\n\n");
        let hub = spawn_akhub().await;
        let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, frame.into_bytes())]).await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = common::chat(
            &hub,
            json!({
                "model": MODEL,
                "stream": true,
                "messages": [{"role": "user", "content": "hello"}],
                "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
            }),
        )
        .await;
        let _ = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0);
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            (rows[0].input_tokens, rows[0].output_tokens),
            (Some(240), Some(8))
        );
        assert!(rows[0].error_code.is_some());
    }
}

#[tokio::test]
async fn truncated_tail_frame_does_not_corrupt_appended_error_frame() {
    let progress = format!(
        "event: response.in_progress\ndata: {}\n\n",
        json!({"type":"response.in_progress","response":{"id":"resp_trunc","status":"in_progress","usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":0}}})
    );
    let truncated =
        b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"del";
    let hub = spawn_akhub().await;
    let (a_url, a_hits) =
        spawn_chunked_responses_upstream(vec![(0, progress.into_bytes()), (5, truncated.to_vec())])
            .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::responses(&hub, with_tools()).await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    for (_, data) in &frames {
        serde_json::from_str::<Value>(data).expect("every SSE frame must remain valid JSON");
    }
    assert!(frames.iter().any(|(ev, _)| ev.as_deref() == Some("error")));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_protocol_error")
    );
    assert_eq!(
        (
            rows[0].input_tokens,
            rows[0].cache_read_tokens,
            rows[0].output_tokens
        ),
        (Some(240), Some(200), Some(0))
    );
}

#[tokio::test]
async fn cross_protocol_anthropic_metered_failure_emits_single_message_start() {
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_ant","status":"in_progress"}})
    );
    let failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_ant","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
        (0, created.into_bytes()),
        (5, failure.into_bytes()),
    ])
    .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::messages(
        &hub,
        json!({
            "model": MODEL,
            "max_tokens": 256,
            "stream": true,
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"name": "test_fn", "input_schema": {"type": "object", "properties": {}}}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    let start_count = frames
        .iter()
        .filter(|(ev, _)| ev.as_deref() == Some("message_start"))
        .count();
    assert_eq!(
        start_count, 1,
        "must emit exactly one message_start: {body}"
    );
    assert!(frames.iter().any(|(ev, _)| ev.as_deref() == Some("error")));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            rows[0].input_tokens,
            rows[0].cache_read_tokens,
            rows[0].output_tokens
        ),
        (Some(240), Some(200), Some(8))
    );
    assert!(rows[0].error_code.is_some());
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn cross_protocol_keepalive_disconnect_during_trailing_wait_keeps_known_usage() {
    use akhub::app::Settings;
    use axum::{Router, body::Body, routing::post};
    use futures::StreamExt as _;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let hub = common::spawn_akhub_with(
        Settings {
            request_timeout: std::time::Duration::from_millis(500),
            first_content_grace: std::time::Duration::from_millis(120),
            keep_alive_interval: std::time::Duration::from_millis(80),
            ..Settings::default()
        },
        |_| {},
    )
    .await;
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_disc","status":"in_progress"}})
    );
    let failure = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_disc","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200}}}})
    );
    let hits = Arc::new(AtomicUsize::new(0));
    let failed_sent_at: Arc<Mutex<Option<std::time::Instant>>> = Arc::new(Mutex::new(None));
    let hits_cl = Arc::clone(&hits);
    let mark_cl = Arc::clone(&failed_sent_at);
    let app = Router::new().route(
        "/v1/responses",
        post(move || {
            let hits = Arc::clone(&hits_cl);
            let mark = Arc::clone(&mark_cl);
            let created = created.clone();
            let failure = failure.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let stream = async_stream::stream! {
                    yield Ok::<axum::body::Bytes, std::io::Error>(axum::body::Bytes::from(created));
                    tokio::time::sleep(std::time::Duration::from_millis(380)).await;
                    *mark.lock().unwrap() = Some(std::time::Instant::now());
                    yield Ok(axum::body::Bytes::from(failure));
                    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
                };
                axum::response::Response::builder()
                    .status(200)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        }),
    )
    .await;
    let mut stream = reply.bytes_stream();
    let mut saw_usage = false;
    while let Some(Ok(chunk)) = stream.next().await {
        let text = String::from_utf8_lossy(&chunk);
        if text.contains("\"prompt_tokens\":240") {
            assert!(
                !text.contains("\"error\""),
                "error arrived before disconnect: {text}"
            );
            let elapsed = failed_sent_at
                .lock()
                .unwrap()
                .expect("failure frame timestamp must be recorded")
                .elapsed();
            assert!(
                elapsed < std::time::Duration::from_millis(300),
                "usage frame must arrive during trailing wait, took {elapsed:?}"
            );
            saw_usage = true;
            break;
        }
    }
    assert!(saw_usage, "expected usage frame before trailing wait");
    drop(stream);
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    hub.state.recorder.flush().await;
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.error_code.as_deref(), Some("client_gone"));
    assert_eq!(row.input_tokens, Some(240));
    assert_eq!(row.cache_read_tokens, Some(200));
    assert!(row.first_token_ms.is_none());
}

#[tokio::test]
async fn empty_completed_responses_with_only_total_tokens_preserves_total_without_splitting() {
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_tot","status":"in_progress"}})
    );
    let empty_total = format!(
        "event: response.completed\ndata: {}\n\n",
        json!({"type":"response.completed","response":{"id":"resp_tot","status":"completed","output":[],"usage":{"total_tokens":248}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
        (0, created.into_bytes()),
        (5, empty_total.into_bytes()),
    ])
    .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::responses(&hub, with_tools()).await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    assert!(
        !frames
            .iter()
            .any(|(ev, _)| ev.as_deref() == Some("response.completed"))
    );
    assert!(frames.iter().any(|(ev, _)| ev.as_deref() == Some("error")));
    let total_frame = frames
        .iter()
        .filter(|(ev, _)| ev.as_deref() == Some("response.in_progress"))
        .find_map(|(_, data)| {
            let v: Value = serde_json::from_str(data).ok()?;
            v.pointer("/response/usage").cloned()
        })
        .expect("expected response.in_progress frame carrying total_tokens");
    assert_eq!(total_frame["total_tokens"], 248);
    assert!(total_frame.get("input_tokens").is_none());
    assert!(total_frame.get("output_tokens").is_none());
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_protocol_error")
    );
    assert_eq!(rows[0].output_tokens, None);
    assert_ne!(rows[0].input_tokens, Some(248));
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn cross_protocol_empty_completed_responses_drops_terminal_and_emits_error() {
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_xp_empty","status":"in_progress"}})
    );
    let empty_done = format!(
        "event: response.completed\ndata: {}\n\n",
        json!({"type":"response.completed","response":{"id":"resp_xp_empty","status":"completed","output":[],"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}}})
    );
    for is_anthropic in [false, true] {
        let hub = spawn_akhub().await;
        let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
            (0, created.clone().into_bytes()),
            (5, empty_done.clone().into_bytes()),
        ])
        .await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = if is_anthropic {
            common::messages(
                &hub,
                json!({
                    "model": MODEL,
                    "max_tokens": 256,
                    "stream": true,
                    "messages": [{"role": "user", "content": "hello"}],
                    "tools": [{"name": "test_fn", "input_schema": {"type": "object", "properties": {}}}]
                }),
            )
            .await
        } else {
            common::chat(
                &hub,
                json!({
                    "model": MODEL,
                    "stream": true,
                    "messages": [{"role": "user", "content": "hello"}],
                    "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
                }),
            )
            .await
        };
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0, "is_anthropic={is_anthropic}");
        let frames = parse_sse_frames(&body);
        let err_idx = frames
            .iter()
            .position(|(ev, data)| {
                ev.as_deref() == Some("error")
                    || serde_json::from_str::<Value>(data)
                        .ok()
                        .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
            })
            .expect("expected error frame");
        for (ev, data) in &frames[..err_idx] {
            assert_ne!(data, "[DONE]", "saw [DONE] before error");
            assert_ne!(
                ev.as_deref(),
                Some("message_stop"),
                "saw message_stop before error"
            );
            assert_ne!(
                ev.as_deref(),
                Some("response.completed"),
                "saw response.completed before error"
            );
            if let Ok(v) = serde_json::from_str::<Value>(data) {
                if let Some(choices) = v.get("choices").and_then(Value::as_array) {
                    for choice in choices {
                        assert!(
                            choice.get("finish_reason").is_none_or(Value::is_null),
                            "saw finish_reason before error: {v}"
                        );
                    }
                }
                assert!(
                    v.pointer("/delta/stop_reason").is_none_or(Value::is_null),
                    "saw stop_reason before error: {v}"
                );
            }
        }
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].error_code.is_some());
        assert_eq!(
            (
                rows[0].input_tokens,
                rows[0].cache_read_tokens,
                rows[0].output_tokens
            ),
            (Some(240), Some(200), Some(8))
        );
        assert!(rows[0].first_token_ms.is_none());
    }
}

#[tokio::test]
async fn cross_protocol_chat_metered_failure_with_only_total_tokens_preserves_total() {
    let failed_total = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_xp_tot","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"total_tokens":248}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) =
        spawn_chunked_responses_upstream(vec![(0, failed_total.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    let usage = frames
        .iter()
        .find_map(|(_, data)| {
            let v: Value = serde_json::from_str(data).ok()?;
            v.get("usage").cloned()
        })
        .expect("expected usage frame carrying total_tokens");
    assert_eq!(usage["total_tokens"], 248);
    assert!(usage.get("prompt_tokens").is_none());
    assert!(usage.get("completion_tokens").is_none());
    assert!(frames.iter().any(|(ev, data)| {
        ev.as_deref() == Some("error")
            || serde_json::from_str::<Value>(data)
                .ok()
                .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
    }));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(rows[0].output_tokens, None);
    assert_ne!(rows[0].input_tokens, Some(248));
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn top_level_responses_error_event_switches_only_when_plain() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    for (name, url, priority) in [("route-a", &a.base_url, 90), ("route-b", &b.base_url, 50)] {
        wire_target(
            &hub,
            TargetSpec::new(name, url, RESPONSES, MODEL, MODEL, priority),
        )
        .await;
    }
    let plain = json!({
        "type": "error",
        "code": null,
        "message": RESPONSES_TOOLS,
        "param": null,
        "sequence_number": 0
    });
    a.fallback(Behavior::RawSse(vec![format!(
        "event: error\ndata: {plain}\n\n"
    )]));
    let ok = common::responses(&hub, with_tools()).await;
    assert_eq!(ok.status(), 200);
    assert_eq!(b.requests(), 1);
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].error_code, None);
    assert_eq!(
        rows[0].attempts_detail[0].outcome,
        "responses_tools_required"
    );

    let b_before = b.requests();
    for extra in [
        json!({"param": "tools[0]"}),
        json!({"code": "invalid_tool"}),
    ] {
        let mut payload = json!({
            "type": "error",
            "code": null,
            "message": RESPONSES_TOOLS,
            "param": null
        });
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        a.fallback(Behavior::RawSse(vec![format!(
            "event: error\ndata: {payload}\n\n"
        )]));
        let rejected = common::responses(&hub, with_tools()).await;
        assert_eq!(rejected.status(), 400, "extra={extra}");
        assert_eq!(b.requests(), b_before, "extra={extra}");
    }
    let metered = json!({
        "type": "error",
        "code": null,
        "message": RESPONSES_TOOLS,
        "param": null,
        "usage": {"input_tokens": 12}
    });
    a.fallback(Behavior::RawSse(vec![format!(
        "event: error\ndata: {metered}\n\n"
    )]));
    let metered_resp = common::responses(&hub, with_tools()).await;
    assert_eq!(metered_resp.status(), 200);
    let metered_body = metered_resp.text().await.unwrap();
    assert!(metered_body.contains("\"error\"") || metered_body.contains("event: error"));
    assert_eq!(b.requests(), b_before);
}

#[tokio::test]
async fn eof_semantic_completed_without_trailing_blank_line_succeeds_before_and_after_keepalive() {
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_eof_ok","status":"in_progress"}})
    );
    let completed_no_blank = format!(
        "event: response.completed\ndata: {}",
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp_eof_ok",
                "status": "completed",
                "output": [{
                    "type": "message",
                    "id": "msg_eof_ok",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": "complete without blank line"}]
                }],
                "usage": {"input_tokens": 20, "output_tokens": 6}
            }
        })
    );
    for after_keepalive in [false, true] {
        let hub = if after_keepalive {
            use akhub::app::Settings;
            common::spawn_akhub_with(
                Settings {
                    request_timeout: std::time::Duration::from_millis(500),
                    first_content_grace: std::time::Duration::from_millis(120),
                    keep_alive_interval: std::time::Duration::from_millis(80),
                    ..Settings::default()
                },
                |_| {},
            )
            .await
        } else {
            spawn_akhub().await
        };
        let chunks = if after_keepalive {
            vec![
                (0, created.clone().into_bytes()),
                (380, completed_no_blank.clone().into_bytes()),
            ]
        } else {
            vec![(0, completed_no_blank.clone().into_bytes())]
        };
        let (a_url, a_hits) = spawn_chunked_responses_upstream(chunks).await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = common::responses(&hub, with_tools()).await;
        assert_eq!(reply.status(), 200);
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0);
        if after_keepalive {
            assert!(body.contains(": keep-alive"), "{body}");
        }
        assert!(body.contains("complete without blank line"), "{body}");
        assert!(body.contains("response.completed"), "{body}");
        assert!(!body.contains("resp_eof_ok"), "{body}");
        assert!(!body.contains("event: error"), "{body}");
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].error_code, None,
            "after_keepalive={after_keepalive}"
        );
        assert_eq!(
            (rows[0].input_tokens, rows[0].output_tokens),
            (Some(20), Some(6))
        );
    }
}

#[tokio::test]
async fn cross_protocol_empty_incomplete_content_filter_and_max_tokens_finish_without_hanging() {
    let created = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_inc","status":"in_progress"}})
    );
    for (reason, expected_finish) in [
        ("content_filter", "content_filter"),
        ("max_output_tokens", "length"),
    ] {
        let incomplete = format!(
            "event: response.incomplete\ndata: {}\n\n",
            json!({
                "type": "response.incomplete",
                "response": {
                    "id": "resp_inc",
                    "status": "incomplete",
                    "incomplete_details": {"reason": reason},
                    "output": [],
                    "usage": {"input_tokens": 100, "output_tokens": 0}
                }
            })
        );
        let hub = spawn_akhub().await;
        // 终态后保持连接 700ms，验证续流在 already_done 时立即发送 [DONE] 退出。
        let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
            (0, created.clone().into_bytes()),
            (5, incomplete.into_bytes()),
            (700, Vec::new()),
        ])
        .await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let started = std::time::Instant::now();
        let reply = common::chat(
            &hub,
            json!({
                "model": MODEL,
                "stream": true,
                "messages": [{"role": "user", "content": "hello"}]
            }),
        )
        .await;
        let body = reply.text().await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(400),
            "reason={reason} waited for upstream close: {elapsed:?}"
        );
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(b.requests(), 0);
        let frames = parse_sse_frames(&body);
        assert!(
            frames.iter().any(|(_, data)| {
                serde_json::from_str::<Value>(data).ok().is_some_and(|v| {
                    v.pointer("/choices/0/finish_reason")
                        .and_then(Value::as_str)
                        == Some(expected_finish)
                })
            }),
            "missing finish_reason={expected_finish}: {body}"
        );
        assert!(
            frames.iter().any(|(_, data)| data == "[DONE]"),
            "missing [DONE]: {body}"
        );
        assert!(!body.contains("\"error\""), "unexpected error: {body}");
    }
}

#[tokio::test]
async fn cross_protocol_empty_completed_followed_by_usage_in_same_chunk_is_not_retried() {
    let chunk = format!(
        "event: response.completed\ndata: {}\n\nevent: response.usage\ndata: {}\n\n",
        json!({"type":"response.completed","response":{"id":"resp_same_chunk","status":"completed","output":[]}}),
        json!({"type":"response.usage","usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200},"output_tokens":8}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, chunk.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    let err_idx = frames
        .iter()
        .position(|(ev, data)| {
            ev.as_deref() == Some("error")
                || serde_json::from_str::<Value>(data)
                    .ok()
                    .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
        })
        .expect("expected error frame");
    for (_, data) in &frames[..err_idx] {
        assert_ne!(data, "[DONE]");
        if let Ok(v) = serde_json::from_str::<Value>(data)
            && let Some(choices) = v.get("choices").and_then(Value::as_array)
        {
            for choice in choices {
                assert!(choice.get("finish_reason").is_none_or(Value::is_null));
            }
        }
    }
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(
        (
            rows[0].input_tokens,
            rows[0].cache_read_tokens,
            rows[0].output_tokens
        ),
        (Some(240), Some(200), Some(8))
    );
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn cross_protocol_anthropic_metered_failure_with_only_total_tokens_starts_message_first() {
    let failed_total = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_ant_tot","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"total_tokens":248}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) =
        spawn_chunked_responses_upstream(vec![(0, failed_total.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::messages(
        &hub,
        json!({
            "model": MODEL,
            "max_tokens": 256,
            "stream": true,
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"name": "test_fn", "input_schema": {"type": "object", "properties": {}}}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    let starts: Vec<_> = frames
        .iter()
        .enumerate()
        .filter(|(_, (ev, _))| ev.as_deref() == Some("message_start"))
        .collect();
    assert_eq!(starts.len(), 1, "expected single message_start: {body}");
    let start_idx = starts[0].0;
    let start_val: Value = serde_json::from_str(&starts[0].1.1).unwrap();
    assert_eq!(
        start_val.pointer("/message/usage"),
        Some(&json!({})),
        "must not fabricate input/output splits: {start_val}"
    );
    let delta_idx = frames
        .iter()
        .position(|(ev, _)| ev.as_deref() == Some("message_delta"))
        .expect("expected message_delta frame");
    assert!(
        start_idx < delta_idx,
        "message_start must precede message_delta: {body}"
    );
    let delta_val: Value = serde_json::from_str(&frames[delta_idx].1).unwrap();
    assert_eq!(delta_val.pointer("/usage/total_tokens"), Some(&json!(248)));
    assert!(delta_val.pointer("/usage/input_tokens").is_none());
    assert!(delta_val.pointer("/usage/output_tokens").is_none());
    assert!(frames.iter().any(|(ev, _)| ev.as_deref() == Some("error")));
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(rows[0].output_tokens, None);
    assert_ne!(rows[0].input_tokens, Some(248));
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn same_chunk_error_before_usage_prevents_retry_native_responses() {
    let chunk = format!(
        "event: error\ndata: {}\n\nevent: response.in_progress\ndata: {}\n\n",
        json!({"type":"error","code":null,"message":RESPONSES_TOOLS,"param":null}),
        json!({"type":"response.in_progress","response":{"id":"resp_err_then_use","status":"in_progress","usage":{"input_tokens":240}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, chunk.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::responses(&hub, with_tools()).await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    assert!(
        body.contains("event: error") || body.contains("\"error\""),
        "{body}"
    );
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(rows[0].input_tokens, Some(240));
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn same_chunk_error_before_usage_prevents_retry_cross_protocol() {
    let chunk = format!(
        "event: error\ndata: {}\n\nevent: response.in_progress\ndata: {}\n\n",
        json!({"type":"error","code":null,"message":RESPONSES_TOOLS,"param":null}),
        json!({"type":"response.in_progress","response":{"id":"resp_xp_err_use","status":"in_progress","usage":{"input_tokens":240,"output_tokens":8}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, chunk.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    assert!(body.contains("\"error\""), "{body}");
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(
        (rows[0].input_tokens, rows[0].output_tokens),
        (Some(240), Some(8))
    );
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn cross_protocol_eof_incomplete_without_trailing_blank_line_preserves_stop_reason_and_usage()
{
    for (is_anthropic, reason, chat_stop, anth_stop) in [
        (false, "max_output_tokens", "length", "max_tokens"),
        (false, "content_filter", "content_filter", "end_turn"),
        (true, "max_output_tokens", "length", "max_tokens"),
        (true, "content_filter", "content_filter", "end_turn"),
    ] {
        let incomplete_no_blank = format!(
            "event: response.incomplete\ndata: {}",
            json!({
                "type": "response.incomplete",
                "response": {
                    "id": "resp_eof_inc",
                    "status": "incomplete",
                    "incomplete_details": {"reason": reason},
                    "output": [],
                    "usage": {"input_tokens": 100, "output_tokens": 0}
                }
            })
        );
        let hub = spawn_akhub().await;
        let (a_url, a_hits) =
            spawn_chunked_responses_upstream(vec![(0, incomplete_no_blank.into_bytes())]).await;
        let b = FakeUpstream::spawn().await;
        wire_target(
            &hub,
            TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
        )
        .await;
        wire_target(
            &hub,
            TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
        )
        .await;
        let reply = if is_anthropic {
            common::messages(
                &hub,
                json!({
                    "model": MODEL,
                    "max_tokens": 256,
                    "stream": true,
                    "messages": [{"role": "user", "content": "hello"}]
                }),
            )
            .await
        } else {
            common::chat(
                &hub,
                json!({
                    "model": MODEL,
                    "stream": true,
                    "messages": [{"role": "user", "content": "hello"}]
                }),
            )
            .await
        };
        let body = reply.text().await.unwrap();
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            b.requests(),
            0,
            "is_anthropic={is_anthropic} reason={reason}"
        );
        assert!(!body.contains("\"error\""), "unexpected error: {body}");
        let frames = parse_sse_frames(&body);
        if is_anthropic {
            let starts: Vec<_> = frames
                .iter()
                .enumerate()
                .filter(|(_, (ev, _))| ev.as_deref() == Some("message_start"))
                .collect();
            assert_eq!(
                starts.len(),
                1,
                "expected single message_start for reason={reason}: {body}"
            );
            let start_idx = starts[0].0;
            let delta_idx = frames.iter().position(|(ev, data)| {
                ev.as_deref() == Some("message_delta")
                    && serde_json::from_str::<Value>(data).ok().is_some_and(|v| {
                        v.pointer("/delta/stop_reason").and_then(Value::as_str) == Some(anth_stop)
                    })
            });
            let stop_idx = frames
                .iter()
                .position(|(ev, _)| ev.as_deref() == Some("message_stop"));
            let (Some(d), Some(s)) = (delta_idx, stop_idx) else {
                panic!("missing message_delta({anth_stop})/message_stop: {body}");
            };
            assert!(
                start_idx < d && d < s,
                "expected message_start -> message_delta -> message_stop: {body}"
            );
        } else {
            assert!(
                frames.iter().any(|(_, data)| {
                    serde_json::from_str::<Value>(data).ok().is_some_and(|v| {
                        v.pointer("/choices/0/finish_reason")
                            .and_then(Value::as_str)
                            == Some(chat_stop)
                    })
                }),
                "missing finish_reason={chat_stop}: {body}"
            );
            assert!(
                frames.iter().any(|(_, data)| data == "[DONE]"),
                "missing [DONE]: {body}"
            );
        }
        hub.state.recorder.flush().await;
        let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].error_code, None,
            "is_anthropic={is_anthropic} reason={reason}"
        );
        assert_eq!(rows[0].input_tokens, Some(100));
    }
}

#[tokio::test]
async fn same_chunk_error_then_no_blank_usage_prevents_retry_cross_protocol() {
    let chunk = format!(
        "event: error\ndata: {}\n\nevent: response.in_progress\ndata: {}",
        json!({"type":"error","code":null,"message":RESPONSES_TOOLS,"param":null}),
        json!({"type":"response.in_progress","response":{"id":"resp_xp_noblank_err","status":"in_progress","usage":{"input_tokens":240,"output_tokens":8}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, chunk.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    assert!(body.contains("\"error\""), "{body}");
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(
        (rows[0].input_tokens, rows[0].output_tokens),
        (Some(240), Some(8))
    );
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn same_chunk_empty_completed_then_no_blank_usage_prevents_retry_cross_protocol() {
    let chunk = format!(
        "event: response.completed\ndata: {}\n\nevent: response.usage\ndata: {}",
        json!({"type":"response.completed","response":{"id":"resp_xp_noblank_done","status":"completed","output":[]}}),
        json!({"type":"response.usage","usage":{"input_tokens":240,"output_tokens":8}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, chunk.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    let err_idx = frames
        .iter()
        .position(|(ev, data)| {
            ev.as_deref() == Some("error")
                || serde_json::from_str::<Value>(data)
                    .ok()
                    .is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()))
        })
        .expect("expected error frame");
    for (_, data) in &frames[..err_idx] {
        assert_ne!(data, "[DONE]");
        if let Ok(v) = serde_json::from_str::<Value>(data)
            && let Some(choices) = v.get("choices").and_then(Value::as_array)
        {
            for choice in choices {
                assert!(choice.get("finish_reason").is_none_or(Value::is_null));
            }
        }
    }
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(
        (rows[0].input_tokens, rows[0].output_tokens),
        (Some(240), Some(8))
    );
    assert!(rows[0].first_token_ms.is_none());
}

#[tokio::test]
async fn nonstreaming_empty_completed_responses_with_usage_is_metered_and_not_retried() {
    let hub = spawn_akhub().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    for (name, url, priority) in [("route-a", &a.base_url, 90), ("route-b", &b.base_url, 50)] {
        wire_target(
            &hub,
            TargetSpec::new(name, url, RESPONSES, MODEL, MODEL, priority),
        )
        .await;
    }
    a.fallback(Behavior::Json(
        200,
        json!({
            "id": "resp_ns_empty_metered",
            "object": "response",
            "status": "completed",
            "output": [],
            "usage": {
                "input_tokens": 240,
                "input_tokens_details": {"cached_tokens": 200},
                "output_tokens": 8
            }
        }),
    ));
    let metered = common::responses(
        &hub,
        json!({"model": MODEL, "stream": false, "input": "hi"}),
    )
    .await;
    assert_eq!(b.requests(), 0);
    assert_eq!(a.requests(), 1);
    assert!(!metered.status().is_success());
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_protocol_error")
    );
    assert_eq!(
        (
            rows[0].input_tokens,
            rows[0].cache_read_tokens,
            rows[0].output_tokens
        ),
        (Some(240), Some(200), Some(8))
    );

    a.fallback(Behavior::Json(
        200,
        json!({
            "id": "resp_ns_empty_unmetered",
            "object": "response",
            "status": "completed",
            "output": []
        }),
    ));
    let switched = common::responses(
        &hub,
        json!({"model": MODEL, "stream": false, "input": "hi"}),
    )
    .await;
    assert_eq!(switched.status(), 200);
    assert_eq!(b.requests(), 1);
}

#[tokio::test]
async fn cross_protocol_anthropic_content_before_late_in_progress_emits_single_message_start() {
    let delta = format!(
        "event: response.output_text.delta\ndata: {}\n\n",
        json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hello"})
    );
    let late_in_progress = format!(
        "event: response.in_progress\ndata: {}\n\n",
        json!({"type":"response.in_progress","response":{"id":"resp_late_start","model":MODEL,"status":"in_progress"}})
    );
    let completed = format!(
        "event: response.completed\ndata: {}\n\n",
        json!({
            "type":"response.completed",
            "response":{
                "id":"resp_late_start",
                "status":"completed",
                "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}],
                "usage":{"input_tokens":20,"output_tokens":4}
            }
        })
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
        (0, delta.into_bytes()),
        (5, late_in_progress.into_bytes()),
        (10, completed.into_bytes()),
    ])
    .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::messages(
        &hub,
        json!({
            "model": MODEL,
            "max_tokens": 256,
            "stream": true,
            "messages": [{"role": "user", "content": "hello"}]
        }),
    )
    .await;
    let body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    let frames = parse_sse_frames(&body);
    let starts: Vec<_> = frames
        .iter()
        .enumerate()
        .filter(|(_, (ev, _))| ev.as_deref() == Some("message_start"))
        .collect();
    assert_eq!(starts.len(), 1, "expected single message_start: {body}");
    let content_idx = frames
        .iter()
        .position(|(ev, _)| ev.as_deref() == Some("content_block_delta"))
        .expect("expected content_block_delta");
    assert!(starts[0].0 < content_idx, "{body}");
}

#[tokio::test]
async fn same_chunk_explicit_null_cached_tokens_revokes_prior_cache_read() {
    let chunk = format!(
        "event: response.failed\ndata: {}\n\nevent: response.usage\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_null_cache","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"output_tokens":8,"input_tokens_details":{"cached_tokens":200}}}}),
        json!({"type":"response.usage","usage":{"input_tokens_details":{"cached_tokens":null}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![(0, chunk.into_bytes())]).await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        }),
    )
    .await;
    let _body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(rows[0].input_tokens, Some(240));
    assert_eq!(rows[0].output_tokens, Some(8));
    assert_eq!(rows[0].cache_read_tokens, None);
}

#[tokio::test]
async fn trailing_usage_invalid_cache_read_revokes_earlier_emitted_cache_read() {
    let failed = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"resp_inv_cache","status":"failed","error":{"message":RESPONSES_TOOLS},"usage":{"input_tokens":240,"input_tokens_details":{"cached_tokens":200}}}})
    );
    let trailing = format!(
        "event: response.usage\ndata: {}\n\n",
        json!({"type":"response.usage","usage":{"input_tokens":240,"output_tokens":8,"input_tokens_details":{"cached_tokens":300}}})
    );
    let hub = spawn_akhub().await;
    let (a_url, a_hits) = spawn_chunked_responses_upstream(vec![
        (0, failed.into_bytes()),
        (50, trailing.into_bytes()),
    ])
    .await;
    let b = FakeUpstream::spawn().await;
    wire_target(
        &hub,
        TargetSpec::new("route-a", &a_url, RESPONSES, MODEL, MODEL, 90),
    )
    .await;
    wire_target(
        &hub,
        TargetSpec::new("route-b", &b.base_url, RESPONSES, MODEL, MODEL, 50),
    )
    .await;
    let reply = common::chat(
        &hub,
        json!({
            "model": MODEL,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "test_fn", "parameters": {"type": "object", "properties": {}}}}]
        }),
    )
    .await;
    let _body = reply.text().await.unwrap();
    assert_eq!(a_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(b.requests(), 0);
    hub.state.recorder.flush().await;
    let rows = hub.state.store.list_request_records(5, 0).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].error_code.is_some());
    assert_eq!(rows[0].input_tokens, Some(240));
    assert_eq!(rows[0].output_tokens, Some(8));
    assert_eq!(rows[0].cache_read_tokens, None);
}
