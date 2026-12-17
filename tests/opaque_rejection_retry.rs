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
