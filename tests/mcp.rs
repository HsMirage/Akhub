//! 通过真实 HTTP 验证 AI 凭据、工具发现、分组隔离和乐观锁。
mod common;

use akhub::domain::Protocol;
use common::{Akhub, FakeUpstream, TargetSpec, spawn_akhub, wire_target};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use std::net::SocketAddr;

struct Lab {
    hub: Akhub,
    http: Client,
    base: String,
    cookie: String,
}

impl Lab {
    async fn new() -> Self {
        let hub = spawn_akhub().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let api = akhub::server::router(hub.state.clone())
            .into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
        let cookie = format!(
            "akhub_session={}",
            hub.state.sessions.create("operator").unwrap()
        );
        Self {
            hub,
            http: Client::new(),
            base,
            cookie,
        }
    }

    fn admin(&self, method: reqwest::Method, path: &str) -> RequestBuilder {
        self.http
            .request(method, format!("{}/admin/api/{path}", self.base))
            .header("cookie", &self.cookie)
            .header("x-akhub-csrf", "1")
            .header("x-akhub-config-version", self.hub.state.config.version())
    }

    async fn issue(&self, access: &str, group: Option<&str>) -> Value {
        let resp = self
            .admin(reqwest::Method::POST, "mcp/clients")
            .json(&json!({"name":"test","access":access,"group_id":group,"days":7}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers()["cache-control"], "no-store");
        resp.json().await.unwrap()
    }

    fn rpc(&self, token: &str, method: &str, params: Value) -> RequestBuilder {
        self.http
            .post(format!("{}/mcp", self.base))
            .bearer_auth(token)
            .header("accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2025-11-25")
            .json(&json!({"jsonrpc":"2.0","id":11,"method":method,"params":params}))
    }

    async fn call(&self, token: &str, name: &str, args: Value) -> Value {
        let r = self
            .rpc(token, "tools/call", json!({"name":name,"arguments":args}))
            .send()
            .await
            .unwrap();
        let status = r.status();
        let body = r.text().await.unwrap();
        assert!(status.is_success(), "{status} / {name} {body}");
        assert!(!body.contains(token));
        assert!(!body.contains(&self.hub.key));
        serde_json::from_str(&body).unwrap()
    }
}

#[tokio::test]
async fn mcp_credentials_require_admin_csrf_and_are_isolated_revocable_and_not_exported() {
    let lab = Lab::new().await;
    let url = format!("{}/admin/api/mcp/clients", lab.base);
    let payload = json!({"name":"test","days":7});
    let unauth = lab.http.post(&url).json(&payload).send().await.unwrap();
    assert_eq!(unauth.status(), 401);
    let nocheck = lab
        .http
        .post(&url)
        .header("cookie", &lab.cookie)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(nocheck.status(), 403);
    for body in [
        json!({"name":"test","days":91}),
        json!({"name":"x","access":"manage","days":5}),
        json!({"name":"x","days":1,"group_id":"missing"}),
    ] {
        let r = lab
            .admin(reqwest::Method::POST, "mcp/clients")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 400);
    }
    let entry = lab.issue("read", None).await;
    let token = entry["token"].as_str().unwrap();
    let id = entry["client"]["id"].as_str().unwrap();
    assert!(token.starts_with("akhmcp_"));
    assert_eq!(entry["client"]["origin"], lab.base);
    let records = lab
        .admin(reqwest::Method::GET, "mcp/clients")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(records.contains(id));
    assert!(!records.contains(token) && !records.contains("digest"));
    let stored = lab
        .hub
        .state
        .store
        .app_setting(akhub::security::keyring::MCP_CLIENTS_KEY)
        .await
        .unwrap()
        .unwrap();
    assert!(!stored.contains(token));
    let backup = lab.hub.state.store.backup_app_settings().await.unwrap();
    assert!(
        !backup
            .iter()
            .any(|v| v["key"] == akhub::security::keyring::MCP_CLIENTS_KEY)
    );
    for key in ["invalid", &lab.hub.key] {
        assert_eq!(
            lab.rpc(key, "tools/list", json!({}))
                .header("cookie", &lab.cookie)
                .send()
                .await
                .unwrap()
                .status(),
            401
        );
    }
    assert_eq!(
        lab.rpc(token, "tools/list", json!({}))
            .header("origin", "https://untrusted.invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        lab.http
            .post(format!("{}/mcp?test=unused", lab.base))
            .bearer_auth(token)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert!(
        !lab.rpc(token, "tools/list", json!({}))
            .header("host", "unknown.invalid")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert_eq!(
        lab.rpc(token, "ping", json!({"text":"a".repeat(20000)}))
            .send()
            .await
            .unwrap()
            .status(),
        413
    );
    let init=lab.rpc(token,"initialize",json!({"protocolVersion":"2025-11-25","clientInfo":{"name":"console","version":"1"},"capabilities":{}})).send().await.unwrap();
    assert_eq!(init.status(), 200);
    let j: Value = init.json().await.unwrap();
    assert_eq!(j["result"]["serverInfo"]["name"], "akhub");
    let tools: Value = lab
        .rpc(token, "tools/list", json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names = tools["result"]["tools"].as_array().expect("tools/list");
    assert_eq!(names.len(), 9);
    assert!(
        names
            .iter()
            .all(|t| t["annotations"]["readOnlyHint"] == true)
    );
    let data = lab.call(token, "akhub_groups", json!({})).await;
    assert!(
        data["result"]["structuredContent"]["total"]
            .as_u64()
            .unwrap()
            >= 1
    );
    assert!(!data.to_string().contains("key_"));
    let denied=lab.call(token,"akhub_apply_preset",json!({"group_id":lab.hub.group_id,"preset":"cache","confirm":true,"expected_revision":lab.hub.state.config.version()})).await;
    assert!(denied.get("error").is_some());
    assert_eq!(
        lab.admin(reqwest::Method::DELETE, &format!("mcp/clients/{id}"))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(
        lab.rpc(token, "tools/list", json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn mcp_management_has_exact_scope_preview_conflict_protection_and_audit() {
    let lab = Lab::new().await;
    let g = &lab.hub.group_id;
    let up = FakeUpstream::spawn().await;
    let target = wire_target(
        &lab.hub,
        TargetSpec::new(
            "local",
            &up.base_url,
            Protocol::OpenAiChat,
            "fixture",
            "fixture",
            10,
        ),
    )
    .await;
    let other = lab
        .admin(reqwest::Method::POST, "groups")
        .json(&json!({"name":"another","multiplier_limit":"1"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let other_id = other["group"]["id"].as_str().unwrap();
    let grant = lab.issue("manage", Some(g)).await;
    let token = grant["token"].as_str().unwrap();
    let tools = lab
        .rpc(token, "tools/list", json!({}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 11);
    let v = lab.hub.state.config.version();
    for (name, args) in [
        ("akhub_status", json!({})),
        ("akhub_groups", json!({})),
        ("akhub_accounts", json!({})),
        ("akhub_models", json!({})),
        ("akhub_routing", json!({"model":"fixture"})),
        ("akhub_traffic", json!({"model":"fixture"})),
        ("akhub_requests", json!({})),
        ("akhub_cost", json!({})),
    ] {
        let r = lab.call(token, name, args).await;
        let y = &r["result"]["structuredContent"];
        assert!(
            y.is_object() && r["result"]["isError"] != true,
            "{name}: {r}"
        );
        assert!(!r.to_string().contains(other_id));
        assert!(!r.to_string().contains(&up.base_url));
        if name == "akhub_status" {
            assert!(y.get("summary").is_none())
        }
        if name == "akhub_groups" {
            assert_eq!(y["total"], 1)
        }
        if name == "akhub_routing" {
            let item = &y["items"][0];
            assert_eq!(item["account_id"], target.account_id);
            assert!(item["score_signals"]["protocol"].is_string());
            assert!(item["score_signals"]["streaming"].is_boolean());
            assert_eq!(item["active_dimensions"]["throughput"], false);
            assert_eq!(item["perf_warm"], false);
            assert_eq!(item["speed_samples"], 0.0);
            assert_eq!(item["speed_warm"], false);
        }
    }
    for name in [
        "akhub_accounts",
        "akhub_models",
        "akhub_cost",
        "akhub_requests",
    ] {
        let r = lab.call(token, name, json!({"group_id":other_id})).await;
        assert_eq!(r["result"]["structuredContent"]["status"], 403);
    }
    let preview = lab
        .call(token, "akhub_preview_preset", json!({"preset":"cache"}))
        .await;
    assert_eq!(
        preview["result"]["structuredContent"]["proposed"]["cache_hit"],
        40
    );
    assert_eq!(lab.hub.state.config.version(), v);
    let apply = |group: &str, confirmed: bool| json!({"preset":"cache","group_id":group,"expected_revision":v,"confirm":confirmed});
    for params in [apply(g, false), apply(other_id, true)] {
        let r = lab.call(token, "akhub_apply_preset", params).await;
        assert_eq!(r["result"]["isError"], true);
        assert_eq!(lab.hub.state.config.version(), v);
    }
    let changed = lab.call(token, "akhub_apply_preset", apply(g, true)).await;
    assert_eq!(changed["result"]["structuredContent"]["revision"], v + 1);
    let stale = lab.call(token, "akhub_apply_preset", apply(g, true)).await;
    assert_eq!(stale["result"]["structuredContent"]["status"], 409);
    assert_eq!(
        lab.hub
            .state
            .config
            .current()
            .group_by_id(g)
            .unwrap()
            .group
            .weights
            .cache_hit,
        40
    );
    assert_eq!(
        lab.hub
            .state
            .config
            .current()
            .group_by_id(other_id)
            .unwrap()
            .group
            .weights
            .cache_hit,
        20
    );
    let audit = lab.hub.state.store.recent_audit(12).await.unwrap();
    assert!(
        audit
            .iter()
            .any(|r| r.actor.starts_with("mcp:") && r.action == "mcp_apply_preset")
    );
    let invalid = lab
        .call(
            token,
            "akhub_refresh_multiplier",
            json!({"account_id":target.account_id}),
        )
        .await;
    assert!(invalid["result"]["isError"] == true);
}

#[tokio::test]
async fn mcp_stateless_discovery_and_password_reset_expire_authorizations() {
    let lab = Lab::new().await;
    let grant = lab.issue("read", None).await;
    let token = grant["token"].as_str().unwrap();
    for (method, arg) in [
        ("server/discover", json!({})),
        ("tools/list", json!({})),
        ("tools/call", json!({"name":"akhub_status","arguments":{}})),
    ] {
        let mut params = arg;
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientInfo":{"name":"test-client","version":"1.0.0"},
            "io.modelcontextprotocol/clientCapabilities":{}
        });
        let mut req = lab
            .http
            .post(format!("{}/mcp", lab.base))
            .bearer_auth(token)
            .header("accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2026-07-28")
            .header("Mcp-Method", method);
        if method == "tools/call" {
            req = req.header("Mcp-Name", "akhub_status");
        }
        let r = req
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .unwrap();
        let status = r.status();
        let body = r.text().await.unwrap();
        assert_eq!(status, 200, "{method}: {body}");
        let value: Value = serde_json::from_str(&body).unwrap();
        assert!(value["result"].is_object(), "{method}: {value}");
        if method == "tools/call" {
            assert!(value["result"]["structuredContent"]["summary"].is_object())
        }
    }
    let store = &lab.hub.state.store;
    let key = akhub::security::keyring::MCP_CLIENTS_KEY;
    let mut rows: Value =
        serde_json::from_str(&store.app_setting(key).await.unwrap().unwrap()).unwrap();
    rows[0]["client"]["expires_at"] = json!(akhub::storage::now_unix() - 1);
    store.set_app_setting(key, &rows.to_string()).await.unwrap();
    assert_eq!(
        lab.rpc(token, "ping", json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let second = lab.issue("read", None).await;
    let token = second["token"].as_str().unwrap();
    store
        .create_admin("operator", "fixture-only")
        .await
        .unwrap();
    assert!(
        store
            .update_admin_password("operator", "changed-fixture")
            .await
            .unwrap()
    );
    assert_eq!(
        lab.rpc(token, "ping", json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn mcp_projection_uses_the_same_unmodified_snapshot_as_the_admin_page() {
    use akhub::domain::MultiplierMode;
    let lab = Lab::new().await;
    let group = &lab.hub.group_id;
    let up = FakeUpstream::spawn().await;
    for (i, p) in [("cheap", "0.1"), ("costly", "0.9")] {
        wire_target(
            &lab.hub,
            TargetSpec::new(i, &up.base_url, Protocol::OpenAiChat, "m", "m", 20)
                .multiplier(MultiplierMode::Manual, p),
        )
        .await;
    }
    wire_target(
        &lab.hub,
        TargetSpec::new("backup", &up.base_url, Protocol::OpenAiChat, "m", "m", 90)
            .multiplier(MultiplierMode::Manual, "0.01")
            .backup(),
    )
    .await;
    wire_target(
        &lab.hub,
        TargetSpec::new("low", &up.base_url, Protocol::OpenAiChat, "m", "m", 5)
            .multiplier(MultiplierMode::Manual, "0.02"),
    )
    .await;
    let grant = lab.issue("read", Some(group)).await;
    let token = grant["token"].as_str().unwrap();
    let version = lab.hub.state.config.version();
    let coverage = lab.call(token, "akhub_models", json!({})).await;
    let model = &coverage["result"]["structuredContent"]["items"][0];
    assert_eq!(model["listed"], true);
    assert_eq!(model["available_primary_accounts"], 3);
    assert_eq!(model["available_backup_accounts"], 1);
    assert_eq!(model["available_api_origins"], 1);
    let x = lab
        .call(
            token,
            "akhub_preview_preset",
            json!({"model":"m","preset":"cost"}),
        )
        .await;
    let preview = &x["result"]["structuredContent"]["routing"];
    assert_eq!(preview["total"], 2, "{x}");
    assert_eq!(preview["priority"], 20);
    assert_eq!(preview["backup"], false);
    assert_eq!(preview["api_origins"], 1);
    assert!(!x.to_string().contains(&up.base_url));
    let rows = preview["items"].as_array().unwrap();
    assert!(rows[0]["proposed"].as_f64().unwrap() > rows[0]["current"].as_f64().unwrap());
    for key in ["proposed", "current"] {
        let sum: f64 = rows.iter().map(|r| r[key].as_f64().unwrap()).sum();
        assert!((sum - 1.0).abs() < 0.001);
    }
    let path = format!(
        "groups/{group}/routing-preview?model=m&multiplier=50&reliability=15&cache_hit=15&throughput=10&first_token=10"
    );
    let report: Value = lab
        .admin(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(&report, preview);
    assert_eq!(lab.hub.state.config.version(), version);
    assert_eq!(up.requests(), 0);
    let bad = path.replace("multiplier=50", "multiplier=4294967295");
    assert_eq!(
        lab.admin(reqwest::Method::GET, &bad)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
}

#[tokio::test]
async fn mcp_recovered_includes_endpoint_changes_without_inflating_dispatches() {
    for preferred in [Protocol::OpenAiChat, Protocol::OpenAiResponses] {
        let lab = Lab::new().await;
        let up = FakeUpstream::spawn().await;
        wire_target(
            &lab.hub,
            TargetSpec::new("front", &up.base_url, preferred, "demo", "demo", 50),
        )
        .await;
        let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
        let token = grant["token"].as_str().unwrap();
        let failures = if preferred == Protocol::OpenAiChat {
            0
        } else {
            2
        };
        let input = json!({"model":"demo","input":"hi","stream":failures > 0});
        up.script((0..failures).map(|_| common::Behavior::Status(404, None)));
        for _ in 0..failures {
            let response = common::responses(&lab.hub, input.clone()).await;
            assert_eq!(response.status(), 503);
            response.bytes().await.unwrap();
        }
        up.script([common::Behavior::HangThenJson(
            404,
            json!({"error":"missing"}),
        )]);
        let (response, ()) = tokio::join!(common::responses(&lab.hub, input), async {
            up.wait_for_requests(failures + 1).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            up.release();
        });
        assert_eq!(response.status(), 200);
        let body = response.text().await.unwrap();
        if failures > 0 {
            assert!(body.contains("response.completed"));
        }
        lab.hub.state.recorder.flush().await;
        let rows = lab
            .call(
                token,
                "akhub_requests",
                json!({"status":"recovered","include_attempts":true}),
            )
            .await;
        let records = &rows["result"]["structuredContent"];
        assert_eq!(records["total"], 1, "{preferred:?}: {records}");
        let r = &records["items"][0];
        assert_eq!(r["attempts"], 1);
        assert_eq!(r["effort_retries"], 0);
        assert_eq!(r["recovered"], true);
        assert_eq!(r["attempts_detail"].as_array().unwrap().len(), 2);
        let steps = &r["attempts_detail"];
        assert_eq!(steps[0]["upstream_status"], 404);
        assert_eq!(steps[0]["endpoint"], "responses");
        assert_eq!(steps[0]["outcome"], "missing_endpoint");
        assert_eq!(steps[1]["upstream_status"], 200);
        assert_eq!(steps[1]["endpoint"], "chat_completions");
        assert_eq!(steps[1]["outcome"], "ok");
        let first = steps[0]["duration_ms"].as_u64().unwrap();
        let last = steps[1]["duration_ms"].as_u64().unwrap();
        assert!(first >= 40);
        assert!(first + last <= r["duration_ms"].as_u64().unwrap(), "{r}");
        let traffic = lab
            .call(token, "akhub_traffic", json!({"model":"demo"}))
            .await;
        let data = &traffic["result"]["structuredContent"];
        assert_eq!(data["dispatched"], failures + 1);
        assert_eq!(data["accounts"][0]["final_success"], 1);
        let cost = lab.call(token, "akhub_cost", json!({})).await;
        assert_eq!(
            cost["result"]["structuredContent"]["items"][0]["requests"],
            1
        );
    }
}

#[tokio::test]
async fn recovered_attempts_keep_only_the_confirmed_refusal_category() {
    for (status, payload, outcome) in [
        (
            403,
            json!({"error":{"code":"GROUP_DISABLED","message":"internal detail"}}),
            "group_denied",
        ),
        (
            403,
            json!({"code":"MODEL_NOT_ALLOWED","message":"internal detail"}),
            "model_denied",
        ),
        (
            403,
            json!({"error":{"message":"internal detail GROUP_DISABLED"}}),
            "access_denied",
        ),
        (
            403,
            json!({"error":{"code":"unknown","message":"internal detail"}}),
            "access_denied",
        ),
        (
            403,
            json!({"error":{"code":"insufficient_quota"}}),
            "quota_exhausted",
        ),
        (
            403,
            json!({"error":{"code":"rate_limit_exceeded"}}),
            "rate_limited",
        ),
        (
            403,
            json!({"code":"GROUP_DISABLED", "error":{"type":"insufficient_quota"}}),
            "access_denied",
        ),
        (
            400,
            json!({"error":{"message":"The request could not be processed. Please check the message history."}}),
            "history_unreadable",
        ),
        (
            422,
            json!({"error":{"message":"Audio input is not supported by this model."}}),
            "modality_rejected",
        ),
        (
            400,
            json!({"error":{"message":"invalid signature in thinking block: internal detail"}}),
            "history_rejected",
        ),
    ] {
        let lab = Lab::new().await;
        let first = FakeUpstream::spawn().await;
        let next = FakeUpstream::spawn().await;
        first.fallback(common::Behavior::Json(status, payload));
        for (name, service, priority) in [("front", &first, 50), ("second", &next, 10)] {
            wire_target(
                &lab.hub,
                TargetSpec::new(
                    name,
                    &service.base_url,
                    Protocol::OpenAiChat,
                    "demo",
                    "m",
                    priority,
                ),
            )
            .await;
        }
        let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
        let token = grant["token"].as_str().unwrap();
        let response = common::chat(
            &lab.hub,
            json!({"model":"demo","messages":[{"role":"user","content":"private prompt"}]}),
        )
        .await;
        assert_eq!(response.status(), 200);
        assert_eq!((first.requests(), next.requests()), (1, 1));
        lab.hub.state.recorder.flush().await;
        let details = lab
            .call(
                token,
                "akhub_requests",
                json!({"status":"recovered","include_attempts":true}),
            )
            .await;
        let steps = &details["result"]["structuredContent"]["items"][0]["attempts_detail"];
        assert_eq!(steps[0]["outcome"], outcome);
        assert_eq!(steps[0]["upstream_status"], status);
        assert_eq!(steps[1]["outcome"], "ok");
        let serialized = details.to_string();
        for private in [
            "private prompt",
            "internal detail",
            "GROUP_DISABLED",
            "MODEL_NOT_ALLOWED",
            first.base_url.as_str(),
            token,
        ] {
            assert!(!serialized.contains(private));
        }
    }
}

#[tokio::test]
async fn mcp_attempts_are_opt_in_ordered_and_omit_private_data() {
    let lab = Lab::new().await;
    let first = FakeUpstream::spawn().await;
    first.fallback(common::Behavior::Status(503, Some(10)));
    let second = FakeUpstream::spawn().await;
    let a = wire_target(
        &lab.hub,
        TargetSpec::new(
            "front",
            &first.base_url,
            Protocol::OpenAiChat,
            "demo",
            "m",
            50,
        ),
    )
    .await;
    let b = wire_target(
        &lab.hub,
        TargetSpec::new(
            "second",
            &second.base_url,
            Protocol::OpenAiChat,
            "demo",
            "m",
            10,
        ),
    )
    .await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let response = lab
        .http
        .post(format!("{}/v1/chat/completions", lab.base))
        .bearer_auth(&lab.hub.key)
        .json(
            &json!({"model":"demo","messages":[{"role":"user","content":"fixture-private-text"}]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    lab.hub.state.recorder.flush().await;
    let basic = lab
        .call(token, "akhub_requests", json!({"status":"recovered"}))
        .await;
    let row = &basic["result"]["structuredContent"]["items"][0];
    assert_eq!(row["attempts"], 2);
    assert!(row.get("attempts_detail").is_none());
    assert_eq!(row["recovered"], true);
    let detail = lab
        .call(
            token,
            "akhub_requests",
            json!({"status":"recovered","include_attempts":true}),
        )
        .await;
    let item = &detail["result"]["structuredContent"]["items"][0];
    assert_eq!(item["omitted_attempts"], 0);
    let events = item["attempts_detail"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["account_id"], a.account_id);
    assert_eq!(events[0]["upstream_status"], 503);
    assert_eq!(events[0]["endpoint"], "chat_completions");
    assert_eq!(events[1]["account_id"], b.account_id);
    assert_eq!(events[1]["upstream_status"], 200);
    assert_eq!(events[1]["outcome"], "ok");
    let text = detail.to_string();
    for private in [
        "fixture-private-text",
        "key_id",
        "key_label",
        a.api_key.as_str(),
        b.api_key.as_str(),
        first.base_url.as_str(),
        second.base_url.as_str(),
    ] {
        assert!(!text.contains(private));
    }
}

#[tokio::test]
async fn mcp_accounts_return_confirmed_billing_codes_without_provider_text_or_key_data() {
    use akhub::domain::MultiplierMode;
    let lab = Lab::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let first = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let api = axum::Router::new().route(
        "/v1/sub2api/billing",
        axum::routing::get(move || {
            let first = first.clone();
            async move {
                if !first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    return (
                        axum::http::StatusCode::BAD_GATEWAY,
                        axum::Json(json!({"error":"temporary"})),
                    );
                }
                (
                    axum::http::StatusCode::FORBIDDEN,
                    axum::Json(json!({
                        "error":{"code":"GROUP_DELETED","message":"private-billing-response"}
                    })),
                )
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
    let target = wire_target(
        &lab.hub,
        TargetSpec::new(
            "billing",
            &base,
            Protocol::OpenAiChat,
            "example",
            "example",
            50,
        )
        .multiplier(MultiplierMode::Sub2Api, "0.2"),
    )
    .await;
    let grant = lab.issue("manage", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let refresh = lab
        .call(
            token,
            "akhub_refresh_multiplier",
            json!({"account_id":target.account_id}),
        )
        .await;
    assert_eq!(refresh["result"]["structuredContent"]["status"], 502);
    let report = lab.call(token, "akhub_accounts", json!({})).await;
    let account = &report["result"]["structuredContent"]["items"][0];
    assert_eq!(account["billing_rejection"], "GROUP_DELETED");
    assert_eq!(account["enabled_keys"], 1);
    assert_eq!(account["invalid_keys"], 0);
    assert_eq!(account["multiplier_status"], "multiplier_unknown");
    assert!(account["effective_multiplier"].is_null());
    let state = &lab.hub.state;
    let original = state
        .store
        .account(&target.account_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        akhub::multiplier::refresh::refresh_account_now(state, &original)
            .await
            .is_err()
    );
    let restored = lab.call(token, "akhub_accounts", json!({})).await;
    assert_eq!(
        restored["result"]["structuredContent"]["items"][0]["billing_rejection"],
        "GROUP_DELETED"
    );
    let persisted = state.store.list_multiplier_snapshots().await.unwrap();
    assert!(
        persisted[0]
            .last_error
            .as_deref()
            .unwrap()
            .contains("GROUP_DELETED")
    );
    for response in [report, refresh, restored] {
        let text = response.to_string();
        for sensitive in [
            base.as_str(),
            target.api_key.as_str(),
            "private-billing-response",
            "credential_digest",
        ] {
            assert!(!text.contains(sensitive));
        }
    }
}

#[tokio::test]
async fn mcp_distinguishes_disabled_routes_from_failed_upstream_calls() {
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    let target = wire_target(
        &lab.hub,
        TargetSpec::new(
            "disabled",
            &up.base_url,
            Protocol::OpenAiChat,
            "demo",
            "demo",
            10,
        ),
    )
    .await;
    lab.admin(
        reqwest::Method::PATCH,
        &format!("accounts/{}", target.account_id),
    )
    .json(&json!({"enabled":false}))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let response = lab
        .http
        .post(format!("{}/v1/chat/completions", lab.base))
        .bearer_auth(&lab.hub.key)
        .json(&json!({"model":"demo","messages":[{"role":"user","content":"local-only"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    lab.hub.state.recorder.flush().await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let report = lab
        .call(token, "akhub_requests", json!({"model":"demo"}))
        .await;
    let row = &report["result"]["structuredContent"]["items"][0];
    assert_eq!(row["error_code"], "no_eligible_target");
    assert_eq!(row["all_candidates_disabled"], true);
    assert_eq!(row["scheduled"], false);
    assert_eq!(row["attempts"], 0);
    let models = lab.call(token, "akhub_models", json!({})).await;
    assert_eq!(
        models["result"]["structuredContent"]["items"][0]["listed"],
        false
    );
    assert!(row["first_account_id"].is_null());
    assert!(!report.to_string().contains("local-only"));
    assert_eq!(up.requests(), 0);
}

#[tokio::test]
async fn mcp_refresh_is_limited_and_never_returns_upstream_secrets() {
    use akhub::domain::MultiplierMode;
    let lab = Lab::new().await;
    let group = &lab.hub.group_id;
    let up = FakeUpstream::spawn().await;
    up.set_billing(Some(json!({"object":"billing","version":1,"scope":"key","effective_multiplier":0.4,"observed_at":1700000000})));
    let target = wire_target(
        &lab.hub,
        TargetSpec::new("test", &up.base_url, Protocol::OpenAiChat, "m", "m", 20)
            .multiplier(MultiplierMode::Sub2Api, "0.2"),
    )
    .await;
    let grant = lab.issue("manage", Some(group)).await;
    let token = grant["token"].as_str().unwrap();
    let args = json!({"account_id":target.account_id});
    let a = lab
        .call(token, "akhub_refresh_multiplier", args.clone())
        .await;
    assert_eq!(a["result"]["structuredContent"]["multiplier"], "0.4", "{a}");
    let b = lab.call(token, "akhub_refresh_multiplier", args).await;
    assert_eq!(b["result"]["structuredContent"]["status"], 429);
    assert!(!a.to_string().contains(&up.base_url));
}

#[tokio::test]
async fn mcp_backup_restore_revokes_grants_even_if_group_ids_are_identical() {
    let lab = Lab::new().await;
    let grant = lab.issue("manage", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let content = akhub::security::backup::export_backup(
        &lab.hub.state.store,
        &lab.hub.state.cipher,
        "temporary-backup-example",
    )
    .await
    .unwrap();
    let r=lab.admin(reqwest::Method::POST,"backup/import")
        .json(&json!({"content":String::from_utf8(content).unwrap(),"password":"temporary-backup-example"}))
        .send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        lab.rpc(token, "tools/list", json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn mcp_rejects_another_authority_and_unknown_arguments_and_clamps_report_access() {
    let lab = Lab::new().await;
    let client = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = client["token"].as_str().unwrap();
    let wrong_host = lab
        .rpc(token, "ping", json!({}))
        .header("host", "localhost:9999")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_host.status(), 401);
    let extra = lab
        .call(token, "akhub_groups", json!({"include_secrets":true}))
        .await;
    assert_eq!(extra["error"]["code"], -32602);
    for (name, args) in [
        ("akhub_requests", json!({"minutes":1441})),
        ("akhub_groups", json!({"limit":51})),
        ("akhub_preview_preset", json!({"preset":"custom"})),
    ] {
        let body = lab.call(token, name, args).await;
        assert_eq!(body["result"]["structuredContent"]["status"], 400);
    }
    let other = lab
        .call(
            token,
            "akhub_traffic",
            json!({"group_id":"other","model":"unknown"}),
        )
        .await;
    assert_eq!(other["result"]["structuredContent"]["status"], 403);
    let mut settings = (*lab.hub.state.settings.get()).clone();
    settings.retention_days = 0;
    lab.hub.state.settings.replace(settings);
    let no_logs = lab.call(token, "akhub_requests", json!({})).await;
    assert_eq!(no_logs["result"]["structuredContent"]["status"], 400);
    let cost = lab.call(token, "akhub_cost", json!({})).await;
    assert_eq!(cost["result"]["structuredContent"]["retention_off"], true);
}

async fn pausing_billing() -> (
    String,
    std::sync::Arc<tokio::sync::Semaphore>,
    std::sync::Arc<tokio::sync::Semaphore>,
) {
    let incoming = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let signals = (incoming.clone(), release.clone());
    let routes=axum::Router::new().route("/v1/sub2api/billing",axum::routing::get(move ||{
        let (incoming,release)=signals.clone();
        async move {
            incoming.add_permits(1);
            release.acquire().await.unwrap().forget();
            axum::Json(json!({"object":"billing","version":1,"scope":"key","effective_multiplier":0.4,"observed_at":1700000000}))
        }
    }));
    tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    (base, incoming, release)
}

#[tokio::test]
async fn mcp_inflight_billing_refresh_checks_authority_at_commit() {
    for mode in ["revoked", "expired", "valid"] {
        let lab = Lab::new().await;
        let (base, started, release) = pausing_billing().await;
        let target = wire_target(
            &lab.hub,
            TargetSpec::new("t", &base, Protocol::OpenAiChat, "m", "m", 20)
                .multiplier(akhub::domain::MultiplierMode::Sub2Api, "0.2"),
        )
        .await;
        let grant = lab.issue("manage", Some(&lab.hub.group_id)).await;
        let token = grant["token"].as_str().unwrap();
        let req = lab.rpc(
            token,
            "tools/call",
            json!({"name":"akhub_refresh_multiplier","arguments":{"account_id":target.account_id}}),
        );
        let pending = tokio::spawn(req.send());
        tokio::time::timeout(std::time::Duration::from_secs(5), started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let state = &lab.hub.state;
        match mode {
            "expired" => {
                let key = akhub::security::keyring::MCP_CLIENTS_KEY;
                let mut rows: Value =
                    serde_json::from_str(&state.store.app_setting(key).await.unwrap().unwrap())
                        .unwrap();
                rows[0]["client"]["expires_at"] = json!(akhub::storage::now_unix() - 1);
                state
                    .store
                    .set_app_setting(key, &rows.to_string())
                    .await
                    .unwrap();
            }
            "revoked" => {
                let path = format!("mcp/clients/{}", grant["client"]["id"].as_str().unwrap());
                let revoked = lab
                    .admin(reqwest::Method::DELETE, &path)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(revoked.status(), 204);
            }
            _ => {}
        }
        let before = state
            .runtime
            .multipliers
            .view()
            .get(&target.account_id)
            .map(|e| e.upstream);
        release.add_permits(1);
        let out = pending
            .await
            .unwrap()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let row = &out["result"]["structuredContent"];
        let saved = state.store.list_multiplier_snapshots().await.unwrap();
        let after = state
            .runtime
            .multipliers
            .view()
            .get(&target.account_id)
            .map(|e| e.upstream);
        if mode == "valid" {
            assert_eq!(row["multiplier"], "0.4");
            assert_eq!(saved.len(), 1);
            assert_eq!(after, Some(saved[0].multiplier));
        } else {
            assert_eq!(row["status"], 403, "{mode}");
            assert!(saved.is_empty(), "{mode}");
            assert_eq!(after, before, "{mode}");
        }
    }
}

#[tokio::test]
async fn mcp_model_ids_work_for_redacted_names_and_reject_ambiguous_lookups() {
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    let name = "a-long-model-identifier-20261231-thinking";
    wire_target(
        &lab.hub,
        TargetSpec::new(
            "target",
            &up.base_url,
            Protocol::OpenAiChat,
            name,
            "alias",
            10,
        ),
    )
    .await;
    let answer = lab
        .http
        .post(format!("{}/v1/chat/completions", lab.base))
        .bearer_auth(&lab.hub.key)
        .json(&json!({"model":name,"messages":[{"role":"user","content":"test"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
    lab.hub.state.recorder.flush().await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let list = lab.call(token, "akhub_models", json!({})).await;
    let model = &list["result"]["structuredContent"]["items"][0];
    assert_ne!(model["model"], name);
    let id = model["id"].as_str().unwrap();
    for tool in [
        "akhub_routing",
        "akhub_traffic",
        "akhub_preview_preset",
        "akhub_requests",
    ] {
        let mut args = json!({"model_id":id});
        if tool == "akhub_preview_preset" {
            args["preset"] = json!("balanced");
        }
        if tool == "akhub_requests" {
            args["status"] = json!("all");
        }
        let result = lab.call(token, tool, args.clone()).await;
        let data = &result["result"]["structuredContent"];
        assert_eq!(data.get("routing").unwrap_or(data)["total"], 1, "{tool}");
        assert!(!result.to_string().contains(name));
        let mut both = args.clone();
        both["model"] = json!("alias");
        let rejected = lab.call(token, tool, both).await;
        assert_eq!(rejected["result"]["structuredContent"]["status"], 400);
        args["model_id"] = json!("outside-this-group");
        let missing = lab.call(token, tool, args).await;
        assert_eq!(missing["result"]["structuredContent"]["status"], 404);
    }
    let by_alias = lab
        .call(
            token,
            "akhub_requests",
            json!({"model":"alias","status":"all"}),
        )
        .await;
    assert_eq!(by_alias["result"]["structuredContent"]["total"], 1);
}

#[tokio::test]
async fn mcp_recorded_model_is_exact_when_an_old_name_becomes_a_current_alias() {
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    wire_target(
        &lab.hub,
        TargetSpec::new(
            "account",
            &up.base_url,
            Protocol::OpenAiChat,
            "current",
            "old",
            50,
        ),
    )
    .await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let input = json!({"model":"current","messages":[{"role":"user","content":"hi"}]});
    assert_eq!(common::chat(&lab.hub, input.clone()).await.status(), 200);
    lab.hub.state.recorder.flush().await;
    // 造一份历史请求，当时的原名已成为另一个模型的别名。
    sqlx::query("UPDATE request_records SET logical_model = 'old' WHERE logical_model = 'current'")
        .execute(lab.hub.state.store.pool())
        .await
        .unwrap();
    assert_eq!(common::chat(&lab.hub, input).await.status(), 200);
    lab.hub.state.recorder.flush().await;
    for (args, expected) in [
        (json!({"model":"old","status":"ok"}), "current"),
        (json!({"recorded_model":"old","status":"ok"}), "old"),
    ] {
        let result = lab.call(token, "akhub_requests", args).await;
        let data = &result["result"]["structuredContent"];
        assert_eq!(data["total"], 1, "{result}");
        assert_eq!(data["items"][0]["model"], expected);
    }
    for args in [
        json!({"recorded_model":"old","model":"current"}),
        json!({"recorded_model":"old","model_id":"id"}),
        json!({"recorded_model":"  "}),
    ] {
        let result = lab.call(token, "akhub_requests", args).await;
        assert_eq!(result["result"]["structuredContent"]["status"], 400);
    }
    let denied = lab
        .call(
            token,
            "akhub_requests",
            json!({"recorded_model":"old","group_id":"outside"}),
        )
        .await;
    assert_eq!(denied["result"]["structuredContent"]["status"], 403);
    let routes = lab
        .call(token, "akhub_routing", json!({"model":"old"}))
        .await;
    assert_eq!(routes["result"]["structuredContent"]["total"], 1);
    let traffic = lab
        .call(token, "akhub_traffic", json!({"model":"old"}))
        .await;
    assert_eq!(traffic["result"]["structuredContent"]["dispatched"], 1);
}

#[tokio::test]
async fn half_open_preview_admits_only_a_free_probe_slot() {
    use akhub::domain::Limits;
    use akhub::health::{Caller, Outcome};
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    let a = wire_target(
        &lab.hub,
        TargetSpec::new("main", &up.base_url, Protocol::OpenAiChat, "m", "m", 40),
    )
    .await;
    wire_target(
        &lab.hub,
        TargetSpec::new("spare", &up.base_url, Protocol::OpenAiChat, "m", "m", 90).backup(),
    )
    .await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let query = || {
        lab.call(
            token,
            "akhub_preview_preset",
            json!({"model":"m","preset":"cost"}),
        )
    };
    let health = &lab.hub.state.runtime.health;
    let who = Caller {
        account_id: &a.account_id,
        key_id: None,
        target_id: &a.target_id,
    };
    tokio::time::pause();
    health.try_admit(who, Limits::default(), 0).unwrap().settle(
        Outcome::ServiceUnavailable {
            retry_after: std::time::Duration::from_secs(3),
        },
        None,
    );
    tokio::time::advance(std::time::Duration::from_secs(8)).await;
    tokio::time::resume();
    let check = |value: Value, backup: bool| {
        let routing = &value["result"]["structuredContent"]["routing"];
        assert_eq!(routing["backup"], backup);
        assert_eq!(routing["total"], 1);
        assert_eq!(routing["items"][0]["current"], 1.0);
    };
    assert!(health.check(who, Limits::default()).is_ok());
    check(query().await, false);
    let held = health.try_admit(who, Limits::default(), 0).unwrap();
    assert!(health.check(who, Limits::default()).is_err());
    check(query().await, true);
    held.settle(Outcome::Success, None);
    check(query().await, false);
    assert_eq!(up.requests(), 0);
}

#[tokio::test]
async fn mcp_disconnect_does_not_release_a_running_tools_slot() {
    let lab = Lab::new().await;
    let (base, started, release) = pausing_billing().await;
    let mut ids = vec![];
    for i in 0..12 {
        let t = wire_target(
            &lab.hub,
            TargetSpec::new(
                &format!("slot-{i}"),
                &base,
                Protocol::OpenAiChat,
                "m",
                "m",
                10,
            )
            .multiplier(akhub::domain::MultiplierMode::Sub2Api, "0.2"),
        )
        .await;
        ids.push(t.account_id);
    }
    let grant = lab.issue("manage", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let mut pending = vec![];
    for id in &ids {
        let req = lab.rpc(
            token,
            "tools/call",
            json!({"name":"akhub_refresh_multiplier","arguments":{"account_id":id}}),
        );
        pending.push(tokio::spawn(req.send()));
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), started.acquire_many(12))
        .await
        .unwrap()
        .unwrap()
        .forget();
    let ping = || lab.rpc(token, "ping", json!({})).send();
    let full = ping().await.unwrap();
    assert_eq!(full.status(), 429);
    assert_eq!(full.headers()["retry-after"], "3");
    let disconnected = pending.pop().unwrap();
    disconnected.abort();
    let _ = disconnected.await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let blocked = ping().await.unwrap();
    release.add_permits(12);
    for req in pending {
        assert_eq!(req.await.unwrap().unwrap().status(), 200);
    }
    assert_eq!(blocked.status(), 429);
    assert_eq!(ping().await.unwrap().status(), 200);
}

#[tokio::test]
async fn automatic_catalog_failure_is_visible_without_removing_models_or_exposing_secrets() {
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let account: Value = lab
        .admin(reqwest::Method::POST, "accounts")
        .json(&json!({
            "group_id": lab.hub.group_id, "name": "managed", "base_url": up.base_url,
            "allow_private_network": true, "keys": [{"api_key":"catalog-fixture-secret"}],
            "preferred_protocol":"openai_chat", "auto_sync":true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = account["id"].as_str().unwrap();
    let sync = || {
        lab.admin(reqwest::Method::POST, &format!("accounts/{id}/models/sync"))
            .send()
    };
    let account_view = || {
        lab.admin(reqwest::Method::GET, &format!("accounts/{id}"))
            .send()
    };
    let directory = || {
        lab.admin(reqwest::Method::GET, &format!("accounts/{id}/models"))
            .send()
    };
    up.set_models(Some(json!({"data":[{"id":"keep-this-model"}]})));
    assert_eq!(sync().await.unwrap().status(), 200);
    let before: Value = account_view().await.unwrap().json().await.unwrap();
    assert!(before["model_synced_at"].is_number());
    let catalog: Vec<Value> = directory()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0]["upstream_model"], "keep-this-model");
    assert_eq!(catalog[0]["selected"], true);
    up.set_models(Some(json!({"data":[]})));
    lab.hub.state.model_sync.force(id);
    akhub::app::tasks::spawn(&lab.hub.state);
    let current = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let row: Value = account_view().await.unwrap().json().await.unwrap();
            if !row["model_sync_failure"].is_null() {
                break row;
            }
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("自动同步失败后仍只看到历史成功");
    let failure = &current["model_sync_failure"];
    assert_eq!(failure["code"], "empty_catalog");
    assert_eq!(failure["consecutive_failures"], 1);
    assert!(failure["retry_at"].as_i64().unwrap() > failure["failed_at"].as_i64().unwrap());
    assert_eq!(current["model_synced_at"], before["model_synced_at"]);
    assert_eq!(current["multiplier_status"], "known");
    let retained: Vec<Value> = directory()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retained, catalog, "失败后账号的完整目录及选择状态必须不变");
    let seen = lab.call(token, "akhub_accounts", json!({})).await;
    assert!(!seen.to_string().contains("catalog-fixture-secret"));
    assert!(!seen.to_string().contains(&up.base_url));
    let row = &seen["result"]["structuredContent"]["items"][0];
    assert_eq!(row["auto_sync"], true);
    assert_eq!(row["model_synced_at"], before["model_synced_at"]);
    assert_eq!(&row["model_sync_failure"], failure);
    let models = lab.call(token, "akhub_models", json!({})).await;
    assert_eq!(
        models["result"]["structuredContent"]["items"][0]["model"],
        "keep-this-model"
    );

    up.set_models(Some(json!({"data":[{"id":"new-model"}]})));
    assert_eq!(sync().await.unwrap().status(), 200);
    let recovered: Value = account_view().await.unwrap().json().await.unwrap();
    assert!(recovered["model_sync_failure"].is_null());
    let data = lab.call(token, "akhub_accounts", json!({})).await;
    assert!(data["result"]["structuredContent"]["items"][0]["model_sync_failure"].is_null());
}

#[tokio::test]
async fn price_filters_are_specific_local_and_do_not_include_private_details() {
    use akhub::domain::MultiplierMode;
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    wire_target(
        &lab.hub,
        TargetSpec::new(
            "private-candidate",
            &up.base_url,
            Protocol::OpenAiChat,
            "priced",
            "priced",
            50,
        )
        .multiplier(MultiplierMode::Manual, "2"),
    )
    .await;
    let response = common::chat(
        &lab.hub,
        json!({"model":"priced","messages":[{"role":"user","content":"hello"}]}),
    )
    .await;
    assert_eq!(response.status(), 403);
    assert_eq!(up.requests(), 0);
    lab.hub.state.recorder.flush().await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    for (summary, attempts, expected) in [
        (None, 0, json!({"multiplier_limit":1})),
        (Some("高于下游售价×1"), 0, json!({"downstream_check":1})),
        (
            Some("缺少上游价格×1,缺少下游价格×2,缺少上下游价格×3"),
            0,
            json!({"missing_upstream_price":1,"missing_downstream_price":2,"missing_both_prices":3}),
        ),
        (
            Some("已停用×2,缓存写价高于下游售价×1"),
            0,
            json!({"cache_write_price":1}),
        ),
        (
            Some("按次超限×3,缺少价格×2,下游报价过期×1"),
            0,
            json!({"call_price_limit":3,"missing_price":2,"stale_price":1}),
        ),
        (
            Some("下游分组未匹配×1,输入价高于下游售价×2"),
            0,
            json!({"unmatched_group":1,"input_price":2}),
        ),
        (
            Some("倍率超限×0,密钥标记（private-digest）×1"),
            0,
            Value::Null,
        ),
        (Some("倍率超限×1"), 1, Value::Null),
    ] {
        if let Some(text) = summary {
            sqlx::query("UPDATE request_records SET filter_summary=?,filter_details='private-diagnostic',attempts=? WHERE logical_model='priced'")
                .bind(text).bind(attempts).execute(lab.hub.state.store.pool()).await.unwrap();
        }
        let admin: Value = lab
            .admin(reqwest::Method::GET, "requests?logical_model=priced")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(admin["data"][0]["price_filters"], expected, "{summary:?}");
        let report = lab
            .call(
                token,
                "akhub_requests",
                json!({"model":"priced","include_attempts":true}),
            )
            .await;
        assert_eq!(
            report["result"]["structuredContent"]["items"][0]["price_filters"],
            expected
        );
        assert!(!report.to_string().contains("private-"));
        assert!(!report.to_string().contains(&up.base_url));
    }
}

/// 先让一个请求等首包，再让另一个请求只返回部分流。管理与 MCP 读数都不应把自己计入。
#[tokio::test]
async fn activity_includes_header_wait_and_streaming_without_counting_admin_or_mcp() {
    use common::{Behavior, chat};
    let lab = Lab::new().await;
    let endpoint = format!("{}/admin/api/system/activity", lab.base);
    assert_eq!(lab.http.get(&endpoint).send().await.unwrap().status(), 401);
    let grant = lab.issue("read", None).await;
    let token = grant["token"].as_str().unwrap();
    let up = FakeUpstream::spawn().await;
    up.script([Behavior::Hang, Behavior::StreamThenHang]);
    wire_target(
        &lab.hub,
        TargetSpec::new("activity", &up.base_url, Protocol::OpenAiChat, "m", "m", 40),
    )
    .await;
    let check = |in_flight: usize, queued: usize, managed: usize| {
        let lab = &lab;
        async move {
            let response = lab
                .admin(reqwest::Method::GET, "system/activity")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers()["cache-control"], "no-store");
            let live = response.json::<Value>().await.unwrap();
            assert_eq!(
                live,
                json!({"in_flight":in_flight,"queued":queued,"managed_tasks":managed})
            );
            let overview = lab
                .admin(reqwest::Method::GET, "overview")
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            let report = lab.call(token, "akhub_status", json!({})).await;
            let summary = &report["result"]["structuredContent"]["summary"];
            for key in ["in_flight", "queued", "managed_tasks"] {
                assert_eq!(overview[key], live[key], "overview.{key}");
                assert_eq!(summary[key], live[key], "summary.{key}");
            }
        }
    };
    check(0, 0, 0).await;
    let request = |stream| {
        chat(
            &lab.hub,
            json!({
                "model":"m", "stream":stream, "messages":[{"role":"user","content":"test"}],
            }),
        )
    };
    let first = tokio::spawn(request(false));
    up.wait_for_requests(1).await;
    check(1, 0, 0).await;
    let mut stream = request(true).await;
    assert_eq!(stream.status(), 200);
    assert!(stream.chunk().await.unwrap().is_some());
    check(2, 0, 0).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while lab.hub.state.runtime.activity().in_flight != 1 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("首包前客户端断开后应释放计数");
    check(1, 0, 0).await;
    up.release();
    let _remaining = stream.bytes().await.unwrap();
    check(0, 0, 0).await;

    // 实际托管任务在单独的运行名额内执行，可在 HTTP 返回后继续排队。
    let task = lab.hub.state.runtime.background.try_reserve().unwrap();
    let waiting = lab
        .hub
        .state
        .runtime
        .queues
        .enter(&lab.hub.group_id, akhub::domain::QUEUE_UNLIMITED)
        .unwrap();
    check(0, 1, 1).await;
    drop((waiting, task));
    check(0, 0, 0).await;
    lab.hub.state.runtime.begin_shutdown();
    for (path, expected) in [("ready", 503), ("live", 200)] {
        assert_eq!(
            lab.http
                .get(format!("{}/health/{path}", lab.base))
                .send()
                .await
                .unwrap()
                .status(),
            expected
        );
    }
}

#[tokio::test]
async fn traffic_cache_reference_and_sustained_speed_agree_with_admin_even_when_paged() {
    use akhub::downstream::{Config, parse_sub2api_downstream_plaza};
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    wire_target(
        &lab.hub,
        TargetSpec::new(
            "account",
            &up.base_url,
            Protocol::OpenAiChat,
            "sample",
            "sample",
            50,
        ),
    )
    .await;
    let key = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = key["token"].as_str().unwrap();
    let input = json!({"model":"sample","messages":[{"role":"user","content":"hello"}]});
    assert_eq!(common::chat(&lab.hub, input).await.status(), 200);
    lab.hub.state.recorder.flush().await;
    let pool = lab.hub.state.store.pool();
    sqlx::query("UPDATE request_records SET streaming=1,first_token_ms=3000,duration_ms=5000,input_tokens=100000,
        cache_read_tokens=80000,cache_write_tokens=500,output_tokens=160,output_tps=32 WHERE logical_model='sample'")
        .execute(pool).await.unwrap();
    sqlx::query("UPDATE request_attempts SET duration_ms=5000 WHERE outcome='ok'")
        .execute(pool)
        .await
        .unwrap();
    let cfg = Config {
        enabled: true,
        base_url: "https://down.example.com".into(),
        ..Config::default()
    };
    let group = lab.hub.state.config.current().groups[0].group.name.clone();
    let body=serde_json::to_vec(&json!({"data":{"groups":[{"id":21,"name":group,"platform":"composite","rate_multiplier":0.5,
        "models":[{"id":"sample","pricing":{"billing_mode":"token","input_price":8e-6,"cache_read_price":4e-7,"cache_write_price":1e-5,"output_price":4e-5}}]
    }]}})).unwrap();
    lab.hub.state.runtime.downstream.replace_success(
        &cfg,
        parse_sub2api_downstream_plaza(&body).unwrap(),
        akhub::storage::now_unix(),
    );
    let admin: Value = lab
        .admin(
            reqwest::Method::GET,
            &format!(
                "groups/{}/traffic?model=sample&minutes=360",
                lab.hub.group_id
            ),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let args = json!({"model":"sample","minutes":360,"limit":1,"offset":1});
    let rpc = lab.call(token, "akhub_traffic", args.clone()).await;
    let data = &rpc["result"]["structuredContent"];
    assert_eq!(data["total"], 1, "{data}");
    assert_eq!(data["accounts"], json!([]));
    assert_eq!(data["summary"], admin["summary"]);
    assert_eq!(
        data["until"].as_i64().unwrap() - data["since"].as_i64().unwrap(),
        21600
    );
    assert_eq!(data["summary"]["cache_read_tokens"], 80000);
    assert_eq!(data["summary"]["cache_hit"], 0.8);
    assert_eq!(data["summary"]["median_stream_tps"], 80.0);
    assert_eq!(data["summary"]["mean_output_tps"], 32.0);
    let detail: Value = lab
        .admin(reqwest::Method::GET, "requests?logical_model=sample")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let requests = lab
        .call(
            token,
            "akhub_requests",
            json!({"model":"sample","status":"ok"}),
        )
        .await;
    for row in [
        &detail["data"][0],
        &requests["result"]["structuredContent"]["items"][0],
    ] {
        assert_eq!(row["recovered"], false);
        assert_eq!(row["cache_hit"], data["summary"]["cache_hit"]);
        assert_eq!(row["stream_tps"], data["summary"]["median_stream_tps"]);
        assert_eq!(row["output_tps"], 32.0);
        assert_eq!(row["input_tokens"], 100000);
        assert_eq!(row["output_tokens"], 160);
        assert_eq!(row["cache_read_tokens"], 80000);
        assert_eq!(row["cache_write_tokens"], 500);
    }
    assert_eq!(admin["accounts"][0]["median_duration_ms"], 5000);
    assert_eq!(data["summary"]["p95_duration_ms"], 5000);
    for report in [&admin, data] {
        let value = report["cache_price"]["estimated_read_savings_usd"]
            .as_f64()
            .unwrap();
        assert!((value - 0.304).abs() < 1e-9);
        assert_eq!(report["summary"]["cache_write_tokens"], 500);
        let net = report["cache_price"]["estimated_net_savings_usd"]
            .as_f64()
            .unwrap();
        assert!((net - 0.3035).abs() < 1e-9);
    }
    for stmt in [
        "UPDATE request_records SET effective_call_price=1000",
        "UPDATE request_records SET effective_call_price=NULL,cache_read_tokens=NULL",
    ] {
        sqlx::query(stmt).execute(pool).await.unwrap();
        let result = lab.call(token, "akhub_traffic", args.clone()).await;
        let data = &result["result"]["structuredContent"];
        assert!(data["cache_price"].is_null());
        assert_eq!(data["summary"]["final_success"], 1);
    }
    assert_eq!(up.requests(), 1, "历史统计不得发起推理");
}

#[tokio::test]
async fn local_probe_delays_have_fixed_categories_in_admin_and_mcp() {
    let lab = Lab::new().await;
    let up = FakeUpstream::spawn().await;
    wire_target(
        &lab.hub,
        TargetSpec::new(
            "private-candidate",
            &up.base_url,
            Protocol::OpenAiChat,
            "paused",
            "paused",
            50,
        ),
    )
    .await;
    up.fallback(common::Behavior::Json(
        422,
        json!({"error":{"message":"模型服务暂时异常，请稍后重试。"}}),
    ));
    let send = || {
        common::chat(
            &lab.hub,
            json!({"model":"paused","messages":[{"role":"user","content":"hello"}]}),
        )
    };
    for _ in 0..6 {
        assert_eq!(send().await.status(), 503);
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(11)).await;
    tokio::time::resume();
    for _ in 0..3 {
        assert_eq!(send().await.status(), 503);
    }
    assert_eq!(up.requests(), 8);
    lab.hub.state.recorder.flush().await;
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    for (note, expected) in [
        (None, json!("model_outage")),
        (
            Some("private-diagnostic；上游路由反复返回 404/405，暂缓重复试探"),
            json!("rejected_route"),
        ),
        (
            Some("上游 503 已指定重试时间，暂缓重复试探"),
            json!("service_unavailable"),
        ),
        (
            Some("private-diagnostic 上游 503 已指定重试时间，暂缓重复试探"),
            Value::Null,
        ),
        (
            Some("上游路由反复返回 404/405，暂缓重复试探；private-diagnostic"),
            Value::Null,
        ),
    ] {
        if let Some(detail) = note {
            sqlx::query("UPDATE request_records SET filter_details=? WHERE logical_model='paused'")
                .bind(detail)
                .execute(lab.hub.state.store.pool())
                .await
                .unwrap();
        }
        let admin: Value = lab
            .admin(reqwest::Method::GET, "requests?logical_model=paused")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let report = lab
            .call(
                token,
                "akhub_requests",
                json!({"model":"paused","include_attempts":true}),
            )
            .await;
        for group in [
            &admin["data"],
            &report["result"]["structuredContent"]["items"],
        ] {
            let rows = group.as_array().unwrap();
            let held = rows.iter().find(|r| r["attempts"] == 0).unwrap();
            assert_eq!(held["probe_delay"], expected);
            assert!(held["upstream_status"].is_null());
            assert!(rows.iter().any(|r| r["attempts"] == 1));
            assert!(
                rows.iter()
                    .filter(|r| r["attempts"] == 1)
                    .all(|r| r["probe_delay"].is_null())
            );
        }
        let out = report.to_string();
        assert!(!out.contains("private-"));
        assert!(!out.contains("filter_details"));
        assert!(!out.contains(&up.base_url));
    }
}

#[tokio::test]
async fn mcp_reports_a_recovered_responses_tool_refusal_without_upstream_details() {
    let lab = Lab::new().await;
    let a = FakeUpstream::spawn().await;
    let b = FakeUpstream::spawn().await;
    a.fallback(common::Behavior::Json(400,json!({"error":{"message":"The selected model and tools require a Responses-capable route. Use a group with Responses support or omit the incompatible tools. (request id: private-id)"}})));
    for (name, site, priority) in [("front", &a, 90), ("other", &b, 50)] {
        wire_target(
            &lab.hub,
            TargetSpec::new(
                name,
                &site.base_url,
                Protocol::OpenAiResponses,
                "demo",
                "demo",
                priority,
            ),
        )
        .await;
    }
    let grant = lab.issue("read", Some(&lab.hub.group_id)).await;
    let token = grant["token"].as_str().unwrap();
    let reply=common::responses(&lab.hub,json!({"model":"demo","input":"private prompt","tools":[{"type":"function","name":"private_tool","parameters":{"type":"object","properties":{}}}]})).await;
    assert_eq!(reply.status(), 200);
    assert_eq!((a.requests(), b.requests()), (1, 1));
    lab.hub.state.recorder.flush().await;
    let data = lab
        .call(
            token,
            "akhub_requests",
            json!({"status":"recovered","include_attempts":true}),
        )
        .await;
    let row = &data["result"]["structuredContent"]["items"][0];
    assert_eq!(row["recovered"], true);
    assert_eq!(
        row["attempts_detail"][0]["outcome"],
        "responses_tools_required"
    );
    assert_eq!(row["attempts_detail"][0]["upstream_status"], 400);
    assert_eq!(row["attempts_detail"][1]["outcome"], "ok");
    for secret in [
        "private-id",
        "private prompt",
        "private_tool",
        "incompatible tools",
        a.base_url.as_str(),
        token,
    ] {
        assert!(!data.to_string().contains(secret));
    }
}
