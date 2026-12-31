//! 端到端测试共用的夹具：可编排的假上游与一台完整的 Akhub。
//!
//! 假上游不 mock 网关内部，只扮演站点：按脚本返回成功、指定状态码、挂起、
//! 流式中断或错误事件，并把收到的每个请求记录下来供断言。

#![allow(dead_code)]

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use akhub::app::{AppState, Settings, SharedState};
use akhub::domain::{
    Account, DispatchTarget, Group, Limits, LogicalModel, Multiplier, MultiplierMode, Protocol,
    SchedulingWeights,
};
use akhub::storage::store::ids;
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Value, json};
use time::OffsetDateTime;
use tokio::sync::watch;

/// 假上游对一次推理请求的反应。
#[derive(Debug, Clone)]
pub enum Behavior {
    /// 按协议返回一段正常响应（流式或非流式由请求体决定）。
    Ok,
    /// 返回固定状态码，可带 `Retry-After`（秒）。
    Status(u16, Option<u64>),
    /// 返回固定状态码与自定义 JSON 体：模拟上游显式拒绝某能力的错误形状。
    Json(u16, Value),
    /// 返回固定状态码、`Retry-After`（秒）与自定义 JSON 体。
    JsonWithRetryAfter(u16, Option<u64>, Value),
    /// 挂起到 [`FakeUpstream::release`] 被调用，再返回固定状态码与自定义 JSON 体。
    ///
    /// 用来在网关**正在重试**的途中注入外部事实：例如同一账号上另一条并发请求
    /// 把某个档位写成"可用"（§14.6 的事实库是账号级的）。测试先
    /// [`FakeUpstream::wait_for_requests`] 确认这一跳已经发出，写好事实后再
    /// [`FakeUpstream::release`] 放行。
    HangThenJson(u16, Value),
    /// 挂起到 [`FakeUpstream::release`] 被调用，模拟慢请求或满载。
    Hang,
    /// 流式：先送一个有语义的增量，然后连接中断。
    StreamThenAbort,
    /// 流式：先发送语义增量，等待 release 后再发剩余内容。
    StreamThenHang,
    /// 流式：只发协议的开头帧（Anthropic 的这个帧自带 usage），然后挂住。
    ///
    /// 用来模拟"回答还没写就断了"：那一帧里的 usage 绝不能被当成"上游跑完了"。
    StreamUsageStartThenHang,
    /// 流式：把**带 usage 的收尾事件**也发出去，然后挂住不回结束标记。
    ///
    /// 对应线上最常见的 `client_gone` 形态：上游其实已经跑完并上报了用量，
    /// 只是下游没等到最后就关了连接（§9.3 修订）。
    StreamUsageThenHang,
    /// 流式：先只发语义增量，**usage 与收尾留到 release 之后**再发。
    ///
    /// 对应现场（req_01M7Y760MFGD5SMVHVYPBERDN4）：客户端断开那一刻上游还没写
    /// 完，真实用量要等它继续生成才有。不 drain 的话我们永远读不到，记录页只能
    /// 显示「未知 / 未知」，而上游已经按自己的账本扣了费。
    StreamUsageAfterRelease,
    /// 流式：只送协议开始标记与一个错误事件，然后结束。
    StreamErrorEvent,
    /// 流式：按给定 SSE 帧原样输出。
    RawSse(Vec<String>),
    /// 流式 Responses：只送协议开始标记与 `response.failed`，然后结束。
    ///
    /// 现场形状（可达鸭的 gpt-6.1-sol）：HTTP 200、等到最后才回失败收尾、
    /// 此前**一个语义块都没有**，也没有 usage。旧逻辑把 `response.failed` 当成
    /// "上游写完了"，于是既不换号也不计失败。
    StreamFailedResponse,
    /// 流式 Responses：先真的吐一段正文，再回 `response.failed`。
    ///
    /// 这时字节早就发给下游了、换不了号，但这条流必须记成失败——否则账号的
    /// 可靠性分永远扣不到。
    StreamFailedAfterContent,
    /// 按协议返回一次工具调用，用于验证跨协议的工具往返。
    ToolCall,
    /// 按**凭据**决定行为（§4.2.1）：命中给定 Key 时走对应的行为，否则走
    /// 默认行为。用来验证"哪把 Key 被用了"与"Key 级故障转移"。
    PerKey(std::collections::HashMap<String, Behavior>),
}

/// 假上游收到的一次请求。
#[derive(Debug, Clone)]
pub struct Seen {
    pub path: String,
    pub body: Value,
    pub headers: HeaderMap,
}

#[derive(Clone)]
pub struct FakeUpstream {
    pub base_url: String,
    pub seen: Arc<Mutex<Vec<Seen>>>,
    script: Arc<Mutex<VecDeque<Behavior>>>,
    fallback: Arc<Mutex<Behavior>>,
    release: watch::Sender<bool>,
    /// `/v1/sub2api/billing` 的响应体；`None` 时返回 500。
    billing: Arc<Mutex<Option<Value>>>,
    /// `/api/user/self/groups` 的响应体；`None` 时返回 500。
    groups: Arc<Mutex<Option<Value>>>,
    /// `/api/token/search` 的响应体：这把 Key 自己绑定的分组（§11.2）。
    /// `None` 时按"令牌存在但没绑分组"回一张空 items 表。
    token_search: Arc<Mutex<Option<Value>>>,
    /// `/api/user/self` 的响应体：用户的默认分组。`None` 时返回 404，
    /// 模拟老版本 New API 没有这个路由——解析必须能优雅降级。
    user_self: Arc<Mutex<Option<Value>>>,
    /// 两个管理接口是否"不存在"（404）。识别动作只认这一类失败为"不是这个站"。
    billing_absent: Arc<Mutex<bool>>,
    groups_absent: Arc<Mutex<bool>>,
    /// 两个管理接口是否要求鉴权（403）。识别动作必须把它当"说不准"。
    billing_locked: Arc<Mutex<bool>>,
    groups_locked: Arc<Mutex<bool>>,
    /// `/v1/models` 的响应体；`None` 时返回 500（§16.1）。
    models: Arc<Mutex<Option<Value>>>,
    /// `/api/pricing` 的响应体；`None` 时返回 404。
    pricing: Arc<Mutex<Option<Value>>>,
    /// `/api/v1/model-plaza` 的响应体；`None` 时返回 404。
    model_plaza: Arc<Mutex<Option<Value>>>,
}

impl FakeUpstream {
    /// 启动一台默认一切正常的假上游。
    pub async fn spawn() -> Self {
        let (release, _) = watch::channel(false);
        let upstream = Self {
            base_url: String::new(),
            seen: Arc::new(Mutex::new(Vec::new())),
            script: Arc::new(Mutex::new(VecDeque::new())),
            fallback: Arc::new(Mutex::new(Behavior::Ok)),
            release,
            billing: Arc::new(Mutex::new(None)),
            groups: Arc::new(Mutex::new(None)),
            token_search: Arc::new(Mutex::new(None)),
            user_self: Arc::new(Mutex::new(None)),
            models: Arc::new(Mutex::new(None)),
            pricing: Arc::new(Mutex::new(None)),
            model_plaza: Arc::new(Mutex::new(None)),
            billing_absent: Arc::new(Mutex::new(false)),
            groups_absent: Arc::new(Mutex::new(false)),
            billing_locked: Arc::new(Mutex::new(false)),
            groups_locked: Arc::new(Mutex::new(false)),
        };
        let app = Router::new()
            .route("/v1/messages", post(inference))
            .route("/v1/messages/count_tokens", post(inference))
            .route("/v1/chat/completions", post(inference))
            .route("/v1/responses", post(inference))
            .route("/v1/batches", post(inference))
            .route("/v1/models", get(models))
            .route("/v1/sub2api/billing", get(billing))
            .route("/api/user/self/groups", get(groups))
            .route("/api/token/search", get(token_search))
            .route("/api/user/self", get(user_self))
            .route("/api/pricing", get(pricing))
            .route("/api/v1/model-plaza", get(model_plaza))
            .with_state(upstream.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            base_url: format!("http://{addr}"),
            ..upstream
        }
    }

    /// 接下来的请求依次按这些行为处理，用完后回到默认行为。
    pub fn script(&self, behaviors: impl IntoIterator<Item = Behavior>) -> &Self {
        self.script.lock().unwrap().extend(behaviors);
        self
    }

    /// 脚本用尽后的默认行为。
    pub fn fallback(&self, behavior: Behavior) -> &Self {
        *self.fallback.lock().unwrap() = behavior;
        self
    }

    /// 放行所有挂起中的请求。
    pub fn release(&self) {
        let _ = self.release.send(true);
    }

    pub fn set_billing(&self, body: Option<Value>) {
        *self.billing.lock().unwrap() = body;
    }

    pub fn set_groups(&self, body: Option<Value>) {
        *self.groups.lock().unwrap() = body;
    }

    /// 设置 `/api/token/search` 的响应：`{"group": "ccmax"}` 或 `{"group": ""}`。
    pub fn set_token_search(&self, body: Option<Value>) {
        *self.token_search.lock().unwrap() = body;
    }

    /// 设置 `/api/user/self` 的响应：`{"group": "default"}`。
    /// 不设置时该路由回 404，用于验证解析链的降级行为。
    pub fn set_user_self(&self, body: Option<Value>) {
        *self.user_self.lock().unwrap() = body;
    }

    pub fn set_models(&self, body: Option<Value>) {
        *self.models.lock().unwrap() = body;
    }

    pub fn set_pricing(&self, body: Option<Value>) {
        *self.pricing.lock().unwrap() = body;
    }

    pub fn set_model_plaza(&self, body: Option<Value>) {
        *self.model_plaza.lock().unwrap() = body;
    }

    /// 让管理接口按 404 回，模拟"这个站根本没有这个接口"（§11.2 的识别）。
    pub fn absent_billing(&self) {
        *self.billing_absent.lock().unwrap() = true;
    }

    pub fn absent_groups(&self) {
        *self.groups_absent.lock().unwrap() = true;
    }

    /// 让管理接口按 403 回：路径存在、凭据不被接受。识别动作**不能**据此换候选。
    pub fn lock_billing(&self) {
        *self.billing_locked.lock().unwrap() = true;
    }

    pub fn lock_groups(&self) {
        *self.groups_locked.lock().unwrap() = true;
    }

    pub fn requests(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    /// 某一把 Key 收到过多少次请求（§4.2.1 的归因断言）。
    pub fn requests_with_key(&self, key: &str) -> usize {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| api_key_of(&seen.headers).as_deref() == Some(key))
            .count()
    }

    /// 每把 Key 各收到多少次请求，按 Key 排序。
    pub fn key_histogram(&self) -> std::collections::BTreeMap<String, usize> {
        let mut counts = std::collections::BTreeMap::new();
        for seen in self.seen.lock().unwrap().iter() {
            if let Some(key) = api_key_of(&seen.headers) {
                *counts.entry(key).or_insert(0usize) += 1;
            }
        }
        counts
    }

    /// 等到假上游收到第 `count` 个请求，用于同步"请求已经挂起"这类状态。
    pub async fn wait_for_requests(&self, count: usize) {
        for _ in 0..200 {
            if self.requests() >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("假上游在预期时间内没有收到第 {count} 个请求");
    }

    fn next_behavior(&self) -> Behavior {
        self.script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.fallback.lock().unwrap().clone())
    }
}

/// 从请求头里取出这次调用用的凭据。
///
/// OpenAI 形状用 Authorization: Bearer，Anthropic 形状用 x-api-key。假上游靠它
/// 把请求归因到具体哪把 Key（§4.2.1）。
pub fn api_key_of(headers: &HeaderMap) -> Option<String> {
    if let Some(value) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        return Some(value.to_string());
    }
    let value = headers.get("authorization")?.to_str().ok()?;
    Some(value.strip_prefix("Bearer ").unwrap_or(value).to_string())
}

async fn inference(
    State(upstream): State<FakeUpstream>,
    uri: Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    upstream.seen.lock().unwrap().push(Seen {
        path: uri.path().to_string(),
        body: parsed.clone(),
        headers: headers.clone(),
    });
    let streaming = parsed
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let path = uri.path().to_string();

    // 按凭据分派时先看这一把 Key：命中就用它的行为，未命中回落到默认行为。
    let behavior = match upstream.next_behavior() {
        Behavior::PerKey(map) => match api_key_of(&headers) {
            Some(key) => map.get(&key).cloned().unwrap_or(Behavior::Ok),
            None => Behavior::Ok,
        },
        other => other,
    };
    match behavior {
        // 上面已经拆过一层；嵌套的 PerKey 不再展开，按默认行为处理。
        Behavior::PerKey(_) | Behavior::Ok => {
            if streaming {
                sse(&path, &ok_frames(&path))
            } else {
                axum::Json(ok_body(&path, &parsed)).into_response()
            }
        }
        Behavior::Status(code, retry_after) => {
            let status = StatusCode::from_u16(code).unwrap();
            let body = json!({"error": {"message": format!("fake upstream {code}")}});
            let mut response = (status, axum::Json(body)).into_response();
            if let Some(seconds) = retry_after {
                response
                    .headers_mut()
                    .insert("retry-after", seconds.to_string().parse().unwrap());
            }
            response
        }
        Behavior::Json(code, body) => {
            (StatusCode::from_u16(code).unwrap(), axum::Json(body)).into_response()
        }
        Behavior::JsonWithRetryAfter(code, retry_after, body) => {
            let mut response =
                (StatusCode::from_u16(code).unwrap(), axum::Json(body)).into_response();
            if let Some(seconds) = retry_after {
                response
                    .headers_mut()
                    .insert("retry-after", seconds.to_string().parse().unwrap());
            }
            response
        }
        Behavior::HangThenJson(code, body) => {
            let mut released = upstream.release.subscribe();
            while !*released.borrow() {
                if released.changed().await.is_err() {
                    break;
                }
            }
            (StatusCode::from_u16(code).unwrap(), axum::Json(body)).into_response()
        }
        Behavior::Hang => {
            let mut released = upstream.release.subscribe();
            while !*released.borrow() {
                if released.changed().await.is_err() {
                    break;
                }
            }
            if streaming {
                sse(&path, &ok_frames(&path))
            } else {
                axum::Json(ok_body(&path, &parsed)).into_response()
            }
        }
        Behavior::StreamThenHang => {
            let frames = ok_frames(&path);
            let first = axum::body::Bytes::from(frames[..2].concat());
            let rest = axum::body::Bytes::from(frames[2..].concat());
            let mut released = upstream.release.subscribe();
            let stream = async_stream::stream! {
                yield Ok::<_, std::io::Error>(first);
                while !*released.borrow() {
                    if released.changed().await.is_err() {
                        return;
                    }
                }
                yield Ok(rest);
            };
            (
                [("content-type", "text/event-stream")],
                Body::from_stream(stream),
            )
                .into_response()
        }
        Behavior::StreamUsageStartThenHang => {
            let sent = axum::body::Bytes::from(start_frames(&path).concat());
            let mut released = upstream.release.subscribe();
            let stream = async_stream::stream! {
                yield Ok::<_, std::io::Error>(sent);
                while !*released.borrow() {
                    if released.changed().await.is_err() {
                        return;
                    }
                }
            };
            (
                [("content-type", "text/event-stream")],
                Body::from_stream(stream),
            )
                .into_response()
        }
        Behavior::StreamUsageThenHang => {
            // 送出"带输出用量、但还没终止流"的那一段，然后挂住。上游其实已经
            // 把回答写完了，只是流没关；下游此刻断开就是线上那种"跑完但没等到
            // 收尾"。
            //
            // 必须按协议取到**输出用量**才停下：Anthropic 的输入用量在开头的
            // `message_start` 就出现，用开头当断点会变成"回答还没写就断开"，
            // 那是另一条路径（`Excluded`），测不到这里要测的东西。
            let frames = usage_frames(&path);
            let sent = axum::body::Bytes::from(frames.concat());
            let mut released = upstream.release.subscribe();
            let stream = async_stream::stream! {
                yield Ok::<_, std::io::Error>(sent);
                while !*released.borrow() {
                    if released.changed().await.is_err() {
                        return;
                    }
                }
            };
            (
                [("content-type", "text/event-stream")],
                Body::from_stream(stream),
            )
                .into_response()
        }
        Behavior::StreamUsageAfterRelease => {
            // 断开前只给语义增量；usage 与收尾等 release 之后才发——这正是
            // "断开时上游还在生成"的形状，drain 必须把它读回来。
            let frames = usage_frames(&path);
            let head = axum::body::Bytes::from(frames[..2].concat());
            let tail = axum::body::Bytes::from(frames[2..].concat());
            let mut released = upstream.release.subscribe();
            let stream = async_stream::stream! {
                yield Ok::<_, std::io::Error>(head);
                while !*released.borrow() {
                    if released.changed().await.is_err() {
                        return;
                    }
                }
                yield Ok::<_, std::io::Error>(tail);
            };
            (
                [("content-type", "text/event-stream")],
                Body::from_stream(stream),
            )
                .into_response()
        }
        Behavior::StreamThenAbort => {
            let frames = ok_frames(&path);
            let first = axum::body::Bytes::from(frames[..2].concat());
            // 先让第一块真正刷到网络上，再断开：紧挨着报错会被 hyper 整体丢弃，
            // 对端看到的就只是一次连接失败，而不是"内容之后中断"。
            let stream = futures::stream::unfold(0u8, move |step| {
                let first = first.clone();
                async move {
                    match step {
                        0 => Some((Ok::<_, std::io::Error>(first), 1)),
                        1 => {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            Some((Err(std::io::Error::other("connection reset")), 2))
                        }
                        _ => None,
                    }
                }
            });
            (
                [("content-type", "text/event-stream")],
                Body::from_stream(stream),
            )
                .into_response()
        }
        Behavior::StreamErrorEvent => {
            let frames = [
                ok_frames(&path)[0].clone(),
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n".to_string(),
            ];
            sse(&path, &frames)
        }
        Behavior::RawSse(frames) => sse(&path, &frames),
        Behavior::StreamFailedResponse => {
            let frames = [ok_frames(&path)[0].clone(), responses_failed_frame()];
            sse(&path, &frames)
        }
        Behavior::StreamFailedAfterContent => {
            let frames = [
                ok_frames(&path)[0].clone(),
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"你好\"}\n\n".to_string(),
                responses_failed_frame(),
            ];
            sse(&path, &frames)
        }
        Behavior::ToolCall => {
            if streaming {
                sse(&path, &tool_frames(&path))
            } else {
                axum::Json(tool_body(&path, &parsed)).into_response()
            }
        }
    }
}

async fn billing(State(upstream): State<FakeUpstream>, headers: HeaderMap) -> Response {
    // 先记账再决定怎么回：识别动作要断言的正是"探测顺序"，而 404/403 的
    // 响应同样证明这次请求到达过这个路径。
    upstream.seen.lock().unwrap().push(Seen {
        path: "/v1/sub2api/billing".into(),
        body: Value::Null,
        headers,
    });
    if *upstream.billing_absent.lock().unwrap() {
        return StatusCode::NOT_FOUND.into_response();
    }
    if *upstream.billing_locked.lock().unwrap() {
        return StatusCode::FORBIDDEN.into_response();
    }
    match upstream.billing.lock().unwrap().clone() {
        Some(body) => axum::Json(body).into_response(),
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn groups(State(upstream): State<FakeUpstream>, headers: HeaderMap) -> Response {
    // 先记账再决定怎么回：识别动作要断言的正是"探测顺序"，而 404/403 的
    // 响应同样证明这次请求到达过这个路径。
    upstream.seen.lock().unwrap().push(Seen {
        path: "/api/user/self/groups".into(),
        body: Value::Null,
        headers,
    });
    if *upstream.groups_absent.lock().unwrap() {
        return StatusCode::NOT_FOUND.into_response();
    }
    if *upstream.groups_locked.lock().unwrap() {
        return StatusCode::FORBIDDEN.into_response();
    }
    match upstream.groups.lock().unwrap().clone() {
        Some(body) => axum::Json(body).into_response(),
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

/// `/api/token/search?token=sk-...`：这把 Key 自己绑定的分组（§11.2）。
///
/// 未配置时按"令牌存在但没绑分组"回一张空 items 表——这正是 relay 会用用户
/// 默认分组的正常状态，而不是错误。
async fn token_search(State(upstream): State<FakeUpstream>, headers: HeaderMap) -> Response {
    upstream.seen.lock().unwrap().push(Seen {
        path: "/api/token/search".into(),
        body: Value::Null,
        headers,
    });
    let body = upstream
        .token_search
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| json!({"success": true, "message": "", "data": {"items": []}}));
    axum::Json(body).into_response()
}

/// `/api/user/self`：用户的默认分组。未配置时回 404，模拟老版本没有这个路由。
async fn user_self(State(upstream): State<FakeUpstream>, headers: HeaderMap) -> Response {
    upstream.seen.lock().unwrap().push(Seen {
        path: "/api/user/self".into(),
        body: Value::Null,
        headers,
    });
    match upstream.user_self.lock().unwrap().clone() {
        Some(body) => axum::Json(body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn models(State(upstream): State<FakeUpstream>, headers: HeaderMap) -> Response {
    upstream.seen.lock().unwrap().push(Seen {
        path: "/v1/models".into(),
        body: Value::Null,
        headers,
    });
    match upstream.models.lock().unwrap().clone() {
        Some(body) => axum::Json(body).into_response(),
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn pricing(State(upstream): State<FakeUpstream>) -> Response {
    match upstream.pricing.lock().unwrap().clone() {
        Some(body) => axum::Json(body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn model_plaza(State(upstream): State<FakeUpstream>, headers: HeaderMap) -> Response {
    // 复现真实 Sub2API 的 `OptionalJWTAuth` 行为：`/api/v1/model-plaza` 是公开端点，
    // 携带 `Authorization: Bearer sk-...`（API Key 而非用户 JWT）会被直接拒为 401 INVALID_TOKEN。
    if headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("Bearer sk-"))
    {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({
                "code": "INVALID_TOKEN",
                "message": "登录凭据无效，请重新登录"
            })),
        )
            .into_response();
    }
    match upstream.model_plaza.lock().unwrap().clone() {
        Some(body) => axum::Json(body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn sse(_path: &str, frames: &[String]) -> Response {
    ([("content-type", "text/event-stream")], frames.concat()).into_response()
}

/// 线上形状的 Responses 失败收尾：HTTP 200、没有 usage，原因嵌在
/// `response.error` 里（可达鸭的 gpt-6.1-sol 就是这么回的）。
fn responses_failed_frame() -> String {
    "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_1\",\"status\":\"failed\",\"error\":{\"code\":\"server_error\",\"message\":\"上游超时\"}}}\n\n".to_string()
}

/// 按协议给出一段最小但形状正确的流：开始标记、一个语义增量、结束。
fn ok_frames(path: &str) -> Vec<String> {
    if path.starts_with("/v1/chat/completions") {
        vec![
            "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n".into(),
            "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你好\"}}]}\n\n".into(),
            "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n".into(),
            "data: [DONE]\n\n".into(),
        ]
    } else if path.starts_with("/v1/responses") {
        vec![
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\"}}\n\n".into(),
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"你好\"}\n\n".into(),
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"output_tokens\":2}}}\n\n".into(),
        ]
    } else {
        vec![
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\"}}\n\n".into(),
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"你好\"}}\n\n".into(),
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n".into(),
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
        ]
    }
}

/// 一段"回答已经写完、但流还没终止"的帧序列，供 `StreamUsageThenHang` 使用。
///
/// 与 [`ok_frames`] 的区别有两点：
/// * Chat 补上了真实的 usage 收尾帧（`choices: []` + `usage`）——线上上游正是
///   这么发的，而 `ok_frames` 为了简洁没有它；
/// * 一律**去掉终止标记**（`[DONE]` / `message_stop`），因为调用方要模拟的正是
///   "上游写完就不说话、连接迟迟不关"。
fn usage_frames(path: &str) -> Vec<String> {
    if path.starts_with("/v1/chat/completions") {
        let mut frames = ok_frames(path);
        // 把 [DONE] 换成 usage 收尾帧：上游报完用量，流却没有结束。
        frames.pop();
        frames.push(
            "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"total_tokens\":120}}\n\n".into(),
        );
        frames
    } else if path.starts_with("/v1/responses") {
        // Responses 本来就以 `response.completed`（带 usage）收尾，没有额外终止帧。
        ok_frames(path)
    } else {
        // Anthropic：输出用量在 `message_delta`，`message_stop` 是终止标记。
        let mut frames = ok_frames(path);
        frames.pop();
        frames
    }
}

/// "回答已经开头、但远没结束"的帧序列，供 `StreamUsageStartThenHang` 使用。
///
/// 必须包含一个**语义增量**，否则网关会一直缓冲、连响应头都不发。
///
/// 关键是**忠实还原真实上游**：Anthropic 的 `message_start` 就带 `usage`，
/// 而且 `output_tokens` 是个占位值 `1`——那时回答才刚开头。用它来模拟"没写完
/// 就断掉"，正好压住"看用量判断有没有跑完"这个错误判据（§9.3 修订）。
fn start_frames(path: &str) -> Vec<String> {
    if path.starts_with("/v1/chat/completions") || path.starts_with("/v1/responses") {
        // 这两个协议开头帧都不带 usage，直接取前两帧（开始标记 + 一个语义增量）。
        let frames = ok_frames(path);
        frames[..frames.len().min(2)].to_vec()
    } else {
        let frames = ok_frames(path);
        vec![
            // 真实形状：开头就报用量，且 output_tokens 是占位值 1。
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"usage\":{\"input_tokens\":100,\"output_tokens\":1,\"cache_read_input_tokens\":20}}}\n\n".into(),
            // 一个语义增量：让网关把头发出、进入可结算状态，但**没有** stop_reason。
            frames[1].clone(),
        ]
    }
}

/// 一次工具调用的流式形状：调用 ID、工具名与分片的参数。
fn tool_frames(path: &str) -> Vec<String> {
    if path.starts_with("/v1/chat/completions") {
        vec![
            "data: {\"id\":\"chatcmpl-1\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n".into(),
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"weather\",\"arguments\":\"{\\\"city\\\"\"}}]}}]}\n\n".into(),
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\":\\\"北京\\\"}\"}}]}}]}\n\n".into(),
            "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n".into(),
            "data: [DONE]\n\n".into(),
        ]
    } else if path.starts_with("/v1/responses") {
        vec![
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"m\"}}\n\n".into(),
            "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"weather\"}}\n\n".into(),
            "event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"{\\\"city\\\"\"}\n\n".into(),
            "event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\":\\\"北京\\\"}\"}\n\n".into(),
            "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0}\n\n".into(),
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"output\":[{\"type\":\"function_call\"}],\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n".into(),
        ]
    } else {
        vec![
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"m\"}}\n\n".into(),
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"call_1\",\"name\":\"weather\"}}\n\n".into(),
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\"\"}}\n\n".into(),
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\":\\\"北京\\\"}\"}}\n\n".into(),
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n".into(),
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":2}}\n\n".into(),
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
        ]
    }
}

/// 一次工具调用的非流式形状。
fn tool_body(path: &str, request: &Value) -> Value {
    let model = request.get("model").cloned().unwrap_or(Value::Null);
    if path.starts_with("/v1/chat/completions") {
        json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "model": model,
            "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": Value::Null,
                "tool_calls": [{"id": "call_1", "type": "function", "function": {
                    "name": "weather", "arguments": "{\"city\":\"北京\"}"
                }}]
            }}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2},
        })
    } else if path.starts_with("/v1/responses") {
        json!({
            "id": "resp_1",
            "object": "response",
            "model": model,
            "status": "completed",
            "output": [{"type": "function_call", "call_id": "call_1",
                        "name": "weather", "arguments": "{\"city\":\"北京\"}"}],
            "usage": {"input_tokens": 10, "output_tokens": 2},
        })
    } else {
        json!({
            "id": "msg_1",
            "type": "message",
            "model": model,
            "stop_reason": "tool_use",
            "content": [{"type": "tool_use", "id": "call_1", "name": "weather",
                         "input": {"city": "北京"}}],
            "usage": {"input_tokens": 10, "output_tokens": 2},
        })
    }
}

fn ok_body(path: &str, request: &Value) -> Value {
    let model = request.get("model").cloned().unwrap_or(Value::Null);
    if path.starts_with("/v1/chat/completions") {
        json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "model": model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "你好"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12},
        })
    } else if path.starts_with("/v1/responses") {
        json!({
            "id": "resp_1",
            "object": "response",
            "model": model,
            "output": [{"type": "message", "content": [{"type": "output_text", "text": "你好"}]}],
            "usage": {"input_tokens": 10, "output_tokens": 2},
        })
    } else {
        json!({
            "id": "msg_1",
            "type": "message",
            "model": model,
            "content": [{"type": "text", "text": "你好"}],
            "usage": {"input_tokens": 10, "output_tokens": 2},
        })
    }
}

// ------------------------------------------------------------------ Akhub

/// 一台跑起来的 Akhub。
pub struct Akhub {
    pub base_url: String,
    /// 分组的下游 Key 明文。
    pub key: String,
    pub group_id: String,
    pub state: SharedState,
    dir: tempfile::TempDir,
}

impl Akhub {
    /// 数据目录，供"重启"测试在同一目录上再次启动。
    pub fn data_dir(&self) -> &std::path::Path {
        self.dir.path()
    }
}

/// 在**指定目录**上启动 Akhub 并建一个分组。
///
/// 供"同一个数据目录起两遍"的重启类用例使用：第二次调用时分组已经存在，
/// 只把服务重新挂起来，并复用原来那把下游 Key。
pub async fn spawn_akhub_at(dir: &std::path::Path, key: Option<&str>) -> Option<Akhub> {
    let state = AppState::bootstrap(dir, Settings::default()).await.ok()?;
    let existing = state.store.list_groups().await.ok()?.into_iter().next();
    let group = match existing {
        Some(group) => group,
        None => {
            // 第一次调用：key 为 None 时现生成一把；重启调用应当把上一轮的 key
            // 传回来，否则第二次的服务会拒绝所有下游请求。
            let (generated, prefix) = akhub::security::generate_group_key().unwrap();
            let key = key.unwrap_or(&generated).to_string();
            let group = Group {
                id: ids::group(),
                name: "主力".into(),
                key_prefix: prefix,
                key_digest_hex: state.key_digest.digest_hex(&key),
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
            state.store.insert_group(&group).await.unwrap();
            state.reload_config().await.unwrap();
            return Some(Akhub {
                base_url: serve(state.clone()).await,
                key,
                group_id: group.id,
                state,
                dir: tempfile::tempdir().unwrap(),
            });
        }
    };
    // 分组已经存在：调用方必须给出上一轮那把下游 Key。
    let key = key?.to_string();
    Some(Akhub {
        base_url: serve(state.clone()).await,
        key,
        group_id: group.id,
        state,
        dir: tempfile::tempdir().unwrap(),
    })
}

/// 把已经建好的共享状态包成 harness，不再另起 HTTP 服务。
///
/// 供"自己起服务、但要用 harness 的数据库与状态"的测试使用（识别来源这类
/// 要直接改库、再通过后台接口读回的用例）。
pub async fn spawn_akhub_on(state: SharedState, dir: tempfile::TempDir) -> Akhub {
    let group_id = state
        .store
        .list_groups()
        .await
        .unwrap()
        .into_iter()
        .next()
        .map(|group| group.id)
        .unwrap_or_default();
    Akhub {
        base_url: String::new(),
        key: String::new(),
        group_id,
        state,
        dir,
    }
}

/// 用已有的状态再起一台 HTTP 服务，模拟重启后的进程。
pub async fn serve(state: SharedState) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let router = akhub::server::router(state);
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

/// 用默认设置启动 Akhub，建一个倍率上限为 1 的分组。
pub async fn spawn_akhub() -> Akhub {
    spawn_akhub_with(Settings::default(), |_| {}).await
}

/// 自定义系统设置与分组参数。
pub async fn spawn_akhub_with(settings: Settings, configure: impl FnOnce(&mut Group)) -> Akhub {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::bootstrap(dir.path(), settings).await.unwrap();

    let (key, prefix) = akhub::security::generate_group_key().unwrap();
    let mut group = Group {
        id: ids::group(),
        name: "主力".into(),
        key_prefix: prefix,
        key_digest_hex: state.key_digest.digest_hex(&key),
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
    configure(&mut group);
    state.store.insert_group(&group).await.unwrap();
    state.reload_config().await.unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let router = akhub::server::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    Akhub {
        base_url: format!("http://{addr}"),
        key: key.to_string(),
        group_id: group.id,
        state,
        dir,
    }
}

/// 一个"账号 + 调度目标"的描述。
pub struct TargetSpec<'a> {
    pub name: &'a str,
    pub base_url: &'a str,
    pub protocol: Protocol,
    pub logical_model: &'a str,
    pub upstream_model: &'a str,
    pub priority: i32,
    pub limits: Limits,
    pub multiplier_mode: MultiplierMode,
    pub manual_multiplier: &'a str,
    /// 是否允许运行时选择更合适的原生端点（§14.2）。
    pub adaptive: bool,
    /// New API 探针凭据：（访问令牌，用户 ID，分组名）。
    pub new_api: Option<(&'a str, &'a str, Option<&'a str>)>,
    /// 是否设为分组备用账号。
    pub is_backup: bool,
    /// 账号级媒体端点能力声明。
    pub media_capabilities: Option<akhub::domain::MediaCapabilities>,
    /// 模型/目标级媒体端点能力覆盖。
    pub target_media_capabilities: Option<akhub::domain::MediaCapabilities>,
}

impl<'a> TargetSpec<'a> {
    pub fn new(
        name: &'a str,
        base_url: &'a str,
        protocol: Protocol,
        logical_model: &'a str,
        upstream_model: &'a str,
        priority: i32,
    ) -> Self {
        Self {
            name,
            base_url,
            protocol,
            logical_model,
            upstream_model,
            priority,
            limits: Limits::default(),
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: "1",
            adaptive: true,
            new_api: None,
            is_backup: false,
            media_capabilities: None,
            target_media_capabilities: None,
        }
    }

    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// 关掉运行时适配：只用首选端点，不去猜别的（§14.2）。
    pub fn pinned(mut self) -> Self {
        self.adaptive = false;
        self
    }

    pub fn multiplier(mut self, mode: MultiplierMode, manual: &'a str) -> Self {
        self.multiplier_mode = mode;
        self.manual_multiplier = manual;
        self
    }

    pub fn new_api(mut self, token: &'a str, user_id: &'a str, group: Option<&'a str>) -> Self {
        self.new_api = Some((token, user_id, group));
        self
    }

    pub fn backup(mut self) -> Self {
        self.is_backup = true;
        self
    }

    pub fn media_capabilities(
        mut self,
        caps: impl IntoIterator<Item = akhub::domain::MediaCapability>,
    ) -> Self {
        self.media_capabilities = Some(akhub::domain::MediaCapabilities::from_iter(caps));
        self
    }

    pub fn target_media_capabilities(
        mut self,
        caps: impl IntoIterator<Item = akhub::domain::MediaCapability>,
    ) -> Self {
        self.target_media_capabilities = Some(akhub::domain::MediaCapabilities::from_iter(caps));
        self
    }
}

/// 已接线的账号与目标。
pub struct Wired {
    pub account_id: String,
    pub target_id: String,
    /// 该账号的唯一那把 Key 的行 ID（§4.2.1）。
    pub key_id: String,
    /// 那把 Key 在动态状态表里的归类键（凭据摘要）。
    pub credential_digest: String,
    /// 该账号的上游 API Key 明文，形如 `key-<账号名>`，供假上游按请求头归因。
    pub api_key: String,
}

/// 直接建一个账号行并带上**一把 Key 的池**（§4.2.1）。
///
/// 供只关心调度行为的测试使用：它们要的是"这个账号有一把能用的凭据"，
/// 而不是走一遍后台的建号流程。Key 池不能省——网关的凭据只从池里取。
pub async fn insert_account_with_key(
    state: &SharedState,
    account: &Account,
    api_key: &str,
) -> String {
    let sealed = state.cipher.seal(api_key.as_bytes()).unwrap();
    state.store.insert_account(account).await.unwrap();
    let key_id = format!("key_{}", account.id);
    state
        .store
        .replace_account_keys(
            &account.id,
            &[akhub::storage::store::AccountKeyWrite {
                id: key_id.clone(),
                label: String::new(),
                sealed_key: sealed,
                credential_digest: akhub::security::credential_digest(api_key),
                limits: akhub::domain::Limits::default(),
                enabled: true,
            }],
        )
        .await
        .unwrap();
    state.reload_credentials().await.unwrap();
    key_id
}

/// 在分组下建一个账号，并把它接到一个逻辑模型上。
pub async fn wire_target(akhub: &Akhub, spec: TargetSpec<'_>) -> Wired {
    wire_target_with_id(akhub, spec, ids::account()).await
}

/// 部分测试需要固定用于刷新抖动的账号 ID，让错峰时序可重复。
pub async fn wire_target_with_id(akhub: &Akhub, spec: TargetSpec<'_>, account_id: String) -> Wired {
    let state = &akhub.state;
    let api_key = format!("key-{}", spec.name);
    let account = Account {
        id: account_id,
        group_id: Some(akhub.group_id.clone()),
        name: spec.name.into(),
        base_url: spec.base_url.into(),
        management_url: None,
        preferred_protocol: spec.protocol,
        adaptive_protocol: spec.adaptive,
        media_capabilities: spec.media_capabilities.clone(),
        default_priority: spec.priority,
        calibration: Multiplier::ONE,
        multiplier_mode: spec.multiplier_mode,
        manual_multiplier: Multiplier::parse(spec.manual_multiplier).unwrap(),
        new_api_user_id: spec.new_api.map(|(_, user, _)| user.to_string()),
        new_api_group: spec
            .new_api
            .and_then(|(_, _, group)| group.map(str::to_string)),
        limits: spec.limits,
        // 假上游监听在 127.0.0.1，必须显式开启内网访问才能通过 SSRF 检查。
        allow_private_network: true,
        enabled: true,
        is_backup: spec.is_backup,
        hide_original: false,
        auto_sync: false,
        model_synced_at: None,
        created_at: OffsetDateTime::now_utc(),
    };
    // 推理凭据与 New API 访问令牌是两把不同的 Key（§11.2），由 helper 一次
    // 写全：先建账号 + Key 池，再补探针令牌。
    let key_id = insert_account_with_key(state, &account, &api_key).await;
    if let Some((token, _, _)) = spec.new_api {
        state
            .store
            .update_account(
                &account,
                Some(&state.cipher.seal(token.as_bytes()).unwrap()),
            )
            .await
            .unwrap();
    }

    let target_id = wire_extra_target_with_media(
        akhub,
        &account.id,
        spec.logical_model,
        spec.upstream_model,
        spec.target_media_capabilities,
    )
    .await;
    Wired {
        account_id: account.id,
        target_id,
        key_id,
        credential_digest: akhub::security::credential_digest(&api_key),
        api_key,
    }
}

/// 给已有账号再加一个调度目标（同一把 Key 映射多个模型的场景）。返回目标 ID。
pub async fn wire_extra_target(
    akhub: &Akhub,
    account_id: &str,
    logical_model: &str,
    upstream_model: &str,
) -> String {
    wire_extra_target_with_media(akhub, account_id, logical_model, upstream_model, None).await
}

pub async fn wire_extra_target_with_media(
    akhub: &Akhub,
    account_id: &str,
    logical_model: &str,
    upstream_model: &str,
    media_capabilities: Option<akhub::domain::MediaCapabilities>,
) -> String {
    let state = &akhub.state;
    let existing = state
        .store
        .list_logical_models()
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.name == logical_model);
    let model_id = match existing {
        Some(model) => model.id,
        None => {
            let model = LogicalModel {
                id: ids::logical_model(),
                group_id: akhub.group_id.clone(),
                name: logical_model.into(),
                enabled: true,
                call_price_limit: None,
                created_at: OffsetDateTime::now_utc(),
            };
            state.store.insert_logical_model(&model).await.unwrap();
            model.id
        }
    };

    let target = DispatchTarget {
        id: ids::target(),
        logical_model_id: model_id,
        account_id: account_id.into(),
        upstream_model: upstream_model.into(),
        limits: Limits::default(),
        enabled: true,
        created_at: OffsetDateTime::now_utc(),
    };
    state.store.insert_target(&target).await.unwrap();
    // 目标由目录调和维护（§16.3）：没有目录行的目标会在下一次调和时被撤下，
    // 所以夹具要造出与真实账号同样形状的数据。
    state
        .store
        .upsert_account_model(
            account_id,
            &akhub::storage::store::AccountModelRow {
                upstream_model: upstream_model.into(),
                public_name: logical_model.into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: None,
                manual_call_price: None,
                manual_token_prices: Default::default(),
                media_capabilities,
                upstream_price: akhub::multiplier::probe::ModelPriceQuote::default(),
                discovered_at: akhub::storage::now_unix(),
            },
        )
        .await
        .unwrap();
    state.reload_config().await.unwrap();
    target.id
}

/// 测试用的 HTTP 客户端：**全进程复用同一个连接池**。
///
/// 每发一个请求就新建一个 reqwest Client，就等于每个请求换一个新的连接池，
/// 于是每次调用都占用一条新的本地端口。像粘性分配那种几百轮 × 多轮迭代的
/// 用例会把临时端口耗光，报 "Can't assign requested address"——看起来像
/// 偶发的产品故障，其实是压测把端口用尽了。reqwest 的 Client 本来就设计成
/// 共享：内部连接池线程安全，克隆只是 Arc 计数。
pub fn client() -> reqwest::Client {
    static SHARED: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    SHARED
        .get_or_init(|| reqwest::Client::builder().build().unwrap())
        .clone()
}

/// 发一个 OpenAI Chat 请求。返回的 future 不借用 `akhub`，可以直接 `spawn`。
pub fn chat(
    akhub: &Akhub,
    body: Value,
) -> impl std::future::Future<Output = reqwest::Response> + Send + 'static {
    chat_at(&akhub.base_url, &akhub.key, body)
}

/// 向指定地址发一个 OpenAI Chat 请求。
pub fn chat_at(
    base_url: &str,
    key: &str,
    body: Value,
) -> impl std::future::Future<Output = reqwest::Response> + Send + 'static {
    let url = format!("{base_url}/v1/chat/completions");
    let key = key.to_string();
    async move {
        client()
            .post(url)
            .bearer_auth(key)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
}

/// 发一个 Anthropic Messages 请求。
pub fn messages(
    akhub: &Akhub,
    body: Value,
) -> impl std::future::Future<Output = reqwest::Response> + Send + 'static {
    let url = format!("{}/v1/messages", akhub.base_url);
    let key = akhub.key.clone();
    async move {
        client()
            .post(url)
            .header("x-api-key", key)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
}

/// 发一个 OpenAI Responses 请求。
pub fn responses(
    akhub: &Akhub,
    body: Value,
) -> impl std::future::Future<Output = reqwest::Response> + Send + 'static {
    let url = format!("{}/v1/responses", akhub.base_url);
    let key = akhub.key.clone();
    async move {
        client()
            .post(url)
            .bearer_auth(key)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
}

/// 按下游协议发一个请求，供跨协议矩阵测试逐个方向调用。
pub fn request(
    akhub: &Akhub,
    protocol: Protocol,
    body: Value,
) -> impl std::future::Future<Output = reqwest::Response> + Send + 'static {
    match protocol {
        Protocol::OpenAiChat => Box::pin(chat(akhub, body))
            as std::pin::Pin<Box<dyn std::future::Future<Output = reqwest::Response> + Send>>,
        Protocol::OpenAiResponses => Box::pin(responses(akhub, body)),
        Protocol::AnthropicMessages => Box::pin(messages(akhub, body)),
        Protocol::Gemini => {
            let model = body
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or("gemini-2.5-pro")
                .to_string();
            let url = format!("{}/v1beta/models/{model}:generateContent", akhub.base_url);
            let key = akhub.key.clone();
            Box::pin(async move {
                client()
                    .post(url)
                    .header("x-goog-api-key", key)
                    .json(&body)
                    .send()
                    .await
                    .unwrap()
            })
        }
    }
}

/// 一个足够大的请求体，让粘性等待预算落到 12 秒档（24–64 KB）。
pub fn bulky_chat_body(system: &str, user: &str) -> Value {
    json!({
        "model": "glm-4.6",
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": format!("{user}{}", "字".repeat(12 * 1024))},
        ],
    })
}

// ------------------------------------------------------------------ 假 GitHub Release

/// 假的 GitHub Release API：给版本检查与自更新测试用。
///
/// 只实现真实存在的三个路由：`/releases/latest`、`/releases/tags/{tag}` 与资产下载。
/// 资产 URL 指向这台假服务器，被测代码不会真的去打扰 github.com。
pub struct FakeGithub {
    pub base_url: String,
    /// `/releases/latest` 被请求的次数：用来验证缓存确实生效。
    hits: Arc<Mutex<usize>>,
}

#[derive(Clone)]
struct GithubState {
    tag: String,
    base: String,
    archive: Arc<Vec<u8>>,
    checksums: String,
    hits: Arc<Mutex<usize>>,
    /// 还需要失败几次资产下载：模拟跨国链路上的偶发中断。
    asset_failures: Arc<Mutex<usize>>,
}

impl FakeGithub {
    /// 起一台假 GitHub。archive 是 Release 资产字节，checksums.txt 按它现算。
    pub async fn spawn(tag: &str, archive: Vec<u8>) -> Self {
        Self::spawn_inner(tag, archive, None, 0).await
    }

    /// 指定 checksums.txt 里那个哈希：传一个错的来验证「校验不过就拒绝更新」。
    pub async fn spawn_with_checksum(
        tag: &str,
        archive: Vec<u8>,
        checksum: &str,
        asset_failures: usize,
    ) -> Self {
        Self::spawn_inner(tag, archive, Some(checksum.to_string()), asset_failures).await
    }

    /// 前 `failures` 次资产下载返回 500：验证下载会重试而不是一次失败就放弃。
    pub async fn spawn_with_transient_failures(
        tag: &str,
        archive: Vec<u8>,
        failures: usize,
    ) -> Self {
        Self::spawn_inner(tag, archive, None, failures).await
    }

    async fn spawn_inner(
        tag: &str,
        archive: Vec<u8>,
        checksum: Option<String>,
        asset_failures: usize,
    ) -> Self {
        async fn latest(State(state): State<GithubState>) -> axum::Json<Value> {
            *state.hits.lock().unwrap() += 1;
            axum::Json(release_json(&state.tag, &state.base))
        }
        async fn by_tag(State(state): State<GithubState>) -> axum::Json<Value> {
            axum::Json(release_json(&state.tag, &state.base))
        }
        async fn asset(State(state): State<GithubState>) -> Response {
            {
                let mut remaining = state.asset_failures.lock().unwrap();
                if *remaining > 0 {
                    *remaining -= 1;
                    return (axum::http::StatusCode::BAD_GATEWAY, "upstream cdn hiccup")
                        .into_response();
                }
            }
            (
                [(axum::http::header::CONTENT_TYPE, "application/gzip")],
                state.archive.as_ref().clone(),
            )
                .into_response()
        }
        async fn checksums(State(state): State<GithubState>) -> Response {
            (
                [(axum::http::header::CONTENT_TYPE, "text/plain")],
                state.checksums.clone(),
            )
                .into_response()
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let version = tag.trim_start_matches('v');
        // 只在还有命令行发行资产的平台上构造（调用方先检查 cli_updates_supported）；
        // 占位名只是让夹具在任何平台上都建得出来。
        let suffix = akhub::update::asset_suffix().unwrap_or("linux-x86_64");
        let checksums = {
            let hash = checksum.unwrap_or_else(|| {
                use sha2::Digest as _;
                hex::encode(sha2::Sha256::digest(&archive))
            });
            format!("{hash}  akhub-v{version}-{suffix}.tar.gz\n")
        };

        let hits = Arc::new(Mutex::new(0));
        let state = GithubState {
            tag: tag.to_string(),
            base,
            archive: Arc::new(archive),
            checksums: checksums.clone(),
            hits: Arc::clone(&hits),
            asset_failures: Arc::new(Mutex::new(asset_failures)),
        };
        let app = Router::new()
            .route("/releases/latest", get(latest))
            .route("/releases/tags/{tag}", get(by_tag))
            .route("/asset", get(asset))
            .route("/checksums.txt", get(checksums))
            .with_state(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            base_url: format!("http://{addr}"),
            hits,
        }
    }

    /// `/releases/latest` 被请求过几次。
    pub fn hits(&self) -> usize {
        *self.hits.lock().unwrap()
    }
}

/// 更新链路的 e2e 只在还有命令行发行资产的平台上跑。
///
/// macOS / Windows 从 v1.1.17 起只发桌面应用（见 `akhub::update::asset_suffix`），
/// 这两个平台上根本挑不到资产。本地开发机跳过这些用例，CI 的 Linux runner 覆盖。
pub fn cli_updates_supported() -> bool {
    akhub::update::asset_suffix().is_some()
}

/// 一台 Release 的 JSON：资产覆盖全部发行平台，下载地址都指向假服务器。
fn release_json(tag: &str, base: &str) -> Value {
    let version = tag.trim_start_matches('v');
    let mut assets: Vec<Value> = [
        "linux-x86_64-musl",
        "linux-x86_64",
        "linux-aarch64",
        "macos-aarch64",
        "macos-x86_64",
    ]
    .iter()
    .map(|suffix| {
        json!({
            "name": format!("akhub-v{version}-{suffix}.tar.gz"),
            "browser_download_url": format!("{base}/asset"),
        })
    })
    .collect();
    assets.push(json!({
        "name": "checksums.txt",
        "browser_download_url": format!("{base}/checksums.txt"),
    }));
    json!({
        "tag_name": tag,
        "name": tag,
        "html_url": format!("https://example.invalid/releases/{tag}"),
        "published_at": "2026-09-20T11:10:55Z",
        "body": "本轮发布说明",
        "assets": assets,
    })
}

/// 造一个与真实发行包同构的归档：内层目录 == 资产名去掉扩展名，里面是 `akhub`。
pub fn make_release_archive(version: &str, binary: &[u8]) -> Vec<u8> {
    let suffix = akhub::update::asset_suffix().unwrap_or("linux-x86_64");
    let stem = format!("akhub-v{version}-{suffix}");
    let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut builder = tar::Builder::new(encoder);
    let mut header = tar::Header::new_gnu();
    header.set_size(binary.len() as u64);
    header.set_mode(0o755);
    builder
        .append_data(&mut header, format!("{stem}/akhub"), binary)
        .unwrap();
    builder.into_inner().unwrap().finish().unwrap()
}
