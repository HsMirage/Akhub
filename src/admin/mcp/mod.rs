//! 专用 MCP 入口。没有管理员会话继承，每个请求独立鉴权、独立分配工具。
mod clients;
mod tools;

use super::{AdminError, AdminResult};
use crate::app::SharedState;
use axum::{
    Router,
    body::Body,
    extract::{ConnectInfo, Extension, FromRequestParts, Request, State},
    http::{StatusCode, header, request::Parts, uri::Authority},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use tower::ServiceExt;

const BODY_LIMIT: usize = 16 * 1024;

pub(super) fn router() -> Router<SharedState> {
    let gate = Arc::new(Gate {
        slots: Arc::new(Semaphore::new(12)),
        refreshed: Mutex::new(HashMap::new()),
    });
    Router::new()
        .route("/mcp", post(serve).layer(Extension(gate)))
        .route(
            "/admin/api/mcp/clients",
            get(clients::list).post(clients::create),
        )
        .route("/admin/api/mcp/clients/{id}", delete(clients::revoke))
}

struct Gate {
    slots: Arc<Semaphore>,
    refreshed: Mutex<HashMap<String, Instant>>,
}

impl Gate {
    fn allow_refresh(&self, id: &str) -> bool {
        let mut seen = crate::sync::lock(&self.refreshed);
        seen.retain(|_, at| at.elapsed() < Duration::from_secs(60));
        if seen.contains_key(id) {
            return false;
        }
        seen.insert(id.to_string(), Instant::now());
        true
    }
}

struct Endpoint(String);

impl FromRequestParts<SharedState> for Endpoint {
    type Rejection = AdminError;

    async fn from_request_parts(parts: &mut Parts, _: &SharedState) -> AdminResult<Self> {
        // MCP 仅面向独立客户端。浏览器只通过同源的后台管理接口创建及撤销授权。
        if parts.uri.path() == "/mcp"
            && (parts.headers.contains_key(header::ORIGIN) || parts.uri.query().is_some())
        {
            return Err(clients::denied());
        }
        let mut hosts = parts.headers.get_all(header::HOST).iter();
        let host = match hosts.next() {
            Some(raw) => raw.to_str().ok().and_then(|s| s.parse::<Authority>().ok()),
            None => parts.uri.authority().cloned(),
        }
        .ok_or_else(clients::denied)?;
        if hosts.next().is_some()
            || host.as_str().contains('@')
            || parts.uri.authority().is_some_and(|h| h != &host)
        {
            return Err(clients::denied());
        }
        let peer = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|s| s.0.ip().to_canonical());
        let local = peer.is_some_and(|ip| ip.is_loopback())
            && matches!(host.host(), "localhost" | "127.0.0.1" | "[::1]");
        let tls =
            peer.is_some_and(super::is_local_proxy) && super::request_is_https(&parts.headers);
        if !local && !tls {
            return Err(AdminError::new(
                StatusCode::FORBIDDEN,
                "MCP 仅允许使用 HTTPS 或本机回环地址",
            ));
        }
        let scheme = if tls { "https" } else { "http" };
        Ok(Self(format!(
            "{scheme}://{}",
            host.as_str().to_ascii_lowercase()
        )))
    }
}

async fn serve(
    State(state): State<SharedState>,
    Extension(gate): Extension<Arc<Gate>>,
    endpoint: Endpoint,
    mut request: Request,
) -> AdminResult<Response> {
    let Ok(slot) = Arc::clone(&gate.slots).try_acquire_owned() else {
        return Ok((StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "3")]).into_response());
    };
    let mut credentials = request.headers().get_all(header::AUTHORIZATION).iter();
    let bearer = credentials
        .next()
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer") && credentials.next().is_none())
        .map_or("", |(_, token)| token);
    let client = match clients::authenticate(&state, bearer, &endpoint).await {
        Ok(client) => client,
        Err(e) if e.status == StatusCode::UNAUTHORIZED => {
            return Ok((
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer realm=\"akhub-mcp\"")],
            )
                .into_response());
        }
        Err(e) => return Err(e),
    };
    // 不向协议实现传递任何凭据。限制读入时间，避免慢上传占用所有管理槽位。
    request.headers_mut().remove(header::AUTHORIZATION);
    request.headers_mut().remove(header::COOKIE);
    let (parts, body) = request.into_parts();
    let bytes = tokio::time::timeout(
        Duration::from_secs(10),
        axum::body::to_bytes(body, BODY_LIMIT),
    )
    .await
    .map_err(|_| AdminError::new(StatusCode::REQUEST_TIMEOUT, "读取请求超时"))?
    .map_err(|_| AdminError::new(StatusCode::PAYLOAD_TOO_LARGE, "无效或过大的请求"))?;
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(BODY_LIMIT)
        .with_allowed_hosts([endpoint
            .0
            .split_once("://")
            .expect("validated origin")
            .1
            .to_owned()]);
    let handler = tools::Handler {
        state,
        client,
        gate,
        // 请求断开后，SDK 仍可能继续已开始的工具。最后一个处理器释放时才能归还名额。
        _slot: Arc::new(slot),
    };
    let service: StreamableHttpService<_, LocalSessionManager> =
        StreamableHttpService::new(move || Ok(handler.clone()), Default::default(), config);
    let response = service
        .oneshot(Request::from_parts(parts, Body::from(bytes)))
        .await
        .unwrap_or_else(|never| match never {});
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        response.map(Body::new),
    )
        .into_response())
}
