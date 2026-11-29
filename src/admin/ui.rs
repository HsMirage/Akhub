//! 内嵌的 React 管理后台（§六：不需要单独部署前端服务）。
//!
//! 产物由 `web/` 下的 Vite 构建生成，编译期整体嵌入二进制。资源文件名带内容
//! 哈希，因此可以长期强缓存；`index.html` 不能强缓存，改用强 ETag 协商（304），
//! 避免前端更新后用户拿到旧壳子，又省去重复传输。
//!
//! 同时对可压缩资源（html/js/css/svg/json）提供一次压缩、内存复用的 gzip 传输，
//! 把跨国链路上的静态资源传输量削减 70%~80%，且不引入额外 HTTP 压缩依赖。

use std::collections::HashMap;
use std::io::Write;
use std::sync::{OnceLock, RwLock};

use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use flate2::Compression;
use flate2::write::GzEncoder;
use rust_embed::Embed;

#[derive(Embed)]
#[folder = "$CARGO_MANIFEST_DIR/web/dist"]
struct Assets;

/// 带内容哈希的资源可以放心长期缓存。
const IMMUTABLE: &str = "public, max-age=31536000, immutable";
/// 应用外壳必须每次校验，否则前端升级后会加载到已被删除的旧资源。
const NO_CACHE: &str = "no-cache";
/// 低于该阈值的极小文件压缩收益抵不过头开销。
const GZIP_MIN_BYTES: usize = 1024;

static GZIP_CACHE: OnceLock<RwLock<HashMap<String, Vec<u8>>>> = OnceLock::new();

/// 提供 `/admin` 下的静态资源（兼容无头调用，供单测与内部调用）。
pub async fn serve(path: &str) -> Response {
    serve_with_headers(path, &HeaderMap::new()).await
}

/// 提供 `/admin` 下的静态资源；路径未命中时回落到 SPA 外壳。
pub async fn serve_with_headers(path: &str, request_headers: &HeaderMap) -> Response {
    let trimmed = path.trim_start_matches('/');

    if !trimmed.is_empty()
        && let Some(asset) = Assets::get(trimmed)
    {
        let cache = if trimmed.starts_with("assets/") {
            IMMUTABLE
        } else {
            NO_CACHE
        };
        return build_asset_response(trimmed, asset, cache, request_headers);
    }

    // 前端是单页应用：任何未知子路径都交给它自己处理路由。
    match Assets::get("index.html") {
        Some(shell) => build_asset_response("index.html", shell, NO_CACHE, request_headers),
        // 只有在跳过前端构建、直接 cargo build 时才会走到这里。
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            "管理后台尚未构建。请在 web/ 目录执行 `npm install && npm run build` 后重新编译。",
        )
            .into_response(),
    }
}

fn build_asset_response(
    key: &str,
    asset: rust_embed::EmbeddedFile,
    cache: &'static str,
    request_headers: &HeaderMap,
) -> Response {
    let etag = format!("\"{}\"", hex::encode(&asset.metadata.sha256_hash()[..12]));
    if etag_matches(request_headers, &etag) {
        let mut response = StatusCode::NOT_MODIFIED.into_response();
        let headers = response.headers_mut();
        if let Ok(value) = HeaderValue::from_str(&etag) {
            headers.insert(header::ETAG, value);
        }
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
        headers.insert(header::VARY, HeaderValue::from_static("accept-encoding"));
        return response;
    }

    let mime = content_type(key);
    let can_gzip =
        is_compressible(key) && asset.data.len() >= GZIP_MIN_BYTES && accepts_gzip(request_headers);

    if can_gzip && let Some(compressed) = gzip_cached(key, &asset.data) {
        let mut response = (
            [
                (header::CONTENT_TYPE, mime),
                (header::CACHE_CONTROL, cache),
                (header::CONTENT_ENCODING, "gzip"),
                (header::VARY, "accept-encoding"),
            ],
            compressed,
        )
            .into_response();
        if let Ok(value) = HeaderValue::from_str(&etag) {
            response.headers_mut().insert(header::ETAG, value);
        }
        return response;
    }

    let mut response = (
        [
            (header::CONTENT_TYPE, mime),
            (header::CACHE_CONTROL, cache),
            (header::VARY, "accept-encoding"),
        ],
        asset.data,
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&etag) {
        response.headers_mut().insert(header::ETAG, value);
    }
    response
}

fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let Some(raw) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    raw.split(',').any(|candidate| {
        let trimmed = candidate.trim();
        trimmed == "*" || trimmed == etag || trimmed.strip_prefix("W/") == Some(etag)
    })
}

pub(crate) fn accepts_gzip(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|raw| {
            raw.split(',').any(|item| {
                let mut parts = item.trim().split(';');
                let enc = parts.next().unwrap_or("").trim();
                if !enc.eq_ignore_ascii_case("gzip") {
                    return false;
                }
                // `gzip;q=0` 表示客户端明确拒绝 gzip。
                !parts.any(|param| {
                    let p = param.trim();
                    p.eq_ignore_ascii_case("q=0") || p.eq_ignore_ascii_case("q=0.0")
                })
            })
        })
}

fn is_compressible(path: &str) -> bool {
    matches!(
        path.rsplit_once('.').map(|(_, ext)| ext),
        Some("html" | "js" | "mjs" | "css" | "json" | "svg" | "map")
    )
}

fn gzip_cached(key: &str, data: &[u8]) -> Option<Vec<u8>> {
    let cache = GZIP_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(read) = cache.read()
        && let Some(hit) = read.get(key)
    {
        return Some(hit.clone());
    }
    let mut encoder = GzEncoder::new(Vec::with_capacity(data.len() / 3), Compression::default());
    encoder.write_all(data).ok()?;
    let compressed = encoder.finish().ok()?;
    if compressed.len() >= data.len() {
        return None;
    }
    if let Ok(mut write) = cache.write() {
        write.insert(key.to_string(), compressed.clone());
    }
    Some(compressed)
}

/// 按扩展名给出 Content-Type。后台只会产出这几类文件，不值得引入 MIME 库。
fn content_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map(|(_, ext)| ext) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") | Some("mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("webp") => "image/webp",
        Some("woff2") => "font/woff2",
        Some("ico") => "image/x-icon",
        Some("map") => "application/json",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_types_cover_the_build_output() {
        assert_eq!(content_type("index.html"), "text/html; charset=utf-8");
        assert_eq!(
            content_type("assets/index-abc123.js"),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            content_type("assets/index-abc123.css"),
            "text/css; charset=utf-8"
        );
        assert_eq!(content_type("unknown"), "application/octet-stream");
    }

    #[test]
    fn accepts_gzip_respects_q_zero() {
        let mut h = HeaderMap::new();
        h.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("br, gzip, deflate"),
        );
        assert!(accepts_gzip(&h));

        h.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("gzip;q=0, br"),
        );
        assert!(!accepts_gzip(&h));
    }

    #[tokio::test]
    async fn unknown_paths_fall_back_to_the_spa_shell() {
        // 前端用 hash 路由，但直接访问 /admin/anything 也不该 404。
        let response = serve("/does-not-exist").await;
        assert_ne!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn the_shell_is_never_cached() {
        let response = serve("/").await;
        if response.status() == StatusCode::OK {
            assert_eq!(response.headers()[header::CACHE_CONTROL], NO_CACHE);
            assert!(response.headers().contains_key(header::ETAG));
        }
    }

    #[tokio::test]
    async fn matching_etag_returns_not_modified() {
        let first = serve("/").await;
        if first.status() == StatusCode::OK {
            let etag = first.headers()[header::ETAG].clone();
            let mut req_headers = HeaderMap::new();
            req_headers.insert(header::IF_NONE_MATCH, etag);
            let second = serve_with_headers("/", &req_headers).await;
            assert_eq!(second.status(), StatusCode::NOT_MODIFIED);
        }
    }
}
