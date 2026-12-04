//! 下游分组 Key 鉴权与管理员会话。

pub mod session;
pub mod setup_token;

use axum::http::HeaderMap;

use crate::config::GroupView;
use crate::domain::Protocol;
use crate::gateway::error::{ErrorCode, GatewayError};
use crate::security::KeyDigest;

/// 下游客户端使用的鉴权头形态，决定 `/v1/models`、`/v1beta/models` 与错误体的默认形状（§7.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientStyle {
    OpenAi,
    Anthropic,
    Gemini,
}

/// 下游客户端呈递的凭据，以及它使用的鉴权头形态。
///
/// 头部形态同时决定模型列表与默认错误体的响应形状（§7.3），所以必须一路带下去。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credential {
    pub key: String,
    /// 客户端使用的鉴权形态（OpenAI / Anthropic / Gemini）。
    pub style: ClientStyle,
}

impl Credential {
    pub fn is_anthropic(&self) -> bool {
        self.style == ClientStyle::Anthropic
    }

    pub fn is_gemini(&self) -> bool {
        self.style == ClientStyle::Gemini
    }
}

/// 从请求头中取出分组 Key（§7.2），不检查查询参数。
pub fn extract_credential(headers: &HeaderMap) -> Result<Credential, GatewayError> {
    extract_credential_with_query(headers, None)
}

/// 从请求头与可选查询串中取出分组 Key（§7.2）。
///
/// 同时接受 `Authorization: Bearer`、`x-api-key`、`x-goog-api-key` 与查询参数 `?key=`；
/// 任意多个来源同时存在且值不一致时直接报错，绝不猜测该用哪一个。
pub fn extract_credential_with_query(
    headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Result<Credential, GatewayError> {
    let bearer = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let trimmed = v.trim();
            trimmed
                .strip_prefix("Bearer ")
                .or_else(|| trimmed.strip_prefix("bearer "))
                .map(str::trim)
        })
        .filter(|v| !v.is_empty());

    let api_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty());

    let goog_key = headers
        .get("x-goog-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty());

    let query_key = extract_query_key(raw_query)?;

    let mut resolved: Option<&str> = None;
    for candidate in [bearer, api_key, goog_key, query_key.as_deref()]
        .into_iter()
        .flatten()
    {
        if let Some(existing) = resolved {
            if existing != candidate {
                return Err(GatewayError::new(
                    ErrorCode::AuthInvalid,
                    "多个鉴权来源同时存在且不一致，请只提供一个",
                ));
            }
        } else {
            resolved = Some(candidate);
        }
    }

    let Some(key) = resolved else {
        return Err(GatewayError::new(
            ErrorCode::AuthInvalid,
            "缺少分组 Key，请提供 Authorization: Bearer、x-api-key、x-goog-api-key 或 ?key=",
        ));
    };

    // 多个来源一致时按更专用的协议头判定形态：Gemini > Anthropic > OpenAI。
    let style = if goog_key.is_some() || query_key.is_some() {
        ClientStyle::Gemini
    } else if api_key.is_some() {
        ClientStyle::Anthropic
    } else {
        ClientStyle::OpenAi
    };

    Ok(Credential {
        key: key.to_string(),
        style,
    })
}

fn extract_query_key(raw_query: Option<&str>) -> Result<Option<String>, GatewayError> {
    let Some(raw) = raw_query.map(str::trim).filter(|q| !q.is_empty()) else {
        return Ok(None);
    };
    let raw = raw.strip_prefix('?').unwrap_or(raw);
    let Ok(url) = reqwest::Url::parse(&format!("http://akhub.invalid/?{raw}")) else {
        return Ok(None);
    };
    let mut found: Option<String> = None;
    for (name, value) in url.query_pairs() {
        if !name.eq_ignore_ascii_case("key") {
            continue;
        }
        let trimmed = value.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(existing) = found.as_deref() {
            if existing != trimmed {
                return Err(GatewayError::new(
                    ErrorCode::AuthInvalid,
                    "查询参数中存在多个不一致的 key，请只提供一个",
                ));
            }
        } else {
            found = Some(trimmed.to_string());
        }
    }
    Ok(found)
}

/// 校验凭据并定位分组。Key 唯一对应一个分组，因此调度天然被限制在组内。
pub fn authenticate<'a>(
    config: &'a crate::config::RuntimeConfig,
    digest: &KeyDigest,
    credential: &Credential,
) -> Result<&'a std::sync::Arc<GroupView>, GatewayError> {
    config
        .group_by_key_digest(&digest.digest_hex(&credential.key))
        .ok_or_else(|| GatewayError::new(ErrorCode::AuthInvalid, "分组 Key 无效"))
}

/// 客户端偏好的错误体形状。未知入口时按鉴权头推断。
pub fn error_protocol(credential: Option<&Credential>) -> Protocol {
    match credential.map(|c| c.style) {
        Some(ClientStyle::Anthropic) => Protocol::AnthropicMessages,
        Some(ClientStyle::Gemini) => Protocol::Gemini,
        Some(ClientStyle::OpenAi) | None => Protocol::OpenAiChat,
    }
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.insert(*name, HeaderValue::from_str(value).unwrap());
        }
        map
    }

    #[test]
    fn accepts_bearer_as_an_openai_style_client() {
        let credential =
            extract_credential(&headers(&[("authorization", "Bearer akh-abc")])).unwrap();
        assert_eq!(credential.key, "akh-abc");
        assert_eq!(credential.style, ClientStyle::OpenAi);
        assert!(!credential.is_anthropic());
        assert!(!credential.is_gemini());
    }

    #[test]
    fn accepts_x_api_key_as_an_anthropic_style_client() {
        let credential = extract_credential(&headers(&[("x-api-key", "akh-abc")])).unwrap();
        assert_eq!(credential.key, "akh-abc");
        assert_eq!(credential.style, ClientStyle::Anthropic);
        assert!(credential.is_anthropic());
    }

    #[test]
    fn accepts_x_goog_api_key_and_query_key_as_gemini_style() {
        let by_header = extract_credential(&headers(&[("x-goog-api-key", "akh-gem")])).unwrap();
        assert_eq!(by_header.key, "akh-gem");
        assert_eq!(by_header.style, ClientStyle::Gemini);
        assert!(by_header.is_gemini());

        let by_query =
            extract_credential_with_query(&HeaderMap::new(), Some("alt=sse&key=akh-gem")).unwrap();
        assert_eq!(by_query.key, "akh-gem");
        assert_eq!(by_query.style, ClientStyle::Gemini);
    }

    #[test]
    fn conflicting_headers_or_query_keys_are_rejected_rather_than_guessed() {
        let error = extract_credential(&headers(&[
            ("authorization", "Bearer akh-a"),
            ("x-api-key", "akh-b"),
        ]))
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::AuthInvalid);

        let error = extract_credential_with_query(
            &headers(&[("x-goog-api-key", "akh-a")]),
            Some("key=akh-b"),
        )
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::AuthInvalid);

        let error = extract_credential_with_query(&HeaderMap::new(), Some("key=akh-a&key=akh-b"))
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::AuthInvalid);
    }

    #[test]
    fn identical_headers_resolve_to_the_most_specific_shape() {
        let credential = extract_credential(&headers(&[
            ("authorization", "Bearer akh-a"),
            ("x-api-key", "akh-a"),
        ]))
        .unwrap();
        assert_eq!(
            credential.style,
            ClientStyle::Anthropic,
            "两者相同时按 x-api-key 判定（§7.3）"
        );

        let gemini = extract_credential_with_query(
            &headers(&[("authorization", "Bearer akh-a")]),
            Some("key=akh-a"),
        )
        .unwrap();
        assert_eq!(gemini.style, ClientStyle::Gemini);
    }

    #[test]
    fn missing_or_empty_credentials_are_rejected() {
        assert_eq!(
            extract_credential(&HeaderMap::new()).unwrap_err().code,
            ErrorCode::AuthInvalid
        );
        assert_eq!(
            extract_credential(&headers(&[("authorization", "Bearer ")]))
                .unwrap_err()
                .code,
            ErrorCode::AuthInvalid
        );
        assert_eq!(
            extract_credential_with_query(&HeaderMap::new(), Some("key="))
                .unwrap_err()
                .code,
            ErrorCode::AuthInvalid
        );
    }

    #[test]
    fn error_shape_follows_the_authentication_header() {
        let anthropic = Credential {
            key: "k".into(),
            style: ClientStyle::Anthropic,
        };
        let gemini = Credential {
            key: "k".into(),
            style: ClientStyle::Gemini,
        };
        assert_eq!(
            error_protocol(Some(&anthropic)),
            Protocol::AnthropicMessages
        );
        assert_eq!(error_protocol(Some(&gemini)), Protocol::Gemini);
        assert_eq!(error_protocol(None), Protocol::OpenAiChat);
    }
}
