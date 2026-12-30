//! 日志与错误信息脱敏（§23.4、§24.1）。

/// 需要在日志中屏蔽的请求头名称（小写匹配）。
const SENSITIVE_HEADERS: &[&str] = &[
    "authorization",
    "x-api-key",
    "x-goog-api-key",
    "api-key",
    "cookie",
    "set-cookie",
    "proxy-authorization",
    "new-api-user",
    "x-akhub-session",
];

/// 判断某个请求头是否必须脱敏后才能进入日志。
pub fn is_sensitive_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SENSITIVE_HEADERS.contains(&lower.as_str())
}

/// 把凭据压缩成"前缀 + 长度"形式，既可用于排查又不泄漏密钥。
///
/// **幂等**：对已经脱敏过的文本再跑一次不会变成"脱敏的脱敏"。全局日志层会对
/// 所有输出再过一遍，而调用点自己也常常先脱敏一次，两次都得安全。
pub fn secret(value: &str) -> String {
    if value.contains('…') {
        return value.to_string();
    }
    let visible: String = value.chars().take(6).collect();
    format!("{visible}…({} 字符)", value.chars().count())
}

/// 后台展示用的掩码：保留首尾、中间一律打星。
///
/// 与 [`secret`] 的区别是**用途**：那个是给日志的，宁可只留前缀也不要让人拼出
/// 全貌；这个是给管理员的，得让他一眼认出"这是哪一把 Key"，所以尾部也要留。
/// 但它**绝不能**被当成可提交的值写回库里——前端只拿它当占位提示，真值要经
/// `POST /accounts/{id}/keys/{key_id}/reveal` 单独取（会留审计）。
///
/// 长度不外泄：星号数量固定，短 Key 也只会露出更少。
pub fn mask(value: &str) -> String {
    let chars: Vec<char> = value.chars().collect();
    let len = chars.len();
    // 首部 6 位（`sk-live` 这种前缀能一眼看出是哪把、哪个站），尾部 4 位
    // 用来对号。短 Key 按比例退让：中间至少要还藏着 4 位，露掉大半就等于没打码。
    let (head, tail) = match len {
        n if n >= 14 => (6, 4),
        n if n >= 10 => (3, 3),
        n if n >= 6 => (2, 2),
        // 再短就一个字符都别露：首尾各留一位也等于给出大半个 Key。
        _ => return "****".to_string(),
    };
    format!(
        "{}****{}",
        chars[..head].iter().collect::<String>(),
        chars[len - tail..].iter().collect::<String>()
    )
}

/// 脱敏单个请求头值。
pub fn header_value(name: &str, value: &str) -> String {
    if is_sensitive_header(name) {
        secret(value)
    } else {
        value.to_string()
    }
}

/// 密钥前缀。上游把 Key 回显在错误正文里的情况并不少见，转发这类文本前
/// 必须先过一遍脱敏。
const KEY_PREFIXES: &[&str] = &["sk-", "sk_", "akh-", "akhmcp_", "AIza", "uak_"];
/// 没有前缀但足够长的连续 Token 字符也按密钥处理。
const OPAQUE_LEN: usize = 32;
/// 词两侧允许剥掉的标点。
///
/// 必须包含中文标点：日志与后台提示都是中文写的，一句
/// `（GET https://…?token=sk-xxx）` 里的 Key 后面紧跟的就是全角括号。少了它，
/// 这个词整体会被判成“不是密钥”——密钥就这么原样落进 `last_error` 并显示在
/// 后台（§23.4）。
const PUNCTUATION: &str = "\"'`,;()[]{}<>（）【】「」《》、。，；：！？…—";

/// 只有经过当前账号上下文脱敏的原因，才允许覆盖通用客户提示。
#[derive(Debug, Clone)]
pub(crate) struct PublicMessage(String);

impl PublicMessage {
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone)]
pub(crate) struct ErrorRedactor {
    private_values: Vec<zeroize::Zeroizing<String>>,
}

impl ErrorRedactor {
    pub(crate) fn new(account: &str, base_url: &str, key: &str) -> Self {
        let host = reqwest::Url::parse(base_url)
            .ok()
            .and_then(|url| url.host_str().map(str::to_owned))
            .unwrap_or_default();
        let mut values: Vec<_> = [account, base_url, &host, key]
            .into_iter()
            .filter(|value| !value.is_empty())
            .map(|value| zeroize::Zeroizing::new(value.to_owned()))
            .collect();
        values.sort_by_key(|value| std::cmp::Reverse(value.len()));
        values.dedup();
        Self {
            private_values: values,
        }
    }

    pub(crate) fn message(&self, raw: &str) -> PublicMessage {
        let mut result = raw.to_owned();
        for value in &self.private_values {
            let lower = result.to_ascii_lowercase();
            let needle = value.to_ascii_lowercase();
            let mut masked = String::new();
            let mut previous = 0;
            for (offset, _) in lower.match_indices(&needle) {
                // 短账号名 A / 10 不应误伤 auto 或 1024x1024。
                if value.is_ascii() && value.len() <= 2 {
                    let word = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_';
                    if offset
                        .checked_sub(1)
                        .and_then(|i| result.as_bytes().get(i))
                        .is_some_and(word)
                        || result
                            .as_bytes()
                            .get(offset + value.len())
                            .is_some_and(word)
                    {
                        continue;
                    }
                }
                masked.push_str(&result[previous..offset]);
                masked.push_str("[已隐藏]");
                previous = offset + value.len();
            }
            masked.push_str(&result[previous..]);
            result = masked;
        }
        // 完整 URL 可能带凭据、私有地址或查询令牌，不应进入客户消息。
        let lower = result.to_ascii_lowercase();
        let mut masked = String::new();
        let mut previous = 0;
        for (start, _) in lower.match_indices("http") {
            if start < previous
                || !(lower[start..].starts_with("https://")
                    || lower[start..].starts_with("http://"))
            {
                continue;
            }
            let end = result[start..]
                .find(|c: char| c.is_whitespace() || "\"'<>),;".contains(c))
                .map(|length| start + length)
                .unwrap_or(result.len());
            masked.push_str(&result[previous..start]);
            masked.push_str("[地址已隐藏]");
            previous = end;
        }
        masked.push_str(&result[previous..]);
        result = masked;
        let result: String = text(&result)
            .chars()
            .filter(|c| !c.is_control() || c.is_whitespace())
            .take(1200)
            .collect();
        PublicMessage(if result.trim().is_empty() {
            "服务未返回具体错误原因，请提供请求编号联系管理员".into()
        } else {
            result
        })
    }

    pub(crate) fn payload(&self, value: &serde_json::Value) -> PublicMessage {
        // Gemini 流式接口的错误有时包裹在 JSON 数组内：`[{"error": {"message": "..."}}]`。
        let target = value
            .as_array()
            .and_then(|items| items.first())
            .unwrap_or(value);
        let message = [
            "/error/message",
            "/response/error/message",
            "/message",
            "/error",
            "/detail",
        ]
        .iter()
        .find_map(|path| {
            target
                .pointer(path)
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or("");
        self.message(message)
    }
}

/// 脱敏 URI 查询串中的 `key=...` 参数（大小写不敏感，且兼容百分号编码的参数名如 `%6bey=`），
/// 防止 Gemini `?key=` 进入访问日志。
pub fn redact_uri_query(uri: &str) -> std::borrow::Cow<'_, str> {
    let Some((before_q, after_q)) = uri.split_once('?') else {
        return std::borrow::Cow::Borrowed(uri);
    };
    let (query, fragment) = match after_q.split_once('#') {
        Some((q, f)) => (q, Some(f)),
        None => (after_q, None),
    };
    let mut changed = false;
    let mut parts = Vec::new();
    for pair in query.split('&') {
        if let Some((name, _value)) = pair.split_once('=')
            && decode_query_key_name(name).eq_ignore_ascii_case("key")
        {
            changed = true;
            parts.push(format!("{name}=[REDACTED]"));
        } else {
            parts.push(pair.to_string());
        }
    }
    if !changed {
        return std::borrow::Cow::Borrowed(uri);
    }
    let mut out = format!("{before_q}?{}", parts.join("&"));
    if let Some(frag) = fragment {
        out.push('#');
        out.push_str(frag);
    }
    std::borrow::Cow::Owned(out)
}

/// 按 `application/x-www-form-urlencoded` 规则解码查询参数名（与 `url::Url::query_pairs()` 一致），
/// 确保 `%6bey=` / `%4B%45%59=` 等编码变体无法绕过脱敏。
fn decode_query_key_name(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// 脱敏一段自由文本：把看起来像密钥的片段替换成"前缀 + 长度"。
///
/// 宁可多脱一点也不能漏：误伤一个长哈希只是日志难看一点，漏掉一把 Key 是
/// 事故。
pub fn text(raw: &str) -> String {
    raw.split_inclusive(char::is_whitespace)
        .map(redact_word)
        .collect()
}

/// 处理一个以空白结尾的词。
///
/// 依次剥掉尾随空白、两侧标点、`key=` / `Authorization:` 这类前导，只对真正
/// 的值做判断；替换时把剥掉的部分原样拼回去，保证句子其余部分不受影响。
fn redact_word(chunk: &str) -> String {
    let word = chunk.trim_end();
    let tail = &chunk[word.len()..];

    let is_punctuation = |c: char| PUNCTUATION.contains(c);
    let start = word.len() - word.trim_start_matches(is_punctuation).len();
    let end = word.trim_end_matches(is_punctuation).len();
    if start >= end {
        return chunk.to_string();
    }
    let (head, rest) = word.split_at(start);
    let (core, punctuation_tail) = rest.split_at(end - start);
    let (lead, value) = match core.rfind(['=', ':']) {
        Some(index) => core.split_at(index + 1),
        None => ("", core),
    };

    if looks_like_key(value) {
        format!("{head}{lead}{}{punctuation_tail}{tail}", secret(value))
    } else {
        chunk.to_string()
    }
}

fn looks_like_key(value: &str) -> bool {
    KEY_PREFIXES
        .iter()
        .any(|prefix| value.len() > prefix.len() + 4 && value.starts_with(prefix))
        || (value.len() >= OPAQUE_LEN
            && value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_error_keeps_parameters_but_removes_private_identity_and_credentials() {
        let redactor = ErrorRedactor::new(
            "私人渠道-xkiro",
            "https://upstream.example/api",
            "tiny-secret",
        );
        let message = "私人渠道-xkiro: Unsupported size \"auto\". Supported: 1024x1024, 1024x1536. upstream.example key=tiny-secret https://another.example/debug?token=foo";
        let public = redactor.message(message);
        for private in [
            "私人渠道-xkiro",
            "upstream.example",
            "tiny-secret",
            "another.example",
            "token=foo",
        ] {
            assert!(!public.as_str().contains(private), "{public:?}");
        }
        assert!(public.as_str().contains("Unsupported size \"auto\""));
        assert!(public.as_str().contains("1024x1024, 1024x1536"));
        assert_eq!(redactor.message(public.as_str()).as_str(), public.as_str());
    }

    #[test]
    fn structured_error_only_exposes_message_not_debug_fields() {
        let redactor =
            ErrorRedactor::new("Private-Channel", "https://upstream.example", "short-key");
        let public = redactor.payload(&serde_json::json!({"error":{"message":null},"message":"PRIVATE-CHANNEL: invalid size auto","debug":"never exposed"}));
        assert!(public.as_str().contains("invalid size auto"));
        assert!(!public.as_str().contains("PRIVATE-CHANNEL"));
        assert!(!public.as_str().contains("never exposed"));
    }

    #[test]
    fn short_account_names_do_not_destroy_parameter_values() {
        let redactor = ErrorRedactor::new("A", "", "");
        assert_eq!(
            redactor.message("A: size auto; 1024x1024").as_str(),
            "[已隐藏]: size auto; 1024x1024"
        );
        let redactor = ErrorRedactor::new("10", "", "");
        assert_eq!(
            redactor.message("10: size 1024x1024").as_str(),
            "[已隐藏]: size 1024x1024"
        );
    }

    /// 脱敏必须幂等：全局日志层会对所有输出再过一遍，而调用点自己也常常
    /// 先脱敏一次。不幂等的话日志里会出现"脱敏的脱敏"。
    #[test]
    fn redaction_is_idempotent() {
        let once = text("上游拒绝 sk-abcdef1234567890 这个 Key");
        let twice = text(&once);
        assert_eq!(once, twice, "二次脱敏不该改变结果");
        assert!(!twice.contains("abcdef1234567890"), "密钥不能残留：{twice}");
    }

    /// 已知的密钥形态都要被替换掉（§20.2、§23.4）。
    #[test]
    fn every_known_key_shape_is_replaced() {
        for raw in [
            "sk-proj-abcdefghijklmnopqrstuvwxyz012345",
            "akh-abcdefghijklmnopqrstuvwxyz012345",
            "akhmcp_abcdefgh123456789",
            "Authorization: Bearer sk-abcdefghijklmnop",
            "api_key=sk_abcdefghijklmnopqrst",
        ] {
            let out = text(raw);
            assert!(out.contains('…'), "这个形态没被脱敏：{raw:?} → {out:?}");
        }
    }

    #[test]
    fn sensitive_headers_are_matched_case_insensitively() {
        assert!(is_sensitive_header("Authorization"));
        assert!(is_sensitive_header("X-Api-Key"));
        assert!(!is_sensitive_header("content-type"));
    }

    #[test]
    fn mask_keeps_head_and_tail_but_hides_the_middle() {
        // 首部 6 位（`sk-live` 这种前缀一眼能认出是哪个站、哪把 Key），尾部 4 位对号。
        let masked = mask("sk-live-0123456789abcdef");
        assert_eq!(masked, "sk-liv****cdef", "{masked}");
        // 中间那一段绝不能出现在掩码里。
        assert!(!masked.contains("0123456789ab"), "{masked}");
    }

    /// 短 Key 露出得更少，而且星号数量固定：别让人从掩码长度反推真实长度。
    #[test]
    fn mask_reveals_less_for_short_values_and_never_leaks_the_length() {
        // 10–13 位退到首尾各 3 位：中间还能藏住至少 4 位。
        assert_eq!(mask("sk-1234567"), "sk-****567");
        assert_eq!(mask("sk-abcd"), "sk****cd");
        assert_eq!(mask("sk-12345"), "sk****45");
        assert_eq!(mask("short"), "****");
        assert_eq!(mask(""), "****");
        assert_eq!(mask("a"), "****");
        // 13 位与 40 位的星号个数一致：长度不是可读信息。
        let shorter = mask("sk-1234567890");
        let longer = mask("sk-1234567890abcdefghijklmnopqrstuvwxyzABCD");
        assert_eq!(
            shorter.matches('*').count(),
            longer.matches('*').count(),
            "星号数量必须固定"
        );
    }

    #[test]
    fn secret_never_reveals_full_value() {
        let masked = secret("sk-abcdef0123456789");
        assert!(!masked.contains("0123456789"));
        assert!(masked.starts_with("sk-abc"));
    }

    #[test]
    fn non_sensitive_header_passes_through() {
        assert_eq!(
            header_value("content-type", "application/json"),
            "application/json"
        );
        assert_ne!(
            header_value("authorization", "Bearer sk-xyz-secret"),
            "Bearer sk-xyz-secret"
        );
    }

    #[test]
    fn free_text_loses_anything_that_looks_like_a_key() {
        let masked = text("上游返回 invalid key sk-abcdef0123456789xyz, 请检查");
        assert!(!masked.contains("0123456789xyz"), "{masked}");
        assert!(masked.contains("上游返回"), "非密钥文字必须原样保留");
        assert!(masked.contains("请检查"));
        assert!(masked.contains("…(22 字符),"), "标点要拼回原位：{masked}");

        // 没有前缀但足够长的不透明串同样按密钥处理，`key=value` 形式也要看值。
        let opaque = text("token=aaaaaaaabbbbbbbbccccccccdddddddd 之后");
        assert!(!opaque.contains("dddddddd"), "{opaque}");
        assert!(opaque.starts_with("token="), "{opaque}");

        let header = text("Authorization:sk-live-0123456789 已拒绝");
        assert!(!header.contains("0123456789"), "{header}");
        assert!(header.starts_with("Authorization:sk-liv"), "{header}");
    }

    #[test]
    fn a_key_followed_by_chinese_punctuation_is_still_redacted() {
        // 后台提示与日志都是中文写的，密钥后面紧跟的常常是全角标点。少了这些
        // 标点，整个词会被判成"不是密钥"——密钥原样落进 last_error 并显示在
        // 后台（§23.4）。
        let key = "445566778899aabbccddeeff00112233445566778899aabb";
        for suffix in [")", "）", "。", "：", "，", "；", "、", "」", "…", ""] {
            let masked = text(&format!(
                "探针返回 HTTP 401（GET https://x?token={key}{suffix}）"
            ));
            assert!(!masked.contains(key), "后缀 {suffix:?} 没脱敏：{masked}");
            assert!(masked.contains("探针返回 HTTP 401"), "正文要保留：{masked}");
        }
    }

    #[test]
    fn ordinary_words_and_numbers_survive_redaction() {
        let message = text("探针返回 HTTP 503，Content-Type 不是 JSON");
        assert_eq!(message, "探针返回 HTTP 503，Content-Type 不是 JSON");
        // 时间与 URL 里的冒号不能触发误判。
        assert_eq!(text("10:00:01 https://host/v1"), "10:00:01 https://host/v1");
    }

    #[test]
    fn gemini_keys_headers_array_payloads_and_uri_queries_are_redacted() {
        assert!(is_sensitive_header("x-goog-api-key"));
        assert!(is_sensitive_header("X-Goog-Api-Key"));

        let masked_key = text("invalid key AIzaSyB1234567890abcdef");
        assert!(!masked_key.contains("1234567890abcdef"), "{masked_key}");
        assert!(masked_key.contains('…'), "{masked_key}");

        let redactor = ErrorRedactor::new("gem-acc", "https://gem.example", "AIzaSecret999");
        let array_payload = serde_json::json!([
            {"error": {"code": 400, "message": "gem-acc failed with AIzaSecret999", "status": "INVALID_ARGUMENT"}}
        ]);
        let public = redactor.payload(&array_payload);
        assert!(!public.as_str().contains("gem-acc"), "{public:?}");
        assert!(!public.as_str().contains("AIzaSecret999"), "{public:?}");
        assert!(public.as_str().contains("failed with"), "{public:?}");

        assert_eq!(
            redact_uri_query("/v1beta/models/gemini:generateContent?alt=sse&key=akh-secret123"),
            "/v1beta/models/gemini:generateContent?alt=sse&key=[REDACTED]"
        );
        assert_eq!(
            redact_uri_query("/v1beta/models/gemini:generateContent?%6bey=akh-secret123&alt=sse"),
            "/v1beta/models/gemini:generateContent?%6bey=[REDACTED]&alt=sse"
        );
        assert_eq!(
            redact_uri_query("/v1beta/models/gemini:generateContent?%4B%45%59=akh-secret123"),
            "/v1beta/models/gemini:generateContent?%4B%45%59=[REDACTED]"
        );
        assert_eq!(
            redact_uri_query("/v1beta/models/gemini:generateContent?alt=sse"),
            "/v1beta/models/gemini:generateContent?alt=sse"
        );
    }
}
