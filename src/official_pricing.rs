//! 官方基准价目录（`models.dev/api.json` + 内置国模官方人民币锚点兜底）。
//!
//! 职责边界：
//! - 内存中通过 [`ArcSwap`] 维护不可变快照，查询完全无锁、零网络阻塞、零 DB 开销。
//! - 启动即预载内置国模锚点（离线与单测场景同样可用）；后台任务按周期异步拉取
//!   `https://models.dev/api.json`（可通过 `AKHUB_OFFICIAL_PRICING_URL` 覆盖或设 `off` 关闭），
//!   拉取失败仅记录脱敏告警并保留旧快照。
//! - 供应商合并按优先级：`第一方厂商前缀精确匹配 (0) < 第一方厂商 (1) < 主流直连云 (2) < 聚合渠道 (3) < 内置国模锚点 (4)`，
//!   避免 `amazon-bedrock` / `openrouter` 等按字母靠前的渠道覆盖真正官方定价。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use arc_swap::ArcSwap;
use serde_json::Value;

use crate::domain::Multiplier;
use crate::multiplier::probe::parse_json_price;
use crate::upstream::UpstreamClient;

/// 默认 `models.dev` 官方价格目录地址。
pub const DEFAULT_MODELS_DEV_URL: &str = "https://models.dev/api.json";
/// 响应体上限（16 MiB），防止异常上游导致内存暴涨。
const MAX_CATALOG_BODY: usize = 16 * 1024 * 1024;
/// 拉取超时。
const FETCH_TIMEOUT: Duration = Duration::from_secs(15);
const USER_AGENT: &str = concat!("akhub/", env!("CARGO_PKG_VERSION"));

/// 返回给管理后台的官方价格（统一折算为 USD/MTok）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfficialPriceUsd {
    pub input_per_mtok: Option<Multiplier>,
    pub output_per_mtok: Option<Multiplier>,
    pub cache_read_per_mtok: Option<Multiplier>,
    pub cache_write_per_mtok: Option<Multiplier>,
    /// `"models.dev"` | `"builtin_domestic"`
    pub source: &'static str,
    pub matched_model: String,
}

/// 目录内部条目（保留原始币种与合并优先级）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogEntry {
    pub model: String,
    pub currency: &'static str,
    pub input_per_mtok: Option<Multiplier>,
    pub output_per_mtok: Option<Multiplier>,
    pub cache_read_per_mtok: Option<Multiplier>,
    pub cache_write_per_mtok: Option<Multiplier>,
    pub source: &'static str,
    /// 数值越小优先级越高。
    pub priority: u8,
}

impl CatalogEntry {
    fn richness(&self) -> u8 {
        u8::from(self.input_per_mtok.is_some())
            + u8::from(self.output_per_mtok.is_some())
            + u8::from(self.cache_read_per_mtok.is_some())
            + u8::from(self.cache_write_per_mtok.is_some())
    }

    fn should_replace(&self, existing: &CatalogEntry) -> bool {
        self.priority < existing.priority
            || (self.priority == existing.priority && self.richness() > existing.richness())
    }

    fn to_usd(&self, cny_per_usd: Multiplier) -> Option<OfficialPriceUsd> {
        let convert = |opt: Option<Multiplier>| -> Option<Multiplier> {
            let value = opt?;
            if self.currency == "CNY" {
                cny_to_usd_round4(value, cny_per_usd)
            } else {
                Some(value)
            }
        };
        let input_per_mtok = convert(self.input_per_mtok);
        let output_per_mtok = convert(self.output_per_mtok);
        if input_per_mtok.is_none() && output_per_mtok.is_none() {
            return None;
        }
        Some(OfficialPriceUsd {
            input_per_mtok,
            output_per_mtok,
            cache_read_per_mtok: convert(self.cache_read_per_mtok),
            cache_write_per_mtok: convert(self.cache_write_per_mtok),
            source: self.source,
            matched_model: self.model.clone(),
        })
    }
}

struct CatalogSnapshot {
    entries: HashMap<String, CatalogEntry>,
    refreshed_at: Option<i64>,
}

/// 进程内无锁官方价格注册表。
pub struct Registry {
    current: ArcSwap<CatalogSnapshot>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub fn new() -> Self {
        Self {
            current: ArcSwap::from_pointee(CatalogSnapshot {
                entries: builtin_domestic_entries(),
                refreshed_at: None,
            }),
        }
    }

    /// 按候选模型名列表（如 `[public_name, upstream_model]`）查找官方基准价（USD/MTok）。
    pub fn lookup_usd(&self, names: &[&str], cny_per_usd: Multiplier) -> Option<OfficialPriceUsd> {
        let snap = self.current.load();
        for raw in names {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(entry) = lookup_entry(&snap.entries, trimmed) {
                return entry.to_usd(cny_per_usd);
            }
        }
        None
    }

    /// 最近一次成功从远程刷新目录的 Unix 时间戳。
    pub fn refreshed_at(&self) -> Option<i64> {
        self.current.load().refreshed_at
    }

    /// 使用给定解析结果更新快照（仍以内置国模锚点兜底）。
    #[cfg(test)]
    pub(crate) fn replace_with_entries(&self, mut entries: HashMap<String, CatalogEntry>) {
        merge_builtin_fallback(&mut entries);
        self.current.store(Arc::new(CatalogSnapshot {
            entries,
            refreshed_at: Some(crate::storage::now_unix()),
        }));
    }

    /// 从远程（或本地测试）URL 拉取 `models.dev/api.json` 并原子替换缓存快照。
    pub async fn fetch_and_update(&self, client: &UpstreamClient, url: &str) -> Result<usize> {
        let parsed = reqwest::Url::parse(url.trim()).context("官方价格目录 URL 非法")?;
        if !matches!(parsed.scheme(), "http" | "https") {
            bail!("官方价格目录仅支持 http/https");
        }
        let allow_private = is_loopback_host(&parsed);
        let resp = client
            .http_for(allow_private)
            .get(parsed)
            .header(reqwest::header::ACCEPT, "application/json")
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .timeout(FETCH_TIMEOUT)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", crate::security::redact::text(&e.to_string())))
            .context("请求官方价格目录失败")?;
        let status = resp.status();
        if !status.is_success() {
            bail!("官方价格目录返回 HTTP {status}");
        }
        if let Some(len) = resp.content_length()
            && len as usize > MAX_CATALOG_BODY
        {
            bail!("官方价格目录响应体超过上限");
        }
        let body = read_body_capped(resp, MAX_CATALOG_BODY).await?;
        let mut entries = parse_models_dev_json(&body)?;
        if entries.is_empty() {
            bail!("官方价格目录未解析到任何有效模型定价");
        }
        let remote_count = entries.len();
        merge_builtin_fallback(&mut entries);
        self.current.store(Arc::new(CatalogSnapshot {
            entries,
            refreshed_at: Some(crate::storage::now_unix()),
        }));
        Ok(remote_count)
    }
}

fn is_loopback_host(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let clean = host.trim_start_matches('[').trim_end_matches(']');
    if clean.eq_ignore_ascii_case("localhost") {
        return true;
    }
    clean
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

async fn read_body_capped(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.context("读取官方价格目录响应流失败")? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            bail!("官方价格目录响应体超过上限");
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// 标准化模型名以便跨厂商与变体匹配（转小写、去厂商前缀、`.`/`_`/空格 -> `-`）。
pub fn canonical_model_key(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    let stripped = lower.rsplit('/').next().unwrap_or(&lower);
    let mut out = String::with_capacity(stripped.len());
    for ch in stripped.chars() {
        match ch {
            '.' | '_' | ' ' => out.push('-'),
            _ => out.push(ch),
        }
    }
    out
}

/// 解析 `models.dev/api.json` 为按优先级合并后的模型定价字典。
pub fn parse_models_dev_json(body: &[u8]) -> Result<HashMap<String, CatalogEntry>> {
    let root: Value = serde_json::from_slice(body).context("models.dev JSON 解析失败")?;
    let Some(providers) = root.as_object() else {
        bail!("models.dev 顶层结构不是对象");
    };

    let mut entries: HashMap<String, CatalogEntry> = HashMap::new();
    for (provider_id, provider_val) in providers {
        let Some(models) = provider_val.get("models").and_then(Value::as_object) else {
            continue;
        };
        let prov_lower = provider_id.trim().to_ascii_lowercase();
        for (model_id, model_val) in models {
            let Some(cost) = model_val.get("cost").and_then(Value::as_object) else {
                continue;
            };
            let input_per_mtok = cost.get("input").and_then(parse_json_price);
            let output_per_mtok = cost.get("output").and_then(parse_json_price);
            let cache_read_per_mtok = cost.get("cache_read").and_then(parse_json_price);
            let cache_write_per_mtok = cost.get("cache_write").and_then(parse_json_price);
            if input_per_mtok.is_none() && output_per_mtok.is_none() {
                continue;
            }
            let key = canonical_model_key(model_id);
            if key.is_empty() {
                continue;
            }
            let candidate = CatalogEntry {
                model: model_id.clone(),
                currency: "USD",
                input_per_mtok,
                output_per_mtok,
                cache_read_per_mtok,
                cache_write_per_mtok,
                source: "models.dev",
                priority: provider_priority(&prov_lower, &key),
            };
            match entries.get(&key) {
                Some(existing) if !candidate.should_replace(existing) => {}
                _ => {
                    entries.insert(key, candidate);
                }
            }
        }
    }
    Ok(entries)
}

fn provider_priority(provider: &str, canonical_model: &str) -> u8 {
    let prefix_match = match provider {
        "openai" => {
            canonical_model.starts_with("gpt-")
                || canonical_model.starts_with("o1")
                || canonical_model.starts_with("o3")
                || canonical_model.starts_with("o4")
                || canonical_model.starts_with("chatgpt-")
                || canonical_model.starts_with("codex-")
        }
        "anthropic" => canonical_model.starts_with("claude-"),
        "google" => canonical_model.starts_with("gemini-") || canonical_model.starts_with("gemma-"),
        "deepseek" => canonical_model.starts_with("deepseek-"),
        "xai" => canonical_model.starts_with("grok-"),
        "alibaba" | "alibaba-cn" => canonical_model.starts_with("qwen"),
        "zhipuai" | "zhipuai-coding-plan" => canonical_model.starts_with("glm-"),
        "moonshotai" | "moonshotai-cn" => {
            canonical_model.starts_with("kimi-") || canonical_model.starts_with("moonshot-")
        }
        "minimax" | "minimax-cn" => canonical_model.starts_with("minimax-"),
        "mistral" => {
            canonical_model.starts_with("mistral-")
                || canonical_model.starts_with("codestral-")
                || canonical_model.starts_with("pixtral-")
        }
        _ => false,
    };
    if prefix_match {
        return 0;
    }
    if matches!(
        provider,
        "openai"
            | "anthropic"
            | "google"
            | "deepseek"
            | "xai"
            | "mistral"
            | "cohere"
            | "zhipuai"
            | "alibaba"
            | "alibaba-cn"
            | "moonshotai"
            | "moonshotai-cn"
            | "minimax"
            | "minimax-cn"
            | "xiaomi"
            | "volcengine"
            | "bytedance"
    ) {
        return 1;
    }
    if matches!(
        provider,
        "google-vertex" | "google-vertex-anthropic" | "azure" | "amazon-bedrock"
    ) {
        return 2;
    }
    3
}

/// 内置国模官方人民币基准价锚点（仅在 `models.dev` 未收录或离线时兜底）。
fn builtin_domestic_entries() -> HashMap<String, CatalogEntry> {
    let entries: &[(&str, &str, &str, &str)] = &[
        ("deepseek-v4.1-flash", "2", "8", "0.04"),
        ("deepseek-v4-flash", "2", "8", "0.04"),
        ("deepseek-flash", "2", "8", "0.04"),
        ("deepseek-v4-pro", "9", "27", "0.3"),
        ("qwen4-max", "10", "30", "0.5"),
        ("qwen3.8-max", "12", "36", "1.5"),
        ("qwen3.8-flash", "0.8", "2.7", "0.1"),
        ("glm-5.3-prime", "16", "56", "4"),
        ("glm-5.4", "8", "28", "2"),
        ("glm-5.3", "8", "28", "2"),
        ("glm-5.3-flashx", "2", "7", "0.5"),
        ("glm-5.3-flash", "0.8", "2.8", "0.23"),
        ("kimi-k3", "20", "100", "2"),
        ("kimi-k3.1-pro", "13", "68", "1.3"),
        ("kimi-k2.7", "6.5", "27", "1.3"),
        ("kimi-k2.8", "3.75", "15", "1"),
        ("minimax-m4", "5", "20", "0.3"),
        ("minimax-m4-highspeed", "10", "40", "0.6"),
        ("minimax-m3", "2", "8", "0.4"),
        ("minimax-m3.1-flash", "1", "4", "0.1"),
        ("doubao-seed-2.1-pro", "6", "30", "1.2"),
    ];
    let mut map = HashMap::with_capacity(entries.len());
    for (name, inp, outp, readp) in entries {
        map.insert(
            canonical_model_key(name),
            CatalogEntry {
                model: (*name).into(),
                currency: "CNY",
                input_per_mtok: Multiplier::parse(inp).ok(),
                output_per_mtok: Multiplier::parse(outp).ok(),
                cache_read_per_mtok: Multiplier::parse(readp).ok(),
                cache_write_per_mtok: None,
                source: "builtin_domestic",
                priority: 4,
            },
        );
    }
    map
}

fn merge_builtin_fallback(entries: &mut HashMap<String, CatalogEntry>) {
    for (k, v) in builtin_domestic_entries() {
        entries.entry(k).or_insert(v);
    }
}

fn lookup_entry<'a>(
    entries: &'a HashMap<String, CatalogEntry>,
    raw_name: &str,
) -> Option<&'a CatalogEntry> {
    let key = canonical_model_key(raw_name);
    if key.is_empty() {
        return None;
    }
    if let Some(hit) = entries.get(&key) {
        return Some(hit);
    }
    if let Some(stripped) = strip_date_suffix(&key)
        && let Some(hit) = entries.get(stripped)
    {
        return Some(hit);
    }
    if let Some(stripped) = strip_variant_suffix(&key) {
        if let Some(hit) = entries.get(stripped) {
            return Some(hit);
        }
        if let Some(no_date) = strip_date_suffix(stripped)
            && let Some(hit) = entries.get(no_date)
        {
            return Some(hit);
        }
    }
    None
}

fn strip_date_suffix(key: &str) -> Option<&str> {
    // `-YYYY-MM-DD`
    let parts: Vec<&str> = key.rsplitn(4, '-').collect();
    if parts.len() == 4
        && parts[0].len() == 2
        && parts[1].len() == 2
        && parts[2].len() == 4
        && parts[0].bytes().all(|b| b.is_ascii_digit())
        && parts[1].bytes().all(|b| b.is_ascii_digit())
        && parts[2].bytes().all(|b| b.is_ascii_digit())
    {
        let trim_len = parts[0].len() + parts[1].len() + parts[2].len() + 3;
        return key.get(..key.len().saturating_sub(trim_len));
    }
    // `-YYYYMMDD` 或 `-MMDD`
    if let Some((prefix, tail)) = key.rsplit_once('-')
        && (tail.len() == 4 || tail.len() == 8)
        && tail.bytes().all(|b| b.is_ascii_digit())
    {
        return Some(prefix);
    }
    None
}

fn strip_variant_suffix(key: &str) -> Option<&str> {
    for suffix in [
        "-thinking",
        "-latest",
        "-preview",
        "-exp",
        "-high",
        "-medium",
        "-low",
    ] {
        if let Some(prefix) = key.strip_suffix(suffix)
            && !prefix.is_empty()
        {
            return Some(prefix);
        }
    }
    None
}

/// CNY 按汇率折算为 USD，四舍五入保留 4 位小数（避免出现 `$0.277778` 过长尾数）。
fn cny_to_usd_round4(amount: Multiplier, cny_per_usd: Multiplier) -> Option<Multiplier> {
    if cny_per_usd <= Multiplier::ZERO {
        return None;
    }
    let num = (amount.raw() as i128) * 10_000_i128;
    let den = cny_per_usd.raw() as i128;
    let q = (num + den / 2) / den;
    let raw = q.checked_mul(100)?;
    i64::try_from(raw).ok().map(Multiplier::from_raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::get;
    use tokio::net::TcpListener;

    fn m(s: &str) -> Multiplier {
        Multiplier::parse(s).unwrap()
    }

    #[test]
    fn prefers_first_party_provider_over_alphabetically_earlier_aggregators() {
        let raw = serde_json::json!({
            "amazon-bedrock": {
                "models": {
                    "claude-sonnet-4-5": {
                        "cost": { "input": 3.3, "output": 16.5, "cache_read": 0.33 }
                    }
                }
            },
            "openrouter": {
                "models": {
                    "gpt-5": {
                        "cost": { "input": 9.9, "output": 99.0 }
                    }
                }
            },
            "anthropic": {
                "models": {
                    "claude-sonnet-4-5": {
                        "cost": { "input": 3, "output": 15, "cache_read": 0.3, "cache_write": 3.75 }
                    }
                }
            },
            "openai": {
                "models": {
                    "gpt-5": {
                        "cost": { "input": 1.25, "output": 10, "cache_read": 0.125 }
                    }
                }
            }
        });
        let entries = parse_models_dev_json(raw.to_string().as_bytes()).unwrap();
        let reg = Registry::new();
        reg.replace_with_entries(entries);

        let claude = reg
            .lookup_usd(&["claude-sonnet-4-5-20250929"], m("7.2"))
            .unwrap();
        assert_eq!(claude.source, "models.dev");
        assert_eq!(claude.input_per_mtok, Some(m("3")));
        assert_eq!(claude.output_per_mtok, Some(m("15")));
        assert_eq!(claude.cache_read_per_mtok, Some(m("0.3")));
        assert_eq!(claude.cache_write_per_mtok, Some(m("3.75")));

        let gpt = reg
            .lookup_usd(&["openai/gpt-5-thinking"], m("7.2"))
            .unwrap();
        assert_eq!(gpt.source, "models.dev");
        assert_eq!(gpt.input_per_mtok, Some(m("1.25")));
        assert_eq!(gpt.output_per_mtok, Some(m("10")));
        assert_eq!(gpt.cache_read_per_mtok, Some(m("0.125")));
    }

    #[test]
    fn falls_back_to_builtin_domestic_cny_and_strips_date_suffix() {
        let reg = Registry::new();
        let hit = reg
            .lookup_usd(&["deepseek-v4.1-flash-1214"], m("7.2"))
            .unwrap();
        assert_eq!(hit.source, "builtin_domestic");
        // 2 / 7.2 = 0.27777... -> 0.2778; 8 / 7.2 = 1.1111... -> 1.1111
        assert_eq!(hit.input_per_mtok, Some(m("0.2778")));
        assert_eq!(hit.output_per_mtok, Some(m("1.1111")));
        assert_eq!(hit.cache_read_per_mtok, Some(m("0.0056")));
    }

    #[tokio::test]
    async fn fetches_updates_and_preserves_cache_on_error() {
        let ok_app = Router::new().route(
            "/api.json",
            get(|| async {
                axum::Json(serde_json::json!({
                    "openai": {
                        "models": {
                            "gpt-test": {
                                "cost": { "input": 2, "output": 10, "cache_read": 0.2 }
                            }
                        }
                    }
                }))
            }),
        );
        let ok_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_addr = ok_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(ok_listener, ok_app).await;
        });

        let fail_app = Router::new().route(
            "/api.json",
            get(|| async { (StatusCode::BAD_GATEWAY, "boom") }),
        );
        let fail_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fail_addr = fail_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(fail_listener, fail_app).await;
        });

        let reg = Registry::new();
        let client = UpstreamClient::new().unwrap();
        let count = reg
            .fetch_and_update(&client, &format!("http://{ok_addr}/api.json"))
            .await
            .unwrap();
        assert_eq!(count, 1);
        assert!(reg.refreshed_at().is_some());
        assert_eq!(
            reg.lookup_usd(&["gpt-test"], m("7.2"))
                .unwrap()
                .input_per_mtok,
            Some(m("2"))
        );

        // 刷新失败不应丢弃已缓存数据
        let err = reg
            .fetch_and_update(&client, &format!("http://{fail_addr}/api.json"))
            .await;
        assert!(err.is_err());
        assert_eq!(
            reg.lookup_usd(&["gpt-test"], m("7.2"))
                .unwrap()
                .output_per_mtok,
            Some(m("10"))
        );
    }
}
