//! 会话粘性：粘性键推导、绑定表与等待预算（§10）。
//!
//! 第 4 级粘性键**只哈希稳定前缀**，不含任何用户消息。这是与第一版最重要的
//! 区别：上游的 prompt cache 按前缀匹配，缓存亲和的正确单位是"前缀"而不是
//! "会话"。把第一条用户消息塞进哈希会让 `/compact` 必然打断粘性——恰好发生
//! 在上下文最大、缓存最值钱的那一刻。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::http::HeaderMap;
use hmac::{Hmac, KeyInit as _, Mac};
use sha2::Sha256;

use crate::security::KeyDigest;
use crate::storage::store::StickyBindingRow;

/// 普通粘性的滑动过期时间（§10.2）。
pub const TTL: Duration = Duration::from_secs(3600);

/// 显式会话头，按 §10.1 的第 2 级识别。
const SESSION_HEADERS: &[&str] = &[
    "x-session-affinity",
    "x-session-id",
    "session-id",
    "conversation_id",
    "x-conversation-id",
];

/// 一条粘性绑定。
///
/// 绑的是**目标 + Key**：上游的 prompt cache 按凭据隔离，只绑目标会在账号内
/// 换 Key 时把整份前缀缓存作废（§4.2.1 的不变量 B）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub target_id: String,
    /// 绑定的那把 Key 的凭据摘要。`None` 表示绑定时账号没有 Key 池语义
    /// （或来自升级前的快照），下一次成功调用即补齐。
    pub credential_digest: Option<String>,
    pub bound_at: i64,
    /// 上次真正使用该目标的时间，同时用于滑动过期与缓存新鲜度系数。
    pub last_used_at: i64,
    /// 最近一次**真正换过目标**的时刻，`None` 表示还没迁移过。
    ///
    /// 注意它和 `bound_at`/`last_used_at` 的区别：后两者每次成功调用都会刷新，
    /// 所以拿它们做迁移迟滞等于没有迟滞（每次都被推到现在）。
    pub migrated_at: Option<i64>,
    /// 上次绑定时请求体有多大。上下文被压缩（/compact）会把它砍掉一大截，
    /// 那一刻上游的前缀缓存整段失效，迁移不该再受冷却约束（§10.1 修订）。
    pub context_bytes: Option<i64>,
}

/// 粘性键：分组 + 逻辑模型 + 推导出的标识摘要。
///
/// 分组和逻辑模型必须进键：不同分组的同一个会话本来就该落到不同账号上。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Key(String);

impl Key {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// 粘性键的来源，供后台诊断"为什么这两个请求没粘在一起"。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Responses 的 `conversation` / `previous_response_id`。
    ResponseChain,
    /// 显式会话头。
    SessionHeader,
    /// `prompt_cache_key` 等协议内稳定字段。
    CacheKey,
    /// 稳定前缀 + 第一轮输入：同一项目里的**一条**会话。
    Conversation,
    /// 稳定前缀摘要（system prompt + 工具定义）。
    StablePrefix,
}
impl Origin {
    /// 稳定字符串，写进请求记录供按级统计（§24.1）。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ResponseChain => "chain",
            Self::SessionHeader => "session_header",
            Self::CacheKey => "cache_key",
            Self::Conversation => "conversation",
            Self::StablePrefix => "stable_prefix",
        }
    }
}

/// 推导粘性键（§10.1）。按优先级依次尝试，全部落空时返回 `None`。
pub fn derive(
    digest: &KeyDigest,
    group_id: &str,
    logical_model: &str,
    headers: &HeaderMap,
    body: &serde_json::Value,
) -> Option<(Key, Origin)> {
    let scope = format!("{group_id}\u{1}{logical_model}");

    // 1. 状态链与上游硬亲和资源：资源本身绑在原账号上
    //    （Responses 的 conversation / previous_response_id，
    //      Gemini 的 cachedContent / cached_content 与 Interactions 的 previous_interaction_id）。
    if let Some(value) = string_field(body, "conversation")
        .or_else(|| non_empty_str(body, "previous_response_id"))
        .or_else(|| non_empty_str(body, "cachedContent"))
        .or_else(|| non_empty_str(body, "cached_content"))
        .or_else(|| non_empty_str(body, "previous_interaction_id"))
    {
        return Some((
            key(&scope, "chain", value.as_bytes()),
            Origin::ResponseChain,
        ));
    }

    // 2. 显式会话头。
    for name in SESSION_HEADERS {
        if let Some(value) = headers.get(*name).and_then(|v| v.to_str().ok())
            && !value.trim().is_empty()
        {
            return Some((
                key(&scope, "session", value.trim().as_bytes()),
                Origin::SessionHeader,
            ));
        }
    }

    // 3. 协议中的稳定用户/会话字段。
    //
    // Anthropic 的会话标识在 `metadata.user_id`（Claude Code 每轮都带，且整条
    // 会话不变）。以前这里只认 `prompt_cache_key` 与 `user`，于是整条 Claude
    // Code 流量掉到第 4 级"稳定前缀"：同一个项目里并行的几条会话共用一个前缀，
    // 谁都能被抽到别的账号上，上游按凭据隔离的前缀缓存跟着每轮重建——这正是
    // "Claude Messages 转 OpenAI 之后好像没有缓存"的直接原因（§10.1）。
    if let Some(value) = body
        .get("prompt_cache_key")
        .and_then(serde_json::Value::as_str)
        .or_else(|| body.get("user").and_then(serde_json::Value::as_str))
        .or_else(|| {
            body.get("metadata")
                .and_then(|metadata| metadata.get("user_id"))
                .and_then(serde_json::Value::as_str)
        })
        .filter(|value| !value.trim().is_empty())
    {
        return Some((key(&scope, "cache", value.as_bytes()), Origin::CacheKey));
    }

    // 4. 稳定前缀 + 第一轮输入 = 一条会话；没有第一轮输入时退回只认前缀。
    //
    // 只认前缀时，同一项目里并行的几条会话共用一个绑定，谁成功谁改写它，
    // 每条会话都会被别人拖到别的账号上（现场：cursor反代 / AwsClaude 的稳定前缀
    // 请求约 10% 在缓存仍热时换了号，缓存读比从 0.57~0.93 掉到 0.07~0.50）。
    // 第一轮输入在会话内不变（变了上游前缀缓存本身也失效），正好区分会话。
    let prefix = stable_prefix(body);
    if prefix.is_empty() {
        // 没有 system prompt 也没有工具定义时前缀是空的，粘上去毫无意义：
        // 一次性的短请求本来就不需要缓存亲和。
        return None;
    }
    let first = first_turn_text(body);
    if !first.is_empty() {
        let mut material = prefix;
        material.push(1);
        material.extend_from_slice(first.as_bytes());
        return Some((
            key_with(digest, &scope, "conversation", &material),
            Origin::Conversation,
        ));
    }
    Some((
        key_with(digest, &scope, "prefix", &prefix),
        Origin::StablePrefix,
    ))
}

/// 第 4 级只认前缀的那把键：会话键还没有绑定时，拿它做"同一项目"的软亲和。
pub fn stable_prefix_key(
    digest: &KeyDigest,
    group_id: &str,
    logical_model: &str,
    body: &serde_json::Value,
) -> Option<Key> {
    let prefix = stable_prefix(body);
    (!prefix.is_empty()).then(|| {
        key_with(
            digest,
            &format!("{group_id}\u{1}{logical_model}"),
            "prefix",
            &prefix,
        )
    })
}

/// 第一条非系统消息里的文本（Chat/Messages 的 `messages`、Responses 的 `input`、Gemini 的 `contents`）。
///
/// 只取 `text`：`cache_control` 之类的标记会随轮次挪位置，进键就会每轮换键。
fn first_turn_text(body: &serde_json::Value) -> String {
    let first = match body.get("input") {
        Some(serde_json::Value::String(text)) => return text.clone(),
        Some(serde_json::Value::Array(items)) => items.iter().find(|item| !is_system(item)),
        _ => body
            .get("messages")
            .and_then(serde_json::Value::as_array)
            .and_then(|messages| messages.iter().find(|message| !is_system(message)))
            .or_else(|| {
                body.get("contents")
                    .and_then(serde_json::Value::as_array)
                    .and_then(|contents| contents.iter().find(|item| !is_system(item)))
            }),
    };
    let mut out = String::new();
    if let Some(message) = first {
        let target = message
            .get("content")
            .or_else(|| message.get("parts"))
            .unwrap_or(message);
        collect_text(target, &mut out);
    }
    out
}

fn is_system(message: &serde_json::Value) -> bool {
    matches!(
        message.get("role").and_then(serde_json::Value::as_str),
        Some("system") | Some("developer")
    )
}

fn collect_text(value: &serde_json::Value, out: &mut String) {
    match value {
        serde_json::Value::String(text) => out.push_str(text),
        serde_json::Value::Array(items) => items.iter().for_each(|item| collect_text(item, out)),
        serde_json::Value::Object(map) => {
            for (field, inner) in map {
                if matches!(field.as_str(), "text" | "content") {
                    collect_text(inner, out);
                }
            }
        }
        _ => {}
    }
}

/// 取出参与稳定前缀哈希的部分：system prompt 与工具定义，外加分组与模型。
///
/// 四个协议的字段名不同，但语义一致：
/// * OpenAI Chat —— `messages` 里 role 为 `system` / `developer` 的条目。
/// * Anthropic —— 顶层 `system`。
/// * Responses —— 顶层 `instructions`。
/// * Gemini —— 顶层 `systemInstruction` / `system_instruction` 与 `toolConfig`。
fn stable_prefix(body: &serde_json::Value) -> Vec<u8> {
    let mut parts: Vec<String> = Vec::new();

    if let Some(system) = body.get("system") {
        parts.push(canonical(system));
    }
    if let Some(instructions) = body.get("instructions") {
        parts.push(canonical(instructions));
    }
    if let Some(system_instruction) = body
        .get("systemInstruction")
        .or_else(|| body.get("system_instruction"))
    {
        parts.push(canonical(system_instruction));
    }
    if let Some(messages) = body.get("messages").and_then(serde_json::Value::as_array) {
        for message in messages {
            match message.get("role").and_then(serde_json::Value::as_str) {
                Some("system") | Some("developer") => {
                    parts.push(canonical(message.get("content").unwrap_or(message)));
                }
                // 遇到第一条非系统消息就停：后面全是会变的用户内容。
                _ => break,
            }
        }
    }
    if let Some(tools) = body.get("tools") {
        parts.push(canonical(tools));
    }
    if let Some(tool_config) = body.get("toolConfig").or_else(|| body.get("tool_config")) {
        parts.push(canonical(tool_config));
    }

    if parts.is_empty() {
        return Vec::new();
    }
    parts.join("\u{1}").into_bytes()
}

/// 稳定序列化：`serde_json::Value` 的对象是 `BTreeMap`，键序天然有序，
/// 递归剔除各轮会移动的 `cache_control` 断点标记，防止缓存断点微调破坏粘性前缀哈希。
fn canonical(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        other => strip_cache_control(other).to_string(),
    }
}

fn strip_cache_control(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                if k == "cache_control" {
                    continue;
                }
                out.insert(k.clone(), strip_cache_control(v));
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(strip_cache_control).collect())
        }
        other => other.clone(),
    }
}

fn non_empty_str(body: &serde_json::Value, field: &str) -> Option<String> {
    body.get(field)
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .map(str::to_string)
}

fn string_field(body: &serde_json::Value, field: &str) -> Option<String> {
    match body.get(field)? {
        serde_json::Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
        // Responses 的 `conversation` 也可能是 `{"id": "conv_..."}`。
        serde_json::Value::Object(map) => map
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(str::to_string),
        _ => None,
    }
}

/// 明文标识可以直接进键：它们本来就是客户端给的不敏感 ID。
fn key(scope: &str, kind: &str, value: &[u8]) -> Key {
    let mut hasher =
        <Hmac<Sha256>>::new_from_slice(b"akhub:sticky:v1").expect("HMAC-SHA256 接受任意长度密钥");
    hasher.update(scope.as_bytes());
    hasher.update(&[1]);
    hasher.update(kind.as_bytes());
    hasher.update(&[1]);
    hasher.update(value);
    Key(hex::encode(hasher.finalize().into_bytes()))
}

/// 稳定前缀含 system prompt 与工具定义，必须用主密钥派生的 pepper 哈希，
/// 且只保存摘要——原文绝不落库、绝不进日志（§23.4）。
fn key_with(digest: &KeyDigest, scope: &str, kind: &str, value: &[u8]) -> Key {
    let mut material = Vec::with_capacity(scope.len() + kind.len() + value.len() + 2);
    material.extend_from_slice(scope.as_bytes());
    material.push(1);
    material.extend_from_slice(kind.as_bytes());
    material.push(1);
    material.extend_from_slice(value);
    Key(hex::encode(
        digest.digest(&String::from_utf8_lossy(&material)),
    ))
}

/// 粘性绑定表的内存上限（§19.4）。
///
/// 一个"项目"一行，正常规模是几十到几百。这个上限纯粹是失控保护：配置写错、
/// 上游返回的 system prompt 每次都不同、或者有人拿随机前缀打网关时，表不能
/// 无限涨下去。
const MAX_BINDINGS: usize = 10_000;
/// 触发上限时一次淘汰多少条。
///
/// 按批淘汰而不是只淘汰一条：否则表会长期贴着上限，每次绑定都做一次全表扫描。
const EVICT_BATCH: usize = MAX_BINDINGS / 10;

/// 内存中的粘性绑定表。写盘由 60 秒快照任务批量完成（§19.4）。
#[derive(Default)]
pub struct Bindings {
    inner: RwLock<HashMap<Key, Arc<BindingEntry>>>,
    /// 全局单调修订号：即使条目被清除后立刻重建，新绑定的修订号也严格大于
    /// 旧写盘令牌，杜绝并发 `mark_flushed` 倒挂吞掉新绑定。
    next_rev: AtomicU64,
}

/// 软亲和键（项目级 `project_key` / `stable_prefix`）的活跃防抖窗口（秒）。
///
/// 同一项目下多条并发会话常分别稳定绑定在不同目标上；若每次请求成功都覆写共享的
/// 项目软键，会让它在两个活跃目标间每秒乒乓改写并刷屏打印迁移日志。在原锚点最近
/// 60 秒内仍有活跃续期时跳过跨目标覆写，原目标失活超过 60 秒或被清绑后自动平滑接管。
const SOFT_MIGRATE_HOLD_SECS: i64 = 60;

#[derive(Debug)]
struct TrackedBinding {
    binding: Binding,
    rev: u64,
    flushed_rev: u64,
}

#[derive(Debug)]
struct BindingEntry {
    group_id: String,
    logical_model: String,
    state: std::sync::Mutex<TrackedBinding>,
}

impl Bindings {
    pub fn new() -> Self {
        Self::default()
    }

    fn alloc_rev(&self) -> u64 {
        self.next_rev.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// 查询绑定，**不修改任何状态**。
    ///
    /// 调用方需要区分"距上次真正使用过了多久"（决定缓存新鲜度与等待预算，
    /// §10.3）与"这个绑定还活着吗"。在这里顺手把 `last_used_at` 推到当前时刻
    /// 会把前者抹掉：`get` 自己刷新了一次，`freshness_for(now - last_used_at)`
    /// 就永远算出 0 秒，新鲜度系数恒为 1.0、等待预算恒取满档。
    /// 现场（gpt-boom / gpt-5.6-sol）389 条粘性命中的 `sticky_freshness` 全部是
    /// 1.0、`sticky_wait_ms` 全部是 0——那个"缓存早就凉了，不值得为它排队"的
    /// 三档衰减从未生效过。
    ///
    /// 刷新只由 [`Self::bind`]（这次调用真的用它打成功了）负责：它整条覆写绑定，
    /// 顺带把 `last_used_at` 与 `credential_digest` 一起纠正到当次实际使用的
    /// 那把 Key 上。所以"同账号内换了 Key"不需要另开一条更新路径——下一次成功
    /// 就会自愈，多写一条只会变成第二个需要维护的真相。
    pub fn get(&self, key: &Key, now: i64) -> Option<Binding> {
        let entry = {
            let guard = self.inner.read().ok()?;
            Arc::clone(guard.get(key)?)
        };
        let state = entry.state.lock().ok()?;
        if now - state.binding.last_used_at >= TTL.as_secs() as i64 {
            return None;
        }
        Some(state.binding.clone())
    }

    /// 建立或改写强会话粘性绑定。
    ///
    /// `credential_digest` 是这次真正使用的 Key 的摘要，`None` 表示这次
    /// 调用没有凭据语义。
    // 8 个参数都是"绑定身份"的不同事实，拆成结构体只会把同一个东西搬两次。
    #[allow(clippy::too_many_arguments)]
    pub fn bind(
        &self,
        key: Key,
        group_id: &str,
        logical_model: &str,
        target_id: &str,
        credential_digest: Option<&str>,
        now: i64,
        context_bytes: usize,
    ) {
        self.bind_inner(
            key,
            group_id,
            logical_model,
            target_id,
            credential_digest,
            now,
            context_bytes,
            false,
        );
    }

    /// 建立或更新项目级软亲和绑定（`project_key` / `stable_prefix`）。
    ///
    /// 与强会话绑定有两点区别：
    /// 1. 多个并发会话共享同一项目软键时，若原锚点在 [`SOFT_MIGRATE_HOLD_SECS`] 内刚被
    ///    续期活跃使用，则跳过无意义的跨目标乒乓覆写；
    /// 2. 目标切换只记 `DEBUG` 日志，不按 `INFO` 刷屏报告"粘性绑定迁移"。
    #[allow(clippy::too_many_arguments)]
    pub fn bind_soft(
        &self,
        key: Key,
        group_id: &str,
        logical_model: &str,
        target_id: &str,
        credential_digest: Option<&str>,
        now: i64,
        context_bytes: usize,
    ) {
        self.bind_inner(
            key,
            group_id,
            logical_model,
            target_id,
            credential_digest,
            now,
            context_bytes,
            true,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_inner(
        &self,
        key: Key,
        group_id: &str,
        logical_model: &str,
        target_id: &str,
        credential_digest: Option<&str>,
        now: i64,
        context_bytes: usize,
        soft: bool,
    ) {
        // 读锁快路径：热会话反复命中同一个 Key 时，只锁该条目内部的 Mutex 原地刷新，
        // 避免每次请求都争抢全局写锁阻塞所有并发 get/bind/export。
        if let Ok(guard) = self.inner.read()
            && let Some(entry) = guard.get(&key)
            && entry.group_id == group_id
            && entry.logical_model == logical_model
            && let Ok(mut tracked) = entry.state.lock()
        {
            let state = &mut tracked.binding;
            if state.target_id != target_id
                && soft
                && now.saturating_sub(state.last_used_at) < SOFT_MIGRATE_HOLD_SECS
            {
                return;
            }
            let migrated_at = if state.target_id == target_id {
                state.migrated_at
            } else {
                if soft {
                    tracing::debug!(
                        target = target_id,
                        from = state.target_id.as_str(),
                        "项目软亲和锚点切换到新目标"
                    );
                } else {
                    tracing::info!(
                        target = target_id,
                        from = state.target_id.as_str(),
                        "粘性绑定迁移到另一个目标（§10.1 修订）"
                    );
                }
                Some(now)
            };
            let changed = state.target_id != target_id
                || state.credential_digest.as_deref() != credential_digest
                || state.last_used_at != now
                || state.context_bytes != Some(context_bytes as i64);
            state.target_id = target_id.to_string();
            state.credential_digest = credential_digest.map(str::to_string);
            state.bound_at = now;
            state.last_used_at = now;
            state.migrated_at = migrated_at;
            state.context_bytes = Some(context_bytes as i64);
            if changed {
                tracked.rev = self.alloc_rev();
            }
            return;
        }

        let mut guard = crate::sync::write(&self.inner);
        if guard.len() >= MAX_BINDINGS && !guard.contains_key(&key) {
            evict_oldest(&mut guard);
        }
        let previous = guard.get(&key).and_then(|entry| {
            entry.state.lock().ok().map(|tracked| {
                (
                    tracked.binding.target_id.clone(),
                    tracked.binding.migrated_at,
                    tracked.binding.last_used_at,
                )
            })
        });
        if let Some((prev_target, _, prev_used)) = &previous
            && prev_target != target_id
            && soft
            && now.saturating_sub(*prev_used) < SOFT_MIGRATE_HOLD_SECS
        {
            return;
        }
        let migrated_at = match &previous {
            None => None,
            Some((previous, migrated_at, _)) if *previous == target_id => *migrated_at,
            Some(_) => Some(now),
        };
        if let Some((previous, _, _)) = &previous
            && previous != target_id
        {
            if soft {
                tracing::debug!(
                    target = target_id,
                    from = previous.as_str(),
                    "项目软亲和锚点切换到新目标"
                );
            } else {
                tracing::info!(
                    target = target_id,
                    from = previous.as_str(),
                    "粘性绑定迁移到另一个目标（§10.1 修订）"
                );
            }
        }
        let next_rev = self.alloc_rev();
        guard.insert(
            key,
            Arc::new(BindingEntry {
                group_id: group_id.to_string(),
                logical_model: logical_model.to_string(),
                state: std::sync::Mutex::new(TrackedBinding {
                    binding: Binding {
                        target_id: target_id.to_string(),
                        credential_digest: credential_digest.map(str::to_string),
                        bound_at: now,
                        last_used_at: now,
                        migrated_at,
                        context_bytes: Some(context_bytes as i64),
                    },
                    rev: next_rev,
                    flushed_rev: 0,
                }),
            }),
        );
    }

    /// 目标不再合格时清除绑定（§10.2）。
    pub fn clear(&self, key: &Key) {
        if let Ok(mut guard) = self.inner.write() {
            guard.remove(key);
        }
    }

    /// 仅当绑定当前仍指向指定目标时才清除，避免流中途失败结算误删已被并发迁移的新绑定。
    pub fn clear_if_target(&self, key: &Key, target_id: &str) -> bool {
        if let Ok(mut guard) = self.inner.write() {
            let matches = guard.get(key).is_some_and(|entry| {
                entry
                    .state
                    .lock()
                    .map(|tracked| tracked.binding.target_id == target_id)
                    .unwrap_or(false)
            });
            if matches {
                guard.remove(key);
                return true;
            }
        }
        false
    }

    /// 清除指向某个目标的全部粘性绑定，返回清除条数（供运维排障或切换流量使用）。
    pub fn clear_for_target(&self, target_id: &str) -> usize {
        if let Ok(mut guard) = self.inner.write() {
            let before = guard.len();
            guard.retain(|_, entry| {
                entry
                    .state
                    .lock()
                    .map(|tracked| tracked.binding.target_id != target_id)
                    .unwrap_or(false)
            });
            before.saturating_sub(guard.len())
        } else {
            0
        }
    }

    /// 清除指向一组目标的全部粘性绑定（如按账号清空），返回清除条数。
    pub fn clear_for_targets(&self, target_ids: &std::collections::HashSet<&str>) -> usize {
        if let Ok(mut guard) = self.inner.write() {
            let before = guard.len();
            guard.retain(|_, entry| {
                entry
                    .state
                    .lock()
                    .map(|tracked| !target_ids.contains(tracked.binding.target_id.as_str()))
                    .unwrap_or(false)
            });
            before.saturating_sub(guard.len())
        } else {
            0
        }
    }

    /// 清空全部粘性绑定，返回清除条数。
    pub fn clear_all(&self) -> usize {
        if let Ok(mut guard) = self.inner.write() {
            let before = guard.len();
            guard.clear();
            before
        } else {
            0
        }
    }

    /// 导出全部绑定（全量视图，供诊断或测试）。
    pub fn export(&self) -> Vec<StickyBindingRow> {
        let guard = crate::sync::read(&self.inner);
        guard
            .iter()
            .filter_map(|(key, entry)| {
                let tracked = entry.state.lock().ok()?;
                Some(sticky_binding_row(key, entry, &tracked.binding))
            })
            .collect()
    }

    /// 仅导出自上次落盘以来发生变更的脏粘性绑定及其修订令牌，避免每 60 秒全量覆写。
    pub fn export_dirty(&self) -> (Vec<StickyBindingRow>, Vec<(Key, u64)>) {
        let guard = crate::sync::read(&self.inner);
        let mut rows = Vec::new();
        let mut tokens = Vec::new();
        for (key, entry) in guard.iter() {
            let Ok(tracked) = entry.state.lock() else {
                continue;
            };
            if tracked.rev > tracked.flushed_rev {
                rows.push(sticky_binding_row(key, entry, &tracked.binding));
                tokens.push((key.clone(), tracked.rev));
            }
        }
        (rows, tokens)
    }

    /// 确认一批已导出的粘性绑定成功落盘。
    pub fn mark_flushed(&self, tokens: &[(Key, u64)]) {
        if tokens.is_empty() {
            return;
        }
        let guard = crate::sync::read(&self.inner);
        for (key, rev) in tokens {
            if let Some(entry) = guard.get(key)
                && let Ok(mut tracked) = entry.state.lock()
            {
                tracked.flushed_rev = tracked.flushed_rev.max(*rev);
            }
        }
    }

    /// 启动时从快照恢复，让前缀缓存不因重启而丢失（§20.1）。
    pub fn restore(&self, rows: &[StickyBindingRow]) {
        let mut guard = crate::sync::write(&self.inner);
        for row in rows {
            guard.insert(
                Key(row.sticky_key.clone()),
                Arc::new(BindingEntry {
                    group_id: row.group_id.clone(),
                    logical_model: row.logical_model.clone(),
                    state: std::sync::Mutex::new(TrackedBinding {
                        binding: Binding {
                            target_id: row.target_id.clone(),
                            credential_digest: row.credential_digest.clone(),
                            bound_at: row.bound_at,
                            last_used_at: row.last_used_at,
                            migrated_at: row.migrated_at,
                            context_bytes: row.context_bytes,
                        },
                        rev: 0,
                        flushed_rev: 0,
                    }),
                }),
            );
        }
    }

    /// 清除过期或指向已消失目标的绑定。
    pub fn prune(&self, live_targets: &[String], now: i64) {
        let live: std::collections::HashSet<&str> =
            live_targets.iter().map(String::as_str).collect();
        if let Ok(mut guard) = self.inner.write() {
            guard.retain(|_, entry| {
                let Ok(tracked) = entry.state.lock() else {
                    return false;
                };
                now - tracked.binding.last_used_at < TTL.as_secs() as i64
                    && live.contains(tracked.binding.target_id.as_str())
            });
        }
    }

    pub fn len(&self) -> usize {
        self.inner.read().map(|guard| guard.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// 体积档位对应的基础等待预算（§10.3）。
///
/// 以**请求体字节数**为锚点：字节数在缓冲时就已经知道，零额外开销；估算
/// token 反而需要 tokenizer 或另一个粗估。
const SIZE_BUDGET: &[(usize, u64)] = &[
    (8 * 1024, 0),
    (24 * 1024, 5),
    (64 * 1024, 12),
    (160 * 1024, 25),
    (320 * 1024, 40),
    (640 * 1024, 60),
    (1200 * 1024, 75),
];
/// 超过最大档位后的预算。
const MAX_BUDGET: u64 = 90;

/// 淘汰最久未使用的若干条绑定（§19.4）。
///
/// 只在超过上限时调用。代价是一次 O(n log n) 排序，但按批淘汰之后它摊到上千次
/// 绑定上，可以忽略。被淘汰的前缀下一次请求会重新抽签——只损失那一个前缀的
/// 缓存，不会影响其他会话。
fn sticky_binding_row(key: &Key, entry: &BindingEntry, state: &Binding) -> StickyBindingRow {
    StickyBindingRow {
        sticky_key: key.0.clone(),
        group_id: entry.group_id.clone(),
        logical_model: entry.logical_model.clone(),
        target_id: state.target_id.clone(),
        credential_digest: state.credential_digest.clone(),
        bound_at: state.bound_at,
        last_used_at: state.last_used_at,
        migrated_at: state.migrated_at,
        context_bytes: state.context_bytes,
    }
}

fn evict_oldest(guard: &mut HashMap<Key, Arc<BindingEntry>>) {
    let mut ages: Vec<(i64, Key)> = guard
        .iter()
        .map(|(key, entry)| {
            let last = entry
                .state
                .lock()
                .map(|tracked| tracked.binding.last_used_at)
                .unwrap_or_default();
            (last, key.clone())
        })
        .collect();
    ages.sort_by_key(|(last, _)| *last);
    for (_, key) in ages.into_iter().take(EVICT_BATCH) {
        guard.remove(&key);
    }
    tracing::warn!(
        limit = MAX_BINDINGS,
        evicted = EVICT_BATCH,
        "粘性绑定表达到上限，已淘汰最久未使用的条目"
    );
}

/// 缓存新鲜度系数（§10.3）。
///
/// 粘性命中不等于缓存命中：Anthropic 的缓存默认 TTL 5 分钟，OpenAI 的自动
/// 缓存也在 5–10 分钟量级。上次命中是 20 分钟前的话，缓存早没了，等待毫无
/// 价值。
fn freshness(since_last_hit: i64) -> f64 {
    match since_last_hit {
        s if s < 4 * 60 => 1.0,
        s if s <= 6 * 60 => 0.5,
        _ => 0.1,
    }
}

/// 上游缓存确定已经不在的那条线（§10.3）。
///
/// 与 `freshness()` 的 0.1 档同源：越过它，粘性等待的预算降到最低，/// "留在原账号"不再保护任何缓存。
pub const CACHE_COLD_AFTER_SECS: i64 = 6 * 60;

/// 这条绑定是不是已经凉到没有必要再钉住了。
///
/// 冷绑定继续钉住是有害的：它保护不了任何缓存，却让一个已经变慢的账号继续/// 独占整条会话（现场：265 次粘性命中把首次抽签固化了一整天）。
pub fn cache_is_cold(since_last_hit: i64) -> bool {
    since_last_hit > CACHE_COLD_AFTER_SECS
}

/// 两次迁移之间至少要隔多久（§10.1 修订）。
///
/// 一次迁移的代价是整份前缀缓存重建，所以不允许分数一波动就翻盘。这条冷却
/// 把"翻盘"的频率限制在每会话每 10 分钟一次，最坏情况的缓存损失因此有上界。
pub const MIGRATE_COOLDOWN: i64 = 10 * 60;

/// 上下文被压缩之后，这次请求的输入会明显小于绑定时记录的那个体积。
///
/// 压缩把上下文从几十万 Token 砍到几万，上游那份前缀缓存随之整段失效——
/// 这一刻换号是**免费**的，所以不该再被迁移冷却挡住（§10.1 修订）。
///
/// 只在体积**掉到一半以下**时才算：体积随对话单调增长，只有压缩会让它倒退。
pub fn context_was_rewritten(bound_bytes: Option<i64>, request_bytes: usize) -> bool {
    match bound_bytes {
        Some(previous) if previous > 0 => (request_bytes as i64) * 2 < previous,
        _ => false,
    }
}

/// 刚刚迁移过的键要额外忍多久（§10.1 修订）。
///
/// 冷却只限制"多久能搬一次"，不阻止"搬回去"：两个分数接近的目标可能每隔一个
/// 冷却期就互相翻盘一次，每次都把前缀缓存重建一遍。所以迁移后的一段时间里把
/// 门槛抬高三倍，让这段"刚搬完"的窗口只容得下真正悬殊的差距。
pub const MIGRATE_SETTLE: i64 = 60 * 60;

/// 这条绑定是不是刚刚才迁移过（§10.1 修订）。
pub fn recently_migrated(now: i64, migrated_at: Option<i64>) -> bool {
    matches!(migrated_at, Some(at) if now - at < MIGRATE_SETTLE)
}

/// 刚迁移过时门槛要乘的倍数。
pub const SETTLE_MARGIN_FACTOR: f64 = 3.0;
/// 紧急逃逸可靠度阈值：低于 `NEUTRAL (0.60)` 的 0.55 意味着目标正在真实失败
///（冷启动无失败目标恒 ≥ 0.60，绝不误触发），此时绕过迁移冷却/沉降期立即逃逸。
pub const EMERGENCY_ESCAPE_RELIABILITY: f64 = 0.55;

/// 这条绑定现在还在迁移冷却里吗（§10.1 修订）。
pub fn migrate_cooling_down(now: i64, migrated_at: Option<i64>) -> bool {
    match migrated_at {
        Some(at) => now - at < MIGRATE_COOLDOWN,
        None => false,
    }
}

/// 允许迁移所需的分数领先幅度（§10.1 修订）。
///
/// **是绝对分差，不是相对比值。** 总分被 clamp 在 [0.01, 1.0]，用比值的话，
/// 在位者 0.944（现场就是这么多）配 10% 门槛会得到 1.038——一个永远够不到的
/// 数，钉住等于没放开，正是要修的那个病。绝对分差没有这个上界问题。
///
/// 门槛跟着"缓存重建的代价"走：上下文越大，重建一次越贵，就越不该为了
/// 一点点速度差搬家；缓存已经半凉（4~6 分钟没命中）时只剩一半代价，门槛减半。
/// 完全凉透的情形由 cache_is_cold 直接重新抽签，走不到这里。
pub fn migrate_margin(request_bytes: usize, since_last_hit: i64) -> f64 {
    let base = match request_bytes {
        bytes if bytes < 32 * 1024 => 0.03,
        bytes if bytes < 160 * 1024 => 0.045,
        bytes if bytes < 640 * 1024 => 0.075,
        _ => 0.105,
    };
    if freshness(since_last_hit) <= 0.5 {
        base * 0.5
    } else {
        base
    }
}

/// 暴露给请求记录：这次粘性等待用的新鲜度系数（§24.1）。
pub fn freshness_for(since_last_hit: i64) -> f64 {
    freshness(since_last_hit)
}

/// 粘性请求愿意为"等到原目标空出来"付出的时间（§10.3）。
///
/// 换一次号的代价是一次完整的前缀缓存重建：100K 上下文下大约是缓存读价的
/// 20 倍，所以粘性请求的排队价值远高于普通请求，不能共用同一个等待上限。
pub fn wait_budget(request_bytes: usize, since_last_hit: i64) -> Duration {
    let base = SIZE_BUDGET
        .iter()
        .find(|(limit, _)| request_bytes < *limit)
        .map(|(_, budget)| *budget)
        .unwrap_or(MAX_BUDGET);
    Duration::from_secs_f64(base as f64 * freshness(since_last_hit))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn digest() -> KeyDigest {
        crate::security::KeyDigest::for_tests([9u8; 32])
    }

    fn derive_prefix(body: &serde_json::Value) -> Option<(Key, Origin)> {
        derive(
            &digest(),
            "g1",
            "claude-sonnet-4-5",
            &HeaderMap::new(),
            body,
        )
    }

    /// ④ 迁移门槛：绝对分差、随上下文体积上升、缓存半凉时减半（§10.1 修订）。
    /// 粘性键来源的稳定字符串：请求记录按它统计守门放行的比例（§24.1）。
    #[test]
    fn every_origin_has_a_stable_record_label() {
        assert_eq!(Origin::ResponseChain.as_str(), "chain");
        assert_eq!(Origin::SessionHeader.as_str(), "session_header");
        assert_eq!(Origin::CacheKey.as_str(), "cache_key");
        assert_eq!(Origin::StablePrefix.as_str(), "stable_prefix");
        assert_eq!(Origin::Conversation.as_str(), "conversation");
        // 五个标签互不相同，否则按级统计会把两级混在一起。
        let mut labels = vec![
            Origin::ResponseChain.as_str(),
            Origin::SessionHeader.as_str(),
            Origin::CacheKey.as_str(),
            Origin::Conversation.as_str(),
            Origin::StablePrefix.as_str(),
        ];
        labels.sort_unstable();
        let before = labels.len();
        labels.dedup();
        assert_eq!(labels.len(), before, "标签必须互不相同：{labels:?}");
    }

    #[test]
    fn the_migration_margin_grows_with_the_context_worth() {
        // 小请求最便宜：只要对方明显更好就该走。
        assert!((migrate_margin(4 * 1024, 0) - 0.03).abs() < 1e-12);
        // 上下文越大，重建一次越贵，门槛越高，且单调。
        let small = migrate_margin(4 * 1024, 0);
        let medium = migrate_margin(100 * 1024, 0);
        let large = migrate_margin(1024 * 1024, 0);
        assert!(small < medium && medium < large, "{small} {medium} {large}");
        // 缓存半凉（4 分钟以上没命中）：剩下的那点缓存不值得继续忍，门槛减半。
        assert!((migrate_margin(4 * 1024, 5 * 60) - small / 2.0).abs() < 1e-12);
        // 门槛必须始终小于 1：它跟分数同量纲，超过 1 就等于永远够不到。
        assert!(large < 1.0);
    }

    /// ② 上下文被压缩后体积会倒退，据此识别重写（§10.1 修订）。
    #[test]
    fn a_shrinking_context_counts_as_a_rewrite() {
        // 体积随对话单调增长：没掉一半就不算重写。
        assert!(!context_was_rewritten(Some(100_000), 90_000));
        assert!(!context_was_rewritten(Some(100_000), 60_000));
        // 掉到一半以下：压缩把上下文砍掉了。
        assert!(context_was_rewritten(Some(100_000), 40_000));
        // 升上来的旧快照（None）不触发任何重平衡。
        assert!(!context_was_rewritten(None, 1_000));
        assert!(!context_was_rewritten(Some(0), 1_000));
    }

    /// ③ 的沉降窗口：刚搬完的一小时内要额外忍（§10.1 修订）。
    #[test]
    fn a_just_migrated_key_keeps_settling() {
        assert!(recently_migrated(10_000, Some(10_000 - 700)));
        assert!(recently_migrated(10_000, Some(10_000 - MIGRATE_SETTLE + 1)));
        assert!(!recently_migrated(
            10_000,
            Some(10_000 - MIGRATE_SETTLE - 1)
        ));
        // 从没迁移过的绑定不在沉降期。
        assert!(!recently_migrated(10_000, None));
        // 沉降窗口必须比迁移冷却长，否则它没有意义（常量断言交给编译器，
        // 这里只钉住语义上的关系，避免 clippy 的 assertions_on_constants）。
        const _: () = assert!(MIGRATE_SETTLE > MIGRATE_COOLDOWN);
        const _: () = assert!(SETTLE_MARGIN_FACTOR > 1.0);
    }

    /// **线上回归**：首次建立绑定不是迁移，绝不能写入 `migrated_at`，
    /// 否则新会话一诞生就自带 10 分钟冷却 + 1 小时 3 倍沉降门槛。
    #[test]
    fn first_bind_sets_no_migration_anchor_until_target_changes() {
        let bindings = Bindings::new();
        let key = Key("k1".into());

        // 首次绑定：migrated_at 必须为 None。
        bindings.bind(key.clone(), "g1", "m1", "tgt_a", None, 1_000, 8_192);
        let first = bindings.get(&key, 1_010).unwrap();
        assert_eq!(first.migrated_at, None);
        assert!(!migrate_cooling_down(1_010, first.migrated_at));
        assert!(!recently_migrated(1_010, first.migrated_at));

        // 同一目标续绑：依然不是迁移，保持 None。
        bindings.bind(key.clone(), "g1", "m1", "tgt_a", None, 1_050, 16_384);
        let same = bindings.get(&key, 1_060).unwrap();
        assert_eq!(same.migrated_at, None);

        // 真正换了目标：此刻才记录迁移锚点，进入冷却与沉降期。
        bindings.bind(key.clone(), "g1", "m1", "tgt_b", None, 1_100, 20_000);
        let migrated = bindings.get(&key, 1_110).unwrap();
        assert_eq!(migrated.migrated_at, Some(1_100));
        assert!(migrate_cooling_down(1_110, migrated.migrated_at));
        assert!(recently_migrated(1_110, migrated.migrated_at));

        // 迁移后继续在 tgt_b 上成功调用：锚点保持 1_100，不被推到现在。
        bindings.bind(key.clone(), "g1", "m1", "tgt_b", None, 1_500, 24_000);
        let settled = bindings.get(&key, 1_510).unwrap();
        assert_eq!(settled.migrated_at, Some(1_100));
    }

    fn project_key(body: &serde_json::Value) -> Option<Key> {
        stable_prefix_key(&digest(), "g1", "claude-sonnet-4-5", body)
    }

    #[test]
    fn compacting_the_conversation_keeps_the_project_affinity() {
        // /compact 把第一条用户消息换成摘要：会话键随之换新（上游缓存本来也
        // 整段失效），但项目前缀键不变，新会话键仍能软亲和到原账号（§10.1）。
        let before = json!({
            "system": "你是一个编码助手",
            "tools": [{"name": "bash"}],
            "messages": [{"role": "user", "content": "读一下 main.rs"}],
        });
        let after = json!({
            "system": "你是一个编码助手",
            "tools": [{"name": "bash"}],
            "messages": [{"role": "user", "content": "【上下文摘要】之前我们在读 main.rs…"}],
        });
        assert_ne!(derive_prefix(&before), derive_prefix(&after));
        assert_eq!(project_key(&before), project_key(&after));
    }

    #[test]
    fn parallel_conversations_share_the_project_but_not_the_binding() {
        // 客户端常在第一条消息里注入当前时间、git 状态、目录快照：两条会话。
        let make = |injected: &str| {
            json!({
                "system": "你是一个编码助手",
                "messages": [{"role": "user", "content": format!("当前时间 {injected}")}],
            })
        };
        let (a, origin) = derive_prefix(&make("10:00:00")).unwrap();
        assert_eq!(origin, Origin::Conversation);
        assert_ne!(Some((a, origin)), derive_prefix(&make("10:00:01")));
        assert_eq!(
            project_key(&make("10:00:00")),
            project_key(&make("10:00:01"))
        );
        // 没有第一轮输入时，第 4 级退回到项目前缀键本身。
        let bare = json!({"system": "你是一个编码助手"});
        assert_eq!(derive_prefix(&bare).map(|(key, _)| key), project_key(&bare));
    }

    /// 同一条会话往后续轮次走：键不变；`cache_control` 挪位置也不影响。
    #[test]
    fn later_turns_of_one_conversation_keep_the_conversation_key() {
        let turn1 = json!({
            "system": "说明",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "读一下 main.rs", "cache_control": {"type": "ephemeral"}}
            ]}],
        });
        let turn2 = json!({
            "system": "说明",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "读一下 main.rs"}]},
                {"role": "assistant", "content": "好的"},
                {"role": "user", "content": "继续"},
            ],
        });
        assert_eq!(derive_prefix(&turn1), derive_prefix(&turn2));
        // Responses 的 input 同理。
        let r1 = json!({"instructions": "说明", "input": [{"role": "user", "content": [{"type": "input_text", "text": "hi"}]}]});
        let r2 = json!({"instructions": "说明", "input": [
            {"role": "user", "content": [{"type": "input_text", "text": "hi"}]},
            {"role": "user", "content": "再来"},
        ]});
        assert_eq!(derive_prefix(&r1).unwrap().1, Origin::Conversation);
        assert_eq!(derive_prefix(&r1), derive_prefix(&r2));
    }

    #[test]
    fn a_different_project_naturally_gets_a_different_key() {
        let a = json!({"system": "项目 A 的说明", "messages": []});
        let b = json!({"system": "项目 B 的说明", "messages": []});
        assert_ne!(derive_prefix(&a), derive_prefix(&b));
    }

    #[test]
    fn changing_the_tool_definitions_changes_the_key() {
        let a = json!({"system": "同样的说明", "tools": [{"name": "bash"}]});
        let b = json!({"system": "同样的说明", "tools": [{"name": "bash"}, {"name": "edit"}]});
        assert_ne!(derive_prefix(&a), derive_prefix(&b));
    }

    #[test]
    fn groups_and_models_never_share_a_binding() {
        let body = json!({"system": "同样的说明"});
        let headers = HeaderMap::new();
        let one = derive(&digest(), "g1", "m1", &headers, &body);
        let other_group = derive(&digest(), "g2", "m1", &headers, &body);
        let other_model = derive(&digest(), "g1", "m2", &headers, &body);
        assert_ne!(one, other_group);
        assert_ne!(one, other_model);
    }

    #[test]
    fn the_derivation_order_follows_the_specification() {
        let mut headers = HeaderMap::new();
        headers.insert("x-session-id", "sess-1".parse().unwrap());
        let body = json!({
            "previous_response_id": "resp_123",
            "prompt_cache_key": "cache-1",
            "system": "说明",
        });

        // 1. 状态链最优先。
        assert_eq!(
            derive(&digest(), "g", "m", &headers, &body).unwrap().1,
            Origin::ResponseChain
        );

        let mut body = body;
        body.as_object_mut().unwrap().remove("previous_response_id");
        // 2. 显式会话头。
        assert_eq!(
            derive(&digest(), "g", "m", &headers, &body).unwrap().1,
            Origin::SessionHeader
        );

        // 3. prompt_cache_key。
        let empty = HeaderMap::new();
        assert_eq!(
            derive(&digest(), "g", "m", &empty, &body).unwrap().1,
            Origin::CacheKey
        );

        // 4. 稳定前缀。
        body.as_object_mut().unwrap().remove("prompt_cache_key");
        assert_eq!(
            derive(&digest(), "g", "m", &empty, &body).unwrap().1,
            Origin::StablePrefix
        );
    }

    /// Claude Code 把整条会话的标识放在 `metadata.user_id`，不是 `user`。
    ///
    /// 认不到它，整条 Messages 流量就会掉到第 4 级"稳定前缀"：同一个项目里并行
    /// 的几条会话共用一个前缀，绑定互相顶掉，上游按凭据隔离的前缀缓存每轮重建。
    /// 这正是"Messages 转 OpenAI 之后好像没有缓存"的直接原因（§10.1）。
    #[test]
    fn anthropic_metadata_session_id_is_a_strong_identity() {
        let body = json!({
            "model": "claude-sonnet-4-5",
            "metadata": {"user_id": "user_abc_account_def_session_0123"},
            "system": "说明",
            "messages": [{"role": "user", "content": "你好"}],
        });
        let derived = derive_prefix(&body).expect("metadata.user_id 必须能推导出粘性键");
        assert_eq!(derived.1, Origin::CacheKey, "它是强身份，不是稳定前缀");

        // 同一条会话换一条用户消息：绑定必须不变（缓存亲和对的是会话，不是内容）。
        let mut next = body.clone();
        next["messages"][0]["content"] = json!("接着说");
        assert_eq!(derive_prefix(&next).as_ref(), Some(&derived));

        // 换一条会话就必须换一个键，否则两条会话会互相把对方踢出账号。
        let mut other = body.clone();
        other["metadata"]["user_id"] = json!("user_abc_account_def_session_9999");
        assert_ne!(derive_prefix(&other).as_ref(), Some(&derived));
    }

    #[test]
    fn a_bare_one_off_request_has_no_sticky_key() {
        // 没有 system prompt 也没有工具定义：粘上去毫无价值。
        let body = json!({"messages": [{"role": "user", "content": "你好"}]});
        assert!(derive_prefix(&body).is_none());
    }

    #[test]
    fn a_conversation_object_is_accepted_as_well_as_a_string() {
        let as_object = json!({"conversation": {"id": "conv_1"}});
        let as_string = json!({"conversation": "conv_1"});
        assert_eq!(derive_prefix(&as_object), derive_prefix(&as_string));
    }

    #[test]
    fn the_key_never_contains_the_prompt_itself() {
        let secret = "这是绝不能落库的系统提示词";
        let body = json!({"system": secret});
        let (key, _) = derive_prefix(&body).unwrap();
        assert!(!key.as_str().contains(secret));
        assert_eq!(key.as_str().len(), 64, "只保存 SHA-256 摘要");
    }

    #[test]
    fn bindings_slide_their_expiry_on_every_real_use() {
        let bindings = Bindings::new();
        let (key, _) = derive_prefix(&json!({"system": "s"})).unwrap();
        bindings.bind(key.clone(), "g1", "m1", "tgt-a", None, 1_000, 4096);

        // 一次真正使用（调用成功之后重新绑定）把过期时间往后推。
        assert_eq!(bindings.get(&key, 4_000).unwrap().target_id, "tgt-a");
        bindings.bind(key.clone(), "g1", "m1", "tgt-a", None, 4_000, 4096);
        assert!(bindings.get(&key, 4_000 + 3_500).is_some());
        // 从**上次真正使用**起超过 1 小时才过期。光查询不算使用——否则
        // "距上次使用多久"这个量会被查询本身抹掉（见
        // `get_never_mutates_the_binding_timestamps`）。
        assert!(bindings.get(&key, 4_000 + 3_500 + 3_601).is_none());
    }

    #[test]
    fn bindings_survive_a_restart_and_lose_deleted_targets() {
        let bindings = Bindings::new();
        let (key, _) = derive_prefix(&json!({"system": "s"})).unwrap();
        bindings.bind(key.clone(), "g1", "m1", "tgt-a", None, 1_000, 4096);

        let exported = bindings.export();
        assert_eq!(exported.len(), 1);

        // §26.7：重启后同一前缀仍打到原目标。
        let restored = Bindings::new();
        restored.restore(&exported);
        assert_eq!(restored.get(&key, 1_100).unwrap().target_id, "tgt-a");

        restored.prune(&[], 1_100);
        assert!(restored.is_empty(), "指向已删除目标的绑定必须一起消失");
    }

    #[test]
    fn the_wait_budget_follows_size_and_freshness() {
        // §10.3 的两个例子：400 KB 请求，2 分钟前刚命中 → 60 秒；
        // 同样大小但 15 分钟前命中 → 6 秒。
        assert_eq!(wait_budget(400 * 1024, 2 * 60), Duration::from_secs(60));
        assert_eq!(wait_budget(400 * 1024, 15 * 60), Duration::from_secs(6));
    }

    #[test]
    fn small_requests_switch_immediately_instead_of_waiting() {
        // 小请求重建缓存几乎不花钱，等待纯属浪费时间。
        assert_eq!(wait_budget(4 * 1024, 0), Duration::ZERO);
        assert_eq!(wait_budget(7 * 1024, 60), Duration::ZERO);
    }

    #[test]
    fn the_budget_grows_monotonically_with_the_body_size() {
        let sizes = [
            10 * 1024,
            30 * 1024,
            100 * 1024,
            200 * 1024,
            400 * 1024,
            800 * 1024,
            2 * 1024 * 1024,
        ];
        let budgets: Vec<_> = sizes.iter().map(|s| wait_budget(*s, 0)).collect();
        assert!(
            budgets.windows(2).all(|pair| pair[1] > pair[0]),
            "{budgets:?}"
        );
        assert_eq!(*budgets.last().unwrap(), Duration::from_secs(MAX_BUDGET));
    }

    #[test]
    fn a_cold_cache_makes_waiting_nearly_worthless() {
        let big = 1024 * 1024;
        assert!(wait_budget(big, 20 * 60) < wait_budget(big, 60) / 5);
    }

    /// `get` 必须**只读**：它读出的 `last_used_at` 决定了缓存新鲜度（§10.3）。
    ///
    /// 在这里顺手刷新时间戳会让 `now - last_used_at` 永远等于 0，新鲜度恒为
    /// 1.0、等待预算恒取满档——三档衰减彻底失效。现场 389 条粘性命中的
    /// `sticky_freshness` 全部是 1.0，正是这个 bug。
    #[test]
    fn get_never_mutates_the_binding_timestamps() {
        let bindings = Bindings::new();
        let key = derive_prefix(&json!({"system": "前缀"})).unwrap().0;
        bindings.bind(key.clone(), "g1", "m1", "t1", None, 1_000, 4096);

        // 15 分钟后再查：必须如实报告"15 分钟前用过"，而不是把时间推到此刻。
        let later = 1_000 + 15 * 60;
        let binding = bindings.get(&key, later).unwrap();
        assert_eq!(binding.last_used_at, 1_000, "get 不能刷新时间戳");
        assert_eq!(binding.bound_at, 1_000);
        // 于是新鲜度如实衰减，等待预算跟着缩水（§10.3 的三档）。
        assert_eq!(freshness_for(later - binding.last_used_at), 0.1);
        assert!(
            wait_budget(400 * 1024, later - binding.last_used_at) < wait_budget(400 * 1024, 60)
        );

        // 再查一次仍然是同一个答案：get 可以被反复调用而不改变任何状态。
        assert_eq!(bindings.get(&key, later).unwrap().last_used_at, 1_000);

        // 真正的使用（成功之后重新 bind）才把时间推到现在。
        bindings.bind(key.clone(), "g1", "m1", "t1", None, later, 4096);
        assert_eq!(bindings.get(&key, later).unwrap().last_used_at, later);
    }

    /// 绑定表到上限时淘汰最久未使用的条目，而不是无限增长（§19.4）。
    #[test]
    fn bindings_evict_the_oldest_when_the_table_is_full() {
        let bindings = Bindings::new();
        // 填满到上限，每条的最后使用时间依次递增：最先写入的最旧。
        for i in 0..MAX_BINDINGS {
            let (key, _) = derive_prefix(&json!({"system": format!("项目 {i}")})).unwrap();
            bindings.bind(key, "g1", "m1", "t1", None, i as i64, 4096);
        }
        assert_eq!(bindings.len(), MAX_BINDINGS);

        // 再写一条，触发按批淘汰。
        let (fresh, _) = derive_prefix(&json!({"system": "新项目"})).unwrap();
        bindings.bind(fresh.clone(), "g1", "m1", "t2", None, 1_000_000, 4096);
        assert!(
            bindings.len() <= MAX_BINDINGS,
            "淘汰后不该超过上限：{}",
            bindings.len()
        );
        assert_eq!(
            bindings.len(),
            MAX_BINDINGS - EVICT_BATCH + 1,
            "一次淘汰一批，加上新写入的一条"
        );
        // 刚写进去的必须在。
        assert!(
            bindings.get(&fresh, 1_000_000).is_some(),
            "新绑定不能被淘汰"
        );

        // 最旧的那些已经被淘汰。
        let (oldest, _) = derive_prefix(&json!({"system": "项目 0"})).unwrap();
        assert!(
            bindings.get(&oldest, 1_000_000).is_none(),
            "最久未使用的绑定应当先被淘汰"
        );
        // 较新的还在。查询时间要贴近它的写入时间，否则会被 1 小时的滑动过期
        // 判成失效——那是 TTL 的行为，不是淘汰的行为。
        let (newer, _) =
            derive_prefix(&json!({"system": format!("项目 {}", MAX_BINDINGS - 1)})).unwrap();
        assert!(
            bindings.get(&newer, MAX_BINDINGS as i64 - 1).is_some(),
            "较新的绑定不该被淘汰"
        );
    }

    /// Anthropic 客户端每轮都会把 `cache_control` 断点往最新消息挪动；
    /// 粘性前缀提取必须忽略 `cache_control`，避免缓存击穿与会话漂移。
    #[test]
    fn stable_prefix_ignores_shifting_cache_control_markers() {
        let turn1 = json!({
            "system": [
                {
                    "type": "text",
                    "text": "你是一个严谨的代码审查助手",
                    "cache_control": { "type": "ephemeral" }
                }
            ],
            "messages": [
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "第一轮问题", "cache_control": { "type": "ephemeral" } }
                    ]
                }
            ]
        });
        let turn2 = json!({
            "system": [
                {
                    "type": "text",
                    "text": "你是一个严谨的代码审查助手"
                }
            ],
            "messages": [
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "第一轮问题" }
                    ]
                },
                {
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "第一轮回答" }]
                },
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "第二轮追问", "cache_control": { "type": "ephemeral" } }
                    ]
                }
            ]
        });

        let (k1, _) = derive_prefix(&turn1).unwrap();
        let (k2, _) = derive_prefix(&turn2).unwrap();
        assert_eq!(
            k1, k2,
            "仅 cache_control 断点位置变化时必须产出同一个粘性前缀 Key"
        );
    }

    /// **线上回归（v1.1.61）**：流中途失败按目标条件解绑，只清指向该故障目标的绑定。
    #[test]
    fn clear_if_target_only_evicts_matching_binding() {
        let table = Bindings::default();
        let key = Key("conv_1".into());
        table.bind(key.clone(), "grp", "model", "tgt_a", Some("k1"), 100, 1024);

        assert!(!table.clear_if_target(&key, "tgt_b"));
        assert_eq!(table.get(&key, 101).unwrap().target_id, "tgt_a");

        assert!(table.clear_if_target(&key, "tgt_a"));
        assert!(table.get(&key, 101).is_none());
    }

    #[test]
    fn bind_soft_debounces_concurrent_ping_pong_and_switches_after_hold_window() {
        let table = Bindings::default();
        let key = Key("proj_prefix".into());

        // 首次绑定落在 tgt_a。
        table.bind_soft(key.clone(), "grp", "model", "tgt_a", Some("k1"), 100, 2048);
        assert_eq!(table.get(&key, 100).unwrap().target_id, "tgt_a");

        // 60 秒内来自并发会话的 tgt_b 成功不得覆盖仍在活跃的软锚点。
        table.bind_soft(key.clone(), "grp", "model", "tgt_b", Some("k2"), 130, 2048);
        assert_eq!(table.get(&key, 130).unwrap().target_id, "tgt_a");

        // 同目标续期推进 last_used_at，保持锚点稳定。
        table.bind_soft(key.clone(), "grp", "model", "tgt_a", Some("k1"), 150, 2048);
        table.bind_soft(key.clone(), "grp", "model", "tgt_b", Some("k2"), 200, 2048);
        assert_eq!(table.get(&key, 200).unwrap().target_id, "tgt_a");

        // 原目标失活超过 60 秒后，新目标平滑接管。
        table.bind_soft(
            key.clone(),
            "grp",
            "model",
            "tgt_b",
            Some("k2"),
            150 + SOFT_MIGRATE_HOLD_SECS,
            2048,
        );
        assert_eq!(
            table
                .get(&key, 150 + SOFT_MIGRATE_HOLD_SECS)
                .unwrap()
                .target_id,
            "tgt_b"
        );
    }

    #[test]
    fn dirty_sticky_export_only_emits_changed_entries() {
        let table = Bindings::default();
        table.restore(&[StickyBindingRow {
            sticky_key: "restored".into(),
            group_id: "grp".into(),
            logical_model: "m".into(),
            target_id: "tgt_a".into(),
            credential_digest: Some("k1".into()),
            bound_at: 100,
            last_used_at: 100,
            migrated_at: None,
            context_bytes: Some(512),
        }]);
        let (rows, tokens) = table.export_dirty();
        assert!(rows.is_empty() && tokens.is_empty());

        let key = Key("fresh".into());
        table.bind(key.clone(), "grp", "m", "tgt_b", Some("k2"), 200, 1024);
        let (rows, tokens) = table.export_dirty();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sticky_key, "fresh");

        table.mark_flushed(&tokens);
        assert!(table.export_dirty().0.is_empty());

        // 同秒同参数重复 bind 不标脏；时间戳前进才重新标脏。
        table.bind(key.clone(), "grp", "m", "tgt_b", Some("k2"), 200, 1024);
        assert!(table.export_dirty().0.is_empty());
        table.bind(key.clone(), "grp", "m", "tgt_b", Some("k2"), 205, 1024);
        let (_, old_tokens) = table.export_dirty();
        assert_eq!(old_tokens.len(), 1);

        // 复审回归：清绑后立刻重建，旧写盘令牌到达不得吞掉新绑定。
        table.clear(&key);
        table.bind(key, "grp", "m", "tgt_c", Some("k3"), 210, 1024);
        table.mark_flushed(&old_tokens);
        let (after_clear, _) = table.export_dirty();
        assert_eq!(after_clear.len(), 1);
        assert_eq!(after_clear[0].target_id, "tgt_c");
    }

    #[test]
    fn gemini_sticky_routing_extracts_system_instruction_contents_and_hard_affinity() {
        let digest = KeyDigest::for_tests([7u8; 32]);
        let headers = HeaderMap::new();

        // 1) Tier-1 hard affinity: cachedContent & previous_interaction_id
        let cached_body = json!({
            "cachedContent": "cachedContents/abc123",
            "contents": [{"role": "user", "parts": [{"text": "hi"}]}]
        });
        let (k_cache, origin_cache) =
            derive(&digest, "g1", "gemini-2.5-pro", &headers, &cached_body).unwrap();
        assert_eq!(origin_cache, Origin::ResponseChain);
        let cached_body_2 = json!({
            "cachedContent": "cachedContents/abc123",
            "contents": [{"role": "user", "parts": [{"text": "follow up"}]}]
        });
        let (k_cache_2, _) =
            derive(&digest, "g1", "gemini-2.5-pro", &headers, &cached_body_2).unwrap();
        assert_eq!(
            k_cache, k_cache_2,
            "相同 cachedContent 必须命同一个 Tier-1 粘性键"
        );

        let interaction_body = json!({
            "previous_interaction_id": "inter_xyz",
            "input": "continue"
        });
        let (_, origin_inter) =
            derive(&digest, "g1", "gemini-2.5-pro", &headers, &interaction_body).unwrap();
        assert_eq!(origin_inter, Origin::ResponseChain);

        // 2) Tier-4 stable prefix + first turn text for Gemini contents/systemInstruction/toolConfig
        let turn1 = json!({
            "systemInstruction": {"parts": [{"text": "You are a coding assistant"}]},
            "toolConfig": {"functionCallingConfig": {"mode": "AUTO"}},
            "contents": [
                {"role": "user", "parts": [{"text": "Explain Rust lifetimes"}]}
            ]
        });
        let turn2 = json!({
            "systemInstruction": {"parts": [{"text": "You are a coding assistant"}]},
            "toolConfig": {"functionCallingConfig": {"mode": "AUTO"}},
            "contents": [
                {"role": "user", "parts": [{"text": "Explain Rust lifetimes"}]},
                {"role": "model", "parts": [{"text": "Lifetimes ensure references stay valid."}]},
                {"role": "user", "parts": [{"text": "Give an example"}]}
            ]
        });
        let other_conv = json!({
            "systemInstruction": {"parts": [{"text": "You are a coding assistant"}]},
            "toolConfig": {"functionCallingConfig": {"mode": "AUTO"}},
            "contents": [
                {"role": "user", "parts": [{"text": "Explain Python asyncio"}]}
            ]
        });
        let (k1, o1) = derive(&digest, "g1", "gemini-2.5-pro", &headers, &turn1).unwrap();
        let (k2, o2) = derive(&digest, "g1", "gemini-2.5-pro", &headers, &turn2).unwrap();
        let (k3, o3) = derive(&digest, "g1", "gemini-2.5-pro", &headers, &other_conv).unwrap();
        assert_eq!(o1, Origin::Conversation);
        assert_eq!(o2, Origin::Conversation);
        assert_eq!(o3, Origin::Conversation);
        assert_eq!(k1, k2, "同一 Gemini 对话多轮应保持相同会话粘性键");
        assert_ne!(k1, k3, "不同首轮输入应区分不同会话粘性键");
        assert_eq!(
            stable_prefix_key(&digest, "g1", "gemini-2.5-pro", &turn1),
            stable_prefix_key(&digest, "g1", "gemini-2.5-pro", &other_conv),
            "同系统提示与 toolConfig 应共享项目软亲和键"
        );

        // snake_case system_instruction also works
        let snake = json!({
            "system_instruction": {"parts": [{"text": "snake sys"}]}
        });
        let (_, origin_snake) = derive(&digest, "g1", "gemini-2.5-pro", &headers, &snake).unwrap();
        assert_eq!(origin_snake, Origin::StablePrefix);
    }
}
