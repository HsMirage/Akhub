//! `/v1/models`、`/v1/models/{*model}` 与 `/v1beta/models`、`/v1beta/models/{*model}`：
//! 响应形状按入口与鉴权头判定（§7.3）。

use std::collections::{HashMap, HashSet};

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::app::SharedState;
use crate::auth::{self, Credential};
use crate::config::{GroupView, TargetView};
use crate::credential::CredentialPool;
use crate::domain::{Group, Protocol};
use crate::gateway::error::{ErrorCode, GatewayError};

/// 逻辑模型列表。使用 `x-api-key` 的客户端拿到 Anthropic 形状，
/// 使用 `Authorization: Bearer` 的客户端拿到 OpenAI 形状。
pub async fn list(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    let (group, credential) = match resolve(&state, &headers) {
        Ok(pair) => pair,
        Err(error) => return error.into_response(),
    };

    let mut names = listable_models_for_state(&state, &group);
    names.sort();

    let body = if credential.is_anthropic() {
        anthropic_list(&names, &group)
    } else {
        openai_list(&names, &group)
    };
    Json(body).into_response()
}

/// 单个逻辑模型，形状规则与列表一致；兼容含斜杠的模型 ID（如 `deepseek-ai/DeepSeek-V3`）。
pub async fn get(
    State(state): State<SharedState>,
    headers: HeaderMap,
    Path(model): Path<String>,
) -> Response {
    let (group, credential) = match resolve(&state, &headers) {
        Ok(pair) => pair,
        Err(error) => return error.into_response(),
    };

    let model = normalize_model_path(&model);
    if !listable_models_for_state(&state, &group).contains(&model) {
        // 未知逻辑模型直接报错，绝不跨组搜索（§7.3）。
        return GatewayError::new(
            ErrorCode::ModelNotFound,
            format!("分组「{}」中不存在逻辑模型 {model}", group.group.name),
        )
        .with_protocol(auth::error_protocol(Some(&credential)))
        .into_response();
    }

    let created = group
        .find_model(&model)
        .map(|m| m.model.created_at.unix_timestamp())
        .unwrap_or_default();

    let body = if credential.is_anthropic() {
        anthropic_entry(&model, created)
    } else {
        openai_entry(&model, created)
    };
    Json(body).into_response()
}

/// `GET /v1beta/models`：Gemini 原生模型列表，接受 `x-goog-api-key`、`?key=` 与其它分组鉴权。
pub async fn list_gemini_models(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let (group, _) = match resolve_gemini(&state, &headers, uri.query()) {
        Ok(pair) => pair,
        Err(error) => return error.into_response(),
    };

    let mut names = listable_models_for_state(&state, &group);
    names.sort();
    Json(gemini_list(&names)).into_response()
}

/// `GET /v1beta/models/{*model}`：Gemini 单个逻辑模型查询，自动剥离可选前导 `/` 与 `models/`。
pub async fn get_gemini_model(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: Uri,
    Path(model): Path<String>,
) -> Response {
    let (group, _) = match resolve_gemini(&state, &headers, uri.query()) {
        Ok(pair) => pair,
        Err(error) => return error.into_response(),
    };

    let model = normalize_gemini_model_path(&model);
    if !listable_models_for_state(&state, &group).contains(&model) {
        return GatewayError::new(
            ErrorCode::ModelNotFound,
            format!("分组「{}」中不存在逻辑模型 {model}", group.group.name),
        )
        .with_protocol(Protocol::Gemini)
        .into_response();
    }

    Json(gemini_entry(&model)).into_response()
}

fn normalize_model_path(raw: &str) -> String {
    raw.trim_start_matches('/').to_string()
}

fn normalize_gemini_model_path(raw: &str) -> String {
    let trimmed = raw.trim_start_matches('/');
    trimmed
        .strip_prefix("models/")
        .unwrap_or(trimmed)
        .to_string()
}

/// 鉴权并取得分组视图。
fn resolve(
    state: &SharedState,
    headers: &HeaderMap,
) -> Result<(std::sync::Arc<GroupView>, Credential), GatewayError> {
    let credential = auth::extract_credential(headers)?;
    let config = state.config.current();
    let group = auth::authenticate(&config, &state.key_digest, &credential)
        .map_err(|e| e.with_protocol(auth::error_protocol(Some(&credential))))?;
    Ok((std::sync::Arc::clone(group), credential))
}

/// Gemini 模型列表/查询鉴权：支持 `x-goog-api-key` 与 `?key=`，错误体固定返回 Google RPC 形状。
fn resolve_gemini(
    state: &SharedState,
    headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Result<(std::sync::Arc<GroupView>, Credential), GatewayError> {
    let credential = auth::extract_credential_with_query(headers, raw_query)
        .map_err(|e| e.with_protocol(Protocol::Gemini))?;
    let config = state.config.current();
    let group = auth::authenticate(&config, &state.key_digest, &credential)
        .map_err(|e| e.with_protocol(Protocol::Gemini))?;
    Ok((std::sync::Arc::clone(group), credential))
}

/// 判定单个调度目标是否未因配置或硬停原因被停用，从而允许其模型对下游可见。
///
/// 排除全部停用 / 硬停状态（与路由资格门限和后台状态判定同源）：
/// - 账号手动停用（`!account.enabled`）
/// - 目标停用（`!target.enabled`，如上游已下架 `missing_model`）
/// - 倍率未知且超宽限期硬停（`Status::Unknown`）
/// - 有效倍率高于分组上限（`effective.value > multiplier_limit`）
/// - 账号无启用中的 API Key（`no_key`）
/// - 账号额度耗尽 / 全部启用 Key 失效或额度耗尽硬停（`key_invalid` / `quota_exhausted`）
///
/// 瞬时故障冷却（`cooldown` / `half_open`）与宽限期内的过期倍率（`multiplier_stale`）
/// 仍保持可见，防止偶发抖动导致客户端缓存缺模型的列表（§7.3）。
#[allow(clippy::too_many_arguments)]
pub fn is_target_listable(
    state: &SharedState,
    group: &Group,
    logical_model_name: &str,
    target: &TargetView,
    multipliers: &crate::multiplier::View,
    downstream: &crate::downstream::View,
    credentials: &CredentialPool,
    now_unix: i64,
) -> bool {
    is_target_listable_for_model(
        state,
        group,
        None,
        logical_model_name,
        target,
        multipliers,
        downstream,
        credentials,
        now_unix,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn is_target_listable_for_model(
    state: &SharedState,
    group: &Group,
    logical_model: Option<&crate::domain::LogicalModel>,
    logical_model_name: &str,
    target: &TargetView,
    multipliers: &crate::multiplier::View,
    downstream: &crate::downstream::View,
    credentials: &CredentialPool,
    now_unix: i64,
) -> bool {
    let multiplier_limit = downstream.effective_multiplier_limit_for_target(
        group,
        target,
        logical_model_name,
        now_unix,
    );
    if !target.account.enabled || !target.target.enabled {
        return false;
    }
    let effective = multipliers.effective(&target.account, multiplier_limit, now_unix);
    if !effective.status.is_usable() || effective.value > multiplier_limit {
        return false;
    }
    if let Some(model) = logical_model
        && crate::routing::check_call_price_limit(group, model, target, effective.value, None)
            .is_some()
    {
        return false;
    }
    // 上游或下游缺价格（`BlockKind::MissingPrice`）时，只要逻辑模型与目标均已启用且未命中其他硬停，
    // 在 `/v1/models` 列表中保持放行，避免与下游 Sub2API 自动同步上游模型形成死锁；
    // 真实调用时仍由路由层按需触发价格同步，若仍缺价则严格拦截。
    if downstream
        .evaluate_target_detailed(
            group,
            target,
            logical_model_name,
            effective.value,
            None,
            now_unix,
        )
        .is_some_and(|decision| decision.kind != crate::downstream::BlockKind::MissingPrice)
    {
        return false;
    }
    if state
        .runtime
        .health
        .account(&target.account.id)
        .quota_exhausted()
    {
        return false;
    }
    credentials
        .keys_of(&target.account.id)
        .iter()
        .filter(|key| key.enabled)
        .any(|key| {
            let key_state = state.runtime.health.key(&crate::credential::credential_id(
                &key.account_id,
                &key.credential_digest,
            ));
            !key_state.key_invalid() && !key_state.quota_exhausted()
        })
}

/// 按逻辑模型主名汇总该分组此刻实际对下游暴露的模型名列表（主名 + 有效别名）。
///
/// 网关 `/v1/models`、`/v1beta/models` 与管理台概览/逻辑模型/分组告警共用此函数，
/// 保证"后台显示已列出"与"下游实际拉到的列表"严格一致。
pub fn listable_model_names_by_model(
    state: &SharedState,
    group: &GroupView,
) -> HashMap<String, Vec<String>> {
    let multipliers = state.runtime.multipliers.view();
    let downstream = state.runtime.downstream.view();
    let credentials = state.runtime.credentials.current();
    let now_unix = crate::storage::now_unix();

    let mut ordered_models: Vec<_> = group.models.values().collect();
    ordered_models.sort_by(|a, b| a.model.name.cmp(&b.model.name));

    let mut active_by_model: Vec<(&crate::config::LogicalModelView, Vec<&TargetView>)> =
        Vec::with_capacity(ordered_models.len());
    // 预置分组内全部逻辑模型主名：与 `GroupView::find_model` 的主名优先规则保持严格一致，
    // 防止某模型的上游别名撞上另一条已停用逻辑模型的主名导致“列表可见但调用落到停用模型”。
    let mut claimed: HashSet<String> = group.models.keys().cloned().collect();
    let mut result: HashMap<String, Vec<String>> = HashMap::new();

    // 第一遍：先确定所有可暴露的主名并占位，避免别名反向覆盖主名。
    for model in ordered_models {
        if !model.model.enabled {
            continue;
        }
        let active_targets: Vec<&TargetView> = model
            .targets
            .iter()
            .map(std::sync::Arc::as_ref)
            .filter(|target| {
                is_target_listable_for_model(
                    state,
                    &group.group,
                    Some(&model.model),
                    &model.model.name,
                    target,
                    &multipliers,
                    &downstream,
                    &credentials,
                    now_unix,
                )
            })
            .collect();
        if active_targets.is_empty() {
            continue;
        }
        let main_exposed = active_targets.iter().any(|target| {
            !target.account.hide_original || target.target.upstream_model != model.model.name
        });
        if !main_exposed {
            continue;
        }
        claimed.insert(model.model.name.clone());
        result.insert(model.model.name.clone(), vec![model.model.name.clone()]);
        active_by_model.push((model.as_ref(), active_targets));
    }

    // 第二遍：仅由未停用且未隐藏原始名的目标补充额外上游别名。
    for (model, active_targets) in active_by_model {
        let mut aliases: Vec<String> = active_targets
            .iter()
            .filter(|target| {
                !target.account.hide_original && target.target.upstream_model != model.model.name
            })
            .map(|target| target.target.upstream_model.clone())
            .collect();
        aliases.sort();
        aliases.dedup();
        if let Some(exposed) = result.get_mut(&model.model.name) {
            for alias in aliases {
                if claimed.insert(alias.clone()) {
                    exposed.push(alias);
                }
            }
        }
    }

    result
}

/// 该分组此刻应当对下游 `/v1/models` 与 `/v1beta/models` 可见的全部模型名。
pub fn listable_models_for_state(state: &SharedState, group: &GroupView) -> Vec<String> {
    let mut names: Vec<String> = listable_model_names_by_model(state, group)
        .into_values()
        .flatten()
        .collect();
    names.sort();
    names.dedup();
    names
}

/// 静态配置口径下的可列出模型名（供脱离完整 `AppState` 的纯配置单元测试使用）。
#[cfg(test)]
fn listable_models(group: &GroupView) -> Vec<String> {
    let mut names: Vec<String> = group
        .models
        .values()
        .filter(|model| model.is_listable())
        .flat_map(|model| model.exposed_names())
        .collect();
    names.sort();
    names.dedup();
    names
}

fn openai_entry(name: &str, created: i64) -> Value {
    json!({
        "id": name,
        "object": "model",
        "created": created,
        // 绝不暴露真实上游身份（§7.3）。
        "owned_by": "akhub",
    })
}

fn openai_list(names: &[String], group: &GroupView) -> Value {
    let data: Vec<Value> = names
        .iter()
        .map(|name| openai_entry(name, created_at(group, name)))
        .collect();
    json!({ "object": "list", "data": data })
}

fn anthropic_entry(name: &str, created: i64) -> Value {
    json!({
        "type": "model",
        "id": name,
        "display_name": name,
        "created_at": rfc3339(created),
    })
}

fn anthropic_list(names: &[String], group: &GroupView) -> Value {
    let data: Vec<Value> = names
        .iter()
        .map(|name| anthropic_entry(name, created_at(group, name)))
        .collect();
    json!({
        "data": data,
        "has_more": false,
        "first_id": names.first().cloned(),
        "last_id": names.last().cloned(),
    })
}

fn gemini_supported_methods(name: &str) -> Option<&'static [&'static str]> {
    let lower = name.to_ascii_lowercase();
    if lower.contains("embedding")
        || lower.contains("embed-")
        || lower.starts_with("text-embedding")
    {
        return Some(&["embedContent", "batchEmbedContents"]);
    }
    if lower.starts_with("imagen") || lower.contains("/imagen") {
        return Some(&["predict"]);
    }
    if lower.starts_with("veo") || lower.contains("/veo") {
        return Some(&["predictLongRunning"]);
    }
    if lower.starts_with("gemini") || lower.contains("/gemini") || lower.starts_with("gemma") {
        return Some(&["generateContent", "streamGenerateContent", "countTokens"]);
    }
    None
}

fn gemini_entry(name: &str) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("name".into(), json!(format!("models/{name}")));
    obj.insert("displayName".into(), json!(name));
    if let Some(methods) = gemini_supported_methods(name) {
        obj.insert("supportedGenerationMethods".into(), json!(methods));
    }
    Value::Object(obj)
}

fn gemini_list(names: &[String]) -> Value {
    let models: Vec<Value> = names.iter().map(|name| gemini_entry(name)).collect();
    json!({ "models": models })
}

fn created_at(group: &GroupView, name: &str) -> i64 {
    group
        .find_model(name)
        .map(|m| m.model.created_at.unix_timestamp())
        .unwrap_or_default()
}

fn rfc3339(unix: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp(unix)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use time::OffsetDateTime;

    use super::*;
    use crate::config::{LogicalModelView, TargetView};
    use crate::domain::{
        Account, DispatchTarget, Group, LogicalModel, Multiplier, Protocol, SchedulingWeights,
    };

    fn model_view(name: &str, enabled: bool, target_count: usize) -> Arc<LogicalModelView> {
        let account = Arc::new(Account {
            id: "a1".into(),
            group_id: Some("g1".into()),
            name: "账号A".into(),
            base_url: "https://api.example.com".into(),
            management_url: None,
            preferred_protocol: Protocol::OpenAiChat,
            adaptive_protocol: true,
            media_capabilities: None,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: crate::domain::MultiplierMode::Manual,
            manual_multiplier: Multiplier::ONE,
            new_api_user_id: None,
            new_api_group: None,
            limits: crate::domain::Limits::default(),
            allow_private_network: false,
            enabled: true,
            is_backup: false,
            hide_original: false,
            auto_sync: false,
            model_synced_at: None,
            created_at: OffsetDateTime::UNIX_EPOCH,
        });
        let targets = (0..target_count)
            .map(|i| {
                Arc::new(TargetView {
                    target: DispatchTarget {
                        id: format!("t{i}"),
                        logical_model_id: name.into(),
                        account_id: "a1".into(),
                        upstream_model: format!("{name}-真名"),
                        limits: crate::domain::Limits::default(),
                        enabled: true,
                        created_at: OffsetDateTime::UNIX_EPOCH,
                    },
                    account: Arc::clone(&account),
                    priority: 50,
                    upstream_call_price: None,
                    manual_call_price: None,
                    manual_token_prices: crate::multiplier::probe::ManualTokenPrices::default(),
                    media_capabilities: None,
                    upstream_price: crate::multiplier::probe::ModelPriceQuote::default(),
                })
            })
            .collect();
        Arc::new(LogicalModelView {
            model: LogicalModel {
                id: name.into(),
                group_id: "g1".into(),
                name: name.into(),
                enabled,
                call_price_limit: None,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            targets,
            exposed: true,
            aliases: Vec::new(),
        })
    }

    fn group(models: Vec<Arc<LogicalModelView>>) -> GroupView {
        GroupView {
            group: Group {
                id: "g1".into(),
                name: "主力".into(),
                key_prefix: "akh-000000".into(),
                key_digest_hex: "d1".into(),
                multiplier_limit: Multiplier::ONE,
                weights: SchedulingWeights::default(),
                queue_capacity: crate::domain::QUEUE_UNLIMITED,
                max_wait_secs: 60,
                allow_managed_background: false,
                allow_degrade: true,
                downstream_group_id: None,
                downstream_group_name: None,
                enforce_downstream_price: true,
                call_price_limit: None,
                per_call_lowest_price_first: false,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            models: models
                .into_iter()
                .map(|m| (m.model.name.clone(), m))
                .collect::<HashMap<_, _>>(),
        }
    }

    #[test]
    fn zero_target_models_are_hidden_but_disabled_targets_are_not() {
        let group = group(vec![
            model_view("有目标", true, 2),
            model_view("零目标", true, 0),
            model_view("已停用", false, 3),
        ]);
        let listed = listable_models(&group);
        assert_eq!(listed, vec!["有目标".to_string()]);
    }

    #[test]
    fn openai_shape_matches_the_specification() {
        let group = group(vec![model_view("glm-4.6", true, 1)]);
        let body = openai_list(&["glm-4.6".to_string()], &group);
        assert_eq!(body["object"], "list");
        assert_eq!(body["data"][0]["id"], "glm-4.6");
        assert_eq!(body["data"][0]["object"], "model");
        assert_eq!(body["data"][0]["owned_by"], "akhub");
    }

    #[test]
    fn anthropic_shape_matches_the_specification() {
        let group = group(vec![model_view("claude-sonnet-4-5", true, 1)]);
        let names = vec!["claude-sonnet-4-5".to_string()];
        let body = anthropic_list(&names, &group);
        assert_eq!(body["data"][0]["type"], "model");
        assert_eq!(body["data"][0]["id"], "claude-sonnet-4-5");
        assert_eq!(body["data"][0]["display_name"], "claude-sonnet-4-5");
        assert_eq!(body["has_more"], false);
        assert_eq!(body["first_id"], "claude-sonnet-4-5");
        assert_eq!(body["last_id"], "claude-sonnet-4-5");
        assert!(
            body["data"][0]["created_at"]
                .as_str()
                .unwrap()
                .ends_with("Z")
        );
    }

    #[test]
    fn upstream_model_names_never_appear_in_either_shape() {
        let group = group(vec![model_view("glm-4.6", true, 1)]);
        let names = vec!["glm-4.6".to_string()];
        for body in [
            openai_list(&names, &group),
            anthropic_list(&names, &group),
            gemini_list(&names),
        ] {
            assert!(
                !body.to_string().contains("真名"),
                "真实上游模型名泄漏了：{body}"
            );
        }
    }

    #[test]
    fn gemini_shape_and_model_path_normalization() {
        let names = vec![
            "gemini-2.5-pro".to_string(),
            "text-embedding-004".to_string(),
            "deepseek-ai/DeepSeek-V3".to_string(),
        ];
        let body = gemini_list(&names);
        assert_eq!(body["models"][0]["name"], "models/gemini-2.5-pro");
        assert_eq!(body["models"][0]["displayName"], "gemini-2.5-pro");
        assert_eq!(
            body["models"][0]["supportedGenerationMethods"],
            json!(["generateContent", "streamGenerateContent", "countTokens"])
        );
        assert_eq!(
            body["models"][1]["supportedGenerationMethods"],
            json!(["embedContent", "batchEmbedContents"])
        );
        assert!(
            body["models"][2]
                .get("supportedGenerationMethods")
                .is_none(),
            "未知能力模型不应虚报 supportedGenerationMethods"
        );

        assert_eq!(
            normalize_model_path("/deepseek-ai/DeepSeek-V3"),
            "deepseek-ai/DeepSeek-V3"
        );
        assert_eq!(
            normalize_model_path("deepseek-ai/DeepSeek-V3"),
            "deepseek-ai/DeepSeek-V3"
        );
        assert_eq!(
            normalize_gemini_model_path("/models/gemini-2.5-pro"),
            "gemini-2.5-pro"
        );
        assert_eq!(
            normalize_gemini_model_path("models/gemini-2.5-pro"),
            "gemini-2.5-pro"
        );
        assert_eq!(
            normalize_gemini_model_path("/gemini-2.5-flash"),
            "gemini-2.5-flash"
        );
    }
}
