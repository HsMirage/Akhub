//! 后台资源接口：分组、账号、逻辑模型、调度目标与只读视图。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::config::{GroupView, LogicalModelView};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::OffsetDateTime;

use super::{Admin, AdminError, AdminResult};
use crate::app::SharedState;
use crate::auth::session;
use crate::config::Revision;
use crate::discovery;
use crate::domain::{
    Account, DispatchTarget, Group, Limits, MediaCapabilities, Multiplier, MultiplierMode,
    Protocol, SchedulingWeights,
};
use crate::routing::score::{Dimension, Stats};
use crate::security::url_guard;
use crate::storage::store::ids;

// ------------------------------------------------------------------ 概览

/// 概览页数据（§6.2 的第一期子集）。
pub async fn overview(State(state): State<SharedState>, _: Admin) -> AdminResult<Json<Value>> {
    let config = state.config.current();
    let group_count = config.groups.len();
    let model_count: usize = config.groups.iter().map(|g| g.models.len()).sum();
    let target_count: usize = config
        .groups
        .iter()
        .flat_map(|g| g.models.values())
        .map(|m| m.targets.len())
        .sum();
    let mut listable = 0usize;
    let mut unlisted = 0usize;
    for group in &config.groups {
        let listed = crate::gateway::models::listable_model_names_by_model(&state, group);
        listable += listed.values().map(Vec::len).sum::<usize>();
        unlisted += group.models.len().saturating_sub(listed.len());
    }

    // 倍率告警（§11.4）：宽限期内黄色，硬停或探针系统性故障红色。
    let now = crate::storage::now_unix();
    let multipliers = state.runtime.multipliers.view();
    let mut stale = Vec::new();
    let mut unknown = Vec::new();
    for group in &config.groups {
        let mut seen = std::collections::HashSet::new();
        for target in group.models.values().flat_map(|m| m.targets.iter()) {
            if !target.account.enabled || !seen.insert(target.account.id.clone()) {
                continue;
            }
            let effective =
                multipliers.effective(&target.account, group.group.multiplier_limit, now);
            match effective.status {
                crate::multiplier::Status::Stale => stale.push(json!({
                    "account_id": target.account.id,
                    "name": target.account.name,
                    "stale_for": effective.stale_for,
                })),
                crate::multiplier::Status::Unknown => unknown.push(json!({
                    "account_id": target.account.id,
                    "name": target.account.name,
                })),
                crate::multiplier::Status::Known => {}
            }
        }
    }

    // 各目标的运行状态汇总（§6.2、§12.2）。与逻辑模型页的状态列、账号健康摘要
    // 用**同一个**判定函数，三处口径不会漂移。
    let mut status_counts = std::collections::BTreeMap::new();
    for group in &config.groups {
        for (model_name, model) in &group.models {
            for target in &model.targets {
                *status_counts
                    .entry(effective_target_status_for_model(
                        &state,
                        &group.group,
                        Some(&model.model),
                        model_name,
                        target,
                    ))
                    .or_insert(0usize) += 1;
            }
        }
    }

    let window_secs: i64 = 24 * 3600;
    let trend_bucket_secs: i64 = 3600;
    let retention_off = state.settings.get().retention_days == 0;
    let stats = if retention_off {
        let live = state.runtime.live.snapshot(now);
        let buckets = live
            .buckets
            .into_iter()
            .map(|(at, requests, success, disconnected)| (at, (requests, success, disconnected)))
            .collect();
        crate::storage::store::OverviewStats {
            total: live.requests,
            success: live.success,
            disconnected: live.disconnected,
            queue_timeouts: live.queue_timeouts,
            avg_latency_ms: live.avg_latency_ms,
            latency_samples: live.latency_samples,
            p50_latency_ms: live.p50_latency_ms,
            p95_latency_ms: live.p95_latency_ms,
            trend: crate::storage::store::fill_trend(
                now - window_secs,
                now,
                trend_bucket_secs,
                &buckets,
            ),
            recent_errors: live
                .recent_errors
                .into_iter()
                .rev()
                .take(5)
                .map(|error| crate::storage::store::RecentError {
                    request_id: error.request_id,
                    started_at: error.started_at,
                    logical_model: error.logical_model,
                    target_id: error.target_id,
                    http_status: error.http_status,
                    error_code: error.error_code,
                })
                .collect(),
            ..Default::default()
        }
    } else {
        state
            .overview
            .get_or_load(|| {
                state
                    .store
                    .overview_stats(now - window_secs, now, trend_bucket_secs)
            })
            .await
            .map_err(AdminError::internal)?
    };
    let recent_changes = state
        .store
        .recent_audit(5)
        .await
        .map_err(AdminError::internal)?;
    let in_flight = state.runtime.in_flight();
    let queued: u32 = config
        .groups
        .iter()
        .map(|group| {
            state
                .runtime
                .queues
                .waiting(&group.group.id, group.group.queue_capacity)
        })
        .sum();
    let success_rate = (stats.total > 0).then_some(stats.success as f64 / stats.total as f64);

    Ok(Json(json!({
        "config_version": config.version,
        "groups": group_count,
        "logical_models": model_count,
        "listable_models": listable,
        "unlisted_models": unlisted,
        "dispatch_targets": target_count,
        "target_status": status_counts,
        "multiplier_stale": stale,
        "multiplier_unknown": unknown,
        "probe_systemic_failure": multipliers.systemic_failure(now),
        "sticky_bindings": state.runtime.sticky.len(),
        "dropped_request_records": state.recorder.dropped(),
        "master_key_from_env": state.master_key_from_env,
        // 数据目录（§6.1）：主密钥、SQLite 与临时文件都在这里，排查时要能一眼看到。
        "data_dir": state.data_dir.display().to_string(),
        // 运行指标（§6.2）。
        "window_secs": window_secs,
        "requests": stats.total,
        "successful": stats.success,
        "disconnected": stats.disconnected,
        "latency_samples": stats.latency_samples,
        "failure_groups": stats.failure_groups,
        "recent_requests": stats.recent_requests,
        "success_rate": success_rate,
        "avg_latency_ms": stats.avg_latency_ms,
        "p50_latency_ms": stats.p50_latency_ms,
        "p95_latency_ms": stats.p95_latency_ms,
        // 保留期为 0 时明细不落库，这里明确告诉前端"数据只在内存里、只覆盖当日"。
        "retention_off": retention_off,
        "in_flight": in_flight,
        "queued": queued,
        "queue_timeouts": stats.queue_timeouts,
        "recent_errors": stats.recent_errors,
        "recent_changes": recent_changes.iter().map(|entry| json!({
            "occurred_at": entry.occurred_at,
            "actor": entry.actor,
            "action": entry.action,
            "object": entry.object,
            "result": entry.result,
        })).collect::<Vec<_>>(),
        // 趋势迷你图：按小时聚合的请求量与成功量（§6.2）。
        "trend_bucket_secs": trend_bucket_secs,
        "trend": stats.trend,
    })))
}

/// 系统设置的可改范围；前端用它做输入校验，后端保存时再校验一次。
const SETTINGS_LIMITS: &str = r#"{
    "request_timeout_secs": {"min": 5, "max": 86400},
    "stream_idle_timeout_secs": {"min": 5, "max": 3600},
    "first_content_grace_secs": {"min": 1, "max": 300},
    "keep_alive_interval_secs": {"min": 1, "max": 60},
    "client_gone_drain_secs": {"min": 0, "max": 600},
    "max_request_bytes": {"min": 1024, "max": 268435456},
    "retention_days": {"min": 0, "max": 3650},
    "response_state_days": {"min": 0, "max": 3650},
    "shutdown_grace_secs": {"min": 5, "max": 3600},
    "multiplier_refresh_secs": {"min": 30, "max": 86400},
    "model_sync_secs": {"min": 60, "max": 86400}
}"#;

fn settings_json(settings: &crate::app::Settings) -> Value {
    json!({
        "request_timeout_secs": settings.request_timeout.as_secs(),
        "stream_idle_timeout_secs": settings.stream_idle_timeout.as_secs(),
        "first_content_grace_secs": settings.first_content_grace.as_secs(),
        "keep_alive_interval_secs": settings.keep_alive_interval.as_secs(),
        "client_gone_drain_secs": settings.client_gone_drain.as_secs(),
        "max_request_bytes": settings.max_request_bytes,
        "retention_days": settings.retention_days,
        "response_state_days": settings.response_state_days,
        "shutdown_grace_secs": settings.shutdown_grace.as_secs(),
        "multiplier_refresh_secs": settings.multiplier_refresh.as_secs(),
        "model_sync_secs": settings.model_sync.as_secs(),
        // 内置能力目录的版本（§6.7：当前版本、模型目录版本和适配器版本）。
        "capability_catalog_revision": crate::capability::builtin().revision().to_string(),
        // 适配器版本（§6.7）：转换规则改动后能力证据会整体失效，得让管理员看得到。
        "adapter_version": crate::protocol::ADAPTER_VERSION,
        "version": super::version(),
        // 这些字段在进程启动时读取一次，保存后要等下次重启才生效。
        "restart_required": ["shutdown_grace_secs"],
        "limits": serde_json::from_str::<Value>(SETTINGS_LIMITS).unwrap_or(Value::Null),
    })
}

/// 系统设置（§6.7）：读当前值、可改范围与"下次重启生效"的字段。
pub async fn get_settings(State(state): State<SharedState>, _: Admin) -> AdminResult<Json<Value>> {
    Ok(Json(settings_json(&state.settings.get())))
}

/// 保存系统设置：校验 → 持久化 → 立即热生效。
///
/// `shutdown_grace_secs` 例外：关闭宽限期在进程启动时读取，保存后等下次
/// 重启生效，响应里的 `restart_required` 会把它标出来。
pub async fn update_settings(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<crate::app::PersistedSettings>,
) -> AdminResult<Json<Value>> {
    payload
        .validate()
        .map_err(|error| AdminError::bad_request(error.to_string()))?;
    let next = payload.apply_to((*state.settings.get()).clone());
    let stored = serde_json::to_string(&crate::app::PersistedSettings::from_settings(&next))
        .map_err(AdminError::internal)?;
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            tx.set_app_setting(crate::app::SETTINGS_KEY, &stored)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    let applied = state.settings.replace(next);
    state
        .refresh
        .notify_settings_changed(applied.multiplier_refresh);
    state.model_sync.notify_settings_changed(applied.model_sync);
    audit(&state, &admin, "update_settings", "system").await;
    Ok(Json(settings_json(&applied)))
}

/// 修改管理员密码（§23.2）。改完吊销全部会话，并给当前浏览器发一张新的。
pub async fn change_password(
    State(state): State<SharedState>,
    admin: Admin,
    headers: axum::http::HeaderMap,
    Json(payload): Json<PasswordChange>,
) -> AdminResult<Response> {
    let hash = state
        .store
        .admin_password_hash(&admin.username)
        .await
        .map_err(AdminError::internal)?
        .ok_or_else(|| AdminError::unauthorized("管理员账号不存在"))?;
    // Argon2 是有意设计的慢计算，放到阻塞线程池，别占住异步工作线程。
    if !session::verify_password_blocking(&payload.current_password, Some(hash)).await {
        return Err(AdminError::unauthorized("当前密码不正确"));
    }
    if payload.new_password.chars().count() < 12 {
        return Err(AdminError::bad_request("新密码至少 12 个字符"));
    }
    if payload.new_password == payload.current_password {
        return Err(AdminError::bad_request("新密码不能与当前密码相同"));
    }
    let new_hash = session::hash_password_blocking(&payload.new_password)
        .await
        .map_err(AdminError::internal)?;
    if !state
        .store
        .update_admin_password(&admin.username, &new_hash)
        .await
        .map_err(AdminError::internal)?
    {
        return Err(AdminError::unauthorized("管理员账号不存在"));
    }
    // 其他设备上的旧会话立即失效；当前浏览器换一张新会话，避免改完被踢下线。
    state.sessions.revoke_all();
    let token = state
        .sessions
        .create(&admin.username)
        .map_err(AdminError::internal)?;
    audit(&state, &admin, "change_password", &admin.username).await;
    Ok((
        [(
            header::SET_COOKIE,
            super::session_cookie_header(&token, super::request_is_https(&headers)),
        )],
        Json(json!({"username": admin.username})),
    )
        .into_response())
}

#[derive(Deserialize)]
pub struct PasswordChange {
    pub current_password: String,
    pub new_password: String,
}

// ------------------------------------------------------------------ 分组

#[derive(Deserialize)]
pub struct GroupPayload {
    pub name: String,
    pub multiplier_limit: Multiplier,
    pub weights: Option<SchedulingWeights>,
    pub queue_capacity: Option<u32>,
    /// 层内全忙时最多等多久（秒）；0=跟随请求总超时。
    pub max_wait_secs: Option<u32>,
    pub allow_degrade: Option<bool>,
    /// 允许网关托管后台任务（上游不支持原生后台时才有意义，计划 §29.1）。
    pub allow_managed_background: Option<bool>,
    /// 绑定的下游 Sub2API 分组 ID（可选；传 `<= 0` 或留空表示按名称自动匹配）。
    pub downstream_group_id: Option<i64>,
    /// 绑定的下游 Sub2API 分组名（可选；为空时按 Akhub 分组名自动匹配）。
    pub downstream_group_name: Option<String>,
    /// 命中下游 Sub2API 分组时是否启用价格门控（默认 `true`）。
    pub enforce_downstream_price: Option<bool>,
    /// 分组级独立按次单价上限（可选；传空串或 `null` 表示不设固定硬顶）。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub call_price_limit: Option<serde_json::Value>,
    /// 按次模型开关：开启后同层严格优先选有效单次价最低的目标。
    pub per_call_lowest_price_first: Option<bool>,
}

#[derive(Deserialize)]
pub struct GroupPatch {
    pub name: Option<String>,
    pub multiplier_limit: Option<Multiplier>,
    pub weights: Option<SchedulingWeights>,
    pub queue_capacity: Option<u32>,
    pub max_wait_secs: Option<u32>,
    pub allow_degrade: Option<bool>,
    pub allow_managed_background: Option<bool>,
    /// 传 `Some(id)`（`id > 0`）设置绑定；传 `Some(0)` 或负数清空绑定。
    pub downstream_group_id: Option<i64>,
    /// 传 `Some(name)` 设置绑定；传 `Some("")` 清空绑定。
    pub downstream_group_name: Option<String>,
    pub enforce_downstream_price: Option<bool>,
    /// 传非空数字/字符串设置上限；传 `""` 或 `null` 清空上限。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub call_price_limit: Option<serde_json::Value>,
    pub per_call_lowest_price_first: Option<bool>,
}

#[derive(Serialize)]
pub struct GroupDto {
    pub id: String,
    pub name: String,
    /// 只显示前缀；完整 Key 仅在创建与重新生成时返回一次（§6.3）。
    pub key_prefix: String,
    pub multiplier_limit: Multiplier,
    pub weights: SchedulingWeights,
    pub queue_capacity: u32,
    /// 队列最长等待（秒）；0=跟随请求总超时（§6.3）。
    pub max_wait_secs: u32,
    pub allow_degrade: bool,
    /// 允许网关托管后台任务（计划 §29.1）。
    pub allow_managed_background: bool,
    pub downstream_group_id: Option<i64>,
    pub downstream_group_name: Option<String>,
    pub enforce_downstream_price: bool,
    pub call_price_limit: Option<Multiplier>,
    pub per_call_lowest_price_first: bool,
    /// 当前命中的下游 Sub2API 分组生效倍率（未启用或未匹配时为 `None`）。
    pub downstream_rate_multiplier: Option<Multiplier>,
    pub logical_models: usize,
    pub dispatch_targets: usize,
    /// 该分组当前的告警（§6.3）。分组列表行内直接显示，不必回概览页找。
    pub alerts: Vec<GroupAlertDto>,
}

/// 一条分组级告警（§6.3）。
#[derive(Serialize)]
pub struct GroupAlertDto {
    /// \`danger\`：新请求可能发不出去；\`warn\`：能用但有值得处理的情况。
    pub level: &'static str,
    pub text: String,
}

fn group_dto(state: &SharedState, group: &Group) -> GroupDto {
    let config = state.config.current();
    let view = config.group_by_id(&group.id);
    let down_view = state.runtime.downstream.view();
    let down_snap = down_view.snapshot();
    let now = crate::storage::now_unix();
    let downstream_rate_multiplier = if down_snap.enabled {
        down_snap
            .match_group(group)
            .map(|dg| dg.effective_rate_multiplier(now, down_snap.peak_tz_offset_secs))
    } else {
        None
    };
    GroupDto {
        id: group.id.clone(),
        name: group.name.clone(),
        key_prefix: group.key_prefix.clone(),
        multiplier_limit: group.multiplier_limit,
        weights: group.weights,
        queue_capacity: group.queue_capacity,
        max_wait_secs: group.max_wait_secs,
        allow_degrade: group.allow_degrade,
        allow_managed_background: group.allow_managed_background,
        downstream_group_id: group.downstream_group_id,
        downstream_group_name: group.downstream_group_name.clone(),
        enforce_downstream_price: group.enforce_downstream_price,
        call_price_limit: group.call_price_limit,
        per_call_lowest_price_first: group.per_call_lowest_price_first,
        downstream_rate_multiplier,
        logical_models: view.map(|v| v.models.len()).unwrap_or(0),
        dispatch_targets: view
            .map(|v| v.models.values().map(|m| m.targets.len()).sum())
            .unwrap_or(0),
        alerts: group_alerts(state, group, view),
    }
}

/// 汇总一个分组当前的告警（§6.3）。
///
/// 只报**这个分组自己**的问题：账号硬停、倍率过期/未知、目标全不可用、
/// 没有可列出的模型。全局性的东西（例如探针系统性故障）仍然留在概览页。
fn group_alerts(
    state: &SharedState,
    group: &Group,
    view: Option<&std::sync::Arc<crate::config::GroupView>>,
) -> Vec<GroupAlertDto> {
    let mut alerts = Vec::new();
    let Some(view) = view else {
        return alerts;
    };
    let now = crate::storage::now_unix();
    let multipliers = state.runtime.multipliers.view();
    let down_view = state.runtime.downstream.view();
    let down_snap = down_view.snapshot();
    if down_snap.enabled && group.enforce_downstream_price && down_snap.is_stale(now) {
        if down_snap.fail_closed_on_stale {
            alerts.push(GroupAlertDto {
                level: "danger",
                text: "下游 Sub2API 定价快照已过期或未就绪，严格模式已停调本组".to_string(),
            });
        } else {
            alerts.push(GroupAlertDto {
                level: "warn",
                text: "下游 Sub2API 定价快照已过期，当前沿用最近一次有效价格".to_string(),
            });
        }
    } else if down_snap.enabled
        && group.enforce_downstream_price
        && (group.downstream_group_id.is_some()
            || group
                .downstream_group_name
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
        && down_snap.match_group(group).is_none()
    {
        alerts.push(GroupAlertDto {
            level: "danger",
            text: "显式绑定的下游 Sub2API 分组未命中，本组已停调".to_string(),
        });
    }
    let mut call_blocked = std::collections::BTreeSet::new();
    let mut down_blocked = std::collections::BTreeSet::new();
    for (model_name, model) in &view.models {
        for target in &model.targets {
            if !target.account.enabled || !target.target.enabled {
                continue;
            }
            let eff_limit =
                down_view.effective_multiplier_limit_for_target(group, target, model_name, now);
            let effective = multipliers.effective(&target.account, eff_limit, now);
            if effective.status.is_usable() && effective.value <= eff_limit {
                if crate::routing::check_call_price_limit(
                    group,
                    &model.model,
                    target,
                    effective.value,
                    None,
                )
                .is_some()
                {
                    call_blocked.insert(format!("{} / {model_name}", target.account.name));
                } else if down_view
                    .evaluate_target_detailed(group, target, model_name, effective.value, None, now)
                    .is_some()
                {
                    down_blocked.insert(format!("{} / {model_name}", target.account.name));
                }
            }
        }
    }
    if !call_blocked.is_empty() {
        let preview: Vec<_> = call_blocked.iter().take(5).cloned().collect();
        let suffix = if call_blocked.len() > 5 {
            format!(" 等 {} 项", call_blocked.len())
        } else {
            String::new()
        };
        alerts.push(GroupAlertDto {
            level: "warn",
            text: format!(
                "已因超过独立按次单价上限停止调用：{}{suffix}",
                preview.join("、")
            ),
        });
    }
    if !down_blocked.is_empty() {
        let preview: Vec<_> = down_blocked.iter().take(5).cloned().collect();
        let suffix = if down_blocked.len() > 5 {
            format!(" 等 {} 项", down_blocked.len())
        } else {
            String::new()
        };
        alerts.push(GroupAlertDto {
            level: "warn",
            text: format!("已因下游定价门控停止调用：{}{suffix}", preview.join("、")),
        });
    }

    // 账号维度：硬停与倍率问题都会让整个分组掉能力，所以按账号去重后再报。
    // 计算每个账号在本组各模型下的最大适用上限（考虑独立图片/视频倍率），避免宽限期误判。
    let mut account_limits: HashMap<&str, Multiplier> = HashMap::new();
    for (model_name, model) in &view.models {
        for target in &model.targets {
            if !target.account.enabled {
                continue;
            }
            let eff_limit =
                down_view.effective_multiplier_limit_for_target(group, target, model_name, now);
            account_limits
                .entry(target.account.id.as_str())
                .and_modify(|cur| {
                    if eff_limit > *cur {
                        *cur = eff_limit;
                    }
                })
                .or_insert(eff_limit);
        }
    }
    let mut seen = std::collections::HashSet::new();
    let (mut hard_stopped, mut stale, mut unknown) = (Vec::new(), Vec::new(), Vec::new());
    for target in view.models.values().flat_map(|m| m.targets.iter()) {
        if !target.account.enabled || !seen.insert(target.account.id.clone()) {
            continue;
        }
        let account_limit = account_limits
            .get(target.account.id.as_str())
            .copied()
            .unwrap_or(group.multiplier_limit);
        let effective = multipliers.effective(&target.account, account_limit, now);
        match effective.status {
            crate::multiplier::Status::Unknown => unknown.push(target.account.name.clone()),
            crate::multiplier::Status::Stale => stale.push(target.account.name.clone()),
            crate::multiplier::Status::Known => {}
        }
        let account = state.runtime.health.account(&target.account.id);
        // 多 Key 之后"账号被硬停"要看最严重的那把 Key：一把 Key 失效不再等于
        // 整个账号不可用（§4.2.1）。
        let pool = state.runtime.credentials.current();
        let keys = pool.keys_of(&target.account.id);
        if keys.is_empty() {
            hard_stopped.push(format!("{}（没有可用的 API Key）", target.account.name));
            continue;
        }
        let mut invalid = 0usize;
        let mut quota = 0usize;
        for key in keys.iter().filter(|key| key.enabled) {
            let key_state = state.runtime.health.key(&crate::credential::credential_id(
                &key.account_id,
                &key.credential_digest,
            ));
            if key_state.key_invalid() {
                invalid += 1;
            } else if key_state.quota_exhausted() {
                quota += 1;
            }
        }
        let enabled = keys.iter().filter(|key| key.enabled).count();
        if invalid == enabled {
            hard_stopped.push(format!(
                "{}（全部 {} 把 Key 失效）",
                target.account.name, enabled
            ));
        } else if invalid > 0 {
            hard_stopped.push(format!(
                "{}（{} 把 Key 失效）",
                target.account.name, invalid
            ));
        } else if quota == enabled {
            hard_stopped.push(format!("{}（全部 Key 额度耗尽）", target.account.name));
        } else if quota > 0 {
            hard_stopped.push(format!(
                "{}（{} 把 Key 额度耗尽）",
                target.account.name, quota
            ));
        } else if account.quota_exhausted() {
            hard_stopped.push(format!("{}（账号总额度耗尽）", target.account.name));
        }
    }
    if !hard_stopped.is_empty() {
        alerts.push(GroupAlertDto {
            level: "danger",
            text: format!("账号被硬停，不会再接新请求：{}", hard_stopped.join("、")),
        });
    }
    if !unknown.is_empty() {
        alerts.push(GroupAlertDto {
            level: "danger",
            text: format!("倍率不可用，已暂停调度：{}", unknown.join("、")),
        });
    }
    if !stale.is_empty() {
        alerts.push(GroupAlertDto {
            level: "warn",
            text: format!(
                "倍率已过期但在宽限期内，仍可用且已降权：{}",
                stale.join("、")
            ),
        });
    }

    // 目标维度：全部分组内目标都不可用时，这个分组的模型列表会照常返回，
    // 但任何请求都会失败——这是最该提前说清楚的一种情况。
    // 逐模型判断是否进入备用接管，避免同组其他模型的正常目标掩盖某模型的备用接管；
    // 管理员主动停用个别账号而其余正常账号活跃时，不制造误报告警。
    let mut total = 0usize;
    let mut total_usable = 0usize;
    let mut enabled_total = 0usize;
    let mut enabled_unusable = 0usize;
    let mut normal_total = 0usize;
    let mut normal_usable = 0usize;
    let mut backup_takeover_models: Vec<String> = Vec::new();
    let pool = state.runtime.credentials.current();
    for (model_name, model) in &view.models {
        let mut model_normal_total = 0usize;
        let mut model_normal_usable = 0usize;
        let mut model_backup_usable = 0usize;
        for target in &model.targets {
            total += 1;
            let enabled = target.account.enabled && target.target.enabled;
            let eff_limit =
                down_view.effective_multiplier_limit_for_target(group, target, model_name, now);
            let effective = multipliers.effective(&target.account, eff_limit, now);
            let multiplier_ok = effective.status.is_usable() && effective.value <= eff_limit;
            let account = state.runtime.health.account(&target.account.id);
            let target_state = state.runtime.health.target(&target.target.id);
            // 冷却与半开算"暂时不可用"，和 /v1/models 的口径一致（§7.3）。
            // 逐把 Key 看一遍：只要还有一把能把请求送出去，这个目标就算可用。
            let health_active = pool
                .keys_of(&target.account.id)
                .iter()
                .filter(|key| key.enabled)
                .any(|key| {
                    let key_state = state.runtime.health.key(&crate::credential::credential_id(
                        &key.account_id,
                        &key.credential_digest,
                    ));
                    matches!(
                        target_state.status(&account, Some(&key_state)),
                        crate::health::TargetStatus::Active
                    )
                });
            let usable = enabled && multiplier_ok && health_active;
            if usable {
                total_usable += 1;
            }
            if enabled {
                enabled_total += 1;
                if !usable {
                    enabled_unusable += 1;
                }
            }
            if target.account.is_backup {
                if usable {
                    model_backup_usable += 1;
                }
            } else {
                normal_total += 1;
                model_normal_total += 1;
                if usable {
                    normal_usable += 1;
                    model_normal_usable += 1;
                }
            }
        }
        if model.model.enabled
            && (model.exposed || !model.aliases.is_empty())
            && model_normal_total > 0
            && model_normal_usable == 0
            && model_backup_usable > 0
        {
            backup_takeover_models.push(model_name.clone());
        }
    }
    backup_takeover_models.sort();
    if total > 0 {
        if total_usable == 0 {
            alerts.push(GroupAlertDto {
                level: "danger",
                text: format!("该分组 {total} 个调度目标当前全部不可用，新请求会直接失败"),
            });
        } else if !backup_takeover_models.is_empty() {
            alerts.push(GroupAlertDto {
                level: "warn",
                text: if normal_usable == 0 {
                    format!(
                        "该分组 {normal_total} 个正常调度目标当前全部不可用，已切换至备用账号接管"
                    )
                } else {
                    format!(
                        "该分组模型 {} 的正常调度目标当前全部不可用，已切换至备用账号接管",
                        backup_takeover_models.join("、")
                    )
                },
            });
        } else if enabled_unusable > 0 {
            alerts.push(GroupAlertDto {
                level: "warn",
                text: if enabled_total == total {
                    format!("{enabled_unusable}/{total} 个调度目标当前不可用")
                } else {
                    format!("{enabled_unusable}/{enabled_total} 个已启用调度目标当前不可用")
                },
            });
        }
    }

    // 一个可列出的模型都没有：客户端拉 /v1/models 会拿到空列表。
    if crate::gateway::models::listable_model_names_by_model(state, view).is_empty() {
        alerts.push(GroupAlertDto {
            level: "warn",
            text: if total == 0 {
                "该分组还没有任何调度目标，/v1/models 会返回空列表".to_string()
            } else {
                "所有逻辑模型均因停用、无可用目标或账号停用而未暴露，/v1/models 会返回空列表"
                    .to_string()
            },
        });
    }
    alerts
}

pub async fn list_groups(
    State(state): State<SharedState>,
    _: Admin,
    Query(page): Query<Pagination>,
) -> AdminResult<Json<Value>> {
    let groups = state
        .store
        .list_groups()
        .await
        .map_err(AdminError::internal)?;
    let dtos: Vec<GroupDto> = groups.iter().map(|g| group_dto(&state, g)).collect();
    Ok(paged(dtos, &page))
}

pub async fn get_group(
    State(state): State<SharedState>,
    _: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<GroupDto>> {
    let group = find_group(&state, &id).await?;
    Ok(Json(group_dto(&state, &group)))
}

/// 创建分组并签发下游 Key。Key 明文只在这一次响应中出现。
pub async fn create_group(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<GroupPayload>,
) -> AdminResult<(StatusCode, Json<Value>)> {
    let name = require_name(&payload.name, "分组名称")?;
    let weights = validate_weights(payload.weights.unwrap_or_default())?;

    let (key, prefix) = crate::security::generate_group_key().map_err(AdminError::internal)?;
    let group = Group {
        id: ids::group(),
        name,
        key_prefix: prefix,
        key_digest_hex: state.key_digest.digest_hex(&key),
        multiplier_limit: payload.multiplier_limit,
        weights,
        // 默认不限：排队是稀缺路径，先卡容量只会让突发流量直接 429（§6.3）。
        queue_capacity: payload
            .queue_capacity
            .unwrap_or(crate::domain::QUEUE_UNLIMITED),
        max_wait_secs: validate_max_wait(payload.max_wait_secs)?,
        allow_managed_background: payload.allow_managed_background.unwrap_or(false),
        allow_degrade: payload.allow_degrade.unwrap_or(true),
        downstream_group_id: payload.downstream_group_id.filter(|&id| id > 0),
        downstream_group_name: payload
            .downstream_group_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        enforce_downstream_price: payload.enforce_downstream_price.unwrap_or(true),
        call_price_limit: parse_call_price_patch(payload.call_price_limit.as_ref())?.flatten(),
        per_call_lowest_price_first: payload.per_call_lowest_price_first.unwrap_or(false),
        created_at: OffsetDateTime::now_utc(),
    };
    let group = state
        .write_config(admin.revision, async |tx| -> AdminResult<Group> {
            let mut group = group;
            if group.enforce_downstream_price {
                let down_view = state.runtime.downstream.view();
                let snap = down_view.snapshot();
                let now_unix = crate::storage::now_unix();
                if snap.enabled
                    && !snap.is_stale(now_unix)
                    && let Some(dg) = snap.match_group(&group)
                {
                    let target_limit =
                        dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
                    if target_limit >= Multiplier::ZERO {
                        group.multiplier_limit = target_limit;
                    }
                }
            }
            tx.insert_group(&group)
                .await
                .map_err(|e| conflict_or_internal(e, "分组名称已存在"))?;
            Ok(group)
        })
        .await?;
    audit(&state, &admin, "create_group", &group.id).await;

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "group": group_dto(&state, &group),
            "key": &*key,
            "notice": "这是唯一一次显示完整 Key，请立即保存",
        })),
    ))
}

pub async fn update_group(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(patch): Json<GroupPatch>,
) -> AdminResult<Json<GroupDto>> {
    let validated_name = match patch.name {
        Some(name) => Some(require_name(&name, "分组名称")?),
        None => None,
    };
    let validated_weights = match patch.weights {
        Some(weights) => Some(validate_weights(weights)?),
        None => None,
    };
    let validated_max_wait = match patch.max_wait_secs {
        Some(max_wait) => Some(validate_max_wait(Some(max_wait))?),
        None => None,
    };
    let validated_call_limit = parse_call_price_patch(patch.call_price_limit.as_ref())?;
    let patched_multiplier_limit = patch.multiplier_limit;
    let patched_allow_managed_background = patch.allow_managed_background;
    let patched_queue_capacity = patch.queue_capacity;
    let patched_allow_degrade = patch.allow_degrade;
    let patched_down_id = patch.downstream_group_id;
    let patched_down_name = patch.downstream_group_name;
    let patched_enforce = patch.enforce_downstream_price;
    let patched_lowest_first = patch.per_call_lowest_price_first;

    let group = state
        .write_config(admin.revision, async |tx| -> AdminResult<Group> {
            let mut group = tx
                .list_groups()
                .await
                .map_err(AdminError::internal)?
                .into_iter()
                .find(|g| g.id == id)
                .ok_or_else(|| AdminError::not_found("分组不存在"))?;
            let prev_name = group.name.clone();
            let prev_down_id = group.downstream_group_id;
            let prev_down_name = group.downstream_group_name.clone();
            let prev_enforce = group.enforce_downstream_price;
            if let Some(name) = validated_name.clone() {
                group.name = name;
            }
            if let Some(limit) = patched_multiplier_limit {
                group.multiplier_limit = limit;
            }
            if let Some(weights) = validated_weights {
                group.weights = weights;
            }
            if let Some(max_wait) = validated_max_wait {
                group.max_wait_secs = max_wait;
            }
            if let Some(allow) = patched_allow_managed_background {
                group.allow_managed_background = allow;
            }
            if let Some(capacity) = patched_queue_capacity {
                group.queue_capacity = capacity;
            }
            if let Some(allow) = patched_allow_degrade {
                group.allow_degrade = allow;
            }
            if let Some(down_id) = patched_down_id {
                group.downstream_group_id = (down_id > 0).then_some(down_id);
            }
            if let Some(down_name) = patched_down_name.as_deref() {
                let trimmed = down_name.trim().to_string();
                group.downstream_group_name = (!trimmed.is_empty()).then_some(trimmed);
            }
            if let Some(enforce) = patched_enforce {
                group.enforce_downstream_price = enforce;
            }
            if let Some(call_limit) = validated_call_limit {
                group.call_price_limit = call_limit;
            }
            if let Some(lowest_first) = patched_lowest_first {
                group.per_call_lowest_price_first = lowest_first;
            }
            let rebind_downstream = group.name != prev_name
                || group.downstream_group_id != prev_down_id
                || group.downstream_group_name != prev_down_name
                || (!prev_enforce && group.enforce_downstream_price)
                || patched_multiplier_limit.is_some();
            if group.enforce_downstream_price && rebind_downstream {
                let down_view = state.runtime.downstream.view();
                let snap = down_view.snapshot();
                let now_unix = crate::storage::now_unix();
                if snap.enabled
                    && !snap.is_stale(now_unix)
                    && let Some(dg) = snap.match_group(&group)
                {
                    let target_limit =
                        dg.effective_rate_multiplier(now_unix, snap.peak_tz_offset_secs);
                    if target_limit >= Multiplier::ZERO {
                        group.multiplier_limit = target_limit;
                    }
                }
            }
            tx.update_group(&group)
                .await
                .map_err(|e| conflict_or_internal(e, "分组名称已存在"))?;
            Ok(group)
        })
        .await?;
    audit(&state, &admin, "update_group", &group.id).await;
    Ok(Json(group_dto(&state, &group)))
}

pub async fn delete_group(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<StatusCode> {
    // 账号经外键 SET NULL 回到未分配（§4.2.3）；逻辑模型与目标随分组级联删除。
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            if tx.delete_group(&id).await.map_err(AdminError::internal)? {
                Ok(())
            } else {
                Err(AdminError::not_found("分组不存在"))
            }
        })
        .await?;
    audit(&state, &admin, "delete_group", &id).await;
    Ok(StatusCode::NO_CONTENT)
}

/// 重新生成下游 Key。旧 Key 在配置切换的那一刻立即失效。
pub async fn regenerate_key(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let mut group = find_group(&state, &id).await?;
    let (key, prefix) = crate::security::generate_group_key().map_err(AdminError::internal)?;
    group.key_prefix = prefix;
    group.key_digest_hex = state.key_digest.digest_hex(&key);

    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            tx.update_group(&group).await.map_err(AdminError::internal)
        })
        .await?;
    audit(&state, &admin, "regenerate_group_key", &group.id).await;

    Ok(Json(json!({
        "group": group_dto(&state, &group),
        "key": &*key,
        "notice": "旧 Key 已立即失效",
    })))
}

// ------------------------------------------------------------------ 账号

/// 请求体里的一把 Key（§4.2.1）。
///
/// 三件事必须分清：
///
/// * 带 `id` 且 `api_key` 为空 → 复用已保存的密文（界面不回吐明文，所以
///   "没改这一把"在传参上就是"有 id、没明文"）。
/// * 带 `id` 且有 `api_key` → 轮换这一把的凭据。
/// * 没有 `id` → 新增一把。
///
/// 列表里**没出现**的 `id` 会被删除：Key 池是"一组凭据"，整体替换才能让
/// 界面与服务端的认知不漂移。
#[derive(Deserialize)]
pub struct AccountKeyInput {
    pub id: Option<String>,
    /// 留空表示"保持已保存的那把不变"；新 Key 必须填。
    pub api_key: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    pub limits: Option<Limits>,
    pub enabled: Option<bool>,
}

#[derive(Deserialize)]
pub struct AccountPayload {
    /// 所属分组。显式传 `null` / 空串表示"未分配"（§4.2.3）；字段缺省时，
    /// 只有一个分组就放进去，否则未分配。
    #[serde(default, deserialize_with = "double_option")]
    pub group_id: Option<Option<String>>,
    pub name: String,
    pub base_url: String,
    pub management_url: Option<String>,
    /// Key 池。为空数组表示"这个账号暂时没有凭据"，是合法状态（§4.2.1）。
    #[serde(default)]
    pub keys: Vec<AccountKeyInput>,
    pub preferred_protocol: Protocol,
    pub adaptive_protocol: Option<bool>,
    /// 账号级媒体端点能力声明；缺省或 `null` 表示沿用传统协议族推测规则。
    #[serde(default)]
    pub media_capabilities: Option<MediaCapabilities>,
    pub default_priority: Option<i32>,
    pub calibration: Option<Multiplier>,
    pub multiplier_mode: Option<MultiplierMode>,
    pub manual_multiplier: Option<Multiplier>,
    /// New API 探针的访问令牌，与推理用的 API Key 是两把不同的凭据（§11.2）。
    pub new_api_token: Option<String>,
    pub new_api_user_id: Option<String>,
    pub new_api_group: Option<String>,
    #[serde(default)]
    pub limits: Limits,
    pub allow_private_network: Option<bool>,
    pub enabled: Option<bool>,
    /// 分组备用账号标记：默认 false（正常账号）。
    pub is_backup: Option<bool>,
    /// 模型自动同步：全量托管上游模型，忽略选择集（§16.2）。
    pub auto_sync: Option<bool>,
    /// 账号级"隐藏原始模型"：打开后只暴露设置了"下游模型名"的模型。
    pub hide_original: Option<bool>,
}

#[derive(Deserialize)]
pub struct AccountPatch {
    /// 改所属分组（§4.2.2）。缺省表示"不搬家"；只有与当前分组不同才触发
    /// 迁移。显式传 `null`（或空串）表示**取消分配**（§4.2.3）：账号留在
    /// 列表里，但名下的调度目标会全部撤下。
    #[serde(default, deserialize_with = "double_option")]
    pub group_id: Option<Option<String>>,
    pub name: Option<String>,
    pub base_url: Option<String>,
    #[serde(default, deserialize_with = "double_option")]
    pub management_url: Option<Option<String>>,
    /// Key 池整体替换（§4.2.1）。缺省表示"不动 Key 池"。
    pub keys: Option<Vec<AccountKeyInput>>,
    pub preferred_protocol: Option<Protocol>,
    pub adaptive_protocol: Option<bool>,
    /// 账号级媒体端点能力覆盖：缺省表示不改；`null` 表示清空回归传统推测；数组表示显式声明。
    #[serde(default, deserialize_with = "double_option")]
    pub media_capabilities: Option<Option<MediaCapabilities>>,
    pub default_priority: Option<i32>,
    pub calibration: Option<Multiplier>,
    pub multiplier_mode: Option<MultiplierMode>,
    pub manual_multiplier: Option<Multiplier>,
    pub new_api_token: Option<String>,
    pub new_api_user_id: Option<String>,
    pub new_api_group: Option<String>,
    pub limits: Option<Limits>,
    pub allow_private_network: Option<bool>,
    pub enabled: Option<bool>,
    pub is_backup: Option<bool>,
    pub auto_sync: Option<bool>,
    pub hide_original: Option<bool>,
    /// 是否将本次配置修改同步到其他已分配分组的同名账号。
    ///
    /// 同步范围：名称（若本次改名）、URL、Key 池、协议、倍率/校准/New API 配置、
    /// 限额、自动同步与隐藏原始模型开关；各分组的所属分组、启停状态、备用角色与默认优先级保持独立。
    #[serde(default)]
    pub sync_same_name: bool,
    /// 可选：前端预览同步范围时看到的源账号原名。传入后会在写事务内校验其未变化。
    #[serde(default)]
    pub sync_expected_name: Option<String>,
    /// 可选：前端预览同步范围时看到的源账号原分组 ID。传入后会在写事务内校验其未变化。
    #[serde(default)]
    pub sync_expected_group_id: Option<String>,
    /// 可选：前端预览同步范围时确认的目标同名账号列表（含各自原分组 ID）。
    /// 传入后会在写事务内校验目标 ID 与各自所属分组完全一致。
    #[serde(default)]
    pub sync_expected_peers: Option<Vec<ExpectedSyncPeer>>,
}

#[derive(Deserialize)]
pub struct ExpectedSyncPeer {
    pub id: String,
    pub group_id: String,
}

#[derive(Serialize)]
pub struct SyncedAccountDto {
    pub id: String,
    pub group_id: String,
    pub group_name: String,
    pub name: String,
}

#[derive(Serialize)]
pub struct AccountDto {
    pub id: String,
    /// 所属分组；`null` 表示未分配（§4.2.3），界面把它显示成「未分配」。
    pub group_id: Option<String>,
    pub name: String,
    pub base_url: String,
    pub management_url: Option<String>,
    pub preferred_protocol: Protocol,
    pub adaptive_protocol: bool,
    /// 账号级媒体端点能力声明（`null` 表示沿用传统协议族推测规则）。
    pub media_capabilities: Option<MediaCapabilities>,
    pub default_priority: i32,
    pub calibration: Multiplier,
    pub multiplier_mode: MultiplierMode,
    pub manual_multiplier: Multiplier,
    /// 此刻真正生效的有效倍率，已含动态刷新结果与校准系数。
    pub effective_multiplier: Multiplier,
    /// `known` / `multiplier_stale` / `multiplier_unknown`（§12.2）。
    pub multiplier_status: &'static str,
    /// 倍率已过期多少秒，供"倍率已过期 N 分钟"提示。
    pub multiplier_stale_for: Option<i64>,
    pub multiplier_error: Option<String>,
    pub new_api_user_id: Option<String>,
    pub new_api_group: Option<String>,
    /// New API 自动倍率的提示：说明这个倍率取自哪一档、可信度如何（§11.2）。
    pub multiplier_note: Option<&'static str>,
    /// 这次倍率取自哪个分组。Sub2API 是 Key 级计费，恒为 `null`。
    pub multiplier_group: Option<String>,
    /// 分组是怎么定下来的：`configured` / `token` / `user` / `highest_fallback`。
    pub multiplier_group_source: Option<&'static str>,
    /// 是否已保存 New API 访问令牌。绝不回吐令牌本身。
    pub has_new_api_token: bool,
    /// 账号自己没填凭据、但该 Base URL 有站点级凭据（§6.4）。
    pub uses_site_credentials: bool,
    pub limits: Limits,
    pub allow_private_network: bool,
    pub enabled: bool,
    /// 是否为分组备用账号：日常不参与调度，仅当同分组正常账号全部不可用时接管。
    pub is_backup: bool,
    /// 模型自动同步状态。打开时后台任务全量托管（§16.2）。
    pub auto_sync: bool,
    /// 账号级"隐藏原始模型"开关（§16.4 修订）。
    pub hide_original: bool,
    /// 上一次模型同步完成的时间。
    pub model_synced_at: Option<i64>,
    /// 该账号当前启用中的调度目标里，带有按次单价的模型数量。
    pub call_price_models: usize,
    /// 账号级健康摘要（§6.9）。账号列表行内徽标直接用它，不必点进目标页。
    pub health: AccountHealthDto,
    /// 账号级综合问题摘要（盈利倒挂/漏定价/缺成本价/低余额/倍率/健康）。
    pub issues: crate::profit_audit::AccountIssuesDto,
    /// Key 池的元数据（§4.2.1）。**不含明文**，只有标签、限额与摘要前缀。
    pub keys: Vec<AccountKeyDto>,
    /// 本次保存一并同步更新的其他分组同名账号；未触发同步时不输出。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub synced_accounts: Vec<SyncedAccountDto>,
}

/// 一把 Key 的元数据。
///
/// **默认不含明文**：`masked` 是给界面直接展示的脱敏值（首尾可见、中间打星），
/// 管理员点「显示」时才走单独的 reveal 接口取真值（§23.2，2026-11-14 修订）。
/// 这样列表接口即便被日志、缓存、截图带走，带走的也只是掩码。
#[derive(Serialize)]
pub struct AccountKeyDto {
    pub id: String,
    pub label: String,
    pub enabled: bool,
    pub limits: Limits,
    /// 凭据摘要前 8 位，用于在同一账号的多把 Key 之间对号。
    pub digest_prefix: String,
    /// 脱敏后的凭据：首尾各留几位，中间固定打星。**不可提交回后端**。
    pub masked: String,
    /// 与 [`AccountHealthDto::keys`] 里同 id 的那条对应。
    pub health: AccountKeyHealthDto,
}

/// 账号级健康摘要（§6.9）。
///
/// 账号总并发与总限额是**整个账号**范围的，凭据的失效与额度是**逐把 Key** 的
/// （§4.2.1）。所以摘要分两层：账号级回答"这个号整体还能不能接"，keys 数组
/// 回答"具体哪几把 Key 有问题"。列表徽标用前者，账号抽屉里的 Key 行用后者。
#[derive(Serialize)]
pub struct AccountHealthDto {
    /// 最严重的那个状态：\`active\` / \`cooldown\` / \`half_open\` /
    /// \`quota_exhausted\` / \`key_invalid\` / \`disabled\`。
    pub status: &'static str,
    /// 有暂停原因时的可读说明。
    pub reason: Option<String>,
    /// 该账号下的目标状态计数。
    pub targets: std::collections::BTreeMap<&'static str, usize>,
    /// 目标总数，方便前端显示"3/5 可用"。
    pub target_total: usize,
    /// 逐把 Key 的状态（§4.2.1）。
    pub keys: Vec<AccountKeyHealthDto>,
    /// Key 总数与其中启用的数量，方便列表显示"3 把 / 1 把异常"。
    pub key_total: usize,
    pub key_enabled: usize,
}

/// 一把 Key 的健康摘要。**不含任何凭据材料**，只有摘要前缀用于对号。
#[derive(Serialize, Clone)]
pub struct AccountKeyHealthDto {
    pub id: String,
    pub label: String,
    pub enabled: bool,
    /// 凭据摘要前 8 位。够在同一账号的多把 Key 之间对上号，不足以反推凭据。
    pub digest_prefix: String,
    pub limits: Limits,
    /// active / quota_exhausted / key_invalid / half_open。
    pub status: &'static str,
    /// 熔断冷却剩余秒数。
    pub cooldown_secs: Option<u64>,
    /// 当前在途请求数。
    pub inflight: u32,
    /// 是否曾被判定"上游说凭据不对"且还没被一次成功推翻（§12.3）。
    ///
    /// 与 `status` 分开：硬停有自证窗口，窗口到期后 `status` 会回到
    /// `active`，但标记还在——面板据此说明"这个故障是什么时候出现的、还能
    /// 手动清掉"，而不是让它凭空消失。
    pub auth_proves_invalid: bool,
}

/// 把界面提交的 Key 列表解析成可落库的形状（§4.2.1）。
///
/// 没带明文的条目复用已保存的密文与摘要——界面从不回吐明文，所以"有 id、
/// 没明文"就是"这一把没动"。带了明文就重新密封：每次都取新 nonce，两条记录
/// 绝不共享密文（§20.4）。
fn resolve_keys(
    state: &SharedState,
    inputs: &[AccountKeyInput],
    current: &[crate::storage::store::AccountKeyRow],
) -> AdminResult<Vec<crate::storage::store::AccountKeyWrite>> {
    let mut out = Vec::with_capacity(inputs.len());
    for input in inputs {
        let label = input
            .label
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        if label.chars().count() > 64 {
            return Err(AdminError::bad_request("Key 标签不能超过 64 个字符"));
        }
        let limits = input
            .limits
            .map(validate_limits)
            .transpose()?
            .unwrap_or_default();
        let plaintext = input
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty());

        let (id, sealed_key, credential_digest) = match (plaintext, input.id.as_deref()) {
            (Some(key), id) => (
                id.map(str::to_string)
                    .unwrap_or_else(crate::storage::store::ids::account_key),
                seal(state, key)?,
                crate::security::credential_digest(key),
            ),
            (None, Some(id)) => {
                let existing = current.iter().find(|row| row.id == id).ok_or_else(|| {
                    AdminError::bad_request("要保留的 Key 已经不在这个账号上了，请刷新后重试")
                })?;
                (
                    id.to_string(),
                    existing.sealed_key.clone(),
                    // 摘要按明文现算（见 `CredentialPool::load`），这里留空即可：
                    // 落库的那一列只是给人看的副本。
                    String::new(),
                )
            }
            (None, None) => {
                return Err(AdminError::bad_request("新增的 Key 必须填写 API Key"));
            }
        };
        out.push(crate::storage::store::AccountKeyWrite {
            id,
            label,
            sealed_key,
            credential_digest,
            limits,
            enabled: input.enabled.unwrap_or(true),
        });
    }
    Ok(out)
}

/// `list_accounts` 批量构造 DTO 的共享上下文：一次查库、一次建索引，
/// 将原本的 2N+1 SQL 与 O(Accounts × Targets) 嵌套扫描降至 3 条 SQL 与 O(A + T)。
struct AccountListContext<'a> {
    config: &'a crate::config::RuntimeConfig,
    multipliers: crate::multiplier::View,
    credentials: std::sync::Arc<crate::credential::CredentialPool>,
    now: i64,
    site_urls: std::collections::HashSet<String>,
    targets_by_account: HashMap<&'a str, Vec<(&'a str, &'a crate::config::TargetView)>>,
    issue_counts: HashMap<String, (usize, usize, usize, bool)>,
}

impl<'a> AccountListContext<'a> {
    fn build(
        state: &SharedState,
        config: &'a crate::config::RuntimeConfig,
        accounts: &[Account],
        downstream_cfg: &crate::downstream::Config,
        site_urls: std::collections::HashSet<String>,
    ) -> Self {
        let mut targets_by_account: HashMap<
            &'a str,
            Vec<(&'a str, &'a crate::config::TargetView)>,
        > = HashMap::new();
        for group in &config.groups {
            for model in group.models.values() {
                for target in &model.targets {
                    targets_by_account
                        .entry(target.account.id.as_str())
                        .or_default()
                        .push((model.model.name.as_str(), target));
                }
            }
        }
        let multipliers = state.runtime.multipliers.view();
        let now = crate::storage::now_unix();
        let down_view = state.runtime.downstream.view();
        let down_snap = down_view.snapshot();
        let balances = state.runtime.balances.view();
        let report = crate::profit_audit::evaluate_with_balances(
            config,
            accounts,
            &multipliers,
            downstream_cfg,
            down_snap,
            crate::profit_audit::DEFAULT_THIN_MARGIN_PCT,
            &balances,
            crate::balance::DEFAULT_BALANCE_THRESHOLD_USD,
            now,
        );
        let mut issue_counts = crate::profit_audit::collect_account_issue_counts(&report);
        // 盈利体检仅覆盖已分组账号；这里为已启用但未分配分组的账号补齐缓存中的低余额标记，
        // 避免它们在「仅看异常」筛选下漏掉余额告警。
        let cny_per_usd = if down_snap.groups.is_empty() {
            downstream_cfg.cny_per_usd
        } else {
            down_snap.cny_per_usd
        }
        .to_f64();
        for account in accounts {
            if !account.enabled || account.group_id.is_some() {
                continue;
            }
            if balances
                .build_snapshot(
                    account,
                    "",
                    crate::balance::DEFAULT_BALANCE_THRESHOLD_USD,
                    cny_per_usd,
                )
                .is_low
            {
                issue_counts.entry(account.id.clone()).or_default().3 = true;
            }
        }
        Self {
            config,
            multipliers,
            credentials: std::sync::Arc::clone(&state.runtime.credentials.current()),
            now,
            site_urls,
            targets_by_account,
            issue_counts,
        }
    }
}

async fn account_dto(state: &SharedState, account: &Account, has_token: bool) -> AccountDto {
    let config = state.config.current();
    let (uses_site, downstream_cfg) = tokio::join!(
        async {
            account.multiplier_mode == MultiplierMode::NewApi
                && !has_token
                && state
                    .store
                    .new_api_site(account.management_url())
                    .await
                    .ok()
                    .flatten()
                    .is_some()
        },
        async {
            match crate::downstream::load_config(&state.store, &state.cipher).await {
                Ok((cfg, _)) => cfg,
                Err(err) => {
                    let safe = crate::security::redact::text(&format!("{err:#}"));
                    tracing::warn!(account_id = %account.id, error = %safe, "读取下游定价配置失败，账号异常标记可能不完整");
                    crate::downstream::Config::default()
                }
            }
        }
    );
    let mut site_urls = std::collections::HashSet::new();
    if uses_site {
        site_urls.insert(
            account
                .management_url()
                .trim_end_matches('/')
                .to_ascii_lowercase(),
        );
    }
    let ctx = AccountListContext::build(
        state,
        &config,
        std::slice::from_ref(account),
        &downstream_cfg,
        site_urls,
    );
    account_dto_in_context(state, &ctx, account, has_token)
}

fn account_dto_in_context(
    state: &SharedState,
    ctx: &AccountListContext<'_>,
    account: &Account,
    has_token: bool,
) -> AccountDto {
    // 未分配账号没有分组，也就没有分组倍率上限。这里退回 1 只影响展示：它
    // 不参与任何调度决策，真被分配的那一刻分组上限会立刻接管（§4.2.3）。
    let limit = account
        .group_id
        .as_deref()
        .and_then(|id| ctx.config.group_by_id(id))
        .map(|group| group.group.multiplier_limit)
        .unwrap_or(Multiplier::ONE);
    let effective = ctx.multipliers.effective(account, limit, ctx.now);
    let entry = ctx.multipliers.get(&account.id);
    let last_error = entry.and_then(|entry| entry.last_error.clone());

    let multiplier_group = entry.and_then(|entry| entry.group.clone());
    let multiplier_group_source = entry
        .and_then(|entry| entry.group_source)
        .map(crate::multiplier::probe::GroupSource::as_str);
    let multiplier_note = match (account.multiplier_mode, multiplier_group_source) {
        (MultiplierMode::NewApi, Some("highest_fallback")) => Some(
            "未能确认这把 Key 的分组归属，暂按可用分组的最高倍率保守估算（将在后续自动刷新时重试识别）",
        ),
        (MultiplierMode::NewApi, Some("token")) => Some("倍率取自这把 Key 在 New API 上绑定的分组"),
        (MultiplierMode::NewApi, Some("user")) => {
            Some("这把 Key 未绑定分组，倍率取自已配置的默认分组")
        }
        _ => None,
    };
    let normalized_url = account
        .management_url()
        .trim_end_matches('/')
        .to_ascii_lowercase();
    let uses_site_credentials = account.multiplier_mode == MultiplierMode::NewApi
        && !has_token
        && ctx.site_urls.contains(&normalized_url);

    // Key 池的元数据与逐把健康状态一次算好，直接复用给 `account_health`，不再重算第二遍。
    let raw_keys = ctx.credentials.keys_of(&account.id);
    let mut keys = Vec::with_capacity(raw_keys.len());
    let mut key_healths = Vec::with_capacity(raw_keys.len());
    let mut best_key: Option<(u8, std::sync::Arc<crate::health::KeyState>)> = None;

    for key in raw_keys {
        let key_state = state.runtime.health.key(&crate::credential::credential_id(
            &key.account_id,
            &key.credential_digest,
        ));
        let health_dto = account_key_health_from_state(key, &key_state);
        if key.enabled {
            let r = rank(health_dto.status);
            if best_key.as_ref().is_none_or(|(best_r, _)| r < *best_r) {
                best_key = Some((r, key_state));
            }
        }
        keys.push(AccountKeyDto {
            id: key.id.clone(),
            label: key.label.clone(),
            enabled: key.enabled,
            limits: key.limits,
            digest_prefix: key.credential_digest.chars().take(8).collect(),
            masked: crate::security::redact::mask(&key.secret),
            health: health_dto.clone(),
        });
        key_healths.push(health_dto);
    }

    let account_targets = ctx
        .targets_by_account
        .get(account.id.as_str())
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let call_price_models = account_targets
        .iter()
        .filter(|(_, target)| target.target.enabled && target.base_call_price().is_some())
        .count();
    let health = account_health_from_parts(
        state,
        account,
        account_targets,
        key_healths,
        best_key.map(|(_, s)| s),
    );
    let (loss_count, unpriced_count, missing_cost_count, low_balance) = ctx
        .issue_counts
        .get(&account.id)
        .copied()
        .unwrap_or_default();
    let issues = crate::profit_audit::summarize_account_issues(
        account.enabled,
        health.status,
        effective.status.as_str(),
        loss_count,
        unpriced_count,
        missing_cost_count,
        low_balance,
    );

    AccountDto {
        id: account.id.clone(),
        group_id: account.group_id.clone(),
        name: account.name.clone(),
        base_url: account.base_url.clone(),
        management_url: account.management_url.clone(),
        preferred_protocol: account.preferred_protocol,
        adaptive_protocol: account.adaptive_protocol,
        media_capabilities: account.media_capabilities.clone(),
        default_priority: account.default_priority,
        calibration: account.calibration,
        multiplier_mode: account.multiplier_mode,
        manual_multiplier: account.manual_multiplier,
        effective_multiplier: effective.value,
        multiplier_status: effective.status.as_str(),
        multiplier_stale_for: effective.stale_for,
        multiplier_error: last_error,
        new_api_user_id: account.new_api_user_id.clone(),
        new_api_group: None,
        multiplier_note,
        multiplier_group,
        multiplier_group_source,
        has_new_api_token: has_token,
        uses_site_credentials,
        limits: account.limits,
        allow_private_network: account.allow_private_network,
        enabled: account.enabled,
        is_backup: account.is_backup,
        auto_sync: account.auto_sync,
        hide_original: account.hide_original,
        model_synced_at: account.model_synced_at,
        call_price_models,
        health,
        issues,
        keys,
        synced_accounts: Vec::new(),
    }
}

/// 汇总一个账号及其目标的健康状态（§6.9）。
///
/// 严重程度排序：Key 失效 > 额度耗尽 > 停用 > 冷却 > 半开 > 正常。
/// 取最严重的那个当账号状态——列表徽标要回答的是"这个号现在能不能用"。
fn account_health_from_parts(
    state: &SharedState,
    account: &Account,
    account_targets: &[(&str, &crate::config::TargetView)],
    keys: Vec<AccountKeyHealthDto>,
    best_key: Option<std::sync::Arc<crate::health::KeyState>>,
) -> AccountHealthDto {
    let mut targets = std::collections::BTreeMap::new();
    let total = account_targets.len();
    let mut worst: Option<&'static str> = None;
    let mut reason: Option<String> = None;
    let health = state.runtime.health.account(&account.id);

    let key_enabled = keys.iter().filter(|key| key.enabled).count();
    let key_total = keys.len();
    let worst_key = keys
        .iter()
        .filter(|key| key.enabled)
        .max_by_key(|key| rank(key.status))
        .map(|key| key.status);

    for (model_name, target) in account_targets {
        let target_state = state.runtime.health.target(&target.target.id);
        let status = target_state.status(&health, best_key.as_deref()).as_str();
        *targets.entry(status).or_insert(0usize) += 1;
        // 只记第一个最严重的原因，避免列出十几条同样的话。
        if rank(status) > worst.map(rank).unwrap_or(0) {
            worst = Some(status);
            reason = Some(format!("{model_name} / {}", target.target.upstream_model));
        }
    }

    let status = if !account.enabled {
        "disabled"
    } else if key_enabled == 0 {
        "no_key"
    } else if worst_key == Some("key_invalid") {
        "key_invalid"
    } else if worst_key == Some("quota_exhausted") {
        "quota_exhausted"
    } else {
        worst.unwrap_or("active")
    };
    let reason = match status {
        "disabled" => Some("管理员已停用该账号".to_string()),
        "no_key" => Some("该账号没有启用的 API Key，任何请求都会被拒绝".to_string()),
        "key_invalid" => Some(format!(
            "有 {} 把 Key 被上游连续两次判定失效；点那一行的「清除失效标记」或跑一次测试连接即可放行，不处理也会在约 10 分钟后自动放行一次自证",
            keys.iter()
                .filter(|key| key.enabled && key.status == "key_invalid")
                .count()
        )),
        "quota_exhausted" => Some(format!(
            "有 {} 把 Key 额度耗尽，等待上游恢复时间",
            keys.iter()
                .filter(|key| key.enabled && key.status == "quota_exhausted")
                .count()
        )),
        "active" if account.group_id.is_none() => {
            Some("该账号还没有分配到分组，因此不参与任何调度".to_string())
        }
        "active" if total == 0 => Some("该账号还没有任何调度目标".to_string()),
        _ if total > 0 && status != "active" => reason,
        _ => None,
    };

    AccountHealthDto {
        status,
        reason,
        targets,
        target_total: total,
        keys,
        key_total,
        key_enabled,
    }
}

/// 单把 Key 的健康摘要（复用已取出的 `KeyState`，避免重复查健康注册表）。
fn account_key_health_from_state(
    key: &crate::credential::Credential,
    health: &crate::health::KeyState,
) -> AccountKeyHealthDto {
    let now = tokio::time::Instant::now();
    AccountKeyHealthDto {
        id: key.id.clone(),
        label: key.label.clone(),
        enabled: key.enabled,
        digest_prefix: key.credential_digest.chars().take(8).collect(),
        limits: key.limits,
        status: health.status().as_str(),
        cooldown_secs: health.cooldown_remaining(now).map(|wait| wait.as_secs()),
        inflight: health.inflight(),
        auth_proves_invalid: health.auth_proves_invalid(),
    }
}

/// 一个调度目标此刻对外的**唯一**状态名（§12.2）。
///
/// 概览的目标计数、逻辑模型页的状态列、账号健康摘要都从这里取值，三处口径
/// 因此不会漂移。判断顺序就是严重程度：先看配置（停用/模型消失），再看倍率
/// （硬停优先于降权），最后才是健康状态。
///
/// 关于 §12.2 里的 \`degraded\`：它描述的是"能用但层内评分降低"，而不是一个可以
/// 独立展示的状态——真正的降权原因（倍率过期、冷启动）各自有更具体的位置。
/// 把它做成状态只会和 \`multiplier_stale\` 重复报同一件事，所以这里不设该状态，
/// 由计划文本说明（§12.2 的脚注）。
/// \`missing_model\` 不作为独立状态：上游模型消失时同步路径会把目标置为
/// \`enabled = false\`（§16.5），所以它已经落在 \`disabled\` 里。要把它单列就得给
/// 目标加一个持久化字段，而"这个模型还在不在上游列表里"本来就该由同步逻辑
/// 表达，不该在展示层重新推断一遍。
pub fn effective_target_status(
    state: &SharedState,
    group: &Group,
    logical_model_name: &str,
    target: &crate::config::TargetView,
) -> &'static str {
    effective_target_status_for_model(state, group, None, logical_model_name, target)
}

pub fn effective_target_status_for_model(
    state: &SharedState,
    group: &Group,
    logical_model: Option<&crate::domain::LogicalModel>,
    logical_model_name: &str,
    target: &crate::config::TargetView,
) -> &'static str {
    if !target.account.enabled {
        return "disabled";
    }
    // 目标停用只有一个来源：调和发现上游不再提供这个模型（§16.5）。
    // 管理员"停用"一个模型是把目标撤下，不会留下停用的目标。
    if !target.target.enabled {
        return "missing_model";
    }
    let now = crate::storage::now_unix();
    let down_view = state.runtime.downstream.view();
    let multiplier_limit =
        down_view.effective_multiplier_limit_for_target(group, target, logical_model_name, now);
    let effective =
        state
            .runtime
            .multipliers
            .view()
            .effective(&target.account, multiplier_limit, now);
    if effective.status == crate::multiplier::Status::Unknown {
        return "multiplier_unknown";
    }
    let matched_down_model = down_view.has_matched_model(group, target, logical_model_name);
    if matched_down_model
        && let Some(decision) = down_view.evaluate_target_detailed(
            group,
            target,
            logical_model_name,
            effective.value,
            None,
            now,
        )
    {
        return match decision.kind {
            crate::downstream::BlockKind::MissingPrice => "downstream_missing_price",
            _ => "downstream_price_exceeded",
        };
    }
    if effective.value > multiplier_limit {
        return "multiplier_exceeded";
    }
    if let Some(model) = logical_model
        && crate::routing::check_call_price_limit(group, model, target, effective.value, None)
            .is_some()
    {
        return "call_price_exceeded";
    }
    if !matched_down_model
        && let Some(decision) = down_view.evaluate_target_detailed(
            group,
            target,
            logical_model_name,
            effective.value,
            None,
            now,
        )
    {
        return match decision.kind {
            crate::downstream::BlockKind::MissingPrice => "downstream_missing_price",
            _ => "downstream_price_exceeded",
        };
    }
    let account = state.runtime.health.account(&target.account.id);
    let health = state.runtime.health.target(&target.target.id);
    // 取账号内状态最好的那把 Key：只要还有一把能把请求送出去，这个目标就算
    // 可用，不能被某一把坏 Key 拖成不可用（§4.2.1）。
    let key = best_key_state(state, &target.account.id);
    match health.status(&account, key.as_deref()) {
        crate::health::TargetStatus::KeyInvalid => "key_invalid",
        crate::health::TargetStatus::NoKey => "no_key",
        crate::health::TargetStatus::QuotaExhausted => "quota_exhausted",
        crate::health::TargetStatus::Cooldown => "cooldown",
        crate::health::TargetStatus::HalfOpen => "half_open",
        // 健康上没毛病，但倍率在宽限期内：能用，层内已降权（§11.4）。
        crate::health::TargetStatus::Active
            if effective.status == crate::multiplier::Status::Stale =>
        {
            "multiplier_stale"
        }
        crate::health::TargetStatus::Active => "active",
    }
}

/// 账号内状态最好的那把 Key 的健康状态（§4.2.1）。
///
/// 没有启用的 Key 时返回 `None`：调用方按 `no_key` 处理，而不是把账号的
/// 目标状态误报成"正常"。
fn best_key_state(
    state: &SharedState,
    account_id: &str,
) -> Option<std::sync::Arc<crate::health::KeyState>> {
    let pool = state.runtime.credentials.current();
    let keys = pool.keys_of(account_id);
    keys.iter()
        .filter(|key| key.enabled)
        .map(|key| {
            let health = state.runtime.health.key(&crate::credential::credential_id(
                &key.account_id,
                &key.credential_digest,
            ));
            (rank(health.status().as_str()), health)
        })
        .min_by_key(|(r, _)| *r)
        .map(|(_, health)| health)
}

/// 状态严重程度，用于从目标状态里挑出最严重的那个。
fn rank(status: &str) -> u8 {
    match status {
        "no_key" => 7,
        "key_invalid" => 6,
        "quota_exhausted" => 5,
        "cooldown" => 3,
        "half_open" => 2,
        _ => 1,
    }
}

pub async fn list_accounts(
    State(state): State<SharedState>,
    _: Admin,
    Query(page): Query<Pagination>,
) -> AdminResult<Json<Value>> {
    let (accounts, token_accounts, sites, downstream_res) = tokio::join!(
        state.store.list_accounts(),
        state.store.accounts_with_new_api_token(),
        state.store.list_new_api_sites(),
        crate::downstream::load_config(&state.store, &state.cipher),
    );
    let accounts = accounts.map_err(AdminError::internal)?;
    let token_accounts = token_accounts.map_err(AdminError::internal)?;
    let sites = sites.map_err(AdminError::internal)?;
    let downstream_cfg = downstream_res.map_err(AdminError::internal)?.0;
    let site_urls: std::collections::HashSet<String> = sites
        .into_iter()
        .map(|(url, _)| url.trim_end_matches('/').to_string())
        .collect();
    let config = state.config.current();
    let ctx = AccountListContext::build(&state, &config, &accounts, &downstream_cfg, site_urls);
    let dtos: Vec<AccountDto> = accounts
        .iter()
        .map(|account| {
            let has_token = token_accounts.contains(&account.id);
            account_dto_in_context(&state, &ctx, account, has_token)
        })
        .collect();
    Ok(paged(dtos, &page))
}

pub async fn get_account(
    State(state): State<SharedState>,
    _: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<AccountDto>> {
    let account = find_account(&state, &id).await?;
    let has_token = state
        .store
        .account_sealed_new_api_token(&id)
        .await
        .map_err(AdminError::internal)?
        .is_some();
    Ok(Json(account_dto(&state, &account, has_token).await))
}

pub async fn create_account(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<AccountPayload>,
) -> AdminResult<(StatusCode, Json<AccountDto>)> {
    // 分组是可选的：留空就是"未分配"，账号先建好、以后再分配进分组（§4.2.3）。
    let group_id = match payload.group_id {
        Some(requested) => trimmed(requested),
        // 没说放哪儿、又只有一个分组：不用选（§4.2.3）。
        None => {
            let groups = state
                .store
                .list_groups()
                .await
                .map_err(AdminError::internal)?;
            match groups.as_slice() {
                [only] => Some(only.id.clone()),
                _ => None,
            }
        }
    };
    if let Some(group_id) = group_id.as_deref() {
        find_group(&state, group_id).await?;
    }
    let name = require_name(&payload.name, "账号名称")?;
    ensure_account_name_free(&state, None, group_id.as_deref(), &name).await?;
    // Key 池为空是合法状态——管理员可以先建账号再填凭据（§4.2.1）。
    let key_writes = resolve_keys(&state, &payload.keys, &[])?;
    let allow_private = payload.allow_private_network.unwrap_or(false);
    let base_url = validate_base_url(&payload.base_url, allow_private)?;
    let management_url = validate_management_url(payload.management_url, allow_private)?;
    // 人工优先级默认 0：默认所有账号同层，由综合评分决定分配；只有在
    // 需要"硬保底顺序"时才手动调高某几个账号（§9.2 修订）。
    let priority = validate_priority(payload.default_priority.unwrap_or(0))?;
    let mode = payload.multiplier_mode.unwrap_or(MultiplierMode::Manual);
    let token = payload
        .new_api_token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let site_available = state
        .store
        .new_api_site(management_url.as_deref().unwrap_or(&base_url))
        .await
        .map_err(AdminError::internal)?
        .is_some();
    validate_multiplier_source(
        mode,
        token,
        payload.new_api_user_id.as_deref(),
        site_available,
    )?;

    let account = Account {
        id: ids::account(),
        group_id,
        name,
        base_url,
        management_url,
        preferred_protocol: payload.preferred_protocol,
        adaptive_protocol: payload.adaptive_protocol.unwrap_or(true),
        media_capabilities: payload.media_capabilities,
        default_priority: priority,
        calibration: payload.calibration.unwrap_or(Multiplier::ONE),
        multiplier_mode: mode,
        manual_multiplier: payload.manual_multiplier.unwrap_or(Multiplier::ONE),
        new_api_user_id: trimmed(payload.new_api_user_id),
        // 分组已改为按 Key 自动识别并随定时刷新自动更新，忽略入参中的历史字段。
        new_api_group: None,
        limits: validate_limits(payload.limits)?,
        allow_private_network: allow_private,
        enabled: payload.enabled.unwrap_or(true),
        is_backup: payload.is_backup.unwrap_or(false),
        auto_sync: payload.auto_sync.unwrap_or(false),
        hide_original: payload.hide_original.unwrap_or(false),
        model_synced_at: None,
        created_at: OffsetDateTime::now_utc(),
    };

    let sealed_token = token.map(|t| seal(&state, t)).transpose()?;
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            tx.insert_account(&account, sealed_token.as_deref())
                .await
                .map_err(|e| conflict_or_internal(e, "同一分组内账号名称已存在"))?;
            tx.replace_account_keys(&account.id, &key_writes)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    audit(&state, &admin, "create_account", &account.id).await;
    kick_multiplier_refresh(&state, &account);
    kick_model_sync(&state, &account);

    let has_token = token.is_some();
    Ok((
        StatusCode::CREATED,
        Json(account_dto(&state, &account, has_token).await),
    ))
}

#[derive(Clone, Copy)]
struct SyncPatchFlags {
    name: bool,
    allow_private_network: bool,
    base_url: bool,
    management_url: bool,
    preferred_protocol: bool,
    adaptive_protocol: bool,
    media_capabilities: bool,
    calibration: bool,
    multiplier_mode: bool,
    manual_multiplier: bool,
    new_api_user_id: bool,
    limits: bool,
    auto_sync: bool,
    hide_original: bool,
}

struct PlaintextKeySpec {
    label: String,
    secret: zeroize::Zeroizing<String>,
    digest: String,
    limits: Limits,
    enabled: bool,
}

struct SyncedPeerOutcome {
    account: Account,
    group_name: String,
    credentials_replaced: bool,
}

fn same_site(a: &str, b: &str) -> bool {
    a.trim()
        .trim_end_matches('/')
        .eq_ignore_ascii_case(b.trim().trim_end_matches('/'))
}

fn decode_key_writes(
    state: &SharedState,
    keys: &[crate::storage::store::AccountKeyWrite],
) -> AdminResult<Vec<PlaintextKeySpec>> {
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let plaintext = state
            .cipher
            .open(&key.sealed_key)
            .map_err(AdminError::internal)?;
        let secret = zeroize::Zeroizing::new(String::from_utf8_lossy(&plaintext).into_owned());
        let digest = crate::security::credential_digest(&secret);
        out.push(PlaintextKeySpec {
            label: key.label.clone(),
            secret,
            digest,
            limits: key.limits,
            enabled: key.enabled,
        });
    }
    Ok(out)
}

/// 为同名同步目标构建 Key 池写入列表：
/// - 若目标账号已持有相同明文（按凭据摘要匹配）的 Key，复用其原有 `id` 与密文，
///   仅更新标签/限额/启停，避免破坏该分组已有粘性绑定与熔断状态；
/// - 新增或轮换的 Key 用新 nonce 独立密封，两条账号记录绝不共享密文（§20.4）。
fn build_peer_key_writes(
    state: &SharedState,
    source_keys: &[PlaintextKeySpec],
    peer_current_keys: &[crate::storage::store::AccountKeyRow],
) -> AdminResult<(Vec<crate::storage::store::AccountKeyWrite>, bool)> {
    let mut peer_digests = Vec::with_capacity(peer_current_keys.len());
    for row in peer_current_keys {
        let plaintext = state
            .cipher
            .open(&row.sealed_key)
            .map_err(AdminError::internal)?;
        let secret = String::from_utf8_lossy(&plaintext);
        peer_digests.push(crate::security::credential_digest(&secret));
    }
    let mut used = vec![false; peer_current_keys.len()];
    let mut writes = Vec::with_capacity(source_keys.len());

    for src in source_keys {
        if let Some((idx, existing)) = peer_current_keys
            .iter()
            .enumerate()
            .find(|(idx, _)| !used[*idx] && peer_digests[*idx] == src.digest)
        {
            used[idx] = true;
            writes.push(crate::storage::store::AccountKeyWrite {
                id: existing.id.clone(),
                label: src.label.clone(),
                sealed_key: existing.sealed_key.clone(),
                credential_digest: String::new(),
                limits: src.limits,
                enabled: src.enabled,
            });
        } else {
            writes.push(crate::storage::store::AccountKeyWrite {
                id: crate::storage::store::ids::account_key(),
                label: src.label.clone(),
                sealed_key: seal(state, &src.secret)?,
                credential_digest: src.digest.clone(),
                limits: src.limits,
                enabled: src.enabled,
            });
        }
    }

    let credentials_replaced = writes.iter().any(|key| {
        peer_current_keys
            .iter()
            .find(|row| row.id == key.id)
            .is_none_or(|row| row.sealed_key != key.sealed_key)
    });
    Ok((writes, credentials_replaced))
}

/// 在 `BEGIN IMMEDIATE` 写锁事务内执行同名账号同步。
///
/// 所有目标账号行、Key 池、站点凭据与独立令牌都在同一个写事务内实时读取并写入，
/// 彻底避免预读快照与写锁之间的并发覆盖（即使调用方携带 `x-akhub-config-version: *`）。
#[allow(clippy::too_many_arguments)]
async fn sync_same_name_in_tx(
    tx: &mut crate::storage::ConfigTx,
    state: &SharedState,
    source: &Account,
    original_group_id: Option<&str>,
    original_name: &str,
    flags: SyncPatchFlags,
    expected_name: Option<&str>,
    expected_group_id: Option<&str>,
    expected_peers: Option<&[ExpectedSyncPeer]>,
    source_token_plain: Option<&(zeroize::Zeroizing<Vec<u8>>, bool)>,
    source_plain_keys: Option<&[PlaintextKeySpec]>,
) -> AdminResult<Vec<SyncedPeerOutcome>> {
    let tx_accounts = tx.list_accounts().await.map_err(AdminError::internal)?;
    let tx_source = tx_accounts
        .iter()
        .find(|item| item.id == source.id)
        .ok_or_else(|| AdminError::not_found("账号不存在"))?;
    if tx_source.name != original_name || tx_source.group_id.as_deref() != original_group_id {
        return Err(AdminError::conflict(
            "sync_scope_changed: 源账号名称或所属分组已被其他会话修改，请刷新预览后重新确认保存",
        ));
    }
    if let Some(expected) = expected_name
        && expected != original_name
    {
        return Err(AdminError::conflict(
            "sync_scope_changed: 源账号名称已被其他会话修改，请刷新预览后重新确认保存",
        ));
    }
    if let Some(expected_gid) = expected_group_id
        && original_group_id != Some(expected_gid)
    {
        return Err(AdminError::conflict(
            "sync_scope_changed: 源账号所属分组已被其他会话修改，请刷新预览后重新确认保存",
        ));
    }

    let peers: Vec<Account> = if let Some(orig_gid) = original_group_id {
        tx_accounts
            .iter()
            .filter(|other| {
                other.id != source.id
                    && other.group_id.is_some()
                    && other.group_id.as_deref() != Some(orig_gid)
                    && other.name == original_name
            })
            .cloned()
            .collect()
    } else {
        Vec::new()
    };

    if let Some(expected) = expected_peers {
        let expected_set: std::collections::HashSet<(&str, &str)> = expected
            .iter()
            .map(|item| (item.id.as_str(), item.group_id.as_str()))
            .collect();
        let actual_set: std::collections::HashSet<(&str, &str)> = peers
            .iter()
            .filter_map(|peer| peer.group_id.as_deref().map(|gid| (peer.id.as_str(), gid)))
            .collect();
        if actual_set != expected_set {
            return Err(AdminError::conflict(
                "sync_scope_changed: 其他分组的同名账号列表或所属分组已变化，请刷新预览后重新确认保存",
            ));
        }
    }

    if peers.is_empty() {
        return Ok(Vec::new());
    }

    let groups = tx.list_groups().await.map_err(AdminError::internal)?;
    let group_names: HashMap<&str, &str> = groups
        .iter()
        .map(|group| (group.id.as_str(), group.name.as_str()))
        .collect();

    let mut outcomes = Vec::with_capacity(peers.len());
    for mut peer in peers {
        let peer_group_id = peer
            .group_id
            .clone()
            .expect("peer group_id was checked as Some");
        let group_name = group_names
            .get(peer_group_id.as_str())
            .copied()
            .unwrap_or(peer_group_id.as_str())
            .to_string();

        if flags.name {
            peer.name = source.name.clone();
        }
        if flags.allow_private_network {
            peer.allow_private_network = source.allow_private_network;
        }
        if flags.base_url {
            // 即使只同步 base_url，也必须按目标账号自己的内网策略校验，防止把
            // 内网地址写入禁止内网的目标账号。
            peer.base_url = validate_base_url(&source.base_url, peer.allow_private_network)
                .map_err(|err| {
                    AdminError::new(
                        err.status,
                        format!("同步到分组「{group_name}」同名账号失败：{}", err.message),
                    )
                })?;
        } else if flags.allow_private_network {
            peer.base_url =
                validate_base_url(&peer.base_url, peer.allow_private_network).map_err(|err| {
                    AdminError::new(
                        err.status,
                        format!("同步到分组「{group_name}」同名账号失败：{}", err.message),
                    )
                })?;
        }
        if flags.management_url || flags.allow_private_network {
            let url = if flags.management_url {
                source.management_url.clone()
            } else {
                peer.management_url.clone()
            };
            peer.management_url = validate_management_url(url, peer.allow_private_network)?;
        }
        if flags.preferred_protocol {
            peer.preferred_protocol = source.preferred_protocol;
        }
        if flags.adaptive_protocol {
            peer.adaptive_protocol = source.adaptive_protocol;
        }
        if flags.media_capabilities {
            peer.media_capabilities = source.media_capabilities.clone();
        }
        if flags.calibration {
            peer.calibration = source.calibration;
        }
        if flags.multiplier_mode {
            peer.multiplier_mode = source.multiplier_mode;
        }
        if flags.manual_multiplier {
            peer.manual_multiplier = source.manual_multiplier;
        }
        if flags.limits {
            peer.limits = source.limits;
        }
        if flags.auto_sync {
            peer.auto_sync = source.auto_sync;
        }
        if flags.hide_original {
            peer.hide_original = source.hide_original;
        }

        // 若同步改名，在写锁内基于最新全量账号检查目标分组重名冲突。
        if peer.name != original_name {
            let clash = tx_accounts.iter().any(|other| {
                other.id != peer.id
                    && other.id != source.id
                    && other.group_id.as_deref() == Some(peer_group_id.as_str())
                    && other.name == peer.name
            }) || (source.group_id.as_deref() == Some(peer_group_id.as_str())
                && source.name == peer.name);
            if clash {
                return Err(AdminError::conflict(format!(
                    "分组「{group_name}」里已经有叫「{}」的账号，无法同步改名；请更换名称或取消勾选同步同名账号",
                    peer.name
                )));
            }
        }

        let peer_had_token = tx
            .has_new_api_token(&peer.id)
            .await
            .map_err(AdminError::internal)?;
        let peer_site_available = tx
            .new_api_site(peer.management_url())
            .await
            .map_err(AdminError::internal)?
            .is_some();
        let on_same_site = same_site(peer.management_url(), source.management_url());

        // New API 令牌与用户 ID 的同步规则：
        // 1. 仅在目标与源指向同一上游站点（管理地址一致）时才同步站点凭据，
        //    绝不把源站点的 New API 令牌泄漏到指向不同站点的同名账号；
        // 2. 不把缺 user_id 的半截账号令牌写入已能用站点级凭据正常工作的目标账号；
        // 3. 只要替换了目标的独立令牌，就无条件写入与之配对的源 user_id，防止 401 失配；
        //    若不替换目标已有独立令牌，则保留目标原 user_id。
        let peer_sealed_token = if on_same_site {
            match source_token_plain {
                Some((bytes, true))
                    if source.new_api_user_id.is_some()
                        || (!peer_site_available
                            || peer.multiplier_mode != MultiplierMode::NewApi) =>
                {
                    Some(state.cipher.seal(bytes).map_err(AdminError::internal)?)
                }
                Some((bytes, false))
                    if source.new_api_user_id.is_some()
                        && (flags.new_api_user_id
                            || (!peer_had_token
                                && !peer_site_available
                                && peer.multiplier_mode == MultiplierMode::NewApi)) =>
                {
                    Some(state.cipher.seal(bytes).map_err(AdminError::internal)?)
                }
                _ => None,
            }
        } else {
            None
        };
        if peer_sealed_token.is_some() || (flags.new_api_user_id && !peer_had_token && on_same_site)
        {
            peer.new_api_user_id = source.new_api_user_id.clone();
        }

        validate_multiplier_source(
            peer.multiplier_mode,
            (peer_sealed_token.is_some() || peer_had_token).then_some("已保存"),
            peer.new_api_user_id.as_deref(),
            peer_site_available,
        )
        .map_err(|err| {
            AdminError::new(
                err.status,
                format!("同步到分组「{group_name}」同名账号失败：{}", err.message),
            )
        })?;

        let (peer_keys, peer_credentials_replaced) = match source_plain_keys {
            Some(plain_keys) => {
                let peer_current_keys = tx
                    .list_account_key_rows(&peer.id)
                    .await
                    .map_err(AdminError::internal)?;
                let (writes, replaced) =
                    build_peer_key_writes(state, plain_keys, &peer_current_keys)?;
                (Some(writes), replaced)
            }
            None => (None, false),
        };

        tx.update_account(&peer, peer_sealed_token.as_deref())
            .await
            .map_err(|e| {
                conflict_or_internal(
                    e,
                    &format!(
                        "分组「{group_name}」里已经有叫「{}」的账号，无法同步改名",
                        peer.name
                    ),
                )
            })?;
        if let Some(keys) = &peer_keys {
            tx.replace_account_keys(&peer.id, keys)
                .await
                .map_err(AdminError::internal)?;
        }
        discovery::reconcile_in_tx(tx, &peer, peer.auto_sync)
            .await
            .map_err(AdminError::internal)?;

        outcomes.push(SyncedPeerOutcome {
            account: peer,
            group_name,
            credentials_replaced: peer_credentials_replaced,
        });
    }

    Ok(outcomes)
}

pub async fn update_account(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(patch): Json<AccountPatch>,
) -> AdminResult<Json<AccountDto>> {
    let mut account = find_account(&state, &id).await?;
    let original_name = account.name.clone();
    let original_group_id = account.group_id.clone();
    let was_enabled = account.enabled;
    let was_auto_sync = account.auto_sync;
    let sync_same_name = patch.sync_same_name;
    let sync_expected_name = patch.sync_expected_name;
    let sync_expected_group_id = patch.sync_expected_group_id;
    let sync_expected_peers = patch.sync_expected_peers;
    let sync_flags = SyncPatchFlags {
        name: patch.name.is_some(),
        allow_private_network: patch.allow_private_network.is_some(),
        base_url: patch.base_url.is_some(),
        management_url: patch.management_url.is_some(),
        preferred_protocol: patch.preferred_protocol.is_some(),
        adaptive_protocol: patch.adaptive_protocol.is_some(),
        media_capabilities: patch.media_capabilities.is_some(),
        calibration: patch.calibration.is_some(),
        multiplier_mode: patch.multiplier_mode.is_some(),
        manual_multiplier: patch.manual_multiplier.is_some(),
        new_api_user_id: patch.new_api_user_id.is_some(),
        limits: patch.limits.is_some(),
        auto_sync: patch.auto_sync.is_some(),
        hide_original: patch.hide_original.is_some(),
    };

    let existing_sealed_token = state
        .store
        .account_sealed_new_api_token(&id)
        .await
        .map_err(AdminError::internal)?;
    let had_token = existing_sealed_token.is_some();

    if let Some(name) = patch.name {
        account.name = require_name(&name, "账号名称")?;
    }
    // 改分组（§4.2.2、§4.2.3）。分组是调度硬边界，但迁移本身是后台的正当
    // 操作：账号的模型目录按对外名一起搬过去，管理员不必"复制一个新账号再删
    // 旧的"。
    //
    // 名称检查放在这里：同一分组内名称唯一，**改名与搬家同时提交时按改完的
    // 名字判冲突**，所以改名的分支也要重查一次。
    //
    // 传 `null` / 空串表示取消分配：账号留在列表里，模型目录与凭据原封不动，
    // 只是不再属于任何分组，名下的调度目标随之全部撤下（见下面的 `unassigned`）。
    let mut group_changed = false;
    if let Some(requested) = patch.group_id {
        let group_id = requested
            .as_deref()
            .map(str::trim)
            .filter(|group| !group.is_empty());
        if group_id != account.group_id.as_deref() {
            match group_id {
                Some(group_id) => {
                    find_group(&state, group_id).await?;
                    // 先查一次是为了给出可读的报错；真正的兜底是数据库上的
                    // 部分唯一索引（见 `ensure_account_name_free` 的说明）。
                    ensure_account_name_free(
                        &state,
                        Some(&account.id),
                        Some(group_id),
                        &account.name,
                    )
                    .await?;
                    account.group_id = Some(group_id.to_string());
                }
                // 取消分配：目标由下面的调和撤下，目录与凭据原封不动。
                None => account.group_id = None,
            }
            group_changed = true;
        }
    }
    // 只改名、不改分组时也要重查一次：同一分组内的重名同样要被拦下。
    ensure_account_name_free(
        &state,
        Some(&account.id),
        account.group_id.as_deref(),
        &account.name,
    )
    .await?;
    if let Some(allow) = patch.allow_private_network {
        account.allow_private_network = allow;
    }
    if let Some(base_url) = patch.base_url {
        account.base_url = validate_base_url(&base_url, account.allow_private_network)?;
    }
    if sync_flags.allow_private_network && !sync_flags.base_url {
        account.base_url = validate_base_url(&account.base_url, account.allow_private_network)?;
    }
    if sync_flags.management_url || sync_flags.allow_private_network {
        account.management_url = validate_management_url(
            patch.management_url.unwrap_or(account.management_url),
            account.allow_private_network,
        )?;
    }
    if let Some(protocol) = patch.preferred_protocol {
        account.preferred_protocol = protocol;
    }
    if let Some(adaptive) = patch.adaptive_protocol {
        account.adaptive_protocol = adaptive;
    }
    if let Some(media_capabilities) = patch.media_capabilities {
        account.media_capabilities = media_capabilities;
    }
    if let Some(priority) = patch.default_priority {
        account.default_priority = validate_priority(priority)?;
    }
    if let Some(calibration) = patch.calibration {
        account.calibration = calibration;
    }
    if let Some(mode) = patch.multiplier_mode {
        account.multiplier_mode = mode;
    }
    if let Some(multiplier) = patch.manual_multiplier {
        account.manual_multiplier = multiplier;
    }
    // 空串就是清空：用户 ID 回到继承站点级（§6.4）。
    if let Some(user_id) = patch.new_api_user_id {
        account.new_api_user_id = trimmed(Some(user_id));
    }
    // 分组改为完全自动识别，不再接受手动固定分组。
    if account.multiplier_mode == MultiplierMode::NewApi || patch.new_api_group.is_some() {
        account.new_api_group = None;
    }
    if let Some(limits) = patch.limits {
        account.limits = validate_limits(limits)?;
    }
    if let Some(enabled) = patch.enabled {
        account.enabled = enabled;
    }
    if let Some(is_backup) = patch.is_backup {
        account.is_backup = is_backup;
    }
    if let Some(auto_sync) = patch.auto_sync {
        account.auto_sync = auto_sync;
    }
    if let Some(hide_original) = patch.hide_original {
        account.hide_original = hide_original;
    }

    let token = patch
        .new_api_token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let site_available = state
        .store
        .new_api_site(account.management_url())
        .await
        .map_err(AdminError::internal)?
        .is_some();
    validate_multiplier_source(
        account.multiplier_mode,
        // 已经存过令牌的账号不必每次改配置都重填。
        token.or(had_token.then_some("已保存")),
        account.new_api_user_id.as_deref(),
        site_available,
    )?;

    let current_keys = state
        .store
        .list_account_key_rows(&account.id)
        .await
        .map_err(AdminError::internal)?;
    let key_writes = patch
        .keys
        .as_deref()
        .map(|inputs| resolve_keys(&state, inputs, &current_keys))
        .transpose()?;

    // 凭据换过就清掉"Key 失效"的硬停：这正是 §12.3 允许的恢复途径。没换的那些
    // Key 的熔断状态保留——按凭据摘要归类本来就认得出是同一把（§4.2.1）。
    let credentials_replaced = key_writes.as_ref().is_some_and(|keys| {
        keys.iter().any(|key| {
            current_keys
                .iter()
                .find(|row| row.id == key.id)
                .is_none_or(|row| row.sealed_key != key.sealed_key)
        })
    });
    let sealed_token = token.map(|t| seal(&state, t)).transpose()?;
    let source_plain_keys = if sync_same_name {
        key_writes
            .as_deref()
            .map(|keys| decode_key_writes(&state, keys))
            .transpose()?
    } else {
        None
    };
    let source_token_plain: Option<(zeroize::Zeroizing<Vec<u8>>, bool)> = if sync_same_name {
        match token {
            Some(t) => Some((zeroize::Zeroizing::new(t.as_bytes().to_vec()), true)),
            None => match existing_sealed_token.as_deref() {
                Some(sealed) => {
                    let opened = state.cipher.open(sealed).map_err(AdminError::internal)?;
                    Some((opened, false))
                }
                None => None,
            },
        }
    } else {
        None
    };

    // 改行、Key 池、默认勾选、目标调和与同名账号同步全部在同一个写锁事务里完成：
    // 分组是调度硬边界，中途失败整体回滚，不会留下主账号改了、同名账号没改的中间态。
    // 调和本身就会把目标按对外名平移到新分组（§4.2.2）、在取消分配时撤下
    // （§4.2.3）、在关闭托管时收回选择集（§16.2）。
    let peer_syncs = state
        .write_config(
            admin.revision,
            async |tx| -> AdminResult<Vec<SyncedPeerOutcome>> {
                let outcomes = if sync_same_name {
                    sync_same_name_in_tx(
                        tx,
                        &state,
                        &account,
                        original_group_id.as_deref(),
                        &original_name,
                        sync_flags,
                        sync_expected_name.as_deref(),
                        sync_expected_group_id.as_deref(),
                        sync_expected_peers.as_deref(),
                        source_token_plain.as_ref(),
                        source_plain_keys.as_deref(),
                    )
                    .await?
                } else {
                    Vec::new()
                };

                tx.update_account(&account, sealed_token.as_deref())
                    .await
                    .map_err(|e| conflict_or_internal(e, "同一分组内账号名称已存在"))?;
                if let Some(keys) = &key_writes {
                    tx.replace_account_keys(&account.id, keys)
                        .await
                        .map_err(AdminError::internal)?;
                }
                if group_changed {
                    discovery::default_select_in_tx(tx, &account)
                        .await
                        .map_err(AdminError::internal)?;
                }
                discovery::reconcile_in_tx(tx, &account, account.auto_sync)
                    .await
                    .map_err(AdminError::internal)?;
                Ok(outcomes)
            },
        )
        .await?;
    if credentials_replaced {
        state.runtime.health.clear_account_faults(&account.id);
    }
    state.runtime.balances.invalidate(&account.id);
    if group_changed {
        audit(&state, &admin, "move_account", &account.id).await;
    }
    audit(&state, &admin, "update_account", &account.id).await;
    // 改过凭据/分组/来源/启停之后立刻插队探一次：否则列表上会继续显示旧值或困在旧退避里。
    kick_multiplier_refresh(&state, &account);
    let should_kick_models = (!was_enabled && account.enabled)
        || (!was_auto_sync && account.auto_sync)
        || credentials_replaced
        || group_changed
        || sync_flags.base_url
        || sync_flags.management_url
        || sync_flags.preferred_protocol
        || sync_flags.adaptive_protocol
        || sync_flags.multiplier_mode;
    if should_kick_models {
        kick_model_sync(&state, &account);
    }

    let mut synced_accounts = Vec::with_capacity(peer_syncs.len());
    for peer in &peer_syncs {
        if peer.credentials_replaced {
            state.runtime.health.clear_account_faults(&peer.account.id);
        }
        state.runtime.balances.invalidate(&peer.account.id);
        audit(&state, &admin, "sync_account", &peer.account.id).await;
        kick_multiplier_refresh(&state, &peer.account);
        if peer.credentials_replaced
            || sync_flags.auto_sync
            || sync_flags.base_url
            || sync_flags.management_url
            || sync_flags.preferred_protocol
            || sync_flags.adaptive_protocol
            || sync_flags.multiplier_mode
        {
            kick_model_sync(&state, &peer.account);
        }
        if let Some(group_id) = peer.account.group_id.clone() {
            synced_accounts.push(SyncedAccountDto {
                id: peer.account.id.clone(),
                group_id,
                group_name: peer.group_name.clone(),
                name: peer.account.name.clone(),
            });
        }
    }

    let mut dto = account_dto(&state, &account, had_token || token.is_some()).await;
    dto.synced_accounts = synced_accounts;
    Ok(Json(dto))
}

/// 立即刷新一个账号的自动倍率（§11.3 的账号级刷新按钮）。
///
/// 同步等待探针结果：成功返回新的有效倍率，失败把探测错误以 502 带回前端。
pub async fn refresh_account_multiplier(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    if !account.multiplier_mode.is_automatic() {
        return Err(AdminError::bad_request(
            "手动倍率不需要刷新，直接修改数值即可",
        ));
    }
    // 与后台定时任务共用同一条探测与落库路径，但同步等待结果：按钮点下去
    // 就是一次真实探测，而不是"排进下一轮"。
    let reading = match crate::multiplier::refresh::refresh_account_now(&state, &account).await {
        Ok(reading) => {
            state.refresh.record_external(&account.id, true, false);
            reading
        }
        Err(error) => {
            if !error.is::<crate::multiplier::refresh::Superseded>() {
                state.refresh.record_external(
                    &account.id,
                    false,
                    crate::multiplier::probe::is_permanent_error(&error),
                );
            }
            let text = crate::security::redact::text(&error.to_string());
            audit_result(&state, &admin, "refresh_multiplier", &account.id, "failed").await;
            return Err(AdminError::new(
                StatusCode::BAD_GATEWAY,
                format!("倍率探测失败：{text}"),
            ));
        }
    };
    let now = crate::storage::now_unix();
    let effective_value = reading.current(now).mul_ceil(account.calibration);
    audit(&state, &admin, "refresh_multiplier", &account.id).await;
    Ok(Json(json!({
        "refreshed": true,
        "effective_multiplier": effective_value,
        "upstream_multiplier": reading.multiplier,
        "observed_at": reading.observed_at,
        "notice": format!("已重新探测：当前有效倍率 {effective_value}"),
    })))
}

/// 识别这个账号的自动倍率来源（§11.2 的"让后台看它是什么站"）。
///
/// 与"刷新倍率"是两件事：刷新用**已经配好的**来源去取倍率，识别则是先问清楚
/// 这个站点到底认哪个接口，然后**把识别结果写回账号**——此后走的还是普通的
/// 自动刷新路径，没有第二套运行期逻辑。
///
/// 顺序固定为先 Sub2API（只要一把 Key）再 New API（要访问令牌与用户 ID）；
/// 没有凭据的候选直接跳过，不制造注定失败的探测流量。只有"这个接口确实不
/// 存在"（404/405 或响应形状完全对不上）才换下一个候选；超时、网络、5xx、
/// 鉴权失败一律如实报错——把它们当成"不是这种站点"会静默改写来源，之后每一
/// 轮刷新都打在错误的接口上。
pub async fn detect_account_multiplier_source(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    // 端口放在这里而不是原函数上：让同一段逻辑也能被测试直接调用。
    let payload = detect_account_source(&state, &id, admin.revision).await?;
    let mode = payload
        .0
        .get("multiplier_mode")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    audit(
        &state,
        &admin,
        "detect_multiplier_source",
        &format!("{id}:{mode}"),
    )
    .await;
    Ok(payload)
}

/// 识别并写回来源，返回识别结论。错误一律由调用方转成对外的 502。
async fn detect_account_source(
    state: &SharedState,
    id: &str,
    revision: Revision,
) -> AdminResult<Json<Value>> {
    let account = find_account(state, id).await?;
    let context = crate::multiplier::refresh::Context {
        store: state.store.clone(),
        cipher: state.cipher.clone(),
        upstream: state.upstream.clone(),
        registry: Arc::clone(&state.runtime.multipliers),
    };
    // 没有凭据就没有可探测的东西；这个判断要在发请求之前做，而不是让探测
    // 拿着空 Key 去打一次注定 401 的请求。
    let api_key = crate::multiplier::refresh::account_api_key(&context, &account)
        .await
        .map_err(AdminError::internal)?
        .ok_or_else(|| {
            AdminError::bad_request("这个账号还没有 API Key：Sub2API 计费接口需要一把 Key 才能探测")
        })?;
    // 账号自己填的优先，其次站点级凭据（§6.4）。两样都没有就是 None，
    // 识别动作会跳过 New API 候选而不是拿空令牌去打一次。
    let credentials = crate::multiplier::refresh::new_api_credentials(&context, &account)
        .await
        .map_err(AdminError::internal)?;
    let credentials = credentials
        .as_ref()
        .map(|(token, user_id)| (token.as_str(), user_id.as_str()));

    let detected = crate::multiplier::probe::detect(
        &state.upstream,
        account.management_url(),
        &api_key,
        credentials,
        account.allow_private_network,
    )
    .await
    .map_err(|error| {
        AdminError::new(
            StatusCode::BAD_GATEWAY,
            format!(
                "识别失败：{}",
                crate::security::redact::text(&error.to_string())
            ),
        )
    })?;

    // 写回明确的来源。识别成功却只存在内存里，等于让管理员每重启一次再点一次。
    // 事务内重读最新账号再仅更新 multiplier_mode，避免在探测耗时期间并发修改
    // is_backup / enabled 等字段（尤其在通配 revision 下）被旧快照静默覆写；
    // 若探测依赖的上游地址或识别配置已发生并发变更，则拒绝应用旧探测结果。
    let account_id = account.id.clone();
    let probed_base_url = account.management_url().to_string();
    let probed_allow_private_network = account.allow_private_network;
    let probed_new_api_user_id = account.new_api_user_id.clone();
    let detected_mode = detected.mode();
    let updated_account = state
        .write_config(revision, async |tx| -> AdminResult<Account> {
            let mut latest = tx
                .account(&account_id)
                .await
                .map_err(AdminError::internal)?
                .ok_or_else(|| AdminError::not_found("账号不存在"))?;
            if latest.management_url() != probed_base_url
                || latest.allow_private_network != probed_allow_private_network
                || latest.new_api_user_id != probed_new_api_user_id
            {
                return Err(AdminError::new(
                    StatusCode::CONFLICT,
                    "探测期间账号的上游地址或识别配置已变更，请重试识别",
                ));
            }
            latest.multiplier_mode = detected_mode;
            tx.update_account(&latest, None)
                .await
                .map_err(AdminError::internal)?;
            Ok(latest)
        })
        .await?;

    // 来源变了就立刻探测一次：识别的用处是拿到倍率，而不是停在"知道它是什么站"。
    // 这次刷新失败不回滚来源——识别本身已经成功，倍率失败按 §11.4 的宽限期处理。
    let mut probe_error = None;
    match crate::multiplier::refresh::refresh_account_now(state, &updated_account).await {
        Ok(reading) => tracing::info!(
            account = updated_account.name,
            mode = detected_mode.as_str(),
            multiplier = %reading.multiplier,
            "识别到倍率来源并完成首次探测"
        ),
        Err(error) => {
            let text = crate::security::redact::text(&error.to_string());
            tracing::warn!(account = updated_account.name, %text, "识别成功但首次倍率探测失败");
            probe_error = Some(text);
        }
    }

    let mut payload = detected_payload(&detected);
    if let Some(error) = probe_error
        && let Some(object) = payload.as_object_mut()
    {
        object.insert("probe_error".to_string(), Value::String(error));
    }
    Ok(payload)
}

fn detected_payload(detected: &crate::multiplier::probe::Detected) -> Json<Value> {
    Json(json!({
        "multiplier_mode": detected.mode().as_str(),
        "detected": true,
        "notice": format!("已识别为{}并写回账号，正在按它获取倍率", detected.label()),
    }))
}

/// 批量刷新所有自动倍率账号（§11.3、§27 阶段5）。
///
/// 与单个刷新同一路径：每次都是真实探测并同步返回结果。一个账号失败不影响
/// 其他账号，逐个收集结果而不是整批失败——探测失败本来就该按账号隔离。
pub async fn refresh_all_multipliers(
    State(state): State<SharedState>,
    admin: Admin,
) -> AdminResult<Json<Value>> {
    use futures::stream::{self, StreamExt as _};

    let accounts: Vec<_> = state
        .store
        .list_accounts()
        .await
        .map_err(AdminError::internal)?
        .into_iter()
        .filter(|account| account.enabled && account.multiplier_mode.is_automatic())
        .collect();

    let mut refreshed = Vec::new();
    let mut failed = Vec::new();
    // 按站点交错 + 单站点串行闸门：既最大化跨站点并行度（全局 ≤ MAX_CONCURRENT_PROBES），
    // 又避免同站点几十个账号被并发打成 429/403。
    let gate = Arc::new(crate::multiplier::refresh::ProbeGate::new(
        crate::multiplier::refresh::MAX_CONCURRENT_PROBES,
    ));
    let borrowed: Vec<&Account> = accounts.iter().collect();
    let interleaved: Vec<Account> =
        crate::multiplier::refresh::interleave_by_site(&borrowed, borrowed.len())
            .into_iter()
            .cloned()
            .collect();
    let window = interleaved
        .len()
        .clamp(1, crate::multiplier::refresh::MAX_CONCURRENT_PROBES * 4);
    let mut results = stream::iter(interleaved.into_iter().map(|account| {
        let state = state.clone();
        let gate = Arc::clone(&gate);
        async move {
            let _permit = gate.acquire(account.management_url()).await;
            let result = crate::multiplier::refresh::refresh_account_now(&state, &account).await;
            (account, result)
        }
    }))
    .buffer_unordered(window);

    let now = crate::storage::now_unix();
    while let Some((account, outcome)) = results.next().await {
        match outcome {
            Ok(reading) => {
                state.refresh.record_external(&account.id, true, false);
                let effective_value = reading.current(now).mul_ceil(account.calibration);
                refreshed.push(json!({
                    "account_id": account.id,
                    "name": account.name,
                    "effective_multiplier": effective_value,
                    "upstream_multiplier": reading.multiplier,
                    "observed_at": reading.observed_at,
                }));
            }
            Err(error) => {
                if !error.is::<crate::multiplier::refresh::Superseded>() {
                    state.refresh.record_external(
                        &account.id,
                        false,
                        crate::multiplier::probe::is_permanent_error(&error),
                    );
                }
                failed.push(json!({
                    "account_id": account.id,
                    "name": account.name,
                    // 探测错误可能带上游原文，转发前必须脱敏（§20.2）。
                    "error": crate::security::redact::text(&error.to_string()),
                }));
            }
        }
    }
    audit(&state, &admin, "refresh_all_multipliers", "all").await;
    let total = accounts.len();
    let ok = refreshed.len();
    Ok(Json(json!({
        "total": total,
        "refreshed": ok,
        "failed": failed.len(),
        "results": refreshed,
        "errors": failed,
        "notice": format!("已刷新 {ok}/{total} 个自动倍率账号"),
    })))
}

/// 批量同步所有启用中账号的上游模型与上下游定价（§16.2）：
/// - 开启自动同步（`auto_sync=1`）的启用账号：全量同步上游模型目录与单价；
/// - 手动选模（`auto_sync=0`）且目录已有模型的启用账号：仅刷新上游单价（不增删改勾选状态），
///   对纯手动倍率且上游本就不提供公开价格接口的账号静默跳过，避免误报失败；
/// - 若已启用下游 Sub2API 定价，并发刷新一次下游售价与分组倍率。
///
/// 按站点交错并经 `ProbeGate` 限流（跨站点有界并发、单站点串行、写库前释放闸门），
/// 单个账号失败不影响其他账号，并立即清除成功账号在后台任务里的旧退避状态。
pub async fn sync_all_account_models(
    State(state): State<SharedState>,
    admin: Admin,
) -> AdminResult<Json<Value>> {
    use futures::stream::{self, StreamExt as _};

    let all_accounts = state
        .store
        .list_accounts()
        .await
        .map_err(AdminError::internal)?;
    let accounts_with_models = state
        .store
        .account_ids_with_models()
        .await
        .map_err(AdminError::internal)?;
    let accounts_with_upstream_prices = state
        .store
        .account_ids_with_upstream_prices()
        .await
        .unwrap_or_default();

    let target_accounts: Vec<_> = all_accounts
        .into_iter()
        .filter(|account| {
            account.enabled && (account.auto_sync || accounts_with_models.contains(&account.id))
        })
        .collect();

    let downstream_future = async {
        match crate::downstream::load_config(&state.store, &state.cipher).await {
            Ok((cfg, _)) if cfg.enabled => {
                match crate::downstream::refresh_for_preview_or_live(
                    &state.store,
                    &state.cipher,
                    &state.upstream,
                    &state.runtime.downstream,
                )
                .await
                {
                    Ok(_) => {
                        let _ =
                            crate::downstream::sync_group_multipliers_from_downstream(&state).await;
                        (Some(true), None)
                    }
                    Err(error) => (
                        Some(false),
                        Some(crate::security::redact::text(&format!("{error:#}"))),
                    ),
                }
            }
            Ok(_) => (None, None),
            Err(error) => (
                Some(false),
                Some(crate::security::redact::text(&format!("{error:#}"))),
            ),
        }
    };

    enum BulkSyncOutcome {
        Managed(anyhow::Result<usize>),
        PricingOnly(anyhow::Result<usize>),
    }

    let upstream_future = async {
        let mut synced = Vec::new();
        let mut failed = Vec::new();
        let mut managed_total = 0usize;
        let mut managed_synced = 0usize;
        let mut price_total = 0usize;
        let mut price_refreshed = 0usize;
        let gate = Arc::new(crate::multiplier::refresh::ProbeGate::new(
            crate::app::tasks::MAX_CONCURRENT_MODEL_SYNCS,
        ));
        let borrowed: Vec<&Account> = target_accounts.iter().collect();
        let interleaved: Vec<Account> =
            crate::multiplier::refresh::interleave_by_site(&borrowed, borrowed.len())
                .into_iter()
                .cloned()
                .collect();
        let window = interleaved
            .len()
            .clamp(1, crate::app::tasks::MAX_CONCURRENT_MODEL_SYNCS * 4);
        let mut results = stream::iter(interleaved.into_iter().map(|account| {
            let state = state.clone();
            let gate = Arc::clone(&gate);
            async move {
                let outcome = if account.auto_sync {
                    BulkSyncOutcome::Managed(
                        discovery::sync_managed_with_gate(&state, &account, &gate).await,
                    )
                } else {
                    BulkSyncOutcome::PricingOnly(
                        discovery::refresh_call_prices_with_gate(
                            &state,
                            &account,
                            Revision::Background,
                            &gate,
                        )
                        .await
                        .map(|report| report.priced_models),
                    )
                };
                (account, outcome)
            }
        }))
        .buffer_unordered(window);

        let sync_interval = state.settings.get().model_sync;
        while let Some((account, outcome)) = results.next().await {
            match outcome {
                BulkSyncOutcome::Managed(Ok(managed_models)) => {
                    managed_total += 1;
                    managed_synced += 1;
                    state
                        .model_sync
                        .record_external(&account.id, true, sync_interval);
                    synced.push(json!({
                        "account_id": account.id,
                        "name": account.name,
                        "mode": "managed",
                        "managed_models": managed_models,
                    }));
                }
                BulkSyncOutcome::Managed(Err(error)) => {
                    managed_total += 1;
                    failed.push(json!({
                        "account_id": account.id,
                        "name": account.name,
                        "error": crate::security::redact::text(&format!("{error:#}")),
                    }));
                }
                BulkSyncOutcome::PricingOnly(Ok(priced_models)) => {
                    price_total += 1;
                    price_refreshed += 1;
                    state
                        .model_sync
                        .record_external(&account.id, true, sync_interval);
                    synced.push(json!({
                        "account_id": account.id,
                        "name": account.name,
                        "mode": "pricing_only",
                        "managed_models": priced_models,
                        "priced_models": priced_models,
                    }));
                }
                BulkSyncOutcome::PricingOnly(Err(error)) => {
                    // 纯手动倍率账号且历史上从未拉到过上游价格时，说明该上游不提供公开价目接口，
                    // 静默跳过不计入失败，避免点击批量同步时出现无关红字报错。
                    let skip_unsupported = account.multiplier_mode == MultiplierMode::Manual
                        && !accounts_with_upstream_prices.contains(&account.id)
                        && crate::app::tasks::is_unsupported_pricing_error(&error);
                    if skip_unsupported {
                        continue;
                    }
                    price_total += 1;
                    failed.push(json!({
                        "account_id": account.id,
                        "name": account.name,
                        "error": crate::security::redact::text(&format!("{error:#}")),
                    }));
                }
            }
        }
        (
            synced,
            failed,
            managed_total,
            managed_synced,
            price_total,
            price_refreshed,
        )
    };

    let (
        (synced, failed, managed_total, managed_synced, price_total, price_refreshed),
        (downstream_synced, downstream_error),
    ) = tokio::join!(upstream_future, downstream_future);

    audit(&state, &admin, "sync_all_account_models", "all").await;
    let total = managed_total + price_total;
    let ok = synced.len();
    let mut parts = Vec::new();
    if managed_total > 0 || price_total == 0 {
        parts.push(format!(
            "已同步 {managed_synced}/{managed_total} 个托管账号模型与价格"
        ));
    }
    if price_total > 0 {
        parts.push(format!(
            "刷新 {price_refreshed}/{price_total} 个手动选模账号上游价格"
        ));
    }
    match downstream_synced {
        Some(true) => parts.push("已同步下游定价".into()),
        Some(false) => parts.push("下游定价刷新失败".into()),
        None => {}
    }
    let notice = parts.join("，");
    Ok(Json(json!({
        "total": total,
        "synced": ok,
        "failed": failed.len(),
        "managed_total": managed_total,
        "managed_synced": managed_synced,
        "price_total": price_total,
        "price_refreshed": price_refreshed,
        "downstream_synced": downstream_synced,
        "downstream_error": downstream_error,
        "results": synced,
        "errors": failed,
        "notice": notice,
    })))
}

// ------------------------------------------------- New API 站点级凭据（§6.4）

#[derive(Deserialize)]
pub struct NewApiSitePayload {
    pub base_url: String,
    /// 留空表示沿用已保存的令牌；首次配置必须提供。
    pub access_token: Option<String>,
    pub user_id: String,
}

#[derive(Deserialize)]
pub struct NewApiSiteQuery {
    pub base_url: String,
}

/// 列出已配置的站点级凭据（只回吐 Base URL 与用户 ID，令牌绝不回吐）。
pub async fn list_new_api_sites(
    State(state): State<SharedState>,
    _: Admin,
) -> AdminResult<Json<Value>> {
    let sites = state
        .store
        .list_new_api_sites()
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(json!({
        "sites": sites
            .iter()
            .map(|(base_url, user_id)| json!({
                "base_url": base_url,
                "user_id": user_id,
            }))
            .collect::<Vec<_>>()
    })))
}

/// 保存站点级凭据：同一 Base URL 下的账号自动继承（§6.4）。
pub async fn save_new_api_site(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<NewApiSitePayload>,
) -> AdminResult<Json<Value>> {
    let base_url = payload.base_url.trim().trim_end_matches('/').to_string();
    if base_url.is_empty() {
        return Err(AdminError::bad_request("Base URL 不能为空"));
    }
    let user_id = payload.user_id.trim().to_string();
    if user_id.is_empty() {
        return Err(AdminError::bad_request("用户 ID 不能为空"));
    }
    // 令牌留空表示保持原值；首次配置必须给一个。
    let sealed = match trimmed(payload.access_token) {
        Some(token) => seal(&state, &token)?,
        None => state
            .store
            .new_api_site(&base_url)
            .await
            .map_err(AdminError::internal)?
            .map(|(_, sealed)| sealed)
            .ok_or_else(|| AdminError::bad_request("首次配置必须提供 New API 访问令牌"))?,
    };
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            tx.upsert_new_api_site(&base_url, &user_id, &sealed)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    state.price_sync.clear_all_upstream_cooldowns();
    state.runtime.balances.invalidate_all();
    let triggered_accounts = trigger_new_api_site_sync(&state, &base_url).await;
    audit(&state, &admin, "save_new_api_site", &base_url).await;
    Ok(Json(json!({
        "base_url": base_url,
        "user_id": user_id,
        "triggered_accounts": triggered_accounts,
    })))
}

/// 删除站点级凭据；已单独填过凭据的账号不受影响。
pub async fn delete_new_api_site(
    State(state): State<SharedState>,
    admin: Admin,
    Query(query): Query<NewApiSiteQuery>,
) -> AdminResult<StatusCode> {
    let base_url = query.base_url.trim().trim_end_matches('/').to_string();
    state
        .write_config(admin.revision, async |tx| -> AdminResult<bool> {
            tx.delete_new_api_site(&base_url)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    state.runtime.balances.invalidate_all();
    audit(&state, &admin, "delete_new_api_site", &base_url).await;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
pub struct Sub2ApiSitePayload {
    pub base_url: String,
    /// 从上游 Sub2API 网页登录后复制的 `refresh_token`（或新版个人密钥 `uak_...`）。
    /// 对已存在站点且提供了 `alias_urls` 时可留空，表示仅更新关联推理域名而不触碰令牌。
    pub refresh_token: Option<String>,
    /// 可选：一并粘贴当前 `auth_token`（JWT），未过期前可直接复用，无需首次立刻刷新。
    pub access_token: Option<String>,
    /// 可选：关联推理域名列表（如面板域名与独立 API 域不同）。缺省时保留既有值。
    pub alias_urls: Option<Vec<String>>,
}

#[derive(Deserialize)]
pub struct Sub2ApiSiteQuery {
    pub base_url: String,
}

#[derive(Deserialize)]
pub struct Sub2ApiSiteTestPayload {
    pub base_url: String,
    pub allow_private_network: Option<bool>,
}

/// 列出已配置的 Sub2API 站点级登录会话凭据摘要（令牌绝不回吐）。
pub async fn list_sub2api_sites(
    State(state): State<SharedState>,
    _: Admin,
) -> AdminResult<Json<Value>> {
    let sites = state
        .store
        .list_sub2api_sites()
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(json!({ "sites": sites })))
}

/// 保存或覆盖 Sub2API 站点级登录会话凭据：供开启 `model_plaza_require_auth` 的上游自动拉取模型广场。
pub async fn save_sub2api_site(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<Sub2ApiSitePayload>,
) -> AdminResult<Json<Value>> {
    let raw_url = payload.base_url.trim();
    if raw_url.is_empty() {
        return Err(AdminError::bad_request("管理地址不能为空"));
    }
    let parsed = match crate::security::url_guard::validate_base_url(raw_url) {
        Ok(url) => url,
        Err(crate::security::url_guard::UrlGuardError::BlockedAddress(_)) => {
            reqwest::Url::parse(raw_url)
                .map_err(|error| AdminError::bad_request(format!("管理地址不可用：{error}")))?
        }
        Err(error) => {
            return Err(AdminError::bad_request(format!("管理地址不可用：{error}")));
        }
    };
    crate::multiplier::sub2api_session::validate_site_transport(&parsed, None)
        .map_err(|error| AdminError::bad_request(format!("{error}")))?;
    // 更新已有站点时前端会回传已规范化键（如 `/proxy/v1`），优先精确匹配避免二次剥离 `/v1`。
    let base_url = resolve_existing_sub2api_site_key(&state, raw_url).await?;

    let validated_aliases: Option<Vec<String>> = match payload.alias_urls {
        Some(raw_aliases) => {
            // 若更新已有站点，前端会回传已规范化别名键（如 `/proxy/v1`），已命中的键不再二次剥离 `/v1`。
            let existing_aliases: std::collections::HashSet<String> = state
                .store
                .sub2api_site(&base_url)
                .await
                .map_err(AdminError::internal)?
                .map(|rec| rec.alias_urls.into_iter().collect())
                .unwrap_or_default();
            let mut cleaned = Vec::with_capacity(raw_aliases.len());
            for raw_alias in raw_aliases {
                let trimmed_alias = raw_alias.trim();
                if trimmed_alias.is_empty() {
                    continue;
                }
                if let Err(error) = crate::security::url_guard::validate_base_url(trimmed_alias)
                    && !matches!(
                        error,
                        crate::security::url_guard::UrlGuardError::BlockedAddress(_)
                    )
                {
                    return Err(AdminError::bad_request(format!(
                        "关联推理域名 {trimmed_alias} 不可用：{error}"
                    )));
                }
                let canonical = crate::storage::config::canonical_sub2api_site_key(trimmed_alias);
                if existing_aliases.contains(&canonical) {
                    cleaned.push(canonical);
                } else {
                    cleaned.push(crate::storage::config::normalize_sub2api_site(
                        trimmed_alias,
                    ));
                }
            }
            Some(crate::storage::config::canonical_sub2api_aliases(
                &base_url, &cleaned,
            ))
        }
        None => None,
    };

    let refresh_token = payload
        .refresh_token
        .as_deref()
        .map(crate::multiplier::sub2api_session::sanitize_pasted_token)
        .filter(|s| !s.is_empty());

    let access_token = payload
        .access_token
        .as_deref()
        .map(crate::multiplier::sub2api_session::sanitize_pasted_token)
        .filter(|s| !s.is_empty());

    let Some(refresh_token) = refresh_token else {
        if access_token.is_some() {
            return Err(AdminError::bad_request(
                "更新 Access Token 时必须同时提供 Sub2API refresh_token（或个人密钥 uak_...）",
            ));
        }
        let Some(aliases) = validated_aliases else {
            return Err(AdminError::bad_request(
                "必须提供 Sub2API refresh_token（或个人密钥 uak_...）",
            ));
        };
        let updated = state
            .write_config(admin.revision, async |tx| {
                tx.update_sub2api_site_aliases(&base_url, &aliases)
                    .await
                    .map_err(AdminError::internal)
            })
            .await?;
        let Some(summary) = updated else {
            return Err(AdminError::bad_request(
                "首次配置必须提供 Sub2API refresh_token（或个人密钥 uak_...）",
            ));
        };
        state.price_sync.clear_all_upstream_cooldowns();
        state.runtime.balances.invalidate_all();
        let _ = trigger_sub2api_site_model_sync(&state, &base_url, &summary.alias_urls).await;
        audit(&state, &admin, "save_sub2api_site", &base_url).await;
        return Ok(Json(json!(summary)));
    };

    let access_expires_at = access_token
        .as_deref()
        .and_then(crate::multiplier::sub2api_session::decode_jwt_exp);

    let sealed_rt = seal(&state, &refresh_token)?;
    let sealed_at = access_token
        .as_deref()
        .map(|tok| seal(&state, tok))
        .transpose()?;

    let (summary, new_generation) = state
        .write_config(admin.revision, async |tx| {
            tx.upsert_sub2api_site(
                &base_url,
                &sealed_rt,
                sealed_at.as_deref(),
                access_expires_at,
                validated_aliases.as_deref(),
            )
            .await
            .map_err(AdminError::internal)
        })
        .await?;
    state
        .runtime
        .sub2api_sessions
        .clear_pending_before(&base_url, new_generation);
    state.runtime.balances.invalidate_all();
    state.price_sync.clear_all_upstream_cooldowns();
    let _ = trigger_sub2api_site_model_sync(&state, &base_url, &summary.alias_urls).await;
    audit(&state, &admin, "save_sub2api_site", &base_url).await;
    Ok(Json(json!(summary)))
}

/// 匹配与指定 Sub2API 站点（含主域回退与 `alias_urls`）关联的所有启用账号，立即唤醒后台模型与价格同步。
async fn trigger_sub2api_site_model_sync(
    state: &SharedState,
    base_url: &str,
    alias_urls: &[String],
) -> usize {
    let accounts = match state.store.list_accounts().await {
        Ok(accounts) => accounts,
        Err(error) => {
            tracing::warn!(%error, site = base_url, "保存/测试 Sub2API 站点会话后读取账号列表失败，跳过即时同步触发");
            return 0;
        }
    };
    let mut triggered = 0usize;
    for account in accounts {
        if !account.enabled || account.multiplier_mode == MultiplierMode::NewApi {
            continue;
        }
        let acc_canonical =
            crate::storage::config::canonical_sub2api_site_key(account.management_url());
        let acc_key = crate::storage::config::normalize_sub2api_site(account.management_url());
        let acc_apex = crate::multiplier::probe::derive_apex_origin(&acc_key)
            .map(|o| crate::storage::config::normalize_sub2api_site(&o));
        let matched = acc_canonical == base_url
            || acc_key == base_url
            || acc_apex.as_deref() == Some(base_url)
            || alias_urls.iter().any(|alias| {
                alias == &acc_canonical
                    || alias == &acc_key
                    || acc_apex.as_deref().is_some_and(|a| alias == a)
            });
        if matched {
            state.model_sync.force(&account.id);
            triggered += 1;
        }
    }
    triggered
}

/// 匹配与指定 New API 站点关联的所有启用账号，立即唤醒倍率与模型价格同步。
async fn trigger_new_api_site_sync(state: &SharedState, base_url: &str) -> usize {
    let accounts = match state.store.list_accounts().await {
        Ok(accounts) => accounts,
        Err(error) => {
            tracing::warn!(%error, site = base_url, "保存 New API 站点凭据后读取账号列表失败，跳过即时同步触发");
            return 0;
        }
    };
    let site_norm = crate::storage::config::normalize_sub2api_site(base_url);
    let mut triggered = 0usize;
    for account in accounts {
        if !account.enabled || account.multiplier_mode != MultiplierMode::NewApi {
            continue;
        }
        let raw_mgmt = account.management_url().trim().trim_end_matches('/');
        let acc_norm = crate::storage::config::normalize_sub2api_site(raw_mgmt);
        let acc_apex = crate::multiplier::probe::derive_apex_origin(&acc_norm)
            .map(|o| crate::storage::config::normalize_sub2api_site(&o));
        let matched = raw_mgmt == base_url
            || acc_norm == site_norm
            || acc_apex.as_deref() == Some(site_norm.as_str());
        if matched {
            state.refresh.force(&account.id);
            state.model_sync.force(&account.id);
            triggered += 1;
        }
    }
    triggered
}

/// 定位已保存的 Sub2API 站点键：优先按精确规范键匹配（避免 `/proxy/v1/v1` 二次剥离），未命中时再按原始地址归一化。
async fn resolve_existing_sub2api_site_key(
    state: &SharedState,
    raw_url: &str,
) -> AdminResult<String> {
    let canonical = crate::storage::config::canonical_sub2api_site_key(raw_url);
    if state
        .store
        .sub2api_site(&canonical)
        .await
        .map_err(AdminError::internal)?
        .is_some()
    {
        return Ok(canonical);
    }
    Ok(crate::storage::config::normalize_sub2api_site(raw_url))
}

/// 测试已保存的 Sub2API 站点会话凭据（必要时自动调用 `/api/v1/auth/refresh` 续期并试拉 `/api/v1/model-plaza`）。
pub async fn test_sub2api_site(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<Sub2ApiSiteTestPayload>,
) -> AdminResult<Json<Value>> {
    let raw_url = payload.base_url.trim();
    if raw_url.is_empty() {
        return Err(AdminError::bad_request("管理地址不能为空"));
    }
    let base_url = resolve_existing_sub2api_site_key(&state, raw_url).await?;
    let allow_private = match payload.allow_private_network {
        Some(flag) => flag,
        None => {
            let accounts = state
                .store
                .list_accounts()
                .await
                .map_err(AdminError::internal)?;
            let site_record = state
                .store
                .sub2api_site(&base_url)
                .await
                .map_err(AdminError::internal)?;
            accounts.iter().any(|acc| {
                if !acc.allow_private_network {
                    return false;
                }
                let acc_key = crate::storage::config::normalize_sub2api_site(acc.management_url());
                acc_key == base_url
                    || crate::multiplier::probe::derive_apex_origin(&acc_key)
                        .map(|o| crate::storage::config::normalize_sub2api_site(&o))
                        .as_deref()
                        == Some(base_url.as_str())
                    || site_record
                        .as_ref()
                        .is_some_and(|rec| rec.alias_urls.iter().any(|alias| alias == &acc_key))
            })
        }
    };

    match crate::multiplier::sub2api_session::test_site_session(&state, &base_url, allow_private)
        .await
    {
        Ok((site, stats)) => {
            let triggered_accounts =
                trigger_sub2api_site_model_sync(&state, &site.base_url, &site.alias_urls).await;
            audit(&state, &admin, "test_sub2api_site", &base_url).await;
            Ok(Json(json!({
                "site": site,
                "groups": stats.groups,
                "models": stats.models,
                "per_call_models": stats.per_call_models,
                "source": stats.source,
                "triggered_accounts": triggered_accounts,
            })))
        }
        Err(error) => {
            audit_result(&state, &admin, "test_sub2api_site", &base_url, "failed").await;
            let text = crate::security::redact::text(&format!("{error:#}"));
            Err(AdminError::new(
                StatusCode::BAD_GATEWAY,
                format!("测试 Sub2API 站点会话失败：{text}"),
            ))
        }
    }
}

/// 删除 Sub2API 站点级登录会话凭据。
pub async fn delete_sub2api_site(
    State(state): State<SharedState>,
    admin: Admin,
    Query(query): Query<Sub2ApiSiteQuery>,
) -> AdminResult<StatusCode> {
    let base_url = resolve_existing_sub2api_site_key(&state, &query.base_url).await?;
    let deleted_gen = state
        .write_config(admin.revision, async |tx| -> AdminResult<Option<i64>> {
            tx.delete_sub2api_site(&base_url)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    if let Some(generation) = deleted_gen {
        state
            .runtime
            .sub2api_sessions
            .clear_pending_up_to(&base_url, generation);
    }
    state.runtime.sub2api_sessions.remove(&base_url);
    state.runtime.balances.invalidate_all();
    audit(&state, &admin, "delete_sub2api_site", &base_url).await;
    Ok(StatusCode::NO_CONTENT)
}

fn seal(state: &SharedState, plaintext: &str) -> AdminResult<Vec<u8>> {
    state
        .cipher
        .seal(plaintext.as_bytes())
        .map_err(AdminError::internal)
}

fn trimmed(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// 同组内账号名唯一（§4.2）——**这里只负责给出可读的报错**。
///
/// 正确性由 `idx_accounts_group_name` 这个部分唯一索引兜底（见 schema.sql）：
/// 它把"未分配之间允许重名"与"同组内必须唯一"同时表达了出来，表级
/// `UNIQUE (group_id, name)` 做不到。
///
/// 之所以还要在这里先查一遍：数据库抛出来的是"UNIQUE constraint failed"，
/// 管理员看不出是撞了哪个账号、该怎么办。由三个写入路径共用：新建、改名 /
/// 搬家、复制。`group_id` 为 `None`（未分配）时不参与唯一性。
async fn ensure_account_name_free(
    state: &SharedState,
    account_id: Option<&str>,
    group_id: Option<&str>,
    name: &str,
) -> AdminResult<()> {
    let Some(group_id) = group_id else {
        return Ok(());
    };
    let clash = state
        .store
        .list_accounts()
        .await
        .map_err(AdminError::internal)?
        .into_iter()
        .any(|other| {
            Some(other.id.as_str()) != account_id
                && other.group_id.as_deref() == Some(group_id)
                && other.name == name
        });
    if clash {
        return Err(AdminError::conflict(format!(
            "该分组里已经有叫「{name}」的账号，请先改账号名称，或换一个目标分组"
        )));
    }
    Ok(())
}

/// 把 "没传" 与 "显式传 null" 分开。
///
/// 常规的反序列化把两者都变成 `None`，于是"取消分组分配"永远无法表达——
/// PATCH 里字段缺省是"不改"，`null` 才是"改成没有"。这里包一层：字段缺失
/// → `None`，`null` → `Some(None)`，值 → `Some(Some(v))`。
fn double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: serde::Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Default)]
pub struct DeleteAccountQuery {
    /// 是否同时删除其他已分配分组内的同名账号；默认不删除。
    #[serde(default)]
    pub delete_same_name: bool,
    /// 可选并发防漂移校验：前端确认框预览到的源账号名称。
    #[serde(default)]
    pub expected_name: Option<String>,
    /// 可选并发防漂移校验：前端确认框预览到的源账号分组 ID。
    #[serde(default)]
    pub expected_group_id: Option<String>,
    /// 可选并发防漂移校验：逗号分隔的前端预览同名对端账号 ID 列表。
    #[serde(default)]
    pub expected_peer_ids: Option<String>,
}

#[derive(Deserialize)]
pub struct BatchAccountsInput {
    pub ids: Vec<String>,
    pub action: BatchAccountAction,
    /// `action == move_group` 时的目标分组 ID；省略或 `null`/空串表示取消分配（未分配）。
    #[serde(default)]
    pub group_id: Option<String>,
    /// `action == delete` 时是否同时删除其他已分配分组内的同名账号；默认不删除。
    #[serde(default)]
    pub delete_same_name: bool,
    /// `action == delete && delete_same_name` 时的可选并发防漂移校验：前端预览到的额外同名对端 ID 列表。
    #[serde(default)]
    pub expected_peer_ids: Option<Vec<String>>,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BatchAccountAction {
    Enable,
    Disable,
    SetBackup,
    UnsetBackup,
    MoveGroup,
    ClearFaults,
    Delete,
}

impl BatchAccountAction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Enable => "enable",
            Self::Disable => "disable",
            Self::SetBackup => "set_backup",
            Self::UnsetBackup => "unset_backup",
            Self::MoveGroup => "move_group",
            Self::ClearFaults => "clear_faults",
            Self::Delete => "delete",
        }
    }
}

pub async fn delete_account(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Query(query): Query<DeleteAccountQuery>,
) -> AdminResult<Response> {
    // 目标随账号级联删除；空出来的逻辑模型要在同一事务里清掉（§16.3）。
    let (deleted_ids, deleted_peers) = state
        .write_config(
            admin.revision,
            async |tx| -> AdminResult<(Vec<String>, Vec<SyncedAccountDto>)> {
                let tx_accounts = tx.list_accounts().await.map_err(AdminError::internal)?;
                let source = tx_accounts
                    .iter()
                    .find(|item| item.id == id)
                    .ok_or_else(|| AdminError::not_found("账号不存在"))?;

                let mut peer_dtos = Vec::new();
                let mut ids_to_delete = vec![source.id.clone()];
                if query.delete_same_name {
                    if let Some(expected) = query.expected_name.as_deref()
                        && expected != source.name
                    {
                        return Err(AdminError::conflict(
                            "delete_scope_changed: 源账号名称已被其他会话修改，请刷新预览后重新确认删除",
                        ));
                    }
                    if let Some(expected_gid) = query.expected_group_id.as_deref()
                        && source.group_id.as_deref() != Some(expected_gid)
                    {
                        return Err(AdminError::conflict(
                            "delete_scope_changed: 源账号所属分组已被其他会话修改，请刷新预览后重新确认删除",
                        ));
                    }
                    let peers: Vec<&Account> = if let Some(orig_gid) = source.group_id.as_deref() {
                        tx_accounts
                            .iter()
                            .filter(|other| {
                                other.id != source.id
                                    && other.group_id.is_some()
                                    && other.group_id.as_deref() != Some(orig_gid)
                                    && other.name == source.name
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    if let Some(raw_expected) = query.expected_peer_ids.as_deref() {
                        let expected_set: HashSet<&str> = raw_expected
                            .split(',')
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .collect();
                        let actual_set: HashSet<&str> =
                            peers.iter().map(|peer| peer.id.as_str()).collect();
                        if actual_set != expected_set {
                            return Err(AdminError::conflict(
                                "delete_scope_changed: 其他分组的同名账号列表已变化，请刷新预览后重新确认删除",
                            ));
                        }
                    }
                    if !peers.is_empty() {
                        let group_names: HashMap<String, String> = tx
                            .list_groups()
                            .await
                            .map_err(AdminError::internal)?
                            .into_iter()
                            .map(|g| (g.id, g.name))
                            .collect();
                        for peer in peers {
                            ids_to_delete.push(peer.id.clone());
                            let group_id = peer.group_id.clone().unwrap_or_default();
                            let group_name = group_names
                                .get(&group_id)
                                .cloned()
                                .unwrap_or_else(|| group_id.clone());
                            peer_dtos.push(SyncedAccountDto {
                                id: peer.id.clone(),
                                group_id,
                                group_name,
                                name: peer.name.clone(),
                            });
                        }
                    }
                }

                for target_id in &ids_to_delete {
                    if !tx
                        .delete_account(target_id)
                        .await
                        .map_err(AdminError::internal)?
                    {
                        return Err(AdminError::not_found("账号不存在"));
                    }
                }
                tx.delete_orphan_logical_models()
                    .await
                    .map_err(AdminError::internal)?;
                Ok((ids_to_delete, peer_dtos))
            },
        )
        .await?;
    for deleted_id in &deleted_ids {
        state.runtime.health.clear_account_faults(deleted_id);
        state.runtime.balances.invalidate(deleted_id);
        audit(&state, &admin, "delete_account", deleted_id).await;
    }
    if query.delete_same_name {
        Ok((
            StatusCode::OK,
            Json(json!({
                "deleted_ids": deleted_ids,
                "deleted_peers": deleted_peers,
            })),
        )
            .into_response())
    } else {
        Ok(StatusCode::NO_CONTENT.into_response())
    }
}

/// 账号列表批量操作：启停、备用角色、迁移分组、清除故障与批量删除（支持同名联动删除）。
pub async fn batch_accounts(
    State(state): State<SharedState>,
    admin: Admin,
    Json(input): Json<BatchAccountsInput>,
) -> AdminResult<Json<Value>> {
    let mut ids = Vec::with_capacity(input.ids.len());
    let mut seen = HashSet::with_capacity(input.ids.len());
    for raw in input.ids {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            ids.push(trimmed.to_string());
        }
    }
    if ids.is_empty() {
        return Err(AdminError::bad_request("请至少选择一个账号"));
    }
    if ids.len() > 1000 {
        return Err(AdminError::bad_request("单次批量操作最多支持 1000 个账号"));
    }

    match input.action {
        BatchAccountAction::ClearFaults => {
            let accounts = state
                .store
                .list_accounts()
                .await
                .map_err(AdminError::internal)?;
            let by_id: HashMap<&str, &Account> =
                accounts.iter().map(|a| (a.id.as_str(), a)).collect();
            for id in &ids {
                if !by_id.contains_key(id.as_str()) {
                    return Err(AdminError::not_found(
                        "部分选中的账号已不存在，请刷新后重试",
                    ));
                }
            }
            let targets = state
                .store
                .list_targets()
                .await
                .map_err(AdminError::internal)?;
            let selected_set: HashSet<&str> = ids.iter().map(String::as_str).collect();
            for id in &ids {
                state.runtime.health.clear_account_faults(id);
            }
            let mut cleared_targets = 0usize;
            for target in &targets {
                if selected_set.contains(target.account_id.as_str()) {
                    state.runtime.health.clear_target_faults(&target.id);
                    cleared_targets += 1;
                }
            }
            for id in &ids {
                audit(&state, &admin, "clear_account_faults", id).await;
            }
            let count = ids.len();
            Ok(Json(json!({
                "action": input.action.as_str(),
                "affected_ids": ids,
                "cleared_targets": cleared_targets,
                "notice": format!("已清除 {count} 个账号及 {cleared_targets} 个目标的冷却与故障状态"),
            })))
        }
        BatchAccountAction::Enable
        | BatchAccountAction::Disable
        | BatchAccountAction::SetBackup
        | BatchAccountAction::UnsetBackup => {
            let action = input.action;
            let updated_accounts = state
                .write_config(
                    admin.revision,
                    async |tx| -> AdminResult<Vec<(Account, bool)>> {
                        let tx_accounts = tx.list_accounts().await.map_err(AdminError::internal)?;
                        let by_id: HashMap<&str, &Account> =
                            tx_accounts.iter().map(|a| (a.id.as_str(), a)).collect();
                        let mut changed = Vec::with_capacity(ids.len());
                        for id in &ids {
                            let existing = by_id.get(id.as_str()).ok_or_else(|| {
                                AdminError::not_found("部分选中的账号已不存在，请刷新后重试")
                            })?;
                            let mut account = (*existing).clone();
                            let was_enabled = account.enabled;
                            match action {
                                BatchAccountAction::Enable => account.enabled = true,
                                BatchAccountAction::Disable => account.enabled = false,
                                BatchAccountAction::SetBackup => account.is_backup = true,
                                BatchAccountAction::UnsetBackup => account.is_backup = false,
                                _ => unreachable!(),
                            }
                            tx.update_account(&account, None)
                                .await
                                .map_err(|e| conflict_or_internal(e, "同一分组内账号名称已存在"))?;
                            discovery::reconcile_in_tx(tx, &account, account.auto_sync)
                                .await
                                .map_err(AdminError::internal)?;
                            changed.push((account, was_enabled));
                        }
                        Ok(changed)
                    },
                )
                .await?;
            let affected_ids: Vec<String> = updated_accounts
                .iter()
                .map(|(account, _)| account.id.clone())
                .collect();
            for (account, was_enabled) in &updated_accounts {
                state.runtime.balances.invalidate(&account.id);
                audit(&state, &admin, "update_account", &account.id).await;
                kick_multiplier_refresh(&state, account);
                if !was_enabled && account.enabled {
                    kick_model_sync(&state, account);
                }
            }
            let count = affected_ids.len();
            let notice = match action {
                BatchAccountAction::Enable => format!("已启用 {count} 个账号"),
                BatchAccountAction::Disable => format!("已停用 {count} 个账号"),
                BatchAccountAction::SetBackup => format!("已将 {count} 个账号设为分组备用"),
                BatchAccountAction::UnsetBackup => format!("已将 {count} 个账号恢复为正常调度"),
                _ => unreachable!(),
            };
            Ok(Json(json!({
                "action": action.as_str(),
                "affected_ids": affected_ids,
                "notice": notice,
            })))
        }
        BatchAccountAction::MoveGroup => {
            let target_group_id = input
                .group_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let (moved_accounts, target_group_name) = state
                .write_config(
                    admin.revision,
                    async |tx| -> AdminResult<(Vec<Account>, Option<String>)> {
                        let target_group_name = if let Some(gid) = target_group_id.as_deref() {
                            let groups = tx.list_groups().await.map_err(AdminError::internal)?;
                            let group = groups
                                .into_iter()
                                .find(|g| g.id == gid)
                                .ok_or_else(|| AdminError::not_found("目标分组不存在"))?;
                            Some(group.name)
                        } else {
                            None
                        };
                        let tx_accounts = tx.list_accounts().await.map_err(AdminError::internal)?;
                        let by_id: HashMap<&str, &Account> =
                            tx_accounts.iter().map(|a| (a.id.as_str(), a)).collect();
                        let selected_set: HashSet<&str> = ids.iter().map(String::as_str).collect();
                        let mut selected = Vec::with_capacity(ids.len());
                        for id in &ids {
                            let existing = by_id.get(id.as_str()).ok_or_else(|| {
                                AdminError::not_found("部分选中的账号已不存在，请刷新后重试")
                            })?;
                            selected.push((*existing).clone());
                        }
                        if let Some(gid) = target_group_id.as_deref() {
                            let mut incoming_names = HashSet::new();
                            for account in &selected {
                                if !incoming_names.insert(account.name.as_str()) {
                                    return Err(AdminError::conflict(format!(
                                        "所选账号中存在多个名为「{}」的账号，同一分组内不能重名",
                                        account.name
                                    )));
                                }
                            }
                            for existing in &tx_accounts {
                                if !selected_set.contains(existing.id.as_str())
                                    && existing.group_id.as_deref() == Some(gid)
                                    && incoming_names.contains(existing.name.as_str())
                                {
                                    return Err(AdminError::conflict(format!(
                                        "目标分组已存在同名账号「{}」，无法迁入",
                                        existing.name
                                    )));
                                }
                            }
                        }
                        let mut moved = Vec::new();
                        for mut account in selected {
                            if account.group_id == target_group_id {
                                continue;
                            }
                            account.group_id = target_group_id.clone();
                            tx.update_account(&account, None)
                                .await
                                .map_err(|e| conflict_or_internal(e, "同一分组内账号名称已存在"))?;
                            discovery::default_select_in_tx(tx, &account)
                                .await
                                .map_err(AdminError::internal)?;
                            discovery::reconcile_in_tx(tx, &account, account.auto_sync)
                                .await
                                .map_err(AdminError::internal)?;
                            moved.push(account);
                        }
                        tx.delete_orphan_logical_models()
                            .await
                            .map_err(AdminError::internal)?;
                        Ok((moved, target_group_name))
                    },
                )
                .await?;
            let affected_ids: Vec<String> = moved_accounts.iter().map(|a| a.id.clone()).collect();
            for account in &moved_accounts {
                state.runtime.balances.invalidate(&account.id);
                audit(&state, &admin, "move_account", &account.id).await;
                kick_multiplier_refresh(&state, account);
                kick_model_sync(&state, account);
            }
            let moved_count = affected_ids.len();
            let notice = match (target_group_name, moved_count) {
                (Some(name), 0) => format!("所选账号均已在分组「{name}」，无需迁移"),
                (Some(name), n) => format!("已将 {n} 个账号迁入分组「{name}」"),
                (None, 0) => "所选账号均已处于未分配状态".to_string(),
                (None, n) => format!("已取消 {n} 个账号的分组分配"),
            };
            Ok(Json(json!({
                "action": input.action.as_str(),
                "affected_ids": affected_ids,
                "moved_count": moved_count,
                "notice": notice,
            })))
        }
        BatchAccountAction::Delete => {
            let delete_same_name = input.delete_same_name;
            let expected_peer_ids = input.expected_peer_ids;
            let (deleted_ids, deleted_peers) = state
                .write_config(
                    admin.revision,
                    async |tx| -> AdminResult<(Vec<String>, Vec<SyncedAccountDto>)> {
                        let tx_accounts = tx.list_accounts().await.map_err(AdminError::internal)?;
                        let by_id: HashMap<&str, &Account> =
                            tx_accounts.iter().map(|a| (a.id.as_str(), a)).collect();
                        let selected_set: HashSet<&str> = ids.iter().map(String::as_str).collect();
                        let mut selected_accounts = Vec::with_capacity(ids.len());
                        for id in &ids {
                            let existing = by_id.get(id.as_str()).ok_or_else(|| {
                                AdminError::not_found("部分选中的账号已不存在，请刷新后重试")
                            })?;
                            selected_accounts.push(*existing);
                        }

                        let mut ids_to_delete = ids.clone();
                        let mut peer_dtos = Vec::new();
                        if delete_same_name {
                            let mut peer_accounts = Vec::new();
                            let mut peer_seen = HashSet::new();
                            for other in &tx_accounts {
                                if selected_set.contains(other.id.as_str()) {
                                    continue;
                                }
                                let Some(other_gid) = other.group_id.as_deref() else {
                                    continue;
                                };
                                let matches_selected = selected_accounts.iter().any(|src| {
                                    src.group_id
                                        .as_deref()
                                        .is_some_and(|src_gid| src_gid != other_gid)
                                        && src.name == other.name
                                });
                                if matches_selected && peer_seen.insert(other.id.as_str()) {
                                    peer_accounts.push(other);
                                }
                            }
                            if let Some(expected) = expected_peer_ids.as_ref() {
                                let expected_set: HashSet<&str> = expected
                                    .iter()
                                    .map(String::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .collect();
                                let actual_set: HashSet<&str> =
                                    peer_accounts.iter().map(|p| p.id.as_str()).collect();
                                if actual_set != expected_set {
                                    return Err(AdminError::conflict(
                                        "delete_scope_changed: 其他分组的同名账号列表已变化，请刷新预览后重新确认删除",
                                    ));
                                }
                            }
                            if !peer_accounts.is_empty() {
                                let group_names: HashMap<String, String> = tx
                                    .list_groups()
                                    .await
                                    .map_err(AdminError::internal)?
                                    .into_iter()
                                    .map(|g| (g.id, g.name))
                                    .collect();
                                for peer in peer_accounts {
                                    ids_to_delete.push(peer.id.clone());
                                    let group_id = peer.group_id.clone().unwrap_or_default();
                                    let group_name = group_names
                                        .get(&group_id)
                                        .cloned()
                                        .unwrap_or_else(|| group_id.clone());
                                    peer_dtos.push(SyncedAccountDto {
                                        id: peer.id.clone(),
                                        group_id,
                                        group_name,
                                        name: peer.name.clone(),
                                    });
                                }
                            }
                        }

                        for target_id in &ids_to_delete {
                            if !tx
                                .delete_account(target_id)
                                .await
                                .map_err(AdminError::internal)?
                            {
                                return Err(AdminError::not_found("账号不存在"));
                            }
                        }
                        tx.delete_orphan_logical_models()
                            .await
                            .map_err(AdminError::internal)?;
                        Ok((ids_to_delete, peer_dtos))
                    },
                )
                .await?;
            for deleted_id in &deleted_ids {
                state.runtime.health.clear_account_faults(deleted_id);
                state.runtime.balances.invalidate(deleted_id);
                audit(&state, &admin, "delete_account", deleted_id).await;
            }
            let selected_count = ids.len();
            let peer_count = deleted_peers.len();
            let notice = if peer_count > 0 {
                format!(
                    "已删除 {selected_count} 个账号，并同步删除其他分组内 {peer_count} 个同名账号"
                )
            } else {
                format!("已删除 {selected_count} 个账号")
            };
            Ok(Json(json!({
                "action": input.action.as_str(),
                "affected_ids": deleted_ids,
                "deleted_ids": deleted_ids,
                "deleted_peers": deleted_peers,
                "notice": notice,
            })))
        }
    }
}

// -------------------------------------------------------------- 逻辑模型

#[derive(Serialize)]
pub struct LogicalModelDto {
    pub id: String,
    pub group_id: String,
    pub name: String,
    pub enabled: bool,
    /// 模型级按次单价上限（`null` 表示继承分组级上限）。
    pub call_price_limit: Option<Multiplier>,
    /// 生效的按次单价上限（模型级覆盖分组级）。
    pub effective_call_price_limit: Option<Multiplier>,
    pub dispatch_targets: usize,
    /// 搜索、筛选和模型管理只需要映射关系，不必加载评分和全部动态状态。
    pub targets: Vec<TargetRef>,
    /// 是否会出现在 `/v1/models` 中。
    pub listed: bool,
}

#[derive(Deserialize)]
pub struct LogicalModelPatch {
    /// 传非空数值/字符串设置模型级按次单价上限；传 `""` 或 `null` 清空恢复继承分组上限。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub call_price_limit: Option<serde_json::Value>,
}

/// 更新逻辑模型配置（当前支持设置/清空模型级独立按次单价上限）。
pub async fn update_logical_model(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(patch): Json<LogicalModelPatch>,
) -> AdminResult<Json<LogicalModelDto>> {
    let call_limit_patch = parse_call_price_patch(patch.call_price_limit.as_ref())?;
    let (group_id, model_name) = {
        let config = state.config.current();
        config
            .groups
            .iter()
            .find_map(|g| {
                g.models
                    .values()
                    .find(|m| m.model.id == id)
                    .map(|m| (g.group.id.clone(), m.model.name.clone()))
            })
            .ok_or_else(|| AdminError::not_found("逻辑模型不存在"))?
    };
    if let Some(new_limit) = call_limit_patch {
        state
            .write_config(admin.revision, async |tx| -> AdminResult<()> {
                let updated = tx
                    .update_logical_model_call_price_limit(&id, new_limit)
                    .await
                    .map_err(AdminError::internal)?;
                if !updated {
                    return Err(AdminError::not_found("逻辑模型不存在"));
                }
                Ok(())
            })
            .await?;
        audit(&state, &admin, "update_logical_model", &id).await;
    }
    let config = state.config.current();
    let group_view = config
        .group_by_id(&group_id)
        .ok_or_else(|| AdminError::not_found("逻辑模型所属分组不存在"))?;
    let view = group_view
        .models
        .get(&model_name)
        .ok_or_else(|| AdminError::not_found("逻辑模型不存在"))?;
    let model = &view.model;
    let listed = crate::gateway::models::listable_model_names_by_model(&state, group_view)
        .contains_key(&model.name);
    Ok(Json(LogicalModelDto {
        id: model.id.clone(),
        group_id: model.group_id.clone(),
        name: model.name.clone(),
        enabled: model.enabled,
        call_price_limit: model.call_price_limit,
        effective_call_price_limit: model.effective_call_price_limit(&group_view.group),
        dispatch_targets: view.targets.len(),
        listed,
        targets: view
            .targets
            .iter()
            .map(|t| TargetRef {
                id: t.target.id.clone(),
                account_id: t.account.id.clone(),
                upstream_model: t.target.upstream_model.clone(),
            })
            .collect(),
    }))
}

#[derive(Serialize)]
pub struct TargetRef {
    id: String,
    account_id: String,
    upstream_model: String,
}

/// 分组内可以从上游目录里挑的模型名（§6.5，创建逻辑模型时的下拉选择）。
pub async fn group_available_models(
    State(state): State<SharedState>,
    _: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    find_group(&state, &id).await?;
    let rows = state
        .store
        .group_available_models(&id)
        .await
        .map_err(AdminError::internal)?;
    let mut grouped: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for (public_name, account_name) in rows {
        grouped.entry(public_name).or_default().push(account_name);
    }
    Ok(Json(json!({
        "models": grouped
            .into_iter()
            .map(|(public_name, accounts)| json!({
                "public_name": public_name,
                "accounts": accounts,
            }))
            .collect::<Vec<_>>()
    })))
}

pub async fn list_logical_models(
    State(state): State<SharedState>,
    _: Admin,
    Query(page): Query<Pagination>,
) -> AdminResult<Json<Value>> {
    let config = state.config.current();
    let mut models: Vec<_> = config
        .groups
        .iter()
        .flat_map(|group| group.models.values())
        .collect();
    models.sort_unstable_by_key(|view| (view.model.created_at, &view.model.id));
    let total = models.len();
    let (limit, offset) = page.resolve();
    let mut listed_by_group = HashMap::new();
    let data: Vec<_> = models
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|view| {
            let model = &view.model;
            let listed = listed_by_group
                .entry(&model.group_id)
                .or_insert_with(|| {
                    config
                        .group_by_id(&model.group_id)
                        .map(|g| crate::gateway::models::listable_model_names_by_model(&state, g))
                        .unwrap_or_default()
                })
                .contains_key(&model.name);
            LogicalModelDto {
                id: model.id.clone(),
                group_id: model.group_id.clone(),
                name: model.name.clone(),
                enabled: model.enabled,
                call_price_limit: model.call_price_limit,
                effective_call_price_limit: config
                    .group_by_id(&model.group_id)
                    .and_then(|g| model.effective_call_price_limit(&g.group)),
                dispatch_targets: view.targets.len(),
                listed,
                targets: view
                    .targets
                    .iter()
                    .map(|t| TargetRef {
                        id: t.target.id.clone(),
                        account_id: t.account.id.clone(),
                        upstream_model: t.target.upstream_model.clone(),
                    })
                    .collect(),
            }
        })
        .collect();
    Ok(Json(
        json!({"data": data, "total": total, "limit": limit, "offset": offset}),
    ))
}

// -------------------------------------------------------------- 调度目标

#[derive(Serialize)]
pub struct TargetDto {
    pub id: String,
    pub logical_model_id: String,
    pub account_id: String,
    pub upstream_model: String,
    /// 实际生效的优先级：统一来自账号默认人工优先级（§9.2 修订）。
    pub priority: i32,
    /// 所属账号是否为分组备用账号。
    pub is_backup: bool,
    pub limits: Limits,
    /// 账号默认值与目标覆盖合并后的实际限制。
    pub effective_limits: Limits,
    pub enabled: bool,
    /// 运行状态：`active` / `cooldown` / `half_open` / …（§12.2）。
    pub status: &'static str,
    /// 冷却剩余秒数。
    pub cooldown_secs: Option<u64>,
    pub inflight: u32,
    /// 所属账号跨模型聚合的当前在途请求数，用于解释实时并发削峰阻尼。
    pub account_inflight: u32,
    /// 综合评分与五个分维得分。权重调错时靠这一列自我诊断（§6.9）。
    pub score: Option<ScoreDto>,
    /// 首字延迟的当前 EWMA（毫秒）；一项样本都没采到时为 None（§6.5）。
    pub first_token_ms: Option<f64>,
    /// 输出速度的当前 EWMA（token/秒）；没数据时为 None（§6.5）。
    pub output_tps: Option<f64>,
    /// 非流式总延迟的当前 EWMA（毫秒），作为首字的补充（§6.5）。
    pub total_ms: Option<f64>,
    /// 上面三列背后的样本口径；一个样本都没有时为 None。
    pub stats: Option<TargetStatsDto>,
    /// 暂停原因：有则给出可读原因，正常参与调度时为 None（§6.5）。
    pub pause_reason: Option<String>,
    /// 层内实时预计分配比例（0-1），已计入在途并发削峰阻尼。
    pub share: f64,
    /// 扣除在途并发阻尼之前的理论基准分配比例（0-1），用于与实时 `share` 对比。
    pub base_share: f64,
    /// 原始缓存命中率 EWMA（0-1）；从没采到过时为 None。0 是真实取值，不是没数据。
    pub cache_hit_rate: Option<f64>,
    /// 最近故障诊断（熔断器直接提供，无需跳转请求页翻查）。
    pub last_error_code: Option<String>,
    pub last_upstream_status: Option<u16>,
    pub last_error_at: Option<i64>,
    pub consecutive_failures: u32,
    pub cooldown_level: u32,
    /// 上游 API 拉取的按次基准单价（未乘有效倍率）。
    pub upstream_call_price: Option<Multiplier>,
    /// 管理员手动设定的按次基准单价（优先于 `upstream_call_price`）。
    pub manual_call_price: Option<Multiplier>,
    /// 生效的按次基准单价（`manual_call_price ?? upstream_call_price`）。
    pub base_call_price: Option<Multiplier>,
    /// 结合当前有效倍率折算后的实际按次单价（`基准按次价 × 有效倍率`）。
    pub effective_call_price: Option<Multiplier>,
    /// 按次单价来源：`"manual"` / `"upstream"` / `None`。
    pub call_price_source: Option<&'static str>,
    /// 生效的分档按次单价（已乘账号有效倍率；手动覆盖价时为空表）。
    pub call_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    /// 视频按秒基准单价（未乘有效倍率）。
    pub video_per_sec: Option<Multiplier>,
    /// 生效的视频按秒单价（已乘账号有效倍率）。
    pub effective_video_per_sec: Option<Multiplier>,
    /// 生效的视频分辨率分档按秒单价（已乘账号有效倍率）。
    pub video_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    /// 若被按次上限或下游定价门控拦截，返回具体可读原因。
    pub price_block_reason: Option<String>,
    /// 若静态放行但某些高档位（如 4K / 1080p）存在倒挂风险，返回提示文案。
    pub tier_risk_notice: Option<String>,
    /// 命中的下游 Sub2API 模型有效按次售价（已乘下游倍率并向下取整）。
    pub downstream_call_price: Option<Multiplier>,
    /// 命中的下游 Sub2API 模型分档有效按次售价（已乘下游倍率并向下取整）。
    pub downstream_call_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    /// 命中的下游 Sub2API 模型有效视频按秒售价（已乘下游倍率并向下取整）。
    pub downstream_video_per_sec: Option<Multiplier>,
    /// 命中的下游 Sub2API 模型视频分辨率分档有效售价（已乘下游倍率并向下取整）。
    pub downstream_video_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    /// Token 计费价格来源：`"manual"` / `"upstream"` / `None`。
    pub token_price_source: Option<&'static str>,
    /// 生效的上游 Token 基准单价（每百万 Token，未乘倍率）。
    pub base_input_price: Option<Multiplier>,
    pub base_output_price: Option<Multiplier>,
    pub base_cache_read_price: Option<Multiplier>,
    pub base_cache_write_price: Option<Multiplier>,
    /// 结合当前有效倍率与汇率折算后的上游 Token 实付单价（USD/MTok，折后）。
    pub effective_input_price: Option<Multiplier>,
    pub effective_output_price: Option<Multiplier>,
    pub effective_cache_read_price: Option<Multiplier>,
    pub effective_cache_write_price: Option<Multiplier>,
    /// 命中的下游 Sub2API 模型有效 Token 售价（USD/MTok，已乘下游倍率并向下取整）。
    pub downstream_input_price: Option<Multiplier>,
    pub downstream_output_price: Option<Multiplier>,
    pub downstream_cache_read_price: Option<Multiplier>,
    pub downstream_cache_write_price: Option<Multiplier>,
    /// 官方基准价（USD/MTok，来自 `models.dev` 或内置国模锚点）。
    pub official_input_price: Option<Multiplier>,
    pub official_output_price: Option<Multiplier>,
    pub official_cache_read_price: Option<Multiplier>,
    pub official_cache_write_price: Option<Multiplier>,
    pub official_price_source: Option<&'static str>,
    pub official_matched_model: Option<String>,
    /// 模型级媒体端点能力覆盖（`null` 表示继承账号级配置）。
    pub media_capabilities: Option<MediaCapabilities>,
    /// 生效的媒体端点能力集合（模型级优先于账号级）。
    pub effective_media_capabilities: Option<MediaCapabilities>,
}

/// 分维得分。流式与非流式分开统计，这里给出该模型下样本更多的那一份。
#[derive(Serialize, Clone)]
pub struct ScoreDto {
    pub total: f64,
    pub multiplier: f64,
    pub reliability: f64,
    pub first_token: f64,
    pub throughput: f64,
    /// 缓存命中率得分（0-1）。上游从没上报过缓存用量时是中性分。
    pub cache_hit: f64,
    /// 该目标在这个评分维度上的**有效**样本量（时间衰减后）。
    pub effective_samples: f64,
    /// 仅统计成功请求的**有效性能样本量**（与总有效样本量分离）。
    pub effective_perf_samples: f64,
    /// 判定"可信"的有效样本量门槛，由后端下发（§9.4）。
    pub warm_threshold: f64,
    /// 这个目标此刻的探索口粮（基础探活保底 + UCB 冷启动额外权重）。
    pub exploration: f64,
    /// Softmax 核心权重 `exp(β·(score - s_max))`。
    pub core_weight: f64,
    /// 层内抽签权重（`core_weight + exploration`），与调度器同一公式。
    pub draw_weight: f64,
    /// 实时在途并发阻尼系数（0-1；1.0 表示未触发并发削峰）。
    pub inflight_damping: f64,
    /// 乘法可靠度软门控系数（可靠度 ≥ 0.75 或样本 < 3 时为 1.0）。
    pub reliability_gate: f64,
    /// 过期倍率降权系数（未过期为 1.0，过期为 0.8）。
    pub stale_penalty: f64,
    /// 是否已因高失败率进入劣质探活档（有效样本 ≥ 3 且成功率 < 50%）。
    pub degraded: bool,
    pub samples: u64,
    /// 有效样本不足门槛时性能各维用的是保守中性分（§9.4）。
    pub warm: bool,
    /// 成功性能样本是否已达热身门槛。
    pub perf_warm: bool,
    /// 延迟长尾抖动（MAD EWMA，毫秒）与计分实际采用的有效延迟（mean + 0.5·dev）。
    pub first_token_dev_ms: Option<f64>,
    pub total_dev_ms: Option<f64>,
    pub effective_first_token_ms: Option<f64>,
    pub effective_total_ms: Option<f64>,
    /// 当前生效的延迟评分口径：`first_token` / `total` / `none`。
    pub latency_mode: &'static str,
    /// 成本维度的计分基准：`"per_call"`（按有效单次价格）或 `"multiplier"`（按有效倍率）。
    pub pricing_basis: &'static str,
    /// 按次价格分是否叠加了生效按次单价上限（50% 上限余量 + 50% 同层比价）。
    pub has_call_price_limit: bool,
    /// 当前真正参与总分动态归一化的性能维度。
    pub active_dimensions: ActiveDimensionsDto,
    /// 静态权重贡献（得分 × 配置权重 ÷ 100，保持向后兼容）。
    pub contribution: ScoreContributionDto,
    /// Scoring v2 动态归一化后的真实加权贡献（各活跃维度之和即门控前总分）。
    pub effective_contribution: ScoreContributionDto,
}

#[derive(Serialize, Clone, Copy)]
pub struct ActiveDimensionsDto {
    pub latency: bool,
    pub throughput: bool,
    pub cache_hit: bool,
}

/// 分维加权贡献（§6.5）。
#[derive(Serialize, Clone, Copy)]
pub struct ScoreContributionDto {
    pub multiplier: f64,
    pub reliability: f64,
    pub first_token: f64,
    pub throughput: f64,
    pub cache_hit: f64,
}

/// 「首字 / 速度」两列背后的样本口径（§6.5）。
///
/// 与 `score` 的口径可能不同：评分统一用模型级维度保证跨行可比，而这两列是
/// 原始测量值，逐目标取它自己样本最多的维度，免得"有数据的账号显示不出来"。
#[derive(Serialize, Clone, Copy)]
pub struct TargetStatsDto {
    /// 该目标在这个维度上采到的**累计**样本条数。
    pub samples: u64,
    /// 时间衰减后的有效样本量（§9.4 修订）。界面显示它，因为它才是评分
    /// 真正采信的那个数字；陈旧的累计条数会高估可信度。
    pub effective_samples: f64,
    /// 判定"可信"的有效样本量门槛。由后端下发，界面不得写死——否则调参之后
    /// 界面会开始说谎（§9.4）。
    pub warm_threshold: f64,
    /// 有效样本量是否已够门槛；不够时数字只作参考（§9.4）。
    pub warm: bool,
    /// 这些样本来自哪种下游协议。
    pub protocol: Protocol,
    /// 是否流式请求的样本。
    pub streaming: bool,
}

fn target_dto(
    state: &SharedState,
    config: &crate::config::RuntimeConfig,
    rows: &HashMap<&str, TargetRow<'_>>,
    target: &DispatchTarget,
) -> TargetDto {
    let now = crate::storage::now_unix();
    let row = rows.get(target.id.as_str());
    let view = row.and_then(|row| row.view);
    // 首字 / 速度三列走该目标自己的样本；没有行（理论上不该发生）时是空统计。
    let stats = row.map(|row| row.stats).unwrap_or_default();

    let (priority, effective_limits) = view
        .map(|view| (view.priority, view.limits()))
        .unwrap_or((0, target.limits));
    // 状态统一走 effective_target_status（§12.2），这里不再单独算一遍健康状态。
    let health = state.runtime.health.target(&target.id);
    let account_inflight = state.runtime.health.account(&target.account_id).inflight();
    let diag = health.diagnostics();
    let group_view = view
        .and_then(|view| view.account.group_id.as_deref())
        .and_then(|id| config.group_by_id(id));
    let logical_model_name = group_view.and_then(|gv| {
        gv.models
            .values()
            .find(|m| m.model.id == target.logical_model_id)
            .map(|m| m.model.name.as_str())
    });
    let (
        status,
        upstream_call_price,
        manual_call_price,
        base_call_price,
        effective_call_price,
        call_price_source,
        call_price_tiers,
        video_per_sec,
        effective_video_per_sec,
        video_price_tiers,
        price_block_reason,
        tier_risk_notice,
    ) = match view {
        Some(view) => {
            let limit = group_view
                .map(|group| group.group.multiplier_limit)
                .unwrap_or(crate::domain::Multiplier::ONE);
            let eff_mult = state
                .runtime
                .multipliers
                .view()
                .effective(&view.account, limit, now)
                .value;
            let (base_price, price_src) = match view.base_call_price() {
                Some((price, src)) => (Some(price), Some(src.as_str())),
                None => (None, None),
            };
            let logical_model_ref = group_view
                .zip(logical_model_name)
                .and_then(|(gv, name)| gv.models.get(name))
                .map(|mv| &mv.model);
            let status = match (group_view, logical_model_name) {
                (Some(gv), Some(model_name)) => effective_target_status_for_model(
                    state,
                    &gv.group,
                    logical_model_ref,
                    model_name,
                    view,
                ),
                _ => {
                    let fallback = Group {
                        id: view.account.group_id.clone().unwrap_or_default(),
                        name: String::new(),
                        key_prefix: String::new(),
                        key_digest_hex: String::new(),
                        multiplier_limit: limit,
                        weights: crate::domain::SchedulingWeights::default(),
                        queue_capacity: 0,
                        max_wait_secs: 0,
                        allow_degrade: true,
                        allow_managed_background: false,
                        downstream_group_id: None,
                        downstream_group_name: None,
                        enforce_downstream_price: false,
                        call_price_limit: None,
                        per_call_lowest_price_first: false,
                        created_at: OffsetDateTime::UNIX_EPOCH,
                    };
                    effective_target_status(state, &fallback, "", view)
                }
            };
            let eff_tiers: std::collections::BTreeMap<String, Multiplier> =
                if view.manual_call_price.is_some() {
                    std::collections::BTreeMap::new()
                } else {
                    view.upstream_price
                        .call_price_tiers
                        .iter()
                        .map(|(k, v)| (k.clone(), v.mul_ceil(eff_mult)))
                        .collect()
                };
            let eff_video_tiers: std::collections::BTreeMap<String, Multiplier> = view
                .upstream_price
                .video_price_tiers
                .iter()
                .map(|(k, v)| (k.clone(), v.mul_ceil(eff_mult)))
                .collect();
            let eff_video_sec = view
                .upstream_price
                .video_per_sec
                .map(|v| v.mul_ceil(eff_mult));
            let price_block_reason = if matches!(
                status,
                "call_price_exceeded" | "downstream_price_exceeded" | "downstream_missing_price"
            ) {
                multiplier_pause_reason(
                    state,
                    group_view.map(|gv| &gv.group),
                    logical_model_ref,
                    logical_model_name,
                    Some(view),
                )
            } else {
                None
            };
            let tier_risk_notice = if price_block_reason.is_none()
                && let (Some(gv), Some(model_name)) = (group_view, logical_model_name)
            {
                state
                    .runtime
                    .downstream
                    .view()
                    .evaluate_tier_risks(&gv.group, view, model_name, eff_mult, now)
            } else {
                None
            };
            (
                status,
                view.upstream_call_price,
                view.manual_call_price,
                base_price,
                base_price.map(|base| base.mul_ceil(eff_mult)),
                price_src,
                eff_tiers,
                view.upstream_price.video_per_sec,
                eff_video_sec,
                eff_video_tiers,
                price_block_reason,
                tier_risk_notice,
            )
        }
        None => (
            "active",
            None,
            None,
            None,
            None,
            None,
            std::collections::BTreeMap::new(),
            None,
            None,
            std::collections::BTreeMap::new(),
            None,
            None,
        ),
    };

    let down_view = state.runtime.downstream.view();
    let cny_per_usd = down_view.snapshot().cny_per_usd;
    let downstream_sell = match (view, group_view, logical_model_name) {
        (Some(view), Some(gv), Some(model_name)) => {
            down_view.display_sell_quote(&gv.group, model_name, &view.target.upstream_model, now)
        }
        _ => None,
    };
    let (
        downstream_call_price,
        downstream_call_price_tiers,
        downstream_video_per_sec,
        downstream_video_price_tiers,
        downstream_input_price,
        downstream_output_price,
        downstream_cache_read_price,
        downstream_cache_write_price,
    ) = match downstream_sell {
        Some(sell) => (
            sell.call_price,
            sell.call_price_tiers,
            sell.video_per_sec,
            sell.video_price_tiers,
            sell.input_per_mtok,
            sell.output_per_mtok,
            sell.cache_read_per_mtok,
            sell.cache_write_per_mtok,
        ),
        None => (
            None,
            std::collections::BTreeMap::new(),
            None,
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        ),
    };
    let (
        token_price_source,
        base_input_price,
        base_output_price,
        base_cache_read_price,
        base_cache_write_price,
        effective_input_price,
        effective_output_price,
        effective_cache_read_price,
        effective_cache_write_price,
    ) = match view {
        Some(view) if view.has_any_token_price() => {
            let token_limit = match (group_view, logical_model_name) {
                (Some(gv), Some(model_name)) => down_view
                    .effective_multiplier_limit_for_target(&gv.group, view, model_name, now),
                (Some(gv), None) => gv.group.multiplier_limit,
                (None, _) => Multiplier::ONE,
            };
            let eff_mult = state
                .runtime
                .multipliers
                .view()
                .effective(&view.account, token_limit, now)
                .value;
            let resolve = |dim: Option<(Multiplier, &str, bool)>| {
                let Some((base, cur, _)) = dim else {
                    return (None, None);
                };
                let eff = crate::downstream::convert_cost_to_usd(
                    base.mul_ceil(eff_mult),
                    cur,
                    cny_per_usd,
                );
                (Some(base), eff)
            };
            let (b_in, e_in) = resolve(view.effective_token_input());
            let (b_out, e_out) = resolve(view.effective_token_output());
            let (b_cr, e_cr) = resolve(view.effective_token_cache_read());
            let (b_cw, e_cw) = resolve(view.effective_token_cache_write());
            let src = if view.manual_token_prices.is_any_set() {
                Some("manual")
            } else {
                Some("upstream")
            };
            (src, b_in, b_out, b_cr, b_cw, e_in, e_out, e_cr, e_cw)
        }
        _ => (None, None, None, None, None, None, None, None, None),
    };

    let official_usd = match logical_model_name {
        Some(name) => state
            .runtime
            .official_pricing
            .lookup_usd(&[name, &target.upstream_model], cny_per_usd),
        None => state
            .runtime
            .official_pricing
            .lookup_usd(&[&target.upstream_model], cny_per_usd),
    };
    let (
        official_input_price,
        official_output_price,
        official_cache_read_price,
        official_cache_write_price,
        official_price_source,
        official_matched_model,
    ) = match official_usd {
        Some(o) => (
            o.input_per_mtok,
            o.output_per_mtok,
            o.cache_read_per_mtok,
            o.cache_write_per_mtok,
            Some(o.source),
            Some(o.matched_model),
        ),
        None => (None, None, None, None, None, None),
    };

    TargetDto {
        id: target.id.clone(),
        logical_model_id: target.logical_model_id.clone(),
        account_id: target.account_id.clone(),
        upstream_model: target.upstream_model.clone(),
        priority,
        is_backup: view.is_some_and(|view| view.account.is_backup),
        limits: target.limits,
        effective_limits,
        enabled: target.enabled,
        status,
        cooldown_secs: health
            .cooldown_remaining(tokio::time::Instant::now())
            .map(|d| d.as_secs()),
        inflight: health.inflight(),
        account_inflight,
        score: row.and_then(|row| row.score.clone()),
        first_token_ms: ewma_metric(&stats, |value| value.first_token_ms),
        output_tps: ewma_metric(&stats, |value| value.output_tps),
        total_ms: ewma_metric(&stats, |value| value.total_ms),
        stats: row
            .and_then(|row| row.stats_dimension)
            .map(|dimension| TargetStatsDto {
                samples: stats.samples,
                effective_samples: stats.effective_samples(now),
                warm_threshold: crate::routing::score::MIN_SAMPLES as f64,
                warm: stats.is_warm(now),
                protocol: dimension.protocol,
                streaming: dimension.streaming,
            }),
        pause_reason: row.map(|row| row.pause_reason.clone()).unwrap_or_else(|| {
            let logical_model_ref = group_view
                .zip(logical_model_name)
                .and_then(|(gv, name)| gv.models.get(name))
                .map(|mv| &mv.model);
            pause_reason(
                state,
                group_view.map(|gv| &gv.group),
                logical_model_ref,
                logical_model_name,
                target,
                view,
            )
        }),
        share: row.map_or(0.0, |row| round4(row.share)),
        base_share: row.map_or(0.0, |row| round4(row.base_share)),
        cache_hit_rate: (stats.cache_samples > 0).then_some(stats.cache_hit),
        last_error_code: diag.last_error_code,
        last_upstream_status: diag.last_upstream_status,
        last_error_at: diag.last_error_at,
        consecutive_failures: diag.consecutive_failures,
        cooldown_level: diag.cooldown_level,
        upstream_call_price,
        manual_call_price,
        base_call_price,
        effective_call_price,
        call_price_source,
        call_price_tiers,
        video_per_sec,
        effective_video_per_sec,
        video_price_tiers,
        price_block_reason,
        tier_risk_notice,
        downstream_call_price,
        downstream_call_price_tiers,
        downstream_video_per_sec,
        downstream_video_price_tiers,
        token_price_source,
        base_input_price,
        base_output_price,
        base_cache_read_price,
        base_cache_write_price,
        effective_input_price,
        effective_output_price,
        effective_cache_read_price,
        effective_cache_write_price,
        downstream_input_price,
        downstream_output_price,
        downstream_cache_read_price,
        downstream_cache_write_price,
        official_input_price,
        official_output_price,
        official_cache_read_price,
        official_cache_write_price,
        official_price_source,
        official_matched_model,
        media_capabilities: view.and_then(|v| v.media_capabilities.clone()),
        effective_media_capabilities: view.and_then(|v| v.effective_media_capabilities().cloned()),
    }
}

/// 取某个目标的 EWMA 指标。
///
/// 两种情况返回 None：一个样本都没采到，或这一项从来没被成功采到过（值还是
/// 0，例如非流式请求没有首字）。0 会被误读成"这个目标很快"，必须留白（§6.5）。
///
/// 有效样本不足门槛时照样给值，由界面把样本数一起标出来。只给热目标显示，等于让
/// "刚开始拿流量的账号"永远没有数据可看——那正是这个视图最需要回答的问题。
fn ewma_metric(stats: &Stats, pick: impl Fn(&Stats) -> f64) -> Option<f64> {
    let value = pick(stats);
    (stats.samples > 0 && value > 0.0).then_some(value)
}

/// 暂停原因（§6.5）。只有真正"不能参与调度"的状态才给原因，正常或仅降权的
/// 目标返回 None，避免把"慢"也说成"停"。
fn pause_reason(
    state: &SharedState,
    group: Option<&Group>,
    logical_model: Option<&crate::domain::LogicalModel>,
    logical_model_name: Option<&str>,
    target: &DispatchTarget,
    view: Option<&std::sync::Arc<crate::config::TargetView>>,
) -> Option<String> {
    if logical_model.is_some_and(|model| !model.enabled) {
        return Some("逻辑模型已停用".to_string());
    }
    // 账号是否停用看配置（健康注册表只管熔断与额度）。
    if let Some(view) = view
        && !view.account.enabled
    {
        return Some("所属账号已停用".to_string());
    }
    if !target.enabled {
        return Some("上游已不再提供该模型".to_string());
    }
    let account = state.runtime.health.account(&target.account_id);
    let health = state.runtime.health.target(&target.id);
    let key = best_key_state(state, &target.account_id);
    match health.status(&account, key.as_deref()) {
        crate::health::TargetStatus::Active => {
            // 参与调度也可能因为倍率、按次上限或下游售价门控被拦，这里把原因补上。
            multiplier_pause_reason(state, group, logical_model, logical_model_name, view)
        }
        crate::health::TargetStatus::Cooldown => {
            let secs = health
                .cooldown_remaining(tokio::time::Instant::now())
                .map(|d| d.as_secs())
                .unwrap_or_default();
            Some(format!("冷却中，剩余 {secs} 秒"))
        }
        crate::health::TargetStatus::HalfOpen => Some("半开试运行中，只放行一个请求".to_string()),
        crate::health::TargetStatus::QuotaExhausted => Some("额度耗尽，等待恢复时间".to_string()),
        crate::health::TargetStatus::KeyInvalid => {
            Some("账号内所有 Key 都已失效，需重新配置凭据".to_string())
        }
        crate::health::TargetStatus::NoKey => {
            Some("该账号没有启用的 API Key，任何请求都会被拒绝".to_string())
        }
    }
}

/// 倍率及下游 Sub2API 定价门控相关的暂停原因（§11.4、§12.2）。
fn multiplier_pause_reason(
    state: &SharedState,
    group: Option<&Group>,
    logical_model: Option<&crate::domain::LogicalModel>,
    logical_model_name: Option<&str>,
    view: Option<&std::sync::Arc<crate::config::TargetView>>,
) -> Option<String> {
    let view = view?;
    let config = state.config.current();
    let owned_group;
    let group_ref = match group {
        Some(g) => Some(g),
        None => {
            owned_group = view
                .account
                .group_id
                .as_deref()
                .and_then(|id| config.group_by_id(id))
                .map(|g| &g.group);
            owned_group
        }
    };
    let now = crate::storage::now_unix();
    let down_view = state.runtime.downstream.view();
    let limit = match (group_ref, logical_model_name) {
        (Some(group_ref), Some(model_name)) => {
            down_view.effective_multiplier_limit_for_target(group_ref, view, model_name, now)
        }
        (Some(group_ref), None) => group_ref.multiplier_limit,
        (None, _) => crate::domain::Multiplier::ONE,
    };
    let effective = state
        .runtime
        .multipliers
        .view()
        .effective(&view.account, limit, now);
    if effective.status == crate::multiplier::Status::Unknown {
        return Some("倍率不可用，请检查账号的倍率刷新结果".to_string());
    }
    let matched_down_model = match (group_ref, logical_model_name) {
        (Some(group_ref), Some(model_name)) => {
            down_view.has_matched_model(group_ref, view, model_name)
        }
        _ => false,
    };
    if matched_down_model
        && let (Some(group_ref), Some(model_name)) = (group_ref, logical_model_name)
        && let Some(decision) = down_view.evaluate_target_detailed(
            group_ref,
            view,
            model_name,
            effective.value,
            None,
            now,
        )
    {
        return Some(decision.reason);
    }
    if effective.value > limit {
        return Some(format!(
            "有效倍率 {} 高于分组上限 {}",
            effective.value, limit
        ));
    }
    if let (Some(group_ref), Some(model)) = (group_ref, logical_model)
        && let Some(reason) =
            crate::routing::check_call_price_limit(group_ref, model, view, effective.value, None)
    {
        return Some(reason);
    }
    if !matched_down_model
        && let (Some(group_ref), Some(model_name)) = (group_ref, logical_model_name)
    {
        return down_view
            .evaluate_target_detailed(group_ref, view, model_name, effective.value, None, now)
            .map(|d| d.reason);
    }
    None
}

/// 全部展示维度：四种下游协议 × 是否流式（§9.4）。
///
/// 网关按"这次请求的协议 + 是否流式"分别记 EWMA，所以一个目标最多有八份
/// 互不相干的样本。展示时必须挑一份，挑错了就会出现"明明有数据却显示 —"。
const DISPLAY_DIMENSIONS: [Dimension; 8] = [
    Dimension {
        protocol: Protocol::OpenAiChat,
        streaming: true,
    },
    Dimension {
        protocol: Protocol::OpenAiChat,
        streaming: false,
    },
    Dimension {
        protocol: Protocol::OpenAiResponses,
        streaming: true,
    },
    Dimension {
        protocol: Protocol::OpenAiResponses,
        streaming: false,
    },
    Dimension {
        protocol: Protocol::AnthropicMessages,
        streaming: true,
    },
    Dimension {
        protocol: Protocol::AnthropicMessages,
        streaming: false,
    },
    Dimension {
        protocol: Protocol::Gemini,
        streaming: true,
    },
    Dimension {
        protocol: Protocol::Gemini,
        streaming: false,
    },
];

/// 综合评分用的统计维度：取这个逻辑模型下样本最多的"协议 + 是否流式"组合。
///
/// 跨协议之后一个目标可能同时服务多种下游协议，评分时整个模型统一用同一维，
/// 否则归一化参照系不一致，分数就不可比了（§9.4）。
///
/// 它只依赖逻辑模型，与具体目标无关，所以按模型算一次即可——原先按目标逐行
/// 计算时，500 个目标的列表要把同样的 8 次统计查表重复上百遍。
///
/// 注意它只管评分：首字 / 速度这两列是原始测量值，走 `target_display_stats`
/// 逐目标挑维度，否则模型里只有跑到这一维的账号才看得见数字。
fn model_dimension_from_maps(target_stats: &[&HashMap<Dimension, Stats>], now: i64) -> Dimension {
    // 复用单次加锁取出的各目标维度快照，先算出 8 个维度的有效样本总和再取最大，
    // 彻底消除对 perf 注册表的重复加锁。
    DISPLAY_DIMENSIONS
        .into_iter()
        .map(|dimension| {
            let sum: f64 = target_stats
                .iter()
                .map(|map| {
                    map.get(&dimension)
                        .copied()
                        .unwrap_or_default()
                        .effective_samples(now)
                })
                .sum();
            (dimension, sum)
        })
        .filter(|(_, sum)| *sum > 0.0)
        .max_by(|(_, a), (_, b)| a.total_cmp(b))
        .map(|(dim, _)| dim)
        .unwrap_or(DIMENSION_FALLBACK)
}

/// 全无样本时的兜底维度：`max_by_key` 只在数组为空时才可能落空。
const DIMENSION_FALLBACK: Dimension = Dimension {
    protocol: Protocol::OpenAiChat,
    streaming: false,
};

fn target_display_stats_from_map(
    stats_map: &HashMap<Dimension, Stats>,
    model_dimension: Dimension,
    now: i64,
) -> (Option<Dimension>, Stats) {
    let preferred = stats_map.get(&model_dimension).copied().unwrap_or_default();
    if preferred.is_warm(now) {
        return (Some(model_dimension), preferred);
    }
    // 平手时保住模型维度：从它起步，只在样本严格更多时才换。
    let mut best = (model_dimension, preferred);
    for dimension in DISPLAY_DIMENSIONS {
        if let Some(&stats) = stats_map.get(&dimension)
            && stats.samples > best.1.samples
        {
            best = (dimension, stats);
        }
    }
    if best.1.samples > 0 {
        (Some(best.0), best.1)
    } else {
        (None, preferred)
    }
}

/// 一个逻辑模型下全部目标的评分，顺序与 `model.targets` 一致（§9.4）。
///
/// 正常池与备用池各自独立选择评分维度与参照系，避免备用池的流量样本影响正常目标
/// 选用的维度（流式/非流式）或延迟评分基准。
#[allow(clippy::too_many_arguments)]
fn model_scores(
    multipliers: &crate::multiplier::View,
    downstream: &crate::downstream::View,
    group: &GroupView,
    model: &LogicalModelView,
    normal_dimension: Dimension,
    backup_dimension: Dimension,
    target_stats: &[HashMap<Dimension, Stats>],
    pause_reasons: &[Option<String>],
    now: i64,
) -> Vec<ScoreDto> {
    let weights = group.group.weights;
    let share = |value: f64, weight: u32| {
        round4(value * f64::from(weight) / f64::from(SchedulingWeights::TOTAL))
    };

    struct ModelScoreInput {
        target_id: String,
        multiplier: Multiplier,
        call_price: Option<Multiplier>,
        stale: bool,
        schedulable: bool,
        is_backup: bool,
        priority: i32,
        stats: Stats,
    }

    let mut values: Vec<ModelScoreInput> = Vec::with_capacity(model.targets.len());
    for ((target, stats_map), reason) in model
        .targets
        .iter()
        .zip(target_stats.iter())
        .zip(pause_reasons.iter())
    {
        let eff_limit = downstream.effective_multiplier_limit_for_target(
            &group.group,
            target,
            &model.model.name,
            now,
        );
        let effective = multipliers.effective(&target.account, eff_limit, now);
        let schedulable = reason.is_none()
            && target.account.enabled
            && target.target.enabled
            && effective.status.is_usable()
            && effective.value <= eff_limit;
        let pool_dimension = if target.account.is_backup {
            backup_dimension
        } else {
            normal_dimension
        };
        // 与调度器同口径：本维度冷启动时借用同目标其它维度的折扣先验。
        let stats = crate::routing::score::blend_dimension_stats(stats_map, pool_dimension, now);
        values.push(ModelScoreInput {
            target_id: target.target.id.clone(),
            multiplier: effective.value,
            call_price: target.effective_call_price(effective.value),
            stale: effective.status == crate::multiplier::Status::Stale,
            schedulable,
            is_backup: target.account.is_backup,
            priority: target.priority,
            stats,
        });
    }

    let candidate = |value: &ModelScoreInput| crate::routing::score::Candidate {
        target_id: value.target_id.clone(),
        multiplier: value.multiplier,
        call_price: value.call_price,
        multiplier_stale: value.stale,
        stats: value.stats,
    };
    let candidates: Vec<_> = values.iter().map(candidate).collect();
    // 正常池与备用池严格分池建立参照系：与调度器 `routing::plan` 一致，
    // 防止备用账号压缩正常账号的倍率/延迟评分区分度。
    let normal_frame: Vec<_> = values
        .iter()
        .filter(|value| value.schedulable && !value.is_backup)
        .map(candidate)
        .collect();
    let backup_frame: Vec<_> = values
        .iter()
        .filter(|value| value.schedulable && value.is_backup)
        .map(candidate)
        .collect();
    let model_call_limit = model.model.effective_call_price_limit(&group.group);
    let effective_call_limit = |is_backup| {
        let downstream_limit = model
            .targets
            .iter()
            .zip(&values)
            .filter(|(_, value)| value.schedulable && value.is_backup == is_backup)
            .find_map(|(target, _)| {
                downstream.effective_sell_call_price(
                    &group.group,
                    &model.model.name,
                    &target.target.upstream_model,
                    None,
                    now,
                )
            });
        model_call_limit.into_iter().chain(downstream_limit).min()
    };
    let normal_options = crate::routing::score::FrameOptions {
        cheapest_in_group: None,
        cheapest_call_in_group: None,
        multiplier_limit: Some(group.group.multiplier_limit),
        call_price_limit: effective_call_limit(false),
        streaming: Some(normal_dimension.streaming),
    };
    let backup_options = crate::routing::score::FrameOptions {
        cheapest_in_group: None,
        cheapest_call_in_group: None,
        multiplier_limit: Some(group.group.multiplier_limit),
        call_price_limit: effective_call_limit(true),
        streaming: Some(backup_dimension.streaming),
    };
    let normal_summary =
        crate::routing::score::frame_summary_with_options(&normal_frame, normal_options, now);
    let backup_summary =
        crate::routing::score::frame_summary_with_options(&backup_frame, backup_options, now);
    let mut scores = vec![
        crate::routing::score::Score {
            multiplier: crate::routing::score::NEUTRAL,
            reliability: crate::routing::score::NEUTRAL,
            first_token: crate::routing::score::NEUTRAL,
            throughput: crate::routing::score::NEUTRAL,
            cache_hit: crate::routing::score::NEUTRAL,
            total: crate::routing::score::NEUTRAL,
            exploration: 0.0,
            core_weight: 0.0,
        };
        candidates.len()
    ];
    let mut summaries = vec![normal_summary; candidates.len()];
    for (is_backup, pool_frame, pool_options, pool_summary) in [
        (false, &normal_frame, normal_options, normal_summary),
        (true, &backup_frame, backup_options, backup_summary),
    ] {
        let pool_indices: Vec<usize> = values
            .iter()
            .enumerate()
            .filter(|(_, value)| value.is_backup == is_backup)
            .map(|(idx, _)| idx)
            .collect();
        if pool_indices.is_empty() {
            continue;
        }
        let pool_candidates: Vec<_> = pool_indices
            .iter()
            .map(|&i| candidates[i].clone())
            .collect();
        let pool_scores = crate::routing::score::score_all_with_options(
            &pool_candidates,
            pool_frame,
            weights,
            pool_options,
            now,
        );
        for (&index, sc) in pool_indices.iter().zip(pool_scores) {
            scores[index] = sc;
            summaries[index] = pool_summary;
        }
    }

    // 按（是否备用, 优先级）层与调度器 `routing::plan` 严格对齐：多候选层（≥ 2 可调度）独立建参照系，
    // 单候选层沿用同角色池参照系；并逐层重算 Softmax 探索权重。
    let mut by_layer: HashMap<(bool, i32), Vec<usize>> = HashMap::new();
    for (index, value) in values.iter().enumerate() {
        if value.schedulable {
            by_layer
                .entry((value.is_backup, value.priority))
                .or_default()
                .push(index);
        }
    }
    for ((is_backup, _), indices) in by_layer {
        let layer_candidates: Vec<_> = indices.iter().map(|&i| candidates[i].clone()).collect();
        let (pool_frame, pool_options) = if is_backup {
            (&backup_frame, backup_options)
        } else {
            (&normal_frame, normal_options)
        };
        let layer_frame: &[_] = if layer_candidates.len() >= 2 {
            &layer_candidates
        } else {
            pool_frame
        };
        let layer_summary =
            crate::routing::score::frame_summary_with_options(layer_frame, pool_options, now);
        let mut layer_scores = crate::routing::score::score_all_with_options(
            &layer_candidates,
            layer_frame,
            weights,
            pool_options,
            now,
        );
        let layer_stats: Vec<_> = indices.iter().map(|&i| values[i].stats).collect();
        crate::routing::score::recompute_layer_exploration(&mut layer_scores, &layer_stats, now);
        for (&index, updated) in indices.iter().zip(layer_scores) {
            scores[index] = updated;
            summaries[index] = layer_summary;
        }
    }

    values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let score = scores
                .get(index)
                .copied()
                .unwrap_or(crate::routing::score::Score {
                    multiplier: crate::routing::score::NEUTRAL,
                    reliability: crate::routing::score::NEUTRAL,
                    first_token: crate::routing::score::NEUTRAL,
                    throughput: crate::routing::score::NEUTRAL,
                    cache_hit: crate::routing::score::NEUTRAL,
                    total: crate::routing::score::NEUTRAL,
                    exploration: 0.0,
                    core_weight: 0.0,
                });
            let summary = summaries[index];
            let stats = value.stats;
            let latency_active = summary.latency_mode != "none";
            let active_weight = f64::from(weights.multiplier + weights.reliability)
                + if latency_active {
                    f64::from(weights.first_token)
                } else {
                    0.0
                }
                + if summary.has_throughput_dim {
                    f64::from(weights.throughput)
                } else {
                    0.0
                }
                + if summary.has_cache_dim {
                    f64::from(weights.cache_hit)
                } else {
                    0.0
                };
            let eff_share = |v: f64, w: u32, active: bool| {
                if active && active_weight > 0.0 {
                    round4(v * f64::from(w) / active_weight)
                } else {
                    0.0
                }
            };
            let gate = crate::routing::score::reliability_gate(score.reliability, &stats, now);
            let stale_pen = if value.stale {
                crate::routing::score::STALE_PENALTY_FACTOR
            } else {
                1.0
            };
            let degraded = crate::routing::score::is_degraded(&stats, now);
            let eff_ft = stats.effective_first_token_ms();
            let eff_tot = stats.effective_total_ms();
            let pricing_basis = if value.call_price.is_some() && summary.has_call_price {
                "per_call"
            } else {
                "multiplier"
            };
            ScoreDto {
                total: round4(score.total),
                multiplier: round4(score.multiplier),
                reliability: round4(score.reliability),
                first_token: round4(score.first_token),
                throughput: round4(score.throughput),
                cache_hit: round4(score.cache_hit),
                exploration: round4(score.exploration),
                core_weight: round4(score.core_weight),
                draw_weight: crate::routing::score::base_weight(&score),
                inflight_damping: 1.0,
                reliability_gate: round4(gate),
                stale_penalty: round4(stale_pen),
                degraded,
                samples: stats.samples,
                effective_samples: round4(stats.effective_samples(now)),
                effective_perf_samples: round4(stats.effective_perf_samples(now)),
                warm_threshold: crate::routing::score::MIN_SAMPLES as f64,
                warm: stats.is_warm(now),
                perf_warm: stats.is_perf_warm(now),
                first_token_dev_ms: (stats.first_token_ms > 0.0 && stats.first_token_dev_ms > 0.0)
                    .then(|| round4(stats.first_token_dev_ms)),
                total_dev_ms: (stats.total_ms > 0.0 && stats.total_dev_ms > 0.0)
                    .then(|| round4(stats.total_dev_ms)),
                effective_first_token_ms: (eff_ft > 0.0).then(|| round4(eff_ft)),
                effective_total_ms: (eff_tot > 0.0).then(|| round4(eff_tot)),
                latency_mode: summary.latency_mode,
                pricing_basis,
                has_call_price_limit: summary.has_call_price_limit,
                active_dimensions: ActiveDimensionsDto {
                    latency: latency_active,
                    throughput: summary.has_throughput_dim,
                    cache_hit: summary.has_cache_dim,
                },
                contribution: ScoreContributionDto {
                    multiplier: share(score.multiplier, weights.multiplier),
                    reliability: share(score.reliability, weights.reliability),
                    first_token: share(score.first_token, weights.first_token),
                    throughput: share(score.throughput, weights.throughput),
                    cache_hit: share(score.cache_hit, weights.cache_hit),
                },
                effective_contribution: ScoreContributionDto {
                    multiplier: eff_share(score.multiplier, weights.multiplier, true),
                    reliability: eff_share(score.reliability, weights.reliability, true),
                    first_token: eff_share(score.first_token, weights.first_token, latency_active),
                    throughput: eff_share(
                        score.throughput,
                        weights.throughput,
                        summary.has_throughput_dim,
                    ),
                    cache_hit: eff_share(score.cache_hit, weights.cache_hit, summary.has_cache_dim),
                },
            }
        })
        .collect()
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

/// 列表里一行的**预计算结果**（§9.4）。
struct TargetRow<'a> {
    view: Option<&'a Arc<crate::config::TargetView>>,
    /// 首字 / 速度 / 总延迟三列看的样本。
    stats: Stats,
    /// 这些样本对应的维度；一个样本都没有时为 None。
    stats_dimension: Option<Dimension>,
    score: Option<ScoreDto>,
    /// 这个目标此刻在所在优先级层内预计拿到的实时流量比例（0-1，含并发阻尼）。
    share: f64,
    /// 不含实时并发阻尼的理论基准流量比例（0-1）。
    base_share: f64,
    /// 预计算好的暂停原因，避免在 `target_dto` 里重复计算第二遍。
    pause_reason: Option<String>,
}

/// 只计算本页涉及的模型。即使模型跨页，评分参照系仍覆盖该模型的整层。
fn target_rows<'a>(
    state: &SharedState,
    config: &'a crate::config::RuntimeConfig,
    model_ids: &HashSet<&str>,
) -> HashMap<&'a str, TargetRow<'a>> {
    let mut rows = HashMap::new();
    let multipliers = state.runtime.multipliers.view();
    let downstream = state.runtime.downstream.view();
    let now = crate::storage::now_unix();

    for group in &config.groups {
        for model in group
            .models
            .values()
            .filter(|model| model_ids.contains(model.model.id.as_str()))
        {
            // 每个目标只加一次锁取出全部维度快照，供 dimension / score / display 三处复用。
            let target_stats: Vec<HashMap<Dimension, Stats>> = model
                .targets
                .iter()
                .map(|target| state.runtime.perf.stats_map(&target.target.id))
                .collect();
            // 预计分配：同优先级即同层（§9.2），只有此刻真能被选中的目标才参与参照系与分流量。
            let pause_reasons: Vec<Option<String>> = model
                .targets
                .iter()
                .map(|target| {
                    pause_reason(
                        state,
                        Some(&group.group),
                        Some(&model.model),
                        Some(model.model.name.as_str()),
                        &target.target,
                        Some(target),
                    )
                })
                .collect();
            // 停用或暂停目标的历史不参与决定在役目标的评分协议和流式维度。
            let dimension = |is_backup| {
                let active: Vec<_> = model
                    .targets
                    .iter()
                    .zip(&target_stats)
                    .zip(&pause_reasons)
                    .filter(|((target, _), reason)| {
                        reason.is_none() && target.account.is_backup == is_backup
                    })
                    .map(|((_, stats), _)| stats)
                    .collect();
                model_dimension_from_maps(&active, now)
            };
            let normal_dimension = dimension(false);
            let backup_dimension = dimension(true);
            let mut scores = model_scores(
                &multipliers,
                &downstream,
                group,
                model,
                normal_dimension,
                backup_dimension,
                &target_stats,
                &pause_reasons,
                now,
            );
            // 实时在途并发削峰同样计入预计分配，使管理台份额与线上抽签保持完全一致。
            let inflights: Vec<u32> = model
                .targets
                .iter()
                .map(|target| {
                    state
                        .runtime
                        .health
                        .account(&target.account.id)
                        .inflight()
                        .max(state.runtime.health.target(&target.target.id).inflight())
                })
                .collect();
            // 开启“按次最低价严格优先”时，同层仅最低有效单次价子桶参与实时预计份额分摊与在途阻尼基线。
            let mut layer_min_call_price: HashMap<(bool, i32), Multiplier> = HashMap::new();
            if group.group.per_call_lowest_price_first {
                for (target, reason) in model.targets.iter().zip(&pause_reasons) {
                    if reason.is_none() {
                        let eff_mult = multipliers
                            .effective(&target.account, group.group.multiplier_limit, now)
                            .value;
                        if let Some(cp) = target.effective_call_price(eff_mult) {
                            layer_min_call_price
                                .entry((target.account.is_backup, target.priority))
                                .and_modify(|m| *m = (*m).min(cp))
                                .or_insert(cp);
                        }
                    }
                }
            }
            let out_ranked_flags: Vec<bool> = model
                .targets
                .iter()
                .map(|target| {
                    let layer_key = (target.account.is_backup, target.priority);
                    if let Some(&min_cp) = layer_min_call_price.get(&layer_key) {
                        let eff_mult = multipliers
                            .effective(&target.account, group.group.multiplier_limit, now)
                            .value;
                        match target.effective_call_price(eff_mult) {
                            Some(cp) => cp > min_cp,
                            None => true,
                        }
                    } else {
                        false
                    }
                })
                .collect();
            let mut layer_min_inflight: HashMap<(bool, i32), u32> = HashMap::new();
            for (((target, reason), &inflight), &out_ranked) in model
                .targets
                .iter()
                .zip(&pause_reasons)
                .zip(&inflights)
                .zip(&out_ranked_flags)
            {
                if reason.is_none() && !out_ranked {
                    layer_min_inflight
                        .entry((target.account.is_backup, target.priority))
                        .and_modify(|m| *m = (*m).min(inflight))
                        .or_insert(inflight);
                }
            }
            let mut base_weights = Vec::with_capacity(model.targets.len());
            let mut weights = Vec::with_capacity(model.targets.len());
            for ((((target, reason), score), &inflight), &out_ranked_by_price) in model
                .targets
                .iter()
                .zip(&pause_reasons)
                .zip(scores.iter_mut())
                .zip(&inflights)
                .zip(&out_ranked_flags)
            {
                let layer_key = (target.account.is_backup, target.priority);
                if reason.is_none() && !out_ranked_by_price {
                    let min_inf = layer_min_inflight.get(&layer_key).copied().unwrap_or(0);
                    let max_conc = target
                        .target
                        .limits
                        .max_concurrency
                        .or(target.account.limits.max_concurrency);
                    let damping =
                        crate::routing::score::inflight_damping(inflight, min_inf, max_conc);
                    score.inflight_damping = round4(damping);
                    base_weights.push(score.draw_weight);
                    weights.push(score.draw_weight * damping);
                } else {
                    score.inflight_damping = 1.0;
                    base_weights.push(0.0);
                    weights.push(0.0);
                }
                score.draw_weight = round4(score.draw_weight);
            }
            let mut layer_totals: HashMap<(bool, i32), f64> = HashMap::new();
            let mut layer_base_totals: HashMap<(bool, i32), f64> = HashMap::new();
            for ((target, &weight), &base_w) in
                model.targets.iter().zip(&weights).zip(&base_weights)
            {
                *layer_totals
                    .entry((target.account.is_backup, target.priority))
                    .or_default() += weight;
                *layer_base_totals
                    .entry((target.account.is_backup, target.priority))
                    .or_default() += base_w;
            }
            for (index, ((target, stats_map), reason)) in model
                .targets
                .iter()
                .zip(target_stats.iter())
                .zip(pause_reasons)
                .enumerate()
            {
                let pool_dimension = if target.account.is_backup {
                    backup_dimension
                } else {
                    normal_dimension
                };
                let (stats_dimension, stats) =
                    target_display_stats_from_map(stats_map, pool_dimension, now);
                let layer_key = (target.account.is_backup, target.priority);
                let live_total = layer_totals[&layer_key];
                let base_total = layer_base_totals[&layer_key];
                rows.insert(
                    target.target.id.as_str(),
                    TargetRow {
                        view: Some(target),
                        stats,
                        stats_dimension,
                        score: scores.get(index).cloned(),
                        share: if live_total > 0.0 {
                            weights[index] / live_total
                        } else {
                            0.0
                        },
                        base_share: if base_total > 0.0 {
                            base_weights[index] / base_total
                        } else {
                            0.0
                        },
                        pause_reason: reason,
                    },
                );
            }
        }
    }
    rows
}

pub async fn list_targets(
    State(state): State<SharedState>,
    _: Admin,
    Query(page): Query<Pagination>,
) -> AdminResult<Json<Value>> {
    let config = state.config.current();
    let mut targets: Vec<_> = config
        .groups
        .iter()
        .flat_map(|g| g.models.values())
        .flat_map(|model| model.targets.iter().map(|t| &t.target))
        .collect();
    // 同秒创建的目标也必须有稳定顺序。先分页再做评分与响应序列化。
    targets.sort_unstable_by_key(|t| (t.created_at, &t.id));
    let (limit, offset) = page.resolve();
    let total = targets.len();
    let slice = &targets[offset.min(total)..offset.saturating_add(limit).min(total)];
    let model_ids: HashSet<_> = slice.iter().map(|t| t.logical_model_id.as_str()).collect();
    let rows = target_rows(&state, &config, &model_ids);
    let data: Vec<_> = slice
        .iter()
        .map(|target| target_dto(&state, &config, &rows, target))
        .collect();
    Ok(Json(
        json!({"data": data, "total": total, "limit": limit, "offset": offset}),
    ))
}

// ------------------------------------------------- 模型目录与选择集（§16）

/// 账号模型目录里的一行，供模型管理对话框展示。
#[derive(Serialize)]
pub struct AccountModelDto {
    pub upstream_model: String,
    /// 下游模型名；未设置时等于上游真名。
    pub public_name: String,
    /// 该行最终对下游暴露的全部名字；账号隐藏原始名且未设下游模型名时为空。
    pub exposed_names: Vec<String>,
    pub selected: bool,
    pub missing: bool,
    /// 仅"获取模型"响应里有意义：本次拉取新出现的模型。
    pub is_new: bool,
    /// 第一次出现在这个账号目录里的时间（unix 秒）。列表接口没有"本次拉取"的
    /// 上下文，界面要按"最近新增"筛选时用它。
    pub discovered_at: i64,
    /// 管理员亲手停用过的模型（§16.2）。从没碰过的未启用行为 false。
    pub excluded: bool,
    /// 该账号是否处于"模型自动同步"（托管）状态（§16.2）。
    ///
    /// 托管时上游全部模型由后台接管，界面**不能**再用陈旧的 \`selected\` 标记
    /// 说明"这个模型到底在不在调度"——那会把已经生效的模型显示成"已停用"。
    /// 所以托管下 \`selected\` 返回的是**有效状态**（= 没有消失），而库里那份
    /// 手动选择集标记原封不动，关闭托管后立即恢复（2026-10-15 修订）。
    pub managed: bool,
    /// 上游 API 拉取的按次基准单价（未乘有效倍率）。
    pub upstream_call_price: Option<Multiplier>,
    /// 管理员手动设定的按次基准单价（优先于 `upstream_call_price`）。
    pub manual_call_price: Option<Multiplier>,
    /// 结合账号当前有效倍率计算出的有效按次单价（`基准按次价 × 有效倍率`）。
    pub effective_call_price: Option<Multiplier>,
    /// 服务端计算本行有效价时实际采用的账号有效倍率。
    pub effective_multiplier: Multiplier,
    /// 按次单价来源：`"manual"` / `"upstream"` / `None`。
    pub call_price_source: Option<&'static str>,
    /// 上游计费模式（`"token"` / `"per_request"` / `"image"` / `"video"`）。
    pub upstream_billing_mode: Option<&'static str>,
    /// 上游报价币种（为空默认 USD，`"CNY"` 按汇率折算）。
    pub upstream_price_currency: Option<String>,
    /// 上游 Token 输入基准价（$/MTok，未乘账号倍率）。
    pub upstream_input_price: Option<Multiplier>,
    /// 上游 Token 输出基准价（$/MTok，未乘账号倍率）。
    pub upstream_output_price: Option<Multiplier>,
    /// 上游 Token 缓存读基准价（$/MTok，未乘账号倍率）。
    pub upstream_cache_read_price: Option<Multiplier>,
    /// 上游 Token 缓存写基准价（$/MTok，未乘账号倍率）。
    pub upstream_cache_write_price: Option<Multiplier>,
    /// 管理员手动设定的 Token 基准单价覆盖（USD/MTok，未乘账号倍率）。
    pub manual_input_price: Option<Multiplier>,
    pub manual_output_price: Option<Multiplier>,
    pub manual_cache_read_price: Option<Multiplier>,
    pub manual_cache_write_price: Option<Multiplier>,
    /// 结合账号当前有效倍率与汇率折算后的 Token 实付单价（USD/MTok，折后）。
    pub effective_input_price: Option<Multiplier>,
    pub effective_output_price: Option<Multiplier>,
    pub effective_cache_read_price: Option<Multiplier>,
    pub effective_cache_write_price: Option<Multiplier>,
    /// 命中的下游 Sub2API 有效售价（折后；未启用门控时为参考展示值）。
    pub downstream_call_price: Option<Multiplier>,
    pub downstream_call_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    pub downstream_video_per_sec: Option<Multiplier>,
    pub downstream_video_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    pub downstream_input_price: Option<Multiplier>,
    pub downstream_output_price: Option<Multiplier>,
    pub downstream_cache_read_price: Option<Multiplier>,
    pub downstream_cache_write_price: Option<Multiplier>,
    /// 官方基准价（USD/MTok，来自 `models.dev` 或内置国模锚点）。
    pub official_input_price: Option<Multiplier>,
    pub official_output_price: Option<Multiplier>,
    pub official_cache_read_price: Option<Multiplier>,
    pub official_cache_write_price: Option<Multiplier>,
    pub official_price_source: Option<&'static str>,
    pub official_matched_model: Option<String>,
    /// 下游定价门控评估状态：`"missing_price"` / `"price_exceeded"` / `"ok"` / `None`。
    pub downstream_price_status: Option<&'static str>,
    /// 若被下游门控拦截（缺价严格停调或超下游售价），返回可读原因。
    pub downstream_price_reason: Option<String>,
    /// 上游按次/生图多档位基准单价（未乘账号倍率）。
    pub upstream_call_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    /// 上游视频按秒基准单价（未乘账号倍率）。
    pub upstream_video_price: Option<Multiplier>,
    /// 结合账号当前有效倍率计算出的有效视频按秒单价。
    pub effective_video_price: Option<Multiplier>,
    /// 上游视频分辨率分档按秒基准单价（未乘账号倍率）。
    pub upstream_video_price_tiers: std::collections::BTreeMap<String, Multiplier>,
    /// 模型级媒体端点能力覆盖（`null` 表示继承账号级配置）。
    pub media_capabilities: Option<MediaCapabilities>,
}

/// 计算一行模型在账号级隐藏开关下的“下游可用名称”。
fn exposed_names(upstream: &str, public_name: &str, hide_original: bool) -> Vec<String> {
    let aliased = public_name != upstream;
    if hide_original {
        // 打开后只认"下游模型名"；没设置的模型整体不暴露。
        return if aliased {
            vec![public_name.to_string()]
        } else {
            Vec::new()
        };
    }
    if aliased {
        vec![public_name.to_string(), upstream.to_string()]
    } else {
        vec![upstream.to_string()]
    }
}

/// 一行模型"此刻到底在不在调度"（§16.2，2026-10-15 修订）。
///
/// 托管模式下选择集标记被后台忽略，全部未消失的模型都在调度；这里把它折算成
/// 界面能直接显示的有效状态。非托管模式原样返回选择集标记。
fn effective_selected(selected: bool, missing: bool, managed: bool) -> bool {
    if managed { !missing } else { selected }
}

fn account_current_multiplier(state: &SharedState, account: &Account) -> Multiplier {
    let config = state.config.current();
    let limit = account
        .group_id
        .as_deref()
        .and_then(|id| config.group_by_id(id))
        .map(|group| group.group.multiplier_limit)
        .unwrap_or(Multiplier::ONE);
    state
        .runtime
        .multipliers
        .view()
        .effective(account, limit, crate::storage::now_unix())
        .value
}

#[allow(clippy::too_many_arguments)]
fn account_model_dto(
    account: &Account,
    group: Option<&Group>,
    down_view: &crate::downstream::View,
    official_pricing: &crate::official_pricing::Registry,
    row: &crate::storage::store::AccountModelRow,
    is_new: bool,
    effective_multiplier: Multiplier,
    now_unix: i64,
) -> AccountModelDto {
    let hide_original = account.hide_original;
    let managed = account.auto_sync;
    let (effective_call_price, call_price_source) = match row.configured_call_price() {
        Some((base, source)) => (Some(base.mul_ceil(effective_multiplier)), Some(source)),
        None => (None, None),
    };
    let cny_per_usd = down_view.snapshot().cny_per_usd;
    let up_cur = row.upstream_price.normalized_currency();
    let resolve_eff_token = |manual: Option<Multiplier>, upstream: Option<Multiplier>| {
        let (base, cur) = if let Some(m) = manual {
            (m, "USD")
        } else {
            (upstream?, up_cur)
        };
        crate::downstream::convert_cost_to_usd(
            base.mul_ceil(effective_multiplier),
            cur,
            cny_per_usd,
        )
    };
    let effective_input_price = resolve_eff_token(
        row.manual_token_prices.input_per_mtok,
        row.upstream_price.input_per_mtok,
    );
    let effective_output_price = resolve_eff_token(
        row.manual_token_prices.output_per_mtok,
        row.upstream_price.output_per_mtok,
    );
    let effective_cache_read_price = resolve_eff_token(
        row.manual_token_prices.cache_read_per_mtok,
        row.upstream_price.cache_read_per_mtok,
    );
    let effective_cache_write_price = resolve_eff_token(
        row.manual_token_prices.cache_write_per_mtok,
        row.upstream_price.cache_write_per_mtok,
    );

    let (
        downstream_call_price,
        downstream_call_price_tiers,
        downstream_video_per_sec,
        downstream_video_price_tiers,
        downstream_input_price,
        downstream_output_price,
        downstream_cache_read_price,
        downstream_cache_write_price,
        downstream_price_status,
        downstream_price_reason,
    ) = if let Some(group) = group {
        let sell =
            down_view.display_sell_quote(group, &row.public_name, &row.upstream_model, now_unix);
        let (d_call, d_call_tiers, d_vid, d_vid_tiers, d_in, d_out, d_cr, d_cw) = match sell {
            Some(s) => (
                s.call_price,
                s.call_price_tiers,
                s.video_per_sec,
                s.video_price_tiers,
                s.input_per_mtok,
                s.output_per_mtok,
                s.cache_read_per_mtok,
                s.cache_write_per_mtok,
            ),
            None => (
                None,
                std::collections::BTreeMap::new(),
                None,
                std::collections::BTreeMap::new(),
                None,
                None,
                None,
                None,
            ),
        };
        let (st, reason) = if down_view.snapshot().enabled && group.enforce_downstream_price {
            let synthetic = crate::config::TargetView {
                target: crate::domain::DispatchTarget {
                    id: String::new(),
                    logical_model_id: String::new(),
                    account_id: account.id.clone(),
                    upstream_model: row.upstream_model.clone(),
                    limits: crate::domain::Limits::default(),
                    enabled: true,
                    created_at: OffsetDateTime::UNIX_EPOCH,
                },
                account: std::sync::Arc::new(account.clone()),
                priority: account.default_priority,
                upstream_call_price: row.upstream_call_price,
                manual_call_price: row.manual_call_price,
                manual_token_prices: row.manual_token_prices,
                media_capabilities: row.media_capabilities.clone(),
                upstream_price: row.upstream_price.clone(),
            };
            match down_view.evaluate_target_detailed(
                group,
                &synthetic,
                &row.public_name,
                effective_multiplier,
                None,
                now_unix,
            ) {
                Some(decision) => {
                    let kind_str = match decision.kind {
                        crate::downstream::BlockKind::MissingPrice => "missing_price",
                        _ => "price_exceeded",
                    };
                    (Some(kind_str), Some(decision.reason))
                }
                None => (Some("ok"), None),
            }
        } else {
            (None, None)
        };
        (
            d_call,
            d_call_tiers,
            d_vid,
            d_vid_tiers,
            d_in,
            d_out,
            d_cr,
            d_cw,
            st,
            reason,
        )
    } else {
        (
            None,
            std::collections::BTreeMap::new(),
            None,
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
    };

    let official_usd =
        official_pricing.lookup_usd(&[&row.public_name, &row.upstream_model], cny_per_usd);
    let (
        official_input_price,
        official_output_price,
        official_cache_read_price,
        official_cache_write_price,
        official_price_source,
        official_matched_model,
    ) = match official_usd {
        Some(o) => (
            o.input_per_mtok,
            o.output_per_mtok,
            o.cache_read_per_mtok,
            o.cache_write_per_mtok,
            Some(o.source),
            Some(o.matched_model),
        ),
        None => (None, None, None, None, None, None),
    };

    AccountModelDto {
        upstream_model: row.upstream_model.clone(),
        public_name: row.public_name.clone(),
        exposed_names: exposed_names(&row.upstream_model, &row.public_name, hide_original),
        selected: effective_selected(row.selected, row.missing, managed),
        missing: row.missing,
        is_new,
        discovered_at: row.discovered_at,
        // 托管下没有"排除"这回事：所有模型都在调度。
        excluded: !managed && row.excluded,
        managed,
        upstream_call_price: row.upstream_call_price,
        manual_call_price: row.manual_call_price,
        effective_call_price,
        effective_multiplier,
        call_price_source,
        upstream_billing_mode: row.upstream_price.billing_mode.as_opt_str(),
        upstream_price_currency: row.upstream_price.currency.clone(),
        upstream_input_price: row.upstream_price.input_per_mtok,
        upstream_output_price: row.upstream_price.output_per_mtok,
        upstream_cache_read_price: row.upstream_price.cache_read_per_mtok,
        upstream_cache_write_price: row.upstream_price.cache_write_per_mtok,
        manual_input_price: row.manual_token_prices.input_per_mtok,
        manual_output_price: row.manual_token_prices.output_per_mtok,
        manual_cache_read_price: row.manual_token_prices.cache_read_per_mtok,
        manual_cache_write_price: row.manual_token_prices.cache_write_per_mtok,
        effective_input_price,
        effective_output_price,
        effective_cache_read_price,
        effective_cache_write_price,
        downstream_call_price,
        downstream_call_price_tiers,
        downstream_video_per_sec,
        downstream_video_price_tiers,
        downstream_input_price,
        downstream_output_price,
        downstream_cache_read_price,
        downstream_cache_write_price,
        official_input_price,
        official_output_price,
        official_cache_read_price,
        official_cache_write_price,
        official_price_source,
        official_matched_model,
        downstream_price_status,
        downstream_price_reason,
        upstream_call_price_tiers: row.upstream_price.call_price_tiers.clone(),
        upstream_video_price: row.upstream_price.video_per_sec,
        effective_video_price: row
            .upstream_price
            .video_per_sec
            .map(|p| p.mul_ceil(effective_multiplier)),
        upstream_video_price_tiers: row.upstream_price.video_price_tiers.clone(),
        media_capabilities: row.media_capabilities.clone(),
    }
}

/// 把一次发现层调用的错误译成后台响应：版本冲突永远是 409，其余按 `fallback`。
fn discovery_error(
    error: anyhow::Error,
    fallback: impl FnOnce(String) -> AdminError,
) -> AdminError {
    match error.downcast::<crate::config::ConfigWriteError>() {
        Ok(error) => error.into(),
        Err(error) => fallback(format!("{error:#}")),
    }
}

async fn account_models_json(
    state: &SharedState,
    account_id: &str,
) -> AdminResult<Json<Vec<AccountModelDto>>> {
    let account = find_account(state, account_id).await?;
    let eff_mult = account_current_multiplier(state, &account);
    let config = state.config.current();
    let group = account
        .group_id
        .as_deref()
        .and_then(|id| config.group_by_id(id))
        .map(|gv| &gv.group);
    let down_view = state.runtime.downstream.view();
    let now_unix = crate::storage::now_unix();
    let rows = state
        .store
        .list_account_models(account_id)
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(
        rows.iter()
            .map(|row| {
                account_model_dto(
                    &account,
                    group,
                    &down_view,
                    &state.runtime.official_pricing,
                    row,
                    false,
                    eff_mult,
                    now_unix,
                )
            })
            .collect(),
    ))
}

/// 当前模型目录。不请求上游，供重新打开对话框或展示选择集使用。
pub async fn list_account_models(
    State(state): State<SharedState>,
    _: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Vec<AccountModelDto>>> {
    find_account(&state, &id).await?;
    account_models_json(&state, &id).await
}

/// 拉取上游模型列表，应用别名并与选择集合并（§16.1）。
///
/// 拉取报错、格式异常或 0 个有效模型时保留原目录，返回 502 交由前端
/// 展示错误且不弹对话框。
pub async fn refresh_account_models(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Vec<AccountModelDto>>> {
    let account = find_account(&state, &id).await?;
    let entries = match discovery::refresh_catalog(&state, &account, admin.revision).await {
        Ok(entries) => entries,
        Err(error) => {
            audit_result(&state, &admin, "refresh_account_models", &id, "failed").await;
            return Err(discovery_error(error, |text| {
                AdminError::new(StatusCode::BAD_GATEWAY, format!("拉取模型列表失败：{text}"))
            }));
        }
    };
    state.price_sync.clear_upstream_cooldown(&account.id);
    state
        .model_sync
        .record_external(&account.id, true, state.settings.get().model_sync);
    audit(&state, &admin, "refresh_account_models", &id).await;
    let eff_mult = account_current_multiplier(&state, &account);
    let config = state.config.current();
    let group = account
        .group_id
        .as_deref()
        .and_then(|gid| config.group_by_id(gid))
        .map(|gv| &gv.group);
    let down_view = state.runtime.downstream.view();
    let now_unix = crate::storage::now_unix();
    Ok(Json(
        entries
            .iter()
            .map(|entry| {
                account_model_dto(
                    &account,
                    group,
                    &down_view,
                    &state.runtime.official_pricing,
                    &entry.row,
                    entry.is_new,
                    eff_mult,
                    now_unix,
                )
            })
            .collect(),
    ))
}

/// 同步该账号已有模型目录的上游按次基准价格（Sub2API `/v1/models` / New API `/api/pricing`）。
pub async fn refresh_account_call_prices(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    // 先执行上游按次价格同步；上游失败或触发 409 时绝不副作用发布共享的下游定价快照。
    let report = match discovery::refresh_call_prices(&state, &account, admin.revision).await {
        Ok(report) => report,
        Err(error) => {
            audit_result(&state, &admin, "refresh_account_call_prices", &id, "failed").await;
            return Err(discovery_error(error, |text| {
                AdminError::new(StatusCode::BAD_GATEWAY, format!("同步按次价格失败：{text}"))
            }));
        }
    };

    let (downstream_synced, downstream_error) = match crate::downstream::load_config(
        &state.store,
        &state.cipher,
    )
    .await
    {
        Err(err) => {
            let safe = crate::security::redact::text(&format!("{err:#}"));
            tracing::warn!(account_id = %id, error = %safe, "读取下游定价配置失败，跳过下游刷新");
            (Some(false), Some(format!("读取配置失败：{safe}")))
        }
        Ok((cfg, _)) if !cfg.enabled => (None, None),
        Ok(_) => match crate::downstream::refresh_for_preview_or_live_detailed(
            &state.store,
            &state.cipher,
            &state.upstream,
            &state.runtime.downstream,
        )
        .await
        {
            Ok(crate::downstream::RefreshOutcome::Committed(_)) => {
                // 放在上游价格写入完成之后再同步分组倍率，避免触发乐观锁 409。
                let synced_groups =
                    crate::downstream::sync_group_multipliers_from_downstream(&state).await;
                tracing::debug!(account_id = %id, synced_groups, "下游分组倍率上限同步完成");
                (Some(true), None)
            }
            Ok(crate::downstream::RefreshOutcome::KeptStale(reason)) => {
                let safe = crate::security::redact::text(&reason);
                tracing::warn!(account_id = %id, error = %safe, "下游定价刷新未覆盖原快照");
                (Some(false), Some(safe))
            }
            Ok(crate::downstream::RefreshOutcome::GenerationMismatch) => {
                let msg = "下游配置已变更，本次未覆盖快照".to_string();
                tracing::warn!(account_id = %id, "{msg}");
                (Some(false), Some(msg))
            }
            Err(err) => {
                let safe = crate::security::redact::text(&format!("{err:#}"));
                tracing::warn!(account_id = %id, error = %safe, "刷新下游定价失败（非致命）");
                (Some(false), Some(safe))
            }
        },
    };

    audit(&state, &admin, "refresh_account_call_prices", &id).await;
    let models = account_models_json(&state, &id).await?.0;
    let source_label = match report.source {
        "sub2api_models" => "Sub2API 模型列表",
        "sub2api_plaza" => "Sub2API 模型广场",
        "new_api_pricing" => "New API 定价表",
        "jixu_openapi_models" => "极序模型目录",
        "sub2api_models+jixu_openapi_models" => "模型列表 + 极序模型目录",
        other => other,
    };
    let mut notice = if report.total_models == 0 {
        if downstream_synced == Some(true) {
            format!(
                "已连接 {source_label}（当前账号目录为空，请先点击「获取上游模型」），下游单价已同步"
            )
        } else {
            format!("已连接 {source_label}，但当前账号目录为空，请先点击「获取上游模型」")
        }
    } else if downstream_synced == Some(true) {
        format!(
            "已从 {source_label} 同步上游与下游单价：识别 {} 个模型（更新 {} 项）",
            report.priced_models, report.updated_models
        )
    } else {
        format!(
            "已从 {source_label} 同步按次价格：共识别 {} 个按次模型（更新 {} 项）",
            report.priced_models, report.updated_models
        )
    };
    if let Some(ref err) = downstream_error {
        notice.push_str(&format!("；下游刷新失败：{err}"));
    }
    Ok(Json(json!({
        "models": models,
        "total_models": report.total_models,
        "priced_models": report.priced_models,
        "updated_models": report.updated_models,
        "source": report.source,
        "downstream_synced": downstream_synced,
        "downstream_error": downstream_error,
        "notice": notice,
    })))
}

fn deserialize_present_value<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde_json::Value::deserialize(deserializer).map(Some)
}

fn parse_call_price_patch(
    raw: Option<&serde_json::Value>,
) -> AdminResult<Option<Option<Multiplier>>> {
    let Some(value) = raw else {
        return Ok(None);
    };
    match value {
        serde_json::Value::Null => Ok(Some(None)),
        serde_json::Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(Some(None));
            }
            let price = Multiplier::parse(trimmed)
                .map_err(|err| AdminError::bad_request(format!("按次价格格式非法：{err}")))?;
            if price.raw() > 1_000_000 * crate::domain::fixed::SCALE {
                return Err(AdminError::bad_request("按次价格不能超过 1,000,000"));
            }
            Ok(Some(Some(price)))
        }
        serde_json::Value::Number(num) => {
            let price =
                crate::multiplier::probe::parse_json_price(&serde_json::Value::Number(num.clone()))
                    .ok_or_else(|| {
                        AdminError::bad_request(format!("按次价格格式非法或超出范围：{num}"))
                    })?;
            Ok(Some(Some(price)))
        }
        other => Err(AdminError::bad_request(format!(
            "按次价格必须是字符串、数值或 null，实际为 {other}"
        ))),
    }
}

/// 一次批量应用里的单行改动（§16.3）。
///
/// 勾选是本地草稿 + 防抖提交的：用户连点十几个复选框只发一次请求，服务端
/// 只调和一遍目标、只重载一遍配置。逐行调用在几百个模型的目录上会让每一次
/// 勾选都走一遍"重建配置快照 + 重建凭据池"。
#[derive(Deserialize)]
pub struct ModelChangePayload {
    pub upstream_model: String,
    /// 下游模型名。`null`/`None` 表示不改；空字符串表示清空、回到上游原名。
    #[serde(default)]
    pub alias: Option<String>,
    /// 启用 / 停用该模型。
    #[serde(default)]
    pub selected: Option<bool>,
    /// 手动按次基准单价：字段省略表示不改；`null` 或 `""` 表示清空手动覆盖；数值/十进制字符串表示设置按次单价。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_call_price: Option<serde_json::Value>,
    /// 手动 Token 输入基准价（USD/MTok，未乘倍率）：省略不改、`null`/空串清空、数值/十进制串设置。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_input_price: Option<serde_json::Value>,
    /// 手动 Token 输出基准价（USD/MTok，未乘倍率）。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_output_price: Option<serde_json::Value>,
    /// 手动 Token 缓存读基准价（USD/MTok，未乘倍率）。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_cache_read_price: Option<serde_json::Value>,
    /// 手动 Token 缓存写基准价（USD/MTok，未乘倍率）。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_cache_write_price: Option<serde_json::Value>,
    /// 模型级媒体端点能力覆盖：字段省略表示不改；`null` 表示清空（继承账号级）；数组表示显式声明。
    #[serde(default, deserialize_with = "double_option")]
    pub media_capabilities: Option<Option<MediaCapabilities>>,
    /// 从目录里删除这一行（连同它的调度目标）。
    #[serde(default)]
    pub delete: bool,
}

#[derive(Deserialize)]
pub struct ApplyAccountModelsPayload {
    pub changes: Vec<ModelChangePayload>,
    /// 最近 24 小时有流量的模型被停用/删除时需要二次确认（§16.3）。
    #[serde(default)]
    pub force: bool,
}

/// 批量应用勾选 / 改名 / 删除，只调和一次目标（§16.3）。
pub async fn apply_account_models(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(payload): Json<ApplyAccountModelsPayload>,
) -> AdminResult<Response> {
    let account = find_account(&state, &id).await?;
    let mut changes: Vec<discovery::ModelChange> = Vec::with_capacity(payload.changes.len());
    for change in payload.changes {
        let manual_call_price = parse_call_price_patch(change.manual_call_price.as_ref())?;
        let manual_input_price = parse_call_price_patch(change.manual_input_price.as_ref())?;
        let manual_output_price = parse_call_price_patch(change.manual_output_price.as_ref())?;
        let manual_cache_read_price =
            parse_call_price_patch(change.manual_cache_read_price.as_ref())?;
        let manual_cache_write_price =
            parse_call_price_patch(change.manual_cache_write_price.as_ref())?;
        changes.push(discovery::ModelChange {
            upstream_model: change.upstream_model,
            alias: change.alias,
            selected: change.selected,
            manual_call_price,
            manual_input_price,
            manual_output_price,
            manual_cache_read_price,
            manual_cache_write_price,
            media_capabilities: change.media_capabilities,
            delete: change.delete,
        });
    }
    // 托管下"上游有什么就调度什么"是后台的职责（§16.2）：改名照旧放行（别名是
    // 管理员意图，不因托管失效），但勾选与删除必须拒绝——库里改了标记、实际
    // 调度不会变，只会误导管理员（2026-10-15 修订）。
    if account.auto_sync
        && let Some(change) = changes
            .iter()
            .find(|change| change.delete || change.selected.is_some())
    {
        let action = if change.delete {
            "删除"
        } else {
            "启用 / 停用"
        };
        return Err(AdminError::conflict(format!(
            "该账号已开启模型自动同步，模型的{action}由后台托管；如需手动修改请先关闭自动同步"
        )));
    }
    match discovery::apply_changes(&state, &account, &changes, payload.force, admin.revision).await
    {
        Ok(_) => {
            kick_model_sync(&state, &account);
            audit(&state, &admin, "apply_account_models", &id).await;
            Ok(account_models_json(&state, &id).await?.into_response())
        }
        Err(error) => {
            if let Some(discovery::NeedsConfirm(warnings)) = error.downcast_ref() {
                return Ok((
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "以下模型最近 24 小时有流量，停用前请确认",
                        "warnings": warnings
                            .iter()
                            .map(|w| json!({"public_name": w.public_name, "calls": w.calls}))
                            .collect::<Vec<_>>(),
                    })),
                )
                    .into_response());
            }
            Err(discovery_error(error, AdminError::bad_request))
        }
    }
}

/// 一键移除目录里所有"上游已消失"的模型（§16.5，2026-10-15 修订）。
///
/// 消失的行只是为了留住状态而保留：目标已停用，上游重新提供时自动恢复。确认
/// 它们不会再回来时，用这个把它们连同调度目标一起清掉，省得一行一行删。
/// 托管与非托管都能用——托管下这些行本来就不参与调度，清掉只是把列表收拾干净。
pub async fn remove_missing_account_models(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<serde_json::Value>> {
    let account = find_account(&state, &id).await?;
    let removed = discovery::remove_missing(&state, &account, admin.revision)
        .await
        .map_err(|error| discovery_error(error, AdminError::bad_request))?;
    audit(&state, &admin, "remove_missing_account_models", &id).await;
    Ok(Json(json!({ "removed": removed })))
}

/// 立即执行一轮托管同步（§16.2）：全部上游模型纳入调度，忽略选择集。
pub async fn sync_account_models(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    if !account.auto_sync {
        return Err(AdminError::bad_request(
            "该账号未开启模型自动同步，请用“获取模型”和模型管理来维护",
        ));
    }
    let managed = discovery::sync_managed(&state, &account)
        .await
        .map_err(|error| {
            AdminError::new(StatusCode::BAD_GATEWAY, format!("模型同步失败：{error:#}"))
        })?;
    state.price_sync.clear_upstream_cooldown(&account.id);
    state
        .model_sync
        .record_external(&account.id, true, state.settings.get().model_sync);
    audit(&state, &admin, "sync_account_models", &id).await;
    Ok(Json(json!({ "managed_models": managed })))
}

#[derive(Deserialize)]
pub struct ManualModelPayload {
    pub upstream_model: String,
    /// 手动指定的下游模型名；留空表示使用上游原名。
    #[serde(default)]
    pub public_name: Option<String>,
    /// 手动按次基准单价（可选）。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_call_price: Option<serde_json::Value>,
    /// 手动 Token 基准单价（USD/MTok，未乘倍率，可选）。
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_input_price: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_output_price: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_cache_read_price: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    pub manual_cache_write_price: Option<serde_json::Value>,
    /// 模型级媒体端点能力覆盖（可选）。
    #[serde(default, deserialize_with = "double_option")]
    pub media_capabilities: Option<Option<MediaCapabilities>>,
}

/// 手动输入上游模型名并纳入调度（§16.5：模型列表接口不可用时）。
pub async fn add_manual_model(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(payload): Json<ManualModelPayload>,
) -> AdminResult<StatusCode> {
    let account = find_account(&state, &id).await?;
    let manual_call_price = parse_call_price_patch(payload.manual_call_price.as_ref())?;
    let m_in = parse_call_price_patch(payload.manual_input_price.as_ref())?;
    let m_out = parse_call_price_patch(payload.manual_output_price.as_ref())?;
    let m_cr = parse_call_price_patch(payload.manual_cache_read_price.as_ref())?;
    let m_cw = parse_call_price_patch(payload.manual_cache_write_price.as_ref())?;
    let manual_token_prices = crate::multiplier::probe::ManualTokenPricePatch {
        input_per_mtok: m_in,
        output_per_mtok: m_out,
        cache_read_per_mtok: m_cr,
        cache_write_per_mtok: m_cw,
    };
    discovery::add_manual_model(
        &state,
        &account,
        &payload.upstream_model,
        payload.public_name.as_deref(),
        manual_call_price,
        manual_token_prices,
        payload.media_capabilities,
        admin.revision,
    )
    .await
    .map_err(|error| discovery_error(error, AdminError::bad_request))?;
    audit(&state, &admin, "add_manual_model", &id).await;
    Ok(StatusCode::NO_CONTENT)
}

/// 一键独立复制账号（§6.4）。
///
/// 直接创建一个停用状态的"名称 - 副本"：复制静态配置、模型选择集、模型
/// 别名与调度目标，Key 在内存解密后用新 nonce 重新加密（两条记录绝不引用
/// 同一个密文），健康、粘性、性能与自动倍率状态因新 ID 自然归零。
pub async fn copy_account(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<(StatusCode, Json<AccountDto>)> {
    let account = find_account(&state, &id).await?;
    let source_keys = state
        .store
        .list_account_key_rows(&id)
        .await
        .map_err(AdminError::internal)?;
    if source_keys.is_empty() {
        return Err(AdminError::bad_request(
            "账号没有已保存的 API Key，无法复制",
        ));
    }
    let sealed_token = state
        .store
        .account_sealed_new_api_token(&id)
        .await
        .map_err(AdminError::internal)?;

    let copy = Account {
        id: ids::account(),
        group_id: account.group_id.clone(),
        name: format!("{} - 副本", account.name),
        // 静态配置原样复制；停用状态让管理员检查完再启用（§6.4）。
        base_url: account.base_url.clone(),
        management_url: account.management_url.clone(),
        preferred_protocol: account.preferred_protocol,
        adaptive_protocol: account.adaptive_protocol,
        media_capabilities: account.media_capabilities.clone(),
        default_priority: account.default_priority,
        calibration: account.calibration,
        multiplier_mode: account.multiplier_mode,
        manual_multiplier: account.manual_multiplier,
        new_api_user_id: account.new_api_user_id.clone(),
        new_api_group: None,
        limits: account.limits,
        allow_private_network: account.allow_private_network,
        enabled: false,
        is_backup: account.is_backup,
        auto_sync: account.auto_sync,
        hide_original: account.hide_original,
        model_synced_at: None,
        created_at: OffsetDateTime::now_utc(),
    };
    // 整个 Key 池一起复制，每把都重新加密：`Cipher::open` 每次返回独立的
    // 明文，`seal` 每次取新 nonce，两条记录绝不共享密文（§20.4）。
    let mut copy_keys: Vec<crate::storage::store::AccountKeyWrite> =
        Vec::with_capacity(source_keys.len());
    for row in &source_keys {
        let plaintext = state
            .cipher
            .open(&row.sealed_key)
            .map_err(AdminError::internal)?;
        let secret = String::from_utf8_lossy(&plaintext).into_owned();
        copy_keys.push(crate::storage::store::AccountKeyWrite {
            id: crate::storage::store::ids::account_key(),
            label: row.label.clone(),
            sealed_key: state
                .cipher
                .seal(secret.as_bytes())
                .map_err(AdminError::internal)?,
            credential_digest: crate::security::credential_digest(&secret),
            limits: row.limits,
            enabled: row.enabled,
        });
    }
    let token = match sealed_token {
        Some(sealed) => Some(state.cipher.open(&sealed).map_err(AdminError::internal)?),
        None => None,
    };
    let has_token = token.is_some();
    let sealed_token = token
        .map(|t| state.cipher.seal(t.as_ref()))
        .transpose()
        .map_err(AdminError::internal)?;

    // 副本名带" - 副本"后缀，但同组里可能已经存在同名副本：先查一次，把冲突说清楚。
    ensure_account_name_free(&state, None, copy.group_id.as_deref(), &copy.name).await?;
    // 选择集与调度目标随账号独立一份（§6.4：所有配置独立，Key 和状态不共享）。
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            tx.insert_account(&copy, sealed_token.as_deref())
                .await
                .map_err(|e| conflict_or_internal(e, "同一分组内账号名称已存在"))?;
            tx.replace_account_keys(&copy.id, &copy_keys)
                .await
                .map_err(AdminError::internal)?;
            let catalog = tx
                .list_account_models(&id)
                .await
                .map_err(AdminError::internal)?;
            tx.replace_account_models(&copy.id, &catalog)
                .await
                .map_err(AdminError::internal)?;
            discovery::reconcile_in_tx(tx, &copy, copy.auto_sync)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    audit(&state, &admin, "copy_account", &copy.id).await;
    Ok((
        StatusCode::CREATED,
        Json(account_dto(&state, &copy, has_token).await),
    ))
}

#[derive(Deserialize)]
pub struct TestAccountPayload {
    /// 用哪个上游模型发测试请求。留空时取选择集里第一个已选模型。
    pub model: Option<String>,
}

/// 测试连接（§6.4、§7）：发送一次真实的 \`hi\`。
///
/// 测试数据不参与自适应、粘性与正常重试统计：走独立的请求路径，不写
/// 端点证据、健康状态或评分，只报告能不能通。
///
/// **逐把 Key 测试**（§4.2.1）：多 Key 账号最有用的诊断动作就是"哪几把已经
/// 死了"。历史字段保持不变（指向第一把 Key），额外用 \`keys\` 数组给出每一把的
/// 结果，前端按需展示。
pub async fn test_account(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(payload): Json<TestAccountPayload>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    // 模型名：显式指定优先；否则取选择集里第一个已选且未消失的模型。
    let model = match payload
        .model
        .as_deref()
        .map(str::trim)
        .filter(|m| !m.is_empty())
    {
        Some(model) => model.to_string(),
        None => {
            state
                .store
                .list_account_models(&id)
                .await
                .map_err(AdminError::internal)?
                .into_iter()
                .find(|row| row.selected && !row.missing)
                .ok_or_else(|| {
                    AdminError::bad_request(
                        "账号还没有已选模型；先用「获取模型」勾选，或在请求里指定 model",
                    )
                })?
                .upstream_model
        }
    };

    let keys = state
        .store
        .list_account_key_rows(&id)
        .await
        .map_err(AdminError::internal)?;
    if keys.is_empty() {
        return Err(AdminError::bad_request("账号没有已保存的 API Key"));
    }

    let (endpoint, url, body) =
        build_test_request(&account.base_url, account.preferred_protocol, &model)
            .map_err(|error| AdminError::bad_request(format!("Base URL 无法构造端点：{error}")))?;

    let mut results = Vec::with_capacity(keys.len());
    for (index, row) in keys.iter().enumerate() {
        let plaintext = state
            .cipher
            .open(&row.sealed_key)
            .map_err(AdminError::internal)?;
        let api_key = String::from_utf8_lossy(&plaintext).into_owned();
        let label = if row.label.trim().is_empty() {
            format!("Key {}", index + 1)
        } else {
            row.label.clone()
        };
        let attempt = test_one_key(&state, &account, endpoint, &url, &model, &body, &api_key).await;
        // §12.3："手动测试成功后恢复"。测试走的是独立路径，本来不写健康状态；
        // 但"这一把确实通了"正是解除硬停最可信的依据——不在这里放行，面板会
        // 一直显示一个已经不存在的故障（"Key 失效，可测试明明通过"）。
        if attempt.0
            && let Some(credential) = state
                .runtime
                .credentials
                .current()
                .by_id(&account.id, &row.id)
        {
            state
                .runtime
                .health
                .clear_key_faults(&credential.account_id, &credential.credential_digest);
        }
        results.push(json!({
            "id": row.id,
            "label": label,
            "enabled": row.enabled,
            "ok": attempt.0,
            "status": attempt.1,
            "latency_ms": attempt.2,
            "message": attempt.3,
        }));
    }

    // 汇总：只要有任意一把通，这个账号就算能用。返回的 \`ok\`/\`message\` 仍按
    // 第一把给出，保持旧前端的展示不变。
    let first = &results[0];
    let healthy = results
        .iter()
        .filter(|entry| entry["ok"] == json!(true))
        .count();
    let result = json!({
        "ok": first["ok"],
        "status": first["status"],
        "latency_ms": first["latency_ms"],
        "model": model,
        "message": first["message"],
        "keys": results,
        "healthy_keys": healthy,
        "key_total": keys.len(),
    });

    let outcome = if healthy > 0 { "ok" } else { "failed" };
    audit_result(&state, &admin, "test_account", &id, outcome).await;
    Ok(Json(result))
}

/// 按账号首选协议构造最小连通性测试请求的端点、URL 与正文。
fn build_test_request(
    base_url: &str,
    protocol: Protocol,
    model: &str,
) -> Result<(crate::upstream::Endpoint, reqwest::Url, Value), crate::upstream::UpstreamError> {
    let endpoint = crate::upstream::Endpoint::native(protocol);
    let url = match protocol {
        Protocol::Gemini => {
            crate::upstream::build_gemini_url(base_url, "v1beta", model, "generateContent", None)?
        }
        Protocol::OpenAiChat | Protocol::OpenAiResponses | Protocol::AnthropicMessages => {
            crate::upstream::build_url(base_url, endpoint)?
        }
    };
    let body = match protocol {
        Protocol::Gemini => serde_json::json!({
            "contents": [{"role": "user", "parts": [{"text": "hi"}]}],
            "generationConfig": {"maxOutputTokens": 8},
        }),
        Protocol::OpenAiResponses => serde_json::json!({
            "model": model,
            "input": "hi",
            "max_output_tokens": 16,
        }),
        Protocol::OpenAiChat | Protocol::AnthropicMessages => serde_json::json!({
            "model": model,
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 8,
        }),
    };
    Ok((endpoint, url, body))
}

/// 用一把 Key 发一次测试请求。返回 (是否成功, 状态码, 延迟毫秒, 可读说明)。
async fn test_one_key(
    state: &SharedState,
    account: &Account,
    endpoint: crate::upstream::Endpoint,
    url: &reqwest::Url,
    model: &str,
    body: &serde_json::Value,
    api_key: &str,
) -> (bool, u16, i64, String) {
    let headers = match crate::upstream::build_headers_with_content_type(
        endpoint,
        api_key,
        &axum::http::HeaderMap::new(),
        axum::http::HeaderValue::from_static("application/json"),
    ) {
        Ok(headers) => headers,
        Err(error) => return (false, 0, 0, format!("请求头构造失败：{error}")),
    };
    let started = std::time::Instant::now();
    let outcome = state
        .upstream
        .http_for(account.allow_private_network)
        .post(url.clone())
        .headers(headers)
        .timeout(std::time::Duration::from_secs(20))
        .json(body)
        .send()
        .await;
    let latency_ms = started.elapsed().as_millis() as i64;

    // 网络层失败也返回结构化结果，让前端能展示而不是抛 500。
    match outcome {
        Ok(response) => {
            let status = response.status().as_u16();
            let ok = response.status().is_success();
            let text = response.text().await.unwrap_or_default();
            let message = if ok {
                format!("测试通过（{latency_ms} ms）")
            } else {
                format!(
                    "上游返回 {status}：{}",
                    crate::gateway::passthrough::upstream_error_message(text.as_bytes())
                        .unwrap_or_else(|| format!("状态码 {status}"))
                )
            };
            let _ = model;
            (ok, status, latency_ms, message)
        }
        Err(error) => (false, 0, latency_ms, format!("连接失败：{error}")),
    }
}

/// 读出某一把 Key 的完整明文（§23.2，2026-11-14 修订）。
///
/// 这是后台唯一一个会回吐上游凭据的接口，所以每一条限制都是为了收窄它的爆炸半径：
///   * 只认**已登录的管理员会话**（`Admin` 提取器），走不到网关那套 Key 鉴权；
///   * 作用域精确到一把 Key，不提供"列出整池明文"，界面一次只点一把；
///   * 每次调用都写审计（`reveal_account_key`），谁在什么时候看过哪把 Key 有据可查；
///   * POST 而不是 GET：不落浏览器历史、不落任何中间层缓存，也顺带被 CSRF 头护住。
///
/// 明文取自内存凭据池而不是现解密数据库：池里的那份就是网关正在用的，两边不会分叉。
pub async fn reveal_account_key(
    State(state): State<SharedState>,
    admin: Admin,
    Path((id, key_id)): Path<(String, String)>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    let credential = state
        .runtime
        .credentials
        .current()
        .by_id(&account.id, &key_id)
        .cloned()
        .ok_or_else(|| AdminError::not_found("这个账号下没有这把 Key"))?;
    // 先留痕再回吐：审计写失败不该挡住管理员，但也绝不能因此少记一笔。
    audit(&state, &admin, "reveal_account_key", &id).await;
    Ok(Json(json!({
        "key_id": credential.id,
        "label": credential.label,
        "api_key": credential.secret.as_ref(),
    })))
}

/// 清除整个账号的凭据、额度与旗下全部调度目标的熔断/冷却状态。
pub async fn clear_account_faults(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    state.runtime.health.clear_account_faults(&account.id);
    let targets = state
        .store
        .list_targets()
        .await
        .map_err(AdminError::internal)?;
    let mut cleared_targets = 0usize;
    for target in &targets {
        if target.account_id == account.id {
            state.runtime.health.clear_target_faults(&target.id);
            cleared_targets += 1;
        }
    }
    audit(&state, &admin, "clear_account_faults", &id).await;
    Ok(Json(json!({
        "ok": true,
        "account_id": account.id,
        "cleared_targets": cleared_targets,
        "notice": format!("已清除该账号下全部 Key 与 {cleared_targets} 个目标的冷却及故障状态"),
    })))
}

/// 清除单个目标的熔断与冷却状态（不改配置，不触发 405 PATCH 约束）。
pub async fn clear_target_faults(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let targets = state
        .store
        .list_targets()
        .await
        .map_err(AdminError::internal)?;
    let target = targets
        .into_iter()
        .find(|t| t.id == id)
        .ok_or_else(|| AdminError::not_found("调度目标不存在"))?;
    state.runtime.health.clear_target_faults(&target.id);
    audit(&state, &admin, "clear_target_faults", &id).await;
    Ok(Json(json!({
        "ok": true,
        "target_id": target.id,
        "notice": "已清除该目标的冷却与熔断状态",
    })))
}

/// 重置单个目标的 EWMA 性能与可靠性历史样本，供目标恢复后立即重新参与公平抽签。
pub async fn reset_target_perf(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    let targets = state
        .store
        .list_targets()
        .await
        .map_err(AdminError::internal)?;
    let target = targets
        .into_iter()
        .find(|t| t.id == id)
        .ok_or_else(|| AdminError::not_found("调度目标不存在"))?;
    {
        let _guard = state.runtime.snapshot_lock.lock().await;
        state.runtime.perf.reset_target(&target.id);
        state
            .store
            .delete_perf_snapshots_for_target(&target.id)
            .await
            .map_err(AdminError::internal)?;
    }
    audit(&state, &admin, "reset_target_perf", &id).await;
    Ok(Json(json!({
        "ok": true,
        "target_id": target.id,
        "notice": "已重置该目标的评分性能历史样本",
    })))
}

#[derive(Deserialize, Default)]
pub struct ClearStickyBody {
    pub target_id: Option<String>,
    pub account_id: Option<String>,
}

/// 清空粘性绑定（支持按目标、按账号或全局清空，同时清理数据库持久化快照防止重启复活）。
pub async fn clear_sticky(
    State(state): State<SharedState>,
    admin: Admin,
    body: Option<Json<ClearStickyBody>>,
) -> AdminResult<Json<Value>> {
    let filter = body.map(|Json(b)| b).unwrap_or_default();
    let cleared = if let Some(target_id) = filter.target_id.as_deref() {
        let _guard = state.runtime.snapshot_lock.lock().await;
        let mem = state.runtime.sticky.clear_for_target(target_id);
        let db = state
            .store
            .delete_sticky_bindings_for_target(target_id)
            .await
            .map_err(AdminError::internal)?;
        mem.max(db as usize)
    } else if let Some(account_id) = filter.account_id.as_deref() {
        let targets = state
            .store
            .list_targets()
            .await
            .map_err(AdminError::internal)?;
        let id_vec: Vec<String> = targets
            .iter()
            .filter(|t| t.account_id == account_id)
            .map(|t| t.id.clone())
            .collect();
        let ids: std::collections::HashSet<&str> = id_vec.iter().map(String::as_str).collect();
        let _guard = state.runtime.snapshot_lock.lock().await;
        let mem = state.runtime.sticky.clear_for_targets(&ids);
        let db = state
            .store
            .delete_sticky_bindings_for_targets(&id_vec)
            .await
            .map_err(AdminError::internal)?;
        mem.max(db as usize)
    } else {
        let _guard = state.runtime.snapshot_lock.lock().await;
        let mem = state.runtime.sticky.clear_all();
        let db = state
            .store
            .delete_sticky_bindings_all()
            .await
            .map_err(AdminError::internal)?;
        mem.max(db as usize)
    };
    audit(
        &state,
        &admin,
        "clear_sticky",
        &format!("cleared:{cleared}"),
    )
    .await;
    Ok(Json(json!({
        "ok": true,
        "cleared": cleared,
        "remaining": state.runtime.sticky.len(),
        "notice": format!("已清除 {cleared} 条粘性会话绑定"),
    })))
}

/// 读取 SQLite 数据库体积、WAL、空闲页与核心表行数。
pub async fn get_storage_stats(
    State(state): State<SharedState>,
    _: Admin,
) -> AdminResult<Json<Value>> {
    let stats = state
        .store
        .storage_stats(&state.data_dir)
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(json!({
        "storage": stats,
        "sticky_bindings": state.runtime.sticky.len(),
    })))
}

#[derive(Deserialize)]
pub struct StorageMaintenanceBody {
    pub action: crate::storage::store::MaintenanceAction,
}

/// 手动触发数据库维护（WAL checkpoint / 增量空闲页回收 / PRAGMA optimize）。
pub async fn run_storage_maintenance(
    State(state): State<SharedState>,
    admin: Admin,
    Json(body): Json<StorageMaintenanceBody>,
) -> AdminResult<Json<Value>> {
    let result = state
        .store
        .run_maintenance(body.action)
        .await
        .map_err(AdminError::internal)?;
    let stats = state
        .store
        .storage_stats(&state.data_dir)
        .await
        .map_err(AdminError::internal)?;
    audit(&state, &admin, "storage_maintenance", result.action).await;
    Ok(Json(json!({
        "ok": true,
        "result": result,
        "storage": stats,
    })))
}

/// 清除某一把 Key 的失效标记与熔断（§12.3）。
///
/// 上游用 403 表达"分组被停用/权限不足"时，一次判定就会把这个 Key 记成失效；
/// 面板上那个徽标必须有对应的解除动作，否则管理员唯一的出路是重新粘一遍凭据。
/// 作用域是**这一把**：同账号其他 Key 的熔断状态不动（§4.2.1）。
pub async fn clear_key_faults(
    State(state): State<SharedState>,
    admin: Admin,
    Path((id, key_id)): Path<(String, String)>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    // 凭据摘要只有快照里有：动态状态表按"账号 + 摘要"归类，用错键会去清一条
    // 根本不存在的记录（§4.2.1）。
    let credential = state
        .runtime
        .credentials
        .current()
        .by_id(&account.id, &key_id)
        .cloned()
        .ok_or_else(|| AdminError::not_found("这个账号下没有这把 Key"))?;
    state
        .runtime
        .health
        .clear_key_faults(&credential.account_id, &credential.credential_digest);
    audit(&state, &admin, "clear_key_faults", &id).await;
    Ok(Json(json!({
        "ok": true,
        "key_id": key_id,
        "label": credential.label,
        "notice": "已清除这把 Key 的失效标记与熔断状态",
    })))
}

// ------------------------------------------------- 成本页与校准（§6.8）

/// 成本统计区间（§6.7 设置页口径之外的简单约定）：
/// `day` 当天 / `month` 本月。成本页不提供更细的自定义区间。
#[derive(Deserialize)]
pub struct CostQuery {
    pub period: Option<String>,
}

/// 成本页数据（§6.8）：以逻辑模型为单位组织，绝不跨模型加总。
///
/// 倍率是折扣不是价格：`倍率 × token` 只在同一逻辑模型内部与真实花销成正比。
/// 全局区域只显示不失真的量——请求总数与各账号占比。
pub async fn cost(
    State(state): State<SharedState>,
    _: Admin,
    Query(query): Query<CostQuery>,
) -> AdminResult<Json<Value>> {
    let now = crate::storage::now_unix();
    let since = match query.period.as_deref() {
        Some("month") => {
            // 本月起点：以 UTC 0 点为界，粗粒度即可，成本页是诊断视图不是账单。
            let days = OffsetDateTime::from_unix_timestamp(now)
                .unwrap_or(OffsetDateTime::UNIX_EPOCH)
                .day();
            now - (i64::from(days) - 1) * 86_400
        }
        // 默认按天。
        _ => now - 86_400,
    };

    // 保留期为 0 时明细不落库，成本口径改从内存汇总取（§24.2）。
    // 内存只覆盖当日，所以这种情况下即使请求的是"本月"也只能给当日数据，
    // 响应里用 `retention_off` 明确标注，不让前端把当日当本月。
    let retention_off = state.settings.get().retention_days == 0;
    let period_key = match query.period.as_deref() {
        Some("month") => "month",
        _ => "day",
    };
    let (usage, samples, call_samples) = if retention_off {
        let live_cost = state.runtime.live.cost_snapshot(now);
        let live_usage = live_cost.usage;
        let live_samples = live_cost.samples;
        let mut usage: Vec<crate::storage::store::CostUsageRow> = live_usage
            .iter()
            .flat_map(|((group_id, logical_model), entry)| {
                entry.per_account.iter().map(
                    move |(account_id, (requests, tokens, call_requests, call_cost_raw))| {
                        crate::storage::store::CostUsageRow {
                            group_id: group_id.clone(),
                            logical_model: logical_model.clone(),
                            account_id: account_id.clone(),
                            requests: *requests,
                            tokens: *tokens,
                            call_requests: *call_requests,
                            call_cost_raw: *call_cost_raw,
                        }
                    },
                )
            })
            .collect();
        usage.sort_by(|a, b| {
            (&a.group_id, &a.logical_model, &a.account_id).cmp(&(
                &b.group_id,
                &b.logical_model,
                &b.account_id,
            ))
        });
        let mut samples: Vec<crate::storage::store::CostSampleRow> = live_samples
            .iter()
            .flat_map(|((group_id, logical_model), entry)| {
                entry.by_multiplier.iter().map(move |(raw, requests)| {
                    crate::storage::store::CostSampleRow {
                        group_id: group_id.clone(),
                        logical_model: logical_model.clone(),
                        effective_multiplier: Multiplier::from_raw(*raw),
                        requests: *requests,
                        cheapest_available: None,
                        dearest_available: None,
                    }
                })
            })
            .collect();
        samples.sort_by(|a, b| {
            (&a.group_id, &a.logical_model, a.effective_multiplier.raw()).cmp(&(
                &b.group_id,
                &b.logical_model,
                b.effective_multiplier.raw(),
            ))
        });
        let mut call_samples: Vec<crate::storage::store::CostCallSampleRow> = live_samples
            .iter()
            .flat_map(|((group_id, logical_model), entry)| {
                let cheapest = entry.cheapest_call.map(Multiplier::from_raw);
                let dearest = entry.dearest_call.map(Multiplier::from_raw);
                entry.by_call_price.iter().map(move |(raw, requests)| {
                    crate::storage::store::CostCallSampleRow {
                        group_id: group_id.clone(),
                        logical_model: logical_model.clone(),
                        effective_call_price: Multiplier::from_raw(*raw),
                        requests: *requests,
                        cheapest_available: cheapest,
                        dearest_available: dearest,
                    }
                })
            })
            .collect();
        call_samples.sort_by(|a, b| {
            (&a.group_id, &a.logical_model, a.effective_call_price.raw()).cmp(&(
                &b.group_id,
                &b.logical_model,
                b.effective_call_price.raw(),
            ))
        });
        (usage, samples, call_samples)
    } else {
        state
            .cost_cache
            .get_or_load(period_key, || state.store.cost_summary(since))
            .await
            .map_err(AdminError::internal)?
    };
    let config = state.config.current();
    let multiplier_view = state.runtime.multipliers.view();

    #[derive(Clone, Copy)]
    struct ConfiguredCallPrice {
        enabled: bool,
        base: Multiplier,
        effective: Multiplier,
        source: &'static str,
    }

    // 预索引当前配置下各 `(group_id, logical_model, account_id)` 的实时按次价格
    //（同账号挂载多个上游别名目标时，启用中的目标优先于已停用目标，同为启用时取较低有效单价），
    // 以及每个 `(group_id, logical_model)` 当前全部合格目标的最便宜/最贵按次单价。
    let mut configured_call_by_target: HashMap<(String, String, String), ConfiguredCallPrice> =
        HashMap::new();
    let mut configured_call_bounds: HashMap<(String, String), (Multiplier, Multiplier)> =
        HashMap::new();
    for group in &config.groups {
        let limit = group.group.multiplier_limit;
        for (model_name, model_view) in &group.models {
            for target in &model_view.targets {
                let Some((base_price, src)) = target.base_call_price() else {
                    continue;
                };
                let eff_res = multiplier_view.effective(&target.account, limit, now);
                let eff_call = base_price.mul_ceil(eff_res.value);
                let enabled = target.account.enabled && target.target.enabled;
                let key = (
                    group.group.id.clone(),
                    model_name.clone(),
                    target.account.id.clone(),
                );
                let replace = match configured_call_by_target.get(&key) {
                    None => true,
                    Some(prev) => {
                        (enabled && !prev.enabled)
                            || (enabled == prev.enabled && eff_call < prev.effective)
                    }
                };
                if replace {
                    configured_call_by_target.insert(
                        key,
                        ConfiguredCallPrice {
                            enabled,
                            base: base_price,
                            effective: eff_call,
                            source: src.as_str(),
                        },
                    );
                }
                if enabled
                    && !target.account.is_backup
                    && eff_res.status.is_usable()
                    && eff_res.value <= limit
                {
                    configured_call_bounds
                        .entry((group.group.id.clone(), model_name.clone()))
                        .and_modify(|(min_p, max_p)| {
                            *min_p = (*min_p).min(eff_call);
                            *max_p = (*max_p).max(eff_call);
                        })
                        .or_insert((eff_call, eff_call));
                }
            }
        }
    }

    // 账号名与有效倍率从全量账号表解析：零目标或未分配账号不再被误标为"（已删除账号）"。
    let all_accounts = state
        .store
        .list_accounts()
        .await
        .map_err(AdminError::internal)?;
    let accounts: HashMap<&str, &Account> = all_accounts
        .iter()
        .map(|account| (account.id.as_str(), account))
        .collect();

    struct AccountCostEntry {
        name: String,
        account_id: String,
        requests: i64,
        tokens: i64,
        multiplier: Option<Multiplier>,
        base_call_price: Option<Multiplier>,
        effective_call_price: Option<Multiplier>,
        call_price_source: Option<&'static str>,
        call_requests: i64,
        call_cost_raw: i128,
    }

    // (group, model) → per-model 视图。请求级倍率与按次价格样本分别折叠成按请求次数加权的均值。
    #[derive(Default)]
    struct ModelCost {
        requests: i64,
        tokens: i64,
        per_account: Vec<AccountCostEntry>,
        weighted_sum: i128,
        weighted_count: i64,
        cheapest: Option<Multiplier>,
        dearest: Option<Multiplier>,
        call_weighted_sum: i128,
        call_weighted_count: i64,
        cheapest_call: Option<Multiplier>,
        dearest_call: Option<Multiplier>,
    }
    let mut models: std::collections::BTreeMap<(String, String), ModelCost> =
        std::collections::BTreeMap::new();

    for row in &usage {
        let entry = models
            .entry((row.group_id.clone(), row.logical_model.clone()))
            .or_default();
        entry.requests += row.requests;
        entry.tokens += row.tokens;
        let (name, multiplier) = match accounts.get(row.account_id.as_str()) {
            Some(account) => {
                let limit = config
                    .group_by_id(&row.group_id)
                    .map(|g| g.group.multiplier_limit)
                    .unwrap_or(Multiplier::ONE);
                let effective = multiplier_view.effective(account, limit, now).value;
                (account.name.clone(), Some(effective))
            }
            None => ("（已删除账号）".to_string(), None),
        };
        let (base_call_price, effective_call_price, call_price_source) =
            match configured_call_by_target
                .get(&(
                    row.group_id.clone(),
                    row.logical_model.clone(),
                    row.account_id.clone(),
                ))
                .copied()
            {
                Some(cfg) => (Some(cfg.base), Some(cfg.effective), Some(cfg.source)),
                None if row.call_requests > 0 => {
                    let avg_raw = ((row.call_cost_raw + row.call_requests as i128 / 2)
                        / row.call_requests as i128)
                        .clamp(0, i64::MAX as i128) as i64;
                    (None, Some(Multiplier::from_raw(avg_raw)), None)
                }
                None => (None, None, None),
            };
        entry.per_account.push(AccountCostEntry {
            name,
            account_id: row.account_id.clone(),
            requests: row.requests,
            tokens: row.tokens,
            multiplier,
            base_call_price,
            effective_call_price,
            call_price_source,
            call_requests: row.call_requests,
            call_cost_raw: row.call_cost_raw,
        });
    }

    for sample in &samples {
        let entry = models
            .entry((sample.group_id.clone(), sample.logical_model.clone()))
            .or_default();
        let weighted = (sample.effective_multiplier.raw() as i128) * (sample.requests as i128);
        entry.weighted_sum += weighted;
        entry.weighted_count += sample.requests;
        let some = Some(sample.effective_multiplier);
        entry.cheapest = entry.cheapest.min(some).or(some);
        entry.dearest = entry.dearest.max(some).or(some);
        // 反事实基准：请求发生时同模型内最便宜/最贵的**合格目标**倍率（§11.6）。
        // 它比"实际用过的倍率里的最低档"更诚实：流量从没落到最便宜那档时，
        // 后者会让"还能再省多少"恒为 0，把真实的优化空间吞掉（§6.8）。
        if let Some(available) = sample.cheapest_available {
            entry.cheapest = entry.cheapest.min(Some(available)).or(Some(available));
        }
        if let Some(available) = sample.dearest_available {
            entry.dearest = entry.dearest.max(Some(available)).or(Some(available));
        }
    }

    for sample in &call_samples {
        let entry = models
            .entry((sample.group_id.clone(), sample.logical_model.clone()))
            .or_default();
        let weighted = (sample.effective_call_price.raw() as i128) * (sample.requests as i128);
        entry.call_weighted_sum += weighted;
        entry.call_weighted_count += sample.requests;
        let some = Some(sample.effective_call_price);
        entry.cheapest_call = entry.cheapest_call.min(some).or(some);
        entry.dearest_call = entry.dearest_call.max(some).or(some);
        if let Some(available) = sample.cheapest_available {
            entry.cheapest_call = entry.cheapest_call.min(Some(available)).or(Some(available));
        }
        if let Some(available) = sample.dearest_available {
            entry.dearest_call = entry.dearest_call.max(Some(available)).or(Some(available));
        }
    }

    let model_views: Vec<Value> = models
        .into_iter()
        .map(|((group_id, name), mut cost)| {
            // 已有请求级按次反事实样本时严格使用请求发生时的候选区间（与倍率口径一致，
            // 避免事后降价或新接入低价渠道虚增历史请求的「可再省比例」）；仅在尚无按次样本
            //（如升级前历史记录）时用当前合格配置区间补位展示。
            if cost.call_weighted_count == 0
                && let Some(&(cfg_min, cfg_max)) =
                    configured_call_bounds.get(&(group_id.clone(), name.clone()))
            {
                cost.cheapest_call = Some(cfg_min);
                cost.dearest_call = Some(cfg_max);
            }
            let any_account_priced = cost
                .per_account
                .iter()
                .any(|acc| acc.effective_call_price.is_some());
            let all_accounts_priced = !cost.per_account.is_empty()
                && cost
                    .per_account
                    .iter()
                    .all(|acc| acc.effective_call_price.is_some());
            let billing_mode = if (cost.call_weighted_count > 0
                && cost.call_weighted_count >= cost.weighted_count)
                || (cost.call_weighted_count == 0 && all_accounts_priced)
            {
                "per_call"
            } else if cost.call_weighted_count > 0 || any_account_priced {
                "mixed"
            } else {
                "multiplier"
            };

            // 纯按次计费模型天然以请求次数为计费与占比口径；按倍率模型若有 Token 则按 Token，否则按请求数（§6.8）。
            let tokens_available = billing_mode != "per_call" && cost.tokens > 0;
            cost.per_account.sort_by_key(|entry| {
                if tokens_available {
                    -entry.tokens
                } else {
                    -entry.requests
                }
            });
            let total = if tokens_available {
                cost.tokens.max(1)
            } else {
                cost.requests.max(1)
            };
            // 加权均倍率：请求级样本按次数平均，四舍五入回定点域（展示用）。
            let weighted_avg = (cost.weighted_count > 0).then(|| {
                let scaled = (cost.weighted_sum + cost.weighted_count as i128 / 2)
                    / cost.weighted_count as i128;
                Multiplier::from_raw(scaled as i64)
            });
            let mult_saving = match (weighted_avg, cost.cheapest) {
                (Some(avg), Some(cheapest)) if avg.raw() > 0 && avg > cheapest => {
                    // 全用最便宜目标还能再省多少（§6.8：自我恭维的对立面）。
                    Some(round4(1.0 - cheapest.to_f64() / avg.to_f64()))
                }
                _ => None,
            };
            let weighted_avg_call = (cost.call_weighted_count > 0).then(|| {
                let scaled = (cost.call_weighted_sum + cost.call_weighted_count as i128 / 2)
                    / cost.call_weighted_count as i128;
                Multiplier::from_raw(scaled.clamp(0, i64::MAX as i128) as i64)
            });
            let call_saving = match (weighted_avg_call, cost.cheapest_call) {
                (Some(avg), Some(cheapest)) if avg.raw() > 0 && avg > cheapest => {
                    Some(round4(1.0 - cheapest.to_f64() / avg.to_f64()))
                }
                _ => None,
            };
            let primary_saving = if billing_mode == "per_call" {
                call_saving
            } else {
                mult_saving
            };
            let total_call_cost =
                (cost.call_weighted_count > 0).then(|| format_fixed_i128(cost.call_weighted_sum));
            let accounts_json: Vec<Value> = cost
                .per_account
                .iter()
                .map(|acc| {
                    let basis = if tokens_available {
                        acc.tokens as f64
                    } else {
                        acc.requests as f64
                    };
                    let call_cost =
                        (acc.call_requests > 0).then(|| format_fixed_i128(acc.call_cost_raw));
                    json!({
                        "account_id": acc.account_id,
                        "name": acc.name,
                        "requests": acc.requests,
                        "tokens": acc.tokens,
                        "share": round4(basis / total as f64),
                        "effective_multiplier": acc.multiplier,
                        "base_call_price": acc.base_call_price,
                        "effective_call_price": acc.effective_call_price,
                        "call_price_source": acc.call_price_source,
                        "call_requests": acc.call_requests,
                        "call_cost": call_cost,
                    })
                })
                .collect();
            let mut obj = json!({
                "group_id": group_id,
                "logical_model": name,
                "billing_mode": billing_mode,
                "requests": cost.requests,
                "tokens": cost.tokens,
                "share_basis": if tokens_available { "tokens" } else { "requests" },
                "accounts": accounts_json,
                "weighted_avg_multiplier": weighted_avg,
                "cheapest_multiplier": cost.cheapest,
                "dearest_multiplier": cost.dearest,
                // 只用它会更省，但没有备份——省的比例必须看得见（§6.8）。
                "saving_vs_cheapest": primary_saving,
                "single_target": cost.per_account.len() == 1,
            });
            if let Some(map) = obj.as_object_mut() {
                map.insert("call_requests".into(), json!(cost.call_weighted_count));
                map.insert("weighted_avg_call_price".into(), json!(weighted_avg_call));
                map.insert("total_call_cost".into(), json!(total_call_cost));
                map.insert("cheapest_call_price".into(), json!(cost.cheapest_call));
                map.insert("dearest_call_price".into(), json!(cost.dearest_call));
                map.insert("call_saving_vs_cheapest".into(), json!(call_saving));
                map.insert("multiplier_saving_vs_cheapest".into(), json!(mult_saving));
            }
            obj
        })
        .collect();

    // 全局区域：只显示不失真的量（§6.8）。没有任何跨模型的"总成本"。
    let total_requests: i64 = usage.iter().map(|r| r.requests).sum();
    let total_tokens: i64 = usage.iter().map(|r| r.tokens).sum();
    let tokens_available = total_tokens > 0;
    let mut by_account: std::collections::BTreeMap<String, (String, i64, i64)> =
        std::collections::BTreeMap::new();
    for row in &usage {
        let name = accounts
            .get(row.account_id.as_str())
            .map(|a| a.name.clone())
            .unwrap_or_else(|| "（已删除账号）".to_string());
        let entry = by_account
            .entry(row.account_id.clone())
            .or_insert((name, 0, 0));
        entry.1 += row.requests;
        entry.2 += row.tokens;
    }
    let account_shares: Vec<Value> = by_account
        .into_iter()
        .map(|(id, (name, requests, tokens))| {
            json!({
                "account_id": id,
                "name": name,
                "requests": requests,
                "tokens": tokens,
                "share": round4(if tokens_available {
                    tokens as f64 / total_tokens.max(1) as f64
                } else {
                    requests as f64 / total_requests.max(1) as f64
                }),
            })
        })
        .collect();

    Ok(Json(json!({
        "period": query.period.as_deref().unwrap_or("day"),
        "since": since,
        "total_requests": total_requests,
        "total_tokens": total_tokens,
        // 占比口径：区间内只要有任何一条记录带 Token 就按 Token，否则按请求数。
        "share_basis": if tokens_available { "tokens" } else { "requests" },
        // 保留期为 0 时明细不落库，这里的数字来自内存汇总，只覆盖当日（§24.2）。
        "retention_off": retention_off,
        "account_shares": account_shares,
        "models": model_views,
    })))
}

/// 将放大 `10^6` 倍的 `i128` 定点金额格式化为无精度损失的十进制字符串（与 `Multiplier::Display` 口径一致）。
fn format_fixed_i128(raw: i128) -> String {
    let scale = i128::from(crate::domain::fixed::SCALE);
    let sign = if raw < 0 { "-" } else { "" };
    let abs = raw.unsigned_abs();
    let units = abs / (scale as u128);
    let fraction = abs % (scale as u128);
    if fraction == 0 {
        format!("{sign}{units}")
    } else {
        let text = format!("{fraction:06}");
        format!("{sign}{units}.{}", text.trim_end_matches('0'))
    }
}

#[derive(Deserialize)]
pub struct CalibratePayload {
    pub logical_model: String,
    /// 站点后台报的该模型"倍率"或折算账面值，例如站点倍率 0.83。
    pub reported: Multiplier,
    /// 对账区间起点（unix 秒）。留空时取最近 30 天。
    pub period_start: Option<i64>,
}

/// 校准助手（§6.8）：按单模型对账，反算校准系数。
///
/// 公式：`校准系数 = 站点报的倍率 ÷ 网关侧该模型该账号的加权均倍率`。
/// 必须按单个模型对账——总用量对账会随模型组合漂移。
pub async fn calibrate_account(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Json(payload): Json<CalibratePayload>,
) -> AdminResult<Json<Value>> {
    let account = find_account(&state, &id).await?;
    let now = crate::storage::now_unix();
    let since = payload.period_start.unwrap_or(now - 30 * 86_400).max(0);
    if since >= now {
        return Err(AdminError::bad_request("对账区间起点必须在过去"));
    }

    let model = &payload.logical_model;
    let usage = state
        .store
        .calibration_usage(&id, model, since)
        .await
        .map_err(AdminError::internal)?;
    let Some(own_avg) = usage.weighted_multiplier() else {
        return Err(AdminError::bad_request(format!(
            "这个账号的模型 {model} 在对账区间内没有成功请求，无法校准"
        )));
    };
    if own_avg.raw() == 0 {
        return Err(AdminError::bad_request("加权均倍率为 0，无法反算"));
    }
    // 新系数 = 当前系数 × 站点报的倍率 ÷ 本账号的加权均倍率。网关记下的有效倍率
    // 已经乘过当前系数，直接拿它当分母并写成绝对值，系数不为 1 时每校准一次就
    // 漂移一次。只看本账号自己的样本：分组里其他账号的倍率与这笔账无关。
    let calibration = Multiplier::from_raw(
        (account.calibration.raw() as i128 * payload.reported.raw() as i128 / own_avg.raw() as i128)
            .min(i64::MAX as i128) as i64,
    );
    if calibration.raw() <= 0 || calibration.to_f64() > 100.0 {
        return Err(AdminError::bad_request(format!(
            "反算出的校准系数 {} 超出合理范围，请核对站点报的倍率",
            calibration
        )));
    }

    let record = crate::storage::store::CalibrationRecord {
        id: ids::calibration(),
        account_id: id.clone(),
        logical_model: model.clone(),
        period_start: since,
        period_end: now,
        gateway_requests: usage.requests,
        reported: payload.reported.to_string(),
        calibration: calibration.to_string(),
        created_at: now,
    };
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            tx.insert_calibration_record(&record)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    audit(&state, &admin, "calibrate_account", &id).await;

    Ok(Json(json!({
        "calibration": calibration.to_string(),
        "reported": payload.reported.to_string(),
        "previous_calibration": account.calibration.to_string(),
        "own_avg_multiplier": own_avg.to_string(),
        "gateway_requests": usage.requests,
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens,
    })))
}

/// 一个账号的最近校准记录。
pub async fn list_calibrations(
    State(state): State<SharedState>,
    _: Admin,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    find_account(&state, &id).await?;
    let records = state
        .store
        .list_calibration_records(&id, 20)
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(json!({
        "data": records.iter().map(|r| json!({
            "id": r.id,
            "logical_model": r.logical_model,
            "period_start": r.period_start,
            "period_end": r.period_end,
            "gateway_requests": r.gateway_requests,
            "reported": r.reported,
            "calibration": r.calibration,
            "created_at": r.created_at,
        })).collect::<Vec<_>>(),
    })))
}

// ------------------------------------------------- 备份与恢复（§23.5）

#[derive(Deserialize)]
pub struct BackupExportPayload {
    /// 备份密码。Argon2id 派生密钥用；绝不写入日志或审计。
    pub password: String,
}

/// 导出加密配置备份。响应体就是备份文件本身。
pub async fn export_backup(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<BackupExportPayload>,
) -> AdminResult<Response> {
    let bytes =
        crate::security::backup::export_backup(&state.store, &state.cipher, &payload.password)
            .await
            .map_err(|error| AdminError::bad_request(format!("{error:#}")))?;
    audit(&state, &admin, "backup_export", "config").await;
    let filename = format!(
        "akhub-backup-{}.json",
        time::OffsetDateTime::now_utc().date()
    );
    Ok((
        [
            (
                axum::http::header::CONTENT_TYPE,
                "application/json".to_string(),
            ),
            (
                axum::http::header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
        ],
        bytes,
    )
        .into_response())
}

#[derive(Deserialize)]
pub struct BackupImportPayload {
    pub password: String,
    /// 信封 JSON 的内容。前端直接读取用户选择的文件后以字符串传入。
    pub content: String,
}

/// 校验并原子恢复一份配置备份（§23.5）。
///
/// 恢复完成后：配置快照整体重建，动态运行状态（健康、粘性、评分）按新
/// 配置清空重建；倍率状态表用本机数据重播。
pub async fn import_backup(
    State(state): State<SharedState>,
    admin: Admin,
    Json(payload): Json<BackupImportPayload>,
) -> AdminResult<Json<Value>> {
    let content = payload.content.into_bytes();
    let password = payload.password;
    let data = tokio::task::spawn_blocking(move || {
        crate::security::backup::decrypt_backup(&content, &password)
    })
    .await
    .map_err(AdminError::internal)?
    .map_err(|error| AdminError::bad_request(format!("{error:#}")))?;

    // 引用校验（§23.5）：恢复前先验证备份内部一致性，不修改现有配置。
    let account_ids: HashSet<String> = data
        .accounts
        .iter()
        .filter_map(|a| str_of(a, "id"))
        .collect();
    let account_groups: HashMap<String, String> = data
        .accounts
        .iter()
        .filter_map(|a| Some((str_of(a, "id")?, str_of(a, "group_id")?)))
        .collect();
    let group_ids: HashSet<String> = data.groups.iter().filter_map(|g| str_of(g, "id")).collect();
    // 同组内账号名唯一：备份里若有两个同组同名账号，直接落库会撞上部分唯一
    // 索引，报出来是一句"内部错误 500"。这里先判一次，把是哪个分组、哪个名字
    // 说清楚——恢复备份失败本来就够让人紧张了，不该再给一个无从下手的错误。
    let mut claimed: HashSet<(String, String)> = HashSet::new();
    for account in &data.accounts {
        // 未分配账号在备份里没有 group_id（或为 null / 空串），是合法状态（§4.2.3）。
        let group = str_of(account, "group_id").unwrap_or_default();
        let name = str_of(account, "name").unwrap_or_default();
        if !group.is_empty() && !group_ids.contains(&group) {
            return Err(AdminError::bad_request(format!(
                "备份里的账号 {name} 引用了不存在的分组 {group}"
            )));
        }
        // 未分配之间允许重名，与运行时口径一致。
        if !group.is_empty() && !claimed.insert((group.clone(), name.clone())) {
            return Err(AdminError::bad_request(format!(
                "备份里的分组 {group} 有两个叫「{name}」的账号，同一分组内账号名必须唯一"
            )));
        }
    }
    let model_groups: HashMap<String, String> = data
        .logical_models
        .iter()
        .filter_map(|m| Some((str_of(m, "id")?, str_of(m, "group_id")?)))
        .collect();
    for model in &data.logical_models {
        let group = str_of(model, "group_id").unwrap_or_default();
        if !group_ids.contains(&group) {
            return Err(AdminError::bad_request(format!(
                "备份里的逻辑模型 {} 引用了不存在的分组 {group}",
                str_of(model, "name").unwrap_or_default()
            )));
        }
    }
    for target in &data.dispatch_targets {
        let model = str_of(target, "logical_model_id").unwrap_or_default();
        if !data
            .logical_models
            .iter()
            .any(|m| str_of(m, "id").as_deref() == Some(model.as_str()))
        {
            return Err(AdminError::bad_request(format!(
                "备份里的调度目标引用了不存在的逻辑模型 {model}"
            )));
        }
        let account = str_of(target, "account_id").unwrap_or_default();
        if !account_ids.contains(&account) {
            return Err(AdminError::bad_request(format!(
                "备份里的调度目标引用了不存在的账号 {account}"
            )));
        }
        let model_group = model_groups.get(&model).map(String::as_str);
        let account_group = account_groups.get(&account).map(String::as_str);
        if model_group.is_none() || model_group != account_group {
            return Err(AdminError::bad_request(format!(
                "备份里的调度目标 {model} 与账号 {account} 不属于同一分组"
            )));
        }
    }

    let pre_restore_watermark = state
        .store
        .import_backup(&data, &state.cipher)
        .await
        .map_err(AdminError::internal)?;
    // 动态状态整体作废：账号协议与模型可能都变了（§16.7）。
    state.runtime.evidence.clear();
    state.runtime.health.clear_all();
    // 内存实时汇总同理：它按 (分组, 模型, 账号) 归档，恢复之后这些键可能整个换
    // 了一批。不清的话成本页还会按恢复前的账号显示当日用量与倍率样本——管理员
    // 看到的会是「恢复成功、数字对不上」。
    state.runtime.live.clear();
    state
        .runtime
        .sub2api_sessions
        .clear_all_pending_up_to(pre_restore_watermark);
    // 恢复自己开事务写库；这里只推进修订号并切换快照。写入已成事实，不能再因
    // 版本冲突报失败。
    state
        .write_config(Revision::Any, async |_| -> AdminResult<()> { Ok(()) })
        .await?;
    // 撤销恢复前的下游定价快照并推进代次，防止旧站点的分组倍率继续参与路由。
    if let Ok((restored_ds, _)) = crate::downstream::load_config(&state.store, &state.cipher).await
    {
        if restored_ds.enabled {
            state
                .runtime
                .downstream
                .clear_for_config_change(&restored_ds);
            state.downstream_refresh.trigger();
        } else {
            state.runtime.downstream.replace_disabled(&restored_ds);
        }
    } else {
        state
            .runtime
            .downstream
            .replace_disabled(&crate::downstream::Config::default());
    }
    // 设置是内存快照：只写库不刷新的话，运行中的进程会继续用旧设置，
    // 直到下一次重启——那正好是"看起来恢复成功、实际没生效"（§23.5）。
    if let Some(raw) = state
        .store
        .app_setting(crate::app::SETTINGS_KEY)
        .await
        .map_err(AdminError::internal)?
        && let Ok(persisted) = serde_json::from_str::<crate::app::PersistedSettings>(&raw)
    {
        // 以当前设置为底再叠加：备份里有的字段用备份值，备份里没有的（例如
        // 更早版本导出的、还不含设置的备份）保持现状，不会被清成默认值。
        let restored = persisted.apply_to((*state.settings.get()).clone());
        state.settings.replace(restored);
    }
    audit(&state, &admin, "backup_import", "config").await;
    Ok(Json(json!({
        "groups": data.groups.len(),
        "accounts": data.accounts.len(),
        "logical_models": data.logical_models.len(),
        "dispatch_targets": data.dispatch_targets.len(),
    })))
}

fn str_of(value: &serde_json::Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

// -------------------------------------------------------------- 请求记录

/// 列表接口的分页参数（§7.4）。
#[derive(Deserialize)]
pub struct Pagination {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// 列表接口默认返回多少条、最多返回多少条（§7.4）。
const DEFAULT_PAGE: i64 = 200;
const MAX_PAGE: i64 = 1_000;

impl Pagination {
    /// 规范化成 \`(limit, offset)\`，把上限与非法值都夹住。
    fn resolve(&self) -> (usize, usize) {
        let limit = self.limit.unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE) as usize;
        let offset = self.offset.unwrap_or(0).max(0) as usize;
        (limit, offset)
    }
}

/// 给一个列表套上分页，返回 \`{data, total, limit, offset}\`。
///
/// 统一形状而不是各自为政：前端拿到 \`total\` 才知道要不要翻页。已经分页的
/// \`/requests\` 保持不变（它有自己的 limit 上限与筛选参数）。
fn paged<T: serde::Serialize>(items: Vec<T>, page: &Pagination) -> Json<Value> {
    let (limit, offset) = page.resolve();
    let total = items.len();
    let slice: Vec<&T> = items.iter().skip(offset).take(limit).collect();
    Json(json!({
        "data": slice,
        "total": total,
        "limit": limit,
        "offset": offset,
    }))
}

/// 请求记录的筛选参数（§6.6）。全部可选，空表示不限。
#[derive(Deserialize)]
pub struct RequestQuery {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    /// 起始时间（unix 秒，含）。
    pub since: Option<i64>,
    /// 结束时间（unix 秒，含）。
    pub until: Option<i64>,
    pub request_id: Option<String>,
    pub group_id: Option<String>,
    pub logical_model: Option<String>,
    pub upstream_model: Option<String>,
    pub http_status: Option<u16>,
    #[serde(default)]
    pub sort_by: crate::storage::store::RequestSort,
    #[serde(default)]
    pub sort_dir: crate::storage::store::SortDirection,
    pub target_id: Option<String>,
    pub account_id: Option<String>,
    /// `ok` 只看 2xx；`error` 只看失败。
    pub status: Option<String>,
    pub error_code: Option<String>,
}

fn trimmed_opt(value: &Option<String>) -> Option<&str> {
    value.as_deref().map(str::trim).filter(|v| !v.is_empty())
}

/// 请求元数据分页查询（§6.6）。永远不包含正文；支持按时间/ID/分组/模型/
/// 目标/账号/状态/错误码筛选，并返回命中总数供翻页。
pub async fn list_requests(
    State(state): State<SharedState>,
    _: Admin,
    Query(query): Query<RequestQuery>,
) -> AdminResult<Json<Value>> {
    // 错误码筛选只接受已知的错误码。自由文本 + 等值匹配的旧行为里，打错一个字
    // 会得到一个空列表，看起来像"这段时间没有失败"——比报错危险得多。
    let error_code = trimmed_opt(&query.error_code).map(str::to_string);
    if let Some(code) = error_code.as_deref()
        && !crate::gateway::error::ErrorCode::is_record_code(code)
    {
        return Err(AdminError::bad_request(format!(
            "未知的错误码「{code}」。可用值：{}",
            crate::gateway::error::ErrorCode::record_codes().join("、")
        )));
    }
    if query
        .http_status
        .is_some_and(|status| !(100..=599).contains(&status))
    {
        return Err(AdminError::bad_request("HTTP 状态码应在 100 至 599 之间"));
    }
    if !matches!(
        trimmed_opt(&query.status),
        None | Some("ok" | "error" | "failed" | "recovered")
    ) {
        return Err(AdminError::bad_request("未知的请求状态"));
    }
    let filter = crate::storage::store::RequestFilter {
        since: query.since,
        until: query.until,
        request_id: trimmed_opt(&query.request_id).map(str::to_string),
        group_id: trimmed_opt(&query.group_id).map(str::to_string),
        logical_model: trimmed_opt(&query.logical_model).map(str::to_string),
        target_id: trimmed_opt(&query.target_id).map(str::to_string),
        upstream_model: trimmed_opt(&query.upstream_model).map(str::to_string),
        http_status: query.http_status,
        sort_by: query.sort_by,
        sort_dir: query.sort_dir,
        account_id: trimmed_opt(&query.account_id).map(str::to_string),
        status: trimmed_opt(&query.status).map(str::to_string),
        error_code,
    };
    let (records, total) = state
        .store
        .list_request_records_filtered(
            &filter,
            query.limit.unwrap_or(50),
            query.offset.unwrap_or(0),
        )
        .await
        .map_err(AdminError::internal)?;

    let items: Vec<Value> = records
        .iter()
        .map(|record| {
            // 尝试明细先单独构造成数组：直接内联会让 json! 展开深度超过递归上限。
            let attempts_detail: Vec<Value> = record
                .attempts_detail
                .iter()
                .map(|attempt| {
                    json!({
                        "seq": attempt.seq,
                        "target_id": attempt.target_id,
                        "account_id": attempt.account_id,
                        "key_id": attempt.key_id,
                        "key_label": attempt.key_label,
                        "upstream_model": attempt.upstream_model,
                        "endpoint": attempt.endpoint,
                        "started_at": attempt.started_at,
                        "duration_ms": attempt.duration_ms,
                        "outcome": attempt.outcome,
                        "error_code": attempt.error_code,
                        // 这一次尝试真正发给上游的状态码；网关自己判定的失败是
                        // null，与"上游拒绝"分得开（§6.6）。
                        "upstream_status": attempt.upstream_status,
                        // 这一次尝试实际发出去的思考档位；null = 不指定（§14.6）。
                        "effort": attempt.effort,
                        "counts_against_budget": attempt.counts_against_budget,
                    })
                })
                .collect();
            let mut obj = json!({
                "request_id": record.request_id,
                "started_at": record.started_at,
                "duration_ms": record.duration_ms,
                "protocol": record.protocol.as_str(),
                "streaming": record.streaming,
                "group_id": record.group_id,
                "logical_model": record.logical_model,
                "target_id": record.target_id,
                "account_id": record.account_id,
                "upstream_model": record.upstream_model,
                "request_bytes": record.request_bytes,
                "upstream_status": record.upstream_status,
                "http_status": record.http_status,
                "error_code": record.error_code,
                "endpoint": record.endpoint,
                "degraded": record.degraded,
                "effective_multiplier": record.effective_multiplier,
                "cheapest_multiplier": record.cheapest_multiplier,
                "dearest_multiplier": record.dearest_multiplier,
                "attempts": record.attempts,
                "queued_ms": record.queued_ms,
                "sticky_hit": record.sticky_hit,
                "sticky_kept": record.sticky_kept,
                "first_token_ms": record.first_token_ms,
                "input_tokens": record.input_tokens,
                "output_tokens": record.output_tokens,
                "config_version": record.config_version,
                "sticky_wait_ms": record.sticky_wait_ms,
                "sticky_freshness": record.sticky_freshness,
                "sticky_origin": record.sticky_origin,
                "output_tps": record.output_tps,
                "cache_read_tokens": record.cache_read_tokens,
                "cache_write_tokens": record.cache_write_tokens,
                "reasoning_tokens": record.reasoning_tokens,
                "multiplier_source": record.multiplier_source,
                "quota_status": record.quota_status,
                "filter_summary": record.filter_summary,
                "filter_details": record.filter_details,
                "selected_layer": record.selected_layer,
                "effort_retries": record.effort_retries,
                "attempts_detail": attempts_detail,
            });
            if let Some(map) = obj.as_object_mut() {
                map.insert("key_id".to_string(), json!(record.key_id));
                map.insert("key_label".to_string(), json!(record.key_label));
                map.insert(
                    "effective_call_price".to_string(),
                    json!(record.effective_call_price),
                );
                map.insert(
                    "cheapest_call_price".to_string(),
                    json!(record.cheapest_call_price),
                );
                map.insert(
                    "dearest_call_price".to_string(),
                    json!(record.dearest_call_price),
                );
            }
            obj
        })
        .collect();
    Ok(Json(json!({ "data": items, "total": total })))
}

// ---------------------------------------------------------------- 辅助

async fn find_group(state: &SharedState, id: &str) -> AdminResult<Group> {
    state
        .store
        .list_groups()
        .await
        .map_err(AdminError::internal)?
        .into_iter()
        .find(|g| g.id == id)
        .ok_or_else(|| AdminError::not_found("分组不存在"))
}

async fn find_account(state: &SharedState, id: &str) -> AdminResult<Account> {
    state
        .store
        .list_accounts()
        .await
        .map_err(AdminError::internal)?
        .into_iter()
        .find(|a| a.id == id)
        .ok_or_else(|| AdminError::not_found("账号不存在"))
}

fn require_name(raw: &str, field: &str) -> AdminResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AdminError::bad_request(format!("{field}不能为空")));
    }
    if trimmed.chars().count() > 100 {
        return Err(AdminError::bad_request(format!(
            "{field}不能超过 100 个字符"
        )));
    }
    Ok(trimmed.to_string())
}

/// 调度权重五项之和必须为 100（§6.3）。
fn validate_weights(weights: SchedulingWeights) -> AdminResult<SchedulingWeights> {
    if !weights.is_valid() {
        return Err(AdminError::bad_request(format!(
            "五个调度权重之和必须为 100，当前为 {}",
            weights.sum()
        )));
    }
    Ok(weights)
}

fn validate_priority(priority: i32) -> AdminResult<i32> {
    if !(0..=100).contains(&priority) {
        return Err(AdminError::bad_request("人工优先级必须在 0 到 100 之间"));
    }
    Ok(priority)
}

/// RPM / TPM / 最大并发都必须为正；想"不限"就把字段留空（§17.1）。
///
/// 允许写 0 是个陷阱：它看起来像"不限"，实际会把目标永久锁死。
fn validate_limits(limits: Limits) -> AdminResult<Limits> {
    for (value, field) in [
        (limits.rpm, "RPM"),
        (limits.tpm, "TPM"),
        (limits.max_concurrency, "最大并发"),
    ] {
        if value == Some(0) {
            return Err(AdminError::bad_request(format!(
                "{field}不能为 0；不需要限制时请留空"
            )));
        }
    }
    Ok(limits)
}

/// 自动倍率来源必须配齐它需要的凭据（§11.2）。
///
/// `site_available` 表示该 Base URL 已经配了站点级凭据（§6.4）：账号自己不填
/// 也能工作，此时不再强制要求账号级令牌与用户 ID。
fn validate_multiplier_source(
    mode: MultiplierMode,
    new_api_token: Option<&str>,
    new_api_user_id: Option<&str>,
    site_available: bool,
) -> AdminResult<()> {
    if mode != MultiplierMode::NewApi || site_available {
        return Ok(());
    }
    // New API 的 sk-xxx 不被分组接口接受，必须另外提供访问令牌与用户 ID；
    // 缺任何一个就只能用手动倍率，写进去只会让探针每 5 分钟失败一次。
    if new_api_token.is_none_or(str::is_empty) {
        return Err(AdminError::bad_request(
            "New API 自动倍率需要在个人设置页生成的访问令牌",
        ));
    }
    if new_api_user_id.is_none_or(str::is_empty) {
        return Err(AdminError::bad_request(
            "New API 自动倍率需要用户 ID（New-Api-User 请求头）",
        ));
    }
    Ok(())
}

/// 校验队列最长等待：0（跟随请求总超时）到 1 小时之间。
fn validate_max_wait(value: Option<u32>) -> AdminResult<u32> {
    let value = value.unwrap_or(60);
    if value > 3600 {
        return Err(AdminError::bad_request("队列最长等待不能超过 3600 秒"));
    }
    Ok(value)
}

fn validate_management_url(
    raw: Option<String>,
    allow_private: bool,
) -> AdminResult<Option<String>> {
    trimmed(raw)
        .map(|url| {
            validate_base_url(&url, allow_private).map_err(|err| {
                AdminError::new(err.status, format!("管理地址不可用：{}", err.message))
            })
        })
        .transpose()
}

/// 校验 Base URL；未开启内网访问时同时执行 SSRF 网段检查（§23.3）。
fn validate_base_url(raw: &str, allow_private: bool) -> AdminResult<String> {
    match url_guard::validate_base_url(raw) {
        Ok(url) => Ok(normalize_base_url(&url)),
        // `BlockedAddress` 只在协议、主机等检查全部通过之后才会产生，所以
        // 显式开启内网访问的账号可以安全地放行这一种错误，而不放行其它。
        Err(url_guard::UrlGuardError::BlockedAddress(_)) if allow_private => {
            let url = reqwest::Url::parse(raw.trim())
                .map_err(|e| AdminError::bad_request(format!("Base URL 无法解析：{e}")))?;
            Ok(normalize_base_url(&url))
        }
        Err(error) => Err(AdminError::bad_request(error.to_string())),
    }
}

fn normalize_base_url(url: &reqwest::Url) -> String {
    url.as_str().trim_end_matches('/').to_string()
}

/// 唯一约束冲突返回 409，其余按内部错误处理。
fn conflict_or_internal(error: anyhow::Error, message: &str) -> AdminError {
    let text = format!("{error:#}");
    if text.contains("UNIQUE constraint failed") {
        AdminError::conflict(message)
    } else {
        AdminError::internal(error)
    }
}

/// 把账号插队到下一轮倍率刷新。
///
/// 建号/改号之后必须做这一步。定时刷新是 5 分钟一轮、再叠加 0–25% 的稳定抖动
/// （§11.3），最坏要等 6.25 分钟才首次探测；这期间列表上显示的是"初始倍率"
/// 占位值（前端留空补 1），管理员会以为倍率配错了——现场就是这个观感。
/// 插队把它压到一次 tick（10 秒）以内。
///
/// 手动来源不插队：它不需要探测，插了也只是白跑一轮。
fn kick_multiplier_refresh(state: &SharedState, account: &Account) {
    if account.enabled && account.multiplier_mode.is_automatic() {
        state.refresh.force(&account.id);
    }
}

/// 把已启用账号插队到模型/上游价格同步队列并立刻唤醒后台任务（§16.2）。
fn kick_model_sync(state: &SharedState, account: &Account) {
    if account.enabled {
        state.model_sync.force(&account.id);
    }
}

async fn audit(state: &SharedState, admin: &Admin, action: &str, object: &str) {
    audit_result(state, admin, action, object, "ok").await;
}

/// 带结果的审计：测试连接、刷新倍率这类动作可能失败，失败也要留痕（§7.4）。
async fn audit_result(
    state: &SharedState,
    admin: &Admin,
    action: &str,
    object: &str,
    result: &str,
) {
    if let Err(error) = state
        .store
        .record_audit(&admin.username, action, object, result)
        .await
    {
        tracing::warn!(%error, action, "写入审计日志失败");
    }
}

#[derive(Deserialize)]
pub struct DownstreamPricingPatch {
    pub enabled: Option<bool>,
    pub base_url: Option<String>,
    pub allow_private_network: Option<bool>,
    pub refresh_secs: Option<u64>,
    pub cny_per_usd: Option<Multiplier>,
    pub max_stale_secs: Option<u64>,
    pub peak_tz_offset_hours: Option<i32>,
    pub fail_closed_on_missing_price: Option<bool>,
    pub fail_closed_on_stale: Option<bool>,
    /// 留空或省略表示保持不变；传非空字符串覆盖并加密落库。
    pub admin_token: Option<String>,
    /// 传 `true` 显式清除已保存的管理员令牌。
    pub clear_admin_token: Option<bool>,
}

#[derive(Serialize)]
pub struct DownstreamPreviewBlockDto {
    pub group_id: String,
    pub group_name: String,
    pub logical_model: String,
    pub account_id: String,
    pub account_name: String,
    pub upstream_model: String,
    pub kind: &'static str,
    pub reason: String,
    pub would_block_now: bool,
}

#[derive(Serialize)]
pub struct DownstreamGroupSummaryDto {
    pub id: i64,
    pub name: String,
    pub platform: String,
    pub rate_multiplier: Multiplier,
    pub effective_rate_multiplier: Multiplier,
    pub image_rate_independent: bool,
    pub image_rate_multiplier: Option<Multiplier>,
    pub models: usize,
}

#[derive(Serialize)]
pub struct DownstreamPricingDto {
    pub enabled: bool,
    pub base_url: String,
    pub allow_private_network: bool,
    pub refresh_secs: u64,
    pub cny_per_usd: Multiplier,
    pub max_stale_secs: u64,
    pub peak_tz_offset_hours: i32,
    pub fail_closed_on_missing_price: bool,
    pub fail_closed_on_stale: bool,
    pub has_admin_token: bool,
    pub refreshed_at: Option<i64>,
    pub stale: bool,
    pub last_error: Option<String>,
    pub groups: Vec<DownstreamGroupSummaryDto>,
    pub preview_blocked: Vec<DownstreamPreviewBlockDto>,
}

fn downstream_pricing_dto(
    state: &SharedState,
    cfg: &crate::downstream::Config,
    has_admin_token: bool,
) -> DownstreamPricingDto {
    let view = state.runtime.downstream.view();
    let snap = view.snapshot();
    let now = crate::storage::now_unix();
    let groups = snap
        .groups
        .iter()
        .map(|g| DownstreamGroupSummaryDto {
            id: g.id,
            name: g.name.clone(),
            platform: g.platform.clone(),
            rate_multiplier: g.rate_multiplier,
            effective_rate_multiplier: g.effective_rate_multiplier(now, snap.peak_tz_offset_secs),
            image_rate_independent: g.image_rate_independent,
            image_rate_multiplier: g.image_rate_multiplier,
            models: g.models.len(),
        })
        .collect();
    let mut preview_blocked = Vec::new();
    // 只有已拉取到下游快照（或门控已启用）时才做全站模拟预览，避免未配置时误报全站 snapshot_stale。
    if cfg.enabled || !snap.groups.is_empty() {
        let config = state.config.current();
        let multipliers = state.runtime.multipliers.view();
        for group_view in &config.groups {
            if !group_view.group.enforce_downstream_price {
                continue;
            }
            for (model_name, model_view) in &group_view.models {
                for target in &model_view.targets {
                    if !target.account.enabled || !target.target.enabled {
                        continue;
                    }
                    let effective = multipliers.effective(
                        &target.account,
                        group_view.group.multiplier_limit,
                        now,
                    );
                    if !effective.status.is_usable()
                        || effective.value > group_view.group.multiplier_limit
                    {
                        continue;
                    }
                    if let Some(decision) = view.preview_target_detailed(
                        cfg.fail_closed_on_missing_price,
                        cfg.fail_closed_on_stale,
                        &group_view.group,
                        target,
                        model_name,
                        effective.value,
                        now,
                    ) {
                        preview_blocked.push(DownstreamPreviewBlockDto {
                            group_id: group_view.group.id.clone(),
                            group_name: group_view.group.name.clone(),
                            logical_model: model_name.clone(),
                            account_id: target.account.id.clone(),
                            account_name: target.account.name.clone(),
                            upstream_model: target.target.upstream_model.clone(),
                            kind: decision.kind.as_str(),
                            reason: decision.reason,
                            would_block_now: cfg.enabled,
                        });
                    }
                }
            }
        }
        // 最多展示 200 条影响预览，按类型与分组名稳定排序。
        preview_blocked.sort_by(|a, b| {
            (a.kind, &a.group_name, &a.logical_model, &a.account_name).cmp(&(
                b.kind,
                &b.group_name,
                &b.logical_model,
                &b.account_name,
            ))
        });
        preview_blocked.truncate(200);
    }
    DownstreamPricingDto {
        enabled: cfg.enabled,
        base_url: cfg.base_url.clone(),
        allow_private_network: cfg.allow_private_network,
        refresh_secs: cfg.refresh_secs,
        cny_per_usd: cfg.cny_per_usd,
        max_stale_secs: cfg.max_stale_secs,
        peak_tz_offset_hours: cfg.peak_tz_offset_hours,
        fail_closed_on_missing_price: cfg.fail_closed_on_missing_price,
        fail_closed_on_stale: cfg.fail_closed_on_stale,
        has_admin_token,
        refreshed_at: snap.refreshed_at,
        stale: snap.is_stale(now),
        last_error: snap.last_error.clone(),
        groups,
        preview_blocked,
    }
}

pub async fn get_downstream_pricing(
    State(state): State<SharedState>,
    _admin: Admin,
) -> AdminResult<Json<DownstreamPricingDto>> {
    let (cfg, token) = crate::downstream::load_config(&state.store, &state.cipher)
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(downstream_pricing_dto(&state, &cfg, token.is_some())))
}

pub async fn update_downstream_pricing(
    State(state): State<SharedState>,
    admin: Admin,
    Json(patch): Json<DownstreamPricingPatch>,
) -> AdminResult<Json<DownstreamPricingDto>> {
    let (old_cfg, existing_token) = crate::downstream::load_config(&state.store, &state.cipher)
        .await
        .map_err(AdminError::internal)?;
    let mut cfg = old_cfg.clone();
    if let Some(enabled) = patch.enabled {
        cfg.enabled = enabled;
    }
    if let Some(base_url) = patch.base_url {
        cfg.base_url = base_url.trim().trim_end_matches('/').to_string();
    }
    if let Some(allow_private) = patch.allow_private_network {
        cfg.allow_private_network = allow_private;
    }
    if let Some(refresh_secs) = patch.refresh_secs {
        cfg.refresh_secs = refresh_secs;
    }
    if let Some(cny_per_usd) = patch.cny_per_usd {
        cfg.cny_per_usd = cny_per_usd;
    }
    if let Some(max_stale_secs) = patch.max_stale_secs {
        cfg.max_stale_secs = max_stale_secs;
    }
    if let Some(offset) = patch.peak_tz_offset_hours {
        cfg.peak_tz_offset_hours = offset;
    }
    if let Some(flag) = patch.fail_closed_on_missing_price {
        cfg.fail_closed_on_missing_price = flag;
    }
    if let Some(flag) = patch.fail_closed_on_stale {
        cfg.fail_closed_on_stale = flag;
    }
    cfg.validate()
        .map_err(|e| AdminError::bad_request(e.to_string()))?;

    let token_update = if patch.clear_admin_token.unwrap_or(false) {
        Some(None)
    } else if let Some(raw) = patch.admin_token.as_deref() {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(Some(trimmed))
        }
    } else {
        None
    };

    let origin_changed = crate::downstream::origin_key(&old_cfg.base_url)
        != crate::downstream::origin_key(&cfg.base_url);
    let has_token = state
        .write_config(admin.revision, async |tx| -> AdminResult<bool> {
            crate::downstream::save_config_in_tx(
                tx,
                &state.cipher,
                &old_cfg,
                &cfg,
                token_update,
                existing_token.is_some(),
            )
            .await
            .map_err(|e| AdminError::bad_request(e.to_string()))
        })
        .await?;
    state.price_sync.clear_downstream_cooldown();
    if origin_changed {
        state.runtime.downstream.clear_for_config_change(&cfg);
        if cfg.enabled {
            state.downstream_refresh.trigger();
        }
    } else {
        state.runtime.downstream.apply_runtime_flags(&cfg);
        if cfg.enabled {
            let _ = crate::downstream::sync_group_multipliers_from_downstream(&state).await;
            state.downstream_refresh.trigger();
        }
    }
    audit(&state, &admin, "update_downstream_pricing", "downstream").await;
    Ok(Json(downstream_pricing_dto(&state, &cfg, has_token)))
}

pub async fn refresh_downstream_pricing(
    State(state): State<SharedState>,
    admin: Admin,
) -> AdminResult<Json<DownstreamPricingDto>> {
    let (cfg, token) = crate::downstream::load_config(&state.store, &state.cipher)
        .await
        .map_err(AdminError::internal)?;
    crate::downstream::refresh_for_preview_or_live(
        &state.store,
        &state.cipher,
        &state.upstream,
        &state.runtime.downstream,
    )
    .await
    .map_err(|e| AdminError::bad_request(format!("刷新下游 Sub2API 定价失败：{e:#}")))?;
    if cfg.enabled {
        let _ = crate::downstream::sync_group_multipliers_from_downstream(&state).await;
    }
    state.price_sync.clear_downstream_cooldown();
    audit(&state, &admin, "refresh_downstream_pricing", "downstream").await;
    Ok(Json(downstream_pricing_dto(&state, &cfg, token.is_some())))
}

#[derive(Deserialize)]
pub struct ProfitAuditQuery {
    #[serde(default)]
    pub thin_margin_pct: Option<f64>,
    #[serde(default)]
    pub balance_threshold_usd: Option<f64>,
}

#[derive(Deserialize)]
pub struct BalanceThresholdQuery {
    #[serde(default)]
    pub balance_threshold_usd: Option<f64>,
}

#[derive(Deserialize)]
pub struct BalanceRefreshQuery {
    #[serde(default)]
    pub balance_threshold_usd: Option<f64>,
    #[serde(default)]
    pub site_key: Option<String>,
}

/// 盈利总览体检接口：仅统计已启用且已分配分组的账号及其生效模型，非阻塞读取余额缓存。
pub async fn profit_audit(
    State(state): State<SharedState>,
    _admin: Admin,
    Query(query): Query<ProfitAuditQuery>,
) -> AdminResult<Json<crate::profit_audit::ProfitAuditReport>> {
    let thin_margin_pct = query
        .thin_margin_pct
        .filter(|v| v.is_finite())
        .unwrap_or(crate::profit_audit::DEFAULT_THIN_MARGIN_PCT);
    let balance_threshold_usd = query
        .balance_threshold_usd
        .filter(|v| v.is_finite())
        .unwrap_or(crate::balance::DEFAULT_BALANCE_THRESHOLD_USD);
    let report = crate::profit_audit::build_report(&state, thin_margin_pct, balance_threshold_usd)
        .await
        .map_err(AdminError::internal)?;
    Ok(Json(report))
}

const MAX_BALANCE_AUDIT_OBJECT_CHARS: usize = 200;

fn normalize_balance_site_key(raw: Option<&str>) -> AdminResult<Option<String>> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let normalized = crate::balance::normalize_site_filter(trimmed);
    if normalized.is_empty() {
        return Err(AdminError::new(StatusCode::BAD_REQUEST, "无效的站点标识"));
    }
    Ok(Some(normalized))
}

fn balance_refresh_audit_object(site_key: Option<&str>) -> String {
    match site_key {
        Some(key) => crate::security::redact::text(key)
            .chars()
            .take(MAX_BALANCE_AUDIT_OBJECT_CHARS)
            .collect(),
        None => "all".to_string(),
    }
}

/// 手动并发刷新全部已启用账号（或指定 `site_key` 下账号）的上游余额（全局并发上限 6）。
pub async fn refresh_balances(
    State(state): State<SharedState>,
    admin: Admin,
    Query(query): Query<BalanceRefreshQuery>,
) -> AdminResult<Json<crate::balance::BalanceRefreshResult>> {
    let threshold = query
        .balance_threshold_usd
        .filter(|v| v.is_finite())
        .unwrap_or(crate::balance::DEFAULT_BALANCE_THRESHOLD_USD);
    let site_key = normalize_balance_site_key(query.site_key.as_deref())?;
    let cny_per_usd = crate::balance::current_cny_per_usd(&state).await;
    let result = crate::balance::refresh_all_enabled(
        &state,
        threshold,
        cny_per_usd,
        true,
        site_key.as_deref(),
    )
    .await
    .map_err(AdminError::internal)?;
    let audit_object = balance_refresh_audit_object(site_key.as_deref());
    audit(&state, &admin, "refresh_balances", &audit_object).await;
    Ok(Json(result))
}

/// 手动刷新单个账号的上游余额。
pub async fn refresh_account_balance(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
    Query(query): Query<BalanceThresholdQuery>,
) -> AdminResult<Json<crate::balance::AccountBalanceSnapshot>> {
    let account = find_account(&state, &id).await?;
    let threshold = query
        .balance_threshold_usd
        .filter(|v| v.is_finite())
        .unwrap_or(crate::balance::DEFAULT_BALANCE_THRESHOLD_USD);
    let cny_per_usd = crate::balance::current_cny_per_usd(&state).await;
    let snapshot = crate::balance::refresh_account(&state, &account, threshold, cny_per_usd).await;
    audit(&state, &admin, "refresh_account_balance", &account.id).await;
    Ok(Json(snapshot))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weights_must_sum_to_one_hundred() {
        assert!(validate_weights(SchedulingWeights::default()).is_ok());
        let bad = SchedulingWeights {
            multiplier: 50,
            reliability: 25,
            first_token: 15,
            throughput: 10,
            cache_hit: 10,
        };
        let error = validate_weights(bad).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("110"));
    }

    #[test]
    fn priority_is_bounded_to_zero_through_one_hundred() {
        assert!(validate_priority(0).is_ok());
        assert!(validate_priority(100).is_ok());
        assert!(validate_priority(-1).is_err());
        assert!(validate_priority(101).is_err());
    }

    #[test]
    fn names_are_trimmed_and_bounded() {
        assert_eq!(require_name("  主力  ", "分组名称").unwrap(), "主力");
        assert!(require_name("   ", "分组名称").is_err());
        assert!(require_name(&"x".repeat(101), "分组名称").is_err());
    }

    #[test]
    fn private_base_urls_need_the_explicit_opt_in() {
        assert!(validate_base_url("http://127.0.0.1:8080", false).is_err());
        assert!(validate_base_url("http://127.0.0.1:8080", true).is_ok());
        // 开启内网访问也不能绕过协议限制。
        assert!(validate_base_url("file:///etc/passwd", true).is_err());
    }

    #[test]
    fn public_base_urls_are_normalised() {
        assert_eq!(
            validate_base_url("https://api.anthropic.com/", false).unwrap(),
            "https://api.anthropic.com"
        );
    }

    #[test]
    fn display_dimensions_cover_all_protocols_and_streaming_modes() {
        for &protocol in Protocol::all() {
            for streaming in [true, false] {
                assert!(
                    DISPLAY_DIMENSIONS.contains(&Dimension {
                        protocol,
                        streaming,
                    }),
                    "缺少展示维度: ({protocol:?}, streaming={streaming})"
                );
            }
        }
    }

    #[test]
    fn build_test_request_matches_each_protocol_contract() {
        let (ep, url, body) = build_test_request(
            "https://generativelanguage.googleapis.com",
            Protocol::Gemini,
            "gemini-2.5-pro",
        )
        .unwrap();
        assert_eq!(ep, crate::upstream::Endpoint::GeminiGenerateContent);
        assert_eq!(
            url.as_str(),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:generateContent"
        );
        assert_eq!(body["contents"][0]["parts"][0]["text"], "hi");
        assert_eq!(body["generationConfig"]["maxOutputTokens"], 8);
        assert!(body.get("model").is_none());

        let (ep, url, body) = build_test_request(
            "https://api.openai.com",
            Protocol::OpenAiResponses,
            "gpt-5.2",
        )
        .unwrap();
        assert_eq!(ep, crate::upstream::Endpoint::Responses);
        assert_eq!(url.as_str(), "https://api.openai.com/v1/responses");
        assert_eq!(body["model"], "gpt-5.2");
        assert_eq!(body["input"], "hi");
        assert_eq!(body["max_output_tokens"], 16);
        assert!(body.get("messages").is_none());

        let (ep, url, body) =
            build_test_request("https://api.openai.com/v1", Protocol::OpenAiChat, "gpt-4o")
                .unwrap();
        assert_eq!(ep, crate::upstream::Endpoint::ChatCompletions);
        assert_eq!(url.as_str(), "https://api.openai.com/v1/chat/completions");
        assert_eq!(body["messages"][0]["content"], "hi");
        assert_eq!(body["max_tokens"], 8);

        let (ep, url, body) = build_test_request(
            "https://api.anthropic.com",
            Protocol::AnthropicMessages,
            "claude-sonnet-4-5",
        )
        .unwrap();
        assert_eq!(ep, crate::upstream::Endpoint::Messages);
        assert_eq!(url.as_str(), "https://api.anthropic.com/v1/messages");
        assert_eq!(body["messages"][0]["content"], "hi");
        assert_eq!(body["max_tokens"], 8);
    }

    #[test]
    fn balance_refresh_site_key_normalizes_redacts_and_caps_audit_object() {
        assert_eq!(normalize_balance_site_key(None).unwrap(), None);
        assert_eq!(normalize_balance_site_key(Some("   ")).unwrap(), None);
        assert_eq!(balance_refresh_audit_object(None), "all");

        let key = normalize_balance_site_key(Some(
            "https://API.SMZ6.COM/V1?key=sk-1234567890abcdef123456#frag",
        ))
        .unwrap();
        assert_eq!(key.as_deref(), Some("https://api.smz6.com/V1"));
        let audited = balance_refresh_audit_object(key.as_deref());
        assert_eq!(audited, "https://api.smz6.com/V1");
        assert!(!audited.contains("sk-1234567890"));
        assert!(!audited.contains('?'));

        // 含 /proxy/v1 的站点键回传时不二次剥离 /v1，仍会剥离查询串。
        let nested_key = normalize_balance_site_key(Some(
            "https://relay.example.com/proxy/v1?key=sk-1234567890abcdef#x",
        ))
        .unwrap();
        assert_eq!(
            nested_key.as_deref(),
            Some("https://relay.example.com/proxy/v1")
        );
        assert_eq!(
            balance_refresh_audit_object(nested_key.as_deref()),
            "https://relay.example.com/proxy/v1"
        );

        // 非 URL 且包含密钥片段时仍会剥离查询串、脱敏并截断到 200 字符。
        let secret = "sk-abcdefghijklmnopqrstuvwxyz123456";
        let raw_non_url = format!("{secret} {}?token=topsecret", "site ".repeat(60));
        let non_url_key = normalize_balance_site_key(Some(&raw_non_url)).unwrap();
        let non_url_audit = balance_refresh_audit_object(non_url_key.as_deref());
        assert!(!non_url_audit.contains(secret));
        assert!(!non_url_audit.contains("topsecret"));
        assert_eq!(
            non_url_audit.chars().count(),
            MAX_BALANCE_AUDIT_OBJECT_CHARS
        );

        // 仅含查询串的非法输入应直接拒绝，不能退化为刷新全部账号。
        assert!(normalize_balance_site_key(Some("?key=sk-1234567890abcdef")).is_err());
    }

    #[tokio::test]
    async fn unassigned_enabled_account_keeps_low_balance_issue_outside_profit_audit() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::app::AppState::bootstrap(dir.path(), crate::app::Settings::default())
            .await
            .unwrap();
        let unassigned = Account {
            id: "acc_unassigned".into(),
            group_id: None,
            name: "未分配低余额".into(),
            base_url: "https://relay.example.com/v1".into(),
            management_url: None,
            preferred_protocol: Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: Multiplier::ONE,
            hide_original: false,
            auto_sync: false,
            is_backup: false,
            limits: crate::domain::Limits::default(),
            enabled: true,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: false,
            model_synced_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        state.runtime.balances.put(
            unassigned.id.clone(),
            crate::balance::CachedBalance {
                status: "ok".into(),
                amount: Some("1.50".into()),
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "account".into(),
                source_protocol: "sub2api_auth_me".into(),
                reason: String::new(),
                fetched_at: crate::storage::now_unix(),
            },
        );
        let config = state.config.current();
        let down_cfg = crate::downstream::Config::default();
        let balances = state.runtime.balances.view();
        let down_view = state.runtime.downstream.view();
        let mult_view = state.runtime.multipliers.view();
        let report = crate::profit_audit::evaluate_with_balances(
            &config,
            std::slice::from_ref(&unassigned),
            &mult_view,
            &down_cfg,
            down_view.snapshot(),
            crate::profit_audit::DEFAULT_THIN_MARGIN_PCT,
            &balances,
            crate::balance::DEFAULT_BALANCE_THRESHOLD_USD,
            crate::storage::now_unix(),
        );
        // profit_audit 仍严格排除未分配账号。
        assert!(report.account_balances.is_empty());
        assert_eq!(report.counts.low_balance_count, 0);

        // 账号列表 DTO 仍保留未分配启用账号的低余额危险告警。
        let dto = account_dto(&state, &unassigned, false).await;
        assert!(dto.issues.low_balance);
        assert_eq!(dto.issues.severity, "danger");
    }
}
