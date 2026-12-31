//! 管理员只读日报。Sub2API 只取所选自然日的汇总，不拉取用户、密钥或逐笔日志。
//! 展开时才请求相应模型。仅存在未绑定 ID 的成本时，额外读取完整分组目录核实名称。

use std::collections::HashMap;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use time::{Date, OffsetDateTime, UtcOffset};

use super::{Admin, AdminError, AdminResult};
use crate::app::SharedState;
use crate::downstream;
use crate::storage::{earnings::ModelCost, now_unix};

#[derive(Deserialize)]
pub(super) struct DayQuery {
    date: String,
}

#[derive(Deserialize)]
pub(super) struct ModelsQuery {
    date: String,
    group_id: i64,
}

#[derive(Deserialize, Serialize)]
pub(super) struct GroupSales {
    group_id: i64,
    group_name: String,
    requests: u64,
    actual_cost: f64,
    #[serde(default)]
    deleted: bool,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ModelSales {
    model: String,
    requests: u64,
    actual_cost: f64,
}

#[derive(Serialize)]
pub(super) struct Report {
    date: String,
    generated_at: i64,
    retention_days: u32,
    groups: Vec<GroupSales>,
    sales_error: Option<String>,
    directory_unavailable: bool,
    costs: Vec<ModelCost>,
}

fn day_start(raw: &str) -> AdminResult<i64> {
    let beijing = UtcOffset::from_hms(8, 0, 0).unwrap();
    let date = Date::parse(
        raw,
        &time::macros::format_description!("[year]-[month]-[day]"),
    )
    .map_err(|_| AdminError::bad_request("日期格式应为 YYYY-MM-DD"))?;
    if date.to_string() != raw
        || date.year() < 1
        || date > OffsetDateTime::now_utc().to_offset(beijing).date()
    {
        return Err(AdminError::bad_request(
            "请选择有效日期，最晚可选北京时间今天",
        ));
    }
    Ok(date.midnight().assume_offset(beijing).unix_timestamp())
}

async fn sales<T: DeserializeOwned>(
    state: &SharedState,
    cfg: &downstream::Config,
    token: Option<&str>,
    date: &str,
    group_id: Option<i64>,
) -> Result<Vec<T>, String> {
    let Some(token) = token.filter(|_| !cfg.base_url.trim().is_empty()) else {
        return Err(
            "请在「设置 → 下游定价门控」保存 Sub2API 地址和有统计读取权限的管理员令牌。".into(),
        );
    };
    let mut params = vec![
        ("start_date", date),
        ("end_date", date),
        ("timezone", "Asia/Shanghai"),
    ];
    let id;
    let (path, field) = if let Some(group_id) = group_id {
        id = group_id.to_string();
        params.push(("group_id", &id));
        // Sub2API 发送给 Akhub 的模型名对应本地 logical_model，避免别名或重映射串账。
        params.push(("model_source", "upstream"));
        ("api/v1/admin/dashboard/models", "models")
    } else {
        ("api/v1/admin/dashboard/groups", "groups")
    };
    let bytes = downstream::fetch_sub2api(&state.upstream, cfg, Some(token), path, &params)
        .await
        .map_err(|e| format!("{e}，请检查 Sub2API 连接及管理员令牌的统计权限。"))?;
    let invalid = "Sub2API 返回的统计格式或日期不符，请检查下游地址和接口版本。";
    let mut body: Value = serde_json::from_slice(&bytes).map_err(|_| invalid)?;
    if body["code"] != 0 || body["data"]["start_date"] != date || body["data"]["end_date"] != date {
        return Err(invalid.into());
    }
    let entries = body["data"].get_mut(field).ok_or(invalid)?.take();
    // Go 的空切片可序列化为 null。缺字段和传输失败不能被当作零销售。
    serde_json::from_value::<Option<Vec<T>>>(entries)
        .map(Option::unwrap_or_default)
        .map_err(|_| invalid.into())
}

#[derive(Deserialize)]
struct Directory {
    code: i64,
    data: Vec<DirectoryGroup>,
}

#[derive(Deserialize)]
struct DirectoryGroup {
    id: i64,
    name: String,
}

/// 当日有销量的分组只是全集的子集，不能证明名称唯一。目录不可读时保留成本，
/// 不将按名称识别的记录分配给任何销售行；显式绑定的 ID 不受影响。
async fn resolve_group_names(
    state: &SharedState,
    cfg: &downstream::Config,
    token: &str,
    costs: &mut [ModelCost],
) -> anyhow::Result<()> {
    let matches_by_name = |row: &ModelCost| row.group_id.is_none() && !row.ambiguous_name;
    if !costs.iter().any(matches_by_name) {
        return Ok(());
    }
    let bytes = downstream::fetch_sub2api(
        &state.upstream,
        cfg,
        Some(token),
        "api/v1/admin/groups/all",
        &[("include_inactive", "true")],
    )
    .await?;
    let directory: Directory = serde_json::from_slice(&bytes)?;
    anyhow::ensure!(directory.code == 0, "无法读取下游完整分组");
    let mut names = HashMap::new();
    for group in directory.data {
        let key = group.name.trim().to_ascii_lowercase();
        anyhow::ensure!(group.id > 0 && !key.is_empty(), "下游分组信息不完整");
        names
            .entry(key)
            .and_modify(|id| *id = None)
            .or_insert(Some(group.id));
    }
    for row in costs.iter_mut().filter(|c| matches_by_name(c)) {
        let name = row.group_name.trim().to_ascii_lowercase();
        match names.get(&name).copied() {
            Some(Some(id)) if row.observed_group_id.is_none_or(|original| original == id) => {
                row.group_id = Some(id);
            }
            Some(None) => row.ambiguous_name = true,
            // 该名称已消失，或已被其他 ID 复用，无法确认归属。
            _ => {}
        }
    }
    Ok(())
}

pub(super) async fn daily(
    State(state): State<SharedState>,
    _admin: Admin,
    Query(query): Query<DayQuery>,
) -> AdminResult<Json<Report>> {
    let start = day_start(&query.date)?;
    let (cfg, token) = downstream::load_config(&state.store, &state.cipher)
        .await
        .map_err(AdminError::internal)?;
    let config = state.config.current();
    let (sales, costs) = tokio::join!(
        sales(&state, &cfg, token.as_deref(), &query.date, None),
        state.store.daily_costs(start, &config, cfg.cny_per_usd),
    );
    let (groups, sales_error) = match sales {
        Ok(rows) => (rows, None),
        Err(error) => (Vec::new(), Some(error)),
    };
    let mut costs = costs.map_err(AdminError::internal)?;
    let directory_unavailable = match token.as_deref() {
        Some(token) if !groups.is_empty() => resolve_group_names(&state, &cfg, token, &mut costs)
            .await
            .is_err(),
        _ => false,
    };
    Ok(Json(Report {
        date: query.date,
        generated_at: now_unix(),
        retention_days: state.settings.get().retention_days,
        groups,
        sales_error,
        directory_unavailable,
        costs,
    }))
}

pub(super) async fn models(
    State(state): State<SharedState>,
    _admin: Admin,
    Query(query): Query<ModelsQuery>,
) -> AdminResult<Json<Vec<ModelSales>>> {
    day_start(&query.date)?;
    if query.group_id <= 0 {
        return Err(AdminError::bad_request("请选择有效的 Sub2API 分组"));
    }
    let (cfg, token) = downstream::load_config(&state.store, &state.cipher)
        .await
        .map_err(AdminError::internal)?;
    sales(
        &state,
        &cfg,
        token.as_deref(),
        &query.date,
        Some(query.group_id),
    )
    .await
    .map(Json)
    .map_err(|error| AdminError::new(StatusCode::BAD_GATEWAY, error))
}
