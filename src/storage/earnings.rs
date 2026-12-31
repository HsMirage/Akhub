//! 一次读取某个北京时间自然日，按计价依据聚合，避免把逐条请求送到后台或浏览器。

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use futures::TryStreamExt;
use serde::Serialize;

use super::{Store, store::SUCCESS};
use crate::config::RuntimeConfig;
use crate::domain::Multiplier;
use crate::earnings::{Price, group_name};

#[derive(Serialize, Default, Debug)]
pub(crate) struct ModelCost {
    pub group_id: Option<i64>,
    pub group_name: String,
    pub model: String,
    pub requests: i64,
    pub priced: i64,
    pub reference: i64,
    pub cost_nanos: i64,
}

#[derive(sqlx::FromRow)]
struct Batch {
    local_id: String,
    model: String,
    group_id: Option<i64>,
    group_name: Option<String>,
    requests: i64,
    priced: i64,
    cost_nanos: i64,
    target: Option<String>,
    account: Option<String>,
    old_model: Option<String>,
    multiplier: Option<i64>,
    call_price: Option<i64>,
    input: Option<i64>,
    output: Option<i64>,
    cache_read: i64,
    cache_write: i64,
}

impl Store {
    pub(crate) async fn daily_costs(
        &self,
        start: i64,
        config: &RuntimeConfig,
        fx: Multiplier,
    ) -> Result<Vec<ModelCost>> {
        // 与成本视图采用同一调度口径。没有快照的用量按目标、当时倍率、缺失维度分批，
        // 不允许一笔缺用量的请求令同组其余有价请求消失，也不让 SUM 跳过 NULL 后少计。
        let sql = format!(
            "SELECT r.group_id AS local_id, COALESCE(c.requested_alias, logical_model) AS model,
                    c.downstream_group_id AS group_id, c.group_name,
                    COUNT(*) AS requests, COUNT(c.cost_nanos) AS priced,
                    COALESCE(SUM(c.cost_nanos), 0) AS cost_nanos,
                    CASE WHEN c.request_id IS NULL THEN target_id END AS target,
                    CASE WHEN c.request_id IS NULL THEN account_id END AS account,
                    CASE WHEN c.request_id IS NULL THEN r.upstream_model END AS old_model,
                    CASE WHEN c.request_id IS NULL THEN effective_multiplier END AS multiplier,
                    CASE WHEN c.request_id IS NULL THEN effective_call_price END AS call_price,
                    SUM(input_tokens) AS input, SUM(output_tokens) AS output,
                    COALESCE(SUM(cache_read_tokens), 0) AS cache_read,
                    COALESCE(SUM(cache_write_tokens), 0) AS cache_write
             FROM request_records r LEFT JOIN request_costs c ON c.request_id = r.request_id
             WHERE started_at >= ? AND started_at < ? AND {SUCCESS}
               AND attempts > 0 AND selected_layer IS NOT NULL
               AND r.group_id IS NOT NULL AND logical_model <> '' AND account_id IS NOT NULL
             GROUP BY r.group_id, model, c.downstream_group_id, c.group_name,
                target, account, old_model, multiplier, call_price,
                c.request_id IS NULL AND input_tokens IS NULL,
                c.request_id IS NULL AND output_tokens IS NULL,
                c.request_id IS NULL AND COALESCE(cache_read_tokens,0) > 0,
                c.request_id IS NULL AND COALESCE(cache_write_tokens,0) > 0"
        );
        let targets: HashMap<_, _> = config
            .groups
            .iter()
            .flat_map(|g| {
                g.models.values().flat_map(move |m| {
                    m.targets
                        .iter()
                        .map(move |t| (t.target.id.as_str(), (g.group.id.as_str(), t)))
                })
            })
            .collect();
        let mut result = BTreeMap::new();
        let mut rows = sqlx::query_as::<_, Batch>(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(start)
            .bind(start + 86_400)
            .fetch(self.reader_pool());
        while let Some(row) = rows.try_next().await? {
            let mut id = row.group_id;
            let mut name = row.group_name;
            let mut reference = 0;
            let mut priced = row.priced;
            let mut nanos = row.cost_nanos;
            if name.is_none() {
                // 没有成本快照的历史记录按可核实的价格给出参考成本。
                // 已有快照但当时缺价的请求仍为未知，后续改价不会改变过去的结果。
                if let Some(group) = config.group_by_id(&row.local_id) {
                    id = group.group.downstream_group_id;
                    name = Some(group_name(&group.group).to_owned());
                }
                // 按次金额已经在请求里，目标下架后仍可计价。按量则必须核实历史目标。
                let price = row.call_price.map(Price::Call).or_else(|| {
                    let (group_id, t) = targets.get(row.target.as_deref()?)?;
                    if *group_id != row.local_id
                        || row.account.as_deref() != Some(t.account.id.as_str())
                        || row.old_model.as_deref() != Some(t.target.upstream_model.as_str())
                    {
                        return None;
                    }
                    Price::tokens(t, Multiplier::from_raw(row.multiplier?), fx)
                });
                if let Some(value) = price.and_then(|p| {
                    p.cost_nanos(
                        row.requests,
                        row.input,
                        row.output,
                        row.cache_read,
                        row.cache_write,
                    )
                }) {
                    nanos = value;
                    priced = row.requests;
                    reference = priced;
                }
            }
            let name = name.unwrap_or_else(|| format!("已删除分组 · {}", row.local_id));
            let entry = result
                .entry((id, name.clone(), row.model.clone()))
                .or_insert_with(|| ModelCost {
                    group_id: id,
                    group_name: name,
                    model: row.model,
                    ..Default::default()
                });
            entry.requests += row.requests;
            entry.priced += priced;
            entry.reference += reference;
            entry.cost_nanos = entry
                .cost_nanos
                .checked_add(nanos)
                .ok_or_else(|| anyhow::anyhow!("上游成本合计超出范围"))?;
        }
        Ok(result.into_values().collect())
    }
}
