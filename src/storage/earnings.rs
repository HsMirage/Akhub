//! 一次读取某个北京时间自然日，按计价依据聚合，避免把逐条请求送到后台或浏览器。

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use futures::TryStreamExt;
use serde::Serialize;

use super::{Store, store::SUCCESS};
use crate::config::RuntimeConfig;
use crate::domain::Multiplier;
use crate::downstream::effective_upstream_billing_mode;
use crate::earnings::{Price, billable_output, group_name};
use crate::multiplier::probe::PriceBillingMode;
use crate::upstream::Endpoint;

#[derive(Serialize, Default, Debug)]
pub(crate) struct ModelCost {
    pub group_id: Option<i64>,
    #[serde(skip)]
    pub observed_group_id: Option<i64>,
    pub group_name: String,
    pub ambiguous_name: bool,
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
    observed_group_id: Option<i64>,
    group_name: Option<String>,
    ambiguous_name: bool,
    requests: i64,
    priced: i64,
    cost_nanos: i64,
    target: Option<String>,
    account: Option<String>,
    old_model: Option<String>,
    endpoint: Option<String>,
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
        // 已结算的请求直接分组汇总。没有快照的记录按 request_id 隔离并流式计价，
        // 避免异常缓存量被其他请求抵消，或某笔缺少报价影响原本可计价的请求。
        let sql = format!(
            "SELECT r.group_id AS local_id, COALESCE(c.requested_alias, logical_model) AS model,
                    c.downstream_group_id AS group_id, c.observed_group_id, c.group_name, COALESCE(c.ambiguous_name, 0) AS ambiguous_name,
                    COUNT(*) AS requests, COUNT(c.cost_nanos) AS priced,
                    COALESCE(SUM(c.cost_nanos), 0) AS cost_nanos,
                    CASE WHEN c.request_id IS NULL THEN target_id END AS target,
                    CASE WHEN c.request_id IS NULL THEN account_id END AS account,
                    CASE WHEN c.request_id IS NULL THEN r.upstream_model END AS old_model,
                    CASE WHEN c.request_id IS NULL THEN r.endpoint END AS endpoint,
                    CASE WHEN c.request_id IS NULL THEN effective_multiplier END AS multiplier,
                    CASE WHEN c.request_id IS NULL THEN effective_call_price END AS call_price,
                    CASE WHEN c.request_id IS NULL THEN input_tokens END AS input,
                    CASE WHEN c.request_id IS NULL THEN output_tokens END AS output,
                    COALESCE(cache_read_tokens, 0) AS cache_read,
                    COALESCE(cache_write_tokens, 0) AS cache_write
             FROM request_records r LEFT JOIN request_costs c ON c.request_id = r.request_id
             WHERE started_at >= ? AND started_at < ? AND {SUCCESS}
               AND attempts > 0 AND selected_layer IS NOT NULL
               AND r.group_id IS NOT NULL AND logical_model <> '' AND account_id IS NOT NULL
             GROUP BY r.group_id, model, c.downstream_group_id, c.observed_group_id, c.group_name, c.ambiguous_name,
                      CASE WHEN c.request_id IS NULL THEN r.request_id END"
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
                // 旧的按次字段可能只是图片单价。仅能确认是按请求收费时才计入，
                // 缺少图片张数或无法核实原目标的历史记录保留为未知。
                let price = row.target.as_deref().and_then(|key| {
                    let (group_id, t) = targets.get(key)?;
                    if *group_id != row.local_id
                        || row.account.as_deref() != Some(t.account.id.as_str())
                        || row.old_model.as_deref() != Some(t.target.upstream_model.as_str())
                    {
                        return None;
                    }
                    match row.call_price {
                        Some(unit)
                            if t.upstream_price.billing_mode == PriceBillingMode::PerRequest
                                && effective_upstream_billing_mode(t)
                                    == PriceBillingMode::PerRequest =>
                        {
                            Some(Price::Call(unit))
                        }
                        Some(_) => None,
                        // 旧版将 search_units 也写入 input_tokens，无法从重排请求的数字
                        // 还原计量单位。只保留上述可核实的按次成本，不套用 Token 单价。
                        None if row.endpoint.as_deref() == Some(Endpoint::Rerank.as_str()) => None,
                        None => Price::tokens(t, Multiplier::from_raw(row.multiplier?), fx),
                    }
                });
                if let Some(value) = price.and_then(|p| {
                    p.cost_nanos(
                        row.requests,
                        row.input,
                        billable_output(row.endpoint.as_deref(), row.output),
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
                .entry((
                    id,
                    row.observed_group_id,
                    name.clone(),
                    row.model.clone(),
                    row.ambiguous_name,
                ))
                .or_insert_with(|| ModelCost {
                    group_id: id,
                    observed_group_id: row.observed_group_id,
                    group_name: name,
                    ambiguous_name: row.ambiguous_name,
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
