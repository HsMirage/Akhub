//! 成本页共用的请求级统计。数据库给出相同单价与基准的批次，内存每次送入一条。
//! 每个模型只保留累计量，价格调整不会为每档历史价格新增一个常驻计数器。

use std::collections::BTreeMap;

use crate::domain::Multiplier;
use crate::storage::store::RequestRecord;

#[derive(Debug, Clone, Default)]
pub(crate) struct CostSummary {
    pub models: BTreeMap<(String, String), ModelUsage>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ModelUsage {
    pub accounts: BTreeMap<String, AccountUsage>,
    pub requests: i64,
    pub tokens: i64,
    pub token_requests: i64,
    pub multiplier: Prices,
    pub call: Prices,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct AccountUsage {
    pub requests: i64,
    pub tokens: i64,
    pub token_requests: i64,
    pub call_requests: i64,
    pub call_cost_raw: i128,
}

impl ModelUsage {
    pub fn billing_mode(&self) -> &'static str {
        match (self.call.requests > 0, self.multiplier.requests > 0) {
            (true, true) => "mixed",
            (true, false) => "per_call",
            (false, true) => "multiplier",
            (false, false) => "unpriced",
        }
    }
}

/// 金额与倍率均按 10^6 定点数累积，计算差额时不使用已舍入的均价。
#[derive(Debug, Clone, Default)]
pub(crate) struct Prices {
    pub requests: i64,
    pub total_raw: i128,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub comparable: i64,
    comparable_total: i128,
    difference: i128,
}

impl Prices {
    fn add(&mut self, actual: i64, lowest: Option<i64>, highest: Option<i64>, count: i64) {
        let total = i128::from(actual) * i128::from(count);
        self.total_raw += total;
        self.requests += count;
        let min = lowest.unwrap_or(actual).min(actual);
        let max = highest.unwrap_or(actual).max(actual);
        self.min = Some(self.min.map_or(min, |v| v.min(min)));
        self.max = Some(self.max.map_or(max, |v| v.max(max)));
        // 没有当时的最低报价就只参与均值，不能用另一天的低价推算这次能省多少。
        if lowest.is_some() {
            self.comparable += count;
            self.comparable_total += total;
            self.difference += total - i128::from(min) * i128::from(count);
        }
    }

    pub fn average(&self) -> Option<Multiplier> {
        (self.requests > 0).then(|| {
            let n = i128::from(self.requests);
            Multiplier::from_raw(((self.total_raw + n / 2) / n) as i64)
        })
    }

    pub fn saving(&self) -> Option<f64> {
        if self.difference <= 0 || self.comparable_total <= 0 {
            return None;
        }
        Some(self.difference as f64 / self.comparable_total as f64)
    }
}

#[derive(Clone, sqlx::FromRow)]
pub(crate) struct CostBatch {
    pub group_id: String,
    pub logical_model: String,
    pub account_id: String,
    pub requests: i64,
    pub tokens: i64,
    pub token_requests: i64,
    pub per_call: bool,
    pub price: Option<i64>,
    pub lowest: Option<i64>,
    pub highest: Option<i64>,
}

impl CostSummary {
    pub fn record_success(&mut self, r: &RequestRecord) {
        // 资源查询和合成回放可能同时携带模型、账号和 usage，但没有新的调度。
        // 与 Store::cost_summary 的过滤条件一致，避免同一笔生成重复入账。
        if r.attempts <= 0 || r.selected_layer.is_none() {
            return;
        }
        let (Some(group_id), Some(model), Some(account_id)) =
            (&r.group_id, &r.logical_model, &r.account_id)
        else {
            return;
        };
        if model.is_empty() {
            return;
        }
        let per_call = r.effective_call_price.is_some();
        let (price, lowest, highest) = if per_call {
            (
                r.effective_call_price,
                r.cheapest_call_price,
                r.dearest_call_price,
            )
        } else {
            (
                r.effective_multiplier,
                r.cheapest_multiplier,
                r.dearest_multiplier,
            )
        };
        self.add(CostBatch {
            group_id: group_id.clone(),
            logical_model: model.clone(),
            account_id: account_id.clone(),
            requests: 1,
            tokens: r.input_tokens.unwrap_or(0) + r.output_tokens.unwrap_or(0),
            token_requests: i64::from(r.input_tokens.is_some() && r.output_tokens.is_some()),
            per_call,
            price: price.map(Multiplier::raw),
            lowest: lowest.map(Multiplier::raw),
            highest: highest.map(Multiplier::raw),
        });
    }

    pub fn add(&mut self, row: CostBatch) {
        let model = self
            .models
            .entry((row.group_id, row.logical_model))
            .or_default();
        model.requests += row.requests;
        model.tokens += row.tokens;
        model.token_requests += row.token_requests;
        let account = model.accounts.entry(row.account_id).or_default();
        account.requests += row.requests;
        account.tokens += row.tokens;
        account.token_requests += row.token_requests;
        if let Some(price) = row.price {
            let prices = if row.per_call {
                account.call_requests += row.requests;
                account.call_cost_raw += i128::from(price) * i128::from(row.requests);
                &mut model.call
            } else {
                &mut model.multiplier
            };
            prices.add(price, row.lowest, row.highest, row.requests);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_saving_handles_zero_and_extreme_prices_without_rounding_each_request() {
        let mut prices = Prices::default();
        prices.add(0, Some(0), None, 1);
        assert_eq!(prices.saving(), None);
        prices.add(1, Some(0), None, 1);
        prices.add(2, Some(2), None, 1);
        assert_eq!(prices.saving(), Some(1.0 / 3.0));
        prices.add(i64::MAX, None, None, 4);
        assert_eq!(prices.saving(), Some(1.0 / 3.0));
        assert_eq!(prices.total_raw, 4 * i128::from(i64::MAX) + 3);
        assert_eq!(prices.comparable, 3);
        assert_eq!(prices.requests, 7);
    }
}
