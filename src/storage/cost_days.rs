//! 月报沿用已结束的 UTC 日汇总。读取用同一 SQLite 快照，写入端只使受影响的天失效。
//! 当天和滚动 24 小时仍实时聚合，整份报表的刷新周期由 CostCache 管理。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use futures::TryStreamExt;

use super::{
    Store, now_unix,
    store::{RequestRecord, SUCCESS},
};
use crate::cost::{CostBatch, CostSummary};
use crate::sync::lock;

const DAY: i64 = 86_400;
// 只保留当前月。若一天内的独立价格档特别多，仍完整统计但不常驻内存。
const MAX_DAILY_BATCHES: usize = 2_048;

fn midnight(t: i64) -> i64 {
    t.div_euclid(DAY) * DAY
}

#[derive(Clone, Default)]
pub(super) struct CostDays(Arc<Mutex<History>>);

#[derive(Default)]
struct History {
    revision: u64,
    days: BTreeMap<i64, Arc<[CostBatch]>>,
}

impl CostDays {
    pub(super) fn written(&self, rows: &[RequestRecord], replaced: bool) {
        let today = midnight(now_unix());
        if !replaced && rows.iter().all(|r| r.started_at >= today) {
            return;
        }
        let mut history = lock(&self.0);
        history.revision = history.revision.wrapping_add(1);
        if replaced {
            // 相同请求 ID 的旧行可能属于另一天。
            history.days.clear();
        } else {
            for r in rows {
                history.days.remove(&midnight(r.started_at));
            }
        }
    }

    pub(super) fn pruned(&self, cutoff: i64) {
        let mut history = lock(&self.0);
        history.revision = history.revision.wrapping_add(1);
        history.days.retain(|day, _| *day >= cutoff);
    }
}

impl Store {
    pub(crate) async fn cost_summary(&self, since: i64, until: i64) -> Result<CostSummary> {
        let sql = format!(
            "SELECT group_id, logical_model, account_id, COUNT(*) AS requests,
                    SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)) AS tokens,
                    COUNT(CASE WHEN input_tokens IS NOT NULL AND output_tokens IS NOT NULL THEN 1 END) AS token_requests,
                    effective_call_price IS NOT NULL AS per_call,
                    COALESCE(effective_call_price, effective_multiplier) AS price,
                    CASE WHEN effective_call_price IS NOT NULL THEN cheapest_call_price ELSE cheapest_multiplier END AS lowest,
                    MAX(CASE WHEN effective_call_price IS NOT NULL THEN dearest_call_price ELSE dearest_multiplier END) AS highest
             FROM request_records
             WHERE started_at BETWEEN ? AND ? AND {SUCCESS}
               AND attempts > 0 AND selected_layer IS NOT NULL
               AND group_id IS NOT NULL AND logical_model IS NOT NULL AND account_id IS NOT NULL
             GROUP BY group_id, logical_model, account_id, per_call, price, lowest"
        );
        let mut tx = self.reader_pool().begin().await?;
        let mut summary = CostSummary::default();
        let end = midnight(until.min(now_unix()));
        let split = since < end && since.rem_euclid(DAY) == 0 && until - since > DAY;
        let revision = lock(&self.cost_days.0).revision;
        // 先读当日（或整个短窗口），固定本次事务的只读快照。
        let mut rows = sqlx::query_as::<_, CostBatch>(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(if split { end } else { since })
            .bind(until)
            .fetch(&mut *tx);
        while let Some(row) = rows.try_next().await? {
            summary.add(row);
        }
        drop(rows);
        if split {
            // 若读快照建立期间有历史补写或清理，整次改为从同一快照读取。
            let cached = {
                let mut history = lock(&self.cost_days.0);
                history.days.retain(|day, _| *day >= since && *day < end);
                (history.revision == revision).then(|| history.days.clone())
            };
            for day in (since..end).step_by(DAY as usize) {
                if let Some(entries) = cached.as_ref().and_then(|days| days.get(&day)) {
                    for row in entries.iter() {
                        summary.add(row.clone());
                    }
                    continue;
                }
                let mut bucket = Vec::new();
                let mut rows = sqlx::query_as::<_, CostBatch>(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(day)
                    .bind(day + DAY - 1)
                    .fetch(&mut *tx);
                while let Some(row) = rows.try_next().await? {
                    if bucket.len() <= MAX_DAILY_BATCHES {
                        bucket.push(row.clone());
                    }
                    summary.add(row);
                }
                if bucket.len() <= MAX_DAILY_BATCHES {
                    // 读库期间可能有前一天的流式请求刚刚结算，不能写回旧数据。
                    let mut history = lock(&self.cost_days.0);
                    if history.revision == revision {
                        history.days.insert(day, bucket.into());
                    }
                }
            }
        }
        tx.commit().await?;
        Ok(summary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::recorder::tests::record;
    use crate::domain::Multiplier;

    fn request(id: &str, started_at: i64) -> RequestRecord {
        let mut r = record(id);
        r.started_at = started_at;
        r.group_id = Some("g".into());
        r.account_id = Some("a".into());
        r.selected_layer = Some(12);
        r.input_tokens = Some(1);
        r.output_tokens = Some(2);
        r.effective_multiplier = Some(Multiplier::ONE);
        r
    }

    #[tokio::test]
    async fn historical_days_reuse_unchanged_prices_and_invalidate_on_late_writes_prune_and_replace()
     {
        let store = Store::new(super::super::open_in_memory().await.unwrap());
        let today = midnight(now_unix());
        let from = today - 2 * DAY;
        let batch = vec![
            request("prior", from - 1),
            request("first", from),
            request("end", from + DAY - 1),
            request("second", from + DAY),
            request("today", today),
            request("future", today + 1),
        ];
        store.insert_request_records(&batch).await.unwrap();
        let get = || store.cost_summary(from, today);
        let first = get().await.unwrap();
        let model = first.models.values().next().unwrap();
        assert_eq!(
            (model.requests, model.tokens, model.multiplier.requests),
            (4, 12, 4)
        );
        let cached = lock(&store.cost_days.0).days.clone();
        assert_eq!(cached.len(), 2);
        store
            .clone()
            .insert_request_records(&[request("late", from + DAY + 1)])
            .await
            .unwrap();
        let second = get().await.unwrap();
        assert_eq!(second.models.values().next().unwrap().requests, 5);
        let updated = lock(&store.cost_days.0).days.clone();
        assert!(Arc::ptr_eq(&cached[&from], &updated[&from]));
        assert!(!Arc::ptr_eq(
            &cached[&(from + DAY)],
            &updated[&(from + DAY)]
        ));
        store
            .insert_request_records(&[request("end", today + 30)])
            .await
            .unwrap();
        let changed = get().await.unwrap();
        assert_eq!(changed.models.values().next().unwrap().requests, 4);
        assert_eq!(
            store
                .prune_request_records(from + DAY + 1, 100)
                .await
                .unwrap(),
            3
        );
        let pruned = get().await.unwrap();
        assert_eq!(pruned.models.values().next().unwrap().requests, 2);
        let day = store.cost_summary(today - DAY, today).await.unwrap();
        assert_eq!(day.models.values().next().unwrap().requests, 2);
    }
}
