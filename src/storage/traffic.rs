//! 只比较没有命中会话绑定的首选请求。重试的最终归属与首次投递分别汇总。
use std::collections::BTreeMap;

use anyhow::Result;
use futures::TryStreamExt;
use serde::Serialize;
use sqlx::Row;

use super::Store;

const MAX_RECORDS: i64 = 20_000;

#[derive(Serialize)]
pub(crate) struct Traffic {
    pub since: i64,
    pub until: i64,
    pub requests: u64,
    pub dispatched: u64,
    pub reused: u64,
    /// 原绑定已不适用，重新选择的首次投递，包含在 unbound_first 中。
    pub reselected: u64,
    pub unbound_first: u64,
    pub capped: bool,
    pub accounts: Vec<AccountTraffic>,
}

#[derive(Serialize)]
pub(crate) struct AccountTraffic {
    pub account_id: String,
    pub first: u64,
    pub unbound_first: u64,
    pub final_success: u64,
    pub cache_hit: Option<f64>,
    pub mean_first_token_ms: Option<f64>,
    pub mean_output_tps: Option<f64>,
}

#[derive(Default)]
struct Totals {
    first: u64,
    unbound: u64,
    success: u64,
    cache_read: u128,
    cache_input: u128,
    first_ms: i128,
    first_samples: u64,
    tps: f64,
    speed_samples: u64,
}

impl Store {
    pub(crate) async fn model_traffic(
        &self,
        group: &str,
        model: &str,
        since: i64,
        until: i64,
    ) -> Result<Traffic> {
        let mut stream = sqlx::query(
            "SELECT r.attempts, r.selected_layer, r.sticky_hit, r.sticky_kept, r.sticky_freshness, r.account_id,
                    a.account_id AS first_id, r.http_status, r.error_code, r.first_token_ms,
                    r.streaming, r.output_tps, r.input_tokens, r.cache_read_tokens
             FROM request_records r
             LEFT JOIN request_attempts a ON r.request_id=a.request_id AND a.seq=1
             WHERE r.group_id=? AND r.logical_model=? AND r.started_at BETWEEN ? AND ?
             ORDER BY r.started_at DESC, r.rowid DESC LIMIT ?",
        )
        .bind(group)
        .bind(model)
        .bind(since)
        .bind(until)
        .bind(MAX_RECORDS + 1)
        .fetch(self.reader_pool());

        let mut report = Traffic {
            since,
            until,
            requests: 0,
            dispatched: 0,
            reused: 0,
            reselected: 0,
            unbound_first: 0,
            capped: false,
            accounts: Vec::new(),
        };
        let mut totals = BTreeMap::<String, Totals>::new();
        while let Some(row) = stream.try_next().await? {
            if report.requests >= MAX_RECORDS as u64 {
                report.capped = true;
                break;
            }
            report.requests += 1;
            let attempts: i64 = row.try_get("attempts")?;
            // 直连的资源轮询可能有模型、账号和尝试明细，却没有参加本次调度。
            // 保留在原始请求量中，不计入分流、缓存或速度。
            if attempts <= 0 || row.try_get::<Option<i64>, _>("selected_layer")?.is_none() {
                continue;
            }
            report.dispatched += 1;
            let account: Option<String> = row.try_get("account_id")?;
            let first: Option<String> = row.try_get("first_id")?;
            // 只有单次投递才可以在缺少明细时从最终账号确定首次账号。
            if let Some(id) = first
                .as_ref()
                .or_else(|| account.as_ref().filter(|_| attempts == 1))
            {
                let t = totals.entry(id.clone()).or_default();
                t.first += 1;
                if !row.try_get::<bool, _>("sticky_hit")? {
                    t.unbound += 1;
                    report.unbound_first += 1;
                    if row.try_get::<Option<f64>, _>("sticky_freshness")?.is_some() {
                        report.reselected += 1;
                    }
                }
            }
            if row.try_get::<Option<bool>, _>("sticky_kept")? == Some(true) {
                report.reused += 1
            }
            let status: i64 = row.try_get("http_status")?;
            if !(200..300).contains(&status)
                || row.try_get::<Option<&str>, _>("error_code")?.is_some()
            {
                continue;
            }
            let Some(id) = account else { continue };
            let t = totals.entry(id).or_default();
            t.success += 1;
            if let (Some(read), Some(input)) = (
                row.try_get::<Option<i64>, _>("cache_read_tokens")?,
                row.try_get::<Option<i64>, _>("input_tokens")?,
            ) && input > 0
                && (0..=input).contains(&read)
            {
                t.cache_input += input as u128;
                t.cache_read += read as u128;
            }
            if row.try_get::<bool, _>("streaming")?
                && let Some(ms) = row.try_get::<Option<i64>, _>("first_token_ms")?
                && ms >= 0
            {
                t.first_ms += i128::from(ms);
                t.first_samples += 1;
            }
            if let Some(tps) = row.try_get::<Option<f64>, _>("output_tps")?
                && tps.is_finite()
                && tps > 0.0
            {
                t.tps += tps;
                t.speed_samples += 1;
            }
        }
        for (account_id, t) in totals {
            let ratio = |sum: f64, n: f64| if n > 0.0 { Some(sum / n) } else { None };
            report.accounts.push(AccountTraffic {
                account_id,
                first: t.first,
                unbound_first: t.unbound,
                final_success: t.success,
                cache_hit: ratio(t.cache_read as f64, t.cache_input as f64),
                mean_first_token_ms: ratio(t.first_ms as f64, t.first_samples as f64),
                mean_output_tps: ratio(t.tps, t.speed_samples as f64),
            })
        }
        report
            .accounts
            .sort_by_key(|a| std::cmp::Reverse(a.unbound_first));
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::recorder::tests::record;
    use crate::storage::store::AttemptRecord;

    #[tokio::test]
    async fn traffic_keeps_first_choices_separate_from_retries_and_bound_sessions() {
        let store = Store::new(crate::storage::open_in_memory().await.unwrap());
        let model = "glm-4.6";
        let attempt = |seq, id: &str| AttemptRecord {
            seq,
            account_id: Some(id.into()),
            target_id: None,
            upstream_model: None,
            endpoint: None,
            started_at: 1000,
            duration_ms: 2,
            outcome: if seq == 1 { "failed" } else { "ok" }.into(),
            error_code: None,
            upstream_status: None,
            effort: None,
            counts_against_budget: false,
            key_id: None,
            key_label: None,
        };
        let make = |id: &str| {
            let mut r = record(id);
            r.group_id = Some("g".into());
            r.account_id = Some("final".into());
            r.attempts = 1;
            r.selected_layer = Some(0);
            r.streaming = true;
            r.first_token_ms = Some(10);
            r.output_tps = Some(20.0);
            r.input_tokens = Some(100);
            r.cache_read_tokens = Some(80);
            r
        };
        let mut retried = make("retried");
        retried.attempts = 2;
        retried.sticky_freshness = Some(1.0);
        retried.attempts_detail = vec![attempt(1, "first"), attempt(2, "final")];
        let mut kept = make("session");
        kept.sticky_hit = true;
        kept.sticky_kept = Some(true);
        kept.first_token_ms = Some(20);
        kept.output_tps = Some(40.0);
        kept.cache_read_tokens = None;
        let mut failed = make("stream");
        failed.error_code = Some("client_gone".into());
        failed.first_token_ms = Some(9999);
        let mut local = make("local");
        local.attempts = 0;
        local.http_status = 403;
        let mut poll = make("poll");
        poll.selected_layer = None;
        poll.endpoint = Some("videos_retrieve".into());
        poll.attempts_detail = vec![attempt(1, "bound-video")];
        let mut other = make("other");
        other.group_id = Some("elsewhere".into());
        let mut past = make("old");
        past.started_at = 997;
        let mut future = make("future");
        future.started_at = 2000;
        store
            .insert_request_records(&[retried, kept, failed, local, poll, other, past, future])
            .await
            .unwrap();
        let result = store.model_traffic("g", model, 998, 1005).await.unwrap();
        assert_eq!(
            (
                result.requests,
                result.dispatched,
                result.reused,
                result.unbound_first
            ),
            (5, 3, 1, 2)
        );
        assert!(!result.capped);
        assert_eq!(result.reselected, 1);
        let initial = result
            .accounts
            .iter()
            .find(|a| a.account_id == "first")
            .unwrap();
        assert_eq!(
            (initial.first, initial.unbound_first, initial.final_success),
            (1, 1, 0)
        );
        assert!(initial.cache_hit.is_none());
        let last = result
            .accounts
            .iter()
            .find(|a| a.account_id == "final")
            .unwrap();
        assert_eq!(
            (last.first, last.unbound_first, last.final_success),
            (2, 1, 2)
        );
        assert_eq!(last.cache_hit, Some(0.8));
        assert_eq!(last.mean_first_token_ms, Some(15.0));
        assert_eq!(last.mean_output_tps, Some(30.0));
    }
}
