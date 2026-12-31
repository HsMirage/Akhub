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
    pub summary: Experience,
    pub reused_cache_hit: Option<f64>,
    pub reused_cache_samples: u64,
    pub unbound_cache_hit: Option<f64>,
    pub unbound_cache_samples: u64,
    pub per_call_success: u64,
    pub accounts: Vec<AccountTraffic>,
}

/// 成功结果的归属与首投账号分开。所有时间指标都用毫秒。
#[derive(Default, Serialize)]
pub(crate) struct Experience {
    pub final_success: u64,
    pub cache_hit: Option<f64>,
    pub cache_samples: u64,
    pub cache_read_tokens: Option<u64>,
    /// 仅在同一批有效读样本全部明确报告写入量时提供合计。
    pub cache_write_tokens: Option<u64>,
    pub cache_write_samples: u64,
    pub median_stream_tps: Option<f64>,
    pub stream_speed_samples: usize,
    pub median_duration_ms: Option<i64>,
    pub p95_duration_ms: Option<i64>,
    pub duration_samples: usize,
    pub mean_first_token_ms: Option<f64>,
    /// 端到端速度，包含等首字的时间。
    pub mean_output_tps: Option<f64>,
}

#[derive(Serialize)]
pub(crate) struct AccountTraffic {
    pub account_id: String,
    pub first: u64,
    pub unbound_first: u64,
    #[serde(flatten)]
    pub experience: Experience,
}

#[derive(Default)]
struct AccountTotals {
    first: u64,
    unbound: u64,
    results: Measurements,
}

#[derive(Default)]
struct CacheTotals {
    samples: u64,
    input: u128,
    read: u128,
    write: u128,
    write_samples: u64,
}

impl CacheTotals {
    fn add(&mut self, input: i64, read: i64, write: Option<i64>) {
        if let Some(w) = write {
            self.write += w as u128;
            self.write_samples += 1;
        }
        self.input += input as u128;
        self.read += read as u128;
        self.samples += 1;
    }
    fn share(&self) -> Option<f64> {
        ratio(self.read as f64, self.input as f64)
    }
}

fn ratio(total: f64, count: f64) -> Option<f64> {
    if count > 0.0 && total.is_finite() {
        Some(total / count)
    } else {
        None
    }
}

#[derive(Default)]
struct Measurements {
    success: u64,
    cache: CacheTotals,
    speeds: Vec<i64>,
    durations: Vec<i64>,
    first_ms: i128,
    first_samples: u64,
    tps: f64,
    speed_samples: u64,
}

impl Measurements {
    fn summary(mut self) -> Experience {
        use super::store::percentile;
        self.durations.sort_unstable();
        self.speeds.sort_unstable();
        let cache = self.cache;
        Experience {
            final_success: self.success,
            cache_hit: cache.share(),
            cache_samples: cache.samples,
            // 前端按整数读取，超出安全表示范围时不估价。
            cache_read_tokens: (cache.samples > 0 && cache.read < (1u128 << 53))
                .then_some(cache.read as u64),
            cache_write_tokens: (cache.samples > 0
                && cache.samples == cache.write_samples
                && cache.write < (1u128 << 53))
                .then_some(cache.write as u64),
            cache_write_samples: cache.write_samples,
            median_stream_tps: percentile(&self.speeds, 0.5).map(|v| v as f64 / 1000.0),
            stream_speed_samples: self.speeds.len(),
            median_duration_ms: percentile(&self.durations, 0.5),
            p95_duration_ms: percentile(&self.durations, 0.95),
            duration_samples: self.durations.len(),
            mean_first_token_ms: ratio(self.first_ms as f64, self.first_samples as f64),
            mean_output_tps: ratio(self.tps, self.speed_samples as f64),
        }
    }
}

/// 只统计首字之后有足够输出的流。极短流或异常时间无可靠的持续速度。
fn stream_tps_milli(first: Option<i64>, duration: i64, output: Option<i64>) -> Option<i64> {
    use crate::routing::score::{MAX_OBSERVABLE_TPS, decode_window};
    use std::time::Duration;
    let tokens = u64::try_from(output?).ok()?;
    let first = Duration::from_millis(u64::try_from(first?).ok()?);
    let total = Duration::from_millis(u64::try_from(duration).ok()?);
    let span = decode_window(tokens, total, Some(first))?;
    let tps = tokens as f64 / span.as_secs_f64();
    (tps <= MAX_OBSERVABLE_TPS).then_some((tps * 1000.0).round() as i64)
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
                    r.streaming, r.output_tps, r.input_tokens, r.cache_read_tokens, r.cache_write_tokens, r.output_tokens,
                    r.duration_ms, r.effective_call_price,
                    CASE WHEN r.streaming AND r.first_token_ms IS NOT NULL THEN (
                        SELECT CASE WHEN last.outcome='ok' AND last.error_code IS NULL
                                AND last.account_id=r.account_id AND last.target_id IS r.target_id
                                AND last.duration_ms BETWEEN 0 AND r.duration_ms
                            THEN last.duration_ms END
                        FROM request_attempts last WHERE last.request_id=r.request_id
                        ORDER BY last.seq DESC LIMIT 1
                    ) END AS final_attempt_ms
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
            summary: Experience::default(),
            reused_cache_hit: None,
            reused_cache_samples: 0,
            unbound_cache_hit: None,
            unbound_cache_samples: 0,
            per_call_success: 0,
            accounts: Vec::new(),
        };
        let mut totals = BTreeMap::<String, AccountTotals>::new();
        let mut summary = Measurements::default();
        let mut unbound_cache = CacheTotals::default();
        let mut reused_cache = CacheTotals::default();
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
            let hit = row.try_get::<bool, _>("sticky_hit")?;
            let kept = row.try_get::<Option<bool>, _>("sticky_kept")? == Some(true);
            let account: Option<String> = row.try_get("account_id")?;
            let first: Option<String> = row.try_get("first_id")?;
            // 只有单次投递才可以在缺少明细时从最终账号确定首次账号。
            if let Some(id) = first
                .as_ref()
                .or_else(|| account.as_ref().filter(|_| attempts == 1))
            {
                let t = totals.entry(id.clone()).or_default();
                t.first += 1;
                if !hit {
                    t.unbound += 1;
                    report.unbound_first += 1;
                    if row.try_get::<Option<f64>, _>("sticky_freshness")?.is_some() {
                        report.reselected += 1;
                    }
                }
            }
            if kept {
                report.reused += 1
            }
            let status: i64 = row.try_get("http_status")?;
            if !(200..300).contains(&status)
                || row.try_get::<Option<&str>, _>("error_code")?.is_some()
            {
                continue;
            }
            let Some(id) = account else { continue };
            if row
                .try_get::<Option<i64>, _>("effective_call_price")?
                .is_some()
            {
                report.per_call_success += 1;
            }
            let streaming = row.try_get::<bool, _>("streaming")?;
            let duration = row.try_get::<i64, _>("duration_ms")?;
            let first_ms = row
                .try_get::<Option<i64>, _>("first_token_ms")?
                .filter(|v| streaming && (0..=duration).contains(v));
            let output = row.try_get::<Option<i64>, _>("output_tokens")?;
            // 目标数不等于明细序号。末步必须同属最终账号与目标，缺失时
            // 保留完整耗时，但不把前置排队、失败或端点回退算入持续速度。
            let stream_speed = row
                .try_get::<Option<i64>, _>("final_attempt_ms")?
                .and_then(|ms| stream_tps_milli(first_ms, ms, output));
            let tps = row
                .try_get::<Option<f64>, _>("output_tps")?
                .filter(|v| v.is_finite() && *v > 0.0);
            let write = row.try_get::<Option<i64>, _>("cache_write_tokens")?;
            let cache = row
                .try_get::<Option<i64>, _>("input_tokens")?
                .zip(row.try_get::<Option<i64>, _>("cache_read_tokens")?)
                .filter(|&(input, read)| {
                    input > 0
                        && (0..=input).contains(&read)
                        && write.is_none_or(|w| (0..=input - read).contains(&w))
                });
            if let Some((input, read)) = cache {
                if kept {
                    reused_cache.add(input, read, write);
                } else if !hit {
                    unbound_cache.add(input, read, write);
                }
            }
            for t in [&mut summary, &mut totals.entry(id).or_default().results] {
                t.success += 1;
                if let Some((input, read)) = cache {
                    t.cache.add(input, read, write);
                }
                if let Some(ms) = first_ms {
                    t.first_ms += i128::from(ms);
                    t.first_samples += 1;
                }
                if let Some(v) = tps {
                    t.tps += v;
                    t.speed_samples += 1;
                }
                if let Some(v) = stream_speed {
                    t.speeds.push(v);
                }
                if duration >= 0 {
                    t.durations.push(duration);
                }
            }
        }
        report.summary = summary.summary();
        report.reused_cache_hit = reused_cache.share();
        report.reused_cache_samples = reused_cache.samples;
        report.unbound_cache_hit = unbound_cache.share();
        report.unbound_cache_samples = unbound_cache.samples;
        for (account_id, t) in totals {
            report.accounts.push(AccountTraffic {
                account_id,
                first: t.first,
                unbound_first: t.unbound,
                experience: t.results.summary(),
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

    #[test]
    fn sustained_speed_requires_a_real_generation_window() {
        assert_eq!(stream_tps_milli(Some(1800), 2800, Some(32)), Some(32000));
        assert_eq!(stream_tps_milli(Some(500), 2500, Some(200)), Some(100000));
        for (first, duration, tokens) in [
            (None, 2000, Some(200)),
            (Some(1001), 2000, Some(64)),
            (Some(4000), 2000, Some(128)),
            (Some(-1), 2000, Some(200)),
            (Some(200), -1, Some(256)),
            (Some(40), 2000, None),
            (Some(100), 2100, Some(31)),
            (Some(100), 2100, Some(1001)),
        ] {
            assert_eq!(stream_tps_milli(first, duration, tokens), None);
        }
    }

    #[tokio::test]
    async fn sustained_speed_uses_the_last_successful_delivery_not_the_wait_or_retry() {
        let store = Store::new(crate::storage::open_in_memory().await.unwrap());
        let mut r = record("slow-retry");
        r.group_id = Some("g".into());
        r.account_id = Some("final".into());
        r.target_id = Some("ready".into());
        r.attempts = 2;
        r.selected_layer = Some(1);
        r.streaming = true;
        r.queued_ms = 8000;
        r.duration_ms = 23000;
        r.first_token_ms = Some(1000);
        r.output_tokens = Some(200);
        r.output_tps = Some(200. / 23.);
        r.attempts_detail = vec![
            AttemptRecord {
                seq: 1,
                account_id: Some("failed".into()),
                target_id: Some("bad".into()),
                upstream_model: None,
                endpoint: Some("responses".into()),
                started_at: 1008,
                duration_ms: 12000,
                outcome: "failed".into(),
                error_code: Some("upstream_exhausted".into()),
                upstream_status: Some(503),
                effort: None,
                counts_against_budget: true,
                key_id: None,
                key_label: None,
            },
            AttemptRecord {
                seq: 2,
                account_id: r.account_id.clone(),
                target_id: r.target_id.clone(),
                upstream_model: None,
                endpoint: Some("responses".into()),
                started_at: 1020,
                duration_ms: 3000,
                outcome: "ok".into(),
                error_code: None,
                upstream_status: Some(200),
                effort: None,
                counts_against_budget: true,
                key_id: None,
                key_label: None,
            },
        ];
        store.insert_request_records(&[r]).await.unwrap();
        let result = store
            .model_traffic("g", "glm-4.6", 950, 1050)
            .await
            .unwrap();
        assert_eq!(result.summary.median_duration_ms, Some(23000));
        assert_eq!(result.summary.mean_first_token_ms, Some(1000.));
        assert_eq!(result.summary.median_stream_tps, Some(100.));
        assert_eq!(result.summary.stream_speed_samples, 1);
        let last = result
            .accounts
            .iter()
            .find(|a| a.account_id == "final")
            .unwrap();
        assert_eq!(last.experience.median_stream_tps, Some(100.));
        // 一次目标内的端点回退也会有两步。不能用目标数当作最后的序号。
        sqlx::query("UPDATE request_records SET attempts=1")
            .execute(store.pool())
            .await
            .unwrap();
        assert_eq!(
            store
                .model_traffic("g", "glm-4.6", 950, 1050)
                .await
                .unwrap()
                .summary
                .median_stream_tps,
            Some(100.)
        );
        for statement in [
            "UPDATE request_attempts SET duration_ms=1999 WHERE seq=2",
            "UPDATE request_attempts SET duration_ms=24000 WHERE seq=2",
            "UPDATE request_attempts SET duration_ms=3000,account_id='wrong' WHERE seq=2",
            "UPDATE request_attempts SET account_id='final',target_id='other' WHERE seq=2",
            "UPDATE request_attempts SET target_id='ready',outcome='failed' WHERE seq=2",
            "DELETE FROM request_attempts WHERE seq=2",
            "DELETE FROM request_attempts",
        ] {
            sqlx::query(statement).execute(store.pool()).await.unwrap();
            let report = store
                .model_traffic("g", "glm-4.6", 950, 1050)
                .await
                .unwrap();
            assert_eq!(report.summary.stream_speed_samples, 0, "{statement}");
            assert!(report.summary.median_stream_tps.is_none());
            assert_eq!(report.summary.median_duration_ms, Some(23000));
        }
    }

    #[tokio::test]
    async fn traffic_weights_cache_by_tokens_and_reports_speed_separately_from_waiting() {
        let store = Store::new(crate::storage::open_in_memory().await.unwrap());
        let make = |id: &str| {
            let mut r = record(id);
            r.group_id = Some("g".into());
            r.account_id = Some("a".into());
            r.selected_layer = Some(1);
            r.streaming = true;
            r.first_token_ms = Some(5000);
            r.duration_ms = 7000;
            r.output_tokens = Some(200);
            r.output_tps = Some(200. / 7.);
            r.input_tokens = Some(100);
            r.cache_read_tokens = Some(0);
            r
        };
        let mut hot = make("hot");
        hot.input_tokens = Some(900);
        hot.cache_write_tokens = Some(50);
        hot.cache_read_tokens = Some(800);
        hot.sticky_hit = true;
        hot.sticky_kept = Some(true);
        hot.first_token_ms = Some(3000);
        hot.duration_ms = 7000;
        let mut missing = make("missing");
        missing.cache_read_tokens = None;
        missing.streaming = false;
        missing.duration_ms = 15000;
        let mut bad = make("invalid");
        bad.cache_read_tokens = Some(95);
        bad.cache_write_tokens = Some(6);
        bad.first_token_ms = None;
        let mut moved = make("rerouted");
        moved.sticky_hit = true;
        moved.sticky_kept = Some(false);
        moved.output_tokens = Some(10);
        moved.cache_read_tokens = Some(80);
        moved.duration_ms = 9300;
        let mut cut = make("aborted");
        cut.error_code = Some("client_gone".into());
        cut.duration_ms = 90000;
        let mut media = make("call");
        media.effective_call_price = Some(crate::domain::Multiplier::ONE);
        media.cache_read_tokens = None;
        media.duration_ms = 50;
        media.first_token_ms = None;
        let mut cold = make("cold");
        cold.account_id = Some("b".into());
        store
            .insert_request_records(&[hot, cold, missing, bad, moved, cut, media])
            .await
            .unwrap();
        sqlx::query("INSERT INTO request_attempts(request_id,seq,account_id,target_id,started_at,duration_ms,outcome,counts_against_budget)
            SELECT request_id,1,account_id,target_id,started_at,duration_ms,'ok',0 FROM request_records WHERE error_code IS NULL")
            .execute(store.pool()).await.unwrap();
        let report = store
            .model_traffic("g", "glm-4.6", 990, 1050)
            .await
            .unwrap();
        let x = &report.summary;
        assert_eq!(report.per_call_success, 1);
        assert_eq!(
            (x.final_success, x.cache_samples, x.cache_read_tokens),
            (6, 3, Some(880))
        );
        assert_eq!(x.cache_hit, Some(0.8));
        assert_eq!(x.cache_write_samples, 1);
        assert!(x.cache_write_tokens.is_none(), "缺失写入量不能当成零");
        assert_eq!(report.reused_cache_samples, 1);
        assert_eq!(report.reused_cache_hit, Some(800. / 900.));
        assert_eq!(report.unbound_cache_samples, 1);
        assert_eq!(report.unbound_cache_hit, Some(0.));
        assert_eq!(
            (x.median_duration_ms, x.p95_duration_ms),
            (Some(7000), Some(15000))
        );
        assert_eq!(x.stream_speed_samples, 2);
        let a = &report
            .accounts
            .iter()
            .find(|z| z.account_id == "a")
            .unwrap()
            .experience;
        assert_eq!(a.median_stream_tps, Some(50.));
        assert_eq!(a.stream_speed_samples, 1);
        let b = &report
            .accounts
            .iter()
            .find(|z| z.account_id == "b")
            .unwrap()
            .experience;
        assert_eq!(b.cache_hit, Some(0.));
        assert_eq!(b.cache_read_tokens, Some(0));
        assert_eq!(b.median_stream_tps, Some(100.));
        assert_eq!(b.mean_output_tps, Some(200. / 7.));
        let none = store.model_traffic("g", "other", 990, 1050).await.unwrap();
        assert!(none.summary.cache_hit.is_none());
        assert!(none.summary.mean_first_token_ms.is_none());
        assert!(none.summary.mean_output_tps.is_none());
        assert!(none.summary.cache_read_tokens.is_none());
        assert!(none.summary.median_duration_ms.is_none());
        assert!(none.summary.median_stream_tps.is_none());
    }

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
            r.duration_ms = 100;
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
            (
                initial.first,
                initial.unbound_first,
                initial.experience.final_success
            ),
            (1, 1, 0)
        );
        assert!(initial.experience.cache_hit.is_none());
        let last = result
            .accounts
            .iter()
            .find(|a| a.account_id == "final")
            .unwrap();
        assert_eq!(
            (
                last.first,
                last.unbound_first,
                last.experience.final_success
            ),
            (2, 1, 2)
        );
        assert_eq!(last.experience.cache_hit, Some(0.8));
        assert_eq!(last.experience.mean_first_token_ms, Some(15.0));
        assert_eq!(last.experience.mean_output_tps, Some(30.0));
    }
}
