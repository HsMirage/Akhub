//! 只比较没有命中会话绑定的首选请求。重试的最终归属与首次投递分别汇总。
use std::collections::BTreeMap;

use anyhow::Result;
use futures::TryStreamExt;
use serde::Serialize;

use super::{Store, store::RequestRecord};

const MAX_RECORDS: i64 = 20_000;

#[derive(Default, Serialize)]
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

/// 模型汇总和单条请求使用同一组有效输入。没有明确的缓存读取量时不推测命中率。
fn cache_counts(input: Option<i64>, read: Option<i64>, write: Option<i64>) -> Option<(i64, i64)> {
    let (input, read) = input.zip(read)?;
    (input > 0
        && (0..=input).contains(&read)
        && write.is_none_or(|w| (0..=input - read).contains(&w)))
    .then_some((input, read))
}

impl RequestRecord {
    fn completed(&self) -> bool {
        (200..300).contains(&self.http_status) && self.error_code.is_none()
    }

    /// 与列表的 recovered 筛选一致。协议切换即使没换账号，也有第二次投递。
    pub(crate) fn recovered(&self) -> bool {
        self.completed()
            && (self.attempts > 1
                || self.effort_retries > 0
                || (self.attempts == 1
                    && self.selected_layer.is_some()
                    && self.attempts_detail.iter().any(|a| a.seq == 2)))
    }

    fn contributes_to_traffic(&self) -> bool {
        self.completed()
            && self.attempts > 0
            && self.selected_layer.is_some()
            && self.account_id.is_some()
    }

    pub(crate) fn cache_hit(&self) -> Option<f64> {
        if !self.contributes_to_traffic() {
            return None;
        }
        let (input, read) = cache_counts(
            self.input_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
        )?;
        Some(read as f64 / input as f64)
    }

    /// 明细已按 seq 排序。首字计时只针对最后一次投递，不能从完整耗时直接扣除。
    pub(crate) fn stream_tps(&self) -> Option<f64> {
        if !self.streaming || !self.contributes_to_traffic() {
            return None;
        }
        let last = self.attempts_detail.last()?;
        if last.outcome != "ok"
            || last.error_code.is_some()
            || last.account_id != self.account_id
            || last.target_id != self.target_id
            || !(0..=self.duration_ms).contains(&last.duration_ms)
        {
            return None;
        }
        stream_tps_milli(self.first_token_ms, last.duration_ms, self.output_tokens)
            .map(|v| v as f64 / 1000.0)
    }
}

/// 由 SQLite 合并首投账号、成功账号和绑定状态相同的请求，避免逐行传递重复列。
#[derive(sqlx::FromRow)]
struct TrafficBatch {
    capped: bool,
    dispatched: bool,
    sticky_hit: bool,
    kept: bool,
    had_binding: bool,
    first_id: Option<String>,
    success_id: Option<String>,
    per_call: bool,
    requests: i64,
    speed_sum: f64,
    speed_count: i64,
    samples: sqlx::types::Json<Vec<Sample>>,
}

/// 字段顺序对应 json_array。只传递计算缓存和速度所需的原始整数，保留未上报的空值。
#[derive(serde::Deserialize)]
struct Sample {
    duration_ms: i64,
    first_ms: Option<i64>,
    output_tokens: Option<i64>,
    final_attempt_ms: Option<i64>,
    input_tokens: Option<i64>,
    cache_read_tokens: Option<i64>,
    cache_write_tokens: Option<i64>,
}

impl Sample {
    fn record(
        self,
        summary: &mut Measurements,
        account: &mut Measurements,
        by_binding: Option<&mut CacheTotals>,
    ) {
        let duration = self.duration_ms;
        let first = self.first_ms.filter(|v| (0..=duration).contains(v));
        let speed = self
            .final_attempt_ms
            .and_then(|ms| stream_tps_milli(first, ms, self.output_tokens));
        let write = self.cache_write_tokens;
        if let Some((input, read)) = cache_counts(self.input_tokens, self.cache_read_tokens, write)
        {
            summary.cache.add(input, read, write);
            account.cache.add(input, read, write);
            if let Some(bucket) = by_binding {
                bucket.add(input, read, write);
            }
        }
        for totals in [summary, account] {
            if let Some(ms) = first {
                totals.first_ms += i128::from(ms);
                totals.first_samples += 1;
            }
            if let Some(v) = speed {
                totals.speeds.push(v);
            }
            if duration >= 0 {
                totals.durations.push(duration);
            }
        }
    }
}

impl Store {
    pub(crate) async fn model_traffic(
        &self,
        group: &str,
        model: &str,
        since: i64,
        until: i64,
    ) -> Result<Traffic> {
        // 仅排序行号与时间，截取最新请求后再取明细。多读的行只用于判断是否截断。
        // 首投以 seq=1 为准，只有单次投递缺明细时可以从最终账号确定首投账号。
        // 同一目标可能多次投递。持续速度只取同账号、同目标的最后一次成功记录。
        let mut stream = sqlx::query_as::<_, TrafficBatch>(
            "WITH recent AS (
                SELECT rowid AS id, started_at FROM request_records
                WHERE group_id=?1 AND logical_model=?2 AND started_at BETWEEN ?3 AND ?4
                ORDER BY started_at DESC, id DESC LIMIT ?5 + 1
             ), selected AS (
                SELECT id FROM recent ORDER BY started_at DESC, id DESC LIMIT ?5
             )
             SELECT (SELECT COUNT(*) > ?5 FROM recent) AS capped, COUNT(*) AS requests,
                    (r.attempts>0 AND r.selected_layer IS NOT NULL) AS dispatched,
                    r.sticky_hit, COALESCE(r.sticky_kept,0) AS kept,
                    r.sticky_freshness IS NOT NULL AS had_binding,
                    COALESCE(a.account_id, CASE WHEN r.attempts=1 THEN r.account_id END) AS first_id,
                    CASE WHEN r.http_status BETWEEN 200 AND 299 AND r.error_code IS NULL
                         THEN r.account_id END AS success_id,
                    r.effective_call_price IS NOT NULL AS per_call,
                    TOTAL(r.output_tps) FILTER (WHERE r.output_tps > 0 AND r.output_tps <= ?6) AS speed_sum,
                    COUNT(*) FILTER (WHERE r.output_tps > 0 AND r.output_tps <= ?6) AS speed_count,
                    json_group_array(json_array(
                        r.duration_ms, CASE WHEN r.streaming THEN r.first_token_ms END, r.output_tokens,
                        CASE WHEN r.streaming AND r.first_token_ms IS NOT NULL THEN (
                            SELECT CASE WHEN last.outcome='ok' AND last.error_code IS NULL
                                    AND last.account_id=r.account_id AND last.target_id IS r.target_id
                                    AND last.duration_ms BETWEEN 0 AND r.duration_ms
                                THEN last.duration_ms END
                            FROM request_attempts last WHERE last.request_id=r.request_id
                            ORDER BY last.seq DESC LIMIT 1
                        ) END,
                        r.input_tokens, r.cache_read_tokens, r.cache_write_tokens
                    )) FILTER (WHERE r.attempts>0 AND r.selected_layer IS NOT NULL
                         AND r.http_status BETWEEN 200 AND 299 AND r.error_code IS NULL
                         AND r.account_id IS NOT NULL) AS samples
             FROM selected s JOIN request_records r ON r.rowid=s.id
             LEFT JOIN request_attempts a ON r.request_id=a.request_id AND a.seq=1
             GROUP BY dispatched, r.sticky_hit, kept, had_binding, first_id, success_id, per_call",
        )
        .bind(group)
        .bind(model)
        .bind(since)
        .bind(until)
        .bind(MAX_RECORDS)
        .bind(f64::MAX)
        .fetch(self.reader_pool());

        let mut report = Traffic {
            since,
            until,
            ..Traffic::default()
        };
        let mut totals = BTreeMap::<String, AccountTotals>::new();
        let mut summary = Measurements::default();
        let mut unbound_cache = CacheTotals::default();
        let mut reused_cache = CacheTotals::default();
        while let Some(row) = stream.try_next().await? {
            report.capped = row.capped;
            let n = row.requests as u64;
            report.requests += n;
            // 直连轮询可带模型和账号，仅计入总数，不参与调度统计。
            if !row.dispatched {
                continue;
            }
            report.dispatched += n;
            let hit = row.sticky_hit;
            let kept = row.kept;
            if let Some(id) = row.first_id {
                let t = totals.entry(id).or_default();
                t.first += n;
                if !hit {
                    t.unbound += n;
                    report.unbound_first += n;
                    if row.had_binding {
                        report.reselected += n;
                    }
                }
            }
            if kept {
                report.reused += n;
            }
            let Some(id) = row.success_id else { continue };
            if row.per_call {
                report.per_call_success += n;
            }
            let account = &mut totals.entry(id).or_default().results;
            for t in [&mut summary, &mut *account] {
                t.success += n;
                t.tps += row.speed_sum;
                t.speed_samples += row.speed_count as u64;
            }
            let mut by_binding = if kept {
                Some(&mut reused_cache)
            } else if !hit {
                Some(&mut unbound_cache)
            } else {
                None
            };
            for sample in row.samples.0 {
                sample.record(&mut summary, account, by_binding.as_deref_mut());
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

    #[test]
    fn request_cache_requires_a_valid_success_and_distinguishes_zero_from_missing() {
        let mut r = record("usage");
        r.account_id = Some("a".into());
        r.selected_layer = Some(1);
        r.input_tokens = Some(100);
        assert_eq!(r.cache_hit(), None);
        r.cache_read_tokens = Some(0);
        assert_eq!(r.cache_hit(), Some(0.0));
        r.cache_read_tokens = Some(80);
        assert_eq!(r.cache_hit(), Some(0.8));
        r.cache_write_tokens = Some(20);
        assert_eq!(r.cache_hit(), Some(0.8));
        for (input, read, write) in [
            (0, 0, 0),
            (100, 101, 0),
            (100, 80, 21),
            (100, -1, 0),
            (100, 80, -1),
            (i64::MAX, i64::MAX, 1),
        ] {
            assert_eq!(cache_counts(Some(input), Some(read), Some(write)), None);
        }
        r.attempts = 2;
        assert!(r.recovered());
        r.error_code = Some("client_gone".into());
        assert!(!r.recovered());
        assert_eq!(r.cache_hit(), None);
        r.error_code = None;
        r.http_status = 503;
        assert_eq!(r.cache_hit(), None);
        assert!(!r.recovered());
        r.http_status = 200;
        r.attempts = 1;
        r.selected_layer = None;
        assert_eq!(r.cache_hit(), None);
        assert!(!r.recovered());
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
        assert_eq!(r.stream_tps(), Some(100.));
        assert!(r.recovered());
        let mut other = r.clone();
        other.streaming = false;
        assert_eq!(other.stream_tps(), None);
        other.streaming = true;
        other.attempts = 1;
        assert_eq!(other.stream_tps(), Some(100.));
        assert!(other.recovered());
        other.selected_layer = None;
        assert!(!other.recovered());
        assert_eq!(other.stream_tps(), None);
        other.selected_layer = Some(1);
        other.error_code = Some("upstream_exhausted".into());
        assert!(!other.recovered());
        assert_eq!(other.stream_tps(), None);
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
            let records = store.list_request_records(10, 0).await.unwrap();
            assert_eq!(records[0].stream_tps(), None, "{statement}");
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
    async fn traffic_caps_newest_records_before_grouping_and_keeps_large_tokens_exact() {
        let store = Store::new(crate::storage::open_in_memory().await.unwrap());
        // 同秒写入超过上限的记录。最早的一条单独成组且按次计费，必须完全排除。
        sqlx::query(
            "WITH RECURSIVE seq(n) AS (VALUES(0) UNION ALL SELECT n + 1 FROM seq WHERE n < ?)
             INSERT INTO request_records
                (request_id, started_at, duration_ms, protocol, streaming, group_id, logical_model,
                 account_id, request_bytes, http_status, attempts, queued_ms, selected_layer,
                 sticky_hit, sticky_kept, effective_call_price, input_tokens, cache_read_tokens,
                 cache_write_tokens, output_tps)
             SELECT 'batch-' || n, 1000, 1200, 'openai_chat', 0, 'g', 'm',
                    CASE WHEN n = 0 THEN 'excluded' ELSE 'a' END, 100, 200, 1, 0, 1,
                    n%2, n%2, CASE WHEN n = 0 THEN 9 END, 100, n%2 * 80, 1, 24.5
             FROM seq ORDER BY n",
        )
        .bind(MAX_RECORDS)
        .execute(store.pool())
        .await
        .unwrap();

        let result = store.model_traffic("g", "m", 1000, 1000).await.unwrap();
        let limit = MAX_RECORDS as u64;
        assert!(result.capped);
        assert_eq!(result.requests, limit);
        assert_eq!(result.dispatched, limit);
        assert_eq!(result.reused, limit / 2);
        assert_eq!(result.unbound_first, limit / 2);
        assert_eq!(result.per_call_success, 0);
        assert_eq!(result.accounts.len(), 1);
        assert_eq!(result.accounts[0].account_id, "a");
        assert_eq!(result.accounts[0].first, limit);
        assert_eq!(result.summary.final_success, limit);
        assert_eq!(result.summary.cache_read_tokens, Some(limit * 40));
        assert_eq!(result.summary.cache_write_tokens, Some(limit));
        assert_eq!(result.reused_cache_hit, Some(0.8));
        assert_eq!(result.unbound_cache_hit, Some(0.0));
        assert_eq!(result.summary.mean_output_tps, Some(24.5));

        sqlx::query("DELETE FROM request_records WHERE request_id='batch-0'")
            .execute(store.pool())
            .await
            .unwrap();
        // 两条超大记录相加超出 i64，不能溢出，也不能以不精确的读量提供报价。
        sqlx::query("UPDATE request_records SET input_tokens=?1, cache_read_tokens=?1,
                       cache_write_tokens=0, output_tps=?2 WHERE request_id IN ('batch-1','batch-2')")
            .bind(i64::MAX).bind(f64::INFINITY)
            .execute(store.pool()).await.unwrap();
        let result = store.model_traffic("g", "m", 1000, 1000).await.unwrap();
        assert!(!result.capped);
        assert_eq!(result.requests, limit);
        assert_eq!(result.summary.cache_samples, limit);
        assert_eq!(result.summary.cache_read_tokens, None);
        assert_eq!(result.summary.cache_write_tokens, Some(limit - 2));
        assert_eq!(result.summary.mean_output_tps, Some(24.5));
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
