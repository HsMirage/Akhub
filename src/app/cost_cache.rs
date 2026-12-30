//! 近 24 小时和本月各保留一份汇总。不同周期互不阻塞，相同周期合并并发加载。
use crate::cost::CostSummary;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use tokio::sync::Mutex;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Period {
    #[default]
    Day,
    Month,
}

impl Period {
    fn start(self, now: i64) -> Result<i64> {
        match self {
            Self::Day => Ok(now - 86400),
            Self::Month => Ok(OffsetDateTime::from_unix_timestamp(now)?
                .date()
                .replace_day(1)?
                .midnight()
                .assume_utc()
                .unix_timestamp()),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Snapshot {
    pub since: i64,
    pub until: i64,
    pub summary: Arc<CostSummary>,
}

impl crate::app::AppState {
    pub(crate) async fn cost_snapshot(
        &self,
        period: Period,
        now: i64,
        retention_off: bool,
    ) -> Result<Snapshot> {
        if retention_off {
            let (since, data) = self.runtime.live.cost_snapshot(now);
            Ok(Snapshot {
                since,
                until: now,
                summary: Arc::new(data),
            })
        } else {
            self.cost_cache
                .get_or_load(period, now, |since, until| {
                    self.store.cost_summary(since, until)
                })
                .await
        }
    }
}

#[derive(Default)]
pub(crate) struct CostCache {
    day: Mutex<Option<(Instant, Snapshot)>>,
    month: Mutex<Option<(Instant, Snapshot)>>,
}

impl CostCache {
    pub async fn get_or_load<F, Fut>(&self, period: Period, now: i64, load: F) -> Result<Snapshot>
    where
        F: FnOnce(i64, i64) -> Fut,
        Fut: std::future::Future<Output = Result<CostSummary>>,
    {
        let since = period.start(now)?;
        let mut slot = match period {
            Period::Day => self.day.lock().await,
            Period::Month => self.month.lock().await,
        };
        if let Some((at, cached)) = slot.as_ref()
            && at.elapsed() < Duration::from_secs(30)
            && (period == Period::Day || since == cached.since)
        {
            return Ok(cached.clone());
        }
        let summary = Arc::new(load(since, now).await?);
        let fresh = Snapshot {
            since,
            until: now,
            summary,
        };
        *slot = Some((Instant::now(), fresh.clone()));
        Ok(fresh)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    #[tokio::test]
    async fn cached_window_retains_its_timestamp_and_never_crosses_calendar_months() {
        let cache = CostCache::default();
        let t = datetime!(2024-03-01 0:00 UTC).unix_timestamp();
        let load = |_, _| async { Ok(CostSummary::default()) };
        let a = cache.get_or_load(Period::Month, t - 1, load).await.unwrap();
        assert_eq!(a.since, datetime!(2024-02-01 0:00 UTC).unix_timestamp());
        let b = cache.get_or_load(Period::Month, t, load).await.unwrap();
        assert_eq!(b.since, t);
        assert!(!Arc::ptr_eq(&a.summary, &b.summary));
        let cached = cache.get_or_load(Period::Month, t + 1, load).await.unwrap();
        assert_eq!(cached.until, t);
        assert!(Arc::ptr_eq(&b.summary, &cached.summary));
        assert_eq!(Period::Day.start(t + 1).unwrap(), t + 1 - 86400);
    }

    #[tokio::test]
    async fn day_does_not_queue_behind_a_month_scan_and_failed_loads_can_retry() {
        let cache = CostCache::default();
        let _busy = cache.month.lock().await;
        let day = cache.get_or_load(Period::Day, 100_000, |_, _| async {
            anyhow::bail!("read failed")
        });
        assert!(
            tokio::time::timeout(Duration::from_secs(1), day)
                .await
                .unwrap()
                .is_err()
        );
        let load = |_, _| async { Ok(CostSummary::default()) };
        let (a, b) = tokio::join!(
            cache.get_or_load(Period::Day, 100_000, load),
            cache.get_or_load(Period::Day, 100_000, load)
        );
        assert!(Arc::ptr_eq(&a.unwrap().summary, &b.unwrap().summary));
    }
}
