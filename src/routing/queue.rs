//! 每目标独立队列与分组总容量（§13.6）。
//!
//! 队列按调度目标划分，不是分组单队列。分组单队列会产生队头阻塞：一个粘在
//! 忙账号上、愿意等 90 秒的大请求，会把后面两个本可以立刻走别的账号的小请求
//! 一起卡住 90 秒。
//!
//! 分组只负责一件事：**所有队列加起来的总容量上限**。

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::domain::QUEUE_UNLIMITED;
use crate::health::{Capacity, CapacityPermit};

/// 分组总容量只做即时准入，真正的等待由目标、账号和凭据的并发名额负责。
/// 每组只保存当前等待数，扩缩容均以本次准入上限为准，切换成不限也不清空计数。
#[derive(Default)]
pub struct GroupQueues {
    counts: RwLock<HashMap<String, Arc<AtomicUsize>>>,
}

impl GroupQueues {
    pub fn new() -> Self {
        Self::default()
    }

    /// 只在等待时持有名额。缩容不打断已有等待者，低于新上限后才允许再入队。
    pub fn enter(&self, group_id: &str, capacity: u32) -> Option<QueueTicket> {
        if capacity == 0 {
            return None;
        }
        let current = crate::sync::read(&self.counts).get(group_id).cloned();
        let count = current.unwrap_or_else(|| {
            crate::sync::write(&self.counts)
                .entry(group_id.to_string())
                .or_default()
                .clone()
        });
        // 各次修改只依赖计数自身，不通过它传递请求数据。
        count
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                if capacity == QUEUE_UNLIMITED || n < capacity as usize {
                    n.checked_add(1)
                } else {
                    None
                }
            })
            .ok()?;
        Some(QueueTicket(count))
    }

    /// 无论是否限制容量，读取负载都不创建队列，也不改变准入上限。
    pub fn waiting(&self) -> usize {
        crate::sync::read(&self.counts)
            .values()
            .map(|count| count.load(Ordering::Relaxed))
            .sum()
    }

    pub fn retain(&self, live_groups: &[String]) {
        let live: std::collections::HashSet<&str> =
            live_groups.iter().map(String::as_str).collect();
        crate::sync::write(&self.counts)
            .retain(|id, count| live.contains(id.as_str()) || Arc::strong_count(count) > 1);
    }
}

/// 准入、超时或取消都会归还等待名额。
pub struct QueueTicket(Arc<AtomicUsize>);

impl Drop for QueueTicket {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// 等待一组候选中**任意一个**的账号、Key 与目标容量同时可用。
///
/// "无粘性、当前层全满 → 进入任意目标队列；任何一个目标释放槽位即唤醒"：
/// `select_all` 在第一个 `acquire` 完成时返回，其余等待被丢弃。传入单个候选时
/// 它同时也是"粘性命中但目标忙"的等待路径。
///
/// `shutdown` 置位时立即返回 `ShuttingDown`：关闭流程不该被排队请求拖住
/// （§25.3 第 2 步）。
pub async fn wait_for_any_capacity(
    capacities: Vec<Capacity>,
    budget: Duration,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> CapacityWaitOutcome {
    if capacities.is_empty() || budget.is_zero() {
        return CapacityWaitOutcome::TimedOut;
    }
    // 信号可能在订阅之前就置位；先查一次，避免 select 永远等不到变化。
    if *shutdown.borrow() {
        return CapacityWaitOutcome::ShuttingDown;
    }
    let acquisitions = capacities.into_iter().enumerate().map(|(index, capacity)| {
        Box::pin(async move { capacity.acquire().await.map(|permit| (index, permit)) })
    });
    tokio::select! {
        biased;
        _ = shutdown.changed() => CapacityWaitOutcome::ShuttingDown,
        result = tokio::time::timeout(budget, futures::future::select_all(acquisitions)) => {
            match result {
                Ok((Some((index, permit)), _, _)) => CapacityWaitOutcome::Ready(index, permit),
                _ => CapacityWaitOutcome::TimedOut,
            }
        }
    }
}

/// 没有信号量可等时（RPM / TPM 限流、各级都不限并发）按轮询间隔睡一段。
///
/// 返回 `TimedOut` 让调用方回到循环顶部重新准入；关闭信号同样能打断它。
pub async fn sleep_unless_shutdown(
    duration: Duration,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> CapacityWaitOutcome {
    if *shutdown.borrow() {
        return CapacityWaitOutcome::ShuttingDown;
    }
    tokio::select! {
        biased;
        _ = shutdown.changed() => CapacityWaitOutcome::ShuttingDown,
        _ = tokio::time::sleep(duration) => CapacityWaitOutcome::TimedOut,
    }
}

#[derive(Debug)]
pub enum CapacityWaitOutcome {
    Ready(usize, CapacityPermit),
    TimedOut,
    /// 服务正在关闭：排队中的请求立即取消，而不是等到宽限期结束。
    ShuttingDown,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Semaphore;

    #[test]
    fn lowering_an_unlimited_queue_preserves_existing_waiters() {
        let queues = GroupQueues::new();
        let first = queues.enter("g1", QUEUE_UNLIMITED).unwrap();
        let second = queues.enter("g1", QUEUE_UNLIMITED).unwrap();
        let other = queues.enter("g2", 1).unwrap();
        assert_eq!(queues.waiting(), 3);
        assert!(queues.enter("g1", 1).is_none());
        drop(first);
        assert!(queues.enter("g1", 1).is_none());
        drop(second);
        assert!(queues.enter("g1", 1).is_some());
        assert!(queues.enter("g2", 1).is_none());
        assert_eq!(queues.waiting(), 1);
        drop(other);
        assert_eq!(queues.waiting(), 0);
    }

    #[test]
    fn configuration_cleanup_keeps_running_waiters() {
        let queues = GroupQueues::new();
        let ticket = queues.enter("retiring", 1).unwrap();
        queues.retain(&[]);
        assert_eq!(queues.waiting(), 1);
        assert!(queues.enter("retiring", 1).is_none());
        drop(ticket);
        queues.retain(&[]);
        assert!(crate::sync::read(&queues.counts).is_empty());
    }

    #[test]
    fn concurrent_waiters_never_exceed_the_configured_limit() {
        let queues = GroupQueues::new();
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..16)
                .map(|_| scope.spawn(|| queues.enter("group", 3)))
                .collect();
            let tickets: Vec<_> = handles
                .into_iter()
                .filter_map(|h| h.join().unwrap())
                .collect();
            assert_eq!(tickets.len(), 3);
            assert_eq!(queues.waiting(), 3);
        });
        assert_eq!(queues.waiting(), 0);
    }

    /// 扩容和缩容对下一次入队立即生效。
    #[tokio::test]
    async fn changing_the_group_queue_capacity_takes_effect_immediately() {
        let queues = GroupQueues::new();

        // 先建一个容量 1 的队列并占满它。
        let held = queues.enter("g", 1).expect("第一个等待者应当放行");
        assert!(queues.enter("g", 1).is_none(), "容量 1 已满");

        // 调大上限到 2：第二个等待者必须能进来，并**一直占着**名额。
        let second = queues
            .enter("g", 2)
            .expect("调大排队上限后必须立刻多出名额");
        drop(held);
        // 此刻：容量 2，`second` 占一个 → 还应有一个空闲。
        assert!(
            queues.enter("g", 2).is_some(),
            "容量 2、占了一个，第二个应当放行"
        );
        drop(second);

        // 收紧到 1：`second` 已经放开，所以此刻没有占用者，收紧后应当恰好
        // 回到「只能有 1 个等待者」——第一个放行、第二个被拒。
        let last = queues.enter("g", 1).expect("收紧后仍有 1 个名额");
        assert!(
            queues.enter("g", 1).is_none(),
            "收紧到 1 之后第二个等待者必须被拒"
        );
        drop(last);
    }

    #[tokio::test]
    async fn a_full_group_queue_refuses_new_waiters() {
        let queues = GroupQueues::new();
        let _first = queues.enter("g1", 2).unwrap();
        let second = queues.enter("g1", 2).unwrap();
        assert!(queues.enter("g1", 2).is_none(), "超出总容量必须 queue_full");
        assert_eq!(queues.waiting(), 2);

        drop(second);
        assert!(queues.enter("g1", 2).is_some());
    }

    #[tokio::test]
    async fn a_zero_capacity_group_never_queues() {
        let queues = GroupQueues::new();
        assert!(queues.enter("g1", 0).is_none());
    }

    /// 不限容量允许继续入队，同时仍能看到真实等待数。
    ///
    /// 这条与上面那条必须**同时**成立：`0` 是「不排队」，`QUEUE_UNLIMITED`
    /// 是「不限」。两者混用会把「关掉排队」和「放开排队」变成同一个值。
    #[tokio::test]
    async fn an_unlimited_group_queue_never_refuses() {
        let queues = GroupQueues::new();
        let mut tickets = Vec::new();
        // 远超任何现实排队量：不限就是没有闸门，不存在「满了」。
        for _ in 0..10_000 {
            tickets.push(
                queues
                    .enter("g1", QUEUE_UNLIMITED)
                    .expect("不限容量不得拒绝任何等待者"),
            );
        }
        assert_eq!(queues.waiting(), tickets.len());
        drop(tickets);
        assert_eq!(queues.waiting(), 0);
    }

    fn target_only(semaphore: &Arc<Semaphore>) -> Capacity {
        Capacity {
            account: None,
            key: None,
            target: Some(Arc::clone(semaphore)),
        }
    }

    #[tokio::test]
    async fn releasing_any_target_wakes_the_waiter() {
        let busy = Arc::new(Semaphore::new(1));
        let idle = Arc::new(Semaphore::new(1));
        let held_busy = Arc::clone(&busy).try_acquire_owned().unwrap();
        let held_idle = Arc::clone(&idle).try_acquire_owned().unwrap();

        let (_tx, mut shutdown) = tokio::sync::watch::channel(false);
        let capacities = vec![target_only(&busy), target_only(&idle)];
        let waiter = tokio::spawn(async move {
            wait_for_any_capacity(capacities, Duration::from_secs(5), &mut shutdown).await
        });
        tokio::task::yield_now().await;
        // 第二个目标先空出来，等待者就该被它唤醒，而不是死等第一个。
        drop(held_idle);
        let outcome = waiter.await.unwrap();
        assert!(
            matches!(outcome, CapacityWaitOutcome::Ready(1, _)),
            "{outcome:?}"
        );
        // 名额随结果带走：在它被释放前，空闲目标对别人仍然是满的。
        assert!(Arc::clone(&idle).try_acquire_owned().is_err());
        drop(outcome);
        assert!(Arc::clone(&idle).try_acquire_owned().is_ok());
        drop(held_busy);
    }

    #[tokio::test(start_paused = true)]
    async fn an_exhausted_budget_times_out_instead_of_hanging() {
        let full = Arc::new(Semaphore::new(1));
        let _held = Arc::clone(&full).try_acquire_owned().unwrap();
        let (_tx, mut shutdown) = tokio::sync::watch::channel(false);
        assert!(matches!(
            wait_for_any_capacity(
                vec![target_only(&full)],
                Duration::from_secs(3),
                &mut shutdown
            )
            .await,
            CapacityWaitOutcome::TimedOut
        ));
    }

    #[tokio::test]
    async fn a_zero_budget_switches_immediately() {
        // 小请求的等待预算是 0：重建缓存几乎不花钱，等待纯属浪费（§10.3）。
        let full = Arc::new(Semaphore::new(1));
        let _held = Arc::clone(&full).try_acquire_owned().unwrap();
        let (_tx, mut shutdown) = tokio::sync::watch::channel(false);
        assert!(matches!(
            wait_for_any_capacity(vec![target_only(&full)], Duration::ZERO, &mut shutdown).await,
            CapacityWaitOutcome::TimedOut
        ));
    }

    /// 限流轮询必须真的让出时间，而不是立刻返回。
    #[tokio::test(start_paused = true)]
    async fn the_rate_poll_sleep_actually_waits() {
        let (_tx, mut shutdown) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        assert!(matches!(
            sleep_unless_shutdown(Duration::from_secs(1), &mut shutdown).await,
            CapacityWaitOutcome::TimedOut
        ));
        assert!(started.elapsed() >= Duration::from_secs(1));
    }

    #[tokio::test]
    async fn a_dropped_ticket_leaves_the_queue() {
        // 客户端断开时 QueueTicket 随请求任务一起析构，名额立刻归还。
        let queues = GroupQueues::new();
        {
            let _ticket = queues.enter("g1", 1).unwrap();
            assert!(queues.enter("g1", 1).is_none());
        }
        assert!(queues.enter("g1", 1).is_some());
    }

    /// 关闭信号必须打断"等容量"，而不是让排队请求干等到宽限期结束。
    #[tokio::test]
    async fn the_shutdown_signal_cancels_a_capacity_wait() {
        use crate::health::Capacity;

        // 容量被占满：两个信号量都没有空闲名额。
        let account = Arc::new(tokio::sync::Semaphore::new(1));
        let target = Arc::new(tokio::sync::Semaphore::new(1));
        let _held_account = account.clone().try_acquire_owned().unwrap();
        let _held_target = target.clone().try_acquire_owned().unwrap();
        let capacity = Capacity {
            account: Some(account),
            key: None,
            target: Some(target),
        };

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let waiting = tokio::spawn(async move {
            wait_for_any_capacity(vec![capacity], Duration::from_secs(600), &mut shutdown_rx).await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        shutdown_tx.send(true).unwrap();

        let outcome = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("关闭信号必须唤醒等待")
            .unwrap();
        assert!(
            matches!(outcome, CapacityWaitOutcome::ShuttingDown),
            "关闭时必须返回 ShuttingDown"
        );
    }

    /// 信号在订阅之前就已置位时也不能漏判。
    #[tokio::test]
    async fn an_already_shutting_down_signal_is_not_missed() {
        use crate::health::Capacity;

        let account = Arc::new(tokio::sync::Semaphore::new(0));
        let target = Arc::new(tokio::sync::Semaphore::new(0));
        let capacity = Capacity {
            account: Some(account),
            key: None,
            target: Some(target),
        };
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        shutdown_tx.send(true).unwrap();

        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            wait_for_any_capacity(vec![capacity], Duration::from_secs(600), &mut shutdown_rx),
        )
        .await
        .expect("不能卡住");
        assert!(matches!(outcome, CapacityWaitOutcome::ShuttingDown));
    }
}
