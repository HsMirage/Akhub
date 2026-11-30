//! 每目标独立队列与分组总容量（§13.6）。
//!
//! 队列按调度目标划分，不是分组单队列。分组单队列会产生队头阻塞：一个粘在
//! 忙账号上、愿意等 90 秒的大请求，会把后面两个本可以立刻走别的账号的小请求
//! 一起卡住 90 秒。
//!
//! 分组只负责一件事：**所有队列加起来的总容量上限**。

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::domain::QUEUE_UNLIMITED;
use crate::health::{Capacity, CapacityPermit};

/// 分组级的排队总容量。
///
/// 这是**唯一**的分组级队列语义：它不排序、不决定谁先走，只回答"现在还能不
/// 能再多一个人在等"。超出即 `queue_full`。
pub struct GroupQueues {
    inner: RwLock<HashMap<String, Arc<QueueSlot>>>,
}

impl Default for GroupQueues {
    fn default() -> Self {
        Self::new()
    }
}

impl GroupQueues {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
        }
    }

    /// 占一个排队名额。返回 `None` 表示分组队列已满。
    ///
    /// 三档语义：`0` 不排队（需要等待的请求直接失败）、`QUEUE_UNLIMITED`
    /// 不限、其余是正常上限。
    pub fn enter(&self, group_id: &str, capacity: u32) -> Option<QueueTicket> {
        if capacity == 0 {
            return None;
        }
        // 不限就是不设闸门：没有名额要占，也就没有「满了」这件事。
        if capacity == QUEUE_UNLIMITED {
            return Some(QueueTicket { _permit: None });
        }
        let semaphore = self.semaphore(group_id, capacity);
        semaphore
            .try_acquire_owned()
            .ok()
            .map(|permit| QueueTicket {
                _permit: Some(permit),
            })
    }

    /// 当前正在排队的请求数，供后台展示。
    ///
    /// 不限的队列不记这个数（没有信号量可查）：真实排队数由在途计数反映，
    /// 这里报 0 比编一个数字诚实。
    pub fn waiting(&self, group_id: &str, capacity: u32) -> u32 {
        if capacity == QUEUE_UNLIMITED {
            return 0;
        }
        // 分母用**信号量当前的额定容量**，不是外部传进来的配置值：缩容还没
        // 收敛完时两者不同，用配置值减可用名额会算出一个偏大的排队数。
        let semaphore = self.semaphore(group_id, capacity);
        let rated = self
            .inner
            .read()
            .ok()
            .and_then(|guard| guard.get(group_id).map(|slot| slot.rated()))
            .unwrap_or(capacity as usize);
        (rated as u32).saturating_sub(semaphore.available_permits() as u32)
    }

    /// 取这个分组的排队信号量，并让它追上当前配置的容量。
    ///
    /// **必须跟着 capacity 走。** 早先这里只在表里没有该分组时才用传入的
    /// capacity 建信号量，已存在就原样返回——参数被静默丢弃。于是管理员改
    /// 分组排队上限后，旧上限继续生效：调大仍按旧的小上限拒（客户端拿到
    /// `queue_full`），从「不限」收回成有限值则根本收不回来。只有重启进程
    /// （状态表重建）才恢复。
    ///
    /// 缩容只回收空闲名额（`forget_permits`），在途的等待者不受影响——与
    /// `health::Budget::reconcile_capacity` 同一条规则：不打断已经在跑的，
    /// 但总会收敛到新上限。
    fn semaphore(&self, group_id: &str, capacity: u32) -> Arc<Semaphore> {
        let wanted = capacity as usize;
        if let Ok(guard) = self.inner.read()
            && let Some(found) = guard.get(group_id)
        {
            reconcile_permits(found, wanted);
            return Arc::clone(&found.semaphore);
        }
        let mut guard = crate::sync::write(&self.inner);
        let entry = Arc::clone(
            guard
                .entry(group_id.to_string())
                .or_insert_with(|| Arc::new(QueueSlot::new(wanted))),
        );
        drop(guard);
        // 两把锁之间可能有别的线程先建了它，容量得再对一次。
        reconcile_permits(&entry, wanted);
        entry.semaphore.clone()
    }
}

/// 一个分组的排队闸门：信号量 + 它当前被校准到的额定容量。
///
/// **必须自己记着额定容量。** tokio 的 `Semaphore` 只暴露 `available_permits()`，
/// 而「可用」与「额定」在有人占用时不同。拿 `available` 当额定去校准，会把
/// 每个占着名额的等待者都当成「空闲名额」，越校准越松——上限直接失效。
struct QueueSlot {
    semaphore: Arc<Semaphore>,
    /// 当前额定容量。校准只在它真的变了时才动信号量。
    capacity: AtomicUsize,
    /// 串行化「读容量 → 改信号量 → 写容量」这一步。
    ///
    /// 少了它，两个线程一扩一缩交错时 `add_permits` 与 `forget_permits` 会各自
    /// 基于过期的旧容量算差额，净名额偏离配置值——而且这不是一次性收敛问题：
    /// 每次 `enter` 都会走到校准。
    calibrating: Mutex<()>,
}

impl QueueSlot {
    fn new(capacity: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(capacity)),
            capacity: AtomicUsize::new(capacity),
            calibrating: Mutex::new(()),
        }
    }

    /// 当前额定容量（已被占用的也计入）。
    fn rated(&self) -> usize {
        self.capacity.load(Ordering::Acquire)
    }
}

/// 让信号量的额定容量追到 `wanted`。
///
/// 扩容直接补差额；缩容只回收**空闲**名额（`forget_permits`），在途的等待者
/// 不受影响——与 `health::Budget::reconcile_capacity` 同一条规则：不打断已经
/// 在跑的，但总会收敛到新上限。
fn reconcile_permits(slot: &QueueSlot, wanted: usize) {
    // 快路径：容量没变就完全不碰锁。热路径（每次 `enter`）绝大多数走这里。
    if slot.rated() == wanted {
        return;
    }
    let _guard = crate::sync::lock(&slot.calibrating);
    let previous = slot.rated();
    if wanted == previous {
        return;
    }
    if wanted > previous {
        slot.semaphore.add_permits(wanted - previous);
        slot.capacity.store(wanted, Ordering::Release);
    } else {
        // 只按实际回收的空闲名额扣减额定容量，避免在途等待者归还后导致总名额永久漂移上浮。
        let forgotten = slot.semaphore.forget_permits(previous - wanted);
        slot.capacity
            .store(previous.saturating_sub(forgotten), Ordering::Release);
    }
}

impl GroupQueues {
    /// 丢弃已不存在的分组。
    pub fn retain(&self, live_groups: &[String]) {
        let live: std::collections::HashSet<&str> =
            live_groups.iter().map(String::as_str).collect();
        if let Ok(mut guard) = self.inner.write() {
            guard.retain(|id, _| live.contains(id.as_str()));
        }
    }
}

/// 排队名额。析构即归还，客户端断开时自然退出队列（§13.6）。
///
/// 不限容量时没有信号量，`_permit` 为空——占位语义相同，只是不需要归还。
pub struct QueueTicket {
    _permit: Option<OwnedSemaphorePermit>,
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
        result = tokio::time::timeout(budget, futures::future::select_all(acquisitions)) => {
            match result {
                Ok((Some((index, permit)), _, _)) => CapacityWaitOutcome::Ready(index, permit),
                _ => CapacityWaitOutcome::TimedOut,
            }
        }
        _ = shutdown.changed() => CapacityWaitOutcome::ShuttingDown,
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
        _ = tokio::time::sleep(duration) => CapacityWaitOutcome::TimedOut,
        _ = shutdown.changed() => CapacityWaitOutcome::ShuttingDown,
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

    /// 改了分组的排队总容量之后，新容量必须立刻生效。
    ///
    /// `semaphore()` 以前只在表里没有该分组时用传入的 capacity 建信号量；
    /// 已存在就原样返回，capacity 参数被**静默丢弃**。于是管理员把排队上限从
    /// 不限收回成一个有限值时，旧的不限队列继续生效（收不回来）；反过来调大
    /// 上限时仍按旧的小上限拒绝，客户端拿到 `queue_full` 429——两种方向都错，
    /// 只有重启进程（状态表重建）才恢复。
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
        assert_eq!(queues.waiting("g1", 2), 2);

        drop(second);
        assert!(queues.enter("g1", 2).is_some());
    }

    #[tokio::test]
    async fn a_zero_capacity_group_never_queues() {
        let queues = GroupQueues::new();
        assert!(queues.enter("g1", 0).is_none());
    }

    /// 不限容量（新默认）永远放行，且不占用任何名额。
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
        // 不限的队列不记排队数（没有信号量可查），报 0 而不是编一个数字。
        assert_eq!(queues.waiting("g1", QUEUE_UNLIMITED), 0);
        drop(tickets);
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
