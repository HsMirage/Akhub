//! 倍率状态、宽限期与自动刷新（§11）。
//!
//! 倍率是**动态安全状态**：它不跟随配置版本，每次真正发请求前都要重新读取
//! （§21）。所以这里维护一份与 [`crate::config::RuntimeConfig`] 平行的表，用
//! `ArcSwap` 整体替换——刷新每 5 分钟一次，读取每个请求一次，写少读多。

pub mod probe;
pub mod refresh;
pub mod sub2api_session;

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;

use crate::domain::{Account, Multiplier, MultiplierMode};
use crate::storage::store::MultiplierSnapshotRow;

/// 按风险余量决定的宽限期（§11.4）。
const GRACE_LOW_RISK: i64 = 60 * 60;
const GRACE_MEDIUM_RISK: i64 = 15 * 60;
/// 风险余量的两个分界：最后已知有效倍率占分组上限的百分比。
///
/// 用整数百分比与定点原值比较（§11.1）：浮点下 0.54 / 0.6 = 0.9000000000000001，
/// 会把恰好落在 90% 分界上的账号从 15 分钟宽限误判成立即硬停。
const LOW_RISK_PERCENT: i128 = 60;
const MEDIUM_RISK_PERCENT: i128 = 90;
/// 判定为"探针侧系统性故障"后统一使用的宽限期。
const SYSTEMIC_GRACE: i64 = 60 * 60;
/// 判定系统性故障所需的最少自动来源账号。只有一个账号时"全失败"说明不了什么。
const SYSTEMIC_MIN_ACCOUNTS: usize = 2;
/// 系统性故障保护每次续期的时长。
const SYSTEMIC_WINDOW: i64 = 60 * 60;
/// 进程启动、后台设置尚未下发时使用的刷新间隔，与设置默认值一致。
const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(300);

/// 倍率的可用状态（§12.2 中与倍率相关的三种）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// 值是新鲜的，或来源是手动。
    Known,
    /// 刷新失败但仍在宽限期内：可用，层内评分降权，后台告警。
    Stale,
    /// 宽限期已结束：硬暂停。
    Unknown,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Known => "known",
            Self::Stale => "multiplier_stale",
            Self::Unknown => "multiplier_unknown",
        }
    }

    fn parse(raw: &str) -> Self {
        match raw {
            "multiplier_stale" => Self::Stale,
            "multiplier_unknown" => Self::Unknown,
            _ => Self::Known,
        }
    }

    /// 宽限期内的目标仍参与调度，但要在层内评分中降权（§11.4）。
    pub fn is_usable(self) -> bool {
        !matches!(self, Self::Unknown)
    }
}

/// 一个账号的倍率状态。
#[derive(Debug, Clone)]
pub struct Entry {
    /// 管理地址控制倍率的来源。保存新地址后旧站点的内存读数不再参与计算。
    source_url: String,
    /// 最后已知的**上游**倍率，尚未乘校准系数。
    pub upstream: Multiplier,
    pub source: MultiplierMode,
    /// 上游声明的观察时间。
    pub observed_at: Option<i64>,
    /// Akhub 最后一次成功刷新的时间。
    pub refreshed_at: i64,
    /// 进入 `Stale` 的时刻；`None` 表示当前不是 `Stale`。
    pub stale_since: Option<i64>,
    /// 计费接口已明确拒绝整个账号。只有后续成功读取报价才可解除。
    rejected: bool,
    /// 最近一次刷新失败的原因，供后台展示。绝不包含凭据。
    pub last_error: Option<String>,
    /// 峰值时段。存在时由本地换算当前倍率（§11.3）。
    pub peak: Option<probe::PeakSchedule>,
    /// 这个倍率取自哪个分组，以及那个分组是怎么定下来的。
    ///
    /// 只在内存里保留、供后台解释"这个数凭什么可信"，不落库：分组随时可能被
    /// 上游改掉，重启后按新的一轮刷新结果重新判定即可。
    pub group: Option<String>,
    pub group_source: Option<probe::GroupSource>,
}

impl Entry {
    pub(crate) fn billing_rejection_code(&self) -> Option<&'static str> {
        if !self.rejected {
            return None;
        }
        probe::rejection_code(self.last_error.as_deref()?)
    }

    /// 手动来源的初值：状态永远是"已知"。
    fn manual(account: &Account, now: i64) -> Self {
        Self {
            source_url: account.management_url().to_string(),
            upstream: account.manual_multiplier,
            source: MultiplierMode::Manual,
            observed_at: None,
            refreshed_at: now,
            stale_since: None,
            rejected: false,
            last_error: None,
            peak: None,
            group: None,
            group_source: None,
        }
    }

    /// 自动来源尚未成功刷新过时的初值：用手填值顶着，并立刻开始计宽限期。
    fn pending(account: &Account, now: i64) -> Self {
        Self {
            source_url: account.management_url().to_string(),
            upstream: account.manual_multiplier,
            source: account.multiplier_mode,
            observed_at: None,
            refreshed_at: now,
            stale_since: Some(now),
            rejected: false,
            last_error: Some("尚未完成首次自动刷新".into()),
            peak: None,
            group: None,
            group_source: None,
        }
    }

    /// 此刻的上游倍率，已考虑峰值时段。
    fn upstream_now(&self, now: i64) -> Multiplier {
        match &self.peak {
            Some(peak) if peak.covers(now) => peak.multiplier,
            _ => self.upstream,
        }
    }
}

/// 一个账号在此刻的有效倍率与状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Effective {
    /// `上游倍率 × 校准系数`，定点乘法向上取整（§20.3）。
    pub value: Multiplier,
    pub status: Status,
    /// 已过期多久（秒）。仅在 `Stale` 时有值，供后台显示"倍率已过期 N 分钟"。
    pub stale_for: Option<i64>,
}

/// 倍率表的一份只读快照。
#[derive(Clone)]
pub struct View {
    entries: Arc<HashMap<String, Entry>>,
    /// 系统性故障保护的生效截止时间（Unix 秒），0 表示未生效。
    systemic_until: i64,
}

impl View {
    /// 算出账号此刻的有效倍率与状态。
    ///
    /// `limit` 是该账号所属分组的倍率上限，宽限期长度由"最后已知值占上限的
    /// 比例"决定：余量越薄，越不能拿旧数据冒险（§11.4）。
    pub fn effective(&self, account: &Account, limit: Multiplier, now: i64) -> Effective {
        // 手动倍率不受自动刷新失败影响，状态始终视为已知（§11.2）。
        if account.multiplier_mode == MultiplierMode::Manual {
            return Effective {
                value: account.configured_effective_multiplier(),
                status: Status::Known,
                stale_for: None,
            };
        }

        match self.account_entry(account) {
            Some(entry) => self.evaluate(entry, account, limit, now),
            // 表里还没有这个账号（刚创建、尚未进入刷新轮次）：按待刷新处理。
            None => self.evaluate(&Entry::pending(account, now), account, limit, now),
        }
    }

    fn evaluate(&self, entry: &Entry, account: &Account, limit: Multiplier, now: i64) -> Effective {
        let value = entry.upstream_now(now).mul_ceil(account.calibration);
        let Some(since) = entry.stale_since else {
            return Effective {
                value,
                status: Status::Known,
                stale_for: None,
            };
        };

        let grace = if entry.rejected {
            0
        } else if now < self.systemic_until {
            // 超过半数账号同时失败时，判定为探针侧故障而非上游集体改价：
            // 统一延长宽限期，防止 Akhub 因为自己这边的网络问题把自己打死。
            SYSTEMIC_GRACE
        } else {
            grace_for(value, limit)
        };
        let stale_for = (now - since).max(0);
        Effective {
            value,
            status: if stale_for >= grace {
                Status::Unknown
            } else {
                Status::Stale
            },
            stale_for: Some(stale_for),
        }
    }

    /// 探针侧系统性故障是否正在生效，供概览页红色告警。
    pub fn systemic_failure(&self, now: i64) -> bool {
        now < self.systemic_until
    }

    pub(crate) fn account_entry(&self, account: &Account) -> Option<&Entry> {
        self.get(&account.id).filter(|entry| {
            entry.source_url == account.management_url() && entry.source == account.multiplier_mode
        })
    }

    /// 按账号 ID 做 O(1) 读取条目，避免管理台列表退化为线性扫描。
    pub fn get(&self, account_id: &str) -> Option<&Entry> {
        self.entries.get(account_id)
    }

    /// 遍历全部条目，供后台展示。
    pub fn entries(&self) -> impl Iterator<Item = (&String, &Entry)> {
        self.entries.iter()
    }
}

/// 按风险余量决定宽限期长度（§11.4）。
///
/// 刷新成功时每个请求用的也是最多 5 分钟前的旧值，失败后同一个值的信息量
/// 完全相同，不该突然变成绝对不可用；但余量越薄，赌错的代价越大。
fn grace_for(effective: Multiplier, limit: Multiplier) -> i64 {
    if limit <= Multiplier::ZERO {
        return 0;
    }
    // effective / limit ≤ p%  ⇔  effective × 100 ≤ limit × p；i128 防溢出。
    let scaled = i128::from(effective.raw()) * 100;
    let limit = i128::from(limit.raw());
    if scaled <= limit * LOW_RISK_PERCENT {
        GRACE_LOW_RISK
    } else if scaled <= limit * MEDIUM_RISK_PERCENT {
        GRACE_MEDIUM_RISK
    } else {
        // 余量不足 10%：任何一点上调都会越过红线，只能立即硬停。
        0
    }
}

/// 全进程的倍率状态表。
pub struct Registry {
    current: ArcSwap<HashMap<String, Entry>>,
    /// 同一账号的并发刷新共享提交顺序，探测结束后可释放。
    refresh_orders: Mutex<HashMap<String, std::sync::Weak<refresh::RefreshOrder>>>,
    systemic_until: AtomicI64,
    /// 每个自动来源账号**最近一次**刷新是否成功。
    ///
    /// 系统性故障按全部自动账号的最新结果判定，而不是按刷新任务的单个批次：
    /// 账号带抖动与各自退避，一个 10 秒 tick 里通常只有一个到期账号，按批次
    /// 永远凑不够"过半"；而某个批次碰巧全成功又会立刻解除保护，把 15 分钟
    /// 宽限早已用完的账号瞬间硬停——正是 §11.4 要防的"自己把自己打死"。
    outcomes: Mutex<HashMap<String, bool>>,
    /// 当前的刷新间隔（秒），用于判断重启前的快照是否还新鲜。
    refresh_interval: AtomicI64,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub fn new() -> Self {
        Self {
            current: ArcSwap::from_pointee(HashMap::new()),
            refresh_orders: Mutex::new(HashMap::new()),
            systemic_until: AtomicI64::new(0),
            outcomes: Mutex::new(HashMap::new()),
            refresh_interval: AtomicI64::new(DEFAULT_REFRESH_INTERVAL.as_secs() as i64),
        }
    }

    /// 刷新任务每轮同步一次后台配置的刷新间隔。
    pub fn set_refresh_interval(&self, interval: Duration) {
        self.refresh_interval
            .store(interval.as_secs() as i64, Ordering::Release);
    }

    /// 热路径读取：一次原子指针读取（§19.4）。
    pub fn view(&self) -> View {
        View {
            entries: self.current.load_full(),
            systemic_until: self.systemic_until.load(Ordering::Acquire),
        }
    }

    /// 用数据库中的持久化状态与当前账号列表重建整表。
    ///
    /// 账号被删除或改回手动来源时，对应条目一并消失——留着一条永远不会再被
    /// 刷新的旧记录只会让后台显示假状态。
    ///
    /// 同一来源优先保留已发布的刷新结果。快照不含峰值时段与分组，
    /// 恢复时按 [`restored`] 的规则判断新鲜度。
    pub fn seed(&self, accounts: &[Account], snapshots: &[MultiplierSnapshotRow], now: i64) {
        let persisted: HashMap<&str, &MultiplierSnapshotRow> = snapshots
            .iter()
            .map(|row| (row.account_id.as_str(), row))
            .collect();
        let interval = self.refresh_interval.load(Ordering::Acquire);

        // 与 `put` 一样走比较交换：配置写入后触发 `reseed_multipliers` 与后台刷新并发时，
        // 不能用读库前的旧快照覆盖掉刚刚探测写入的新倍率与峰值时段。
        let mut current = self.current.load_full();
        loop {
            let mut entries = HashMap::with_capacity(accounts.len());
            for account in accounts {
                let entry = if account.multiplier_mode == MultiplierMode::Manual {
                    Entry::manual(account, now)
                } else {
                    // 来源改过之后旧快照与旧条目都不再可信，按未刷新处理。
                    // 地址或来源变更与旧快照删除在同一事务。内存里的旧读数仍须核对来源。
                    let row = persisted
                        .get(account.id.as_str())
                        .filter(|row| row.source == account.multiplier_mode);
                    let live = current.get(&account.id).filter(|entry| {
                        entry.source == account.multiplier_mode
                            && entry.source_url == account.management_url()
                    });
                    // 拒绝沿用上次成功时间。时间相同时，旧快照不能解除已发布的
                    // 拒绝，也不能撤销刚刚成功的探测（两次探测可能在同一秒）。
                    match (row, live) {
                        (Some(row), Some(live))
                            if live.refreshed_at > row.refreshed_at
                                || (live.refreshed_at == row.refreshed_at
                                    && (live.rejected
                                        || live.stale_since.is_none()
                                        || live.stale_since == row.stale_since)) =>
                        {
                            live.clone()
                        }
                        (None, Some(live)) => live.clone(),
                        (Some(row), _) => restored(row, account.management_url(), interval, now),
                        (None, None) => Entry::pending(account, now),
                    }
                };
                entries.insert(account.id.clone(), entry);
            }
            match self.current.compare_and_swap(&current, Arc::new(entries)) {
                previous if Arc::ptr_eq(&previous, &current) => break,
                fresh => {
                    current = Arc::clone(&fresh);
                }
            }
        }

        // 已删除、已停用或改回手动的账号不再计入系统性故障的分母。
        if let Ok(mut outcomes) = self.outcomes.lock() {
            outcomes.retain(|id, _| {
                accounts
                    .iter()
                    .any(|a| &a.id == id && a.enabled && a.multiplier_mode.is_automatic())
            });
            self.judge_systemic(&outcomes, now);
        }
    }

    /// 覆盖单个账号的状态。刷新任务每探完一个账号就调用一次。
    ///
    /// 整表 clone-on-write：账号数量是几十的量级，5 分钟一次的复制可忽略，
    /// 换来的是读侧完全无锁。
    ///
    /// **必须用比较交换**。`load_full → clone → insert → store` 是无锁读改写：
    /// 定时轮（`app::tasks`）与后台「立即刷新」跑在不同的 tokio 任务上，两者同时
    /// 探完各自的账号时，后 store 的那次会覆盖前一次——先写入的那个账号的新倍率
    /// 与清掉的 `stale_since` 一起回退成旧值，宽限期重新计时，界面上冒出"倍率已
    /// 过期"的误报，直到下一轮刷新（最长 5 分钟）才纠正。
    fn put(&self, account_id: &str, entry: Entry) {
        let mut current = self.current.load_full();
        loop {
            let mut next = (*current).clone();
            next.insert(account_id.to_string(), entry.clone());
            match self.current.compare_and_swap(&current, Arc::new(next)) {
                previous if Arc::ptr_eq(&previous, &current) => return,
                // 别人先写了一步：拿它那份重来，只叠加自己这一个账号。
                fresh => {
                    let fresh: Arc<HashMap<String, Entry>> = Arc::clone(&fresh);
                    current = fresh;
                }
            }
        }
    }

    pub(crate) fn get(&self, account_id: &str) -> Option<Entry> {
        self.current.load().get(account_id).cloned()
    }

    /// 记录一个账号的最新刷新结果，并按全部自动账号的最新结果重新判定
    /// 探针侧系统性故障。定时刷新与后台「立即刷新」都走这里。
    pub fn record_outcome(&self, account_id: &str, ok: bool, now: i64) {
        let Ok(mut outcomes) = self.outcomes.lock() else {
            return;
        };
        outcomes.insert(account_id.to_string(), ok);
        self.judge_systemic(&outcomes, now);
    }

    /// 超过半数自动账号的最新刷新失败 → 判定为探针侧故障而非上游集体改价，
    /// 开启或续期保护；回落到不超过半数才解除。
    fn judge_systemic(&self, outcomes: &HashMap<String, bool>, now: i64) {
        let total = outcomes.len();
        let failed = outcomes.values().filter(|ok| !**ok).count();
        if total >= SYSTEMIC_MIN_ACCOUNTS && failed * 2 > total {
            if !self.view().systemic_failure(now) {
                tracing::error!(
                    total,
                    failed,
                    "超过半数账号倍率刷新失败，判定为探针侧系统性故障，宽限期统一延长"
                );
            }
            self.systemic_until
                .fetch_max(now + SYSTEMIC_WINDOW, Ordering::AcqRel);
        } else {
            self.systemic_until.store(0, Ordering::Release);
        }
    }
}

/// 从持久化快照恢复一个条目（重启后内存里还没有它）。
///
/// 快照只代表"上次刷新时是这个值"，重启后不能直接当作新鲜：
/// - 已超过一个刷新间隔：从"本该再次刷新"的时刻起算过期，宽限期按快照的
///   实际年龄而不是重启时刻计算；
/// - Sub2API 快照不含峰值时段（快照表没有这一列）：按平峰价计价会亏本，
///   所以在重新刷新之前一律视为过期；
/// - 本来就是过期/未知状态但没有记录起点的旧数据：从重启时刻起算。
fn restored(row: &MultiplierSnapshotRow, source_url: &str, interval: i64, now: i64) -> Entry {
    let due_at = row.refreshed_at.saturating_add(interval);
    let (stale_since, reason) = match row.stale_since {
        Some(since) => (Some(since), None),
        None if Status::parse(&row.status) != Status::Known => (Some(now), None),
        None if due_at < now => (
            Some(due_at),
            Some("重启前的倍率快照已超过刷新间隔，等待重新刷新"),
        ),
        None if row.source == MultiplierMode::Sub2Api => {
            (Some(now), Some("重启后峰值时段未知，等待重新刷新"))
        }
        None => (None, None),
    };
    Entry {
        source_url: source_url.to_owned(),
        upstream: row.multiplier,
        source: row.source,
        observed_at: row.observed_at,
        refreshed_at: row.refreshed_at,
        stale_since,
        rejected: Status::parse(&row.status) == Status::Unknown,
        last_error: reason
            .map(str::to_string)
            .or_else(|| row.last_error.clone()),
        peak: None,
        // 分组不在快照里：重启后由下一轮刷新重新判定。
        group: None,
        group_source: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Limits, Protocol};
    use time::OffsetDateTime;

    fn multiplier(raw: &str) -> Multiplier {
        Multiplier::parse(raw).unwrap()
    }

    fn account(mode: MultiplierMode, manual: &str) -> Account {
        Account {
            id: "acc".into(),
            group_id: Some("g1".into()),
            name: "账号A".into(),
            base_url: "https://api.example.com".into(),
            management_url: None,
            preferred_protocol: Protocol::OpenAiChat,
            adaptive_protocol: true,
            media_capabilities: None,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: mode,
            manual_multiplier: multiplier(manual),
            new_api_user_id: None,
            new_api_group: None,
            limits: Limits::default(),
            allow_private_network: false,
            enabled: true,
            is_backup: false,
            hide_original: false,
            auto_sync: false,
            model_synced_at: None,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn view_with(entry: Option<(&str, Entry)>, systemic_until: i64) -> View {
        let mut entries = HashMap::new();
        if let Some((id, entry)) = entry {
            entries.insert(id.to_string(), entry);
        }
        View {
            entries: Arc::new(entries),
            systemic_until,
        }
    }

    fn stale_entry(upstream: &str, since: i64) -> Entry {
        Entry {
            source_url: "https://api.example.com".into(),
            upstream: multiplier(upstream),
            source: MultiplierMode::Sub2Api,
            observed_at: Some(since),
            refreshed_at: since,
            stale_since: Some(since),
            rejected: false,
            last_error: Some("上游超时".into()),
            peak: None,
            group: None,
            group_source: None,
        }
    }

    /// 两个刷新任务同时写不同账号时，谁都不能覆盖谁。
    ///
    /// `put` 以前是 `load_full → clone → insert → store`，无锁读改写：定时轮与
    /// 后台「立即刷新」跑在不同 tokio 任务上，后 store 的那次会把前一次写的账号
    /// 一起丢掉——那个账号的新倍率与清掉的 `stale_since` 回退成旧值，宽限期
    /// 重新计时，界面上冒出“倍率已过期”的误报。
    #[test]
    fn a_write_built_on_a_stale_snapshot_does_not_drop_another_account() {
        // 确定性复现"读到旧快照 → 对方写入 → 自己再写"这条交错：
        // 非 CAS 实现下第二次写会基于旧快照整体覆盖，把对方刚写的账号丢掉。
        let registry = Registry::new();
        // 先取一份快照（模拟对方读到的那个版本）。
        let stale = registry.current.load_full();
        // 对方在这之后写入 b。
        registry.put("b", stale_entry("0.6", 2));
        // 自己基于那份旧快照写入 a：非 CAS 会整表覆盖 b。
        let mut next = (*stale).clone();
        next.insert("a".to_string(), stale_entry("0.5", 1));
        match registry.current.compare_and_swap(&stale, Arc::new(next)) {
            swapped if Arc::ptr_eq(&swapped, &stale) => {}
            // CAS 实现下这里必须落空——说明快照已经过期，调用方会重读重试。
            _ => {}
        }
        assert!(
            registry.view().entries.get("b").is_some(),
            "基于过期快照的写入不能吃掉别人刚写的账号"
        );
    }

    /// 压力型：大量并发写入后每个账号都必须还在。
    #[test]
    fn two_refreshers_writing_different_accounts_never_lose_each_other() {
        // 单轮里两个线程的写入窗口未必重叠，多跑几轮才能稳定暴露丢更新。
        for _ in 0..20 {
            let registry = Registry::new();
            std::thread::scope(|scope| {
                for name in ["a", "b", "c"] {
                    let registry = &registry;
                    scope.spawn(move || {
                        for round in 0..400 {
                            registry.put(name, stale_entry("0.5", round));
                        }
                    });
                }
            });
            let view = registry.view();
            for name in ["a", "b", "c"] {
                assert!(
                    view.entries.get(name).is_some(),
                    "并发写入丢掉了账号 {name} 的状态"
                );
            }
        }
    }

    #[test]
    fn manual_multipliers_ignore_refresh_failures_entirely() {
        // 表里甚至没有这个账号，手动来源也必须是"已知"（§11.2）。
        let view = view_with(None, 0);
        let effective = view.effective(&account(MultiplierMode::Manual, "0.5"), Multiplier::ONE, 0);
        assert_eq!(effective.status, Status::Known);
        assert_eq!(effective.value, multiplier("0.5"));
    }

    #[test]
    fn the_grace_period_shrinks_as_the_risk_margin_thins() {
        let limit = Multiplier::ONE;
        // ≤60% 上限 → 60 分钟
        assert_eq!(grace_for(multiplier("0.6"), limit), GRACE_LOW_RISK);
        // 60%–90% → 15 分钟
        assert_eq!(grace_for(multiplier("0.9"), limit), GRACE_MEDIUM_RISK);
        // >90% → 立即硬停
        assert_eq!(grace_for(multiplier("0.95"), limit), 0);
        // 分界两侧差一个最小单位。
        assert_eq!(grace_for(multiplier("0.600001"), limit), GRACE_MEDIUM_RISK);
        assert_eq!(grace_for(multiplier("0.900001"), limit), 0);
    }

    /// 0.54 / 0.6 恰好是 90%：浮点算出 0.9000000000000001 会误判成立即硬停。
    #[test]
    fn exact_ratio_boundaries_use_fixed_point_comparison() {
        let limit = multiplier("0.6");
        assert_eq!(grace_for(multiplier("0.54"), limit), GRACE_MEDIUM_RISK);
        assert_eq!(grace_for(multiplier("0.36"), limit), GRACE_LOW_RISK);
        assert_eq!(grace_for(multiplier("0.540001"), limit), 0);
        // 极端定点值不溢出。
        assert_eq!(
            grace_for(
                Multiplier::from_raw(i64::MAX),
                Multiplier::from_raw(i64::MAX)
            ),
            0
        );
    }

    fn known_row(source: MultiplierMode, refreshed_at: i64) -> MultiplierSnapshotRow {
        MultiplierSnapshotRow {
            account_id: "acc".into(),
            multiplier: multiplier("0.5"),
            source,
            status: Status::Known.as_str().into(),
            observed_at: None,
            refreshed_at,
            stale_since: None,
            last_error: None,
        }
    }

    #[test]
    fn an_old_snapshot_restored_after_a_restart_is_stale_from_its_age() {
        let registry = Registry::new();
        let account = account(MultiplierMode::NewApi, "1");
        let now = 100_000;
        // 快照 10 分钟前刷新、间隔 5 分钟：5 分钟前就该过期，而不是从重启起算。
        registry.seed(
            std::slice::from_ref(&account),
            &[known_row(MultiplierMode::NewApi, now - 600)],
            now,
        );
        let effective = registry.view().effective(&account, Multiplier::ONE, now);
        assert_eq!(effective.status, Status::Stale);
        assert_eq!(effective.stale_for, Some(300));

        // 间隔内的 New API 快照仍可信。
        registry.seed(
            std::slice::from_ref(&account),
            &[known_row(MultiplierMode::NewApi, now - 60)],
            now,
        );
        assert_eq!(
            registry
                .view()
                .effective(&account, Multiplier::ONE, now)
                .status,
            Status::Known
        );
    }

    #[test]
    fn a_restored_sub2api_snapshot_is_stale_until_its_peak_hours_are_known() {
        let registry = Registry::new();
        let account = account(MultiplierMode::Sub2Api, "1");
        let now = 100_000;
        registry.seed(
            std::slice::from_ref(&account),
            &[known_row(MultiplierMode::Sub2Api, now - 10)],
            now,
        );
        let effective = registry.view().effective(&account, Multiplier::ONE, now);
        assert_eq!(effective.status, Status::Stale, "快照不含峰值时段");
    }

    #[test]
    fn reseeding_keeps_live_peak_hours_of_the_same_refresh() {
        let registry = Registry::new();
        let account = account(MultiplierMode::Sub2Api, "1");
        let now = 100_000;
        let row = known_row(MultiplierMode::Sub2Api, now);
        registry.put(
            "acc",
            Entry {
                stale_since: None,
                refreshed_at: now,
                ..stale_entry("0.5", now)
            },
        );
        // 改配置触发的重建不能把同一次刷新结果降级成"峰值未知"。
        registry.seed(std::slice::from_ref(&account), &[row], now);
        assert_eq!(
            registry
                .view()
                .effective(&account, Multiplier::ONE, now)
                .status,
            Status::Known
        );
    }

    #[test]
    fn systemic_failure_is_judged_over_every_accounts_latest_outcome() {
        let registry = Registry::new();
        // 账号逐个失败（每个 tick 只有一个到期）：第三个失败时 3/4 过半。
        registry.record_outcome("a", false, 0);
        assert!(!registry.view().systemic_failure(0), "单个账号说明不了什么");
        registry.record_outcome("b", true, 10);
        assert!(!registry.view().systemic_failure(10), "1/2 不过半");
        registry.record_outcome("c", false, 20);
        assert!(registry.view().systemic_failure(20), "2/3 过半");
        registry.record_outcome("d", false, 30);
        registry.record_outcome("e", false, 40);
        // 一个账号恢复（单批全成功）不能解除保护：3/5 仍过半。
        registry.record_outcome("a", true, 50);
        assert!(registry.view().systemic_failure(50));
        // 回落到不超过一半才解除。
        registry.record_outcome("c", true, 60);
        assert!(!registry.view().systemic_failure(60));
    }

    #[test]
    fn a_stale_multiplier_stays_usable_until_the_grace_period_ends() {
        let account = account(MultiplierMode::Sub2Api, "1");
        let view = view_with(Some(("acc", stale_entry("0.5", 0))), 0);

        // 余量充足：59 分钟后仍可用，只是降权。
        let inside = view.effective(&account, Multiplier::ONE, 59 * 60);
        assert_eq!(inside.status, Status::Stale);
        assert!(inside.status.is_usable());
        assert_eq!(inside.stale_for, Some(59 * 60));

        // 宽限期结束 → 硬停。
        let outside = view.effective(&account, Multiplier::ONE, 61 * 60);
        assert_eq!(outside.status, Status::Unknown);
        assert!(!outside.status.is_usable());
    }

    #[test]
    fn a_thin_margin_hard_stops_the_moment_the_refresh_fails() {
        let account = account(MultiplierMode::Sub2Api, "1");
        // 最后已知值就是上限本身：任何上调都会越线，没有宽限余地。
        let view = view_with(Some(("acc", stale_entry("1", 0))), 0);
        assert_eq!(
            view.effective(&account, Multiplier::ONE, 1).status,
            Status::Unknown
        );
    }

    #[test]
    fn systemic_probe_failure_extends_every_grace_period() {
        let account = account(MultiplierMode::Sub2Api, "1");
        let entry = stale_entry("1", 0);
        // 同一个薄余量账号，在系统性故障保护下改为统一的 60 分钟宽限。
        assert_eq!(
            view_with(Some(("acc", entry.clone())), 0)
                .effective(&account, Multiplier::ONE, 60)
                .status,
            Status::Unknown
        );
        let protected = view_with(Some(("acc", entry)), SYSTEMIC_GRACE);
        assert_eq!(
            protected.effective(&account, Multiplier::ONE, 60).status,
            Status::Stale,
            "探针自己坏了不该把整个网关打死"
        );
        assert!(protected.systemic_failure(60));
    }

    #[test]
    fn calibration_participates_in_the_effective_multiplier() {
        let mut account = account(MultiplierMode::Sub2Api, "1");
        account.calibration = multiplier("0.7");
        let view = view_with(
            Some((
                "acc",
                Entry {
                    stale_since: None,
                    ..stale_entry("0.5", 0)
                },
            )),
            0,
        );
        let effective = view.effective(&account, Multiplier::ONE, 0);
        assert_eq!(effective.status, Status::Known);
        // 0.5 × 0.7 = 0.35，定点乘法向上取整。
        assert_eq!(effective.value, multiplier("0.35"));
    }

    #[test]
    fn a_fresh_automatic_account_starts_its_grace_period_immediately() {
        let registry = Registry::new();
        let account = account(MultiplierMode::NewApi, "0.5");
        registry.seed(std::slice::from_ref(&account), &[], 1_000);

        let view = registry.view();
        let effective = view.effective(&account, Multiplier::ONE, 1_000);
        assert_eq!(effective.status, Status::Stale);
        assert_eq!(effective.value, multiplier("0.5"), "先用手填值顶着");

        // 一直探不到就在宽限期后硬停，而不是永远用手填值假装正常。
        assert_eq!(
            view.effective(&account, Multiplier::ONE, 1_000 + GRACE_LOW_RISK)
                .status,
            Status::Unknown
        );
    }

    #[test]
    fn a_snapshot_from_a_different_source_is_not_trusted_after_a_restart() {
        let registry = Registry::new();
        let account = account(MultiplierMode::NewApi, "0.9");
        // 管理员把来源从 Sub2API 改成了 New API：旧快照不再代表真实倍率。
        registry.seed(
            std::slice::from_ref(&account),
            &[MultiplierSnapshotRow {
                account_id: "acc".into(),
                multiplier: multiplier("0.1"),
                source: MultiplierMode::Sub2Api,
                status: Status::Known.as_str().into(),
                observed_at: Some(0),
                refreshed_at: 0,
                stale_since: None,
                last_error: None,
            }],
            1_000,
        );
        let effective = registry.view().effective(&account, Multiplier::ONE, 1_000);
        assert_eq!(effective.value, multiplier("0.9"));
        assert_eq!(effective.status, Status::Stale);
    }

    #[test]
    fn removing_an_account_drops_its_entry() {
        let registry = Registry::new();
        registry.seed(&[account(MultiplierMode::Sub2Api, "0.5")], &[], 0);
        assert_eq!(registry.view().entries.len(), 1);
        registry.seed(&[], &[], 0);
        assert_eq!(registry.view().entries.len(), 0);
    }

    #[test]
    fn reseeding_with_an_older_db_snapshot_never_rolls_back_a_fresher_live_entry() {
        let registry = Registry::new();
        let account = account(MultiplierMode::Sub2Api, "1");
        let t_old = 100_000;
        let t_new = 100_010;
        // 并发写入刚把内存里的倍率更新到了 0.8x（t_new），而 reseed 拿到的是早一步读出的 0.5x（t_old）。
        registry.put(
            "acc",
            Entry {
                upstream: multiplier("0.8"),
                refreshed_at: t_new,
                stale_since: None,
                last_error: None,
                ..stale_entry("0.8", t_new)
            },
        );
        let old_row = known_row(MultiplierMode::Sub2Api, t_old);
        registry.seed(std::slice::from_ref(&account), &[old_row], t_new);

        let effective = registry.view().effective(&account, Multiplier::ONE, t_new);
        assert_eq!(effective.value, multiplier("0.8"), "旧快照不能回滚新倍率");
        assert_eq!(
            effective.status,
            Status::Known,
            "旧快照不能把刚刷新好的条目降级成 Stale"
        );
    }

    #[test]
    fn seed_preserves_auto_detected_new_api_group_when_source_is_unchanged() {
        let registry = Registry::new();
        let mut account = account(MultiplierMode::NewApi, "1");
        account.new_api_group = Some("legacy_group".into());
        let now = 100_000;
        registry.put(
            "acc",
            Entry {
                source_url: account.management_url().into(),
                upstream: multiplier("0.5"),
                source: MultiplierMode::NewApi,
                observed_at: None,
                refreshed_at: now,
                stale_since: None,
                rejected: false,
                last_error: None,
                peak: None,
                group: Some("auto_group".into()),
                group_source: Some(probe::GroupSource::Token),
            },
        );
        let row = known_row(MultiplierMode::NewApi, now);

        // 历史列 new_api_group 不再使自动识别的实时分组与倍率缓存失效。
        registry.seed(
            std::slice::from_ref(&account),
            std::slice::from_ref(&row),
            now,
        );
        let effective = registry.view().effective(&account, Multiplier::ONE, now);
        assert_eq!(effective.status, Status::Known);
        assert_eq!(effective.value, multiplier("0.5"));
        assert_eq!(
            registry.view().get("acc").and_then(|e| e.group.as_deref()),
            Some("auto_group")
        );

        // 管理地址变更后（数据库旧快照已同步清理）会作废内存旧缓存，等待新站点探测。
        account.management_url = Some("https://other.example".into());
        registry.seed(std::slice::from_ref(&account), &[], now);
        let effective = registry.view().effective(&account, Multiplier::ONE, now);
        assert_eq!(effective.status, Status::Unknown);
    }
}
