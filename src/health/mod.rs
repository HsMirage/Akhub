//! 熔断、冷却、半开、并发与限流（§12、§17.1）。
//!
//! 这里的状态是**动态安全状态**：它不跟随配置版本，每次真正发请求前都要重新
//! 读取（§21）。所有计数用原子值或极短临界区的互斥量，不存在全局大锁（§19.4）。
//!
//! 时间统一使用 [`tokio::time::Instant`]，测试因此可以用 `tokio::time::pause`
//! 精确推进冷却与限流窗口，而不必真的睡上几分钟。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::domain::Limits;
use crate::upstream::{Endpoint, endpoints::MAX_ENDPOINTS_PER_TARGET};

/// RPM / TPM 的统计窗口长度。
const RATE_WINDOW: Duration = Duration::from_secs(60);
/// 熔断判定的观察窗口：§12.3 的"60 秒内连续或高比例"。
const FAULT_WINDOW: Duration = Duration::from_secs(60);
/// 连续瞬时故障到这个数就直接冷却，不必等比例条件成立。
const CONSECUTIVE_TRIP: u32 = 5;
/// 连续结构性目标故障（如模型 404/405、模型级 403、渠道无此模型 400）到这个数立即熔断。
const STRUCTURAL_TRIP: u32 = 2;
/// 连续超时故障到这个数触发冷却，避免挂起上游持续拖死用户首跳。
const TIMEOUT_TRIP: u32 = 3;
/// 比例条件生效所需的最小样本，避免 1/1 失败就熔断。
const RATIO_MIN_SAMPLES: f64 = 10.0;
/// 窗口内失败比例达到这个值即冷却。
const RATIO_TRIP: f64 = 0.5;
/// 瞬时故障冷却基础时长，按级别指数增长。
const COOLDOWN_BASE: Duration = Duration::from_secs(5);
/// 瞬时故障冷却上限。再长就该由管理员处理，而不是让目标无限期消失。
pub(crate) const COOLDOWN_CAP: Duration = Duration::from_secs(300);
/// 全员深度冷却时，单飞紧急探活的最小间隔（避免惊群，同时让上游恢复后 20 秒内自愈）。
pub const ALL_COOLING_PROBE_INTERVAL: Duration = Duration::from_secs(20);
/// 只有最早到期冷却仍超过该阈值（无法靠排队短等）时，才启用整池单飞紧急探活。
pub const ALL_COOLING_PROBE_MIN_REMAINING: Duration = Duration::from_secs(30);
/// 结构性故障冷却基础时长与上限：60s → 180s → 540s → 1620s → 3600s（1 小时）。
/// 仍保留单飞半开自愈，避免永久坏目标每 5 分钟持续消耗用户首跳。
const STRUCTURAL_COOLDOWN_BASE: Duration = Duration::from_secs(60);
const STRUCTURAL_COOLDOWN_CAP: Duration = Duration::from_secs(3600);
/// 额度耗尽冷却上限：30 分钟（仍保留单飞半开自愈）。
const QUOTA_COOLDOWN_CAP: Duration = Duration::from_secs(1800);
/// 「上游说凭据不对」要连续确认几次才真正硬停这把 Key（§12.3）。
///
/// 上游对 403 的用法很杂：分组被停用、权限不足、WAF 拦截与凭据无效都回 403，
/// 只看状态码分不出来。**任何**失效判定都必须能被一次真实成功推翻，否则就会
/// 自锁——这把 Key 已经被排除在抽签之外，那个"成功"永远不会到来。计数让偶发
/// 的一次误判只触发本次换 Key，账号不会被永久钉死。
const KEY_INVALID_CONFIRMATIONS: u32 = 2;
/// 硬停的自证窗口：过了这么久允许放行一次真实请求证明自己（§12.3 的半开）。
///
/// §12.3 写的是"修改凭据或手动测试成功后恢复"，两条都是**人工**动作；而上游
/// 把分组恢复、把 WAF 规则撤掉这类事没有任何人会去点一下。没有这条自动恢复
/// 路径，面板会一直显示一个已经不存在的故障（"Key 失效，但 Key 是好的"）。
const KEY_INVALID_PROBE_AFTER: Duration = Duration::from_secs(600);
/// 未配置最大并发时使用的"事实上不限"额度。
///
/// 用一个很大的常数而不是 `Option<Semaphore>`：上限可以被管理员随时改成有限
/// 值，统一走同一条准入路径才不会出现两套语义。
const UNLIMITED: u32 = 1 << 20;

/// 账号、Key 与目标三级的预算，必须同时满足。
///
/// 三级是**逐级收紧**的关系：账号限额是所有 Key 共享的总闸门，Key 覆盖在它
/// 之内再收紧，目标覆盖再收紧一次（§4.2.1、§17.1）。
#[derive(Debug, Clone, Copy, Default)]
pub struct AdmissionLimits {
    pub account: Limits,
    /// Key 级覆盖。单 Key 账号与老库迁移后都是默认值（无覆盖）。
    pub key: Limits,
    pub target: Limits,
}

impl From<Limits> for AdmissionLimits {
    /// 单个 [\`Limits\`] 会被当作**有效预算**：账号与 Key 两级都不再单独收紧，
    /// 目标级承担全部限制。
    ///
    /// 这条语义必须保住：探针、后台测试与单 Key 路径都只提供一个 Limits，把它们
    /// 折叠进 Key 级会让账号总额度悄悄失效（§4.2.1、§17.1）。
    fn from(effective: Limits) -> Self {
        Self {
            account: Limits::default(),
            key: Limits::default(),
            target: effective,
        }
    }
}

/// 这次准入是谁发起的：账号、账号内的哪把 Key、以及目标。
///
/// Key 用 `Option` 表达"这次调用不绑定具体凭据"（探针、后台测试等），
/// 那时 Key 级状态完全不参与——这正是单 Key 账号行为的零成本兼容路径。
#[derive(Debug, Clone, Copy, Default)]
pub struct Caller<'a> {
    pub account_id: &'a str,
    /// 账号内的哪把 Key，填**凭据摘要**（不是行 ID）。
    ///
    /// 摘要由 [\`crate::credential::credential_id\`] 与账号一起拼成动态状态表
    /// 的归类键。用摘要而不是行 ID：换标签、重新粘贴同一把 Key 都不该丢掉
    /// 熔断与额度状态（§4.2.1）。
    pub key_id: Option<&'a str>,
    pub target_id: &'a str,
}

/// 一次排队要等的并发名额。
///
/// **只有配置了上限的那一级才有信号量**（`None` = 不限）：不限的级别不该成为
/// 排队的原因，也不该跟别的级别互相挤占。三级各有自己的额度，所以"某把 Key
/// 的并发满了"不会连累另一把 Key（§4.2.1）。
#[derive(Debug, Clone)]
pub struct Capacity {
    pub account: Option<Arc<Semaphore>>,
    pub key: Option<Arc<Semaphore>>,
    pub target: Option<Arc<Semaphore>>,
}

#[derive(Debug)]
pub struct CapacityPermit {
    _account: Option<OwnedSemaphorePermit>,
    _key: Option<OwnedSemaphorePermit>,
    _target: Option<OwnedSemaphorePermit>,
}

impl Capacity {
    /// 这一级是否完全不限（没有信号量）。
    pub fn is_unbounded(&self) -> bool {
        self.account.is_none() && self.key.is_none() && self.target.is_none()
    }

    fn try_acquire(self) -> Result<CapacityPermit, Unavailable> {
        // 顺序无关正确性：任何一步失败时，已拿到的名额随局部变量析构归还。
        let target = match &self.target {
            Some(target) => Some(
                Arc::clone(target)
                    .try_acquire_owned()
                    .map_err(|_| Unavailable::ConcurrencyFull)?,
            ),
            None => None,
        };
        let key = match &self.key {
            Some(key) => Some(
                Arc::clone(key)
                    .try_acquire_owned()
                    .map_err(|_| Unavailable::ConcurrencyFull)?,
            ),
            None => None,
        };
        let account = match &self.account {
            Some(account) => Some(
                Arc::clone(account)
                    .try_acquire_owned()
                    .map_err(|_| Unavailable::ConcurrencyFull)?,
            ),
            None => None,
        };
        Ok(CapacityPermit {
            _account: account,
            _key: key,
            _target: target,
        })
    }

    pub async fn acquire(self) -> Option<CapacityPermit> {
        // 不在等待繁忙目标时占住账号名额，其他模型仍可使用空闲账号容量。
        let target = match &self.target {
            Some(target) => Some(Arc::clone(target).acquire_owned().await.ok()?),
            None => None,
        };
        let key = match &self.key {
            Some(key) => Some(Arc::clone(key).acquire_owned().await.ok()?),
            None => None,
        };
        let account = match &self.account {
            Some(account) => Some(Arc::clone(account).acquire_owned().await.ok()?),
            None => None,
        };
        Some(CapacityPermit {
            _account: account,
            _key: key,
            _target: target,
        })
    }
}

/// 目标当前不可用的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unavailable {
    /// 上游明确证明凭据失效（401，或正文点名凭据的 403）。
    ///
    /// 范围是**那把 Key**而不是整个账号：账号里其他 Key 照常服务（§4.2.1）。
    /// 也不是"换凭据前一直硬停"：连续两次确认才生效，且约 10 分钟后会自动
    /// 放行一次自证——没有这条出口，被排除出抽签的 Key 永远等不到那个成功。
    KeyInvalid,
    /// 这个账号一把可用的 Key 都没有（从未配置或全部被删）。
    ///
    /// 与 `KeyInvalid` 分开：前者是"上游拒绝了这把凭据"，这里是"管理员还
    /// 没填凭据"，后台的提示文案与处置动作完全不同。
    NoKey,
    /// 额度耗尽，等待恢复时间或半开试运行。
    QuotaExhausted,
    /// 正在冷却，且当前没有空出的半开名额。
    Cooling,
    /// 并发已满。这是"忙"，不是"坏"——可以排队（§13.6）。
    ConcurrencyFull,
    /// RPM 或 TPM 已达上限。同样是"忙"。
    RateLimited,
    /// 单条请求的 Token 估算就超过了 TPM 上限：窗口再怎么释放也装不下它，
    /// 排队只会干等到超时，所以不可排队、直接换下一个候选（§17.2）。
    ExceedsTokenLimit,
}

impl Unavailable {
    /// 只有临时容量不足才允许排队；鉴权失败与额度耗尽绝不排队（§13.6）。
    pub fn is_queueable(self) -> bool {
        matches!(self, Self::ConcurrencyFull | Self::RateLimited)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::KeyInvalid => "key_invalid",
            Self::NoKey => "no_key",
            Self::QuotaExhausted => "quota_exhausted",
            Self::Cooling => "cooldown",
            Self::ConcurrencyFull => "concurrency_full",
            Self::RateLimited => "rate_limited",
            Self::ExceedsTokenLimit => "exceeds_token_limit",
        }
    }
}

/// 一次尝试的结果，决定动态状态如何变化（§12.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Success,
    /// 上游明确证明这把凭据失效（§12.3）。连续两次确认才真正硬停。
    KeyInvalid,
    /// 明确的额度不足或账号封禁，可带恢复时间。
    QuotaExhausted {
        retry_after: Option<Duration>,
    },
    /// 429：优先影响"账号 + 模型"，尊重 `Retry-After`。
    RateLimited {
        retry_after: Option<Duration>,
    },
    /// 连接错误、5xx 或损坏响应。孤立出现只触发本次切换。
    Fault,
    /// 非流式推理明确报告模型服务临时故障。普通计分同 Fault，只在反复冷却时限制相同兜底。
    ModelOutage,
    /// 单凭据推理目标明确给出的 503 重试时间，不连带同账号的其他模型。
    ServiceUnavailable {
        retry_after: Duration,
    },
    /// 结构性目标故障：模型不存在（404/405）、模型级权限拒绝（403）或渠道无此模型（400）。
    /// 只作用于当前目标（账号 + 模型），2 次连续失败即触发长退避（60s..3600s），
    /// 彻底阻断"永久缺模型目标反复吃流量并重试"的风暴。
    StructuralFault,
    /// 上游响应超时（首字/头超时或流空闲超时）。连续 3 次触发短退避，
    /// 避免假死上游不断耗尽调用方预算。
    Timeout,
    /// 下游请求本身的问题，与目标健康无关，不进任何统计。
    Neutral,
}

/// 熔断器的最近故障诊断摘要，供管理台直接展示根因而无需去请求页翻查。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CircuitDiagnostics {
    pub last_error_code: Option<String>,
    pub last_upstream_status: Option<u16>,
    pub last_error_at: Option<i64>,
    pub consecutive_failures: u32,
    pub cooldown_level: u32,
}

/// 目标对外展示的运行状态（§12.2 中的动态部分）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetStatus {
    Active,
    Cooldown,
    HalfOpen,
    QuotaExhausted,
    KeyInvalid,
    NoKey,
}

impl TargetStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Cooldown => "cooldown",
            Self::HalfOpen => "half_open",
            Self::QuotaExhausted => "quota_exhausted",
            Self::KeyInvalid => "key_invalid",
            Self::NoKey => "no_key",
        }
    }
}

/// 动态状态表的内存上限（§19.4）。
///
/// 正常路径由 \`retain\` 按"当前配置里还存在的账号/目标"清理；这是兜底。
const MAX_TRACKED: usize = 5_000;

/// 逻辑模型级整池紧急探活节流状态：保证同一逻辑模型在 20 秒窗口内至多发出 1 次紧急探活。
#[derive(Default)]
struct EmergencyPoolState {
    inflight: bool,
    last_at: Option<Instant>,
}

/// 所有账号与目标的动态状态。
#[derive(Default)]
pub struct Registry {
    accounts: RwLock<HashMap<String, Arc<AccountState>>>,
    /// Key 级状态，键是 [`crate::credential::credential_id`]（账号 + 凭据摘要）。
    ///
    /// 与账号、目标并列而不是嵌进账号：热路径只经过读锁拿一个 `Arc`，
    /// 不必先拿账号条目再进它的内部锁（§19.4）。
    keys: RwLock<HashMap<String, Arc<KeyState>>>,
    targets: RwLock<HashMap<String, Arc<TargetState>>>,
    /// 按逻辑模型 ID 跟踪整池紧急探活占用与最近探活时刻。
    emergency_pools: RwLock<HashMap<String, Arc<Mutex<EmergencyPoolState>>>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// 取出（必要时创建）账号状态。
    pub fn account(&self, account_id: &str) -> Arc<AccountState> {
        get_or_insert(&self.accounts, account_id, AccountState::new)
    }

    /// 取出（必要时创建）Key 状态。
    pub fn key(&self, credential_id: &str) -> Arc<KeyState> {
        get_or_insert(&self.keys, credential_id, KeyState::new)
    }

    /// 取出（必要时创建）目标状态。
    pub fn target(&self, target_id: &str) -> Arc<TargetState> {
        get_or_insert(&self.targets, target_id, TargetState::new)
    }

    fn emergency_pool(&self, pool_id: &str) -> Arc<Mutex<EmergencyPoolState>> {
        get_or_insert(&self.emergency_pools, pool_id, || {
            Mutex::new(EmergencyPoolState::default())
        })
    }

    /// 检查该逻辑模型池此刻是否允许发起一次整池单飞紧急探活（无在途探活且距上次探活已满 20 秒）。
    pub fn can_emergency_probe_pool(&self, pool_id: &str, now: Instant) -> bool {
        let Ok(guard) = self.emergency_pools.read() else {
            return true;
        };
        let Some(pool) = guard.get(pool_id) else {
            return true;
        };
        let state = crate::sync::lock(pool);
        !state.inflight
            && state
                .last_at
                .is_none_or(|t| now.saturating_duration_since(t) >= ALL_COOLING_PROBE_INTERVAL)
    }

    /// 删除模型或更换分组后释放不再使用的探活状态。
    pub(crate) fn retain_probe_pools(&self, live: &HashSet<&str>) {
        crate::sync::write(&self.emergency_pools).retain(|id, _| live.contains(id.as_str()));
    }

    /// 丢弃已经不在配置里的账号、Key 与目标状态，避免内存随改配置无限增长。
    ///
    /// Key 的存活集合来自凭据快照而不是配置快照：摘要变了（换了真正的凭据）
    /// 或 Key 被删掉时，旧状态必须一起消失——**换掉一把坏 Key 就该重新开始**。
    pub fn retain(&self, live_accounts: &[String], live_targets: &[String]) {
        self.retain_with_keys(live_accounts, live_targets, None);
    }

    /// 带 Key 集合的状态清理。
    ///
    /// `live_key_ids` 为 `None` 时**不动** Key 状态：调用方手里没有凭据快照
    /// （例如只重载了配置），此时清空会把所有 Key 的熔断记错。传空的 `Some`
    /// 才表示"确实一把 Key 都没有了"。
    pub fn retain_with_keys(
        &self,
        live_accounts: &[String],
        live_targets: &[String],
        live_key_ids: Option<&[String]>,
    ) {
        let live_accounts: HashSet<&str> = live_accounts.iter().map(String::as_str).collect();
        let live_targets: HashSet<&str> = live_targets.iter().map(String::as_str).collect();
        if let Ok(mut accounts) = self.accounts.write() {
            accounts.retain(|id, _| live_accounts.contains(id.as_str()));
        }
        if let Ok(mut targets) = self.targets.write() {
            targets.retain(|id, _| live_targets.contains(id.as_str()));
        }
        if let Some(live) = live_key_ids
            && let Ok(mut keys) = self.keys.write()
        {
            let live_keys: HashSet<&str> = live.iter().map(String::as_str).collect();
            keys.retain(|id, _| live_keys.contains(id.as_str()));
        }
    }

    /// 清除单个目标的熔断/冷却与诊断计数，供管理台一键放行恢复中的目标。
    pub fn clear_target_faults(&self, target_id: &str) {
        let target = self.target(target_id);
        if let Ok(mut circuit) = target.circuit.lock() {
            circuit.reset();
        }
    }

    /// 管理员改过凭据或手动测试成功后解除硬停（§12.3）。
    ///
    /// 作用于账号的**每一把 Key**：权限改在账号页上，管理员期待的是"这个账号
    /// 现在可以再试一次"，而不是"只有第一把 Key 被放行"。
    pub fn clear_account_faults(&self, account_id: &str) {
        let prefix = format!("{account_id}:");
        let affected: Vec<Arc<KeyState>> = match self.keys.read() {
            Ok(guard) => guard
                .iter()
                .filter(|(id, _)| id.starts_with(&prefix))
                .map(|(_, state)| Arc::clone(state))
                .collect(),
            Err(_) => Vec::new(),
        };
        for state in affected {
            state.reset();
        }
        // 账号级额度熔断同样要清：New API 的站点级额度是按账号计的。
        let account = self.account(account_id);
        if let Ok(mut quota) = account.quota.lock() {
            quota.reset();
        }
    }

    /// 只清掉**某一把 Key** 的失效硬停与额度熔断（§12.3）。
    ///
    /// 与 [`Self::clear_account_faults`] 的区别是作用域：某把 Key 被上游误判、
    /// 或上游改完配置又改回来时，管理员应当能只放行这一把，而不必把同账号其他
    /// Key 的熔断状态一起抹掉（§4.2.1 的"逐把独立"）。
    pub fn clear_key_faults(&self, account_id: &str, credential_digest: &str) {
        let id = crate::credential::credential_id(account_id, credential_digest);
        self.key(&id).reset();
    }

    /// 当前跟踪的 Key 级状态条数，供诊断与测试观察清理是否生效。
    pub fn tracked_keys(&self) -> usize {
        self.keys.read().map(|guard| guard.len()).unwrap_or(0)
    }

    /// 清空全部账号、Key 与目标状态。备份恢复后调用：账号与目标可能整个换了
    /// 一批，旧的熔断与额度计数不再成立（§23.5）。
    pub fn clear_all(&self) {
        if let Ok(mut accounts) = self.accounts.write() {
            accounts.clear();
        }
        if let Ok(mut keys) = self.keys.write() {
            keys.clear();
        }
        if let Ok(mut targets) = self.targets.write() {
            targets.clear();
        }
        if let Ok(mut pools) = self.emergency_pools.write() {
            pools.clear();
        }
    }
}

fn get_or_insert<T>(
    map: &RwLock<HashMap<String, Arc<T>>>,
    key: &str,
    make: impl FnOnce() -> T,
) -> Arc<T> {
    // 绝大多数请求走读锁这一条路；写锁只在目标第一次出现时短暂持有。
    if let Ok(guard) = map.read()
        && let Some(found) = guard.get(key)
    {
        return Arc::clone(found);
    }
    let mut guard = crate::sync::write(map);
    if guard.len() >= MAX_TRACKED && !guard.contains_key(key) {
        // 兜底淘汰：这些条目本该由 retain 清掉。丢掉一个已有目标的熔断状态
        // 意味着它下次会被当成"健康"重新试一次——比无界增长可接受，但要留痕。
        if let Some(victim) = guard.keys().next().cloned() {
            guard.remove(&victim);
            tracing::warn!(
                limit = MAX_TRACKED,
                evicted = %victim,
                "动态状态表达到上限，已淘汰一个条目（retain 可能漏了）"
            );
        }
    }
    Arc::clone(
        guard
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(make())),
    )
}

/// 账号级状态：只有**所有 Key 共享**的那部分（§4.2.1 的不变量 C）。
///
/// 账号总并发 / RPM / TPM 与站点级额度属于这里；凭据级的失效与额度在
/// [`KeyState`] 里。单 Key 账号的表现与改造前完全一致——那时账号与 Key
/// 的作用域恰好重合。
pub struct AccountState {
    quota: Mutex<Circuit>,
    budget: Budget,
}

impl AccountState {
    fn new() -> Self {
        Self {
            quota: Mutex::new(Circuit::default()),
            budget: Budget::new(),
        }
    }

    /// 当前空闲的账号级并发名额，供后台与诊断使用。
    pub fn available(&self) -> usize {
        self.budget.available()
    }

    /// 账号级当前在途请求数（跨模型聚合），供实时并发负载感知与后台展示使用。
    pub fn inflight(&self) -> u32 {
        self.budget.inflight.load(Ordering::Relaxed)
    }

    /// 管理员给这个账号配的并发上限（`None` 表示不限）。
    pub fn configured(&self) -> Option<u32> {
        self.budget.configured()
    }

    /// 把账号级并发名额校准到配置值（§17.1）。
    ///
    /// 热路径上的准入会自己校准；选 Key 与排队路径需要**提前**看到真实名额，
    /// 否则"账号已经满载"会被误判成"有空位"。
    pub fn reconcile_capacity(&self, configured: Option<u32>) {
        self.budget.reconcile_capacity(configured);
    }

    /// 按管理员当前配置校准并发上限，`None` 即不限（§17.1）。
    pub fn apply_configured_concurrency(&self, configured: Option<u32>) {
        self.budget.apply_configured(configured);
    }

    /// 账号级并发额度（`None` 表示不限），供后台与诊断使用。
    pub fn concurrency_limit(&self) -> Option<u32> {
        (self.budget.capacity() != UNLIMITED).then(|| self.budget.capacity())
    }

    /// 账号级额度是否处于耗尽等待中（§12.3）。供后台的账号健康摘要使用。
    pub fn quota_exhausted(&self) -> bool {
        crate::sync::lock(&self.quota).is_cooling(Instant::now())
    }

    /// 不改变半开状态的资格检查。真正占用半开试运行名额由 `try_enter` 完成。
    fn check(&self, now: Instant) -> Result<(), Unavailable> {
        match crate::sync::lock(&self.quota).phase(now) {
            Phase::Cooling | Phase::HalfOpenTaken => Err(Unavailable::QuotaExhausted),
            Phase::Closed | Phase::HalfOpenAvailable => Ok(()),
        }
    }

    /// 真正准入时占用账号级半开试运行名额，并在同一持锁区返回当时对应的 generation。
    fn try_enter(&self, now: Instant) -> Result<(bool, u64), Unavailable> {
        let mut quota = crate::sync::lock(&self.quota);
        let generation = quota.generation;
        quota
            .try_enter(now)
            .map(|half_open| (half_open, generation))
            .map_err(|_| Unavailable::QuotaExhausted)
    }

    /// 全员异常兜底准入账号级状态：能拿半开就拿，拿不到则标记绕过，在同一持锁区返回 generation。
    fn try_enter_fallback(&self, now: Instant) -> (bool, bool, u64) {
        let mut quota = crate::sync::lock(&self.quota);
        let generation = quota.generation;
        match quota.try_enter(now) {
            Ok(half_open) => (half_open, false, generation),
            Err(()) => (false, true, generation),
        }
    }
}

/// Key 级状态：凭据失效、凭据额度与 Key 级限额（§4.2.1）。
///
/// **401/403 与额度耗尽落在这里而不是账号上**：一把 Key 被上游封了不该让
/// 同账号的其他九把一起停摆——那会把 Key 池的全部价值抵消掉。
pub struct KeyState {
    /// 「上游说凭据不对」的连续确认次数；一次真实成功即清零（§12.3）。
    invalid_confirmations: AtomicU32,
    /// 硬停的开始时刻。存时刻而不只存一个 bool：自证窗口要按它计算，窗口到期
    /// 后放行一次真实请求，让它证明自己到底还行不行。
    invalid_since: Mutex<Option<Instant>>,
    /// 自证窗口到期后的单飞锁：同时只放行 1 个真实请求试探，防止所有并发请求
    /// 在 600 秒到期瞬间一拥而上打爆已失效的 Key（惊群保护）。
    invalid_probe_taken: AtomicBool,
    quota: Mutex<Circuit>,
    budget: Budget,
}

impl KeyState {
    fn new() -> Self {
        Self {
            invalid_confirmations: AtomicU32::new(0),
            invalid_since: Mutex::new(None),
            invalid_probe_taken: AtomicBool::new(false),
            quota: Mutex::new(Circuit::default()),
            budget: Budget::new(),
        }
    }

    /// 这把 Key 是否已被上游判定为失效（§12.3）。
    ///
    /// 自证窗口到期后**不再算失效**（除非已有另一个请求正在做单飞自证）：
    /// 放行一次真实请求去证明它。证明不了会在确认计数上重新硬停，证明得了就自动恢复。
    pub fn key_invalid(&self) -> bool {
        self.invalid_at().is_some() || self.invalid_probe_taken.load(Ordering::Acquire)
    }

    /// 硬停开始时刻；`None` 表示当前没有硬停（或窗口已到，等待一次试运行）。
    fn invalid_at(&self) -> Option<Instant> {
        let since = (*crate::sync::lock(&self.invalid_since))?;
        (Instant::now().saturating_duration_since(since) < KEY_INVALID_PROBE_AFTER).then_some(since)
    }

    /// 是否**曾经**被判定失效且还没被一次成功推翻（不受自证窗口影响）。
    ///
    /// 面板据此说明"这个标记是怎么来的"：窗口到期不等于问题消失，只是允许它
    /// 再试一次。
    pub fn auth_proves_invalid(&self) -> bool {
        crate::sync::lock(&self.invalid_since).is_some()
    }

    /// Key 级额度/故障熔断的最近诊断信息。
    pub fn diagnostics(&self) -> CircuitDiagnostics {
        crate::sync::lock(&self.quota).diagnostics()
    }

    /// 管理员给这把 Key 配的并发上限（`None` 表示不限）。
    pub fn configured(&self) -> Option<u32> {
        self.budget.configured()
    }

    /// 这把 Key 的额度是否处于耗尽等待中（§12.3）。
    pub fn quota_exhausted(&self) -> bool {
        crate::sync::lock(&self.quota).is_cooling(Instant::now())
    }

    /// 当前在途请求数，供后台逐 Key 展示。
    pub fn inflight(&self) -> u32 {
        self.budget.inflight.load(Ordering::Relaxed)
    }

    /// 记一次「上游说凭据不对」（§12.3）。连续达到阈值才真正硬停。
    fn confirm_invalid(&self, now: Instant) {
        let confirmations = self
            .invalid_confirmations
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        if confirmations >= KEY_INVALID_CONFIRMATIONS {
            *crate::sync::lock(&self.invalid_since) = Some(now);
        }
        self.invalid_probe_taken.store(false, Ordering::Release);
    }

    /// 一次真实成功：清掉硬停与确认计数。这是 Key 从"坏"回到"好"的自动路径。
    fn note_success(&self) {
        self.invalid_confirmations.store(0, Ordering::Release);
        *crate::sync::lock(&self.invalid_since) = None;
        self.invalid_probe_taken.store(false, Ordering::Release);
    }

    /// 释放本请求占用的失效自证单飞名额。
    fn release_invalid_probe(&self, taken: bool) {
        if taken {
            self.invalid_probe_taken.store(false, Ordering::Release);
        }
    }

    /// 解除硬停并把额度熔断与半开占用一起复位。
    ///
    /// 管理员改过凭据、手动测试成功或显式清除标记后调用。半开标记必须一起清：
    /// 留在 `HalfOpenTaken` 上会让这把 Key 在冷却结束后仍然拒绝新请求。
    pub fn reset(&self) {
        self.note_success();
        if let Ok(mut quota) = self.quota.lock() {
            quota.reset();
        }
    }

    /// 逐 Key 的运行状态，供后台的 Key 徽标使用。
    pub fn status(&self) -> TargetStatus {
        if self.key_invalid() {
            return TargetStatus::KeyInvalid;
        }
        let now = Instant::now();
        let circuit = crate::sync::lock(&self.quota);
        match circuit.phase(now) {
            Phase::Closed => TargetStatus::Active,
            Phase::Cooling => TargetStatus::QuotaExhausted,
            Phase::HalfOpenAvailable | Phase::HalfOpenTaken => TargetStatus::HalfOpen,
        }
    }

    /// 冷却剩余秒数，供后台展示与 `Retry-After`。
    pub fn cooldown_remaining(&self, now: Instant) -> Option<Duration> {
        crate::sync::lock(&self.quota).cooldown_remaining(now)
    }

    /// 先让并发名额追上配置，再做资格检查。
    ///
    /// **选 Key 的时候必须走这一条**，不能只调 [`Self::check`]：容量是在
    /// 准入路径上校准的，而选 Key 发生在准入之前，不校准就会拿着"1<<20 个名额"
    /// 的信号量做判断，把配了上限的 Key 当成永远有空（§17.1）。
    pub fn reconcile_and_check(&self, budget: Limits, now: Instant) -> Result<(), Unavailable> {
        self.budget.apply_configured(budget.max_concurrency);
        self.check(budget, now)
    }

    /// 仅校准并检查并发与 RPM/TPM 预算，忽略 KeyInvalid 与 QuotaExhausted 熔断门限。
    ///
    /// 供分组全员异常兜底逐个试探时选 Key 使用：仍尊重限流与并发上限，但不因历史熔断直接放弃。
    pub fn reconcile_and_check_budget_only(
        &self,
        budget: Limits,
        now: Instant,
    ) -> Result<(), Unavailable> {
        self.budget.apply_configured(budget.max_concurrency);
        self.budget.check(budget, now)
    }

    /// 不消耗额度的健康熔断检查（不含并发/限流预算）。
    fn check_health(&self, now: Instant) -> Result<(), Unavailable> {
        if self.key_invalid() {
            return Err(Unavailable::KeyInvalid);
        }
        match crate::sync::lock(&self.quota).phase(now) {
            Phase::Cooling | Phase::HalfOpenTaken => return Err(Unavailable::QuotaExhausted),
            Phase::Closed | Phase::HalfOpenAvailable => {}
        }
        Ok(())
    }

    /// 不消耗额度的资格检查（§9.1）。
    ///
    /// 只看**这一把 Key** 的额度；账号总额度由 [`TargetState::check`] 在同一轮
    /// 检查里负责，调用方必须两级都过（§4.2.1）。
    pub fn check(&self, budget: Limits, now: Instant) -> Result<(), Unavailable> {
        self.check_health(now)?;
        self.budget.check(budget, now)
    }

    /// 真正准入时占用 Key 级半开试运行名额（同时返回 `(quota_half_open, invalid_probe_taken, key_generation)`）。
    fn try_enter(&self, now: Instant) -> Result<(bool, bool, u64), Unavailable> {
        let mut invalid_probe = false;
        let has_expired_invalid = {
            let since = *crate::sync::lock(&self.invalid_since);
            match since {
                Some(ts) if now.saturating_duration_since(ts) < KEY_INVALID_PROBE_AFTER => {
                    return Err(Unavailable::KeyInvalid);
                }
                Some(_) => true,
                None => false,
            }
        };
        if has_expired_invalid {
            if self
                .invalid_probe_taken
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err(Unavailable::KeyInvalid);
            }
            invalid_probe = true;
        }
        let mut quota = crate::sync::lock(&self.quota);
        let generation = quota.generation;
        match quota.try_enter(now) {
            Ok(quota_half_open) => Ok((quota_half_open, invalid_probe, generation)),
            Err(()) => {
                drop(quota);
                self.release_invalid_probe(invalid_probe);
                Err(Unavailable::QuotaExhausted)
            }
        }
    }

    /// 全员异常兜底准入：正常通道能进则按正常半开语义进；若被 KeyInvalid 或 QuotaExhausted 拦下，
    /// 则以绕过标记放行，不抢占他人的单飞/半开槽位。
    ///
    /// 返回 `(quota_half_open, invalid_probe_taken, bypassed_key_invalid, bypassed_key_quota, key_generation)`。
    fn try_enter_fallback(&self, now: Instant) -> (bool, bool, bool, bool, u64) {
        let mut invalid_probe = false;
        let mut bypassed_invalid = false;
        let since = *crate::sync::lock(&self.invalid_since);
        match since {
            Some(ts) if now.saturating_duration_since(ts) < KEY_INVALID_PROBE_AFTER => {
                bypassed_invalid = true;
            }
            Some(_) => {
                if self
                    .invalid_probe_taken
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    invalid_probe = true;
                } else {
                    bypassed_invalid = true;
                }
            }
            None => {}
        }
        let mut quota = crate::sync::lock(&self.quota);
        let generation = quota.generation;
        let (quota_half_open, bypassed_quota) = match quota.try_enter(now) {
            Ok(half_open) => (half_open, false),
            Err(()) => (false, true),
        };
        (
            quota_half_open,
            invalid_probe,
            bypassed_invalid,
            bypassed_quota,
            generation,
        )
    }
}

/// 仅对相同入口和可尝试的上游端点组合做短暂限频。另一种请求可能允许协议转换。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ProbeRoute {
    downstream: Endpoint,
    upstream: [Option<Endpoint>; MAX_ENDPOINTS_PER_TARGET],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProbeDelay {
    RejectedRoute,
    ModelOutage,
    ServiceUnavailable,
}

impl ProbeDelay {
    pub(crate) fn detail(self) -> &'static str {
        match self {
            Self::RejectedRoute => "上游路由反复返回 404/405，暂缓重复试探",
            Self::ModelOutage => "模型服务反复报告暂不可用，短暂等待后再试探",
            Self::ServiceUnavailable => "上游 503 已指定重试时间，暂缓重复试探",
        }
    }

    /// 只投影网关在过滤详情末尾单独记录的固定分类，不返回其它说明。
    pub(crate) fn from_details(details: &str) -> Option<Self> {
        let last = details.rsplit('；').next()?;
        [
            Self::RejectedRoute,
            Self::ModelOutage,
            Self::ServiceUnavailable,
        ]
        .into_iter()
        .find(|kind| kind.detail() == last)
    }
}

/// 目标级状态：熔断窗口、并发额度与限流窗口。
pub struct TargetState {
    circuit: Mutex<Circuit>,
    budget: Budget,
}

struct Budget {
    permits: Arc<Semaphore>,
    /// 串行化容量重校准，避免并发请求重复增减 Semaphore 名额。
    capacity_lock: Mutex<()>,
    /// `permits` 当前的额定容量，用于在管理员改上限后校准。
    capacity: AtomicU32,
    inflight: AtomicU32,
    rpm: Mutex<SlidingWindow>,
    tpm: Mutex<SlidingWindow>,
}

impl TargetState {
    fn new() -> Self {
        Self {
            circuit: Mutex::new(Circuit::default()),
            budget: Budget::new(),
        }
    }

    /// 当前在途请求数，供后台展示。
    pub fn inflight(&self) -> u32 {
        self.budget.inflight.load(Ordering::Relaxed)
    }

    /// 管理员给这个目标配的并发上限（`None` 表示不限）。
    pub fn configured(&self) -> Option<u32> {
        self.budget.configured()
    }

    /// 把这个目标的并发名额校准到配置值（§17.1）。
    ///
    /// 准入路径会自己校准；选 Key 与排队路径需要**提前**看到真实名额，否则
    /// "这个目标已经满载"会被误判成"有空位"。
    pub fn reconcile_capacity(&self, configured: Option<u32>) {
        self.budget.reconcile_capacity(configured);
    }

    /// 按管理员当前配置校准并发上限，`None` 即不限（§17.1）。
    pub fn apply_configured_concurrency(&self, configured: Option<u32>) {
        self.budget.apply_configured(configured);
    }

    /// 用于后台展示的运行状态。
    ///
    /// 严重程度按"最影响可用性的先说"排序：凭据失效 > 凭据额度 > 账号额度 >
    /// 目标熔断（§6.9 的既有口径，只是多了一层凭据）。
    pub fn status(&self, account: &AccountState, key: Option<&KeyState>) -> TargetStatus {
        if let Some(key) = key {
            if key.key_invalid() {
                return TargetStatus::KeyInvalid;
            }
            let now = Instant::now();
            if crate::sync::lock(&key.quota).is_cooling(now) {
                return TargetStatus::QuotaExhausted;
            }
        }
        let now = Instant::now();
        if crate::sync::lock(&account.quota).is_cooling(now) {
            return TargetStatus::QuotaExhausted;
        }
        let circuit = crate::sync::lock(&self.circuit);
        match circuit.phase(now) {
            Phase::Closed => TargetStatus::Active,
            Phase::Cooling => TargetStatus::Cooldown,
            Phase::HalfOpenAvailable | Phase::HalfOpenTaken => TargetStatus::HalfOpen,
        }
    }

    /// 冷却剩余秒数，供后台展示与 `Retry-After`。
    pub fn cooldown_remaining(&self, now: Instant) -> Option<Duration> {
        crate::sync::lock(&self.circuit).cooldown_remaining(now)
    }

    /// 当逻辑模型下全部目标均在深度瞬时冷却时，检查本目标此刻是否允许放行一次单飞探活。
    pub fn can_emergency_probe(&self, now: Instant) -> bool {
        crate::sync::lock(&self.circuit).can_emergency_probe(
            now,
            ALL_COOLING_PROBE_INTERVAL,
            ALL_COOLING_PROBE_MIN_REMAINING,
        )
    }

    /// 目标熔断器的最近故障诊断摘要，供管理台展示冷却原因与退避级别。
    pub fn diagnostics(&self) -> CircuitDiagnostics {
        crate::sync::lock(&self.circuit).diagnostics()
    }

    /// 粘性请求眼里这个目标是不是只是"忙"（429 冷却或半开被占），要等多久。
    pub fn sticky_busy_wait(&self, now: Instant) -> Option<Duration> {
        crate::sync::lock(&self.circuit).sticky_busy_wait(now)
    }

    /// 不消耗任何额度的资格检查，用于 §9.1 的硬性过滤。
    ///
    /// 顺序是"坏不坏"优先于"忙不忙"：一个既熔断又满载的目标必须报熔断，
    /// 否则调用方会把它当成"忙"去排队等一个永远不会好的目标。
    fn check(
        &self,
        account: &AccountState,
        key: Option<&KeyState>,
        limits: AdmissionLimits,
        now: Instant,
    ) -> Result<(), Unavailable> {
        // 先全部判"坏不坏"（账号 → Key → 目标），再全部判"忙不忙"（Key → 账号 → 目标），
        // 避免 Key 级并发已满掩盖目标级 Cooling 熔断。
        account.check(now)?;
        // `None` 表示这次调用不绑定具体凭据（探针、后台测试），跳过 Key 级判断。
        if let Some(key) = key {
            key.check_health(now)?;
        }
        match crate::sync::lock(&self.circuit).phase(now) {
            Phase::Cooling | Phase::HalfOpenTaken => return Err(Unavailable::Cooling),
            Phase::Closed | Phase::HalfOpenAvailable => {}
        }
        if let Some(key) = key {
            key.budget.check(limits.key, now)?;
        }
        account.budget.check(limits.account, now)?;
        self.budget.check(limits.target, now)
    }

    /// 仅检查三级并发/RPM/TPM 预算，跳过健康熔断状态（供全员异常兜底排队轮询使用）。
    fn check_budget_only(
        &self,
        account: &AccountState,
        key: Option<&KeyState>,
        limits: AdmissionLimits,
        now: Instant,
    ) -> Result<(), Unavailable> {
        account.budget.check(limits.account, now)?;
        if let Some(key) = key {
            key.budget.check(limits.key, now)?;
        }
        self.budget.check(limits.target, now)
    }
}

impl Budget {
    fn new() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(UNLIMITED as usize)),
            capacity_lock: Mutex::new(()),
            capacity: AtomicU32::new(UNLIMITED),
            inflight: AtomicU32::new(0),
            rpm: Mutex::new(SlidingWindow::new(RATE_WINDOW)),
            tpm: Mutex::new(SlidingWindow::new(RATE_WINDOW)),
        }
    }

    /// 当前空闲的并发名额。
    pub fn available(&self) -> usize {
        self.permits.available_permits()
    }

    /// 管理员配的并发上限（`None` 表示不限）。
    pub fn configured(&self) -> Option<u32> {
        let current = self.capacity.load(Ordering::Acquire);
        (current != UNLIMITED).then_some(current)
    }

    /// 立即取一个并发名额，供测试直接验证预算的收发。
    #[cfg(test)]
    fn try_acquire(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.permits).try_acquire_owned().ok()
    }

    fn check(&self, limits: Limits, now: Instant) -> Result<(), Unavailable> {
        if let Some(rpm) = limits.rpm
            && crate::sync::lock(&self.rpm).estimate(now) >= f64::from(rpm)
        {
            return Err(Unavailable::RateLimited);
        }
        if let Some(tpm) = limits.tpm
            && crate::sync::lock(&self.tpm).estimate(now) >= f64::from(tpm)
        {
            return Err(Unavailable::RateLimited);
        }
        if self.permits.available_permits() == 0 {
            return Err(Unavailable::ConcurrencyFull);
        }
        Ok(())
    }

    /// 额定容量，供诊断与后台展示。
    pub fn capacity(&self) -> u32 {
        self.capacity.load(Ordering::Acquire)
    }

    /// 让 Semaphore 的容量追上要用的最大并发。
    ///
    /// 缩容时只能回收当前空闲的名额，在途请求归还后由下一次准入继续回收；
    /// 这样永远不会超过旧上限，也总会收敛到新上限。
    ///
    /// \`None\` 表示**调用方对并发没有意见**（读路径与默认端口常常如此），
    /// 此时保持现状。把它当成"重置为不限"会抹掉已经校准好的上限，满载就会
    /// 被看成有空位（§13.6、§17.1）。
    fn reconcile_capacity(&self, wanted: Option<u32>) {
        if let Some(wanted) = wanted {
            self.resize(wanted.max(1));
        }
    }

    /// 配置路径用：值就是管理员此刻的配置，`None` 明确表示**不限**。
    ///
    /// 与 [`Self::reconcile_capacity`] 的区别正在这里：清除并发上限后，只有配置
    /// 路径能说"改回不限"，否则旧上限会一直留到重启。
    fn apply_configured(&self, configured: Option<u32>) {
        self.resize(configured.map_or(UNLIMITED, |value| value.max(1)));
    }

    fn resize(&self, wanted: u32) {
        // 绝大多数热路径调用容量未发生变化：无锁快路径直接跳过互斥锁。
        if self.capacity.load(Ordering::Acquire) == wanted {
            return;
        }
        let _guard = crate::sync::lock(&self.capacity_lock);
        let current = self.capacity.load(Ordering::Acquire);
        if wanted == current {
            return;
        }
        if wanted > current {
            self.permits.add_permits((wanted - current) as usize);
            self.capacity.store(wanted, Ordering::Release);
        } else {
            let forgotten = self.permits.forget_permits((current - wanted) as usize);
            self.capacity
                .store(current - forgotten as u32, Ordering::Release);
        }
    }

    fn cancel(&self, reservation: RateReservation, now: Instant) {
        if reservation.rpm {
            crate::sync::lock(&self.rpm).refund_at(1, reservation.at, now);
        }
        if let Some(tokens) = reservation.tokens {
            crate::sync::lock(&self.tpm).refund_at(tokens, reservation.at, now);
        }
    }

    fn settle(&self, reservation: RateReservation, actual: Option<u64>, now: Instant) {
        if let (Some(reserved), Some(actual)) = (reservation.tokens, actual) {
            let mut tpm = crate::sync::lock(&self.tpm);
            if actual < reserved {
                tpm.refund_at(reserved - actual, reservation.at, now);
            } else {
                tpm.try_consume(actual - reserved, f64::INFINITY, now);
            }
        }
    }
}

#[derive(Clone, Copy)]
struct RateReservation {
    at: Instant,
    rpm: bool,
    tokens: Option<u64>,
}

impl RateReservation {
    /// 未占用任何额度的空预留，便于三级扣减统一走同一套退回逻辑。
    fn none() -> Self {
        Self {
            at: Instant::now(),
            rpm: false,
            tokens: None,
        }
    }
}

/// 一次尝试在三级上分别预扣的额度。
#[derive(Clone, Copy)]
struct RateReservations {
    account: RateReservation,
    key: RateReservation,
    target: RateReservation,
}

/// 一次已获准的尝试。析构即释放并发名额。
pub struct Admission {
    account: Arc<AccountState>,
    /// 本次尝试绑定的 Key。`None` 表示这次调用不带凭据语义（探针等）。
    key: Option<Arc<KeyState>>,
    target: Arc<TargetState>,
    /// 名额随本结构体一同释放，不需要显式归还。
    _permit: CapacityPermit,
    /// 本次是否占用了账号级额度熔断的半开试运行名额。
    account_half_open: bool,
    /// 本次是否占用了该 Key 额度熔断的半开试运行名额。
    key_half_open: bool,
    /// 本次是否占用了该 Key 失效自证窗口的单飞试探名额。
    key_invalid_probe: bool,
    /// 本次是否占用了目标半开试运行名额。
    half_open: bool,
    /// 准入那一刻三级熔断各自的代（见 `Circuit::generation`）。
    account_generation: u64,
    key_generation: u64,
    target_generation: u64,
    reservations: RateReservations,
    /// 这个账号是不是**多 Key**（池里启用中的 Key 多于一把）。
    ///
    /// 决定 429 的落点：多 Key 账号里每把 Key 是独立额度，限流只记在用的那把 Key 上，
    /// 避免"单把 Key 触发 429"连累同账号其他健康 Key 一起停摆（§4.2.1）。
    /// 单 Key 账号里 Key 与目标重合，直接记在目标上。
    ///
    /// 默认关闭：探针、后台测试这类不带池语义的调用不该凭空产生 Key 状态。
    shared_key: bool,
    /// 本次准入是否为"整池全冷却"时的提前单飞探活：探活失败仅释放半开占用，不叠加抬升冷却级别。
    emergency_probe: bool,
    /// 全员异常兜底试探时，各层级是否绕过了已熔断门限（失败时不重复加码冷却或误清他人单飞槽位；成功则立即治愈）。
    bypassed_account_quota: bool,
    bypassed_key_invalid: bool,
    bypassed_key_quota: bool,
    bypassed_target_circuit: bool,
    probe_route: Option<ProbeRoute>,
    /// 若本次占用了逻辑模型级紧急探活池锁，保存该池状态及占用前的上次探活时刻（供未发上游取消时回滚）。
    emergency_pool: Option<(Arc<Mutex<EmergencyPoolState>>, Option<Instant>)>,
    /// 若本次占用了目标级紧急探活，保存占用前的上次探活时刻（供未发上游取消时回滚）。
    prev_target_emergency_probe: Option<Instant>,
    settled: bool,
}

impl Admission {
    /// 冷却期间允许首次兜底。同一路由也明确拒绝后才短暂限频，不延长原冷却。
    /// 多 Key 的可用路由可能不同。临时服务故障与明确的 404/405 使用不同间隔。
    pub(crate) fn check_fallback_route(
        &mut self,
        downstream: Endpoint,
        allow_outage_delay: bool,
        resolve: impl FnOnce() -> [Option<Endpoint>; MAX_ENDPOINTS_PER_TARGET],
    ) -> Result<(), (Instant, ProbeDelay)> {
        if !self.bypassed_target_circuit || self.shared_key {
            return Ok(());
        }
        let reason = {
            let circuit = crate::sync::lock(&self.target.circuit);
            if circuit.generation != self.target_generation {
                return Ok(());
            }
            if let Some(until) = circuit
                .service_retry_until
                .filter(|&until| until > Instant::now())
            {
                return Err((until, ProbeDelay::ServiceUnavailable));
            }
            if circuit.structural {
                ProbeDelay::RejectedRoute
            } else if allow_outage_delay && circuit.model_outage {
                ProbeDelay::ModelOutage
            } else {
                return Ok(());
            }
        };
        // 协议转换可能需要解析请求体。只在需要比较路由时计算，且在锁外完成。
        let route = ProbeRoute {
            downstream,
            upstream: resolve(),
        };
        let circuit = crate::sync::lock(&self.target.circuit);
        let now = Instant::now();
        if circuit.generation != self.target_generation {
            return Ok(());
        }
        let Some(until) = circuit.cooldown_until.filter(|&until| until > now) else {
            return Ok(());
        };
        if let Some(&retry_at) = circuit.rejected_fallbacks.get(&route)
            && retry_at > now
        {
            return Err((retry_at.min(until), reason));
        }
        self.probe_route = Some(route);
        Ok(())
    }

    /// 本次是否是熔断后的半开试运行。
    pub fn is_half_open(&self) -> bool {
        self.half_open
    }

    /// 这个账号的 Key 池里是不是有多把启用中的 Key（§4.2.1）。
    pub fn is_shared_key(&self) -> bool {
        self.shared_key
    }

    /// 绑定到本次尝试的 Key 状态。
    pub fn key_state(&self) -> Option<&Arc<KeyState>> {
        self.key.as_ref()
    }

    /// 标记"这个账号的 Key 池里有多把启用中的 Key"（§4.2.1）。
    ///
    /// 由调用方在拿到凭据快照后设置：健康状态表看不到凭据池，而 429 的落点
    /// 需要这个事实。
    pub fn with_shared_key(mut self, shared: bool) -> Self {
        self.shared_key = shared;
        self
    }

    fn release_account_half_open(&self) {
        if self.account_half_open {
            let mut quota = crate::sync::lock(&self.account.quota);
            if quota.generation == self.account_generation {
                quota.release_half_open();
            }
        }
    }

    fn release_key_half_open(&self) {
        if let Some(key) = &self.key {
            if self.key_half_open {
                let mut quota = crate::sync::lock(&key.quota);
                if quota.generation == self.key_generation {
                    quota.release_half_open();
                }
            }
            key.release_invalid_probe(self.key_invalid_probe);
        }
    }

    fn release_target_half_open(&self) {
        if self.half_open {
            let mut circuit = crate::sync::lock(&self.target.circuit);
            if circuit.generation == self.target_generation {
                circuit.undo_half_open(true);
            }
        }
    }

    /// 请求尚未发送到上游（例如倍率终检失败），完整退回本次预留额度。
    pub fn cancel_before_upstream(mut self) {
        self.settled = true;
        let now = Instant::now();
        self.account.budget.cancel(self.reservations.account, now);
        if let Some(key) = &self.key {
            key.budget.cancel(self.reservations.key, now);
        }
        self.target.budget.cancel(self.reservations.target, now);
        // 并发名额随 `_permit` 析构自动归还，不再人为 add_permits 破坏管理员缩容。
        self.release_account_half_open();
        self.release_key_half_open();
        {
            let mut circuit = crate::sync::lock(&self.target.circuit);
            let same_gen = circuit.generation == self.target_generation;
            circuit.undo_emergency_probe(
                same_gen && self.half_open,
                self.emergency_probe,
                self.prev_target_emergency_probe,
            );
        }
        if let Some((pool, prev_at)) = &self.emergency_pool {
            let mut state = crate::sync::lock(pool);
            state.inflight = false;
            state.last_at = *prev_at;
        }
    }

    /// 上报结果并释放半开名额。
    pub fn settle(self, outcome: Outcome, actual_tokens: Option<u64>) {
        self.settle_with_diag(outcome, actual_tokens, None, None);
    }

    /// 上报结果并附带最近故障的错误码与上游 HTTP 状态码，供管理台直接诊断冷却根因。
    pub fn settle_with_diag(
        mut self,
        outcome: Outcome,
        actual_tokens: Option<u64>,
        error_code: Option<&str>,
        upstream_status: Option<u16>,
    ) {
        self.settled = true;
        let now = Instant::now();
        let now_unix = crate::storage::now_unix();

        self.account
            .budget
            .settle(self.reservations.account, actual_tokens, now);
        if let Some(key) = &self.key {
            key.budget.settle(self.reservations.key, actual_tokens, now);
        }
        self.target
            .budget
            .settle(self.reservations.target, actual_tokens, now);

        match outcome {
            Outcome::Neutral => {
                self.release_account_half_open();
                self.release_key_half_open();
                self.release_target_half_open();
            }
            Outcome::Success => {
                if let Some(key) = &self.key {
                    key.note_success();
                    let mut quota = crate::sync::lock(&key.quota);
                    if quota.generation == self.key_generation {
                        quota.on_success(now);
                    }
                }
                let mut quota = crate::sync::lock(&self.account.quota);
                if quota.generation == self.account_generation {
                    quota.on_success(now);
                }
                drop(quota);
                let mut circuit = crate::sync::lock(&self.target.circuit);
                if circuit.generation == self.target_generation {
                    circuit.on_success(now);
                }
            }
            Outcome::KeyInvalid => {
                if let Some(key) = &self.key {
                    if !self.bypassed_key_invalid {
                        key.confirm_invalid(now);
                    }
                    let mut quota = crate::sync::lock(&key.quota);
                    if quota.generation == self.key_generation {
                        quota.note_diag(error_code, upstream_status, now_unix);
                        quota.undo_half_open(self.key_half_open);
                    }
                }
                self.release_account_half_open();
                self.release_target_half_open();
            }
            Outcome::QuotaExhausted { retry_after } => {
                match &self.key {
                    Some(key) => {
                        key.release_invalid_probe(self.key_invalid_probe);
                        let mut quota = crate::sync::lock(&key.quota);
                        if quota.generation == self.key_generation {
                            quota.note_diag(error_code, upstream_status, now_unix);
                            if !self.bypassed_key_quota {
                                quota.trip_with_cap(now, retry_after, QUOTA_COOLDOWN_CAP);
                            } else {
                                quota.undo_half_open(self.key_half_open);
                            }
                        }
                    }
                    None => {
                        let mut quota = crate::sync::lock(&self.account.quota);
                        if quota.generation == self.account_generation {
                            quota.note_diag(error_code, upstream_status, now_unix);
                            if !self.bypassed_account_quota {
                                quota.trip_with_cap(now, retry_after, QUOTA_COOLDOWN_CAP);
                            } else {
                                quota.undo_half_open(self.account_half_open);
                            }
                        }
                    }
                }
                self.release_account_half_open();
                self.release_target_half_open();
            }
            Outcome::RateLimited { retry_after } => {
                self.release_account_half_open();
                // 多 Key 账号的 429 仅隔离触发限流的那把 Key，不再污染目标级熔断，
                // 让同账号其余健康 Key 继续承接该模型流量。
                if let Some(key) = &self.key
                    && self.shared_key
                {
                    key.release_invalid_probe(self.key_invalid_probe);
                    let mut quota = crate::sync::lock(&key.quota);
                    if quota.generation == self.key_generation {
                        quota.note_diag(error_code, upstream_status, now_unix);
                        if !self.bypassed_key_quota {
                            match retry_after {
                                Some(wait) => quota.trip_rate_limited(now, wait),
                                None => quota.on_fault(now),
                            }
                        } else {
                            quota.undo_half_open(self.key_half_open);
                        }
                    }
                    drop(quota);
                    self.release_target_half_open();
                } else {
                    self.release_key_half_open();
                    let mut circuit = crate::sync::lock(&self.target.circuit);
                    if circuit.generation == self.target_generation {
                        circuit.note_diag(error_code, upstream_status, now_unix);
                        if self.bypassed_target_circuit {
                            circuit.undo_half_open(self.half_open);
                        } else {
                            match retry_after {
                                Some(wait) => circuit.trip_rate_limited(now, wait),
                                None => circuit.on_fault(now),
                            }
                        }
                    }
                }
            }
            Outcome::ServiceUnavailable { retry_after } => {
                self.release_account_half_open();
                self.release_key_half_open();
                let mut circuit = crate::sync::lock(&self.target.circuit);
                if circuit.generation == self.target_generation {
                    circuit.note_diag(error_code, upstream_status, now_unix);
                    let until = now + retry_after.min(COOLDOWN_CAP);
                    // 试探不能缩短已有的长冷却。仅在上游指定的时间内禁止提前试探。
                    if circuit.cooldown_until.is_none_or(|old| old < until) {
                        circuit.trip(now, Some(until - now));
                    } else {
                        circuit.undo_half_open(self.half_open);
                    }
                    circuit.service_retry_until = Some(until);
                }
            }
            Outcome::Fault | Outcome::ModelOutage => {
                self.release_account_half_open();
                self.release_key_half_open();
                let mut circuit = crate::sync::lock(&self.target.circuit);
                if circuit.generation == self.target_generation {
                    circuit.note_diag(error_code, upstream_status, now_unix);
                    let outage = outcome == Outcome::ModelOutage;
                    if self.emergency_probe || self.bypassed_target_circuit {
                        if outage
                            && circuit.model_outage
                            && let Some(route) = self.probe_route
                        {
                            circuit.delay_route(route, now, COOLDOWN_BASE);
                        }
                        circuit.undo_half_open(self.half_open);
                    } else {
                        circuit.on_fault(now);
                        // 第一次短冷却保留即时恢复机会。半开再失败，仍给首次兜底一次机会。
                        if outage
                            && circuit.generation != self.target_generation
                            && circuit.level >= 2
                            && !circuit.structural
                        {
                            circuit.model_outage = true;
                        }
                    }
                }
            }
            Outcome::StructuralFault => {
                self.release_account_half_open();
                self.release_key_half_open();
                let mut circuit = crate::sync::lock(&self.target.circuit);
                if circuit.generation == self.target_generation {
                    circuit.note_diag(error_code, upstream_status, now_unix);
                    if let Some(route) = self.probe_route
                        && matches!(upstream_status, Some(404 | 405))
                        && circuit.structural
                    {
                        circuit.delay_route(route, now, ALL_COOLING_PROBE_INTERVAL);
                    }
                    if self.emergency_probe || self.bypassed_target_circuit {
                        circuit.undo_half_open(self.half_open);
                    } else {
                        circuit.on_structural_fault(now);
                    }
                }
            }
            Outcome::Timeout => {
                self.release_account_half_open();
                self.release_key_half_open();
                let mut circuit = crate::sync::lock(&self.target.circuit);
                if circuit.generation == self.target_generation {
                    circuit.note_diag(error_code, upstream_status, now_unix);
                    if self.emergency_probe || self.bypassed_target_circuit {
                        circuit.undo_half_open(self.half_open);
                    } else {
                        circuit.on_timeout(now);
                    }
                }
            }
        }
        if let Some((pool, _)) = &self.emergency_pool {
            let mut state = crate::sync::lock(pool);
            state.inflight = false;
            if matches!(outcome, Outcome::Success) {
                state.last_at = None;
            }
        }
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.target.budget.inflight.fetch_sub(1, Ordering::Relaxed);
        self.account.budget.inflight.fetch_sub(1, Ordering::Relaxed);
        if let Some(key) = &self.key {
            key.budget.inflight.fetch_sub(1, Ordering::Relaxed);
        }
        if !self.settled {
            // 客户端断开或任务被取消：半开名额必须还回去，否则这个目标会
            // 一直卡在"有人正在试运行"而永远无法恢复。
            self.release_account_half_open();
            self.release_key_half_open();
            self.release_target_half_open();
            if let Some((pool, _)) = &self.emergency_pool {
                crate::sync::lock(pool).inflight = false;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HealthMode<'a> {
    Normal,
    EmergencyProbe(&'a str),
    FallbackSweep,
}

impl Registry {
    /// 一次调用在动态状态表里的 Key 归类键。
    ///
    /// 账号前缀必须有：同一个真实 Key 可以出现在两个分组的两条账号记录里，
    /// 那时它们的熔断与额度必须各自独立（§4.2）。
    fn keyed(&self, account_id: &str, credential_digest: Option<&str>) -> Option<Arc<KeyState>> {
        let digest = credential_digest?;
        Some(self.key(&crate::credential::credential_id(account_id, digest)))
    }

    /// 不消耗额度的资格检查（§9.1）。
    pub fn check<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        caller: C,
        limits: L,
    ) -> Result<(), Unavailable> {
        let caller = caller.into();
        let limits = limits.into();
        let account = self.account(caller.account_id);
        let key = self.keyed(caller.account_id, caller.key_id);
        let target = self.target(caller.target_id);
        // 与准入、排队看到同一份额度，否则三处会各算各的（§13.6）。
        let limits = effective_limits(limits, &account, key.as_ref(), &target);
        target.check(&account, key.as_deref(), limits, Instant::now())
    }

    /// 仅检查并发与 RPM/TPM 预算，忽略健康熔断状态（供全员异常兜底排队轮询使用）。
    pub fn check_budget_only<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        caller: C,
        limits: L,
    ) -> Result<(), Unavailable> {
        let caller = caller.into();
        let limits = limits.into();
        let account = self.account(caller.account_id);
        let key = self.keyed(caller.account_id, caller.key_id);
        let target = self.target(caller.target_id);
        let limits = effective_limits(limits, &account, key.as_ref(), &target);
        target.check_budget_only(&account, key.as_deref(), limits, Instant::now())
    }

    /// 立即准入：拿不到名额时不等待，由调用方决定换目标还是排队。
    pub fn try_admit<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        caller: C,
        limits: L,
        estimated_tokens: u64,
    ) -> Result<Admission, Unavailable> {
        self.admit(
            caller.into(),
            limits.into(),
            estimated_tokens,
            None,
            HealthMode::Normal,
        )
    }

    /// 整池深度冷却时的单飞紧急探活准入：同一逻辑模型池（`pool_id`）每 20 秒最多放行 1 个探活请求。
    pub fn try_admit_emergency_probe<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        pool_id: &str,
        caller: C,
        limits: L,
        estimated_tokens: u64,
    ) -> Result<Admission, Unavailable> {
        self.admit(
            caller.into(),
            limits.into(),
            estimated_tokens,
            None,
            HealthMode::EmergencyProbe(pool_id),
        )
    }

    /// 全员异常兜底逐个试探准入：绕过动态健康熔断门限（冷却/额度耗尽/Key 失效），
    /// 保留并发与 RPM/TPM 硬限额；一旦成功立即治愈对应熔断状态。
    pub fn try_admit_fallback_probe<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        caller: C,
        limits: L,
        estimated_tokens: u64,
    ) -> Result<Admission, Unavailable> {
        self.admit(
            caller.into(),
            limits.into(),
            estimated_tokens,
            None,
            HealthMode::FallbackSweep,
        )
    }

    /// 用排队时已经赢到的并发名额准入。
    ///
    /// 名额是 FIFO 排到的，直接带着它进门才能保证等了 30 秒的请求不会在最后
    /// 一步被刚到的新请求插队；倍率与健康终检仍然照做，名额不能绕过它们。
    pub fn admit_with_permit<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        caller: C,
        limits: L,
        estimated_tokens: u64,
        permit: CapacityPermit,
    ) -> Result<Admission, Unavailable> {
        self.admit(
            caller.into(),
            limits.into(),
            estimated_tokens,
            Some(permit),
            HealthMode::Normal,
        )
    }

    /// 整池深度冷却紧急探活在排队拿到并发名额后的准入入口，保留池级与目标级单飞探活资格。
    pub fn admit_with_permit_emergency_probe<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        pool_id: &str,
        caller: C,
        limits: L,
        estimated_tokens: u64,
        permit: CapacityPermit,
    ) -> Result<Admission, Unavailable> {
        self.admit(
            caller.into(),
            limits.into(),
            estimated_tokens,
            Some(permit),
            HealthMode::EmergencyProbe(pool_id),
        )
    }

    /// 全员异常兜底逐个试探在排队拿到并发名额后的准入入口。
    pub fn admit_with_permit_fallback_probe<'a, C: Into<Caller<'a>>, L: Into<AdmissionLimits>>(
        &self,
        caller: C,
        limits: L,
        estimated_tokens: u64,
        permit: CapacityPermit,
    ) -> Result<Admission, Unavailable> {
        self.admit(
            caller.into(),
            limits.into(),
            estimated_tokens,
            Some(permit),
            HealthMode::FallbackSweep,
        )
    }

    fn admit(
        &self,
        caller: Caller<'_>,
        limits: AdmissionLimits,
        estimated_tokens: u64,
        permit: Option<CapacityPermit>,
        mode: HealthMode<'_>,
    ) -> Result<Admission, Unavailable> {
        let account = self.account(caller.account_id);
        let key = self.keyed(caller.account_id, caller.key_id);
        let target = self.target(caller.target_id);
        // 本轮**实际生效**的额度。只在准入、资格检查、排队三处各算一遍会漂移：
        // 某处把 `None` 当"不限"、另一处当成"沿用配置"，就会出现"准入认为满、
        // 排队认为不限"这种组合，请求于是绕过排队（§13.6、§17.1）。
        let effective = effective_limits(limits, &account, key.as_ref(), &target);
        account
            .budget
            .reconcile_capacity(effective.account.max_concurrency);
        if let Some(key) = &key {
            key.budget.reconcile_capacity(effective.key.max_concurrency);
        }
        target
            .budget
            .reconcile_capacity(effective.target.max_concurrency);
        let limits = effective;
        let now = Instant::now();

        // 先看"坏不坏"再看"忙不忙"：一个既熔断又满载的目标必须报熔断，否则
        // 调用方会把它当成"忙"去排队等一个永远不会好的目标。三级依次占用
        // 半开名额，任何一级失败都要把前面占到的还回去。
        let fallback_sweep = matches!(mode, HealthMode::FallbackSweep);
        let (account_half_open, bypassed_account_quota, account_generation) = if fallback_sweep {
            account.try_enter_fallback(now)
        } else {
            let (half_open, generation) = account.try_enter(now)?;
            (half_open, false, generation)
        };
        let (
            key_half_open,
            key_invalid_probe,
            bypassed_key_invalid,
            bypassed_key_quota,
            key_generation,
        ) = match &key {
            Some(key) if fallback_sweep => key.try_enter_fallback(now),
            Some(key) => match key.try_enter(now) {
                Ok((half_open, invalid_probe, generation)) => {
                    (half_open, invalid_probe, false, false, generation)
                }
                Err(reason) => {
                    let mut quota = crate::sync::lock(&account.quota);
                    if quota.generation == account_generation {
                        quota.undo_half_open(account_half_open);
                    }
                    return Err(reason);
                }
            },
            None => (false, false, false, false, 0),
        };
        let mut acquired_pool: Option<(Arc<Mutex<EmergencyPoolState>>, Option<Instant>)> = None;
        let (
            half_open,
            emergency_probe,
            prev_emergency_probe,
            bypassed_target_circuit,
            target_generation,
        ) = {
            if let HealthMode::EmergencyProbe(pool_id) = mode {
                let pool = self.emergency_pool(pool_id);
                let mut state = crate::sync::lock(&pool);
                let pool_ready = !state.inflight
                    && state.last_at.is_none_or(|t| {
                        now.saturating_duration_since(t) >= ALL_COOLING_PROBE_INTERVAL
                    });
                if pool_ready {
                    let prev_at = state.last_at;
                    state.inflight = true;
                    state.last_at = Some(now);
                    drop(state);
                    acquired_pool = Some((pool, prev_at));
                }
            }
            let mut circuit = crate::sync::lock(&target.circuit);
            let target_gen = circuit.generation;
            let entered = if fallback_sweep {
                match circuit.try_enter(now) {
                    Ok(half_open) => Ok((half_open, false, None, false)),
                    Err(()) => Ok((false, false, None, true)),
                }
            } else if acquired_pool.is_some() {
                circuit
                    .try_enter_emergency_probe(
                        now,
                        ALL_COOLING_PROBE_INTERVAL,
                        ALL_COOLING_PROBE_MIN_REMAINING,
                    )
                    .map(|(ho, is_em, prev)| (ho, is_em, prev, false))
            } else {
                circuit
                    .try_enter(now)
                    .map(|half_open| (half_open, false, None, false))
            };
            match entered {
                Ok((half_open, is_emergency, prev_target_at, bypassed_target)) => {
                    if !is_emergency && let Some((pool, prev_at)) = acquired_pool.take() {
                        let mut state = crate::sync::lock(&pool);
                        state.inflight = false;
                        state.last_at = prev_at;
                    }
                    (
                        half_open,
                        is_emergency,
                        prev_target_at,
                        bypassed_target,
                        target_gen,
                    )
                }
                Err(()) => {
                    drop(circuit);
                    if let Some((pool, prev_at)) = acquired_pool.take() {
                        let mut state = crate::sync::lock(&pool);
                        state.inflight = false;
                        state.last_at = prev_at;
                    }
                    if let Some(key) = &key {
                        let mut quota = crate::sync::lock(&key.quota);
                        if quota.generation == key_generation {
                            quota.undo_half_open(key_half_open);
                        }
                        key.release_invalid_probe(key_invalid_probe);
                    }
                    let mut quota = crate::sync::lock(&account.quota);
                    if quota.generation == account_generation {
                        quota.undo_half_open(account_half_open);
                    }
                    return Err(Unavailable::Cooling);
                }
            }
        };

        // 名额先拿，额度后扣：拿不到名额时不能留下已扣的限流计数，也不能白白消耗紧急探活间隔。
        let rollback_entries =
            |acquired_pool: &mut Option<(Arc<Mutex<EmergencyPoolState>>, Option<Instant>)>| {
                {
                    let mut circuit = crate::sync::lock(&target.circuit);
                    let same_target_gen = circuit.generation == target_generation;
                    circuit.undo_emergency_probe(
                        same_target_gen && half_open,
                        emergency_probe,
                        prev_emergency_probe,
                    );
                }
                if let Some((pool, prev_at)) = acquired_pool.take() {
                    let mut state = crate::sync::lock(&pool);
                    state.inflight = false;
                    state.last_at = prev_at;
                }
                if let Some(key) = &key {
                    let mut quota = crate::sync::lock(&key.quota);
                    if quota.generation == key_generation {
                        quota.undo_half_open(key_half_open);
                    }
                    drop(quota);
                    key.release_invalid_probe(key_invalid_probe);
                }
                let mut quota = crate::sync::lock(&account.quota);
                if quota.generation == account_generation {
                    quota.undo_half_open(account_half_open);
                }
            };
        let permit = match permit {
            Some(permit) => permit,
            None => {
                // 用**本轮实际生效**的额度取名额：只按调用方传的值取，会让
                // "调用方没提并发但管理员配了上限"的目标完全没有名额可抢
                // （§17.1）。
                match self
                    .capacity_of(&account, key.as_ref(), &target, limits)
                    .try_acquire()
                {
                    Ok(permit) => permit,
                    Err(_) => {
                        rollback_entries(&mut acquired_pool);
                        return Err(Unavailable::ConcurrencyFull);
                    }
                }
            }
        };

        // 额度逐级扣减。任何一级不够就把前面已扣的完整退回。
        let mut reservations = RateReservations {
            account: RateReservation::none(),
            key: RateReservation::none(),
            target: RateReservation::none(),
        };
        let consumed = (|| -> Result<(), Unavailable> {
            reservations.account =
                consume_rate(&account.budget, limits.account, estimated_tokens, now)?;
            if let Some(key) = &key {
                reservations.key = consume_rate(&key.budget, limits.key, estimated_tokens, now)?;
            }
            match consume_rate(&target.budget, limits.target, estimated_tokens, now) {
                Ok(reservation) => {
                    reservations.target = reservation;
                    Ok(())
                }
                Err(reason) => Err(reason),
            }
        })();
        if let Err(reason) = consumed {
            account.budget.cancel(reservations.account, now);
            if let Some(key) = &key {
                key.budget.cancel(reservations.key, now);
            }
            target.budget.cancel(reservations.target, now);
            rollback_entries(&mut acquired_pool);
            return Err(reason);
        }

        target.budget.inflight.fetch_add(1, Ordering::Relaxed);
        account.budget.inflight.fetch_add(1, Ordering::Relaxed);
        if let Some(key) = &key {
            key.budget.inflight.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Admission {
            account,
            key,
            target,
            _permit: permit,
            account_half_open,
            key_half_open,
            key_invalid_probe,
            half_open,
            account_generation,
            key_generation,
            target_generation,
            reservations,
            shared_key: false,
            emergency_probe,
            bypassed_account_quota,
            bypassed_key_invalid,
            bypassed_key_quota,
            bypassed_target_circuit,
            probe_route: None,
            emergency_pool: acquired_pool,
            prev_target_emergency_probe: prev_emergency_probe,
            settled: false,
        })
    }

    /// 排队必须同时等待账号共享容量、Key 容量与目标局部容量（§4.2.1）。
    pub fn capacity<L: Into<AdmissionLimits>>(&self, caller: Caller<'_>, limits: L) -> Capacity {
        let account = self.account(caller.account_id);
        let key = self.keyed(caller.account_id, caller.key_id);
        let target = self.target(caller.target_id);
        // 用**实际生效**的额度决定等哪一级：只看调用方传的值会漏掉真正满载的
        // 那一级，等待者于是立刻被"有空位"的假象唤醒（§13.6、§17.1）。
        let limits = effective_limits(limits.into(), &account, key.as_ref(), &target);
        // 不限的级别不参与排队：只有配了上限的那一级才会被等。
        self.capacity_of(&account, key.as_ref(), &target, limits)
    }

    /// 一个候选在"Key 还没选定"时可以等的容量。
    ///
    /// 排队阶段还不知道最终会用哪把 Key。等待**任意一把** Key 的名额释放，
    /// 否则"池里两把都满"会一直卡在目标名额上，等一个永远不会到来的唤醒。
    ///
    /// 这里挑"最容易空出来"的那把：先看谁还有空闲名额，再看谁的上限最大。
    /// 单靠一个信号量无法覆盖池里的每一把，所以调用方必须把这种情况当作"限流"
    /// 做短轮询——唤醒可能来自没被选中的那一把（§13.6）。
    pub fn capacity_any_key(
        &self,
        caller: Caller<'_>,
        limits: AdmissionLimits,
        keys: &[Arc<crate::credential::Credential>],
    ) -> Capacity {
        let account = self.account(caller.account_id);
        let target = self.target(caller.target_id);
        let key_budget = keys
            .iter()
            .filter(|key| key.enabled && key.limits.max_concurrency.is_some())
            // 已经校准过的那把优先；同为满时取上限最大的（空出来的机会最多）。
            .max_by_key(|key| {
                let state = self.keyed(&key.account_id, Some(&key.credential_digest));
                let free = state.as_ref().map(|s| s.budget.available()).unwrap_or(0);
                (free > 0, key.limits.max_concurrency.unwrap_or(0), free)
            })
            .and_then(|key| self.keyed(&key.account_id, Some(&key.credential_digest)))
            .map(|state| {
                // 校准放在这里而不是选 Key 路径上：等待方要知道"这把 Key 有几个
                // 名额"，否则信号量的额定容量还停在"不限"，等它永远不会醒。
                state.budget.reconcile_capacity(limits.key.max_concurrency);
                Arc::clone(&state.budget.permits)
            });
        Capacity {
            account: limits
                .account
                .max_concurrency
                .map(|_| Arc::clone(&account.budget.permits)),
            key: key_budget,
            target: limits
                .target
                .max_concurrency
                .map(|_| Arc::clone(&target.budget.permits)),
        }
    }

    /// 三级各自的名额；**只有配了上限的那一级才有名额可等**。
    fn capacity_of(
        &self,
        account: &Arc<AccountState>,
        key: Option<&Arc<KeyState>>,
        target: &Arc<TargetState>,
        limits: AdmissionLimits,
    ) -> Capacity {
        let bounded = |limits: Limits, budget: &Budget| {
            limits.max_concurrency.map(|_| Arc::clone(&budget.permits))
        };
        Capacity {
            account: bounded(limits.account, &account.budget),
            key: key.and_then(|key| bounded(limits.key, &key.budget)),
            target: bounded(limits.target, &target.budget),
        }
    }
}

/// 把"调用方要求的额度"与"三级各自已经配好的额度"合成**本轮实际生效**的额度。
///
/// 三处必须看到同一份结果：
///
/// * 准入（[\`Registry::admit\`]）用它决定扣多少、开哪个信号量；
/// * 排队（[\`Registry::capacity\`]）用它决定等哪一级的名额；
/// * 资格检查（[\`Registry::check\`]）用它判断忙不忙。
///
/// 口径是"逐级继承"：调用方没提并发就用该级已经校准好的配置值。把 `None` 当成
/// "不限"会让满载的一级被当成有空位；把 `Some` 当成"只按它算"又会让排队的
/// 唤醒源漏掉真正满载的那一级（§13.6、§17.1）。
fn effective_limits(
    requested: AdmissionLimits,
    account: &AccountState,
    key: Option<&Arc<KeyState>>,
    target: &TargetState,
) -> AdmissionLimits {
    AdmissionLimits {
        account: requested.account.with_configured(account.configured()),
        key: requested
            .key
            .with_configured(key.and_then(|key| key.configured())),
        target: requested.target.with_configured(target.configured()),
    }
}

/// 扣减 RPM 与 TPM 额度。任一项不足时把已扣的另一项退回。
fn consume_rate(
    target: &Budget,
    limits: Limits,
    estimated_tokens: u64,
    now: Instant,
) -> Result<RateReservation, Unavailable> {
    if let Some(rpm) = limits.rpm
        && !crate::sync::lock(&target.rpm).try_consume(1, f64::from(rpm), now)
    {
        return Err(Unavailable::RateLimited);
    }
    if let Some(tpm) = limits.tpm
        && estimated_tokens > u64::from(tpm)
    {
        if limits.rpm.is_some() {
            crate::sync::lock(&target.rpm).refund(1, now);
        }
        return Err(Unavailable::ExceedsTokenLimit);
    }
    // TPM 未配置时完全跳过 Token 估算，避免无意义开销（§17.2）。
    if let Some(tpm) = limits.tpm
        && !crate::sync::lock(&target.tpm).try_consume(estimated_tokens, f64::from(tpm), now)
    {
        if limits.rpm.is_some() {
            crate::sync::lock(&target.rpm).refund(1, now);
        }
        return Err(Unavailable::RateLimited);
    }
    Ok(RateReservation {
        at: now,
        rpm: limits.rpm.is_some(),
        tokens: limits.tpm.map(|_| estimated_tokens),
    })
}

/// 熔断器的当前相位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Closed,
    Cooling,
    /// 冷却已到期，半开名额还没人占。
    HalfOpenAvailable,
    /// 已经有一个真实请求在试运行，其余请求继续按冷却处理。
    HalfOpenTaken,
}

/// 冷却 / 半开状态机。账号额度与目标故障共用同一套实现。
#[derive(Debug)]
struct Circuit {
    cooldown_until: Option<Instant>,
    service_retry_until: Option<Instant>,
    /// 本轮冷却开始时刻，用于限制全池冷却时单飞紧急探活的最小等待间隔。
    cooldown_started_at: Option<Instant>,
    /// 上一次提前单飞紧急探活的触发时刻。
    last_emergency_probe: Option<Instant>,
    /// 指数冷却的级别。成功一次即清零。
    level: u32,
    /// 当前是否处于结构性故障冷却（退避阶梯 60s..3600s）。
    structural: bool,
    /// 只在本轮冷却由明确的模型服务故障触发时生效。重置或下一轮冷却会改变代号。
    model_outage: bool,
    /// 一条路由只存一个到期时间，同一目标的其他入口仍可独立试探。
    rejected_fallbacks: HashMap<ProbeRoute, Instant>,
    half_open_taken: bool,
    /// 当前这段冷却是不是上游 429 + `Retry-After` 造成的。
    rate_limited: bool,
    generation: u64,
    consecutive: u32,
    consecutive_structural: u32,
    consecutive_timeouts: u32,
    failures: SlidingWindow,
    totals: SlidingWindow,
    last_error_code: Option<String>,
    last_upstream_status: Option<u16>,
    last_error_at: Option<i64>,
}

impl Default for Circuit {
    fn default() -> Self {
        Self {
            cooldown_until: None,
            service_retry_until: None,
            cooldown_started_at: None,
            last_emergency_probe: None,
            level: 0,
            structural: false,
            model_outage: false,
            rejected_fallbacks: HashMap::new(),
            half_open_taken: false,
            rate_limited: false,
            generation: 0,
            consecutive: 0,
            consecutive_structural: 0,
            consecutive_timeouts: 0,
            failures: SlidingWindow::new(FAULT_WINDOW),
            totals: SlidingWindow::new(FAULT_WINDOW),
            last_error_code: None,
            last_upstream_status: None,
            last_error_at: None,
        }
    }
}

impl Circuit {
    fn advance_generation(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.rejected_fallbacks.clear();
        self.model_outage = false;
    }

    fn delay_route(&mut self, route: ProbeRoute, now: Instant, delay: Duration) {
        let Some(until) = self.cooldown_until.filter(|&t| t > now) else {
            return;
        };
        // 上限覆盖每个推理入口及其可转换端点组合（含空位）。键不包含任何自由文本。
        const N: usize = Endpoint::INFERENCE.len();
        const LIMIT: usize = N * (N + 1).pow(MAX_ENDPOINTS_PER_TARGET as u32);
        self.rejected_fallbacks.retain(|_, expires| *expires > now);
        if self.rejected_fallbacks.len() < LIMIT || self.rejected_fallbacks.contains_key(&route) {
            self.rejected_fallbacks
                .insert(route, (now + delay).min(until));
        }
    }

    fn note_diag(&mut self, error_code: Option<&str>, upstream_status: Option<u16>, now_unix: i64) {
        if error_code.is_some() || upstream_status.is_some() {
            if let Some(code) = error_code {
                self.last_error_code = Some(code.to_string());
            }
            if let Some(status) = upstream_status {
                self.last_upstream_status = Some(status);
            }
            self.last_error_at = Some(now_unix);
        }
    }

    fn diagnostics(&self) -> CircuitDiagnostics {
        CircuitDiagnostics {
            last_error_code: self.last_error_code.clone(),
            last_upstream_status: self.last_upstream_status,
            last_error_at: self.last_error_at,
            consecutive_failures: self
                .consecutive
                .max(self.consecutive_structural)
                .max(self.consecutive_timeouts),
            cooldown_level: self.level,
        }
    }

    fn phase(&self, now: Instant) -> Phase {
        match self.cooldown_until {
            None => Phase::Closed,
            Some(until) if now < until => Phase::Cooling,
            Some(_) if self.half_open_taken => Phase::HalfOpenTaken,
            Some(_) => Phase::HalfOpenAvailable,
        }
    }

    fn is_cooling(&self, now: Instant) -> bool {
        !matches!(self.phase(now), Phase::Closed)
    }

    fn cooldown_remaining(&self, now: Instant) -> Option<Duration> {
        self.cooldown_until
            .filter(|until| *until > now)
            .map(|until| until - now)
    }

    /// 尝试进入。返回值表示本次是否占用了半开试运行名额。
    fn try_enter(&mut self, now: Instant) -> Result<bool, ()> {
        match self.phase(now) {
            Phase::Closed => Ok(false),
            // 冷却结束后只放行一个真实用户请求（§12.3）。
            Phase::HalfOpenAvailable => {
                self.half_open_taken = true;
                Ok(true)
            }
            Phase::Cooling | Phase::HalfOpenTaken => Err(()),
        }
    }

    /// 整池深度瞬时冷却期间是否允许放行一次单飞紧急探活。
    ///
    /// 严守四条护栏：
    /// 1. 必须正处于冷却且尚无并发探活（`!half_open_taken`）；
    /// 2. 绝不违背上游明确返回的 `429 Retry-After`（`!rate_limited`）或结构性 404/403（`!structural`）；
    /// 3. 剩余冷却必须超过 `min_remaining`（短冷却交给 `await_recovery` 正常等待）；
    /// 4. 距本轮冷却开始或上次紧急探活已满 `interval`（防惊群、保底 20s 节流）。
    fn can_emergency_probe(
        &self,
        now: Instant,
        interval: Duration,
        min_remaining: Duration,
    ) -> bool {
        if self.half_open_taken
            || self.rate_limited
            || self.structural
            || self.service_retry_until.is_some_and(|until| until > now)
        {
            return false;
        }
        if !matches!(self.phase(now), Phase::Cooling) {
            return false;
        }
        if !self
            .cooldown_remaining(now)
            .is_some_and(|rem| rem > min_remaining)
        {
            return false;
        }
        self.last_emergency_probe
            .or(self.cooldown_started_at)
            .is_some_and(|since| now.saturating_duration_since(since) >= interval)
    }

    /// 尝试以"整池冷却单飞紧急探活"方式进入；返回 `(half_open_taken, is_emergency_probe, prev_last_emergency_probe)`。
    fn try_enter_emergency_probe(
        &mut self,
        now: Instant,
        interval: Duration,
        min_remaining: Duration,
    ) -> Result<(bool, bool, Option<Instant>), ()> {
        if self.can_emergency_probe(now, interval, min_remaining) {
            let prev = self.last_emergency_probe;
            self.half_open_taken = true;
            self.last_emergency_probe = Some(now);
            return Ok((true, true, prev));
        }
        self.try_enter(now)
            .map(|half_open| (half_open, false, None))
    }

    /// 准入在并发/限流阶段失败时回退半开占用；若是紧急探活一并还原探活时间戳，避免白耗间隔。
    fn undo_emergency_probe(
        &mut self,
        taken: bool,
        emergency_probe: bool,
        prev_emergency_probe: Option<Instant>,
    ) {
        if taken {
            self.half_open_taken = false;
        }
        if emergency_probe {
            self.last_emergency_probe = prev_emergency_probe;
        }
    }

    /// 准入在后续步骤失败时回退半开占用。
    fn undo_half_open(&mut self, taken: bool) {
        if taken {
            self.half_open_taken = false;
        }
    }

    fn release_half_open(&mut self) {
        self.half_open_taken = false;
    }

    fn on_success(&mut self, now: Instant) {
        self.model_outage = false;
        self.rejected_fallbacks.clear();
        self.service_retry_until = None;
        self.totals.try_consume(1, f64::INFINITY, now);
        self.consecutive = 0;
        self.consecutive_structural = 0;
        self.consecutive_timeouts = 0;
        self.cooldown_until = None;
        self.cooldown_started_at = None;
        self.last_emergency_probe = None;
        self.half_open_taken = false;
        self.level = 0;
        self.structural = false;
        self.last_error_code = None;
        self.last_upstream_status = None;
        self.last_error_at = None;
    }

    /// 额度耗尽或账号封禁：直接进入冷却，可带上游给出的恢复时间。
    fn trip(&mut self, now: Instant, retry_after: Option<Duration>) {
        self.trip_with_cap(now, retry_after, COOLDOWN_CAP);
    }

    fn trip_with_cap(&mut self, now: Instant, retry_after: Option<Duration>, cap: Duration) {
        let wait =
            retry_after.unwrap_or_else(|| self.backoff_for_cap(self.level.saturating_add(1), cap));
        if retry_after.is_none() {
            self.level = self.level.saturating_add(1);
        }
        self.cooldown_until = Some(now + wait);
        self.cooldown_started_at = Some(now);
        self.last_emergency_probe = None;
        self.half_open_taken = false;
        self.rate_limited = false;
        self.structural = false;
        self.advance_generation();
    }

    /// 上游 429 带了 `Retry-After`：按它冷却，并记下这段冷却只是"忙"。
    fn trip_rate_limited(&mut self, now: Instant, wait: Duration) {
        self.trip(now, Some(wait));
        self.rate_limited = true;
    }

    /// 对粘性请求而言这个目标是不是只是"忙"：返回还要等多久。
    fn sticky_busy_wait(&self, now: Instant) -> Option<Duration> {
        match self.phase(now) {
            Phase::Cooling if self.rate_limited => self.cooldown_remaining(now),
            Phase::HalfOpenTaken => Some(Duration::ZERO),
            _ => None,
        }
    }

    /// 记一次瞬时故障。半开试运行失败会直接延长冷却；否则按 §12.3 的阈值判定。
    fn on_fault(&mut self, now: Instant) {
        self.totals.try_consume(1, f64::INFINITY, now);
        self.failures.try_consume(1, f64::INFINITY, now);
        self.consecutive = self.consecutive.saturating_add(1);

        if self.half_open_taken {
            self.half_open_taken = false;
            self.level = self.level.saturating_add(1);
            let wait = if self.structural {
                self.structural_backoff_for(self.level)
            } else {
                self.backoff_for(self.level)
            };
            self.cooldown_until = Some(now + wait);
            self.cooldown_started_at = Some(now);
            self.last_emergency_probe = None;
            self.rate_limited = false;
            self.advance_generation();
            return;
        }

        let failures = self.failures.estimate(now);
        let totals = self.totals.estimate(now).max(failures);
        let tripped = self.consecutive >= CONSECUTIVE_TRIP
            || (totals >= RATIO_MIN_SAMPLES && failures / totals >= RATIO_TRIP);
        if tripped {
            self.level = self.level.saturating_add(1);
            self.cooldown_until = Some(now + self.backoff_for(self.level));
            self.cooldown_started_at = Some(now);
            self.last_emergency_probe = None;
            self.consecutive = 0;
            self.rate_limited = false;
            self.structural = false;
            self.advance_generation();
        }
    }

    /// 记一次结构性目标故障（模型 404/405、模型级 403、渠道无此模型 400）。
    /// 2 次连续失败即触发长退避（60s -> 180s -> 540s -> 1620s -> 3600s），
    /// 避免永久坏目标以 5 分钟一次的频率反复打扰真实用户首跳。
    fn on_structural_fault(&mut self, now: Instant) {
        self.totals.try_consume(1, f64::INFINITY, now);
        self.failures.try_consume(1, f64::INFINITY, now);
        self.consecutive = self.consecutive.saturating_add(1);
        self.consecutive_structural = self.consecutive_structural.saturating_add(1);

        if self.half_open_taken {
            self.half_open_taken = false;
            self.structural = true;
            self.level = self.level.saturating_add(1);
            self.cooldown_until = Some(now + self.structural_backoff_for(self.level));
            self.cooldown_started_at = Some(now);
            self.last_emergency_probe = None;
            self.rate_limited = false;
            self.advance_generation();
            return;
        }

        if self.consecutive_structural >= STRUCTURAL_TRIP {
            self.structural = true;
            self.level = self.level.saturating_add(1);
            self.cooldown_until = Some(now + self.structural_backoff_for(self.level));
            self.cooldown_started_at = Some(now);
            self.last_emergency_probe = None;
            self.consecutive = 0;
            self.consecutive_structural = 0;
            self.rate_limited = false;
            self.advance_generation();
        }
    }

    /// 记一次超时故障（首字/头超时或流空闲超时）。连续 3 次触发短退避。
    fn on_timeout(&mut self, now: Instant) {
        self.totals.try_consume(1, f64::INFINITY, now);
        self.failures.try_consume(1, f64::INFINITY, now);
        self.consecutive = self.consecutive.saturating_add(1);
        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);

        if self.half_open_taken {
            self.half_open_taken = false;
            self.level = self.level.saturating_add(1);
            self.cooldown_until = Some(now + self.backoff_for(self.level));
            self.cooldown_started_at = Some(now);
            self.last_emergency_probe = None;
            self.rate_limited = false;
            self.advance_generation();
            return;
        }

        let failures = self.failures.estimate(now);
        let totals = self.totals.estimate(now).max(failures);
        let tripped = self.consecutive_timeouts >= TIMEOUT_TRIP
            || (totals >= RATIO_MIN_SAMPLES && failures / totals >= RATIO_TRIP);
        if tripped {
            self.level = self.level.saturating_add(1);
            let wait = self.backoff_for(self.level).max(Duration::from_secs(15));
            self.cooldown_until = Some(now + wait);
            self.cooldown_started_at = Some(now);
            self.last_emergency_probe = None;
            self.consecutive = 0;
            self.consecutive_timeouts = 0;
            self.rate_limited = false;
            self.structural = false;
            self.advance_generation();
        }
    }

    fn backoff_for(&self, level: u32) -> Duration {
        self.backoff_for_cap(level, COOLDOWN_CAP)
    }

    fn backoff_for_cap(&self, level: u32, cap: Duration) -> Duration {
        COOLDOWN_BASE.saturating_mul(1u32 << level.min(9)).min(cap)
    }

    fn structural_backoff_for(&self, level: u32) -> Duration {
        // 级别 1..=5 -> 60s, 180s, 540s, 1620s, 3600s
        let mult = 3u32.saturating_pow(level.saturating_sub(1).min(4));
        STRUCTURAL_COOLDOWN_BASE
            .saturating_mul(mult)
            .min(STRUCTURAL_COOLDOWN_CAP)
    }

    fn reset(&mut self) {
        // 代不归零：重置前放进来的在途请求同样不该再影响新状态。
        let generation = self.generation.wrapping_add(1);
        *self = Self {
            generation,
            ..Self::default()
        };
    }
}

/// 滑动窗口计数器。
///
/// 用"当前窗口 + 上一窗口按剩余比例加权"近似真实滑动窗口——这是限流器里
/// 的标准做法：既没有固定窗口在边界处放行两倍流量的问题，也不必为每个请求
/// 保存时间戳。
#[derive(Debug)]
struct SlidingWindow {
    span: Duration,
    start: Option<Instant>,
    current: u64,
    previous: u64,
}

impl SlidingWindow {
    fn new(span: Duration) -> Self {
        Self {
            span,
            start: None,
            current: 0,
            previous: 0,
        }
    }

    fn roll(&mut self, now: Instant) {
        let Some(start) = self.start else {
            self.start = Some(now);
            return;
        };
        let elapsed = now.saturating_duration_since(start);
        if elapsed < self.span {
            return;
        }
        // 停顿超过两个窗口时上一窗口也已经完全过期，直接清零。
        if elapsed < self.span * 2 {
            self.previous = self.current;
        } else {
            self.previous = 0;
        }
        self.current = 0;
        let remainder = elapsed.as_nanos() % self.span.as_nanos();
        self.start = Some(now - Duration::from_nanos(remainder as u64));
    }

    fn estimate(&self, now: Instant) -> f64 {
        let Some(start) = self.start else {
            return 0.0;
        };
        let elapsed = now.saturating_duration_since(start);
        if elapsed >= self.span * 2 {
            return 0.0;
        }
        if elapsed >= self.span {
            // 尚未 roll：当前窗口整体变成"上一窗口"，按剩余比例加权。
            let weight =
                1.0 - (elapsed.as_secs_f64() - self.span.as_secs_f64()) / self.span.as_secs_f64();
            return self.current as f64 * weight.clamp(0.0, 1.0);
        }
        let weight = 1.0 - elapsed.as_secs_f64() / self.span.as_secs_f64();
        self.previous as f64 * weight + self.current as f64
    }

    fn try_consume(&mut self, amount: u64, limit: f64, now: Instant) -> bool {
        self.roll(now);
        if self.estimate(now) + amount as f64 > limit {
            return false;
        }
        self.current = self.current.saturating_add(amount);
        true
    }

    fn refund(&mut self, amount: u64, now: Instant) {
        self.roll(now);
        self.current = self.current.saturating_sub(amount);
    }

    fn refund_at(&mut self, amount: u64, reserved_at: Instant, now: Instant) {
        self.roll(now);
        let start = self.start.expect("roll 初始化窗口");
        if reserved_at >= start {
            self.current = self.current.saturating_sub(amount);
        } else if start.duration_since(reserved_at) <= self.span {
            self.previous = self.previous.saturating_sub(amount);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 清除并发上限必须立刻生效，不能留到重启（§17.1）。
    #[test]
    fn clearing_a_concurrency_limit_takes_effect() {
        let budget = Budget::new();
        budget.apply_configured(Some(1));
        assert_eq!(budget.configured(), Some(1));
        budget.apply_configured(None);
        assert_eq!(budget.configured(), None);
        assert_eq!(budget.available(), UNLIMITED as usize);
    }

    /// 熔断之前放进来的在途请求，结算时既不能抬高退避也不能清掉冷却（§12.3）。
    #[test]
    fn results_from_before_the_trip_do_not_touch_the_breaker() {
        let registry = Registry::default();
        let who = Caller {
            account_id: "acc",
            key_id: None,
            target_id: "tgt",
        };
        let admit = || registry.try_admit(who, Limits::default(), 0).unwrap();
        let stale_failures: Vec<_> = (0..4).map(|_| admit()).collect();
        let stale_success = admit();
        for _ in 0..CONSECUTIVE_TRIP {
            admit().settle(Outcome::Fault, None);
        }
        let target = registry.target("tgt");
        let tripped = target.cooldown_remaining(Instant::now()).unwrap();
        let level = crate::sync::lock(&target.circuit).level;

        for admission in stale_failures {
            admission.settle(Outcome::Fault, None);
        }
        assert_eq!(
            crate::sync::lock(&target.circuit).level,
            level,
            "同一次事故的在途失败不能反复抬高退避等级"
        );
        assert!(target.cooldown_remaining(Instant::now()).unwrap() <= tripped);

        stale_success.settle(Outcome::Success, None);
        assert!(
            target.cooldown_remaining(Instant::now()).is_some(),
            "熔断之前放进来的成功不能清掉冷却"
        );
    }

    fn limits(concurrency: Option<u32>) -> Limits {
        Limits {
            max_concurrency: concurrency,
            ..Limits::default()
        }
    }

    /// 一个不带 Key 语义的调用者（账号 + 目标）。
    ///
    /// 单 Key 账号与探针路径都是这个形状：Key 级状态不参与，行为与引入 Key 池
    /// 之前完全一致（§4.2.1）。
    fn caller<'a>(account_id: &'a str, target_id: &'a str) -> Caller<'a> {
        Caller {
            account_id,
            key_id: None,
            target_id,
        }
    }

    /// 一个绑定到具体 Key 的调用者（账号 + Key 归类键 + 目标）。
    fn caller_with_key<'a>(account_id: &'a str, key_id: &'a str, target_id: &'a str) -> Caller<'a> {
        Caller {
            account_id,
            key_id: Some(key_id),
            target_id,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn isolated_faults_only_switch_but_a_run_of_them_trips_the_breaker() {
        let registry = Registry::new();
        // 孤立错误不熔断：连续 4 次仍然可以继续尝试（§12.3）。
        for _ in 0..CONSECUTIVE_TRIP - 1 {
            let admission = registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap();
            admission.settle(Outcome::Fault, None);
            assert!(
                registry
                    .check(caller("acc", "tgt"), Limits::default())
                    .is_ok()
            );
        }

        let admission = registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap();
        admission.settle(Outcome::Fault, None);
        assert_eq!(
            registry.check(caller("acc", "tgt"), Limits::default()),
            Err(Unavailable::Cooling)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_high_failure_ratio_trips_even_without_a_consecutive_run() {
        let registry = Registry::new();
        // 成功与失败交替：连续计数永远到不了 5，但比例条件成立。
        let mut tripped_after = None;
        for pair in 1..=20 {
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .settle(Outcome::Success, None);
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .settle(Outcome::Fault, None);
            if registry.check(caller("acc", "tgt"), Limits::default()) == Err(Unavailable::Cooling)
            {
                tripped_after = Some(pair);
                break;
            }
        }
        // 稳定 50% 失败率必须熔断，否则每两次请求就要重试一次；但要攒够最小
        // 样本数才动手，1/2 失败不能算数。
        assert_eq!(
            tripped_after,
            Some(RATIO_MIN_SAMPLES as usize / 2),
            "应当恰好在样本数达到 {RATIO_MIN_SAMPLES} 时熔断"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_opens_exactly_one_trial_slot_and_success_restores_it() {
        let registry = Registry::new();
        for _ in 0..CONSECUTIVE_TRIP {
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .settle(Outcome::Fault, None);
        }
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .is_err()
        );

        tokio::time::advance(COOLDOWN_BASE * 2).await;
        let trial = registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap();
        assert!(trial.is_half_open());
        // 只放行一个真实请求：第二个仍然被挡在冷却外（§12.3）。
        assert_eq!(
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .err(),
            Some(Unavailable::Cooling)
        );

        trial.settle(Outcome::Success, None);
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_trial_extends_the_cooldown() {
        let registry = Registry::new();
        for _ in 0..CONSECUTIVE_TRIP {
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .settle(Outcome::Fault, None);
        }
        tokio::time::advance(COOLDOWN_BASE * 2).await;
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::Fault, None);

        // 第一次冷却是 2^1，失败后升到 2^2；原来的时长已不足以放行。
        tokio::time::advance(COOLDOWN_BASE * 2).await;
        assert_eq!(
            registry.check(caller("acc", "tgt"), Limits::default()),
            Err(Unavailable::Cooling)
        );
        tokio::time::advance(COOLDOWN_BASE * 4).await;
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );
    }

    /// 一个在熔断 **Closed** 期准入的请求，不能清掉别人后来抢到的半开名额。
    ///
    /// 无条件 `release_half_open()` 会把 `half_open_taken` 直接置 false：本次
    /// 准入时 `half_open == false`，期间目标熔断、冷却到期、另一个请求 B 抢到了
    /// 唯一的试运行名额——本次结算就把它抹掉，于是熔断后「只放行一个真实试运行」
    /// 的约束被打破；B 若失败也看不到 `half_open_taken`，退避等级不再增长。
    #[tokio::test(start_paused = true)]
    async fn a_closed_era_admission_does_not_clear_someone_elses_trial_slot() {
        let registry = Registry::new();
        let limits = Limits::default();
        // 熔断前准入的请求 A：此时 half_open = false。
        let held = registry.try_admit(caller("acc", "tgt"), limits, 0).unwrap();

        // 把目标打到熔断，再推进到半开，让 B 抢到唯一的试运行名额。
        for _ in 0..CONSECUTIVE_TRIP {
            registry
                .try_admit(caller("acc", "tgt"), limits, 0)
                .unwrap()
                .settle(Outcome::Fault, None);
        }
        tokio::time::advance(COOLDOWN_BASE * 2).await;
        let trial = registry
            .try_admit(caller("acc", "tgt"), limits, 0)
            .expect("半开名额应当放给第一个请求");
        assert!(trial.is_half_open(), "这个请求拿的应当是试运行名额");

        // A 现在以 Neutral 结束：它从来没占过半开名额，不能把它清掉。
        held.settle(Outcome::Neutral, None);

        // 再来一个必须被拒：说明 B 的试运行名额还在。
        assert!(
            registry.try_admit(caller("acc", "tgt"), limits, 0).is_err(),
            "别人的试运行名额被无关请求清掉了"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_admission_returns_the_trial_slot() {
        let registry = Registry::new();
        for _ in 0..CONSECUTIVE_TRIP {
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .settle(Outcome::Fault, None);
        }
        tokio::time::advance(COOLDOWN_BASE * 2).await;

        // 客户端断开：Admission 没有 settle 就被丢弃，名额必须还回去，
        // 否则这个目标会永远停在"有人正在试运行"。
        drop(
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap(),
        );
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .is_half_open()
        );
    }

    /// 401/403 只停**那一把 Key**，账号内其他 Key 继续服务（§4.2.1）。
    ///
    /// 这是相对"一 Key 一账号"时代最重要的行为修正：单 Key 账号里账号与 Key
    /// 的作用域恰好重合，表现不变；多 Key 账号里一把 Key 被封不该让整号停摆。
    #[tokio::test(start_paused = true)]
    async fn an_invalid_key_only_pauses_that_key() {
        let registry = Registry::new();
        // 一次判定只算一次"上游说凭据不对"：连续确认到阈值才硬停（§12.3）。
        for _ in 0..KEY_INVALID_CONFIRMATIONS {
            registry
                .try_admit(
                    caller_with_key("acc", "key-a", "tgt-a"),
                    Limits::default(),
                    0,
                )
                .unwrap()
                .settle(Outcome::KeyInvalid, None);
        }
        // 同一把 Key 下的另一个模型也必须一起停。
        assert_eq!(
            registry.check(caller_with_key("acc", "key-a", "tgt-b"), Limits::default()),
            Err(Unavailable::KeyInvalid)
        );
        assert!(!Unavailable::KeyInvalid.is_queueable(), "鉴权失败绝不排队");
        // 换一把 Key 立刻可用：账号没有整体进入硬停。
        assert!(
            registry
                .check(caller_with_key("acc", "key-b", "tgt-a"), Limits::default())
                .is_ok(),
            "同账号的另一把 Key 不该被牵连"
        );

        // 管理员改过凭据之后，整个账号的 Key 一起解除硬停。
        registry.clear_account_faults("acc");
        assert_eq!(
            registry.check(caller_with_key("acc", "key-a", "tgt-b"), Limits::default()),
            Ok(()),
            "clear_account_faults 必须把该账号下每一把 Key 的硬停都清掉"
        );
    }

    /// 单次 403 不能把好 Key 钉死，硬停也必须能自己到期（§12.3）。
    ///
    /// 这条是"面板显示 Key 失效，但 Key 是好的"的根因回归：上游用 403 表达
    /// 分组停用/权限不足时，判定必须能被一次真实成功推翻，或者到点自动放行
    /// 一次试运行——否则这把 Key 已经被排除在抽签之外，那个"成功"永远不来。
    #[tokio::test(start_paused = true)]
    async fn a_single_denial_does_not_hard_stop_a_key_and_the_stop_expires() {
        let registry = Registry::new();
        let key = |name: &'static str| caller_with_key("acc", name, "tgt");

        // 一次判定：只算一次怀疑，Key 继续服务。
        registry
            .try_admit(key("key-a"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::KeyInvalid, None);
        assert!(
            registry.check(key("key-a"), Limits::default()).is_ok(),
            "偶发一次 403 不该把 Key 钉死"
        );

        // 再来一次：确认到位，硬停。
        registry
            .try_admit(key("key-a"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::KeyInvalid, None);
        assert_eq!(
            registry.check(key("key-a"), Limits::default()),
            Err(Unavailable::KeyInvalid)
        );

        // 自证窗口到期：放行一次真实请求去证明自己。
        tokio::time::advance(KEY_INVALID_PROBE_AFTER).await;
        assert!(
            registry.check(key("key-a"), Limits::default()).is_ok(),
            "窗口到期后必须允许一次自证，否则故障再也没有出口"
        );

        // 证明不了：确认计数仍在，立刻重新硬停。
        registry
            .try_admit(key("key-a"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::KeyInvalid, None);
        assert_eq!(
            registry.check(key("key-a"), Limits::default()),
            Err(Unavailable::KeyInvalid)
        );

        // 证明得了：自动恢复，且此后的偶发判定不叠加旧账。
        tokio::time::advance(KEY_INVALID_PROBE_AFTER).await;
        registry
            .try_admit(key("key-a"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::Success, None);
        assert!(
            registry.check(key("key-a"), Limits::default()).is_ok(),
            "一次真实成功必须清掉硬停（§12.3）"
        );
        registry
            .try_admit(key("key-a"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::KeyInvalid, None);
        assert!(
            registry.check(key("key-a"), Limits::default()).is_ok(),
            "计数必须从零开始，不能接着恢复前的旧账"
        );
    }

    /// 管理员可以只放行一把 Key，不必动同账号其他 Key 的熔断（§4.2.1）。
    #[tokio::test(start_paused = true)]
    async fn clearing_one_keys_faults_leaves_its_siblings_alone() {
        let registry = Registry::new();
        let key = |name: &'static str| caller_with_key("acc", name, "tgt");
        for name in ["key-a", "key-b"] {
            for _ in 0..KEY_INVALID_CONFIRMATIONS {
                registry
                    .try_admit(key(name), Limits::default(), 0)
                    .unwrap()
                    .settle(Outcome::KeyInvalid, None);
            }
        }

        registry.clear_key_faults("acc", "key-a");
        assert!(
            registry.check(key("key-a"), Limits::default()).is_ok(),
            "被清除的那把必须立刻可用"
        );
        assert_eq!(
            registry.check(key("key-b"), Limits::default()),
            Err(Unavailable::KeyInvalid),
            "同账号另一把 Key 的硬停不该被连带清掉"
        );
    }

    /// 一把 Key 额度耗尽同样只影响它自己（§4.2.1）。
    #[tokio::test(start_paused = true)]
    async fn an_exhausted_key_leaves_the_others_alone() {
        let registry = Registry::new();
        registry
            .try_admit(caller_with_key("acc", "key-a", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::QuotaExhausted { retry_after: None }, None);

        assert_eq!(
            registry.check(caller_with_key("acc", "key-a", "tgt"), Limits::default()),
            Err(Unavailable::QuotaExhausted)
        );
        assert!(
            registry
                .check(caller_with_key("acc", "key-b", "tgt"), Limits::default())
                .is_ok()
        );
    }

    /// 预算缩容之后，已发出的名额不能再被重复发放。
    ///
    /// 这是 Key 池最容易踩坏的一条：账号里每把 Key 都有自己的信号量，缩容必须
    /// 只回收空闲名额，否则"把并发从 100 改成 1"会变成"再发一轮 99 个名额"。
    #[tokio::test(start_paused = true)]
    async fn shrinking_a_budget_never_hands_out_the_same_slot_twice() {
        let budget = Budget::new();
        let limits = Limits {
            max_concurrency: Some(1),
            ..Limits::default()
        };
        budget.reconcile_capacity(limits.max_concurrency);
        let held = budget.try_acquire().unwrap();
        assert_eq!(budget.available(), 0);
        // 反复用同一个上限做校准：不能再放出名额。
        for _ in 0..3 {
            budget.reconcile_capacity(limits.max_concurrency);
            assert_eq!(budget.available(), 0, "重复校准不能凭空放名额");
        }
        drop(held);
        assert_eq!(budget.available(), 1);
    }

    /// 轮换掉一把 Key 之后，它留下的动态状态必须一起消失。
    ///
    /// 不清理的后果不是「多占一点内存」：表攒到上限后开始随机淘汰，被淘汰的可能
    /// 是**正在使用**的那把 Key，它的熔断与额度冷却跟着失效——已知坏的 Key
    /// 于是重新参与调度。
    #[tokio::test(start_paused = true)]
    async fn rotating_a_key_drops_its_stale_health_state() {
        let registry = Registry::new();
        let bad = crate::credential::credential_id("acc", "old-digest");
        // 连续确认两次才真正硬停（`KEY_INVALID_CONFIRMATIONS`）。
        for _ in 0..2 {
            registry
                .key(&bad)
                .confirm_invalid(tokio::time::Instant::now());
        }
        assert!(
            registry.key(&bad).key_invalid(),
            "前置条件：这把 Key 是坏的"
        );

        let accounts = vec!["acc".to_string()];
        let targets: Vec<String> = Vec::new();

        // 清理时把存活 Key 集合传成空：旧摘要不在池里了。
        registry.retain_with_keys(&accounts, &targets, Some(&[]));

        // 取同一 id 时应当拿到一个全新的、干净的状态。
        assert!(
            !registry.key(&bad).key_invalid(),
            "轮换掉的 Key 不能把旧的失效状态带回来"
        );
    }

    /// Key 级并发上限独立生效：一把 Key 满了，另一把照常接（§17.1）。
    ///
    /// 三级门限是"账号 → Key → 目标"逐级收紧。这里刻意让**目标**宽松、只让 Key
    /// 收紧，才能验证账号内多把 Key 之间额度互不侵占；三个维度混在一个用例里
    /// 会先被上一层挡住，测不出 Key 级的独立性。
    #[tokio::test(start_paused = true)]
    async fn key_level_concurrency_is_enforced_per_key() {
        let registry = Registry::new();
        let key_slots = |slots: u32| AdmissionLimits {
            key: Limits {
                max_concurrency: Some(slots),
                ..Limits::default()
            },
            ..AdmissionLimits::default()
        };
        let _held = registry
            .try_admit(caller_with_key("acc", "key-a", "tgt-1"), key_slots(1), 0)
            .unwrap();

        // 同一把 Key、另一个目标：Key 级额度是跨目标的，仍然满。
        assert_eq!(
            registry
                .try_admit(caller_with_key("acc", "key-a", "tgt-2"), key_slots(1), 0)
                .err(),
            Some(Unavailable::ConcurrencyFull),
            "同一把 Key 的并发额度在它的所有目标之间共享"
        );
        // 换一把 Key、同一个目标：这把 Key 有自己的额度。
        assert!(
            registry
                .try_admit(caller_with_key("acc", "key-b", "tgt-2"), key_slots(1), 0)
                .is_ok(),
            "另一把 Key 必须有自己的并发额度"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn quota_exhaustion_honours_the_upstream_recovery_time() {
        let registry = Registry::new();
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(
                Outcome::QuotaExhausted {
                    retry_after: Some(Duration::from_secs(30)),
                },
                None,
            );
        assert_eq!(
            registry.check(caller("acc", "tgt"), Limits::default()),
            Err(Unavailable::QuotaExhausted)
        );

        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn quota_half_open_is_reserved_only_by_real_admission() {
        let registry = Registry::new();
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(
                Outcome::QuotaExhausted {
                    retry_after: Some(Duration::from_secs(30)),
                },
                None,
            );
        tokio::time::advance(Duration::from_secs(31)).await;

        // 资格检查不能提前占用账号级半开名额，否则后面的真实准入会被自己挡住。
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );
        let trial = registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .expect("半开恢复应允许一个真实试运行请求");
        assert_eq!(
            registry.check(caller("acc", "tgt"), Limits::default()),
            Err(Unavailable::QuotaExhausted)
        );

        // 取消试运行后，账号级和目标级半开名额都必须归还。
        drop(trial);
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_before_upstream_refunds_rpm_and_tpm() {
        let registry = Registry::new();
        let limits = Limits {
            rpm: Some(1),
            tpm: Some(100),
            ..Limits::default()
        };
        registry
            .try_admit(caller("acc", "tgt"), limits, 50)
            .unwrap()
            .cancel_before_upstream();

        // 终检失败或请求被取消在发往上游前发生时，不应吞掉本次限流预算。
        assert!(registry.try_admit(caller("acc", "tgt"), limits, 50).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_429_with_retry_after_cools_for_exactly_that_long() {
        let registry = Registry::new();
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(
                Outcome::RateLimited {
                    retry_after: Some(Duration::from_secs(12)),
                },
                None,
            );
        tokio::time::advance(Duration::from_secs(11)).await;
        assert_eq!(
            registry.check(caller("acc", "tgt"), Limits::default()),
            Err(Unavailable::Cooling)
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_isolated_429_without_retry_after_only_switches() {
        let registry = Registry::new();
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::RateLimited { retry_after: None }, None);
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok(),
            "一次没带恢复时间的 429 只该触发本次切换"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_is_capped_and_released_on_drop() {
        let registry = Registry::new();
        let first = registry
            .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
            .unwrap();
        assert_eq!(
            registry
                .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
                .err(),
            Some(Unavailable::ConcurrencyFull)
        );
        assert!(
            Unavailable::ConcurrencyFull.is_queueable(),
            "并发满是「忙」不是「坏」，应当允许排队"
        );

        drop(first);
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn raising_and_lowering_the_concurrency_cap_takes_effect() {
        let registry = Registry::new();
        let held = registry
            .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
            .unwrap();
        // 提高上限立即生效。
        let second = registry
            .try_admit(caller("acc", "tgt"), limits(Some(3)), 0)
            .unwrap();
        let third = registry
            .try_admit(caller("acc", "tgt"), limits(Some(3)), 0)
            .unwrap();
        assert_eq!(
            registry
                .try_admit(caller("acc", "tgt"), limits(Some(3)), 0)
                .err(),
            Some(Unavailable::ConcurrencyFull)
        );

        // 降低上限：在途请求不被打断，归还后名额才被真正收回。
        drop(second);
        drop(third);
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
                .is_err()
        );
        drop(held);
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
                .is_ok()
        );
    }

    /// 目标已配满时，**准入**必须拒绝（不能等只读的资格检查来拦）。
    ///
    /// 准入是热路径，它自己就是那道闸门：调用方传 `Limits::default()`（"对并发
    /// 没意见"）时，必须沿用已经校准好的上限，而不是把它当成"不限"放行。
    #[tokio::test(start_paused = true)]
    async fn admission_honours_an_already_calibrated_target_cap() {
        let registry = Registry::new();
        let one_slot = Limits {
            max_concurrency: Some(1),
            ..Limits::default()
        };
        let _held = registry
            .try_admit(caller("acc", "tgt"), one_slot, 0)
            .unwrap();

        assert_eq!(
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .err(),
            Some(Unavailable::ConcurrencyFull),
            "调用方没提并发时也要沿用已校准的上限"
        );
    }

    /// 目标级满载必须被资格检查看到（§13.6）。
    ///
    /// 这条曾经被打破：资格检查路径上不校准容量，于是"目标已经满载"在检查看来
    /// 是"1<<20 个名额全空"，排队与限流一起失效。
    #[tokio::test(start_paused = true)]
    async fn a_full_target_reports_concurrency_full() {
        let registry = Registry::new();
        let one_slot = Limits {
            max_concurrency: Some(1),
            ..Limits::default()
        };
        let _held = registry
            .try_admit(caller("acc", "tgt"), one_slot, 0)
            .unwrap();

        assert_eq!(
            registry.check(caller("acc", "tgt"), one_slot),
            Err(Unavailable::ConcurrencyFull),
            "占住唯一名额之后，检查必须报满载"
        );
        assert!(
            Unavailable::ConcurrencyFull.is_queueable(),
            "满载是\"忙\"，必须可排队"
        );
    }

    /// 并发准入时容量校准不能重复发放名额。
    ///
    /// 校准是"把额定容量改到配置值"，多线程同时进来也必须收敛到同一个数字；
    /// 这是 Key 池里每把 Key 各有一个信号量之后最容易踩坏的地方（§17.1）。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_capacity_reconciliation_does_not_duplicate_permits() {
        let registry = Arc::new(Registry::new());
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), limits(Some(1)), 0)
                .is_ok()
        );

        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let registry = Arc::clone(&registry);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                // 每一次都真的走准入路径：校准正是发生在这里。
                registry
                    .try_admit(caller("acc", "tgt"), limits(Some(8)), 0)
                    .map(|admission| admission.cancel_before_upstream())
            }));
        }
        for task in tasks {
            assert!(task.await.unwrap().is_ok());
        }

        assert_eq!(
            registry
                .capacity(caller("acc", "tgt"), limits(Some(8)))
                .target
                .expect("target 名额应当存在")
                .available_permits(),
            8,
            "反复校准必须恰好收敛到配置的 8，而不是越加越多"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rpm_blocks_within_the_window_and_recovers_after_it() {
        let registry = Registry::new();
        let capped = Limits {
            rpm: Some(2),
            ..Limits::default()
        };
        for _ in 0..2 {
            registry
                .try_admit(caller("acc", "tgt"), capped, 0)
                .unwrap()
                .settle(Outcome::Success, None);
        }
        assert_eq!(
            registry.try_admit(caller("acc", "tgt"), capped, 0).err(),
            Some(Unavailable::RateLimited)
        );

        tokio::time::advance(RATE_WINDOW * 2 + Duration::from_secs(1)).await;
        assert!(registry.try_admit(caller("acc", "tgt"), capped, 0).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn tpm_reservations_are_refunded_by_the_real_usage() {
        let registry = Registry::new();
        let capped = Limits {
            tpm: Some(1_000),
            ..Limits::default()
        };
        // 保守估算预留 900，实际只用了 100：差额必须还回窗口，否则一次
        // 大幅高估就能把整分钟的额度锁死。
        registry
            .try_admit(caller("acc", "tgt"), capped, 900)
            .unwrap()
            .settle(Outcome::Success, Some(100));
        assert!(
            registry
                .try_admit(caller("acc", "tgt"), capped, 800)
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_admission_does_not_consume_rate_budget() {
        let registry = Registry::new();
        let capped = Limits {
            rpm: Some(10),
            max_concurrency: Some(1),
            ..Limits::default()
        };
        let held = registry.try_admit(caller("acc", "tgt"), capped, 0).unwrap();
        for _ in 0..20 {
            assert_eq!(
                registry.try_admit(caller("acc", "tgt"), capped, 0).err(),
                Some(Unavailable::ConcurrencyFull)
            );
        }
        drop(held);
        // 被并发挡回的 20 次不能悄悄吃掉 RPM 额度。
        for _ in 0..9 {
            registry
                .try_admit(caller("acc", "tgt"), capped, 0)
                .unwrap()
                .settle(Outcome::Success, None);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stale_entries_are_dropped_when_the_configuration_changes() {
        let registry = Registry::new();
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle(Outcome::Fault, None);
        registry.retain(&[], &[]);
        assert_eq!(registry.targets.read().unwrap().len(), 0);
        assert_eq!(registry.accounts.read().unwrap().len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn structural_fault_trips_in_two_strikes_and_escalates_up_to_one_hour() {
        let registry = Registry::new();
        // 首次 404/403 仅记诊断不直接熔断
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle_with_diag(
                Outcome::StructuralFault,
                None,
                Some("upstream_error"),
                Some(404),
            );
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );

        // 连续第 2 次直接进入 60s 结构性冷却，并保留最近故障诊断
        registry
            .try_admit(caller("acc", "tgt"), Limits::default(), 0)
            .unwrap()
            .settle_with_diag(
                Outcome::StructuralFault,
                None,
                Some("upstream_error"),
                Some(404),
            );
        assert_eq!(
            registry.check(caller("acc", "tgt"), Limits::default()),
            Err(Unavailable::Cooling)
        );
        let state = registry.target("tgt");
        let rem = state.cooldown_remaining(Instant::now()).unwrap();
        assert!(rem >= Duration::from_secs(59) && rem <= Duration::from_secs(60));
        let diag = state.diagnostics();
        assert_eq!(diag.last_upstream_status, Some(404));
        assert_eq!(diag.last_error_code.as_deref(), Some("upstream_error"));
        assert_eq!(diag.cooldown_level, 1);

        // 冷却到期后半开探活仍报 StructuralFault，退避翻倍至 180s -> 540s -> 1620s -> 3600s 封顶
        for expected in [180u64, 540, 1620, 3600, 3600] {
            tokio::time::advance(Duration::from_secs(3700)).await;
            registry
                .try_admit(caller("acc", "tgt"), Limits::default(), 0)
                .unwrap()
                .settle_with_diag(
                    Outcome::StructuralFault,
                    None,
                    Some("upstream_error"),
                    Some(403),
                );
            assert_eq!(
                registry.check(caller("acc", "tgt"), Limits::default()),
                Err(Unavailable::Cooling)
            );
            let rem = state.cooldown_remaining(Instant::now()).unwrap();
            assert!(
                rem >= Duration::from_secs(expected - 1) && rem <= Duration::from_secs(expected),
                "expected ~{expected}s cooldown, got {rem:?}"
            );
        }

        // 手动清除目标故障后立即恢复可用
        registry.clear_target_faults("tgt");
        assert!(
            registry
                .check(caller("acc", "tgt"), Limits::default())
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn multi_key_rate_limit_isolates_only_the_throttled_key() {
        let registry = Registry::new();
        let key_a = caller_with_key("acc", "key-a", "tgt");
        let key_b = caller_with_key("acc", "key-b", "tgt");

        registry
            .try_admit(key_a, Limits::default(), 0)
            .unwrap()
            .with_shared_key(true)
            .settle_with_diag(
                Outcome::RateLimited {
                    retry_after: Some(Duration::from_secs(45)),
                },
                None,
                Some("rate_limited"),
                Some(429),
            );

        // 触发 429 的 key-a 进入额度冷却，但目标熔断器保持关闭，同账号 key-b 可继续服务
        assert_eq!(
            registry.check(key_a, Limits::default()),
            Err(Unavailable::QuotaExhausted)
        );
        assert!(
            registry.check(key_b, Limits::default()).is_ok(),
            "多 Key 账号的 429 不得污染目标级熔断从而拖垮其他健康 Key"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn key_invalid_probe_allows_only_a_single_flight_after_window() {
        let registry = Registry::new();
        let key_a = caller_with_key("acc", "key-a", "tgt");

        for _ in 0..KEY_INVALID_CONFIRMATIONS {
            registry
                .try_admit(key_a, Limits::default(), 0)
                .unwrap()
                .settle(Outcome::KeyInvalid, None);
        }
        assert_eq!(
            registry.check(key_a, Limits::default()),
            Err(Unavailable::KeyInvalid)
        );

        // 到达自证窗口后，仅允许单飞探测，避免高并发惊群同时打向上游
        tokio::time::advance(KEY_INVALID_PROBE_AFTER).await;
        let first_probe = registry
            .try_admit(key_a, Limits::default(), 0)
            .expect("第一个到期请求应当拿到单飞探活名额");
        assert_eq!(
            registry.try_admit(key_a, Limits::default(), 0).err(),
            Some(Unavailable::KeyInvalid),
            "探活在途期间其余并发请求不得同时穿透"
        );
        first_probe.settle(Outcome::Success, None);
        assert!(registry.check(key_a, Limits::default()).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn emergency_probe_allows_single_flight_recovery_during_deep_transient_cooldown() {
        let registry = Registry::new();
        let c = caller("acc", "tgt");
        let c2 = caller("acc2", "tgt2");

        // 两个目标均推入深度冷却（> 30s）：10s -> 20s -> 40s -> 80s
        for target_caller in [c, c2] {
            for _ in 0..CONSECUTIVE_TRIP {
                registry
                    .try_admit(target_caller, Limits::default(), 0)
                    .unwrap()
                    .settle(Outcome::Fault, None);
            }
        }
        for _ in 0..3 {
            let rem = registry
                .target("tgt")
                .cooldown_remaining(Instant::now())
                .unwrap();
            tokio::time::advance(rem + Duration::from_secs(1)).await;
            for target_caller in [c, c2] {
                registry
                    .try_admit(target_caller, Limits::default(), 0)
                    .unwrap()
                    .settle(Outcome::Fault, None);
            }
        }
        let initial_level = registry.target("tgt").diagnostics().cooldown_level;
        assert!(
            registry
                .target("tgt")
                .cooldown_remaining(Instant::now())
                .unwrap()
                > ALL_COOLING_PROBE_MIN_REMAINING
        );
        // 刚进冷却未满 20s 间隔时拒绝紧急探活
        assert!(!registry.target("tgt").can_emergency_probe(Instant::now()));

        // 满 20s 后同一逻辑模型池（pool-1）仅允许单飞放行 1 个探活请求（跨目标也受池锁保护）
        tokio::time::advance(ALL_COOLING_PROBE_INTERVAL).await;
        assert!(registry.target("tgt").can_emergency_probe(Instant::now()));
        assert!(registry.can_emergency_probe_pool("pool-1", Instant::now()));
        let probe1 = registry
            .try_admit_emergency_probe("pool-1", c, Limits::default(), 0)
            .expect("满探活间隔应放行第一个单飞紧急探活");
        assert!(
            !registry.can_emergency_probe_pool("pool-1", Instant::now()),
            "池级紧急探活在途时同池不可再发起第二次探活"
        );
        assert_eq!(
            registry
                .try_admit_emergency_probe("pool-1", c2, Limits::default(), 0)
                .err(),
            Some(Unavailable::Cooling),
            "同池另一个冷却目标在 20s 单飞窗口内也不得穿透"
        );
        // 探活失败：释放半开与池在途占用，不叠加抬升冷却级别，且下一个 20s 内池与目标均不重复探活
        probe1.settle(Outcome::Fault, None);
        assert_eq!(
            registry.target("tgt").diagnostics().cooldown_level,
            initial_level
        );
        assert!(!registry.target("tgt").can_emergency_probe(Instant::now()));
        assert!(!registry.can_emergency_probe_pool("pool-1", Instant::now()));

        // 再过 20s 上游恢复，一次紧急探活成功立即清零冷却与池锁
        tokio::time::advance(ALL_COOLING_PROBE_INTERVAL).await;
        let probe2 = registry
            .try_admit_emergency_probe("pool-1", c, Limits::default(), 0)
            .expect("下一个探活窗口应再次允许单飞探活");
        probe2.settle(Outcome::Success, None);
        assert!(registry.check(c, Limits::default()).is_ok());
        assert!(registry.can_emergency_probe_pool("pool-1", Instant::now()));

        // 显式 429 Retry-After 冷却不得被提前紧急探活穿透
        registry.try_admit(c, Limits::default(), 0).unwrap().settle(
            Outcome::RateLimited {
                retry_after: Some(Duration::from_secs(120)),
            },
            None,
        );
        tokio::time::advance(ALL_COOLING_PROBE_INTERVAL).await;
        assert!(!registry.target("tgt").can_emergency_probe(Instant::now()));
    }

    #[tokio::test(start_paused = true)]
    async fn service_retry_window_is_bounded_and_does_not_pause_sibling_models() {
        let registry = Registry::new();
        let c = caller("service", "current");
        let limits = Limits::default();
        let now = Instant::now();
        registry.try_admit(c, limits, 0).unwrap().settle(
            Outcome::ServiceUnavailable {
                retry_after: Duration::from_secs(86400),
            },
            None,
        );
        assert!(registry.check(caller("service", "other"), limits).is_ok());
        tokio::time::advance(ALL_COOLING_PROBE_INTERVAL).await;
        assert!(
            !registry
                .target("current")
                .can_emergency_probe(Instant::now())
        );
        let mut fallback = registry.try_admit_fallback_probe(c, limits, 0).unwrap();
        assert_eq!(
            fallback.check_fallback_route(Endpoint::Messages, false, || panic!(
                "冷却期间无需解析转换计划"
            )),
            Err((now + COOLDOWN_CAP, ProbeDelay::ServiceUnavailable))
        );
        fallback.cancel_before_upstream();
        tokio::time::advance(COOLDOWN_CAP - ALL_COOLING_PROBE_INTERVAL).await;
        let trial = registry.try_admit(c, limits, 0).unwrap();
        assert!(trial.is_half_open());
        trial.settle(Outcome::Success, None);
        assert_eq!(registry.check(c, limits), Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_route_refusal_throttles_only_the_same_fallback_until_recovery() {
        let registry = Registry::new();
        let c = caller("acc", "tgt");
        let limits = Limits::default();
        let route = Endpoint::Responses;
        let native = || [Some(route), None];
        let converted = [Some(route), Some(Endpoint::ChatCompletions)];
        let probe = || registry.try_admit_fallback_probe(c, limits, 0).unwrap();
        for _ in 0..STRUCTURAL_TRIP {
            registry.try_admit(c, limits, 0).unwrap().settle_with_diag(
                Outcome::StructuralFault,
                None,
                None,
                Some(404),
            );
        }
        // 短暂 503 不应触发路由限频。随后第一次 405 兜底拒绝才计入。
        let mut transient = probe();
        transient
            .check_fallback_route(route, false, native)
            .unwrap();
        transient.settle_with_diag(Outcome::Fault, None, None, Some(503));
        let mut first = probe();
        first.check_fallback_route(route, false, native).unwrap();
        first.settle_with_diag(Outcome::StructuralFault, None, None, Some(405));

        let mut repeated = probe();
        assert_eq!(
            repeated.check_fallback_route(route, false, native),
            Err((
                Instant::now() + ALL_COOLING_PROBE_INTERVAL,
                ProbeDelay::RejectedRoute
            ))
        );
        repeated.cancel_before_upstream();
        for (entry, plan) in [(route, converted), (Endpoint::Messages, native())] {
            let mut different = probe();
            different
                .check_fallback_route(entry, false, || plan)
                .unwrap();
            different.cancel_before_upstream();
        }
        let mut shared = probe().with_shared_key(true);
        shared
            .check_fallback_route(route, false, || panic!("多 Key 不应解析转换计划"))
            .unwrap();
        shared.cancel_before_upstream();

        tokio::time::advance(ALL_COOLING_PROBE_INTERVAL).await;
        let mut recovered = probe();
        recovered
            .check_fallback_route(route, false, native)
            .unwrap();
        recovered.settle(Outcome::Success, None);
        assert_eq!(registry.check(c, limits), Ok(()));
        assert_eq!(registry.target("tgt").inflight(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn model_outage_delay_is_scoped_to_the_same_probe_and_capped_by_cooldown() {
        let registry = Registry::new();
        let c = caller("acc", "tgt");
        let target = registry.target("tgt");
        let admit = || registry.try_admit(c, Limits::default(), 0).unwrap();
        let probe = || {
            registry
                .try_admit_fallback_probe(c, Limits::default(), 0)
                .unwrap()
        };
        let route = Endpoint::ChatCompletions;
        let native = || [Some(route), None];
        for _ in 0..CONSECUTIVE_TRIP {
            admit().settle(Outcome::ModelOutage, None);
        }
        let mut early = probe();
        early
            .check_fallback_route(route, true, || panic!("首次冷却允许直接试探"))
            .unwrap();
        early.settle(Outcome::ModelOutage, None);
        tokio::time::advance(target.cooldown_remaining(Instant::now()).unwrap()).await;
        admit().settle(Outcome::ModelOutage, None);
        let left = target.cooldown_remaining(Instant::now()).unwrap();
        tokio::time::advance(left - Duration::from_secs(2)).await;
        let mut unknown = probe();
        unknown.check_fallback_route(route, true, native).unwrap();
        unknown.settle_with_diag(Outcome::Fault, None, Some("upstream_exhausted"), Some(400));
        let mut first = probe();
        first.check_fallback_route(route, true, native).unwrap();
        first.settle_with_diag(
            Outcome::ModelOutage,
            None,
            Some("upstream_exhausted"),
            Some(400),
        );
        let until = Instant::now() + Duration::from_secs(2);
        for _ in 0..2 {
            let mut same = probe();
            assert_eq!(
                same.check_fallback_route(route, true, native),
                Err((until, ProbeDelay::ModelOutage))
            );
            same.cancel_before_upstream();
            tokio::time::advance(Duration::from_millis(300)).await;
        }
        let mut shared = probe().with_shared_key(true);
        shared
            .check_fallback_route(route, true, || panic!("多 Key 不限频"))
            .unwrap();
        shared.cancel_before_upstream();
        let mut other = probe();
        other
            .check_fallback_route(route, false, || panic!("不同类型请求不共用等待窗口"))
            .unwrap();
        other.cancel_before_upstream();
        for (entry, plan) in [
            (Endpoint::Responses, native()),
            (route, [Some(route), Some(Endpoint::Responses)]),
        ] {
            let mut other = probe();
            other.check_fallback_route(entry, true, || plan).unwrap();
            other.cancel_before_upstream();
        }
        assert_eq!(target.inflight(), 0);
        tokio::time::advance(until - Instant::now()).await;
        let trial = admit();
        assert!(trial.is_half_open());
        trial.settle(Outcome::Success, None);
        assert_eq!(registry.check(c, Limits::default()), Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn alternating_fallback_routes_keep_independent_wait_times() {
        let registry = Registry::new();
        let c = caller("acc", "model");
        let normal = || registry.try_admit(c, Limits::default(), 0).unwrap();
        let probe = || {
            registry
                .try_admit_fallback_probe(c, Limits::default(), 0)
                .unwrap()
        };
        let a = Endpoint::ChatCompletions;
        let b = Endpoint::Responses;
        for _ in 0..CONSECUTIVE_TRIP {
            normal().settle(Outcome::ModelOutage, None);
        }
        tokio::time::advance(Duration::from_secs(11)).await;
        normal().settle(Outcome::ModelOutage, None);
        let start = Instant::now();
        for endpoint in [a, b] {
            let mut first = probe();
            first
                .check_fallback_route(endpoint, true, || [Some(endpoint), None])
                .unwrap();
            first.settle_with_diag(
                Outcome::ModelOutage,
                None,
                Some("upstream_exhausted"),
                Some(400),
            );
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        for (endpoint, seconds) in [(a, 5), (b, 6)] {
            let mut held = probe();
            assert_eq!(
                held.check_fallback_route(endpoint, true, || [Some(endpoint), None]),
                Err((
                    start + Duration::from_secs(seconds),
                    ProbeDelay::ModelOutage
                ))
            );
            held.cancel_before_upstream();
        }
        tokio::time::advance(Duration::from_secs(3)).await;
        let mut still_held = probe();
        assert!(
            still_held
                .check_fallback_route(b, true, || [Some(b), None])
                .is_err()
        );
        still_held.cancel_before_upstream();
        let mut clear = probe();
        clear
            .check_fallback_route(a, true, || [Some(a), None])
            .unwrap();
        clear.settle(Outcome::Success, None);
        assert_eq!(registry.check(c, Limits::default()), Ok(()));
        assert_eq!(registry.target("model").inflight(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn old_or_unconfirmed_failures_cannot_arm_an_outage_delay() {
        let registry = Registry::new();
        let c = caller("acc", "tgt");
        let route = Endpoint::ChatCompletions;
        let probe = || {
            registry
                .try_admit_fallback_probe(c, Limits::default(), 0)
                .unwrap()
        };
        let trip = |kind| {
            registry
                .try_admit(c, Limits::default(), 0)
                .unwrap()
                .settle(kind, None)
        };
        for _ in 0..CONSECUTIVE_TRIP {
            trip(Outcome::Fault)
        }
        tokio::time::advance(Duration::from_secs(11)).await;
        trip(Outcome::Fault);
        let mut unrelated = probe();
        unrelated
            .check_fallback_route(route, true, || panic!("普通故障不启用模型退避"))
            .unwrap();
        unrelated.settle(Outcome::ModelOutage, None);
        tokio::time::advance(Duration::from_secs(21)).await;
        trip(Outcome::ModelOutage);
        let mut old = probe();
        old.check_fallback_route(route, true, || [Some(route), None])
            .unwrap();
        registry.clear_target_faults("tgt");
        old.settle_with_diag(
            Outcome::ModelOutage,
            None,
            Some("upstream_exhausted"),
            Some(400),
        );
        let diag = registry.target("tgt").diagnostics();
        assert_eq!(diag.last_upstream_status, None);
        assert_eq!(diag.last_error_code, None);
        assert_eq!(diag.last_error_at, None);
        assert_eq!(registry.check(c, Limits::default()), Ok(()));
        assert_eq!(registry.target("tgt").inflight(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_probe_bypasses_all_health_gates_and_heals_on_success() {
        let registry = Registry::new();
        let c = Caller {
            account_id: "acc",
            key_id: Some("k1"),
            target_id: "tgt",
        };

        // 1. 将目标打入结构性 403 冷却（2 次即熔断，60s 冷却）
        for _ in 0..STRUCTURAL_TRIP {
            registry
                .try_admit(c, Limits::default(), 0)
                .unwrap()
                .settle(Outcome::StructuralFault, None);
        }
        let level_before = registry.target("tgt").diagnostics().cooldown_level;
        assert_eq!(
            registry.check(c, Limits::default()),
            Err(Unavailable::Cooling)
        );

        // 2. 同时给 Key 打上 KeyInvalid + QuotaExhausted，模拟多重健康异常
        for _ in 0..KEY_INVALID_CONFIRMATIONS {
            let adm = registry
                .try_admit_fallback_probe(c, Limits::default(), 0)
                .unwrap();
            // 此时 Key 尚未失效（bypassed_key_invalid = false），KeyInvalid 会正常累加确认次数
            adm.settle(Outcome::KeyInvalid, None);
        }
        assert!(
            registry
                .key(&crate::credential::credential_id("acc", "k1"))
                .key_invalid()
        );
        // 常规准入被彻底挡住
        assert_eq!(
            registry.try_admit(c, Limits::default(), 0).err(),
            Some(Unavailable::KeyInvalid)
        );

        // 3. 兜底试探可以穿透所有动态健康熔断，但仍受并发上限约束
        let one_slot = Limits {
            max_concurrency: Some(1),
            ..Limits::default()
        };
        let probe_fail = registry
            .try_admit_fallback_probe(c, one_slot, 0)
            .expect("兜底试探应穿透结构性 403 与 KeyInvalid 门限");
        assert_eq!(
            registry.try_admit_fallback_probe(c, one_slot, 0).err(),
            Some(Unavailable::ConcurrencyFull),
            "兜底试探不得绕过并发硬上限"
        );
        // 兜底试探再次失败：不得叠加抬升已有冷却级别
        probe_fail.settle(Outcome::StructuralFault, None);
        assert_eq!(
            registry.target("tgt").diagnostics().cooldown_level,
            level_before,
            "绕过冷却的兜底试探失败时不得叠加冷却级别"
        );

        // 4. 兜底试探一旦成功，立即治愈目标熔断与 KeyInvalid
        let probe_ok = registry
            .try_admit_fallback_probe(c, Limits::default(), 0)
            .unwrap();
        probe_ok.settle(Outcome::Success, None);
        assert_eq!(
            registry.check(c, Limits::default()),
            Ok(()),
            "兜底试探成功后必须立即恢复健康调度状态"
        );
        assert!(
            !registry
                .key(&crate::credential::credential_id("acc", "k1"))
                .key_invalid()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn check_reports_target_cooling_even_when_key_concurrency_is_full() {
        let registry = Registry::new();
        let c = Caller {
            account_id: "acc",
            key_id: Some("k1"),
            target_id: "tgt",
        };
        let key_one_slot = AdmissionLimits {
            key: Limits {
                max_concurrency: Some(1),
                ..Limits::default()
            },
            ..AdmissionLimits::default()
        };

        // 1. 占住 Key 唯一并发槽位
        let _held = registry.try_admit(c, key_one_slot, 0).unwrap();
        assert_eq!(
            registry.check(c, key_one_slot),
            Err(Unavailable::ConcurrencyFull)
        );

        // 2. 通过兜底通道把目标打进结构性 403 冷却（在 Key 仍满载的同时模拟目标熔断）
        let c_no_key_limit = Caller {
            account_id: "acc",
            key_id: Some("k2"),
            target_id: "tgt",
        };
        for _ in 0..STRUCTURAL_TRIP {
            registry
                .try_admit(c_no_key_limit, Limits::default(), 0)
                .unwrap()
                .settle(Outcome::StructuralFault, None);
        }

        // 3. check("k1") 必须优先报 Cooling 而非被 ConcurrencyFull 掩盖
        assert_eq!(
            registry.check(c, key_one_slot),
            Err(Unavailable::Cooling),
            "Key 并发满时不得掩盖目标级 Cooling 状态"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stale_generation_half_open_release_never_clears_newer_probe_slot() {
        let registry = Registry::new();
        let c = caller("acc", "tgt");

        // 1. 先打进常规冷却（10s），等待到期后由 A 拿到第一代 half_open 名额
        for _ in 0..CONSECUTIVE_TRIP {
            registry
                .try_admit(c, Limits::default(), 0)
                .unwrap()
                .settle(Outcome::Fault, None);
        }
        let rem1 = registry
            .target("tgt")
            .cooldown_remaining(Instant::now())
            .unwrap();
        tokio::time::advance(rem1 + Duration::from_secs(1)).await;
        let a_old_half_open = registry.try_admit(c, Limits::default(), 0).unwrap();
        assert!(a_old_half_open.is_half_open());

        // 2. 兜底请求 B 成功治愈，随后 C 触发新一代冷却并由 D 拿到新一代 half_open 名额
        let b_fallback = registry
            .try_admit_fallback_probe(c, Limits::default(), 0)
            .unwrap();
        b_fallback.settle(Outcome::Success, None);

        registry.try_admit(c, Limits::default(), 0).unwrap().settle(
            Outcome::RateLimited {
                retry_after: Some(Duration::from_secs(10)),
            },
            None,
        );
        tokio::time::advance(Duration::from_secs(11)).await;
        let _d_new_half_open = registry.try_admit(c, Limits::default(), 0).unwrap();
        assert_eq!(
            registry.check(c, Limits::default()),
            Err(Unavailable::Cooling),
            "D 持有新一代半开名额期间应拒绝并发请求"
        );

        // 3. 此时旧请求 A 以 Fault（或 Drop）结算：因 target_generation 已变，绝不能清掉 D 的名额
        a_old_half_open.settle(Outcome::Fault, None);
        assert_eq!(
            registry.check(c, Limits::default()),
            Err(Unavailable::Cooling),
            "旧代半开结算不得清掉新一代半开占位"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn quota_exhausted_with_key_releases_account_half_open_slot() {
        let registry = Registry::new();
        let no_key_caller = caller("acc", "tgt");
        let with_key = Caller {
            account_id: "acc",
            key_id: Some("k1"),
            target_id: "tgt",
        };
        let with_key_2 = Caller {
            account_id: "acc",
            key_id: Some("k2"),
            target_id: "tgt",
        };

        // 1. 先让账号级 quota 冷却（10s），并让 k1 失效
        registry
            .try_admit(no_key_caller, Limits::default(), 0)
            .unwrap()
            .settle(
                Outcome::QuotaExhausted {
                    retry_after: Some(Duration::from_secs(10)),
                },
                None,
            );
        for _ in 0..KEY_INVALID_CONFIRMATIONS {
            registry
                .try_admit_fallback_probe(with_key, Limits::default(), 0)
                .unwrap()
                .settle(Outcome::KeyInvalid, None);
        }

        // 2. 账号级冷却到期进入半开可用状态；兜底带着失效 k1 准入，占下账号级半开名额
        tokio::time::advance(Duration::from_secs(11)).await;
        let probe = registry
            .try_admit_fallback_probe(with_key, Limits::default(), 0)
            .unwrap();
        // 结算为 QuotaExhausted（落到 k1 上）：必须释放账号级半开名额
        probe.settle(Outcome::QuotaExhausted { retry_after: None }, None);

        // 3. 另一把健康的 Key k2 此时应能正常通过账号级半开检查与准入
        assert_eq!(
            registry.check(with_key_2, Limits::default()),
            Ok(()),
            "Key 级 QuotaExhausted 结算后必须归还账号级半开名额"
        );
    }
}
