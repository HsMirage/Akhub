//! 进程共享状态、后台任务与优雅关闭（§19.1、§22、§25.3）。

pub mod live_stats;
pub mod recorder;
pub mod supervisor;
pub mod tasks;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};

use crate::auth::session::SessionStore;
use crate::config::ConfigService;
use crate::credential::CredentialPool;
use crate::health;
use crate::multiplier;
use crate::routing::{queue, score, sticky};
use crate::security::{Cipher, KeyDigest};
use crate::storage::Store;
use crate::storage::store::OverviewStats;
use crate::upstream::UpstreamClient;
use crate::upstream::evidence::Evidence;

pub use recorder::RequestRecorder;

/// 系统设置。第一期只保留 §6.7 中真正需要的几项。
#[derive(Debug, Clone)]
pub struct Settings {
    /// 非流式请求总超时；流式请求仅约束排队到首个语义事件的阶段。
    pub request_timeout: Duration,
    /// 推理流提交后连续无数据的等待上限；收到数据后重新计时。
    pub stream_idle_timeout: Duration,
    /// 首个语义事件到达前，最多为"保留切换机会"攥着响应头多久（§13.4 修订）。
    ///
    /// 超时后立刻交出响应头并改用带心跳的转发：继续零字节会让 CDN 把"源站
    /// 不响应"判成事实（Cloudflare 约 100 秒后回 524）。代价是这次尝试不再可切换。
    pub first_content_grace: Duration,
    /// 首字之前及流中静默期向下游发 SSE 注释心跳的间隔（§13.4 修订）。
    ///
    /// 必须明显小于最窄的那一层 CDN/代理超时。Cloudflare 的源站响应超时约 100 秒，
    /// 5 秒的心跳留了两个数量级的余量，同时对 SSE 流量可以忽略不计。
    pub keep_alive_interval: Duration,
    /// 单请求体上限，超过返回 `413 request_too_large`（§17.3）。
    pub max_request_bytes: usize,
    /// 请求元数据保留天数；0 表示不新增历史明细（§24.2）。
    pub retention_days: u32,
    /// Responses 状态链保留天数（§15.2）。0 表示不保存可重放正文，
    /// 只保留完成原生生命周期所需的最小定位映射。
    pub response_state_days: u32,
    /// 客户端断开后继续读完上游流的时间上限；0 表示立刻放弃（§26.3 修订）。
    ///
    /// 断开只是下游不要了，上游仍在生成并把真实用量记进它自己的账本。给一小段
    /// 时间把剩余字节读完，我们才拿得到与上游一致的 usage；给 0 就退回"断开即
    /// 结算"，记录页只能显示估算值。
    pub client_gone_drain: Duration,
    /// 在途请求在关闭时的最长完成时间（§25.3）。
    pub shutdown_grace: Duration,
    /// 自动倍率刷新间隔（§11.3）。
    pub multiplier_refresh: Duration,
    /// 模型自动同步间隔（§16.2）。账号各自叠加 0–10% 抖动。
    pub model_sync: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(600),
            stream_idle_timeout: Duration::from_secs(180),
            first_content_grace: Duration::from_secs(15),
            keep_alive_interval: Duration::from_secs(5),
            max_request_bytes: 64 * 1024 * 1024,
            retention_days: 30,
            response_state_days: 30,
            client_gone_drain: Duration::from_secs(60),
            shutdown_grace: Duration::from_secs(180),
            multiplier_refresh: Duration::from_secs(300),
            model_sync: Duration::from_secs(1800),
        }
    }
}

/// 设置持久化用的 JSON 形状：只保存"后台能改"的字段，全部可选。
///
/// 启动时以环境变量/默认值为底，再把数据库里的覆盖项盖上去；这样以后新增
/// 设置项时，旧的持久化文件不会因为缺字段而失效。
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct PersistedSettings {
    pub request_timeout_secs: Option<u64>,
    pub stream_idle_timeout_secs: Option<u64>,
    pub first_content_grace_secs: Option<u64>,
    pub keep_alive_interval_secs: Option<u64>,
    pub max_request_bytes: Option<usize>,
    pub retention_days: Option<u32>,
    pub response_state_days: Option<u32>,
    pub client_gone_drain_secs: Option<u64>,
    pub shutdown_grace_secs: Option<u64>,
    pub multiplier_refresh_secs: Option<u64>,
    pub model_sync_secs: Option<u64>,
}

impl PersistedSettings {
    /// 用持久化值覆盖底值。
    pub fn apply_to(&self, base: Settings) -> Settings {
        Settings {
            request_timeout: self
                .request_timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(base.request_timeout),
            stream_idle_timeout: self
                .stream_idle_timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(base.stream_idle_timeout),
            first_content_grace: self
                .first_content_grace_secs
                .map(Duration::from_secs)
                .unwrap_or(base.first_content_grace),
            keep_alive_interval: self
                .keep_alive_interval_secs
                .map(Duration::from_secs)
                .unwrap_or(base.keep_alive_interval),
            max_request_bytes: self.max_request_bytes.unwrap_or(base.max_request_bytes),
            retention_days: self.retention_days.unwrap_or(base.retention_days),
            response_state_days: self.response_state_days.unwrap_or(base.response_state_days),
            client_gone_drain: self
                .client_gone_drain_secs
                .map(Duration::from_secs)
                .unwrap_or(base.client_gone_drain),
            shutdown_grace: self
                .shutdown_grace_secs
                .map(Duration::from_secs)
                .unwrap_or(base.shutdown_grace),
            multiplier_refresh: self
                .multiplier_refresh_secs
                .map(Duration::from_secs)
                .unwrap_or(base.multiplier_refresh),
            model_sync: self
                .model_sync_secs
                .map(Duration::from_secs)
                .unwrap_or(base.model_sync),
        }
    }

    pub fn from_settings(settings: &Settings) -> Self {
        Self {
            request_timeout_secs: Some(settings.request_timeout.as_secs()),
            stream_idle_timeout_secs: Some(settings.stream_idle_timeout.as_secs()),
            first_content_grace_secs: Some(settings.first_content_grace.as_secs()),
            keep_alive_interval_secs: Some(settings.keep_alive_interval.as_secs()),
            max_request_bytes: Some(settings.max_request_bytes),
            retention_days: Some(settings.retention_days),
            response_state_days: Some(settings.response_state_days),
            client_gone_drain_secs: Some(settings.client_gone_drain.as_secs()),
            shutdown_grace_secs: Some(settings.shutdown_grace.as_secs()),
            multiplier_refresh_secs: Some(settings.multiplier_refresh.as_secs()),
            model_sync_secs: Some(settings.model_sync.as_secs()),
        }
    }

    /// 逐字段校验；越界时报出字段名与允许范围。
    pub fn validate(&self) -> Result<()> {
        let range = |name: &str, value: Option<u64>, low: u64, high: u64| -> Result<()> {
            match value {
                Some(value) if !(low..=high).contains(&value) => {
                    anyhow::bail!("{name} 必须在 {low}–{high} 之间，收到 {value}")
                }
                _ => Ok(()),
            }
        };
        range(
            "普通请求 / 流开始超时（秒）",
            self.request_timeout_secs,
            5,
            86_400,
        )?;
        range("流式空闲超时（秒）", self.stream_idle_timeout_secs, 5, 3600)?;
        range(
            "首字前心跳宽限期（秒）",
            self.first_content_grace_secs,
            1,
            300,
        )?;
        range("首字前心跳间隔（秒）", self.keep_alive_interval_secs, 1, 60)?;
        range(
            "客户端断开后读完上游的时限（秒）",
            self.client_gone_drain_secs,
            0,
            600,
        )?;
        range("关闭宽限期（秒）", self.shutdown_grace_secs, 5, 3600)?;
        range(
            "自动倍率刷新间隔（秒）",
            self.multiplier_refresh_secs,
            30,
            86_400,
        )?;
        range("模型同步间隔（秒）", self.model_sync_secs, 60, 86_400)?;
        range(
            "请求元数据保留（天）",
            self.retention_days.map(u64::from),
            0,
            3650,
        )?;
        range(
            "Responses 状态保留（天）",
            self.response_state_days.map(u64::from),
            0,
            3650,
        )?;
        if let Some(bytes) = self.max_request_bytes
            && !(1024..=256 * 1024 * 1024).contains(&bytes)
        {
            anyhow::bail!("请求体上限必须在 1 KiB–256 MiB 之间，收到 {bytes} 字节");
        }
        Ok(())
    }
}

/// 应用级设置的持久化键。
pub const SETTINGS_KEY: &str = "settings";

/// 运行时可改的系统设置。
///
/// 热路径一次原子指针读取；后台保存后立刻对所有请求生效，不需要重启
/// （`shutdown_grace` 例外：它在进程启动时读取，下一次重启生效）。
#[derive(Debug, Clone)]
pub struct SettingsService {
    current: std::sync::Arc<arc_swap::ArcSwap<Settings>>,
}

impl SettingsService {
    pub fn new(current: Settings) -> Self {
        Self {
            current: std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(current)),
        }
    }

    /// 当前设置快照。调用方应只在一次请求/一轮任务内使用同一份快照。
    pub fn get(&self) -> Arc<Settings> {
        self.current.load_full()
    }

    /// 覆盖设置并返回新快照。
    pub fn replace(&self, next: Settings) -> Arc<Settings> {
        let next = Arc::new(next);
        self.current.store(Arc::clone(&next));
        next
    }
}

/// 账号内 Key 池的当前快照（§4.2.1）。
///
/// 与 [`RuntimeConfig`] 并列而不是嵌进去：Key 池的明文只在内存，且它的
/// 重建需要解密，不该让配置快照的 `Debug` 与备份路径有机会碰到它。
pub struct CredentialService {
    current: arc_swap::ArcSwap<CredentialPool>,
}

impl Default for CredentialService {
    fn default() -> Self {
        Self {
            current: arc_swap::ArcSwap::from_pointee(CredentialPool::default()),
        }
    }
}

impl CredentialService {
    /// 当前快照。热路径上只做一次原子指针读取（§19.4）。
    pub fn current(&self) -> arc_swap::Guard<Arc<CredentialPool>> {
        self.current.load()
    }

    /// 原子替换快照。在途请求持有旧 `Arc`，不会读到一半新一半旧。
    pub fn replace(&self, pool: CredentialPool) {
        self.current.store(Arc::new(pool));
    }
}

/// 全部动态运行状态。
///
/// 与 [`crate::config::RuntimeConfig`] 并列而不是嵌进去：倍率、熔断、并发和
/// 额度不等待配置版本，每次真正发请求前都要读最新值（§21）。
pub struct Runtime {
    /// 熔断、冷却、半开、并发与限流。
    pub health: health::Registry,
    /// 性能 EWMA。
    pub perf: score::Registry,
    /// 会话粘性绑定。
    pub sticky: sticky::Bindings,
    /// 快照刷盘（`flush_snapshots`）与管理台清除操作（`reset_target_perf` / `clear_sticky`）之间的串行锁，
    /// 防止重置前已导出的旧内存快照在数据库删除之后提交覆盖。
    pub snapshot_lock: tokio::sync::Mutex<()>,
    /// 倍率状态与宽限期。
    pub multipliers: Arc<multiplier::Registry>,
    /// Sub2API 站点级会话续期按站点互斥锁，避免轮换型 refresh_token 被并发消费。
    pub sub2api_sessions: multiplier::sub2api_session::SiteLocks,
    /// 下游 Sub2API 分组倍率与模型价格快照。
    pub downstream: Arc<crate::downstream::Registry>,
    /// 官方基准价目录（`models.dev` + 内置国模锚点兜底）。
    pub official_pricing: Arc<crate::official_pricing::Registry>,
    /// 上游账号余额内存缓存（盈利总览非阻塞读取）。
    pub balances: Arc<crate::balance::BalanceCache>,
    /// 分组级排队总容量。
    pub queues: queue::GroupQueues,
    /// 端点成功记录：供协议选择排序使用（§14.3）。
    pub evidence: Evidence,
    /// 账号内 Key 池的快照（§4.2.1）。在途请求持有的那一份在整个请求内不变，
    /// 这正是"一次下游调用只使用一把 Key"的实现基础。
    pub credentials: CredentialService,
    /// 关闭信号：置位后排队中的请求立即取消并返回可重试错误（§25.3 第 2 步）。
    shutdown: tokio::sync::watch::Sender<bool>,
    /// 当前在途请求数（§6.2 概览指标）。计数绑定在响应体上，流式请求直到
    /// 连接结束才算完成。
    in_flight: Arc<std::sync::atomic::AtomicU64>,
    /// 正在执行的托管后台任务（计划 §29.1）：保存句柄才能做到"真取消"。
    pub background: crate::gateway::background::RunningTasks,
    /// 保留期为 0 时的内存实时汇总（§3、§24.2）。与请求记录器共享同一个实例。
    pub live: Arc<live_stats::LiveStats>,
    /// 版本检查与自更新的缓存/互斥状态（后台顶部的版本号点开时用）。
    pub update: crate::update::Registry,
}

/// 在途计数守卫：随响应体一起析构，客户端断开也会准确 -1。
struct InFlightGuard(Arc<std::sync::atomic::AtomicU64>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            health: Default::default(),
            perf: Default::default(),
            sticky: Default::default(),
            snapshot_lock: tokio::sync::Mutex::new(()),
            multipliers: Default::default(),
            sub2api_sessions: Default::default(),
            downstream: Default::default(),
            official_pricing: Default::default(),
            balances: Default::default(),
            queues: Default::default(),
            evidence: Default::default(),
            credentials: CredentialService::default(),
            shutdown: tokio::sync::watch::channel(false).0,
            in_flight: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            background: crate::gateway::background::RunningTasks::new(),
            live: Arc::new(live_stats::LiveStats::new()),
            update: crate::update::Registry::default(),
        }
    }
}

impl Runtime {
    /// 收到停止信号：置位关闭标志，唤醒所有排队中的请求。
    pub fn begin_shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    /// 是否已经进入关闭流程。
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
    }

    /// 订阅关闭信号；等待容量时与它一起 `select`。
    pub fn subscribe_shutdown(&self) -> tokio::sync::watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    /// 当前在途请求数。
    pub fn in_flight(&self) -> u64 {
        self.in_flight.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// 把在途计数绑到响应体的生命周期上（§6.2）。
    ///
    /// 流式请求从进入网关一直算到连接结束；客户端中途断开时守卫随流一起析构，
    /// 计数不会泄漏。
    pub fn track_response(&self, response: axum::response::Response) -> axum::response::Response {
        use futures::StreamExt as _;

        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let guard = InFlightGuard(Arc::clone(&self.in_flight));
        let (parts, body) = response.into_parts();
        let stream = async_stream::stream! {
            let _guard = guard;
            let mut body = body.into_data_stream();
            while let Some(item) = body.next().await {
                yield item;
            }
        };
        axum::response::Response::from_parts(parts, axum::body::Body::from_stream(stream))
    }
}

impl Runtime {
    /// 丢弃已经不在配置里的账号、目标与分组，避免状态表随改配置无限增长。
    pub fn retain(&self, config: &crate::config::RuntimeConfig) {
        let (accounts, targets) = config.live_ids();
        // Key 级动态状态必须跟着**凭据快照**清理，不能只清账号与目标：管理员轮换
        // 或删掉一把 Key 之后，旧摘要的 `KeyState`（熔断、额度冷却、半开名额）会
        // 一直留在表里。攒到上限（`MAX_TRACKED`）后开始随机淘汰，被淘汰的可能是
        // **正在使用**的 Key——等于把已知坏 Key 的硬停悄悄抹掉，下一轮继续打它。
        let live_keys = self.credentials.current().live_credential_ids();
        self.health
            .retain_with_keys(&accounts, &targets, Some(&live_keys));
        self.health.retain_probe_pools(
            &config
                .groups
                .iter()
                .flat_map(|group| group.models.values())
                .map(|model| model.model.id.as_str())
                .collect(),
        );
        self.perf.retain(&targets);
        self.queues.retain(
            &config
                .groups
                .iter()
                .map(|g| g.group.id.clone())
                .collect::<Vec<_>>(),
        );
        // 账号的协议设置、模型列表或适配器版本可能刚被改过，旧的端点
        // 证据前提已经不成立（§16.7）。
        self.evidence.clear();
    }
}

/// 同一 24 小时窗口的统计和预览共用短缓存，实时在途、排队及配置状态另行读取。
pub struct OverviewCache {
    slot: std::sync::Mutex<Option<(std::time::Instant, OverviewStats)>>,
    /// 异步单飞锁：缓存失效瞬间多个并发请求合并为一次 SQLite 聚合扫描。
    refresh_lock: tokio::sync::Mutex<()>,
}

/// 缓存有效期。3 秒：比手动点一次刷新短得多，又短到不会让看板"看着不对"。
const OVERVIEW_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(3);

impl Default for OverviewCache {
    fn default() -> Self {
        Self {
            slot: std::sync::Mutex::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }
}

impl OverviewCache {
    /// 命中就返回已经计算好的小型快照。
    pub fn get(&self) -> Option<OverviewStats> {
        let slot = crate::sync::lock(&self.slot);
        match slot.as_ref() {
            Some((at, value)) if at.elapsed() < OVERVIEW_CACHE_TTL => Some(value.clone()),
            _ => None,
        }
    }

    /// 缓存一份刚算出来的结果。
    pub fn put(&self, value: OverviewStats) {
        *crate::sync::lock(&self.slot) = Some((std::time::Instant::now(), value));
    }

    /// 单飞读取或计算概览聚合，防止并发 miss 同时冲垮 SQLite。
    pub async fn get_or_load<F, Fut>(&self, load: F) -> Result<OverviewStats>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<OverviewStats>>,
    {
        if let Some(hit) = self.get() {
            return Ok(hit);
        }
        let _guard = self.refresh_lock.lock().await;
        if let Some(hit) = self.get() {
            return Ok(hit);
        }
        let fresh = load().await?;
        self.put(fresh.clone());
        Ok(fresh)
    }
}

/// 成本页缓存内容：（账号用量行，倍率样本行，按次价格样本行）。
pub type CostAggregates = (
    Vec<crate::storage::store::CostUsageRow>,
    Vec<crate::storage::store::CostSampleRow>,
    Vec<crate::storage::store::CostCallSampleRow>,
);

/// 成本页聚合查询（含 30 天全量窗口）的短命缓存与单飞保护。
///
/// 30 天成本聚合在 37 万+ 记录库上需要扫描大量行；30 秒 TTL + 单飞锁可把
/// 频繁切页/自动刷新对 SQLite 的扫描压力削减 95% 以上。
pub struct CostCache {
    slots:
        std::sync::Mutex<std::collections::HashMap<String, (std::time::Instant, CostAggregates)>>,
    refresh_lock: tokio::sync::Mutex<()>,
}

const COST_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

impl Default for CostCache {
    fn default() -> Self {
        Self {
            slots: std::sync::Mutex::new(std::collections::HashMap::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }
}

impl CostCache {
    pub async fn get_or_load<F, Fut>(&self, key: &str, load: F) -> Result<CostAggregates>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<CostAggregates>>,
    {
        if let Some(hit) = self.get(key) {
            return Ok(hit);
        }
        let _guard = self.refresh_lock.lock().await;
        if let Some(hit) = self.get(key) {
            return Ok(hit);
        }
        let fresh = load().await?;
        crate::sync::lock(&self.slots)
            .insert(key.to_string(), (std::time::Instant::now(), fresh.clone()));
        Ok(fresh)
    }

    fn get(&self, key: &str) -> Option<CostAggregates> {
        let guard = crate::sync::lock(&self.slots);
        guard
            .get(key)
            .filter(|(at, _)| at.elapsed() < COST_CACHE_TTL)
            .map(|(_, value)| value.clone())
    }
}

/// 全进程共享状态。所有字段要么不可变，要么内部可变且线程安全。
pub struct AppState {
    pub config: ConfigService,
    pub store: Store,
    pub cipher: Cipher,
    pub key_digest: KeyDigest,
    pub upstream: UpstreamClient,
    pub sessions: SessionStore,
    /// 运行时可改的系统设置（后台保存后热生效）。
    pub settings: SettingsService,
    pub recorder: RequestRecorder,
    /// Responses 状态链批量落盘写入端（避免每条响应独立开写事务抢锁）。
    pub response_writer: crate::gateway::responses::StateWriter,
    pub runtime: Runtime,
    /// 倍率刷新任务的句柄，供后台的"立即刷新"按钮插队（§11.3）。
    pub refresh: tasks::RefreshHandle,
    /// 模型同步任务的句柄，供编辑/启用/改间隔/手动同步时立即唤醒或同步排期（§16.2）。
    pub model_sync: tasks::ModelSyncHandle,
    /// 下游 Sub2API 定价同步任务的唤醒句柄。
    pub downstream_refresh: crate::downstream::RefreshHandle,
    /// 模型/价格同步共享的上游按站点并发闸门（后台自动同步与真实调用按需补价共用，保证单站点 ≤ 1）。
    pub(crate) model_sync_gate: Arc<crate::multiplier::refresh::ProbeGate>,
    /// 真实调用命中缺价时的按需价格同步协调器（单飞合并 + 短冷却防抖）。
    pub price_sync: Arc<crate::price_sync::Coordinator>,
    /// 主密钥来自环境变量，供后台展示密钥状态。
    pub master_key_from_env: bool,
    /// 数据目录：大请求体的临时文件落在这里（§17.3、§19.4）。
    pub data_dir: std::path::PathBuf,
    /// 概览页聚合查询的短命缓存（见 OverviewCache）。
    pub overview: OverviewCache,
    /// 成本页聚合查询的短命缓存（见 CostCache）。
    pub cost_cache: CostCache,
}

/// 大请求体的临时目录名（§1291、§1292）。
pub const TEMP_DIR_NAME: &str = "tmp";

pub type SharedState = Arc<AppState>;

impl AppState {
    /// 打开数据目录、加载主密钥与配置，装配出可服务的状态。
    ///
    /// 后台任务不在这里启动：由 [`tasks::spawn`] 单独拉起并只持有弱引用，
    /// 这样测试里用完即弃的 `AppState` 不会被一堆常驻任务钉住。
    pub async fn bootstrap(data_dir: &std::path::Path, settings: Settings) -> Result<SharedState> {
        let (writer, reader) = crate::storage::open_pools(data_dir).await?;
        let store = Store::with_pools(writer, reader);
        // 主密钥必须与数据库核对通过才继续：密钥丢失或配错时拒绝启动，
        // 绝不带着"所有上游 Key 都解不开"的降级状态对外报就绪（§20.2）。
        let keys = crate::security::keyring::unlock(data_dir, &store)
            .await
            .context("加载主密钥失败")?;
        // 老库的单把凭据已经在 \`storage::open\` 的迁移里展开成 Key 池，这里
        // 直接装载即可（§4.2.1）。
        let config = ConfigService::load(store.clone()).await?;
        let runtime = Runtime::default();
        restore(&store, &runtime, &keys.cipher).await?;
        // 启动调和没有写入时不会切换快照，恢复的历史状态也要按现存目标裁剪。
        runtime.retain(&config.current());

        // 后台保存过的设置覆盖环境变量/默认值；解析失败只告警，不让进程起不来。
        let settings = match store.app_setting(SETTINGS_KEY).await {
            Ok(Some(raw)) => match serde_json::from_str::<PersistedSettings>(&raw) {
                Ok(persisted) => persisted.apply_to(settings),
                Err(error) => {
                    tracing::warn!(%error, "持久化设置无法解析，回退到启动参数");
                    settings
                }
            },
            Ok(None) => settings,
            Err(error) => {
                tracing::warn!(%error, "读取持久化设置失败，回退到启动参数");
                settings
            }
        };

        // 上次进程遗留的托管后台任务：标记为 interrupted，绝不留假 in_progress
        // （计划 §29.1）。启动这一刻进程里没有任何执行者，所以不设心跳宽限期——
        // 留 30 秒会漏掉"进程在任务创建后 30 秒内被杀"的那批，它们此后不会被任何
        // 清理路径改写状态，客户端轮询永远拿到 queued。
        match crate::gateway::background::recover_all_at_startup(&store).await {
            Ok(0) => {}
            Ok(count) => tracing::info!(count, "已把遗留的托管后台任务标记为中断"),
            Err(error) => tracing::warn!(%error, "恢复遗留托管任务失败"),
        }

        // 上次异常退出遗留的临时请求体：启动时清掉（§1291、§1292）。
        let temp_dir = data_dir.join(TEMP_DIR_NAME);
        if let Err(error) = std::fs::create_dir_all(&temp_dir) {
            tracing::warn!(%error, path = %temp_dir.display(), "创建临时目录失败");
        } else {
            sweep_stale_temp_files(&temp_dir);
        }

        // 首次设置口令（§23.2）：还没有管理员时生成并打印，已有管理员时清掉残留。
        if store.needs_setup().await? {
            let token = crate::auth::setup_token::ensure(data_dir)?;
            crate::auth::setup_token::announce(data_dir, &token);
        } else {
            crate::auth::setup_token::remove(data_dir);
        }

        // 请求记录器要看保留期决定"落库还是只进内存"，所以必须在设置服务之后建。
        let settings_service = SettingsService::new(settings);
        let recorder = RequestRecorder::spawn(
            store.clone(),
            settings_service.clone(),
            Arc::clone(&runtime.live),
        );
        let response_writer = crate::gateway::responses::StateWriter::spawn(store.clone());

        let model_sync_gate = Arc::new(crate::multiplier::refresh::ProbeGate::new(
            tasks::MAX_CONCURRENT_MODEL_SYNCS,
        ));
        let price_sync = Arc::new(crate::price_sync::Coordinator::new_with_site_gate(
            &model_sync_gate,
        ));
        let state = Arc::new(AppState {
            cipher: keys.cipher,
            key_digest: keys.key_digest,
            master_key_from_env: keys.master_key_from_env,
            config,
            store,
            upstream: UpstreamClient::new().context("构造上游 HTTP 客户端失败")?,
            sessions: SessionStore::new(),
            settings: settings_service,
            recorder,
            response_writer,
            runtime,
            refresh: tasks::RefreshHandle::default(),
            model_sync: tasks::ModelSyncHandle::default(),
            downstream_refresh: crate::downstream::RefreshHandle::default(),
            model_sync_gate,
            price_sync,
            data_dir: data_dir.to_path_buf(),
            overview: OverviewCache::default(),
            cost_cache: CostCache::default(),
        });
        // 目录、别名和选择集来自同一次读写事务。整批提交前都不替换运行时快照。
        if let Err(error) = crate::discovery::reconcile_all(&state).await {
            tracing::warn!(%error, "启动时核对模型目录失败，已保留原有调度配置");
        }
        Ok(state)
    }

    /// 配置写操作之后重建快照并同步动态状态表。
    ///
    /// Key 池必须一起重建：管理员刚改了凭据，热路径不能还拿着旧的那把。
    pub async fn reload_config(&self) -> Result<()> {
        let _switch = self.config.lock_switch().await;
        // 恢复备份会换掉分组 Key 的 pepper；先换 pepper 再换配置快照，
        // 新快照里的摘要才对得上（§23.5）。
        self.key_digest
            .replace(crate::security::keyring::load_pepper(&self.store, &self.cipher).await?);
        let config = self.config.reload_unlocked().await?;
        self.reload_credentials().await?;
        self.runtime.retain(&config);
        self.reseed_multipliers().await
    }

    /// 重新解密并整体替换 Key 池快照（§4.2.1）。
    ///
    /// 失败时**保留旧快照**：一把 Key 的密文损坏不该让整个网关失去全部凭据。
    pub async fn reload_credentials(&self) -> Result<()> {
        let accounts = self.store.list_accounts().await?;
        let pool = CredentialPool::load(&self.store, &self.cipher, &accounts).await?;
        self.runtime.credentials.replace(pool);
        Ok(())
    }

    /// 用当前账号列表与持久化状态重建倍率表。
    pub async fn reseed_multipliers(&self) -> Result<()> {
        let accounts = self.store.list_accounts().await?;
        let snapshots = self.store.list_multiplier_snapshots().await?;
        self.runtime
            .multipliers
            .seed(&accounts, &snapshots, crate::storage::now_unix());
        Ok(())
    }
}

/// 启动时加载快照：粘性直接恢复，评分从快照继续（§20.1）。
async fn restore(store: &Store, runtime: &Runtime, cipher: &Cipher) -> Result<()> {
    let now = crate::storage::now_unix();
    // 超过 24 小时的快照宁可丢弃：拿一天前的延迟数据打分还不如中性分。
    let horizon = now - 24 * 3600;

    let bindings = store
        .load_sticky_bindings(now - sticky::TTL.as_secs() as i64)
        .await?;
    runtime.sticky.restore(&bindings);
    let snapshots = store.load_perf_snapshots(horizon).await?;
    runtime.perf.restore(&snapshots);

    let accounts = store.list_accounts().await?;
    let multipliers = store.list_multiplier_snapshots().await?;
    runtime.multipliers.seed(&accounts, &multipliers, now);

    // Key 池没有"快照"可恢复：它是从数据库现读现解密的。这里是唯一的
    // 装载点，之后只在配置写操作后整体替换（§4.2.1）。
    let credentials = CredentialPool::load(store, cipher, &accounts)
        .await
        .context("装载账号内 Key 池失败")?;
    let key_total: usize = accounts
        .iter()
        .map(|account| credentials.keys_of(&account.id).len())
        .sum();
    runtime.credentials.replace(credentials);

    tracing::info!(
        sticky = bindings.len(),
        perf = snapshots.len(),
        keys = key_total,
        "已从快照恢复粘性绑定、性能统计与账号 Key 池"
    );
    Ok(())
}

/// 清理上次异常退出遗留的临时请求体（§1292）。
///
/// 正常路径下 `NamedTempFile` 会在请求结束、客户端断开或任务被丢弃时自动
/// 删除；只有进程崩溃会留下文件。安全时间取 6 小时，避免误删仍在途的长请求。
fn sweep_stale_temp_files(dir: &std::path::Path) {
    const HORIZON: std::time::Duration = std::time::Duration::from_secs(6 * 3600);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let now = std::time::SystemTime::now();
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let stale = entry
            .metadata()
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| age > HORIZON);
        if stale {
            match std::fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(error) => {
                    tracing::warn!(%error, path = %path.display(), "清理临时请求体失败");
                }
            }
        }
    }
    if removed > 0 {
        tracing::info!(removed, "已清理上次异常退出遗留的临时请求体");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 只有超过安全时间的遗留文件才会被清掉，新文件必须保留。
    #[test]
    fn stale_temp_files_are_swept_but_fresh_ones_survive() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = dir.path().join("fresh");
        let stale = dir.path().join("stale");
        std::fs::write(&fresh, b"x").unwrap();
        std::fs::write(&stale, b"x").unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7 * 3600);
        let file = std::fs::File::options().write(true).open(&stale).unwrap();
        file.set_modified(old).unwrap();
        drop(file);

        sweep_stale_temp_files(dir.path());

        assert!(fresh.exists(), "新鲜文件不能被删");
        assert!(!stale.exists(), "超过安全时间的遗留文件必须清掉");
    }
}
