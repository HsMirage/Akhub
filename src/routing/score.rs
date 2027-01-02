//! 性能 EWMA 与层内综合评分（§9.3、§9.4、§9.5）。
//!
//! 归一化一律使用**比值**，不使用 min-max：`0.50 / 0.50 / 0.51` 这组倍率用
//! min-max 会把第三个打成 0 分，用比值得到 0.98；同值时 min-max 又会让整个
//! 维度失效，让分配给它的权重形同虚设。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use crate::domain::{Multiplier, Protocol, SchedulingWeights};
use crate::storage::store::PerfSnapshotRow;

/// 性能指标（首字/总耗时/吞吐/缓存）的 EWMA 基础平滑系数。
const ALPHA: f64 = 0.2;
/// 性能指标的时间感知 EWMA 加速遗忘半衰期（秒）：闲置 10 分钟后旧均值衰减一半，
/// 让慢账号或刚从冷却恢复的目标在 2~3 次正常请求内快速摆脱陈旧坏指标。
const EWMA_HALF_LIFE_SECS: f64 = 600.0;
/// 性能指标自适应平滑系数上限。
const MAX_ADAPTIVE_ALPHA: f64 = 0.85;
/// 可靠性 EWMA 专用参数：与性能指标拆分，避免闲置几分钟后的单次偶发 404/524
/// 就把高样本满血目标打穿 0.75 软门控。
/// - 基础平滑系数 0.10（约 10 次有效窗口，与 `MIN_SAMPLES` 对齐）；
/// - 失败更新上限封顶 0.18：单次偶发失败最多将 1.0 拉到 0.82（安全高于 0.75 门控线），
///   连续 3 次失败才温和进门控、5~7 次持续失败才进 0.8% 劣质档；
/// - 成功更新允许较快恢复（半衰期 1 小时、上限 0.50），修好后能及时回血。
const RELIABILITY_ALPHA: f64 = 0.10;
const RELIABILITY_HALF_LIFE_SECS: f64 = 3600.0;
const RELIABILITY_FAIL_MAX_ALPHA: f64 = 0.18;
const RELIABILITY_SUCCESS_MAX_ALPHA: f64 = 0.50;
/// 单次延迟毛刺相对当前均值的温和截断倍数（极端毛刺仍完整计入偏差 `*_dev_ms`）。
const LATENCY_SPIKE_CAP: f64 = 4.0;
/// 有效延迟的尾延迟偏差系数：`effective_latency = mean + 0.5 * dev`（近似 P75-P85 上尾）。
const TAIL_DEV_FACTOR: f64 = 0.5;
/// 无粘性首轮请求拿到 0 缓存命中时的学习率折扣（去除“新探索账号接首轮冷请求”的混杂偏差）。
const COLD_CACHE_ZERO_DISCOUNT: f64 = 0.25;
/// 未上报缓存用量时的中性分（低于 0.60，防止隐藏缓存字段反而压过诚实上报中等命中的站点）。
pub const CACHE_NEUTRAL: f64 = 0.5;
/// 缓存命中率小样本贝叶斯先验权重（等价于 3 条中性观测，防止仅 1 条幸运样本拿满分）。
const CACHE_PRIOR_WEIGHT: f64 = 3.0;
/// 激活缓存维度所需的最低健康目标缓存采样条数。
const MIN_CACHE_ACTIVATION_SAMPLES: u64 = 3;
/// 倍率双基准融合权重：50% 相对分组倍率上限余量 + 50% 相对同层在役健康最便宜目标比价。
const MULTIPLIER_LIMIT_WEIGHT: f64 = 0.5;
/// 乘法可靠度软门控的拐点与指数：
/// 正常波动区（≥ 0.75）及少量样本的偶发单次抖动零折损，由可靠性权重正常区分；
/// 当目标积累了 ≥ 3 条有效观测且成功率跌破 0.75 时平滑压制，彻底杜绝“超低倍率抵消高失败率”。
const RELIABILITY_GATE_KNEE: f64 = 0.75;
const RELIABILITY_GATE_POWER: f64 = 1.5;
/// 有效样本量低于此值时性能各维使用保守中性分（§9.4 的冷启动规则）。
pub const MIN_SAMPLES: u64 = 10;

/// 启动和定期清理时的快照有效期。测速也须单独检查此期限。
pub(crate) const SNAPSHOT_HORIZON_SECS: i64 = 24 * 3600;
/// 样本权重的半衰期（秒）。
const SAMPLE_HALF_LIFE_SECS: f64 = 24.0 * 3600.0;
/// 冷启动与缺失数据时的保守中性分。
pub const NEUTRAL: f64 = 0.6;
/// 倍率已过期（`multiplier_stale`）时施加的降权系数（§11.4）。
const STALE_PENALTY: f64 = 0.8;
/// 平移不变 Softmax 的温度倒数 `β`（§9.5 升级版）：
///
/// 权重公式改为 `exp(β · (score - s_max))`，彻底消除旧 `score^8` 随绝对水位漂移
/// 与低分下溢归零的缺陷：
/// - 分差 0.01 → 52.5% / 47.5%
/// - 分差 0.05 → 62% / 38%
/// - 分差 0.10 → 73% / 27%
/// - 分差 0.12 → 76% / 24%（复现 §9.5 经典样例，且无论全场在 0.95 还是 0.55 完全一致）
const SOFTMAX_BETA: f64 = 10.0;
/// 评分下限。
const MIN_SCORE: f64 = 0.01;
/// 健康温目标相对主力 Softmax 权重（1.0）的保底探索口粮比例（2%）。
const EXPLORATION: f64 = 0.02;
/// UCB 探索系数（仅对健康/未证实劣质的冷目标生效，随样本增至 `MIN_SAMPLES` 平滑归零）。
const UCB_COEFFICIENT: f64 = 0.055;
/// 单个冷目标 UCB 探索增量权重上限（相对主力权重 1.0），防止冷目标反超主力。
const UCB_MAX_EXTRA_WEIGHT: f64 = 0.25;
/// 已知劣质目标的探活底权比例（相对主力权重 1.0 的 0.8%）。
const DEGRADED_EXPLORATION_RATIO: f64 = 0.008;
/// 判定“已知劣质目标”的最低有效样本量与成功率线。
const DEGRADED_MIN_SAMPLES: f64 = 3.0;
const DEGRADED_SUCCESS_THRESHOLD: f64 = 0.5;
/// 实时在途并发削峰的软并发拐点：未配置并发上限时，相对层内最闲目标每多背 4 个
/// 在途请求，抽签权重减半，在触发 429 与长尾延迟之前平滑分流突发流量。
const SOFT_CONCURRENCY_KNEE: f64 = 4.0;
/// 冷启动可靠性的贝叶斯先验权重（等价于 2 条中性 `0.6` 先验观测）。
const RELIABILITY_PRIOR_WEIGHT: f64 = 2.0;
/// 定义性能参照系所需的最少热目标数（§9.4）。
const MIN_FRAME_TARGETS: usize = 2;
/// 参与定义性能参照系（最快延迟 / 最高吞吐）的最低健康成功率门槛。
const REFERENCE_MIN_SUCCESS_RATE: f64 = 0.70;
/// 当参照系同时存在免费（倍率 0）与付费目标时，付费目标相对免费目标的折扣系数。
const PAID_VS_FREE_FACTOR: f64 = 0.85;
/// 单次观测输出速度的物理上限（token/s），挡住上游虚报巨额 output_tokens 的离群值。
pub(crate) const MAX_OBSERVABLE_TPS: f64 = 500.0;
/// 流式扣除首字延迟计算解码吞吐的最小生成窗口与最小输出 Token 数：
/// 避免缓冲型上游尾部几百毫秒集中吐块，或把等待首字的时间重复计入速度。
const MIN_DECODE_WINDOW: Duration = Duration::from_millis(1_000);
const MIN_DECODE_TOKENS: u64 = 32;

/// 流式调度和流量报告共用同一口径。没有可靠的持续窗口时，保留其它观测。
pub(crate) fn stream_tps(tokens: u64, total: Duration, first: Duration) -> Option<f64> {
    let span = total.checked_sub(first)?;
    if tokens < MIN_DECODE_TOKENS || span < MIN_DECODE_WINDOW {
        return None;
    }
    let tps = tokens as f64 / span.as_secs_f64();
    (tps <= MAX_OBSERVABLE_TPS).then_some(tps)
}
/// 健康参照系候选数 ≥ 2 时的抗离群倍数封顶（相对次优值），防止单个脉冲压垮对手。
const OUTLIER_TPS_RATIO: f64 = 3.0;
const OUTLIER_TTFT_RATIO: f64 = 4.0;
/// 跨维度借用同目标历史先验时的有效样本折扣系数。
const CROSS_DIM_DISCOUNT: f64 = 0.5;

/// 一次真实用户请求的性能采样。
///
/// 测试按钮与后台任务不进入样本（§9.3）——它们的延迟特征和真实请求不同，
/// 混进来只会污染判断。
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    /// 这次观测对目标质量判断的效力。
    pub kind: SampleKind,
    /// 上游是否真的产出了可用的回答。
    pub success: bool,
    /// 首字或首个语义事件延迟。非流式请求没有这一项。
    pub first_token: Option<Duration>,
    /// 端到端总耗时。
    pub total: Duration,
    /// 上游报告的输出 Token 数，用于算每秒输出速度。
    pub output_tokens: Option<u64>,
    /// 这一次请求的缓存命中率：缓存读 Token ÷ 全部输入 Token，0-1。
    ///
    /// 上游没上报缓存字段时是 None——「没上报」与「没命中」是两件事，
    /// 把前者记成 0 会冤枉那些根本不回缓存用量的站点。
    pub cache_hit: Option<f64>,
    /// 本次请求是否真正命中了粘性绑定并留在原目标上（用于去除缓存统计的粘性混杂偏差）。
    pub sticky_kept: bool,
}

/// 一次采样对目标质量判断的效力（§9.3、§12.3）。
///
/// 把"要不要动可靠性"和"要不要算证据"分成两件事。它们此前共用一个 `counts`
/// 布尔量，于是**下游提前断开**这个第三态只能二选一，选哪边都会出事：
///
/// - 当成失败喂进成功率：一次掉线按 `ALPHA` 扣掉两成可靠性，要连着十次成功
///   才爬得回来——因为调用方掉线而惩罚一个健康账号。
/// - 当成"不进统计"：连样本权重都不记。这条路径的后果在低流量模型上是灾难性的：
///   现场 `deepseek-v4.1-flash` 近 7 天 1848 条请求里 1786 条是 `client_gone`，
///   而其中 96.8% 其实拿到了完整 usage（上游跑完了，只是下游没等到收尾就关了
///   连接）。真实计入评分的只剩 62 条，五个目标的有效样本量全在 0.1~6.6 之间，
///   谁都跨不过 `MIN_SAMPLES`。冷目标的口粮（`EXPLORATION × MAX_STALE_FACTOR`）
///   因此占了抽签权重 84%~97%，评分形同虚设、抽签退化成近似均匀——每轮换一次
///   渠道，前缀缓存每轮重建一次。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleKind {
    /// 真实成功或失败：可靠性、样本权重与延迟三项全部计入。
    Rated,
    /// 上游已经跑完，但下游提前断开（`client_gone` 且拿到了完整 usage）。
    ///
    /// 不动成功率（这不是上游的错），但首字与吞吐是**真实测到的**，必须计入
    /// 权重与采样时刻——否则一个"总是被客户端提前断开"的目标永远攒不够样本，
    /// 永远停在冷启动，评分与参照系一起失效。
    TimingOnly,
    /// 没有任何可用证据：后台测试按钮，以及真的中途断流（连 usage 都没等到）。
    Excluded,
}

/// 一个目标在某个协议、某种流式模式下的 EWMA 当前值。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Stats {
    /// 累计采样条数（只增不减）。用于展示"采了多少条"，不再是可信判据。
    pub samples: u64,
    /// **带时间衰减的总样本权重**（含成功与失败）：最后一次观测那一刻的有效样本量。
    ///
    /// 读取时必须经 `effective_samples` 按闲置时长继续衰减，否则一个几小时
    /// 没被采样的账号会带着旧权重装作新鲜（§9.4 修订）。
    pub weight: f64,
    /// **带时间衰减的成功性能样本权重**：只由成功观测刷新。
    ///
    /// 必须与 `weight` 分离：否则持续失败的账号靠失败请求不断刷新 `weight`，
    /// 永远保持“温态”并用陈旧/畸形的性能指标霸占全组参照系。
    pub perf_weight: f64,
    /// 带时间衰减的有效输出速度样本量。只由通过速度口径校验的成功请求刷新。
    pub speed_weight: f64,
    pub success_rate: f64,
    pub first_token_ms: f64,
    /// 首字延迟一阶绝对偏差 EWMA（毫秒），衡量流式抖动与上尾延迟。
    pub first_token_dev_ms: f64,
    pub total_ms: f64,
    /// 端到端耗时一阶绝对偏差 EWMA（毫秒），衡量非流式抖动与上尾延迟。
    pub total_dev_ms: f64,
    pub output_tps: f64,
    /// 缓存命中率的 EWMA（0-1）。与可靠性一样是天然 0-1 的量，不做归一化。
    pub cache_hit: f64,
    /// 采到过命中率的次数。0 表示「上游从没上报过缓存用量」。
    ///
    /// 不能用 `cache_hit > 0` 判断有没有数据：命中率 0 是常态（冷前缀、
    /// 不缓存的站点），拿它当「没数据」会给这类目标凭空发一份中性分。
    pub cache_samples: u64,
    /// 最近一次**进统计**的采样时刻（Unix 秒）。0 表示从来没采样过。
    ///
    /// 它同时是总权重的衰减起点（见 `weight`）与探索口粮的证据缺口依据（§9.5）。
    pub last_sample_at: i64,
    /// 最近一次**成功**采样时刻（Unix 秒）。0 表示从未成功采样过。
    pub last_success_at: i64,
    /// 最近一次有效输出速度采样时刻。短流或缺失用量不会刷新它。
    pub last_speed_at: i64,
    /// 仅由 `Rated`（计入可靠性）观测累积的可衰减权重；`None` 表示尚未单独跟踪（兼容旧快照与手工构造）。
    pub rated_weight: Option<f64>,
    /// 最近一次 `Rated` 采样时刻（Unix 秒）。0 表示从未有过 `Rated` 观测。
    pub last_rated_at: i64,
}

/// 闲置 `idle_secs` 之后样本权重的残留比例（半衰期见 `SAMPLE_HALF_LIFE_SECS`）。
fn decay_factor(idle_secs: f64) -> f64 {
    if idle_secs <= 0.0 {
        return 1.0;
    }
    0.5f64.powf(idle_secs / SAMPLE_HALF_LIFE_SECS)
}

impl Default for Stats {
    fn default() -> Self {
        Self {
            samples: 0,
            weight: 0.0,
            perf_weight: 0.0,
            speed_weight: 0.0,
            // 无观测时评分使用中性先验，第一条实际结果覆盖这个占位值。
            success_rate: 1.0,
            first_token_ms: 0.0,
            first_token_dev_ms: 0.0,
            total_ms: 0.0,
            total_dev_ms: 0.0,
            output_tps: 0.0,
            cache_hit: 0.0,
            cache_samples: 0,
            last_sample_at: 0,
            last_success_at: 0,
            last_speed_at: 0,
            rated_weight: None,
            last_rated_at: 0,
        }
    }
}

impl Stats {
    /// 到 `now` 为止的**有效样本量**（含成功与失败）：按闲置时长对 `weight` 继续衰减。
    ///
    /// 从没被采样过时是 0——这是"没有证据"，与"证据过期"区分开（后者仍可能
    /// 略大于 0，只是不够可信）。
    pub fn effective_samples(&self, now: i64) -> f64 {
        if self.weight <= 0.0 {
            return 0.0;
        }
        // 采样时刻未知（老库快照）时按"完全过期"处理，而不是拿当前时间当基准：
        // 那会让一个几天没请求的目标看起来刚被采样过，正是要修的那个毛病。
        if self.last_sample_at <= 0 {
            return 0.0;
        }
        self.weight * decay_factor((now - self.last_sample_at).max(0) as f64)
    }

    /// 到 `now` 为止仅由 `Rated` 观测贡献的有效可靠性样本量：
    /// `TimingOnly` 观测绝不抬高此权重，防止仅有性能样本却无可靠性证据的目标拿到满分。
    pub fn effective_rated_samples(&self, now: i64) -> f64 {
        match self.rated_weight {
            Some(rw) => {
                if rw <= 0.0 || self.last_rated_at <= 0 {
                    0.0
                } else {
                    rw * decay_factor((now - self.last_rated_at).max(0) as f64)
                }
            }
            None => self.effective_samples(now),
        }
    }

    /// 到 `now` 为止的**有效成功性能样本量**：只由成功观测推进并按 24h 半衰期衰减。
    pub fn effective_perf_samples(&self, now: i64) -> f64 {
        if self.perf_weight <= 0.0 || self.last_success_at <= 0 {
            return 0.0;
        }
        self.perf_weight * decay_factor((now - self.last_success_at).max(0) as f64)
    }

    /// 总有效样本量是否已跨过冷启动门槛。
    pub fn is_warm(&self, now: i64) -> bool {
        self.effective_samples(now) >= MIN_SAMPLES as f64
    }

    /// 有效**成功**样本量是否足够信任性能各维与定义性能参照系。
    pub fn is_perf_warm(&self, now: i64) -> bool {
        self.effective_perf_samples(now) >= MIN_SAMPLES as f64
    }

    /// 到 `now` 为止有效速度观测的衰减样本量。
    pub fn effective_speed_samples(&self, now: i64) -> f64 {
        let age = now.saturating_sub(self.last_speed_at);
        if self.last_speed_at <= 0 || age > SNAPSHOT_HORIZON_SECS || self.speed_weight <= 0.0 {
            return 0.0;
        }
        self.speed_weight * decay_factor(age as f64)
    }

    /// 有效速度样本是否足以参与速度评分和速度参照系。
    pub fn is_speed_warm(&self, now: i64) -> bool {
        self.effective_speed_samples(now) >= MIN_SAMPLES as f64
    }

    /// 含上尾抖动惩罚的有效首字延迟（`mean + 0.5 * dev`），近似 P75-P85。
    pub fn effective_first_token_ms(&self) -> f64 {
        if self.first_token_ms > 0.0 {
            self.first_token_ms + TAIL_DEV_FACTOR * self.first_token_dev_ms.max(0.0)
        } else {
            0.0
        }
    }

    /// 含上尾抖动惩罚的有效端到端耗时（`mean + 0.5 * dev`），用于纯非流式延迟评估。
    pub fn effective_total_ms(&self) -> f64 {
        if self.total_ms > 0.0 {
            self.total_ms + TAIL_DEV_FACTOR * self.total_dev_ms.max(0.0)
        } else {
            0.0
        }
    }

    /// 把所有观测按闲置时长一次性衰减掉，然后按时间感知自适应平滑更新其余 EWMA。
    fn observe(&mut self, sample: &Sample, now: i64) {
        if sample.kind == SampleKind::Excluded {
            return;
        }
        // 必须先读取旧的 Rated 有效量，再更新总 weight / last_sample_at：
        // 否则默认 Stats（rated_weight = None）在首条 Rated 观测时会回退读到刚加完 1 的 weight，
        // 误把首条 Rated 权重算成 2。
        let prev_rated = self.effective_rated_samples(now);
        self.weight = self.effective_samples(now) + 1.0;
        self.samples = self.samples.saturating_add(1);
        self.last_sample_at = now;
        if sample.kind == SampleKind::Rated {
            // 冷启动按有效观测数递推均值。否则首条失败也会从占位的 100% 得到 90%，
            // 加上评分时的中性先验，反而优于从未被调用的目标。样本充足后沿用时间平滑。
            let alpha_rated = adaptive_reliability_alpha(self.last_rated_at, now, sample.success)
                .max(1.0 / (prev_rated + 1.0));
            self.rated_weight = Some(prev_rated + 1.0);
            self.last_rated_at = now;
            self.success_rate = ewma_with(
                self.success_rate,
                if sample.success { 1.0 } else { 0.0 },
                alpha_rated,
            );
        } else if self.rated_weight.is_none() {
            // TimingOnly 不计入可靠性权重，首次出现时锁定为 0（避免后续回退到总 weight）。
            self.rated_weight = Some(0.0);
        }

        // 失败请求的延迟没有意义，且绝不刷新成功性能样本。
        if !sample.success {
            return;
        }
        let alpha_perf = adaptive_alpha(self.last_success_at, now);
        self.perf_weight = self.effective_perf_samples(now) + 1.0;
        self.last_success_at = now;
        if let Some(first_token) = sample.first_token {
            let value = first_token.as_secs_f64() * 1000.0;
            observe_latency(
                &mut self.first_token_ms,
                &mut self.first_token_dev_ms,
                value,
                alpha_perf,
            );
        }
        let total_ms = sample.total.as_secs_f64() * 1000.0;
        observe_latency(
            &mut self.total_ms,
            &mut self.total_dev_ms,
            total_ms,
            alpha_perf,
        );
        if let Some(tokens) = sample.output_tokens.filter(|&tokens| tokens > 0) {
            let speed = match sample.first_token {
                Some(first) => stream_tps(tokens, sample.total, first),
                None if !sample.total.is_zero() => {
                    Some((tokens as f64 / sample.total.as_secs_f64()).min(MAX_OBSERVABLE_TPS))
                }
                None => None,
            };
            if let Some(tps) = speed {
                let previous_speed = self.effective_speed_samples(now);
                let alpha_speed = adaptive_alpha(self.last_speed_at, now);
                self.output_tps = if previous_speed <= 0.0 {
                    tps
                } else {
                    ewma_or_seed_with(self.output_tps, tps, alpha_speed)
                };
                self.speed_weight = previous_speed + 1.0;
                self.last_speed_at = now;
            }
        }
        // 缓存命中去粘性混杂：无粘性首轮冷前缀命中率为 0 是正常现象，用低学习率
        // 避免新探索账号被几条首轮冷请求冤枉成“不缓存”；粘性命中或真实正命中则全权重更新。
        if let Some(rate) = sample.cache_hit {
            let cache_alpha = if !sample.sticky_kept && rate <= 0.0 {
                alpha_perf * COLD_CACHE_ZERO_DISCOUNT
            } else {
                alpha_perf
            };
            self.cache_hit = if self.cache_samples == 0 {
                rate
            } else {
                ewma_with(self.cache_hit, rate, cache_alpha)
            };
            self.cache_samples = self.cache_samples.saturating_add(1);
        }
    }
}

/// 性能指标的时间感知自适应平滑系数：高频时保持 `ALPHA (0.2)` 平稳抗噪，
/// 闲置或冷却较久后自动放大到最高 `0.85`，让恢复中的目标只需 2~3 条样本快速摆脱旧坏值。
fn adaptive_alpha(prev_at: i64, now: i64) -> f64 {
    if prev_at <= 0 || now <= prev_at {
        return ALPHA;
    }
    let dt = (now - prev_at) as f64;
    let forget = 0.5f64.powf(dt / EWMA_HALF_LIFE_SECS);
    (1.0 - (1.0 - ALPHA) * forget).clamp(ALPHA, MAX_ADAPTIVE_ALPHA)
}

/// 可靠性专用的非对称自适应平滑系数：
/// - 失败观测严格限幅在 `[0.10, 0.18]`，避免目标闲置几分钟后偶发 1 次失败就跌穿 `0.75` 门控线；
/// - 成功观测在闲置/恢复期最高放大到 `0.50`，让修好后的目标更快回血。
fn adaptive_reliability_alpha(prev_at: i64, now: i64, success: bool) -> f64 {
    let cap = if success {
        RELIABILITY_SUCCESS_MAX_ALPHA
    } else {
        RELIABILITY_FAIL_MAX_ALPHA
    };
    if prev_at <= 0 || now <= prev_at {
        return RELIABILITY_ALPHA;
    }
    let dt = (now - prev_at) as f64;
    let forget = 0.5f64.powf(dt / RELIABILITY_HALF_LIFE_SECS);
    (1.0 - (1.0 - RELIABILITY_ALPHA) * forget).clamp(RELIABILITY_ALPHA, cap)
}

fn ewma_with(current: f64, observation: f64, alpha: f64) -> f64 {
    current * (1.0 - alpha) + observation * alpha
}

fn ewma_or_seed_with(current: f64, observation: f64, alpha: f64) -> f64 {
    if current <= 0.0 {
        observation
    } else {
        ewma_with(current, observation, alpha)
    }
}

/// 延迟均值与一阶偏差协同更新：极端毛刺对均值做 4 倍温和阻尼，但完整记入偏差 `dev`。
fn observe_latency(mean: &mut f64, dev: &mut f64, observation: f64, alpha: f64) {
    if *mean <= 0.0 {
        *mean = observation;
        *dev = 0.0;
        return;
    }
    let abs_dev = (observation - *mean).abs();
    *dev = if *dev <= 0.0 {
        abs_dev * alpha
    } else {
        ewma_with(*dev, abs_dev, alpha)
    };
    let damped = observation.min(*mean * LATENCY_SPIKE_CAP);
    *mean = ewma_with(*mean, damped, alpha);
}

/// 统计维度的键：逻辑模型由目标唯一确定，所以只需要目标、协议与是否流式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Dimension {
    pub protocol: Protocol,
    pub streaming: bool,
}

/// 带修订号的性能统计条目：用于增量脏写快照，避免每分钟全量覆写未变动的目标。
#[derive(Debug, Clone, Copy, Default)]
struct TrackedStats {
    stats: Stats,
    rev: u64,
    flushed_rev: u64,
}

/// 一个目标在各维度上的统计，按目标独立加锁。
type TargetStats = Arc<Mutex<HashMap<Dimension, TrackedStats>>>;

/// 性能统计表的内存上限（§19.4）。
///
/// 正常路径由 \`retain\` 按"当前配置里还存在的目标"清理；这个上限是兜底：
/// 万一清理没被调用（例如某种没走配置重载的路径），表也不能无限涨。
const MAX_TRACKED_TARGETS: usize = 5_000;

/// 全进程的性能统计表。
#[derive(Default)]
pub struct Registry {
    inner: RwLock<HashMap<String, TargetStats>>,
    /// 全局单调修订号：即使目标被 `reset_target` 删除后立刻重建，新观测的修订号也
    /// 严格大于旧写盘令牌，杜绝旧 `mark_flushed` 倒挂吞掉新数据。
    next_rev: AtomicU64,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    fn alloc_rev(&self) -> u64 {
        self.next_rev.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// 记录一次真实请求的采样。非流式维度绝不写入 `first_token`，避免与 `total_ms` 倒挂。
    pub fn observe(&self, target_id: &str, dimension: Dimension, sample: &Sample, now: i64) {
        let entry = self.entry(target_id);
        let mut stats = crate::sync::lock(&entry);
        let mut normalized = *sample;
        if !dimension.streaming {
            normalized.first_token = None;
        } else if sample.first_token.is_none() {
            // 流式首字缺失时没有可计算的解码窗口。只忽略这一次速度观测，
            // 请求记录和结算仍然使用真实输出量。
            normalized.output_tokens = None;
        }
        let tracked = stats.entry(dimension).or_default();
        tracked.stats.observe(&normalized, now);
        tracked.rev = self.alloc_rev();
    }

    /// 读取一个目标在某个维度上的当前统计。
    pub fn stats(&self, target_id: &str, dimension: Dimension) -> Stats {
        // 读取不能创建空条目：管理页遍历大量未采样目标时，否则会占满
        // 容量并淘汰真实历史，让成熟目标无故退回冷启动评分。
        let entry = crate::sync::read(&self.inner).get(target_id).cloned();
        let Some(entry) = entry else {
            return Stats::default();
        };
        let stats = crate::sync::lock(&entry);
        stats
            .get(&dimension)
            .map(|tracked| tracked.stats)
            .unwrap_or_default()
    }

    /// 一次加锁取出单个目标在全部已有维度上的统计快照，供管理台批量展示复用。
    pub fn stats_map(&self, target_id: &str) -> HashMap<Dimension, Stats> {
        let entry = crate::sync::read(&self.inner).get(target_id).cloned();
        let Some(entry) = entry else {
            return HashMap::new();
        };
        crate::sync::lock(&entry)
            .iter()
            .map(|(dim, tracked)| (*dim, tracked.stats))
            .collect()
    }

    /// 读取用于评分的有效统计：本维度冷启动时按折扣系数借用同目标其他维度的先验。
    ///
    /// 缓解“同一目标被拆成 6 个 protocol × streaming 维度导致小流量入口长期冷启动、
    /// 或无法感知该目标在其他入口已经 100% 失败”的问题。
    pub fn effective_stats(&self, target_id: &str, dimension: Dimension, now: i64) -> Stats {
        let map = self.stats_map(target_id);
        blend_dimension_stats(&map, dimension, now)
    }

    fn entry(&self, target_id: &str) -> TargetStats {
        if let Ok(guard) = self.inner.read()
            && let Some(found) = guard.get(target_id)
        {
            return Arc::clone(found);
        }
        let mut guard = crate::sync::write(&self.inner);
        if guard.len() >= MAX_TRACKED_TARGETS && !guard.contains_key(target_id) {
            // 兜底淘汰：这些条目本来就该由 retain 清掉，走到这里说明清理漏了。
            // 丢一个已有目标比无界增长好，但要在日志里留下痕迹。
            if let Some(victim) = guard.keys().next().cloned() {
                guard.remove(&victim);
                tracing::warn!(
                    limit = MAX_TRACKED_TARGETS,
                    evicted = %victim,
                    "性能统计表达到上限，已淘汰一个条目（retain 可能漏了）"
                );
            }
        }
        Arc::clone(guard.entry(target_id.to_string()).or_default())
    }

    /// 导出全部统计（全量视图，供诊断或测试）。
    pub fn export(&self, now: i64) -> Vec<PerfSnapshotRow> {
        let guard = crate::sync::read(&self.inner);
        let mut rows = Vec::new();
        for (target_id, entry) in guard.iter() {
            let stats = crate::sync::lock(entry);
            for (dimension, tracked) in stats.iter() {
                rows.push(perf_snapshot_row(
                    target_id,
                    *dimension,
                    &tracked.stats,
                    now,
                ));
            }
        }
        rows
    }

    /// 仅导出自上次落盘以来发生变更的脏统计条目及其修订令牌，大幅压低 60 秒快照写盘放大。
    ///
    /// 调用方在写盘成功后调用 [`Self::mark_flushed`] 推进对应条目的 `flushed_rev`；
    /// 写盘失败时不推进，下轮自动重试，且写盘期间并发产生的新观测不会被误清。
    pub fn export_dirty(&self, now: i64) -> (Vec<PerfSnapshotRow>, Vec<(String, Dimension, u64)>) {
        let guard = crate::sync::read(&self.inner);
        let mut rows = Vec::new();
        let mut tokens = Vec::new();
        for (target_id, entry) in guard.iter() {
            let stats = crate::sync::lock(entry);
            for (dimension, tracked) in stats.iter() {
                if tracked.rev > tracked.flushed_rev {
                    rows.push(perf_snapshot_row(
                        target_id,
                        *dimension,
                        &tracked.stats,
                        now,
                    ));
                    tokens.push((target_id.clone(), *dimension, tracked.rev));
                }
            }
        }
        (rows, tokens)
    }

    /// 确认一批已导出的性能快照成功落盘。
    pub fn mark_flushed(&self, tokens: &[(String, Dimension, u64)]) {
        if tokens.is_empty() {
            return;
        }
        let guard = crate::sync::read(&self.inner);
        for (target_id, dimension, rev) in tokens {
            if let Some(entry) = guard.get(target_id) {
                let mut stats = crate::sync::lock(entry);
                if let Some(tracked) = stats.get_mut(dimension) {
                    tracked.flushed_rev = tracked.flushed_rev.max(*rev);
                }
            }
        }
    }

    /// 启动时从快照恢复，让评分不从零开始（§20.1）。
    pub fn restore(&self, rows: &[PerfSnapshotRow]) {
        let mut guard = crate::sync::write(&self.inner);
        for row in rows {
            let entry = guard.entry(row.target_id.clone()).or_default();
            let mut stats = crate::sync::lock(entry);
            let weight = if row.weight > 0.0 {
                row.weight
            } else {
                row.samples.max(0) as f64
            };
            // 总耗时也是成功记录，非流式请求可能只有这一项。保留成功率和
            // 允许历史性能进入评分参照系是两件事，后者还需要满足健康门槛。
            let has_performance = row.total_ms > 0.0
                || row.first_token_ms > 0.0
                || row.output_tps > 0.0
                || row.cache_samples > 0;
            let (perf_weight, last_success_at) = if row.perf_weight > 0.0 || row.last_success_at > 0
            {
                (row.perf_weight, row.last_success_at)
            } else if row.last_sample_at > 0
                && row.success_rate >= DEGRADED_SUCCESS_THRESHOLD
                && has_performance
            {
                (
                    weight * row.success_rate.clamp(0.0, 1.0),
                    row.last_sample_at,
                )
            } else {
                (0.0, 0)
            };
            // 旧快照没有独立测速证据，不能把短流混入的历史 output_tps 当成有效速度。
            let (speed_weight, last_speed_at) = if row.speed_weight.is_finite()
                && row.speed_weight > 0.0
                && row.last_speed_at > 0
                && row.output_tps > 0.0
                && row.output_tps <= MAX_OBSERVABLE_TPS
            {
                (row.speed_weight, row.last_speed_at)
            } else {
                (0.0, 0)
            };
            // 清理旧版（v1.1.58 及更早）遗留在非流式维度上的 `first_token_ms`，
            // 确保非流式维度始终以 `total_ms` 作为延迟基准。
            let (first_token_ms, first_token_dev_ms) = if row.streaming {
                (row.first_token_ms, row.first_token_dev_ms)
            } else {
                (0.0, 0.0)
            };
            stats.insert(
                Dimension {
                    protocol: row.protocol,
                    streaming: row.streaming,
                },
                TrackedStats {
                    stats: Stats {
                        samples: row.samples.max(0) as u64,
                        weight,
                        perf_weight,
                        speed_weight,
                        // 即使历史平均值偏高，从未有过成功且已有可靠性样本时也不能凭空算出成功。
                        success_rate: if last_success_at == 0
                            && perf_weight == 0.0
                            && !has_performance
                            && row.rated_weight.is_some_and(|weight| weight > 0.0)
                        {
                            0.0
                        } else {
                            row.success_rate
                        },
                        first_token_ms,
                        first_token_dev_ms,
                        total_ms: row.total_ms,
                        total_dev_ms: row.total_dev_ms,
                        output_tps: if speed_weight > 0.0 {
                            row.output_tps
                        } else {
                            0.0
                        },
                        cache_hit: row.cache_hit,
                        cache_samples: row.cache_samples.max(0) as u64,
                        last_sample_at: row.last_sample_at,
                        last_success_at,
                        last_speed_at,
                        rated_weight: row.rated_weight,
                        last_rated_at: row.last_rated_at,
                    },
                    rev: 0,
                    flushed_rev: 0,
                },
            );
        }
    }

    /// 当前跟踪的目标数，供测试与诊断确认表没有无界增长。
    pub fn len(&self) -> usize {
        self.inner.read().map(|guard| guard.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 清除单个目标的全部维度性能统计，供运维在目标恢复后一键洗掉历史劣化样本。
    pub fn reset_target(&self, target_id: &str) {
        if let Ok(mut guard) = self.inner.write() {
            guard.remove(target_id);
        }
    }

    /// 丢弃已经不在配置里的目标。
    pub fn retain(&self, live_targets: &[String]) {
        let live: std::collections::HashSet<&str> =
            live_targets.iter().map(String::as_str).collect();
        if let Ok(mut guard) = self.inner.write() {
            guard.retain(|id, _| live.contains(id.as_str()));
        }
    }
}

fn perf_snapshot_row(
    target_id: &str,
    dimension: Dimension,
    value: &Stats,
    now: i64,
) -> PerfSnapshotRow {
    PerfSnapshotRow {
        target_id: target_id.to_string(),
        protocol: dimension.protocol,
        streaming: dimension.streaming,
        samples: value.samples as i64,
        weight: value.weight,
        perf_weight: value.perf_weight,
        speed_weight: value.speed_weight,
        success_rate: value.success_rate,
        first_token_ms: value.first_token_ms,
        first_token_dev_ms: value.first_token_dev_ms,
        total_ms: value.total_ms,
        total_dev_ms: value.total_dev_ms,
        output_tps: value.output_tps,
        cache_hit: value.cache_hit,
        cache_samples: value.cache_samples as i64,
        last_sample_at: value.last_sample_at,
        last_success_at: value.last_success_at,
        last_speed_at: value.last_speed_at,
        rated_weight: value.rated_weight,
        last_rated_at: value.last_rated_at,
        updated_at: now,
    }
}

/// 将单目标的多维度快照按折扣先验融合到 `dimension` 上（纯函数，调度器与管理台共用）。
///
/// 规则：
/// - 当前维度的可靠性、成功性能与速度样本都充足时，直接返回自己的观测；
/// - 否则在同目标其余维度中寻找证据最强的 donor，以 `CROSS_DIM_DISCOUNT (0.5)` 补齐
///   缺口（上限补到 `MIN_SAMPLES`，绝不喧宾夺主）；
/// - 首字只在流式维度间借用。流式持续速度和非流式全程平均分别借用。
pub fn blend_dimension_stats(
    map: &HashMap<Dimension, Stats>,
    dimension: Dimension,
    now: i64,
) -> Stats {
    let primary = map.get(&dimension).copied().unwrap_or_default();
    if primary.effective_rated_samples(now) >= MIN_SAMPLES as f64
        && primary.is_perf_warm(now)
        && primary.is_speed_warm(now)
    {
        return primary;
    }
    if map.len() <= 1 && (map.is_empty() || map.contains_key(&dimension)) {
        return primary;
    }

    let mut blended = primary;

    // 1. 可靠性与总样本量先验（可靠性与入口协议基本无关，仅融合 Rated 证据）。
    let eff_p = primary.effective_samples(now);
    let rated_p = primary.effective_rated_samples(now);
    let rel_gap = (MIN_SAMPLES as f64 - rated_p).max(0.0);
    if rel_gap > 0.0
        && !is_degraded(&primary, now)
        && let Some((_, donor, donor_rated)) = map
            .iter()
            .filter(|(dim, _)| **dim != dimension)
            .map(|(dim, st)| (*dim, *st, st.effective_rated_samples(now)))
            .filter(|(_, _, eff)| *eff > 0.0)
            .max_by(|(_, _, a), (_, _, b)| a.total_cmp(b))
    {
        let eff_d = (donor_rated * CROSS_DIM_DISCOUNT).min(rel_gap);
        if eff_d > 0.0 {
            let total_rated = rated_p + eff_d;
            blended.success_rate = if rated_p > 0.0 {
                (primary.success_rate * rated_p + donor.success_rate * eff_d) / total_rated
            } else {
                donor.success_rate
            };
            blended.weight = (eff_p + eff_d).max(total_rated);
            blended.last_sample_at = now;
            blended.rated_weight = Some(total_rated);
            blended.last_rated_at = now;
        }
    }

    // 2. 总耗时和缓存可跨协议借用。
    let perf_p = primary.effective_perf_samples(now);
    let perf_gap = (MIN_SAMPLES as f64 - perf_p).max(0.0);
    if perf_gap > 0.0
        && let Some((_, donor, donor_perf)) = map
            .iter()
            .filter(|(dim, _)| **dim != dimension)
            .map(|(dim, st)| (*dim, *st, st.effective_perf_samples(now)))
            .filter(|(_, _, eff)| *eff > 0.0)
            .max_by(|(_, _, a), (_, _, b)| a.total_cmp(b))
    {
        let eff_pd = (donor_perf * CROSS_DIM_DISCOUNT).min(perf_gap);
        if eff_pd > 0.0 {
            let total_perf = perf_p + eff_pd;
            if primary.cache_samples == 0 && donor.cache_samples > 0 {
                blended.cache_hit = donor.cache_hit;
                blended.cache_samples = donor.cache_samples;
            }
            if donor.total_ms > 0.0 && primary.total_ms <= 0.0 {
                blended.total_ms = donor.total_ms;
                blended.total_dev_ms = donor.total_dev_ms;
            }
            blended.perf_weight = total_perf;
            blended.last_success_at = now;
        }
    }

    // 仅借用同模式的速度证据。总性能样本可以跨模式补充，但不能因此把
    // 单条、过期或缺失的同模式测速提升为可信参照。
    let own_weight = primary.effective_speed_samples(now);
    let gap = (MIN_SAMPLES as f64 - own_weight).max(0.0);
    if gap > 0.0
        && let Some((speed, _)) = map
            .iter()
            .filter(|(d, _)| **d != dimension && d.streaming == dimension.streaming)
            .map(|(_, s)| (s.output_tps, s.effective_speed_samples(now)))
            .filter(|(v, n)| *v > 0.0 && n * CROSS_DIM_DISCOUNT >= gap)
            .max_by(|a, b| a.1.total_cmp(&b.1))
    {
        // 只在折扣后能补齐缺口时采用。只改本次评分的临时副本，真实时间与权重不回写。
        blended.speed_weight = MIN_SAMPLES as f64;
        blended.last_speed_at = now;
        blended.output_tps = (primary.output_tps * own_weight + speed * gap) / blended.speed_weight;
    }

    // 3. 流式首字延迟：只依据同为流式的维度证据（如 Responses ↔ Chat/Messages），
    //    绝不允许非流式的新样本把已经衰减失效的旧首字延迟重新“复活”为热态参照。
    if dimension.streaming {
        let primary_ft_weight = if primary.first_token_ms > 0.0 {
            perf_p
        } else {
            0.0
        };
        let ft_gap = (MIN_SAMPLES as f64 - primary_ft_weight).max(0.0);
        let mut total_ft_weight = primary_ft_weight;
        if ft_gap > 0.0
            && let Some((_, donor, donor_ft_perf)) = map
                .iter()
                .filter(|(dim, st)| **dim != dimension && dim.streaming && st.first_token_ms > 0.0)
                .map(|(dim, st)| (*dim, *st, st.effective_perf_samples(now)))
                .filter(|(_, _, eff)| *eff > 0.0)
                .max_by(|(_, _, a), (_, _, b)| a.total_cmp(b))
        {
            let eff_ft_d = (donor_ft_perf * CROSS_DIM_DISCOUNT).min(ft_gap);
            if eff_ft_d > 0.0 {
                total_ft_weight = primary_ft_weight + eff_ft_d;
                if primary_ft_weight > 0.0 {
                    blended.first_token_ms = (primary.first_token_ms * primary_ft_weight
                        + donor.first_token_ms * eff_ft_d)
                        / total_ft_weight;
                    blended.first_token_dev_ms = (primary.first_token_dev_ms * primary_ft_weight
                        + donor.first_token_dev_ms * eff_ft_d)
                        / total_ft_weight;
                } else {
                    blended.first_token_ms = donor.first_token_ms;
                    blended.first_token_dev_ms = donor.first_token_dev_ms;
                }
            }
        }
        // 非流式维度把 perf_weight 补成热态，但真实流式首字证据仍不足时，必须清空过期首字，
        // 迫使延迟评分回退而不是拿陈年旧值污染参照系。
        if blended.is_perf_warm(now) && total_ft_weight < MIN_SAMPLES as f64 {
            blended.first_token_ms = 0.0;
            blended.first_token_dev_ms = 0.0;
        }
    }

    blended
}

/// 参与评分的一个候选目标。
#[derive(Debug, Clone)]
pub struct Candidate {
    pub target_id: String,
    /// 此刻的有效倍率。
    pub multiplier: Multiplier,
    /// 此刻的有效按次单价（`基准按次价 × 有效倍率`）；`None` 表示按倍率/Token 计费。
    pub call_price: Option<Multiplier>,
    /// 倍率是否已过期（宽限期内），过期要降权（§11.4）。
    pub multiplier_stale: bool,
    pub stats: Stats,
}

/// 一个目标的分维得分与综合评分，后台可以直接列成一列做诊断（§6.9）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Score {
    pub multiplier: f64,
    pub reliability: f64,
    pub first_token: f64,
    pub throughput: f64,
    /// 缓存命中率得分：命中率本身就是 0-1，不需要参照系归一化。
    pub cache_hit: f64,
    pub total: f64,
    /// 这个候选此刻的探索权重分量（保底口粮 + UCB 冷启动增量，与 `core_weight` 同量纲）。
    pub exploration: f64,
    /// 平移不变 Softmax 评分核心权重 `exp(β · (total - s_max))`，层内最优者恒为 1.0。
    /// 手动构造留 0.0 时，`base_weight` 自动按 `exp(β · (total - 1.0))` 兜底。
    pub core_weight: f64,
}

/// 响应延迟维度的度量模式：流式用有效首字，纯非流式用有效总耗时（不篡改 `first_token_ms` 展示值）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LatencyMode {
    FirstToken,
    Total,
    None,
}

/// 评分参照系的附加语义上下文（分组倍率上限、按次单价上限、是否流式、跨层价格覆盖）。
#[derive(Debug, Clone, Copy, Default)]
pub struct FrameOptions {
    /// 手动覆盖参照系里的最便宜倍率（测试或跨层统一口径用）。
    pub cheapest_in_group: Option<Multiplier>,
    /// 手动覆盖参照系里的最便宜按次单价。
    pub cheapest_call_in_group: Option<Multiplier>,
    /// 分组倍率上限：提供时（对纯倍率候选）倍率分融合 50% 相对分组上限余量 + 50% 相对同层在役健康最便宜目标比价。
    pub multiplier_limit: Option<Multiplier>,
    /// 生效的按次单价上限（模型/分组独立上限与下游售价取严）：提供时（对按次候选）价格分融合 50% 相对上限余量 + 50% 同层最便宜比价。
    pub call_price_limit: Option<Multiplier>,
    /// 当前维度是否流式：`Some(false)` 时延迟参照系严格使用 `LatencyMode::Total`。
    pub streaming: Option<bool>,
}

/// 归一化的参照系。
#[derive(Debug, Clone, Copy)]
struct Reference {
    has_free: bool,
    cheapest_paid: f64,
    has_call_price: bool,
    all_call_priced: bool,
    has_free_call: bool,
    cheapest_call_paid: f64,
    multiplier_limit: Option<f64>,
    call_price_limit: Option<f64>,
    latency_mode: LatencyMode,
    fastest_latency: f64,
    highest_tps: f64,
    has_throughput_dim: bool,
    has_cache_dim: bool,
}

impl Reference {
    fn of(candidates: &[Candidate], options: FrameOptions, now: i64) -> Self {
        let multiplier_limit = options.multiplier_limit.map(Multiplier::to_f64);
        let call_price_limit = options
            .call_price_limit
            .map(Multiplier::to_f64)
            .filter(|v| *v > 0.0);
        let all_call_priced =
            !candidates.is_empty() && candidates.iter().all(|c| c.call_price.is_some());
        let (has_call_price, has_free_call, cheapest_call_paid) =
            match options.cheapest_call_in_group {
                Some(override_min) => {
                    let raw = override_min.to_f64();
                    if raw <= 0.0 {
                        let paid = candidates
                            .iter()
                            .filter_map(|c| c.call_price.map(Multiplier::to_f64))
                            .filter(|v| *v > 0.0)
                            .fold(f64::INFINITY, f64::min);
                        (true, true, if paid.is_finite() { paid } else { 0.0 })
                    } else {
                        (true, false, raw)
                    }
                }
                None => {
                    let call_candidates: Vec<&Candidate> = candidates
                        .iter()
                        .filter(|c| c.call_price.is_some())
                        .collect();
                    if call_candidates.is_empty() {
                        (false, false, 0.0)
                    } else {
                        let reliable_call: Vec<&Candidate> = call_candidates
                            .iter()
                            .copied()
                            .filter(|c| !is_degraded(&c.stats, now))
                            .collect();
                        let call_pool = if reliable_call.is_empty() {
                            call_candidates
                        } else {
                            reliable_call
                        };
                        let has_free_call = call_pool
                            .iter()
                            .any(|c| c.call_price.is_some_and(|p| p.to_f64() <= 0.0));
                        let paid = call_pool
                            .iter()
                            .filter_map(|c| c.call_price.map(Multiplier::to_f64))
                            .filter(|v| *v > 0.0)
                            .fold(f64::INFINITY, f64::min);
                        (
                            true,
                            has_free_call,
                            if paid.is_finite() { paid } else { 0.0 },
                        )
                    }
                }
            };

        let (has_free, cheapest_paid) = match options.cheapest_in_group {
            Some(override_min) => {
                let raw = override_min.to_f64();
                if raw <= 0.0 {
                    let paid = candidates
                        .iter()
                        .map(|c| c.multiplier.to_f64())
                        .filter(|v| *v > 0.0)
                        .fold(f64::INFINITY, f64::min);
                    (true, if paid.is_finite() { paid } else { 0.0 })
                } else {
                    (false, raw)
                }
            }
            None => {
                // 混合模型场景下，纯倍率候选优先只跟同为纯倍率的健康候选比价，
                // 防止一个 `0.1x × $5/次` 的按次目标干扰纯倍率目标的相对比值。
                let mult_only: Vec<&Candidate> = candidates
                    .iter()
                    .filter(|c| c.call_price.is_none())
                    .collect();
                let base_slice: Vec<&Candidate> = if mult_only.is_empty() {
                    candidates.iter().collect()
                } else {
                    mult_only
                };
                let reliable_for_price: Vec<&Candidate> = base_slice
                    .iter()
                    .copied()
                    .filter(|c| !is_degraded(&c.stats, now))
                    .collect();
                let price_pool: Vec<&Candidate> = if reliable_for_price.is_empty() {
                    base_slice
                } else {
                    reliable_for_price
                };
                let has_free = price_pool.iter().any(|c| c.multiplier.to_f64() <= 0.0);
                let paid = price_pool
                    .iter()
                    .map(|c| c.multiplier.to_f64())
                    .filter(|v| *v > 0.0)
                    .fold(f64::INFINITY, f64::min);
                (has_free, if paid.is_finite() { paid } else { 0.0 })
            }
        };

        // 严格保留健康门槛：绝不让高失败率的故障目标凭历史成功样本定义性能参照系；
        // 健康热样本不足两个时，交由下方 MIN_FRAME_TARGETS 中性回退处理。
        let warm: Vec<&Candidate> = candidates
            .iter()
            .filter(|c| {
                c.stats.is_perf_warm(now)
                    && !is_degraded(&c.stats, now)
                    && c.stats.success_rate >= REFERENCE_MIN_SUCCESS_RATE
            })
            .collect();

        // 缓存维度仅在健康热目标中存在有效采样（≥ MIN_CACHE_ACTIVATION_SAMPLES），
        // 且并非全员确认 0 命中时激活，避免 1 条偶然样本或无缓存模型浪费权重。
        let cache_reporters: Vec<&Candidate> = warm
            .iter()
            .copied()
            .filter(|c| c.stats.cache_samples >= MIN_CACHE_ACTIVATION_SAMPLES)
            .collect();
        let has_cache_dim = !cache_reporters.is_empty()
            && (cache_reporters.iter().any(|c| c.stats.cache_hit > 0.0)
                || warm.iter().any(|c| c.stats.cache_samples == 0));

        if warm.len() < MIN_FRAME_TARGETS {
            return Self {
                has_free,
                cheapest_paid,
                has_call_price,
                all_call_priced,
                has_free_call,
                cheapest_call_paid,
                multiplier_limit,
                call_price_limit,
                latency_mode: LatencyMode::None,
                fastest_latency: f64::INFINITY,
                highest_tps: 0.0,
                has_throughput_dim: false,
                has_cache_dim,
            };
        }

        // 流式维度优先用有效首字；非流式维度（streaming == Some(false)）或全组无首字时
        // 严格使用有效总耗时+抖动，避免历史非流式残留的 first_token_ms 污染参照系。
        let mut ttfts: Vec<f64> = if options.streaming == Some(false) {
            Vec::new()
        } else {
            warm.iter()
                .map(|c| c.stats.effective_first_token_ms())
                .filter(|v| *v > 0.0)
                .collect()
        };
        let (latency_mode, fastest_latency) = if !ttfts.is_empty() {
            ttfts.sort_by(f64::total_cmp);
            let best = match ttfts.as_slice() {
                [only] => *only,
                [first, _second] => *first,
                [first, second, ..] => first.max(*second / OUTLIER_TTFT_RATIO),
                [] => f64::INFINITY,
            };
            (LatencyMode::FirstToken, best)
        } else {
            let mut totals: Vec<f64> = warm
                .iter()
                .map(|c| c.stats.effective_total_ms())
                .filter(|v| *v > 0.0)
                .collect();
            totals.sort_by(f64::total_cmp);
            let best = match totals.as_slice() {
                [only] => *only,
                [first, _second] => *first,
                [first, second, ..] => first.max(*second / OUTLIER_TTFT_RATIO),
                [] => f64::INFINITY,
            };
            if best.is_finite() {
                (LatencyMode::Total, best)
            } else {
                (LatencyMode::None, f64::INFINITY)
            }
        };

        let mut tpss: Vec<f64> = warm
            .iter()
            .filter(|c| c.stats.is_speed_warm(now))
            .map(|c| c.stats.output_tps)
            .filter(|v| *v > 0.0)
            .collect();
        tpss.sort_by(|a, b| b.total_cmp(a));
        let highest_tps = match tpss.as_slice() {
            [first, second, ..] => first.min(*second * OUTLIER_TPS_RATIO),
            // 只有一份速度证据时没有可比较的对象，其他维度按原权重比例分配。
            _ => 0.0,
        };

        Self {
            has_free,
            cheapest_paid,
            has_call_price,
            all_call_priced,
            has_free_call,
            cheapest_call_paid,
            multiplier_limit,
            call_price_limit,
            latency_mode,
            fastest_latency,
            highest_tps,
            has_throughput_dim: highest_tps > 0.0,
            has_cache_dim,
        }
    }
}

/// 参照系的公开诊断摘要，供管理台展示当前生效的延迟口径与活跃评分维度。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSummary {
    pub latency_mode: &'static str,
    pub has_throughput_dim: bool,
    pub has_cache_dim: bool,
    pub has_call_price: bool,
    pub all_call_priced: bool,
    pub has_call_price_limit: bool,
}

/// 返回该参照帧下真正参与总分加权的维度摘要（与 `score_all_with_frame` 完全同源）。
pub fn frame_summary(
    frame: &[Candidate],
    cheapest_in_group: Option<Multiplier>,
    now: i64,
) -> FrameSummary {
    frame_summary_with_options(
        frame,
        FrameOptions {
            cheapest_in_group,
            ..FrameOptions::default()
        },
        now,
    )
}

/// 带分组倍率上限与流式标记的参照帧诊断摘要（与 `score_all_with_options` 完全同源）。
pub fn frame_summary_with_options(
    frame: &[Candidate],
    options: FrameOptions,
    now: i64,
) -> FrameSummary {
    let reference = Reference::of(frame, options, now);
    FrameSummary {
        latency_mode: match reference.latency_mode {
            LatencyMode::FirstToken => "first_token",
            LatencyMode::Total => "total",
            LatencyMode::None => "none",
        },
        has_throughput_dim: reference.has_throughput_dim,
        has_cache_dim: reference.has_cache_dim,
        has_call_price: reference.has_call_price,
        all_call_priced: reference.all_call_priced,
        has_call_price_limit: reference.call_price_limit.is_some(),
    }
}

/// 过期倍率降权系数，供管理台展示扣分因子。
pub const STALE_PENALTY_FACTOR: f64 = STALE_PENALTY;

/// 目标是否已有足够失败证据被判定为明显劣质（成功率低于 50% 且有效 Rated 样本 ≥ 3）。
pub fn is_degraded(stats: &Stats, now: i64) -> bool {
    stats.effective_rated_samples(now) >= DEGRADED_MIN_SAMPLES
        && stats.success_rate < DEGRADED_SUCCESS_THRESHOLD
}

/// 乘法可靠度软门控：正常波动区（≥ 0.75）或有效 Rated 样本不足 3 条时为 1.0，避免偶发一次 429 误伤；
/// 真实成功率持续跌破 0.75 时平滑折损，防止超低价抵消高失败率。
pub fn reliability_gate(reliability: f64, stats: &Stats, now: i64) -> f64 {
    if stats.effective_rated_samples(now) < DEGRADED_MIN_SAMPLES
        || stats.success_rate >= RELIABILITY_GATE_KNEE
    {
        return 1.0;
    }
    if reliability >= RELIABILITY_GATE_KNEE {
        1.0
    } else {
        (reliability / RELIABILITY_GATE_KNEE)
            .clamp(MIN_SCORE, 1.0)
            .powf(RELIABILITY_GATE_POWER)
    }
}

/// 实时在途并发负载阻尼（Peak-EWMA / Least-Loaded 削峰）。
///
/// - `min_inflight` 是本层当前最闲目标的在途数：只对相对超额并发施加阻尼，低并发时恒为 1.0；
/// - 未配并发上限时按 `1 / (1 + excess / 4)` 温和削峰；
/// - 配了并发上限时叠加利用率二次阻尼，越接近上限越早分流。
pub fn inflight_damping(inflight: u32, min_inflight: u32, max_concurrency: Option<u32>) -> f64 {
    let excess = inflight.saturating_sub(min_inflight) as f64;
    match max_concurrency {
        Some(limit) if limit > 0 => {
            let util = (inflight as f64 / limit as f64).min(2.0);
            1.0 / (1.0 + 1.5 * util * util + excess / SOFT_CONCURRENCY_KNEE)
        }
        _ => 1.0 / (1.0 + excess / SOFT_CONCURRENCY_KNEE),
    }
}

/// 冷启动平滑 UCB 分数奖励（仅针对健康/未证实劣质、样本不足 `MIN_SAMPLES` 的候选）。
fn ucb_score_bonus(stats: &Stats, layer_eff: f64, now: i64) -> f64 {
    if is_degraded(stats, now) {
        return 0.0;
    }
    let eff = stats.effective_samples(now);
    if eff >= MIN_SAMPLES as f64 {
        return 0.0;
    }
    let n_total = layer_eff.max(MIN_SAMPLES as f64);
    let fade = (1.0 - eff / MIN_SAMPLES as f64).clamp(0.0, 1.0);
    UCB_COEFFICIENT * ((1.0 + n_total).ln() / (1.0 + eff)).sqrt() * fade
}

/// 基准锚点（主力 `core_weight = 1.0`）下的探索权重（供工具与测试调用）。
pub fn exploration_floor(stats: &Stats, now: i64) -> f64 {
    exploration_floor_for(1.0, stats, now)
}

/// 给定参考尺度下的探索权重（保持外部签名兼容，新算法内部同时结合 UCB）。
pub fn exploration_floor_for(anchor_scale: f64, stats: &Stats, now: i64) -> f64 {
    let scale = anchor_scale.max(1e-6);
    if is_degraded(stats, now) {
        return scale * DEGRADED_EXPLORATION_RATIO;
    }
    let bonus = ucb_score_bonus(stats, MIN_SAMPLES as f64 * 5.0, now);
    let ucb_extra = ((SOFTMAX_BETA * bonus).exp() - 1.0).clamp(0.0, UCB_MAX_EXTRA_WEIGHT);
    scale * (EXPLORATION + ucb_extra)
}

/// 按**单层内**的最高真实得分 `s_max` 计算平移不变 Softmax `core_weight` 与 UCB 探索权重。
///
/// 无论层内最高分落在 `0.95` 还是 `0.55`，主力 `core_weight` 恒为 `1.0`，
/// 其余候选只按相对分差 `total - s_max` 衰减，彻底消灭幂律下溢与底权反噬。
pub fn recompute_layer_exploration(scores: &mut [Score], stats: &[Stats], now: i64) {
    if scores.is_empty() {
        return;
    }
    let s_max = scores.iter().map(|s| s.total).fold(MIN_SCORE, f64::max);
    let layer_eff: f64 = stats
        .iter()
        .map(|s| s.effective_samples(now))
        .sum::<f64>()
        .max(MIN_SAMPLES as f64);

    for (score, stat) in scores.iter_mut().zip(stats.iter()) {
        let core = (SOFTMAX_BETA * (score.total - s_max)).exp();
        let floor = if is_degraded(stat, now) {
            DEGRADED_EXPLORATION_RATIO
        } else {
            EXPLORATION
        };
        let bonus = ucb_score_bonus(stat, layer_eff, now);
        let ucb_extra = if bonus > 0.0 {
            let boosted = (SOFTMAX_BETA * (score.total + bonus - s_max)).exp();
            (boosted - core).clamp(0.0, UCB_MAX_EXTRA_WEIGHT)
        } else {
            0.0
        };
        score.core_weight = core;
        score.exploration = floor + ucb_extra;
    }
}

/// 按 §9.4 给一组候选打分。
pub fn score_all(
    candidates: &[Candidate],
    weights: SchedulingWeights,
    cheapest_in_group: Option<Multiplier>,
    now: i64,
) -> Vec<Score> {
    score_all_with_frame(candidates, candidates, weights, cheapest_in_group, now)
}

/// 同 [`score_all`]，但**参照系只从 `frame` 里取**。
pub fn score_all_with_frame(
    candidates: &[Candidate],
    frame: &[Candidate],
    weights: SchedulingWeights,
    cheapest_in_group: Option<Multiplier>,
    now: i64,
) -> Vec<Score> {
    score_all_with_options(
        candidates,
        frame,
        weights,
        FrameOptions {
            cheapest_in_group,
            ..FrameOptions::default()
        },
        now,
    )
}

/// 带分组倍率上限与流式标记的完整评分入口（调度器与管理台共用同一实现）。
pub fn score_all_with_options(
    candidates: &[Candidate],
    frame: &[Candidate],
    weights: SchedulingWeights,
    options: FrameOptions,
    now: i64,
) -> Vec<Score> {
    let reference = Reference::of(frame, options, now);
    let mut scores: Vec<Score> = candidates
        .iter()
        .map(|candidate| score_one(candidate, &reference, weights, now))
        .collect();
    // 以参照帧（为空时退回 candidates）的最高分为 Softmax 平移基准。
    let s_max = if frame.is_empty() || std::ptr::eq(frame, candidates) {
        scores.iter().map(|s| s.total).fold(MIN_SCORE, f64::max)
    } else {
        frame
            .iter()
            .map(|c| score_one(c, &reference, weights, now).total)
            .fold(MIN_SCORE, f64::max)
    };
    let layer_eff: f64 = if frame.is_empty() {
        candidates
            .iter()
            .map(|c| c.stats.effective_samples(now))
            .sum::<f64>()
    } else {
        frame
            .iter()
            .map(|c| c.stats.effective_samples(now))
            .sum::<f64>()
    }
    .max(MIN_SAMPLES as f64);

    for (score, candidate) in scores.iter_mut().zip(candidates.iter()) {
        let core = (SOFTMAX_BETA * (score.total - s_max)).exp();
        let floor = if is_degraded(&candidate.stats, now) {
            DEGRADED_EXPLORATION_RATIO
        } else {
            EXPLORATION
        };
        let bonus = ucb_score_bonus(&candidate.stats, layer_eff, now);
        let ucb_extra = if bonus > 0.0 {
            let boosted = (SOFTMAX_BETA * (score.total + bonus - s_max)).exp();
            (boosted - core).clamp(0.0, UCB_MAX_EXTRA_WEIGHT)
        } else {
            0.0
        };
        score.core_weight = core;
        score.exploration = floor + ucb_extra;
    }
    scores
}

fn score_one(
    candidate: &Candidate,
    reference: &Reference,
    weights: SchedulingWeights,
    now: i64,
) -> Score {
    let multiplier = match candidate.call_price {
        // 按次计费目标：复用倍率双基准算法。
        // 若存在生效按次单价上限（模型/分组上限与下游售价取严），融合 50% 相对上限余量 + 50% 同层最便宜比值；
        // 否则退化为 100% 相对同层最便宜按次目标比值。
        Some(call_price) if reference.has_call_price => {
            let own_call = call_price.to_f64();
            if own_call <= 0.0 {
                1.0
            } else {
                let limit_score = reference
                    .call_price_limit
                    .map(|lim| (1.0 - own_call / lim).clamp(0.0, 1.0));
                let rel_score = if reference.has_free_call {
                    if reference.cheapest_call_paid > 0.0 {
                        Some(
                            ((reference.cheapest_call_paid / own_call).clamp(0.0, 1.0)
                                * PAID_VS_FREE_FACTOR)
                                .clamp(MIN_SCORE, 1.0),
                        )
                    } else {
                        Some(MIN_SCORE)
                    }
                } else if reference.cheapest_call_paid > 0.0 {
                    Some((reference.cheapest_call_paid / own_call).clamp(MIN_SCORE, 1.0))
                } else {
                    None
                };
                match (limit_score, rel_score) {
                    (Some(ls), Some(rs)) => {
                        MULTIPLIER_LIMIT_WEIGHT * ls + (1.0 - MULTIPLIER_LIMIT_WEIGHT) * rs
                    }
                    (Some(ls), None) => ls,
                    (None, Some(rs)) => rs,
                    (None, None) => 1.0,
                }
            }
        }
        Some(_) => 1.0,
        None => {
            let own = candidate.multiplier.to_f64();
            if own <= 0.0 {
                1.0
            } else {
                let limit_score = reference.multiplier_limit.map(|lim| {
                    if lim > 0.0 {
                        (1.0 - own / lim).clamp(0.0, 1.0)
                    } else {
                        0.0
                    }
                });
                let rel_score = if reference.has_free {
                    if reference.cheapest_paid > 0.0 {
                        Some(
                            ((reference.cheapest_paid / own).clamp(0.0, 1.0) * PAID_VS_FREE_FACTOR)
                                .clamp(MIN_SCORE, 1.0),
                        )
                    } else {
                        Some(MIN_SCORE)
                    }
                } else if reference.cheapest_paid > 0.0 {
                    Some((reference.cheapest_paid / own).clamp(0.0, 1.0))
                } else {
                    None
                };
                match (limit_score, rel_score) {
                    (Some(ls), Some(rs)) => {
                        MULTIPLIER_LIMIT_WEIGHT * ls + (1.0 - MULTIPLIER_LIMIT_WEIGHT) * rs
                    }
                    (Some(ls), None) => ls,
                    (None, Some(rs)) => rs,
                    (None, None) => 1.0,
                }
            }
        }
    };

    let eff = candidate.stats.effective_rated_samples(now);
    let reliability = if eff >= MIN_SAMPLES as f64 {
        candidate.stats.success_rate.clamp(0.0, 1.0)
    } else if eff <= 0.0 {
        NEUTRAL
    } else {
        let sr = candidate.stats.success_rate.clamp(0.0, 1.0);
        ((sr * eff + NEUTRAL * RELIABILITY_PRIOR_WEIGHT) / (eff + RELIABILITY_PRIOR_WEIGHT))
            .clamp(0.0, 1.0)
    };

    let fallback_perf = NEUTRAL.min(reliability);
    let cache_fallback = CACHE_NEUTRAL.min(reliability);
    let (first_token, throughput, cache_hit) = if candidate.stats.is_perf_warm(now) {
        let first_token = match reference.latency_mode {
            LatencyMode::FirstToken => {
                let lat = candidate.stats.effective_first_token_ms();
                if lat > 0.0 && reference.fastest_latency.is_finite() {
                    (reference.fastest_latency / lat).clamp(0.0, 1.0)
                } else {
                    fallback_perf
                }
            }
            LatencyMode::Total => {
                let lat = candidate.stats.effective_total_ms();
                if lat > 0.0 && reference.fastest_latency.is_finite() {
                    (reference.fastest_latency / lat).clamp(0.0, 1.0)
                } else {
                    fallback_perf
                }
            }
            LatencyMode::None => fallback_perf,
        };
        let throughput = if candidate.stats.is_speed_warm(now)
            && candidate.stats.output_tps > 0.0
            && reference.highest_tps > 0.0
        {
            (candidate.stats.output_tps / reference.highest_tps).clamp(0.0, 1.0)
        } else {
            fallback_perf
        };
        let cs = candidate.stats.cache_samples;
        let cache_hit = if cs == 0 {
            cache_fallback
        } else if cs < MIN_SAMPLES {
            let raw = candidate.stats.cache_hit.clamp(0.0, 1.0);
            let n = cs as f64;
            ((raw * n + cache_fallback * CACHE_PRIOR_WEIGHT) / (n + CACHE_PRIOR_WEIGHT))
                .clamp(0.0, 1.0)
        } else {
            candidate.stats.cache_hit.clamp(0.0, 1.0)
        };
        (first_token, throughput, cache_hit)
    } else {
        (fallback_perf, fallback_perf, cache_fallback)
    };

    let mut weighted_sum =
        multiplier * f64::from(weights.multiplier) + reliability * f64::from(weights.reliability);
    let mut active_weight = f64::from(weights.multiplier + weights.reliability);
    if reference.latency_mode != LatencyMode::None {
        weighted_sum += first_token * f64::from(weights.first_token);
        active_weight += f64::from(weights.first_token);
    }
    if reference.has_throughput_dim {
        weighted_sum += throughput * f64::from(weights.throughput);
        active_weight += f64::from(weights.throughput);
    }
    if reference.has_cache_dim {
        weighted_sum += cache_hit * f64::from(weights.cache_hit);
        active_weight += f64::from(weights.cache_hit);
    }
    let raw_total = if active_weight > 0.0 {
        weighted_sum / active_weight
    } else {
        NEUTRAL
    };
    let gated = raw_total * reliability_gate(reliability, &candidate.stats, now);
    let total = if candidate.multiplier_stale {
        gated * STALE_PENALTY
    } else {
        gated
    };

    let total = total.clamp(MIN_SCORE, 1.0);
    Score {
        multiplier,
        reliability,
        first_token,
        throughput,
        cache_hit,
        total,
        exploration: 0.0,
        core_weight: 0.0,
    }
}

/// 一个候选的基础抽签权重：平移不变 Softmax 核心权重加上探索权重。
pub fn base_weight(score: &Score) -> f64 {
    let core = if score.core_weight > 0.0 {
        score.core_weight
    } else {
        (SOFTMAX_BETA * (score.total.clamp(MIN_SCORE, 1.0) - 1.0)).exp()
    };
    core + score.exploration.max(0.0)
}

/// 让软粘性命中的候选拿到 `retention` 留存概率所需的权重倍数（§10.1 修订）。
///
/// **为什么不是固定倍数。** 原实现写死 4 倍，注释说"同分候选之间约八成流量
/// 仍留在原账号"。这在**恰好两个**候选时成立，但留存率其实是
/// `b / (b + n - 1)`：3 个候选 67%、5 个候选只有 50%。现场国模分组正是
/// 5 个同优先级目标，固定 4 倍的实际留存率只有一半——每两轮就把前缀缓存
/// 重建一次，而首字延迟差着 6 倍的两个账号因此拿到几乎一样多的流量。
///
/// 这里直接按目标留存率反解。设绑定目标权重 `own`、其余之和 `others`：
/// `retention = b·own / (b·own + others)`，即
/// `b = retention/(1-retention) · others/own`。
///
/// `cap` 是必要的闸门：绑定目标已经明显落后时，反解出的倍数会很大，一个**差**
/// 账号照样能被"锁"在会话上——那正是 §10.1 修订要修的病。封顶之后留存率退化为
/// `cap·own / (cap·own + others)`：`own` 越小留存越低，差账号自然留不住，
/// 不需要再加一条分数判据。
/// 软亲和的**有效留存率**：绑定目标落后越多，留存越低（§10.1 修订的安全阀）。
///
/// 为什么必须是连续函数。硬绑定有 [`crate::routing::pin_is_outpaced`] 守门，
/// 弱绑定（软亲和）没有——它只能靠 `1 - retention` 的随机概率逃逸，留存率提到
/// 0.95 之后就变成"平均 20 轮才松手"，等于把 §10.1 修订当初要治的"锁死"请回来。
///
/// 但反过来也不能做成悬崖：早先的实现是"落后超过阈值就完全不倾斜"，而生产上
/// 四个账号的分数是 0.845 / 0.817 / 0.740 / 0.684——后两个刚好越过 0.10 的线，
/// 于是它们的会话每一轮都 100% 重抽签。那比原设计更糟：不但缓存全碎，连"倾向"
/// 都没了。
///
/// 所以这里做线性降级：`lag = 0` 时保持名义留存率，`lag ≥ tolerance` 时降到
/// 下限 `DEGRADED_RETENTION_FLOOR`。中间线性插值，让"稍微落后"和"明显落后"
/// 有区别，而不是一刀切。
///
/// 下限取 0.5：仍然偏向原账号（缓存有价值），但每两轮就重新抽一次签，
/// 让真正落后的目标在几十轮内被换掉——这是"缓存价值"与"及时止损"的折中。
pub fn soft_affinity_retention(nominal: f64, lag: f64, tolerance: f64) -> f64 {
    const DEGRADED_RETENTION_FLOOR: f64 = 0.5;
    if tolerance <= 0.0 || lag <= 0.0 {
        return nominal;
    }
    if lag >= tolerance {
        return nominal.min(DEGRADED_RETENTION_FLOOR);
    }
    let t = lag / tolerance;
    let floor = nominal.min(DEGRADED_RETENTION_FLOOR);
    nominal - (nominal - floor) * t
}

pub fn affinity_boost(weights: &[f64], bound: usize, retention: f64, cap: f64) -> Vec<f64> {
    let mut boost = vec![1.0; weights.len()];
    let Some(&own) = weights.get(bound) else {
        return boost;
    };
    if own <= 0.0 || !(0.0..1.0).contains(&retention) {
        return boost;
    }
    let others: f64 = weights
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != bound)
        .map(|(_, weight)| *weight)
        .sum();
    if others <= 0.0 {
        return boost;
    }
    boost[bound] = ((retention / (1.0 - retention)) * (others / own)).clamp(1.0, cap);
    boost
}

/// 按层内 Softmax 权重和探索权重随机排出尝试顺序（§9.5）。
///
/// `boost` 与 `scores` 等长，是**逐候选的权重倍数**（软粘性用，见 §10.1 修订）。
/// 它必须作用在**权重**上而不是分数上：分数被 `total.clamp(.., 1.0)` 夹在 1.0，
/// 若先把分数乘以倍数再夹，任何大于 1 的分数都会撞到同一个上限，倍数形同虚设，
/// 甚至会让一个已经变差的绑定目标与健康目标并列。
///
/// 返回的是**顺序**而不是单个选择：第一个是本次抽中的目标，后面是它失败后
/// 依次尝试的备选。不放回抽样天然满足"层内先耗尽再降层"（§13.1）。
pub fn weighted_order(scores: &[Score], random: &mut impl FnMut() -> f64) -> Vec<usize> {
    weighted_order_with(scores, &[], random)
}

/// 带逐候选权重倍数的加权随机排序（软粘性用）。
///
/// `boost` 为空表示没有倾斜；否则 `boost[i]` 是 `scores[i]` 的权重倍数。
pub fn weighted_order_with(
    scores: &[Score],
    boost: &[f64],
    random: &mut impl FnMut() -> f64,
) -> Vec<usize> {
    // 探索权重与核心权重相加之后再应用粘性和在途负载修正。
    let mut weights: Vec<f64> = scores
        .iter()
        .enumerate()
        .map(|(index, score)| {
            base_weight(score) * boost.get(index).copied().unwrap_or(1.0).max(0.0)
        })
        .collect();
    let mut order = Vec::with_capacity(scores.len());
    let mut remaining: Vec<usize> = (0..scores.len()).collect();

    while !remaining.is_empty() {
        let total: f64 = remaining.iter().map(|i| weights[*i]).sum();
        if total <= 0.0 || total.is_nan() {
            order.append(&mut remaining);
            break;
        }
        let mut ticket = random().clamp(0.0, 1.0) * total;
        let mut chosen = remaining.len() - 1;
        for (position, index) in remaining.iter().enumerate() {
            ticket -= weights[*index];
            if ticket <= 0.0 {
                chosen = position;
                break;
            }
        }
        let index = remaining.remove(chosen);
        weights[index] = 0.0;
        order.push(index);
    }
    order
}

/// 默认的随机源。
pub fn random_unit() -> f64 {
    let mut bytes = [0u8; 8];
    // 失败时退回 0.0：等价于总是选权重最高的那个，比 panic 好得多。
    if getrandom::fill(&mut bytes).is_err() {
        return 0.0;
    }
    (u64::from_le_bytes(bytes) >> 11) as f64 / (1u64 << 53) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn multiplier(raw: &str) -> Multiplier {
        Multiplier::parse(raw).unwrap()
    }

    /// 测试统一的时间基准：样本都"刚刚采到"，于是时间衰减不起作用，
    /// 各用例只考察它本来要考察的那条规则。
    const NOW: i64 = 1_000;

    fn warm(multiplier_raw: &str, success: f64, first_token_ms: f64, tps: f64) -> Candidate {
        Candidate {
            target_id: multiplier_raw.into(),
            multiplier: multiplier(multiplier_raw),
            call_price: None,
            multiplier_stale: false,
            stats: Stats {
                samples: MIN_SAMPLES,
                // 权重给足以跨过门槛；采样时刻就是测试用的 NOW，于是此刻
                // （now = NOW）判定为新鲜。last_sample_at 为 0 在新语义里是
                // "采样时刻未知"，等价于完全过期，不能拿来当"刚采过"。
                weight: MIN_SAMPLES as f64,
                perf_weight: MIN_SAMPLES as f64,
                speed_weight: if tps > 0.0 { MIN_SAMPLES as f64 } else { 0.0 },
                success_rate: success,
                first_token_ms,
                first_token_dev_ms: 0.0,
                total_ms: first_token_ms * 4.0,
                total_dev_ms: 0.0,
                output_tps: tps,
                // 命中率给个中间值而不是 0：本函数默认所有候选在这一维上
                // 相同，各用例只考察它自己那条规则，别让恒定低分把总分压
                // 到别的断言的阈值以下。
                cache_hit: 0.5,
                cache_samples: MIN_SAMPLES,
                last_sample_at: NOW,
                last_success_at: NOW,
                last_speed_at: if tps > 0.0 { NOW } else { 0 },
                rated_weight: None,
                last_rated_at: 0,
            },
        }
    }

    /// 固定序列的伪随机源，让加权抽样的测试可复现。
    fn sequence(values: Vec<f64>) -> impl FnMut() -> f64 {
        let mut iter = values.into_iter().cycle();
        move || iter.next().unwrap_or(0.0)
    }

    #[test]
    fn ratio_normalisation_does_not_kill_a_marginally_worse_target() {
        // §9.4 的核心例子：0.50 / 0.50 / 0.51 用 min-max 会把第三个打成 0 分。
        let candidates = vec![
            warm("0.5", 1.0, 1000.0, 50.0),
            warm("0.50", 1.0, 1000.0, 50.0),
            warm("0.51", 1.0, 1000.0, 50.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert!(
            (scores[2].multiplier - 0.98).abs() < 0.01,
            "{:?}",
            scores[2]
        );
        // 均衡预设五项等权。缓存命中率为 0.5，其余三个非价格维度均为 1。
        let expected = (0.50 / 0.51 + 1.0 + 0.5 + 1.0 + 1.0) / 5.0;
        assert!((scores[2].total - expected).abs() < 1e-9);
        assert!(scores[0].total - scores[2].total < 0.005);
    }

    #[test]
    fn identical_values_keep_the_dimension_alive() {
        // 同值时 min-max 会让整个维度失效；比值归一化仍给出满分。
        let candidates = vec![
            warm("0.5", 1.0, 800.0, 60.0),
            warm("0.50", 1.0, 800.0, 60.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert_eq!(scores[0].multiplier, 1.0);
        assert_eq!(scores[1].multiplier, 1.0);
        assert_eq!(scores[0].first_token, 1.0);
    }

    #[test]
    fn a_large_multiplier_gap_is_reflected_proportionally() {
        // 0.05 / 0.08：min-max 给 1.0 / 0.0，比值给 1.0 / 0.63。
        let candidates = vec![
            warm("0.05", 1.0, 900.0, 40.0),
            warm("0.08", 1.0, 900.0, 40.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert!(
            (scores[1].multiplier - 0.625).abs() < 0.01,
            "{:?}",
            scores[1]
        );
    }

    #[test]
    fn cold_targets_use_a_neutral_performance_score_but_a_real_multiplier_score() {
        let mut cold = warm("0.1", 1.0, 100.0, 100.0);
        // 尚无任何观测时可靠性与性能各维均为中性分；有少量观测但不足门槛时，
        // 性能三维仍取中性分，可靠性则按贝叶斯先验平滑收缩（见下一个测试）。
        cold.stats.weight = 0.0;
        cold.stats.perf_weight = 0.0;
        let candidates = vec![cold, warm("0.2", 1.0, 900.0, 40.0)];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);

        assert_eq!(scores[0].reliability, NEUTRAL);
        assert_eq!(scores[0].first_token, NEUTRAL);
        assert_eq!(scores[0].throughput, NEUTRAL);
        // 倍率维照常参与：新目标便宜就是便宜。
        assert_eq!(scores[0].multiplier, 1.0);
        assert!(scores[1].multiplier < 1.0);
    }

    #[test]
    fn a_cold_target_cannot_define_the_reference_frame() {
        // 一个只跑过两次、恰好很快的目标不该把所有成熟目标压成低分。
        let mut lucky = warm("0.5", 1.0, 10.0, 500.0);
        lucky.stats.weight = 2.0;
        lucky.stats.perf_weight = 2.0;
        // 另有两个成熟目标，参照系才成立（只有一个热目标时全体中性，见下一个测试）。
        let candidates = vec![
            lucky,
            warm("0.5", 1.0, 1000.0, 50.0),
            warm("0.5", 1.0, 2000.0, 25.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert_eq!(scores[1].first_token, 1.0, "成熟目标仍是参照系里最快的");
        assert_eq!(scores[1].throughput, 1.0);
        // 跑过两次的那个目标（10ms、500tps）没有资格参与参照系。
        assert!(scores[0].first_token < 1.0);
    }

    /// **一个**热目标不构成参照系（§9.4 修订）。
    ///
    /// 只把自己算成"全组最快"，性能分就会自动拉满，与它实际快慢无关；
    /// 这会把"最先拿到样本的目标"永久钉在榜首，形成赢家通吃。不足两个热目标
    /// 时全体退回中性分，先按倍率与探索口粮铺开流量，等样本够了再让性能说话。
    #[test]
    fn a_single_warm_target_does_not_become_the_whole_reference_frame() {
        // 唯一的热目标速度其实很平庸（5 秒首字、5 tps），冷目标连样本都没有。
        let only_warm = warm("0.5", 1.0, 5000.0, 5.0);
        let cold = Candidate {
            stats: Stats::default(),
            ..only_warm.clone()
        };

        let scores = score_all(&[only_warm, cold], SchedulingWeights::default(), None, NOW);
        // 它是参照系里唯一的点，但一个点不构成参照系：不给它满分。
        assert_eq!(
            scores[0].first_token, NEUTRAL,
            "一个热目标不足以定义最快的参照系"
        );
        assert_eq!(scores[0].throughput, NEUTRAL);
        // 冷目标同样中性：两者在性能维度上被拉平，只剩可靠性与倍率说话。
        assert_eq!(scores[1].first_token, NEUTRAL);
        assert_eq!(scores[1].throughput, NEUTRAL);
        assert_eq!(scores[0].first_token, scores[1].first_token);
        assert_eq!(scores[0].throughput, scores[1].throughput);
    }

    /// 两个热目标时参照系恢复正常：快的那一个拿到性能满分。
    #[test]
    fn two_warm_targets_restore_the_reference_frame() {
        let candidates = vec![
            warm("0.5", 1.0, 10.0, 500.0),
            warm("0.5", 1.0, 1000.0, 50.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert_eq!(scores[0].first_token, 1.0);
        assert_eq!(scores[0].throughput, 1.0);
        assert!(scores[1].first_token < 1.0);
    }

    /// 有效样本量随时间衰减：半衰期处恰好剩一半。
    #[test]
    fn evidence_decays_with_a_half_life() {
        let mut stats = Stats::default();
        // 一瞬间喂 10 条（此刻 weight = 10）。
        for _ in 0..10 {
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(100)),
                    total: Duration::from_millis(400),
                    output_tokens: Some(30),
                    cache_hit: None,
                    sticky_kept: false,
                },
                NOW,
            );
        }
        assert!((stats.effective_samples(NOW) - 10.0).abs() < 1e-9);
        let half = NOW + SAMPLE_HALF_LIFE_SECS as i64;
        assert!(
            (stats.effective_samples(half) - 5.0).abs() < 1e-6,
            "半衰期处应剩一半，实际 {}",
            stats.effective_samples(half)
        );
        // 两个半衰期后剩四分之一。
        let two = NOW + 2 * SAMPLE_HALF_LIFE_SECS as i64;
        assert!((stats.effective_samples(two) - 2.5).abs() < 1e-6);
        // 累计条数不受衰减影响（它只是"采过多少条"的展示值）。
        assert_eq!(stats.samples, 10);
    }

    /// 持续观测会收敛到一个与阈值无关的高位：门槛只影响"多久被采信"，
    /// 不影响稳定态。这正是"10 与 20 差别不大"的量化依据。
    #[test]
    fn steady_state_evidence_dwarfs_the_threshold() {
        let mut stats = Stats::default();
        // 每 60 秒一次，跑 30 分钟。
        let mut at = NOW;
        for _ in 0..30 {
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(100)),
                    total: Duration::from_millis(400),
                    output_tokens: Some(30),
                    cache_hit: None,
                    sticky_kept: false,
                },
                at,
            );
            at += 60;
        }
        let effective = stats.effective_samples(at);
        assert!(
            effective > 25.0,
            "每分钟一次时稳态有效样本量应当远高于门槛，实际 {effective}"
        );
        assert!(stats.is_warm(at));
    }

    /// **核心回归**：一个上周很快、此后没被采样的账号，必须退出参照系，
    /// 不能继续把当下正常的账号压成低分（§9.4 修订）。
    #[test]
    fn a_stale_target_stops_defining_the_reference_frame() {
        let week = 7 * 24 * 3600;
        // 三个账号：一个"陈旧很快"（从未参与本次评分的时间窗口），
        // 两个当下正常。
        let stale = Candidate {
            target_id: "stale".into(),
            multiplier: multiplier("0.5"),
            call_price: None,
            multiplier_stale: false,
            stats: Stats {
                samples: 300,
                weight: 300.0,
                perf_weight: 300.0,
                speed_weight: 300.0,
                success_rate: 1.0,
                first_token_ms: 200.0,
                first_token_dev_ms: 0.0,
                total_ms: 1_000.0,
                total_dev_ms: 0.0,
                output_tps: 80.0,
                cache_hit: 0.5,
                cache_samples: 300,
                // 一周前采样过。
                last_sample_at: NOW - week,
                last_success_at: NOW - week,
                last_speed_at: NOW - week,
                rated_weight: None,
                last_rated_at: 0,
            },
        };
        let normal = |id: &str, first_ms: f64| Candidate {
            target_id: id.into(),
            multiplier: multiplier("0.5"),
            call_price: None,
            multiplier_stale: false,
            stats: Stats {
                samples: 300,
                weight: 300.0,
                perf_weight: 300.0,
                speed_weight: 300.0,
                success_rate: 1.0,
                first_token_ms: first_ms,
                first_token_dev_ms: 0.0,
                total_ms: 4_000.0,
                total_dev_ms: 0.0,
                output_tps: 30.0,
                cache_hit: 0.5,
                cache_samples: 300,
                last_sample_at: NOW,
                last_success_at: NOW,
                last_speed_at: NOW,
                rated_weight: None,
                last_rated_at: 0,
            },
        };

        let candidates = vec![stale, normal("b", 800.0), normal("c", 1000.0)];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);

        // 陈旧账号退回中性分，不再以"全组最快"的身份出现。
        assert_eq!(
            scores[0].first_token, NEUTRAL,
            "一周前的证据不得继续定义参照系"
        );
        assert_eq!(scores[0].throughput, NEUTRAL);
        // 当下正常的账号之间仍然正常比较：最快的拿满分。
        assert_eq!(scores[1].first_token, 1.0, "当下最快的就是参照系里最快的");
        assert!(scores[2].first_token < 1.0);
        assert!(
            scores[1].first_token > scores[0].first_token,
            "正常账号必须高于陈旧账号，否则旧分数会一直压住它们"
        );
    }

    /// **现场回归**：慢账号不能被时间衰减踢出参照系。
    ///
    /// 现场（gpt-boom / gpt-5.6-sol）除主力外四个账号的实测速率是
    /// 0.71~2.30 条/小时；半衰期如果取得太短（例如最初写的 3 小时，门槛速率
    /// 2.31 条/小时），三个慢账号会被判成"冷"，参照系重新退化回"只有主力一个
    /// 热目标"——那正是要修的那个病，而且会被这个参数变相放大。
    ///
    /// 这里按现场最慢的实际速率（0.71 条/小时 ≈ 每 85 分钟一条）喂一整天的
    /// 样本，断言它仍然算"热"。
    #[test]
    fn the_half_life_keeps_a_slow_but_steady_target_warm() {
        // 0.71 条/小时 —— 现场最慢账号的实测速率。
        let interval = (3600.0 / 0.71) as i64;
        let mut stats = Stats::default();
        let mut at = NOW;
        // 连续观测 48 小时（远超一个半衰期，进入稳态）。
        let mut fed = 0;
        while at < NOW + 48 * 3600 {
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(900)),
                    total: Duration::from_millis(4_000),
                    output_tokens: Some(30),
                    cache_hit: None,
                    sticky_kept: false,
                },
                at,
            );
            fed += 1;
            at += interval;
        }
        let effective = stats.effective_samples(at);
        assert!(
            fed > 30,
            "48 小时里按 0.71/小时应当采到 30 条以上，实际 {fed}"
        );
        assert!(
            stats.is_warm(at),
            "0.71 条/小时的稳定账号必须仍然算热，否则它会被踢出参照系；             稳态有效样本量 = {effective}（门槛 {MIN_SAMPLES}）"
        );
    }

    /// 反面：真正的闲置必须让证据过期。
    #[test]
    fn sustained_idleness_does_expire_the_evidence() {
        let mut stats = Stats::default();
        for _ in 0..300 {
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(200)),
                    total: Duration::from_millis(1_000),
                    output_tokens: Some(80),
                    cache_hit: None,
                    sticky_kept: false,
                },
                NOW,
            );
        }
        assert!(stats.is_warm(NOW));
        // 一个半衰期后还剩一半（150），仍然可信——这是有意的容忍度。
        assert!(stats.is_warm(NOW + SAMPLE_HALF_LIFE_SECS as i64));
        // 五天之后彻底过期：不再以旧分数占住参照系。
        assert!(!stats.is_warm(NOW + 5 * 24 * 3600));
    }

    /// 反面：同一个账号只要**重新被采样**，就立刻回到参照系。
    ///
    /// 这保证衰减不会变成"永久惩罚"——它只是要求证据保持新鲜。
    #[test]
    fn a_refreshed_target_rejoins_the_reference_frame() {
        let week = 7 * 24 * 3600;
        let mut stats = Stats {
            samples: 300,
            weight: 300.0,
            perf_weight: 300.0,
            speed_weight: 300.0,
            success_rate: 1.0,
            first_token_ms: 200.0,
            first_token_dev_ms: 0.0,
            total_ms: 1_000.0,
            total_dev_ms: 0.0,
            output_tps: 80.0,
            cache_hit: 0.5,
            cache_samples: 300,
            last_sample_at: NOW - week,
            last_success_at: NOW - week,
            last_speed_at: NOW - week,
            rated_weight: None,
            last_rated_at: 0,
        };
        assert!(!stats.is_warm(NOW), "一周没采样时不可信");

        // 采一次：权重从 0 重新累积（旧权重已经完全过期）。
        stats.observe(
            &Sample {
                success: true,
                kind: SampleKind::Rated,
                first_token: Some(Duration::from_millis(200)),
                total: Duration::from_millis(1_000),
                output_tokens: Some(80),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW,
        );
        assert!(
            (stats.effective_samples(NOW) - 1.0).abs() < 1e-9,
            "过期权重不得复活"
        );
        assert!(!stats.is_warm(NOW), "一条新样本还不够回到可信");

        // 继续采样直到重新可信。注意不能断言"恰好 N 条就够"：有效样本量是
        // **带衰减累加**的量，观测之间总要衰减掉一点，因此跨时间的 N 条会
        // 略小于 N。门槛量的是"当下证据有多厚"，不是"采过多少条"。
        let mut at = NOW;
        let mut fed = 1;
        while !stats.is_warm(at) {
            at += 60;
            fed += 1;
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(200)),
                    total: Duration::from_millis(1_000),
                    output_tokens: Some(80),
                    cache_hit: None,
                    sticky_kept: false,
                },
                at,
            );
            assert!(fed < 30, "重新采样后应当很快回到可信，实际喂了 {fed} 条");
        }
        assert!(
            fed >= MIN_SAMPLES as usize,
            "至少要有门槛那么多条证据，实际 {fed}"
        );
    }

    /// 采样时刻未知（老库快照）按完全过期处理，不得靠一次观测复活旧权重。
    #[test]
    fn unknown_sample_time_never_claims_freshness() {
        let stats = Stats {
            samples: 500,
            weight: 500.0,
            perf_weight: 500.0,
            speed_weight: 500.0,
            success_rate: 1.0,
            first_token_ms: 100.0,
            first_token_dev_ms: 0.0,
            total_ms: 400.0,
            total_dev_ms: 0.0,
            output_tps: 50.0,
            cache_hit: 0.5,
            cache_samples: 500,
            last_sample_at: 0,
            last_success_at: 0,
            last_speed_at: 0,
            rated_weight: None,
            last_rated_at: 0,
        };
        assert_eq!(stats.effective_samples(1_000_000), 0.0);
        assert!(!stats.is_warm(1_000_000));
    }

    /// 门槛本身是 10（§9.4 修订）：滑动证据下它只影响首次接入。
    #[test]
    fn the_warm_threshold_is_the_documented_value() {
        assert_eq!(MIN_SAMPLES, 10);
    }

    /// 恢复快照不能把"快照写入时刻"冒充成"最近采样时刻"（§9.5）。
    ///
    /// `export()` 每 60 秒把所有行的 `updated_at` 刷成当前时间，所以一个几天没
    /// 请求的目标也会看起来刚更新过。如果拿它当采样时刻，陈旧目标在重启后既
    /// 拿不到放大的口粮，又会带着旧分数继续占着参照系（§9.4 修订）。
    #[test]
    fn a_restored_snapshot_counts_as_stale_not_fresh() {
        let registry = Registry::new();
        registry.restore(&[PerfSnapshotRow {
            target_id: "t1".into(),
            protocol: crate::domain::Protocol::OpenAiChat,
            streaming: false,
            samples: 500,
            // 老库没有 weight 列，兜底用累计条数。
            weight: 0.0,
            perf_weight: 0.0,
            speed_weight: 0.0,
            success_rate: 1.0,
            first_token_ms: 100.0,
            first_token_dev_ms: 0.0,
            total_ms: 400.0,
            total_dev_ms: 0.0,
            output_tps: 50.0,
            cache_hit: 0.4,
            cache_samples: 500,
            // 老库也没有"真正的采样时刻"。
            last_sample_at: 0,
            last_success_at: 0,
            last_speed_at: 0,
            rated_weight: None,
            last_rated_at: 0,
            updated_at: 1_000_000,
        }]);
        let stats = registry.stats(
            "t1",
            Dimension {
                protocol: crate::domain::Protocol::OpenAiChat,
                streaming: false,
            },
        );
        assert_eq!(stats.samples, 500);
        assert_eq!(stats.last_sample_at, 0, "快照没有采样时刻，必须按陈旧处理");
        assert!(
            !stats.is_warm(1_000_000),
            "采样时刻未知时不得声称可信，否则它会带着旧分数占住参照系"
        );
        assert_eq!(
            stats.effective_samples(1_000_000),
            0.0,
            "采样时刻未知等于完全过期"
        );
        assert!(
            exploration_floor_for(1.0, &stats, 1_000_000) >= EXPLORATION,
            "陈旧目标至少拿到相对基础口粮"
        );
    }

    /// ⑤ 探索口粮按**证据缺口**放大，而不是按闲置时长（§9.5）。
    ///
    /// 旧实现按闲置时长放大（10 分钟翻倍），与证据 24 小时半衰期差了两个数量级，
    /// 于是任何闲置超过 1 小时的目标都会拿到满档口粮——哪怕它有两万个样本。
    /// 现场四个账号因此全部拿到 0.24 的口粮，把配比抹平了 12 个百分点。
    #[test]
    fn the_exploration_allowance_follows_the_evidence_gap() {
        // 证据充足：只吃基础口粮，闲置再久也一样（不再跟着时间放大）。
        let warm = Stats {
            samples: 500,
            weight: 500.0,
            last_sample_at: 1_000,
            ..Stats::default()
        };
        assert!((exploration_floor(&warm, 1_000) - EXPLORATION).abs() < 1e-12);
        // 闲置 2 小时（生产现场的典型间隔）仍然只吃基础口粮。
        assert!(
            (exploration_floor(&warm, 1_000 + 7_200) - EXPLORATION).abs() < 1e-12,
            "证据够的目标不该因为闲置 2 小时就领口粮"
        );

        // 证据不足：按缺口放大。样本越少口粮越大。
        let thin = Stats {
            samples: 1,
            weight: 1.0,
            last_sample_at: 1_000,
            ..Stats::default()
        };
        let thin_floor = exploration_floor(&thin, 1_000);
        assert!(
            thin_floor > EXPLORATION,
            "证据不足必须通过 UCB 放大：{thin_floor}"
        );
        assert!(
            thin_floor <= EXPLORATION + UCB_MAX_EXTRA_WEIGHT + 1e-12,
            "但不得超过 UCB 探索上限"
        );

        // 从没采样过的目标拿到的探索权重严格大于已有 1 条样本的目标。
        let brand_new = exploration_floor(&Stats::default(), 1_000);
        assert!(
            brand_new >= thin_floor,
            "零样本目标的 UCB 探索权重不应低于已有样本的目标：{brand_new} vs {thin_floor}"
        );
    }

    /// 上半条的效果：陈旧目标的份额确实被抬起来，但仍然抢不走主力。
    #[test]
    fn the_stale_allowance_shifts_share_toward_the_unmeasured_target() {
        let hot = score(0.95);
        let stale_but_untouched = score(0.55);
        let stale_with_allowance = Score {
            exploration: EXPLORATION + UCB_MAX_EXTRA_WEIGHT,
            ..stale_but_untouched
        };
        let without = simulate(&[hot, stale_but_untouched], 40_000);
        let with = simulate(&[hot, stale_with_allowance], 40_000);
        assert!(
            with[1] > without[1] * 1.5,
            "陈旧目标必须拿到明显更多口粮：{without:?} -> {with:?}"
        );
        assert!(with[1] < 0.5, "但主力仍然拿走大多数流量：{with:?}");
    }

    #[test]
    fn the_exploration_floor_keeps_every_candidate_fed() {
        let share = simulate(&[score(0.95), score(0.55)], 40_000);
        // 主力仍然拿走绝大多数流量：底权不是平均分配。
        assert!(share[0] > 0.9, "主力应当拿到绝大多数流量：{share:?}");
        // 但弱者必须拿得到足够的样本量级：>3% 意味着 600 次请求就能攒到 20 个。
        assert!(
            share[1] > 0.03,
            "弱者必须攒得到样本，否则永远回不到评分里：{share:?}"
        );
    }

    #[test]
    fn reliability_is_scored_not_merely_left_to_the_breaker() {
        // 稳定 85% 成功率永远不会被熔断，但每 7 次就要重试一次，必须降分。
        let candidates = vec![
            warm("0.5", 1.0, 900.0, 50.0),
            warm("0.50", 0.85, 900.0, 50.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert!(scores[1].total < scores[0].total);
    }

    /// 缓存命中率是第五个评分维度：命中率高的目标必须拿到更高分，且它
    /// 天然 0-1，不参与参照系归一化（同可靠性）。
    #[test]
    fn cache_hit_is_scored_directly_without_a_reference_frame() {
        // 两个目标的命中率相差一倍，其余维度完全相同。
        let high = Candidate {
            stats: Stats {
                cache_hit: 0.8,
                cache_samples: MIN_SAMPLES,
                ..warm("0.5", 1.0, 900.0, 50.0).stats
            },
            ..warm("0.5", 1.0, 900.0, 50.0)
        };
        let low = Candidate {
            stats: Stats {
                cache_hit: 0.4,
                cache_samples: MIN_SAMPLES,
                ..warm("0.5", 1.0, 900.0, 50.0).stats
            },
            ..warm("0.50", 1.0, 900.0, 50.0)
        };
        let scores = score_all(&[high, low], SchedulingWeights::default(), None, NOW);
        // 得分就是命中率本身，不经任何参照系换算。
        assert!((scores[0].cache_hit - 0.8).abs() < 1e-9, "{:?}", scores[0]);
        assert!((scores[1].cache_hit - 0.4).abs() < 1e-9, "{:?}", scores[1]);
        assert!(scores[0].total > scores[1].total, "命中率必须参与总分");
    }

    /// 上游从没上报过缓存用量时取中性分，不能按 0 算。
    ///
    /// 「没上报」和「没命中」是两件事：不做缓存的站点永远报不出这个字段，
    /// 按 0 记等于因为它们的上报习惯把权重白扣掉一档。
    #[test]
    fn an_unreported_cache_usage_gets_the_neutral_score() {
        let silent = Candidate {
            stats: Stats {
                // 命中率是 0，但一次都没采到过——那是「不知道」。
                cache_hit: 0.0,
                cache_samples: 0,
                ..warm("0.5", 1.0, 900.0, 50.0).stats
            },
            ..warm("0.5", 1.0, 900.0, 50.0)
        };
        // 另一个目标确实一次都没命中（采到过，值就是 0）。
        let really_missed = Candidate {
            stats: Stats {
                cache_hit: 0.0,
                cache_samples: MIN_SAMPLES,
                ..warm("0.50", 1.0, 900.0, 50.0).stats
            },
            ..warm("0.50", 1.0, 900.0, 50.0)
        };
        let scores = score_all(
            &[silent, really_missed],
            SchedulingWeights::default(),
            None,
            NOW,
        );
        assert_eq!(scores[0].cache_hit, CACHE_NEUTRAL, "没上报 ≠ 没命中");
        assert_eq!(scores[1].cache_hit, 0.0, "真的一次没命中就该是 0");
        assert!(scores[0].total > scores[1].total);
    }

    /// 缓存命中率的 0 是正常取值，不能像延迟那样被当成「还没初始化」。
    ///
    /// 用 `ewma_or_seed` 时「0 就是没数据」，于是一个持续 0 命中的目标每次
    /// 观测都会被当成首次、直接覆盖成观测值——一旦有一次命中，旧的分母就
    /// 丢了，命中率会被瞬间拉满。
    #[test]
    fn a_zero_cache_hit_is_a_value_not_an_uninitialised_slot() {
        let mut stats = Stats::default();
        // 先 20 次全命中。
        for _ in 0..20 {
            stats.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: None,
                    total: Duration::from_millis(100),
                    output_tokens: None,
                    cache_hit: Some(1.0),
                    sticky_kept: false,
                },
                NOW,
            );
        }
        let warm_hit = stats.cache_hit;
        // 之后 20 次粘性续轮仍全不命中（证明该站点确实不做缓存）：EWMA 必须一路下来。
        for _ in 0..20 {
            stats.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: None,
                    total: Duration::from_millis(100),
                    output_tokens: None,
                    cache_hit: Some(0.0),
                    sticky_kept: true,
                },
                NOW,
            );
        }
        assert!(warm_hit > 0.9);
        assert!(
            stats.cache_hit < 0.05,
            "持续不命中必须把命中率真的压下来，实际 {}",
            stats.cache_hit
        );
        assert_eq!(stats.cache_samples, 40);
    }

    #[test]
    fn a_stale_multiplier_is_penalised_but_still_selectable() {
        let mut stale = warm("0.5", 1.0, 900.0, 50.0);
        stale.multiplier_stale = true;
        let candidates = vec![warm("0.5", 1.0, 900.0, 50.0), stale];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert!(scores[1].total < scores[0].total);
        assert!(scores[1].total > 0.0, "宽限期内仍可参与调度");
    }

    #[test]
    fn the_group_wide_frame_keeps_multiplier_scores_comparable_across_models() {
        // 分组里最便宜的是 0.1，但这个模型的候选最低只有 0.5：倍率得分必须
        // 按分组算，否则同一个账号在不同模型下会得到不同的倍率分。
        let candidates = vec![warm("0.5", 1.0, 900.0, 50.0)];
        let scores = score_all(
            &candidates,
            SchedulingWeights::default(),
            Some(multiplier("0.1")),
            0,
        );
        assert!((scores[0].multiplier - 0.2).abs() < 1e-9);
    }

    #[test]
    fn weights_actually_shift_the_ranking() {
        // 便宜但慢 vs 贵但快：把权重全给倍率，便宜的应当胜出；全给首字，反之。
        let candidates = vec![
            warm("0.2", 1.0, 3000.0, 20.0),
            warm("0.8", 1.0, 300.0, 20.0),
        ];
        let cost_first = score_all(
            &candidates,
            SchedulingWeights {
                multiplier: 100,
                reliability: 0,
                first_token: 0,
                throughput: 0,
                cache_hit: 0,
            },
            None,
            0,
        );
        assert!(cost_first[0].total > cost_first[1].total);

        let latency_first = score_all(
            &candidates,
            SchedulingWeights {
                multiplier: 0,
                reliability: 0,
                first_token: 100,
                throughput: 0,
                cache_hit: 0,
            },
            None,
            0,
        );
        assert!(latency_first[1].total > latency_first[0].total);
    }

    #[test]
    fn a_small_score_gap_splits_traffic_almost_evenly() {
        let scores = vec![score(0.95), score(0.94)];
        let share = simulate(&scores, 20_000);
        assert!(
            (share[0] - 0.5).abs() < 0.1,
            "分差小时应当接近均分，实际 {share:?}"
        );
    }

    #[test]
    fn a_large_score_gap_still_leaves_the_backup_some_rations() {
        let scores = vec![score(0.95), score(0.55)];
        let share = simulate(&scores, 40_000);
        assert!(share[0] > 0.9, "主力应当拿到绝大多数流量：{share:?}");
        assert!(
            share[1] > 0.0005,
            "备胎必须留有保命口粮，否则它的 EWMA 会一直停在三天前：{share:?}"
        );
        assert!(share[1] < 0.08, "备胎不该拿到接近均分的流量：{share:?}");
    }

    #[test]
    fn the_documented_example_reproduces() {
        // §9.5：A 0.96 / B 0.84 → 74% / 26%
        let share = simulate(&[score(0.96), score(0.84)], 40_000);
        assert!((share[0] - 0.74).abs() < 0.03, "{share:?}");
    }

    /// 软粘性的倍数必须作用在**权重**上，不能作用在分数上（§10.1 修订）。
    ///
    /// 这条测试钉的是这个修复里最危险的一个坑。分数被 `total.clamp(MIN_SCORE, 1.0)`
    /// 夹在 1.0，把倍数乘在**分数**上再夹会得到一个**非单调**的有效倍数：
    ///
    /// | 绑定目标分数 | 乘分数再夹的有效倍数 |
    /// |---|---|
    /// | 0.90 | 2.3x |
    /// | 0.80 | 6.0x |
    /// | 0.40 | **1526x** |
    /// | ≤0.25 | 65536x（撞满分） |
    ///
    /// 也就是说**越差的绑定目标反而被放大得越狠**：一个已经掉到 0.40 的账号会
    /// 从健康的 0.90 手里抢走约七成流量——正是本修复要解决的问题换了个形式复发。
    /// 正确做法是让倍数与分数无关，这里用两个不同分数段验证有效倍数恒定。
    #[test]
    fn the_soft_affinity_boost_scales_weights_not_scores() {
        // 有效倍数 = (权重比) / (分数^k 比)，应当恒等于声明的 4 倍。
        let effective = |bound_score: f64, other_score: f64| {
            let scores = vec![score(other_score), score(bound_score)];
            let plain = simulate_with_boost(&scores, &[], 200_000);
            let boosted = simulate_with_boost(&scores, &[1.0, 4.0], 200_000);
            (boosted[1] / plain[1]) * (plain[0] / boosted[0])
        };

        // 分数高低完全不影响有效倍数——这正是"作用在权重上"的定义。
        for (bound, other) in [(0.85, 0.80), (0.60, 0.90), (0.40, 0.90), (0.30, 0.95)] {
            let ratio = effective(bound, other);
            assert!(
                (ratio - 4.0).abs() < 0.6,
                "分数 {bound}/{other} 的有效倍数应当恒为 4 倍，实际 {ratio:.2}"
            );
        }

        // 同分候选：约八成流量留在绑定目标（4 倍权重的直观含义）。
        let equal = simulate_with_boost(&[score(0.8), score(0.8)], &[1.0, 4.0], 40_000);
        assert!(
            (equal[1] - 0.8).abs() < 0.05,
            "同分时绑定目标应当拿到约八成：{equal:?}"
        );

        // 一个**已经变差**的绑定目标不该靠倍数反超健康目标。
        let degraded = simulate_with_boost(&[score(0.90), score(0.40)], &[1.0, 4.0], 40_000);
        assert!(
            degraded[0] > degraded[1],
            "健康目标必须仍然占优，变差的绑定目标不能反超：{degraded:?}"
        );
    }

    /// **现场回归**：留存率必须与候选个数无关（§10.1 修订）。
    ///
    /// 原实现把"约八成流量留在原账号"写死成固定 4 倍权重。8 成只在**恰好两个**
    /// 候选时成立：同分时留存率是 `b / (b + n - 1)`，3 个候选 67%、5 个候选只剩
    /// 50%。现场国模分组正是 5 个同优先级目标，固定倍数因此每两轮就换一次渠道。
    /// 这里断言反解出来的倍数能把留存率稳定钉在目标值上。
    #[test]
    fn affinity_retention_holds_regardless_of_candidate_count() {
        let retention = 0.8;
        let cap = AFFINITY_RETENTION_TEST_CAP;
        for n in 2..=6 {
            // 同分候选：不含口粮，纯粹比较倍数是否按 n 反解。
            let weights = vec![1.0_f64; n];
            let boost = affinity_boost(&weights, 0, retention, cap);
            // 同分时候所需倍数 = retention/(1-retention) · (n-1) = 4·(n-1)。
            // 关键就是它**随 n 增长**：固定 4 倍在 n=5 时只留下 50% 流量。
            let expected = (4.0 * (n - 1) as f64).min(cap);
            assert!(
                (boost[0] - expected).abs() < 1e-9,
                "n={n} 个同分候选时应得 {expected} 倍，实际 {}",
                boost[0]
            );
            // 用抽签实测留存率。
            let scores: Vec<Score> = (0..n).map(|_| score(0.8)).collect();
            let share = simulate_with_boost(&scores, &boost, 40_000);
            assert!(
                (share[0] - retention).abs() < 0.05,
                "n={n} 候选时留存率应当稳定在 {retention}，实际 {share:?}"
            );
        }
    }

    /// 反解出的倍数必须封顶：绑定目标明显落后时不能被"锁死"。
    #[test]
    fn the_affinity_boost_is_capped_so_a_bad_target_still_yields() {
        let cap = 4.0;
        // 绑定目标权重极小（远差于对手）：反解会要求极大的倍数。
        let weights = vec![0.0001, 1.0];
        let boost = affinity_boost(&weights, 0, 0.8, cap);
        assert_eq!(boost[0], cap, "倍数必须被 cap 截断");
        // 封顶之后差目标依然留不住：留存率退化为 cap·own/(cap·own+others)。
        let scores = vec![score(0.30), score(0.95)];
        let share = simulate_with_boost(&scores, &boost, 40_000);
        assert!(
            share[1] > share[0],
            "封顶之后健康目标必须仍然占优，差目标不得被锁死：{share:?}"
        );
    }

    /// 测试里沿用的倍数上限，与生产常量保持一致的可比语义。
    const AFFINITY_RETENTION_TEST_CAP: f64 = 64.0;

    #[test]
    fn every_candidate_appears_exactly_once_in_the_attempt_order() {
        let scores = vec![score(0.9), score(0.5), score(0.1)];
        let mut random = sequence(vec![0.99, 0.5, 0.0]);
        let mut order = weighted_order(&scores, &mut random);
        order.sort_unstable();
        assert_eq!(order, vec![0, 1, 2], "不放回抽样必须覆盖全部候选");
    }

    #[test]
    fn a_zero_scoring_candidate_is_still_reachable() {
        // 分数被夹到下限而不是 0：合格目标不能因为一时的坏分数彻底消失。
        let scores = vec![
            Score {
                multiplier: 0.0,
                reliability: 0.0,
                first_token: 0.0,
                throughput: 0.0,
                cache_hit: 0.0,
                total: 0.0,
                exploration: EXPLORATION,
                core_weight: 0.0,
            },
            score(0.9),
        ];
        let mut random = sequence(vec![0.999999]);
        let order = weighted_order(&scores, &mut random);
        assert_eq!(order.len(), 2);
    }

    fn score(total: f64) -> Score {
        Score {
            multiplier: total,
            reliability: total,
            first_token: total,
            throughput: total,
            cache_hit: total,
            total,
            exploration: EXPLORATION,
            core_weight: 0.0,
        }
    }

    /// 同 `simulate`，但可以给每个候选一个权重倍数（软粘性）。
    fn simulate_with_boost(scores: &[Score], boost: &[f64], rounds: usize) -> Vec<f64> {
        let mut counts = vec![0usize; scores.len()];
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut random = || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11) as f64 / (1u64 << 53) as f64
        };
        for _ in 0..rounds {
            let order = weighted_order_with(scores, boost, &mut random);
            counts[order[0]] += 1;
        }
        counts
            .into_iter()
            .map(|count| count as f64 / rounds as f64)
            .collect()
    }

    /// 用均匀随机源模拟多轮抽签，返回每个候选被抽为第一名的比例。
    fn simulate(scores: &[Score], rounds: usize) -> Vec<f64> {
        let mut counts = vec![0usize; scores.len()];
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut random = || {
            // xorshift64*：测试内自带确定性随机源，不依赖外部 crate。
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11) as f64 / (1u64 << 53) as f64
        };
        for _ in 0..rounds {
            let order = weighted_order(scores, &mut random);
            counts[order[0]] += 1;
        }
        counts
            .into_iter()
            .map(|count| count as f64 / rounds as f64)
            .collect()
    }

    #[test]
    fn ewma_weights_recent_requests_more_heavily() {
        let mut stats = Stats::default();
        for _ in 0..50 {
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(1000)),
                    total: Duration::from_millis(4000),
                    output_tokens: Some(400),
                    cache_hit: None,
                    sticky_kept: false,
                },
                0,
            );
        }
        assert!((stats.first_token_ms - 1000.0).abs() < 1.0);
        // 流式优先扣除首字耗时（4s - 1s = 3s）：400 / 3s = 133.33 token/s。
        assert!(
            (stats.output_tps - (400.0 / 3.0)).abs() < 1.0,
            "实际 {}",
            stats.output_tps
        );

        // 变快之后要在几十个样本内跟上，而不是被历史拖住。
        for _ in 0..20 {
            stats.observe(
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(200)),
                    total: Duration::from_millis(1000),
                    output_tokens: Some(400),
                    cache_hit: None,
                    sticky_kept: false,
                },
                0,
            );
        }
        assert!(stats.first_token_ms < 400.0, "{}", stats.first_token_ms);
    }

    #[test]
    fn a_failed_request_lowers_reliability_without_faking_speed() {
        let mut stats = Stats::default();
        stats.observe(
            &Sample {
                success: true,
                kind: SampleKind::Rated,
                first_token: Some(Duration::from_millis(1000)),
                total: Duration::from_millis(4000),
                output_tokens: Some(400),
                cache_hit: None,
                sticky_kept: false,
            },
            0,
        );
        let fast_first_token = stats.first_token_ms;

        // 0.2 秒就 500 的失败请求不该让这个目标显得"很快"。
        stats.observe(
            &Sample {
                success: false,
                kind: SampleKind::Rated,
                first_token: Some(Duration::from_millis(1)),
                total: Duration::from_millis(200),
                output_tokens: None,
                cache_hit: None,
                sticky_kept: false,
            },
            0,
        );
        assert_eq!(stats.first_token_ms, fast_first_token);
        assert!(stats.success_rate < 1.0);
    }

    /// **现场回归**：上游写完了、下游才断开的请求，必须计入证据。
    ///
    /// 这条钉的是本修复的核心。此前 `client_gone` 走的是"连样本都不进"，
    /// 于是 `deepseek-v4.1-flash` 近 7 天近 2000 条请求里，真实生效的只有 60
    /// 出头，五个目标的有效样本量全在 0.1~6.6 之间，没有任何目标能成为"热"目标。
    #[test]
    fn a_disconnect_after_the_answer_finished_keeps_evidence_but_not_reliability() {
        let mut stats = Stats::default();
        // 先来 3 条真正的成功，把成功率钉在 1.0。
        for _ in 0..3 {
            stats.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: Some(Duration::from_millis(500)),
                    total: Duration::from_millis(2_000),
                    output_tokens: Some(200),
                    cache_hit: None,
                    sticky_kept: false,
                },
                NOW,
            );
        }
        let before = stats.success_rate;
        let weight_before = stats.weight;

        // 再来一条"上游写了终止信号、下游才提前断开"的观测。
        stats.observe(
            &Sample {
                kind: SampleKind::TimingOnly,
                // 上游确实产出了回答：按成功记账，但不参与成功率 EWMA。
                success: true,
                first_token: Some(Duration::from_millis(5_000)),
                total: Duration::from_millis(20_000),
                output_tokens: Some(900),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW,
        );

        // 证据照记：这正是让低流量目标能跨过 MIN_SAMPLES 的那一部分。
        assert!(
            stats.weight > weight_before,
            "断开但跑完的请求必须增加样本权重：{weight_before} -> {}",
            stats.weight
        );
        assert_eq!(stats.samples, 4);
        assert_eq!(stats.last_sample_at, NOW);
        // 延迟也是真测到的，必须反映进去。
        assert!(
            stats.first_token_ms > 500.0,
            "5 秒的首字必须拉动 EWMA，实际 {}",
            stats.first_token_ms
        );
        // 但可靠性一根汗毛都不能动：这不是上游的错。
        assert_eq!(
            stats.success_rate, before,
            "客户端断开不得影响成功率 EWMA（§9.3）"
        );
    }

    /// 回答**还没写完**就断掉，仍然完全没有证据价值。
    ///
    /// 注意判据是"有没有收到终止信号"，不是"有没有出现过 usage"——真实
    /// Anthropic 的开头帧就带 usage（见 `answer_completed`）。
    #[test]
    fn a_disconnect_before_the_answer_finished_is_ignored() {
        let mut stats = Stats::default();
        stats.observe(
            &Sample {
                kind: SampleKind::Excluded,
                success: false,
                first_token: None,
                total: Duration::from_millis(30_000),
                output_tokens: None,
                cache_hit: None,
                sticky_kept: false,
            },
            NOW,
        );
        assert_eq!(stats.weight, 0.0, "没写完的断开不得产生任何证据");
        assert_eq!(stats.samples, 0);
        assert_eq!(stats.last_sample_at, 0);
        assert!(!stats.is_warm(NOW));
    }

    /// **现场量化回归**：只有"断开但跑完"的流量也必须能把目标喂热。
    ///
    /// 现场速率是每目标约 0.074 条/小时（几乎全是 client_gone）。按修复前的
    /// 口径，稳态有效样本量只有 2.6，永远跨不过 10；按修复后的口径，
    /// 每目标 2.2 条/小时 → 稳态约 76，稳稳跨过门槛。
    #[test]
    fn aborted_traffic_alone_still_warms_a_low_traffic_target() {
        // 每目标 2.2 条/小时 —— 现场 1848 条/7 天 ÷ 5 个目标。
        let interval = (3600.0 / 2.2) as i64;
        let mut stats = Stats::default();
        let mut at = NOW;
        let mut fed = 0;
        // 跑 48 小时，远超一个半衰期，进入稳态。
        while at < NOW + 48 * 3600 {
            stats.observe(
                &Sample {
                    kind: SampleKind::TimingOnly,
                    success: true,
                    first_token: Some(Duration::from_millis(7_000)),
                    total: Duration::from_millis(28_000),
                    output_tokens: Some(800),
                    cache_hit: None,
                    sticky_kept: false,
                },
                at,
            );
            fed += 1;
            at += interval;
        }
        assert!(fed > 50, "48 小时应当采到 50 条以上，实际 {fed}");
        assert!(
            stats.is_warm(at),
            "只有断开流量的目标也必须能被喂热，否则评分永远退化：有效样本 {}",
            stats.effective_samples(at)
        );
        // 可靠性没有被这批流量污染：它一次都没有被写过。
        assert_eq!(stats.success_rate, 1.0, "断开流量不得压低成功率");
    }

    #[test]
    fn snapshots_round_trip_through_the_registry() {
        let registry = Registry::new();
        let dimension = Dimension {
            protocol: Protocol::AnthropicMessages,
            streaming: true,
        };
        // 模拟半小时内每分钟一次的真实流量（30 条），而不是把 30 条挤在同一
        // 瞬间——`weight` 是**速率**量纲的量（稳态约等于 观测速率 × 半衰期 /
        // ln2），同一瞬间堆出来的条数并不代表持续的观测速率。
        let mut at = 1_000;
        for _ in 0..30 {
            registry.observe(
                "tgt",
                dimension,
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: Some(Duration::from_millis(700)),
                    total: Duration::from_millis(3000),
                    output_tokens: Some(300),
                    cache_hit: None,
                    sticky_kept: false,
                },
                at,
            );
            at += 60;
        }
        let exported = registry.export(at);
        assert_eq!(exported.len(), 1);

        // 重启：新表从快照恢复，评分不从零开始（§26.7）。
        let restored = Registry::new();
        restored.restore(&exported);
        let stats = restored.stats("tgt", dimension);
        assert!(
            stats.is_warm(at + 60),
            "刚导出的快照紧接着恢复，仍然新鲜：{}",
            stats.effective_samples(at + 60)
        );
        assert!((stats.first_token_ms - 700.0).abs() < 1.0);

        // 一周不采样：证据彻底过期，必须重新采样才能回到可信状态。
        //
        // 不能只放一天——一天恰好是一个半衰期，30 条样本衰减到 15 条仍在门槛
        // 之上，那正是"半衰期要能容忍慢账号"的设计意图（见
        // `SAMPLE_HALF_LIFE_SECS` 的下界推导）。
        assert!(
            !stats.is_warm(at + 7 * 24 * 3600),
            "一周不采样的证据不得继续声称可信：{}",
            stats.effective_samples(at + 7 * 24 * 3600)
        );

        restored.retain(&[]);
        assert!(!restored.stats("tgt", dimension).is_warm(1_000));
    }

    #[test]
    fn the_default_random_source_stays_in_range() {
        for _ in 0..64 {
            let value = random_unit();
            assert!((0.0..1.0).contains(&value), "{value}");
        }
    }

    #[test]
    fn reading_unknown_targets_never_allocates_or_evicts_performance_history() {
        let registry = Registry::new();
        let dimension = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: false,
        };
        for i in 0..MAX_TRACKED_TARGETS + 1 {
            assert_eq!(
                registry.stats(&format!("missing-{i}"), dimension).samples,
                0
            );
        }
        assert!(registry.is_empty(), "管理页面读取未知目标不应占据统计容量");
    }

    /// 性能统计表有兜底上限，即使 retain 没被调用也不会无界增长（§19.4）。
    #[test]
    fn the_registry_stops_growing_at_its_cap() {
        use crate::domain::Protocol;
        let registry = Registry::new();
        let dimension = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: false,
        };
        for i in 0..MAX_TRACKED_TARGETS + 50 {
            registry.observe(
                &format!("t{i}"),
                dimension,
                &Sample {
                    success: true,
                    kind: SampleKind::Rated,
                    first_token: None,
                    total: Duration::from_millis(10),
                    output_tokens: None,
                    cache_hit: None,
                    sticky_kept: false,
                },
                0,
            );
        }
        assert!(
            registry.len() <= MAX_TRACKED_TARGETS + 1,
            "统计表不该无界增长：{}",
            registry.len()
        );
    }

    /// 平移不变 Softmax + 相对保底口粮：无论层内总分落在高位还是低位，主力核心权重
    /// 恒为 1.0，温目标底权恒为 2%，永远不会出现口粮反过来淹没评分分化的现象。
    #[test]
    fn the_floor_never_drowns_the_score() {
        let warm = Stats {
            samples: 500,
            weight: 500.0,
            perf_weight: 500.0,
            last_sample_at: 1_000,
            last_success_at: 1_000,
            ..Stats::default()
        };
        let now = 1_000 + 7_200;
        let floor = exploration_floor_for(1.0, &warm, now);
        assert!(
            (floor - EXPLORATION).abs() < 1e-12,
            "证据充足的目标只吃 2% 基础底权，实际 {floor}"
        );
        assert!(floor < 0.05, "温目标口粮绝不能超过主力权重的 5%：{floor}");
    }

    /// 封顶之后，四个真实账号的配比必须回到评分主导。
    #[test]
    fn the_allocation_follows_the_scores_again() {
        let totals = [0.852_f64, 0.826, 0.820, 0.817];
        let stats = vec![
            Stats {
                samples: MIN_SAMPLES,
                last_sample_at: 0,
                ..Stats::default()
            };
            totals.len()
        ];
        let mut scores: Vec<Score> = totals.iter().map(|&t| score(t)).collect();
        recompute_layer_exploration(&mut scores, &stats, 1_000_000);
        let weights: Vec<f64> = scores.iter().map(base_weight).collect();
        let sum: f64 = weights.iter().sum();
        let share: Vec<f64> = weights.iter().map(|w| w / sum).collect();
        assert!(
            share.iter().all(|s| *s > 0.18 && *s < 0.34),
            "配比应当按评分合理分布：{share:?}"
        );
        assert!(share[0] > share[3], "分数最高的必须拿到更多：{share:?}");
        assert!(
            scores[0].exploration < scores[0].core_weight,
            "探索分量 {} 必须小于主力核心权重 {}",
            scores[0].exploration,
            scores[0].core_weight
        );
    }

    /// **线上回归**：持续失败的故障账号不能靠失败样本续命 `is_perf_warm`，
    /// 也不能凭异常 629 tps 霸占全组性能参照系。
    #[test]
    fn failing_samples_never_keep_a_broken_target_in_the_reference_frame() {
        let mut broken = warm("0.20", 0.02, 5000.0, 629.8);
        // 近期全是失败：perf_weight 已衰减，或者直接靠健康门限被踢出参照系。
        let healthy_a = warm("0.23", 1.0, 5200.0, 22.5);
        let healthy_b = warm("0.28", 0.95, 6800.0, 45.0);
        // 再喂 20 次失败，验证 observe 不会推进 perf_weight。
        let mut stats = Stats::default();
        for _ in 0..20 {
            stats.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: false,
                    first_token: None,
                    total: Duration::from_millis(200),
                    output_tokens: None,
                    cache_hit: None,
                    sticky_kept: false,
                },
                NOW,
            );
        }
        assert!(stats.is_warm(NOW), "总样本量应反映持续失败观测");
        assert!(
            !stats.is_perf_warm(NOW),
            "纯失败样本绝不能推进成功性能样本权重"
        );

        let scores = score_all(
            &[broken.clone(), healthy_a, healthy_b],
            SchedulingWeights::default(),
            None,
            NOW,
        );
        // 参照系只由两个健康账号（22.5 / 45.0 tps）定义：healthy_b 应拿吞吐满分，
        // healthy_a 拿 0.5，而不是被 629.8 压成 0.04。
        assert!(
            (scores[1].throughput - 0.5).abs() < 0.01,
            "健康账号不得被 2% 成功率故障账号压死：{:?}",
            scores[1]
        );
        assert_eq!(scores[2].throughput, 1.0);
        // 故障账号的探索口粮应被压到 DEGRADED_EXPLORATION_RATIO（0.8%），而不是基础 2%。
        broken.stats.perf_weight = 0.0;
        assert!(
            (scores[0].exploration - DEGRADED_EXPLORATION_RATIO).abs() < 1e-9,
            "故障目标只能拿到 0.8% 探活口粮：{:?}",
            scores[0]
        );
    }

    #[test]
    fn total_time_preserves_success_evidence_across_restarts_and_a_failure() {
        let dim = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: false,
        };
        let mut snapshot = perf_snapshot_row(
            "target",
            dim,
            &Stats {
                samples: 100,
                weight: 100.0,
                total_ms: 400.0,
                last_sample_at: NOW,
                ..Stats::default()
            },
            NOW,
        );
        snapshot.rated_weight = None;
        let first = Registry::new();
        first.restore(&[snapshot]);
        assert!(first.stats("target", dim).is_perf_warm(NOW));
        first.observe(
            "target",
            dim,
            &Sample {
                success: false,
                kind: SampleKind::Rated,
                first_token: None,
                total: Duration::from_millis(10),
                output_tokens: None,
                cache_hit: None,
                sticky_kept: false,
            },
            NOW + 1,
        );
        let before = first.stats("target", dim);
        let after = Registry::new();
        after.restore(&first.export(NOW + 2));
        let restored = after.stats("target", dim);
        assert!(before.success_rate > 0.8);
        assert_eq!(restored.success_rate, before.success_rate);
        assert!(!is_degraded(&restored, NOW + 2));
    }

    /// 冷启动下连续失败的账号可靠性必须随失败增加而下降。
    #[test]
    fn cold_failures_do_not_earn_a_reliability_bonus_or_borrow_a_healthy_protocol() {
        let sample = |success| Sample {
            kind: SampleKind::Rated,
            success,
            first_token: None,
            total: Duration::from_secs(1),
            output_tokens: None,
            cache_hit: None,
            sticky_kept: false,
        };
        let mut cold = warm("1", 1.0, 100.0, 100.0);
        cold.stats = Stats::default();
        let mut rejected = cold.clone();
        rejected.stats.observe(&sample(false), NOW);
        assert_eq!(rejected.stats.success_rate, 0.0);
        let scores = score_all(
            &[cold, rejected.clone()],
            SchedulingWeights::default(),
            None,
            NOW,
        );
        assert!(scores[1].reliability < scores[0].reliability);
        assert!(base_weight(&scores[1]) < base_weight(&scores[0]));
        let mut mixed = rejected.stats;
        mixed.observe(&sample(true), NOW);
        assert!((mixed.success_rate - 0.5).abs() < 1e-10);
        for _ in 0..3 {
            rejected.stats.observe(&sample(false), NOW);
        }
        let dim = Dimension {
            protocol: Protocol::AnthropicMessages,
            streaming: true,
        };
        let other = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: true,
        };
        let mut donor = Stats::default();
        for _ in 0..30 {
            donor.observe(&sample(true), NOW);
        }
        let map = HashMap::from([(dim, rejected.stats), (other, donor)]);
        let blended = blend_dimension_stats(&map, dim, NOW);
        assert!(is_degraded(&blended, NOW));
        assert_eq!(blended.success_rate, 0.0);
        assert_eq!(blended.effective_rated_samples(NOW), 4.0);
        let registry = Registry::new();
        registry.observe("failed", dim, &sample(false), NOW);
        let mut rows = registry.export(NOW);
        rows[0].success_rate = 0.9;
        let restored = Registry::new();
        restored.restore(&rows);
        assert_eq!(restored.stats("failed", dim).success_rate, 0.0);
    }

    #[test]
    fn cold_target_reliability_shrinks_with_real_failures() {
        let mut failing_cold = warm("0.02", 0.13, 1000.0, 30.0);
        failing_cold.stats.weight = 8.9;
        failing_cold.stats.perf_weight = 1.0;
        let healthy = warm("0.10", 1.0, 1000.0, 30.0);
        let scores = score_all(
            &[failing_cold, healthy],
            SchedulingWeights::default(),
            None,
            NOW,
        );
        assert!(
            scores[0].reliability < 0.30,
            "8.9 条有效样本且成功率 0.13 时可靠性必须远低于中性 0.60，实际 {}",
            scores[0].reliability
        );
        // 持续失败的超低价坏目标不能压低健康目标的倍率分，且缺失性能维不高于自身可靠性。
        assert_eq!(
            scores[1].multiplier, 1.0,
            "健康账号的倍率参照系不得被 87% 失败的超低价坏账号拉低：{:?}",
            scores[1]
        );
        assert!(
            scores[0].throughput <= scores[0].reliability + 1e-9,
            "坏目标缺失性能样本时不得白拿 0.60 中性分：{:?}",
            scores[0]
        );
        // 且已满足 eff>=3 && sr<0.5，不再享受冷启动放大口粮。
        assert!(
            scores[0].exploration < scores[1].exploration,
            "已知劣质冷目标口粮必须低于健康温目标：{} vs {}",
            scores[0].exploration,
            scores[1].exploration
        );
    }

    /// **线上回归**：单次观测 TPS 有物理上限（500），且 >=3 健康候选时参照系抗离群。
    #[test]
    fn outlier_tps_is_capped_on_observe_and_in_reference_frame() {
        let mut stats = Stats::default();
        stats.observe(
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(500)),
                total: Duration::from_millis(7_000),
                output_tokens: Some(15_861),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW,
        );
        assert!(
            stats.output_tps <= MAX_OBSERVABLE_TPS + 1e-9,
            "单次虚报 token 的 TPS 必须受物理上限约束：{}",
            stats.output_tps
        );

        // 3 个健康候选：一个报 500 tps，另两个真实 40 / 30 tps → 参照系封顶 40*3 = 120。
        let candidates = vec![
            warm("0.5", 1.0, 1000.0, 500.0),
            warm("0.5", 1.0, 1000.0, 40.0),
            warm("0.5", 1.0, 1000.0, 30.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert!(
            (scores[1].throughput - (40.0 / 120.0)).abs() < 0.01,
            "抗离群保护应避免把 40 tps 压成 0.08：{:?}",
            scores[1]
        );
    }

    /// **线上回归**：组内存在免费目标（0 倍率）时，付费目标之间仍保留价格梯度。
    #[test]
    fn free_target_preserves_price_gradient_among_paid_targets() {
        let candidates = vec![
            warm("0", 1.0, 1000.0, 50.0),
            warm("0.10", 1.0, 1000.0, 50.0),
            warm("0.20", 1.0, 1000.0, 50.0),
        ];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        assert_eq!(scores[0].multiplier, 1.0);
        assert!(
            (scores[1].multiplier - PAID_VS_FREE_FACTOR).abs() < 1e-9,
            "最便宜付费目标应得折扣分：{:?}",
            scores[1]
        );
        assert!(
            (scores[2].multiplier - PAID_VS_FREE_FACTOR * 0.5).abs() < 1e-9,
            "贵一倍的付费目标应明显低于便宜付费目标：{:?}",
            scores[2]
        );
        assert!(scores[0].multiplier > scores[1].multiplier);
        assert!(scores[1].multiplier > scores[2].multiplier);
    }

    /// **线上回归**：全组无首字延迟（非流式）或无缓存上报（生图）时动态重归一化权重，
    /// 不再用 0.6 中性分整体拉低总分。
    #[test]
    fn missing_dimensions_are_renormalized_instead_of_dragging_down_totals() {
        let make = |mult: &str, tps: f64| {
            let mut c = warm(mult, 1.0, 0.0, tps);
            c.stats.cache_samples = 0;
            c.stats.cache_hit = 0.0;
            c
        };
        let candidates = vec![make("0.10", 50.0), make("0.20", 25.0)];
        let scores = score_all(&candidates, SchedulingWeights::default(), None, NOW);
        // 候选 0 在所有有效维（倍率、可靠性、吞吐）均为 1.0，总分必须是 1.0，
        // 不应因为没有首字和缓存就被拖低到 0.90。
        assert!(
            (scores[0].total - 1.0).abs() < 1e-9,
            "全优目标在无效维自动重归一化后总分应为 1.0：{:?}",
            scores[0]
        );
        assert!(scores[1].total < scores[0].total);
    }

    /// 本维度冷启动时可借同目标的可靠性。速度只向相同流式模式的其他协议借用，
    /// 但绝不把非流式的延迟混进流式首字，也不把流式首字混进非流式。
    #[test]
    fn cross_dimension_blending_shares_reliability_without_mixing_streaming_ttft() {
        let registry = Registry::new();
        let resp_stream = Dimension {
            protocol: Protocol::OpenAiResponses,
            streaming: true,
        };
        let chat_stream = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: true,
        };
        let chat_non_stream = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: false,
        };
        for _ in 0..20 {
            registry.observe(
                "t1",
                resp_stream,
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: Some(Duration::from_millis(800)),
                    total: Duration::from_millis(4_000),
                    output_tokens: Some(160),
                    cache_hit: Some(0.85),
                    sticky_kept: false,
                },
                NOW,
            );
        }
        let borrowed_stream = registry.effective_stats("t1", chat_stream, NOW);
        assert!(
            borrowed_stream.is_warm(NOW),
            "同目标流式跨协议应能借到足够先验"
        );
        assert!((borrowed_stream.first_token_ms - 800.0).abs() < 1.0);
        assert!(borrowed_stream.output_tps > 0.0);
        assert!((borrowed_stream.cache_hit - 0.85).abs() < 1e-6);

        let borrowed_non_stream = registry.effective_stats("t1", chat_non_stream, NOW);
        assert_eq!(
            borrowed_non_stream.first_token_ms, 0.0,
            "非流式绝不能借用流式的首字延迟"
        );
        assert_eq!(borrowed_non_stream.output_tps, 0.0);
    }

    /// **v2 回归**：时间感知自适应 EWMA——闲置/冷却 20 分钟后恢复的目标只需 1~2 次
    /// 正常观测即可大幅摆脱陈旧坏值，不再像固定 α=0.2 那样拖延十几轮。
    #[test]
    fn adaptive_ewma_recovers_quickly_after_idle_gap() {
        let mut stats = Stats::default();
        stats.observe(
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(20_000)),
                total: Duration::from_millis(40_000),
                output_tokens: Some(100),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW,
        );
        // 闲置 20 分钟后恢复，首字降到 1000ms。
        stats.observe(
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(1_000)),
                total: Duration::from_millis(3_000),
                output_tokens: Some(100),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW + 20 * 60,
        );
        assert!(
            stats.first_token_ms < 6_000.0,
            "闲置 20 分钟后新样本应占主导权重，实际 {}",
            stats.first_token_ms
        );
    }

    /// **v2 回归**：均值相同但抖动悬殊时，上尾偏差（`effective_first_token_ms`）必须拉开差距。
    #[test]
    fn jittery_target_scores_lower_than_steady_target_with_same_mean() {
        let steady = warm("0.5", 1.0, 3_000.0, 50.0);
        let mut jittery = warm("0.5", 1.0, 3_000.0, 50.0);
        jittery.stats.first_token_dev_ms = 6_000.0;
        let scores = score_all(&[steady, jittery], SchedulingWeights::default(), None, NOW);
        assert_eq!(scores[0].first_token, 1.0);
        assert!(
            scores[1].first_token < 0.6,
            "高抖动账号必须被有效延迟拉低得分：{:?}",
            scores[1]
        );
        assert!(scores[0].total > scores[1].total);
    }

    /// **v2 回归**：纯非流式（`first_token_ms == 0`）仍能通过有效总耗时+抖动识别卡顿账号。
    #[test]
    fn non_streaming_evaluates_latency_via_effective_total_ms() {
        let mut fast = warm("0.10", 1.0, 0.0, 45.0);
        fast.stats.total_ms = 4_200.0;
        fast.stats.total_dev_ms = 1_500.0;
        let mut laggy = warm("0.10", 1.0, 0.0, 41.0);
        laggy.stats.total_ms = 34_900.0;
        laggy.stats.total_dev_ms = 30_000.0;

        let scores = score_all(&[fast, laggy], SchedulingWeights::default(), None, NOW);
        assert_eq!(scores[0].first_token, 1.0);
        assert!(
            scores[1].first_token < 0.2,
            "非流式百秒级卡顿账号必须在延迟维被显著拉低：{:?}",
            scores[1]
        );
        assert!(scores[0].total > scores[1].total);
    }

    /// **v2 回归**：粘性去混杂缓存采样——无粘性首轮 0 命中不应轻易打穿高缓存账号。
    #[test]
    fn unsticky_zero_cache_hits_decay_more_gently_than_sticky_misses() {
        let mut unsticky = Stats::default();
        let mut sticky = Stats::default();
        for s in [&mut unsticky, &mut sticky] {
            for _ in 0..10 {
                s.observe(
                    &Sample {
                        kind: SampleKind::Rated,
                        success: true,
                        first_token: None,
                        total: Duration::from_millis(500),
                        output_tokens: Some(50),
                        cache_hit: Some(0.9),
                        sticky_kept: true,
                    },
                    NOW,
                );
            }
        }
        // 连续 3 条 0 命中：无粘性首轮应保持高位，而粘性续轮确实不命中则明显下降。
        for _ in 0..3 {
            unsticky.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: None,
                    total: Duration::from_millis(500),
                    output_tokens: Some(50),
                    cache_hit: Some(0.0),
                    sticky_kept: false,
                },
                NOW,
            );
            sticky.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: None,
                    total: Duration::from_millis(500),
                    output_tokens: Some(50),
                    cache_hit: Some(0.0),
                    sticky_kept: true,
                },
                NOW,
            );
        }
        assert!(
            unsticky.cache_hit > sticky.cache_hit + 0.2,
            "无粘性首轮 0 命中应轻柔衰减，避免混杂偏差：unsticky={} vs sticky={}",
            unsticky.cache_hit,
            sticky.cache_hit
        );
    }

    /// **v2 回归**：乘法可靠度软门控——即使在“省钱优先（倍率权重 55%）”预设下，
    /// 免费但只有 20% 成功率的坏账号也绝不能压过 100% 成功的付费账号。
    #[test]
    fn reliability_gate_prevents_cheap_broken_target_from_beating_healthy_one() {
        let save_money = SchedulingWeights {
            multiplier: 55,
            reliability: 15,
            first_token: 5,
            throughput: 10,
            cache_hit: 15,
        };
        let cheap_broken = warm("0.01", 0.20, 1_000.0, 50.0);
        let healthy = warm("0.20", 1.0, 1_000.0, 50.0);
        let scores = score_all(&[cheap_broken, healthy], save_money, None, NOW);
        assert!(
            scores[1].total > scores[0].total * 2.0,
            "省钱预设下 20% 成功率故障账号也必须被可靠度门控狠狠压制：{scores:?}"
        );
    }

    /// **v2 回归**：平移不变 Softmax——无论全场分数落在 0.95/0.83 还是 0.55/0.43，
    /// 相同 0.12 分差必须给出完全一致的流量比例，彻底消除 `score^8` 水位漂移。
    #[test]
    fn softmax_weighting_is_shift_invariant_across_score_levels() {
        let warm_stats = vec![warm("0.5", 1.0, 1000.0, 50.0).stats; 2];
        let mut high = vec![score(0.95), score(0.83)];
        let mut low = vec![score(0.55), score(0.43)];
        recompute_layer_exploration(&mut high, &warm_stats, NOW);
        recompute_layer_exploration(&mut low, &warm_stats, NOW);

        let high_ratio = base_weight(&high[0]) / base_weight(&high[1]);
        let low_ratio = base_weight(&low[0]) / base_weight(&low[1]);
        assert!(
            (high_ratio - low_ratio).abs() < 1e-9,
            "平移不变 Softmax 在不同绝对水位上必须给出一致倍率：{high_ratio} vs {low_ratio}"
        );
    }

    /// **v2 回归**：实时在途并发削峰——低并发不干扰，超额在途越多权重阻尼越强。
    #[test]
    fn inflight_damping_sheds_load_monotonically() {
        assert_eq!(inflight_damping(0, 0, None), 1.0);
        assert_eq!(inflight_damping(5, 5, None), 1.0);
        let d4 = inflight_damping(4, 0, None);
        let d12 = inflight_damping(12, 0, None);
        assert!((d4 - 0.5).abs() < 1e-9, "超额 4 个在途应折半：{d4}");
        assert!(
            d12 < d4 && d12 <= 0.25 + 1e-9,
            "超额 12 个应降至 0.25：{d12}"
        );
        // 配了并发上限且接近满载时阻尼更强。
        let near_cap = inflight_damping(9, 0, Some(10));
        assert!(near_cap < inflight_damping(9, 0, None));
    }

    /// **线上回归（v1.1.60）**：倍率双基准融合（50% 相对分组上限余量 + 50% 同层在役最便宜比价），
    /// 彻底解决 0.35 / 0.40 冷却后 0.50 / 0.40 / 0.35 全员变 1.00 的失真。
    #[test]
    fn hybrid_multiplier_blends_group_limit_headroom_and_peer_ratio() {
        let limit = Some(multiplier("0.50"));
        let opts = FrameOptions {
            cheapest_in_group: None,
            cheapest_call_in_group: None,
            multiplier_limit: limit,
            call_price_limit: None,
            streaming: Some(true),
        };
        let t35 = warm("0.35", 1.0, 1_000.0, 50.0);
        let t40 = warm("0.40", 1.0, 1_000.0, 50.0);
        let t50 = warm("0.50", 1.0, 1_000.0, 50.0);

        // 1. 三者均在役：cheapest=0.35，同时考虑上限余量（0.30/0.20/0.00）与比价（1.00/0.875/0.70）
        let all = vec![t35.clone(), t40.clone(), t50.clone()];
        let s_all = score_all_with_options(&all, &all, SchedulingWeights::default(), opts, NOW);
        assert!((s_all[0].multiplier - 0.65).abs() < 1e-6);
        assert!((s_all[1].multiplier - 0.5375).abs() < 1e-6);
        assert!((s_all[2].multiplier - 0.35).abs() < 1e-6);

        // 2. 0.35 与 0.40 冷却，仅 0.50 在役：不再全员 1.00，仍保持 0.35 > 0.40 > 0.50
        let s_one = score_all_with_options(
            &all,
            std::slice::from_ref(&t50),
            SchedulingWeights::default(),
            opts,
            NOW,
        );
        assert!((s_one[0].multiplier - 0.65).abs() < 1e-6);
        assert!((s_one[1].multiplier - 0.60).abs() < 1e-6);
        assert!((s_one[2].multiplier - 0.50).abs() < 1e-6);
        assert!(s_one[0].multiplier > s_one[1].multiplier);
        assert!(s_one[1].multiplier > s_one[2].multiplier);

        // 3. 全员冷却（参照帧为空）：退回纯上限余量（0.30 / 0.20 / 0.00），绝不塌缩为全 1.00
        let s_empty = score_all_with_options(&all, &[], SchedulingWeights::default(), opts, NOW);
        assert!((s_empty[0].multiplier - 0.30).abs() < 1e-6);
        assert!((s_empty[1].multiplier - 0.20).abs() < 1e-6);
        assert!((s_empty[2].multiplier - 0.00).abs() < 1e-6);
    }

    /// **线上回归（v1.1.60）**：可靠性 EWMA 拆稳——闲置 10 分钟后的单次偶发失败
    /// 绝不把满血目标打穿 0.75 门控线，而持续失败仍能稳步压入劣质档。
    #[test]
    fn reliability_ewma_tolerates_a_single_blip_after_idle_without_tripping_gate() {
        let mut stats = Stats::default();
        for i in 0..20 {
            stats.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: true,
                    first_token: Some(Duration::from_millis(500)),
                    total: Duration::from_millis(2_000),
                    output_tokens: Some(100),
                    cache_hit: None,
                    sticky_kept: false,
                },
                NOW + i * 5,
            );
        }
        // 闲置 10 分钟后遭遇 1 次偶发 404/524
        let after_idle = NOW + 20 * 5 + 600;
        stats.observe(
            &Sample {
                kind: SampleKind::Rated,
                success: false,
                first_token: None,
                total: Duration::from_millis(1_000),
                output_tokens: None,
                cache_hit: None,
                sticky_kept: false,
            },
            after_idle,
        );
        assert!(
            stats.success_rate >= 0.82 - 1e-6,
            "闲置后单次偶发失败不得把可靠性砸穿 0.75 门控线：{}",
            stats.success_rate
        );
        assert_eq!(
            reliability_gate(stats.success_rate, &stats, after_idle),
            1.0,
            "单次偶发失败不得误触发乘法软门控"
        );

        // 连续再失败 6 次：真实持续故障必须跌入劣质档
        for j in 1..=6 {
            stats.observe(
                &Sample {
                    kind: SampleKind::Rated,
                    success: false,
                    first_token: None,
                    total: Duration::from_millis(1_000),
                    output_tokens: None,
                    cache_hit: None,
                    sticky_kept: false,
                },
                after_idle + j * 5,
            );
        }
        assert!(
            is_degraded(&stats, after_idle + 30),
            "持续失败必须进入劣质档：sr={}",
            stats.success_rate
        );
    }

    /// **线上回归（v1.1.60）**：缓存命中率小样本贝叶斯收缩 + 健康有效样本激活门槛。
    #[test]
    fn cache_hit_shrinks_small_samples_and_requires_healthy_reporters() {
        let mut lucky_one = warm("0.4", 1.0, 1_000.0, 50.0);
        lucky_one.stats.cache_samples = 1;
        lucky_one.stats.cache_hit = 0.841;

        let mut zero_many = warm("0.5", 1.0, 1_000.0, 50.0);
        zero_many.stats.cache_samples = 176;
        zero_many.stats.cache_hit = 0.0;

        let cands = vec![lucky_one, zero_many];
        let summary = frame_summary(&cands, None, NOW);
        assert!(
            !summary.has_cache_dim,
            "仅 1 条幸运样本且其余健康目标均为 0 时不得激活缓存维度"
        );
        let scores = score_all(&cands, SchedulingWeights::default(), None, NOW);
        assert!(
            scores[0].cache_hit < 0.65,
            "1 条缓存样本必须向中性分收缩，不得直接拿 0.841：{}",
            scores[0].cache_hit
        );
    }

    /// **线上回归（v1.1.60）**：非流式维度清理遗留 `first_token_ms` 并强制使用 `LatencyMode::Total`。
    #[test]
    fn non_streaming_dimension_always_uses_total_ms_and_clears_legacy_ttft() {
        let registry = Registry::new();
        registry.restore(&[PerfSnapshotRow {
            target_id: "t1".into(),
            protocol: Protocol::OpenAiChat,
            streaming: false,
            samples: 50,
            weight: 50.0,
            perf_weight: 50.0,
            speed_weight: 50.0,
            success_rate: 1.0,
            first_token_ms: 28_090.0,
            first_token_dev_ms: 0.0,
            total_ms: 11_140.0,
            total_dev_ms: 500.0,
            output_tps: 35.0,
            cache_hit: 0.7,
            cache_samples: 50,
            last_sample_at: NOW,
            last_success_at: NOW,
            last_speed_at: NOW,
            rated_weight: Some(50.0),
            last_rated_at: NOW,
            updated_at: NOW,
        }]);
        let dim = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: false,
        };
        let restored = registry.stats("t1", dim);
        assert_eq!(restored.first_token_ms, 0.0, "非流式恢复必须清掉旧首字字段");

        let mut a = warm("0.5", 1.0, 28_000.0, 35.0);
        a.stats.total_ms = 10_000.0;
        let mut b = warm("0.5", 1.0, 5_000.0, 35.0);
        b.stats.total_ms = 20_000.0;
        let opts = FrameOptions {
            streaming: Some(false),
            ..FrameOptions::default()
        };
        let pair = vec![a, b];
        let summary = frame_summary_with_options(&pair, opts, NOW);
        assert_eq!(summary.latency_mode, "total");
        let scores = score_all_with_options(&pair, &pair, SchedulingWeights::default(), opts, NOW);
        assert!(scores[0].first_token > scores[1].first_token);
    }

    #[test]
    fn short_streams_keep_cache_and_latency_without_replacing_sustained_speed() {
        let registry = Registry::new();
        let dim = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: true,
        };
        let sample = Sample {
            kind: SampleKind::Rated,
            success: true,
            first_token: Some(Duration::from_millis(1000)),
            total: Duration::from_millis(3000),
            output_tokens: Some(200),
            cache_hit: Some(0.75),
            sticky_kept: true,
        };
        registry.observe("s", dim, &sample, NOW);
        for (i, (first, ms, tokens)) in [
            (Some(6648), 7193, 260),
            (Some(1000), 5000, 31),
            (Some(800), 1799, 200),
            (Some(3000), 2000, 100),
            (Some(1000), 2000, 501),
            (Some(0), 2000, 0),
            (None, 9000, 200),
        ]
        .into_iter()
        .enumerate()
        {
            let next = Sample {
                first_token: first.map(Duration::from_millis),
                total: Duration::from_millis(ms),
                output_tokens: Some(tokens),
                cache_hit: Some(0.9),
                ..sample
            };
            registry.observe("s", dim, &next, NOW + 1 + i as i64);
            let stats = registry.stats("s", dim);
            assert_eq!(stats.output_tps, 100., "{i}");
            assert_eq!(stats.samples, 2 + i as u64);
            assert!(stats.cache_hit > 0.75);
            assert_eq!(stats.success_rate, 1.0);
        }
        let stats = registry.stats("s", dim);
        assert_ne!(stats.total_ms, 3000.);
        assert_ne!(stats.first_token_ms, 1000.);
        assert_eq!(stats.speed_weight, 1.0);
        assert_eq!(stats.last_speed_at, NOW);
        let timed = Sample {
            kind: SampleKind::TimingOnly,
            output_tokens: Some(1000),
            ..sample
        };
        registry.observe("s", dim, &timed, NOW + 12);
        assert!(registry.stats("s", dim).output_tps > 100.);
    }

    #[test]
    fn short_streams_cannot_refresh_or_warm_old_speed_evidence() {
        let registry = Registry::new();
        let dim = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: true,
        };
        let measured = Sample {
            kind: SampleKind::Rated,
            success: true,
            first_token: Some(Duration::from_secs(1)),
            total: Duration::from_secs(2),
            output_tokens: Some(100),
            cache_hit: None,
            sticky_kept: false,
        };
        for i in 0..20 {
            registry.observe("stale-speed", dim, &measured, NOW + i);
        }
        let last_measured_at = NOW + 19;
        let later = last_measured_at + 2 * 24 * 3600;
        let short = Sample {
            first_token: Some(Duration::from_millis(100)),
            total: Duration::from_millis(500),
            output_tokens: Some(20),
            cache_hit: Some(0.8),
            ..measured
        };
        for i in 0..20 {
            registry.observe("stale-speed", dim, &short, later + i * 60);
        }

        let stats = registry.stats("stale-speed", dim);
        let now = later + 19 * 60;
        assert!(stats.is_perf_warm(now), "短流仍是成功性能/缓存样本");
        assert!(!stats.is_speed_warm(now), "短流不能让两天前的测速重新变热");
        assert_eq!(stats.last_speed_at, last_measured_at);
        assert_eq!(stats.output_tps, 100.0, "短流不覆盖速度数值");
        assert_eq!(stats.cache_hit, 0.8);

        assert_eq!(stats.effective_speed_samples(now), 0.0);
        let mut fresh = warm("0.5", 1.0, 800.0, 40.0);
        fresh.stats.last_sample_at = now;
        fresh.stats.last_success_at = now;
        fresh.stats.last_speed_at = now;
        assert!(fresh.stats.is_speed_warm(now) && fresh.stats.is_perf_warm(now));
        let candidates = [
            Candidate {
                target_id: "stale-speed".into(),
                multiplier: multiplier("0.5"),
                call_price: None,
                multiplier_stale: false,
                stats,
            },
            fresh,
        ];
        let frame = frame_summary(&candidates, None, now);
        assert!(
            !frame.has_throughput_dim,
            "陈旧速度加一份新速度不能独自定义组内速度参照"
        );
        let mut warmed = candidates.to_vec();
        warmed.push(warmed[1].clone());
        warmed[2].stats.output_tps = 80.0;
        let scores = score_all(&warmed, SchedulingWeights::default(), None, now);
        assert_eq!(scores[0].throughput, NEUTRAL);
        assert_eq!(scores[1].throughput, 0.5);
        assert_eq!(scores[2].throughput, 1.0);
        let restored = Registry::new();
        restored.restore(&registry.export(now));
        assert_eq!(
            restored.stats("stale-speed", dim).last_speed_at,
            last_measured_at
        );
        restored.observe(
            "stale-speed",
            dim,
            &Sample {
                output_tokens: Some(43),
                ..measured
            },
            now,
        );
        let current = restored.stats("stale-speed", dim);
        assert_eq!((current.output_tps, current.speed_weight), (43.0, 1.0));
        assert!(current.is_perf_warm(now) && !current.is_speed_warm(now));
    }

    #[test]
    fn valid_speed_evidence_ages_even_when_other_measurements_are_fresh() {
        let chat = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: true,
        };
        let responses = Dimension {
            protocol: Protocol::OpenAiResponses,
            ..chat
        };
        let mut local = warm("0.5", 1.0, 200.0, 50.0).stats;
        local.speed_weight = 2.0;
        let mut donor = warm("0.5", 1.0, 200.0, 100.0).stats;
        donor.speed_weight = 16.0;
        let mut map = HashMap::from([(chat, local), (responses, donor)]);
        let blended = blend_dimension_stats(&map, chat, NOW);
        assert!(blended.is_speed_warm(NOW));
        assert_eq!(blended.output_tps, 90.0);
        assert_eq!(blended.cache_samples, local.cache_samples);
        assert_eq!(map[&chat].speed_weight, 2.0);
        let later = NOW + 3600;
        local.perf_weight = 200.0;
        local.last_success_at = later;
        donor.perf_weight = 200.0;
        donor.last_success_at = later;
        map.insert(chat, local);
        map.insert(responses, donor);
        let cold = blend_dimension_stats(&map, chat, later);
        assert!(cold.is_perf_warm(later) && !cold.is_speed_warm(later));
        assert_eq!(cold.output_tps, local.output_tps);
        assert_eq!(cold.last_speed_at, NOW);
        donor.speed_weight = 500.0;
        let expire = NOW + SNAPSHOT_HORIZON_SECS;
        assert!(donor.is_speed_warm(expire));
        assert_eq!(donor.effective_speed_samples(expire + 1), 0.0);
    }

    #[test]
    fn streaming_speed_is_not_borrowed_from_non_streaming() {
        let registry = Registry::new();
        let stream = Dimension {
            protocol: Protocol::OpenAiChat,
            streaming: true,
        };
        let other = Dimension {
            streaming: false,
            ..stream
        };
        for i in 0..30 {
            let sample = Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: None,
                total: Duration::from_secs(2),
                output_tokens: Some(160),
                cache_hit: Some(0.8),
                sticky_kept: true,
            };
            registry.observe("s", other, &sample, NOW + i);
        }
        assert_eq!(registry.stats("s", other).output_tps, 80.);
        let stats = registry.effective_stats("s", stream, NOW + 31);
        assert_eq!(stats.output_tps, 0.);
        assert!((stats.cache_hit - 0.8).abs() < 1e-6);

        // 非流式成功足够多，一条其它流式协议的样本仍不能成为测速参照。
        let same_mode = Dimension {
            protocol: Protocol::OpenAiResponses,
            streaming: true,
        };
        let sample = Sample {
            kind: SampleKind::Rated,
            success: true,
            first_token: Some(Duration::from_secs(1)),
            total: Duration::from_secs(2),
            output_tokens: Some(175),
            cache_hit: None,
            sticky_kept: false,
        };
        registry.observe("s", same_mode, &sample, NOW + 31);
        assert_eq!(
            registry.effective_stats("s", stream, NOW + 31).output_tps,
            0.0
        );
        for _ in 0..20 {
            registry.observe("s", same_mode, &sample, NOW + 31);
        }
        assert_eq!(
            registry.effective_stats("s", stream, NOW + 31).output_tps,
            175.0
        );
        assert_eq!(
            registry.effective_stats("s", other, NOW + 31).output_tps,
            80.0
        );
    }

    /// 过短的解码窗口不参与持续测速，两个有效测速候选仍使用抗离群上限。
    #[test]
    fn short_decode_window_has_no_speed_and_two_measured_candidates_cap_outliers() {
        let mut stats = Stats::default();
        stats.observe(
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(6_648)),
                total: Duration::from_millis(7_193),
                output_tokens: Some(260),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW,
        );
        assert_eq!(stats.output_tps, 0.0);
        assert_eq!(stats.samples, 1);
        assert_eq!(stats.first_token_ms, 6648.0);
        assert_eq!(stats.total_ms, 7193.0);

        let single = [
            warm("0.5", 1.0, 1_000.0, 120.0),
            warm("0.5", 1.0, 1_000.0, 0.0),
        ];
        assert!(!frame_summary(&single, None, NOW).has_throughput_dim);
        let same = score_all(&single, SchedulingWeights::default(), None, NOW);
        assert_eq!(same[0].total, same[1].total);

        let bursty = warm("0.5", 1.0, 1_000.0, 487.4);
        let normal = warm("0.5", 1.0, 1_000.0, 30.0);
        let scores = score_all(&[bursty, normal], SchedulingWeights::default(), None, NOW);
        assert!(
            (scores[1].throughput - (1.0 / OUTLIER_TPS_RATIO)).abs() < 0.01,
            "2 候选场景也应启用 3× 抗离群封顶，避免把 30 tps 压到 0.06：{:?}",
            scores[1]
        );
    }

    /// 速度异常的快照不能因为有大量样本就被当作组内最快。
    #[test]
    fn restore_rejects_impossible_output_tps() {
        let registry = Registry::new();
        registry.restore(&[PerfSnapshotRow {
            target_id: "t1".into(),
            protocol: Protocol::AnthropicMessages,
            streaming: true,
            samples: 415,
            weight: 20.0,
            perf_weight: 20.0,
            speed_weight: 20.0,
            success_rate: 1.0,
            first_token_ms: 1_500.0,
            first_token_dev_ms: 100.0,
            total_ms: 3_700.0,
            total_dev_ms: 200.0,
            output_tps: 10_570.9,
            cache_hit: 0.0,
            cache_samples: 0,
            last_sample_at: NOW,
            last_success_at: NOW,
            last_speed_at: NOW,
            rated_weight: Some(20.0),
            last_rated_at: NOW,
            updated_at: NOW,
        }]);
        let stats = registry.stats(
            "t1",
            Dimension {
                protocol: Protocol::AnthropicMessages,
                streaming: true,
            },
        );
        assert_eq!(stats.output_tps, 0.0);
        assert_eq!(stats.effective_speed_samples(NOW), 0.0);
    }

    #[test]
    fn dirty_snapshot_export_skips_unchanged_and_retries_until_marked_flushed() {
        let registry = Registry::new();
        let dim = Dimension {
            protocol: Protocol::OpenAiResponses,
            streaming: true,
        };
        // 从库恢复的历史行不标脏，避免重启后首次快照全表覆写。
        registry.restore(&[PerfSnapshotRow {
            target_id: "restored".into(),
            protocol: dim.protocol,
            streaming: dim.streaming,
            samples: 10,
            weight: 10.0,
            perf_weight: 10.0,
            speed_weight: 10.0,
            success_rate: 1.0,
            first_token_ms: 800.0,
            first_token_dev_ms: 50.0,
            total_ms: 2_000.0,
            total_dev_ms: 100.0,
            output_tps: 40.0,
            cache_hit: 0.5,
            cache_samples: 5,
            last_sample_at: NOW,
            last_success_at: NOW,
            last_speed_at: NOW,
            rated_weight: Some(10.0),
            last_rated_at: NOW,
            updated_at: NOW,
        }]);
        let (rows, tokens) = registry.export_dirty(NOW);
        assert!(rows.is_empty() && tokens.is_empty());

        // 新增观测后只导出变动目标。
        registry.observe(
            "active",
            dim,
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(500)),
                total: Duration::from_millis(1_500),
                output_tokens: Some(60),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW + 1,
        );
        let (rows, tokens) = registry.export_dirty(NOW + 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].target_id, "active");

        // 未调用 mark_flushed（如写盘失败）时，下次仍会重试导出。
        let (retry_rows, _) = registry.export_dirty(NOW + 2);
        assert_eq!(retry_rows.len(), 1);

        // 写盘期间又有新观测：仅确认旧 token 时不能吞掉并发新写入。
        registry.observe(
            "active",
            dim,
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(400)),
                total: Duration::from_millis(1_200),
                output_tokens: Some(80),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW + 3,
        );
        registry.mark_flushed(&tokens);
        let (remaining, tokens2) = registry.export_dirty(NOW + 4);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].samples, 2);

        registry.mark_flushed(&tokens2);
        let (clean, _) = registry.export_dirty(NOW + 5);
        assert!(clean.is_empty());

        // 复审回归：删除重建后，旧写盘令牌到达不得把新条目的 flushed_rev 抬高吞掉新观测。
        registry.observe(
            "active",
            dim,
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(300)),
                total: Duration::from_millis(1_000),
                output_tokens: Some(90),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW + 6,
        );
        let (_, old_tokens) = registry.export_dirty(NOW + 6);
        registry.reset_target("active");
        registry.observe(
            "active",
            dim,
            &Sample {
                kind: SampleKind::Rated,
                success: true,
                first_token: Some(Duration::from_millis(250)),
                total: Duration::from_millis(900),
                output_tokens: Some(100),
                cache_hit: None,
                sticky_kept: false,
            },
            NOW + 7,
        );
        registry.mark_flushed(&old_tokens);
        let (after_reset, _) = registry.export_dirty(NOW + 8);
        assert_eq!(after_reset.len(), 1);
        assert_eq!(after_reset[0].samples, 1);
    }

    #[test]
    fn per_call_pricing_compares_effective_call_price_instead_of_raw_multiplier() {
        // 目标 A：1.0x 倍率，基准 0.30/次 → 有效 0.30/次（真正更便宜！）
        // 目标 B：0.5x 倍率，基准 1.20/次 → 有效 0.60/次（倍率虽低，实际单次贵一倍）
        let mut cheaper_per_call = warm("1", 1.0, 400.0, 60.0);
        cheaper_per_call.target_id = "call_030".into();
        cheaper_per_call.call_price = Some(multiplier("0.30"));

        let mut dearer_per_call = warm("0.5", 1.0, 400.0, 60.0);
        dearer_per_call.target_id = "call_060".into();
        dearer_per_call.call_price = Some(multiplier("0.60"));

        let frame = [cheaper_per_call.clone(), dearer_per_call.clone()];
        let scores = score_all_with_options(
            &frame,
            &frame,
            SchedulingWeights::default(),
            FrameOptions {
                multiplier_limit: Some(multiplier("1.5")),
                ..FrameOptions::default()
            },
            NOW,
        );
        assert!(
            (scores[0].multiplier - 1.0).abs() < 1e-9,
            "0.30/次 必须拿到成本维满分 1.0，实际 {}",
            scores[0].multiplier
        );
        assert!(
            (scores[1].multiplier - 0.5).abs() < 1e-9,
            "0.60/次 相对 0.30/次 应得 0.5，实际 {}",
            scores[1].multiplier
        );
        assert!(
            scores[0].total > scores[1].total,
            "有效按次价更低的目标总分必须胜出：{:?} vs {:?}",
            scores[0],
            scores[1]
        );
    }

    #[test]
    fn per_call_scoring_uses_dual_benchmark_when_call_price_limit_is_set() {
        let mut t1 = warm("1", 1.0, 400.0, 60.0);
        t1.target_id = "call_025".into();
        t1.call_price = Some(multiplier("0.25"));

        let mut t2 = warm("1", 1.0, 400.0, 60.0);
        t2.target_id = "call_050".into();
        t2.call_price = Some(multiplier("0.50"));

        let frame = [t1, t2];
        // 有按次上限 1.0：50% 上限余量（1 - p/1.0）+ 50% 同层比价（min/p）。
        let capped = score_all_with_options(
            &frame,
            &frame,
            SchedulingWeights::default(),
            FrameOptions {
                call_price_limit: Some(multiplier("1.0")),
                ..FrameOptions::default()
            },
            NOW,
        );
        // call_025: 0.5*(1 - 0.25/1.0) + 0.5*(0.25/0.25) = 0.5*0.75 + 0.5*1.0 = 0.875
        // call_050: 0.5*(1 - 0.50/1.0) + 0.5*(0.25/0.50) = 0.5*0.50 + 0.5*0.5 = 0.500
        assert!(
            (capped[0].multiplier - 0.875).abs() < 1e-6,
            "{:?}",
            capped[0]
        );
        assert!(
            (capped[1].multiplier - 0.500).abs() < 1e-6,
            "{:?}",
            capped[1]
        );

        // 无按次上限：退回纯同层比价（min/p）。
        let uncapped = score_all_with_options(
            &frame,
            &frame,
            SchedulingWeights::default(),
            FrameOptions::default(),
            NOW,
        );
        assert!(
            (uncapped[0].multiplier - 1.0).abs() < 1e-6,
            "{:?}",
            uncapped[0]
        );
        assert!(
            (uncapped[1].multiplier - 0.5).abs() < 1e-6,
            "{:?}",
            uncapped[1]
        );
    }
}
