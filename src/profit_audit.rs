//! 全站盈利与风控体检引擎（仅统计已启用且已分配分组的账号）。
//!
//! 职责边界：
//! - 从源头严格过滤：停用账号（`enabled == false`）、未分配分组账号（`group_id == None`）、
//!   仅含停用账号的分组、以及已停用的逻辑模型 / 调度目标一律排除在统计与结果之外。
//! - 复用 Akhub 原生定点价格域（[`Multiplier`]）与 [`crate::downstream`] 换算口径，
//!   纯函数 [`evaluate`] 不做任何网络调用，可直接被管理后台只读接口与单元测试复用。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::Result;
use serde::Serialize;

use crate::app::SharedState;
use crate::balance::{
    self, AccountBalanceSnapshot, BalanceCacheView, DEFAULT_BALANCE_THRESHOLD_USD,
};
use crate::config::{RuntimeConfig, TargetView};
use crate::domain::{Account, Multiplier};
use crate::downstream::{
    self, DownstreamGroup, DownstreamModel, conservative_default_call_price, convert_cost_to_usd,
    convert_sell_to_usd, mul_floor,
};
use crate::multiplier::probe::PriceBillingMode;
use crate::multiplier::{self, Status as MultiplierStatus};
use crate::storage::now_unix;

/// 默认薄利提醒阈值（毛利率百分比）。
pub const DEFAULT_THIN_MARGIN_PCT: f64 = 10.0;

/// 单条价格对比明细行（供前端对齐展示输入/输出/缓读/缓写/按次/分档售价与成本）。
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ProfitPriceLine {
    pub label: String,
    pub sell: String,
    pub cost: String,
    pub is_loss: bool,
}

/// 账号级综合问题摘要（汇总盈利体检、低余额、倍率状态与运行时健康）。
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct AccountIssuesDto {
    /// `"danger"` | `"warn"` | `"none"`
    pub severity: &'static str,
    pub loss_count: usize,
    pub unpriced_count: usize,
    pub missing_cost_count: usize,
    pub low_balance: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

/// 由盈利审计计数、余额状态、倍率状态与运行时健康合成账号级问题摘要。
pub fn summarize_account_issues(
    enabled: bool,
    health_status: &str,
    multiplier_status: &str,
    loss_count: usize,
    unpriced_count: usize,
    missing_cost_count: usize,
    low_balance: bool,
) -> AccountIssuesDto {
    if !enabled {
        return AccountIssuesDto {
            severity: "none",
            loss_count: 0,
            unpriced_count: 0,
            missing_cost_count: 0,
            low_balance: false,
            reasons: Vec::new(),
        };
    }

    let mut reasons = Vec::new();
    if loss_count > 0 {
        reasons.push(format!("{loss_count} 项倒挂"));
    }
    if unpriced_count > 0 {
        reasons.push(format!("{unpriced_count} 项漏定价"));
    }
    if low_balance {
        reasons.push("低余额".into());
    }
    if multiplier_status == "multiplier_unknown" {
        reasons.push("倍率未知".into());
    }
    match health_status {
        "no_key" => reasons.push("无可用 Key".into()),
        "key_invalid" => reasons.push("Key 失效".into()),
        "quota_exhausted" => reasons.push("额度耗尽".into()),
        "cooldown" => reasons.push("冷却中".into()),
        _ => {}
    }
    if missing_cost_count > 0 {
        reasons.push(format!("{missing_cost_count} 项缺成本价"));
    }
    if multiplier_status == "multiplier_stale" {
        reasons.push("倍率过期".into());
    }

    let is_danger = loss_count > 0
        || unpriced_count > 0
        || low_balance
        || multiplier_status == "multiplier_unknown"
        || matches!(
            health_status,
            "no_key" | "key_invalid" | "quota_exhausted" | "cooldown"
        );
    let is_warn = !is_danger
        && (missing_cost_count > 0
            || multiplier_status == "multiplier_stale"
            || health_status == "half_open");
    let severity = if is_danger {
        "danger"
    } else if is_warn {
        "warn"
    } else {
        "none"
    };

    AccountIssuesDto {
        severity,
        loss_count,
        unpriced_count,
        missing_cost_count,
        low_balance,
        reasons,
    }
}

/// 从盈利审计报告提取每个账号的 `(loss_count, unpriced_count, missing_cost_count, low_balance)`。
/// 显式排除 `blind|mult_unknown|*` 与 `blind|mult_stale|*`，避免倍率问题重复计入 `missing_cost_count`。
pub fn collect_account_issue_counts(
    report: &ProfitAuditReport,
) -> HashMap<String, (usize, usize, usize, bool)> {
    let mut out: HashMap<String, (usize, usize, usize, bool)> = HashMap::new();
    for item in &report.items {
        if item.account_id.is_empty() {
            continue;
        }
        let entry = out.entry(item.account_id.clone()).or_default();
        match item.kind {
            "loss" | "cache_loss" => entry.0 += 1,
            "unpriced" => entry.1 += 1,
            "blind_spot" if !item.id.starts_with("blind|mult_") => entry.2 += 1,
            _ => {}
        }
    }
    for bal in &report.account_balances {
        if bal.is_low {
            out.entry(bal.account_id.clone()).or_default().3 = true;
        }
    }
    out
}

/// 盈利总览各分类统计（仅统计已启用范围）。
#[derive(Debug, Clone, Serialize)]
pub struct ProfitAuditCounts {
    pub loss_count: usize,
    pub unpriced_count: usize,
    pub cache_loss_count: usize,
    pub guardrail_count: usize,
    pub thin_margin_count: usize,
    pub blind_spot_count: usize,
    pub low_balance_count: usize,
    pub groups_checked: usize,
    pub accounts_checked: usize,
    /// 同一分组的同一模型只计一次。
    pub active_models_checked: usize,
    /// 分别检查价格和风险的已启用调度目标数。
    pub active_targets_checked: usize,
}

/// 单条盈利或风控体检结果。
#[derive(Debug, Clone, Serialize)]
pub struct ProfitAuditFinding {
    pub id: String,
    /// `"loss"` | `"unpriced"` | `"cache_loss"` | `"guardrail"` | `"thin_margin"` | `"blind_spot"`
    pub kind: &'static str,
    /// `"danger"` | `"orange"` | `"warn"` | `"neutral"`
    pub severity: &'static str,
    pub badge: String,
    pub group_id: String,
    pub group_name: String,
    pub model_name: String,
    pub upstream_model: String,
    pub account_id: String,
    pub account_name: String,
    pub account_auto_sync: bool,
    pub target_id: String,
    pub sell_display: String,
    pub cost_display: String,
    pub price_lines: Vec<ProfitPriceLine>,
    pub margin_pct: Option<f64>,
    /// `"manual"` | `"upstream"` | `"multiplier"` | `"config"`
    pub cost_source: &'static str,
    /// `"stop_loss_model"` | `"disable_account"` | `"open_account_models"` | `"open_account"` | `"open_groups"` | `"open_settings"` | `"none"`
    pub action_kind: &'static str,
    pub short_tip: String,
}

/// 盈利总览完整报告。
#[derive(Debug, Clone, Serialize)]
pub struct ProfitAuditReport {
    pub generated_at: i64,
    /// `"healthy"` | `"warning"` | `"critical"`
    pub health_status: &'static str,
    pub downstream_enabled: bool,
    pub downstream_configured: bool,
    pub downstream_stale: bool,
    pub downstream_refreshed_at: Option<i64>,
    pub downstream_last_error: Option<String>,
    pub cny_per_usd: Multiplier,
    pub thin_margin_threshold_pct: f64,
    pub balance_threshold_usd: f64,
    pub balance_instance_id: String,
    pub balance_started_at_ms: i64,
    pub account_balances: Vec<AccountBalanceSnapshot>,
    pub counts: ProfitAuditCounts,
    pub items: Vec<ProfitAuditFinding>,
}

/// 从运行时共享状态构建只读盈利体检报告（非阻塞读取余额缓存）。
pub async fn build_report(
    state: &SharedState,
    thin_margin_pct: f64,
    balance_threshold_usd: f64,
) -> Result<ProfitAuditReport> {
    let accounts = state.store.list_accounts().await?;
    let (downstream_cfg, _) = downstream::load_config(&state.store, &state.cipher).await?;
    let config = state.config.current();
    let multipliers = state.runtime.multipliers.view();
    let down_view = state.runtime.downstream.view();
    let down_snap = down_view.snapshot();
    let balances = state.runtime.balances.view();
    Ok(evaluate_with_balances(
        &config,
        &accounts,
        &multipliers,
        &downstream_cfg,
        down_snap,
        thin_margin_pct,
        &balances,
        balance_threshold_usd,
        now_unix(),
    ))
}

/// 纯函数体检评估（不含余额缓存），便于离线单测与确定性回归验证。
pub fn evaluate(
    config: &RuntimeConfig,
    accounts: &[Account],
    multipliers: &multiplier::View,
    downstream_cfg: &downstream::Config,
    downstream_snap: &downstream::Snapshot,
    thin_margin_pct: f64,
    now_unix: i64,
) -> ProfitAuditReport {
    let empty_balances = BalanceCacheView::empty();
    evaluate_with_balances(
        config,
        accounts,
        multipliers,
        downstream_cfg,
        downstream_snap,
        thin_margin_pct,
        &empty_balances,
        DEFAULT_BALANCE_THRESHOLD_USD,
        now_unix,
    )
}

/// 带余额快照的纯函数体检评估。
#[allow(clippy::too_many_arguments)]
pub fn evaluate_with_balances(
    config: &RuntimeConfig,
    accounts: &[Account],
    multipliers: &multiplier::View,
    downstream_cfg: &downstream::Config,
    downstream_snap: &downstream::Snapshot,
    thin_margin_pct: f64,
    balances: &BalanceCacheView,
    balance_threshold_usd: f64,
    now_unix: i64,
) -> ProfitAuditReport {
    let thin_threshold = if thin_margin_pct.is_finite() {
        thin_margin_pct.clamp(0.0, 90.0)
    } else {
        DEFAULT_THIN_MARGIN_PCT
    };
    let balance_threshold = balance::normalize_threshold(balance_threshold_usd);
    let downstream_configured = !downstream_cfg.base_url.trim().is_empty();
    let downstream_enabled = downstream_cfg.enabled;
    // 停用定价校验后，内存里可能暂时还有上一份报价。
    let has_downstream_groups = downstream_configured
        && downstream_enabled
        && downstream_snap.enabled
        && !downstream_snap.groups.is_empty();
    let downstream_stale =
        downstream_enabled && (!has_downstream_groups || downstream_snap.is_stale(now_unix));
    let cny_per_usd = if !has_downstream_groups {
        downstream_cfg.cny_per_usd
    } else {
        downstream_snap.cny_per_usd
    };
    let tz_offset_secs = downstream_snap.peak_tz_offset_secs;

    // 1. 严格从源头过滤：仅保留已启用且已分配分组的账号。
    let mut enabled_by_group: HashMap<&str, Vec<&Account>> = HashMap::new();
    for acc in accounts {
        if !acc.enabled {
            continue;
        }
        let Some(gid) = acc.group_id.as_deref() else {
            continue;
        };
        enabled_by_group.entry(gid).or_default().push(acc);
    }

    let mut items: Vec<ProfitAuditFinding> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut push_item = |finding: ProfitAuditFinding| {
        if seen_ids.insert(finding.id.clone()) {
            items.push(finding);
        }
    };

    let mut counts = ProfitAuditCounts {
        loss_count: 0,
        unpriced_count: 0,
        cache_loss_count: 0,
        guardrail_count: 0,
        thin_margin_count: 0,
        blind_spot_count: 0,
        low_balance_count: 0,
        groups_checked: 0,
        accounts_checked: 0,
        active_models_checked: 0,
        active_targets_checked: 0,
    };
    let mut account_balances: Vec<AccountBalanceSnapshot> = Vec::new();

    // 2. 全局下游快照护栏。
    if downstream_stale {
        let empty = downstream_snap.groups.is_empty();
        push_item(ProfitAuditFinding {
            id: "guardrail|downstream_snapshot".into(),
            kind: "guardrail",
            severity: "danger",
            badge: if empty {
                "下游未就绪".into()
            } else {
                "下游已过期".into()
            },
            group_id: String::new(),
            group_name: "全局设置".into(),
            model_name: "下游报价快照".into(),
            upstream_model: String::new(),
            account_id: String::new(),
            account_name: String::new(),
            account_auto_sync: false,
            target_id: String::new(),
            sell_display: if empty {
                "未拉取".into()
            } else {
                "已过期".into()
            },
            cost_display: "需刷新".into(),
            price_lines: Vec::new(),
            margin_pct: None,
            cost_source: "config",
            action_kind: "open_settings",
            short_tip: "刷新下游报价".into(),
        });
    }

    let down_view = downstream::View::from_snapshot(downstream_snap.clone());

    // 3. 逐分组体检（仅纳入至少含 1 个已启用账号的分组）。
    for group_view in &config.groups {
        let group = &group_view.group;
        let Some(group_accounts) = enabled_by_group.get(group.id.as_str()) else {
            continue;
        };
        if group_accounts.is_empty() {
            continue;
        }

        counts.groups_checked += 1;
        counts.accounts_checked += group_accounts.len();

        // 收集本分组下每个已启用账号的有效调度目标（过滤停用逻辑模型 / 停用账号 / 停用目标）。
        let mut targets_by_account: HashMap<&str, Vec<(&str, &Arc<TargetView>)>> = HashMap::new();
        for (logical_name, model_view) in &group_view.models {
            if !model_view.model.enabled {
                continue;
            }
            let mut counted = false;
            for target in &model_view.targets {
                if !target.account.enabled || !target.target.enabled {
                    continue;
                }
                if !counted {
                    counts.active_models_checked += 1;
                    counted = true;
                }
                counts.active_targets_checked += 1;
                targets_by_account
                    .entry(target.account.id.as_str())
                    .or_default()
                    .push((logical_name.as_str(), target));
            }
        }

        let dg: Option<&DownstreamGroup> = has_downstream_groups
            .then(|| downstream_snap.match_group(group))
            .flatten();

        // 3.1 分组级护栏与盲区（仅当存在下游定价快照时检查）。
        if has_downstream_groups {
            if !group.enforce_downstream_price {
                push_item(ProfitAuditFinding {
                    id: format!("guardrail|enforce_off|{}", group.id),
                    kind: "guardrail",
                    severity: "warn",
                    badge: "未开价格保护".into(),
                    group_id: group.id.clone(),
                    group_name: group.name.clone(),
                    model_name: "价格保护".into(),
                    upstream_model: String::new(),
                    account_id: String::new(),
                    account_name: "分组配置".into(),
                    account_auto_sync: false,
                    target_id: String::new(),
                    sell_display: "关闭".into(),
                    cost_display: "建议开启".into(),
                    price_lines: Vec::new(),
                    margin_pct: None,
                    cost_source: "config",
                    action_kind: "open_groups",
                    short_tip: "开启价格保护".into(),
                });
            }
            if dg.is_none() {
                if has_explicit_binding(group) {
                    push_item(ProfitAuditFinding {
                        id: format!("guardrail|binding_unmatched|{}", group.id),
                        kind: "guardrail",
                        severity: "danger",
                        badge: "分组绑定失效".into(),
                        group_id: group.id.clone(),
                        group_name: group.name.clone(),
                        model_name: "分组绑定".into(),
                        upstream_model: String::new(),
                        account_id: String::new(),
                        account_name: "分组绑定".into(),
                        account_auto_sync: false,
                        target_id: String::new(),
                        sell_display: "未命中".into(),
                        cost_display: binding_label(group),
                        price_lines: Vec::new(),
                        margin_pct: None,
                        cost_source: "config",
                        action_kind: "open_groups",
                        short_tip: "重新绑定下游分组".into(),
                    });
                } else {
                    push_item(ProfitAuditFinding {
                        id: format!("blind|group_unmatched|{}", group.id),
                        kind: "blind_spot",
                        severity: "neutral",
                        badge: "未绑下游组".into(),
                        group_id: group.id.clone(),
                        group_name: group.name.clone(),
                        model_name: "分组绑定".into(),
                        upstream_model: String::new(),
                        account_id: String::new(),
                        account_name: "分组绑定".into(),
                        account_auto_sync: false,
                        target_id: String::new(),
                        sell_display: "未匹配".into(),
                        cost_display: "同名匹配".into(),
                        price_lines: Vec::new(),
                        margin_pct: None,
                        cost_source: "config",
                        action_kind: "open_groups",
                        short_tip: "绑定下游分组".into(),
                    });
                }
            }
        }

        // 3.2 逐已启用账号体检。
        for acc in group_accounts {
            account_balances.push(balances.build_snapshot(
                acc,
                &group.name,
                balance_threshold,
                cny_per_usd.to_f64(),
            ));

            let eff = multipliers.effective(acc, group.multiplier_limit, now_unix);
            match eff.status {
                MultiplierStatus::Unknown => {
                    push_item(ProfitAuditFinding {
                        id: format!("blind|mult_unknown|{}", acc.id),
                        kind: "blind_spot",
                        severity: "warn",
                        badge: "倍率未知".into(),
                        group_id: group.id.clone(),
                        group_name: group.name.clone(),
                        model_name: "账号倍率".into(),
                        upstream_model: String::new(),
                        account_id: acc.id.clone(),
                        account_name: acc.name.clone(),
                        account_auto_sync: acc.auto_sync,
                        target_id: String::new(),
                        sell_display: "—".into(),
                        cost_display: format!("上次 {}x", eff.value),
                        price_lines: Vec::new(),
                        margin_pct: None,
                        cost_source: "multiplier",
                        action_kind: "open_account",
                        short_tip: "刷新倍率或检查密钥".into(),
                    });
                }
                MultiplierStatus::Stale => {
                    push_item(ProfitAuditFinding {
                        id: format!("blind|mult_stale|{}", acc.id),
                        kind: "blind_spot",
                        severity: "warn",
                        badge: "倍率过期".into(),
                        group_id: group.id.clone(),
                        group_name: group.name.clone(),
                        model_name: "账号倍率".into(),
                        upstream_model: String::new(),
                        account_id: acc.id.clone(),
                        account_name: acc.name.clone(),
                        account_auto_sync: acc.auto_sync,
                        target_id: String::new(),
                        sell_display: "—".into(),
                        cost_display: format!("暂用 {}x", eff.value),
                        price_lines: Vec::new(),
                        margin_pct: None,
                        cost_source: "multiplier",
                        action_kind: "open_account",
                        short_tip: "刷新账号倍率".into(),
                    });
                }
                MultiplierStatus::Known => {}
            }

            let acc_targets = targets_by_account
                .get(acc.id.as_str())
                .map(Vec::as_slice)
                .unwrap_or(&[]);

            let mut has_base_rate_unpriced_target = false;
            for (logical_name, target) in acc_targets {
                let Some(dg) = dg else {
                    continue;
                };
                let target_limit = down_view.effective_multiplier_limit_for_target(
                    group,
                    target,
                    logical_name,
                    now_unix,
                );
                let target_eff = multipliers.effective(acc, target_limit, now_unix);
                if !target_eff.status.is_usable() {
                    continue;
                }
                let dm = dg
                    .find_model(logical_name)
                    .or_else(|| dg.find_model(&target.target.upstream_model));
                let Some(dm) = dm else {
                    has_base_rate_unpriced_target = true;
                    push_item(ProfitAuditFinding {
                        id: format!(
                            "unpriced|{}|{}",
                            target.target.id,
                            logical_name.to_ascii_lowercase()
                        ),
                        kind: "unpriced",
                        severity: "orange",
                        badge: "下游无定价".into(),
                        group_id: group.id.clone(),
                        group_name: group.name.clone(),
                        model_name: (*logical_name).to_string(),
                        upstream_model: target.target.upstream_model.clone(),
                        account_id: acc.id.clone(),
                        account_name: acc.name.clone(),
                        account_auto_sync: acc.auto_sync,
                        target_id: target.target.id.clone(),
                        sell_display: "未定价".into(),
                        cost_display: format_upstream_cost_hint(
                            target,
                            target_eff.value,
                            cny_per_usd,
                        ),
                        price_lines: build_missing_downstream_price_lines(
                            target,
                            target_eff.value,
                            cny_per_usd,
                        ),
                        margin_pct: None,
                        cost_source: upstream_cost_source_hint(target),
                        action_kind: "open_account_models",
                        short_tip: "补齐下游售价".into(),
                    });
                    continue;
                };

                let down_model_mult =
                    dg.effective_multiplier_for(dm.quote.billing_mode, now_unix, tz_offset_secs);

                let ctx = ModelEvalCtx {
                    group_id: &group.id,
                    group_name: &group.name,
                    logical_name,
                    target,
                    acc,
                    eff_mult: target_eff.value,
                    dm,
                    down_model_mult,
                    cny_per_usd,
                    thin_threshold,
                };

                let has_complete = match dm.quote.billing_mode {
                    PriceBillingMode::Token => evaluate_token_model(&ctx, &mut push_item),
                    PriceBillingMode::PerRequest | PriceBillingMode::Image => {
                        evaluate_per_call_model(&ctx, &mut push_item)
                    }
                    PriceBillingMode::Video => evaluate_video_model(&ctx, &mut push_item),
                    PriceBillingMode::Unknown => false,
                };
                let uses_independent_media_rate =
                    (dm.quote.billing_mode == PriceBillingMode::Image && dg.image_rate_independent)
                        || (dm.quote.billing_mode == PriceBillingMode::Video
                            && dg.video_rate_independent);
                if !has_complete && !uses_independent_media_rate {
                    has_base_rate_unpriced_target = true;
                }
            }

            // 3.3 整账号倍率兜底检测（纯独立图片/视频倍率账号且缺价时不受基础倍率误报）。
            if eff.status.is_usable() {
                if let Some(dg) = dg {
                    let down_mult = dg.effective_rate_multiplier(now_unix, tz_offset_secs);
                    let needs_base_mult_fallback =
                        acc_targets.is_empty() || has_base_rate_unpriced_target;
                    if down_mult > Multiplier::ZERO
                        && eff.value > down_mult
                        && needs_base_mult_fallback
                    {
                        let ratio = eff.value.to_f64() / down_mult.to_f64();
                        push_item(ProfitAuditFinding {
                            id: format!("loss|mult|{}", acc.id),
                            kind: "loss",
                            severity: "danger",
                            badge: format!("倍率亏 {ratio:.1}x"),
                            group_id: group.id.clone(),
                            group_name: group.name.clone(),
                            model_name: "整账号".into(),
                            upstream_model: String::new(),
                            account_id: acc.id.clone(),
                            account_name: acc.name.clone(),
                            account_auto_sync: acc.auto_sync,
                            target_id: String::new(),
                            sell_display: format!("{down_mult}x"),
                            cost_display: format!("{}x", eff.value),
                            price_lines: vec![ProfitPriceLine {
                                label: "倍率".into(),
                                sell: format!("{down_mult}x"),
                                cost: format!("{}x", eff.value),
                                is_loss: true,
                            }],
                            margin_pct: margin_pct_of(down_mult, eff.value),
                            cost_source: "multiplier",
                            action_kind: "disable_account",
                            short_tip: "停用该账号".into(),
                        });
                    }
                } else if group.multiplier_limit > Multiplier::ZERO
                    && eff.value > group.multiplier_limit
                {
                    push_item(ProfitAuditFinding {
                        id: format!("loss|limit|{}", acc.id),
                        kind: "loss",
                        severity: "danger",
                        badge: "超倍率上限".into(),
                        group_id: group.id.clone(),
                        group_name: group.name.clone(),
                        model_name: "整账号".into(),
                        upstream_model: String::new(),
                        account_id: acc.id.clone(),
                        account_name: acc.name.clone(),
                        account_auto_sync: acc.auto_sync,
                        target_id: String::new(),
                        sell_display: format!("限 {}x", group.multiplier_limit),
                        cost_display: format!("{}x", eff.value),
                        price_lines: vec![ProfitPriceLine {
                            label: "倍率".into(),
                            sell: format!("限 {}x", group.multiplier_limit),
                            cost: format!("{}x", eff.value),
                            is_loss: true,
                        }],
                        margin_pct: margin_pct_of(group.multiplier_limit, eff.value),
                        cost_source: "multiplier",
                        action_kind: "disable_account",
                        short_tip: "停用该账号".into(),
                    });
                }
            }
        }
    }

    // 4. 统计与排序。
    balance::sort_snapshots(&mut account_balances);
    // 按归一化站点键去重统计低余额网站数，与前端去重后的余额条 1:1 对齐。
    let low_sites: HashSet<&str> = account_balances
        .iter()
        .filter(|b| b.is_low)
        .map(|b| {
            if !b.site_key.is_empty() {
                b.site_key.as_str()
            } else {
                b.account_id.as_str()
            }
        })
        .collect();
    counts.low_balance_count = low_sites.len();

    for it in &items {
        match it.kind {
            "loss" => counts.loss_count += 1,
            "unpriced" => counts.unpriced_count += 1,
            "cache_loss" => counts.cache_loss_count += 1,
            "guardrail" => counts.guardrail_count += 1,
            "thin_margin" => counts.thin_margin_count += 1,
            "blind_spot" => counts.blind_spot_count += 1,
            _ => {}
        }
    }

    items.sort_by(|a, b| {
        severity_rank(a.kind)
            .cmp(&severity_rank(b.kind))
            .then_with(|| match (a.margin_pct, b.margin_pct) {
                (Some(x), Some(y)) => x.total_cmp(&y),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            })
            .then_with(|| a.group_name.cmp(&b.group_name))
            .then_with(|| a.model_name.cmp(&b.model_name))
            .then_with(|| a.account_name.cmp(&b.account_name))
    });

    let health_status =
        if counts.loss_count > 0 || counts.cache_loss_count > 0 || counts.unpriced_count > 0 {
            "critical"
        } else if counts.guardrail_count > 0
            || counts.thin_margin_count > 0
            || counts.blind_spot_count > 0
            || counts.low_balance_count > 0
            || !has_downstream_groups
            || downstream_stale
            || downstream_snap.last_error.is_some()
            || counts.active_models_checked == 0
        {
            "warning"
        } else {
            "healthy"
        };

    ProfitAuditReport {
        generated_at: now_unix,
        health_status,
        downstream_enabled,
        downstream_configured,
        downstream_stale,
        downstream_refreshed_at: downstream_snap.refreshed_at,
        downstream_last_error: downstream_snap.last_error.clone(),
        cny_per_usd,
        thin_margin_threshold_pct: thin_threshold,
        balance_threshold_usd: balance_threshold,
        balance_instance_id: balances.instance_id.clone(),
        balance_started_at_ms: balances.started_at_ms,
        account_balances,
        counts,
        items,
    }
}

struct ModelEvalCtx<'a> {
    group_id: &'a str,
    group_name: &'a str,
    logical_name: &'a str,
    target: &'a Arc<TargetView>,
    acc: &'a Account,
    eff_mult: Multiplier,
    dm: &'a DownstreamModel,
    down_model_mult: Multiplier,
    cny_per_usd: Multiplier,
    thin_threshold: f64,
}

impl ModelEvalCtx<'_> {
    fn stop_model_action(&self) -> (&'static str, &'static str) {
        if self.acc.auto_sync {
            ("open_account", "停用账号或关同步")
        } else {
            ("stop_loss_model", "停用该模型")
        }
    }
}

fn evaluate_token_model(
    ctx: &ModelEvalCtx<'_>,
    push_item: &mut impl FnMut(ProfitAuditFinding),
) -> bool {
    let dm_quote = &ctx.dm.quote;
    let down_cur = dm_quote.normalized_currency();
    let sell_dim = |opt: Option<Multiplier>| {
        opt.filter(|&p| p >= Multiplier::ZERO).and_then(|p| {
            convert_sell_to_usd(mul_floor(p, ctx.down_model_mult), down_cur, ctx.cny_per_usd)
        })
    };
    let sell_in = sell_dim(dm_quote.input_per_mtok);
    let sell_out = sell_dim(dm_quote.output_per_mtok);
    let sell_cr = sell_dim(dm_quote.cache_read_per_mtok);
    let sell_cw = sell_dim(dm_quote.cache_write_per_mtok);

    let up_in_raw = ctx.target.effective_token_input();
    let up_out_raw = ctx.target.effective_token_output();
    let up_cr_raw = ctx.target.effective_token_cache_read();
    let up_cw_raw = ctx.target.effective_token_cache_write();
    let cost_dim = |opt: Option<(Multiplier, &str, bool)>| {
        opt.and_then(|(b, cur, _)| {
            convert_cost_to_usd(b.mul_ceil(ctx.eff_mult), cur, ctx.cny_per_usd)
        })
    };
    let cost_cr = cost_dim(up_cr_raw);
    let cost_cw = cost_dim(up_cw_raw);

    if dm_quote.input_per_mtok.is_none() || dm_quote.output_per_mtok.is_none() {
        let ci = cost_dim(up_in_raw);
        let co = cost_dim(up_out_raw);
        push_item(ProfitAuditFinding {
            id: format!(
                "unpriced|tok|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "unpriced",
            severity: "orange",
            badge: "下游缺单价".into(),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: fmt_pair_usd(sell_in, sell_out),
            cost_display: format_upstream_cost_hint(ctx.target, ctx.eff_mult, ctx.cny_per_usd),
            price_lines: build_token_price_lines(
                sell_in,
                sell_out,
                sell_cr,
                sell_cw,
                ci,
                co,
                cost_cr,
                cost_cw,
                "未定价",
                "未采价",
            ),
            margin_pct: None,
            cost_source: upstream_cost_source_hint(ctx.target),
            action_kind: "open_groups",
            short_tip: "补齐下游售价".into(),
        });
        return false;
    }

    let Some((in_base, in_cur, in_manual)) = up_in_raw else {
        push_missing_upstream_token(
            ctx,
            sell_in,
            sell_out,
            sell_cr,
            sell_cw,
            cost_dim(up_in_raw),
            cost_dim(up_out_raw),
            cost_cr,
            cost_cw,
            push_item,
        );
        return false;
    };
    let Some((out_base, out_cur, out_manual)) = up_out_raw else {
        push_missing_upstream_token(
            ctx,
            sell_in,
            sell_out,
            sell_cr,
            sell_cw,
            cost_dim(up_in_raw),
            cost_dim(up_out_raw),
            cost_cr,
            cost_cw,
            push_item,
        );
        return false;
    };

    let cost_in = convert_cost_to_usd(in_base.mul_ceil(ctx.eff_mult), in_cur, ctx.cny_per_usd);
    let cost_out = convert_cost_to_usd(out_base.mul_ceil(ctx.eff_mult), out_cur, ctx.cny_per_usd);
    let (Some(si), Some(so), Some(ci), Some(co)) = (sell_in, sell_out, cost_in, cost_out) else {
        push_item(ProfitAuditFinding {
            id: format!(
                "blind|fx|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "blind_spot",
            severity: "neutral",
            badge: "币种不匹配".into(),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: fmt_pair_usd(sell_in, sell_out),
            cost_display: format_upstream_cost_hint(ctx.target, ctx.eff_mult, ctx.cny_per_usd),
            price_lines: build_token_price_lines(
                sell_in,
                sell_out,
                sell_cr,
                sell_cw,
                cost_in,
                cost_out,
                cost_cr,
                cost_cw,
                "无法折算",
                "无法折算",
            ),
            margin_pct: None,
            cost_source: if in_manual || out_manual {
                "manual"
            } else {
                "upstream"
            },
            action_kind: "open_account_models",
            short_tip: "检查汇率或币种".into(),
        });
        return false;
    };

    let cost_source = if in_manual || out_manual {
        "manual"
    } else {
        "upstream"
    };
    let sell_disp = fmt_pair_usd(Some(si), Some(so));
    let cost_disp = fmt_pair_usd(Some(ci), Some(co));
    let token_lines = build_token_price_lines(
        Some(si),
        Some(so),
        sell_cr,
        sell_cw,
        Some(ci),
        Some(co),
        cost_cr,
        cost_cw,
        "—",
        "—",
    );

    // 先独立检测缓存读 / 缓存写倒挂（定点 5% 容差），避免存在缓存倒挂的模型同时误归入薄利。
    let mut has_cache_loss = false;
    let cache_checks = [
        ("cr", "缓读倒挂", "读", sell_cr, up_cr_raw, cost_cr),
        ("cw", "缓写倒挂", "写", sell_cw, up_cw_raw, cost_cw),
    ];
    for (suffix, badge, prefix, sell_opt, up_opt, cost_opt) in cache_checks {
        let (Some(s), Some((up_base, _, is_manual)), Some(c)) = (sell_opt, up_opt, cost_opt) else {
            continue;
        };
        if s < Multiplier::ZERO || up_base <= Multiplier::ZERO {
            continue;
        }
        if exceeds_with_5pct_tolerance(c, s) {
            has_cache_loss = true;
            let (action_kind, short_tip) = ctx.stop_model_action();
            push_item(ProfitAuditFinding {
                id: format!(
                    "cache_loss|{suffix}|{}|{}",
                    ctx.target.target.id,
                    ctx.logical_name.to_ascii_lowercase()
                ),
                kind: "cache_loss",
                severity: "danger",
                badge: badge.into(),
                group_id: ctx.group_id.into(),
                group_name: ctx.group_name.into(),
                model_name: ctx.logical_name.into(),
                upstream_model: ctx.target.target.upstream_model.clone(),
                account_id: ctx.acc.id.clone(),
                account_name: ctx.acc.name.clone(),
                account_auto_sync: ctx.acc.auto_sync,
                target_id: ctx.target.target.id.clone(),
                sell_display: format!("{prefix} {}", fmt_usd_short(s)),
                cost_display: format!("{prefix} {}", fmt_usd_short(c)),
                price_lines: token_lines.clone(),
                margin_pct: margin_pct_of(s, c),
                cost_source: if is_manual { "manual" } else { "upstream" },
                action_kind,
                short_tip: short_tip.into(),
            });
        }
    }

    let mut loss_pair: Option<(Multiplier, Multiplier)> = None;
    let mut worst_ratio = 0.0_f64;
    let mut worst_mg: Option<f64> = None;
    let mut zero_sell_loss = false;

    for (s, c) in [(si, ci), (so, co)] {
        if s > Multiplier::ZERO {
            if let Some(mg) = margin_pct_of(s, c) {
                worst_mg = Some(worst_mg.map_or(mg, |cur| cur.min(mg)));
            }
            if c > s {
                let ratio = c.to_f64() / s.to_f64();
                if ratio > worst_ratio {
                    worst_ratio = ratio;
                    loss_pair = Some((s, c));
                }
            }
        } else if c > s {
            zero_sell_loss = true;
            loss_pair = Some((s, c));
            worst_ratio = f64::INFINITY;
        }
    }

    if let Some((ls, lc)) = loss_pair {
        let (action_kind, short_tip) = ctx.stop_model_action();
        push_item(ProfitAuditFinding {
            id: format!(
                "loss|tok|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "loss",
            severity: "danger",
            badge: fmt_loss_badge(ls, lc),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: sell_disp,
            cost_display: cost_disp,
            price_lines: token_lines,
            margin_pct: if zero_sell_loss { None } else { worst_mg },
            cost_source,
            action_kind,
            short_tip: short_tip.into(),
        });
    } else if !has_cache_loss
        && let Some(mg) = worst_mg
        && mg >= 0.0
        && mg < ctx.thin_threshold
    {
        push_item(ProfitAuditFinding {
            id: format!(
                "thin|tok|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "thin_margin",
            severity: "warn",
            badge: format!("毛利 {mg:.1}%"),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: sell_disp,
            cost_display: cost_disp,
            price_lines: token_lines,
            margin_pct: Some(mg),
            cost_source,
            action_kind: "open_account_models",
            short_tip: "关注上游调价".into(),
        });
    }

    true
}

#[allow(clippy::too_many_arguments)]
fn push_missing_upstream_token(
    ctx: &ModelEvalCtx<'_>,
    sell_in: Option<Multiplier>,
    sell_out: Option<Multiplier>,
    sell_cr: Option<Multiplier>,
    sell_cw: Option<Multiplier>,
    cost_in: Option<Multiplier>,
    cost_out: Option<Multiplier>,
    cost_cr: Option<Multiplier>,
    cost_cw: Option<Multiplier>,
    push_item: &mut impl FnMut(ProfitAuditFinding),
) {
    push_item(ProfitAuditFinding {
        id: format!(
            "blind|up_tok|{}|{}",
            ctx.target.target.id,
            ctx.logical_name.to_ascii_lowercase()
        ),
        kind: "blind_spot",
        severity: "neutral",
        badge: "缺上游成本价".into(),
        group_id: ctx.group_id.into(),
        group_name: ctx.group_name.into(),
        model_name: ctx.logical_name.into(),
        upstream_model: ctx.target.target.upstream_model.clone(),
        account_id: ctx.acc.id.clone(),
        account_name: ctx.acc.name.clone(),
        account_auto_sync: ctx.acc.auto_sync,
        target_id: ctx.target.target.id.clone(),
        sell_display: fmt_pair_usd(sell_in, sell_out),
        cost_display: "未采价".into(),
        price_lines: build_token_price_lines(
            sell_in,
            sell_out,
            sell_cr,
            sell_cw,
            cost_in,
            cost_out,
            cost_cr,
            cost_cw,
            "—",
            "未采价",
        ),
        margin_pct: None,
        cost_source: "multiplier",
        action_kind: "open_account_models",
        short_tip: "同步上游报价".into(),
    });
}

fn evaluate_per_call_model(
    ctx: &ModelEvalCtx<'_>,
    push_item: &mut impl FnMut(ProfitAuditFinding),
) -> bool {
    let unit = if ctx.dm.quote.billing_mode == PriceBillingMode::Image {
        "/张"
    } else {
        "/次"
    };
    let down_has_any =
        ctx.dm.quote.call_price.is_some() || !ctx.dm.quote.call_price_tiers.is_empty();
    if !down_has_any {
        push_item(ProfitAuditFinding {
            id: format!(
                "unpriced|call|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "unpriced",
            severity: "orange",
            badge: "下游无定价".into(),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: "未定价".into(),
            cost_display: format_upstream_cost_hint(ctx.target, ctx.eff_mult, ctx.cny_per_usd),
            price_lines: build_missing_downstream_price_lines(
                ctx.target,
                ctx.eff_mult,
                ctx.cny_per_usd,
            ),
            margin_pct: None,
            cost_source: upstream_cost_source_hint(ctx.target),
            action_kind: "open_groups",
            short_tip: "补齐下游售价".into(),
        });
        return false;
    }

    let default_up_opt = ctx
        .target
        .base_call_price()
        .map(|(p, src)| (p, src.as_str()))
        .or_else(|| {
            ctx.target
                .upstream_price
                .call_price
                .map(|p| (p, "upstream"))
        });
    let up_has_any =
        default_up_opt.is_some() || !ctx.target.upstream_price.call_price_tiers.is_empty();
    if !up_has_any {
        let sell_hint = conservative_default_call_price(&ctx.dm.quote)
            .map(|p| format!("{}{unit}", fmt_usd_short(mul_floor(p, ctx.down_model_mult))))
            .unwrap_or_else(|| "已定价".into());
        push_item(ProfitAuditFinding {
            id: format!(
                "blind|up_call|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "blind_spot",
            severity: "neutral",
            badge: "缺上游按次价".into(),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: sell_hint.clone(),
            cost_display: "未采价".into(),
            price_lines: build_missing_upstream_call_price_lines(
                ctx.dm.quote.call_price,
                &ctx.dm.quote.call_price_tiers,
                ctx.down_model_mult,
                unit,
            ),
            margin_pct: None,
            cost_source: "multiplier",
            action_kind: "open_account_models",
            short_tip: "同步上游报价".into(),
        });
        return false;
    }

    let upstream_default_base = ctx
        .target
        .upstream_call_price
        .or(ctx.target.upstream_price.call_price);
    let mut compared_any = false;
    let mut unmatched_tier = false;

    // 即使存在分档，也要独立核对显式默认售价（避免默认价倒挂被盈利分档掩盖，
    // 也不使用 conservative_default_call_price 兜底成某分档以免重复告警）。
    if let (Some(down_base), Some((up_base, cost_source))) =
        (ctx.dm.quote.call_price, default_up_opt)
        && down_base >= Multiplier::ZERO
        && up_base > Multiplier::ZERO
    {
        compared_any = true;
        let sell = mul_floor(down_base, ctx.down_model_mult);
        let cost = up_base.mul_ceil(ctx.eff_mult);
        evaluate_unit_pair(ctx, "", unit, sell, cost, cost_source, push_item);
    }

    if !ctx.dm.quote.call_price_tiers.is_empty() {
        for (tier, &down_base) in &ctx.dm.quote.call_price_tiers {
            if down_base < Multiplier::ZERO {
                continue;
            }
            let (up_base, cost_source) = if let Some(manual) = ctx.target.manual_call_price {
                (manual, "manual")
            } else if let Some(&tier_price) = ctx.target.upstream_price.call_price_tiers.get(tier) {
                (tier_price, "upstream")
            } else if let Some(def) = upstream_default_base {
                (def, "upstream")
            } else {
                unmatched_tier = true;
                continue;
            };
            if up_base <= Multiplier::ZERO {
                unmatched_tier = true;
                continue;
            }
            compared_any = true;
            let sell = mul_floor(down_base, ctx.down_model_mult);
            let cost = up_base.mul_ceil(ctx.eff_mult);
            evaluate_unit_pair(ctx, tier, unit, sell, cost, cost_source, push_item);
        }
    }

    if !compared_any || unmatched_tier {
        push_tier_mismatch(ctx, "call", push_item);
    }
    compared_any && !unmatched_tier
}

fn evaluate_video_model(
    ctx: &ModelEvalCtx<'_>,
    push_item: &mut impl FnMut(ProfitAuditFinding),
) -> bool {
    let unit = "/秒";
    let down_has_any =
        ctx.dm.quote.video_per_sec.is_some() || !ctx.dm.quote.video_price_tiers.is_empty();
    if !down_has_any {
        push_item(ProfitAuditFinding {
            id: format!(
                "unpriced|vid|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "unpriced",
            severity: "orange",
            badge: "下游无定价".into(),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: "未定价".into(),
            cost_display: format_upstream_cost_hint(ctx.target, ctx.eff_mult, ctx.cny_per_usd),
            price_lines: build_missing_downstream_price_lines(
                ctx.target,
                ctx.eff_mult,
                ctx.cny_per_usd,
            ),
            margin_pct: None,
            cost_source: upstream_cost_source_hint(ctx.target),
            action_kind: "open_groups",
            short_tip: "补齐下游售价".into(),
        });
        return false;
    }

    let up_has_any = ctx.target.upstream_price.has_any_video_price();
    if !up_has_any {
        let sell_hint = ctx
            .dm
            .quote
            .video_per_sec
            .or_else(|| ctx.dm.quote.video_price_tiers.values().next().copied())
            .map(|p| format!("{}{unit}", fmt_usd_short(mul_floor(p, ctx.down_model_mult))))
            .unwrap_or_else(|| "已定价".into());
        push_item(ProfitAuditFinding {
            id: format!(
                "blind|up_vid|{}|{}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "blind_spot",
            severity: "neutral",
            badge: "缺上游视频价".into(),
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: sell_hint,
            cost_display: "未采价".into(),
            price_lines: build_missing_upstream_call_price_lines(
                ctx.dm.quote.video_per_sec,
                &ctx.dm.quote.video_price_tiers,
                ctx.down_model_mult,
                unit,
            ),
            margin_pct: None,
            cost_source: "multiplier",
            action_kind: "open_account_models",
            short_tip: "同步上游报价".into(),
        });
        return false;
    }

    let mut compared_any = false;
    let mut unmatched_tier = false;

    // 即使存在视频分档，也要独立核对默认按秒售价（避免默认价倒挂被盈利分档掩盖）。
    if let (Some(down_base), Some(up_base)) = (
        ctx.dm.quote.video_per_sec,
        ctx.target.upstream_price.video_per_sec,
    ) && down_base >= Multiplier::ZERO
        && up_base > Multiplier::ZERO
    {
        compared_any = true;
        let sell = mul_floor(down_base, ctx.down_model_mult);
        let cost = up_base.mul_ceil(ctx.eff_mult);
        evaluate_unit_pair(ctx, "", unit, sell, cost, "upstream", push_item);
    }

    if !ctx.dm.quote.video_price_tiers.is_empty() {
        for (tier, &down_base) in &ctx.dm.quote.video_price_tiers {
            if down_base < Multiplier::ZERO {
                continue;
            }
            let Some(up_base) = ctx
                .target
                .upstream_price
                .video_price_tiers
                .get(tier)
                .copied()
                .or(ctx.target.upstream_price.video_per_sec)
            else {
                unmatched_tier = true;
                continue;
            };
            if up_base <= Multiplier::ZERO {
                unmatched_tier = true;
                continue;
            }
            compared_any = true;
            let sell = mul_floor(down_base, ctx.down_model_mult);
            let cost = up_base.mul_ceil(ctx.eff_mult);
            evaluate_unit_pair(ctx, tier, unit, sell, cost, "upstream", push_item);
        }
    }

    if !compared_any || unmatched_tier {
        push_tier_mismatch(ctx, "vid", push_item);
    }
    compared_any && !unmatched_tier
}

fn push_tier_mismatch(
    ctx: &ModelEvalCtx<'_>,
    kind_tag: &str,
    push_item: &mut impl FnMut(ProfitAuditFinding),
) {
    push_item(ProfitAuditFinding {
        id: format!(
            "blind|tier_mismatch|{kind_tag}|{}|{}",
            ctx.target.target.id,
            ctx.logical_name.to_ascii_lowercase()
        ),
        kind: "blind_spot",
        severity: "neutral",
        badge: "档位未对齐".into(),
        group_id: ctx.group_id.into(),
        group_name: ctx.group_name.into(),
        model_name: ctx.logical_name.into(),
        upstream_model: ctx.target.target.upstream_model.clone(),
        account_id: ctx.acc.id.clone(),
        account_name: ctx.acc.name.clone(),
        account_auto_sync: ctx.acc.auto_sync,
        target_id: ctx.target.target.id.clone(),
        sell_display: "有分档".into(),
        cost_display: "无对应档".into(),
        price_lines: vec![ProfitPriceLine {
            label: "分档".into(),
            sell: "有分档".into(),
            cost: "无对应档".into(),
            is_loss: false,
        }],
        margin_pct: None,
        cost_source: upstream_cost_source_hint(ctx.target),
        action_kind: "open_account_models",
        short_tip: "核对分档价格".into(),
    });
}

fn evaluate_unit_pair(
    ctx: &ModelEvalCtx<'_>,
    tier: &str,
    unit: &str,
    sell: Multiplier,
    cost: Multiplier,
    cost_source: &'static str,
    push_item: &mut impl FnMut(ProfitAuditFinding),
) {
    let tier_key = tier.to_ascii_lowercase();
    let tier_label = tier.to_ascii_uppercase();
    let line_label = if tier_label.is_empty() {
        "单价".to_string()
    } else {
        tier_label.clone()
    };
    let sell_disp = format!("{}{unit}", fmt_usd_short(sell));
    let cost_disp = format!("{}{unit}", fmt_usd_short(cost));
    let price_lines = vec![ProfitPriceLine {
        label: line_label,
        sell: sell_disp.clone(),
        cost: cost_disp.clone(),
        is_loss: cost > sell,
    }];
    let mg = margin_pct_of(sell, cost);
    if cost > sell {
        let base_badge = fmt_loss_badge(sell, cost);
        let badge = if tier_label.is_empty() {
            base_badge
        } else {
            format!("{tier_label} {base_badge}")
        };
        let (action_kind, short_tip) = ctx.stop_model_action();
        push_item(ProfitAuditFinding {
            id: format!(
                "loss|unit|{}|{}|{tier_key}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "loss",
            severity: "danger",
            badge,
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: sell_disp,
            cost_display: cost_disp,
            price_lines,
            margin_pct: mg,
            cost_source,
            action_kind,
            short_tip: short_tip.into(),
        });
    } else if let Some(m) = mg
        && m >= 0.0
        && m < ctx.thin_threshold
    {
        let badge = if tier_label.is_empty() {
            format!("毛利 {m:.1}%")
        } else {
            format!("{tier_label} 毛利 {m:.1}%")
        };
        push_item(ProfitAuditFinding {
            id: format!(
                "thin|unit|{}|{}|{tier_key}",
                ctx.target.target.id,
                ctx.logical_name.to_ascii_lowercase()
            ),
            kind: "thin_margin",
            severity: "warn",
            badge,
            group_id: ctx.group_id.into(),
            group_name: ctx.group_name.into(),
            model_name: ctx.logical_name.into(),
            upstream_model: ctx.target.target.upstream_model.clone(),
            account_id: ctx.acc.id.clone(),
            account_name: ctx.acc.name.clone(),
            account_auto_sync: ctx.acc.auto_sync,
            target_id: ctx.target.target.id.clone(),
            sell_display: sell_disp,
            cost_display: cost_disp,
            price_lines,
            margin_pct: Some(m),
            cost_source,
            action_kind: "open_account_models",
            short_tip: "关注上游调价".into(),
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn build_token_price_lines(
    sell_in: Option<Multiplier>,
    sell_out: Option<Multiplier>,
    sell_cr: Option<Multiplier>,
    sell_cw: Option<Multiplier>,
    cost_in: Option<Multiplier>,
    cost_out: Option<Multiplier>,
    cost_cr: Option<Multiplier>,
    cost_cw: Option<Multiplier>,
    missing_sell_label: &str,
    missing_cost_label: &str,
) -> Vec<ProfitPriceLine> {
    let mut lines = Vec::with_capacity(4);
    let push_dim = |out: &mut Vec<ProfitPriceLine>,
                    label: &str,
                    s: Option<Multiplier>,
                    c: Option<Multiplier>| {
        out.push(ProfitPriceLine {
            label: label.into(),
            sell: s
                .map(fmt_usd_short)
                .unwrap_or_else(|| missing_sell_label.into()),
            cost: c
                .map(fmt_usd_short)
                .unwrap_or_else(|| missing_cost_label.into()),
            is_loss: matches!((s, c), (Some(sv), Some(cv)) if cv > sv),
        });
    };
    push_dim(&mut lines, "入", sell_in, cost_in);
    push_dim(&mut lines, "出", sell_out, cost_out);
    if sell_cr.is_some() || cost_cr.is_some() {
        push_dim(&mut lines, "缓读", sell_cr, cost_cr);
    }
    if sell_cw.is_some() || cost_cw.is_some() {
        push_dim(&mut lines, "缓写", sell_cw, cost_cw);
    }
    lines
}

fn build_missing_downstream_price_lines(
    target: &TargetView,
    eff_mult: Multiplier,
    cny_per_usd: Multiplier,
) -> Vec<ProfitPriceLine> {
    let cost_dim = |opt: Option<(Multiplier, &str, bool)>| {
        opt.and_then(|(b, cur, _)| convert_cost_to_usd(b.mul_ceil(eff_mult), cur, cny_per_usd))
    };
    let ci = cost_dim(target.effective_token_input());
    let co = cost_dim(target.effective_token_output());
    let ccr = cost_dim(target.effective_token_cache_read());
    let ccw = cost_dim(target.effective_token_cache_write());
    let mut lines = Vec::new();
    if ci.is_some() || co.is_some() || ccr.is_some() || ccw.is_some() {
        lines.extend(build_token_price_lines(
            None,
            None,
            None,
            None,
            ci,
            co,
            ccr,
            ccw,
            "未定价",
            "—",
        ));
    }
    if let Some((call_b, _)) = target.base_call_price() {
        let unit = if target.upstream_price.billing_mode == PriceBillingMode::Image {
            "/张"
        } else {
            "/次"
        };
        lines.push(ProfitPriceLine {
            label: "单价".into(),
            sell: "未定价".into(),
            cost: format!("{}{unit}", fmt_usd_short(call_b.mul_ceil(eff_mult))),
            is_loss: false,
        });
    }
    for (tier, &price) in &target.upstream_price.call_price_tiers {
        let unit = if target.upstream_price.billing_mode == PriceBillingMode::Image {
            "/张"
        } else {
            "/次"
        };
        let effective_base = target.manual_call_price.unwrap_or(price);
        lines.push(ProfitPriceLine {
            label: tier.to_ascii_uppercase(),
            sell: "未定价".into(),
            cost: format!("{}{unit}", fmt_usd_short(effective_base.mul_ceil(eff_mult))),
            is_loss: false,
        });
    }
    if let Some(vps) = target.upstream_price.video_per_sec {
        lines.push(ProfitPriceLine {
            label: "单价".into(),
            sell: "未定价".into(),
            cost: format!("{}/秒", fmt_usd_short(vps.mul_ceil(eff_mult))),
            is_loss: false,
        });
    }
    for (tier, &price) in &target.upstream_price.video_price_tiers {
        lines.push(ProfitPriceLine {
            label: tier.to_ascii_uppercase(),
            sell: "未定价".into(),
            cost: format!("{}/秒", fmt_usd_short(price.mul_ceil(eff_mult))),
            is_loss: false,
        });
    }
    lines
}

fn build_missing_upstream_call_price_lines(
    default_price: Option<Multiplier>,
    tiers: &std::collections::BTreeMap<String, Multiplier>,
    down_model_mult: Multiplier,
    unit: &str,
) -> Vec<ProfitPriceLine> {
    let mut lines = Vec::new();
    if let Some(p) = default_price {
        lines.push(ProfitPriceLine {
            label: "单价".into(),
            sell: format!("{}{unit}", fmt_usd_short(mul_floor(p, down_model_mult))),
            cost: "未采价".into(),
            is_loss: false,
        });
    }
    for (tier, &p) in tiers {
        lines.push(ProfitPriceLine {
            label: tier.to_ascii_uppercase(),
            sell: format!("{}{unit}", fmt_usd_short(mul_floor(p, down_model_mult))),
            cost: "未采价".into(),
            is_loss: false,
        });
    }
    lines
}

fn exceeds_with_5pct_tolerance(cost: Multiplier, sell: Multiplier) -> bool {
    (cost.raw() as i128) * 100 > (sell.raw() as i128) * 105
}

fn has_explicit_binding(group: &crate::domain::Group) -> bool {
    group.downstream_group_id.is_some()
        || group
            .downstream_group_name
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
}

fn binding_label(group: &crate::domain::Group) -> String {
    if let Some(id) = group.downstream_group_id {
        format!("ID={id}")
    } else if let Some(name) = group
        .downstream_group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        name.to_string()
    } else {
        "未指定".into()
    }
}

fn upstream_cost_source_hint(target: &TargetView) -> &'static str {
    if target.manual_call_price.is_some() || target.manual_token_prices.is_any_set() {
        "manual"
    } else if target.upstream_call_price.is_some()
        || target.upstream_price.has_token_prices()
        || target.upstream_price.has_any_call_price()
        || target.upstream_price.has_any_video_price()
    {
        "upstream"
    } else {
        "multiplier"
    }
}

fn format_upstream_cost_hint(
    target: &TargetView,
    eff_mult: Multiplier,
    cny_per_usd: Multiplier,
) -> String {
    if let (Some((in_b, in_c, _)), Some((out_b, out_c, _))) = (
        target.effective_token_input(),
        target.effective_token_output(),
    ) {
        let ci = convert_cost_to_usd(in_b.mul_ceil(eff_mult), in_c, cny_per_usd);
        let co = convert_cost_to_usd(out_b.mul_ceil(eff_mult), out_c, cny_per_usd);
        if ci.is_some() || co.is_some() {
            return fmt_pair_usd(ci, co);
        }
    }
    if let Some((call_b, _)) = target.base_call_price() {
        return format!("{}/次", fmt_usd_short(call_b.mul_ceil(eff_mult)));
    }
    if let Some(vps) = target.upstream_price.video_per_sec {
        return format!("{}/秒", fmt_usd_short(vps.mul_ceil(eff_mult)));
    }
    format!("{eff_mult}x")
}

fn fmt_usd_short(v: Multiplier) -> String {
    let f = v.to_f64();
    if f >= 1.0 {
        format!("${f:.2}")
    } else if f >= 0.01 {
        format!("${f:.3}")
    } else {
        format!("${f:.4}")
    }
}

fn fmt_pair_usd(inp: Option<Multiplier>, outp: Option<Multiplier>) -> String {
    match (inp, outp) {
        (Some(i), Some(o)) => format!("{} / {}", fmt_usd_short(i), fmt_usd_short(o)),
        (Some(i), None) => format!("入 {}", fmt_usd_short(i)),
        (None, Some(o)) => format!("出 {}", fmt_usd_short(o)),
        (None, None) => "—".into(),
    }
}

fn fmt_loss_badge(sell: Multiplier, cost: Multiplier) -> String {
    if sell > Multiplier::ZERO {
        let ratio = cost.to_f64() / sell.to_f64();
        if ratio >= 1.95 {
            return format!("亏 {ratio:.1}x");
        }
        let loss_pct = (ratio - 1.0) * 100.0;
        return format!("亏 {loss_pct:.0}%");
    }
    "亏本倒挂".into()
}

fn margin_pct_of(sell: Multiplier, cost: Multiplier) -> Option<f64> {
    if sell <= Multiplier::ZERO {
        return None;
    }
    let s = sell.to_f64();
    let c = cost.to_f64();
    let raw = (((s - c) / s) * 1000.0).round() / 10.0;
    Some(if raw == 0.0 { 0.0 } else { raw })
}

fn severity_rank(kind: &str) -> u8 {
    match kind {
        "loss" => 0,
        "cache_loss" => 1,
        "unpriced" => 2,
        "guardrail" => 3,
        "thin_margin" => 4,
        "blind_spot" => 5,
        _ => 6,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use time::OffsetDateTime;

    use super::*;
    use crate::config::{GroupView, LogicalModelView};
    use crate::domain::{
        DispatchTarget, Group, Limits, LogicalModel, MultiplierMode, Protocol, SchedulingWeights,
    };
    use crate::multiplier::probe::{ManualTokenPrices, ModelPriceQuote};
    use crate::storage::store::MultiplierSnapshotRow;

    fn m(s: &str) -> Multiplier {
        Multiplier::parse(s).unwrap()
    }

    fn make_group(id: &str, name: &str, limit: &str, enforce: bool) -> Group {
        Group {
            id: id.into(),
            name: name.into(),
            key_prefix: "ak_test".into(),
            key_digest_hex: "0".repeat(64),
            multiplier_limit: m(limit),
            weights: SchedulingWeights::default(),
            queue_capacity: 10,
            max_wait_secs: 0,
            allow_degrade: false,
            allow_managed_background: false,
            downstream_group_id: None,
            downstream_group_name: None,
            enforce_downstream_price: enforce,
            call_price_limit: None,
            per_call_lowest_price_first: false,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn make_account(
        id: &str,
        group_id: Option<&str>,
        name: &str,
        enabled: bool,
        mult: &str,
        auto_sync: bool,
    ) -> Account {
        Account {
            id: id.into(),
            group_id: group_id.map(str::to_string),
            name: name.into(),
            base_url: "https://upstream.example.com".into(),
            management_url: None,
            preferred_protocol: Protocol::OpenAiChat,
            adaptive_protocol: false,
            media_capabilities: None,
            default_priority: 10,
            calibration: Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: m(mult),
            hide_original: false,
            auto_sync,
            is_backup: false,
            limits: Limits::default(),
            enabled,
            new_api_group: None,
            new_api_user_id: None,
            allow_private_network: false,
            model_synced_at: None,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn make_target(
        id: &str,
        model_id: &str,
        account: Arc<Account>,
        upstream_model: &str,
        enabled: bool,
        upstream_call_price: Option<Multiplier>,
        manual_call_price: Option<Multiplier>,
        manual_token_prices: ManualTokenPrices,
        upstream_price: ModelPriceQuote,
    ) -> Arc<TargetView> {
        Arc::new(TargetView {
            target: DispatchTarget {
                id: id.into(),
                logical_model_id: model_id.into(),
                account_id: account.id.clone(),
                upstream_model: upstream_model.into(),
                limits: Limits::default(),
                enabled,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            priority: account.default_priority,
            account,
            upstream_call_price,
            manual_call_price,
            manual_token_prices,
            media_capabilities: None,
            upstream_price,
        })
    }

    fn make_model_view(
        id: &str,
        group_id: &str,
        name: &str,
        enabled: bool,
        targets: Vec<Arc<TargetView>>,
    ) -> Arc<LogicalModelView> {
        Arc::new(LogicalModelView {
            model: LogicalModel {
                id: id.into(),
                group_id: group_id.into(),
                name: name.into(),
                enabled,
                call_price_limit: None,
                created_at: OffsetDateTime::UNIX_EPOCH,
            },
            targets,
            exposed: true,
            aliases: Vec::new(),
        })
    }

    fn token_quote(inp: &str, out: &str, cr: Option<&str>, cw: Option<&str>) -> ModelPriceQuote {
        ModelPriceQuote {
            billing_mode: PriceBillingMode::Token,
            currency: Some("USD".into()),
            input_per_mtok: Some(m(inp)),
            output_per_mtok: Some(m(out)),
            cache_read_per_mtok: cr.map(m),
            cache_write_per_mtok: cw.map(m),
            ..ModelPriceQuote::default()
        }
    }

    fn down_cfg(enabled: bool) -> downstream::Config {
        downstream::Config {
            enabled,
            base_url: "https://down.example.com".into(),
            cny_per_usd: m("7.2"),
            ..downstream::Config::default()
        }
    }

    fn down_group(
        id: i64,
        name: &str,
        rate: &str,
        models: Vec<(&str, ModelPriceQuote)>,
    ) -> DownstreamGroup {
        let mut map = HashMap::new();
        for (mname, quote) in models {
            map.insert(
                mname.to_ascii_lowercase(),
                DownstreamModel {
                    name: mname.into(),
                    quote,
                },
            );
        }
        DownstreamGroup {
            id,
            name: name.into(),
            platform: "openai".into(),
            rate_multiplier: m(rate),
            peak: None,
            image_rate_independent: false,
            image_rate_multiplier: None,
            video_rate_independent: false,
            video_rate_multiplier: None,
            tool_rate_independent: false,
            tool_rate_multiplier: None,
            models: map,
        }
    }

    #[test]
    fn excludes_disabled_accounts_empty_groups_unassigned_and_disabled_models() {
        let now = 1_700_000_000;
        let g_active = make_group("g1", "GPT-Main", "1.0", true);
        let g_only_disabled = make_group("g2", "Disabled-Group", "1.0", false);

        let a_enabled = Arc::new(make_account(
            "a1",
            Some("g1"),
            "启用健康号",
            true,
            "0.5",
            false,
        ));
        let a_disabled = Arc::new(make_account(
            "a2",
            Some("g1"),
            "停用亏本号",
            false,
            "9.0",
            false,
        ));
        let a_in_empty = Arc::new(make_account(
            "a3",
            Some("g2"),
            "停用组号",
            false,
            "9.0",
            false,
        ));
        let a_unassigned = Arc::new(make_account("a4", None, "未分配启用号", true, "9.0", false));

        let t_ok = make_target(
            "t1",
            "m1",
            a_enabled.clone(),
            "gpt-5",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("2", "10", None, None),
        );
        let t_disabled_target = make_target(
            "t2",
            "m1",
            a_enabled.clone(),
            "gpt-5-old",
            false,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("100", "200", None, None),
        );
        let t_from_disabled_acc = make_target(
            "t3",
            "m1",
            a_disabled.clone(),
            "gpt-5",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("100", "200", None, None),
        );
        let t_disabled_model = make_target(
            "t4",
            "m2",
            a_enabled.clone(),
            "gpt-disabled",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("100", "200", None, None),
        );

        let mut models_g1 = HashMap::new();
        models_g1.insert(
            "gpt-5".into(),
            make_model_view(
                "m1",
                "g1",
                "gpt-5",
                true,
                vec![t_ok, t_disabled_target, t_from_disabled_acc],
            ),
        );
        models_g1.insert(
            "gpt-disabled".into(),
            make_model_view("m2", "g1", "gpt-disabled", false, vec![t_disabled_model]),
        );

        let config = RuntimeConfig {
            version: 1,
            groups: vec![
                Arc::new(GroupView {
                    group: g_active,
                    models: models_g1,
                }),
                Arc::new(GroupView {
                    group: g_only_disabled,
                    models: HashMap::new(),
                }),
            ],
        };
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                1,
                "GPT-Main",
                "1.0",
                vec![("gpt-5", token_quote("2", "10", None, None))],
            )],
            now,
        );
        let mult_reg = multiplier::Registry::new();
        let report = evaluate(
            &config,
            &[
                (*a_enabled).clone(),
                (*a_disabled).clone(),
                (*a_in_empty).clone(),
                (*a_unassigned).clone(),
            ],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert_eq!(report.health_status, "healthy");
        assert_eq!(report.counts.groups_checked, 1);
        assert_eq!(report.counts.accounts_checked, 1);
        assert_eq!(report.counts.active_models_checked, 1);
        assert!(
            report.items.is_empty(),
            "unexpected items: {:?}",
            report.items
        );
    }

    #[test]
    fn detects_token_loss_thin_margin_cache_loss_and_auto_sync_action() {
        let now = 1_700_000_000;
        let g = make_group("g1", "Claude", "1.0", true);
        let a_manual = Arc::new(make_account("a1", Some("g1"), "手动号", true, "1.0", false));
        let a_auto = Arc::new(make_account("a2", Some("g1"), "托管号", true, "1.0", true));

        let t_loss = make_target(
            "t1",
            "m1",
            a_manual.clone(),
            "claude-loss",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("5", "20", Some("0.1"), None),
        );
        let t_auto_loss = make_target(
            "t2",
            "m1",
            a_auto.clone(),
            "claude-loss",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("5", "20", None, None),
        );
        let t_thin = make_target(
            "t3",
            "m2",
            a_manual.clone(),
            "claude-thin",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("1.9", "10", Some("0.105"), None),
        );
        let t_cache = make_target(
            "t4",
            "m3",
            a_manual.clone(),
            "claude-cache",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("1", "5", Some("0.12"), None),
        );

        let mut models = HashMap::new();
        models.insert(
            "claude-loss".into(),
            make_model_view("m1", "g1", "claude-loss", true, vec![t_loss, t_auto_loss]),
        );
        models.insert(
            "claude-thin".into(),
            make_model_view("m2", "g1", "claude-thin", true, vec![t_thin]),
        );
        models.insert(
            "claude-cache".into(),
            make_model_view("m3", "g1", "claude-cache", true, vec![t_cache]),
        );

        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView { group: g, models })],
        };
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                1,
                "Claude",
                "1.0",
                vec![
                    ("claude-loss", token_quote("2", "10", Some("0.2"), None)),
                    ("claude-thin", token_quote("2", "12", Some("0.10"), None)),
                    ("claude-cache", token_quote("2", "12", Some("0.10"), None)),
                ],
            )],
            now,
        );
        let mult_reg = multiplier::Registry::new();
        let report = evaluate(
            &config,
            &[(*a_manual).clone(), (*a_auto).clone()],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert_eq!(report.health_status, "critical");
        assert_eq!(report.counts.active_models_checked, 3);
        assert_eq!(report.counts.active_targets_checked, 4);
        assert_eq!(report.counts.loss_count, 2);
        assert_eq!(report.counts.thin_margin_count, 1);
        assert_eq!(report.counts.cache_loss_count, 1);

        let manual_loss = report.items.iter().find(|i| i.target_id == "t1").unwrap();
        assert_eq!(manual_loss.action_kind, "stop_loss_model");
        assert_eq!(manual_loss.badge, "亏 2.5x");

        let auto_loss = report.items.iter().find(|i| i.target_id == "t2").unwrap();
        assert_eq!(auto_loss.action_kind, "open_account");

        // 0.105 vs 0.10 恰好 5% 容差边界，不应误报缓存倒挂
        assert!(
            !report
                .items
                .iter()
                .any(|i| i.target_id == "t3" && i.kind == "cache_loss")
        );
        let cache = report
            .items
            .iter()
            .find(|i| i.target_id == "t4" && i.kind == "cache_loss")
            .unwrap();
        assert_eq!(cache.badge, "缓读倒挂");
        assert_eq!(cache.severity, "danger");
        assert_eq!(cache.action_kind, "stop_loss_model");
        assert!(cache.price_lines.iter().any(|l| l.label == "入"));
        assert!(cache.price_lines.iter().any(|l| l.label == "出"));
        assert!(
            cache
                .price_lines
                .iter()
                .any(|l| l.label == "缓读" && l.is_loss)
        );
    }

    #[test]
    fn thin_margin_strictly_non_negative_and_excludes_cache_loss_and_includes_cw_price_lines() {
        let now = 1_700_000_000;
        let g = make_group("g1", "Claude", "1.0", true);
        let a = Arc::new(make_account("a1", Some("g1"), "测试号", true, "1.0", false));

        // 1) 输入输出毛利仅 5%（薄利），同时缓读/缓写严重倒挂 → 只能归入 cache_loss（danger），绝不进 thin_margin
        let t_both = make_target(
            "t_both",
            "m1",
            a.clone(),
            "claude-both",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("1.9", "9.5", Some("0.50"), Some("3.00")),
        );
        // 2) 零毛利边界（cost == sell）→ 合法归入 thin_margin（0.0% >= 0.0）
        let t_zero_margin = make_target(
            "t_zero_mg",
            "m2",
            a.clone(),
            "claude-zero-mg",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("2", "10", Some("0.20"), Some("2.00")),
        );
        // 3) 按次倒挂 → 绝不进 thin_margin，price_lines 含单价且 is_loss = true
        let t_call_loss = make_target(
            "t_call_loss",
            "m3",
            a.clone(),
            "img-loss",
            true,
            Some(m("0.12")),
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.12")),
                ..ModelPriceQuote::default()
            },
        );

        let mut models = HashMap::new();
        models.insert(
            "claude-both".into(),
            make_model_view("m1", "g1", "claude-both", true, vec![t_both]),
        );
        models.insert(
            "claude-zero-mg".into(),
            make_model_view("m2", "g1", "claude-zero-mg", true, vec![t_zero_margin]),
        );
        models.insert(
            "img-loss".into(),
            make_model_view("m3", "g1", "img-loss", true, vec![t_call_loss]),
        );

        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView { group: g, models })],
        };
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                1,
                "Claude",
                "1.0",
                vec![
                    (
                        "claude-both",
                        token_quote("2", "10", Some("0.20"), Some("2.00")),
                    ),
                    (
                        "claude-zero-mg",
                        token_quote("2", "10", Some("0.20"), Some("2.00")),
                    ),
                    (
                        "img-loss",
                        ModelPriceQuote {
                            billing_mode: PriceBillingMode::Image,
                            call_price: Some(m("0.10")),
                            ..ModelPriceQuote::default()
                        },
                    ),
                ],
            )],
            now,
        );
        let mult_reg = multiplier::Registry::new();
        let balance_cache = balance::BalanceCache::default();
        let rev = balance_cache.begin_refresh("a1");
        assert!(balance_cache.put_if_current(
            "a1".into(),
            rev,
            "fp".into(),
            balance::CachedBalance {
                status: "ok".into(),
                amount: Some("3.50".into()),
                used_amount: None,
                quota_limit: None,
                unit: "USD".into(),
                scope: "account".into(),
                source_protocol: "sub2api_auth_me".into(),
                reason: String::new(),
                fetched_at: now,
            },
        ));
        let balances = balance_cache.view();
        let report = evaluate_with_balances(
            &config,
            &[(*a).clone()],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            &balances,
            10.0,
            now,
        );

        assert_eq!(report.counts.low_balance_count, 1);
        assert_eq!(report.account_balances.len(), 1);
        assert!(report.account_balances[0].is_low);
        assert_eq!(report.account_balances[0].revision, rev);
        assert_eq!(report.balance_instance_id, balance_cache.instance_id());

        // 所有 thin_margin 必须严格 >= 0.0 且不包含 cache_loss/loss
        for it in report.items.iter().filter(|i| i.kind == "thin_margin") {
            let mg = it.margin_pct.expect("thin_margin must have margin_pct");
            assert!((0.0..10.0).contains(&mg), "bad thin_margin: {:?}", it);
        }
        assert!(
            !report
                .items
                .iter()
                .any(|i| i.target_id == "t_both" && i.kind == "thin_margin"),
            "cache-inverted model must not be classified as thin_margin"
        );
        let both_cr = report
            .items
            .iter()
            .find(|i| i.target_id == "t_both" && i.badge == "缓读倒挂")
            .unwrap();
        assert_eq!(both_cr.severity, "danger");
        assert!(
            both_cr
                .price_lines
                .iter()
                .any(|l| l.label == "缓读" && l.is_loss)
        );
        assert!(
            both_cr
                .price_lines
                .iter()
                .any(|l| l.label == "缓写" && l.is_loss)
        );

        let call_loss = report
            .items
            .iter()
            .find(|i| i.target_id == "t_call_loss" && i.kind == "loss")
            .unwrap();
        assert_eq!(call_loss.price_lines.len(), 1);
        assert_eq!(call_loss.price_lines[0].label, "单价");
        assert!(call_loss.price_lines[0].is_loss);
    }

    #[test]
    fn pending_balance_for_never_queried_enabled_account() {
        let now = 1_700_000_000;
        let g = make_group("g1", "Main", "1.0", true);
        let a = make_account("a1", Some("g1"), "新账号", true, "0.5", false);
        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView {
                group: g,
                models: HashMap::new(),
            })],
        };
        let cfg = downstream::Config::default();
        let snap = downstream::Snapshot::disabled();
        let mult_reg = multiplier::Registry::new();
        let report = evaluate(&config, &[a], &mult_reg.view(), &cfg, &snap, 10.0, now);

        assert_eq!(report.balance_threshold_usd, 10.0);
        assert_eq!(report.counts.low_balance_count, 0);
        assert_eq!(report.account_balances.len(), 1);
        assert_eq!(report.account_balances[0].status, "pending");
        assert_eq!(report.account_balances[0].revision, 0);
        assert_eq!(report.account_balances[0].fetched_at, None);
        assert_eq!(report.account_balances[0].amount, None);
    }

    #[test]
    fn low_balance_count_deduplicates_accounts_sharing_same_site_key() {
        let now = 1_700_000_000;
        let g1 = make_group("g1", "Main", "1.0", true);
        let g2 = make_group("g2", "Backup", "1.0", true);
        let mut a1 = make_account("a1", Some("g1"), "同站主号", true, "0.5", false);
        a1.base_url = "https://API.SMZ6.COM/v1/".into();
        let mut a2 = make_account("a2", Some("g2"), "同站备号", true, "0.5", false);
        a2.base_url = "https://api.smz6.com".into();

        let config = RuntimeConfig {
            version: 1,
            groups: vec![
                Arc::new(GroupView {
                    group: g1,
                    models: HashMap::new(),
                }),
                Arc::new(GroupView {
                    group: g2,
                    models: HashMap::new(),
                }),
            ],
        };
        let cfg = downstream::Config::default();
        let snap = downstream::Snapshot::disabled();
        let mult_reg = multiplier::Registry::new();
        let balance_cache = balance::BalanceCache::default();
        for (id, amt) in [("a1", "3.00"), ("a2", "5.00")] {
            balance_cache.put(
                id.into(),
                balance::CachedBalance {
                    status: "ok".into(),
                    amount: Some(amt.into()),
                    used_amount: None,
                    quota_limit: None,
                    unit: "USD".into(),
                    scope: "account".into(),
                    source_protocol: "sub2api_auth_me".into(),
                    reason: String::new(),
                    fetched_at: now,
                },
            );
        }
        let balances = balance_cache.view();
        let report = evaluate_with_balances(
            &config,
            &[a1, a2],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            &balances,
            10.0,
            now,
        );
        assert_eq!(report.account_balances.len(), 2);
        assert!(report.account_balances.iter().all(|b| b.is_low));
        assert!(
            report
                .account_balances
                .iter()
                .all(|b| b.site_key == "https://api.smz6.com" && b.site_label == "api.smz6.com")
        );
        assert_eq!(report.counts.low_balance_count, 1);
    }

    #[test]
    fn summarize_and_collect_account_issues_classify_severity_and_skip_duplicate_mult_blind_spots()
    {
        let disabled =
            summarize_account_issues(false, "key_invalid", "multiplier_unknown", 3, 2, 1, true);
        assert_eq!(disabled.severity, "none");
        assert_eq!(disabled.loss_count, 0);
        assert!(disabled.reasons.is_empty());

        let healthy = summarize_account_issues(true, "active", "known", 0, 0, 0, false);
        assert_eq!(healthy.severity, "none");
        assert!(healthy.reasons.is_empty());

        let danger_loss = summarize_account_issues(true, "active", "known", 2, 1, 0, true);
        assert_eq!(danger_loss.severity, "danger");
        assert_eq!(
            danger_loss.reasons,
            vec!["2 项倒挂", "1 项漏定价", "低余额"]
        );

        let danger_health = summarize_account_issues(true, "key_invalid", "known", 0, 0, 0, false);
        assert_eq!(danger_health.severity, "danger");
        assert_eq!(danger_health.reasons, vec!["Key 失效"]);

        let danger_mult =
            summarize_account_issues(true, "active", "multiplier_unknown", 0, 0, 0, false);
        assert_eq!(danger_mult.severity, "danger");
        assert_eq!(danger_mult.reasons, vec!["倍率未知"]);

        let warn_cost =
            summarize_account_issues(true, "active", "multiplier_stale", 0, 0, 2, false);
        assert_eq!(warn_cost.severity, "warn");
        assert_eq!(warn_cost.reasons, vec!["2 项缺成本价", "倍率过期"]);

        let warn_half_open = summarize_account_issues(true, "half_open", "known", 0, 0, 0, false);
        assert_eq!(warn_half_open.severity, "warn");

        // 构造含 blind|mult_stale 与 blind|up_tok 的报告，确保倍率盲区不被重复计入 missing_cost_count。
        let now = 1_700_000_000;
        let g = make_group("g1", "Main", "1.0", true);
        let mut a = make_account("a1", Some("g1"), "过期缺价号", true, "0.5", false);
        a.multiplier_mode = MultiplierMode::Sub2Api;
        let a_arc = Arc::new(a.clone());
        let t_miss = make_target(
            "t1",
            "m1",
            a_arc,
            "gpt-5",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote::default(),
        );
        let mut models = HashMap::new();
        models.insert(
            "gpt-5".into(),
            make_model_view("m1", "g1", "gpt-5", true, vec![t_miss]),
        );
        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView { group: g, models })],
        };
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                1,
                "Main",
                "1.0",
                vec![("gpt-5", token_quote("2", "8", None, None))],
            )],
            now,
        );
        let mult_reg = multiplier::Registry::new();
        mult_reg.seed(
            std::slice::from_ref(&a),
            &[MultiplierSnapshotRow {
                account_id: "a1".into(),
                multiplier: m("0.5"),
                source: MultiplierMode::Sub2Api,
                observed_at: Some(now - 600),
                refreshed_at: now - 600,
                status: "multiplier_stale".into(),
                stale_since: Some(now - 60),
                last_error: Some("timeout".into()),
            }],
            now,
        );
        let report = evaluate(&config, &[a], &mult_reg.view(), &cfg, &snap, 10.0, now);
        let counts = collect_account_issue_counts(&report);
        assert_eq!(counts.get("a1").copied(), Some((0, 0, 1, false)));
    }

    #[test]
    fn missing_downstream_tiered_price_lines_prefer_manual_call_price() {
        let a = Arc::new(make_account("a1", Some("g1"), "手填号", true, "1.0", false));
        let mut tiers = BTreeMap::new();
        tiers.insert("1k".into(), m("0.04"));
        tiers.insert("4k".into(), m("0.20"));
        let target = make_target(
            "t_manual",
            "m1",
            a,
            "img-manual",
            true,
            Some(m("0.04")),
            Some(m("0.08")),
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.04")),
                call_price_tiers: tiers,
                ..ModelPriceQuote::default()
            },
        );
        let lines = build_missing_downstream_price_lines(&target, m("1.0"), m("7.2"));
        let line_1k = lines.iter().find(|l| l.label == "1K").unwrap();
        let line_4k = lines.iter().find(|l| l.label == "4K").unwrap();
        assert_eq!(line_1k.cost, "$0.080/张");
        assert_eq!(line_4k.cost, "$0.080/张");

        // 同时具备 Token 与按次/分档价格时不得丢弃按次/分档明细。
        let mixed_target = make_target(
            "t_mixed",
            "m2",
            Arc::new(make_account("a2", Some("g1"), "混合号", true, "1.0", false)),
            "mixed-model",
            true,
            Some(m("0.05")),
            Some(m("0.09")),
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                input_per_mtok: Some(m("2")),
                output_per_mtok: Some(m("8")),
                call_price: Some(m("0.05")),
                call_price_tiers: BTreeMap::from([("4k".into(), m("0.20"))]),
                ..ModelPriceQuote::default()
            },
        );
        let mixed_lines = build_missing_downstream_price_lines(&mixed_target, m("1.0"), m("7.2"));
        assert!(mixed_lines.iter().any(|l| l.label == "入"));
        assert!(mixed_lines.iter().any(|l| l.label == "出"));
        assert!(
            mixed_lines
                .iter()
                .any(|l| l.label == "单价" && l.cost == "$0.090/张")
        );
        assert!(
            mixed_lines
                .iter()
                .any(|l| l.label == "4K" && l.cost == "$0.090/张")
        );
    }

    #[test]
    fn detects_image_tiers_video_tiers_unpriced_missing_cost_and_guardrails() {
        let now = 1_700_000_000;
        let mut g = make_group("g1", "Media", "1.0", false);
        g.downstream_group_id = Some(99);
        let a = Arc::new(make_account("a1", Some("g1"), "媒体号", true, "1.0", false));

        let g2 = make_group("g2", "Media2", "1.0", true);
        let a2 = Arc::new(make_account(
            "a2",
            Some("g2"),
            "媒体号2",
            true,
            "1.0",
            false,
        ));

        let mut up_img_tiers = BTreeMap::new();
        up_img_tiers.insert("1k".into(), m("0.04"));
        up_img_tiers.insert("4k".into(), m("0.12"));
        let t_img = make_target(
            "t_img",
            "m_img",
            a2.clone(),
            "img-pro",
            true,
            Some(m("0.04")),
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.04")),
                call_price_tiers: up_img_tiers,
                ..ModelPriceQuote::default()
            },
        );

        let mut up_vid_tiers = BTreeMap::new();
        up_vid_tiers.insert("720p".into(), m("0.20"));
        let t_vid = make_target(
            "t_vid",
            "m_vid",
            a2.clone(),
            "vid-pro",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                video_price_tiers: up_vid_tiers,
                ..ModelPriceQuote::default()
            },
        );

        let t_unpriced = make_target(
            "t_unp",
            "m_unp",
            a2.clone(),
            "unknown-model",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote::default(),
        );
        let t_missing_cost = make_target(
            "t_miss",
            "m_miss",
            a2.clone(),
            "tok-no-cost",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote::default(),
        );

        let mut models_g2 = HashMap::new();
        models_g2.insert(
            "img-pro".into(),
            make_model_view("m_img", "g2", "img-pro", true, vec![t_img]),
        );
        models_g2.insert(
            "vid-pro".into(),
            make_model_view("m_vid", "g2", "vid-pro", true, vec![t_vid]),
        );
        models_g2.insert(
            "unknown-model".into(),
            make_model_view("m_unp", "g2", "unknown-model", true, vec![t_unpriced]),
        );
        models_g2.insert(
            "tok-no-cost".into(),
            make_model_view("m_miss", "g2", "tok-no-cost", true, vec![t_missing_cost]),
        );

        let config = RuntimeConfig {
            version: 1,
            groups: vec![
                Arc::new(GroupView {
                    group: g,
                    models: HashMap::new(),
                }),
                Arc::new(GroupView {
                    group: g2,
                    models: models_g2,
                }),
            ],
        };

        let mut down_img_tiers = BTreeMap::new();
        down_img_tiers.insert("1k".into(), m("0.10"));
        down_img_tiers.insert("4k".into(), m("0.08"));
        let mut down_vid_tiers = BTreeMap::new();
        down_vid_tiers.insert("720p".into(), m("0.15"));

        let cfg = down_cfg(true);
        // 故意设为过期快照
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                2,
                "Media2",
                "1.0",
                vec![
                    (
                        "img-pro",
                        ModelPriceQuote {
                            billing_mode: PriceBillingMode::Image,
                            call_price: Some(m("0.08")),
                            call_price_tiers: down_img_tiers,
                            ..ModelPriceQuote::default()
                        },
                    ),
                    (
                        "vid-pro",
                        ModelPriceQuote {
                            billing_mode: PriceBillingMode::Video,
                            video_price_tiers: down_vid_tiers,
                            ..ModelPriceQuote::default()
                        },
                    ),
                    ("tok-no-cost", token_quote("2", "8", None, None)),
                ],
            )],
            now - 10_000,
        );

        let mult_reg = multiplier::Registry::new();
        let report = evaluate(
            &config,
            &[(*a).clone(), (*a2).clone()],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert!(report.downstream_stale);
        assert!(
            report
                .items
                .iter()
                .any(|i| i.badge == "下游已过期" && i.kind == "guardrail")
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.badge == "未开价格保护" && i.group_id == "g1")
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.badge == "分组绑定失效" && i.group_id == "g1")
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_img" && i.badge.starts_with("4K 亏"))
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_vid" && i.badge.starts_with("720P 亏"))
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_unp" && i.badge == "下游无定价")
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_miss" && i.badge == "缺上游成本价")
        );
    }

    #[test]
    fn detects_account_multiplier_loss_and_stale_or_unknown_blind_spots_without_false_positive() {
        let now = 1_700_000_000;
        let g = make_group("g1", "GPT", "1.0", true);
        // 低基准价高倍率且模型完整定价 → 不应误报整账号倍率亏
        let a_priced = Arc::new(make_account(
            "a_priced",
            Some("g1"),
            "低基高倍",
            true,
            "1.5",
            false,
        ));
        // 无完整定价且高倍率 → 应报整账号倍率亏
        let a_over = Arc::new(make_account(
            "a_over",
            Some("g1"),
            "超价号",
            true,
            "2.0",
            false,
        ));
        // 自动倍率过期与未知
        let mut a_stale = make_account("a_stale", Some("g1"), "过期号", true, "0.5", false);
        a_stale.multiplier_mode = MultiplierMode::Sub2Api;
        let mut a_unknown = make_account("a_unknown", Some("g1"), "未知号", true, "0.5", false);
        a_unknown.multiplier_mode = MultiplierMode::Sub2Api;

        let t_priced = make_target(
            "t_p",
            "m1",
            a_priced.clone(),
            "gpt-5",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("1", "4", None, None),
        );
        let mut models = HashMap::new();
        models.insert(
            "gpt-5".into(),
            make_model_view("m1", "g1", "gpt-5", true, vec![t_priced]),
        );

        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView { group: g, models })],
        };
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                1,
                "GPT",
                "1.0",
                vec![("gpt-5", token_quote("2", "8", None, None))],
            )],
            now,
        );
        let mult_reg = multiplier::Registry::new();
        let all_accounts = vec![
            (*a_priced).clone(),
            (*a_over).clone(),
            a_stale.clone(),
            a_unknown.clone(),
        ];
        mult_reg.seed(
            &all_accounts,
            &[
                MultiplierSnapshotRow {
                    account_id: "a_stale".into(),
                    multiplier: m("0.5"),
                    source: MultiplierMode::Sub2Api,
                    observed_at: Some(now - 600),
                    refreshed_at: now - 600,
                    status: "multiplier_stale".into(),
                    stale_since: Some(now - 60),
                    last_error: Some("timeout".into()),
                },
                MultiplierSnapshotRow {
                    account_id: "a_unknown".into(),
                    multiplier: m("0.5"),
                    source: MultiplierMode::Sub2Api,
                    observed_at: Some(now - 10_000),
                    refreshed_at: now - 10_000,
                    status: "multiplier_unknown".into(),
                    stale_since: Some(now - 10_000),
                    last_error: Some("timeout".into()),
                },
            ],
            now,
        );

        let report = evaluate(
            &config,
            &all_accounts,
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert!(
            !report
                .items
                .iter()
                .any(|i| i.account_id == "a_priced" && i.kind == "loss"),
            "fully priced low-base account should not trigger whole-account multiplier loss"
        );
        let over = report
            .items
            .iter()
            .find(|i| i.account_id == "a_over" && i.kind == "loss")
            .unwrap();
        assert_eq!(over.action_kind, "disable_account");
        assert_eq!(over.badge, "倍率亏 2.0x");
        assert!(
            report
                .items
                .iter()
                .any(|i| i.account_id == "a_stale" && i.badge == "倍率过期")
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.account_id == "a_unknown" && i.badge == "倍率未知")
        );
    }

    #[test]
    fn profit_health_requires_current_prices_and_enabled_models() {
        let now = 1_700_000_000;
        let a = make_account("a", Some("g"), "only", true, "0.5", false);
        let group = make_group("g", "example", "1.0", true);
        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView {
                group,
                models: HashMap::new(),
            })],
        };
        let mult_reg = multiplier::Registry::new();
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(
            &cfg,
            vec![down_group(
                1,
                "example",
                "1.0",
                vec![("m", token_quote("2", "8", None, None))],
            )],
            now,
        );
        for settings in [cfg, down_cfg(false), downstream::Config::default()] {
            let report = evaluate(
                &config,
                std::slice::from_ref(&a),
                &mult_reg.view(),
                &settings,
                &snap,
                10.0,
                now,
            );
            assert_eq!(report.counts.active_models_checked, 0);
            assert_eq!(report.health_status, "warning");
            assert_eq!(report.counts.loss_count, 0);
        }
    }

    #[test]
    fn checks_group_limit_when_downstream_disabled() {
        let now = 1_700_000_000;
        let g = make_group("g1", "Main", "0.8", true);
        let a_over = make_account("a1", Some("g1"), "超限号", true, "1.2", false);
        let a_ok = make_account("a2", Some("g1"), "正常号", true, "0.5", false);
        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView {
                group: g,
                models: HashMap::new(),
            })],
        };
        let cfg = downstream::Config::default();
        let snap = downstream::Snapshot::disabled();
        let mult_reg = multiplier::Registry::new();
        let report = evaluate(
            &config,
            &[a_over, a_ok],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert!(!report.downstream_configured);
        assert!(!report.downstream_enabled);
        assert_eq!(report.counts.loss_count, 1);
        assert_eq!(
            report.health_status, "critical",
            "缺少下游价格不掩盖本地倍率超限"
        );
        let item = &report.items[0];
        assert_eq!(item.account_id, "a1");
        assert_eq!(item.badge, "超倍率上限");
        assert_eq!(item.action_kind, "disable_account");
    }

    #[test]
    fn reports_tier_mismatch_zero_sell_loss_and_skips_independent_media_fallback() {
        let now = 1_700_000_000;
        let g = make_group("g1", "Mixed", "1.0", true);
        let a_img = Arc::new(make_account(
            "a_img",
            Some("g1"),
            "独立生图号",
            true,
            "2.0",
            false,
        ));
        let a_vid = Arc::new(make_account(
            "a_vid",
            Some("g1"),
            "视频号",
            true,
            "1.0",
            false,
        ));
        let a_tok = Arc::new(make_account(
            "a_tok",
            Some("g1"),
            "免费输入号",
            true,
            "1.0",
            false,
        ));

        // 1) 生图分档完全不重合，且开启 image_rate_independent → 报档位未对齐，不误报整账号倍率亏
        let mut up_img_tiers = BTreeMap::new();
        up_img_tiers.insert("hd".into(), m("0.05"));
        let t_img = make_target(
            "t_img_mis",
            "m_img",
            a_img.clone(),
            "img-mis",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price_tiers: up_img_tiers,
                ..ModelPriceQuote::default()
            },
        );

        // 2) 视频分档完全不重合 → 报档位未对齐
        let mut up_vid_tiers = BTreeMap::new();
        up_vid_tiers.insert("480p".into(), m("0.10"));
        let t_vid = make_target(
            "t_vid_mis",
            "m_vid",
            a_vid.clone(),
            "vid-mis",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                video_price_tiers: up_vid_tiers,
                ..ModelPriceQuote::default()
            },
        );

        // 3) Token 输入价 $0 而上游 > $0，输出有正毛利 → 应报 loss 且 margin_pct 为 None
        let t_zero = make_target(
            "t_zero",
            "m_tok",
            a_tok.clone(),
            "tok-zero-in",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("0.5", "8", None, None),
        );

        let mut models = HashMap::new();
        models.insert(
            "img-mis".into(),
            make_model_view("m_img", "g1", "img-mis", true, vec![t_img]),
        );
        models.insert(
            "vid-mis".into(),
            make_model_view("m_vid", "g1", "vid-mis", true, vec![t_vid]),
        );
        models.insert(
            "tok-zero-in".into(),
            make_model_view("m_tok", "g1", "tok-zero-in", true, vec![t_zero]),
        );
        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView { group: g, models })],
        };

        let mut down_img_tiers = BTreeMap::new();
        down_img_tiers.insert("4k".into(), m("0.12"));
        let mut down_vid_tiers = BTreeMap::new();
        down_vid_tiers.insert("1080p".into(), m("0.20"));
        let mut dg = down_group(
            1,
            "Mixed",
            "1.0",
            vec![
                (
                    "img-mis",
                    ModelPriceQuote {
                        billing_mode: PriceBillingMode::Image,
                        call_price_tiers: down_img_tiers,
                        ..ModelPriceQuote::default()
                    },
                ),
                (
                    "vid-mis",
                    ModelPriceQuote {
                        billing_mode: PriceBillingMode::Video,
                        video_price_tiers: down_vid_tiers,
                        ..ModelPriceQuote::default()
                    },
                ),
                ("tok-zero-in", token_quote("0", "10", None, None)),
            ],
        );
        dg.image_rate_independent = true;
        dg.image_rate_multiplier = Some(m("1.0"));

        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(&cfg, vec![dg], now);
        let mult_reg = multiplier::Registry::new();
        let report = evaluate(
            &config,
            &[(*a_img).clone(), (*a_vid).clone(), (*a_tok).clone()],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_img_mis" && i.badge == "档位未对齐")
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_vid_mis" && i.badge == "档位未对齐")
        );
        assert!(
            !report
                .items
                .iter()
                .any(|i| i.account_id == "a_img" && i.kind == "loss"),
            "independent image rate account should not trigger base-multiplier fallback loss"
        );
        let zero_loss = report
            .items
            .iter()
            .find(|i| i.target_id == "t_zero" && i.kind == "loss")
            .unwrap();
        assert_eq!(zero_loss.badge, "亏本倒挂");
        assert_eq!(zero_loss.margin_pct, None);
    }

    #[test]
    fn detects_zero_sell_cache_loss_and_tiered_default_and_partial_coverage() {
        let now = 1_797_724_800;
        let g = make_group("g1", "GPT-Standard", "1.0", true);
        let a = Arc::new(make_account("a1", Some("g1"), "acc-1", true, "1.0", false));

        let t_tok = make_target(
            "t_tok",
            "lm_tok",
            a.clone(),
            "tok-zero-cache",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            token_quote("1", "2", Some("0.10"), Some("0.20")),
        );
        let mut up_call_tiers = BTreeMap::new();
        up_call_tiers.insert("1k".into(), m("0.04"));
        let t_call = make_target(
            "t_call",
            "lm_call",
            a.clone(),
            "img-default-loss",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price: Some(m("0.04")),
                call_price_tiers: up_call_tiers.clone(),
                ..ModelPriceQuote::default()
            },
        );
        let t_call_partial = make_target(
            "t_call_partial",
            "lm_call_partial",
            a.clone(),
            "img-partial-tier",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Image,
                call_price_tiers: up_call_tiers,
                ..ModelPriceQuote::default()
            },
        );
        let mut up_vid_tiers = BTreeMap::new();
        up_vid_tiers.insert("720p".into(), m("0.5"));
        let t_vid = make_target(
            "t_vid",
            "lm_vid",
            a.clone(),
            "vid-partial-tier",
            true,
            None,
            None,
            ManualTokenPrices::default(),
            ModelPriceQuote {
                billing_mode: PriceBillingMode::Video,
                video_price_tiers: up_vid_tiers,
                ..ModelPriceQuote::default()
            },
        );

        let mut models = HashMap::new();
        models.insert(
            "tok-zero-cache".into(),
            make_model_view("lm_tok", "g1", "tok-zero-cache", true, vec![t_tok]),
        );
        models.insert(
            "img-default-loss".into(),
            make_model_view("lm_call", "g1", "img-default-loss", true, vec![t_call]),
        );
        models.insert(
            "img-partial-tier".into(),
            make_model_view(
                "lm_call_partial",
                "g1",
                "img-partial-tier",
                true,
                vec![t_call_partial],
            ),
        );
        models.insert(
            "vid-partial-tier".into(),
            make_model_view("lm_vid", "g1", "vid-partial-tier", true, vec![t_vid]),
        );
        let config = RuntimeConfig {
            version: 1,
            groups: vec![Arc::new(GroupView { group: g, models })],
        };

        let mut down_call_tiers = BTreeMap::new();
        down_call_tiers.insert("1k".into(), m("0.10"));
        down_call_tiers.insert("4k".into(), m("0.20"));
        let mut down_vid_tiers = BTreeMap::new();
        down_vid_tiers.insert("720p".into(), m("1.0"));
        down_vid_tiers.insert("1080p".into(), m("2.0"));

        let dg = down_group(
            1,
            "GPT-Standard",
            "1.0",
            vec![
                (
                    "tok-zero-cache",
                    token_quote("5", "10", Some("0"), Some("0")),
                ),
                (
                    "img-default-loss",
                    ModelPriceQuote {
                        billing_mode: PriceBillingMode::Image,
                        call_price: Some(m("0.01")),
                        call_price_tiers: down_call_tiers.clone(),
                        ..ModelPriceQuote::default()
                    },
                ),
                (
                    "img-partial-tier",
                    ModelPriceQuote {
                        billing_mode: PriceBillingMode::Image,
                        call_price_tiers: down_call_tiers,
                        ..ModelPriceQuote::default()
                    },
                ),
                (
                    "vid-partial-tier",
                    ModelPriceQuote {
                        billing_mode: PriceBillingMode::Video,
                        video_price_tiers: down_vid_tiers,
                        ..ModelPriceQuote::default()
                    },
                ),
            ],
        );
        let cfg = down_cfg(true);
        let snap = downstream::Snapshot::from_groups_for_test(&cfg, vec![dg], now);
        let mult_reg = multiplier::Registry::new();
        let report = evaluate(
            &config,
            &[(*a).clone()],
            &mult_reg.view(),
            &cfg,
            &snap,
            10.0,
            now,
        );

        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_tok" && i.badge == "缓读倒挂"),
            "零缓存读售价对正成本应报缓读倒挂"
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_tok" && i.badge == "缓写倒挂"),
            "零缓存写售价对正成本应报缓写倒挂"
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_call" && i.kind == "loss"),
            "存在盈利分档时仍应检出默认按次售价倒挂"
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_call_partial" && i.badge == "档位未对齐"),
            "按次模型下游 4k 无上游对应档位与默认价匹配时应提示档位未对齐"
        );
        assert!(
            report
                .items
                .iter()
                .any(|i| i.target_id == "t_vid" && i.badge == "档位未对齐"),
            "视频模型部分分档缺失时仍应提示档位未对齐"
        );
    }
}
