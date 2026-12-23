/**
 * 盈利总览（借鉴 PriceSync 盈利体检首页，严格仅统计已启用且已分配分组的账号）。
 *
 * 阅读体验设计：
 * - 顶部结论横幅（状态圆点 + 一句结论 + 统计范围与快照新鲜度）
 * - 4 格可点击 KPI（带语义色点与说明，点击切换分类，零额外请求）
 * - `table.data` 规范面板（左侧严重度色条、Token 入/出双行对齐、原因与建议直接内联展示）
 * - 支持「平铺排序」（严重度优先）与「按分组」（逐组核查）双视图切换
 */
import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, api } from "../lib/api";
import { formatRelative } from "../lib/format";
import type { Data, DataPatch } from "../lib/store";
import type {
  ProfitAuditFinding,
  ProfitAuditReport,
} from "../lib/types";
import type { Route } from "../routes";
import {
  Badge,
  Button,
  ConfirmDialog,
  EmptyState,
  Segmented,
  Skeleton,
  useToast,
} from "../components/ui";
import { IconRefresh, IconSearch, IconShield } from "../components/Icons";

type ProfitFilter =
  | "loss"
  | "unpriced"
  | "cache_loss"
  | "guardrail"
  | "thin_margin"
  | "thin_guard"
  | "blind_spot"
  | "all";

type ViewMode = "flat" | "grouped";

const THIN_THRESHOLDS = [5, 10, 15, 20] as const;

const VIEW_MODE_OPTIONS: { value: ViewMode; label: string }[] = [
  { value: "flat", label: "平铺排序" },
  { value: "grouped", label: "按分组" },
];

function matchesFilter(item: ProfitAuditFinding, filter: ProfitFilter): boolean {
  if (filter === "all") return true;
  if (filter === "thin_guard") {
    return (
      item.kind === "thin_margin" ||
      item.kind === "cache_loss" ||
      item.kind === "guardrail"
    );
  }
  return item.kind === filter;
}

function pickInitialFilter(report: ProfitAuditReport): ProfitFilter {
  const c = report.counts;
  if (c.loss_count > 0) return "loss";
  if (c.unpriced_count > 0) return "unpriced";
  if (c.thin_margin_count + c.cache_loss_count + c.guardrail_count > 0) {
    return "thin_guard";
  }
  if (c.blind_spot_count > 0) return "blind_spot";
  return "all";
}

function sourceTag(source: ProfitAuditFinding["cost_source"]): string | null {
  if (source === "manual") return "手动价";
  if (source === "upstream") return "上游探测";
  return null;
}

function renderSeverityBadge(item: ProfitAuditFinding) {
  if (item.severity === "orange") {
    return <span className="badge badge-orange">{item.badge}</span>;
  }
  const tone =
    item.severity === "danger"
      ? "danger"
      : item.severity === "warn"
        ? "warn"
        : "neutral";
  return <Badge tone={tone}>{item.badge}</Badge>;
}

/** 识别形如 `$2.00 / $10.00` 的 Token 报价，拆成带「入 / 出」标签的对齐双行。 */
function renderPriceCell(value: string) {
  const parts = value.split(" / ");
  if (parts.length === 2 && parts[0]?.startsWith("$") && parts[1]?.startsWith("$")) {
    return (
      <div className="profit-price-pair">
        <div className="profit-price-line">
          <span className="profit-price-tag">入</span>
          <span className="mono">{parts[0]}</span>
        </div>
        <div className="profit-price-line">
          <span className="profit-price-tag">出</span>
          <span className="mono">{parts[1]}</span>
        </div>
      </div>
    );
  }
  return <span className="mono">{value}</span>;
}

function formatMarginPct(mg: number): string {
  const sign = mg > 0 ? "+" : "";
  return `${sign}${mg.toFixed(1)}%`;
}

export function ProfitOverview({
  navigate,
  patch,
  refreshSoon,
  refreshTick = 0,
}: {
  data: Data;
  navigate: (route: Route, params?: Record<string, string>) => void;
  patch: DataPatch;
  refreshSoon: () => void;
  refreshTick?: number;
}) {
  const toast = useToast();
  const [report, setReport] = useState<ProfitAuditReport | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [downstreamRefreshing, setDownstreamRefreshing] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [thinThreshold, setThinThreshold] = useState<number>(10);
  const [filter, setFilter] = useState<ProfitFilter>("loss");
  const [viewMode, setViewMode] = useState<ViewMode>("flat");
  const [groupFilter, setGroupFilter] = useState("__all__");
  const [accountFilter, setAccountFilter] = useState("__all__");
  const [query, setQuery] = useState("");
  const [confirmItem, setConfirmItem] = useState<ProfitAuditFinding | null>(null);
  const [acting, setActing] = useState(false);

  const searchRef = useRef<HTMLInputElement>(null);
  const thinThresholdRef = useRef(thinThreshold);
  thinThresholdRef.current = thinThreshold;
  const hasReportRef = useRef(false);
  hasReportRef.current = report !== null;
  const userPickedFilterRef = useRef(false);
  const requestSeqRef = useRef(0);
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const load = useCallback(async (threshold: number) => {
    const seq = ++requestSeqRef.current;
    if (hasReportRef.current) setRefreshing(true);
    else setLoading(true);
    setLoadError(null);
    try {
      const next = await api.profitAudit(threshold);
      if (!mountedRef.current || seq !== requestSeqRef.current) return;
      setReport(next);
      if (!userPickedFilterRef.current) {
        setFilter(pickInitialFilter(next));
      }
    } catch (cause) {
      if (!mountedRef.current || seq !== requestSeqRef.current) return;
      setLoadError(cause instanceof Error ? cause.message : "加载盈利体检失败");
    } finally {
      if (mountedRef.current && seq === requestSeqRef.current) {
        setLoading(false);
        setRefreshing(false);
      }
    }
  }, []);

  useEffect(() => {
    void load(thinThreshold);
  }, [load, thinThreshold, refreshTick]);

  // 快捷键 `/` 快速聚焦搜索框。
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (
        event.key !== "/" ||
        event.metaKey ||
        event.ctrlKey ||
        event.altKey
      ) {
        return;
      }
      const target = event.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === "INPUT" ||
          target.tagName === "TEXTAREA" ||
          target.tagName === "SELECT" ||
          target.isContentEditable)
      ) {
        return;
      }
      event.preventDefault();
      searchRef.current?.focus();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const chooseFilter = (next: ProfitFilter) => {
    userPickedFilterRef.current = true;
    setFilter(next);
  };

  const resetSecondaryFilters = () => {
    setGroupFilter("__all__");
    setAccountFilter("__all__");
    setQuery("");
  };

  const handleRefreshDownstream = async () => {
    if (downstreamRefreshing) return;
    setDownstreamRefreshing(true);
    try {
      await api.refreshDownstreamPricing();
      toast.success("下游定价快照已刷新");
      await load(thinThresholdRef.current);
      refreshSoon();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "刷新下游定价失败");
    } finally {
      setDownstreamRefreshing(false);
    }
  };

  const handleConfirmAction = async () => {
    if (!confirmItem || acting) return;
    setActing(true);
    try {
      if (confirmItem.action_kind === "stop_loss_model") {
        await api.applyAccountModels(
          confirmItem.account_id,
          [{ upstream_model: confirmItem.upstream_model, selected: false }],
          true,
        );
        toast.success(
          `已停用「${confirmItem.account_name}」下的 ${confirmItem.model_name}`,
        );
      } else if (confirmItem.action_kind === "disable_account") {
        const updated = await api.updateAccount(confirmItem.account_id, {
          enabled: false,
        });
        patch((prev) => ({
          ...prev,
          accounts: prev.accounts.map((acc) =>
            acc.id === updated.id ? updated : acc,
          ),
        }));
        toast.success(`已停用账号「${confirmItem.account_name}」`);
      }
      setConfirmItem(null);
      await load(thinThresholdRef.current);
      refreshSoon();
    } catch (cause) {
      if (cause instanceof ApiError && cause.configConflict) {
        try {
          await api.accountModels(confirmItem.account_id);
        } catch {
          // 忽略辅助刷新失败，统一通过提示与全局刷新引导用户核对
        }
        setConfirmItem(null);
        await load(thinThresholdRef.current);
        refreshSoon();
        toast.error("配置已被其他会话修改，已刷新最新状态，请核对后重试");
        return;
      }
      const msg =
        cause instanceof ApiError
          ? cause.message
          : cause instanceof Error
            ? cause.message
            : "操作失败";
      toast.error(msg);
    } finally {
      setActing(false);
    }
  };

  const handleRowAction = (item: ProfitAuditFinding) => {
    switch (item.action_kind) {
      case "stop_loss_model":
      case "disable_account":
        setConfirmItem(item);
        break;
      case "open_account_models":
        navigate("accounts", { account: item.account_id, manage: "1" });
        break;
      case "open_account":
        navigate("accounts", { account: item.account_id });
        break;
      case "open_groups":
        navigate("groups");
        break;
      case "open_settings":
        navigate("settings");
        break;
      case "none":
      default:
        break;
    }
  };

  // 筛选下拉仅列出本次报告中实际出现异常的分组与启用账号，并附带条目数。
  const groupOptions = useMemo(() => {
    const counts = new Map<string, number>();
    for (const item of report?.items ?? []) {
      if (item.group_name) {
        counts.set(item.group_name, (counts.get(item.group_name) ?? 0) + 1);
      }
    }
    return Array.from(counts.entries()).sort((a, b) =>
      a[0].localeCompare(b[0], "zh-CN"),
    );
  }, [report]);

  const accountOptions = useMemo(() => {
    const map = new Map<string, { name: string; count: number }>();
    for (const item of report?.items ?? []) {
      if (!item.account_id) continue;
      const cur = map.get(item.account_id);
      if (cur) {
        cur.count += 1;
      } else {
        map.set(item.account_id, { name: item.account_name, count: 1 });
      }
    }
    return Array.from(map.entries()).sort((a, b) =>
      a[1].name.localeCompare(b[1].name, "zh-CN"),
    );
  }, [report]);

  // 报告刷新后，如果原先选中的分组/账号已无异常项，自动复位避免停留在假空列表。
  useEffect(() => {
    if (
      groupFilter !== "__all__" &&
      !groupOptions.some(([name]) => name === groupFilter)
    ) {
      setGroupFilter("__all__");
    }
  }, [groupFilter, groupOptions]);

  useEffect(() => {
    if (
      accountFilter !== "__all__" &&
      !accountOptions.some(([id]) => id === accountFilter)
    ) {
      setAccountFilter("__all__");
    }
  }, [accountFilter, accountOptions]);

  const categoryItems = useMemo(() => {
    if (!report) return [];
    return report.items.filter((item) => matchesFilter(item, filter));
  }, [report, filter]);

  const filteredItems = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return categoryItems.filter((item) => {
      if (groupFilter !== "__all__" && item.group_name !== groupFilter) {
        return false;
      }
      if (accountFilter !== "__all__" && item.account_id !== accountFilter) {
        return false;
      }
      if (!needle) return true;
      const haystack = [
        item.group_name,
        item.model_name,
        item.upstream_model,
        item.account_name,
        item.badge,
        item.short_tip,
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(needle);
    });
  }, [categoryItems, groupFilter, accountFilter, query]);

  const groupedSections = useMemo(() => {
    if (viewMode !== "grouped") return [];
    const map = new Map<
      string,
      { groupName: string; items: ProfitAuditFinding[]; lossCount: number }
    >();
    for (const item of filteredItems) {
      const key = item.group_name || "未分组";
      let bucket = map.get(key);
      if (!bucket) {
        bucket = { groupName: key, items: [], lossCount: 0 };
        map.set(key, bucket);
      }
      bucket.items.push(item);
      if (item.kind === "loss") bucket.lossCount += 1;
    }
    return Array.from(map.values()).sort(
      (a, b) =>
        b.lossCount - a.lossCount ||
        b.items.length - a.items.length ||
        a.groupName.localeCompare(b.groupName, "zh-CN"),
    );
  }, [filteredItems, viewMode]);

  const hasSecondaryFilter =
    groupFilter !== "__all__" ||
    accountFilter !== "__all__" ||
    query.trim() !== "";

  const counts = report?.counts;
  const thinGuardTotal =
    (counts?.thin_margin_count ?? 0) +
    (counts?.cache_loss_count ?? 0) +
    (counts?.guardrail_count ?? 0);

  const bannerSummary = useMemo(() => {
    if (!report || !counts) return "正在体检已启用账号…";
    if (counts.loss_count > 0 || counts.unpriced_count > 0) {
      const parts: string[] = [];
      if (counts.loss_count > 0) parts.push(`${counts.loss_count} 项亏本`);
      if (counts.unpriced_count > 0) parts.push(`${counts.unpriced_count} 项漏定价`);
      if (counts.guardrail_count > 0) parts.push(`${counts.guardrail_count} 项护栏`);
      return `需优先处理：${parts.join(" · ")}`;
    }
    if (thinGuardTotal > 0 || counts.blind_spot_count > 0) {
      return `0 项亏本 · 提醒：薄利/缓存/护栏 ${thinGuardTotal} · 盲区 ${counts.blind_spot_count}`;
    }
    return `已启用 ${counts.accounts_checked} 个账号（${counts.groups_checked} 组）盈利健康，0 项亏本`;
  }, [report, counts, thinGuardTotal]);

  const bannerClass =
    report?.health_status === "critical"
      ? "is-critical"
      : report?.health_status === "warning"
        ? "is-warning"
        : "is-healthy";

  const renderActionButton = (item: ProfitAuditFinding) => {
    switch (item.action_kind) {
      case "stop_loss_model":
        return (
          <Button
            size="sm"
            variant="danger"
            onClick={() => handleRowAction(item)}
            title={item.short_tip}
          >
            停模型
          </Button>
        );
      case "disable_account":
        return (
          <Button
            size="sm"
            variant="danger"
            onClick={() => handleRowAction(item)}
            title={item.short_tip}
          >
            停账号
          </Button>
        );
      case "open_account_models":
        return (
          <Button
            size="sm"
            variant="secondary"
            onClick={() => handleRowAction(item)}
            title={item.short_tip}
          >
            管模型
          </Button>
        );
      case "open_account":
        return (
          <Button
            size="sm"
            variant="secondary"
            onClick={() => handleRowAction(item)}
            title={item.short_tip}
          >
            去账号
          </Button>
        );
      case "open_groups":
        return (
          <Button
            size="sm"
            variant="secondary"
            onClick={() => handleRowAction(item)}
            title={item.short_tip}
          >
            去分组
          </Button>
        );
      case "open_settings":
        return (
          <Button
            size="sm"
            variant="secondary"
            onClick={() => handleRowAction(item)}
            title={item.short_tip}
          >
            去设置
          </Button>
        );
      case "none":
      default:
        return null;
    }
  };

  const renderRow = (item: ProfitAuditFinding, showGroupCol: boolean) => {
    const mg = item.margin_pct;
    const mgCls =
      mg === null
        ? "text-faint"
        : mg < 0
          ? "profit-mg-loss"
          : mg < (report?.thin_margin_threshold_pct ?? thinThreshold)
            ? "profit-mg-thin"
            : "profit-mg-ok";
    const src = sourceTag(item.cost_source);
    const subParts: string[] = [];
    if (item.account_name) subParts.push(item.account_name);
    if (item.upstream_model && item.upstream_model !== item.model_name) {
      subParts.push(`上游: ${item.upstream_model}`);
    }

    return (
      <tr key={item.id} className={`profit-row sev-${item.severity}`}>
        <td>{renderSeverityBadge(item)}</td>
        {showGroupCol && (
          <td className="profit-group-cell">{item.group_name}</td>
        )}
        <td className="cell-wrap profit-model-cell">
          <div className="profit-model-head">
            <span className="mono profit-model-name">{item.model_name}</span>
            {src && <span className="profit-inline-tag">{src}</span>}
            {item.account_auto_sync && (
              <span className="profit-inline-tag is-accent">托管</span>
            )}
          </div>
          {(subParts.length > 0 || item.short_tip) && (
            <div className="profit-model-sub">
              {subParts.length > 0 && <span>{subParts.join(" · ")}</span>}
              {subParts.length > 0 && item.short_tip && (
                <span className="profit-sub-sep" aria-hidden="true">
                  ·
                </span>
              )}
              {item.short_tip && (
                <span className="profit-tip">{item.short_tip}</span>
              )}
            </div>
          )}
        </td>
        <td className="num-r">{renderPriceCell(item.sell_display)}</td>
        <td className="num-r">{renderPriceCell(item.cost_display)}</td>
        <td className={`num-r mono ${mgCls}`}>
          {mg === null ? "—" : formatMarginPct(mg)}
        </td>
        <td className="num-r">{renderActionButton(item)}</td>
      </tr>
    );
  };

  if (loading && !report) {
    return (
      <div className="profit-page">
        <section className="section">
          <Skeleton rows={5} />
        </section>
      </div>
    );
  }

  return (
    <div className="profit-page">
      {loadError && (
        <div className="callout callout-danger" role="alert">
          <span style={{ flex: 1 }}>加载盈利体检失败：{loadError}</span>
          <Button
            size="sm"
            variant="secondary"
            onClick={() => void load(thinThreshold)}
          >
            重试
          </Button>
        </div>
      )}

      {report && (
        <div className={`profit-banner ${bannerClass}`}>
          <div className="profit-banner-main">
            <div className="profit-banner-title-row">
              <span className={`profit-status-dot ${bannerClass}`} aria-hidden="true" />
              <span className="profit-banner-text">{bannerSummary}</span>
              <Badge tone="neutral">仅已启用账号</Badge>
            </div>
            <div className="profit-meta mono">
              <span>
                {report.counts.groups_checked} 组 ·{" "}
                {report.counts.accounts_checked} 启用账号 ·{" "}
                {report.counts.active_models_checked} 生效模型 · 汇率{" "}
                {report.cny_per_usd}
              </span>
              {report.downstream_refreshed_at && (
                <span>
                  下游更新于 {formatRelative(report.downstream_refreshed_at)}
                </span>
              )}
            </div>
          </div>
          <div className="profit-banner-actions">
            <select
              className="select select-sm"
              aria-label="薄利阈值"
              value={thinThreshold}
              onChange={(event) => {
                setThinThreshold(Number(event.target.value));
              }}
            >
              {THIN_THRESHOLDS.map((t) => (
                <option key={t} value={t}>
                  薄利 &lt; {t}%
                </option>
              ))}
            </select>
            {report.downstream_configured && (
              <Button
                size="sm"
                variant="secondary"
                disabled={downstreamRefreshing || refreshing}
                onClick={() => void handleRefreshDownstream()}
              >
                {downstreamRefreshing ? "刷新中…" : "刷新下游并体检"}
              </Button>
            )}
            <Button
              size="sm"
              variant="secondary"
              icon={
                refreshing ? (
                  <span className="spinner spinner-sm" aria-hidden="true" />
                ) : (
                  <IconRefresh size={13} />
                )
              }
              disabled={refreshing || downstreamRefreshing}
              onClick={() => void load(thinThreshold)}
            >
              重新体检
            </Button>
          </div>
        </div>
      )}

      {report && (!report.downstream_configured || !report.downstream_enabled) && (
        <div className="callout callout-info" role="status">
          <span style={{ flex: 1 }}>
            尚未启用下游 Sub2API 定价门控，当前仅展示倍率超限与倍率异常；启用后可完整核对全站亏本、漏定价与毛利。
          </span>
          <Button
            size="sm"
            variant="secondary"
            onClick={() => navigate("settings")}
          >
            去设置下游定价
          </Button>
        </div>
      )}

      {report &&
        report.downstream_enabled &&
        (report.downstream_stale || report.downstream_last_error) && (
          <div className="callout callout-warn" role="alert">
            <span style={{ flex: 1 }}>
              {report.downstream_last_error
                ? `下游定价快照最近刷新失败：${report.downstream_last_error}`
                : "下游 Sub2API 定价快照已过期，当前体检结果可能与最新售价存在偏差。"}
            </span>
            <Button
              size="sm"
              variant="secondary"
              disabled={downstreamRefreshing}
              onClick={() => void handleRefreshDownstream()}
            >
              {downstreamRefreshing ? "刷新中…" : "立即刷新下游"}
            </Button>
          </div>
        )}

      {report && (
        <div className="profit-kpis" role="group" aria-label="盈利体检分类">
          <button
            type="button"
            aria-pressed={filter === "loss"}
            className={`profit-kpi is-danger${filter === "loss" ? " is-active" : ""}`}
            onClick={() => chooseFilter("loss")}
          >
            <div className="profit-kpi-lbl">
              <span className="profit-kpi-dot is-danger" aria-hidden="true" />
              亏本倒挂
            </div>
            <div className="profit-kpi-val">{report.counts.loss_count}</div>
            <div className="profit-kpi-hint">成本高于下游售价</div>
          </button>
          <button
            type="button"
            aria-pressed={filter === "unpriced"}
            className={`profit-kpi is-orange${filter === "unpriced" ? " is-active" : ""}`}
            onClick={() => chooseFilter("unpriced")}
          >
            <div className="profit-kpi-lbl">
              <span className="profit-kpi-dot is-orange" aria-hidden="true" />
              漏定价
            </div>
            <div className="profit-kpi-val">{report.counts.unpriced_count}</div>
            <div className="profit-kpi-hint">下游未配置售价</div>
          </button>
          <button
            type="button"
            aria-pressed={filter === "thin_guard"}
            className={`profit-kpi is-warn${filter === "thin_guard" ? " is-active" : ""}`}
            onClick={() => chooseFilter("thin_guard")}
          >
            <div className="profit-kpi-lbl">
              <span className="profit-kpi-dot is-warn" aria-hidden="true" />
              薄利 / 缓存 / 护栏
            </div>
            <div className="profit-kpi-val">{thinGuardTotal}</div>
            <div className="profit-kpi-hint">
              薄利 {report.counts.thin_margin_count} · 缓存{" "}
              {report.counts.cache_loss_count} · 护栏{" "}
              {report.counts.guardrail_count}
            </div>
          </button>
          <button
            type="button"
            aria-pressed={filter === "blind_spot"}
            className={`profit-kpi is-neutral${filter === "blind_spot" ? " is-active" : ""}`}
            onClick={() => chooseFilter("blind_spot")}
          >
            <div className="profit-kpi-lbl">
              <span className="profit-kpi-dot is-neutral" aria-hidden="true" />
              缺价 / 盲区
            </div>
            <div className="profit-kpi-val">{report.counts.blind_spot_count}</div>
            <div className="profit-kpi-hint">缺成本价 · 档位 · 倍率异常</div>
          </button>
        </div>
      )}

      {report && (
        <section className="profit-panel" aria-label="盈利体检明细">
          <div className="profit-toolbar">
            <div className="profit-chips">
              {(
                [
                  ["loss", "亏本", report.counts.loss_count],
                  ["unpriced", "漏定价", report.counts.unpriced_count],
                  ["cache_loss", "缓存倒挂", report.counts.cache_loss_count],
                  ["guardrail", "护栏", report.counts.guardrail_count],
                  ["thin_margin", "薄利", report.counts.thin_margin_count],
                  ["blind_spot", "盲区", report.counts.blind_spot_count],
                  ["all", "全部", report.items.length],
                ] as const
              ).map(([key, label, count]) => (
                <button
                  key={key}
                  type="button"
                  aria-pressed={filter === key}
                  className={`profit-chip${filter === key ? " is-active" : ""}`}
                  onClick={() => chooseFilter(key)}
                >
                  <span>{label}</span>
                  <span className="profit-chip-cnt tabular">{count}</span>
                </button>
              ))}
            </div>
            <div className="profit-filters">
              <Segmented
                size="sm"
                value={viewMode}
                options={VIEW_MODE_OPTIONS}
                onChange={setViewMode}
                label="列表视图"
              />
              <select
                className="select select-sm"
                aria-label="筛选分组"
                value={groupFilter}
                onChange={(event) => setGroupFilter(event.target.value)}
              >
                <option value="__all__">全部分组</option>
                {groupOptions.map(([name, cnt]) => (
                  <option key={name} value={name}>
                    {name} ({cnt})
                  </option>
                ))}
              </select>
              <select
                className="select select-sm"
                aria-label="筛选启用账号"
                value={accountFilter}
                onChange={(event) => setAccountFilter(event.target.value)}
              >
                <option value="__all__">全部启用账号</option>
                {accountOptions.map(([id, info]) => (
                  <option key={id} value={id}>
                    {info.name} ({info.count})
                  </option>
                ))}
              </select>
              <div className="input-with-icon profit-search">
                <IconSearch size={14} />
                <input
                  ref={searchRef}
                  className="input input-sm"
                  placeholder="搜模型 / 账号 / 原因 (/)"
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                />
              </div>
              {hasSecondaryFilter && (
                <div className="profit-filter-summary">
                  <span className="tabular">
                    显示 {filteredItems.length} / {categoryItems.length} 项
                  </span>
                  <Button
                    size="sm"
                    variant="ghost"
                    onClick={resetSecondaryFilters}
                  >
                    重置筛选
                  </Button>
                </div>
              )}
            </div>
          </div>

          {filteredItems.length === 0 ? (
            <EmptyState
              icon={<IconShield size={19} />}
              title="当前筛选 0 项异常"
              description={
                report.counts.accounts_checked === 0
                  ? "当前没有已启用且已分配分组的账号。"
                  : hasSecondaryFilter
                    ? "可尝试重置分组、账号或关键词筛选。"
                    : "所有命中的已启用账号与生效模型均未触发此类体检告警。"
              }
              action={
                hasSecondaryFilter ? (
                  <Button
                    size="sm"
                    variant="secondary"
                    onClick={resetSecondaryFilters}
                  >
                    重置筛选
                  </Button>
                ) : undefined
              }
            />
          ) : (
            <div className="table-wrap profit-table-wrap">
              <table className="data profit-table">
                <thead>
                  <tr>
                    <th style={{ width: 124 }}>状态</th>
                    {viewMode === "flat" && (
                      <th style={{ width: 132 }}>分组</th>
                    )}
                    <th>模型 / 启用账号与建议</th>
                    <th className="num-r" style={{ width: 128 }}>
                      售价
                    </th>
                    <th className="num-r" style={{ width: 128 }}>
                      成本
                    </th>
                    <th className="num-r" style={{ width: 84 }}>
                      毛利
                    </th>
                    <th className="num-r" style={{ width: 92 }}>
                      操作
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {viewMode === "flat"
                    ? filteredItems.map((item) => renderRow(item, true))
                    : groupedSections.map((sec) => (
                        <Fragment key={sec.groupName}>
                          <tr className="profit-group-row">
                            <td colSpan={6}>
                              <div className="profit-group-head">
                                <span className="profit-group-title">
                                  {sec.groupName}
                                </span>
                                <span className="profit-group-meta tabular">
                                  {sec.items.length} 项
                                  {sec.lossCount > 0 && (
                                    <span className="profit-group-loss">
                                      · {sec.lossCount} 项亏本
                                    </span>
                                  )}
                                </span>
                              </div>
                            </td>
                          </tr>
                          {sec.items.map((item) => renderRow(item, false))}
                        </Fragment>
                      ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      <ConfirmDialog
        open={confirmItem !== null}
        title={
          confirmItem?.action_kind === "disable_account"
            ? "确认停用超价账号"
            : "确认停用亏本模型"
        }
        confirmLabel={
          acting
            ? "处理中…"
            : confirmItem?.action_kind === "disable_account"
              ? "确认停用账号"
              : "确认停用模型"
        }
        danger
        message={
          confirmItem ? (
            <div className="profit-confirm-body">
              <div className="profit-confirm-card">
                <div className="profit-confirm-row">
                  <span className="profit-confirm-k">状态</span>
                  <span>{renderSeverityBadge(confirmItem)}</span>
                </div>
                <div className="profit-confirm-row">
                  <span className="profit-confirm-k">分组</span>
                  <span>{confirmItem.group_name}</span>
                </div>
                <div className="profit-confirm-row">
                  <span className="profit-confirm-k">账号</span>
                  <span>{confirmItem.account_name}</span>
                </div>
                {confirmItem.action_kind === "stop_loss_model" && (
                  <div className="profit-confirm-row">
                    <span className="profit-confirm-k">模型</span>
                    <span className="mono">
                      {confirmItem.model_name}
                      {confirmItem.upstream_model !== confirmItem.model_name
                        ? `（上游 ${confirmItem.upstream_model}）`
                        : ""}
                    </span>
                  </div>
                )}
                <div className="profit-confirm-row">
                  <span className="profit-confirm-k">售价 / 成本</span>
                  <span className="mono">
                    {confirmItem.sell_display} vs {confirmItem.cost_display}
                  </span>
                </div>
              </div>
              <p className="profit-confirm-note">
                {confirmItem.action_kind === "disable_account"
                  ? "停用后该账号不再参与调度，也不会再出现在盈利总览中。"
                  : "仅停用该账号下的此模型，其余健康模型照常运行。"}
              </p>
            </div>
          ) : (
            ""
          )
        }
        onClose={() => {
          if (!acting) setConfirmItem(null);
        }}
        onConfirm={() => {
          void handleConfirmAction();
        }}
      />
    </div>
  );
}
