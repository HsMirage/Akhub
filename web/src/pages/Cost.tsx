/**
 * 成本页（§6.8）：以逻辑模型为单位组织，绝不跨模型加总。
 *
 * 倍率是折扣不是价格——跨模型相加会被模型组合严重扭曲。全局区域只显示
 * 不失真的请求总数与账号占比；每个模型卡片再展开该模型内部的倍率口径。
 */
import { useEffect, useMemo, useRef, useState } from "react";
import type { Data } from "../lib/store";
import { api } from "../lib/api";
import type { CostModel, CostView } from "../lib/types";
import {
  Badge,
  Button,
  EmptyState,
  InfoTip,
  Segmented,
  Skeleton,
} from "../components/ui";
import { IconGauge, IconRefresh, IconSearch } from "../components/Icons";

const PERIODS: { value: "day" | "month"; label: string }[] = [
  { value: "day", label: "近 24 小时" },
  { value: "month", label: "本月 (UTC)" },
];

type CostSort =
  | "requests"
  | "tokens"
  | "saving"
  | "multiplier"
  | "call_price"
  | "call_price_asc";
type BillingFilter = "all" | "per_call" | "multiplier" | "unpriced";

function utcTime(seconds: number) {
  return new Date(seconds * 1000).toISOString().slice(5, 19).replace("T", " ");
}

function displaySaving(value: number | null | undefined, comparable: number) {
  if (comparable === 0) return "无可比报价";
  return `${((value ?? 0) * 100).toFixed(1)}%`;
}

const VIZ_COLORS = [
  "var(--viz-1)",
  "var(--viz-2)",
  "var(--viz-3)",
  "var(--viz-4)",
  "var(--viz-5)",
  "var(--viz-6)",
];

export function Cost({
  data,
  navigate,
  refreshTick = 0,
}: {
  data: Data;
  navigate: (
    route: "accounts" | "requests",
    params?: Record<string, string>,
  ) => void;
  refreshTick?: number;
}) {
  const [period, setPeriod] = useState<"day" | "month">("day");
  const [result, setResult] = useState<CostView | null>(null);
  const [revision, refresh] = useState(0);
  const [pending, setPending] = useState(true);
  const [loadError, setLoadError] = useState<string | null>(null);
  const memoryOnly = data.settings.retention_days === 0;
  const view = result?.period === period ? result : null;
  const loading = view === null && !loadError;
  const refreshing = pending && view !== null;
  const [groupFilter, setGroupFilter] = useState("all");
  const [billingFilter, setBillingFilter] = useState<BillingFilter>("all");
  const [search, setSearch] = useState("");
  const [sortBy, setSortBy] = useState<CostSort>("requests");
  // 全局刷新不能反复中断同一查询，尤其是首次打开月报时。
  const seenTick = useRef(refreshTick);
  useEffect(() => {
    if (seenTick.current === refreshTick) return;
    seenTick.current = refreshTick;
    if (!pending) refresh((v) => v + 1);
  }, [refreshTick, pending]);

  // 慢速月报不能覆盖随后选择的 24 小时报表。只有当前查询可以更新结果和错误提示。
  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    setPending(true);
    setLoadError(null);
    void api.cost(period, signal).then((next) => {
      if (!signal.aborted) setResult(next);
    }).catch((cause: unknown) => {
      if (!signal.aborted) {
        setLoadError(cause instanceof Error ? cause.message : "加载成本数据失败");
      }
    }).finally(() => {
      if (!signal.aborted) setPending(false);
    });
    return () => controller.abort();
  }, [period, revision, memoryOnly]);

  const groupNames = useMemo(
    () => new Map(data.groups.map((group) => [group.id, group.name])),
    [data.groups],
  );
  const accountColors = useMemo(() => {
    const map = new Map<string, string>();
    view?.account_shares.forEach((share, index) => {
      map.set(share.account_id, VIZ_COLORS[index % VIZ_COLORS.length]!);
    });
    return map;
  }, [view]);

  const filteredModels = useMemo(() => {
    if (!view) return [];
    const needle = search.trim().toLowerCase();
    const list = view.models.filter((model) => {
      if (groupFilter !== "all" && model.group_id !== groupFilter) return false;
      const mode = model.billing_mode;
      if (billingFilter === "per_call" && mode !== "per_call" && mode !== "mixed") return false;
      if (billingFilter === "multiplier" && mode !== "multiplier") return false;
      if (billingFilter === "unpriced" && mode !== "unpriced") return false;
      if (!needle) return true;
      return (
        model.logical_model.toLowerCase().includes(needle) ||
        model.accounts.some((a) => a.name.toLowerCase().includes(needle))
      );
    });
    return [...list].sort((a, b) => {
      switch (sortBy) {
        case "tokens":
          return b.tokens - a.tokens || b.requests - a.requests;
        case "saving":
          return (b.saving_vs_cheapest ?? -1) - (a.saving_vs_cheapest ?? -1);
        case "multiplier":
          return (
            Number.parseFloat(b.weighted_avg_multiplier ?? "0") -
            Number.parseFloat(a.weighted_avg_multiplier ?? "0")
          );
        case "call_price": {
          const av = a.weighted_avg_call_price != null ? Number.parseFloat(a.weighted_avg_call_price) : null;
          const bv = b.weighted_avg_call_price != null ? Number.parseFloat(b.weighted_avg_call_price) : null;
          if (av === null && bv === null) return b.requests - a.requests;
          if (av === null) return 1;
          if (bv === null) return -1;
          return bv - av || b.requests - a.requests;
        }
        case "call_price_asc": {
          const av = a.weighted_avg_call_price != null ? Number.parseFloat(a.weighted_avg_call_price) : null;
          const bv = b.weighted_avg_call_price != null ? Number.parseFloat(b.weighted_avg_call_price) : null;
          if (av === null && bv === null) return b.requests - a.requests;
          if (av === null) return 1;
          if (bv === null) return -1;
          return av - bv || b.requests - a.requests;
        }
        case "requests":
        default:
          return b.requests - a.requests;
      }
    });
  }, [view, groupFilter, billingFilter, search, sortBy]);

  return (
    <section className="section">
      <header className="section-head">
        <span className="section-desc">
          {view ? `${utcTime(view.since)} 至 ${utcTime(view.until)} UTC` : "仅在同模型内比价"}
        </span>
        <div className="section-actions">
          {(view?.retention_off ?? memoryOnly) ? <Badge tone="neutral">今日 (UTC)</Badge> : (
            <Segmented
              value={period}
              options={PERIODS}
              onChange={setPeriod}
              label="统计周期"
            />
          )}
          <Button
            size="sm"
            variant="ghost"
            icon={
              refreshing ? (
                <span className="spinner spinner-sm" />
              ) : (
                <IconRefresh size={14} />
              )
            }
            onClick={() => refresh((v) => v + 1)}
            disabled={pending}
            title="刷新成本数据"
          >
            刷新
          </Button>
        </div>
      </header>
      {loadError && (
        <div className="callout callout-danger" role="alert" style={{ margin: "12px 18px 0" }}>
          <span style={{ flex: 1 }}>加载成本视图失败：{loadError}</span>
          <Button size="sm" variant="secondary" onClick={() => refresh((v) => v + 1)}>
            重试
          </Button>
        </div>
      )}
      {loading ? (
        <div role="status">
          <p className="section-desc">{period === "month" && !memoryOnly
            ? "正在汇总本月用量。首次读取可能稍久，可随时切回近 24 小时。"
            : "正在读取用量…"}</p>
          <Skeleton rows={4} />
        </div>
      ) : view === null && loadError ? null : view === null || view.models.length === 0 ? (
        <EmptyState
          icon={<IconGauge size={19} />}
          title="无成功请求"
          description="仅统计成功的模型调度。任务轮询和本地查询可在请求记录中查看。"
          action={
            <Button variant="secondary" onClick={() => navigate("requests")}>
              查看请求记录
            </Button>
          }
        />
      ) : (
        <div className="cost-content">
          {refreshing && (
            <div className="inline-loading" role="status">
              <span className="spinner spinner-sm" aria-hidden="true" /> 正在更新数据…
            </div>
          )}
          <CostOverview
            view={view}
            accountColors={accountColors}
            navigate={navigate}
          />
          {view.retention_off && (
            <div className="callout callout-warn">
              未保存请求明细，仅统计 UTC 当天的内存数据，服务重启后重新累计。
            </div>
          )}
          <div className="toolbar">
            <div className="input-with-icon toolbar-search">
              <IconSearch size={14} />
              <input
                className="input"
                value={search}
                placeholder="搜索下游模型或账号名"
                aria-label="搜索成本模型"
                onChange={(e) => setSearch(e.target.value)}
              />
            </div>
            <select
              className="select toolbar-select"
              value={groupFilter}
              aria-label="按分组筛选"
              onChange={(e) => setGroupFilter(e.target.value)}
            >
              <option value="all">全部分组</option>
              {data.groups.map((group) => (
                <option key={group.id} value={group.id}>
                  {group.name}
                </option>
              ))}
            </select>
            <select
              className="select toolbar-select"
              value={billingFilter}
              aria-label="按计费方式筛选"
              onChange={(e) => setBillingFilter(e.target.value as BillingFilter)}
            >
              <option value="all">全部计费方式</option>
              <option value="per_call">按次计费（含混合）</option>
              <option value="multiplier">仅按倍率计费</option>
              <option value="unpriced">缺少计价记录</option>
            </select>
            <select
              className="select toolbar-select"
              value={sortBy}
              aria-label="排序方式"
              onChange={(e) => setSortBy(e.target.value as CostSort)}
            >
              <option value="requests">按请求量排序</option>
              <option value="tokens">按 Token 量排序</option>
              <option value="saving">按可再省比例排序</option>
              <option value="call_price">按均单次价从高到低</option>
              <option value="call_price_asc">按均单次价从低到高</option>
              <option value="multiplier">按均倍率排序</option>
            </select>
            <span className="toolbar-spacer" />
            <InfoTip label="说明">
              按请求当时可用的最低报价逐笔比较。仅纳入有价格基准的请求，倍率和按次分别统计。倍率差额按请求数计算，不等于账单节省。
            </InfoTip>
            <span className="toolbar-count tabular">
              {filteredModels.length} / {view.models.length} 个模型
            </span>
          </div>
          {filteredModels.length === 0 ? (
            <div className="table-empty">没有符合筛选条件的模型</div>
          ) : (
            <div className="cost-model-list">
              {filteredModels.map((model) => (
                <ModelCostCard
                  key={`${model.group_id}/${model.logical_model}`}
                  model={model}
                  groupName={groupNames.get(model.group_id) ?? model.group_id}
                  accountColors={accountColors}
                  onSelectAccount={(accountId) =>
                    navigate("accounts", { account: accountId })
                  }
                />
              ))}
            </div>
          )}
        </div>
      )}
    </section>
  );
}

function CostOverview({
  view,
  accountColors,
  navigate,
}: {
  view: CostView;
  accountColors: Map<string, string>;
  navigate: (route: "accounts", params?: Record<string, string>) => void;
}) {
  const [hoveredAccount, setHoveredAccount] = useState<string | null>(null);
  const shareLabel = view.share_basis === "tokens" ? "Token 占比" : "请求占比";

  return (
    <div className="cost-overview">
      <div className="cost-total">
        <div className="cost-total-stats">
          <div className="cost-kpi">
            <div className="cost-label" title="仅含经过调度且成功的请求，已排除任务轮询和本地查询">成功调度总数</div>
            <div className="cost-total-value mono">{view.total_requests.toLocaleString()}</div>
          </div>
          <div className="cost-kpi">
            <div className="cost-label">已记录 Token</div>
            <div className="cost-total-value mono">{view.total_tokens > 0 || view.token_requests > 0 ? view.total_tokens.toLocaleString() : "—"}</div>
            {view.token_requests < view.total_requests && (
              <span className="text-faint">完整用量 {view.token_requests.toLocaleString()} / {view.total_requests.toLocaleString()} 次</span>
            )}
          </div>
        </div>
      </div>
      <div className="cost-share-summary">
        <div className="cost-label">各账号 · {shareLabel}</div>
        {view.account_shares.length > 0 && (
          <div
            className="cost-stacked-bar"
            role="img"
            aria-label={view.account_shares
              .map((s) => `${s.name} ${(s.share * 100).toFixed(1)}%`)
              .join("，")}
          >
            {view.account_shares.map((share, index) => {
              const pct = share.share * 100;
              const color = accountColors.get(share.account_id) ?? VIZ_COLORS[index % VIZ_COLORS.length]!;
              const isActive = hoveredAccount === share.account_id;
              const isDimmed = hoveredAccount !== null && !isActive;
              return (
                <button
                  key={share.account_id}
                  type="button"
                  className={`cost-stacked-seg${isActive ? " is-active" : ""}${isDimmed ? " is-dimmed" : ""}`}
                  style={{ width: `${pct}%`, background: color }}
                  title={`${share.name} · ${(share.share * 100).toFixed(1)}%（${share.requests.toLocaleString()} 次）`}
                  aria-label={`${share.name} ${(share.share * 100).toFixed(1)}%`}
                  onMouseEnter={() => setHoveredAccount(share.account_id)}
                  onMouseLeave={() => setHoveredAccount(null)}
                  onFocus={() => setHoveredAccount(share.account_id)}
                  onBlur={() => setHoveredAccount(null)}
                  onClick={() => navigate("accounts", { account: share.account_id })}
                />
              );
            })}
          </div>
        )}
        <div className="cost-share-chips">
          {view.account_shares.map((share, index) => {
            const color = accountColors.get(share.account_id) ?? VIZ_COLORS[index % VIZ_COLORS.length]!;
            const isActive = hoveredAccount === share.account_id;
            const isDimmed = hoveredAccount !== null && !isActive;
            return (
              <button
                key={share.account_id}
                type="button"
                className={`cost-share-chip${isActive ? " is-active" : ""}${isDimmed ? " is-dimmed" : ""}`}
                title={`${share.name} ${shareLabel} ${(share.share * 100).toFixed(1)}%，点击去上游账号页定位`}
                onMouseEnter={() => setHoveredAccount(share.account_id)}
                onMouseLeave={() => setHoveredAccount(null)}
                onFocus={() => setHoveredAccount(share.account_id)}
                onBlur={() => setHoveredAccount(null)}
                onClick={() => navigate("accounts", { account: share.account_id })}
              >
                <span className="cost-chip-dot" style={{ background: color }} aria-hidden="true" />
                <span>{share.name}</span>
                <span className="mono">{(share.share * 100).toFixed(1)}%</span>
                <span className="cost-chip-count mono">{share.requests.toLocaleString()} 次</span>
              </button>
            );
          })}
        </div>
      </div>
    </div>
  );
}

function ModelCostCard({
  model,
  groupName,
  accountColors,
  onSelectAccount,
}: {
  model: CostModel;
  groupName: string;
  accountColors: Map<string, string>;
  onSelectAccount: (accountId: string) => void;
}) {
  const isPerCall = model.billing_mode === "per_call";
  const isMixed = model.billing_mode === "mixed";
  const unpriced = model.billing_mode === "unpriced";
  const missing = model.requests - model.call_requests - model.multiplier_requests;
  const multSaving = displaySaving(model.multiplier_saving_vs_cheapest, model.multiplier_comparable_requests);
  const callSaving = displaySaving(model.call_saving_vs_cheapest, model.call_comparable_requests);
  const callRange = `${model.cheapest_call_price ? `${model.cheapest_call_price}/次` : "—"} → ${
    model.dearest_call_price ? `${model.dearest_call_price}/次` : "—"
  }`;

  return (
    <article className="cost-model-card">
      <header className="cost-model-head">
        <div className="cost-model-heading">
          <span className="cost-model-name mono">{model.logical_model}</span>
          <span className="cost-model-group">{groupName}</span>
          {isPerCall && <Badge tone="accent">按次计费</Badge>}
          {unpriced && <Badge tone="warn">缺少计价记录</Badge>}
          {isMixed && (
            <span title="该模型下同时存在按次计费与按倍率计费的账号目标">
              <Badge tone="warn">混合计费</Badge>
            </span>
          )}
          {model.single_target && (
            <span title="该时段仅有一个账号完成过请求">
              <Badge tone="neutral">单账号有用量</Badge>
            </span>
          )}
        </div>
        <div className="cost-model-meta">
          <span className="cost-model-requests mono">请求 {model.requests.toLocaleString()} 次</span>
          {(model.tokens > 0 || model.token_requests > 0) && (
            <span className="cost-model-tokens mono">Token {model.tokens.toLocaleString()}</span>
          )}
        </div>
      </header>

      <div className="cost-model-main">
        <div className="cost-metrics">
          {unpriced && <span className="text-faint">已计入请求量，没有足够的报价记录用于比价。</span>}
          {(isPerCall || isMixed) && (
            <>
              <CostMetric label="加权均单次价" value={model.weighted_avg_call_price ? `${model.weighted_avg_call_price}/次` : "—"} />
              <CostMetric label="按次价格区间" value={callRange} />
              <CostMetric label="累计按次花费" value={model.total_call_cost ?? "—"} />
              <CostMetric label="按次可省比例" value={callSaving} accent={(model.call_saving_vs_cheapest ?? 0) > 0} />
            </>
          )}
          {!isPerCall && !unpriced && (
            <>
              <CostMetric label="加权均倍率" value={model.weighted_avg_multiplier ?? "—"} />
              <CostMetric label="倍率区间" value={`${model.cheapest_multiplier ?? "—"} → ${model.dearest_multiplier ?? "—"}`} />
              <CostMetric label="倍率可省比例" value={multSaving} accent={(model.multiplier_saving_vs_cheapest ?? 0) > 0} />
            </>
          )}
        </div>

        <div className="cost-account-list">
          <div className="cost-label">账号明细 · {model.share_basis === "tokens" ? "Token" : "成功请求"}占比</div>
          {model.accounts.map((account, index) => (
            <CostAccountRow
              key={account.account_id}
              account={account}
              isPerCallModel={isPerCall}
              color={accountColors.get(account.account_id) ?? VIZ_COLORS[index % VIZ_COLORS.length]!}
              onSelect={() => onSelectAccount(account.account_id)}
            />
          ))}
        </div>
      </div>

      <p className="cost-footnote">
        {model.call_requests > 0 && <span>按次可比 {model.call_comparable_requests.toLocaleString()} / {model.call_requests.toLocaleString()} 次　</span>}
        {model.multiplier_requests > 0 && <span>倍率可比 {model.multiplier_comparable_requests.toLocaleString()} / {model.multiplier_requests.toLocaleString()} 次　</span>}
        {missing > 0 && <span>缺少计价记录 {missing.toLocaleString()} 次　</span>}
        {model.token_requests < model.requests && !isPerCall && <span>Token 上报不完整，按请求数计算占比。</span>}
      </p>
    </article>
  );
}

function CostMetric({
  label,
  value,
  accent = false,
}: {
  label: string;
  value: string;
  accent?: boolean;
}) {
  return (
    <div className="cost-metric">
      <div className="cost-label">{label}</div>
      <div className={`cost-metric-value mono${accent ? " cost-metric-accent" : ""}`}>
        {value}
      </div>
    </div>
  );
}

function CostAccountRow({
  account,
  isPerCallModel,
  color,
  onSelect,
}: {
  account: CostModel["accounts"][number];
  isPerCallModel: boolean;
  color: string;
  onSelect: () => void;
}) {
  const percentage = Math.max(0, Math.min(100, account.share * 100));
  const hasCallPrice = account.effective_call_price != null;
  const priceDetailParts: string[] = [];
  if (account.call_cost != null) {
    priceDetailParts.push(`小计 ${account.call_cost}`);
  }
  if (hasCallPrice && account.effective_multiplier != null) {
    priceDetailParts.push(`倍率 ${account.effective_multiplier}`);
  }
  if (!isPerCallModel || account.tokens > 0) {
    priceDetailParts.push(account.token_requests || account.tokens ? `${account.tokens.toLocaleString()} Token` : "用量未上报");
  }
  return (
    <div className="cost-account-row">
      <div className="cost-account-name">
        <button
          type="button"
          className="link-button cost-account-link"
          title={`去上游账号页定位「${account.name}」`}
          onClick={onSelect}
        >
          <span className="cost-chip-dot" style={{ background: color }} aria-hidden="true" />
          <span className="cell-truncate">{account.name}</span>
        </button>
        <span className="cost-account-requests mono">{account.requests.toLocaleString()} 次</span>
      </div>
      <div className="cost-account-multiplier">
        {hasCallPrice ? (
          <>
            <span
              className="mono"
              title={
                account.base_call_price
                  ? `基准 ${account.base_call_price}/次 × 倍率 ${account.effective_multiplier ?? "1"}（${
                      account.call_price_source === "manual" ? "手动" : "API"
                    }）`
                  : undefined
              }
            >
              当前 {account.effective_call_price}/次
            </span>
            <span className="cost-account-tokens mono">{priceDetailParts.join(" · ")}</span>
          </>
        ) : (
          <>
            <span className="mono">{account.effective_multiplier == null ? "暂无有效倍率" : `当前倍率 ${account.effective_multiplier}`}</span>
            <span className="cost-account-tokens mono">{priceDetailParts.join(" · ")}</span>
          </>
        )}
      </div>
      <div
        className="cost-share-bar"
        role="img"
        aria-label={`${account.name} 占比 ${percentage.toFixed(1)}%`}
      >
        <span style={{ width: `${percentage}%`, background: color }} />
      </div>
      <span className="cost-account-percent mono">{percentage.toFixed(1)}%</span>
    </div>
  );
}
