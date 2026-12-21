/**
 * 成本页（§6.8）：以逻辑模型为单位组织，绝不跨模型加总。
 *
 * 倍率是折扣不是价格——跨模型相加会被模型组合严重扭曲。全局区域只显示
 * 不失真的请求总数与账号占比；每个模型卡片再展开该模型内部的倍率口径。
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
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
  { value: "month", label: "本月" },
];

type CostSort =
  | "requests"
  | "tokens"
  | "saving"
  | "multiplier"
  | "call_price"
  | "call_price_asc";
type BillingFilter = "all" | "per_call" | "multiplier";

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
  const [view, setView] = useState<CostView | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [groupFilter, setGroupFilter] = useState("all");
  const [billingFilter, setBillingFilter] = useState<BillingFilter>("all");
  const [search, setSearch] = useState("");
  const [sortBy, setSortBy] = useState<CostSort>("requests");
  // 用 ref 读取"是否已有数据"，避免 load 依赖 view 造成循环。
  const hasView = useRef(false);
  hasView.current = view !== null;

  const load = useCallback(async () => {
    if (hasView.current) setRefreshing(true);
    else setLoading(true);
    setLoadError(null);
    try {
      const next = await api.cost(period);
      setView(next);
    } catch (cause) {
      setLoadError(cause instanceof Error ? cause.message : "加载成本数据失败");
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [period]);

  useEffect(() => {
    void load();
  }, [load, refreshTick]);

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
      const mode = model.billing_mode ?? "multiplier";
      if (billingFilter === "per_call" && mode === "multiplier") return false;
      if (billingFilter === "multiplier" && mode === "per_call") return false;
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
          按倍率计费与按次计费仅在同一个下游模型名内部做横向比价，不做跨模型加总。
        </span>
        <div className="section-actions">
          <Segmented
            value={period}
            options={PERIODS}
            onChange={setPeriod}
            label="统计周期"
          />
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
            onClick={() => void load()}
            disabled={refreshing}
            title="刷新成本数据"
          >
            刷新
          </Button>
        </div>
      </header>
      {loadError && (
        <div className="callout callout-danger" role="alert" style={{ margin: "12px 18px 0" }}>
          <span style={{ flex: 1 }}>加载成本视图失败：{loadError}</span>
          <Button size="sm" variant="secondary" onClick={() => void load()}>
            重试
          </Button>
        </div>
      )}
      {loading ? (
        <Skeleton rows={4} />
      ) : view === null && loadError ? null : view === null || view.models.length === 0 ? (
        <EmptyState
          icon={<IconGauge size={19} />}
          title="区间内没有成功请求"
          description="只统计成功请求——失败调用不产生上游消耗。跑一些真实流量后再回来，或先确认请求是否成功。"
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
              保留天数当前为 0：成本口径来自内存汇总，<b>只统计当天</b>；
              选择「本月」也只能看到当天的数据。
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
            <InfoTip label="成本口径说明">
              按倍率模型以有效倍率对比；按次模型以「基准按次价 × 账号有效倍率」对比有效单次价。「可再省比例」假设该模型全部请求改走最便宜合格目标。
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
                  showTokenFallbackNote={
                    (model.billing_mode ?? "multiplier") !== "per_call" &&
                    model.share_basis === "requests"
                  }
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
            <div className="cost-label">成功请求总数</div>
            <div className="cost-total-value mono">{view.total_requests.toLocaleString()}</div>
          </div>
          <div className="cost-kpi">
            <div className="cost-label">Token 总用量</div>
            <div className="cost-total-value mono">{view.total_tokens.toLocaleString()}</div>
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
              const pct = Math.max(0.5, share.share * 100);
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
  showTokenFallbackNote,
  onSelectAccount,
}: {
  model: CostModel;
  groupName: string;
  accountColors: Map<string, string>;
  showTokenFallbackNote: boolean;
  onSelectAccount: (accountId: string) => void;
}) {
  const billingMode = model.billing_mode ?? "multiplier";
  const isPerCall = billingMode === "per_call";
  const isMixed = billingMode === "mixed";
  const saving = model.saving_vs_cheapest;
  const savingValue = saving == null ? "—" : `${(saving * 100).toFixed(1)}%`;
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
          {isMixed && (
            <span title="该模型下同时存在按次计费与按倍率计费的账号目标">
              <Badge tone="warn">混合计费</Badge>
            </span>
          )}
          {model.single_target && (
            <span
              title="只挂在一个账号下：省不了钱，也谈不上分散风险。新增第二个同价或更低的上游后才有意义。"
            >
              <Badge tone="neutral">单目标</Badge>
            </span>
          )}
        </div>
        <div className="cost-model-meta">
          <span className="cost-model-requests mono">请求 {model.requests.toLocaleString()} 次</span>
          {(model.tokens > 0 || !isPerCall) && (
            <span className="cost-model-tokens mono">Token {model.tokens.toLocaleString()}</span>
          )}
        </div>
      </header>

      <div className="cost-model-main">
        <div className="cost-metrics">
          {isPerCall ? (
            <>
              <CostMetric
                label="加权均单次价"
                value={
                  model.weighted_avg_call_price
                    ? `${model.weighted_avg_call_price}/次`
                    : "—"
                }
              />
              <CostMetric label="最便宜 → 最贵（按次）" value={callRange} />
              <CostMetric label="累计按次花费" value={model.total_call_cost ?? "—"} />
              <CostMetric
                label="可再省比例"
                value={savingValue}
                accent={saving != null && saving > 0}
              />
            </>
          ) : isMixed ? (
            <>
              <CostMetric
                label="加权均单次价"
                value={
                  model.weighted_avg_call_price
                    ? `${model.weighted_avg_call_price}/次`
                    : "—"
                }
              />
              <CostMetric label="按次区间" value={callRange} />
              <CostMetric label="加权均倍率" value={model.weighted_avg_multiplier ?? "—"} />
              <CostMetric
                label="可再省比例"
                value={
                  model.call_saving_vs_cheapest != null
                    ? `${(model.call_saving_vs_cheapest * 100).toFixed(1)}%`
                    : savingValue
                }
                accent={
                  (model.call_saving_vs_cheapest ?? saving ?? 0) > 0
                }
              />
            </>
          ) : (
            <>
              <CostMetric label="加权均倍率" value={model.weighted_avg_multiplier ?? "—"} />
              <CostMetric
                label="最便宜 → 最贵"
                value={`${model.cheapest_multiplier ?? "—"} → ${model.dearest_multiplier ?? "—"}`}
              />
              <CostMetric
                label="可再省比例"
                value={savingValue}
                accent={saving != null && saving > 0}
              />
            </>
          )}
        </div>

        <div className="cost-account-list">
          <div className="cost-label">账号明细</div>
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
        {isPerCall
          ? "按次计费模型按调用次数统计占比与花费（有效单次价 = 基准按次价 × 账号有效倍率）；可再省比例假设全部请求改走最便宜按次目标。"
          : `账号占比按本模型内${model.share_basis === "tokens" ? " Token 用量" : "请求次数"}计算；可再省比例假设全部走最便宜目标。不跨模型加总。`}
      </p>
      {showTokenFallbackNote && (
        <p className="cost-footnote cost-token-note">上游未上报 Token，占比按请求数</p>
      )}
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
  if (account.effective_multiplier != null) {
    priceDetailParts.push(`倍率 ${account.effective_multiplier}`);
  }
  if (!isPerCallModel || account.tokens > 0) {
    priceDetailParts.push(`${account.tokens.toLocaleString()} Token`);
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
              {account.effective_call_price}/次
            </span>
            <span className="cost-account-tokens mono">{priceDetailParts.join(" · ")}</span>
          </>
        ) : (
          <>
            <span className="mono">{account.effective_multiplier ?? "—"}</span>
            <span className="cost-account-tokens mono">{account.tokens.toLocaleString()} Token</span>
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
