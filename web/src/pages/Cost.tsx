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
import { IconGauge, IconRefresh } from "../components/Icons";

const PERIODS: { value: "day" | "month"; label: string }[] = [
  { value: "day", label: "近 24 小时" },
  { value: "month", label: "本月" },
];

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
}: {
  data: Data;
  navigate: (
    route: "accounts" | "requests",
    params?: Record<string, string>,
  ) => void;
}) {
  const [period, setPeriod] = useState<"day" | "month">("day");
  const [view, setView] = useState<CostView | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  // 用 ref 读取"是否已有数据"，避免 load 依赖 view 造成循环。
  const hasView = useRef(false);
  hasView.current = view !== null;

  const load = useCallback(async () => {
    if (hasView.current) setRefreshing(true);
    else setLoading(true);
    try {
      const next = await api.cost(period);
      setView(next);
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [period]);

  useEffect(() => {
    void load();
  }, [load]);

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

  return (
    <section className="section">
      <header className="section-head">
        <h2 className="section-title">成本视图</h2>
        <span className="section-desc">
          倍率 × 用量只在同一个下游模型名内部与真实花销成正比，这里不做跨模型加总。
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
      {loading ? (
        <Skeleton rows={4} />
      ) : view === null || view.models.length === 0 ? (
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
          <div className="callout callout-info">
            <span style={{ flex: 1 }}>
              倍率是计费折扣，不是价格；口径因模型而异，所以不做跨模型加总。
            </span>
            <InfoTip label="成本口径说明">
              加权均倍率按本模型内的请求占比计算；跨模型相加会被模型组合扭曲，所以全局区域只显示请求数与账号占比。
              「可再省比例」假设该模型全部请求走最便宜目标。
            </InfoTip>
          </div>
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
          <div className="cost-model-list">
            {view.models.map((model) => (
              <ModelCostCard
                key={`${model.group_id}/${model.logical_model}`}
                model={model}
                groupName={groupNames.get(model.group_id) ?? model.group_id}
                accountColors={accountColors}
                showTokenFallbackNote={view.share_basis === "requests"}
                onSelectAccount={(accountId) =>
                  navigate("accounts", { account: accountId })
                }
              />
            ))}
          </div>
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
  const saving = model.saving_vs_cheapest;
  const savingValue = saving == null ? "—" : `${(saving * 100).toFixed(1)}%`;

  return (
    <article className="cost-model-card">
      <header className="cost-model-head">
        <div className="cost-model-heading">
          <span className="cost-model-name mono">{model.logical_model}</span>
          <span className="cost-model-group">{groupName}</span>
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
          <span className="cost-model-tokens mono">Token {model.tokens.toLocaleString()}</span>
        </div>
      </header>

      <div className="cost-model-main">
        <div className="cost-metrics">
          <CostMetric label="加权均倍率" value={model.weighted_avg_multiplier ?? "—"} />
          <CostMetric
            label="最便宜 → 最贵"
            value={`${model.cheapest_multiplier ?? "—"} → ${model.dearest_multiplier ?? "—"}`}
          />
          <CostMetric label="可再省比例" value={savingValue} accent={saving != null && saving > 0} />
        </div>

        <div className="cost-account-list">
          <div className="cost-label">账号明细</div>
          {model.accounts.map((account, index) => (
            <CostAccountRow
              key={account.account_id}
              account={account}
              color={accountColors.get(account.account_id) ?? VIZ_COLORS[index % VIZ_COLORS.length]!}
              onSelect={() => onSelectAccount(account.account_id)}
            />
          ))}
        </div>
      </div>

      <p className="cost-footnote">
        加权均倍率按本模型内请求占比计算；可再省比例假设全部走最便宜目标。不跨模型加总。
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
  color,
  onSelect,
}: {
  account: CostModel["accounts"][number];
  color: string;
  onSelect: () => void;
}) {
  const percentage = Math.max(0, Math.min(100, account.share * 100));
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
        <span className="mono">{account.effective_multiplier ?? "—"}</span>
        <span className="cost-account-tokens mono">{account.tokens.toLocaleString()} Token</span>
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
