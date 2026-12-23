/**
 * 调度视图：只读地展示"分组 + 模型"下每个上游账号的评分、可用性与速度。
 *
 * 三级视觉必须能一眼分开：分组区块 → 下游模型卡片 → 账号优先级层。
 * 卡片头部只讲"下游模型名 + 下游还能用哪些名字"，表格里只有"上游账号 +
 * 上游模型名"；两者用颜色、字号、前缀明确区分，避免看串。
 *
 * 这里不再配置目标：目标由账号的「模型管理」自动生成。人工优先级只存在于
 * 账号上，数字相同即同层；层内按综合评分加权，跨层仍然严格阶梯。
 */
import { memo, useCallback, useDeferredValue, useEffect, useMemo, useState } from "react";
import type {
  Account,
  DispatchTarget,
  Limits,
  LogicalModel,
  TargetStatsSample,
} from "../lib/types";
import { PROTOCOL_LABELS, TARGET_STATUS_LABELS } from "../lib/types";
import { formatLimits, validateOptionalCallPrice } from "../lib/format";
import { formatMediaCapabilitiesTitle } from "../components/MediaCapabilitiesEditor";
import type { Data } from "../lib/store";
import { useRouteParams } from "../lib/store";
import type { Route } from "../routes";
import { api, ApiError } from "../lib/api";
import {
  Badge,
  Button,
  EmptyState,
  InfoTip,
  Menu,
  ScoreMeter,
  useToast,
} from "../components/ui";
import {
  IconChevronDown,
  IconChevronsDownUp,
  IconChevronsUpDown,
  IconRoute,
  IconSearch,
  IconSettings,
} from "../components/Icons";

interface ResolvedTarget {
  target: DispatchTarget;
  account: Account | undefined;
  /** 所属账号是否为分组备用账号。 */
  isBackup: boolean;
  /** 同一角色（正常/备用）内从高到低排出的层号（1 起）；数字相同为同层。 */
  layer: number;
  /** 层内按**调度器同一把抽签权重**归一化后的预计流量占比（§9.5）。 */
  share: number;
}

interface ModelEntry {
  model: LogicalModel;
  groupName: string;
  groupCallPriceLimit: string | null;
  perCallLowestPriceFirst: boolean;
  targets: ResolvedTarget[];
  /** 下游也能用来调用同一模型的其它名字（未隐藏的上游模型名）。 */
  aliases: string[];
}

interface TargetProps {
  data: Data;
  navigate: (route: Route, params?: Record<string, string>) => void;
  refreshSoon?: () => void;
}

export function Targets(props: TargetProps) {
  const [targets, setTargets] = useState<DispatchTarget[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    let active = true;
    setError(null);
    void api.targets().then((page) => {
      if (!active) return;
      if (page.total !== page.data.length || new Set(page.data.map((t) => t.id)).size !== page.total) {
        throw new Error(`调度目标列表不完整，已收到 ${page.data.length}/${page.total} 条`);
      }
      setTargets(page.data);
    }).catch((cause: unknown) => {
      if (active) setError(cause instanceof Error ? cause.message : "加载评分失败");
    });
    return () => { active = false; };
  }, [props.data.models, retry]);

  return (
    <>
      {error && (
        <div role="alert" className="callout callout-warn">
          <span>{error}{targets && "，下方保留上一次的评分"}</span>
          <Button size="sm" onClick={() => setRetry((n) => n + 1)}>重新加载评分</Button>
        </div>
      )}
      {targets ? <TargetList {...props} targets={targets} /> : !error && (
        <div role="status" className="table-empty">正在读取调度评分…</div>
      )}
    </>
  );
}

function TargetList({
  data, navigate, refreshSoon, targets,
}: TargetProps & { targets: DispatchTarget[] }) {
  const toast = useToast();
  const [query, setQuery] = useState("");
  const [groupFilter, setGroupFilter] = useState("all");
  const [billingFilter, setBillingFilter] = useState<"all" | "per_call" | "multiplier">("all");
  const [intraSort, setIntraSort] = useState<"default" | "call_price_asc" | "call_price_desc">(
    "default",
  );
  const [onlyIssues, setOnlyIssues] = useState(false);
  /**
   * 已展开的模型卡片。
   *
   * **默认折叠**：一个分组里的模型动辄几十个，全部展开时"哪个账号在哪一层、
   * 现在忙不忙"要翻好几屏才能看完，而这张表最主要的值就是一眼扫完。
   * 记的是"展开过"而不是"折叠过"，所以刷新数据不会把用户的选择冲掉。
   */
  const [expandedModels, setExpandedModels] = useState<Set<string>>(
    () => new Set(),
  );
  const toggleModel = useCallback(
    (modelId: string) =>
      setExpandedModels((current) => {
        const next = new Set(current);
        if (next.has(modelId)) next.delete(modelId);
        else next.add(modelId);
        return next;
      }),
    [],
  );
  const deferredQuery = useDeferredValue(query);
  const params = useRouteParams();
  const highlightId = params.get("target");
  const [highlight, setHighlight] = useState<string | null>(highlightId);

  useEffect(() => {
    if (!highlightId) {
      setHighlight(null);
      return;
    }
    const located = targets.find((target) => target.id === highlightId);
    if (!located) {
      toast.error("这条请求记录里的调度目标已经不存在了");
      setHighlight(null);
      return;
    }
    setHighlight(highlightId);
    // 定位要真的能看见。三件事都会把这一行挡在 DOM 之外，必须一起清掉：
    //
    // 1. 卡片默认折叠——先展开这条目标所在的模型；
    // 2. 搜索词 / 分组筛选 / 「只看异常」——带过来的目标如果被筛掉，
    //    querySelector 找不到行，滚过去是一片空白，而横幅还在说"已定位到"，
    //    那是最糟的一种反馈：界面在撒谎；
    // 3. 因此这里直接把筛选复位，而不是只在高亮失败时报错。定位是一次
    //    明确的"带我去看那一条"的请求，暂时让位给它是合理的。
    setExpandedModels((current) =>
      current.has(located.logical_model_id)
        ? current
        : new Set(current).add(located.logical_model_id),
    );
    setQuery("");
    setGroupFilter("all");
    setOnlyIssues(false);
    // 筛选复位与展开都要先渲染一帧，行才会真的在 DOM 里。
    const scrollTimer = window.setTimeout(() => {
      document
        .querySelector(`tr[data-target-id="${highlightId}"]`)
        ?.scrollIntoView({ block: "center", behavior: "smooth" });
    }, 120);
    const clearTimer = window.setTimeout(() => setHighlight(null), 2600);
    return () => {
      window.clearTimeout(scrollTimer);
      window.clearTimeout(clearTimer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [highlightId, targets.length]);

  const entries = useMemo<ModelEntry[]>(() => {
    const accounts = new Map(data.accounts.map((account) => [account.id, account]));
    const groupsById = new Map(data.groups.map((group) => [group.id, group]));
    // O(T) 预先按 logical_model_id 建桶，避免 O(M × T) 反复扫描全量目标表。
    const targetsByModel = new Map<string, DispatchTarget[]>();
    for (const target of targets) {
      const bucket = targetsByModel.get(target.logical_model_id);
      if (bucket) bucket.push(target);
      else targetsByModel.set(target.logical_model_id, [target]);
    }

    const callPriceValue = (t: DispatchTarget): number | null => {
      if (t.effective_call_price != null) return Number.parseFloat(t.effective_call_price);
      if (t.effective_video_per_sec != null) return Number.parseFloat(t.effective_video_per_sec);
      return null;
    };

    return data.models
      .map((model) => {
        const group = groupsById.get(model.group_id);
        const raw = (targetsByModel.get(model.id) ?? [])
          .map<Omit<ResolvedTarget, "layer" | "share">>((target) => {
            const account = accounts.get(target.account_id);
            return {
              target,
              account,
              isBackup: target.is_backup ?? account?.is_backup ?? false,
            };
          })
          .sort((left, right) => {
            // 正常账号永远排在备用账号之前；同角色内按优先级降序。
            if (left.isBackup !== right.isBackup) {
              return left.isBackup ? 1 : -1;
            }
            if (right.target.priority !== left.target.priority) {
              return right.target.priority - left.target.priority;
            }
            if (intraSort === "call_price_asc" || intraSort === "call_price_desc") {
              const lp = callPriceValue(left.target);
              const rp = callPriceValue(right.target);
              if (lp !== null && rp !== null && lp !== rp) {
                return intraSort === "call_price_asc" ? lp - rp : rp - lp;
              }
              if (lp === null && rp !== null) return 1;
              if (lp !== null && rp === null) return -1;
            }
            const leftScore = left.target.score?.total ?? 0;
            const rightScore = right.target.score?.total ?? 0;
            return rightScore - leftScore;
          });

        // 正常层与备用层各自按优先级分层；预计分配由后端按调度器同一公式算好（§9.5）。
        const normalLayerPriorities = [
          ...new Set(raw.filter((item) => !item.isBackup).map((item) => item.target.priority)),
        ].sort((a, b) => b - a);
        const backupLayerPriorities = [
          ...new Set(raw.filter((item) => item.isBackup).map((item) => item.target.priority)),
        ].sort((a, b) => b - a);

        const resolved: ResolvedTarget[] = raw.map((item) => ({
          ...item,
          layer:
            (item.isBackup ? backupLayerPriorities : normalLayerPriorities).indexOf(
              item.target.priority,
            ) + 1,
          share: item.target.share,
        }));
        const aliases = [
          ...new Set(
            resolved
              .filter(
                ({ target, account }) =>
                  target.enabled &&
                  account?.enabled !== false &&
                  account?.hide_original !== true &&
                  target.upstream_model !== model.name,
              )
              .map(({ target }) => target.upstream_model),
          ),
        ].sort((a, b) => a.localeCompare(b, "zh-CN"));

        return {
          model,
          groupName: group?.name ?? model.group_id,
          groupCallPriceLimit: group?.call_price_limit ?? null,
          perCallLowestPriceFirst: group?.per_call_lowest_price_first ?? false,
          targets: resolved,
          aliases,
        };
      })
      .filter((entry) => entry.targets.length > 0);
  }, [data, targets, intraSort]);

  const handleClearTargetFaults = useCallback(
    async (target: DispatchTarget) => {
      try {
        const res = await api.clearTargetFaults(target.id);
        toast.success(res.notice);
        refreshSoon?.();
      } catch (err) {
        toast.error(err instanceof ApiError ? err.message : "清除冷却失败");
      }
    },
    [refreshSoon, toast],
  );

  const handleResetTargetPerf = useCallback(
    async (target: DispatchTarget) => {
      try {
        const res = await api.resetTargetPerf(target.id);
        toast.success(res.notice);
        refreshSoon?.();
      } catch (err) {
        toast.error(err instanceof ApiError ? err.message : "重置评分样本失败");
      }
    },
    [refreshSoon, toast],
  );

  const handleClearTargetSticky = useCallback(
    async (target: DispatchTarget) => {
      try {
        const res = await api.clearSticky({ target_id: target.id });
        toast.success(res.notice);
        refreshSoon?.();
      } catch (err) {
        toast.error(err instanceof ApiError ? err.message : "清空粘性绑定失败");
      }
    },
    [refreshSoon, toast],
  );

  const handleUpdateCallPriceLimit = useCallback(
    async (modelId: string, nextLimit: string | null) => {
      try {
        await api.updateLogicalModel(modelId, { call_price_limit: nextLimit });
        toast.success(
          nextLimit ? `已设置模型按次单价上限 ${nextLimit}` : "已清空模型按次单价上限，恢复继承分组设置",
        );
        refreshSoon?.();
      } catch (err) {
        toast.error(err instanceof ApiError ? err.message : "保存模型按次上限失败");
        throw err;
      }
    },
    [refreshSoon, toast],
  );

  const visible = useMemo(() => {
    const needle = deferredQuery.trim().toLowerCase();
    return entries.filter((entry) => {
      if (groupFilter !== "all" && entry.model.group_id !== groupFilter) return false;
      const hasPerCallTarget = entry.targets.some(
        ({ target }) =>
          target.effective_call_price != null ||
          target.effective_video_per_sec != null ||
          target.video_per_sec != null,
      );
      if (billingFilter === "per_call" && !hasPerCallTarget) return false;
      if (billingFilter === "multiplier" && hasPerCallTarget) return false;
      if (
        needle &&
        !entry.model.name.toLowerCase().includes(needle) &&
        !entry.aliases.some((alias) => alias.toLowerCase().includes(needle)) &&
        !entry.targets.some(
          ({ account, target }) =>
            account?.name.toLowerCase().includes(needle) ||
            target.upstream_model.toLowerCase().includes(needle),
        )
      ) {
        return false;
      }
      if (!onlyIssues) return true;
      return entry.targets.some(({ target, account }) => targetHasIssue(target, account));
    });
  }, [entries, groupFilter, billingFilter, onlyIssues, deferredQuery]);

  const targetTotal = useMemo(
    () => entries.reduce((sum, entry) => sum + entry.targets.length, 0),
    [entries],
  );
  const entriesByGroup = useMemo(() => {
    const map = new Map<string, ModelEntry[]>();
    for (const entry of visible) {
      const list = map.get(entry.model.group_id);
      if (list) list.push(entry);
      else map.set(entry.model.group_id, [entry]);
    }
    return map;
  }, [visible]);
  const visibleGroups = useMemo(
    () => data.groups.filter((group) => entriesByGroup.has(group.id)),
    [data.groups, entriesByGroup],
  );
  const allVisibleExpanded =
    visible.length > 0 && visible.every((entry) => expandedModels.has(entry.model.id));
  const toggleAllVisible = useCallback(() => {
    setExpandedModels((current) => {
      const next = new Set(current);
      if (allVisibleExpanded) {
        for (const entry of visible) next.delete(entry.model.id);
      } else {
        for (const entry of visible) next.add(entry.model.id);
      }
      return next;
    });
  }, [allVisibleExpanded, visible]);

  return (
    <>
      {highlight && (
        <div className="locate-banner">
          <span>
            已从请求记录定位到目标 <span className="mono">{highlight}</span>
          </span>
          <button
            type="button"
            className="link-button"
            onClick={() =>
              document
                .querySelector(`tr[data-target-id="${highlight}"]`)
                ?.scrollIntoView({ block: "center", behavior: "smooth" })
            }
          >
            再次定位
          </button>
          <span className="spacer" />
          <button type="button" className="link-button" onClick={() => setHighlight(null)}>
            关闭
          </button>
        </div>
      )}

      <section className="section">
        <div className="section-body">
        {targetTotal === 0 ? (
          <EmptyState
            icon={<IconRoute size={19} />}
            title="还没有可调度的模型"
            description={
              data.accounts.length === 0
                ? "先创建上游账号，再到「模型管理」获取模型。"
                : "到账号的「模型管理」获取并启用模型，这里就会自动出现目标。"
            }
            action={
              <Button
                variant="primary"
                icon={<IconSettings size={13} />}
                onClick={() => navigate("accounts")}
              >
                去账号模型管理
              </Button>
            }
          />
        ) : (
          <>
            <div className="toolbar">
              <div className="input-with-icon toolbar-search">
                <IconSearch size={14} />
                <input
                  className="input"
                  value={query}
                  placeholder="搜索模型名或账号名"
                  aria-label="搜索调度视图"
                  onChange={(event) => setQuery(event.target.value)}
                />
              </div>
              <select
                className="select toolbar-select"
                value={groupFilter}
                aria-label="按分组筛选"
                onChange={(event) => setGroupFilter(event.target.value)}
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
                onChange={(event) =>
                  setBillingFilter(event.target.value as "all" | "per_call" | "multiplier")
                }
              >
                <option value="all">全部计费</option>
                <option value="per_call">仅按次/视频</option>
                <option value="multiplier">仅按倍率</option>
              </select>
              <select
                className="select toolbar-select"
                value={intraSort}
                aria-label="层内展示排序"
                onChange={(event) =>
                  setIntraSort(
                    event.target.value as "default" | "call_price_asc" | "call_price_desc",
                  )
                }
              >
                <option value="default">默认（评分）</option>
                <option value="call_price_asc">按单次价从低到高</option>
                <option value="call_price_desc">按单次价从高到低</option>
              </select>
              <label className="filter-toggle">
                <input
                  type="checkbox"
                  checked={onlyIssues}
                  onChange={(event) => setOnlyIssues(event.target.checked)}
                />
                只看异常
              </label>
              <span className="toolbar-spacer" />
              {visible.length > 0 && (
                <Button
                  size="sm"
                  variant="ghost"
                  icon={
                    allVisibleExpanded ? (
                      <IconChevronsDownUp size={13} />
                    ) : (
                      <IconChevronsUpDown size={13} />
                    )
                  }
                  onClick={toggleAllVisible}
                >
                  {allVisibleExpanded ? "全部收起" : "全部展开"}
                </Button>
              )}
              <span className="toolbar-count tabular">
                {visible.length} / {entries.length} 个模型 · {targetTotal} 个目标
              </span>
              <Button
                size="sm"
                variant="secondary"
                icon={<IconSettings size={13} />}
                onClick={() => navigate("accounts")}
              >
                配置模型
              </Button>
            </div>

            {visible.length === 0 ? (
              <div className="table-empty">没有符合条件的模型</div>
            ) : (
              visibleGroups.map((group) => {
                const groupEntries = entriesByGroup.get(group.id) ?? [];
                const autoExpand = deferredQuery.trim().length > 0;
                return (
                  <section key={group.id} className="routing-group-block">
                    <header className="routing-group-head">
                      <span className="routing-group-mark" aria-hidden="true" />
                      <span className="routing-group-label">分组</span>
                      <span className="routing-group-name">{group.name}</span>
                      {group.per_call_lowest_price_first && (
                        <Badge tone="accent" title="该分组对按次模型开启了同层最低价严格优先">
                          按次最低价严格优先
                        </Badge>
                      )}
                      {group.call_price_limit != null && (
                        <Badge tone="info" title="分组级独立按次单价上限（模型级可覆盖）">
                          按次 ≤ {group.call_price_limit}
                        </Badge>
                      )}
                      <span className="text-faint">{groupEntries.length} 个模型</span>
                    </header>
                    <div className="routing-model-list">
                      {groupEntries.map((entry) => (
                        <ModelBlock
                          key={entry.model.id}
                          entry={entry}
                          highlight={highlight}
                          navigate={navigate}
                          expanded={autoExpand || expandedModels.has(entry.model.id)}
                          onToggle={toggleModel}
                          onClearFaults={handleClearTargetFaults}
                          onResetPerf={handleResetTargetPerf}
                          onClearSticky={handleClearTargetSticky}
                          onUpdateCallPriceLimit={handleUpdateCallPriceLimit}
                        />
                      ))}
                    </div>
                  </section>
                );
              })
            )}
          </>
        )}
        </div>
      </section>
    </>
  );
}

/**
 * 这一行是不是"异常"。
 *
 * **主动关闭不算异常**：停用的账号 / 目标是管理员按自己的意愿让它退出调度，
 * 不是需要处理的问题。把它算进卡片头部的"xx 个异常"，会让一张卡片永远挂着
 * 警示徽标，真正该看的冷却、倍率未知反而被淹掉（§6.5）。
 *
 * 上游下架（`missing_model`）不是主动关闭：目标虽然停用，但管理员得去处理。
 */
function targetHasIssue(target: DispatchTarget, account: Account | undefined): boolean {
  if (target.status === "missing_model") return true;
  if (!target.enabled || account?.enabled === false) return false;
  return (
    target.status !== "active" ||
    account?.multiplier_status !== "known" ||
    target.pause_reason !== null
  );
}

/**
 * 「首字 / 速度」两列的悬停说明（§6.5）。
 *
 * 这两个数是 EWMA，可信度取决于"哪一批请求"与"有多少条样本"。维度必须
 * 说出来：同一个账号的流式与非流式是两份互不相干的统计，分不清就会拿 A 批
 * 的样本去解释 B 批的体感。有效样本不足门槛时明说是冷的，评分也还没采信它。
 */
function statsHint(stats: TargetStatsSample | null): string | undefined {
  if (!stats) return undefined;
  const source = `${PROTOCOL_LABELS[stats.protocol]} · ${stats.streaming ? "流式" : "非流式"}`;
  const base = `来自 ${source} 的 ${stats.samples} 个样本`;
  return stats.warm
    ? base
    : `${base}，有效 ${stats.effective_samples.toFixed(1)} 条（门槛 ${stats.warm_threshold}）：只作参考，评分仍按中性分`;
}

const ModelBlock = memo(function ModelBlock({
  entry,
  highlight,
  navigate,
  expanded,
  onToggle,
  onClearFaults,
  onResetPerf,
  onClearSticky,
  onUpdateCallPriceLimit,
}: {
  entry: ModelEntry;
  highlight: string | null;
  navigate: (route: Route, params?: Record<string, string>) => void;
  /** 默认折叠；展开状态由父级统一持有，刷新数据不丢。 */
  expanded: boolean;
  onToggle: (modelId: string) => void;
  onClearFaults: (target: DispatchTarget) => void;
  onResetPerf: (target: DispatchTarget) => void;
  onClearSticky: (target: DispatchTarget) => void;
  onUpdateCallPriceLimit: (modelId: string, nextLimit: string | null) => Promise<void>;
}) {
  const { model, aliases, targets, groupCallPriceLimit, perCallLowestPriceFirst } = entry;
  const [editingLimit, setEditingLimit] = useState(false);
  const [limitDraft, setLimitDraft] = useState(model.call_price_limit ?? "");
  const [savingLimit, setSavingLimit] = useState(false);
  const limitDraftError = validateOptionalCallPrice(limitDraft);
  const effectiveCallLimit = model.effective_call_price_limit ?? model.call_price_limit ?? groupCallPriceLimit;
  const limitInherited = model.call_price_limit == null && groupCallPriceLimit != null;
  const saveLimit = async () => {
    if (limitDraftError || savingLimit) return;
    setSavingLimit(true);
    try {
      await onUpdateCallPriceLimit(model.id, limitDraft.trim() || null);
      setEditingLimit(false);
    } catch {
      // 错误已由父级 toast 提示，保留编辑框方便修正。
    } finally {
      setSavingLimit(false);
    }
  };
  const handleToggle = () => onToggle(model.id);
  const issueCount = targets.filter(({ target, account }) => targetHasIssue(target, account)).length;
  const isTargetActive = ({ target, account }: ResolvedTarget) =>
    target.enabled &&
    account?.enabled !== false &&
    (target.status === "active" || target.status === "multiplier_stale") &&
    target.pause_reason === null;
  const activeCount = targets.filter(isTargetActive).length;
  const normalTargets = targets.filter((item) => !item.isBackup);
  const backupTargets = targets.filter((item) => item.isBackup);
  const normalActiveCount = normalTargets.filter(isTargetActive).length;
  const backupActiveCount = backupTargets.filter(isTargetActive).length;
  const backupTakeover =
    normalTargets.length > 0 && normalActiveCount === 0 && backupActiveCount > 0;
  const backupActive = normalTargets.length === 0 || normalActiveCount === 0;

  const normalLayers = [...new Set(normalTargets.map((item) => item.layer))]
    .sort((a, b) => a - b)
    .map((layer) => ({
      key: `normal-${layer}`,
      isBackup: false,
      layer,
      priority: normalTargets.find((item) => item.layer === layer)?.target.priority ?? 0,
      targets: normalTargets.filter((item) => item.layer === layer),
    }));
  const backupLayers = [...new Set(backupTargets.map((item) => item.layer))]
    .sort((a, b) => a - b)
    .map((layer) => ({
      key: `backup-${layer}`,
      isBackup: true,
      layer,
      priority: backupTargets.find((item) => item.layer === layer)?.target.priority ?? 0,
      targets: backupTargets.filter((item) => item.layer === layer),
    }));
  const layers = [...normalLayers, ...backupLayers];
  const primaryLeader = (backupActive ? backupLayers[0] : normalLayers[0])?.targets[0];
  const pricePool = (backupActive ? backupTargets : normalTargets).filter(isTargetActive);
  const comparisonPool = pricePool.length > 0 ? pricePool : targets.filter((t) => t.target.enabled);
  const pricedInPool = comparisonPool
    .map((item) => item.target.effective_call_price)
    .filter((price): price is string => price != null);
  const modelHasCallPrice = targets.some(
    (item) =>
      item.target.effective_call_price != null || item.target.effective_video_per_sec != null,
  );
  const mixedCallPricing =
    pricedInPool.length > 0 && pricedInPool.length < comparisonPool.length;
  const callPriceRange = (() => {
    if (pricedInPool.length === 0) return null;
    let minStr = pricedInPool[0]!;
    let maxStr = pricedInPool[0]!;
    let minVal = Number.parseFloat(minStr);
    let maxVal = minVal;
    for (const raw of pricedInPool) {
      const val = Number.parseFloat(raw);
      if (val < minVal) {
        minVal = val;
        minStr = raw;
      }
      if (val > maxVal) {
        maxVal = val;
        maxStr = raw;
      }
    }
    return minStr === maxStr ? `${minStr}/次` : `${minStr} → ${maxStr}/次`;
  })();
  const busy = targets.reduce((sum, { target }) => sum + target.inflight, 0);
  const capped = targets.filter(
    ({ target }) => target.effective_limits.max_concurrency !== null,
  );
  const capacity = capped.reduce(
    (sum, { target }) => sum + (target.effective_limits.max_concurrency ?? 0),
    0,
  );
  const unlimited = targets.length - capped.length;

  return (
    <section className={`routing-model-block${expanded ? "" : " is-collapsed"}`}>
      <header
        className="routing-model-head"
        role="button"
        tabIndex={0}
        aria-expanded={expanded}
        title={expanded ? "收起这张卡片的账号明细" : "展开这张卡片看每个账号的评分与可用性"}
        onClick={handleToggle}
        onKeyDown={(event) => {
          if (event.key === "Enter" || event.key === " ") {
            event.preventDefault();
            handleToggle();
          }
        }}
      >
        <span
          className={"routing-model-chevron" + (expanded ? " is-open" : "")}
          aria-hidden="true"
        >
          <IconChevronDown size={15} />
        </span>
        <div className="routing-model-headline">
          <span className="routing-model-kicker">下游模型名</span>
          <span className="routing-model-name mono" title={model.name}>
            {model.name}
          </span>
          <Badge tone={model.listed ? "success" : "warn"}>
            {model.listed ? "已上架" : "未上架"}
          </Badge>
          {callPriceRange && (
            <Badge
              tone="accent"
              title="活跃目标的有效按次单价（基准按次价 × 有效倍率）区间"
            >
              按次 {callPriceRange}
            </Badge>
          )}
          {effectiveCallLimit && (
            <Badge
              tone="info"
              title={
                limitInherited
                  ? `继承分组按次单价上限 ${effectiveCallLimit}`
                  : `模型独立按次单价上限 ${effectiveCallLimit}`
              }
            >
              限价 ≤ {effectiveCallLimit}
              {limitInherited ? " (组)" : ""}
            </Badge>
          )}
          {mixedCallPricing && (
            <Badge
              tone="warn"
              title="部分目标按次计费、部分目标按倍率计费；可在账号模型管理中统一补充按次单价"
            >
              混合计费
            </Badge>
          )}
          {backupTakeover && <Badge tone="warn">备用接管</Badge>}
          {issueCount > 0 && <Badge tone="warn">{issueCount} 个异常</Badge>}
          {!expanded && primaryLeader?.account && primaryLeader.share > 0 && (
            <span className="text-faint" style={{ fontSize: 12 }}>
              {backupTakeover ? "备用接管" : "主力"} {primaryLeader.account.name} (
              {Math.round(primaryLeader.share * 100)}%)
            </span>
          )}
        </div>
        {aliases.length > 0 && (
          <div className="routing-model-alias-row">
            <span className="routing-model-kicker">下游也能用这些名字</span>
            {aliases.map((alias) => (
              <span key={alias} className="model-exposed-chip mono" title={`下游也可用：${alias}`}>
                {alias}
              </span>
            ))}
          </div>
        )}
        <div className="spacer" />
        <div className="routing-model-stats">
          <span className="routing-model-stat">
            <b>{activeCount}</b>
            <span>/{targets.length} 活跃</span>
          </span>
          {backupTargets.length > 0 && (
            <span className="routing-model-stat">
              <b>{backupTargets.length}</b>
              <span>备用</span>
            </span>
          )}
          <span className="routing-model-stat">
            <b>{layers.length}</b>
            <span>层</span>
          </span>
          <span
            className="routing-model-stat"
            title={
              "当前并发 = 已经发出上游、还没结束的请求数；分母是所有账号的并发上限之和" +
              (unlimited > 0 ? `，另有 ${unlimited} 个账号不限并发` : "")
            }
          >
            <b className={busy > 0 ? "is-busy" : undefined}>{busy}</b>
            <span>
              / {capped.length === 0 ? "∞" : capacity} 并发
              {unlimited > 0 && capped.length > 0 && ` +${unlimited} 不限`}
            </span>
          </span>
        </div>
      </header>

      {expanded && (
      <div className="routing-layers">
        <div
          className="row"
          style={{
            gap: 8,
            flexWrap: "wrap",
            padding: "8px 14px",
            borderBottom: "1px solid var(--border-subtle, var(--border))",
            fontSize: 12,
          }}
        >
          <span className="text-faint">模型按次单价上限：</span>
          {editingLimit ? (
            <>
              <input
                className="input mono"
                style={{ width: 140, height: 28 }}
                value={limitDraft}
                aria-label={`${model.name} 按次单价上限`}
                placeholder={groupCallPriceLimit ? `留空继承 ${groupCallPriceLimit}` : "留空不限"}
                onChange={(e) => setLimitDraft(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") void saveLimit();
                  if (e.key === "Escape") setEditingLimit(false);
                }}
              />
              <Button
                size="sm"
                variant="primary"
                disabled={savingLimit || !!limitDraftError}
                onClick={() => void saveLimit()}
              >
                {savingLimit ? "保存中…" : "保存"}
              </Button>
              <Button size="sm" variant="ghost" onClick={() => setEditingLimit(false)}>
                取消
              </Button>
              {limitDraftError && <span className="field-error">{limitDraftError}</span>}
            </>
          ) : (
            <>
              <span className="mono">
                {model.call_price_limit != null
                  ? model.call_price_limit
                  : groupCallPriceLimit != null
                    ? `${groupCallPriceLimit}（继承分组）`
                    : "不限"}
              </span>
              <Button
                size="sm"
                variant="ghost"
                onClick={() => {
                  setLimitDraft(model.call_price_limit ?? "");
                  setEditingLimit(true);
                }}
              >
                设置上限
              </Button>
            </>
          )}
          {perCallLowestPriceFirst && (
            <Badge tone="accent">同层按次最低价严格优先</Badge>
          )}
        </div>
        {layers.map((layer, index) => {
          const isPrimaryNormal = !layer.isBackup && index === 0;
          const isActiveBackup = layer.isBackup && backupActive;
          const layerLabel = layer.isBackup
            ? backupLayers.length > 1
              ? `备用第 ${layer.layer} 层`
              : "备用层"
            : `第 ${layer.layer} 层`;
          const headClass = layer.isBackup
            ? isActiveBackup
              ? "routing-layer-head is-backup-active"
              : "routing-layer-head is-backup"
            : `routing-layer-head${isPrimaryNormal ? " is-primary" : ""}`;
          return (
          <div className="routing-layer" key={layer.key}>
            <div className={headClass}>
              <span className="routing-layer-index">{layerLabel}</span>
              <span className="routing-layer-priority">账号优先级 {layer.priority}</span>
              {layer.isBackup && backupTakeover && layer.layer === 1 && (
                <Badge tone="warn">备用接管中</Badge>
              )}
              <span className="routing-layer-note">
                {layer.isBackup
                  ? backupTakeover
                    ? "所有正常账号当前不可用，流量已切换至备用层；正常账号恢复后自动切回（倍率超限仍禁止调用）"
                    : normalTargets.length === 0
                      ? "当前模型仅有备用账号，有效倍率不超限时按 Scoring v2 分配"
                      : "备用待命：日常不参与调度，仅当上方正常账号全部不可用时才会切换至此；正常账号恢复后自动切回（倍率超限仍禁止调用）"
                  : isPrimaryNormal
                    ? "日常流量都走这一层；同层按 Scoring v2（Softmax + UCB + 实时并发削峰）分配"
                    : "上一层全部不可用（停用 / 冷却 / 额度耗尽）时才会使用"}
              </span>
            </div>
            <div className="table-wrap">
              <table className="data routing-table" style={{ tableLayout: "fixed" }}>
                <colgroup>
                  <col style={{ width: "21%" }} />
                  <col style={{ width: "10%" }} />
                  <col style={{ width: "17%" }} />
                  <col style={{ width: "14%" }} />
                  <col style={{ width: "14%" }} />
                  <col style={{ width: "10%" }} />
                  <col style={{ width: "10%" }} />
                  <col style={{ width: "4%" }} />
                </colgroup>
                <thead>
                  <tr>
                    <th>上游账号 / 上游模型名</th>
                    <th>{modelHasCallPrice ? "有效单价 / 倍率" : "有效倍率"}</th>
                    <th>综合评分</th>
                    <th>可用性 / 诊断</th>
                    <th>延迟 / 速度 / 缓存</th>
                    <th title="当前并发（目标 / 账号总在途）/ 并发上限；下面一行是 RPM / TPM 限制">并发</th>
                    <th title="Scoring v2 实时期望占比：平移不变 Softmax exp(10·Δs) + UCB 冷启动 + 实时在途并发阻尼；悬停可对比阻尼前理论份额。">
                      预计分配
                    </th>
                    <th aria-label="操作" />
                  </tr>
                </thead>
                <tbody>
                  {layer.targets.map(({ target, account, share }) => {
                    const score = target.score;
                    const contrib = score?.effective_contribution ?? score?.contribution;
                    const damping = score?.inflight_damping ?? 1;
                    const baseShare = target.base_share ?? share;
                    const hasDampingShift =
                      damping < 0.98 && Math.abs(baseShare - share) >= 0.015;
                    const latencyIsTotal =
                      score?.latency_mode === "total" ||
                      (target.first_token_ms == null && target.total_ms != null);
                    const latencyMs = latencyIsTotal
                      ? (target.total_ms ?? target.first_token_ms)
                      : (target.first_token_ms ?? target.total_ms);
                    const latencyDev = latencyIsTotal
                      ? score?.total_dev_ms
                      : score?.first_token_dev_ms;
                    const hasFault =
                      target.status === "cooldown" ||
                      target.status === "half_open" ||
                      (target.consecutive_failures ?? 0) > 0 ||
                      target.last_error_code != null;

                    return (
                    <tr
                      key={target.id}
                      data-target-id={target.id}
                      className={highlight === target.id ? "is-highlighted" : undefined}
                    >
                      <td title={`${account?.name ?? "账号已删除"} / ${target.upstream_model}`}>
                        <div className="routing-account-cell">
                          <div className="row" style={{ gap: 5, minWidth: 0 }}>
                            {account ? (
                              <button
                                type="button"
                                className="link-button routing-account-name cell-truncate"
                                title={`打开「${account.name}」的模型管理`}
                                onClick={() =>
                                  navigate("accounts", { account: account.id, manage: "1" })
                                }
                              >
                                {account.name}
                              </button>
                            ) : (
                              <span className="routing-account-name">账号已删除</span>
                            )}
                            {layer.isBackup && (
                              <Badge tone="info" title="分组备用账号">
                                备用
                              </Badge>
                            )}
                          </div>
                          <span
                            className="routing-upstream-model mono cell-truncate"
                            title={`上游模型名：${target.upstream_model}`}
                          >
                            {target.upstream_model}
                          </span>
                          {target.effective_media_capabilities != null && (
                            <span
                              className="text-faint"
                              style={{ fontSize: 10.5 }}
                              title={formatMediaCapabilitiesTitle(
                                target.effective_media_capabilities,
                                target.media_capabilities != null
                                  ? "生效媒体能力（模型独立覆盖）"
                                  : "生效媒体能力（继承账号级）",
                              )}
                            >
                              {target.effective_media_capabilities.length > 0
                                ? `媒体能力 ${target.effective_media_capabilities.length} 项`
                                : "媒体能力（空）"}
                              {target.media_capabilities != null ? " · 覆盖" : ""}
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="mono">
                        {target.effective_call_price != null ? (
                          <div className="stack" style={{ gap: 2 }}>
                            <span className="cell-strong">{target.effective_call_price}/次</span>
                            <span
                              className="text-faint"
                              style={{ fontSize: 11 }}
                              title={
                                target.call_price_source === "manual"
                                  ? `手动按次基准价 ${target.base_call_price ?? ""} × 有效倍率 ${account?.effective_multiplier ?? "1"}`
                                  : `上游 API 按次基准价 ${target.base_call_price ?? ""} × 有效倍率 ${account?.effective_multiplier ?? "1"}`
                              }
                            >
                              {target.base_call_price &&
                              target.base_call_price !== target.effective_call_price
                                ? `${target.base_call_price}×${account?.effective_multiplier ?? "1"}`
                                : `倍率 ${account?.effective_multiplier ?? "—"}`}
                              {target.call_price_source
                                ? ` · ${target.call_price_source === "manual" ? "手动" : "API"}`
                                : ""}
                            </span>
                            {target.call_price_tiers &&
                              Object.keys(target.call_price_tiers).length > 0 && (
                                <span className="text-faint" style={{ fontSize: 10 }}>
                                  {Object.entries(target.call_price_tiers)
                                    .map(([tier, price]) => `${tier}: ${price}`)
                                    .join(" · ")}
                                </span>
                              )}
                            {(target.downstream_call_price != null ||
                              (target.downstream_call_price_tiers &&
                                Object.keys(target.downstream_call_price_tiers).length > 0)) && (
                              <span
                                className="text-faint"
                                style={{ fontSize: 10 }}
                                title="已从下游 Sub2API 自动拉取并对比的模型生效售价"
                              >
                                下游{" "}
                                {target.downstream_call_price != null
                                  ? `${target.downstream_call_price}/次`
                                  : Object.entries(target.downstream_call_price_tiers ?? {})
                                      .map(([tier, price]) => `${tier}: ${price}`)
                                      .join(" · ")}
                                {target.downstream_call_price != null &&
                                target.downstream_call_price_tiers &&
                                Object.keys(target.downstream_call_price_tiers).length > 0
                                  ? ` (${Object.entries(target.downstream_call_price_tiers)
                                      .map(([tier, price]) => `${tier}:${price}`)
                                      .join(" ")})`
                                  : ""}
                              </span>
                            )}
                          </div>
                        ) : target.effective_video_per_sec != null ? (
                          <div className="stack" style={{ gap: 2 }}>
                            <span className="cell-strong">{target.effective_video_per_sec}/秒</span>
                            <span className="text-faint" style={{ fontSize: 11 }}>
                              视频 · 倍率 {account?.effective_multiplier ?? "—"}
                            </span>
                            {target.video_price_tiers &&
                              Object.keys(target.video_price_tiers).length > 0 && (
                                <span className="text-faint" style={{ fontSize: 10 }}>
                                  {Object.entries(target.video_price_tiers)
                                    .map(([tier, price]) => `${tier}: ${price}`)
                                    .join(" · ")}
                                </span>
                              )}
                            {(target.downstream_video_per_sec != null ||
                              (target.downstream_video_price_tiers &&
                                Object.keys(target.downstream_video_price_tiers).length > 0) ||
                              target.downstream_call_price != null ||
                              (target.downstream_call_price_tiers &&
                                Object.keys(target.downstream_call_price_tiers).length > 0)) && (
                              <span
                                className="text-faint"
                                style={{ fontSize: 10 }}
                                title="已从下游 Sub2API 自动拉取的生效/参考售价"
                              >
                                下游{" "}
                                {target.downstream_video_per_sec != null
                                  ? `${target.downstream_video_per_sec}/秒${
                                      target.downstream_video_price_tiers &&
                                      Object.keys(target.downstream_video_price_tiers).length > 0
                                        ? ` (${Object.entries(target.downstream_video_price_tiers)
                                            .map(([tier, price]) => `${tier}:${price}`)
                                            .join(" ")})`
                                        : ""
                                    }`
                                  : target.downstream_video_price_tiers &&
                                      Object.keys(target.downstream_video_price_tiers).length > 0
                                    ? Object.entries(target.downstream_video_price_tiers)
                                        .map(([tier, price]) => `${tier}: ${price}`)
                                        .join(" · ")
                                    : target.downstream_call_price != null
                                      ? `${target.downstream_call_price}/次${
                                          target.downstream_call_price_tiers &&
                                          Object.keys(target.downstream_call_price_tiers).length > 0
                                            ? ` (${Object.entries(
                                                target.downstream_call_price_tiers,
                                              )
                                                .map(([tier, price]) => `${tier}:${price}`)
                                                .join(" ")})`
                                            : ""
                                        }`
                                      : Object.entries(target.downstream_call_price_tiers ?? {})
                                          .map(([tier, price]) => `${tier}: ${price}`)
                                          .join(" · ")}
                              </span>
                            )}
                          </div>
                        ) : target.effective_input_price != null ||
                          target.effective_output_price != null ? (
                          <div className="stack" style={{ gap: 2 }}>
                            <span
                              className="cell-strong"
                              title={`上游折后实付价（USD/MTok）：入 $${target.effective_input_price ?? "—"} / 出 $${target.effective_output_price ?? "—"}${
                                target.effective_cache_read_price != null
                                  ? ` / 缓读 $${target.effective_cache_read_price}`
                                  : ""
                              }${
                                target.effective_cache_write_price != null
                                  ? ` / 缓写 $${target.effective_cache_write_price}`
                                  : ""
                              }`}
                            >
                              入 ${target.effective_input_price ?? "—"} / 出 $
                              {target.effective_output_price ?? "—"}
                            </span>
                            {(target.effective_cache_read_price != null ||
                              target.effective_cache_write_price != null) && (
                              <span className="text-faint" style={{ fontSize: 10 }}>
                                {[
                                  target.effective_cache_read_price != null
                                    ? `缓读 $${target.effective_cache_read_price}`
                                    : null,
                                  target.effective_cache_write_price != null
                                    ? `缓写 $${target.effective_cache_write_price}`
                                    : null,
                                ]
                                  .filter(Boolean)
                                  .join(" · ")}
                              </span>
                            )}
                            <span className="text-faint" style={{ fontSize: 10.5 }}>
                              基准 {target.base_input_price ?? "—"}/{target.base_output_price ?? "—"} ×{" "}
                              {account?.effective_multiplier ?? "1"}
                              {target.token_price_source === "manual" ? " · 手动" : " · API"}
                            </span>
                            {(target.downstream_input_price != null ||
                              target.downstream_output_price != null) && (
                              <span
                                className="text-faint"
                                style={{ fontSize: 10 }}
                                title="已从下游 Sub2API 自动拉取并对比的折后售价（USD/MTok）"
                              >
                                下游 入 ${target.downstream_input_price ?? "—"} / 出 $
                                {target.downstream_output_price ?? "—"}
                                {target.downstream_cache_read_price != null
                                  ? ` · 缓读 $${target.downstream_cache_read_price}`
                                  : ""}
                                {target.downstream_cache_write_price != null
                                  ? ` · 缓写 $${target.downstream_cache_write_price}`
                                  : ""}
                              </span>
                            )}
                          </div>
                        ) : (
                          <div className="stack" style={{ gap: 2 }}>
                            <span>{account?.effective_multiplier ?? "—"}</span>
                            {(target.downstream_input_price != null ||
                              target.downstream_output_price != null) && (
                              <span className="text-faint" style={{ fontSize: 10 }}>
                                下游 入 ${target.downstream_input_price ?? "—"} / 出 $
                                {target.downstream_output_price ?? "—"}
                              </span>
                            )}
                          </div>
                        )}
                      </td>
                      <td>
                        {score ? (
                          <span className="row" style={{ gap: 4 }}>
                            <ScoreMeter score={score} />
                            <InfoTip label={`查看「${account?.name ?? ""}」的 Scoring v2 评分明细`}>
                              <span className="stack" style={{ gap: 4 }}>
                                <span>
                                  {score.pricing_basis === "per_call" ? (
                                    <>
                                      按次价格 {score.multiplier.toFixed(2)}（贡献{" "}
                                      {(contrib?.multiplier ?? 0).toFixed(3)} ·{" "}
                                      {score.has_call_price_limit
                                        ? "双基准：上限余量与同层比价各半"
                                        : "按同层最便宜有效单次价相对比值"}
                                      ）
                                    </>
                                  ) : (
                                    <>
                                      倍率 {score.multiplier.toFixed(2)}（贡献{" "}
                                      {(contrib?.multiplier ?? 0).toFixed(3)} · 上限余量与同层比价各半）
                                    </>
                                  )}
                                </span>
                                <span>
                                  可靠性 {score.reliability.toFixed(2)}（贡献{" "}
                                  {(contrib?.reliability ?? 0).toFixed(3)}）
                                </span>
                                <span>
                                  缓存 {score.cache_hit.toFixed(2)}（贡献{" "}
                                  {(contrib?.cache_hit ?? 0).toFixed(3)}
                                  {score.active_dimensions?.cache_hit === false ? " · 未激活" : ""}）
                                </span>
                                <span>
                                  吞吐 {score.throughput.toFixed(2)}（贡献{" "}
                                  {(contrib?.throughput ?? 0).toFixed(3)}
                                  {score.active_dimensions?.throughput === false ? " · 未激活" : ""}）
                                </span>
                                <span>
                                  {score.latency_mode === "total" ? "总耗时" : "首字"}{" "}
                                  {score.first_token.toFixed(2)}（贡献{" "}
                                  {(contrib?.first_token ?? 0).toFixed(3)}
                                  {score.active_dimensions?.latency === false ? " · 未激活" : ""}）
                                </span>
                                {(score.reliability_gate ?? 1) < 0.999 && (
                                  <span>
                                    可靠度软门控：×{(score.reliability_gate ?? 1).toFixed(2)}
                                  </span>
                                )}
                                {(score.stale_penalty ?? 1) < 0.999 && (
                                  <span>
                                    倍率过期降权：×{(score.stale_penalty ?? 1).toFixed(2)}
                                  </span>
                                )}
                                <span>
                                  权重：Softmax {(score.core_weight ?? 0).toFixed(3)} + 探索{" "}
                                  {score.exploration.toFixed(3)}
                                  {damping < 0.999 ? ` × 并发阻尼 ${damping.toFixed(2)}` : ""}
                                </span>
                                <span>
                                  样本：总有效 {score.effective_samples.toFixed(1)} / 成功性能{" "}
                                  {(score.effective_perf_samples ?? score.effective_samples).toFixed(1)}{" "}
                                  （门槛 {score.warm_threshold}）
                                </span>
                              </span>
                            </InfoTip>
                          </span>
                        ) : (
                          <span className="text-faint">—</span>
                        )}
                      </td>
                      <td>
                        <TargetStatusBadge target={target} account={account} />
                        {target.pause_reason && (
                          <div className="text-faint" style={{ fontSize: 11, marginTop: 2 }}>
                            {target.pause_reason}
                          </div>
                        )}
                        {target.price_block_reason &&
                          target.price_block_reason !== target.pause_reason && (
                            <div className="text-faint" style={{ fontSize: 11, marginTop: 2 }}>
                              {target.price_block_reason}
                            </div>
                          )}
                        {target.tier_risk_notice && (
                          <div
                            style={{
                              fontSize: 11,
                              marginTop: 2,
                              color: "var(--warn, var(--warning, #d97706))",
                            }}
                          >
                            {target.tier_risk_notice}
                          </div>
                        )}
                        {(target.last_upstream_status != null || target.last_error_code) && (
                          <div
                            className="text-faint mono"
                            style={{ fontSize: 11, marginTop: 2 }}
                            title="熔断器记录的最近故障原因"
                          >
                            {target.last_upstream_status != null
                              ? `HTTP ${target.last_upstream_status}`
                              : target.last_error_code}
                            {(target.cooldown_level ?? 0) > 0
                              ? ` · Lv.${target.cooldown_level}`
                              : (target.consecutive_failures ?? 0) > 0
                                ? ` · 连败 ${target.consecutive_failures}`
                                : ""}
                          </div>
                        )}
                      </td>
                      <td
                        className="mono cell-dim"
                        style={{ fontSize: 12 }}
                        title={statsHint(target.stats)}
                      >
                        {latencyMs == null && target.output_tps == null && target.cache_hit_rate == null ? (
                          "—"
                        ) : (
                          <>
                            {latencyMs != null && (
                              <div>
                                {latencyIsTotal ? "总 " : ""}
                                {latencyMs >= 1000
                                  ? `${(latencyMs / 1000).toFixed(1)}s`
                                  : `${Math.round(latencyMs)} ms`}
                                {latencyDev != null && latencyDev >= 20 && (
                                  <span className="text-faint" style={{ fontSize: 10 }}>
                                    {" "}
                                    ±
                                    {latencyDev >= 1000
                                      ? `${(latencyDev / 1000).toFixed(1)}s`
                                      : `${Math.round(latencyDev)}`}
                                  </span>
                                )}
                              </div>
                            )}
                            <div className="text-faint" style={{ fontSize: 11 }}>
                              {target.output_tps != null
                                ? `${target.output_tps.toFixed(1)} tok/s`
                                : "—"}
                              {target.cache_hit_rate != null && (
                                <span> · 缓 {Math.round(target.cache_hit_rate * 100)}%</span>
                              )}
                            </div>
                          </>
                        )}
                        {target.stats && !target.stats.warm && (
                          <div className="text-faint" style={{ fontSize: 11 }}>
                            有效样本 {target.stats.effective_samples.toFixed(1)}/
                            {target.stats.warm_threshold}
                          </div>
                        )}
                      </td>
                      <td className="mono cell-dim" style={{ fontSize: 12 }}>
                        <div
                          title={
                            "当前目标并发 / 并发上限" +
                            ((target.account_inflight ?? 0) > target.inflight
                              ? `（所属账号跨模型总在途 ${target.account_inflight}）`
                              : "")
                          }
                        >
                          <span className={target.inflight > 0 ? "is-busy" : undefined}>
                            {target.inflight}
                          </span>
                          /{formatConcurrencyLimit(target.effective_limits)}
                          {(target.account_inflight ?? 0) > target.inflight && (
                            <span className="text-faint" style={{ fontSize: 10 }}>
                              {" "}
                              (号{target.account_inflight})
                            </span>
                          )}
                        </div>
                        <div className="text-faint" style={{ fontSize: 11 }}>
                          {formatLimits(target.effective_limits)}
                        </div>
                      </td>
                      <td
                        className="tabular"
                        title={
                          layer.isBackup && !backupActive
                            ? share > 0
                              ? `正常账号可用时待命不参与分配；接管后层内预计占 ${Math.round(share * 100)}%`
                              : "正常账号可用时待命；当前目标不可用"
                            : hasDampingShift
                              ? `实时分配 ${Math.round(share * 100)}%（阻尼前理论 ${Math.round(baseShare * 100)}%，并发阻尼 ×${damping.toFixed(2)}）`
                              : undefined
                        }
                      >
                        {layer.isBackup && !backupActive ? (
                          <div className="stack" style={{ gap: 2 }}>
                            <span className="text-faint" style={{ fontSize: 12 }}>
                              待命
                            </span>
                            {share > 0 && (
                              <span className="text-faint" style={{ fontSize: 10 }}>
                                接管 {Math.round(share * 100)}%
                              </span>
                            )}
                          </div>
                        ) : (
                          <>
                            <div className="share-cell">
                              <span>{Math.round(share * 100)}%</span>
                              <span className="share-bar" aria-hidden="true">
                                <i style={{ width: `${Math.max(0, Math.min(100, share * 100))}%` }} />
                              </span>
                            </div>
                            {hasDampingShift && (
                              <div className="text-faint" style={{ fontSize: 10, marginTop: 2 }}>
                                原 {Math.round(baseShare * 100)}% · 削峰
                              </div>
                            )}
                          </>
                        )}
                      </td>
                      <td style={{ textAlign: "right" }}>
                        <Menu
                          label={`目标操作：${account?.name ?? target.id}`}
                          items={[
                            {
                              label: "查看该目标请求",
                              onSelect: () => navigate("requests", { target_id: target.id }),
                            },
                            ...(hasFault
                              ? [
                                  {
                                    label: "清除冷却 / 熔断",
                                    onSelect: () => onClearFaults(target),
                                  },
                                ]
                              : []),
                            ...((score?.samples ?? 0) > 0
                              ? [
                                  {
                                    label: "重置评分样本",
                                    onSelect: () => onResetPerf(target),
                                  },
                                ]
                              : []),
                            {
                              label: "清空此目标粘性",
                              onSelect: () => onClearSticky(target),
                            },
                          ]}
                        />
                      </td>
                    </tr>
                  );
                  })}
                </tbody>
              </table>
            </div>
          </div>
          );
        })}
      </div>
      )}
    </section>
  );
});

/** 并发上限的展示形式：未设置时是"不限"，用 ∞ 表示（§17.1）。 */
function formatConcurrencyLimit(limits: Limits): string {
  return limits.max_concurrency === null ? "∞" : String(limits.max_concurrency);
}

function TargetStatusBadge({
  target,
  account,
}: {
  target: DispatchTarget;
  account?: Account;
}) {
  // 上游已下架必须在 !target.enabled 之前判断，避免被误标成主动"停用"。
  if (target.status === "missing_model") {
    return (
      <Badge tone="warn" dot>
        {TARGET_STATUS_LABELS.missing_model}
      </Badge>
    );
  }
  if (!target.enabled || account?.enabled === false || target.status === "disabled") {
    return (
      <Badge tone="neutral" dot>
        停用
      </Badge>
    );
  }
  if (
    target.status === "multiplier_unknown" ||
    (account && account.multiplier_status === "multiplier_unknown")
  ) {
    return (
      <Badge tone="danger" dot>
        倍率未知
      </Badge>
    );
  }
  switch (target.status) {
    case "active":
      return (
        <Badge tone={account?.multiplier_status === "multiplier_stale" ? "warn" : "success"} dot>
          {account?.multiplier_status === "multiplier_stale" ? "可用 · 倍率过期" : "可用"}
        </Badge>
      );
    case "multiplier_stale":
      return (
        <Badge tone="warn" dot>
          可用 · 倍率过期
        </Badge>
      );
    case "multiplier_exceeded":
      return (
        <Badge tone="warn" dot>
          {TARGET_STATUS_LABELS.multiplier_exceeded}
        </Badge>
      );
    case "call_price_exceeded":
      return (
        <Badge tone="warn" dot>
          {TARGET_STATUS_LABELS.call_price_exceeded}
        </Badge>
      );
    case "downstream_price_exceeded":
      return (
        <Badge tone="warn" dot>
          {TARGET_STATUS_LABELS.downstream_price_exceeded}
        </Badge>
      );
    case "downstream_missing_price":
      return (
        <Badge tone="danger" dot>
          {TARGET_STATUS_LABELS.downstream_missing_price}
        </Badge>
      );
    case "cooldown":
      return (
        <Badge tone="warn" dot>
          冷却中{target.cooldown_secs !== null ? ` · ${target.cooldown_secs}s` : ""}
        </Badge>
      );
    case "half_open":
      return (
        <Badge tone="info" dot>
          {TARGET_STATUS_LABELS.half_open}
        </Badge>
      );
    case "no_key":
    case "quota_exhausted":
    case "key_invalid":
      return (
        <Badge tone="danger" dot>
          {TARGET_STATUS_LABELS[target.status]}
        </Badge>
      );
    default:
      return (
        <Badge tone="neutral" dot>
          {TARGET_STATUS_LABELS[target.status] ?? target.status}
        </Badge>
      );
  }
}
