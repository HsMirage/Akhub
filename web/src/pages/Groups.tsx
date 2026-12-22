/** 分组：调度硬边界，签发下游 Key。 */
import { useEffect, useMemo, useState } from "react";
import { api } from "../lib/api";
import type { Group, GroupAlert, KeyReveal, SchedulingWeights } from "../lib/types";
import { validateMultiplier, validateOptionalCallPrice } from "../lib/format";
import type { Data, DataPatch } from "../lib/store";
import {
  Badge,
  Button,
  ConfirmDialog,
  CopyButton,
  Drawer,
  EmptyState,
  Field,
  FormSection,
  InfoTip,
  Modal,
  useToast,
} from "../components/ui";
import {
  IconDownload,
  IconKey,
  IconPlus,
  IconRefresh,
  IconSearch,
  IconTrash,
} from "../components/Icons";

/**
 * 分组行内的告警（§6.3）。
 *
 * 只显示这个分组自己的问题：账号硬停、倍率过期/未知、目标不可用、模型列表为空。
 * 没有告警时给一个明确的"正常"，避免留白让人以为没加载出来。
 */
function GroupAlerts({ alerts }: { alerts: GroupAlert[] }) {
  const [expanded, setExpanded] = useState(false);
  if (alerts.length === 0) {
    return (
      <Badge tone="success" dot>
        正常
      </Badge>
    );
  }
  // 最严重的排前面：一行里能看到的内容有限，先让人看到"新请求会失败"的那种。
  const sorted = [...alerts].sort((a, b) =>
    a.level === b.level ? 0 : a.level === "danger" ? -1 : 1,
  );
  const visible = expanded ? sorted : sorted.slice(0, 2);
  return (
    <div className="group-alerts">
      {visible.map((alert, index) => (
        <Badge key={index} tone={alert.level === "danger" ? "danger" : "warn"} dot>
          {alert.text}
        </Badge>
      ))}
      {sorted.length > 2 && (
        <button
          type="button"
          className="link-button"
          aria-expanded={expanded}
          onClick={() => setExpanded((current) => !current)}
        >
          {expanded ? "收起" : `还有 ${sorted.length - 2} 条`}
        </button>
      )}
    </div>
  );
}

export function Groups({
  data,
  patch,
  refreshSoon,
}: {
  data: Data;
  refresh?: () => Promise<unknown>;
  patch?: DataPatch;
  refreshSoon: () => void;
}) {
  const toast = useToast();
  const [editing, setEditing] = useState<Group | "new" | null>(null);
  const [reveal, setReveal] = useState<KeyReveal | null>(null);
  const [query, setQuery] = useState("");
  const [onlyAlerts, setOnlyAlerts] = useState(false);
  const [confirm, setConfirm] = useState<
    { kind: "delete" | "regenerate"; group: Group } | null
  >(null);

  const backupAccountsByGroup = useMemo(() => {
    const map = new Map<string, string[]>();
    for (const account of data.accounts) {
      if (!account.is_backup || account.group_id === null) continue;
      const list = map.get(account.group_id);
      if (list) list.push(account.name);
      else map.set(account.group_id, [account.name]);
    }
    return map;
  }, [data.accounts]);

  const filteredGroups = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return data.groups.filter((group) => {
      if (onlyAlerts && group.alerts.length === 0) return false;
      if (!needle) return true;
      return (
        group.name.toLowerCase().includes(needle) ||
        group.key_prefix.toLowerCase().includes(needle)
      );
    });
  }, [data.groups, onlyAlerts, query]);

  const run = async (action: () => Promise<void>, success: string) => {
    try {
      await action();
      // 写已经成功：提示立刻出现，列表在后台补齐（不再等一轮全量刷新）。
      refreshSoon();
      toast.success(success);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "操作失败");
    }
  };

  return (
    <>
      <section className="section">
        <header className="section-head">
          <span className="section-desc">分组之间不共享账号、Key 与调度 · 支持独立倍率上限、调度权重与队列边界</span>
          <div className="section-actions">
            <Button size="sm" variant="primary" icon={<IconPlus />} onClick={() => setEditing("new")}>
              新建分组
            </Button>
          </div>
        </header>
        <div className="section-body">
        {data.groups.length === 0 ? (
          <EmptyState
            icon={<IconKey size={19} />}
            title="还没有分组"
            description="分组持有下游 Key、倍率上限与调度权重。一个人用一个分组就够。"
            action={
              <Button variant="primary" icon={<IconPlus />} onClick={() => setEditing("new")}>
                新建分组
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
                  placeholder="按名称或 Key 前缀搜索"
                  aria-label="搜索分组"
                  onChange={(event) => setQuery(event.target.value)}
                />
              </div>
              <label className="filter-toggle">
                <input
                  type="checkbox"
                  checked={onlyAlerts}
                  onChange={(event) => setOnlyAlerts(event.target.checked)}
                />
                只看有告警
              </label>
              <span className="toolbar-spacer" />
              <span className="toolbar-count tabular">
                {filteredGroups.length}/{data.groups.length} 个分组
              </span>
            </div>
            <div className="table-wrap" style={{ marginTop: "var(--space-2)" }}>
              <table className="data">
                <thead>
                  <tr>
                    <th>名称</th>
                    <th>下游 Key</th>
                    <th>倍率上限</th>
                    <th>调度权重</th>
                    <th>队列容量</th>
                    <th>最长等待</th>
                    <th>降级</th>
                    <th>模型 / 目标</th>
                    <th>告警</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {filteredGroups.length === 0 ? (
                    <tr>
                      <td colSpan={10} className="table-empty-cell">
                        没有符合条件的分组
                      </td>
                    </tr>
                  ) : (
                    filteredGroups.map((group) => {
                      const backupNames = backupAccountsByGroup.get(group.id) ?? [];
                      return (
                      <tr key={group.id}>
                        <td className="cell-strong">
                          <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>
                            <span>{group.name}</span>
                            {backupNames.length > 0 && (
                              <Badge
                                tone="info"
                                title={`备用账号：${backupNames.join("、")}`}
                              >
                                {backupNames.length} 备用
                              </Badge>
                            )}
                          </div>
                        </td>
                        <td className="mono cell-dim">{group.key_prefix}…</td>
                        <td className="mono">
                          <div>{group.multiplier_limit}</div>
                          {group.call_price_limit != null && (
                            <div className="text-faint" style={{ fontSize: 11 }}>
                              按次 ≤ {group.call_price_limit}
                            </div>
                          )}
                          {group.per_call_lowest_price_first && (
                            <div className="text-faint" style={{ fontSize: 11 }}>
                              按次最低优先
                            </div>
                          )}
                          {group.enforce_downstream_price === false ? (
                            <div className="text-faint" style={{ fontSize: 11 }}>
                              下游门控已关
                            </div>
                          ) : group.downstream_rate_multiplier !== null ? (
                            <div className="text-faint" style={{ fontSize: 11 }}>
                              {group.downstream_rate_multiplier === group.multiplier_limit
                                ? "自动同步自 Sub2API"
                                : `自动同步 · 下游 ${group.downstream_rate_multiplier}`}
                            </div>
                          ) : null}
                        </td>
                        <td>
                          <div
                            className="weights-mini"
                            title={WEIGHT_FIELDS.map(
                              ({ key, label }) => `${label} ${group.weights[key]}`,
                            ).join(" / ")}
                          >
                            {WEIGHT_FIELDS.map(({ key, label }) => (
                              <span
                                key={key}
                                className="weights-mini-bar"
                                title={`${label} ${group.weights[key]}`}
                              >
                                <i
                                  style={{
                                    height: `${Math.max(2, Math.min(100, group.weights[key]))}%`,
                                  }}
                                />
                              </span>
                            ))}
                          </div>
                          <div className="text-faint" style={{ fontSize: 11 }}>
                            {WEIGHT_FIELDS.map(({ key }) => group.weights[key]).join("·")}
                          </div>
                        </td>
                        <td className="cell-dim">
                          {group.queue_capacity === 4294967295 ? "不限" : group.queue_capacity}
                        </td>
                        <td className="mono tabular">
                          {group.max_wait_secs === 0 ? "跟随总超时" : `${group.max_wait_secs}s`}
                        </td>
                        <td>
                          <Badge tone={group.allow_degrade ? "neutral" : "warn"}>
                            {group.allow_degrade ? "允许" : "禁止"}
                          </Badge>
                        </td>
                        <td>
                          <Badge tone={group.dispatch_targets > 0 ? "success" : "neutral"}>
                            {group.logical_models} / {group.dispatch_targets}
                          </Badge>
                        </td>
                        <td>
                          <GroupAlerts alerts={group.alerts} />
                        </td>
                        <td>
                          <div className="cell-actions">
                            <Button size="sm" onClick={() => setEditing(group)}>
                              编辑
                            </Button>
                            <Button
                              size="sm"
                              icon={<IconRefresh size={13} />}
                              title="重新生成下游 Key"
                              aria-label={`重新生成「${group.name}」的下游 Key`}
                              onClick={() => setConfirm({ kind: "regenerate", group })}
                            />
                            <Button
                              size="sm"
                              variant="danger"
                              icon={<IconTrash size={13} />}
                              title="删除分组"
                              aria-label={`删除分组「${group.name}」`}
                              onClick={() => setConfirm({ kind: "delete", group })}
                            />
                          </div>
                        </td>
                      </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </>
        )}
        </div>
      </section>

      <GroupDrawer
        key={editing === "new" ? "new" : (editing?.id ?? "closed")}
        group={editing === "new" ? null : editing}
        existingGroups={data.groups}
        open={editing !== null}
        onClose={() => setEditing(null)}
        onSaved={async (created) => {
          setEditing(null);
          if (created) {
            patch?.((current) => ({
              ...current,
              groups: [...current.groups, created.group],
            }));
            setReveal(created);
          }
          refreshSoon();
        }}
      />

      <KeyRevealModal reveal={reveal} onClose={() => setReveal(null)} />

      <ConfirmDialog
        open={confirm?.kind === "delete"}
        title="删除分组"
        danger
        confirmLabel="删除"
        requireText={confirm?.group.name}
        requireLabel={`请输入分组名「${confirm?.group.name ?? ""}」以确认删除`}
        message={
          <>
            删除「{confirm?.group.name}」后，它的账号会回到「未分配」（凭据与模型目录保留），
            分组里的下游模型与调度目标随之移除，下游 Key 立即失效。此操作不可撤销。
          </>
        }
        onClose={() => setConfirm(null)}
        onConfirm={() =>
          void run(
            () => api.deleteGroup(confirm!.group.id),
            `分组「${confirm!.group.name}」已删除`,
          )
        }
      />

      <ConfirmDialog
        open={confirm?.kind === "regenerate"}
        title="重新生成下游 Key"
        confirmLabel="重新生成"
        requireText="重置"
        requireLabel="请输入「重置」以确认"
        message={
          <>
            「{confirm?.group.name}」的旧 Key 会在新 Key 生成的同一刻失效，
            正在使用它的客户端会立即收到 401。生成后请立刻保存新 Key，
            关闭弹窗后无法再次查看。
          </>
        }
        onClose={() => setConfirm(null)}
        onConfirm={() =>
          void (async () => {
            try {
              const result = await api.regenerateKey(confirm!.group.id);
              patch?.((current) => ({
                ...current,
                groups: current.groups.map((item) =>
                  item.id === result.group.id ? result.group : item,
                ),
              }));
              refreshSoon();
              setReveal(result);
            } catch (cause) {
              toast.error(cause instanceof Error ? cause.message : "操作失败");
            }
          })()
        }
      />
    </>
  );
}

// 顺序即界面顺序与配置工具的读法：倍率 → 可靠性 → 缓存命中率 → 输出速度 → 首字延迟。
const WEIGHT_FIELDS: { key: keyof SchedulingWeights; label: string }[] = [
  { key: "multiplier", label: "倍率" },
  { key: "reliability", label: "可靠性" },
  { key: "cache_hit", label: "缓存命中率" },
  { key: "throughput", label: "输出速度" },
  { key: "first_token", label: "首字延迟" },
];

const DEFAULT_WEIGHTS: SchedulingWeights = {
  multiplier: 30,
  reliability: 30,
  cache_hit: 15,
  throughput: 15,
  first_token: 10,
};

const WEIGHT_PRESETS: { label: string; hint: string; weights: SchedulingWeights }[] = [
  {
    label: "成本优先",
    hint: "更看重倍率，适合以省钱为目标的场景",
    weights: { multiplier: 55, reliability: 15, cache_hit: 15, throughput: 10, first_token: 5 },
  },
  { label: "均衡", hint: "默认配置", weights: DEFAULT_WEIGHTS },
  {
    label: "质量优先",
    hint: "更看重可靠性与速度，适合体验优先的场景",
    weights: { multiplier: 10, reliability: 30, cache_hit: 20, throughput: 20, first_token: 20 },
  },
];

function GroupDrawer({
  group,
  existingGroups,
  open,
  onClose,
  onSaved,
}: {
  group: Group | null;
  existingGroups: Group[];
  open: boolean;
  onClose: () => void;
  onSaved: (reveal: KeyReveal | null) => void | Promise<void>;
}) {
  const toast = useToast();
  const editing = group !== null;
  const [name, setName] = useState(group?.name ?? "");
  const [limit, setLimit] = useState(group?.multiplier_limit ?? "1");
  const [callPriceLimit, setCallPriceLimit] = useState(group?.call_price_limit ?? "");
  const [perCallLowestFirst, setPerCallLowestFirst] = useState(
    group?.per_call_lowest_price_first ?? false,
  );
  // 空串表示「不限」：与后端 QUEUE_UNLIMITED 对应，界面上比让用户填
  // 一个 4294967295 好懂得多。
  const QUEUE_UNLIMITED = 4294967295;
  const [queue, setQueue] = useState(
    group?.queue_capacity === undefined || group.queue_capacity === QUEUE_UNLIMITED
      ? ""
      : String(group.queue_capacity),
  );
  const [maxWait, setMaxWait] = useState(String(group?.max_wait_secs ?? 60));
  const [allowDegrade, setAllowDegrade] = useState(group?.allow_degrade ?? true);
  const [enforceDownstream, setEnforceDownstream] = useState(
    group?.enforce_downstream_price ?? true,
  );
  const [downstreamGroupId, setDownstreamGroupId] = useState(
    group?.downstream_group_id ? String(group.downstream_group_id) : "",
  );
  const [downstreamGroupName, setDownstreamGroupName] = useState(
    group?.downstream_group_name ?? "",
  );
  const [weights, setWeights] = useState<Record<keyof SchedulingWeights, string>>({
    multiplier: String(group?.weights.multiplier ?? DEFAULT_WEIGHTS.multiplier),
    reliability: String(group?.weights.reliability ?? DEFAULT_WEIGHTS.reliability),
    first_token: String(group?.weights.first_token ?? DEFAULT_WEIGHTS.first_token),
    throughput: String(group?.weights.throughput ?? DEFAULT_WEIGHTS.throughput),
    cache_hit: String(group?.weights.cache_hit ?? DEFAULT_WEIGHTS.cache_hit),
  });
  const [busy, setBusy] = useState(false);

  const limitError = validateMultiplier(limit);
  const callPriceLimitError = validateOptionalCallPrice(callPriceLimit);
  // 后端会对重名返回 409；在这里先拦一次，避免用户白填一整屏再看到报错。
  const duplicateName = existingGroups.some(
    (candidate) => candidate.id !== group?.id && candidate.name === name.trim(),
  );
  const parsedWeights = WEIGHT_FIELDS.map(({ key }) => Number(weights[key]));
  const weightsValid = parsedWeights.every((w) => Number.isInteger(w) && w >= 0);
  const weightSum = parsedWeights.reduce((sum, w) => sum + (Number.isFinite(w) ? w : 0), 0);
  const weightsError = !weightsValid
    ? "每一项都必须是非负整数"
    : weightSum !== 100
      ? `五项之和必须为 100，当前 ${weightSum}`
      : null;
  // 空 = 不限；否则必须是正整数。0 是「不排队」，仍然允许。
  const queueValue = queue.trim() === "" ? QUEUE_UNLIMITED : Number(queue);
  const queueError =
    Number.isInteger(queueValue) && queueValue >= 0 ? null : "必须是非负整数，留空表示不限";
  const maxWaitValue = Number(maxWait);
  const maxWaitError =
    Number.isInteger(maxWaitValue) && maxWaitValue >= 0 && maxWaitValue <= 3600
      ? null
      : "必须是 0 到 3600 之间的整数";
  const downIdTrimmed = downstreamGroupId.trim();
  const downIdNum = downIdTrimmed === "" ? null : Number(downIdTrimmed);
  const downIdError =
    downIdTrimmed === "" ||
    (Number.isSafeInteger(downIdNum) && downIdNum !== null && downIdNum > 0)
      ? null
      : "必须为正整数，留空表示不按 ID 绑定";

  const invalid =
    !name.trim() ||
    duplicateName ||
    !!limitError ||
    !!callPriceLimitError ||
    !!weightsError ||
    !!queueError ||
    !!maxWaitError ||
    !!downIdError;

  // 与初始值逐项比较：用于关闭前的"放弃未保存修改"确认。
  const dirty =
    name !== (group?.name ?? "") ||
    limit !== (group?.multiplier_limit ?? "1") ||
    callPriceLimit.trim() !== (group?.call_price_limit ?? "") ||
    perCallLowestFirst !== (group?.per_call_lowest_price_first ?? false) ||
    queue !==
      (group === null || group.queue_capacity === QUEUE_UNLIMITED
        ? ""
        : String(group.queue_capacity)) ||
    maxWait !== String(group?.max_wait_secs ?? 60) ||
    allowDegrade !== (group?.allow_degrade ?? true) ||
    enforceDownstream !== (group?.enforce_downstream_price ?? true) ||
    downIdTrimmed !== (group?.downstream_group_id ? String(group.downstream_group_id) : "") ||
    downstreamGroupName.trim() !== (group?.downstream_group_name ?? "") ||
    WEIGHT_FIELDS.some(
      ({ key }) => weights[key] !== String(group?.weights[key] ?? DEFAULT_WEIGHTS[key]),
    );

  const applyPreset = (preset: SchedulingWeights) =>
    setWeights({
      multiplier: String(preset.multiplier),
      reliability: String(preset.reliability),
      first_token: String(preset.first_token),
      throughput: String(preset.throughput),
      cache_hit: String(preset.cache_hit),
    });

  const impactSummary = [
    `倍率上限 ${limit.trim() || "—"}：有效倍率高于它的目标会被暂停`,
    callPriceLimit.trim()
      ? `按次单价上限 ${callPriceLimit.trim()}：有效单次价高于它的目标会被拦截（模型级可覆盖）`
      : "不设分组级按次单价硬顶",
    perCallLowestFirst
      ? "按次模型同层严格优先选有效单次价最低目标"
      : "按次模型同层沿用综合评分（上限余量与同层比价双基准）",
    queueValue === 0
      ? "队列容量 0：任何需要等待的请求都会被直接拒绝"
      : queueValue === QUEUE_UNLIMITED
        ? `队列容量不限，等待超过 ${maxWaitValue === 0 ? "请求总超时" : `${maxWaitValue}s`} 的请求返回 429`
        : `队列容量 ${queueValue}，等待超过 ${maxWaitValue === 0 ? "请求总超时" : `${maxWaitValue}s`} 的请求返回 429`,
    allowDegrade
      ? "故障切换时允许丢弃 thinking 块等白名单能力"
      : "故障切换时宁可失败，也不丢弃任何能力",
  ].join("；");

  const submit = async () => {
    if (invalid) return;
    setBusy(true);
    try {
      const basePayload = {
        name: name.trim(),
        multiplier_limit: limit.trim(),
        call_price_limit: callPriceLimit.trim() || null,
        per_call_lowest_price_first: perCallLowestFirst,
        queue_capacity: queueValue,
        max_wait_secs: maxWaitValue,
        allow_degrade: allowDegrade,
        enforce_downstream_price: enforceDownstream,
        weights: {
          multiplier: Number(weights.multiplier),
          reliability: Number(weights.reliability),
          first_token: Number(weights.first_token),
          throughput: Number(weights.throughput),
          cache_hit: Number(weights.cache_hit),
        },
      };
      if (editing) {
        await api.updateGroup(group.id, {
          ...basePayload,
          downstream_group_id: downIdNum ?? 0,
          downstream_group_name: downstreamGroupName.trim(),
        });
        toast.success("分组已更新");
        await onSaved(null);
      } else {
        const created = await api.createGroup({
          ...basePayload,
          ...(downIdNum !== null ? { downstream_group_id: downIdNum } : {}),
          ...(downstreamGroupName.trim()
            ? { downstream_group_name: downstreamGroupName.trim() }
            : {}),
        });
        await onSaved(created);
      }
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "保存失败");
    } finally {
      setBusy(false);
    }
  };

  return (
    <Drawer
      open={open}
      onClose={onClose}
      dirty={dirty}
      title={editing ? `编辑「${group.name}」` : "新建分组"}
      description={
        editing
          ? "修改会在保存的一刻对新请求生效，在途请求沿用旧配置。"
          : "创建后会签发一把下游 Key，且只完整显示一次。"
      }
      footer={
        <>
          <Button onClick={onClose}>取消</Button>
          <Button variant="primary" onClick={submit} disabled={busy || invalid}>
            {busy ? "保存中…" : editing ? "保存" : "创建"}
          </Button>
        </>
      }
    >
      <div className="stack">
        <p className="impact-line">
          <span className="micro">影响</span>
          {impactSummary}
        </p>

        <FormSection title="基本设置">
          <Field
            label="名称"
            error={duplicateName ? "同一实例内已存在同名分组" : undefined}
            hint="例如「主力」「备用」。同一实例内不可重名。"
          >
            {(id) => (
              <input
                id={id}
                className="input"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="主力"
              />
            )}
          </Field>

          <Field
            label="分组倍率上限"
            error={limitError ?? undefined}
            hint={
              <span>
                硬红线：有效倍率高于它的目标会被暂停；开启下游价格门控且命中 Sub2API 同名/绑定分组时，倍率上限会自动拉取并跟随 Sub2API 更新。
                <InfoTip label="什么是倍率上限">
                  倍率是上游计费折扣；有效倍率 = 上游倍率 × 校准系数。
                </InfoTip>
              </span>
            }
          >
            {(id) => (
              <input
                id={id}
                className="input mono"
                value={limit}
                onChange={(e) => setLimit(e.target.value)}
                placeholder="1"
              />
            )}
          </Field>

          <Field
            label="分组按次单价上限（可选）"
            error={callPriceLimitError ?? undefined}
            hint="独立硬红线，无需下游 Sub2API：有效按次单价高于此值的目标会暂停（模型级可覆盖）；留空表示不设固定硬顶。"
          >
            {(id) => (
              <input
                id={id}
                className="input mono"
                value={callPriceLimit}
                onChange={(e) => setCallPriceLimit(e.target.value)}
                placeholder="留空不限，例如 0.05"
              />
            )}
          </Field>

          <Field
            label="按次模型选路策略"
            hint="中转站按次/图片/视频口径按 1 CNY = 1 USD 直接比较有效单次价。开启严格优先后，同优先级层只从最低价子桶中按评分与并发阻尼分配。"
          >
            {(id) => (
              <select
                id={id}
                className="select"
                value={perCallLowestFirst ? "lowest" : "score"}
                onChange={(e) => setPerCallLowestFirst(e.target.value === "lowest")}
              >
                <option value="score">综合评分（双基准：有上限时余量与同层比价各半）</option>
                <option value="lowest">按次最低价严格优先（同价再按综合评分与阻尼）</option>
              </select>
            )}
          </Field>
        </FormSection>

        <FormSection
          title="调度权重"
          description="Scoring v2：按活跃维度动态重归一，可靠度跌破 75% 时触发乘法软门控，再经 Softmax exp(10·Δs) 与实时并发削峰分配同层流量。"
        >
          <Field label="五个维度的相对权重" error={weightsError ?? undefined}>
            {() => (
              <div>
                <div className="preset-row">
                  {WEIGHT_PRESETS.map((preset) => (
                    <Button
                      key={preset.label}
                      size="sm"
                      variant="secondary"
                      title={preset.hint}
                      onClick={() => applyPreset(preset.weights)}
                    >
                      {preset.label}
                    </Button>
                  ))}
                  {weightSum > 0 && weightSum !== 100 && (
                    <Button
                      size="sm"
                      variant="secondary"
                      title="按当前各维比例自动缩放至总和 100"
                      onClick={() => {
                        const raw = WEIGHT_FIELDS.map(({ key }) =>
                          Math.max(0, Number(weights[key]) || 0),
                        );
                        const sum = raw.reduce((a, b) => a + b, 0);
                        if (sum <= 0) return;
                        const scaled = raw.map((v) => Math.floor((v * 100) / sum));
                        let rem = 100 - scaled.reduce((a, b) => a + b, 0);
                        const order = raw
                          .map((v, idx) => ({ idx, frac: ((v * 100) / sum) % 1 }))
                          .sort((a, b) => b.frac - a.frac);
                        for (let i = 0; i < rem; i++) {
                          scaled[order[i % order.length]!.idx]! += 1;
                        }
                        setWeights({
                          multiplier: String(scaled[0]),
                          reliability: String(scaled[1]),
                          cache_hit: String(scaled[2]),
                          throughput: String(scaled[3]),
                          first_token: String(scaled[4]),
                        });
                      }}
                    >
                      自动归一到 100
                    </Button>
                  )}
                  <Button size="sm" variant="ghost" onClick={() => applyPreset(DEFAULT_WEIGHTS)}>
                    恢复默认
                  </Button>
                </div>
                <div className="weights">
                  {WEIGHT_FIELDS.map(({ key, label }) => (
                    <label key={key} className="stack" style={{ gap: 4 }}>
                      <span className="text-faint" style={{ fontSize: 11.5 }}>
                        {label}
                      </span>
                      <input
                        className="input mono"
                        type="number"
                        min={0}
                        max={100}
                        value={weights[key]}
                        onChange={(e) =>
                          setWeights((current) => ({ ...current, [key]: e.target.value }))
                        }
                      />
                      <span className="text-faint" style={{ fontSize: 11 }}>
                        {Number.isFinite(Number(weights[key])) ? `${Number(weights[key])}%` : "—"}
                      </span>
                    </label>
                  ))}
                </div>
                <div className={`weights-sum ${weightSum === 100 ? "" : "is-invalid"}`}>
                  <span className="weight-spectrum" aria-hidden="true">
                    {WEIGHT_FIELDS.map(({ key }, idx) => {
                      const val = Math.max(0, Number(weights[key]) || 0);
                      const pct = weightSum > 0 ? (val / Math.max(100, weightSum)) * 100 : 0;
                      return (
                        <i
                          key={key}
                          style={{
                            width: `${pct}%`,
                            background: `var(--viz-${idx + 1})`,
                          }}
                        />
                      );
                    })}
                  </span>
                  <span className="tabular">合计 {weightSum} / 100</span>
                </div>
              </div>
            )}
          </Field>
        </FormSection>

        <FormSection
          title="队列与降级"
          description="请求等待上限，以及故障切换时能否牺牲白名单能力。"
          collapsible
          defaultOpen={false}
        >
          <Field
            label="队列总容量"
            error={queueError ?? undefined}
            hint="所有目标队列加起来的上限，超出返回 429 queue_full。留空表示不限（默认）；填 0 表示任何需要等待的请求都直接拒绝。"
          >
            {(id) => (
              <input
                id={id}
                className="input"
                type="number"
                min={0}
                placeholder="不限"
                value={queue}
                onChange={(e) => setQueue(e.target.value)}
              />
            )}
          </Field>

          <Field
            label="队列最长等待（秒）"
            error={maxWaitError ?? undefined}
            hint="层内目标全忙时最多等这么久，超时返回可重试的 429；填 0 表示跟随请求总超时。"
          >
            {(id) => (
              <input
                id={id}
                className="input mono"
                type="number"
                min={0}
                max={3600}
                value={maxWait}
                onChange={(e) => setMaxWait(e.target.value)}
              />
            )}
          </Field>

          <Field
            label="能力降级"
            hint="只在故障切换时丢弃 thinking 块与协议独有采样参数；工具、图片与结构化输出永不丢弃，表达不了就直接报错。"
          >
            {(id) => (
              <select
                id={id}
                className="select"
                value={allowDegrade ? "on" : "off"}
                onChange={(e) => setAllowDegrade(e.target.value === "on")}
              >
                <option value="on">允许（发生时返回 X-Akhub-Degraded 并标红记录）</option>
                <option value="off">禁止（宁可失败，也不丢任何能力）</option>
              </select>
            )}
          </Field>
        </FormSection>

        <FormSection
          title="下游 Sub2API 定价门控"
          description="全局启用下游定价同步后，匹配到的分组会对高出下游售价的上游目标立即停调。"
          collapsible
          defaultOpen={
            group !== null &&
            (!group.enforce_downstream_price ||
              group.downstream_group_id !== null ||
              !!group.downstream_group_name)
          }
        >
          <Field
            label="门控开关"
            hint="关闭后本组仅按上方手动倍率上限拦截，不再对比下游 Sub2API 分组倍率与模型价格。"
          >
            {(id) => (
              <select
                id={id}
                className="select"
                value={enforceDownstream ? "on" : "off"}
                onChange={(e) => setEnforceDownstream(e.target.value === "on")}
              >
                <option value="on">启用（推荐：低于或等于下游售价才允许调用）</option>
                <option value="off">关闭（仅校验本组手动倍率上限）</option>
              </select>
            )}
          </Field>

          <Field
            label="下游分组 ID（可选）"
            error={downIdError ?? undefined}
            hint="填写 Sub2API 侧对应分组的数字 ID（优先级高于名称匹配）；留空表示不按 ID 绑定。"
          >
            {(id) => (
              <input
                id={id}
                className="input mono"
                type="number"
                min={1}
                placeholder="例如 77"
                value={downstreamGroupId}
                onChange={(e) => setDownstreamGroupId(e.target.value)}
              />
            )}
          </Field>

          <Field
            label="下游分组名称（可选）"
            hint="ID 与名称都留空时，默认按 Akhub 分组名（忽略大小写）自动匹配。"
          >
            {(id) => (
              <input
                id={id}
                className="input"
                placeholder={name.trim() || "与 Akhub 分组名相同"}
                value={downstreamGroupName}
                onChange={(e) => setDownstreamGroupName(e.target.value)}
              />
            )}
          </Field>
        </FormSection>
      </div>
    </Drawer>
  );
}

/** Key 只出现这一次，所以要给足视觉重量与误关保护。 */
function KeyRevealModal({
  reveal,
  onClose,
}: {
  reveal: KeyReveal | null;
  onClose: () => void;
}) {
  const toast = useToast();
  const [saved, setSaved] = useState(false);
  useEffect(() => {
    setSaved(false);
  }, [reveal]);

  const download = () => {
    if (!reveal) return;
    const content = [
      `Akhub 分组「${reveal.group.name}」下游 Key`,
      "",
      reveal.key,
      "",
      `生成时间：${new Date().toLocaleString()}`,
      "完整 Key 只在本次显示，请妥善保管。",
      "",
    ].join("\n");
    const blob = new Blob([content], { type: "text/plain;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `akhub-key-${reveal.group.name}.txt`;
    anchor.click();
    URL.revokeObjectURL(url);
    setSaved(true);
    toast.success("Key 已下载为文件");
  };

  return (
    <Modal
      open={reveal !== null}
      onClose={() => {
        // 未确认已保存时不允许关闭：这是唯一一次显示完整 Key 的机会。
        if (!saved) {
          toast.error("请先复制或下载 Key，再关闭弹窗");
          return;
        }
        onClose();
      }}
      title="保存下游 Key"
      closeOnOverlay={false}
      footer={
        <>
          <Button variant="secondary" icon={<IconDownload size={14} />} onClick={download}>
            下载为文件
          </Button>
          <div className="spacer" />
          <Button variant="primary" onClick={onClose} disabled={!saved}>
            我已保存，关闭
          </Button>
        </>
      }
    >
      <div className="stack">
        <div className="callout callout-warn">
          <span>
            这是唯一一次显示完整 Key。关闭后服务端只保留它的 HMAC 摘要与前缀，
            无法再取回明文；丢失只能重新生成。
          </span>
        </div>
        <div>
          <div className="field-label" style={{ marginBottom: 6 }}>
            分组「{reveal?.group.name}」
          </div>
          <div className="key-reveal">
            <span style={{ flex: 1 }}>{reveal?.key}</span>
            {reveal && (
              <CopyButton value={reveal.key} onCopied={() => setSaved(true)} />
            )}
          </div>
        </div>
        <label className="filter-toggle">
          <input
            type="checkbox"
            checked={saved}
            onChange={(event) => setSaved(event.target.checked)}
          />
          我已复制或下载 Key，并知道关闭后无法找回
        </label>
      </div>
    </Modal>
  );
}
