/**
 * 账号模型管理对话框。
 *
 * 这是“下游能看到什么模型”的唯一配置入口：
 * - 「下游模型名」留空 = 使用上游原名；
 * - 填写后 = 下游用这个名称调用；
 * - 多个账号填成同一个名称，会自动合并为一个模型；
 * - 账号级「隐藏原始模型名」打开后，只暴露填写了下游模型名的模型。
 *
 * 交互上只有三条规矩，但都是必需的：
 * 1. 勾选 / 改名 / 删除只改**本地草稿**，点右下角「保存」才合并成**一次**
 *    `/models/apply`。逐行 POST 会让服务端每次勾选都重调和一遍目标、重建一遍
 *    配置快照，几百个模型时界面就会卡住（`/models/apply` 一次请求只调和一遍）。
 * 2. 行组件用 `memo` 包起来，勾一个复选框只重渲染那一行，而不是整张表。
 * 3. **最左列是选择列，不是启用列**：勾上它只进入“已选 N 项”，供批量启用 /
 *    批量停用 / 批量删除使用；单个模型的启用与停用由「状态」列里那个可点击的
 *    状态徽标承担。选择是纯界面状态、不进草稿——所以“全选”之后一定跟着一排
 *    批量操作，不会出现“勾完不知道能干什么”。
 *
 * 删除**不再弹二次确认**：它和勾选一样只是草稿，点「保存」之前那一行都还在
 * 服务端的目录里，反悔可以点「撤销移除」。真正会被拦下的是“最近 24 小时有
 * 流量的模型被停用 / 删除”，那是服务端 409 的安全阀，不是本地确认框。
 *
 * 为什么不做"防抖自动提交"（§16.8 的 2026-09-29 修订）：连点复选框时每隔
 * 350ms 就会发一次写请求，而每次写都会推进配置版本、重建配置快照。列表越长
 * 越卡之外，还会莫名弹出"配置已被其他会话修改"——那多半不是真有第二个人在改，
 * 而是自己上一次写还在途、或者后台任务（倍率刷新、托管同步）刚推进了版本。
 * 现在写只发生在用户明确点「保存」的那一刻，底部状态行也会明说"有几项未保存"。
 */
import { memo, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, api } from "../lib/api";
import { TokenPriceLines } from "./TokenPriceLines";
import { computeEffectiveCallPrice, validateOptionalCallPrice } from "../lib/format";
import type {
  Account,
  AccountModel,
  MediaCapability,
  TargetRef,
  SelectionWarning,
  TestResult,
} from "../lib/types";
import { Badge, Button, ConfirmDialog, Modal, Switch, useToast } from "./ui";
import {
  MediaCapabilitiesEditor,
  formatMediaCapabilitiesTitle,
  mediaCapabilitiesEqual,
} from "./MediaCapabilitiesEditor";
import {
  IconCheck,
  IconChevronDown,
  IconEdit,
  IconPlug,
  IconPlus,
  IconRefresh,
  IconSearch,
  IconTrash,
  IconX,
} from "./Icons";
import "../styles/model-dialog.css";

interface ModelManagerData {
  targets: TargetRef[];
}

/** 一次待提交的单行改动。同一行的多次改动会合并成一条。 */
interface PendingChange {
  alias?: string;
  selected?: boolean;
  manual_call_price?: string | null;
  manual_input_price?: string | null;
  manual_output_price?: string | null;
  manual_cache_read_price?: string | null;
  manual_cache_write_price?: string | null;
  media_capabilities?: MediaCapability[] | null;
  delete?: boolean;
}

interface TokenPriceDraft {
  input: string;
  output: string;
  cacheRead: string;
  cacheWrite: string;
}

const EMPTY_TOKEN_DRAFT: TokenPriceDraft = {
  input: "",
  output: "",
  cacheRead: "",
  cacheWrite: "",
};

/** 提交给 `/models/apply` 的一行。 */
type ModelChange = PendingChange & { upstream_model: string };

/** 空数组常量：让未处于编辑态的行拿到稳定引用，`memo` 才不会被破功。 */
const NO_NAMES: string[] = [];

/** 把模型名压成骨架，用来提示“这两个名字很可能是同一个模型”。 */
function modelFingerprint(name: string): string {
  let value = name.toLowerCase().replace(/[^a-z0-9]+/g, "");
  for (const suffix of ["openai", "anthropic", "official", "latest"]) {
    if (value.endsWith(suffix) && value.length > suffix.length + 3) {
      value = value.slice(0, -suffix.length);
    }
  }
  return value;
}

function hasDownstreamName(row: AccountModel): boolean {
  return row.public_name !== row.upstream_model;
}

/** 与后端保持一致：一行模型在账号级隐藏开关下，下游实际能用的名称。 */
function exposedNames(row: AccountModel, hideOriginal: boolean): string[] {
  if (hideOriginal) {
    return hasDownstreamName(row) ? [row.public_name] : [];
  }
  return hasDownstreamName(row)
    ? [row.public_name, row.upstream_model]
    : [row.upstream_model];
}

function formatTieredUnitPrice(
  base: string | null | undefined,
  tiers: Record<string, string> | undefined,
  unit: string,
): string | null {
  const entries = tiers ? Object.entries(tiers) : [];
  if (base != null) {
    return entries.length > 0
      ? `${base}/${unit} (${entries.map(([tier, price]) => `${tier}:${price}`).join(" ")})`
      : `${base}/${unit}`;
  }
  if (entries.length > 0) {
    return entries.map(([tier, price]) => `${tier}: ${price}`).join(" · ");
  }
  return null;
}

function formatDownstreamPriceSummary(
  row: AccountModel,
  prefer: "call" | "video" | "token",
  withTokenUnit = false,
): string | null {
  const callText = formatTieredUnitPrice(
    row.downstream_call_price,
    row.downstream_call_price_tiers,
    "次",
  );
  const videoText = formatTieredUnitPrice(
    row.downstream_video_per_sec,
    row.downstream_video_price_tiers,
    "秒",
  );
  const tokenBits = [
    row.downstream_input_price != null || row.downstream_output_price != null
      ? `入 $${row.downstream_input_price ?? "—"} / 出 $${row.downstream_output_price ?? "—"}`
      : null,
    row.downstream_cache_read_price != null
      ? `缓读 $${row.downstream_cache_read_price}`
      : null,
    row.downstream_cache_write_price != null
      ? `缓写 $${row.downstream_cache_write_price}`
      : null,
  ].filter(Boolean);
  const tokenText =
    tokenBits.length > 0
      ? `${tokenBits.join(" · ")}${withTokenUnit ? "/MTok" : ""}`
      : null;

  const ordered =
    prefer === "call"
      ? [callText, videoText, tokenText]
      : prefer === "video"
        ? [videoText, callText, tokenText]
        : [tokenText, callText, videoText];
  return ordered.find((item): item is string => item != null) ?? null;
}

function tokenPriceMatchesOfficial(draftRaw: string, official: string | null | undefined): boolean {
  if (official == null) return true;
  const a = draftRaw.trim();
  const b = official.trim();
  if (a === b) return true;
  const numPattern = /^(?:\d+\.?\d*|\.\d+)$/;
  if (!numPattern.test(a) || !numPattern.test(b)) return false;
  const an = Number(a);
  const bn = Number(b);
  return Number.isFinite(an) && Number.isFinite(bn) && an === bn;
}

function downstreamPriceTitle(row: AccountModel): string {
  return row.downstream_price_status == null
    ? "下游参考售价（未启用价格门控）"
    : "下游实际售价";
}

export function ModelSelectionDialog({
  account,
  data,
  open,
  onClose,
  onChanged,
}: {
  account: Account | null;
  data: ModelManagerData;
  open: boolean;
  onClose: () => void;
  onChanged: () => Promise<unknown>;
}) {
  const toast = useToast();
  const accountId = account?.id ?? "";
  const managed = account?.auto_sync ?? false;

  const [rows, setRows] = useState<AccountModel[]>([]);
  const [groupModels, setGroupModels] = useState<{ public_name: string; accounts: string[] }[]>([]);
  const [hideOriginal, setHideOriginal] = useState(account?.hide_original ?? false);
  const [loading, setLoading] = useState(false);
  const [fetching, setFetching] = useState(false);
  const [busy, setBusy] = useState<string | null>(null);
  /** 保存进行中：底部用它显示“保存中…”，同时锁住行内操作。 */
  const [saving, setSaving] = useState(false);
  /** 草稿行数：0 表示没有未保存的改动（「保存」按钮与关闭确认都看它）。 */
  const [draftCount, setDraftCount] = useState(0);
  const [query, setQuery] = useState("");
  const [onlyEnabled, setOnlyEnabled] = useState(false);
  const [onlyPerCall, setOnlyPerCall] = useState(false);
  const [sortBy, setSortBy] = useState<"name" | "call_price_asc" | "call_price_desc">("name");
  const [notice, setNotice] = useState<string | null>(null);
  /** 「移除消失模型」的二次确认：唯一会连带撤下调度目标的批量清理。 */
  const [confirmRemoveMissing, setConfirmRemoveMissing] = useState(false);

  const [editing, setEditing] = useState<string | null>(null);
  const [editAlias, setEditAlias] = useState("");
  const [editCallPrice, setEditCallPrice] = useState("");
  const [editTokenPrices, setEditTokenPrices] = useState<TokenPriceDraft>(EMPTY_TOKEN_DRAFT);
  const [editMediaCaps, setEditMediaCaps] = useState<MediaCapability[] | null>(null);
  const [adding, setAdding] = useState(false);
  const [newUpstream, setNewUpstream] = useState("");
  const [newAlias, setNewAlias] = useState("");
  const [newCallPrice, setNewCallPrice] = useState("");
  /** 有流量模型被停用/删除时的二次确认（§16.3，服务端 409 驱动，不是本地确认框）。 */
  const [confirmWarnings, setConfirmWarnings] = useState<SelectionWarning[] | null>(null);
  /** 左列选择集：纯界面状态，只服务批量操作，**不进草稿**。 */
  const [selection, setSelection] = useState<ReadonlySet<string>>(() => new Set());
  /** 本次草稿里被移除的行，供「撤销移除」用（删除不再弹二次确认）。 */
  const [removedRows, setRemovedRows] = useState<AccountModel[]>([]);
  /**
   * 测试连接面板（New API 式）：入口收敛到「模型管理」里。
   *
   * 连接测试天然是"按模型打一次真实请求"的动作——它需要的输入（用哪个上游
   * 模型）刚好就是这张表的行，所以放在这里比放在账号列表的"更多操作"里
   * 少一次来回，也能对着具体的模型看结果。
   */
  const [testOpen, setTestOpen] = useState(false);
  const [testModel, setTestModel] = useState("");
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<TestResult | null>(null);

  /** 本地草稿：上游模型名 → 待保存的改动。只有点「保存」时才提交。 */
  const pending = useRef<Map<string, PendingChange>>(new Map());
  const onChangedRef = useRef(onChanged);
  onChangedRef.current = onChanged;
  /** 当前账号 ID 的即时副本：慢响应回来时用它判断是否还有效。 */
  const accountIdRef = useRef(accountId);
  accountIdRef.current = accountId;
  /** 当前账号的即时副本：打开 / 换账号的副作用只认 ID，不认对象引用。 */
  const accountRef = useRef(account);
  accountRef.current = account;
  /** 二次确认列表的即时副本，供异步回调判断确认框是否还开着。 */
  const confirmWarningsRef = useRef<SelectionWarning[] | null>(null);
  confirmWarningsRef.current = confirmWarnings;
  /** 版本冲突是否已经自动重试过一次；避免两个标签页互踩时无限重试。 */
  const conflictRetried = useRef(false);

  const load = useCallback(async () => {
    if (!accountId) return;
    setLoading(true);
    try {
      const list = await api.accountModels(accountId);
      setRows(list);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "读取模型目录失败");
    } finally {
      setLoading(false);
    }
  }, [accountId, toast]);

  const loadGroupNames = useCallback(async () => {
    const current = accountRef.current;
    if (!current) return;
    // 未分配账号没有分组，也就没有"同组已有模型"可以挑（§4.2.3）。
    if (current.group_id === null) {
      setGroupModels([]);
      return;
    }
    try {
      const result = await api.availableGroupModels(current.group_id);
      setGroupModels(result.models);
    } catch {
      setGroupModels([]);
    }
    // 依赖留空：它只该在"打开弹窗 / 换账号"时跑一次。跟着 account 对象引用
    // 重跑会让数据刷新连带清掉用户正在改的草稿。
  }, []);

  /** 提交函数的即时副本：版本冲突的自动重试要重新走一遍 `commitDraft`。 */
  const commitDraftRef = useRef<(force?: boolean) => Promise<boolean>>(async () => true);

  /**
   * 把草稿合并成**一次** `/models/apply` 提交。返回是否成功（没有草稿也算成功）。
   *
   * 调用点只有三处：
   * 1. 用户点「保存」（`force = false`；停用有流量的模型由服务端 409 拦下再确认）；
   * 2. 二次确认之后带 `force = true` 重发；
   * 3. 「获取上游模型 / 添加模型 / 切换隐藏原始模型名」之前——这些动作会重写
   *    服务端目录，草稿不先落库就会被回来的新目录整体覆盖。它们拿到 `false`
   *    就中止，绝不带着"已经保存好了"的错觉继续。
   */
  const commitDraft = useCallback(
    async (force = false) => {
      const changes: ModelChange[] = [...pending.current.entries()].map(
        ([upstream_model, change]) => ({ upstream_model, ...change }),
      );
      if (changes.length === 0) return true;
      // 提交期间行内操作是锁住的（见 `rowBusy`），所以这里可以先清空草稿：
      // 失败时再整体放回去，不会出现"提交到一半又攒进新改动"的交错。
      pending.current.clear();
      setDraftCount(0);
      // 请求发出后账号可能已经被切走：回来的目录只属于发出它的那个账号。
      const requestedFor = accountId;
      setSaving(true);
      try {
        const list = await api.applyAccountModels(requestedFor, changes, force);
        if (accountIdRef.current === requestedFor) setRows(list);
        if (confirmWarningsRef.current !== null) setConfirmWarnings(null);
        setRemovedRows([]);
        toast.success(`已保存 ${changes.length} 项模型改动`);
        // 写已经成功了：刷新数据失败不能算作这次保存失败，否则下面的 catch 会把
        // 存好的改动又塞回草稿，用户再点一次「保存」就是重复提交。
        //
        // 而且这里**不等**它：全局数据（调度目标 / 概览）在后台追上即可，
        // 让「保存中…」一直挂到 6 个列表请求回来，正是"保存模型卡一下"的
        // 来源。对话框自己的目录已经用写接口返回的真值更新过了。
        void onChangedRef.current().catch(() => undefined);
        return true;
      } catch (cause) {
        // 失败一律把改动放回草稿：用户刚点的是「保存」，界面不能在这个时候
        // 把他做的选择悄悄抹掉——那正是旧版本最糟的一种表现。
        if (accountIdRef.current === requestedFor) {
          for (const change of changes) {
            pending.current.set(change.upstream_model, {
              ...(pending.current.get(change.upstream_model) ?? {}),
              ...change,
            });
          }
          setDraftCount(pending.current.size);
        }
        // 409 有两种完全不同的含义，必须分开：
        //
        // - `config_conflict`：乐观锁拦下的并发写（多半是后台任务刚推进过配置
        //   版本，或者上一次自己的写在途）。它不是"有流量的模型要确认"，
        //   把它当成后者会弹出一个**一条警告都没有**的确认框——用户只能反复
        //   点"仍然停用"，而每次都会再撞一次。正确做法是重新拉一次目录拿到
        //   新版本，然后自动重试一次；这条路径自带重试，所以它不触发全局的
        //   "配置已被其他会话修改"弹窗（见 `api.applyAccountModels`）。
        // - 其余 409 才是"以下模型最近 24 小时有流量"的二次确认。
        if (cause instanceof ApiError && cause.status === 409 && cause.configConflict) {
          await load();
          if (!conflictRetried.current) {
            conflictRetried.current = true;
            // 等这次提交的 `setSaving(false)` 落定再重试，避免紧挨着的又一次
            // 请求仍带着同一个过期版本号。
            window.setTimeout(() => void commitDraftRef.current(force), 0);
          } else {
            toast.error("配置刚被其他会话修改，请核对目录后再保存");
          }
          return false;
        }
        if (cause instanceof ApiError && cause.status === 409) {
          // 停用有流量的模型：先让用户确认。改动已经在草稿里，确认后原样重发。
          const payload = cause.payload as
            | { warnings?: SelectionWarning[]; needs_confirm?: SelectionWarning[] }
            | null;
          const warnings = payload?.warnings ?? payload?.needs_confirm ?? [];
          // 409 不只有"有流量要确认"一种：托管账号（auto_sync）也返回 409，
          // 但**没有 warnings**。把它也当成二次确认，用户就会看到一个一条警告
          // 都没有的确认框，点"仍然停用"再撞一次同样的 409，永远出不去。
          if (warnings.length > 0) {
            setConfirmWarnings(warnings);
          } else {
            toast.error(cause.message);
          }
          return false;
        }
        toast.error(cause instanceof Error ? cause.message : "保存失败");
        return false;
      } finally {
        setSaving(false);
      }
    },
    [accountId, load, toast],
  );
  commitDraftRef.current = commitDraft;

  /**
   * 记下一行本地草稿。**不发任何请求**：写只发生在点「保存」的那一刻（§16.8）。
   */
  const queueDraft = useCallback((upstreamModel: string, change: PendingChange) => {
    pending.current.set(upstreamModel, {
      ...(pending.current.get(upstreamModel) ?? {}),
      ...change,
    });
    setDraftCount(pending.current.size);
    // 用户又动手了：这一批改动值得再获得一次自动重试。
    conflictRetried.current = false;
  }, []);

  /**
   * 打开 / 换账号：清空草稿并从服务端读一份新目录。
   *
   * 草稿是按上游模型名索引的，串到别的账号就是一次错误的写入，所以这里必须
   * 先丢掉它。**依赖里只有账号 ID，没有 account 对象**：数据刷新会给父级一个
   * 新的对象引用，跟着它重跑会把用户正在改的草稿清掉。
   *
   * 关闭时同样清空：Modal 的 `dirty` 守卫已经在放弃之前问过用户了。
   */
  const forgetDraft = useCallback(() => {
    pending.current.clear();
    setDraftCount(0);
    setSelection(new Set());
    setRemovedRows([]);
  }, []);

  useEffect(() => {
    forgetDraft();
    if (!open) return;
    setQuery("");
    setOnlyEnabled(false);
    setOnlyPerCall(false);
    setEditing(null);
    setEditAlias("");
    setEditCallPrice("");
    setAdding(false);
    setNewUpstream("");
    setNewAlias("");
    setNewCallPrice("");
    setNotice(null);
    setConfirmWarnings(null);
    conflictRetried.current = false;
    setHideOriginal(accountRef.current?.hide_original ?? false);
    // 测试结果只属于发出它的那个账号：换账号 / 重开弹窗都清掉。
    setTestOpen(false);
    setTestModel("");
    setTestResult(null);
    void load();
    void loadGroupNames();
  }, [open, accountId, forgetDraft, load, loadGroupNames]);

  /**
   * 弹窗还在、但组件被整个卸载时（浏览器后退 / ⌘K 跳转 / 切页）的兜底补交。
   *
   * `Modal` 的 dirty 守卫只覆盖它自己的关闭动作（X / Esc / 点遮罩）。hash 路由
   * 一变化，`Accounts` 连同这个弹窗一起被卸载，`pending` ref 随之销毁——既没有
   * 弹窗也没有补交，用户的勾选与改名就无声消失了。v1.1.14 在这里是"尽力补交"，
   * 不能反而退化成"保证不保存"。
   *
   * 只在**卸载**时补交，正常关闭仍走「保存」/脏数据确认：那时组件还活着，
   * 走这里会把用户明确放弃的改动又写回去。
   */
  useEffect(() => {
    return () => {
      const changes: ModelChange[] = [...pending.current.entries()].map(
        ([upstream_model, change]) => ({ upstream_model, ...change }),
      );
      if (changes.length === 0) return;
      pending.current.clear();
      // 卸载后没有人能看 toast，失败只能记日志：这条路已经是"无路可退"的兜底。
      void api
        .applyAccountModels(accountIdRef.current, changes, false)
        .catch((cause) => {
          console.warn("卸载时补交模型改动失败", cause);
        });
    };
  }, []);

  const existingNames = useMemo(() => {
    const names = new Set<string>();
    for (const item of groupModels) names.add(item.public_name);
    for (const row of rows) names.add(row.public_name);
    return [...names].sort((a, b) => a.localeCompare(b, "zh-CN"));
  }, [groupModels, rows]);

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return [...rows]
      .sort((a, b) => {
        if (sortBy === "call_price_asc" || sortBy === "call_price_desc") {
          const ap =
            a.effective_call_price != null
              ? Number.parseFloat(a.effective_call_price)
              : a.effective_video_price != null
                ? Number.parseFloat(a.effective_video_price)
                : null;
          const bp =
            b.effective_call_price != null
              ? Number.parseFloat(b.effective_call_price)
              : b.effective_video_price != null
                ? Number.parseFloat(b.effective_video_price)
                : null;
          if (ap === null && bp === null) {
            return a.public_name.localeCompare(b.public_name, "zh-CN");
          }
          if (ap === null) return 1;
          if (bp === null) return -1;
          const diff = sortBy === "call_price_asc" ? ap - bp : bp - ap;
          if (diff !== 0) return diff;
        }
        return a.public_name.localeCompare(b.public_name, "zh-CN");
      })
      .filter((row) => {
        if (onlyEnabled && !row.selected) return false;
        if (
          onlyPerCall &&
          row.effective_call_price == null &&
          row.effective_video_price == null &&
          row.upstream_video_price == null
        ) {
          return false;
        }
        if (!needle) return true;
        return (
          row.upstream_model.toLowerCase().includes(needle) ||
          row.public_name.toLowerCase().includes(needle)
        );
      });
  }, [rows, onlyEnabled, onlyPerCall, query, sortBy]);

  /** 当前列表里可操作的行：上游已消失的行不能选、也不能批量改。 */
  const selectable = useMemo(() => visible.filter((row) => !row.missing), [visible]);
  /**
   * 选择列的实际内容。
   *
   * 选择集按上游模型名存，但渲染与批量操作都只认“现在还在列表里”的行——
   * 被删掉的行即使名字还留在选择集里也不该再算数。
   */
  const selectedRows = useMemo(
    () => selectable.filter((row) => selection.has(row.upstream_model)),
    [selectable, selection],
  );
  const selectedNames = useMemo(
    () => new Set(selectedRows.map((row) => row.upstream_model)),
    [selectedRows],
  );
  const allVisibleSelected = selectable.length > 0 && selectedRows.length === selectable.length;
  /**
   * 有服务端动作在途：行内的勾选 / 改名 / 删除一律锁住。
   *
   * 一次「保存」必须是原子的——提交的内容和草稿不能交错，否则回来的是服务端的
   * 新目录，用户在这中间点的几下就会被悄悄吞掉。
   */
  const rowBusy = saving || fetching || busy !== null;

  const mergeSuggestions = useMemo(() => {
    if (!editing) return [];
    const row = rows.find((item) => item.upstream_model === editing);
    if (!row) return [];
    const fingerprint = modelFingerprint(row.upstream_model);
    return existingNames.filter(
      (name) => name !== row.public_name && modelFingerprint(name) === fingerprint,
    );
  }, [editing, rows, existingNames]);

  const enabledCount = rows.filter((row) => row.selected).length;
  /** 上游已消失、留在目录里等它回来的行数：提示条与一键清理按钮都看它。 */
  const missingCount = rows.filter((row) => row.missing).length;
  const renamedCount = rows.filter(hasDownstreamName).length;
  const pricedCount = rows.filter(
    (row) =>
      row.effective_call_price != null ||
      row.effective_video_price != null ||
      row.upstream_video_price != null,
  ).length;
  const accountMultiplier = account?.effective_multiplier ?? "1";
  const blockedCount = hideOriginal ? rows.filter((row) => !hasDownstreamName(row)).length : 0;
  /** 被移除的行数：底部状态行与「撤销移除」都看它。 */
  const removedCount = removedRows.length;
  /** 这些移除会连带撤下多少个调度目标：状态行用它把影响说清楚。 */
  const removedTargets = useMemo(() => {
    if (removedRows.length === 0) return 0;
    const names = new Set(removedRows.map((row) => row.upstream_model));
    return data.targets.filter(
      (target) => target.account_id === accountId && names.has(target.upstream_model),
    ).length;
  }, [removedRows, data.targets, accountId]);

  const beginEdit = useCallback((upstreamModel: string) => {
    setEditing(upstreamModel);
    setRows((current) => {
      const row = current.find((item) => item.upstream_model === upstreamModel);
      setEditAlias(row && hasDownstreamName(row) ? row.public_name : "");
      setEditCallPrice(row?.manual_call_price ?? "");
      setEditTokenPrices({
        input: row?.manual_input_price ?? "",
        output: row?.manual_output_price ?? "",
        cacheRead: row?.manual_cache_read_price ?? "",
        cacheWrite: row?.manual_cache_write_price ?? "",
      });
      setEditMediaCaps(row?.media_capabilities ?? null);
      return current;
    });
  }, []);

  const cancelEdit = useCallback(() => {
    setEditing(null);
    setEditAlias("");
    setEditCallPrice("");
    setEditTokenPrices(EMPTY_TOKEN_DRAFT);
    setEditMediaCaps(null);
  }, []);

  const saveEdit = useCallback(() => {
    if (!account || !editing) return;
    const priceError = validateOptionalCallPrice(editCallPrice);
    if (priceError) {
      toast.error(`按次单价填写有误：${priceError}`);
      return;
    }
    const tokenFields: [keyof TokenPriceDraft, string][] = [
      ["input", "Token 输入基准价"],
      ["output", "Token 输出基准价"],
      ["cacheRead", "Token 缓存读基准价"],
      ["cacheWrite", "Token 缓存写基准价"],
    ];
    for (const [key, label] of tokenFields) {
      const err = validateOptionalCallPrice(editTokenPrices[key]);
      if (err) {
        toast.error(`${label}填写有误：${err}`);
        return;
      }
    }
    const normalizeOpt = (raw: string): string | null => {
      const trimmed = raw.trim();
      return trimmed === "" ? null : (computeEffectiveCallPrice(trimmed, "1") ?? trimmed);
    };
    const alias = editAlias.trim();
    const manualPrice = normalizeOpt(editCallPrice);
    const manualInput = normalizeOpt(editTokenPrices.input);
    const manualOutput = normalizeOpt(editTokenPrices.output);
    const manualCacheRead = normalizeOpt(editTokenPrices.cacheRead);
    const manualCacheWrite = normalizeOpt(editTokenPrices.cacheWrite);
    const mult = account.effective_multiplier ?? "1";
    const originalRow = rows.find((item) => item.upstream_model === editing);
    const pendingRow = pending.current.get(editing);
    const pendingMedia = pendingRow?.media_capabilities;
    const baselineMedia =
      pendingMedia !== undefined ? pendingMedia : (originalRow?.media_capabilities ?? null);
    const mediaChanged = !mediaCapabilitiesEqual(baselineMedia, editMediaCaps);
    const baselineToken = (
      pendingVal: string | null | undefined,
      rowVal: string | null | undefined,
    ): string | null => (pendingVal !== undefined ? pendingVal : (rowVal ?? null));
    const inputChanged =
      manualInput !== baselineToken(pendingRow?.manual_input_price, originalRow?.manual_input_price);
    const outputChanged =
      manualOutput !==
      baselineToken(pendingRow?.manual_output_price, originalRow?.manual_output_price);
    const cacheReadChanged =
      manualCacheRead !==
      baselineToken(pendingRow?.manual_cache_read_price, originalRow?.manual_cache_read_price);
    const cacheWriteChanged =
      manualCacheWrite !==
      baselineToken(pendingRow?.manual_cache_write_price, originalRow?.manual_cache_write_price);
    setRows((current) =>
      current.map((row) => {
        if (row.upstream_model !== editing) return row;
        const basePrice = manualPrice ?? row.upstream_call_price ?? null;
        const source =
          manualPrice !== null
            ? "manual"
            : row.upstream_call_price != null
              ? "upstream"
              : null;
        const upCur = (row.upstream_price_currency ?? "").trim().toUpperCase();
        const upstreamIsUsd = upCur === "" || upCur === "USD";
        // 手动覆盖价固定为 USD；未手动覆盖时，若上游为 USD 则按当前最新倍率重算预览
        // （避免后台倍率刷新后仍显示旧值），非 USD（如 CNY/RMB）则沿用服务端按汇率折算好的 effective 值。
        const previewEffectiveToken = (
          manualVal: string | null,
          prevManual: string | null | undefined,
          upstreamVal: string | null | undefined,
          prevEffective: string | null | undefined,
        ): string | null => {
          if (manualVal !== null) {
            return computeEffectiveCallPrice(manualVal, mult);
          }
          if (upstreamVal != null && upstreamIsUsd) {
            return computeEffectiveCallPrice(upstreamVal, mult);
          }
          if (
            prevManual == null &&
            (row.effective_multiplier == null || row.effective_multiplier === mult)
          ) {
            return prevEffective ?? null;
          }
          return null;
        };
        const updated: AccountModel = {
          ...row,
          public_name: alias === "" ? row.upstream_model : alias,
          manual_call_price: manualPrice,
          effective_call_price: computeEffectiveCallPrice(basePrice, mult),
          call_price_source: source,
          ...(inputChanged ? { manual_input_price: manualInput } : {}),
          ...(outputChanged ? { manual_output_price: manualOutput } : {}),
          ...(cacheReadChanged ? { manual_cache_read_price: manualCacheRead } : {}),
          ...(cacheWriteChanged ? { manual_cache_write_price: manualCacheWrite } : {}),
          effective_input_price: previewEffectiveToken(
            manualInput,
            row.manual_input_price,
            row.upstream_input_price,
            row.effective_input_price,
          ),
          effective_output_price: previewEffectiveToken(
            manualOutput,
            row.manual_output_price,
            row.upstream_output_price,
            row.effective_output_price,
          ),
          effective_cache_read_price: previewEffectiveToken(
            manualCacheRead,
            row.manual_cache_read_price,
            row.upstream_cache_read_price,
            row.effective_cache_read_price,
          ),
          effective_cache_write_price: previewEffectiveToken(
            manualCacheWrite,
            row.manual_cache_write_price,
            row.upstream_cache_write_price,
            row.effective_cache_write_price,
          ),
          ...(mediaChanged ? { media_capabilities: editMediaCaps } : {}),
        };
        return { ...updated, exposed_names: exposedNames(updated, hideOriginal) };
      }),
    );
    const draftPatch: PendingChange = {
      alias,
      manual_call_price: manualPrice,
    };
    if (inputChanged) draftPatch.manual_input_price = manualInput;
    if (outputChanged) draftPatch.manual_output_price = manualOutput;
    if (cacheReadChanged) draftPatch.manual_cache_read_price = manualCacheRead;
    if (cacheWriteChanged) draftPatch.manual_cache_write_price = manualCacheWrite;
    if (mediaChanged) {
      draftPatch.media_capabilities = editMediaCaps;
    }
    queueDraft(editing, draftPatch);
    cancelEdit();
    const tokenChanged = inputChanged || outputChanged || cacheReadChanged || cacheWriteChanged;
    setNotice(
      manualPrice !== null
        ? `已修改「${editing}」按次单价，点「保存」生效。`
        : tokenChanged
          ? `已修改「${editing}」Token 单价，点「保存」生效。`
          : mediaChanged
            ? `已修改「${editing}」媒体能力，点「保存」生效。`
            : alias
              ? `已将「${editing}」命名为「${alias}」，点「保存」生效。`
              : `已更新「${editing}」，点「保存」生效。`,
    );
  }, [
    account,
    editing,
    editAlias,
    editCallPrice,
    editTokenPrices,
    editMediaCaps,
    rows,
    hideOriginal,
    queueDraft,
    cancelEdit,
    toast,
  ]);

  const saveHideOriginal = async (next: boolean) => {
    if (!account) return;
    setBusy("hide");
    try {
      // 这个开关是账号级设置，单独立即生效；但账号目录必须先落库——下面会用
      // 服务端返回的目录整体替换本地列表，草稿不落库就等于被丢掉。
      if (!(await commitDraft())) return;
      await api.updateAccount(account.id, { hide_original: next });
      setHideOriginal(next);
      await load();
      toast.success(next ? "已开启：仅暴露已设下游名的模型" : "已关闭：下游可用上游原名");
      await onChanged();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "保存失败");
    } finally {
      setBusy(null);
    }
  };

  const toggleRow = useCallback(
    (upstreamModel: string, selected: boolean) => {
      if (!account) return;
      setRows((current) =>
        current.map((row) =>
          row.upstream_model === upstreamModel ? { ...row, selected } : row,
        ),
      );
      queueDraft(upstreamModel, { selected });
    },
    [account, queueDraft],
  );

  /**
   * 批量把若干行设成同一个启用状态。
   *
   * 走的是和单个状态切换完全相同的草稿路径（同一个 pending 映射），点「保存」
   * 才提交；一次批量动作只推进一次草稿计数，不额外发任何请求。
   */
  const setRowsEnabled = useCallback(
    (names: ReadonlySet<string>, selected: boolean) => {
      if (names.size === 0) return;
      setRows((current) =>
        current.map((row) => (names.has(row.upstream_model) ? { ...row, selected } : row)),
      );
      let touched = false;
      for (const row of rows) {
        if (!names.has(row.upstream_model) || row.selected === selected) continue;
        pending.current.set(row.upstream_model, {
          ...(pending.current.get(row.upstream_model) ?? {}),
          selected,
        });
        touched = true;
      }
      if (!touched) return;
      setDraftCount(pending.current.size);
      conflictRetried.current = false;
    },
    [rows],
  );

  /** 单独勾选左列的选择框。纯界面状态，不进草稿、不推进配置版本。 */
  const toggleSelected = useCallback((upstreamModel: string, on: boolean) => {
    setSelection((current) => {
      const next = new Set(current);
      if (on) next.add(upstreamModel);
      else next.delete(upstreamModel);
      return next;
    });
  }, []);

  /** 表头复选框：全选 / 取消全选**当前列表里的行**（受搜索与筛选影响）。 */
  const selectAllVisible = useCallback(
    (on: boolean) => {
      setSelection((current) => {
        const next = new Set(current);
        for (const row of selectable) {
          if (on) next.add(row.upstream_model);
          else next.delete(row.upstream_model);
        }
        return next;
      });
    },
    [selectable],
  );

  const clearSelection = useCallback(() => setSelection(new Set()), []);

  /**
   * 移除若干行。**只记草稿、不弹二次确认**：点「保存」之前这些行都还在服务端
   * 的目录里，反悔可以点「撤销移除」，或者直接关掉弹窗放弃整批改动。
   */
  const removeRows = useCallback((rowsToRemove: AccountModel[]) => {
    if (rowsToRemove.length === 0) return;
    const names = new Set(rowsToRemove.map((row) => row.upstream_model));
    setRows((current) => current.filter((row) => !names.has(row.upstream_model)));
    setRemovedRows((current) => [
      ...current.filter((row) => !names.has(row.upstream_model)),
      ...rowsToRemove,
    ]);
    setSelection((current) => {
      const next = new Set(current);
      for (const name of names) next.delete(name);
      return next;
    });
    for (const name of names) {
      pending.current.set(name, {
        ...(pending.current.get(name) ?? {}),
        delete: true,
      });
    }
    setDraftCount(pending.current.size);
    conflictRetried.current = false;
    setNotice(
      rowsToRemove.length === 1
        ? `已移除「${rowsToRemove[0]!.upstream_model}」，点「保存」生效。`
        : `已移除 ${rowsToRemove.length} 个模型，点「保存」生效。`,
    );
  }, []);

  /** 撤销本次草稿里的全部移除：行回到列表，草稿里的 delete 标记一并清掉。 */
  const undoRemove = useCallback(() => {
    if (removedRows.length === 0) return;
    const restored = removedRows;
    setRows((current) => [...current, ...restored]);
    for (const row of restored) {
      const change = pending.current.get(row.upstream_model);
      if (!change) continue;
      if (
        change.alias === undefined &&
        change.selected === undefined &&
        change.manual_call_price === undefined &&
        change.media_capabilities === undefined
      ) {
        pending.current.delete(row.upstream_model);
      } else {
        delete change.delete;
        pending.current.set(row.upstream_model, change);
      }
    }
    setRemovedRows([]);
    setDraftCount(pending.current.size);
    setNotice(`已恢复 ${restored.length} 个模型。`);
  }, [removedRows]);

  /** 可用于测试的上游模型：已启用、且没有被上游移除。 */
  const testableModels = useMemo(
    () => rows.filter((row) => row.selected && !row.missing).map((row) => row.upstream_model),
    [rows],
  );
  const defaultTestModel = testableModels[0] ?? "";

  /**
   * 测试连接（New API 式）：用**已保存**的凭据发一次真实 `hi`。
   *
   * 不先落库草稿：测试打的是服务端手上那份配置，草稿里刚勾的模型还不存在。
   * 逐把 Key 的结果由后台给出；通过测试的 Key 会被后台解除硬停，所以测完
   * 顺手刷新一次全局数据，列表上的"Key 失效"徽标才不会残留在已经通了的 Key 上。
   */
  const runTest = async (model?: string) => {
    if (!account || testing) return;
    const target = (model ?? testModel ?? defaultTestModel).trim();
    if (!target) {
      toast.error("请先启用至少一个模型再测试");
      return;
    }
    setTestOpen(true);
    setTestModel(target);
    setTesting(true);
    try {
      const result = await api.testAccount(account.id, target);
      setTestResult(result);
      if (result.ok) {
        toast.success(`连接正常：${result.message}`);
      } else {
        toast.error(result.message);
      }
      if (result.ok || (result.healthy_keys ?? 0) > 0) {
        void onChangedRef.current().catch(() => undefined);
      }
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "测试失败");
    } finally {
      setTesting(false);
    }
  };
  const runTestRef = useRef(runTest);
  runTestRef.current = runTest;
  const handleRowTest = useCallback((model: string) => {
    void runTestRef.current(model);
  }, []);

  const refreshUpstream = async () => {
    if (!account) return;
    setFetching(true);
    setNotice(null);
    try {
      // 拉取会用上游目录 + 服务端的选择集重新合并出一份目录，草稿必须先落库。
      if (!(await commitDraft())) return;
      const list = await api.refreshAccountModels(account.id);
      setRows(list);
      const created = list.filter((row) => row.is_new).length;
      const missing = list.filter((row) => row.missing).length;
      const priced = list.filter((row) => row.effective_call_price != null).length;
      setNotice(
        `已拉取 ${list.length} 个模型${created > 0 ? ` · 新增 ${created}` : ""}${
          priced > 0 ? ` · 按次 ${priced}` : ""
        }${missing > 0 ? ` · 消失 ${missing}` : ""}`,
      );
      toast.success(`已同步 ${list.length} 个模型`);
      await onChanged();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "拉取失败，已保留原目录");
    } finally {
      setFetching(false);
    }
  };

  const refreshCallPrices = async () => {
    if (!account) return;
    setBusy("call-prices");
    setNotice(null);
    try {
      if (!(await commitDraft())) return;
      const res = await api.refreshAccountCallPrices(account.id);
      setRows(res.models);
      setNotice(res.notice);
      if (res.downstream_synced === false && res.downstream_error) {
        toast.error(`下游售价刷新失败：${res.downstream_error}`);
      } else {
        toast.success(res.notice);
      }
      await onChanged();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "同步按次价格失败");
    } finally {
      setBusy(null);
    }
  };

  const addModel = async () => {
    if (!account || !newUpstream.trim()) return;
    const priceErr = validateOptionalCallPrice(newCallPrice);
    if (priceErr) {
      toast.error(`按次单价填写有误：${priceErr}`);
      return;
    }
    setBusy("add");
    try {
      if (!(await commitDraft())) return;
      await api.addManualModel(
        account.id,
        newUpstream.trim(),
        newAlias.trim(),
        newCallPrice.trim() || undefined,
      );
      setNewUpstream("");
      setNewAlias("");
      setNewCallPrice("");
      setAdding(false);
      await load();
      toast.success("模型已加入");
      await onChanged();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "添加失败");
    } finally {
      setBusy(null);
    }
  };

  /**
   * 一键移除目录里所有"上游已消失"的模型（§16.5）。
   *
   * 这是唯一一个会连带撤下调度目标的批量动作，所以走二次确认。托管与非托管
   * 都能用：托管下这些行本来就不参与调度，清掉只是把列表收拾干净。
   */
  const removeMissing = async () => {
    if (!account) return;
    setConfirmRemoveMissing(false);
    setBusy("missing");
    try {
      // 这次清理会重写服务端目录，草稿必须先落库，否则回来的新目录会把用户
      // 还没保存的改动整体覆盖（与「获取上游模型」同一条规矩）。
      if (!(await commitDraft())) return;
      const result = await api.removeMissingAccountModels(account.id);
      await load();
      toast.success(`已移除 ${result.removed} 个上游已消失的模型`);
      await onChanged();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "移除失败");
    } finally {
      setBusy(null);
    }
  };

  const syncManaged = async () => {
    if (!account) return;
    setBusy("sync");
    try {
      const result = await api.syncAccountModels(account.id);
      await load();
      toast.success(`已托管 ${result.managed_models} 个模型`);
      await onChanged();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "同步失败");
    } finally {
      setBusy(null);
    }
  };

  return (
    <>
      <Modal
        open={open}
        // 关闭前不补交草稿：写只发生在「保存」。带着未保存的改动关窗时，
        // Modal 的 dirty 守卫会先问一次"放弃未保存的修改？"。
        onClose={onClose}
        // 草稿之外，"正在输入但还没点「加入待保存」"的内容同样算脏：
        // 行内改名框与添加模型表单填了一半就关窗，输入会无声消失。
        dirty={(() => {
          if (draftCount > 0) return true;
          if (editing !== null) {
            const editingRow = rows.find((item) => item.upstream_model === editing);
            const baseAlias = editingRow && hasDownstreamName(editingRow) ? editingRow.public_name : "";
            const baseCall = editingRow?.manual_call_price ?? "";
            if (
              editAlias.trim() !== baseAlias ||
              editCallPrice.trim() !== baseCall ||
              editTokenPrices.input.trim() !== (editingRow?.manual_input_price ?? "") ||
              editTokenPrices.output.trim() !== (editingRow?.manual_output_price ?? "") ||
              editTokenPrices.cacheRead.trim() !== (editingRow?.manual_cache_read_price ?? "") ||
              editTokenPrices.cacheWrite.trim() !== (editingRow?.manual_cache_write_price ?? "") ||
              !mediaCapabilitiesEqual(editingRow?.media_capabilities ?? null, editMediaCaps)
            ) {
              return true;
            }
          }
          return (
            adding &&
            (newUpstream.trim() !== "" ||
              newAlias.trim() !== "" ||
              newCallPrice.trim() !== "")
          );
        })()}
        title={account ? `模型管理 · ${account.name}` : "模型管理"}
        className="model-selection-modal"
        footer={
          <>
            <span className="model-foot-summary">
              {loading
                ? "加载中…"
                : `${rows.length} 个 · ${enabledCount} 启用`}
              {!loading && renamedCount > 0 && ` · ${renamedCount} 改名`}
              {!loading && pricedCount > 0 && ` · ${pricedCount} 按次`}
              {!loading && blockedCount > 0 && ` · ${blockedCount} 隐藏`}
              {removedCount > 0 &&
                ` · 移除 ${removedCount} 项（${removedTargets} 个目标）`}
            </span>
            {removedCount > 0 && (
              <Button size="sm" variant="ghost" onClick={undoRemove} disabled={rowBusy}>
                撤销移除
              </Button>
            )}
            {draftCount > 0 && <span className="dirty-badge">{draftCount} 项未保存</span>}
            <div className="spacer" />
            <Button
              variant="primary"
              onClick={() => void commitDraft()}
              disabled={draftCount === 0 || rowBusy}
              title={draftCount === 0 ? "暂无改动" : "保存全部改动"}
            >
              {saving ? "保存中…" : "保存"}
            </Button>
          </>
        }
      >
        <div className="model-dialog-content">
          {account?.group_id === null && (
            <div className="model-strip is-info">
              <span className="model-strip-text">未分配分组，暂不参与调度。</span>
            </div>
          )}
          {managed && (
            <div className="model-strip is-info">
              <span className="model-strip-text">自动同步已开启，仅可修改下游名与价格。</span>
            </div>
          )}
          {missingCount > 0 && (
            <div className="model-strip is-warn">
              <span className="model-strip-text">
                {missingCount} 个模型已从上游消失，已暂停调度。
              </span>
              <button
                type="button"
                className="link-button"
                onClick={() => setConfirmRemoveMissing(true)}
                disabled={rowBusy}
              >
                清理
              </button>
            </div>
          )}
          {notice && (
            <div className="model-strip is-notice" role="status">
              <span className="model-strip-text">{notice}</span>
              <button type="button" className="link-button" onClick={() => setNotice(null)}>
                关闭
              </button>
            </div>
          )}

          <div className="model-manager-toolbar">
            <div className="input-with-icon list-search">
              <IconSearch size={14} />
              <input
                className="input"
                value={query}
                placeholder="搜索模型名"
                aria-label="搜索模型"
                onChange={(event) => setQuery(event.target.value)}
              />
            </div>
            <label className="filter-toggle">
              <input
                type="checkbox"
                checked={onlyEnabled}
                onChange={(event) => setOnlyEnabled(event.target.checked)}
              />
              仅启用
            </label>
            {(pricedCount > 0 || onlyPerCall) && (
              <label className="filter-toggle">
                <input
                  type="checkbox"
                  checked={onlyPerCall}
                  onChange={(event) => setOnlyPerCall(event.target.checked)}
                />
                仅按次{pricedCount > 0 ? ` (${pricedCount})` : ""}
              </label>
            )}
            <select
              className="select select-sm"
              value={sortBy}
              aria-label="模型排序方式"
              onChange={(event) =>
                setSortBy(event.target.value as "name" | "call_price_asc" | "call_price_desc")
              }
            >
              <option value="name">按名称</option>
              <option value="call_price_asc">按次价 ↑</option>
              <option value="call_price_desc">按次价 ↓</option>
            </select>
            <span className="model-toolbar-divider" aria-hidden="true" />
            <span
              className="model-toolbar-switch"
              title="开启后仅暴露已填写下游模型名的模型"
            >
              <Switch
                checked={hideOriginal}
                onChange={(next) => void saveHideOriginal(next)}
                label="隐藏上游名"
              />
            </span>
            <div className="model-toolbar-actions">
              <Button
                size="sm"
                variant="ghost"
                icon={
                  busy === "call-prices" ? (
                    <span className="spinner spinner-sm" aria-hidden="true" />
                  ) : (
                    <IconRefresh size={13} />
                  )
                }
                title={rows.length === 0 ? "请先拉取上游模型" : "同步上游单价，并同步刷新下游售价"}
                onClick={() => void refreshCallPrices()}
                disabled={rows.length === 0 || fetching || busy !== null || saving}
              >
                {busy === "call-prices" ? "同步中…" : "同步单价"}
              </Button>
              <Button
                size="sm"
                variant="ghost"
                icon={
                  testing ? (
                    <span className="spinner spinner-sm" aria-hidden="true" />
                  ) : (
                    <IconPlug size={13} />
                  )
                }
                aria-expanded={testOpen}
                title={testableModels.length === 0 ? "请先启用至少一个模型" : "逐 Key 测试连接"}
                onClick={() => {
                  if (!testOpen) setTestModel(defaultTestModel);
                  setTestOpen((current) => !current);
                }}
              >
                {testing ? "测试中…" : "测试连接"}
              </Button>
              {!managed && (
                <Button
                  size="sm"
                  variant="ghost"
                  icon={<IconPlus size={13} />}
                  onClick={() => setAdding((current) => !current)}
                  disabled={adding || busy !== null}
                >
                  添加模型
                </Button>
              )}
              {missingCount > 0 && (
                <Button
                  size="sm"
                  variant="danger"
                  icon={<IconTrash size={13} />}
                  onClick={() => setConfirmRemoveMissing(true)}
                  disabled={rowBusy}
                >
                  清理消失 ({missingCount})
                </Button>
              )}
              {managed && (
                <Button
                  size="sm"
                  variant="secondary"
                  icon={
                    busy === "sync" ? (
                      <span className="spinner spinner-sm" aria-hidden="true" />
                    ) : (
                      <IconRefresh size={13} />
                    )
                  }
                  onClick={() => void syncManaged()}
                  disabled={busy !== null}
                >
                  {busy === "sync" ? "同步中…" : "立即同步"}
                </Button>
              )}
              <Button
                size="sm"
                variant="primary"
                icon={
                  fetching ? (
                    <span className="spinner spinner-sm" aria-hidden="true" />
                  ) : (
                    <IconRefresh size={13} />
                  )
                }
                onClick={() => void refreshUpstream()}
                disabled={fetching || busy !== null || saving}
              >
                {fetching ? "拉取中…" : "获取上游模型"}
              </Button>
            </div>
          </div>

          {testOpen && (
            <div className="test-panel" role="region" aria-label="测试连接">
              <div className="test-panel-head">
                <div className="row" style={{ gap: 8, flexWrap: "wrap" }}>
                  <span className="micro">测试连接</span>
                  {testResult ? (
                    <Badge tone={testResult.ok ? "success" : "danger"} dot>
                      {testResult.ok ? "通过" : "失败"}
                      {testResult.latency_ms > 0 ? ` · ${testResult.latency_ms} ms` : ""}
                    </Badge>
                  ) : (
                    <span className="text-faint" style={{ fontSize: 12 }}>
                      发送测试请求，不计入统计
                    </span>
                  )}
                </div>
                <div className="row" style={{ gap: 8 }}>
                  <select
                    className="select select-sm"
                    value={testModel || defaultTestModel}
                    aria-label="测试用的上游模型"
                    onChange={(event) => setTestModel(event.target.value)}
                    disabled={testing || testableModels.length === 0}
                  >
                    {testableModels.length === 0 && <option value="">无可用模型</option>}
                    {(testModel && !testableModels.includes(testModel)
                      ? [testModel, ...testableModels]
                      : testableModels
                    ).map((name) => (
                      <option key={name} value={name}>
                        {name}
                      </option>
                    ))}
                  </select>
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={testing || testableModels.length === 0}
                    onClick={() => void runTest(testModel || defaultTestModel)}
                  >
                    {testing ? "测试中…" : "开始测试"}
                  </Button>
                  <Button size="sm" variant="ghost" onClick={() => setTestOpen(false)}>
                    收起
                  </Button>
                </div>
              </div>
              {testResult && (
                <div className="test-panel-body">
                  <div className="test-result">
                    <span className={`test-result-badge ${testResult.ok ? "is-ok" : "is-fail"}`}>
                      {testResult.ok ? <IconCheck size={13} /> : <IconX size={13} />}
                      {testResult.ok ? "连接正常" : "连接失败"}
                    </span>
                    <span className="text-dim">{testResult.message}</span>
                    {testResult.key_total ? (
                      <span className="text-faint tabular">
                        {testResult.healthy_keys ?? 0}/{testResult.key_total} 把 Key 可用
                      </span>
                    ) : null}
                  </div>
                  {(testResult.keys?.length ?? 0) > 0 && (
                    <div className="test-key-list">
                      {testResult.keys?.map((key) => (
                        <div className="test-key-row" key={key.id}>
                          <span className="test-key-name">
                            <Badge tone={key.ok ? "success" : "danger"} dot>
                              {key.ok ? "通过" : "失败"}
                            </Badge>
                            {key.label}
                          </span>
                          <span className="test-key-meta">
                            <span className="tabular">{key.latency_ms} ms</span>
                            <span className="cell-truncate" title={key.message}>
                              {key.message}
                            </span>
                          </span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )}
            </div>
          )}

          {selectedRows.length > 0 && (
            <div className="model-batch-bar" role="toolbar" aria-label="批量操作">
              <span className="tabular model-batch-count">已选 {selectedRows.length} 项</span>
              <Button
                size="sm"
                onClick={() => setRowsEnabled(selectedNames, true)}
                disabled={managed || rowBusy}
              >
                启用
              </Button>
              <Button
                size="sm"
                onClick={() => setRowsEnabled(selectedNames, false)}
                disabled={managed || rowBusy}
              >
                停用
              </Button>
              <Button
                size="sm"
                variant="danger"
                icon={<IconTrash size={13} />}
                onClick={() => removeRows(selectedRows)}
                disabled={managed || rowBusy}
              >
                删除
              </Button>
              <span className="spacer" />
              <button type="button" className="link-button" onClick={clearSelection}>
                取消选择
              </button>
            </div>
          )}

          {adding && !managed && (
            <div className="model-add-row model-add-row-plain">
              <input
                className="input mono"
                value={newUpstream}
                placeholder="上游模型名"
                aria-label="上游模型名"
                onChange={(event) => setNewUpstream(event.target.value)}
              />
              <input
                className="input mono"
                value={newAlias}
                placeholder="下游模型名（可选）"
                aria-label="下游模型名"
                list="akhub-group-model-names"
                onChange={(event) => setNewAlias(event.target.value)}
              />
              <input
                className="input mono"
                inputMode="decimal"
                value={newCallPrice}
                placeholder="按次单价（可选）"
                aria-label="按次基准单价"
                onChange={(event) => setNewCallPrice(event.target.value)}
              />
              <Button
                size="sm"
                variant="primary"
                icon={
                  busy === "add" ? (
                    <span className="spinner spinner-sm" aria-hidden="true" />
                  ) : (
                    <IconPlus size={13} />
                  )
                }
                onClick={() => void addModel()}
                disabled={busy !== null || !newUpstream.trim()}
              >
                添加
              </Button>
              <Button size="sm" variant="ghost" onClick={() => setAdding(false)}>
                取消
              </Button>
            </div>
          )}

          <datalist id="akhub-group-model-names">
            {existingNames.map((name) => (
              <option key={name} value={name} />
            ))}
          </datalist>

          {rows.length === 0 ? (
            <div className="model-empty-wrap">
              <div className="empty">
                <div className="empty-title">还没有模型</div>
                <p className="empty-desc">点「获取上游模型」拉取，或手动添加。</p>
                {!managed && (
                  <Button variant="primary" icon={<IconPlus size={13} />} onClick={() => setAdding(true)}>
                    手动添加
                  </Button>
                )}
              </div>
            </div>
          ) : (
            <div className="model-manager-wrap">
              <table className="data model-manager-table model-manager-table-wide">
                <thead>
                  <tr>
                    <th className="model-checkbox-cell">
                      <input
                        type="checkbox"
                        checked={allVisibleSelected}
                        disabled={managed || rowBusy || selectable.length === 0}
                        aria-label="全选当前列表"
                        title={`全选当前 ${selectable.length} 个模型`}
                        onChange={(event) => selectAllVisible(event.target.checked)}
                      />
                    </th>
                    <th>上游模型</th>
                    <th>下游模型名</th>
                    <th>可用名称</th>
                    <th title="折后成本与下游售价对比">价格</th>
                    <th title={managed ? "由自动同步托管" : "点击切换启用状态"}>状态</th>
                    <th>操作</th>
                  </tr>
                </thead>
                <tbody>
                  {visible.length === 0 ? (
                    <tr>
                      <td colSpan={7} className="table-empty-cell">
                        没有符合条件的模型
                      </td>
                    </tr>
                  ) : (
                    visible.map((row) => {
                      const isEditing = editing === row.upstream_model;
                      return (
                        <ModelRow
                          key={row.upstream_model}
                          row={row}
                          accountMultiplier={accountMultiplier}
                          accountMediaCapabilities={account?.media_capabilities ?? null}
                          renamed={hasDownstreamName(row)}
                          hiddenWithoutName={hideOriginal && !hasDownstreamName(row)}
                          hideOriginal={hideOriginal}
                          isEditing={isEditing}
                          managed={managed}
                          locked={rowBusy}
                          editAlias={isEditing ? editAlias : ""}
                          editCallPrice={isEditing ? editCallPrice : ""}
                          editTokenPrices={isEditing ? editTokenPrices : EMPTY_TOKEN_DRAFT}
                          editMediaCaps={isEditing ? editMediaCaps : null}
                          mergeSuggestions={isEditing ? mergeSuggestions : NO_NAMES}
                          existingNames={isEditing ? existingNames : NO_NAMES}
                          onEdit={beginEdit}
                          onCancelEdit={cancelEdit}
                          onAliasChange={setEditAlias}
                          onCallPriceChange={setEditCallPrice}
                          onTokenPricesChange={setEditTokenPrices}
                          onMediaCapsChange={setEditMediaCaps}
                          onSave={saveEdit}
                          onToggle={toggleRow}
                          selected={selectedNames.has(row.upstream_model)}
                          onSelect={toggleSelected}
                          onRemove={removeRows}
                          onTest={handleRowTest}
                          testingModel={testing ? testModel : null}
                        />
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </Modal>

      <ConfirmDialog
        open={confirmWarnings !== null}
        title="这些模型最近 24 小时有流量"
        danger
        confirmLabel="仍然停用"
        message={
          <>
            {confirmWarnings?.map((warning) => (
              <span key={warning.public_name} style={{ display: "block" }}>
                「{warning.public_name}」最近 24 小时有 {warning.calls} 次调用。
              </span>
            ))}
            停用或删除后，下游再请求这些模型会直接失败。
          </>
        }
        onClose={() => {
          // 用户不愿意停用这些有流量的模型：丢掉这批草稿，回到服务端的目录真相。
          setConfirmWarnings(null);
          forgetDraft();
          void load();
        }}
        onConfirm={() => void commitDraft(true)}
      />

      <ConfirmDialog
        open={confirmRemoveMissing}
        title="移除上游已消失的模型"
        danger
        confirmLabel={`移除 ${missingCount} 个模型`}
        message={
          <>
            {rows
              .filter((row) => row.missing)
              .slice(0, 8)
              .map((row) => (
                <span key={row.upstream_model} className="mono" style={{ display: "block" }}>
                  {row.upstream_model}
                </span>
              ))}
            {missingCount > 8 && <span style={{ display: "block" }}>…等共 {missingCount} 个</span>}
            这些模型已不在上游列表里，目标已停用。移除后目录不再保留，上游恢复提供时会作为新模型重新出现。
          </>
        }
        onClose={() => setConfirmRemoveMissing(false)}
        onConfirm={() => void removeMissing()}
      />
    </>
  );
}

/**
 * 表格里的一行（含展开的改名表单）。
 *
 * `memo` 是必需的：一个账号几百个模型时，勾一个选择框不该让整张表重渲染。
 * 因此回调都做成“接收上游模型名”的稳定函数，未处于编辑态的行拿到的是
 * 全等的空数组。
 */
const ModelRow = memo(function ModelRow({
  row,
  accountMultiplier,
  accountMediaCapabilities,
  renamed,
  hiddenWithoutName,
  hideOriginal,
  isEditing,
  managed,
  locked,
  selected,
  editAlias,
  editCallPrice,
  editTokenPrices,
  editMediaCaps,
  mergeSuggestions,
  existingNames,
  onEdit,
  onCancelEdit,
  onAliasChange,
  onCallPriceChange,
  onTokenPricesChange,
  onMediaCapsChange,
  onSave,
  onToggle,
  onSelect,
  onRemove,
  onTest,
  testingModel,
}: {
  row: AccountModel;
  accountMultiplier: string;
  accountMediaCapabilities: MediaCapability[] | null;
  renamed: boolean;
  hiddenWithoutName: boolean;
  hideOriginal: boolean;
  isEditing: boolean;
  managed: boolean;
  /** 有服务端动作在途（保存 / 拉取 / 添加）：行内操作暂时锁住。 */
  locked: boolean;
  /** 是否被左列的选择框选中。选择只服务批量操作，与「启用 / 停用」是两回事。 */
  selected: boolean;
  editAlias: string;
  editCallPrice: string;
  editTokenPrices: TokenPriceDraft;
  editMediaCaps: MediaCapability[] | null;
  mergeSuggestions: string[];
  existingNames: string[];
  onEdit: (upstreamModel: string) => void;
  onCancelEdit: () => void;
  onAliasChange: (value: string) => void;
  onCallPriceChange: (value: string) => void;
  onTokenPricesChange: (value: TokenPriceDraft) => void;
  onMediaCapsChange: (value: MediaCapability[] | null) => void;
  onSave: () => void;
  onToggle: (upstreamModel: string, selected: boolean) => void;
  onSelect: (upstreamModel: string, on: boolean) => void;
  onRemove: (rows: AccountModel[]) => void;
  onTest: (upstreamModel: string) => void;
  /** 正在测试的那个上游模型名；别的行显示为禁用态。 */
  testingModel: string | null;
}) {
  const names = exposedNames(row, hideOriginal);
  const [mediaOpen, setMediaOpen] = useState(false);
  const [pickerOpen, setPickerOpen] = useState(false);

  useEffect(() => {
    setMediaOpen(false);
    setPickerOpen(false);
  }, [isEditing]);

  const selectableNames = useMemo(
    () => existingNames.filter((name) => name !== row.public_name),
    [existingNames, row.public_name],
  );
  const filteredPickerNames = useMemo(() => {
    const needle = editAlias.trim().toLowerCase();
    if (!needle) return selectableNames;
    const matched = selectableNames.filter((name) => name.toLowerCase().includes(needle));
    return matched.length > 0 ? matched : selectableNames;
  }, [selectableNames, editAlias]);

  const hasTokenOverride =
    editTokenPrices.input.trim() !== "" ||
    editTokenPrices.output.trim() !== "" ||
    editTokenPrices.cacheRead.trim() !== "" ||
    editTokenPrices.cacheWrite.trim() !== "" ||
    row.manual_input_price != null ||
    row.manual_output_price != null ||
    row.manual_cache_read_price != null ||
    row.manual_cache_write_price != null;

  const hasOfficialTokenPrice =
    row.official_input_price != null ||
    row.official_output_price != null ||
    row.official_cache_read_price != null ||
    row.official_cache_write_price != null;

  const officialApplied =
    hasOfficialTokenPrice &&
    tokenPriceMatchesOfficial(editTokenPrices.input, row.official_input_price) &&
    tokenPriceMatchesOfficial(editTokenPrices.output, row.official_output_price) &&
    tokenPriceMatchesOfficial(editTokenPrices.cacheRead, row.official_cache_read_price) &&
    tokenPriceMatchesOfficial(editTokenPrices.cacheWrite, row.official_cache_write_price);

  const missingOfficialLabels = [
    row.official_input_price == null ? "输入" : null,
    row.official_output_price == null ? "输出" : null,
    row.official_cache_read_price == null ? "缓读" : null,
    row.official_cache_write_price == null ? "缓写" : null,
  ].filter((label): label is string => label !== null);

  const officialTooltip = hasOfficialTokenPrice
    ? `${[
        row.official_input_price != null ? `入 $${row.official_input_price}` : null,
        row.official_output_price != null ? `出 $${row.official_output_price}` : null,
        row.official_cache_read_price != null ? `缓读 $${row.official_cache_read_price}` : null,
        row.official_cache_write_price != null ? `缓写 $${row.official_cache_write_price}` : null,
      ]
        .filter(Boolean)
        .join(" / ")} USD/MTok${
        missingOfficialLabels.length > 0
          ? `（不含${missingOfficialLabels.join("/")}，保留原值）`
          : ""
      }`
    : undefined;

  const mediaStatusLabel =
    editMediaCaps === null
      ? accountMediaCapabilities == null
        ? "沿用账号"
        : accountMediaCapabilities.length === 0
          ? "沿用账号（已禁用）"
          : `沿用账号（${accountMediaCapabilities.length} 项）`
      : editMediaCaps.length === 0
        ? "已禁用全部"
        : `已覆盖 ${editMediaCaps.length} 项`;

  const handleInputKeyDown = (event: React.KeyboardEvent<HTMLInputElement>) => {
    if (event.key === "Enter" && !event.nativeEvent.isComposing && !locked) {
      event.preventDefault();
      onSave();
    }
  };

  return (
    <>
      <tr
        className={[
          row.missing ? "is-missing" : "",
          isEditing ? "is-editing-parent" : "",
        ]
          .filter(Boolean)
          .join(" ") || undefined}
      >
        <td className="model-checkbox-cell">
          <input
            type="checkbox"
            checked={selected}
            disabled={managed || row.missing || locked}
            aria-label={`选择 ${row.upstream_model}`}
            title={row.missing ? "上游已消失" : "选中以批量操作"}
            onChange={(event) => onSelect(row.upstream_model, event.target.checked)}
          />
        </td>
        <td>
          <div className="mono cell-strong cell-truncate" title={row.upstream_model}>
            {row.upstream_model}
          </div>
          {(row.is_new || row.media_capabilities != null) && (
            <div className="model-row-badges">
              {row.is_new && <Badge tone="info">新增</Badge>}
              {row.media_capabilities != null && (
                <Badge
                  tone="neutral"
                  title={formatMediaCapabilitiesTitle(row.media_capabilities, "媒体能力覆盖")}
                >
                  {row.media_capabilities.length > 0
                    ? `媒体 ${row.media_capabilities.length}`
                    : "媒体禁用"}
                </Badge>
              )}
            </div>
          )}
        </td>
        <td>
          {renamed ? (
            <div className="mono cell-strong cell-truncate" title={row.public_name}>
              {row.public_name}
            </div>
          ) : (
            <span className="text-faint">同上游</span>
          )}
        </td>
        <td>
          {names.length === 0 ? (
            <Badge
              tone="warn"
              title={hiddenWithoutName ? "未设下游名，已被账号开关隐藏" : undefined}
            >
              不可用
            </Badge>
          ) : (
            <div className="model-exposed-names">
              {names.map((name) => (
                <span key={name} className="model-exposed-chip mono" title={name}>
                  {name}
                </span>
              ))}
            </div>
          )}
        </td>
        <td>
          {row.effective_call_price != null ? (
            <div className="model-price-stack">
              <div className="model-price-main">
                <span className="mono cell-strong">{row.effective_call_price}/次</span>
                <Badge tone={row.call_price_source === "manual" ? "accent" : "info"}>
                  {row.call_price_source === "manual" ? "手动" : "API"}
                </Badge>
              </div>
              {(() => {
                const base = row.manual_call_price ?? row.upstream_call_price;
                const notes: string[] = [];
                if (base && base !== row.effective_call_price) {
                  notes.push(`${base} × ${accountMultiplier}`);
                }
                if (
                  row.call_price_source === "manual" &&
                  row.upstream_call_price != null &&
                  row.upstream_call_price !== row.manual_call_price
                ) {
                  notes.push(`上游 ${row.upstream_call_price}`);
                }
                return notes.length > 0 ? (
                  <span className="mono model-price-meta">{notes.join(" · ")}</span>
                ) : null;
              })()}
              {row.upstream_call_price_tiers &&
                Object.keys(row.upstream_call_price_tiers).length > 0 && (
                  <span className="mono model-price-meta">
                    {Object.entries(row.upstream_call_price_tiers)
                      .map(([tier, price]) => `${tier}: ${price}`)
                      .join(" · ")}
                  </span>
                )}
              {(() => {
                const down = formatDownstreamPriceSummary(row, "call");
                return down ? (
                  <span className="mono model-price-sub" title={downstreamPriceTitle(row)}>
                    下游 {down}
                  </span>
                ) : null;
              })()}
            </div>
          ) : row.effective_video_price != null || row.upstream_video_price != null ? (
            <div className="model-price-stack">
              <div className="model-price-main">
                <span className="mono cell-strong">
                  {row.effective_video_price ?? row.upstream_video_price}/秒
                </span>
                <Badge tone="info">视频</Badge>
              </div>
              {row.upstream_video_price != null &&
                row.effective_video_price != null &&
                row.upstream_video_price !== row.effective_video_price && (
                  <span className="mono model-price-meta">
                    {row.upstream_video_price} × {accountMultiplier}
                  </span>
                )}
              {row.upstream_video_price_tiers &&
                Object.keys(row.upstream_video_price_tiers).length > 0 && (
                  <span className="mono model-price-meta">
                    {Object.entries(row.upstream_video_price_tiers)
                      .map(([tier, price]) => `${tier}: ${price}`)
                      .join(" · ")}
                  </span>
                )}
              {(() => {
                const down = formatDownstreamPriceSummary(row, "video");
                return down ? (
                  <span className="mono model-price-sub" title={downstreamPriceTitle(row)}>
                    下游 {down}
                  </span>
                ) : null;
              })()}
            </div>
          ) : row.effective_input_price != null ||
            row.effective_output_price != null ||
            row.effective_cache_read_price != null ||
            row.effective_cache_write_price != null ||
            row.upstream_input_price != null ||
            row.upstream_output_price != null ||
            row.upstream_cache_read_price != null ||
            row.upstream_cache_write_price != null ||
            row.manual_input_price != null ||
            row.manual_output_price != null ||
            row.manual_cache_read_price != null ||
            row.manual_cache_write_price != null ? (
            <TokenPriceLines
              upstream={{
                input: row.effective_input_price,
                output: row.effective_output_price,
                cacheRead: row.effective_cache_read_price,
                cacheWrite: row.effective_cache_write_price,
              }}
              downstream={{
                input: row.downstream_input_price,
                output: row.downstream_output_price,
                cacheRead: row.downstream_cache_read_price,
                cacheWrite: row.downstream_cache_write_price,
              }}
              official={{
                input: row.official_input_price,
                output: row.official_output_price,
                cacheRead: row.official_cache_read_price,
                cacheWrite: row.official_cache_write_price,
              }}
              upstreamFallback="暂无单价"
              upstreamTitle={(() => {
                const rawUpCur = (row.upstream_price_currency ?? "").trim().toUpperCase();
                const upCur = rawUpCur || "USD";
                const inCur = row.manual_input_price != null ? "USD" : upCur;
                const outCur = row.manual_output_price != null ? "USD" : upCur;
                const inVal = row.manual_input_price ?? row.upstream_input_price ?? "—";
                const outVal = row.manual_output_price ?? row.upstream_output_price ?? "—";
                const usedNonUsd =
                  (row.manual_input_price == null && row.upstream_input_price != null && upCur !== "USD") ||
                  (row.manual_output_price == null && row.upstream_output_price != null && upCur !== "USD");
                const fxNote = usedNonUsd ? ` · ${upCur} 折算 USD` : "";
                return `折后成本（USD/MTok）· 基准 ${inVal} ${inCur}/${outVal} ${outCur} × ${accountMultiplier}${fxNote}`;
              })()}
              upstreamManual={
                row.manual_input_price != null ||
                row.manual_output_price != null ||
                row.manual_cache_read_price != null ||
                row.manual_cache_write_price != null
              }
              officialSource={row.official_price_source}
              officialMatchedModel={row.official_matched_model}
              downstreamTitle={downstreamPriceTitle(row)}
              extraDownstreamNote={formatDownstreamPriceSummary(row, "token")}
            />
          ) : (
            <TokenPriceLines
              upstream={{}}
              downstream={{
                input: row.downstream_input_price,
                output: row.downstream_output_price,
                cacheRead: row.downstream_cache_read_price,
                cacheWrite: row.downstream_cache_write_price,
              }}
              official={{
                input: row.official_input_price,
                output: row.official_output_price,
                cacheRead: row.official_cache_read_price,
                cacheWrite: row.official_cache_write_price,
              }}
              upstreamFallback="暂无单价"
              officialSource={row.official_price_source}
              officialMatchedModel={row.official_matched_model}
              downstreamTitle={downstreamPriceTitle(row)}
              extraDownstreamNote={formatDownstreamPriceSummary(row, "call")}
            />
          )}
        </td>
        <td>
          <div className="model-state-badges">
            {row.missing ? (
              <Badge tone="danger" dot>
                已消失
              </Badge>
            ) : row.managed ? (
              <Badge tone="info" dot title="由自动同步托管">
                托管
              </Badge>
            ) : (
              <button
                type="button"
                className={`model-state-toggle ${row.selected ? "is-on" : "is-off"}`}
                aria-pressed={row.selected}
                disabled={managed || locked}
                title="点击切换启用状态"
                onClick={() => onToggle(row.upstream_model, !row.selected)}
              >
                <span className="model-state-dot" aria-hidden="true" />
                {row.selected ? "已启用" : "已停用"}
              </button>
            )}
            {row.excluded && !row.missing && <Badge tone="warn">手动停用</Badge>}
            {!row.missing && row.downstream_price_status === "missing_price" && (
              <Badge tone="danger" dot title={row.downstream_price_reason ?? "缺价停调"}>
                缺价停调
              </Badge>
            )}
            {!row.missing && row.downstream_price_status === "price_exceeded" && (
              <Badge tone="warn" dot title={row.downstream_price_reason ?? "高于下游售价"}>
                超售价
              </Badge>
            )}
          </div>
        </td>
        <td>
          <div className="cell-actions">
            <Button
              size="sm"
              icon={<IconPlug size={13} />}
              title="测试此模型"
              aria-label={`测试模型 ${row.upstream_model}`}
              onClick={() => onTest(row.upstream_model)}
              disabled={locked || row.missing || testingModel !== null}
            />
            <Button
              size="sm"
              variant={isEditing ? "secondary" : "ghost"}
              icon={isEditing ? <IconX size={13} /> : <IconEdit size={13} />}
              onClick={() => (isEditing ? onCancelEdit() : onEdit(row.upstream_model))}
              disabled={locked}
              aria-expanded={isEditing}
              aria-label={isEditing ? "放弃当前行未保存的修改" : `编辑模型 ${row.upstream_model}`}
              title={isEditing ? "放弃当前行未保存的修改" : "编辑名称与价格"}
            >
              {isEditing ? "取消编辑" : "编辑"}
            </Button>
            <Button
              size="sm"
              variant="danger"
              icon={<IconTrash size={13} />}
              title="移除模型"
              aria-label={`删除模型 ${row.upstream_model}`}
              onClick={() => onRemove([row])}
              disabled={managed || locked}
            />
          </div>
        </td>
      </tr>
      {isEditing && (
        <tr className="model-edit-row">
          <td colSpan={7} className="model-edit-cell">
            <div className="model-edit-panel">
              {/* Row 1: 下游模型名 | 按次单价 | 确定 / 取消 */}
              <div className="model-edit-row-primary">
                <div className="model-edit-field">
                  <div className="model-edit-label-row">
                    <label className="field-label" htmlFor={`alias-${row.upstream_model}`}>
                      下游模型名
                    </label>
                    {editAlias !== "" && (
                      <button
                        type="button"
                        className="link-button model-edit-inline-link"
                        onClick={() => onAliasChange("")}
                      >
                        清空
                      </button>
                    )}
                  </div>
                  <div className="model-edit-input-group">
                    <input
                      id={`alias-${row.upstream_model}`}
                      className="input mono"
                      value={editAlias}
                      list="akhub-group-model-names"
                      placeholder={row.upstream_model}
                      maxLength={100}
                      onKeyDown={handleInputKeyDown}
                      onChange={(event) => onAliasChange(event.target.value)}
                    />
                    {selectableNames.length > 0 && (
                      <Button
                        size="sm"
                        variant={pickerOpen ? "secondary" : "ghost"}
                        className={`model-edit-picker-trigger${pickerOpen ? " is-open" : ""}`}
                        aria-expanded={pickerOpen}
                        onClick={() => setPickerOpen((open) => !open)}
                      >
                        已有名称
                        <IconChevronDown size={13} />
                      </Button>
                    )}
                  </div>
                  {mergeSuggestions.length > 0 && (
                    <div className="model-merge-suggestions">
                      <span>相似：</span>
                      {mergeSuggestions.map((name) => (
                        <button
                          key={name}
                          type="button"
                          className={`model-suggestion mono${editAlias === name ? " is-active" : ""}`}
                          onClick={() => onAliasChange(name)}
                        >
                          {name}
                        </button>
                      ))}
                    </div>
                  )}
                  {selectableNames.length > 0 && (
                    <div
                      className={`model-edit-chip-drawer${pickerOpen ? " is-open" : ""}`}
                      aria-hidden={!pickerOpen}
                    >
                      <div className="model-edit-chip-drawer-inner">
                        {filteredPickerNames.length > 0 ? (
                          <div className="model-edit-chip-list">
                            {filteredPickerNames.map((name) => (
                              <button
                                key={name}
                                type="button"
                                tabIndex={pickerOpen ? 0 : -1}
                                className={`model-suggestion mono${editAlias === name ? " is-active" : ""}`}
                                onClick={() => {
                                  onAliasChange(name);
                                  setPickerOpen(false);
                                }}
                              >
                                {name}
                              </button>
                            ))}
                          </div>
                        ) : (
                          <div className="model-edit-chip-empty">无匹配名称</div>
                        )}
                      </div>
                    </div>
                  )}
                </div>

                <div className="model-edit-field">
                  <div className="model-edit-label-row">
                    <label className="field-label" htmlFor={`call-price-${row.upstream_model}`}>
                      按次单价
                    </label>
                    {(editCallPrice.trim() !== "" || row.manual_call_price != null) && (
                      <button
                        type="button"
                        className="link-button model-edit-inline-link"
                        onClick={() => onCallPriceChange("")}
                      >
                        {row.upstream_call_price != null ? "恢复上游" : "清除"}
                      </button>
                    )}
                  </div>
                  <input
                    id={`call-price-${row.upstream_model}`}
                    className="input mono"
                    inputMode="decimal"
                    value={editCallPrice}
                    placeholder={
                      row.upstream_call_price != null
                        ? `跟随上游 ${row.upstream_call_price}`
                        : "留空按 Token 计费"
                    }
                    onKeyDown={handleInputKeyDown}
                    onChange={(event) => onCallPriceChange(event.target.value)}
                  />
                  {(() => {
                    const candidateBase =
                      editCallPrice.trim() !== ""
                        ? editCallPrice.trim()
                        : (row.upstream_call_price ?? null);
                    const preview = computeEffectiveCallPrice(candidateBase, accountMultiplier);
                    const down = formatDownstreamPriceSummary(row, "call", true);
                    if (preview === null && !down) return null;
                    const parts: string[] = [];
                    if (preview !== null && candidateBase !== null) {
                      parts.push(`折后 ${preview}/次（× ${accountMultiplier}）`);
                    }
                    if (down) parts.push(`下游 ${down}`);
                    return <span className="model-edit-preview mono">{parts.join(" · ")}</span>;
                  })()}
                </div>

                <div className="model-edit-actions">
                  <Button
                    variant="primary"
                    size="sm"
                    icon={<IconCheck size={13} />}
                    onClick={onSave}
                    disabled={locked}
                  >
                    确定
                  </Button>
                  <Button size="sm" icon={<IconX size={13} />} onClick={onCancelEdit} disabled={locked}>
                    取消
                  </Button>
                </div>
              </div>

              {/* Row 2: Token 基准单价 4 等列 */}
              <div className="model-edit-row-tokens">
                <div className="model-edit-label-row">
                  <span className="field-label">Token 基准单价（$/MTok，倍率前）</span>
                  {(hasOfficialTokenPrice || hasTokenOverride) && (
                    <div className="model-edit-label-actions">
                      {hasOfficialTokenPrice && (
                        <button
                          type="button"
                          className={`link-button model-edit-inline-link${officialApplied ? " is-muted" : ""}`}
                          disabled={locked || officialApplied}
                          title={officialTooltip}
                          onClick={() =>
                            onTokenPricesChange({
                              input: row.official_input_price ?? editTokenPrices.input,
                              output: row.official_output_price ?? editTokenPrices.output,
                              cacheRead: row.official_cache_read_price ?? editTokenPrices.cacheRead,
                              cacheWrite: row.official_cache_write_price ?? editTokenPrices.cacheWrite,
                            })
                          }
                        >
                          {officialApplied ? "已套用官方价" : "套用官方价"}
                        </button>
                      )}
                      {hasTokenOverride && (
                        <button
                          type="button"
                          className="link-button model-edit-inline-link"
                          onClick={() => onTokenPricesChange(EMPTY_TOKEN_DRAFT)}
                        >
                          {row.upstream_input_price != null || row.upstream_output_price != null
                            ? "恢复上游"
                            : "清除"}
                        </button>
                      )}
                    </div>
                  )}
                </div>
                <div className="model-edit-token-grid">
                  <div className="model-edit-token-cell">
                    <label
                      className="model-edit-token-label"
                      htmlFor={`tok-in-${row.upstream_model}`}
                    >
                      输入
                    </label>
                    <input
                      id={`tok-in-${row.upstream_model}`}
                      className="input mono"
                      inputMode="decimal"
                      value={editTokenPrices.input}
                      placeholder={row.upstream_input_price ?? "—"}
                      onKeyDown={handleInputKeyDown}
                      onChange={(e) =>
                        onTokenPricesChange({ ...editTokenPrices, input: e.target.value })
                      }
                    />
                  </div>
                  <div className="model-edit-token-cell">
                    <label
                      className="model-edit-token-label"
                      htmlFor={`tok-out-${row.upstream_model}`}
                    >
                      输出
                    </label>
                    <input
                      id={`tok-out-${row.upstream_model}`}
                      className="input mono"
                      inputMode="decimal"
                      value={editTokenPrices.output}
                      placeholder={row.upstream_output_price ?? "—"}
                      onKeyDown={handleInputKeyDown}
                      onChange={(e) =>
                        onTokenPricesChange({ ...editTokenPrices, output: e.target.value })
                      }
                    />
                  </div>
                  <div className="model-edit-token-cell">
                    <label
                      className="model-edit-token-label"
                      htmlFor={`tok-cr-${row.upstream_model}`}
                    >
                      缓读
                    </label>
                    <input
                      id={`tok-cr-${row.upstream_model}`}
                      className="input mono"
                      inputMode="decimal"
                      value={editTokenPrices.cacheRead}
                      placeholder={row.upstream_cache_read_price ?? "—"}
                      onKeyDown={handleInputKeyDown}
                      onChange={(e) =>
                        onTokenPricesChange({ ...editTokenPrices, cacheRead: e.target.value })
                      }
                    />
                  </div>
                  <div className="model-edit-token-cell">
                    <label
                      className="model-edit-token-label"
                      htmlFor={`tok-cw-${row.upstream_model}`}
                    >
                      缓写
                    </label>
                    <input
                      id={`tok-cw-${row.upstream_model}`}
                      className="input mono"
                      inputMode="decimal"
                      value={editTokenPrices.cacheWrite}
                      placeholder={row.upstream_cache_write_price ?? "—"}
                      onKeyDown={handleInputKeyDown}
                      onChange={(e) =>
                        onTokenPricesChange({ ...editTokenPrices, cacheWrite: e.target.value })
                      }
                    />
                  </div>
                </div>
                <span className="model-edit-preview mono">
                  {(() => {
                    const upCur = (row.upstream_price_currency ?? "").trim().toUpperCase();
                    const upstreamIsUsd = upCur === "" || upCur === "USD";
                    const multChanged =
                      row.effective_multiplier != null &&
                      row.effective_multiplier !== accountMultiplier;
                    const previewDim = (
                      draftRaw: string,
                      prevManual: string | null | undefined,
                      upstreamVal: string | null | undefined,
                      serverEffective: string | null | undefined,
                    ): string | null => {
                      const trimmed = draftRaw.trim();
                      if (trimmed !== "") {
                        return computeEffectiveCallPrice(trimmed, accountMultiplier);
                      }
                      if (upstreamVal != null && upstreamIsUsd) {
                        return computeEffectiveCallPrice(upstreamVal, accountMultiplier);
                      }
                      if (prevManual == null && !multChanged) {
                        return serverEffective ?? null;
                      }
                      return null;
                    };
                    const effIn = previewDim(
                      editTokenPrices.input,
                      row.manual_input_price,
                      row.upstream_input_price,
                      row.effective_input_price,
                    );
                    const effOut = previewDim(
                      editTokenPrices.output,
                      row.manual_output_price,
                      row.upstream_output_price,
                      row.effective_output_price,
                    );
                    const effCr = previewDim(
                      editTokenPrices.cacheRead,
                      row.manual_cache_read_price,
                      row.upstream_cache_read_price,
                      row.effective_cache_read_price,
                    );
                    const effCw = previewDim(
                      editTokenPrices.cacheWrite,
                      row.manual_cache_write_price,
                      row.upstream_cache_write_price,
                      row.effective_cache_write_price,
                    );
                    const parts: string[] = [];
                    if (effIn != null || effOut != null || effCr != null || effCw != null) {
                      const effBits = [
                        effIn != null || effOut != null
                          ? `入 $${effIn ?? "—"} / 出 $${effOut ?? "—"}`
                          : null,
                        effCr != null ? `缓读 $${effCr}` : null,
                        effCw != null ? `缓写 $${effCw}` : null,
                      ]
                        .filter(Boolean)
                        .join(" · ");
                      parts.push(`折后 ×${accountMultiplier}：${effBits}`);
                    } else if (
                      !upstreamIsUsd &&
                      (row.upstream_input_price != null ||
                        row.upstream_output_price != null ||
                        row.upstream_cache_read_price != null ||
                        row.upstream_cache_write_price != null)
                    ) {
                      parts.push(`保存后按上游 ${upCur} 汇率折算`);
                    }
                    const down = formatDownstreamPriceSummary(row, "token", true);
                    if (down) parts.push(`下游：${down}`);
                    return parts.length > 0 ? parts.join(" · ") : "留空沿用上游价格";
                  })()}
                </span>
              </div>

              {/* Row 3: 媒体能力覆盖（默认折叠） */}
              <div className="model-edit-row-media">
                <button
                  type="button"
                  className={`model-edit-disclosure-trigger${mediaOpen ? " is-open" : ""}`}
                  aria-expanded={mediaOpen}
                  onClick={() => setMediaOpen((open) => !open)}
                >
                  <span className="model-edit-disclosure-status">
                    <strong>媒体能力</strong>
                    <span
                      className={`model-edit-disclosure-summary${editMediaCaps !== null ? " is-custom" : ""}`}
                    >
                      {mediaStatusLabel}
                    </span>
                  </span>
                  <span className="model-edit-disclosure-action">
                    {mediaOpen ? "收起设置" : "展开设置"}
                    <IconChevronDown size={13} />
                  </span>
                </button>
                <div
                  className={`model-edit-disclosure-body${mediaOpen ? " is-open" : ""}`}
                  aria-hidden={!mediaOpen}
                >
                  <div className="model-edit-disclosure-inner">
                    <div className="model-edit-disclosure-pad">
                      <MediaCapabilitiesEditor
                        mode="model"
                        compact
                        value={editMediaCaps}
                        inherited={accountMediaCapabilities}
                        onChange={onMediaCapsChange}
                        disabled={locked || !mediaOpen}
                      />
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </td>
        </tr>
      )}
    </>
  );
});
