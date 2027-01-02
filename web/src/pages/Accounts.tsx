/** 上游账号：凭据、连接、倍率来源与限制。 */
import { Suspense, lazy, useDeferredValue, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, api, type AccountInput } from "../lib/api";
import type {
  Account,
  AccountHealth,
  BatchAccountAction,
  BatchModelSyncResult,
  BatchMultiplierRefreshResult,
  Limits,
  MediaCapability,
  MultiplierMode,
  Protocol,
} from "../lib/types";
import {
  MULTIPLIER_MODE_LABELS,
  PROTOCOL_LABELS,
} from "../lib/types";
import {
  accountNeedsAttention,
  formatLimits,
  formatRelative,
  formatStaleFor,
  modelSyncProblem,
  modelSyncRetry,
  multiplierProblem,
  parseLimit,
  validateMultiplier,
} from "../lib/format";
import { useNow, useRouteParams } from "../lib/store";
import type { Data, DataPatch } from "../lib/store";
import {
  Badge,
  Button,
  ConfirmDialog,
  Drawer,
  EmptyState,
  Field,
  FormSection,
  InfoTip,
  Menu,
  Modal,
  Switch,
  useToast,
} from "../components/ui";
import {
  KeyPoolEditor,
  draftsFromKeys,
  draftsToInputs,
  validateDrafts,
  type KeyDraft,
} from "../components/KeyPoolEditor";
import {
  MediaCapabilitiesEditor,
  formatMediaCapabilitiesTitle,
} from "../components/MediaCapabilitiesEditor";
import { IconPlus, IconRefresh, IconSearch, IconServer, IconTrash } from "../components/Icons";

const loadModelSelectionDialog = () =>
  import("../components/ModelSelectionDialog").then((m) => ({ default: m.ModelSelectionDialog }));
const loadCalibrationDialog = () =>
  import("../components/CalibrationDialog").then((m) => ({ default: m.CalibrationDialog }));

const ModelSelectionDialog = lazy(loadModelSelectionDialog);
const CalibrationDialog = lazy(loadCalibrationDialog);

type AccountStatusFilter = "all" | "issues" | "enabled" | "disabled" | "normal" | "backup" | "unhealthy" | "sync_failed" | "sync_overdue" | "multiplier" | "multiplier_unknown" | "multiplier_stale";

const REDUNDANT_ISSUE_REASONS = new Set([
  "倍率未知",
  "倍率过期",
  "无可用 Key",
  "Key 失效",
  "额度耗尽",
  "冷却中",
]);

function isPriceIssueReason(reason: string): boolean {
  return reason.includes("倒挂") || reason.includes("漏定价") || reason.includes("缺成本价");
}

function issueTagTone(reason: string): "danger" | "warn" {
  return reason.includes("倒挂") || reason.includes("漏定价") || reason.includes("低余额")
    ? "danger"
    : "warn";
}

function accountIssueLevel(account: Account, isOverdue: boolean): "danger" | "warn" | "none" {
  if (!account.enabled) return "none";
  if (account.issues?.severity === "danger") return "danger";
  if (account.issues?.severity === "warn" || isOverdue || account.model_sync_failure) return "warn";
  return "none";
}

/** 分组筛选的哨兵值：未分配账号不属于任何分组（§4.2.3），不能用一个真实 id 表示。 */
const UNASSIGNED = "__unassigned__";

/** 查找选中账号在其他已分配分组中的同名对端（排除已选目标自身；未分配账号不参与跨分组同名联动）。 */
function findSameNameDeletePeers(allAccounts: Account[], targets: Account[]): Account[] {
  const targetIds = new Set(targets.map((item) => item.id));
  const assignedSources = targets.filter((item) => item.group_id !== null);
  if (assignedSources.length === 0) return [];
  return allAccounts.filter(
    (other) =>
      !targetIds.has(other.id) &&
      other.group_id !== null &&
      assignedSources.some(
        (src) => src.group_id !== other.group_id && src.name === other.name,
      ),
  );
}

interface DeleteDialogState {
  kind: "single" | "batch";
  targets: Account[];
  /** 打开弹窗时冻结的其他已分配分组中的同名账号快照（默认不勾选删除）。 */
  peers: Account[];
  deleteSameName: boolean;
  scopeChangedNotice: string | null;
}

export function Accounts({
  data,
  refresh,
  patch,
  refreshSoon,
}: {
  data: Data;
  refresh: () => Promise<unknown>;
  patch: DataPatch;
  refreshSoon: () => void;
}) {
  const toast = useToast();
  const [editing, setEditing] = useState<Account | "new" | null>(null);
  const [deleteDialog, setDeleteDialog] = useState<DeleteDialogState | null>(null);
  const [deleteBusy, setDeleteBusy] = useState(false);
  /** 表格多选账号 ID 集合。 */
  const [selectedIds, setSelectedIds] = useState<Set<string>>(() => new Set());
  const [batchBusy, setBatchBusy] = useState(false);
  const [batchMoveOpen, setBatchMoveOpen] = useState(false);
  const [batchMoveGroupId, setBatchMoveGroupId] = useState<string>("");
  const selectAllRef = useRef<HTMLInputElement>(null);
  // 从请求记录跳过来时带着 account=<id>：定位并高亮该账号（§6.6）。
  const params = useRouteParams();
  const highlightId = params.get("account");
  const [highlight, setHighlight] = useState<string | null>(highlightId);

  useEffect(() => {
    if (!highlightId) {
      setHighlight(null);
      return;
    }
    if (!data.accounts.some((account) => account.id === highlightId)) {
      toast.error("这条请求记录里的账号已经不存在了");
      setHighlight(null);
      return;
    }
    setHighlight(highlightId);
    const scrollTimer = window.setTimeout(() => {
      document
        .querySelector(`tr[data-account-id="${highlightId}"]`)
        ?.scrollIntoView({ block: "center", behavior: "smooth" });
    }, 80);
    const clearTimer = window.setTimeout(() => setHighlight(null), 2600);
    return () => {
      window.clearTimeout(scrollTimer);
      window.clearTimeout(clearTimer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [highlightId, data.accounts.length]);
  const [selecting, setSelecting] = useState<Account | null>(null);
  /** 已处理过的 `manage=1&account=...` 深链，避免关闭弹窗后被 effect 再次打开。 */
  const [manageHandled, setManageHandled] = useState<string | null>(null);

  useEffect(() => {
    if (!params.get("manage")) return;
    const accountId = params.get("account");
    if (!accountId || accountId === manageHandled) return;
    const target = data.accounts.find((account) => account.id === accountId);
    if (!target) return;
    setManageHandled(accountId);
    setSelecting(target);
  }, [params, data.accounts, manageHandled]);

  // 全局数据刷新后同步弹窗里的账号对象，避免刚保存的"隐藏原始模型"等
  // 开关在重新打开弹窗时又退回旧值。
  useEffect(() => {
    setSelecting((current) =>
      current
        ? (data.accounts.find((account) => account.id === current.id) ?? current)
        : null,
    );
  }, [data.accounts]);
  const [calibrating, setCalibrating] = useState<Account | null>(null);
  const [calibrationMounted, setCalibrationMounted] = useState(false);
  useEffect(() => {
    if (calibrating) setCalibrationMounted(true);
  }, [calibrating]);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [refreshingMultipliers, setRefreshingMultipliers] = useState<Set<string>>(new Set());
  /** 批量刷新倍率进行中（§11.3）。 */
  const [refreshingAll, setRefreshingAll] = useState(false);
  /** 批量同步模型进行中（§16.2）。 */
  const [syncingAllModels, setSyncingAllModels] = useState(false);
  const [syncingModelId, setSyncingModelId] = useState<string | null>(null);
  const [groupFilter, setGroupFilter] = useState("all");
  const [protocolFilter, setProtocolFilter] = useState<"all" | Protocol>("all");
  const [statusFilter, setStatusFilter] = useState<AccountStatusFilter>(() => {
    const filter = params.get("status");
    return filter === "sync_failed" || filter === "sync_overdue" ||
      filter === "multiplier_unknown" || filter === "multiplier_stale" || filter === "multiplier"
      ? filter : "all";
  });
  const [search, setSearch] = useState("");
  const deferredSearch = useDeferredValue(search);
  /** 批量刷新倍率的结果面板；null 表示未展示。 */
  const [refreshReport, setRefreshReport] = useState<BatchMultiplierRefreshResult | null>(
    null,
  );
  /** 批量同步模型的结果面板；null 表示未展示。 */
  const [syncModelsReport, setSyncModelsReport] = useState<BatchModelSyncResult | null>(null);

  const groupNames = useMemo(
    () => new Map(data.groups.map((group) => [group.id, group.name])),
    [data.groups],
  );
  const unassignedCount = useMemo(
    () => data.accounts.filter((account) => account.group_id === null).length,
    [data.accounts],
  );
  const now = useNow(60_000);
  const managed = useMemo(() => data.accounts.filter((a) => a.enabled && a.auto_sync), [data.accounts]);
  const overdue = useMemo(() => new Set(managed.filter((a) =>
    a.model_synced_at === null || now / 1000 - a.model_synced_at >= 86400,
  ).map((a) => a.id)), [managed, now]);

  const syncFailed = managed.filter((a) => a.model_sync_failure).length;
  function showProblem(filter: AccountStatusFilter) {
    setSearch("");
    setGroupFilter("all");
    setProtocolFilter("all");
    setStatusFilter(filter);
  }

  const issueAccountCount = useMemo(
    () =>
      data.accounts.filter((account) => accountIssueLevel(account, overdue.has(account.id)) !== "none")
        .length,
    [data.accounts, overdue],
  );

  const multiplierIssues = useMemo(() =>
    data.accounts.filter((a) => a.enabled && a.multiplier_status !== "known"), [data.accounts]);
  const filteredAccounts = useMemo(
    () =>
      data.accounts.filter((account) => {
        const needle = deferredSearch.trim().toLowerCase();
        if (needle) {
          const problem = account.multiplier_error ? multiplierProblem(account.multiplier_error).label : "";
          const sync = account.model_sync_failure ? modelSyncProblem(account.model_sync_failure) : "";
          const haystack = `${account.id} ${account.name} ${account.base_url} ${account.management_url ?? ""} ${problem} ${sync}`.toLowerCase();
          if (!haystack.includes(needle)) return false;
        }
        if (groupFilter === UNASSIGNED) {
          if (account.group_id !== null) return false;
        } else if (groupFilter !== "all" && account.group_id !== groupFilter) {
          return false;
        }
        if (protocolFilter !== "all" && account.preferred_protocol !== protocolFilter) {
          return false;
        }
        if (
          statusFilter === "issues" &&
          accountIssueLevel(account, overdue.has(account.id)) === "none"
        ) {
          return false;
        }
        if (statusFilter === "sync_failed" && !account.model_sync_failure) return false;
        if (statusFilter === "sync_overdue" && !overdue.has(account.id)) return false;
        if (statusFilter === "multiplier" && (!account.enabled || account.multiplier_status === "known")) return false;
        if ((statusFilter === "multiplier_unknown" || statusFilter === "multiplier_stale") &&
            (!account.enabled || account.multiplier_status !== statusFilter)) return false;
        if (statusFilter === "enabled" && !account.enabled) return false;
        if (statusFilter === "disabled" && account.enabled) return false;
        if (statusFilter === "normal" && account.is_backup) return false;
        if (statusFilter === "backup" && !account.is_backup) return false;
        if (statusFilter === "unhealthy" && !accountNeedsAttention(account)) return false;
        return true;
      }),
    [data.accounts, groupFilter, protocolFilter, statusFilter, deferredSearch, overdue],
  );

  /** `null` 是未分配，不是"查不到的 id"——两种"没有分组"必须分开说（§4.2.3）。 */
  const groupName = (id: string | null) =>
    id === null ? "未分配" : (groupNames.get(id) ?? id);

  // 列表刷新后自动清理已不存在的选中 ID，避免幽灵选中。
  useEffect(() => {
    const valid = new Set(data.accounts.map((account) => account.id));
    setSelectedIds((current) => {
      if (current.size === 0) return current;
      let changed = false;
      const next = new Set<string>();
      for (const id of current) {
        if (valid.has(id)) next.add(id);
        else changed = true;
      }
      return changed ? next : current;
    });
  }, [data.accounts]);

  const selectedAccounts = useMemo(
    () => data.accounts.filter((account) => selectedIds.has(account.id)),
    [data.accounts, selectedIds],
  );
  const visibleSelectedCount = useMemo(
    () => filteredAccounts.filter((account) => selectedIds.has(account.id)).length,
    [filteredAccounts, selectedIds],
  );
  const hiddenSelectedCount = selectedAccounts.length - visibleSelectedCount;
  const allVisibleSelected =
    filteredAccounts.length > 0 && visibleSelectedCount === filteredAccounts.length;
  const someVisibleSelected = visibleSelectedCount > 0 && !allVisibleSelected;

  useEffect(() => {
    if (selectAllRef.current) {
      selectAllRef.current.indeterminate = someVisibleSelected;
    }
  }, [someVisibleSelected]);

  const toggleSelectAccount = (id: string, checked: boolean) => {
    setSelectedIds((current) => {
      const next = new Set(current);
      if (checked) next.add(id);
      else next.delete(id);
      return next;
    });
  };

  const selectAllVisible = (checked: boolean) => {
    setSelectedIds((current) => {
      const next = new Set(current);
      for (const account of filteredAccounts) {
        if (checked) next.add(account.id);
        else next.delete(account.id);
      }
      return next;
    });
  };

  const clearSelection = () => setSelectedIds(new Set());

  const openDeleteDialog = (targets: Account[], kind: "single" | "batch") => {
    if (targets.length === 0) return;
    setDeleteDialog({
      kind,
      targets,
      peers: findSameNameDeletePeers(data.accounts, targets),
      deleteSameName: false,
      scopeChangedNotice: null,
    });
  };

  const confirmDelete = async () => {
    if (!deleteDialog || deleteBusy) return;
    setDeleteBusy(true);
    try {
      const { kind, targets, peers, deleteSameName } = deleteDialog;
      const includePeers = deleteSameName && peers.length > 0;
      let deletedIdSet: Set<string>;
      let notice: string;
      if (kind === "single") {
        const target = targets[0]!;
        const result = await api.deleteAccount(
          target.id,
          includePeers
            ? {
                delete_same_name: true,
                expected_name: target.name,
                expected_group_id: target.group_id ?? undefined,
                expected_peer_ids: peers.map((peer) => peer.id),
              }
            : undefined,
        );
        const ids = result?.deleted_ids ?? [target.id];
        deletedIdSet = new Set(ids);
        const peerGroups = result?.deleted_peers?.map((peer) => peer.group_name).join("、");
        notice = peerGroups
          ? `账号「${target.name}」已删除，并同步删除「${peerGroups}」的同名账号`
          : `账号「${target.name}」已删除`;
      } else {
        const result = await api.batchAccounts({
          ids: targets.map((item) => item.id),
          action: "delete",
          delete_same_name: includePeers,
          expected_peer_ids: includePeers ? peers.map((peer) => peer.id) : undefined,
        });
        deletedIdSet = new Set(result.deleted_ids ?? result.affected_ids);
        notice = result.notice;
      }
      patch((current) => ({
        ...current,
        accounts: current.accounts.filter((item) => !deletedIdSet.has(item.id)),
      }));
      setSelectedIds((current) => {
        if (current.size === 0) return current;
        const next = new Set(current);
        for (const id of deletedIdSet) next.delete(id);
        return next;
      });
      setDeleteDialog(null);
      refreshSoon();
      toast.success(notice);
    } catch (cause) {
      if (
        cause instanceof ApiError &&
        cause.status === 409 &&
        cause.message.includes("delete_scope_changed")
      ) {
        try {
          const fresh = await api.accounts();
          void refresh();
          const targetIdSet = new Set(deleteDialog.targets.map((item) => item.id));
          const latestTargets = fresh.data.filter((item) => targetIdSet.has(item.id));
          if (latestTargets.length === 0) {
            setDeleteDialog(null);
            toast.error("选中的账号已被其他会话删除");
            return;
          }
          const latestPeers = findSameNameDeletePeers(fresh.data, latestTargets);
          setDeleteDialog((current) =>
            current
              ? {
                  ...current,
                  targets: latestTargets,
                  peers: latestPeers,
                  deleteSameName: latestPeers.length > 0 ? current.deleteSameName : false,
                  scopeChangedNotice:
                    latestPeers.length > 0
                      ? "其他会话已修改同名账号范围，已刷新上方受影响分组，请核对后重新确认删除。"
                      : "范围已刷新：其他分组当前已无同名账号，再次点击删除将仅删除当前选中账号。",
                }
              : null,
          );
          toast.error("同名账号范围已变化，已刷新预览，请核对后重新确认");
        } catch {
          toast.error("同名账号范围已变化，刷新预览失败，请稍后重试");
        }
      } else {
        toast.error(cause instanceof Error ? cause.message : "删除失败");
      }
    } finally {
      setDeleteBusy(false);
    }
  };

  const runBatchAction = async (
    action: Exclude<BatchAccountAction, "delete" | "move_group">,
  ) => {
    if (batchBusy || selectedAccounts.length === 0) return;
    setBatchBusy(true);
    try {
      const ids = selectedAccounts.map((item) => item.id);
      const result = await api.batchAccounts({ ids, action });
      const affected = new Set(result.affected_ids);
      if (action === "enable" || action === "disable") {
        const enabled = action === "enable";
        patch((current) => ({
          ...current,
          accounts: current.accounts.map((item) =>
            affected.has(item.id) ? { ...item, enabled } : item,
          ),
        }));
      } else if (action === "set_backup" || action === "unset_backup") {
        const is_backup = action === "set_backup";
        patch((current) => ({
          ...current,
          accounts: current.accounts.map((item) =>
            affected.has(item.id) ? { ...item, is_backup } : item,
          ),
        }));
      }
      refreshSoon();
      toast.success(result.notice);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "批量操作失败");
    } finally {
      setBatchBusy(false);
    }
  };

  const batchMoveConflict = useMemo(() => {
    if (!batchMoveOpen || !batchMoveGroupId || selectedAccounts.length === 0) return null;
    const seen = new Set<string>();
    for (const account of selectedAccounts) {
      if (seen.has(account.name)) {
        return `所选账号中包含多个名为「${account.name}」的账号，同一分组内不能重名。`;
      }
      seen.add(account.name);
    }
    const selectedIdSet = new Set(selectedAccounts.map((item) => item.id));
    for (const existing of data.accounts) {
      if (
        !selectedIdSet.has(existing.id) &&
        existing.group_id === batchMoveGroupId &&
        seen.has(existing.name)
      ) {
        return `目标分组已存在同名账号「${existing.name}」，请取消勾选冲突账号或更换目标分组。`;
      }
    }
    return null;
  }, [batchMoveOpen, batchMoveGroupId, selectedAccounts, data.accounts]);

  const confirmBatchMove = async () => {
    if (batchBusy || selectedAccounts.length === 0 || batchMoveConflict) return;
    setBatchBusy(true);
    try {
      const targetGroupId = batchMoveGroupId || null;
      const result = await api.batchAccounts({
        ids: selectedAccounts.map((item) => item.id),
        action: "move_group",
        group_id: targetGroupId,
      });
      const affected = new Set(result.affected_ids);
      patch((current) => ({
        ...current,
        accounts: current.accounts.map((item) =>
          affected.has(item.id) ? { ...item, group_id: targetGroupId } : item,
        ),
      }));
      setBatchMoveOpen(false);
      clearSelection();
      refreshSoon();
      toast.success(result.notice);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "批量迁移失败");
    } finally {
      setBatchBusy(false);
    }
  };

  const toggle = async (account: Account) => {
    try {
      const updated = await api.updateAccount(account.id, { enabled: !account.enabled });
      // 启停是用户最常点的操作：直接用写接口返回的真值更新这一行，
      // 全量刷新退到后台，徽标与提示都不再等它。
      patch((current) => ({
        ...current,
        accounts: current.accounts.map((item) => (item.id === account.id ? updated : item)),
      }));
      refreshSoon();
      toast.success(account.enabled ? "账号已停用" : "账号已启用");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "操作失败");
    }
  };

  const toggleBackup = async (account: Account) => {
    setBusyId(account.id);
    try {
      const updated = await api.updateAccount(account.id, { is_backup: !account.is_backup });
      patch((current) => ({
        ...current,
        accounts: current.accounts.map((item) => (item.id === account.id ? updated : item)),
      }));
      refreshSoon();
      toast.success(
        updated.is_backup
          ? `「${account.name}」已设为分组备用账号`
          : `「${account.name}」已恢复为正常调度账号`,
      );
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "操作失败");
    } finally {
      setBusyId(null);
    }
  };

  const refreshMultiplier = async (account: Account) => {
    if (refreshingAll || refreshingMultipliers.has(account.id)) return;
    setRefreshingMultipliers((ids) => new Set(ids).add(account.id));
    try {
      const result = await api.refreshMultiplier(account.id);
      toast.success(result.notice);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "操作失败");
    } finally {
      // 失败同样会改变账号状态和最近错误。
      refreshSoon();
      setRefreshingMultipliers((ids) => {
        const next = new Set(ids);
        next.delete(account.id);
        return next;
      });
    }
  };

  const refreshAllMultipliers = async () => {
    if (refreshingAll || refreshingMultipliers.size > 0) return;
    setRefreshingAll(true);
    try {
      const result = await api.refreshAllMultipliers();
      refreshSoon();
      setRefreshReport(result);
      if (result.failed > 0) {
        // 部分失败要如实说清楚是哪几个，不能只报"完成"（§11.3）。
        toast.error(`成功 ${result.refreshed} 个，失败 ${result.failed} 个。请查看失败原因。`);
      } else {
        toast.success(result.notice);
      }
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "批量刷新失败");
    } finally {
      setRefreshingAll(false);
    }
  };

  const syncAllModels = async () => {
    if (syncingAllModels) return;
    setSyncingAllModels(true);
    try {
      const result = await api.syncAllModels();
      refreshSoon();
      setSyncModelsReport(result);
      if (result.failed > 0 || result.downstream_synced === false) {
        const parts: string[] = [];
        if (result.failed > 0) {
          const names = result.errors.map((item) => item.name).join("、");
          parts.push(`${result.synced}/${result.total} 成功；失败：${names}`);
        } else {
          parts.push(result.notice);
        }
        if (result.downstream_synced === false && result.downstream_error) {
          parts.push(`下游定价刷新失败：${result.downstream_error}`);
        }
        toast.error(parts.join("；"));
      } else {
        toast.success(result.notice);
      }
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "批量同步模型失败");
    } finally {
      setSyncingAllModels(false);
    }
  };

  const syncModels = async (account: Account) => {
    if (syncingModelId === account.id) return;
    setSyncingModelId(account.id);
    try {
      const count = account.auto_sync
        ? (await api.syncAccountModels(account.id)).managed_models
        : (await api.refreshAccountModels(account.id)).length;
      refreshSoon();
      toast.success(`已同步 ${count} 个模型`);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "同步模型失败");
    } finally {
      setSyncingModelId(null);
    }
  };

  const copy = async (account: Account) => {
    setBusyId(account.id);
    try {
      const created = await api.copyAccount(account.id);
      refreshSoon();
      setEditing(created);
      toast.success(`已创建停用状态的「${created.name}」，请修改后启用`);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "复制失败");
    } finally {
      setBusyId(null);
    }
  };

  const clearAccountFaults = async (account: Account) => {
    setBusyId(account.id);
    try {
      const res = await api.clearAccountFaults(account.id);
      toast.success(res.notice);
      refreshSoon();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "清除故障失败");
    } finally {
      setBusyId(null);
    }
  };

  const quickTestAccount = async (account: Account) => {
    setBusyId(account.id);
    try {
      const res = await api.testAccount(account.id);
      if (res.ok) {
        toast.success(`「${account.name}」连通正常：${res.message}`);
      } else {
        toast.error(`「${account.name}」测试失败：${res.message}`);
      }
      refreshSoon();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "连接测试失败");
    } finally {
      setBusyId(null);
    }
  };

  const calibratingModels = useMemo(() => {
    if (!calibrating) return [];
    const modelById = new Map(data.models.map((m) => [m.id, m.name]));
    const names = Array.from(
      new Set(
        data.targets
          .filter((t) => t.account_id === calibrating.id)
          .map((t) => modelById.get(t.logical_model_id))
          .filter((name): name is string => Boolean(name)),
      ),
    ).sort((a, b) => a.localeCompare(b));
    if (names.length > 0) return names;
    return Array.from(
      new Set(
        data.models
          .filter((m) => calibrating.group_id === null || m.group_id === calibrating.group_id)
          .map((m) => m.name),
      ),
    ).sort((a, b) => a.localeCompare(b));
  }, [calibrating, data.models, data.targets]);

  return (
    <>
      <section className="section">
        <header className="section-head">
          <span className="section-desc">
            托管 {managed.length} 个
            {syncFailed > 0 && <>{" · "}
              <button type="button" className="link-button text-warn" onClick={() => showProblem("sync_failed")}>
                自动同步失败 {syncFailed}
              </button>
            </>}
            {overdue.size > 0 && <>{" · "}
              <button type="button" className="link-button text-warn" onClick={() => showProblem("sync_overdue")}>
                近 24h 未成功 {overdue.size}
              </button>
            </>}
            {multiplierIssues.length > 0 && <>{" · "}
              <button type="button" className="link-button text-warn" onClick={() => showProblem("multiplier")}>
                倍率异常 {multiplierIssues.length}
              </button>
            </>}
          </span>
          <div className="section-actions">
            <Button
              size="sm"
              icon={<IconRefresh size={13} />}
              onClick={() => void syncAllModels()}
              disabled={syncingAllModels || data.accounts.length === 0}
              title="同步模型与上下游价格"
            >
              {syncingAllModels ? "同步中…" : "同步全部模型"}
            </Button>
            <Button
              size="sm"
              icon={<IconRefresh size={13} />}
              onClick={() => void refreshAllMultipliers()}
              disabled={refreshingAll || refreshingMultipliers.size > 0 || data.accounts.length === 0}
              title="刷新所有自动倍率账号"
            >
              {refreshingAll ? "刷新中…" : "刷新全部倍率"}
            </Button>
            <Button
              size="sm"
              variant="primary"
              icon={<IconPlus />}
              onClick={() => setEditing("new")}
            >
              新建账号
            </Button>
          </div>
        </header>
        <div className="section-body">
        {data.accounts.length === 0 ? (
          <EmptyState
            icon={<IconServer size={19} />}
            title="还没有上游账号"
            description="填写 Base URL 和上游 Key 即可接入。"
            action={
              <Button variant="primary" icon={<IconPlus />} onClick={() => setEditing("new")}>
                新建账号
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
                  value={search}
                  placeholder="名称、账号 ID、地址或异常原因"
                  aria-label="搜索账号"
                  onChange={(event) => setSearch(event.target.value)}
                />
              </div>
              <select
                className="select select-sm toolbar-select"
                value={groupFilter}
                aria-label="按分组筛选"
                onChange={(event) => setGroupFilter(event.target.value)}
              >
                <option value="all">全部分组</option>
                <option value={UNASSIGNED}>
                  未分配（{unassignedCount}）
                </option>
                {data.groups.map((group) => (
                  <option key={group.id} value={group.id}>
                    {group.name}
                  </option>
                ))}
              </select>
              <select
                className="select select-sm toolbar-select"
                value={protocolFilter}
                aria-label="按协议筛选"
                onChange={(event) =>
                  setProtocolFilter(event.target.value as "all" | Protocol)
                }
              >
                <option value="all">全部协议</option>
                {Object.entries(PROTOCOL_LABELS).map(([value, label]) => (
                  <option key={value} value={value}>
                    {label}
                  </option>
                ))}
              </select>
              <select
                className="select select-sm toolbar-select"
                value={statusFilter}
                aria-label="按状态筛选"
                onChange={(event) =>
                  setStatusFilter(event.target.value as AccountStatusFilter)
                }
              >
                <option value="all">全部状态</option>
                <option value="issues">
                  {issueAccountCount > 0 ? `仅看异常 (${issueAccountCount})` : "仅看异常"}
                </option>
                <option value="enabled">已启用</option>
                <option value="disabled">已停用</option>
                <option value="normal">仅正常账号</option>
                <option value="backup">仅备用账号</option>
                <option value="sync_failed">自动同步失败 ({syncFailed})</option>
                <option value="sync_overdue">近 24 小时未同步成功</option>
                <option value="multiplier">倍率异常 ({multiplierIssues.length})</option>
                <option value="multiplier_unknown">倍率异常 · 已暂停</option>
                <option value="multiplier_stale">倍率过期 · 宽限期内</option>
                <option value="unhealthy">仅异常 / 冷却 / 倍率异常</option>
              </select>
              <span className="toolbar-spacer" />
              <span className="toolbar-count tabular">
                {filteredAccounts.length}/{data.accounts.length} 个账号
              </span>
              <Button
                size="sm"
                variant="ghost"
                disabled={
                  !search &&
                  groupFilter === "all" &&
                  protocolFilter === "all" &&
                  statusFilter === "all"
                }
                onClick={() => {
                  setSearch("");
                  setGroupFilter("all");
                  setProtocolFilter("all");
                  setStatusFilter("all");
                }}
              >
                清除筛选
              </Button>
            </div>
            {selectedAccounts.length > 0 && (
              <div
                className="model-batch-bar"
                role="toolbar"
                aria-label="账号批量操作"
                style={{ marginBottom: "var(--space-2)" }}
              >
                <span className="tabular model-batch-count">
                  已选 {selectedAccounts.length} 个账号
                  {hiddenSelectedCount > 0 && `（含当前筛选外 ${hiddenSelectedCount} 个）`}
                </span>
                <Button
                  size="sm"
                  disabled={batchBusy || selectedAccounts.every((a) => a.enabled)}
                  onClick={() => void runBatchAction("enable")}
                >
                  批量启用
                </Button>
                <Button
                  size="sm"
                  disabled={batchBusy || selectedAccounts.every((a) => !a.enabled)}
                  onClick={() => void runBatchAction("disable")}
                >
                  批量停用
                </Button>
                <Button
                  size="sm"
                  disabled={batchBusy || selectedAccounts.every((a) => a.is_backup)}
                  onClick={() => void runBatchAction("set_backup")}
                >
                  设为备用
                </Button>
                <Button
                  size="sm"
                  disabled={batchBusy || selectedAccounts.every((a) => !a.is_backup)}
                  onClick={() => void runBatchAction("unset_backup")}
                >
                  取消备用
                </Button>
                <Button
                  size="sm"
                  disabled={batchBusy}
                  onClick={() => {
                    setBatchMoveGroupId("");
                    setBatchMoveOpen(true);
                  }}
                >
                  迁移分组
                </Button>
                <Button
                  size="sm"
                  disabled={batchBusy}
                  onClick={() => void runBatchAction("clear_faults")}
                >
                  清除冷却 / 故障
                </Button>
                <Button
                  size="sm"
                  variant="danger"
                  icon={<IconTrash size={13} />}
                  disabled={batchBusy}
                  onClick={() => openDeleteDialog(selectedAccounts, "batch")}
                >
                  批量删除
                </Button>
                <span className="spacer" />
                <button
                  type="button"
                  className="link-button"
                  disabled={batchBusy}
                  onClick={clearSelection}
                >
                  清除选择
                </button>
              </div>
            )}
            <div className="table-wrap">
              <table className="data accounts-table">
                <thead>
                  <tr>
                    <th className="model-checkbox-cell" style={{ width: 30 }}>
                      <input
                        ref={selectAllRef}
                        type="checkbox"
                        checked={allVisibleSelected}
                        disabled={filteredAccounts.length === 0 || batchBusy}
                        aria-label="全选当前列表账号"
                        title={`全选 / 取消全选当前列表里的 ${filteredAccounts.length} 个账号`}
                        onChange={(event) => selectAllVisible(event.target.checked)}
                      />
                    </th>
                    <th>账号</th>
                    <th>Key</th>
                    <th>分组</th>
                    <th>地址</th>
                    <th>优先级</th>
                    <th>倍率</th>
                    <th>限制</th>
                    <th title="按可用密钥和调度线路判断，模型目录同步单独显示">调度健康</th>
                    <th>状态</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {filteredAccounts.length === 0 ? (
                    <tr>
                      <td colSpan={11} className="table-empty-cell">
                        没有符合条件的账号
                      </td>
                    </tr>
                  ) : (
                    filteredAccounts.map((account) => {
                      const level = accountIssueLevel(account, overdue.has(account.id));
                      const isDanger = level === "danger";
                      const isWarn = level === "warn";
                      const sync = account.model_sync_failure;
                      const allReasons = account.enabled ? (account.issues?.reasons ?? []) : [];
                      const inlineReasons = allReasons.filter((r) => !REDUNDANT_ISSUE_REASONS.has(r));
                      const shownReasons = inlineReasons.slice(0, 2);
                      const extraCount = inlineReasons.length - shownReasons.length;
                      return (
                      <tr
                        key={account.id}
                        data-account-id={account.id}
                        className={
                          [
                            highlight === account.id ? "is-highlighted" : "",
                            selectedIds.has(account.id) ? "is-selected" : "",
                            isDanger ? "is-account-danger" : isWarn ? "is-account-warn" : "",
                          ]
                            .filter(Boolean)
                            .join(" ") || undefined
                        }
                      >
                        <td className="model-checkbox-cell">
                          <input
                            type="checkbox"
                            checked={selectedIds.has(account.id)}
                            disabled={batchBusy}
                            aria-label={`选择账号「${account.name}」`}
                            onChange={(event) =>
                              toggleSelectAccount(account.id, event.target.checked)
                            }
                          />
                        </td>
                        <td>
                          <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>
                            <span
                              className={isDanger ? "cell-strong account-name-danger" : "cell-strong"}
                              title={allReasons.length > 0 ? allReasons.join(" · ") : undefined}
                            >
                              {account.name}
                            </span>
                            {!sync && overdue.has(account.id) && (
                              <Badge tone="warn" title="启用中的托管账号近 24 小时没有成功同步记录">
                                {account.model_synced_at === null ? "暂无同步记录" : `上次同步 ${formatRelative(account.model_synced_at, now)}`}
                              </Badge>
                            )}
                            {account.is_backup && (
                              <Badge
                                tone="info"
                                title="分组备用账号：日常不参与调度，仅当同分组其他正常账号全部不可用时接管"
                              >
                                备用
                              </Badge>
                            )}
                          </div>
                          {sync && (
                            <div className="account-issue-tags">
                              <button
                                type="button"
                                className="account-issue-tag is-clickable is-warn"
                                title="查看同步详情与保留的模型目录"
                                onClick={() => setSelecting(account)}
                              >
                                {modelSyncProblem(sync)}
                              </button>
                              <span className="text-faint">{modelSyncRetry(sync, now)}</span>
                            </div>
                          )}
                          {shownReasons.length > 0 && (
                            <div
                              className="account-issue-tags"
                              title={allReasons.join(" · ")}
                            >
                              {shownReasons.map((reason) => {
                                const tone = issueTagTone(reason);
                                if (isPriceIssueReason(reason)) {
                                  return (
                                    <button
                                      key={reason}
                                      type="button"
                                      className={`account-issue-tag is-clickable is-${tone}`}
                                      title="点击打开模型管理修复"
                                      onMouseEnter={() => void loadModelSelectionDialog()}
                                      onClick={() => setSelecting(account)}
                                    >
                                      {reason}
                                    </button>
                                  );
                                }
                                return (
                                  <span key={reason} className={`account-issue-tag is-${tone}`}>
                                    {reason}
                                  </span>
                                );
                              })}
                              {extraCount > 0 && (
                                <span
                                  className="account-issue-more"
                                  title={allReasons.join(" · ")}
                                >
                                  +{extraCount}
                                </span>
                              )}
                            </div>
                          )}
                          <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>
                            <span className="text-faint" style={{ fontSize: 12 }}>
                              {PROTOCOL_LABELS[account.preferred_protocol] ??
                                account.preferred_protocol}
                            </span>
                            {account.media_capabilities != null && (
                              <Badge
                                tone="neutral"
                                title={formatMediaCapabilitiesTitle(
                                  account.media_capabilities,
                                  "显式声明的媒体能力",
                                )}
                              >
                                {account.media_capabilities.length > 0
                                  ? `媒体 ${account.media_capabilities.length} 项`
                                  : "媒体（空）"}
                              </Badge>
                            )}
                          </div>
                        </td>
                        <td>
                          <KeyCountCell account={account} />
                        </td>
                        <td className="cell-dim">
                          {account.group_id === null ? (
                            <span
                              className="text-faint"
                              title="未分配：不参与调度，也不出现在任何分组里。在「编辑」里选一个分组即可开始使用。"
                            >
                              未分配
                            </span>
                          ) : (
                            groupName(account.group_id)
                          )}
                        </td>
                        <td>
                          <div
                            className="mono cell-dim cell-truncate"
                            style={{ maxWidth: 132, fontSize: 12 }}
                            title={account.base_url}
                          >
                            {account.base_url}
                          </div>
                          {account.management_url && account.management_url !== account.base_url && (
                            <div
                              className="text-faint cell-truncate"
                              style={{ maxWidth: 132, fontSize: 12 }}
                              title={`管理 · ${account.management_url}`}
                            >
                              管理 · {account.management_url}
                            </div>
                          )}
                          {account.allow_private_network && <Badge tone="warn">内网</Badge>}
                        </td>
                        <td className="mono">{account.default_priority}</td>
                        <td>
                          <MultiplierCell
                            account={account}
                            onRefresh={refreshMultiplier}
                            refreshing={refreshingAll || refreshingMultipliers.has(account.id)}
                          />
                        </td>
                        <td className="cell-dim" style={{ fontSize: 12 }}>
                          <div
                            className="cell-truncate"
                            style={{ maxWidth: 100 }}
                            title={formatLimits(account.limits)}
                          >
                            {formatLimits(account.limits)}
                          </div>
                        </td>
                        <td>
                          <AccountHealthBadge
                            health={account.health}
                            unassigned={account.group_id === null}
                          />
                        </td>
                        <td>
                          <button
                            className="btn btn-ghost btn-sm accounts-status-btn"
                            onClick={() => void toggle(account)}
                            title={account.enabled ? "点击停用" : "点击启用"}
                          >
                            <Badge tone={account.enabled ? "success" : "neutral"} dot>
                              {account.enabled ? "启用" : "停用"}
                            </Badge>
                          </button>
                        </td>
                        <td>
                          <div className="cell-actions">
                            <Button
                              size="sm"
                              variant="primary"
                              onMouseEnter={() => void loadModelSelectionDialog()}
                              onClick={() => setSelecting(account)}
                            >
                              模型管理
                            </Button>
                            <Button size="sm" onClick={() => setEditing(account)}>
                              编辑
                            </Button>
                            <Menu
                              label={`更多操作：${account.name}`}
                              items={[
                                ...(account.auto_sync
                                  ? [
                                      {
                                        label:
                                          syncingModelId === account.id
                                            ? "同步中…"
                                            : "立即同步模型",
                                        disabled: syncingModelId === account.id,
                                        onSelect: () => void syncModels(account),
                                      },
                                    ]
                                  : []),
                                {
                                  label: account.is_backup ? "取消备用（恢复正常调度）" : "设为分组备用账号",
                                  hint: account.is_backup
                                    ? "恢复参与日常正常调度"
                                    : "日常不参与调度，仅正常号全不可用时接管",
                                  disabled: busyId === account.id,
                                  onSelect: () => void toggleBackup(account),
                                },
                                {
                                  label: "测试连接",
                                  hint: "直接探测当前账号连通性与 Key 状态",
                                  disabled: busyId === account.id,
                                  onSelect: () => void quickTestAccount(account),
                                },
                                {
                                  label: "清除冷却 / 故障",
                                  hint: "重置该账号及旗下所有 Key 与目标的熔断状态",
                                  disabled: busyId === account.id,
                                  onSelect: () => void clearAccountFaults(account),
                                },
                                {
                                  label: "校准倍率",
                                  hint: "按单模型对账反算校准系数",
                                  onSelect: () => setCalibrating(account),
                                },
                                {
                                  label: "复制账号",
                                  hint: "生成一个停用状态的副本",
                                  disabled: busyId === account.id,
                                  onSelect: () => void copy(account),
                                },
                                {
                                  label: "删除账号",
                                  danger: true,
                                  onSelect: () => openDeleteDialog([account], "single"),
                                },
                              ]}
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

      <AccountDrawer
        key={editing === "new" ? "new" : (editing?.id ?? "closed")}
        data={data}
        account={editing === "new" ? null : editing}
        open={editing !== null}
        onClose={() => setEditing(null)}
        onSaved={async () => {
          setEditing(null);
          refreshSoon();
        }}
        // 只刷新数据、**不关闭抽屉**：清除失效标记发生在编辑途中，
        // 走 onSaved 会把抽屉关掉，连同还没保存的 Key 改动一起丢掉
        // （Drawer 的脏数据确认只在用户点关闭按钮时才走）。
        onRefreshed={refresh}
      />

      {selecting && (
        <Suspense fallback={null}>
          <ModelSelectionDialog
            key={selecting.id}
            account={selecting}
            data={data}
            onClose={() => setSelecting(null)}
            onChanged={refresh}
          />
        </Suspense>
      )}

      {calibrationMounted && (
        <Suspense fallback={null}>
          <CalibrationDialog
            account={calibrating}
            models={calibratingModels}
            open={calibrating !== null}
            onClose={() => setCalibrating(null)}
          />
        </Suspense>
      )}

      <Modal
        open={deleteDialog !== null}
        onClose={() => {
          if (!deleteBusy) setDeleteDialog(null);
        }}
        title={deleteDialog?.kind === "batch" ? "批量删除账号" : "删除账号"}
        footer={
          deleteDialog && (
            <>
              <Button disabled={deleteBusy} onClick={() => setDeleteDialog(null)}>
                取消
              </Button>
              <Button
                variant="danger"
                disabled={deleteBusy}
                onClick={() => void confirmDelete()}
              >
                {deleteBusy
                  ? "删除中…"
                  : deleteDialog.deleteSameName && deleteDialog.peers.length > 0
                    ? `一并删除（共 ${deleteDialog.targets.length + deleteDialog.peers.length} 个）`
                    : deleteDialog.kind === "batch"
                      ? `删除 ${deleteDialog.targets.length} 个账号`
                      : "删除"}
              </Button>
            </>
          )
        }
      >
        {deleteDialog && (
          <div className="stack" style={{ gap: 12 }}>
            <p style={{ margin: 0, lineHeight: 1.7 }}>
              {deleteDialog.kind === "single" ? (
                <>
                  删除「{deleteDialog.targets[0]?.name}」将移除其全部调度目标，独占模型会随之下架。
                </>
              ) : (
                <>
                  将删除已选 <strong>{deleteDialog.targets.length}</strong> 个账号（
                  {deleteDialog.targets
                    .slice(0, 5)
                    .map((item) => `${item.name}（${groupName(item.group_id)}）`)
                    .join("、")}
                  {deleteDialog.targets.length > 5
                    ? ` 等 ${deleteDialog.targets.length} 个`
                    : ""}
                  ）及其调度目标。
                </>
              )}
            </p>
            {deleteDialog.peers.length > 0 && (
              <div
                className={`callout ${
                  deleteDialog.deleteSameName || deleteDialog.scopeChangedNotice
                    ? "callout-warn"
                    : "callout-info"
                }`}
              >
                <label className="filter-toggle" style={{ alignItems: "flex-start", gap: 8 }}>
                  <input
                    type="checkbox"
                    checked={deleteDialog.deleteSameName}
                    disabled={deleteBusy}
                    style={{ marginTop: 3 }}
                    onChange={(event) =>
                      setDeleteDialog((current) =>
                        current
                          ? {
                              ...current,
                              deleteSameName: event.target.checked,
                              scopeChangedNotice: null,
                            }
                          : null,
                      )
                    }
                  />
                  <span>
                    <strong>
                      同时删除其他分组内的同名账号（共 {deleteDialog.peers.length} 个）
                    </strong>
                    <span className="field-hint" style={{ display: "block", marginTop: 3 }}>
                      {deleteDialog.kind === "single"
                        ? `其他分组同名账号：${deleteDialog.peers
                            .map((peer) => groupName(peer.group_id))
                            .join("、")}。默认不勾选，仅删除当前账号。`
                        : `将一并删除：${deleteDialog.peers
                            .map((peer) => `${peer.name}（${groupName(peer.group_id)}）`)
                            .join("、")}。默认不勾选，仅删除已选中的账号。`}
                    </span>
                  </span>
                </label>
                {deleteDialog.scopeChangedNotice && (
                  <p className="field-hint" style={{ margin: "8px 0 0" }}>
                    {deleteDialog.scopeChangedNotice}
                  </p>
                )}
              </div>
            )}
            {deleteDialog.peers.length === 0 && deleteDialog.scopeChangedNotice && (
              <div className="callout callout-warn">{deleteDialog.scopeChangedNotice}</div>
            )}
          </div>
        )}
      </Modal>

      <Modal
        open={batchMoveOpen}
        onClose={() => {
          if (!batchBusy) setBatchMoveOpen(false);
        }}
        title={`批量迁移分组（已选 ${selectedAccounts.length} 个账号）`}
        footer={
          <>
            <Button disabled={batchBusy} onClick={() => setBatchMoveOpen(false)}>
              取消
            </Button>
            <Button
              variant={batchMoveGroupId === "" ? "danger" : "primary"}
              disabled={batchBusy || selectedAccounts.length === 0 || batchMoveConflict !== null}
              onClick={() => void confirmBatchMove()}
            >
              {batchBusy
                ? "迁移中…"
                : batchMoveGroupId === ""
                  ? "取消分组分配"
                  : "确认迁移"}
            </Button>
          </>
        }
      >
        <div className="stack" style={{ gap: 12 }}>
          <Field
            label="目标分组"
            hint={
              batchMoveGroupId === ""
                ? "取消分配会撤下所选账号名下的全部调度目标，模型目录与凭据保留。"
                : "所选账号的模型目录会按下游模型名一并迁移至目标分组，旧分组只由它们提供的模型会随之下架。"
            }
          >
            {(id) => (
              <select
                id={id}
                className="select"
                value={batchMoveGroupId}
                disabled={batchBusy}
                onChange={(event) => setBatchMoveGroupId(event.target.value)}
              >
                <option value="">未分配（不参与调度）</option>
                {data.groups.map((group) => (
                  <option key={group.id} value={group.id}>
                    {group.name}
                  </option>
                ))}
              </select>
            )}
          </Field>
          {batchMoveConflict && (
            <div className="callout callout-danger">{batchMoveConflict}</div>
          )}
        </div>
      </Modal>

      <Modal
        open={refreshReport !== null}
        onClose={() => setRefreshReport(null)}
        title="批量刷新倍率结果"
        footer={
          <Button variant="primary" onClick={() => setRefreshReport(null)}>
            知道了
          </Button>
        }
      >
        <div className="stack" style={{ gap: 12 }}>
          <p style={{ margin: 0 }}>
            共 {refreshReport?.total ?? 0} 个自动倍率账号，成功{" "}
            {refreshReport?.refreshed ?? 0} 个，失败 {refreshReport?.failed ?? 0} 个。
          </p>
          {refreshReport && refreshReport.errors.length > 0 ? (
            <div className="table-wrap" style={{ maxHeight: 280, overflowY: "auto" }}>
              <table className="data">
                <thead>
                  <tr>
                    <th>账号</th>
                    <th>失败原因</th>
                  </tr>
                </thead>
                <tbody>
                  {refreshReport.errors.map((item) => (
                    <tr key={item.account_id}>
                      <td className="cell-strong">{item.name}</td>
                      <td className="cell-dim">
                        <b>{multiplierProblem(item.error).label}</b> · {multiplierProblem(item.error).hint}
                        <details><summary>诊断详情</summary>{item.error}</details>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <div className="callout callout-info">全部账号刷新成功。</div>
          )}
        </div>
      </Modal>

      <Modal
        open={syncModelsReport !== null}
        onClose={() => setSyncModelsReport(null)}
        title="批量同步模型与价格结果"
        footer={
          <Button variant="primary" onClick={() => setSyncModelsReport(null)}>
            知道了
          </Button>
        }
      >
        <div className="stack" style={{ gap: 12 }}>
          <p style={{ margin: 0 }}>
            {syncModelsReport?.notice ??
              `共 ${syncModelsReport?.total ?? 0} 个账号，成功 ${syncModelsReport?.synced ?? 0} 个，失败 ${syncModelsReport?.failed ?? 0} 个。`}
          </p>
          {syncModelsReport?.downstream_synced === false && syncModelsReport.downstream_error && (
            <div className="callout callout-warn">
              下游 Sub2API 定价刷新失败：{syncModelsReport.downstream_error}
            </div>
          )}
          {syncModelsReport && syncModelsReport.errors.length > 0 ? (
            <div className="table-wrap" style={{ maxHeight: 280, overflowY: "auto" }}>
              <table className="data">
                <thead>
                  <tr>
                    <th>账号</th>
                    <th>失败原因</th>
                  </tr>
                </thead>
                <tbody>
                  {syncModelsReport.errors.map((item) => (
                    <tr key={item.account_id}>
                      <td className="cell-strong">{item.name}</td>
                      <td className="cell-dim">{item.error}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : syncModelsReport?.downstream_synced === true ? (
            <div className="callout callout-info">全部账号模型与上下游价格同步成功。</div>
          ) : syncModelsReport?.downstream_synced !== false ? (
            <div className="callout callout-info">全部账号模型与上游价格同步成功。</div>
          ) : null}
        </div>
      </Modal>
    </>
  );
}

/**
 * 账号级健康徽标（§6.9）。
 *
 * 账号的熔断与额度是整账号范围的（同一把 Key 下的所有模型共享，§12.1），所以
 * 必须在这个列表里就能看见——否则只能逐个点进目标页猜，而"这个号还能不能用"
 * 正是翻这个列表时最想知道的事。
 */
/**
 * Key 池一格（§4.2.1）："3 把 / 1 把异常"。
 *
 * 多 Key 之后"这个号还有没有能用的凭据"和"这个号整体正不正常"是两个问题，
 * 所以 Key 数量单独占一格，异常时直接标出来。
 */
function KeyCountCell({ account }: { account: Account }) {
  const total = account.health.key_total ?? account.keys?.length ?? 0;
  const enabled = account.health.key_enabled ?? total;
  const unhealthy = (account.keys ?? []).filter(
    (key) => key.enabled && key.health.status !== "active",
  ).length;

  if (total === 0) {
    return <Badge tone="danger">未配置</Badge>;
  }
  return (
    <div title={unhealthy > 0 ? `${unhealthy} 把 Key 当前不可用` : undefined}>
      <span className="mono">
        {enabled}/{total}
      </span>
      {unhealthy > 0 && (
        <div className="text-faint" style={{ fontSize: 12, marginTop: 2 }}>
          <Badge tone="danger">{unhealthy} 把异常</Badge>
        </div>
      )}
    </div>
  );
}

function AccountHealthBadge({
  health,
  unassigned,
}: {
  health: AccountHealth;
  /** 未分配账号的"无目标"是预期状态，措辞要指向真正该做的动作（§4.2.3）。 */
  unassigned: boolean;
}) {
  const labels: Record<string, string> = {
    active: "正常",
    cooldown: "冷却中",
    half_open: "半开试运行",
    quota_exhausted: "额度耗尽",
    key_invalid: "Key 失效",
    no_key: "没有可用的 Key",
    disabled: "已停用",
  };
  const tones: Record<string, "success" | "warn" | "danger" | "neutral"> = {
    active: "success",
    cooldown: "warn",
    half_open: "warn",
    quota_exhausted: "danger",
    key_invalid: "danger",
    no_key: "danger",
    disabled: "neutral",
  };
  // 未分配账号的"正常"是预期状态，但它是**不干活**的账号：绿色圆点会让人以为
  // 它正在服务流量。这里降成中性，并让徽标本身说清"还没分配"（§4.2.3）。
  const inactive = unassigned && health.status === "active";
  const partial = health.status === "active" && health.keys.some((k) => k.enabled && k.status !== "active");
  const tone = inactive ? "neutral" : partial ? "warn" : (tones[health.status] ?? "neutral");
  const label = inactive ? "未分配" : partial ? "部分 Key 异常" : (labels[health.status] ?? health.status);
  // 不可用目标的计数只在有问题的显示，正常时不占版面。
  const unhealthy = Object.entries(health.targets)
    .filter(([status]) => status !== "active")
    .reduce((sum, [, count]) => sum + count, 0);

  return (
    <div title={health.reason ?? undefined}>
      <Badge tone={tone} dot>
        {label}
      </Badge>
      {health.target_total > 0 && unhealthy > 0 && (
        <div className="text-faint" style={{ fontSize: 12, marginTop: 2 }}>
          {health.target_total - unhealthy}/{health.target_total} 目标可用
        </div>
      )}
      {health.target_total === 0 && !inactive && (
        <div className="text-faint" style={{ fontSize: 12, marginTop: 2 }}>
          无目标
        </div>
      )}
    </div>
  );
}

/**
* 有效倍率一格：数字 + 来源 + 状态。
 *
 * 宽限期内显示"已过期 N 分钟"（黄），宽限期结束显示"倍率未知"（红）——
 * 这两种状态直接决定目标能不能被调度，必须在列表里就看见（§11.4）。
 */
function MultiplierCell({
  account,
  onRefresh,
  refreshing,
}: {
  account: Account;
  onRefresh: (account: Account) => Promise<void>;
  refreshing: boolean;
}) {
  const automatic = account.multiplier_mode !== "manual";
  const problem = account.multiplier_error && multiplierProblem(account.multiplier_error);
  return (
    <div className="stack" style={{ gap: 3 }}>
      <div className="row" style={{ gap: 4, flexWrap: "wrap" }}>
        {account.multiplier_status !== "multiplier_unknown" && (
          <span className="mono cell-strong">{account.effective_multiplier}</span>
        )}
        {account.multiplier_status === "multiplier_stale" && (
          <Badge tone="warn" dot>
            过期 {formatStaleFor(account.multiplier_stale_for ?? 0)}
          </Badge>
        )}
        {account.multiplier_status === "multiplier_unknown" && (
          <Badge tone="danger" dot>
            倍率未知 · 已暂停
          </Badge>
        )}
      </div>
      <div className="row" style={{ gap: 4 }}>
        <span
          className="text-faint cell-truncate"
          style={{ fontSize: 12, maxWidth: 136 }}
          title={
            [
              MULTIPLIER_MODE_LABELS[account.multiplier_mode],
              account.multiplier_mode === "new_api" &&
                account.multiplier_group &&
                `分组 ${account.multiplier_group}`,
              account.calibration !== "1" && `校准 ×${account.calibration}`,
              (account.call_price_models ?? 0) > 0 &&
                `${account.call_price_models} 个按次`,
              account.multiplier_note,
            ]
              .filter(Boolean)
              .join(" · ") || undefined
          }
        >
          {MULTIPLIER_MODE_LABELS[account.multiplier_mode]}
          {account.multiplier_mode === "new_api" &&
            account.multiplier_group &&
            ` · ${account.multiplier_group}`}
          {account.calibration !== "1" && ` · ×${account.calibration}`}
          {(account.call_price_models ?? 0) > 0 &&
            ` · ${account.call_price_models}按次`}
        </span>
        {automatic && (
          <button
            className="btn btn-ghost btn-sm"
            // 触达区域不小于 24×24：低于这个尺寸在触屏与高分屏上都难点中。
            style={{ padding: "0 6px", minHeight: 26, minWidth: 26 }}
            title={account.multiplier_error ?? "立即刷新倍率"}
            aria-label={`刷新「${account.name}」倍率`}
            disabled={refreshing}
            onClick={() => void onRefresh(account)}
          >
            {refreshing ? (
              <span className="spinner spinner-sm" aria-hidden="true" />
            ) : (
              <IconRefresh size={12} />
            )}
          </button>
        )}
      </div>
      {problem && account.multiplier_status !== "known" && (
        // 探测失败的原因可能很长（开启后带上了实际请求的地址），列表里只放
        // 一行截断文本，完整的原文点旁边的说明看——那里也是唯一能看清
        // "到底打到了哪个地址"的地方。
        <div className="row" style={{ gap: 4, alignItems: "center" }}>
          <span
            className="text-faint cell-truncate"
            style={{ fontSize: 12, maxWidth: 145 }}
            title={problem.hint}
          >
            {problem.label}
          </span>
          <InfoTip label={`「${account.name}」的倍率探测失败原因`}>
            <p style={{ margin: "0 0 6px" }}>{problem.hint}</p>
            {account.multiplier_stale_for != null && (
              <p style={{ margin: "0 0 6px" }}>倍率已过期 {formatStaleFor(account.multiplier_stale_for)}</p>
            )}
            <p style={{ margin: 0 }} className="text-faint">
              {account.multiplier_error}
            </p>
          </InfoTip>
        </div>
      )}
    </div>
  );
}

/** 只核对已保存的分组提示。打开表单后不能用读取结果覆盖草稿或换掉并发编辑基线。 */
function NewApiGroupHint({ account }: { account: Account | null }) {
  const [result, setResult] = useState<{ base: Account; text: string } | null>(null);
  useEffect(() => {
    if (account?.multiplier_mode !== "new_api") return;
    let active = true;
    // 单账号 GET 读取网关内的倍率快照，不触发上游探测。
    void api.account(account.id).then((fresh) => {
      if (!active) return;
      if (fresh.id !== account.id || fresh.multiplier_mode !== "new_api") {
        setResult({ base: account, text: "账号的倍率来源已更改，请重新加载后再编辑。" });
        return;
      }
      const source = fresh.multiplier_group_source === "token" ? "Key 绑定分组"
        : fresh.multiplier_group_source === "user" ? "用户默认分组"
        : fresh.multiplier_group_source === "highest_fallback" ? "未识别到具体分组，按最高档保守估算"
        : "自动识别";
      setResult({
        base: account,
        text: fresh.multiplier_group
          ? `当前自动识别分组：「${fresh.multiplier_group}」（${source}）。这里显示已保存账号的识别结果。`
          : "已保存账号暂无分组识别结果，可在账号列表刷新倍率后重新查看。",
      });
    }).catch(() => {
      if (active) setResult({ base: account, text: "暂时无法核对已保存的分组，稍后重新打开即可再查。" });
    });
    return () => { active = false; };
  }, [account]);

  if (account?.multiplier_mode !== "new_api") {
    return <>保存后将按当前 Key 自动识别所属 New API 分组与倍率，并随定时刷新自动更新（与 Sub2API 一致）。</>;
  }
  return <>{result?.base === account ? result.text : "正在核对已保存账号的分组…"}</>;
}

function AccountDrawer({
  data,
  account,
  open,
  onClose,
  onSaved,
  onRefreshed,
}: {
  data: Data;
  account: Account | null;
  open: boolean;
  onClose: () => void;
  onSaved: (created?: Account) => void | Promise<void>;
  /** 只刷新列表数据、**不关闭抽屉**（清除失效标记用）。 */
  onRefreshed: () => Promise<unknown>;
}) {
  const toast = useToast();
  const editing = account !== null;
  // 仅用于展示只读的自动识别分组状态，不覆盖表单草稿。
  const liveAccount = account
    ? (data.accounts.find((item) => item.id === account.id) ?? account)
    : null;

  const [isBackupTouched, setIsBackupTouched] = useState(false);
  const [mediaCapabilitiesTouched, setMediaCapabilitiesTouched] = useState(false);
  const [form, setForm] = useState({
    // 只有一个分组时新账号默认放进去；多个分组时默认"未分配"，建好再决定流量
    // 归属。空串在提交时转成 null（§4.2.3）。
    group_id: account
      ? (account.group_id ?? "")
      : data.groups.length === 1
        ? data.groups[0]!.id
        : "",
    name: account?.name ?? "",
    base_url: account?.base_url ?? "",
    management_url: account?.management_url ?? "",
    preferred_protocol: account?.preferred_protocol ?? ("openai_chat" as Protocol),
    default_priority: String(account?.default_priority ?? 0),
    // 不预填 1：手动倍率会直接参与"有效倍率 ≤ 分组上限"的门控（§11.1），
    // 一个凭空出现的 x1 会被读成"已知价格"，而这个值恰恰是要管理员填的东西。
    multiplier_mode: account?.multiplier_mode ?? ("manual" as MultiplierMode),
    manual_multiplier: account?.manual_multiplier ?? "",
    calibration: account?.calibration ?? "1",
    new_api_token: "",
    new_api_user_id: account?.new_api_user_id ?? "",
    rpm: account?.limits.rpm?.toString() ?? "",
    tpm: account?.limits.tpm?.toString() ?? "",
    max_concurrency: account?.limits.max_concurrency?.toString() ?? "",
    allow_private_network: account?.allow_private_network ?? false,
    is_backup: account?.is_backup ?? false,
    auto_sync: account?.auto_sync ?? false,
    hide_original: account?.hide_original ?? false,
    adaptive_protocol: account?.adaptive_protocol ?? true,
    media_capabilities: (account?.media_capabilities ?? null) as MediaCapability[] | null,
  });
  const [busy, setBusy] = useState(false);
  const [detecting, setDetecting] = useState(false);
  /**
   * 打开抽屉时冻结的同名账号预览快照（源账号原名 + 当时匹配到的其他分组同名账号）。
   * 保存时把该快照一并提交给后端校验，避免后台刷新后静默同步到用户从未在预览里看过的分组；
   * 若后端返回 409（sync_scope_changed），刷新预览后要求用户核对并再次点击保存。
   */
  const findPeersFor = (accounts: Account[], source: Account | null): Account[] => {
    if (!source || source.group_id === null) return [];
    return accounts.filter(
      (other) =>
        other.id !== source.id &&
        other.group_id !== null &&
        other.group_id !== source.group_id &&
        other.name === source.name,
    );
  };
  const [confirmedScope, setConfirmedScope] = useState<{
    sourceName: string;
    sourceGroupId: string | null;
    peers: Account[];
    accounts: Account[];
  }>(() => ({
    sourceName: account?.name ?? "",
    sourceGroupId: account?.group_id ?? null,
    peers: findPeersFor(data.accounts, account),
    accounts: data.accounts,
  }));
  const [scopeChangedNotice, setScopeChangedNotice] = useState<string | null>(null);
  const sameNamePeers = confirmedScope.peers;
  const [syncSameName, setSyncSameName] = useState(true);
  /** 改分组待确认时暂存的提交内容（§4.2.2）。 */
  const [pendingMove, setPendingMove] = useState<AccountInput | null>(null);
  const groupName = (id: string | null) =>
    id === null ? "未分配" : (data.groups.find((group) => group.id === id)?.name ?? id);
  const peerGroupNames = useMemo(
    () => sameNamePeers.map((peer) => groupName(peer.group_id)).join("、"),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [sameNamePeers, data.groups],
  );
  const trimmedName = form.name.trim();
  const isRenaming = Boolean(
    editing && account && trimmedName && trimmedName !== confirmedScope.sourceName,
  );
  const renameConflictGroups = useMemo(() => {
    if (!editing || !account || !syncSameName || !trimmedName || sameNamePeers.length === 0) {
      return [];
    }
    return sameNamePeers
      .filter((peer) => {
        if (form.group_id && form.group_id === peer.group_id) return true;
        if (!isRenaming) return false;
        return confirmedScope.accounts.some(
          (other) =>
            other.id !== peer.id &&
            other.id !== account.id &&
            other.group_id === peer.group_id &&
            other.name === trimmedName,
        );
      })
      .map((peer) => groupName(peer.group_id));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [editing, account, syncSameName, trimmedName, isRenaming, form.group_id, sameNamePeers, confirmedScope.accounts, data.groups]);
  /**
   * 目标分组的上限低于账号当前有效倍率时，迁过去它不会被调度（§11.5 的红线），
   * 而这件事在账号列表上完全看不出来——提前说一句。
   */
  const moveEligibilityNotice = (() => {
    if (!editing || !account || form.group_id === (confirmedScope.sourceGroupId ?? "")) return null;
    if (form.group_id === "") return null;
    const target = data.groups.find((group) => group.id === form.group_id);
    if (!target) return null;
    const limit = Number(target.multiplier_limit);
    const effective = Number(account.effective_multiplier);
    if (!Number.isFinite(limit) || !Number.isFinite(effective) || effective <= limit) return null;
    return `注意：当前有效倍率 ${account.effective_multiplier} 高于「${target.name}」上限 ${target.multiplier_limit}，迁过去不会被调度，除非同时降低倍率或提高上限。`;
  })();
  // Key 池（§4.2.1）：编辑已有账号时从后台带回的元数据起手，明文一律为空。
  // 新建时是**空池**：主路径是往批量粘贴框里糊一批，而不是从一行空输入开始。
  const [keyDrafts, setKeyDrafts] = useState<KeyDraft[]>(() =>
    account ? draftsFromKeys(account.keys ?? []) : [],
  );
  /** 正在清除失效标记的那把 Key（§12.3）。 */
  const [clearingKeyId, setClearingKeyId] = useState<string | null>(null);
  // 自动识别会独立写回倍率来源。只更新这个字段的比较基线，其他字段仍以开窗时为准。
  const [initialForm, setInitialForm] = useState(form);
  const [initialKeys] = useState(() => JSON.stringify(keyDrafts));
  const dirty =
    JSON.stringify(form) !== JSON.stringify(initialForm) || JSON.stringify(keyDrafts) !== initialKeys;

  const set = <K extends keyof typeof form>(key: K, value: (typeof form)[K]) =>
    setForm((current) => ({ ...current, [key]: value }));

  // 手动倍率是真正参与"有效倍率 ≤ 分组上限"门控的数字（§11.1），不能为空；
  // 自动来源下的这个值只是首次探测成功前的占位，留空就按 1 处理——宽限期
  // 从第一轮刷新就开始计，不需要管理员先编一个数出来。
  const multiplierError =
    form.multiplier_mode === "manual"
      ? validateMultiplier(form.manual_multiplier)
      : validateMultiplier(form.manual_multiplier.trim() || "1");
  const calibrationError = validateMultiplier(form.calibration);
  const priority = Number(form.default_priority);
  const priorityError =
    Number.isInteger(priority) && priority >= 0 && priority <= 100
      ? null
      : "必须是 0 到 100 之间的整数";

  const limits: Limits = {
    rpm: parseLimit(form.rpm) ?? null,
    tpm: parseLimit(form.tpm) ?? null,
    max_concurrency: parseLimit(form.max_concurrency) ?? null,
  };
  const limitErrors = {
    rpm: parseLimit(form.rpm) === undefined ? "必须是正整数，留空表示不限" : null,
    tpm: parseLimit(form.tpm) === undefined ? "必须是正整数，留空表示不限" : null,
    max_concurrency:
      parseLimit(form.max_concurrency) === undefined ? "必须是正整数，留空表示不限" : null,
  };

  // 站点级凭据：该 Base URL 配过一次就不必在账号里重复填（§6.4）。
  const [sites, setSites] = useState<{ base_url: string; user_id: string }[]>([]);
  useEffect(() => {
    if (!open) return;
    api
      .newApiSites()
      .then((result) => setSites(result.sites))
      .catch(() => setSites([]));
  }, [open]);
  const normalizeSite = (value: string) => value.trim().replace(/\/+$/, "").toLowerCase();
  const managementAddress = form.management_url.trim() || form.base_url.trim();
  const managementChanged = Boolean(account &&
    normalizeSite(managementAddress) !== normalizeSite(account.management_url ?? account.base_url));
  const siteCredential = sites.find(
    (site) => normalizeSite(site.base_url) === normalizeSite(managementAddress),
  );
  const hasAccountToken = account?.has_new_api_token ?? false;
  const usesSiteCredential = Boolean(
    form.multiplier_mode === "new_api" &&
      siteCredential &&
      !form.new_api_token.trim() &&
      !hasAccountToken,
  );

  const needsNewApiToken =
    form.multiplier_mode === "new_api" &&
    !form.new_api_token.trim() &&
    !hasAccountToken &&
    !usesSiteCredential;
  const needsNewApiUser =
    form.multiplier_mode === "new_api" && !form.new_api_user_id.trim() && !usesSiteCredential;

  // Key 池自己的校验：新增的 Key 必须填明文、限额必须是正整数（§4.2.1）。
  const keyDraftError = validateDrafts(keyDrafts);
  const invalid =
    !form.name.trim() ||
    !form.base_url.trim() ||
    !!keyDraftError ||
    !!multiplierError ||
    !!calibrationError ||
    !!priorityError ||
    Object.values(limitErrors).some(Boolean) ||
    needsNewApiToken ||
    needsNewApiUser ||
    renameConflictGroups.length > 0;

  /**
   * 识别倍率来源（§11.2）：让后台去问这个站到底认哪个接口，然后把结论写回账号。
   *
   * 只在编辑态可用——识别要打真实请求，新建时凭据还在草稿里没落库。
   */
  const detectSource = async () => {
    if (!account || detecting) return;
    setDetecting(true);
    try {
      const result = await api.detectMultiplierSource(account.id);
      set("multiplier_mode", result.multiplier_mode);
      setInitialForm((f) => ({ ...f, multiplier_mode: result.multiplier_mode }));
      // 识别已经落库，本地表单跟着对齐即可；刷新结果由父组件拉回来。
      toast.success(result.notice);
      if (result.probe_error) {
        toast.error(`来源已写回，但首次取倍率失败：${result.probe_error}`);
      }
      await onRefreshed();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "识别失败");
    } finally {
      setDetecting(false);
    }
  };

  /**
   * 清除一把 Key 的失效标记与熔断（§12.3）。
   *
   * 不重新粘贴凭据就能放行：上游用 403 表达"分组被停用/权限不足"时会把好
   * Key 判成失效，重填一遍凭据既麻烦又没有任何作用。
   */
  const clearKeyFaults = async (keyId: string) => {
    if (!account || clearingKeyId) return;
    setClearingKeyId(keyId);
    try {
      const result = await api.clearKeyFaults(account.id, keyId);
      toast.success(result.notice);
      await onRefreshed();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "清除失败");
    } finally {
      setClearingKeyId(null);
    }
  };

  /**
   * 取一把已保存 Key 的完整明文（§23.2，2026-11-14 修订）。
   *
   * 每次都会写审计，所以只在管理员点了「显示」时调用，绝不预取。
   */
  const revealKey = async (keyId: string): Promise<string> => {
    if (!account) throw new Error("还没有保存的 Key 可查看");
    const result = await api.revealKey(account.id, keyId);
    return result.api_key;
  };

  /** 真正落库。编辑态下 keys 是整体替换：带 id 的沿用原密文、带明文的轮换、没出现的删除。 */
  const save = async (payload: AccountInput, moving: boolean) => {
    setBusy(true);
    setScopeChangedNotice(null);
    try {
      if (editing) {
        // 从打开抽屉时的值生成差量。刷新配置后重试改名，不得回写其他人
        // 已经改变的优先级、管理地址或整组凭据。
        const changes: Partial<AccountInput> = { ...payload };
        for (const field of [
          "name", "group_id", "base_url", "management_url", "preferred_protocol",
          "adaptive_protocol", "default_priority", "calibration",
          "manual_multiplier", "allow_private_network", "auto_sync", "hide_original",
        ] as const) {
          if (changes[field] === account[field]) delete changes[field];
        }
        if (changes.multiplier_mode === initialForm.multiplier_mode) delete changes.multiplier_mode;
        if (changes.new_api_user_id === (account.new_api_user_id ?? "")) delete changes.new_api_user_id;
        if (changes.limits) {
          const edited = { ...changes.limits };
          for (const key of ["rpm", "tpm", "max_concurrency"] as const) {
            if (edited[key] === account.limits[key]) delete edited[key];
          }
          if (Object.keys(edited).length) changes.limits = edited;
          else delete changes.limits;
        }
        const originalPool = draftsToInputs(draftsFromKeys(account.keys));
        if (JSON.stringify(changes.keys) === JSON.stringify(originalPool)) {
          delete changes.keys;
        } else if (liveAccount) {
          const livePool = draftsToInputs(draftsFromKeys(liveAccount.keys));
          if (JSON.stringify(livePool) !== JSON.stringify(originalPool) ||
            liveAccount.keys.some((key, i) => key.digest_prefix !== account.keys[i]?.digest_prefix)) {
            toast.error("其他会话也修改了密钥。请先保留草稿，再重新打开此账号核对密钥。");
            return;
          }
        }
        const updated = await api.updateAccount(account.id, changes);
        const syncedGroups = updated.synced_accounts
          ?.map((item) => item.group_name)
          .join("、");
        const baseMessage = moving
          ? form.group_id === ""
            ? "账号已取消分配，调度目标已全部撤下；模型目录与凭据保留"
            : `账号已迁入「${groupName(form.group_id)}」，模型已按下游模型名一并迁移`
          : "账号已更新";
        toast.success(
          syncedGroups
            ? `${baseMessage}，并已同步到「${syncedGroups}」的同名账号`
            : baseMessage,
        );
        await onSaved();
      } else {
        const created = await api.createAccount(payload);
        toast.success("账号已创建");
        await onSaved(created);
      }
    } catch (cause) {
      if (
        editing &&
        cause instanceof ApiError &&
        cause.status === 409 &&
        cause.message.includes("sync_scope_changed")
      ) {
        // 直接发起一次在 409 之后开始的全新拉取，不复用可能在冲突前已发出的在途 refresh。
        try {
          const fresh = await api.accounts();
          void onRefreshed();
          const latestSource = fresh.data.find((item) => item.id === account.id);
          if (!latestSource) {
            toast.error("该账号已被其他会话删除");
            return;
          }
          const latestPeers = findPeersFor(fresh.data, latestSource);
          const prevSourceName = confirmedScope.sourceName;
          const prevSourceGroupId = confirmedScope.sourceGroupId ?? "";
          const serverRenamed = latestSource.name !== prevSourceName;
          const nextGroupId = latestSource.group_id ?? "";

          // 用函数式更新比对最新草稿与提交前基线，仅同步未编辑字段，避免覆盖刷新期间的新输入。
          let nameWasEdited = false;
          setForm((current) => {
            const next = { ...current };
            if (current.name === prevSourceName && serverRenamed) {
              next.name = latestSource.name;
            } else if (current.name !== prevSourceName) {
              nameWasEdited = true;
            }
            if (current.group_id === prevSourceGroupId && nextGroupId !== prevSourceGroupId) {
              next.group_id = nextGroupId;
            }
            return next;
          });
          setConfirmedScope({
            sourceName: latestSource.name,
            sourceGroupId: latestSource.group_id,
            peers: latestPeers,
            accounts: fresh.data,
          });
          const renameWarning =
            serverRenamed && nameWasEdited
              ? `注意：该账号在服务端已被改名为「${latestSource.name}」，请确认是否仍要改名为「${form.name.trim()}」。`
              : serverRenamed
                ? `该账号在服务端已改名为「${latestSource.name}」，表单名称已随之对齐。`
                : "";
          setScopeChangedNotice(
            latestPeers.length > 0
              ? `${renameWarning}其他会话已修改同名账号范围，上方受影响分组已刷新，请核对后再次点击「保存」。`
              : `${renameWarning}同步范围已刷新：其他分组当前已无同名账号，再次点击「保存」将仅更新当前账号。`,
          );
          toast.error("同名账号同步范围已变化，已刷新预览，请核对后重新保存");
        } catch {
          setScopeChangedNotice(
            "同名账号同步范围已变化，但拉取最新列表失败；请稍后重试保存以刷新预览。",
          );
          toast.error("同步范围已变化，但刷新预览失败，请稍后重试");
        }
      } else {
        toast.error(cause instanceof Error ? cause.message : "保存失败");
      }
    } finally {
      setBusy(false);
    }
  };

  const submit = () => {
    if (invalid) return;
    const payload: AccountInput = {
      // 空串 = 未分配：后台把它读成"不属于任何分组"（§4.2.3）。
      group_id: form.group_id || null,
      name: form.name.trim(),
      base_url: form.base_url.trim(),
      management_url: form.management_url.trim() || null,
      keys: draftsToInputs(keyDrafts),
      preferred_protocol: form.preferred_protocol,
      default_priority: priority,
      multiplier_mode: form.multiplier_mode,
      manual_multiplier: form.manual_multiplier.trim() || "1",
      calibration: form.calibration.trim(),
      // 空串就是清空：用户 ID 回到继承站点级。写成 undefined 会被后端读成"不改"，清不掉。
      new_api_user_id: form.new_api_user_id.trim(),
      limits,
      allow_private_network: form.allow_private_network,
      auto_sync: form.auto_sync,
      hide_original: form.hide_original,
      adaptive_protocol: form.adaptive_protocol,
    };
    // 编辑已有账号时，仅当用户在抽屉内操作过备用开关才提交 is_backup，
    // 避免并发修改其他字段时把服务端最新的备用角色静默覆写回旧快照；
    // 若用户显式切换（即使切回原值），也按其最后选择提交。
    if (!editing || isBackupTouched) {
      payload.is_backup = form.is_backup;
    }
    if (!editing ? form.media_capabilities !== null : mediaCapabilitiesTouched) {
      payload.media_capabilities = form.media_capabilities;
    }
    if (form.new_api_token.trim()) payload.new_api_token = form.new_api_token.trim();
    if (editing && sameNamePeers.length > 0 && syncSameName) {
      payload.sync_same_name = true;
      payload.sync_expected_name = confirmedScope.sourceName;
      if (confirmedScope.sourceGroupId !== null) {
        payload.sync_expected_group_id = confirmedScope.sourceGroupId;
      }
      payload.sync_expected_peers = sameNamePeers
        .filter((peer): peer is Account & { group_id: string } => peer.group_id !== null)
        .map((peer) => ({ id: peer.id, group_id: peer.group_id }));
    }
    // 改分组会把整台账号的模型搬到另一个分组（§4.2.2）：旧分组可能因此少了
    // 这些模型，先让管理员看清后果再发。取消分配同样要确认一次——它意味着
    // 这个账号名下的全部调度目标被撤下（§4.2.3）。
    if (editing && form.group_id !== (confirmedScope.sourceGroupId ?? "")) {
      setPendingMove(payload);
      return;
    }
    void save(payload, false);
  };

  return (
    <>
    <Drawer
      open={open}
      onClose={onClose}
      dirty={dirty}
      title={editing ? `编辑「${account.name}」` : "新建上游账号"}
      description="配置连接、Key 池与倍率。"
      footer={
        <>
          <Button onClick={onClose}>取消</Button>
          <Button variant="primary" onClick={submit} disabled={busy || detecting || invalid}>
            {busy ? "保存中…" : "保存"}
          </Button>
        </>
      }
    >
      <div className="stack">
        {editing && sameNamePeers.length > 0 && (
          <div
            className={`callout ${
              renameConflictGroups.length > 0
                ? "callout-danger"
                : scopeChangedNotice
                  ? "callout-warn"
                  : "callout-info"
            }`}
          >
            <Switch
              checked={syncSameName}
              onChange={(checked) => {
                setSyncSameName(checked);
                setScopeChangedNotice(null);
              }}
              label={
                isRenaming
                  ? `同步到其他分组的同名账号，并一并改名为「${trimmedName}」（共 ${sameNamePeers.length} 个）`
                  : `同步到其他分组的同名账号（共 ${sameNamePeers.length} 个）`
              }
              hint={
                syncSameName
                  ? `本次改动将同步到${peerGroupNames}。账号限额只同步改动项，密钥池改动后整体同步。启停、备用与优先级保持独立。`
                  : "仅修改当前账号。"
              }
            />
            {scopeChangedNotice && (
              <p className="field-hint" style={{ margin: "8px 0 0" }}>
                {scopeChangedNotice}
              </p>
            )}
            {renameConflictGroups.length > 0 && (
              <p className="field-error" style={{ margin: "8px 0 0" }}>
                {isRenaming
                  ? `分组「${renameConflictGroups.join("、")}」已存在名为「${trimmedName}」的账号，无法同步改名；请更换名称或关闭此同步开关。`
                  : `目标分组「${renameConflictGroups.join("、")}」已存在同名账号，无法直接迁入；请更换目标分组，或先改名并关闭同步后再迁入。`}
              </p>
            )}
          </div>
        )}
        {editing && sameNamePeers.length === 0 && scopeChangedNotice && (
          <div className="callout callout-warn">{scopeChangedNotice}</div>
        )}
        <FormSection title="基本信息">
        <Field
          label="所属分组"
          hint={form.group_id === "" ? "未分配账号不参与调度。" : undefined}
        >
          {(id) => (
            <select
              id={id}
              className="select"
              value={form.group_id}
              onChange={(e) => set("group_id", e.target.value)}
            >
              <option value="">未分配（不参与调度）</option>
              {data.groups.map((group) => (
                <option key={group.id} value={group.id}>
                  {group.name}
                </option>
              ))}
            </select>
          )}
        </Field>
        <Field label="名称">
          {(id) => (
            <input
              id={id}
              className="input"
              value={form.name}
              onChange={(e) => set("name", e.target.value)}
              placeholder="账号A"
            />
          )}
        </Field>

        <div className="form-row-2">
          <Field
            label="首选协议"
            hint={
              form.preferred_protocol === "gemini"
                ? "Gemini 原生协议使用 x-goog-api-key 鉴权并走 /v1beta/models/... 端点。"
                : undefined
            }
          >
            {(id) => (
              <select
                id={id}
                className="select"
                value={form.preferred_protocol}
                onChange={(e) => set("preferred_protocol", e.target.value as Protocol)}
              >
                {Object.entries(PROTOCOL_LABELS).map(([value, label]) => (
                  <option key={value} value={value}>
                    {label}
                  </option>
                ))}
              </select>
            )}
          </Field>
        </div>

        <Field
          label="媒体端点能力（可选）"
          hint="用于指定生图、视频端点支持。"
        >
          {() => (
            <MediaCapabilitiesEditor
              mode="account"
              value={form.media_capabilities}
              onChange={(next) => {
                setMediaCapabilitiesTouched(true);
                set("media_capabilities", next);
              }}
            />
          )}
        </Field>

        <Field
          label="API 地址（Base URL）"
          hint="支持 /v1 或 /v1beta 结尾。"
        >
          {(id) => (
            <input
              id={id}
              className="input mono"
              value={form.base_url}
              onChange={(e) => set("base_url", e.target.value)}
              placeholder={
                form.preferred_protocol === "gemini"
                  ? "https://generativelanguage.googleapis.com"
                  : "https://api.example.com"
              }
            />
          )}
        </Field>

        <Field
          label="管理地址（可选）"
          hint="留空跟随 API 地址。"
        >
          {(id) => (
            <input
              id={id}
              className="input mono"
              value={form.management_url}
              onChange={(e) => set("management_url", e.target.value)}
              placeholder={form.base_url.trim() || "留空时使用 Base URL"}
            />
          )}
        </Field>

        {managementChanged && hasAccountToken && !form.new_api_token.trim() && (
          <div className="callout callout-warn" role="status">
            保存后将使用现有访问令牌向新管理地址查询。请核对这是同一服务商的管理站点。
          </div>
        )}
        <KeyPoolEditor
          drafts={keyDrafts}
          clearingKeyId={clearingKeyId}
          onChange={setKeyDrafts}
          onClearFaults={(keyId) => void clearKeyFaults(keyId)}
          // 新建时还没有账号 ID，取不到已保存的 Key；编辑态才有可回显的东西。
          onReveal={account ? revealKey : undefined}
        />

        <Field
          label="默认优先级"
          error={priorityError ?? undefined}
          hint="越大越优先，同值按评分分配。"
        >
          {(id) => (
            <input
              id={id}
              className="input"
              type="number"
              min={0}
              max={100}
              value={form.default_priority}
              onChange={(e) => set("default_priority", e.target.value)}
            />
          )}
        </Field>

        <Switch
          checked={form.is_backup}
          onChange={(value) => {
            setIsBackupTouched(true);
            set("is_backup", value);
          }}
          label="设为分组备用账号"
          hint="仅在同组正常账号全部不可用时接管。"
        />

        </FormSection>

        <FormSection title="倍率与校准" description="有效倍率 = 上游倍率 × 校准系数">
        <div className="form-row-2">
        <Field
          label="倍率来源"
          hint={
            form.multiplier_mode === "manual" ? (
              "固定值，永远视为已知，不受自动刷新影响。"
            ) : (
              <>
                后台按刷新间隔自动探测；失败保留最后已知值并进入宽限期。
                <InfoTip label="探测接口与地址">
                  <p style={{ margin: "0 0 6px" }}>
                    Sub2API 走 /v1/sub2api/billing，New API 走 /api/user/self/groups。
                  </p>
                  <p style={{ margin: "0 0 6px" }}>
                    优先使用管理地址。留空时使用 API 地址，探测会去掉末尾的 /v1、/v1beta。
                  </p>
                  <p style={{ margin: 0 }}>探测失败时错误里会回显实际请求的完整地址。</p>
                </InfoTip>
              </>
            )
          }
        >
          {(id) => (
            <select
              id={id}
              className="select"
              value={form.multiplier_mode}
              onChange={(e) => set("multiplier_mode", e.target.value as MultiplierMode)}
            >
              {Object.entries(MULTIPLIER_MODE_LABELS).map(([value, label]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </select>
          )}
        </Field>
        {/* 「识别」不是常规字段，但放在倍率来源旁边最好找；用 Field 只是为了
            对齐右半格。 */}
        <Field label="不知道是哪种自动来源">
          {(id) => (
            <div className="row" style={{ gap: 8 }}>
              <button
                id={id}
                type="button"
                className="btn"
                disabled={!editing || detecting || managementChanged}
                title={managementChanged ? "先保存管理地址，再识别倍率来源" : undefined}
                onClick={() => void detectSource()}
              >
                {detecting ? "识别中…" : "识别倍率来源"}
              </button>
              <InfoTip label="识别倍率来源怎么工作">
                <p style={{ margin: "0 0 6px" }}>
                  依次问 Sub2API 计费接口与 New API 分组接口，命中哪个就把来源写成哪个。
                </p>
                <p style={{ margin: 0 }}>
                  只有"接口不存在"才换下一个；网络或鉴权失败会如实报错，不会擅自改来源。
                  识别需要先把账号保存好。
                </p>
              </InfoTip>
            </div>
          )}
        </Field>
        </div>

        {form.multiplier_mode === "new_api" && (
          <>
            {usesSiteCredential && siteCredential && (
              <p className="text-faint" style={{ margin: "0 0 10px", fontSize: 12.5 }}>
                这个管理地址已配置站点凭据（用户 ID {siteCredential.user_id}），将自动使用，无需在本账号重复填写。
              </p>
            )}
            <div className="form-row-2">
              <Field
                label={
                  account?.has_new_api_token ? "访问令牌（留空则不变）" : "访问令牌"
                }
                error={needsNewApiToken ? "自动倍率需要访问令牌" : undefined}
                hint="New API 个人设置页生成，不是登录密码"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    type="password"
                    value={form.new_api_token}
                    onChange={(e) => set("new_api_token", e.target.value)}
                    placeholder={account?.has_new_api_token ? "已保存" : ""}
                    autoComplete="new-password"
                  />
                )}
              </Field>
              <Field
                label="用户 ID"
                error={needsNewApiUser ? "自动倍率需要用户 ID" : undefined}
                hint="个人设置页里的数字 ID"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    value={form.new_api_user_id}
                    onChange={(e) => set("new_api_user_id", e.target.value)}
                    placeholder="42"
                  />
                )}
              </Field>
            </div>
            <p className="text-faint" role="status" style={{ margin: "0 0 10px", fontSize: 12.5 }}>
              <NewApiGroupHint account={liveAccount} />
            </p>
          </>
        )}

        <div className="form-row-2">
          <Field
            label={form.multiplier_mode === "manual" ? "上游倍率" : "初始倍率"}
            error={multiplierError ?? undefined}
            hint={
              form.multiplier_mode === "manual"
                ? "上游给这把 Key 的折扣档，直接参与门控；不知道就先问站点。"
                : "首次探测成功前先用它顶着，留空按 1 处理。"
            }
          >
            {(id) => (
              <input
                id={id}
                className="input mono"
                value={form.manual_multiplier}
                onChange={(e) => set("manual_multiplier", e.target.value)}
                placeholder={form.multiplier_mode === "manual" ? "例如 1.0" : "留空按 1"}
              />
            )}
          </Field>
          <Field
            label="校准系数"
            error={calibrationError ?? undefined}
            hint="把不同站点的口径对齐到同一把尺子"
          >
            {(id) => (
              <input
                id={id}
                className="input mono"
                value={form.calibration}
                onChange={(e) => set("calibration", e.target.value)}
              />
            )}
          </Field>
        </div>
        <p className="field-hint" style={{ marginTop: -8 }}>
          有效倍率高于分组上限时会暂停调度。
          <InfoTip label="什么是校准系数">
            有效倍率 = 上游倍率 × 校准系数，用于对齐不同站点口径。
          </InfoTip>
        </p>

        </FormSection>

        <FormSection
          title="限制与运行时"
          description="不确定时保持默认"
          collapsible
          defaultOpen={false}
        >
        <Field
          label="限制（账号默认值）"
          hint="留空不限；同账号所有模型共享，TPM 按请求体估算。"
        >
          {() => (
            <div className="weights" style={{ gridTemplateColumns: "repeat(3, 1fr)" }}>
              {(
                [
                  ["rpm", "RPM"],
                  ["tpm", "TPM"],
                  ["max_concurrency", "最大并发"],
                ] as const
              ).map(([key, label]) => (
                <label key={key} className="stack" style={{ gap: 4 }}>
                  <span
                    className={limitErrors[key] ? "field-error" : "text-faint"}
                    style={{ fontSize: 12 }}
                  >
                    {label}
                  </span>
                  <input
                    className="input mono"
                    inputMode="numeric"
                    value={form[key]}
                    onChange={(e) => set(key, e.target.value)}
                    placeholder="不限"
                  />
                </label>
              ))}
            </div>
          )}
        </Field>

        {/* 运行时适配（§6.4）：关掉之后只走账号自己声明的首选端点，不再按
            端点证据猜别的路径。上游只肯接受一种协议时才关。 */}
        <Switch
          checked={form.adaptive_protocol}
          onChange={(value) => set("adaptive_protocol", value)}
          label="自动适配端点"
          hint={form.adaptive_protocol ? "自动尝试兼容协议" : "仅使用首选协议"}
        />

        <Switch
          checked={form.allow_private_network}
          onChange={(value) => set("allow_private_network", value)}
          label="允许内网地址"
          hint="上游部署在内网时开启"
        />

        <Switch
          checked={form.auto_sync}
          onChange={(value) => set("auto_sync", value)}
          label="模型自动同步"
          hint="定时同步上游全部模型"
        />
        <Switch
          checked={form.hide_original}
          onChange={(value) => set("hide_original", value)}
          label="隐藏上游模型名"
          hint={form.hide_original ? "仅暴露下游模型名" : "同时暴露上游与下游模型名"}
        />
        {editing && form.auto_sync && account?.model_synced_at != null && (
          <p className="field-hint" style={{ marginTop: -6 }}>
            上次同步：{new Date(account.model_synced_at * 1000).toLocaleString()}
          </p>
        )}
        </FormSection>
      </div>
    </Drawer>

    <ConfirmDialog
      open={pendingMove !== null}
      title={form.group_id === "" ? "取消分组分配" : "迁移账号分组"}
      confirmLabel={form.group_id === "" ? "取消分配" : "迁移"}
      danger={form.group_id === ""}
      message={
        editing && account ? (
            form.group_id === "" ? (
              <>
                「{confirmedScope.sourceName}」将转为<strong>未分配</strong>，其调度目标会被撤下。凭据和模型保留。
              </>
            ) : (
              <>
                「{confirmedScope.sourceName}」将从「{groupName(confirmedScope.sourceGroupId)}」迁到「{groupName(form.group_id)}」。模型会一并迁移，旧分组中仅由该账号提供的模型会下架。
                {moveEligibilityNotice && (
                  <>
                    <br />
                    <strong>{moveEligibilityNotice}</strong>
                  </>
                )}
              </>
            )
        ) : null
      }
      onClose={() => setPendingMove(null)}
      onConfirm={() => {
        const payload = pendingMove;
        setPendingMove(null);
        if (payload) void save(payload, true);
      }}
    />
    </>
  );
}
