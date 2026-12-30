/**
 * 盈利总览：上游余额、倒挂亏本、漏定价、薄利与风控体检（仅统计已启用且已分组账号）。
 */
import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, api } from "../lib/api";
import { formatRelative } from "../lib/format";
import type { Data, DataPatch } from "../lib/store";
import type {
  AccountBalanceSnapshot,
  ProfitAuditFinding,
  ProfitAuditReport,
  ProfitPriceLine,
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
import "../styles/profit.css";

type ProfitFilter =
  | "loss_group"
  | "unpriced"
  | "thin_margin"
  | "risk_blind"
  | "all";

type ViewMode = "flat" | "grouped";

const THIN_THRESHOLDS = [5, 10, 15, 20] as const;
const BALANCE_THRESHOLDS = [5, 10, 20, 50] as const;

const VIEW_MODE_OPTIONS: { value: ViewMode; label: string }[] = [
  { value: "flat", label: "平铺" },
  { value: "grouped", label: "按分组" },
];

/** 客户端护栏：薄利分类严格排除亏本、缓存倒挂和任何负毛利项。 */
function isThinMarginItem(item: ProfitAuditFinding): boolean {
  if (item.kind !== "thin_margin") return false;
  if (item.margin_pct !== null && item.margin_pct < 0) return false;
  return true;
}

function isLossGroupItem(item: ProfitAuditFinding): boolean {
  return (
    item.kind === "loss" ||
    item.kind === "cache_loss" ||
    (item.kind === "thin_margin" && item.margin_pct !== null && item.margin_pct < 0)
  );
}

function matchesFilter(
  item: ProfitAuditFinding,
  filter: ProfitFilter,
  cacheOnly: boolean,
): boolean {
  switch (filter) {
    case "all":
      return true;
    case "loss_group":
      return cacheOnly ? item.kind === "cache_loss" : isLossGroupItem(item);
    case "unpriced":
      return item.kind === "unpriced";
    case "thin_margin":
      return isThinMarginItem(item);
    case "risk_blind":
      return item.kind === "guardrail" || item.kind === "blind_spot";
  }
}

function pickInitialFilter(report: ProfitAuditReport): ProfitFilter {
  if (report.items.some(isLossGroupItem)) return "loss_group";
  if (report.items.some((item) => item.kind === "unpriced")) return "unpriced";
  if (report.items.some(isThinMarginItem)) return "thin_margin";
  if (
    report.items.some(
      (item) => item.kind === "guardrail" || item.kind === "blind_spot",
    )
  ) {
    return "risk_blind";
  }
  return "all";
}

interface BalanceServerInstance {
  id: string;
  startedAtMs: number;
}

function balanceRevision(snap: AccountBalanceSnapshot): number {
  return typeof snap.revision === "number" && Number.isFinite(snap.revision)
    ? snap.revision
    : 0;
}

function balanceInstance(
  snap: AccountBalanceSnapshot,
): BalanceServerInstance | null {
  if (!snap.instance_id) return null;
  const startedAtMs =
    typeof snap.started_at_ms === "number" &&
    Number.isFinite(snap.started_at_ms)
      ? snap.started_at_ms
      : 0;
  return { id: snap.instance_id, startedAtMs };
}

function resolveServerInstance(
  current: BalanceServerInstance | null,
  incomingList: AccountBalanceSnapshot[],
): {
  status: "same" | "switched" | "stale";
  next: BalanceServerInstance | null;
} {
  let candidate: BalanceServerInstance | null = null;
  for (const snap of incomingList) {
    const inst = balanceInstance(snap);
    if (!inst) continue;
    if (!candidate || inst.startedAtMs >= candidate.startedAtMs) {
      candidate = inst;
    }
  }
  if (!candidate) return { status: "same", next: current };
  if (!current) return { status: "switched", next: candidate };
  if (candidate.id === current.id) return { status: "same", next: current };
  if (candidate.startedAtMs >= current.startedAtMs) {
    return { status: "switched", next: candidate };
  }
  return { status: "stale", next: current };
}

function pendingAutoRefreshKey(snap: AccountBalanceSnapshot): string {
  const inst = snap.instance_id ?? "default";
  return `${inst}:${snap.account_id}:${balanceRevision(snap)}`;
}

/**
 * 统一按服务端实例与单调 `revision` 判断是否采纳新余额快照：
 * - 不同 `instance_id`：仅采纳启动时间不早于当前实例的新实例，丢弃旧实例迟到响应；
 * - 同一 `instance_id`：`incomingRev > existingRev` 一定采纳（含失效墓碑 `pending`），
 *   `incomingRev < existingRev` 一定丢弃，`incomingRev === existingRev` 时 `pending` 不覆盖非 `pending`；
 * - 若新旧双方均为无修订号的旧响应（都为 0），仅在显式主动刷新且未回退为 `pending` 时按前端 seq 采纳。
 */
function shouldAcceptIncomingBalance(
  existing: AccountBalanceSnapshot | undefined,
  incoming: AccountBalanceSnapshot,
  activeRefreshTieBreak?: { startedSeq: number; prevSeq: number },
): boolean {
  if (!existing) return true;
  const existingInst = balanceInstance(existing);
  const incomingInst = balanceInstance(incoming);
  if (existingInst && incomingInst && existingInst.id !== incomingInst.id) {
    return incomingInst.startedAtMs >= existingInst.startedAtMs;
  }
  const existingRev = balanceRevision(existing);
  const incomingRev = balanceRevision(incoming);
  if (incomingRev > existingRev) return true;
  if (incomingRev < existingRev) return false;
  if (incoming.status === "pending" && existing.status !== "pending") {
    return false;
  }
  if (incomingRev === 0 && existingRev === 0) {
    if (existing.status === "pending" && incoming.status !== "pending") {
      return true;
    }
    if (activeRefreshTieBreak && incoming.status !== "pending") {
      return activeRefreshTieBreak.startedSeq >= activeRefreshTieBreak.prevSeq;
    }
  }
  return false;
}

function shouldAutoRefreshPending(
  existing: AccountBalanceSnapshot | undefined,
  incoming: AccountBalanceSnapshot,
): boolean {
  if (incoming.status !== "pending") return false;
  if (!existing) return true;
  const existingInst = balanceInstance(existing);
  const incomingInst = balanceInstance(incoming);
  if (existingInst && incomingInst && existingInst.id !== incomingInst.id) {
    return incomingInst.startedAtMs >= existingInst.startedAtMs;
  }
  const existingRev = balanceRevision(existing);
  const incomingRev = balanceRevision(incoming);
  if (incomingRev > existingRev) return true;
  if (incomingRev < existingRev) return false;
  // 同实例同修订号且仍为 pending（如上次自动刷新瞬时失败已移除去重键），允许重试。
  return existing.status === "pending";
}

function parseUsdEquivalent(
  snap: AccountBalanceSnapshot,
  cnyPerUsd?: string | null,
): number | null {
  if (snap.status !== "ok" || snap.amount === null) return null;
  const unit = snap.unit.trim().toUpperCase();
  const cleaned = snap.amount.trim().replace(/^[$¥€]/, "").replace(/,/g, "");
  const numeric = Number(cleaned);
  if (!Number.isFinite(numeric)) return null;
  if (unit === "" || unit === "USD") return numeric;
  if (unit === "CNY" || unit === "RMB") {
    const rate = cnyPerUsd ? Number(cnyPerUsd) : NaN;
    if (Number.isFinite(rate) && rate > 0) return numeric / rate;
  }
  return null;
}

function applyBalanceThreshold(
  snap: AccountBalanceSnapshot,
  thresholdUsd: number,
  cnyPerUsd?: string | null,
): AccountBalanceSnapshot {
  if (snap.status !== "ok" || snap.amount === null) {
    return { ...snap, is_low: false };
  }
  const usd = parseUsdEquivalent(snap, cnyPerUsd);
  if (usd !== null) {
    return { ...snap, is_low: usd < thresholdUsd };
  }
  const unit = snap.unit.trim().toUpperCase();
  if (unit === "CNY" || unit === "RMB") {
    return snap;
  }
  // 其他外币（如 EUR）无法按 USD 阈值比较，显式标记为不触发低余额告警。
  return { ...snap, is_low: false };
}

function sortBalances(
  list: AccountBalanceSnapshot[],
  cnyPerUsd?: string | null,
): AccountBalanceSnapshot[] {
  const rank = (b: AccountBalanceSnapshot): number => {
    if (b.is_low) return 0;
    if (b.status === "ok") return 1;
    if (b.status === "pending") return 2;
    if (b.status === "unavailable") return 3;
    return 4;
  };
  const num = (b: AccountBalanceSnapshot): number => {
    const usd = parseUsdEquivalent(b, cnyPerUsd);
    if (usd !== null) return usd;
    if (b.amount === null) return Number.POSITIVE_INFINITY;
    const cleaned = b.amount.trim().replace(/^[$¥€]/, "").replace(/,/g, "");
    const parsed = Number(cleaned);
    return Number.isFinite(parsed) ? parsed : Number.POSITIVE_INFINITY;
  };
  return [...list].sort((a, b) => {
    const dr = rank(a) - rank(b);
    if (dr !== 0) return dr;
    if (rank(a) <= 1) {
      const aNum = num(a);
      const bNum = num(b);
      if (aNum !== bNum) return aNum < bNum ? -1 : 1;
    }
    return a.account_name.localeCompare(b.account_name, "zh-CN");
  });
}

function normalizeSiteKey(snap: AccountBalanceSnapshot): string {
  const key = snap.site_key?.trim();
  return key && key.length > 0 ? key : snap.account_id;
}

interface SiteBalanceGroup {
  siteKey: string;
  siteLabel: string;
  displayName: string;
  accounts: AccountBalanceSnapshot[];
  accountIds: Set<string>;
  representative: AccountBalanceSnapshot;
  isLow: boolean;
  tooltip: string;
}

function balanceScopeRank(scope: AccountBalanceSnapshot["scope"]): number {
  if (scope === "account") return 0;
  if (scope === "key") return 1;
  return 2;
}

function pickRepresentativeBalance(
  accounts: AccountBalanceSnapshot[],
  cnyPerUsd?: string | null,
): AccountBalanceSnapshot {
  const first = accounts[0] as AccountBalanceSnapshot;
  if (accounts.length === 1) return first;
  const okAccounts = accounts.filter((a) => a.status === "ok");
  if (okAccounts.length > 0) {
    const sorted = [...okAccounts].sort((a, b) => {
      if (a.is_low !== b.is_low) return a.is_low ? -1 : 1;
      const aUsd = parseUsdEquivalent(a, cnyPerUsd);
      const bUsd = parseUsdEquivalent(b, cnyPerUsd);
      const aNum = aUsd !== null ? aUsd : Number.POSITIVE_INFINITY;
      const bNum = bUsd !== null ? bUsd : Number.POSITIVE_INFINITY;
      if (aNum !== bNum) return aNum < bNum ? -1 : 1;
      const ds = balanceScopeRank(a.scope) - balanceScopeRank(b.scope);
      if (ds !== 0) return ds;
      return a.account_name.localeCompare(b.account_name, "zh-CN");
    });
    return sorted[0] as AccountBalanceSnapshot;
  }
  const nonOkRank = (status: AccountBalanceSnapshot["status"]): number => {
    if (status === "pending") return 0;
    if (status === "unlimited") return 1;
    return 2;
  };
  return [...accounts].sort((a, b) => {
    const dr = nonOkRank(a.status) - nonOkRank(b.status);
    if (dr !== 0) return dr;
    return a.account_name.localeCompare(b.account_name, "zh-CN");
  })[0] as AccountBalanceSnapshot;
}

function buildSiteTooltip(
  siteLabel: string,
  accounts: AccountBalanceSnapshot[],
  representative: AccountBalanceSnapshot,
): string {
  const parts: string[] = [siteLabel];
  if (accounts.length > 1) {
    const okTexts = new Set(
      accounts
        .filter((a) => a.status === "ok")
        .map((a) => formatBalanceText(a)),
    );
    if (okTexts.size > 1) {
      parts.push(
        accounts
          .map((a) => `${a.account_name} ${formatBalanceText(a)}`)
          .join(" / "),
      );
    } else {
      parts.push(accounts.map((a) => a.account_name).join(" / "));
    }
  } else if (representative.group_name) {
    parts.push(representative.group_name);
  }
  if (representative.scope === "account") parts.push("账户余额");
  else if (representative.scope === "key") parts.push("Key 余额");
  let latestFetch: number | null = null;
  for (const a of accounts) {
    if (a.fetched_at !== null && (latestFetch === null || a.fetched_at > latestFetch)) {
      latestFetch = a.fetched_at;
    }
  }
  if (latestFetch !== null) {
    parts.push(`更新于 ${formatRelative(latestFetch)}`);
  }
  if (representative.reason) parts.push(representative.reason);
  return parts.join(" · ");
}

function groupBalancesBySite(
  balances: AccountBalanceSnapshot[],
  cnyPerUsd?: string | null,
): SiteBalanceGroup[] {
  const buckets = new Map<string, AccountBalanceSnapshot[]>();
  for (const snap of balances) {
    const key = normalizeSiteKey(snap);
    const list = buckets.get(key);
    if (list) list.push(snap);
    else buckets.set(key, [snap]);
  }
  const groups: SiteBalanceGroup[] = [];
  for (const [siteKey, accounts] of buckets.entries()) {
    const first = accounts[0] as AccountBalanceSnapshot;
    const labelFromSnap = accounts
      .map((a) => a.site_label?.trim() ?? "")
      .find((s) => s.length > 0);
    const siteLabel =
      labelFromSnap ||
      first.site_key?.trim().replace(/^https?:\/\//i, "") ||
      first.account_name;
    const displayName =
      accounts.length > 1 ? siteLabel : first.account_name || siteLabel;
    const representative = pickRepresentativeBalance(accounts, cnyPerUsd);
    const isLow = accounts.some((a) => a.is_low);
    const accountIds = new Set(accounts.map((a) => a.account_id));
    groups.push({
      siteKey,
      siteLabel,
      displayName,
      accounts,
      accountIds,
      representative,
      isLow,
      tooltip: buildSiteTooltip(siteLabel, accounts, representative),
    });
  }
  const siteRank = (g: SiteBalanceGroup): number => {
    if (g.isLow) return 0;
    if (g.representative.status === "ok") return 1;
    if (g.representative.status === "pending") return 2;
    if (g.representative.status === "unavailable") return 3;
    return 4;
  };
  const siteUsd = (g: SiteBalanceGroup): number => {
    const usd = parseUsdEquivalent(g.representative, cnyPerUsd);
    if (usd !== null) return usd;
    return Number.POSITIVE_INFINITY;
  };
  return groups.sort((a, b) => {
    const dr = siteRank(a) - siteRank(b);
    if (dr !== 0) return dr;
    if (siteRank(a) <= 1) {
      const aUsd = siteUsd(a);
      const bUsd = siteUsd(b);
      if (aUsd !== bUsd) return aUsd < bUsd ? -1 : 1;
    }
    return a.displayName.localeCompare(b.displayName, "zh-CN");
  });
}

function formatBalanceText(snap: AccountBalanceSnapshot): string {
  if (snap.status === "pending") return "查询中";
  if (snap.status === "unlimited") return "不限额";
  if (snap.status === "unavailable" || !snap.amount) return "未获取";

  const raw = snap.amount.trim();
  if (/^[$¥€]/.test(raw)) return raw;

  const parsed = Number(raw.replace(/,/g, ""));
  const unit = snap.unit.trim().toUpperCase();
  const prefix = unit === "" || unit === "USD" ? "$" : unit === "CNY" ? "¥" : "";
  const suffix = prefix === "" && snap.unit.trim() ? ` ${snap.unit.trim()}` : "";

  if (!Number.isFinite(parsed)) return `${prefix}${raw}${suffix}`;

  let formatted: string;
  const abs = Math.abs(parsed);
  if (abs >= 1000) {
    formatted = abs.toLocaleString("en-US", {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    });
  } else if (abs >= 1 || abs === 0) {
    formatted = abs.toFixed(2);
  } else {
    formatted = abs.toFixed(4).replace(/(\.\d{2}\d*?)0+$/, "$1");
  }
  const sign = parsed < 0 ? "-" : "";
  return `${sign}${prefix}${formatted}${suffix}`;
}

function balanceTitle(snap: AccountBalanceSnapshot): string {
  const parts: string[] = [];
  if (snap.group_name) parts.push(snap.group_name);
  if (snap.scope === "account") parts.push("账户余额");
  else if (snap.scope === "key") parts.push("Key 余额");
  if (snap.used_amount) parts.push(`已用 ${snap.used_amount}`);
  if (snap.quota_limit) parts.push(`总额 ${snap.quota_limit}`);
  if (snap.fetched_at) parts.push(`更新于 ${formatRelative(snap.fetched_at)}`);
  if (snap.reason) parts.push(snap.reason);
  return parts.join(" · ");
}

function renderSeverityBadge(item: ProfitAuditFinding) {
  if (item.severity === "orange") {
    return <span className="badge profit-badge-orange">{item.badge}</span>;
  }
  const tone =
    item.severity === "danger"
      ? "danger"
      : item.severity === "warn"
        ? "warn"
        : "neutral";
  return <Badge tone={tone}>{item.badge}</Badge>;
}

function formatMarginPct(mg: number): string {
  const sign = mg > 0 ? "+" : "";
  return `${sign}${mg.toFixed(1)}%`;
}

function resolvePriceLines(item: ProfitAuditFinding): ProfitPriceLine[] {
  if (item.price_lines && item.price_lines.length > 0) {
    return item.price_lines;
  }
  return [
    {
      label: "",
      sell: item.sell_display || "—",
      cost: item.cost_display || "—",
      is_loss:
        item.kind === "loss" ||
        item.kind === "cache_loss" ||
        (item.margin_pct !== null && item.margin_pct < 0),
    },
  ];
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
  const [balancesRefreshing, setBalancesRefreshing] = useState(false);
  const [refreshingSites, setRefreshingSites] = useState<Set<string>>(
    () => new Set(),
  );
  const [balanceError, setBalanceError] = useState<string | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);

  const [thinThreshold, setThinThreshold] = useState<number>(10);
  const [balanceThreshold, setBalanceThreshold] = useState<number>(10);
  const [filter, setFilter] = useState<ProfitFilter>("loss_group");
  const [cacheOnly, setCacheOnly] = useState(false);
  const [viewMode, setViewMode] = useState<ViewMode>("flat");
  const [groupFilter, setGroupFilter] = useState("__all__");
  const [accountFilter, setAccountFilter] = useState("__all__");
  const [siteFilter, setSiteFilter] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [confirmItem, setConfirmItem] = useState<ProfitAuditFinding | null>(null);
  const [acting, setActing] = useState(false);

  const searchRef = useRef<HTMLInputElement>(null);
  const thinThresholdRef = useRef(thinThreshold);
  thinThresholdRef.current = thinThreshold;
  const balanceThresholdRef = useRef(balanceThreshold);
  balanceThresholdRef.current = balanceThreshold;
  const hasReportRef = useRef(false);
  hasReportRef.current = report !== null;
  const userPickedFilterRef = useRef(false);
  const activeInstanceRef = useRef<BalanceServerInstance | null>(null);
  const autoRefreshedPendingKeysRef = useRef<Set<string>>(new Set());
  const balanceSeqRef = useRef(0);
  const accountBalanceSeqRef = useRef<Map<string, number>>(new Map());
  const latestBalancesRef = useRef<AccountBalanceSnapshot[]>([]);
  latestBalancesRef.current = report?.account_balances ?? [];
  const balancesRefreshingRef = useRef(false);
  balancesRefreshingRef.current = balancesRefreshing;
  const requestSeqRef = useRef(0);
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const applyIncomingBalancesBatch = useCallback(
    (incomingBalances: AccountBalanceSnapshot[], startedSeq: number): number | null => {
      const instCheck = resolveServerInstance(
        activeInstanceRef.current,
        incomingBalances,
      );
      if (instCheck.status === "stale") {
        return null;
      }
      const instanceSwitched = instCheck.status === "switched";
      if (instanceSwitched) {
        activeInstanceRef.current = instCheck.next;
        accountBalanceSeqRef.current.clear();
        autoRefreshedPendingKeysRef.current.clear();
      }
      const threshold = balanceThresholdRef.current;
      const incomingById = new Map(
        incomingBalances.map((b) => [b.account_id, b]),
      );
      const currentById = new Map(
        latestBalancesRef.current.map((b) => [b.account_id, b]),
      );
      const acceptedIds = incomingBalances.filter((incoming) => {
        const existing = currentById.get(incoming.account_id);
        if (!existing) return false;
        const prevSeq = instanceSwitched
          ? 0
          : (accountBalanceSeqRef.current.get(incoming.account_id) ?? 0);
        return shouldAcceptIncomingBalance(existing, incoming, {
          startedSeq,
          prevSeq,
        });
      });
      setReport((prev) => {
        if (!prev) return prev;
        const rate = prev.cny_per_usd;
        // 仅合并报告中已有的已分组启用账号，避免未分组账号混入余额条。
        const merged = prev.account_balances.map((existing) => {
          const incoming = incomingById.get(existing.account_id);
          if (!incoming) {
            return applyBalanceThreshold(existing, threshold, rate);
          }
          const prevSeq = instanceSwitched
            ? 0
            : (accountBalanceSeqRef.current.get(existing.account_id) ?? 0);
          if (
            !shouldAcceptIncomingBalance(existing, incoming, {
              startedSeq,
              prevSeq,
            })
          ) {
            return applyBalanceThreshold(existing, threshold, rate);
          }
          return applyBalanceThreshold(incoming, threshold, rate);
        });
        const sorted = sortBalances(merged, rate);
        const lowCount = groupBalancesBySite(sorted, rate).filter(
          (s) => s.isLow,
        ).length;
        return {
          ...prev,
          account_balances: sorted,
          counts: { ...prev.counts, low_balance_count: lowCount },
        };
      });
      for (const b of acceptedIds) {
        accountBalanceSeqRef.current.set(b.account_id, startedSeq);
      }
      return acceptedIds.length;
    },
    [],
  );

  const refreshAllBalances = useCallback(
    async (options?: {
      silentSuccess?: boolean;
      isAuto?: boolean;
      pendingKeys?: string[];
    }) => {
      if (options?.isAuto && balancesRefreshingRef.current) return;
      const startedSeq = ++balanceSeqRef.current;
      const requestedThreshold = balanceThresholdRef.current;
      balancesRefreshingRef.current = true;
      setBalancesRefreshing(true);
      setBalanceError(null);
      try {
        const res = await api.refreshBalances(requestedThreshold);
        if (!mountedRef.current) return;
        const acceptedCount = applyIncomingBalancesBatch(
          res.balances,
          startedSeq,
        );
        if (acceptedCount === null) return;
        if (!options?.silentSuccess) {
          toast.success(`已刷新 ${acceptedCount} 个账号余额`);
        }
      } catch (cause) {
        if (!mountedRef.current) return;
        if (options?.pendingKeys) {
          for (const key of options.pendingKeys) {
            autoRefreshedPendingKeysRef.current.delete(key);
          }
        }
        const msg = cause instanceof Error ? cause.message : "刷新余额失败";
        setBalanceError(msg);
        if (!options?.silentSuccess) {
          toast.error(msg);
        }
      } finally {
        balancesRefreshingRef.current = false;
        if (mountedRef.current) {
          setBalancesRefreshing(false);
        }
      }
    },
    [applyIncomingBalancesBatch, toast],
  );

  const refreshSiteBalance = async (site: SiteBalanceGroup) => {
    if (balancesRefreshing || refreshingSites.has(site.siteKey)) return;
    const startedSeq = ++balanceSeqRef.current;
    setRefreshingSites((prev) => {
      const next = new Set(prev);
      next.add(site.siteKey);
      return next;
    });
    setBalanceError(null);
    try {
      const hasSiteKey = site.accounts.some((a) => Boolean(a.site_key?.trim()));
      const returnedBalances = hasSiteKey
        ? (
            await api.refreshBalances(
              balanceThresholdRef.current,
              site.siteKey,
            )
          ).balances
        : [
            await api.refreshAccountBalance(
              site.representative.account_id,
              balanceThresholdRef.current,
            ),
          ];
      if (!mountedRef.current) return;
      const acceptedCount = applyIncomingBalancesBatch(
        returnedBalances,
        startedSeq,
      );
      if (acceptedCount === null) return;
      const unavailableCount = returnedBalances.filter(
        (b) => site.accountIds.has(b.account_id) && b.status === "unavailable",
      ).length;
      if (site.accounts.length > 1) {
        toast.success(
          unavailableCount > 0
            ? `已更新「${site.displayName}」（${acceptedCount} 个账号，${unavailableCount} 个未获取）`
            : `已更新「${site.displayName}」（${acceptedCount} 个账号）`,
        );
      } else {
        toast.success(
          unavailableCount > 0
            ? `已更新「${site.displayName}」余额（未获取）`
            : `已更新「${site.displayName}」余额`,
        );
      }
    } catch (cause) {
      if (!mountedRef.current) return;
      toast.error(cause instanceof Error ? cause.message : "刷新余额失败");
    } finally {
      if (mountedRef.current) {
        setRefreshingSites((prev) => {
          const next = new Set(prev);
          next.delete(site.siteKey);
          return next;
        });
      }
    }
  };

  const load = useCallback(
    async (thinPct: number, balUsd: number) => {
      const seq = ++requestSeqRef.current;
      if (hasReportRef.current) setRefreshing(true);
      else setLoading(true);
      setLoadError(null);
      try {
        const next = await api.profitAudit(thinPct, balUsd);
        if (!mountedRef.current || seq !== requestSeqRef.current) return;
        const instCheck = resolveServerInstance(
          activeInstanceRef.current,
          next.account_balances,
        );
        const balanceResponseStale = instCheck.status === "stale";
        if (instCheck.status === "switched") {
          activeInstanceRef.current = instCheck.next;
          accountBalanceSeqRef.current.clear();
          autoRefreshedPendingKeysRef.current.clear();
        }
        const pendingKeysToRefresh: string[] = [];
        if (!balanceResponseStale) {
          const currentById = new Map(
            latestBalancesRef.current.map((b) => [b.account_id, b]),
          );
          for (const incoming of next.account_balances) {
            if (incoming.status !== "pending") continue;
            const existing = currentById.get(incoming.account_id);
            if (!shouldAutoRefreshPending(existing, incoming)) continue;
            const key = pendingAutoRefreshKey(incoming);
            if (!autoRefreshedPendingKeysRef.current.has(key)) {
              pendingKeysToRefresh.push(key);
            }
          }
        }
        setReport((prev) => {
          const rate = next.cny_per_usd;
          const prevById = new Map(
            (prev?.account_balances ?? []).map((b) => [b.account_id, b]),
          );
          const mergedBalances = sortBalances(
            next.account_balances.map((incoming) => {
              const existing = prevById.get(incoming.account_id);
              if (!existing) {
                return applyBalanceThreshold(incoming, balUsd, rate);
              }
              if (
                balanceResponseStale ||
                !shouldAcceptIncomingBalance(existing, incoming)
              ) {
                return applyBalanceThreshold(
                  {
                    ...existing,
                    account_name: incoming.account_name,
                    group_id: incoming.group_id,
                    group_name: incoming.group_name,
                  },
                  balUsd,
                  rate,
                );
              }
              return applyBalanceThreshold(incoming, balUsd, rate);
            }),
            rate,
          );
          const lowCount = groupBalancesBySite(mergedBalances, rate).filter(
            (s) => s.isLow,
          ).length;
          return {
            ...next,
            balance_threshold_usd: balUsd,
            account_balances: mergedBalances,
            counts: { ...next.counts, low_balance_count: lowCount },
          };
        });
        if (!userPickedFilterRef.current) {
          setFilter(pickInitialFilter(next));
          setCacheOnly(false);
        }
        if (pendingKeysToRefresh.length > 0 && !balancesRefreshingRef.current) {
          for (const key of pendingKeysToRefresh) {
            autoRefreshedPendingKeysRef.current.add(key);
          }
          void refreshAllBalances({
            silentSuccess: true,
            isAuto: true,
            pendingKeys: pendingKeysToRefresh,
          });
        }
      } catch (cause) {
        if (!mountedRef.current || seq !== requestSeqRef.current) return;
        setLoadError(cause instanceof Error ? cause.message : "加载失败");
      } finally {
        if (mountedRef.current && seq === requestSeqRef.current) {
          setLoading(false);
          setRefreshing(false);
        }
      }
    },
    [refreshAllBalances],
  );

  useEffect(() => {
    void load(thinThreshold, balanceThreshold);
  }, [load, thinThreshold, balanceThreshold, refreshTick]);

  // 快捷键 `/` 聚焦搜索框。
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "/" || event.metaKey || event.ctrlKey || event.altKey) {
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
    if (next !== "loss_group") setCacheOnly(false);
  };

  const resetSecondaryFilters = () => {
    setGroupFilter("__all__");
    setAccountFilter("__all__");
    setSiteFilter(null);
    setQuery("");
  };

  const handleRefreshDownstream = async () => {
    if (downstreamRefreshing) return;
    setDownstreamRefreshing(true);
    try {
      await api.refreshDownstreamPricing();
      toast.success("下游定价已刷新");
      await load(thinThresholdRef.current, balanceThresholdRef.current);
      refreshSoon();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "刷新下游失败");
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
          `已停用「${confirmItem.account_name}」的 ${confirmItem.model_name}`,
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
      await load(thinThresholdRef.current, balanceThresholdRef.current);
      refreshSoon();
    } catch (cause) {
      if (cause instanceof ApiError && cause.configConflict) {
        try {
          await api.accountModels(confirmItem.account_id);
        } catch {
          // 忽略辅助刷新失败
        }
        setConfirmItem(null);
        await load(thinThresholdRef.current, balanceThresholdRef.current);
        refreshSoon();
        toast.error("配置已变化，请核对最新状态后重试");
        return;
      }
      toast.error(cause instanceof Error ? cause.message : "操作失败");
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

  const balanceByAccount = useMemo(() => {
    const map = new Map<string, AccountBalanceSnapshot>();
    for (const snap of report?.account_balances ?? []) {
      map.set(snap.account_id, snap);
    }
    return map;
  }, [report?.account_balances]);

  const siteBalances = useMemo(
    () =>
      groupBalancesBySite(
        report?.account_balances ?? [],
        report?.cny_per_usd,
      ),
    [report?.account_balances, report?.cny_per_usd],
  );

  const activeSiteAccountIds = useMemo(() => {
    if (siteFilter === null) return null;
    const found = siteBalances.find((s) => s.siteKey === siteFilter);
    return found ? found.accountIds : null;
  }, [siteFilter, siteBalances]);

  useEffect(() => {
    if (
      siteFilter !== null &&
      !siteBalances.some((s) => s.siteKey === siteFilter)
    ) {
      setSiteFilter(null);
    }
  }, [siteFilter, siteBalances]);

  const tabCounts = useMemo(() => {
    const items = report?.items ?? [];
    let lossGroup = 0;
    let cacheLoss = 0;
    let unpriced = 0;
    let thinMargin = 0;
    let riskBlind = 0;
    for (const item of items) {
      if (isLossGroupItem(item)) lossGroup += 1;
      if (item.kind === "cache_loss") cacheLoss += 1;
      if (item.kind === "unpriced") unpriced += 1;
      if (isThinMarginItem(item)) thinMargin += 1;
      if (item.kind === "guardrail" || item.kind === "blind_spot") riskBlind += 1;
    }
    return {
      lossGroup,
      cacheLoss,
      unpriced,
      thinMargin,
      riskBlind,
      all: items.length,
    };
  }, [report?.items]);

  useEffect(() => {
    if (cacheOnly && tabCounts.cacheLoss === 0) {
      setCacheOnly(false);
    }
  }, [cacheOnly, tabCounts.cacheLoss]);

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
  }, [report?.items]);

  const accountOptions = useMemo(() => {
    const map = new Map<string, { name: string; count: number }>();
    for (const item of report?.items ?? []) {
      if (!item.account_id) continue;
      const cur = map.get(item.account_id);
      if (cur) cur.count += 1;
      else map.set(item.account_id, { name: item.account_name, count: 1 });
    }
    for (const b of report?.account_balances ?? []) {
      if (!map.has(b.account_id)) {
        map.set(b.account_id, { name: b.account_name, count: 0 });
      }
    }
    return Array.from(map.entries()).sort((a, b) =>
      a[1].name.localeCompare(b[1].name, "zh-CN"),
    );
  }, [report?.items, report?.account_balances]);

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
    return report.items.filter((item) => matchesFilter(item, filter, cacheOnly));
  }, [report, filter, cacheOnly]);

  const filteredItems = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return categoryItems.filter((item) => {
      if (groupFilter !== "__all__" && item.group_name !== groupFilter) {
        return false;
      }
      if (
        activeSiteAccountIds !== null &&
        !activeSiteAccountIds.has(item.account_id)
      ) {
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
  }, [categoryItems, groupFilter, activeSiteAccountIds, accountFilter, query]);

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
      if (isLossGroupItem(item)) bucket.lossCount += 1;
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
    siteFilter !== null ||
    query.trim() !== "";

  const lowBalanceCount = useMemo(
    () => siteBalances.filter((s) => s.isLow).length,
    [siteBalances],
  );

  const pricingNotice = !report || loadError
    ? "尚未取得最新结果"
    : !report.downstream_configured || !report.downstream_enabled
      ? "未核对下游价格"
      : report.downstream_stale || report.downstream_last_error
        ? "下游报价待更新"
        : report.counts.active_models_checked === 0
          ? "没有可核对的模型"
          : "";

  const summaryText = useMemo(() => {
    if (!report) return "检查中…";
    const parts: string[] = [];
    if (tabCounts.lossGroup > 0) parts.push(`${tabCounts.lossGroup} 项倒挂`);
    if (tabCounts.unpriced > 0) parts.push(`${tabCounts.unpriced} 项漏定价`);
    if (lowBalanceCount > 0) parts.push(`${lowBalanceCount} 个低余额`);
    if (parts.length > 0) return `需处理 ${parts.join(" · ")}`;
    if (pricingNotice) return pricingNotice;
    if (tabCounts.thinMargin > 0 || tabCounts.riskBlind > 0) {
      return `0 项倒挂 · 薄利 ${tabCounts.thinMargin} · 风控与盲区 ${tabCounts.riskBlind}`;
    }
    return "已核对的报价未发现倒挂";
  }, [report, tabCounts, lowBalanceCount, pricingNotice]);

  const derivedHealthStatus = useMemo<"critical" | "warning" | "healthy">(() => {
    if (!report) return "warning";
    const c = report.counts;
    if (
      tabCounts.lossGroup > 0 ||
      c.loss_count > 0 ||
      c.cache_loss_count > 0 ||
      tabCounts.unpriced > 0 ||
      c.unpriced_count > 0
    ) {
      return "critical";
    }
    if (
      tabCounts.thinMargin > 0 ||
      c.thin_margin_count > 0 ||
      tabCounts.riskBlind > 0 ||
      c.guardrail_count > 0 ||
      c.blind_spot_count > 0 ||
      Boolean(pricingNotice) ||
      lowBalanceCount > 0
    ) {
      return "warning";
    }
    return "healthy";
  }, [report, tabCounts, lowBalanceCount, pricingNotice]);

  const statusTone = `is-${derivedHealthStatus}`;

  const latestBalanceFetch = useMemo(() => {
    let max: number | null = null;
    for (const b of report?.account_balances ?? []) {
      if (b.fetched_at !== null && (max === null || b.fetched_at > max)) {
        max = b.fetched_at;
      }
    }
    return max;
  }, [report?.account_balances]);

  const renderActionButton = (item: ProfitAuditFinding) => {
    switch (item.action_kind) {
      case "stop_loss_model":
        return (
          <Button
            size="sm"
            variant="danger"
            onClick={() => handleRowAction(item)}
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
          ? "is-loss"
          : mg < (report?.thin_margin_threshold_pct ?? thinThreshold)
            ? "is-thin"
            : "is-ok";
    const lines = resolvePriceLines(item);
    const bal = item.account_id ? balanceByAccount.get(item.account_id) : undefined;
    const balSiteKey = bal ? normalizeSiteKey(bal) : null;
    const balBusy =
      bal !== undefined &&
      (balancesRefreshing ||
        (balSiteKey !== null && refreshingSites.has(balSiteKey)));

    return (
      <tr key={item.id} className={`profit-row sev-${item.severity}`}>
        <td>{renderSeverityBadge(item)}</td>
        {showGroupCol && (
          <td className="profit-group-cell">{item.group_name}</td>
        )}
        <td className="profit-model-cell">
          <div className="profit-model-head">
            <span className="mono profit-model-name">{item.model_name}</span>
            {item.cost_source === "manual" && (
              <span className="profit-inline-tag">手动价</span>
            )}
          </div>
          {item.upstream_model && item.upstream_model !== item.model_name && (
            <div className="profit-model-sub mono">{item.upstream_model}</div>
          )}
        </td>
        <td className="profit-account-cell">
          <div className="profit-account-head">
            <span className="profit-account-name">{item.account_name || "—"}</span>
            {item.account_auto_sync && (
              <span className="profit-inline-tag is-accent">托管</span>
            )}
          </div>
          {bal && (
            <div
              className={`profit-account-bal${
                bal.is_low
                  ? " is-low"
                  : bal.status === "pending"
                    ? " is-pending"
                    : bal.status === "ok"
                      ? ""
                      : " is-muted"
              }`}
              title={balanceTitle(bal)}
            >
              {bal.is_low && (
                <span className="profit-balance-dot is-low" aria-hidden="true" />
              )}
              {balBusy && bal.status === "pending" && (
                <span className="spinner spinner-sm" aria-hidden="true" />
              )}
              <span>{formatBalanceText(bal)}</span>
            </div>
          )}
        </td>
        <td className="profit-tip-cell">{item.short_tip || "—"}</td>
        <td>
          <div className="profit-price-lines">
            {lines.map((line, idx) => (
              <div
                key={`${line.label}-${idx}`}
                className={`profit-price-line${line.is_loss ? " is-loss" : ""}`}
              >
                <span className="profit-price-label" title={line.label}>
                  {line.label}
                </span>
                <span className="profit-price-sell">{line.sell || "—"}</span>
                <span className="profit-price-sep" aria-hidden="true">
                  /
                </span>
                <span className="profit-price-cost">{line.cost || "—"}</span>
              </div>
            ))}
          </div>
        </td>
        <td className={`num-r mono profit-mg ${mgCls}`}>
          {mg === null ? "—" : formatMarginPct(mg)}
        </td>
        <td className="num-r">{renderActionButton(item)}</td>
      </tr>
    );
  };

  if (loading && !report) {
    return (
      <div className="profit-page">
        <Skeleton rows={6} />
      </div>
    );
  }

  return (
    <div className="profit-page">
      {(loadError ||
        (report && (!report.downstream_configured || !report.downstream_enabled)) ||
        (report &&
          report.downstream_enabled &&
          (report.downstream_stale || report.downstream_last_error))) && (
        <div className="profit-alert-stack">
          {loadError && (
            <div className="callout callout-danger" role="alert">
              <span style={{ flex: 1 }}>加载失败：{loadError}</span>
              <Button
                size="sm"
                variant="secondary"
                onClick={() => void load(thinThreshold, balanceThreshold)}
              >
                重试
              </Button>
            </div>
          )}
          {report && (!report.downstream_configured || !report.downstream_enabled) && (
            <div className="callout callout-info" role="status">
              <span style={{ flex: 1 }}>
                未开启下游定价校验，暂不核对亏本、漏定价与毛利。
              </span>
              <Button
                size="sm"
                variant="secondary"
                onClick={() => navigate("settings")}
              >
                去设置
              </Button>
            </div>
          )}
          {report &&
            report.downstream_enabled &&
            (report.downstream_stale || report.downstream_last_error) && (
              <div className="callout callout-warn" role="alert">
                <span style={{ flex: 1 }}>
                  {report.downstream_last_error
                    ? `下游定价刷新失败：${report.downstream_last_error}`
                    : "下游定价已过期。"}
                </span>
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={downstreamRefreshing}
                  onClick={() => void handleRefreshDownstream()}
                >
                  {downstreamRefreshing ? "刷新中…" : "刷新下游"}
                </Button>
              </div>
            )}
        </div>
      )}

      {report && (
        <header className="profit-head">
          <div className="profit-head-main">
            <span className="profit-head-status">
              <span
                className={`profit-status-dot ${statusTone}`}
                aria-hidden="true"
              />
              {summaryText}
            </span>
            <span className="profit-head-meta tabular">
              <span>
                {report.counts.groups_checked} 组 ·{" "}
                {report.counts.accounts_checked} 账号 ·{" "}
                {report.counts.active_models_checked} 模型 · {report.counts.active_targets_checked} 线路 · 汇率{" "}
                {report.cny_per_usd}
              </span>
              {report.downstream_refreshed_at && (
                <span>
                  下游 {formatRelative(report.downstream_refreshed_at)}
                </span>
              )}
            </span>
          </div>
          <div className="profit-head-actions">
            <select
              className="select select-sm"
              aria-label="薄利阈值"
              value={thinThreshold}
              onChange={(event) => setThinThreshold(Number(event.target.value))}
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
                {downstreamRefreshing ? "刷新中…" : "刷新下游"}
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
              onClick={() => void load(thinThreshold, balanceThreshold)}
            >
              重新体检
            </Button>
          </div>
        </header>
      )}

      {report && (
        <section className="profit-balances" aria-label="上游账号余额">
          <div className="profit-balances-head">
            <div className="profit-balances-title">
              <span className="profit-section-label">上游余额</span>
              {lowBalanceCount > 0 && (
                <span className="profit-low-summary tabular">
                  <span className="profit-balance-dot is-low" aria-hidden="true" />
                  {lowBalanceCount} 个低于 ${balanceThreshold}
                </span>
              )}
              {latestBalanceFetch !== null && (
                <span className="profit-balances-meta">
                  更新于 {formatRelative(latestBalanceFetch)}
                </span>
              )}
              {balanceError && (
                <span className="profit-balance-error">{balanceError}</span>
              )}
            </div>
            <div className="profit-balances-actions">
              <select
                className="select select-sm"
                aria-label="低余额阈值"
                value={balanceThreshold}
                onChange={(event) =>
                  setBalanceThreshold(Number(event.target.value))
                }
              >
                {BALANCE_THRESHOLDS.map((t) => (
                  <option key={t} value={t}>
                    余额 &lt; ${t}
                  </option>
                ))}
              </select>
              <Button
                size="sm"
                variant="secondary"
                icon={
                  balancesRefreshing ? (
                    <span className="spinner spinner-sm" aria-hidden="true" />
                  ) : (
                    <IconRefresh size={13} />
                  )
                }
                disabled={balancesRefreshing}
                onClick={() => void refreshAllBalances()}
              >
                {balancesRefreshing ? "查询中…" : "刷新余额"}
              </Button>
            </div>
          </div>

          {siteBalances.length === 0 ? (
            <div className="profit-balance-empty">暂无已启用账号</div>
          ) : (
            <div className="profit-balance-grid">
              {siteBalances.map((site) => {
                const rep = site.representative;
                const busy =
                  balancesRefreshing || refreshingSites.has(site.siteKey);
                const selected = siteFilter === site.siteKey;
                const dotCls = site.isLow
                  ? "is-low"
                  : rep.status === "pending"
                    ? "is-pending"
                    : rep.status === "ok"
                      ? "is-ok"
                      : "";
                const valCls = site.isLow
                  ? "is-low"
                  : rep.status === "pending"
                    ? "is-pending"
                    : rep.status === "ok"
                      ? ""
                      : "is-muted";

                return (
                  <div
                    key={site.siteKey}
                    className={`profit-balance-item${site.isLow ? " is-low" : ""}${
                      selected ? " is-selected" : ""
                    }`}
                  >
                    <button
                      type="button"
                      className="profit-balance-select"
                      aria-pressed={selected}
                      title={site.tooltip || site.displayName}
                      onClick={() => {
                        const next =
                          siteFilter === site.siteKey ? null : site.siteKey;
                        setSiteFilter(next);
                        if (next !== null) setAccountFilter("__all__");
                      }}
                    >
                      <span className="profit-balance-ident">
                        <span
                          className={`profit-balance-dot ${dotCls}`}
                          aria-hidden="true"
                        />
                        <span className="profit-balance-name">
                          {site.displayName}
                        </span>
                        {site.accounts.length > 1 && (
                          <span className="profit-balance-count">
                            {site.accounts.length} 账号
                          </span>
                        )}
                      </span>
                      <span className={`profit-balance-val ${valCls}`}>
                        {busy && rep.status === "pending" && (
                          <span
                            className="spinner spinner-sm"
                            aria-hidden="true"
                          />
                        )}
                        {formatBalanceText(rep)}
                      </span>
                    </button>
                    <button
                      type="button"
                      className="profit-balance-refresh"
                      aria-label={`刷新 ${site.displayName} 余额`}
                      title={
                        site.accounts.length > 1
                          ? `刷新该网站下 ${site.accounts.length} 个账号余额`
                          : "刷新此账号余额"
                      }
                      disabled={busy}
                      onClick={() => void refreshSiteBalance(site)}
                    >
                      <IconRefresh
                        size={12}
                        className={busy ? "profit-spin" : undefined}
                      />
                    </button>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      )}

      {report && (
        <section aria-label="盈利体检明细">
          <div className="profit-toolbar">
            <div className="profit-tabs" role="tablist" aria-label="体检分类">
              {(
                [
                  ["loss_group", "倒挂亏本", tabCounts.lossGroup, "is-danger"],
                  ["unpriced", "漏定价", tabCounts.unpriced, "is-orange"],
                  ["thin_margin", "薄利", tabCounts.thinMargin, "is-warn"],
                  ["risk_blind", "风控与盲区", tabCounts.riskBlind, ""],
                  ["all", "全部", tabCounts.all, ""],
                ] as const
              ).map(([key, label, count, tone]) => (
                <button
                  key={key}
                  type="button"
                  role="tab"
                  aria-selected={filter === key}
                  className={`profit-tab${tone ? ` ${tone}` : ""}${
                    filter === key ? " is-active" : ""
                  }`}
                  onClick={() => chooseFilter(key)}
                >
                  {tone && count > 0 && (
                    <span
                      className={`profit-tab-dot ${tone}`}
                      aria-hidden="true"
                    />
                  )}
                  <span>{label}</span>
                  <span
                    className={`profit-tab-count${count > 0 ? " has-val" : ""}`}
                  >
                    {count}
                  </span>
                </button>
              ))}
              {tabCounts.cacheLoss > 0 && (
                <button
                  type="button"
                  aria-pressed={filter === "loss_group" && cacheOnly}
                  className={`profit-subchip${
                    filter === "loss_group" && cacheOnly ? " is-active" : ""
                  }`}
                  onClick={() => {
                    userPickedFilterRef.current = true;
                    if (filter === "loss_group" && cacheOnly) {
                      setCacheOnly(false);
                    } else {
                      setFilter("loss_group");
                      setCacheOnly(true);
                    }
                  }}
                >
                  <span>缓存倒挂</span>
                  <span className="tabular">{tabCounts.cacheLoss}</span>
                </button>
              )}
            </div>

            <div className="profit-filters">
              <Segmented
                size="sm"
                value={viewMode}
                options={VIEW_MODE_OPTIONS}
                onChange={setViewMode}
                label="视图"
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
                aria-label="筛选账号"
                value={accountFilter}
                onChange={(event) => {
                  const val = event.target.value;
                  setAccountFilter(val);
                  if (val !== "__all__") setSiteFilter(null);
                }}
              >
                <option value="__all__">全部账号</option>
                {accountOptions.map(([id, info]) => (
                  <option key={id} value={id}>
                    {info.count > 0 ? `${info.name} (${info.count})` : info.name}
                  </option>
                ))}
              </select>
              <div className="input-with-icon profit-search">
                <IconSearch size={14} />
                <input
                  ref={searchRef}
                  className="input input-sm"
                  placeholder="搜模型 / 账号 (/)"
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                />
              </div>
              {hasSecondaryFilter && (
                <>
                  <span className="profit-filter-count">
                    {filteredItems.length} / {categoryItems.length}
                  </span>
                  <Button
                    size="sm"
                    variant="ghost"
                    onClick={resetSecondaryFilters}
                  >
                    重置
                  </Button>
                </>
              )}
            </div>
          </div>

          {filteredItems.length === 0 ? (
            <div className="profit-empty">
              <EmptyState
                icon={<IconShield size={19} />}
                title={hasSecondaryFilter ? "无匹配结果" : pricingNotice || "暂无异常"}
                description={
                  report.counts.accounts_checked === 0
                    ? "没有已启用的分组账号。"
                    : hasSecondaryFilter
                      ? "调整筛选条件或重置。"
                      : pricingNotice
                        ? "当前数据不足以确认盈亏，请核对定价设置和模型状态。"
                        : "当前分类下没有需要处理的项。"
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
            </div>
          ) : (
            <div className="profit-table-wrap">
              <table className="profit-table">
                <thead>
                  <tr>
                    <th style={{ width: 98 }}>状态</th>
                    {viewMode === "flat" && (
                      <th style={{ width: 104 }}>分组</th>
                    )}
                    <th>模型名</th>
                    <th style={{ width: 156 }}>账号名</th>
                    <th>建议</th>
                    <th style={{ width: 228 }}>售价/成本</th>
                    <th className="num-r" style={{ width: 74 }}>
                      毛利
                    </th>
                    <th className="num-r" style={{ width: 76 }}>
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
                            <td colSpan={7}>
                              <div className="profit-group-head">
                                <span className="profit-group-title">
                                  {sec.groupName}
                                </span>
                                <span className="profit-group-meta tabular">
                                  {sec.items.length} 项
                                  {sec.lossCount > 0 && (
                                    <span className="profit-group-loss">
                                      {" "}
                                      · {sec.lossCount} 项倒挂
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
            ? "停用超价账号"
            : "停用亏本模型"
        }
        confirmLabel={
          acting
            ? "处理中…"
            : confirmItem?.action_kind === "disable_account"
              ? "停用账号"
              : "停用模型"
        }
        danger
        message={
          confirmItem ? (
            <span className="profit-confirm-body">
              <span className="profit-confirm-list">
                <span className="profit-confirm-row">
                  <span className="profit-confirm-k">状态</span>
                  <span className="profit-confirm-v">
                    {renderSeverityBadge(confirmItem)}
                  </span>
                </span>
                <span className="profit-confirm-row">
                  <span className="profit-confirm-k">分组</span>
                  <span className="profit-confirm-v">
                    {confirmItem.group_name}
                  </span>
                </span>
                <span className="profit-confirm-row">
                  <span className="profit-confirm-k">账号</span>
                  <span className="profit-confirm-v">
                    {confirmItem.account_name}
                  </span>
                </span>
                {confirmItem.action_kind === "stop_loss_model" && (
                  <span className="profit-confirm-row">
                    <span className="profit-confirm-k">模型</span>
                    <span className="profit-confirm-v mono">
                      {confirmItem.model_name}
                      {confirmItem.upstream_model !== confirmItem.model_name
                        ? ` (${confirmItem.upstream_model})`
                        : ""}
                    </span>
                  </span>
                )}
                <span className="profit-confirm-row">
                  <span className="profit-confirm-k">售价 / 成本</span>
                  <span className="profit-confirm-v mono">
                    {confirmItem.sell_display} / {confirmItem.cost_display}
                  </span>
                </span>
              </span>
              <span className="profit-confirm-note">
                {confirmItem.action_kind === "disable_account"
                  ? "停用后该账号不再参与调度。"
                  : "仅停用该账号下的此模型，其他模型不受影响。"}
              </span>
            </span>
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
