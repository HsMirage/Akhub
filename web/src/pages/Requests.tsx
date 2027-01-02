/** 请求记录：只有元数据，没有正文。 */
import { Fragment, useEffect, useMemo, useRef, useState } from "react";
import { api } from "../lib/api";
import { navigateTo } from "../lib/store";
import type { Data } from "../lib/store";
import {
  ENDPOINT_LABELS,
  ENDPOINT_PROTOCOLS,
  PROTOCOL_LABELS,
  TARGET_STATUS_LABELS,
  type AttemptRecord,
  type RequestFilters,
  type RequestRecord,
  type RequestStatus,
} from "../lib/types";
import {
  csvCell,
  formatAttemptOutcome,
  formatCacheShare,
  formatDeliveryPath,
  formatTokenSpeed,
  formatBytes,
  formatDuration,
  formatTime,
  formatTokenPair,
  outputUsageNote,
  routingFailure,
  statusTone,
} from "../lib/format";
import {
  Badge,
  Button,
  CopyButton,
  EmptyState,
  Field,
  InfoTip,
  Segmented,
  useToast,
} from "../components/ui";
import { ERROR_CODES, errorCodeInfo } from "../lib/error-codes";
import { IconChevronDown, IconDownload, IconInbox, IconX } from "../components/Icons";

type TimeRange = "1h" | "24h" | "7d" | "all";
type SortKey = "started_at" | "duration_ms" | "http_status";
type SortDir = "asc" | "desc";

interface RequestFilterForm {
  timeRange: TimeRange;
  groupId: string;
  logicalModel: string;
  /** 实际目标账号（对应 API 的 account_id）。 */
  accountId: string;
  targetId: string;
  httpStatus: string;
  upstreamModel: string;
  status: "" | RequestStatus;
  errorCode: string;
  requestId: string;
}

const STATUS_LABELS: Record<RequestStatus, string> = {
  ok: "成功",
  recovered: "重试后成功",
  failed: "失败（不含断开）",
  error: "全部异常（含断开）",
};
const PAGE_SIZES = [20, 50, 100];
const EMPTY_FILTERS: RequestFilterForm = {
  timeRange: "24h",
  groupId: "",
  logicalModel: "",
  accountId: "",
  upstreamModel: "",
  targetId: "",
  httpStatus: "",
  status: "",
  errorCode: "",
  requestId: "",
};
const RANGE_SECONDS: Record<Exclude<TimeRange, "all">, number> = {
  "1h": 60 * 60,
  "24h": 24 * 60 * 60,
  "7d": 7 * 24 * 60 * 60,
};

const QUICK_RANGES: { value: TimeRange; label: string }[] = [
  { value: "1h", label: "1h" },
  { value: "24h", label: "24h" },
  { value: "7d", label: "7天" },
  { value: "all", label: "全部" },
];

const REQUEST_COLUMN_COUNT = 11;

function toRequestFilters(form: RequestFilterForm): RequestFilters {
  const filters: RequestFilters = {};
  if (form.timeRange !== "all") {
    const until = Math.floor(Date.now() / 1000);
    filters.since = until - RANGE_SECONDS[form.timeRange];
    filters.until = until;
  }
  if (form.groupId) filters.group_id = form.groupId;
  if (form.logicalModel) filters.logical_model = form.logicalModel;
  if (form.accountId) filters.account_id = form.accountId;
  if (form.upstreamModel.trim()) filters.upstream_model = form.upstreamModel.trim();
  if (form.targetId.trim()) filters.target_id = form.targetId.trim();
  if (form.httpStatus.trim()) filters.http_status = Number(form.httpStatus);
  if (form.status) filters.status = form.status;
  if (form.errorCode.trim()) filters.error_code = form.errorCode.trim();
  if (form.requestId.trim()) filters.request_id = form.requestId.trim();
  return filters;
}

/** 上游没上报用量时的提示：说清"是没人报"，而不是"没记录"。 */
const USAGE_MISSING_HINT = "上游未上报用量，不作估算。";

/** 命中前缀缓存的那部分 Token（§11.6）。上游一项都没报时返回 null，不写 0。 */
function formatCacheTokens(
  read: number | null,
  write: number | null,
): string | null {
  const parts: string[] = [];
  if (read !== null) parts.push(`缓存读 ${read.toLocaleString()}`);
  if (write !== null) parts.push(`缓存写 ${write.toLocaleString()}`);
  return parts.length === 0 ? null : parts.join(" · ");
}

/**
 * 首字延迟：**非流式请求没有"首字"这件事**（§6.6）。
 *
 * 流式请求一个字节都没发出去时写"未到达"是诚实的；但非流式请求的
 * `first_token_ms` 本来就该是 null，把它也写成"未到达"会让人以为这次请求
 * 卡住了。两者必须在界面上分开说。
 */
function formatFirstToken(ms: number | null, streaming: boolean): string {
  if (!streaming) return "非流";
  return ms === null ? "未到达" : `${(ms / 1000).toFixed(1)}s`;
}

function attemptOutcomeTone(
  outcome: string,
): "success" | "danger" | "warn" | "neutral" {
  switch (outcome) {
    case "ok":
      return "success";
    case "failed":
    case "access_denied":
    case "credential_denied":
    case "group_denied":
    case "model_denied":
    case "region_denied":
    case "quota_exhausted":
      return "danger";
    // 上游拒了但责任不在请求上：这不是"网关失败"，用 warn 区分（§13.7）。
    case "client_gone":
    case "opaque_rejection":
    case "history_rejected":
    case "history_unreadable":
    case "stream_required":
    case "modality_rejected":
    case "rate_limited":
    case "content_filtered":
    case "session_unroutable":
    case "effort_exhausted":
    case "effort_retry":
    case "missing_endpoint":
      return "warn";
    default:
      return "neutral";
  }
}

/** 默认主推理端点：列表行里入口协议本身已足够表达，不必再重复拼端点名。 */
const PRIMARY_ENDPOINTS = new Set([
  "chat_completions",
  "responses",
  "messages",
  "gemini_generate_content",
  "gemini_stream_generate_content",
]);

/** 请求入口协议与实际上游端点是否同一个协议。 */
function sameProtocol(protocol: string, endpoint: string): boolean {
  return ENDPOINT_PROTOCOLS[endpoint] === protocol;
}

function statusLabel(status: string | null): string {
  if (!status) return "—";
  return (TARGET_STATUS_LABELS as Record<string, string>)[status] ?? status;
}

function formFromParams(initialParams?: URLSearchParams): RequestFilterForm {
  const next: RequestFilterForm = { ...EMPTY_FILTERS };
  if (!initialParams) return next;
  const requestId = initialParams.get("request_id");
  if (requestId) next.requestId = requestId;
  const status = initialParams.get("status");
  if (status && Object.hasOwn(STATUS_LABELS, status)) next.status = status as RequestStatus;
  const groupId = initialParams.get("group_id");
  if (groupId) next.groupId = groupId;
  const accountId = initialParams.get("account");
  if (accountId) next.accountId = accountId;
  const model = initialParams.get("logical_model");
  if (model) next.logicalModel = model;
  next.targetId = initialParams.get("target_id") ?? "";
  next.upstreamModel = initialParams.get("upstream_model") ?? "";
  const httpStatus = initialParams.get("http_status");
  if (httpStatus && /^[1-5]\d{2}$/.test(httpStatus)) next.httpStatus = httpStatus;
  const errorCode = initialParams.get("error_code");
  if (errorCode) next.errorCode = errorCode;
  const range = initialParams.get("range");
  next.timeRange = QUICK_RANGES.find((r) => r.value === range)?.value ?? (requestId ? "all" : "24h");
  return next;
}

function sortFromParams(params?: URLSearchParams): { key: SortKey; dir: SortDir } {
  const key = params?.get("sort_by");
  return {
    key: key === "duration_ms" || key === "http_status" ? key : "started_at",
    dir: params?.get("sort_dir") === "asc" ? "asc" : "desc",
  };
}

function needsMoreFilters(form: RequestFilterForm) {
  return Boolean(form.targetId || form.httpStatus || form.upstreamModel || form.errorCode || form.requestId);
}

export function Requests({
  data,
  refreshTick = 0,
  initialParams,
}: {
  data: Data;
  refresh: () => Promise<unknown>;
  refreshTick?: number;
  /** 从概览/调度视图跳转过来时携带的预置筛选条件。 */
  initialParams?: URLSearchParams;
}) {
  const toast = useToast();
  const [filters, setFilters] = useState<RequestFilterForm>(() => formFromParams(initialParams));
  const [applied, setApplied] = useState(filters);
  // 只保留相对时段，每次刷新重新计算起止时间。
  const appliedFilters = useMemo(() => toRequestFilters(applied), [applied, refreshTick]);
  const [moreFiltersOpen, setMoreFiltersOpen] = useState(() => needsMoreFilters(filters));
  const [queryError, setQueryError] = useState<string | null>(null);
  // 请求记录不再进全局刷新（它对其他页面毫无用处，却是全量刷新里最贵的一项），
  // 所以这里从空开始，由下面的 effect 按当前筛选与页码拉取。
  const [records, setRecords] = useState<RequestRecord[]>([]);
  const [total, setTotal] = useState(0);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(50);
  const [loading, setLoading] = useState(true);
  const [expandedRequestIds, setExpandedRequestIds] = useState<Set<string>>(
    () => new Set(),
  );
  const [sort, setSort] = useState(() => sortFromParams(initialParams));
  const [pageInput, setPageInput] = useState("1");
  /** 查询条件指纹：只有筛选/翻页变化才清空展开行，后台刷新不打扰阅读。 */
  const lastQueryKey = useRef("");
  const firstParamsMount = useRef(true);

  const logicalModels = useMemo(
    () =>
      Array.from(new Set(data.models.map((model) => model.name))).sort((left, right) =>
        left.localeCompare(right),
      ),
    [data.models],
  );
  const upstreamModels = useMemo(
    () =>
      Array.from(new Set(data.targets.map((target) => target.upstream_model))).sort(
        (left, right) => left.localeCompare(right),
      ),
    [data.targets],
  );

  // 同页再次收到新 URL 参数时同步更新（跳过首次挂载，彻底消除双次拉取）。
  useEffect(() => {
    if (firstParamsMount.current) {
      firstParamsMount.current = false;
      return;
    }
    if (!initialParams) return;
    const next = formFromParams(initialParams);
    setFilters(next);
    setPage(1);
    setApplied(next);
    setSort(sortFromParams(initialParams));
    setMoreFiltersOpen(needsMoreFilters(next));
  }, [initialParams]);

  useEffect(() => {
    let active = true;
    setLoading(true);
    void api
      .requests({
        ...appliedFilters,
        sort_by: sort.key,
        sort_dir: sort.dir,
        limit: pageSize,
        offset: (page - 1) * pageSize,
      })
      .then((result) => {
        if (!active) return;
        const lastPage = Math.max(1, Math.ceil(result.total / pageSize));
        setTotal(result.total);
        if (page > lastPage) {
          setPage(lastPage);
          return;
        }
        setRecords(result.data);
        setQueryError(null);
        const queryKey = JSON.stringify([applied, sort, page, pageSize]);
        if (lastQueryKey.current !== queryKey) {
          lastQueryKey.current = queryKey;
          setExpandedRequestIds(new Set());
        }
      })
      .catch((cause: unknown) => {
        if (!active) return;
        setRecords([]);
        setTotal(0);
        setQueryError(cause instanceof Error ? cause.message : "查询请求记录失败");
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [appliedFilters, applied, page, pageSize, sort]);

  useEffect(() => {
    setPageInput(String(page));
  }, [page]);

  // 把筛选条件写回 hash（replaceState 不触发 hashchange，不会造成循环）：
  // 刷新页面或分享链接后仍能回到同一批筛选结果。
  useEffect(() => {
    const params = new URLSearchParams();
    for (const [key, value] of Object.entries(appliedFilters)) {
      if (key !== "since" && key !== "until") {
        params.set(key === "account_id" ? "account" : key, String(value));
      }
    }
    if (applied.timeRange !== "24h" || applied.requestId) params.set("range", applied.timeRange);
    if (sort.key !== "started_at") params.set("sort_by", sort.key);
    if (sort.dir !== "desc") params.set("sort_dir", sort.dir);
    const query = params.toString();
    const nextHash = `#/requests${query ? `?${query}` : ""}`;
    if (window.location.hash !== nextHash) {
      window.history.replaceState(null, "", nextHash);
    }
  }, [appliedFilters, applied, sort]);

  const totalPages = Math.max(1, Math.ceil(total / pageSize));
  const hasFilters = Object.keys(appliedFilters).length > 0;
  const isDefault = Object.entries(EMPTY_FILTERS).every(([key, value]) =>
    filters[key as keyof RequestFilterForm] === value && applied[key as keyof RequestFilterForm] === value,
  ) && sort.key === "started_at" && sort.dir === "desc";

  const updateFilter = <K extends keyof RequestFilterForm>(
    key: K,
    value: RequestFilterForm[K],
  ) => {
    setFilters((current) => ({ ...current, [key]: value }));
  };

  /** 下拉类筛选项改动立即查询，与其它页面保持一致的响应节奏。 */
  const applySelectFilter = <K extends keyof RequestFilterForm>(
    key: K,
    value: RequestFilterForm[K],
  ) => {
    updateFilter(key, value);
    setPage(1);
    setApplied({ ...applied, [key]: value });
  };

  const query = () => {
    setPage(1);
    setApplied({ ...filters });
  };

  const reset = () => {
    const next: RequestFilterForm = { ...EMPTY_FILTERS };
    setFilters(next);
    setPage(1);
    setApplied(next);
    setSort(sortFromParams());
  };

  const removeFilter = (key: keyof RequestFilterForm) => {
    setFilters({ ...filters, [key]: EMPTY_FILTERS[key] });
    setPage(1);
    setApplied({ ...applied, [key]: EMPTY_FILTERS[key] });
  };

  const accountNames = useMemo(
    () => new Map(data.accounts.map((account) => [account.id, account.name])),
    [data.accounts],
  );
  const groupNames = useMemo(
    () => new Map(data.groups.map((group) => [group.id, group.name])),
    [data.groups],
  );

  const accountName = (id: string | null) =>
    id ? (accountNames.get(id) ?? id) : "—";

  /** 分组名。记录只带 group_id，认人要靠 data.groups；分组已删就退回 id。 */
  const groupName = (id: string | null) =>
    id ? (groupNames.get(id) ?? id) : "—";

  const quickSelectRange = (range: TimeRange) => {
    applySelectFilter("timeRange", range);
  };

  /**
   * 尝试明细里的「目标」：显示上游账号名，不是内部 ULID。
   *
   * account_id 形如 acc_01J…，管理员读完也认不出是谁；只有账号已经删除、
   * 或这条老记录根本没留下账号时，才退回上游模型名（§6.6）。
   */
  const attemptTarget = (attempt: AttemptRecord) =>
    attempt.account_id ? accountName(attempt.account_id) : (attempt.upstream_model ?? "—");

  const toggleExpanded = (requestId: string) => {
    setExpandedRequestIds((current) => {
      const next = new Set(current);
      if (next.has(requestId)) {
        next.delete(requestId);
      } else {
        next.add(requestId);
      }
      return next;
    });
  };

  const toggleSort = (key: SortKey) => {
    setPage(1);
    setSort((current) =>
      current.key === key
        ? { key, dir: current.dir === "asc" ? "desc" : "asc" }
        : { key, dir: "desc" },
    );
  };

  const exportCsv = () => {
    const header = [
      "开始时间 (UTC)",
      "请求ID",
      "下游模型名",
      "接口",
      "分组",
      "协议",
      "流式",
      "上游账号",
      "上游模型名",
      "请求体积",
      "输入Token",
      "输出Token",
      // 缓存读写是可单独计费的一档用量，导出里必须有它，否则对账对不上（§11.6）。
      "缓存读Token",
      "缓存写Token",
      // 上游未上报时留空，并在错误码列同时出现 client_gone 之类的结局标识（§18.1）。
      "首字ms",
      "耗时ms",
      "缓存读取占比(0-1)",
      "持续输出(Token/秒)",
      "全程平均(Token/秒)",
      "重试后成功",
      "有效倍率",
      "有效按次单价",
      "状态码",
      "错误码",
      "排查分类",
      "降级",
      "首次投递账号",
      "目标尝试次数",
      "档位重发次数",
      "上游状态码",
      "最后尝试结果",
      "逐次投递结果",
      "命中会话绑定",
      "沿用绑定账号",
      "原绑定失效后重选",
    ];
    const rows = records.map((record) => [
      new Date(record.started_at * 1000).toISOString(),
      record.request_id,
      record.logical_model ?? "",
      record.endpoint ?? "",
      groupName(record.group_id),
      PROTOCOL_LABELS[record.protocol] ?? record.protocol,
      record.streaming ? "是" : "否",
      accountName(record.account_id),
      record.upstream_model ?? "",
      record.request_bytes,
      record.input_tokens ?? "",
      record.output_tokens ?? "",
      record.cache_read_tokens ?? "",
      record.cache_write_tokens ?? "",
      record.first_token_ms ?? "",
      record.duration_ms,
      record.cache_hit ?? "",
      record.stream_tps ?? "",
      record.output_tps ?? "",
      record.recovered ? "是" : "否",
      record.effective_multiplier ?? "",
      record.effective_call_price ?? "",
      record.http_status,
      record.error_code ?? "",
      routingFailure(record)?.label ?? errorCodeInfo(record.error_code)?.label ?? "",
      record.degraded ?? "",
      record.attempts_detail[0]?.account_id ? accountName(record.attempts_detail[0].account_id) : "",
      record.attempts,
      record.effort_retries,
      record.upstream_status ?? "",
      record.attempts_detail.at(-1)?.outcome ?? "",
      formatDeliveryPath(record.attempts_detail),
      record.sticky_hit ? "是" : "否",
      record.sticky_kept == null ? "" : record.sticky_kept ? "是" : "否",
      record.attempts === 0 || record.selected_layer == null ? "" : !record.sticky_hit && record.sticky_freshness != null ? "是" : "否",
    ]);
    const csv = [header, ...rows]
      .map((row) => row.map(csvCell).join(","))
      .join("\r\n");
    const blob = new Blob(["\ufeff" + csv], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `akhub-requests-page${page}.csv`;
    anchor.click();
    URL.revokeObjectURL(url);
    toast.success("已导出当前页记录");
  };

  const chips: { label: string; clear: () => void }[] = [];
  if (appliedFilters.request_id) {
    chips.push({
      label: `请求 ID：${appliedFilters.request_id}`,
      clear: () => removeFilter("requestId"),
    });
  }
  if (appliedFilters.status) {
    chips.push({
      label: `状态：${STATUS_LABELS[appliedFilters.status]}`,
      clear: () => removeFilter("status"),
    });
  }
  if (appliedFilters.logical_model) {
    chips.push({
      label: `下游模型名：${appliedFilters.logical_model}`,
      clear: () => removeFilter("logicalModel"),
    });
  }
  if (appliedFilters.account_id) {
    chips.push({
      label: `账号：${accountName(appliedFilters.account_id)}`,
      clear: () => removeFilter("accountId"),
    });
  }
  if (appliedFilters.group_id) {
    chips.push({ label: `分组：${groupName(appliedFilters.group_id)}`, clear: () => removeFilter("groupId") });
  }
  if (appliedFilters.target_id) {
    chips.push({ label: `目标 ID：${appliedFilters.target_id}`, clear: () => removeFilter("targetId") });
  }
  if (appliedFilters.upstream_model) {
    chips.push({ label: `上游模型名：${appliedFilters.upstream_model}`, clear: () => removeFilter("upstreamModel") });
  }
  if (appliedFilters.http_status) {
    chips.push({ label: `HTTP ${appliedFilters.http_status}`, clear: () => removeFilter("httpStatus") });
  }
  if (appliedFilters.error_code) {
    chips.push({
      label: `错误码：${appliedFilters.error_code}`,
      clear: () => removeFilter("errorCode"),
    });
  }
  if (appliedFilters.since !== undefined && applied.timeRange !== "24h") {
    chips.push({
      label:
        applied.timeRange === "1h"
          ? "时间：近 1 小时"
          : "时间：近 7 天",
      clear: () => removeFilter("timeRange"),
    });
  }

  const retentionText =
    data.settings.retention_days === 0
      ? "当前不保存新记录"
      : `保留 ${data.settings.retention_days} 天`;

  return (
    <section className="section request-page">
      <header className="section-head">
        <span className="section-desc">{retentionText}</span>
        <div className="section-actions">
          <Segmented
            size="sm"
            value={filters.timeRange}
            options={QUICK_RANGES}
            onChange={quickSelectRange}
            label="快捷时间范围"
            disabled={loading}
          />
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setMoreFiltersOpen((open) => !open)}
          >
            {moreFiltersOpen ? "收起更多筛选" : "更多筛选"}
          </Button>
        </div>
      </header>
      <form
        className="table-filters request-filters"
        onSubmit={(event) => {
          event.preventDefault();
          query();
        }}
      >
        <div className="table-filter-fields">
          <Field label="分组">
            {(id) => (
              <select
                id={id}
                className="select"
                value={filters.groupId}
                onChange={(event) => applySelectFilter("groupId", event.target.value)}
              >
                <option value="">全部分组</option>
                {data.groups.map((group) => (
                  <option key={group.id} value={group.id}>
                    {group.name}
                  </option>
                ))}
              </select>
            )}
          </Field>
          <Field label="下游模型名">
            {(id) => (
              <select
                id={id}
                className="select"
                value={filters.logicalModel}
                onChange={(event) => applySelectFilter("logicalModel", event.target.value)}
              >
                <option value="">全部模型</option>
                {filters.logicalModel && !logicalModels.includes(filters.logicalModel) && (
                  <option value={filters.logicalModel}>{filters.logicalModel}</option>
                )}
                {logicalModels.map((model) => (
                  <option key={model} value={model}>
                    {model}
                  </option>
                ))}
              </select>
            )}
          </Field>
          <Field label="上游账号">
            {(id) => (
              <select
                id={id}
                className="select"
                value={filters.accountId}
                onChange={(event) => applySelectFilter("accountId", event.target.value)}
              >
                <option value="">全部账号</option>
                {data.accounts.map((account) => (
                  <option key={account.id} value={account.id}>
                    {account.name}
                  </option>
                ))}
              </select>
            )}
          </Field>
          <Field label="状态">
            {(id) => (
              <select
                id={id}
                className="select"
                value={filters.status}
                onChange={(event) =>
                  applySelectFilter("status", event.target.value as RequestFilterForm["status"])
                }
              >
                <option value="">全部</option>
                {Object.entries(STATUS_LABELS).map(([value, label]) => (
                  <option key={value} value={value}>{label}</option>
                ))}
              </select>
            )}
          </Field>
          {moreFiltersOpen && (
            <>
              <Field label="HTTP 状态码">
                {(id) => (
                  <input id={id} className="input mono" inputMode="numeric" pattern="[1-5][0-9]{2}"
                    title="输入 100 到 599 之间的三位数字" placeholder="例如 503" maxLength={3}
                    value={filters.httpStatus} onChange={(event) => updateFilter("httpStatus", event.target.value)} />
                )}
              </Field>
              <Field label="目标 ID">
                {(id) => (
                  <input id={id} className="input mono" placeholder="完整目标 ID"
                    value={filters.targetId} onChange={(event) => updateFilter("targetId", event.target.value)} />
                )}
              </Field>
              <Field label="上游模型名">
                {(id) => (
                  <>
                    <input
                      id={id}
                      className="input mono"
                      list="request-upstream-models"
                      value={filters.upstreamModel}
                      placeholder="输入完整上游模型名"
                      onChange={(event) => updateFilter("upstreamModel", event.target.value)}
                    />
                    <datalist id="request-upstream-models">
                      {upstreamModels.map((model) => (
                        <option key={model} value={model} />
                      ))}
                    </datalist>
                  </>
                )}
              </Field>
              <Field label="错误码">
                {(id) => (
                  <select
                    id={id}
                    className="select"
                    value={filters.errorCode}
                    onChange={(event) => applySelectFilter("errorCode", event.target.value)}
                  >
                    <option value="">全部</option>
                    {ERROR_CODES.map((code) => (
                      <option key={code} value={code}>
                        {errorCodeInfo(code)?.label ?? code}（{code}）
                      </option>
                    ))}
                  </select>
                )}
              </Field>
              <Field label="请求 ID">
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    value={filters.requestId}
                    placeholder="完整请求 ID"
                    onChange={(event) => updateFilter("requestId", event.target.value)}
                  />
                )}
              </Field>
            </>
          )}
        </div>
        <div className="table-filter-actions">
          {moreFiltersOpen && (
            <Button type="submit" variant="primary" disabled={loading}>
              查询
            </Button>
          )}
          <Button
            type="button"
            onClick={reset}
            disabled={isDefault}
          >
            重置
          </Button>
        </div>
      </form>

      {chips.length > 0 && (
        <div className="chip-list" aria-label="当前筛选条件">
          {chips.map((chip) => (
            <span key={chip.label} className="chip">
              {chip.label}
              <button
                type="button"
                aria-label={`清除筛选：${chip.label}`}
                onClick={chip.clear}
              >
                <IconX size={12} />
              </button>
            </span>
          ))}

        </div>
      )}

      <div className="table-toolbar">
        <span className="text-faint">
          共 {total.toLocaleString()} 条 · 第 {page}/{totalPages} 页
          {records.length > 1 && " · 表头排序适用于全部结果"}
        </span>
        <div className="row" style={{ gap: 8 }}>
          <Button size="sm" icon={<IconDownload size={13} />} onClick={exportCsv} disabled={loading || records.length === 0}>
            导出当前页
          </Button>
        </div>
      </div>

      {queryError ? (
        <div className="callout callout-warn" role="alert">
          {queryError}
          <Button size="sm" onClick={() => setApplied({ ...applied })}>重新查询</Button>
        </div>
      ) : records.length === 0 ? (
        <EmptyState
          icon={<IconInbox size={19} />}
          title={loading ? "查询中…" : hasFilters ? "无匹配记录" : "无请求记录"}
          description={
            loading
              ? "正在加载数据。"
              : !hasFilters
                ? "使用分组 Key 调用后会显示记录。"
                : "调整筛选条件或点击重置。"
          }
          action={
            hasFilters ? (
              <Button variant="secondary" onClick={reset}>
                重置筛选
              </Button>
            ) : undefined
          }
        />
      ) : (
        <div className="table-wrap">
          <table className="data request-table">
            <thead>
              <tr>
                <th aria-sort={sort.key === "started_at" ? (sort.dir === "asc" ? "ascending" : "descending") : "none"}>
                  <button type="button" className="th-sort" onClick={() => toggleSort("started_at")}>
                    时间 / 请求 ID {sort.key === "started_at" ? (sort.dir === "asc" ? "↑" : "↓") : ""}
                  </button>
                </th>
                <th aria-sort={sort.key === "http_status" ? (sort.dir === "asc" ? "ascending" : "descending") : "none"}>
                  <button type="button" className="th-sort" onClick={() => toggleSort("http_status")}>
                    状态 {sort.key === "http_status" ? (sort.dir === "asc" ? "↑" : "↓") : ""}
                  </button>
                </th>
                <th>下游模型名</th>
                <th>分组</th>
                <th>实际目标</th>
                <th>体积</th>
                <th title="输入 / 输出；下面一行是缓存读 / 写（上游没上报就留空）">Token</th>
                <th title="末次投递到首个有效内容的时间。非流式没有首字，流式未收到内容时显示「未到达」。">首字</th>
                <th aria-sort={sort.key === "duration_ms" ? (sort.dir === "asc" ? "ascending" : "descending") : "none"}>
                  <button type="button" className="th-sort" onClick={() => toggleSort("duration_ms")}>
                    耗时 {sort.key === "duration_ms" ? (sort.dir === "asc" ? "↑" : "↓") : ""}
                  </button>
                </th>
                <th>调度</th>
                <th>倍率 / 单价</th>
              </tr>
            </thead>
            <tbody>
              {records.map((record) => {
                const expanded = expandedRequestIds.has(record.request_id);
                const failure = routingFailure(record);
                const info = errorCodeInfo(record.error_code);
                const errorLabel = failure?.label ?? info?.label ?? record.error_code;
                const errorHint = failure?.detail ?? info?.hint;
                const filterLabels = expanded ? record.filter_summary?.split(",") : undefined;
                const filterDetails = expanded ? record.filter_details?.split("；")
                  .filter((part) => !filterLabels?.includes(part)).join("；") : null;
                const cacheTokens = formatCacheTokens(
                  record.cache_read_tokens,
                  record.cache_write_tokens,
                );
                const notDispatched = record.attempts === 0 && record.attempts_detail.length === 0 &&
                  record.upstream_status === null;
                const retriedEndpoint = record.attempts_detail.some((step, i, steps) =>
                  step.outcome === "missing_endpoint" && step.target_id != null &&
                  step.target_id === steps[i + 1]?.target_id && step.endpoint !== steps[i + 1]?.endpoint,
                );
                const noUsageExpected = notDispatched && record.input_tokens === null &&
                  record.output_tokens === null && !cacheTokens;
                return (
                  <Fragment key={record.request_id}>
                    <tr
                      className={`request-row${record.degraded !== null ? " row-degraded" : ""}`}
                      tabIndex={0}
                      aria-expanded={expanded}
                      onClick={(event) => {
                        // 行内按钮、链接和渲染到 body 的浮层各自处理点击。
                        const target = event.target;
                        if (!(target instanceof Element) || !event.currentTarget.contains(target) ||
                            target.closest("button, a, input, select, textarea, [role='button']")) return;
                        // 用户正在选中文本（例如复制请求 ID）时不要触发展开。
                        if (window.getSelection()?.toString()) return;
                        toggleExpanded(record.request_id);
                      }}
                      onKeyDown={(event) => {
                        if (event.currentTarget !== event.target) return;
                        if (event.key === "Enter" || event.key === " ") {
                          event.preventDefault();
                          toggleExpanded(record.request_id);
                        }
                      }}
                    >
                      <td className="cell-dim" style={{ whiteSpace: "nowrap" }}>
                        <span className="row" style={{ gap: 8 }}>
                          <Button
                            size="sm"
                            variant="ghost"
                            className={`request-expand-button${expanded ? " is-open" : ""}`}
                            aria-label={expanded ? "收起尝试明细" : "展开尝试明细"}
                            onClick={(event) => {
                              event.stopPropagation();
                              toggleExpanded(record.request_id);
                            }}
                          >
                            <IconChevronDown size={13} className="request-expand-chevron" />
                          </Button>
                          <span>
                            {formatTime(record.started_at)}
                            <span className="row" style={{ gap: 4, marginTop: 2 }}>
                              <span
                                className="mono text-faint request-id"
                                title={record.request_id}
                              >
                                {record.request_id}
                              </span>
                              <span onClick={(event) => event.stopPropagation()}>
                                <CopyButton
                                  value={record.request_id}
                                  iconOnly
                                  label="复制请求 ID"
                                />
                              </span>
                            </span>
                          </span>
                        </span>
                      </td>
                      <td>
                        <Badge tone={statusTone(record.http_status, record.error_code)}>
                          {record.http_status}
                        </Badge>
                        {record.recovered && (
                          <div className="text-faint" style={{ fontSize: 12, marginTop: 2 }}>重试后成功</div>
                        )}
                        {errorLabel && (
                          <div
                            className="text-faint row" title={record.error_code ?? undefined}
                            style={{ fontSize: 12, marginTop: 2, gap: 4 }}
                          >
                            {errorLabel}
                            {errorHint && (
                              <InfoTip label={`错误码说明：${errorLabel}`}>
                                <b>{errorLabel}</b>
                                <br />
                                {errorHint}
                              </InfoTip>
                            )}
                          </div>
                        )}
                      </td>
                      <td>
                        <div className="mono">{record.logical_model ?? "—"}</div>
                        <div
                          className="text-faint row"
                          style={{ fontSize: 12, marginTop: 2, gap: 6 }}
                        >
                          <span>
                            {PROTOCOL_LABELS[record.protocol] ?? record.protocol}
                            {record.streaming && " · 流式"}
                            {/* 同协议但属于专用端点（生图/视频/音频/Gemini 向量等）：用点号补充端点名。 */}
                            {record.endpoint &&
                              sameProtocol(record.protocol, record.endpoint) &&
                              !PRIMARY_ENDPOINTS.has(record.endpoint) && (
                                <> · {ENDPOINT_LABELS[record.endpoint] ?? record.endpoint}</>
                              )}
                            {/* 端点与入口协议不一致，说明这一次走了跨协议转换。 */}
                            {record.endpoint && !sameProtocol(record.protocol, record.endpoint) && (
                              <> → {ENDPOINT_LABELS[record.endpoint] ?? record.endpoint}</>
                            )}
                          </span>
                          {record.degraded && (
                            <span title={`为完成这次请求丢弃了：${record.degraded}`}>
                              <Badge tone="danger">降级 {record.degraded}</Badge>
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="cell-dim">{groupName(record.group_id)}</td>
                      <td>
                        <span className="chain">
                          {record.account_id ? (
                            <button
                              type="button"
                              className="link-button"
                              title={`在「上游账号」里定位 ${accountName(record.account_id)}`}
                              onClick={() =>
                                navigateTo("accounts", { account: record.account_id ?? "" })
                              }
                            >
                              {accountName(record.account_id)}
                            </button>
                          ) : (
                            <span className="cell-dim">{accountName(record.account_id)}</span>
                          )}
                          {record.upstream_model && (
                            <>
                              <span className="chain-arrow">/</span>
                              <span className="mono cell-dim">{record.upstream_model}</span>
                            </>
                          )}
                        </span>
                      </td>
                      <td className="cell-dim">{formatBytes(record.request_bytes)}</td>
                      <td
                        className="mono cell-dim"
                        title={(() => {
                          if (noUsageExpected) return "未投递到上游，无用量记录。";
                          // 悬停说明按"实际有什么"拼，而不是按输入/输出是否齐全来
                          // 二选一：上游只报了缓存读写的记录，那两行数字恰恰是唯一
                          // 的用量信号，不能在这一格被藏起来（§6.6、§11.6）。
                          const parts: string[] = [];
                          if (record.input_tokens !== null) parts.push(`输入 ${record.input_tokens.toLocaleString()}`);
                          if (record.output_tokens !== null) parts.push(`输出 ${record.output_tokens.toLocaleString()}`);
                          if (record.input_tokens === null || record.output_tokens === null) parts.push(USAGE_MISSING_HINT);
                          if (cacheTokens) parts.push(cacheTokens);
                          return parts.length > 0 ? parts.join(" · ") : USAGE_MISSING_HINT;
                        })()}
                      >
                        {noUsageExpected ? "—" : formatTokenPair(record.input_tokens, record.output_tokens)}
                        {!noUsageExpected && record.output_tokens === null && (
                          <div className="text-faint" style={{ fontSize: 12, fontWeight: 400 }}>
                            {outputUsageNote(record.output_tokens, record.streaming, record.error_code)}
                          </div>
                        )}
                        {/* 缓存是总输入中的计费细分，另列读写量，不重复累加（§11.6）。 */}
                        {cacheTokens && (
                          <div className="text-faint" style={{ fontSize: 12, fontWeight: 400 }}>
                            {cacheTokens}
                          </div>
                        )}
                      </td>
                      <td className="mono cell-dim">
                        {notDispatched ? "—" : formatFirstToken(record.first_token_ms, record.streaming)}
                      </td>
                      <td className="cell-dim">{formatDuration(record.duration_ms)}</td>
                      <td className="cell-dim" style={{ fontSize: 12 }}>
                        <span className="row" style={{ gap: 6 }}>
                          {notDispatched && (record.http_status >= 200 && record.http_status < 400 && !record.error_code ? "本地完成" : "未投递")}
                          {!notDispatched && record.sticky_hit &&
                            (record.sticky_kept === false ? (
                              <Badge tone="warn">粘性未保持</Badge>
                            ) : (
                              <Badge tone="accent">粘性</Badge>
                            ))}
                          {record.attempts > 1 && (
                            <Badge tone="warn">切换 {record.attempts - 1} 次</Badge>
                          )}
                          {/* 档位重发不换目标，attempts 看不见它：一次请求打了几次
                              上游要能自己说话（§14.6）。 */}
                          {retriedEndpoint && <Badge tone="warn">接口重试</Badge>}
                          {record.effort_retries > 0 && (
                            <Badge tone="warn">档位重发 {record.effort_retries} 次</Badge>
                          )}
                          {record.queued_ms > 0 && (
                            <span title="容量排队等待">排队 {formatDuration(record.queued_ms)}</span>
                          )}
                          {record.sticky_wait_ms != null && record.sticky_wait_ms > 0 && (
                            <span
                              className="cell-dim"
                              title={"粘性等待（缓存新鲜度系数 " + (record.sticky_freshness ?? "—") + "）"}
                            >
                              粘性等 {formatDuration(record.sticky_wait_ms)}
                            </span>
                          )}
                          {!notDispatched && !record.sticky_hit && record.sticky_freshness != null && (
                            <span title="原有会话绑定因缓存变冷或调度判断而释放，本次重新选路，可能再次选中原账号。">
                              <Badge tone="neutral">重新选路</Badge>
                            </span>
                          )}
                          {!record.sticky_hit &&
                            record.sticky_freshness == null &&
                            record.attempts === 1 &&
                            !retriedEndpoint &&
                            record.effort_retries === 0 &&
                            record.queued_ms === 0 &&
                            (record.selected_layer != null ? "直达" :
                              record.attempts_detail.length ? "原资源直连" : "缺投递明细")}
                        </span>
                      </td>
                      <td className="mono cell-dim" style={{ fontSize: 12 }}>
                        {record.effective_call_price != null ? (
                          <>
                            <div className="cell-strong">{record.effective_call_price}/次</div>
                            <div className="text-faint" style={{ fontSize: 12 }}>
                              倍率 {record.effective_multiplier ?? "—"}
                              {record.multiplier_source
                                ? ` · ${record.multiplier_source === "manual" ? "手动" : "自动"}`
                                : ""}
                            </div>
                            {record.cheapest_call_price &&
                              record.dearest_call_price &&
                              record.cheapest_call_price !== record.dearest_call_price && (
                                <div className="text-faint" style={{ fontSize: 12 }}>
                                  区间 {record.cheapest_call_price}–{record.dearest_call_price}/次
                                </div>
                              )}
                          </>
                        ) : (
                          <>
                            {record.effective_multiplier ?? "—"}
                            {!notDispatched && record.multiplier_source && (
                              <div className="text-faint" style={{ fontSize: 12 }}>
                                {record.multiplier_source === "manual" ? "手动" : "自动"}
                              </div>
                            )}
                            {record.cheapest_multiplier &&
                              record.dearest_multiplier &&
                              record.cheapest_multiplier !== record.dearest_multiplier && (
                                <div className="text-faint" style={{ fontSize: 12 }}>
                                  区间 {record.cheapest_multiplier}–{record.dearest_multiplier}
                                </div>
                              )}
                          </>
                        )}
                      </td>
                    </tr>
                    {expanded && (
                      <tr key={`${record.request_id}-details`} className="request-details-row">
                        <td colSpan={REQUEST_COLUMN_COUNT}>
                          <div className="request-details">
                            {/* 调度诊断：解释"这次为什么这么选"（§24.1）。 */}
                            <div className="request-diagnostics">
                              {failure && (
                                <span className="request-diagnostics-filter">
                                  <b>排查建议</b>{" "}{failure.detail}
                                </span>
                              )}
                              {(record.recovered || record.http_status >= 400 || record.error_code) && record.attempts_detail.length > 0 && (
                                <span className="request-diagnostics-filter">
                                  <b>{record.recovered ? "重试经过" : "投递结果"}</b>{" "}{formatDeliveryPath(record.attempts_detail)}
                                </span>
                              )}
                              {!notDispatched && (
                                <>
                                  <span title="成功投递时，缓存读取量占总输入的比例。未上报或用量不一致时不计算。">
                                    <b>缓存读取占比</b>{" "}
                                    <span className="mono">{formatCacheShare(record.cache_hit)}</span>
                                  </span>
                                  {record.streaming && (
                                    <span>
                                      <b>持续输出</b>{" "}
                                      <span className="mono">{formatTokenSpeed(record.stream_tps)}</span>{" "}
                                      <InfoTip label="持续输出说明">
                                        只计算末次成功投递从首字到结束的速度。输出不足 32 Token、持续不足 1 秒、速度超过 500 Token/秒或缺少可靠数据时不显示。
                                      </InfoTip>
                                    </span>
                                  )}
                                  <span title="输出量除以完整请求耗时，包括排队、重试和首字等待。">
                                    <b>全程平均</b>{" "}
                                    <span className="mono">{formatTokenSpeed(record.output_tps)}</span>
                                  </span>
                                  <span>
                                    <b>完整耗时</b>{" "}<span className="mono">{formatDuration(record.duration_ms)}</span>
                                  </span>
                                </>
                              )}
                              <span>
                                {record.error_code && <><b>错误码</b> <span className="mono">{record.error_code}</span> · </>}
                                <b>选中层</b>{" "}
                                <span className="mono">
                                  {notDispatched ? "—" : record.selected_layer ?? "—"}
                                </span>
                              </span>
                              <span>
                                <b>额度状态</b>{" "}
                                <span className="mono">{statusLabel(record.quota_status)}</span>
                              </span>
                              <span>
                                <b>使用 Key</b>{" "}
                                <span className="mono">
                                  {record.key_label || record.key_id || "—"}
                                </span>
                              </span>
                              <span>
                                <b>配置版本</b>{" "}
                                <span className="mono">{record.config_version ?? "—"}</span>
                              </span>
                              <span>
                                <b>缓存读/写</b>{" "}
                                <span className="mono">
                                  {formatTokenPair(
                                    record.cache_read_tokens,
                                    record.cache_write_tokens,
                                  )}
                                </span>
                              </span>
                              <span>
                                <b>思考 Token</b>{" "}
                                <span className="mono">
                                  {record.reasoning_tokens ?? "未上报"}
                                </span>
                              </span>
                              {record.effective_call_price != null && (
                                <span>
                                  <b>有效单次价</b>{" "}
                                  <span className="mono">
                                    {record.effective_call_price}/次
                                    {record.cheapest_call_price && record.dearest_call_price
                                      ? `（候选 ${record.cheapest_call_price}–${record.dearest_call_price}/次）`
                                      : ""}
                                  </span>
                                </span>
                              )}
                              <span className="request-diagnostics-filter">
                                <b>候选过滤</b>{" "}
                                <span className="mono">{record.filter_summary ?? "—"}</span>
                                {/* 摘要只有类别词，定位不到具体账号/能力/端点；
                                    具体说明单独一行显示，事后复盘才有落点（§24.1）。 */}
                                {filterDetails && (
                                  <span className="text-faint" title={filterDetails}>
                                    {" "}
                                    {filterDetails}
                                  </span>
                                )}
                              </span>
                            </div>
                            {record.attempts_detail.length === 0 ? (
                              <span className="text-faint">无尝试明细</span>
                            ) : (
                              <div className="table-wrap">
                                <table className="data request-attempts">
                                  <thead>
                                    <tr>
                                      <th>#序号</th>
                                      <th>目标</th>
                                      <th>端点</th>
                                      <th>耗时(ms)</th>
                                      <th>结果</th>
                                      <th>发出的档位</th>
                                      <th>上游状态码</th>
                                      <th>错误码</th>
                                      <th>是否计入预算</th>
                                    </tr>
                                  </thead>
                                  <tbody>
                                    {record.attempts_detail.map((attempt) => (
                                      <tr key={`${record.request_id}-${attempt.seq}`}>
                                        <td className="mono cell-dim">{attempt.seq}</td>
                                        <td className="cell-dim">
                                          {attempt.target_id ? (
                                            <button
                                              type="button"
                                              className="link-button"
                                              title={`在「调度目标」里定位 ${attemptTarget(attempt)}`}
                                              onClick={() =>
                                                navigateTo("targets", {
                                                  target: attempt.target_id ?? "",
                                                })
                                              }
                                            >
                                              {attemptTarget(attempt)}
                                            </button>
                                          ) : (
                                            attemptTarget(attempt)
                                          )}
                                          {/* 上游模型名降到第二行：账号名认人，模型名认路，两样都要有。 */}
                                          {attempt.account_id && attempt.upstream_model && (
                                            <div
                                              className="mono text-faint"
                                              style={{ fontSize: 12, marginTop: 2 }}
                                            >
                                              {attempt.upstream_model}
                                              {(attempt.key_label || attempt.key_id) && (
                                                <span> · Key {attempt.key_label || attempt.key_id}</span>
                                              )}
                                            </div>
                                          )}
                                        </td>
                                        <td className="cell-dim">
                                          {attempt.endpoint === null
                                            ? "—"
                                            : ENDPOINT_LABELS[attempt.endpoint] ?? attempt.endpoint}
                                        </td>
                                        <td className="mono cell-dim">{attempt.duration_ms} ms</td>
                                        <td>
                                          <Badge tone={attemptOutcomeTone(attempt.outcome)}>
                                            {formatAttemptOutcome(attempt.outcome)}
                                          </Badge>
                                        </td>
                                        <td className="mono cell-dim">
                                          {attempt.effort ?? "默认"}
                                        </td>
                                        <td className="mono cell-dim">
                                          {attempt.upstream_status ?? "—"}
                                        </td>
                                        <td className="mono text-faint">
                                          {attempt.error_code ?? "—"}
                                          {errorCodeInfo(attempt.error_code) && (
                                            <InfoTip
                                              label={`错误码说明：${errorCodeInfo(attempt.error_code)?.label ?? ""}`}
                                            >
                                              <b>{errorCodeInfo(attempt.error_code)?.label}</b>
                                              <br />
                                              {errorCodeInfo(attempt.error_code)?.hint}
                                            </InfoTip>
                                          )}
                                        </td>
                                        <td className="cell-dim">
                                          {attempt.counts_against_budget ? "是" : "否"}
                                        </td>
                                      </tr>
                                    ))}
                                  </tbody>
                                </table>
                              </div>
                            )}
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      <div className="table-pagination" aria-live="polite">
        <span className="text-dim tabular">
          第 {page} / {totalPages} 页，共 {total.toLocaleString()} 条
        </span>
        <div className="row">
          <label className="pagination-size">
            每页
            <select
              className="select select-sm"
              value={pageSize}
              onChange={(event) => {
                setPageSize(Number(event.target.value));
                setPage(1);
              }}
            >
              {PAGE_SIZES.map((size) => (
                <option key={size} value={size}>
                  {size}
                </option>
              ))}
            </select>
            条
          </label>
          <Button
            size="sm"
            disabled={loading || page <= 1}
            onClick={() => setPage((current) => Math.max(1, current - 1))}
          >
            上一页
          </Button>
          <span className="pagination-jump">
            跳至
            <input
              className="input input-sm mono"
              value={pageInput}
              inputMode="numeric"
              aria-label="跳转到页码"
              onChange={(event) => setPageInput(event.target.value)}
              onKeyDown={(event) => {
                if (event.key !== "Enter") return;
                const target = Number(pageInput);
                if (Number.isInteger(target) && target >= 1 && target <= totalPages) {
                  setPage(target);
                } else {
                  setPageInput(String(page));
                }
              }}
            />
            页
          </span>
          <Button
            size="sm"
            disabled={loading || page >= totalPages}
            onClick={() => setPage((current) => Math.min(totalPages, current + 1))}
          >
            下一页
          </Button>
        </div>
      </div>
    </section>
  );
}
