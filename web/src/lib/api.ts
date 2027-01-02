import type {
  Account,
  AccountBalanceSnapshot,
  AccountKeyInput,
  AccountModel,
  AvailableModel,
  BalancesRefreshResult,
  BatchAccountAction,
  BatchAccountsResult,
  CallPriceRefreshResult,
  CalibrationRecord,
  CalibrationResult,
  CostView,
  DailyReport,
  ModelSales,
  DeleteAccountResult,
  DispatchTarget,
  DownstreamPricing,
  DownstreamPricingPatch,
  Group,
  KeyReveal,
  Limits,
  LogicalModel,
  MediaCapability,
  McpClient,
  RoutingProjection,
  ModelTraffic,
  SchedulingWeights,
  Overview,
  Page,
  ProfitAuditReport,
  RequestFilters,
  RequestPage,
  Settings,
  SettingsPatch,
  SetupStatus,
  StorageMaintenanceAction,
  StorageMaintenanceResponse,
  StorageStatsResponse,
  SystemActivity,
  NewApiSite,
  Sub2ApiSite,
  Sub2ApiSiteTestResult,
  TestResult,
  DetectMultiplierResult,
  MultiplierRefreshResult,
  BatchMultiplierRefreshResult,
  BatchModelSyncResult,
  UpdateStatus,
  UpdateOutcome,
} from "./types";

const BASE = "/admin/api";
/** 写操作必须携带的自定义头，配合 SameSite=Strict 构成 CSRF 防护。 */
const CSRF_HEADER = "x-akhub-csrf";
/** 乐观锁：服务端在每个响应里回带当前配置版本（§7.4）。 */
const CONFIG_VERSION_HEADER = "x-akhub-config-version";

/**
 * 最近一次从服务端读到的配置版本。
 *
 * 配置快照和写入成功时刷新，写操作把它带回去。服务端发现版本对不上就返回 409，
 * 从而把"打开两个标签页各改一半、后保存的覆盖先保存的"挡在门外（§7.4）。
 * 写操作一律带上它；0 表示"还没读到过"，服务端会判成冲突，让界面先重新加载。
 */
let configVersion = 0;

/** 当前已知的配置版本，供界面判断是否需要提示重新加载。 */
export function knownConfigVersion(): number {
  return configVersion;
}

/** 后台接口返回的错误。`unauthorized` 让上层能区分"要重新登录"与"操作失败"。 */
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    /** 409 响应附带的二次确认数据（§16.3：有流量的模型取消勾选）。 */
    readonly payload?: unknown,
  ) {
    super(message);
    this.name = "ApiError";
  }

  get unauthorized(): boolean {
    return this.status === 401;
  }

  /** 配置版本冲突：别人已经改过配置，需要重新加载再保存（§7.4）。 */
  get configConflict(): boolean {
    return this.status === 409 && this.message.includes("config_conflict");
  }
}

/**
 * 写操作的串行队列（§7.4）。
 *
 * 乐观锁比的是"客户端手上的版本号"，而**我们自己**的成功写入也会让版本号 +1。
 * 于是两个写请求只要重叠，后发的那一个就带着已经过期的版本号，被服务端判成
 * "配置已被其他会话修改"——明明只有一个管理员在操作，却收到冲突提示。
 *
 * 所以写操作必须排队：同一时刻只允许一个写在途，后到的等前一个结束（此时
 * `configVersion` 已被它的响应刷新）再发出。读操作不受影响，仍然并发。
 */
let writeChain: Promise<unknown> = Promise.resolve();

/**
 * 排队执行一个写请求，返回它自己的响应。
 *
 * 队列本身用 `catch` 吞掉前一个请求的错误：前一个失败不该拦住后一个，
 * 每个调用者只关心自己那次的结果。
 */
function enqueueWrite<T>(run: () => Promise<T>): Promise<T> {
  const next = writeChain.then(run, run);
  writeChain = next.catch(() => undefined);
  return next;
}

/** 单次请求的可选行为。 */
interface RequestOptions {
  /**
   * 冲突由调用方自己处理，不要触发全局的"配置已被其他会话修改"弹窗。
   *
   * 模型管理对话框就是这种调用方：它自己会重新读一次目录拿到新版本、再自动
   * 重试一次。这时弹一个"请重新加载，会放弃本页尚未保存的修改"的全屏确认，
   * 只会让用户以为刚做的改动要丢了——而它其实已经自动存下来了。
   */
  quietConflict?: boolean;
  /** 跳过全局配置写队列（用于不改配置的慢速探测接口，避免阻塞配置保存）。 */
  bypassWriteQueue?: boolean;
}

async function request<T>(
  path: string,
  init: RequestInit & { method?: string } = {},
  options: RequestOptions = {},
): Promise<T> {
  const method = init.method ?? "GET";
  // 配置写操作排队；读操作与显式跳过队列的非配置 POST 直发。
  const send = () => sendOnce<T>(path, init, method, options);
  return method === "GET" || options.bypassWriteQueue ? send() : enqueueWrite(send);
}

async function sendOnce<T>(
  path: string,
  init: RequestInit & { method?: string },
  method: string,
  options: RequestOptions = {},
): Promise<T> {
  const headers = new Headers(init.headers);
  const versionAtSend = configVersion;
  if (init.body) headers.set("content-type", "application/json");
  if (method !== "GET") {
    headers.set(CSRF_HEADER, "1");
    // 版本号在**真正发出前**才读取：排队等待期间前一个写操作已经把
    // `configVersion` 刷新过了。用旧值就会把自己判成冲突（见 `enqueueWrite`）。
    headers.set(CONFIG_VERSION_HEADER, String(configVersion));
  }

  let response: Response;
  try {
    response = await fetch(BASE + path, { ...init, method, headers });
  } catch {
    throw new ApiError("无法连接到 Akhub 服务", 0);
  }

  const text = await response.text();
  const body = text ? safeParse(text) : null;

  if (!response.ok) {
    const message =
      (body && typeof body === "object" && "error" in body
        ? String((body as { error: unknown }).error)
        : null) ?? `请求失败（HTTP ${response.status}）`;
    // 并发编辑冲突交给全局处理：用户需要的是"重新加载"的明确路径，
    // 而不是 toast 里一行 config_conflict（§7.4）。自带重试的调用方除外。
    if (
      response.status === 409 &&
      message.includes("config_conflict") &&
      !options.quietConflict
    ) {
      window.dispatchEvent(new CustomEvent("akhub-config-conflict"));
    }
    throw new ApiError(message, response.status, body);
  }
  if (response.status !== 204 && body === null) {
    throw new ApiError("服务返回了无效数据，请刷新重试；若仍失败，请检查反向代理", response.status);
  }
  // 后台版本检查、记录查询和调度评分不能替正在编辑的旧表单确认版本。
  // 概览随配置整批拉取。目录对话框则在冲突后显式重读自己的编辑基线。
  const readsConfig = path === "/overview" || /^\/accounts\/[^/]+\/models$/.test(path);
  if ((method !== "GET" && !options.bypassWriteQueue) || readsConfig) {
    const parsed = Number(response.headers.get(CONFIG_VERSION_HEADER));
    // 允许重启后版本重置，但不能让在途旧响应倒退已保存的版本。
    if (Number.isSafeInteger(parsed) && parsed > 0 &&
        (parsed >= configVersion || configVersion === versionAtSend)) {
      configVersion = parsed;
    }
  }
  return response.status === 204 ? undefined as T : body as T;
}

function safeParse(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

const post = <T>(path: string, body?: unknown, options?: RequestOptions) =>
  request<T>(path, { method: "POST", body: body ? JSON.stringify(body) : undefined }, options);
const patch = <T>(path: string, body: unknown) =>
  request<T>(path, { method: "PATCH", body: JSON.stringify(body) });
const put = <T>(path: string, body: unknown) =>
  request<T>(path, { method: "PUT", body: JSON.stringify(body) });
const del = (path: string) => request<void>(path, { method: "DELETE" });

/** 新建分组的输入。倍率一律以字符串传递，避免浮点误差。 */
export interface GroupInput {
  name: string;
  multiplier_limit: string;
  weights?: Group["weights"];
  queue_capacity?: number;
  max_wait_secs?: number;
  allow_degrade?: boolean;
  downstream_group_id?: number;
  downstream_group_name?: string;
  enforce_downstream_price?: boolean;
  call_price_limit?: string | null;
  per_call_lowest_price_first?: boolean;
}

export interface AccountInput {
  /** 所属分组；`null` 表示未分配（§4.2.3）。新建时缺省即未分配。 */
  group_id?: string | null;
  name: string;
  base_url: string;
  management_url?: string | null;
  /** 账号内 Key 池（§4.2.1）。整体替换；缺省时后台不动 Key 池。 */
  keys?: AccountKeyInput[];
  preferred_protocol: Account["preferred_protocol"];
  adaptive_protocol?: boolean;
  /** 账号级媒体端点能力覆盖：省略表示不改；null 表示恢复自动推测；数组表示显式声明。 */
  media_capabilities?: MediaCapability[] | null;
  default_priority?: number;
  calibration?: string;
  multiplier_mode?: Account["multiplier_mode"];
  manual_multiplier?: string;
  new_api_token?: string;
  new_api_user_id?: string;
  /** PATCH 只提交改动项。null 取消相应限制，缺省保留原值。 */
  limits?: Partial<Limits>;
  allow_private_network?: boolean;
  enabled?: boolean;
  /** 分组备用账号标记：开启后日常不参与调度，仅正常号全不可用时接管。 */
  is_backup?: boolean;
  /** 开启后全量托管上游模型，忽略选择集（§16.2）。 */
  auto_sync?: boolean;
  /** 账号级隐藏原始模型；打开后没设置下游模型名的模型不对外暴露。 */
  hide_original?: boolean;
  /** 是否把本次配置修改同步到其他已分配分组的同名账号。 */
  sync_same_name?: boolean;
  /** 打开抽屉预览同步范围时看到的源账号原名，供后端校验同步范围未漂移。 */
  sync_expected_name?: string;
  /** 打开抽屉预览同步范围时看到的源账号原分组 ID，供后端校验同步范围未漂移。 */
  sync_expected_group_id?: string;
  /** 打开抽屉预览确认的同名账号列表（含各自原分组 ID），供后端校验同步集合未变化。 */
  sync_expected_peers?: { id: string; group_id: string }[];
}

/**
 * 配置列表一次最多能要多少条（§7.4：列表上限 1000 条）。
 *
 * 后台的四个配置列表——分组、账号、逻辑模型、调度目标——在界面上是**整体使用**的：
 * 搜索、筛选、跨列表引用（目标 → 账号 / 模型）都建立在本地的完整集合上。
 * 只取一页再到本地过滤，会得到"配置里明明有、却搜不到"的假结果，模型与目标
 * 一多（比如迁移进来几十个上游账号之后），页面还会静默少显示一大截。
 */
const PAGE_SIZE_MAX = 1000;

/**
 * 取全一个配置列表的所有分页，返回合并后的 `Page`。
 *
 * 单页上限是服务端的硬约束，客户端能做的正确选择是**按 offset 翻到底**，
 * 而不是把第一页当成全部。正常情况下这里只发一次请求（1000 ≥ 配置规模）；
 * 超过上限时自动多发几次，界面拿到的永远是完整集合。
 *
 * 兜底：某一页返回空、或返回的长度不再增长（服务端异常）时立刻停下，
 * 用 `data.length >= total` 判断交给调用方，绝不在这里死循环。
 */
async function requestAllPages<T>(path: string): Promise<Page<T>> {
  const data: T[] = [];
  let total = 0;
  let limit = PAGE_SIZE_MAX;
  for (;;) {
    const page = await request<Page<T>>(
      `${path}?limit=${PAGE_SIZE_MAX}&offset=${data.length}`,
    );
    total = page.total;
    limit = page.limit;
    if (page.data.length === 0) break;
    data.push(...page.data);
    if (data.length >= page.total) break;
  }
  return { data, total: Math.max(total, data.length), limit, offset: 0 };
}

export const api = {
  setupStatus: () => request<SetupStatus>("/setup/status"),
  /** 首次设置必须带上启动日志 / 数据目录里的一次性口令（§23.2）。 */
  setup: (username: string, password: string, setupToken: string) =>
    request<{ username: string }>("/setup", {
      method: "POST",
      body: JSON.stringify({ username, password }),
      headers: { "x-akhub-setup-token": setupToken },
    }),
  login: (username: string, password: string) =>
    post<{ username: string }>("/auth/login", { username, password }),
  logout: () => post<void>("/auth/logout"),

  overview: () => request<Overview>("/overview"),
  settings: () => request<Settings>("/settings"),
  modelTraffic: (group: string, model: string, minutes: number, signal: AbortSignal) =>
    request<ModelTraffic>(`/groups/${encodeURIComponent(group)}/traffic?${new URLSearchParams({ model, minutes: String(minutes) })}`, { signal }),
  routingPreview: (group: string, model: string, weights: SchedulingWeights, signal: AbortSignal) => {
    const query = new URLSearchParams({ model });
    for (const [key, value] of Object.entries(weights)) query.set(key, String(value));
    return request<RoutingProjection>(`/groups/${encodeURIComponent(group)}/routing-preview?${query}`, { signal });
  },
  mcpClients: (signal?: AbortSignal) =>
    request<{ clients: McpClient[]; now: number; limit: number }>("/mcp/clients", { signal }),
  createMcpClient: (input: Pick<McpClient, "name" | "group_id" | "access"> & { days: number }) =>
    post<{ client: McpClient; token: string }>("/mcp/clients", input),
  revokeMcpClient: (id: string) => del(`/mcp/clients/${encodeURIComponent(id)}`),

  groups: () => requestAllPages<Group>("/groups"),
  availableGroupModels: (id: string) =>
    request<{ models: AvailableModel[] }>(`/groups/${id}/available-models`),
  createGroup: (input: GroupInput) => post<KeyReveal>("/groups", input),
  updateGroup: (id: string, input: Partial<GroupInput>) =>
    patch<Group>(`/groups/${id}`, input),
  deleteGroup: (id: string) => del(`/groups/${id}`),
  regenerateKey: (id: string) => post<KeyReveal>(`/groups/${id}/regenerate-key`),

  accounts: () => requestAllPages<Account>("/accounts"),
  createAccount: (input: AccountInput) => post<Account>("/accounts", input),
  updateAccount: (id: string, input: Partial<AccountInput>) =>
    patch<Account>(`/accounts/${id}`, input),
  account: (id: string) => request<Account>(`/accounts/${id}`),
  deleteAccount: (
    id: string,
    options?: {
      delete_same_name?: boolean;
      expected_name?: string;
      expected_group_id?: string;
      expected_peer_ids?: string[];
    },
  ): Promise<DeleteAccountResult | void> => {
    if (!options?.delete_same_name) {
      return del(`/accounts/${id}`);
    }
    const params = new URLSearchParams({ delete_same_name: "true" });
    if (options.expected_name !== undefined) {
      params.set("expected_name", options.expected_name);
    }
    if (options.expected_group_id !== undefined) {
      params.set("expected_group_id", options.expected_group_id);
    }
    if (options.expected_peer_ids !== undefined) {
      params.set("expected_peer_ids", options.expected_peer_ids.join(","));
    }
    return request<DeleteAccountResult>(`/accounts/${id}?${params.toString()}`, {
      method: "DELETE",
    });
  },
  /** 账号多选批量操作：启停、备用角色、迁移分组、清除故障与批量删除。 */
  batchAccounts: (input: {
    ids: string[];
    action: BatchAccountAction;
    group_id?: string | null;
    delete_same_name?: boolean;
    expected_peer_ids?: string[];
  }) => post<BatchAccountsResult>("/accounts/batch", input),
  refreshMultiplier: (id: string) =>
    post<MultiplierRefreshResult>(`/accounts/${id}/refresh-multiplier`),
  /** 识别这个账号的倍率来源并写回（§11.2）：识别成功即成为该账号的倍率来源。 */
  detectMultiplierSource: (id: string) =>
    post<DetectMultiplierResult>(`/accounts/${id}/detect-multiplier-source`),
  /** 批量刷新所有自动倍率账号（§11.3、§27 阶段5）。 */
  refreshAllMultipliers: () =>
    post<BatchMultiplierRefreshResult>("/accounts/refresh-multipliers"),
  /** 批量同步所有已启用且开启自动同步账号的上游模型（§16.2）。 */
  syncAllModels: () => post<BatchModelSyncResult>("/accounts/sync-models"),
  /** 一键独立复制：停用状态的「名称 - 副本」，Key 重新加密（§6.4）。 */
  copyAccount: (id: string) => post<Account>(`/accounts/${id}/copy`),
  /**
   * 测试连接：发一次真实 `hi`，不参与任何统计（§6.4）。
   */
  testAccount: (id: string, model?: string) =>
    post<TestResult>(`/accounts/${id}/test`, { model: model || undefined }),
  /**
   * 清除某一把 Key 的失效标记与熔断（§12.3）。
   *
   * 上游用 403 表达"分组被停用/权限不足"时会把好 Key 判成失效，面板上那个
   * 徽标必须有对应的解除动作——否则管理员唯一的出路是重新粘一遍凭据。
   */
  clearKeyFaults: (id: string, keyId: string) =>
    post<{ ok: boolean; notice: string }>(
      `/accounts/${id}/keys/${keyId}/clear-faults`,
    ),
  /**
   * 取一把已保存 Key 的完整明文（§23.2，2026-11-14 修订）。
   *
   * 只在管理员点「显示」时调用，一次一把；服务端每次都写审计，所以别拿它
   * 做列表预取——那会把审计日志刷成一屏噪音，也把明文摊在页面上。
   */
  revealKey: (id: string, keyId: string) =>
    post<{ key_id: string; label: string; api_key: string }>(
      `/accounts/${id}/keys/${keyId}/reveal`,
    ),
  /** 校准助手：按单模型对账反算校准系数（§6.8）。 */
  calibrate: (id: string, logicalModel: string, reported: string, periodStart?: number) =>
    post<CalibrationResult>(`/accounts/${id}/calibrate`, {
      logical_model: logicalModel,
      reported,
      period_start: periodStart,
    }),
  calibrations: (id: string) =>
    request<{ data: CalibrationRecord[] }>(`/accounts/${id}/calibrations`),

  /** 成本页：按逻辑模型分组，绝不跨模型加总（§6.8）。 */
  cost: (period: "day" | "month" = "day", signal?: AbortSignal) =>
    request<CostView>(`/cost?period=${period}`, { signal }),

  /** 导出加密配置备份，返回信封 JSON 文本（§23.5）。 */
  exportBackup: async (password: string) =>
    enqueueWrite(async () => {
    // 走同一条写队列：导出本身不改配置，但"导出与恢复不能交叉"。
    const headers: Record<string, string> = {
      "content-type": "application/json",
      [CSRF_HEADER]: "1",
      [CONFIG_VERSION_HEADER]: String(configVersion),
    };
    const response = await fetch(BASE + "/backup/export", {
      method: "POST",
      headers,
      body: JSON.stringify({ password }),
    });
    const text = await response.text();
    if (!response.ok) {
      const body = safeParse(text) as { error?: string } | null;
      throw new ApiError(body?.error ?? `导出失败（HTTP ${response.status}）`, response.status);
    }
    return text;
    }),
  /** 校验并原子恢复一份备份（§23.5）。 */
  importBackup: (password: string, content: string) =>
    post<{ groups: number; accounts: number; logical_models: number; dispatch_targets: number }>(
      "/backup/import",
      { password, content },
    ),

  /** 当前模型目录快照（§16.2 的选择集状态）。 */
  accountModels: (id: string) => request<AccountModel[]>(`/accounts/${id}/models`),
  /** 拉取上游模型列表并合并目录（§16.1）。失败时保留原目录，只报错。 */
  refreshAccountModels: (id: string) =>
    post<AccountModel[]>(`/accounts/${id}/models/refresh`),
  /** 从上游 Sub2API / New API 同步已有模型目录单价（启用下游定价时同步刷新下游）。 */
  refreshAccountCallPrices: (id: string) =>
    post<
      CallPriceRefreshResult & {
        downstream_synced?: boolean | null;
        downstream_error?: string | null;
      }
    >(`/accounts/${id}/models/refresh-call-prices`),
  /** 手动添加上游模型并纳入调度（§16.5）。 */
  addManualModel: (
    id: string,
    upstreamModel: string,
    publicName?: string,
    manualCallPrice?: string,
    mediaCapabilities?: MediaCapability[] | null,
  ) =>
    post<void>(`/accounts/${id}/models`, {
      upstream_model: upstreamModel,
      public_name: publicName || undefined,
      ...(manualCallPrice && manualCallPrice.trim()
        ? { manual_call_price: manualCallPrice.trim() }
        : {}),
      ...(mediaCapabilities !== undefined
        ? { media_capabilities: mediaCapabilities }
        : {}),
    }),
  /**
   * 批量应用模型目录改动（§16.3）。
   *
   * 界面的勾选只改本地草稿，点「保存」才走这里：一次请求提交整批改动，服务端
   * 只调和一遍目标、只重载一遍配置。停用有流量的模型时返回 409，由调用方确认后带 `force` 重发。
   *
   * 配置版本冲突也由调用方（模型管理对话框）自己重试，所以这里静默处理：
   * 不再触发全局的"配置已被其他会话修改"弹窗（§7.4）。
   */
  applyAccountModels: (
    id: string,
    changes: {
      upstream_model: string;
      alias?: string;
      selected?: boolean;
      manual_call_price?: string | null;
      manual_input_price?: string | null;
      manual_output_price?: string | null;
      manual_cache_read_price?: string | null;
      manual_cache_write_price?: string | null;
      media_capabilities?: MediaCapability[] | null;
      delete?: boolean;
    }[],
    force = false,
  ) =>
    post<AccountModel[]>(
      `/accounts/${id}/models/apply`,
      { changes, force },
      { quietConflict: true },
    ),
  /** 立即执行一轮托管同步（§16.2）。 */
  syncAccountModels: (id: string) =>
    post<{ managed_models: number }>(`/accounts/${id}/models/sync`),
  /**
   * 一键移除目录里所有"上游已消失"的模型，连同它们的调度目标（§16.5）。
   *
   * 返回被清掉的行数。托管与非托管都可用：托管下这些行本来就不参与调度。
   */
  removeMissingAccountModels: (id: string) =>
    post<{ removed: number }>(`/accounts/${id}/models/remove-missing`),

  models: () => requestAllPages<LogicalModel>("/logical-models"),
  updateLogicalModel: (id: string, input: { call_price_limit: string | null }) =>
    patch<LogicalModel>(`/logical-models/${id}`, input),
  targets: () => requestAllPages<DispatchTarget>("/targets"),
  requests: (filters: RequestFilters = {}) => {
    const params = new URLSearchParams();
    const setNumber = (key: string, value: number | undefined) => {
      if (value !== undefined) params.set(key, String(value));
    };
    const setString = (key: string, value: string | undefined) => {
      if (value !== undefined) params.set(key, value);
    };

    setNumber("limit", filters.limit);
    setNumber("offset", filters.offset);
    setNumber("since", filters.since);
    setNumber("until", filters.until);
    setString("request_id", filters.request_id);
    setString("group_id", filters.group_id);
    setString("logical_model", filters.logical_model);
    setString("target_id", filters.target_id);
    setString("upstream_model", filters.upstream_model);
    setNumber("http_status", filters.http_status);
    setString("sort_by", filters.sort_by);
    setString("sort_dir", filters.sort_dir);
    setString("account_id", filters.account_id);
    setString("status", filters.status);
    setString("error_code", filters.error_code);

    const query = params.toString();
    return request<RequestPage>(`/requests${query ? `?${query}` : ""}`);
  },

  /** 清除整个账号及旗下所有 Key / 目标的冷却与故障状态。 */
  clearAccountFaults: (id: string) =>
    post<{ ok: boolean; account_id: string; cleared_targets: number; notice: string }>(
      `/accounts/${id}/clear-faults`,
    ),
  /** 清除单个调度目标的冷却与熔断状态。 */
  clearTargetFaults: (id: string) =>
    post<{ ok: boolean; target_id: string; notice: string }>(`/targets/${id}/clear-faults`),
  /** 重置单个调度目标的 EWMA 性能与可靠度样本。 */
  resetTargetPerf: (id: string) =>
    post<{ ok: boolean; target_id: string; notice: string }>(`/targets/${id}/reset-perf`),
  /** 清除粘性会话绑定（可按目标、按账号或全局清空）。 */
  clearSticky: (filter?: { target_id?: string; account_id?: string }) =>
    post<{ ok: boolean; cleared: number; remaining: number; notice: string }>(
      "/sticky/clear",
      filter ?? {},
    ),
  /** 数据库体积、WAL、空闲页与核心表行数诊断。 */
  storageStats: () => request<StorageStatsResponse>("/system/storage"),
  /** 执行数据库维护动作（checkpoint / incremental_vacuum / optimize）。 */
  runStorageMaintenance: (action: StorageMaintenanceAction) =>
    post<StorageMaintenanceResponse>("/system/storage/maintenance", { action }),

  systemActivity: (signal: AbortSignal) =>
    request<SystemActivity>("/system/activity", { signal, cache: "no-store" }),
  /** 版本检查：默认走服务端 30 分钟缓存，refresh 表示用户手动重查。 */
  updateStatus: (refresh = false) =>
    request<UpdateStatus>(`/system/update${refresh ? "?refresh=1" : ""}`),
  /** 立即更新：下载 → 校验 sha256 → 原子替换二进制，重启后生效。 */
  runUpdate: () => post<{ outcome: UpdateOutcome }>("/system/update"),
  /**
   * 一键升级：下载 / 替换 / 重启一次完成（容器则交给宿主机代理换镜像重建）。
   *
   * 立即回执而不是等到升级结束：容器路径要几分钟（拉镜像 + 重建容器），
   * 浏览器与反向代理都不会等这么久。进度改由 `updateStatus` 的 progress 字段轮询。
   */
  runUpgrade: () =>
    post<{ started: boolean; notice: string }>("/system/upgrade"),
  /** 重启服务：优雅关闭自己，交给 systemd 拉起新版本。 */
  restartService: () => post<{ restarting: boolean }>("/system/restart"),

  /** 只提交发生变化的系统设置；后端会立即热生效。 */
  updateSettings: (values: SettingsPatch) => patch<Settings>("/settings", values),
  /** 修改管理员密码，成功后后端会下发新会话 Cookie。 */
  changePassword: (current: string, next: string) =>
    post<{ username: string }>("/auth/password", {
      current_password: current,
      new_password: next,
    }),
  /** 站点级 New API 凭据（一个 Base URL 配一次，账号自动继承）。 */
  newApiSites: () => request<{ sites: NewApiSite[] }>("/new-api-sites"),
  saveNewApiSite: (base_url: string, user_id: string, access_token?: string) =>
    post<NewApiSite>("/new-api-sites", { base_url, user_id, access_token }),
  deleteNewApiSite: (base_url: string) =>
    del(`/new-api-sites?base_url=${encodeURIComponent(base_url)}`),
  /** Sub2API 站点级登录会话凭据（用于开启强制登录或关闭模型广场的上游自动续期拉取）。 */
  sub2ApiSites: () => request<{ sites: Sub2ApiSite[] }>("/sub2api-sites"),
  saveSub2ApiSite: (
    base_url: string,
    refresh_token?: string,
    access_token?: string,
    alias_urls?: string[],
  ) =>
    post<Sub2ApiSite>("/sub2api-sites", {
      base_url,
      ...(refresh_token ? { refresh_token } : {}),
      ...(access_token ? { access_token } : {}),
      ...(alias_urls !== undefined ? { alias_urls } : {}),
    }),
  testSub2ApiSite: (base_url: string) =>
    post<Sub2ApiSiteTestResult>("/sub2api-sites/test", { base_url }),
  deleteSub2ApiSite: (base_url: string) =>
    del(`/sub2api-sites?base_url=${encodeURIComponent(base_url)}`),
  /** 下游 Sub2API 定价门控配置、状态与手动刷新。 */
  downstreamPricing: () => request<DownstreamPricing>("/downstream-pricing"),
  updateDownstreamPricing: (values: DownstreamPricingPatch) =>
    put<DownstreamPricing>("/downstream-pricing", values),
  refreshDownstreamPricing: () => post<DownstreamPricing>("/downstream-pricing/refresh"),
  dailyEarnings: (date: string, signal: AbortSignal) =>
    request<DailyReport>(`/daily-earnings?${new URLSearchParams({ date })}`, { signal }),
  modelSales: (date: string, group: number, signal: AbortSignal) =>
    request<ModelSales[]>(
      `/daily-earnings/models?${new URLSearchParams({ date, group_id: String(group) })}`,
      { signal },
    ),

  /** 盈利总览体检（仅统计已启用且已分配分组的账号）。 */
  profitAudit: (thinMarginPct?: number, balanceThresholdUsd?: number) => {
    const params = new URLSearchParams();
    if (thinMarginPct !== undefined && Number.isFinite(thinMarginPct)) {
      params.set("thin_margin_pct", String(thinMarginPct));
    }
    if (balanceThresholdUsd !== undefined && Number.isFinite(balanceThresholdUsd)) {
      params.set("balance_threshold_usd", String(balanceThresholdUsd));
    }
    const query = params.toString();
    return request<ProfitAuditReport>(`/profit-audit${query ? `?${query}` : ""}`);
  },
  /** 刷新已启用账号的上游余额（可按 site_key 仅刷新同一网站；不走配置写队列）。 */
  refreshBalances: (balanceThresholdUsd?: number, siteKey?: string) => {
    const params = new URLSearchParams();
    if (balanceThresholdUsd !== undefined && Number.isFinite(balanceThresholdUsd)) {
      params.set("balance_threshold_usd", String(balanceThresholdUsd));
    }
    const trimmedSite = siteKey?.trim();
    if (trimmedSite) {
      params.set("site_key", trimmedSite);
    }
    const query = params.toString();
    return post<BalancesRefreshResult>(
      `/balances/refresh${query ? `?${query}` : ""}`,
      undefined,
      { bypassWriteQueue: true },
    );
  },
  /** 刷新单个账号的上游余额（不走配置写队列，避免阻塞配置写操作）。 */
  refreshAccountBalance: (id: string, balanceThresholdUsd?: number) => {
    const query =
      balanceThresholdUsd !== undefined && Number.isFinite(balanceThresholdUsd)
        ? `?balance_threshold_usd=${encodeURIComponent(String(balanceThresholdUsd))}`
        : "";
    return post<AccountBalanceSnapshot>(
      `/accounts/${id}/refresh-balance${query}`,
      undefined,
      { bypassWriteQueue: true },
    );
  },
};
