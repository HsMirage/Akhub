/** 后台 API 的类型契约。字段与 Rust 侧的 DTO 一一对应。 */

export type Protocol =
  | "openai_chat"
  | "openai_responses"
  | "anthropic_messages"
  | "gemini";

export type MediaCapability =
  | "native_images"
  | "chat_images"
  | "chat_to_images"
  | "gemini_images"
  | "gemini_imagen"
  | "openai_videos"
  | "ark_video_tasks"
  | "minimax_video"
  | "gemini_veo";

export interface MediaCapabilityMeta {
  value: MediaCapability;
  group: "image" | "video";
  label: string;
  hint: string;
}

export const MEDIA_CAPABILITY_META: MediaCapabilityMeta[] = [
  {
    value: "native_images",
    group: "image",
    label: "原生 Images",
    hint: "上游支持 OpenAI /v1/images/* 接口",
  },
  {
    value: "chat_images",
    group: "image",
    label: "Chat 生图",
    hint: "上游支持通过 /v1/chat/completions 返回图片",
  },
  {
    value: "chat_to_images",
    group: "image",
    label: "Chat→生图",
    hint: "显式将下游 Chat 请求适配到上游生图接口",
  },
  {
    value: "gemini_images",
    group: "image",
    label: "Gemini 生图",
    hint: "上游支持 Gemini :generateContent 原生多模态生图",
  },
  {
    value: "gemini_imagen",
    group: "image",
    label: "Gemini Imagen",
    hint: "上游支持 Gemini Imagen :predict 接口",
  },
  {
    value: "openai_videos",
    group: "video",
    label: "OpenAI 视频",
    hint: "上游支持 /v1/videos* 视频接口",
  },
  {
    value: "ark_video_tasks",
    group: "video",
    label: "Ark 视频",
    hint: "上游支持火山方舟 Ark / Seedance 视频任务接口",
  },
  {
    value: "minimax_video",
    group: "video",
    label: "MiniMax 视频",
    hint: "上游支持 /v1/video_generation 视频接口",
  },
  {
    value: "gemini_veo",
    group: "video",
    label: "Gemini Veo",
    hint: "上游支持 :predictLongRunning 视频长任务接口",
  },
];

export const MEDIA_CAPABILITY_LABELS: Record<MediaCapability, string> = {
  native_images: "原生 Images",
  chat_images: "Chat 生图",
  chat_to_images: "Chat→生图",
  gemini_images: "Gemini 生图",
  gemini_imagen: "Gemini Imagen",
  openai_videos: "OpenAI 视频",
  ark_video_tasks: "Ark 视频",
  minimax_video: "MiniMax 视频",
  gemini_veo: "Gemini Veo",
};


/** 倍率来源：手动，或由后台探针周期刷新的两种自动来源（§11.2）。 */
export type MultiplierMode = "manual" | "sub2api" | "new_api";

/** 倍率状态：已知、宽限期内过期、宽限期结束硬停（§12.2）。 */
export type MultiplierStatus = "known" | "multiplier_stale" | "multiplier_unknown";

/** 按次基准单价的来源：管理员手动覆盖，或从上游 Sub2API / New API 自动拉取。 */
export type CallPriceSource = "manual" | "upstream";

/** 目标的动态运行状态（§12.2）。 */
export type TargetStatus =
  | "active"
  | "cooldown"
  | "half_open"
  | "quota_exhausted"
  | "key_invalid"
  | "no_key"
  | "disabled"
  | "missing_model"
  | "multiplier_unknown"
  | "multiplier_exceeded"
  | "call_price_exceeded"
  | "downstream_price_exceeded"
  | "downstream_missing_price"
  | "multiplier_stale";

/** RPM / TPM / 最大并发；null 表示不限（§17.1）。 */
export interface Limits {
  rpm: number | null;
  tpm: number | null;
  max_concurrency: number | null;
}

export interface SchedulingWeights {
  multiplier: number;
  reliability: number;
  first_token: number;
  throughput: number;
  cache_hit: number;
}

/**
 * 列表接口的分页信封（§7.4）。
 *
 * 服务端默认返回 200 条、最多 1000 条；\`total\` 大于 \`data.length\` 就说明
 * 被截断了，界面要明说，不能让人以为配置里就只有这么多。
 */
export interface Page<T> {
  data: T[];
  total: number;
  limit: number;
  offset: number;
}

export interface Group {
  id: string;
  name: string;
  /** 只有前缀；完整 Key 仅在创建与重新生成时返回一次。 */
  key_prefix: string;
  multiplier_limit: string;
  weights: SchedulingWeights;
  queue_capacity: number;
  /** 层内目标全忙时的最长排队时间；0 表示跟随请求总超时。 */
  max_wait_secs: number;
  allow_degrade: boolean;
  allow_managed_background: boolean;
  /** 绑定的下游 Sub2API 分组 ID（可选；优先于名称匹配）。 */
  downstream_group_id: number | null;
  /** 绑定的下游 Sub2API 分组名（可选；均空时按分组名自动匹配）。 */
  downstream_group_name: string | null;
  /** 命中下游 Sub2API 分组时是否启用倍率与绝对价格门控。 */
  enforce_downstream_price: boolean;
  /** 分组级独立按次单价上限（不依赖下游 Sub2API；null 表示不设固定硬顶）。 */
  call_price_limit: string | null;
  /** 按次模型开关：开启后同层严格优先选有效单次价最低的目标。 */
  per_call_lowest_price_first: boolean;
  /** 当前命中的下游 Sub2API 分组生效倍率（未启用或未匹配时为 null）。 */
  downstream_rate_multiplier: string | null;
  logical_models: number;
  dispatch_targets: number;
  /** 该分组当前的告警（§6.3）。 */
  alerts: GroupAlert[];
}

/** 一条分组级告警（§6.3）。 */
export interface GroupAlert {
  level: "danger" | "warn";
  text: string;
}

export interface DownstreamGroupSummary {
  id: number;
  name: string;
  platform: string;
  rate_multiplier: string;
  effective_rate_multiplier: string;
  image_rate_independent: boolean;
  image_rate_multiplier: string | null;
  models: number;
}

export interface DownstreamPreviewBlock {
  group_id: string;
  group_name: string;
  logical_model: string;
  account_id: string;
  account_name: string;
  upstream_model: string;
  kind: "snapshot_stale" | "binding_unmatched" | "missing_price" | "price_exceeded";
  reason: string;
  would_block_now: boolean;
}

export interface DownstreamPricing {
  enabled: boolean;
  base_url: string;
  allow_private_network: boolean;
  refresh_secs: number;
  cny_per_usd: string;
  max_stale_secs: number;
  peak_tz_offset_hours: number;
  fail_closed_on_missing_price: boolean;
  fail_closed_on_stale: boolean;
  has_admin_token: boolean;
  refreshed_at: number | null;
  stale: boolean;
  last_error: string | null;
  groups: DownstreamGroupSummary[];
  preview_blocked: DownstreamPreviewBlock[];
}

export interface DownstreamPricingPatch {
  enabled?: boolean;
  base_url?: string;
  allow_private_network?: boolean;
  refresh_secs?: number;
  cny_per_usd?: string;
  max_stale_secs?: number;
  peak_tz_offset_hours?: number;
  fail_closed_on_missing_price?: boolean;
  fail_closed_on_stale?: boolean;
  /** 留空或省略保持不变；传非空字符串覆盖并密封落库。 */
  admin_token?: string;
  clear_admin_token?: boolean;
}

/** 后台目录托管连续失败时提供。时间均为 Unix 秒，重试时间是预计值。 */
export interface ModelSyncFailure {
  code: "empty_catalog" | "upstream_http" | "transport" | "invalid_config" | "invalid_response" | "no_key" | "sync_failed";
  upstream_status: number | null;
  consecutive_failures: number;
  failed_at: number;
  retry_at: number;
}

export interface Account {
  id: string;
  /** 所属分组；`null` 表示未分配，账号不参与任何调度（§4.2.3）。 */
  group_id: string | null;
  name: string;
  base_url: string;
  management_url: string | null;
  preferred_protocol: Protocol;
  adaptive_protocol: boolean;
  /** 账号级媒体端点能力声明（null 表示沿用传统协议族推测规则）。 */
  media_capabilities?: MediaCapability[] | null;
  default_priority: number;
  calibration: string;
  multiplier_mode: MultiplierMode;
  manual_multiplier: string;
  /** 此刻真正生效的有效倍率，已含动态刷新结果与校准系数。 */
  effective_multiplier: string;
  multiplier_status: MultiplierStatus;
  /** 倍率已过期多少秒；仅宽限期内有值。 */
  multiplier_stale_for: number | null;
  multiplier_error: string | null;
  new_api_user_id: string | null;
  /** 是否已保存 New API 访问令牌。令牌本身绝不回吐。 */
  has_new_api_token: boolean;
  /** 倍率取自哪个分组（Sub2API 恒为 null）。 */
  multiplier_group: string | null;
  /** 分组是怎么定下来的：token / user / highest_fallback。 */
  multiplier_group_source: string | null;
  /** 分组与倍率来源说明文案（hover 展示）。 */
  multiplier_note?: string | null;
  /** 账号自己没填凭据、但该 Base URL 配了站点级凭据（§6.4）。 */
  uses_site_credentials: boolean;
  limits: Limits;
  allow_private_network: boolean;
  enabled: boolean;
  /** 分组备用账号：日常不参与调度，仅当同分组正常账号全部不可用时接管。 */
  is_backup: boolean;
  /** 模型自动同步：全量托管上游模型，忽略选择集（§16.2）。 */
  auto_sync: boolean;
  /** 账号级"隐藏原始模型"：打开后只暴露设置了"下游模型名"的模型。 */
  hide_original: boolean;
  /** 最近成功拉取模型目录的时间。 */
  model_synced_at: number | null;
  model_sync_failure: ModelSyncFailure | null;
  /** 当前启用中的调度目标里，带有按次单价的模型数量。 */
  call_price_models?: number;
  /** 账号级健康摘要（§6.9）：列表行内徽标用它。 */
  health: AccountHealth;
  /** 账号级盈利、余额与健康异常摘要（停用账号为 none）。 */
  issues?: AccountIssues;
  /** 账号内 Key 池的元数据（§4.2.1）。**不含明文**，只有标签、限额与摘要前缀。 */
  keys: AccountKey[];
  /** 本次保存一并同步更新的其他分组同名账号。 */
  synced_accounts?: SyncedAccount[];
}

export interface AccountIssues {
  severity: "danger" | "warn" | "none";
  loss_count: number;
  unpriced_count: number;
  missing_cost_count: number;
  low_balance: boolean;
  reasons?: string[];
}

export interface SyncedAccount {
  id: string;
  group_id: string;
  group_name: string;
  name: string;
}

export interface DeleteAccountResult {
  deleted_ids: string[];
  deleted_peers: SyncedAccount[];
}

export type BatchAccountAction =
  | "enable"
  | "disable"
  | "set_backup"
  | "unset_backup"
  | "move_group"
  | "clear_faults"
  | "delete";

export interface BatchAccountsResult {
  action: BatchAccountAction;
  affected_ids: string[];
  notice: string;
  cleared_targets?: number;
  moved_count?: number;
  deleted_ids?: string[];
  deleted_peers?: SyncedAccount[];
}

/// 账号内的一把 Key。**默认不含明文**（§23.2）。
export interface AccountKey {
  id: string;
  label: string;
  enabled: boolean;
  limits: Limits;
  /// 凭据摘要前 8 位，用于在同一账号的多把 Key 之间对号。
  digest_prefix: string;
  /// 脱敏后的凭据：首尾可见、中间打星。可直接展示，**不可提交回后端**。
  masked: string;
  health: AccountKeyHealth;
}

/// 一把 Key 的健康摘要（§4.2.1）。
export interface AccountKeyHealth {
  id: string;
  label: string;
  enabled: boolean;
  digest_prefix: string;
  limits: Limits;
  /// active / quota_exhausted / key_invalid / half_open
  status: string;
  /// 熔断冷却剩余秒数。
  cooldown_secs: number | null;
  /// 当前在途请求数。
  inflight: number;
  /// 是否曾被判定"上游说凭据不对"且还没被一次成功推翻。
  ///
  /// 硬停有自证窗口：窗口到期后 status 会回到 active，标记却还在。面板据此
  /// 提示"这个故障是什么时候出现的"，并给出「清除失效标记」的出口。
  auth_proves_invalid: boolean;
}

/// 提交给后台的一把 Key（§4.2.1）。
///
/// \`api_key\` 留空表示"保持已保存的那把不变"——后台从不回吐明文，所以"没改"
/// 在传参上就是"有 id、没明文"。没有 \`id\` 的条目会被当作新增。
export interface AccountKeyInput {
  id?: string;
  api_key?: string;
  label?: string;
  limits?: Limits;
  enabled?: boolean;
}

/** 账号级健康摘要（§6.9）。 */
export interface AccountHealth {
  /** active / cooldown / half_open / quota_exhausted / key_invalid / no_key / disabled */
  status: string;
  reason: string | null;
  /** 该账号下的目标状态计数。 */
  targets: Record<string, number>;
  target_total: number;
  /** 逐把 Key 的状态（§4.2.1）。 */
  keys: AccountKeyHealth[];
  /** Key 总数与其中启用的数量。 */
  key_total: number;
  key_enabled: number;
}

/** 账号模型目录里的一行（§16.2 / §16.4）。 */
export interface AccountModel {
  upstream_model: string;
  /** 下游模型名；未设置时等于上游模型名。 */
  public_name: string;
  /** 第一次出现在这个账号目录里的时间（unix 秒），按"最近新增"筛选时用。 */
  discovered_at: number;
  /** 下游实际可用的全部名称；账号隐藏原始名且未设下游模型名时为空。 */
  exposed_names: string[];
  selected: boolean;
  /** 上游列表已消失但仍在选择集内：停止新请求（§16.5）。 */
  missing: boolean;
  /** 仅"获取模型"响应里有意义：本次拉取新出现的模型。 */
  is_new: boolean;
  /** 管理员明确停用过的模型（§16.2）。与"从没出现过"分开。 */
  excluded: boolean;
  /**
   * 账号是否处于"模型自动同步"（托管）状态（§16.2）。
   *
   * 托管时上游全部模型由后台接管：界面不能再用库里那份手动选择集标记来说明
   * "在不在调度"，此时 selected 已经是折算后的有效状态（= 没有消失），
   * excluded 恒为 false（2026-10-15 修订）。
   */
  managed: boolean;
  /** 上游 API 自动拉取的按次基准单价（未乘有效倍率）。 */
  upstream_call_price?: string | null;
  /** 管理员手动设定的按次基准单价（优先于 upstream_call_price）。 */
  manual_call_price?: string | null;
  /** 结合账号当前有效倍率折算后的实际按次单价（基准按次价 × 有效倍率）。 */
  effective_call_price?: string | null;
  /** 服务端计算本行有效价时实际采用的账号有效倍率。 */
  effective_multiplier?: string | null;
  /** 当前生效按次单价的来源。 */
  call_price_source?: CallPriceSource | null;
  /** 上游计费模式（token / per_request / image / video）。 */
  upstream_billing_mode?: string | null;
  /** 上游报价币种（为空默认 USD）。 */
  upstream_price_currency?: string | null;
  /** 上游 Token 输入基准价（每百万 Token，未乘倍率）。 */
  upstream_input_price?: string | null;
  /** 上游 Token 输出基准价（每百万 Token，未乘倍率）。 */
  upstream_output_price?: string | null;
  /** 上游 Token 缓存读基准价（每百万 Token，未乘倍率）。 */
  upstream_cache_read_price?: string | null;
  /** 上游 Token 缓存写基准价（每百万 Token，未乘倍率）。 */
  upstream_cache_write_price?: string | null;
  /** 管理员手动设定的 Token 基准单价覆盖（USD/MTok，未乘倍率）。 */
  manual_input_price?: string | null;
  manual_output_price?: string | null;
  manual_cache_read_price?: string | null;
  manual_cache_write_price?: string | null;
  /** 结合当前有效倍率折算后的 Token 实付单价（USD/MTok，折后）。 */
  effective_input_price?: string | null;
  effective_output_price?: string | null;
  effective_cache_read_price?: string | null;
  effective_cache_write_price?: string | null;
  /** 命中的下游 Sub2API 有效售价（折后；未启用门控时为参考展示值）。 */
  downstream_call_price?: string | null;
  downstream_call_price_tiers?: Record<string, string>;
  downstream_video_per_sec?: string | null;
  downstream_video_price_tiers?: Record<string, string>;
  downstream_input_price?: string | null;
  downstream_output_price?: string | null;
  downstream_cache_read_price?: string | null;
  downstream_cache_write_price?: string | null;
  /** 官方基准价（USD/MTok，来自 models.dev 或内置国模锚点）。 */
  official_input_price?: string | null;
  official_output_price?: string | null;
  official_cache_read_price?: string | null;
  official_cache_write_price?: string | null;
  official_price_source?: string | null;
  official_matched_model?: string | null;
  /** 下游定价门控评估状态："missing_price" / "price_exceeded" / "ok"。 */
  downstream_price_status?: "missing_price" | "price_exceeded" | "ok" | null;
  /** 下游定价门控拦截原因。 */
  downstream_price_reason?: string | null;
  /** 上游按次/生图多档位基准单价（未乘倍率）。 */
  upstream_call_price_tiers?: Record<string, string>;
  /** 上游视频按秒基准单价（未乘倍率）。 */
  upstream_video_price?: string | null;
  /** 结合当前有效倍率折算的有效视频按秒单价。 */
  effective_video_price?: string | null;
  /** 上游视频分辨率分档按秒基准单价（未乘倍率）。 */
  upstream_video_price_tiers?: Record<string, string>;
  /** 模型级媒体端点能力覆盖（null 表示继承账号级配置）。 */
  media_capabilities?: MediaCapability[] | null;
}

/** 同步账号模型按次价格的响应（启用下游定价门控时一并刷新下游）。 */
export interface CallPriceRefreshResult {
  models: AccountModel[];
  total_models: number;
  priced_models: number;
  updated_models: number;
  source: string;
  notice: string;
  downstream_synced?: boolean | null;
  downstream_error?: string | null;
}

/** 分组下游账号目录里可直接选择的模型。 */
export interface AvailableModel {
  public_name: string;
  accounts: string[];
}

/** 兼容旧接口：上游模型名 → 下游模型名（§16.4）。 */
/** 取消勾选前的二次确认行（§16.3）：最近 24 小时的调用次数。 */
export interface SelectionWarning {
  public_name: string;
  calls: number;
}

export type TargetRef = Pick<DispatchTarget, "id" | "account_id" | "upstream_model">;

export interface LogicalModel {
  id: string;
  group_id: string;
  name: string;
  enabled: boolean;
  /** 模型级按次单价上限（null 表示继承分组级上限）。 */
  call_price_limit?: string | null;
  /** 生效的按次单价上限（模型级覆盖分组级）。 */
  effective_call_price_limit?: string | null;
  dispatch_targets: number;
  targets: TargetRef[];
  aliases: string[];
  /** 是否会出现在 /v1/models 中。 */
  listed: boolean;
}

/** 综合评分与五个分维得分（Scoring Engine v2）。 */
export interface Score {
  total: number;
  multiplier: number;
  reliability: number;
  first_token: number;
  throughput: number;
  cache_hit: number;
  samples: number;
  /** 时间衰减后的有效样本量。评分采信的是它，不是累计条数。 */
  effective_samples: number;
  /** 仅计成功请求的有效性能样本量。 */
  effective_perf_samples?: number;
  /** 判定可信的有效样本量门槛，由后端下发，界面不得写死。 */
  warm_threshold: number;
  /** 有效样本量不足门槛时性能各维用的是保守中性分。 */
  warm: boolean;
  /** 成功性能样本是否已达热身门槛。 */
  perf_warm?: boolean;
  /** 探索口粮（基础探活保底 + UCB 冷启动额外权重）。 */
  exploration: number;
  /** Softmax 核心权重 `exp(10·(score - s_max))`。 */
  core_weight?: number;
  /** 层内抽签权重（`core_weight + exploration`）。 */
  draw_weight?: number;
  /** 实时在途并发削峰阻尼系数（0-1；1.0 表示未削峰）。 */
  inflight_damping?: number;
  /** 乘法可靠度软门控系数（可靠度 ≥ 0.75 或样本 < 3 时为 1.0）。 */
  reliability_gate?: number;
  /** 过期倍率降权系数（未过期 1.0，过期 0.8）。 */
  stale_penalty?: number;
  /** 是否因高失败率进入劣质探活档（有效样本 ≥ 3 且成功率 < 50%）。 */
  degraded?: boolean;
  /** 延迟长尾抖动与有效延迟（mean + 0.5·dev，毫秒）。 */
  first_token_dev_ms?: number | null;
  total_dev_ms?: number | null;
  effective_first_token_ms?: number | null;
  effective_total_ms?: number | null;
  /** 当前生效延迟评分口径。 */
  latency_mode?: "first_token" | "total" | "none";
  /** 成本维度的计分基准：按有效单次价格相对比值，或按有效倍率。 */
  pricing_basis?: "per_call" | "multiplier";
  /** 按次价格分是否叠加了生效按次单价上限（50% 上限余量 + 50% 同层比价）。 */
  has_call_price_limit?: boolean;
  active_dimensions?: {
    latency: boolean;
    throughput: boolean;
    cache_hit: boolean;
  };
  /** 静态权重贡献（得分 × 配置权重 ÷ 100）。 */
  contribution: {
    multiplier: number;
    reliability: number;
    first_token: number;
    throughput: number;
    cache_hit: number;
  };
  /** Scoring v2 动态归一化后的实际加权贡献（活跃维度之和即门控前总分）。 */
  effective_contribution?: {
    multiplier: number;
    reliability: number;
    first_token: number;
    throughput: number;
    cache_hit: number;
  };
}

/** 调度视图「首字 / 速度」两列背后的样本（§6.5）。 */
export interface TargetStatsSample {
  /** 该目标在这个维度上采到的**累计**样本条数。 */
  samples: number;
  /** 时间衰减后的有效样本量；它才是评分采信的数字（§9.4）。 */
  effective_samples: number;
  /** 可信门槛，由后端下发（§9.4）。 */
  warm_threshold: number;
  /** 有效样本量是否已够门槛；不够时数字只作参考（§9.4）。 */
  warm: boolean;
  /** 这些样本来自哪种下游协议。 */
  protocol: Protocol;
  /** 是否流式请求的样本。 */
  streaming: boolean;
}

export interface DispatchTarget {
  id: string;
  logical_model_id: string;
  account_id: string;
  upstream_model: string;
  /** 层内实时预计分配比例（0-1），已计入在途并发阻尼。 */
  share: number;
  /** 不含在途并发阻尼的理论基准分配比例（0-1）。 */
  base_share?: number;
  /** 原始缓存命中率（0-1）；从没采到过时为 null。 */
  cache_hit_rate: number | null;
  /** 实际生效的优先级：统一来自账号默认人工优先级。 */
  priority: number;
  /** 所属账号是否为分组备用账号。 */
  is_backup?: boolean;
  limits: Limits;
  /** 账号默认值与目标覆盖合并后的实际限制。 */
  effective_limits: Limits;
  enabled: boolean;
  status: TargetStatus;
  cooldown_secs: number | null;
  inflight: number;
  /** 所属账号跨模型聚合的当前在途请求数。 */
  account_inflight?: number;
  score: Score | null;
  /** 首字延迟的当前 EWMA（毫秒）；一项样本都没采到时为 null（§6.5）。 */
  first_token_ms: number | null;
  /** 输出速度的当前 EWMA（token/秒）（§6.5）。 */
  output_tps: number | null;
  /** 非流式总延迟的当前 EWMA（毫秒）（§6.5）。 */
  total_ms: number | null;
  stats: TargetStatsSample | null;
  /** 暂停原因；正常参与调度时为 null（§6.5）。 */
  pause_reason: string | null;
  /** 熔断器最近故障诊断摘要。 */
  last_error_code?: string | null;
  last_upstream_status?: number | null;
  last_error_at?: number | null;
  consecutive_failures?: number;
  cooldown_level?: number;
  /** 上游 API 拉取的按次基准单价。 */
  upstream_call_price?: string | null;
  /** 手动覆盖的按次基准单价。 */
  manual_call_price?: string | null;
  /** 当前生效的按次基准单价。 */
  base_call_price?: string | null;
  /** 结合当前账号有效倍率折算的实际按次单价。 */
  effective_call_price?: string | null;
  /** 按次单价来源。 */
  call_price_source?: CallPriceSource | null;
  /** 生效的分档按次单价（已乘账号有效倍率；手动覆盖价时为空表）。 */
  call_price_tiers?: Record<string, string>;
  /** 视频按秒基准单价（未乘有效倍率）。 */
  video_per_sec?: string | null;
  /** 生效的视频按秒单价（已乘账号有效倍率）。 */
  effective_video_per_sec?: string | null;
  /** 生效的视频分辨率分档按秒单价（已乘账号有效倍率）。 */
  video_price_tiers?: Record<string, string>;
  /** 若被按次上限或下游定价门控拦截，返回具体可读原因。 */
  price_block_reason?: string | null;
  /** 若静态放行但某些高档位（如 4K / 1080p）存在倒挂风险，返回提示文案。 */
  tier_risk_notice?: string | null;
  /** 命中的下游 Sub2API 模型有效按次售价（已乘下游倍率并向下取整）。 */
  downstream_call_price?: string | null;
  /** 命中的下游 Sub2API 模型分档有效按次售价（已乘下游倍率并向下取整）。 */
  downstream_call_price_tiers?: Record<string, string>;
  /** 命中的下游 Sub2API 模型有效视频按秒售价（已乘下游倍率并向下取整）。 */
  downstream_video_per_sec?: string | null;
  /** 命中的下游 Sub2API 模型视频分辨率分档有效售价（已乘下游倍率并向下取整）。 */
  downstream_video_price_tiers?: Record<string, string>;
  /** Token 计费价格来源："manual" / "upstream"。 */
  token_price_source?: "manual" | "upstream" | null;
  /** 生效的上游 Token 基准单价（每百万 Token，未乘倍率）。 */
  base_input_price?: string | null;
  base_output_price?: string | null;
  base_cache_read_price?: string | null;
  base_cache_write_price?: string | null;
  /** 结合当前有效倍率与汇率折算后的上游 Token 实付单价（USD/MTok，折后）。 */
  effective_input_price?: string | null;
  effective_output_price?: string | null;
  effective_cache_read_price?: string | null;
  effective_cache_write_price?: string | null;
  /** 命中的下游 Sub2API 模型有效 Token 售价（USD/MTok，已乘下游倍率并向下取整）。 */
  downstream_input_price?: string | null;
  downstream_output_price?: string | null;
  downstream_cache_read_price?: string | null;
  downstream_cache_write_price?: string | null;
  /** 官方基准价（USD/MTok，来自 models.dev 或内置国模锚点）。 */
  official_input_price?: string | null;
  official_output_price?: string | null;
  official_cache_read_price?: string | null;
  official_cache_write_price?: string | null;
  official_price_source?: string | null;
  official_matched_model?: string | null;
  /** 模型级媒体端点能力覆盖（null 表示继承账号级）。 */
  media_capabilities?: MediaCapability[] | null;
  /** 生效的媒体端点能力集合（模型级优先于账号级）。 */
  effective_media_capabilities?: MediaCapability[] | null;
}

export interface RequestRecord {
  request_id: string;
  started_at: number;
  duration_ms: number;
  protocol: Protocol;
  streaming: boolean;
  group_id: string | null;
  logical_model: string | null;
  target_id: string | null;
  account_id: string | null;
  key_id?: string | null;
  key_label?: string | null;
  upstream_model: string | null;
  request_bytes: number;
  upstream_status: number | null;
  http_status: number;
  error_code: string | null;
  /** 实际使用的上游端点；跨协议时与下游入口不同。 */
  endpoint: string | null;
  /** 为完成请求丢弃的白名单能力，逗号分隔；无降级时为 null（§14.8）。 */
  degraded: string | null;
  effective_multiplier: string | null;
  cheapest_multiplier: string | null;
  dearest_multiplier: string | null;
  effective_call_price?: string | null;
  cheapest_call_price?: string | null;
  dearest_call_price?: string | null;
  attempts: number;
  queued_ms: number;
  sticky_hit: boolean;
  /** 绑定目标是否真的被用上；hit=true 且 kept=false 是"有绑定但被抽走了"（§24.1）。 */
  sticky_kept: boolean | null;
  /** 首个语义块到达耗时（毫秒）；非流式或上游未给时为 null（§6.6）。 */
  first_token_ms: number | null;
  /** 上游上报的输入/输出 Token；没上报就是 null，不做估算（§6.8）。 */
  input_tokens: number | null;
  output_tokens: number | null;
  /** 产生这条记录时的配置快照版本。 */
  config_version: number | null;
  /** 为保住前缀缓存等待的毫秒数；与 queued_ms 分开（§6.6、§24.1）。 */
  sticky_wait_ms: number | null;
  /** 这次粘性等待用的缓存新鲜度系数（§10.3 的三档）。 */
  sticky_freshness: number | null;
  /** 全程平均速度，包含排队、失败尝试和首字等待。 */
  output_tps: number | null;
  /** 最后一次成功投递在首字之后的持续速度。样本不足时为 null。 */
  stream_tps: number | null;
  /** 参与调度且成功的请求，已读缓存占总输入的比例（0 到 1）。 */
  cache_hit: number | null;
  /** 重试后成功，与 recovered 筛选一致。 */
  recovered: boolean;
  /** Token 细分（§11.6）：缓存读/写与思考。上游没上报就是 null，不估算。 */
  cache_read_tokens: number | null;
  cache_write_tokens: number | null;
  reasoning_tokens: number | null;
  /** 有效倍率来源：auto / manual（§24.1）。 */
  multiplier_source: string | null;
  /** 记录时刻的额度状态（§24.1）。 */
  quota_status: string | null;
  /** 候选过滤原因摘要，形如 "倍率超限×2,能力不支持×1"（§24.1）。 */
  filter_summary: string | null;
  /** 本地价格保护拦截的固定分类与候选数，无明确分类时为 null。 */
  price_filters: Record<string, number> | null;
  /** 503 且没有实际投递时，最早可再次试探的候选为何被暂缓。 */
  probe_delay: "rejected_route" | "model_outage" | "service_unavailable" | null;
  /** 候选过滤原因的**具体**说明：哪个账号、哪项能力、哪个端点（§24.1）。 */
  filter_details: string | null;
  /** 最终选中的层（优先级数字）（§24.1）。 */
  selected_layer: number | null;
  /** 因为"上游不接受这个思考档位"而在同一目标内重发的次数（§14.6）。 */
  effort_retries: number;
  /** 每次上游尝试的明细（§6.6）。 */
  attempts_detail: AttemptRecord[];
}

export type RequestStatus = "ok" | "error" | "failed" | "recovered";

/** 请求记录查询条件。未提供的字段不会出现在查询串中。 */
export interface RequestFilters {
  limit?: number;
  offset?: number;
  since?: number;
  until?: number;
  request_id?: string;
  group_id?: string;
  logical_model?: string;
  target_id?: string;
  upstream_model?: string;
  http_status?: number;
  sort_by?: "started_at" | "duration_ms" | "http_status";
  sort_dir?: "asc" | "desc";
  account_id?: string;
  status?: RequestStatus;
  error_code?: string;
}

export interface RequestPage {
  data: RequestRecord[];
  /** 符合查询条件的总数，不只是当前页条数。 */
  total: number;
}

/** 一次上游尝试的明细（§6.6）。 */
export interface AttemptRecord {
  seq: number;
  target_id: string | null;
  account_id: string | null;
  key_id?: string | null;
  key_label?: string | null;
  upstream_model: string | null;
  endpoint: string | null;
  started_at: number;
  duration_ms: number;
  /** 本次投递的结果类别。权限拒绝和历史校验失败只含固定的原因标记。 */
  outcome: string;
  error_code: string | null;
  /** 这一次尝试真正从上游拿到的状态码；网关自己判定的失败是 null（§6.6）。 */
  upstream_status: number | null;
  /** 这一次尝试实际发出去的思考档位；null = 不指定（§14.6）。 */
  effort: string | null;
  /** 这次失败是否计入尝试预算；廉价失败不计（§13.1）。 */
  counts_against_budget: boolean;
}

export interface MultiplierAlert {
  account_id: string;
  name: string;
  stale_for?: number | null;
}

export interface RecentError {
  request_id: string;
  started_at: number;
  logical_model: string | null;
  target_id: string | null;
  http_status: number;
  error_code: string | null;
}

export interface RecentChange {
  occurred_at: number;
  actor: string;
  action: string;
  object: string;
  result: string;
}

/** 概览趋势图的一个小时桶（§6.2）。 */
export interface TrendPoint {
  bucket_start: number;
  requests: number;
  success: number;
  disconnected: number;
}

export interface FailureGroup {
  group_id: string | null;
  logical_model: string | null;
  http_status: number;
  error_code: string | null;
  failures: number;
  last_at: number;
}

export interface SystemActivity {
  /** 网关请求，从进入到结束或取消，含等待上游首包的时间。 */
  in_flight: number;
  /** 所有分组中的等待数，含不限容量的队列。 */
  queued: number;
  /** 占用运行名额的托管任务，与网关请求分开计数。 */
  managed_tasks: number;
}

export interface Overview extends SystemActivity {
  config_version: number;
  groups: number;
  logical_models: number;
  /** 当前下游可用的模型名数量（一个模型的多个名称会分别计数）。 */
  listable_models: number;
  /** 零目标、因此没有出现在 /v1/models 里的模型数。 */
  unlisted_models: number;
  dispatch_targets: number;
  target_status: Partial<Record<TargetStatus, number>>;
  multiplier_stale: MultiplierAlert[];
  multiplier_unknown: MultiplierAlert[];
  /** 超过半数账号同一轮刷新失败：探针侧系统性故障（§11.4）。 */
  probe_systemic_failure: boolean;
  sticky_bindings: number;
  dropped_request_records: number;
  master_key_from_env: boolean;
  /** 数据目录（§6.1）：主密钥、SQLite 与临时文件都在这里。 */
  data_dir: string;
  /** 运行指标的统计窗口，当前固定为 24 小时。 */
  window_secs: number;
  /** 保留期为 0：明细不落库，这里的数字来自内存汇总，只覆盖当日（§24.2）。 */
  retention_off: boolean;
  requests: number;
  successful: number;
  disconnected: number;
  latency_samples: number;
  failure_groups: FailureGroup[];
  recent_requests: Pick<RequestRecord, "request_id" | "started_at" | "logical_model" | "protocol" |
    "streaming" | "duration_ms" | "http_status" | "error_code" | "attempts">[];
  success_rate: number | null;
  avg_latency_ms: number | null;
  p50_latency_ms: number | null;
  p95_latency_ms: number | null;
  queue_timeouts: number;
  recent_errors: RecentError[];
  recent_changes: RecentChange[];
  /** 趋势图的桶宽（秒），当前为 3600。 */
  trend_bucket_secs: number;
  /** 近 24 小时的请求趋势，空桶已由后端补齐。 */
  trend: TrendPoint[];
}

export interface Settings {
  request_timeout_secs: number;
  stream_idle_timeout_secs: number;
  first_content_grace_secs?: number;
  keep_alive_interval_secs?: number;
  client_gone_drain_secs?: number;
  max_request_bytes: number;
  retention_days: number;
  /** Responses 可重放状态的保留天数（§15.2）。 */
  response_state_days: number;
  shutdown_grace_secs: number;
  multiplier_refresh_secs: number;
  /** 模型自动同步间隔秒数（§16.2）。 */
  model_sync_secs: number;
  /** 内置能力目录版本（§6.7）。 */
  capability_catalog_revision: string;
  /** 协议适配层版本（§6.7）。它变了，学到的能力证据会整体失效。 */
  adapter_version: string;
  version: string;
  /** 修改后需要下一次重启才能生效的字段。 */
  restart_required: string[];
  /** 每个可编辑设置允许的最小/最大值。 */
  limits: Record<string, { min: number; max: number }>;
}

/** 设置接口允许通过 PATCH 修改的数字字段。 */
export type SettingsNumericField =
  | "request_timeout_secs"
  | "stream_idle_timeout_secs"
  | "client_gone_drain_secs"
  | "max_request_bytes"
  | "retention_days"
  | "response_state_days"
  | "shutdown_grace_secs"
  | "multiplier_refresh_secs"
  | "model_sync_secs";

export interface StorageStats {
  db_bytes: number;
  wal_bytes: number;
  shm_bytes: number;
  page_size: number;
  page_count: number;
  freelist_pages: number;
  freelist_bytes: number;
  auto_vacuum_mode: string;
  journal_mode: string;
  request_records_count: number;
  request_attempts_count: number;
  response_states_count: number;
  audit_log_count: number;
}

export type StorageMaintenanceAction = "checkpoint" | "incremental_vacuum" | "optimize";

export interface StorageStatsResponse {
  storage: StorageStats;
  sticky_bindings: number;
}

export interface StorageMaintenanceResponse {
  ok: boolean;
  result: { action: string; detail: string };
  storage: StorageStats;
}

export type SettingsPatch = Partial<Pick<Settings, SettingsNumericField>>;

/** 站点级 New API 凭据：一个 Base URL 配一次，账号自动继承（§6.4）。 */
export interface NewApiSite {
  base_url: string;
  user_id: string;
}

/** Sub2API 站点级登录会话凭据摘要（令牌经主密钥密封落库，绝不回吐明文）。 */
export interface Sub2ApiSite {
  base_url: string;
  has_refresh_token: boolean;
  has_access_token: boolean;
  access_expires_at: number | null;
  last_refreshed_at: number | null;
  last_error: string | null;
  alias_urls?: string[];
  updated_at: number;
}

/** 测试 Sub2API 站点会话凭据并返回模型广场或账单流水反推统计的结果。 */
export interface Sub2ApiSiteTestResult {
  site: Sub2ApiSite;
  groups: number;
  models: number;
  per_call_models: number;
  source?: "model_plaza" | "usage_fallback";
  /** 本次验证通过后自动唤醒后台价格同步的启用账号数。 */
  triggered_accounts?: number;
}

/** 同步执行倍率探测后的结果。 */
export interface MultiplierRefreshResult {
  refreshed: boolean;
  effective_multiplier: string;
  /** 某些上游不提供观察时间时后端会返回 null。 */
  observed_at: number | null;
  notice: string;
}

/** 批量刷新倍率的结果：逐账号收集，一个失败不影响其余（§11.3）。 */
export interface BatchMultiplierRefreshResult {
  total: number;
  refreshed: number;
  failed: number;
  results: {
    account_id: string;
    name: string;
    effective_multiplier: string;
    observed_at: number | null;
  }[];
  errors: { account_id: string; name: string; error: string }[];
  notice: string;
}

/** 批量同步上游模型与上下游定价的结果：逐账号收集，一个失败不影响其余（§16.2）。 */
export interface BatchModelSyncResult {
  total: number;
  synced: number;
  failed: number;
  managed_total?: number;
  managed_synced?: number;
  price_total?: number;
  price_refreshed?: number;
  downstream_synced?: boolean | null;
  downstream_error?: string | null;
  results: {
    account_id: string;
    name: string;
    mode?: "managed" | "pricing_only";
    managed_models: number;
    priced_models?: number;
  }[];
  errors: { account_id: string; name: string; error: string }[];
  notice: string;
}

/** 成本页的一条账号流量行（§6.8）。 */
export interface CostAccountRow {
  account_id: string;
  name: string;
  requests: number;
  /** 该账号在该逻辑模型上的 Token 用量（上游没上报时为 0）。 */
  tokens: number;
  token_requests: number;
  share: number;
  effective_multiplier: string | null;
  base_call_price?: string | null;
  effective_call_price?: string | null;
  call_price_source?: CallPriceSource | null;
  call_requests?: number;
  call_cost?: string | null;
}

/** 成本页的一个逻辑模型块（§6.8）：绝不跨模型加总。 */
export interface CostModel {
  group_id: string;
  logical_model: string;
  /** 该模型的计费口径：纯按次、按次与按倍率混合、或纯按倍率。 */
  billing_mode: "per_call" | "mixed" | "multiplier" | "unpriced";
  multiplier_requests: number;
  multiplier_comparable_requests: number;
  call_comparable_requests: number;
  token_requests: number;
  requests: number;
  tokens: number;
  /** 该模型块的占比口径：tokens 或 requests。 */
  share_basis: "tokens" | "requests";
  accounts: CostAccountRow[];
  weighted_avg_multiplier: string | null;
  cheapest_multiplier: string | null;
  dearest_multiplier: string | null;
  /** 只比较请求当时的合格最低价。混合计费分别显示，不合并成单一比例。 */
  saving_vs_cheapest: number | null;
  single_target: boolean;
  /** 按次计费样本请求数。 */
  call_requests: number;
  /** 加权平均有效按次单价。 */
  weighted_avg_call_price?: string | null;
  /** 区间内累计按次总花费（同模型同币种口径）。 */
  total_call_cost?: string | null;
  /** 候选池最便宜有效按次单价。 */
  cheapest_call_price?: string | null;
  /** 候选池最贵有效按次单价。 */
  dearest_call_price?: string | null;
  /** 按次口径下的可再省比例。 */
  call_saving_vs_cheapest?: number | null;
  /** 倍率口径下的可再省比例。 */
  multiplier_saving_vs_cheapest?: number | null;
}

export interface TrafficExperience {
  final_success: number;
  cache_hit: number | null;
  cache_samples: number;
  cache_read_tokens: number | null;
  cache_write_samples: number;
  cache_write_tokens: number | null;
  median_stream_tps: number | null;
  stream_speed_samples: number;
  median_duration_ms: number | null;
  p95_duration_ms: number | null;
  duration_samples: number;
  mean_first_token_ms: number | null;
  mean_output_tps: number | null;
}

export interface ModelTraffic {
  since: number;
  until: number;
  requests: number;
  dispatched: number;
  reused: number;
  reselected: number;
  unbound_first: number;
  capped: boolean;
  summary: TrafficExperience;
  reused_cache_hit: number | null;
  reused_cache_samples: number;
  unbound_cache_hit: number | null;
  unbound_cache_samples: number;
  per_call_success: number;
  cache_price: {
    refreshed_at: number;
    as_of: number;
    input_usd_per_million: string;
    read_usd_per_million: string;
    estimated_read_savings_usd: number;
    write_usd_per_million: string | null;
    estimated_net_savings_usd: number | null;
  } | null;
  accounts: (TrafficExperience & {
    account_id: string;
    first: number;
    unbound_first: number;
  })[];
}

export interface RoutingProjection {
  revision: number;
  priority: number | null;
  backup: boolean | null;
  api_origins: number;
  total: number;
  items: { account_id: string; current: number; proposed: number }[];
  current_weights: SchedulingWeights;
  proposed_weights: SchedulingWeights;
}

export interface McpClient {
  id: string;
  name: string;
  group_id: string | null;
  access: "read" | "manage";
  origin: string;
  created_at: number;
  expires_at: number;
}

export interface CostView {
  period: "day" | "month";
  since: number;
  until: number;
  token_requests: number;
  total_requests: number;
  total_tokens: number;
  /** 保留期为 0：只统计当日，选了"本月"也只有当天数据（§24.2）。 */
  retention_off: boolean;
  /** 用量完整且总量大于零时按 Token；否则按请求数。 */
  share_basis: "tokens" | "requests";
  account_shares: {
    account_id: string;
    name: string;
    requests: number;
    tokens: number;
    share: number;
  }[];
  models: CostModel[];
}

/** 校准助手的返回：反算出的系数与依据（§6.8）。 */
export interface CalibrationResult {
  calibration: string;
  reported: string;
  /** 校准前的系数。新系数 = 它 × 站点报值 ÷ 本账号加权均倍率。 */
  previous_calibration: string;
  /** 本账号在该模型上的 Token 加权均倍率（已含校准前系数）。 */
  own_avg_multiplier: string;
  gateway_requests: number;
  input_tokens: number;
  output_tokens: number;
  notice: string;
}

export interface CalibrationRecord {
  id: string;
  logical_model: string;
  period_start: number;
  period_end: number;
  gateway_requests: number;
  reported: string;
  calibration: string;
  created_at: number;
}

/** 账号测试连接的结果（§6.4）。 */
export interface TestResult {
  ok: boolean;
  status: number;
  latency_ms: number;
  model: string;
  message: string;
  /** 逐把 Key 的结果（§4.2.1）：多 Key 账号最有用的诊断动作。 */
  keys?: TestKeyResult[];
  /** 通过测试的 Key 数量，与总数一起给出"2/3 可用"。 */
  healthy_keys?: number;
  key_total?: number;
}

/** 单把 Key 的测试结果。只带标签，不带凭据。 */
export interface TestKeyResult {
  id: string;
  label: string;
  enabled: boolean;
  ok: boolean;
  status: number;
  latency_ms: number;
  message: string;
}

export interface SetupStatus {
  needs_setup: boolean;
  master_key_from_env: boolean;
  /** 数据目录（§6.1）：主密钥、SQLite 与临时文件都在这里。 */
  data_dir: string;
}

/** 创建分组与重新生成 Key 的响应，`key` 是唯一一次出现的明文。 */
export interface KeyReveal {
  group: Group;
  key: string;
  notice: string;
}

export const PROTOCOL_LABELS: Record<Protocol, string> = {
  openai_chat: "OpenAI Chat",
  openai_responses: "OpenAI Responses",
  anthropic_messages: "Anthropic Messages",
  gemini: "Gemini",
};

export const MULTIPLIER_MODE_LABELS: Record<MultiplierMode, string> = {
  manual: "手动",
  sub2api: "自动 · Sub2API",
  new_api: "自动 · New API",
};

export const TARGET_STATUS_LABELS: Record<TargetStatus, string> = {
  active: "正常",
  cooldown: "冷却中",
  half_open: "半开试运行",
  quota_exhausted: "额度耗尽",
  key_invalid: "Key 失效",
  no_key: "没有可用 Key",
  disabled: "账号已停用",
  missing_model: "上游已下架",
  multiplier_unknown: "倍率未知",
  multiplier_exceeded: "倍率超限",
  call_price_exceeded: "按次超限",
  downstream_price_exceeded: "超下游售价",
  downstream_missing_price: "缺价严格停调",
  multiplier_stale: "倍率过期",
};

/** 上游端点的展示名。请求记录里用它说明这次实际打到了哪条路由。 */
export const ENDPOINT_LABELS: Record<string, string> = {
  chat_completions: "Chat",
  responses: "Responses",
  messages: "Messages",
  count_tokens: "CountTokens",
  responses_compact: "Compact",
  responses_input_tokens: "InputTokens",
  images_generations: "生图",
  images_edits: "改图",
  images_variations: "变体图",
  images_generations_async: "生图下单",
  images_edits_async: "改图下单",
  images_tasks: "生图任务",
  // Gemini 原生端点
  gemini_generate_content: "Gemini 生成",
  gemini_stream_generate_content: "Gemini 流式生成",
  gemini_count_tokens: "Gemini 计 Token",
  gemini_embed_content: "Gemini 向量",
  gemini_batch_embed_contents: "Gemini 批量向量",
  gemini_predict: "Gemini Predict",
  gemini_predict_long_running: "Gemini 异步预测",
  gemini_operations: "Gemini 任务",
  gemini_models: "Gemini 模型",
  gemini_files: "Gemini 文件",
  gemini_cached_contents: "Gemini 缓存",
  gemini_interactions: "Gemini Interactions",
  // 视频生成端点
  videos_create: "视频创建",
  videos_list: "视频列表",
  videos_retrieve: "视频查询",
  videos_delete: "视频删除",
  videos_cancel: "视频取消",
  videos_content: "视频下载",
  videos_remix: "视频 Remix",
  videos_generations: "视频生成",
  videos_edits: "视频编辑",
  videos_extensions: "视频扩展",
  ark_video_tasks_create: "Ark 视频下单",
  ark_video_tasks_get: "Ark 视频查询",
  ark_video_tasks_delete: "Ark 视频删除",
  minimax_video_create: "MiniMax 视频下单",
  minimax_video_query: "MiniMax 视频查询",
  minimax_file_retrieve: "MiniMax 文件查询",
  // 音频与标准 OpenAI 端点
  audio_speech: "语音合成",
  audio_tasks_create: "音频任务下单",
  audio_tasks_get: "音频任务查询",
  audio_tasks_cancel: "音频任务取消",
  audio_transcriptions: "语音转写",
  audio_translations: "语音翻译",
  media_upload: "媒体上传",
  media_import: "媒体导入",
  embeddings: "向量",
  rerank: "重排",
  moderations: "内容审核",
  completions: "补全",
  files_create: "文件上传",
  files_list: "文件列表",
  files_retrieve: "文件查询",
  files_delete: "文件删除",
  files_content: "文件下载",
  batches_create: "批处理创建",
  batches_list: "批处理列表",
  batches_retrieve: "批处理查询",
  batches_cancel: "批处理取消",
  realtime_sessions: "Realtime 会话",
  realtime_client_secrets: "Realtime 凭据",
  // Anthropic 批处理端点
  messages_batches_create: "Messages 批处理创建",
  messages_batches_list: "Messages 批处理列表",
  messages_batches_retrieve: "Messages 批处理查询",
  messages_batches_results: "Messages 批处理结果",
  messages_batches_cancel: "Messages 批处理取消",
  messages_batches_delete: "Messages 批处理删除",
  // DeepSeek 独立工具端点
  tools_search: "网页搜索",
  tools_fetch: "网页抓取",
  tools_asr: "工具语音转写",
  tools_tts: "工具语音合成",
  tools_ocr: "文档识别",
};

/** 每个上游端点所属的原生协议，用于区分原生路由与跨协议转换。 */
export const ENDPOINT_PROTOCOLS: Record<string, Protocol> = {
  chat_completions: "openai_chat",
  responses: "openai_responses",
  messages: "anthropic_messages",
  count_tokens: "anthropic_messages",
  responses_compact: "openai_responses",
  responses_input_tokens: "openai_responses",
  images_generations: "openai_chat",
  images_edits: "openai_chat",
  images_variations: "openai_chat",
  images_generations_async: "openai_chat",
  images_edits_async: "openai_chat",
  images_tasks: "openai_chat",
  gemini_generate_content: "gemini",
  gemini_stream_generate_content: "gemini",
  gemini_count_tokens: "gemini",
  gemini_embed_content: "gemini",
  gemini_batch_embed_contents: "gemini",
  gemini_predict: "gemini",
  gemini_predict_long_running: "gemini",
  gemini_operations: "gemini",
  gemini_models: "gemini",
  gemini_files: "gemini",
  gemini_cached_contents: "gemini",
  gemini_interactions: "gemini",
  videos_create: "openai_chat",
  videos_list: "openai_chat",
  videos_retrieve: "openai_chat",
  videos_delete: "openai_chat",
  videos_cancel: "openai_chat",
  videos_content: "openai_chat",
  videos_remix: "openai_chat",
  videos_generations: "openai_chat",
  videos_edits: "openai_chat",
  videos_extensions: "openai_chat",
  ark_video_tasks_create: "openai_chat",
  ark_video_tasks_get: "openai_chat",
  ark_video_tasks_delete: "openai_chat",
  minimax_video_create: "openai_chat",
  minimax_video_query: "openai_chat",
  minimax_file_retrieve: "openai_chat",
  audio_speech: "openai_chat",
  audio_tasks_create: "openai_chat",
  audio_tasks_get: "openai_chat",
  audio_tasks_cancel: "openai_chat",
  audio_transcriptions: "openai_chat",
  audio_translations: "openai_chat",
  media_upload: "openai_chat",
  media_import: "openai_chat",
  embeddings: "openai_chat",
  rerank: "openai_chat",
  moderations: "openai_chat",
  completions: "openai_chat",
  files_create: "openai_chat",
  files_list: "openai_chat",
  files_retrieve: "openai_chat",
  files_delete: "openai_chat",
  files_content: "openai_chat",
  batches_create: "openai_chat",
  batches_list: "openai_chat",
  batches_retrieve: "openai_chat",
  batches_cancel: "openai_chat",
  realtime_sessions: "openai_chat",
  realtime_client_secrets: "openai_chat",
  messages_batches_create: "anthropic_messages",
  messages_batches_list: "anthropic_messages",
  messages_batches_retrieve: "anthropic_messages",
  messages_batches_results: "anthropic_messages",
  messages_batches_cancel: "anthropic_messages",
  messages_batches_delete: "anthropic_messages",
  tools_search: "openai_chat",
  tools_fetch: "openai_chat",
  tools_asr: "openai_chat",
  tools_tts: "openai_chat",
  tools_ocr: "openai_chat",
};

/** 部署形态：决定「立即更新」是否可用、该给哪条升级命令。 */
export type DeployKind = "binary" | "docker" | "source" | "windows";

/** 一次"识别倍率来源"的结果（POST /admin/api/accounts/{id}/detect-multiplier-source）。 */
export interface DetectMultiplierResult {
  /** 识别出的来源，已写回账号。 */
  multiplier_mode: MultiplierMode;
  detected: boolean;
  notice: string;
  /** 识别成功、但紧接着的首次探测失败时的原因（按 §11.4 进入宽限期）。 */
  probe_error?: string;
}

/** 一次版本检查的结果（GET /admin/api/system/update）。 */
export interface UpdateStatus {
  /** 是否启用了更新检查（服务端可用 AKHUB_UPDATE_DISABLED 关闭）。 */
  enabled: boolean;
  /** 当前进程的版本。 */
  current: string;
  /** 上游最新版本；查询失败时为 null。 */
  latest: string | null;
  has_update: boolean;
  release_url: string | null;
  release_name: string | null;
  published_at: string | null;
  /** Release 说明的摘要。 */
  notes: string | null;
  checked_at: number;
  /** 这次结果是否来自服务端缓存。 */
  cached: boolean;
  /** 查询失败的原因：拿不到 GitHub 时明确说，而不是假装已是最新。 */
  error: string | null;
  deploy: DeployKind;
  can_self_update: boolean;
  can_restart: boolean;
  update_hint: string | null;
  update_command: string | null;
  /** 已落盘但还没重启生效的版本。 */
  pending_version: string | null;
  /** 这次部署能不能在后台一键升到最新版（下载+替换+重启一次完成）。 */
  can_one_click: boolean;
  /** 当前一键升级进度。 */
  progress: UpdateProgress;
}

/** 一键升级的进度（GET /admin/api/system/update 的 progress 字段）。
 *
 * 升级要几分钟（容器路径还要拉镜像、重建容器），进度留在服务端而不是只回给
 * 请求方：这期间刷新页面、换设备都能接着看到那一次进行到哪一步。
 */
export interface UpdateProgress {
  /** idle / running / done / failed。 */
  phase: "idle" | "running" | "done" | "failed";
  /** 目标版本。 */
  to: string | null;
  /** 当前步骤（给人看的一句话）。 */
  step: string | null;
  /** 失败原因。 */
  error: string | null;
  /** 开始时刻（unix 秒）；idle 时为 0。 */
  started_at: number;
}

/** 自更新成功后的结果（POST /admin/api/system/update）。 */
export interface UpdateOutcome {
  from: string;
  to: string;
  path: string;
  /** 旧二进制的备份路径。 */
  backup: string | null;
  need_restart: boolean;
  can_restart: boolean;
  restart_command: string;
}

export type ProfitAuditKind =
  | "loss"
  | "unpriced"
  | "cache_loss"
  | "guardrail"
  | "thin_margin"
  | "blind_spot";

export type ProfitAuditSeverity = "danger" | "orange" | "warn" | "neutral";

export type ProfitAuditActionKind =
  | "stop_loss_model"
  | "disable_account"
  | "open_account_models"
  | "open_account"
  | "open_groups"
  | "open_settings"
  | "none";

export type AccountBalanceStatus = "ok" | "unlimited" | "unavailable" | "pending";

export interface AccountBalanceSnapshot {
  account_id: string;
  account_name: string;
  group_id: string;
  group_name: string;
  status: AccountBalanceStatus;
  amount: string | null;
  used_amount: string | null;
  quota_limit: string | null;
  unit: string;
  scope: "account" | "key" | "";
  reason: string;
  is_low: boolean;
  fetched_at: number | null;
  /** 服务端单调递增刷新修订号（未失效 pending 为 0，失效墓碑为更高修订号）。 */
  revision?: number;
  /** 服务端进程唯一实例 ID，用于识别重启后的修订号重置。 */
  instance_id?: string;
  /** 服务端进程启动时间戳（毫秒），用于丢弃旧实例迟到响应。 */
  started_at_ms?: number;
  /** 归一化后的上游 API 站点键（同地址账号归为同一网站）。 */
  site_key?: string;
  /** 站点展示名（如域名或带子路径的地址）。 */
  site_label?: string;
}

export interface BalancesRefreshResult {
  balances: AccountBalanceSnapshot[];
  refreshed_at: number;
}

export interface ProfitPriceLine {
  label: string;
  sell: string;
  cost: string;
  is_loss: boolean;
}

export interface ProfitAuditCounts {
  loss_count: number;
  unpriced_count: number;
  cache_loss_count: number;
  guardrail_count: number;
  thin_margin_count: number;
  blind_spot_count: number;
  low_balance_count: number;
  groups_checked: number;
  accounts_checked: number;
  active_models_checked: number;
  active_targets_checked: number;
}

export interface ProfitAuditFinding {
  id: string;
  kind: ProfitAuditKind;
  severity: ProfitAuditSeverity;
  badge: string;
  group_id: string;
  group_name: string;
  model_name: string;
  upstream_model: string;
  account_id: string;
  account_name: string;
  account_auto_sync: boolean;
  target_id: string;
  sell_display: string;
  cost_display: string;
  price_lines: ProfitPriceLine[];
  margin_pct: number | null;
  cost_source: "manual" | "upstream" | "multiplier" | "config";
  action_kind: ProfitAuditActionKind;
  short_tip: string;
}

export interface ProfitAuditReport {
  generated_at: number;
  health_status: "healthy" | "warning" | "critical";
  downstream_enabled: boolean;
  downstream_configured: boolean;
  downstream_stale: boolean;
  downstream_refreshed_at: number | null;
  downstream_last_error: string | null;
  cny_per_usd: string;
  thin_margin_threshold_pct: number;
  balance_threshold_usd: number;
  counts: ProfitAuditCounts;
  account_balances: AccountBalanceSnapshot[];
  items: ProfitAuditFinding[];
}

export interface GroupSales {
  group_id: number;
  group_name: string;
  requests: number;
  actual_cost: number;
  deleted: boolean;
}

export interface ModelSales {
  model: string;
  requests: number;
  actual_cost: number;
}

export interface ModelCost {
  ambiguous_name: boolean;
  group_id: number | null;
  group_name: string;
  model: string;
  requests: number;
  priced: number;
  reference: number;
  cost_nanos: number;
}

export interface DailyReport {
  date: string;
  generated_at: number;
  retention_days: number;
  groups: GroupSales[];
  sales_error: string | null;
  directory_unavailable: boolean;
  costs: ModelCost[];
}
