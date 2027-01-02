/** 展示层的格式化工具。只做显示，不参与任何判定逻辑。 */
import type { Account, AccountKeyHealth, AttemptRecord, Limits, ModelSyncFailure, RequestRecord } from "./types";

/** 可用的账号也可能有个别密钥需要处理。侧栏和列表共用同一筛选条件。 */
export function accountNeedsAttention(a: Pick<Account, "enabled" | "multiplier_status" | "auto_sync" | "model_sync_failure"> & {
  health: { status: string; keys: Pick<AccountKeyHealth, "enabled" | "status">[] };
}) {
  return a.enabled && (a.health.status !== "active" || a.multiplier_status !== "known" ||
    (a.auto_sync && a.model_sync_failure !== null) ||
    a.health.keys.some((k) => k.enabled && k.status !== "active"));
}

/** 目录同步和报价是独立操作。目录异常不会使已有模型自动下架。 */
export function modelSyncProblem(issue: ModelSyncFailure): string {
  switch (issue.code) {
    case "empty_catalog": return "上游目录为空";
    case "no_key": return "目录缺少可用密钥";
    case "invalid_config": return "目录连接配置异常";
    case "invalid_response": return "目录响应无效";
    case "transport": return "目录连接失败";
    case "upstream_http":
      if (issue.upstream_status === 401 || issue.upstream_status === 403) {
        return `目录访问被拒 (${issue.upstream_status})`;
      }
      if (issue.upstream_status === 429) return "目录请求受限 (429)";
      return `目录接口错误 (${issue.upstream_status})`;
    default: return "模型自动同步失败";
  }
}

export function modelSyncRetry(issue: ModelSyncFailure, nowMs: number): string {
  const seconds = issue.retry_at - nowMs / 1000;
  if (seconds <= 0) return "等待重试";
  return seconds < 60 ? "预计 1 分钟内重试" : `预计 ${Math.ceil(seconds / 60)} 分钟后重试`;
}

/** 仅解释计费接口的固定拒绝码，不能把所有 403 都判成密钥失效。 */
export function multiplierProblem(error: string) {
  error = error.replace(/https?:\/\/[^\s）]+/gi, "");
  if (error.includes("(GROUP_DELETED)")) {
    return { label: "上游分组已删除", hint: "在上游重新绑定可用分组并核实价格，再刷新倍率。重复刷新不会恢复已删除的分组。" };
  }
  if (error.includes("(GROUP_DISABLED)") || error.includes("(GROUP_NOT_ALLOWED)")) {
    return { label: error.includes("(GROUP_DISABLED)") ? "上游分组已停用" : "上游分组未授权", hint: "先在上游确认分组是否启用、账号是否有权使用，再刷新倍率。" };
  }
  if (/\((INVALID_API_KEY|API_KEY_DISABLED|API_KEY_EXPIRED)\)/.test(error)) {
    return { label: "上游密钥不可用", hint: "在上游检查密钥状态。更新此账号的密钥后刷新倍率。" };
  }
  if (/HTTP (401|403)\b/.test(error)) {
    return { label: "计费接口拒绝访问", hint: "上游未提供明确原因。请核对密钥状态、分组权限和访问限制。" };
  }
  if (/timed out|timeout|超时/i.test(error)) {
    return { label: "计费接口超时", hint: "系统会自动重试。若同站多个账号同时超时，先检查上游计费服务和网络。" };
  }
  return { label: "倍率刷新失败", hint: "检查管理地址与倍率来源，确认上游计费接口可用后重试。" };
}

const PRICE_FILTER_LABELS = new Map([
  ["multiplier_limit", "分组倍率超限"],
  ["multiplier_unknown", "倍率未知"],
  ["call_price_limit", "按次单价超限"],
  ["downstream_check", "下游核价未通过"],
  ["input_price", "输入成本高于售价"],
  ["output_price", "输出成本高于售价"],
  ["cache_read_price", "缓存读取成本高于售价"],
  ["cache_write_price", "缓存写入成本高于售价"],
  ["missing_price", "缺少报价"],
  ["missing_upstream_price", "缺少上游报价"],
  ["missing_downstream_price", "缺少下游售价"],
  ["missing_both_prices", "缺少上下游报价"],
  ["stale_price", "下游报价过期"],
  ["unmatched_group", "下游分组未匹配"],
]);

const ACCESS_DENIED = {
  label: "上游拒绝访问",
  hint: "仅凭 403 无法确认密钥失效，请核对上游账号权限和服务状态。",
};
const REFUSAL_REASONS = new Map([
  ["access_denied", ACCESS_DENIED],
  ["credential_denied", { label: "上游凭据被拒", hint: "请在供应商后台核对密钥是否启用或已过期。" }],
  ["group_denied", { label: "上游分组拒绝访问", hint: "请核对账号绑定的分组是否存在、启用且已授权。" }],
  ["model_denied", { label: "上游型号未授权", hint: "请核对当前分组是否有权使用该型号。" }],
  ["region_denied", { label: "上游地区限制", hint: "请核对供应商开放的服务地区。" }],
  ["quota_exhausted", { label: "上游额度不足", hint: "请核对上游余额及剩余配额。" }],
  ["rate_limited", { label: "上游限流", hint: "请核对上游限额和重试时间。" }],
]);

/** 价格保护看投递前的过滤分类，503 看实际尝试过的上游。 */
export function routingFailure(record: Pick<RequestRecord, "http_status" | "error_code" | "attempts" | "upstream_status"> & {
  attempts_detail: Pick<AttemptRecord, "upstream_status" | "outcome">[];
  filter_summary?: string | null;
  price_filters?: RequestRecord["price_filters"];
  probe_delay?: RequestRecord["probe_delay"];
}): { label: string; detail: string } | null {
  const last = record.attempts_detail.at(-1);
  if (record.http_status === 400 && last?.outcome === "responses_tools_required") {
    return { label: "工具需要 Responses 线路", detail: "当前线路无法按原样处理这个型号和工具组合。请核对同组内支持 Responses 的线路，保留所需工具及历史。" };
  }
  if (record.http_status === 200 && record.error_code === "upstream_protocol_error" && last?.upstream_status === 200) {
    return { label: "收到响应后失败", detail: "上游先返回 200，随后没有正常完成。请核对已接收内容和记录用量，避免重复提交。单凭状态码无法确认是参数、连接还是上游服务问题。" };
  }
  if (record.http_status === 403 && record.attempts === 0 && !record.attempts_detail.length &&
    record.upstream_status === null && record.price_filters &&
    (record.error_code === "multiplier_exceeded" || record.error_code === "multiplier_unknown")) {
    const reasons = Object.entries(record.price_filters).flatMap(([code, count]) => {
      const label = PRICE_FILTER_LABELS.get(code);
      return label && Number.isSafeInteger(count) && count > 0 ? [{ label, count }] : [];
    });
    const [first] = reasons;
    if (!first) return null;
    const label = reasons.length === 1 ? first.label : "多项价格保护";
    const summary = reasons.map(({ label, count }) => `${label} × ${count}`).join("、");
    let hint = "请按候选过滤详情核对实际成本、计价单位和生效的价格限制。";
    if (reasons.length === 1 && record.price_filters.multiplier_unknown) {
      hint = "请核对计费权限和最近一次报价。";
    } else if (record.price_filters.missing_upstream_price || record.price_filters.missing_both_prices) {
      hint = "先核对模型名的大小写和别名，再按候选过滤详情确认实际缺少的价格。";
    }
    return { label, detail: `未投递到上游。${summary}。${hint}` };
  }
  if (record.http_status !== 503 ||
      (record.error_code !== "upstream_exhausted" && record.error_code !== "no_eligible_target")) return null;
  const attempts = record.attempts_detail;
  if (attempts.length === 0) {
    if (record.upstream_status !== null) {
      return { label: `末次上游 ${record.upstream_status}`, detail: "仅记录了最后一次上游状态，缺少逐次明细。" };
    }
    if (record.attempts !== 0) return null;
    if (record.error_code === "upstream_exhausted") {
      switch (record.probe_delay) {
        case "model_outage":
          return { label: "模型暂不可用", detail: "同一模型线路反复报告服务故障，本次未投递。该线路最多暂缓 5 秒，请按响应中的 Retry-After 等待后再试。" };
        case "rejected_route":
          return { label: "接口重复拒绝", detail: "该线路反复返回 404 或 405，本次未投递。请核对可用的上游接口和模型映射。" };
        case "service_unavailable":
          return { label: "等待上游恢复", detail: "上游此前返回 503 并指定了重试时间。本次未投递，请按响应中的 Retry-After 等待后再试。" };
      }
    }
    const allDisabled = /^已停用×([1-9]\d*)$/.exec(record.filter_summary ?? "");
    if (record.error_code === "no_eligible_target" && allDisabled) {
      return { label: "候选均已停用", detail: `该型号的 ${allDisabled[1]} 条候选都已停用，请核对分组和型号，或联系管理员确认账号状态。` };
    }
    return { label: "未尝试上游", detail: "请求在投递前停止。请查看候选过滤原因，核对账号启用状态、冷却和价格限制。" };
  }

  const counts = new Map<number | null, number>();
  for (const { upstream_status: status } of attempts) {
    counts.set(status, (counts.get(status) ?? 0) + 1);
  }
  const summary = Array.from(counts, ([status, n]) => `${status ?? "无状态码"} × ${n}`).join("、");
  const [status] = counts.keys();
  if (counts.size === 1 && status === 403) {
    const reasons = [...new Set(attempts.map(step => REFUSAL_REASONS.get(step.outcome) ?? ACCESS_DENIED))];
    const single = reasons.length === 1 ? reasons[0] : undefined;
    const label = single?.label ?? "多种上游拒绝原因";
    const hint = single?.hint ?? `${reasons.map(r => r.label).join("、")}。请逐条核对尝试明细。`;
    return { label, detail: `已记录的上游状态为 ${summary}。${hint}` };
  }
  const label = counts.size > 1 ? "多种上游结果" : status == null ? "无上游状态码" : `上游 ${status}`;
  let hint = "请逐条核对下方尝试明细。";
  if (Array.from(counts.keys()).every((code) => code === 404 || code === 405)) {
    hint = "请核对上游模型名、接口路径和请求方式。";
  } else if (counts.size === 1 && status != null && status >= 500) {
    hint = "请检查上游服务状态和备用渠道。";
  }
  return { label, detail: `已记录的上游状态为 ${summary}。${hint}` };
}

/** 每项独立保留已知用量；未知不是 0，也不能把已知输入一起隐藏。 */
export function formatTokenPair(input: number | null, output: number | null): string {
  const token = (value: number | null) => value === null ? "未知" : value.toLocaleString();
  return `${token(input)} / ${token(output)}`;
}

export function outputUsageNote(output: number | null, streaming: boolean, error: string | null): string | null {
  if (output !== null) return null;
  return streaming && error !== null ? "输出用量未知 · 未完成统计" : "输出用量未知 · 上游未上报";
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KB", "MB", "GB"];
  let value = bytes / 1024;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  return `${value < 10 ? value.toFixed(1) : Math.round(value)} ${units[unit]}`;
}

export function formatDuration(ms: number): string {
  if (ms < 1000) return `${ms} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(2)} s`;
  return `${Math.floor(ms / 60_000)}m ${Math.round((ms % 60_000) / 1000)}s`;
}

export function formatTime(unixSeconds: number): string {
  return new Date(unixSeconds * 1000).toLocaleString(undefined, {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

/** 相对时间。列表里比绝对时间更容易扫读；可传 `nowMs` 配合 `useNow()` 周期刷新。 */
export function formatRelative(unixSeconds: number, nowMs: number = Date.now()): string {
  const delta = nowMs / 1000 - unixSeconds;
  if (delta < 60) return "刚刚";
  if (delta < 3600) return `${Math.floor(delta / 60)} 分钟前`;
  if (delta < 86400) return `${Math.floor(delta / 3600)} 小时前`;
  return `${Math.floor(delta / 86400)} 天前`;
}

/** HTTP 状态码对应的语义色。 */
export function statusTone(status: number, code: string | null): "success" | "warn" | "danger" | "neutral" {
  if (
    code === "client_gone" ||
    code === "cyber_policy" ||
    code === "content_filtered" ||
    code === "context_length_exceeded" ||
    code === "session_unroutable"
  ) {
    return "warn";
  }
  if (status >= 200 && status < 300) return code === null ? "success" : "danger";
  if (status < 400) return "neutral";
  if (status < 500) return "warn";
  return "danger";
}

/** 校验倍率的十进制格式，与 Rust 侧 `Multiplier::parse` 的规则保持一致。 */
export function validateMultiplier(raw: string): string | null {
  const text = raw.trim();
  if (!text) return "不能为空";
  if (!/^\d*\.?\d*$/.test(text) || text === ".") return "只能填写非负十进制数";
  const [, fraction = ""] = text.split(".");
  if (fraction.length > 6) return "最多保留 6 位小数";
  return null;
}

/** 校验可选的按次基准单价：留空表示清除手动按次价，填写时须为 0..=1,000,000 的 6 位以内十进制数。 */
export function validateOptionalCallPrice(raw: string): string | null {
  const text = raw.trim();
  if (!text) return null;
  const err = validateMultiplier(text);
  if (err) return err;
  const parsed = parseFixedMicros(text);
  if (parsed === null || parsed > 1_000_000n * 1_000_000n) {
    return "按次价格不能超过 1,000,000";
  }
  return null;
}

function parseFixedMicros(raw: string): bigint | null {
  const text = raw.trim();
  if (!text || !/^\d*\.?\d*$/.test(text) || text === ".") return null;
  const [intPart = "0", fracPart = ""] = text.split(".");
  if (fracPart.length > 6) return null;
  const units = intPart === "" ? 0n : BigInt(intPart);
  const paddedFrac = (fracPart + "000000").slice(0, 6);
  return units * 1_000_000n + BigInt(paddedFrac);
}

function formatFixedMicros(raw: bigint): string {
  const scale = 1_000_000n;
  const units = raw / scale;
  const frac = raw % scale;
  if (frac === 0n) return units.toString();
  const text = frac.toString().padStart(6, "0").replace(/0+$/, "");
  return `${units.toString()}.${text}`;
}

/**
 * 按 Rust 侧 `Multiplier::mul_ceil` 同一定点向上取整公式预估有效按次单价（`基准按次价 × 有效倍率`）。
 * 用于模型管理草稿态的即时预览，确保保存前后数值零漂移。
 */
export function computeEffectiveCallPrice(
  baseCallPrice: string | null | undefined,
  effectiveMultiplier: string | null | undefined,
): string | null {
  if (!baseCallPrice) return null;
  const base = parseFixedMicros(baseCallPrice);
  if (base === null) return null;
  const mult = parseFixedMicros(effectiveMultiplier ?? "1") ?? 1_000_000n;
  const scale = 1_000_000n;
  const product = base * mult;
  const rounded = product / scale + (product % scale !== 0n ? 1n : 0n);
  return formatFixedMicros(rounded);
}

/** 把大数压成 200K / 1.5M 这种可扫读的形式。 */
export function formatCompact(value: number): string {
  if (value < 1000) return String(value);
  if (value < 1_000_000) {
    const k = value / 1000;
    return `${Number.isInteger(k) ? k : k.toFixed(1)}K`;
  }
  const m = value / 1_000_000;
  return `${Number.isInteger(m) ? m : m.toFixed(1)}M`;
}

/** RPM / TPM / 并发的一行摘要；全部留空时显示「不限」。 */
export function formatLimits(limits: Limits): string {
  const parts: string[] = [];
  if (limits.rpm !== null) parts.push(`RPM ${formatCompact(limits.rpm)}`);
  if (limits.tpm !== null) parts.push(`TPM ${formatCompact(limits.tpm)}`);
  if (limits.max_concurrency !== null) parts.push(`并发 ${limits.max_concurrency}`);
  return parts.length === 0 ? "不限" : parts.join(" · ");
}

/** 「倍率已过期 N 分钟」里的 N。 */
export function formatStaleFor(seconds: number): string {
  if (seconds < 60) return "不到 1 分钟";
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分钟`;
  return `${Math.floor(seconds / 3600)} 小时 ${Math.floor((seconds % 3600) / 60)} 分钟`;
}

/** 0–1 的分数按两位小数显示。 */
export function formatScore(value: number): string {
  return value.toFixed(2);
}

/**
 * 解析限制输入框：空串是「不限」，其余必须是正整数。
 * 返回 `undefined` 表示非法。
 */
export function parseLimit(raw: string): number | null | undefined {
  const text = raw.trim();
  if (text === "") return null;
  const value = Number(text);
  if (!Number.isInteger(value) || value <= 0) return undefined;
  return value;
}

/** 审计动作 → 中文标签。未知动作原样返回，新增动作时不会丢信息。 */
const CHANGE_ACTION_LABELS: Record<string, string> = {
  update_settings: "修改系统设置",
  change_password: "修改管理员密码",
  create_mcp_client: "新增 AI 授权",
  revoke_mcp_client: "撤销 AI 授权",
  mcp_apply_preset: "AI 修改调度预设",
  mcp_refresh_multiplier: "AI 刷新倍率",
  create_group: "新建分组",
  update_group: "更新分组",
  delete_group: "删除分组",
  regenerate_group_key: "重置分组 Key",
  create_account: "新建上游账号",
  update_account: "更新上游账号",
  sync_account: "同步同名账号",
  delete_account: "删除上游账号",
  copy_account: "复制上游账号",
  move_account: "迁移账号分组",
  test_account: "测试上游账号",
  refresh_multiplier: "刷新单个账号倍率",
  refresh_all_multipliers: "批量刷新倍率",
  save_new_api_site: "保存站点凭据",
  delete_new_api_site: "删除站点凭据",
  save_sub2api_site: "保存 Sub2API 站点会话",
  test_sub2api_site: "测试 Sub2API 站点会话",
  delete_sub2api_site: "删除 Sub2API 站点会话",
  create_logical_model: "新建下游模型",
  update_logical_model: "更新下游模型",
  delete_logical_model: "删除下游模型",
  create_target: "添加调度目标",
  update_target: "更新调度目标",
  delete_target: "移除调度目标",
  refresh_account_models: "刷新模型目录",
  refresh_account_call_prices: "同步按次价格",
  apply_account_models: "更新模型目录",
  select_account_models: "更新模型选择集",
  sync_account_models: "执行托管同步",
  sync_all_account_models: "批量同步模型",
  reveal_account_key: "查看 Key 明文",
  clear_key_faults: "清除 Key 失效标记",
  add_manual_model: "手动添加模型",
  update_aliases: "更新下游模型名",
  calibrate_account: "校准倍率",
  backup_export: "导出配置备份",
  backup_import: "恢复配置备份",
};

export function formatChangeAction(action: string): string {
  return CHANGE_ACTION_LABELS[action] ?? action;
}

export function formatChangeResult(result: string): string {
  if (result === "ok" || result === "success") return "成功";
  if (result === "failed" || result === "error") return "失败";
  return result;
}

/** 尝试结果枚举 → 中文标签。 */
/** 导出时让表格软件按纯文本读取模型名、标签等可能以公式符号开头的值。 */
export function csvCell(value: unknown): string {
  let text = String(value ?? "");
  if (typeof value === "string" && /^(?:[\t\r\n]|\s*[=+@\-＝＋＠－])/.test(text)) {
    text = "'" + text;
  }
  return `"${text.replace(/"/g, '""')}"`;
}

export function formatDeliveryPath(steps: Pick<AttemptRecord, "upstream_status" | "outcome">[]): string {
  return steps.map(step =>
    `${step.upstream_status ?? "无状态码"} ${formatAttemptOutcome(step.outcome)}`,
  ).join(" → ");
}

/** 避免把接近边界的读量显示成完全命中或完全未命中。 */
export function formatCacheShare(share: number | null): string {
  if (share == null) return "—";
  if (share > 0 && share < 0.001) return "<0.1%";
  if (share > 0.999 && share < 1) return ">99.9%";
  return `${Number((share * 100).toFixed(1))}%`;
}

export function formatTokenSpeed(tps: number | null): string {
  if (tps == null) return "—";
  return `${tps > 0 && tps < 0.1 ? "<0.1" : tps.toFixed(1)} tok/s`;
}

export function formatAttemptOutcome(outcome: string): string {
  const reason = REFUSAL_REASONS.get(outcome);
  if (reason) return reason.label;
  const labels: Record<string, string> = {
    ok: "成功",
    failed: "失败",
    client_gone: "客户端断开",
    missing_endpoint: "端点不存在",
    // 换渠道重试后的三种收手原因（§13.3、§13.7）：都说明"这个目标拒绝了，
    // 但不是请求本身的问题"，与网关自己判定的失败区分开。
    opaque_rejection: "无法归因的 400",
    history_rejected: "历史状态校验失败",
    history_unreadable: "上游无法处理消息历史",
    stream_required: "上游要求流式请求",
    responses_tools_required: "工具需要 Responses 线路",
    context_length_exceeded: "上下文超长",
    modality_rejected: "上游不支持该输入类型",
    content_filtered: "内容审核拒绝",
    session_unroutable: "会话不可路由",
    effort_exhausted: "思考档位被拒",
    // 同一目标内因为档位被拒而重发的那一跳：它没换来成功，也不该算失败，
    // 但用户必须看得出"这次请求打了几次上游"（§14.6）。
    effort_retry: "档位重发",
  };
  return labels[outcome] ?? outcome;
}

/** 秒 → 人类可读时长。用于设置项旁的换算提示。 */
export function humanizeSeconds(seconds: number): string {
  if (!Number.isFinite(seconds)) return "—";
  if (seconds === 0) return "0";
  if (seconds % 86_400 === 0) return `${seconds / 86_400} 天`;
  if (seconds % 3_600 === 0) return `${seconds / 3_600} 小时`;
  if (seconds % 60 === 0) return `${seconds / 60} 分钟`;
  return `${seconds} 秒`;
}

/** "更新于 X 分钟前"。 */
export function formatUpdatedAgo(lastUpdated: number | null, now: number): string {
  if (lastUpdated === null) return "尚未成功加载";
  const delta = Math.max(0, Math.floor((now - lastUpdated) / 1000));
  if (delta < 20) return "刚刚更新";
  if (delta < 3600) return `${Math.floor(delta / 60)} 分钟前更新`;
  if (delta < 86400) return `${Math.floor(delta / 3600)} 小时前更新`;
  return `${Math.floor(delta / 86400)} 天前更新`;
}
