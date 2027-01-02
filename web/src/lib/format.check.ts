import {
  accountNeedsAttention,
  computeEffectiveCallPrice,
  csvCell,
  formatAttemptOutcome,
  formatCacheShare,
  formatDeliveryPath,
  formatTokenSpeed,
  formatTokenPair,
  modelSyncProblem,
  modelSyncRetry,
  multiplierProblem,
  outputUsageNote,
  routingFailure,
  statusTone,
  validateOptionalCallPrice,
} from "./format.js";

function equal(actual: unknown, expected: unknown) {
  if (actual !== expected) throw new Error(`expected ${expected}, got ${actual}`);
}

equal(formatCacheShare(null), "—");
equal(formatCacheShare(0), "0%");
equal(formatCacheShare(1), "100%");
equal(formatCacheShare(0.0001), "<0.1%");
equal(formatCacheShare(0.9999), ">99.9%");
equal(formatCacheShare(0.7243), "72.4%");
equal(formatTokenSpeed(null), "—");
equal(formatTokenSpeed(0.01), "<0.1 tok/s");
equal(formatTokenSpeed(200 / 23), "8.7 tok/s");
equal(formatDeliveryPath([]), "");
equal(formatAttemptOutcome("modality_rejected"), "上游不支持该输入类型");
equal(formatAttemptOutcome("history_unreadable"), "上游无法处理消息历史");
equal(formatAttemptOutcome("stream_required"), "上游要求流式请求");
equal(formatAttemptOutcome("responses_tools_required"), "工具需要 Responses 线路");
equal(formatAttemptOutcome("context_length_exceeded"), "上下文超长");
const toolRejection = { http_status: 400, upstream_status: 400, error_code: null, attempts: 1,
  attempts_detail: [{upstream_status: 400, outcome: "responses_tools_required"}] };
equal(routingFailure(toolRejection)?.label, "工具需要 Responses 线路");
equal(routingFailure({...toolRejection, http_status:200}), null);
equal(routingFailure({...toolRejection, http_status:200, upstream_status:200, error_code:"upstream_protocol_error",
  attempts_detail: [{upstream_status:200,outcome:"failed"}]})?.label, "收到响应后失败");
equal(routingFailure({...toolRejection, http_status:200, error_code:"upstream_protocol_error"}), null);
equal(formatDeliveryPath([{upstream_status:400, outcome:"responses_tools_required"}, {upstream_status:200,outcome:"ok"}]), "400 工具需要 Responses 线路 → 200 成功");
equal(formatDeliveryPath([
  { upstream_status: 403, outcome: "group_denied" },
  { upstream_status: null, outcome: "failed" },
  { upstream_status: 200, outcome: "ok" },
]), "403 上游分组拒绝访问 → 无状态码 失败 → 200 成功");

const badKey = {enabled: true, status: "key_invalid"};
const available = {
  enabled: true, multiplier_status: "known" as const, auto_sync: true, model_sync_failure: null,
  health: { status: "active", keys: [{enabled: true, status: "active"}, badKey] },
};
equal(accountNeedsAttention(available), true);
equal(accountNeedsAttention({ ...available, enabled: false }), false);
badKey.enabled = false;
equal(accountNeedsAttention(available), false);
equal(accountNeedsAttention({ ...available, multiplier_status: "multiplier_stale" }), true);
const catalogFailure = {
  code: "empty_catalog" as const, upstream_status: null,
  consecutive_failures: 2, failed_at: 100, retry_at: 210,
};
equal(accountNeedsAttention({ ...available, model_sync_failure: catalogFailure }), true);
equal(accountNeedsAttention({ ...available, auto_sync: false, model_sync_failure: catalogFailure }), false);
equal(accountNeedsAttention({ ...available, enabled: false, model_sync_failure: catalogFailure }), false);
equal(modelSyncProblem(catalogFailure), "上游目录为空");
equal(modelSyncProblem({ ...catalogFailure, code: "upstream_http", upstream_status: 403 }), "目录访问被拒 (403)");
equal(modelSyncProblem({ ...catalogFailure, code: "upstream_http", upstream_status: 429 }), "目录请求受限 (429)");
equal(modelSyncRetry(catalogFailure, 100_000), "预计 2 分钟后重试");
equal(modelSyncRetry(catalogFailure, 190_000), "预计 1 分钟内重试");
equal(modelSyncRetry(catalogFailure, 210_000), "等待重试");

equal(statusTone(200, "upstream_protocol_error"), "danger");
equal(statusTone(200, "client_gone"), "warn");
equal(statusTone(200, "cyber_policy"), "warn");
equal(statusTone(200, "context_length_exceeded"), "warn");
equal(statusTone(200, "content_filtered"), "warn");
equal(statusTone(200, "session_unroutable"), "warn");
equal(statusTone(200, null), "success");
equal(multiplierProblem("上游分组已删除 (GROUP_DELETED): HTTP 403").label, "上游分组已删除");
equal(multiplierProblem("上游分组已停用 (GROUP_DISABLED)").label, "上游分组已停用");
equal(multiplierProblem("HTTP 401 (INVALID_API_KEY)").label, "上游密钥不可用");
equal(multiplierProblem("HTTP 403").label, "计费接口拒绝访问");
for (const path of ["billing", "timeout"]) {
  equal(multiplierProblem(`探针返回 HTTP 403（GET https://test.invalid/${path}/v1/sub2api/billing）`).label, "计费接口拒绝访问");
}
equal(multiplierProblem("GET https://test.invalid/timeout/").label, "倍率刷新失败");
equal(multiplierProblem("operation timed out").label, "计费接口超时");
const failed = {
  http_status: 503, error_code: "upstream_exhausted", attempts: 2, upstream_status: 503,
  attempts_detail: [{ upstream_status: 404, outcome: "failed" }, { upstream_status: 503, outcome: "failed" }],
};
const protectedRequest = {
  http_status: 403, error_code: "multiplier_exceeded", attempts: 0, upstream_status: null, attempts_detail: [],
  price_filters: { cache_write_price: 1 },
};
equal(routingFailure(protectedRequest)?.label, "缓存写入成本高于售价");
equal(routingFailure({ ...protectedRequest, price_filters: { downstream_check: 1 } })?.label, "下游核价未通过");
equal(routingFailure({ ...protectedRequest, price_filters: { multiplier_limit: 2 } })?.label, "分组倍率超限");
equal(routingFailure({ ...protectedRequest, price_filters: { missing_price: 2, call_price_limit: 1 } })?.label, "多项价格保护");
equal(routingFailure({ ...protectedRequest, price_filters: { missing_price: 2, call_price_limit: 1 } })?.detail.includes("缺少报价 × 2"), true);
equal(routingFailure({ ...protectedRequest, price_filters: { unknown: 1, missing_price: 0 } }), null);
equal(routingFailure({ ...protectedRequest, price_filters: null }), null);
equal(routingFailure({ ...protectedRequest, price_filters: { missing_upstream_price: 1 } })?.label, "缺少上游报价");
equal(routingFailure({ ...protectedRequest, price_filters: { missing_both_prices: 2 } })?.detail.includes("大小写"), true);
equal(routingFailure({ ...protectedRequest, attempts: 1, upstream_status: 403 }), null);
equal(routingFailure({ ...protectedRequest, error_code: "another_error" }), null);
equal(routingFailure(failed)?.label, "多种上游结果");
equal(routingFailure(failed)?.detail.includes("404 × 1、503 × 1"), true);
equal(routingFailure({ ...failed, http_status: 200 }), null);
equal(routingFailure({ ...failed, error_code: "unrelated" }), null);
equal(routingFailure({ ...failed, attempts_detail: [] })?.label, "末次上游 503");
equal(routingFailure({ ...failed, attempts_detail: [], upstream_status: null }), null);
equal(routingFailure({ ...failed, attempts: 0, attempts_detail: [], upstream_status: null })?.label, "未尝试上游");
equal(routingFailure({ ...failed, error_code: "no_eligible_target", attempts: 0, attempts_detail: [], upstream_status: null })?.label, "未尝试上游");
equal(routingFailure({ ...failed, attempts: 1, upstream_status: null, attempts_detail: [{ upstream_status: null, outcome: "failed" }] })?.label, "无上游状态码");
const stopped = { ...failed, error_code: "no_eligible_target", attempts: 0, attempts_detail: [], upstream_status: null };
equal(routingFailure({ ...stopped, filter_summary: "已停用×2" })?.label, "候选均已停用");
equal(routingFailure({ ...stopped, filter_summary: "已停用×2,冷却中×1" })?.label, "未尝试上游");
const held = { ...failed, attempts: 0, attempts_detail: [], upstream_status: null };
equal(routingFailure({ ...held, probe_delay: "model_outage" })?.label, "模型暂不可用");
equal(routingFailure({ ...held, probe_delay: "rejected_route" })?.label, "接口重复拒绝");
equal(routingFailure({ ...held, probe_delay: "service_unavailable" })?.label, "等待上游恢复");
equal(routingFailure({ ...held, probe_delay: "model_outage", attempts: 1 }), null);
equal(routingFailure({ ...held, probe_delay: "model_outage", upstream_status: 502 })?.label, "末次上游 502");
equal(routingFailure({ ...held, probe_delay: "model_outage", error_code: "no_eligible_target" })?.label, "未尝试上游");
equal(routingFailure({ ...failed, probe_delay: "model_outage" })?.label, "多种上游结果");
const rejected = routingFailure({ ...failed, upstream_status: 404, attempts_detail: [{ upstream_status: 404, outcome: "failed" }, { upstream_status: 404, outcome: "failed" }] });
equal(rejected?.label, "上游 404");
equal(rejected?.detail.includes("404 × 2"), true);
equal(rejected?.detail.includes("接口路径"), true);
equal(formatTokenPair(123, null), "123 / 未知");
equal(formatTokenPair(null, 5), "未知 / 5");
equal(formatTokenPair(null, null), "未知 / 未知");
equal(formatTokenPair(123, 0), "123 / 0");
equal(outputUsageNote(null, true, "client_gone"), "输出用量未知 · 未完成统计");
equal(outputUsageNote(null, true, "upstream_timeout"), "输出用量未知 · 未完成统计");
equal(outputUsageNote(null, true, null), "输出用量未知 · 上游未上报");
equal(outputUsageNote(0, true, null), null);
equal(computeEffectiveCallPrice("1.2", "0.5"), "0.6");
equal(computeEffectiveCallPrice("0.333333", "0.5"), "0.166667");
equal(computeEffectiveCallPrice("0.45", "1"), "0.45");
equal(computeEffectiveCallPrice(null, "0.5"), null);
equal(validateOptionalCallPrice(""), null);
equal(validateOptionalCallPrice("0.00075"), null);
equal(validateOptionalCallPrice("-0.1"), "只能填写非负十进制数");
equal(formatAttemptOutcome("client_gone"), "客户端断开");
equal(formatAttemptOutcome("history_rejected"), "历史状态校验失败");
equal(formatAttemptOutcome("group_denied"), "上游分组拒绝访问");
equal(formatAttemptOutcome("model_denied"), "上游型号未授权");
equal(formatAttemptOutcome("access_denied"), "上游拒绝访问");
const accessRefused = { ...failed, upstream_status: 403, attempts_detail: [{ upstream_status: 403, outcome: "group_denied" }] };
equal(routingFailure(accessRefused)?.label, "上游分组拒绝访问");
equal(routingFailure({ ...accessRefused, attempts_detail: [{ upstream_status: 403, outcome: "failed" }] })?.detail.includes("无法确认密钥失效"), true);
equal(routingFailure({ ...accessRefused, attempts_detail: [...accessRefused.attempts_detail,{ upstream_status:403, outcome:"model_denied" }] })?.label, "多种上游拒绝原因");
equal(routingFailure({ ...accessRefused, http_status: 200, error_code:null }), null);
equal(csvCell('模型, "预览"'), '"模型, ""预览"""');
equal(csvCell(null), '""');
equal(csvCell(-1), '"-1"');
for (const value of ["=2+2", " +2", "-3", "@cost", "\tmodel", "\n=1", "＝1"]) {
  equal(csvCell(value), `"'${value}"`);
}
