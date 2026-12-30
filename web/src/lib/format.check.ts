import {
  computeEffectiveCallPrice,
  csvCell,
  formatAttemptOutcome,
  formatTokenPair,
  outputUsageNote,
  statusTone,
  validateOptionalCallPrice,
} from "./format.js";

function equal(actual: unknown, expected: unknown) {
  if (actual !== expected) throw new Error(`expected ${expected}, got ${actual}`);
}

equal(statusTone(200, "upstream_protocol_error"), "danger");
equal(statusTone(200, "client_gone"), "warn");
equal(statusTone(200, "cyber_policy"), "warn");
equal(statusTone(200, "context_length_exceeded"), "warn");
equal(statusTone(200, "content_filtered"), "warn");
equal(statusTone(200, "session_unroutable"), "warn");
equal(statusTone(200, null), "success");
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
equal(csvCell('模型, "预览"'), '"模型, ""预览"""');
equal(csvCell(null), '""');
equal(csvCell(-1), '"-1"');
for (const value of ["=2+2", " +2", "-3", "@cost", "\tmodel", "\n=1", "＝1"]) {
  equal(csvCell(value), `"'${value}"`);
}
