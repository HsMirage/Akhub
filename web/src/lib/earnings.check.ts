import { beijingDay, groupLines, modelLines, NANOS, shiftDay, totals } from "./earnings.js";
import type { DailyReport, GroupSales, ModelCost } from "./types";

function equal(actual: unknown, expected: unknown) {
  if (actual !== expected) throw new Error(`expected ${expected}, got ${actual}`);
}

const midnight = Date.parse("2026-12-31T16:00:00Z");
equal(beijingDay(midnight - 1), "2026-12-31");
equal(beijingDay(midnight), "2027-01-01");
equal(shiftDay("2024-03-01", -1), "2024-02-29");

function sale(id: number, name: string, requests: number, amount: number): GroupSales {
  return { group_id: id, group_name: name, requests, actual_cost: amount, deleted: false };
}

function cost(id: number | null, name: string, amount: number): ModelCost {
  return { ambiguous_name: false, group_id: id, group_name: name, model: "demo", requests: 1, priced: 1,
    reference: 0, cost_nanos: Math.round(amount * NANOS) };
}

const report: DailyReport = {
  date: "2026-01-01", generated_at: 0, retention_days: 30, sales_error: null, directory_unavailable: false,
  groups: [sale(1, "改名后", 2, 0.3), sale(2, "免费", 1, 0), sale(3, "缺价", 1, 8), sale(4, "缺记录", 2, 6)],
  costs: [
    cost(1, "改名前", 0.1), cost(1, "改名后", 0.2), cost(2, " 免费 ", 0.03),
    { ...cost(3, "缺价", 0), priced: 0 }, cost(4, "缺记录", 0.1),
  ],
};
const groups = groupLines(report);
equal(groups.length, 4);
const combined = groups.find((group) => group.id === 1)!;
equal(combined.profit, 0);
equal(modelLines(combined, [{ model: "demo", requests: 2, actual_cost: 0.3 }])[0]?.profit, 0);
equal(groups.find((group) => group.id === 2)?.margin, null);
equal(groups.find((group) => group.id === 3)?.cost, null);
equal(groups.find((group) => group.id === 4)?.profit, null);
const total = totals(groups, true);
equal(total.matched, 2);
equal(total.profit, -30_000_000);
equal(total.margin, -0.1);
equal(total.revenue, 14_300_000_000);
equal(total.cost, 430_000_000);
equal(totals([], false).revenue, null);

// 名称冲突或已有明确但不同的分组 ID 时，不能把单边记录拼成一笔毛利。
const ambiguous = groupLines({
  ...report,
  groups: [sale(5, "API", 1, 4), sale(6, "api", 1, 6), sale(7, "新组", 1, 3)],
  costs: [cost(null, "Api", 1), cost(8, "新组", 2)],
});
equal(ambiguous.length, 5);
equal(totals(ambiguous, true).profit, null);

// 投递时就已重名的成本，即使今天只有一个同名分组出现在销售明细，也不能自动绑定。
const duplicated = groupLines({
  ...report, groups: [sale(9, "同名", 1, 1)], costs: [{ ...cost(null, "同名", 0.5), ambiguous_name: true }],
});
equal(duplicated.length, 2);
equal(totals(duplicated, true).profit, null);

// 即使当天只有一个同名分组有销量，目录读取失败时也不得按名称合账。
const unverified = groupLines({
  ...report, directory_unavailable: true, groups: [sale(7, "主力", 1, 1)], costs: [cost(null, "主力", 0.5)],
});
equal(unverified.length, 2);
equal(totals(unverified, true).profit, null);
equal(totals(unverified, true).cost, 500_000_000);
