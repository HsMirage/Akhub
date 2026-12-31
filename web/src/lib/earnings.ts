import type { DailyReport, GroupSales, ModelCost, ModelSales } from "./types";

const DAY = 86_400_000;
export const NANOS = 1_000_000_000;

// 日期控件始终指向北京时间，和浏览器、服务器所在时区无关。
export function beijingDay(now: number): string {
  return new Date(now + 8 * 3_600_000).toISOString().slice(0, 10);
}

export function shiftDay(date: string, days: number): string {
  return new Date(Date.parse(date) + DAY * days).toISOString().slice(0, 10);
}

function line(name: string, sales: GroupSales | ModelSales | undefined, costs: ModelCost[]) {
  const orders = sales?.requests ?? 0;
  const revenue = sales ? Math.round(sales.actual_cost * NANOS) : null;
  const requests = costs.reduce((n, c) => n + c.requests, 0);
  const priced = costs.reduce((n, c) => n + c.priced, 0);
  const reference = costs.reduce((n, c) => n + c.reference, 0);
  const cost = priced ? costs.reduce((n, c) => n + c.cost_nanos, 0) : null;
  const issue = costs.some((c) => c.ambiguous_name) ? "分组重名"
    : !sales ? "缺销售记录"
    : !requests ? "无上游记录"
    : priced < requests ? `缺 ${requests - priced} 笔成本`
    : requests !== orders ? "笔数不符" : null;
  // 不把未知当零，也不拿不同笔数的两列计算毛利。
  const profit = !issue && revenue !== null && cost !== null ? revenue - cost : null;
  const margin = profit !== null && revenue ? profit / revenue : null;
  return { name, orders, requests, priced, reference, revenue, cost, profit, margin, issue };
}

export type EarningsLine = ReturnType<typeof line>;

function normalized(name: string) {
  return name.trim().toLowerCase();
}

export function groupLines(report: DailyReport) {
  const groups = new Map<string, { sales?: GroupSales; costs: ModelCost[] }>();
  const names = new Map<string, string | null>();
  // 明确绑定 ID 时一直按 ID 归账，不能把已删除分组的账算到同名新分组。
  for (const sales of report.groups) {
    const key = `id:${sales.group_id}`;
    groups.set(key, { sales, costs: [] });
    const name = normalized(sales.group_name);
    if (!sales.deleted && name) names.set(name, names.has(name) ? null : key);
  }
  for (const cost of report.costs) {
    const name = normalized(cost.group_name);
    const key = cost.group_id !== null ? `id:${cost.group_id}`
      : cost.ambiguous_name ? `ambiguous:${name}`
      : names.get(name) ?? `name:${name}`;
    const group = groups.get(key) ?? { costs: [] as ModelCost[] };
    group.costs.push(cost);
    groups.set(key, group);
  }
  return Array.from(groups, ([key, { sales, costs }]) => {
    const name = sales?.group_name || costs[0]?.group_name || "未分组";
    return {
      key, costs, id: sales?.group_id, deleted: sales?.deleted,
      ...line(name, sales, costs),
    };
  });
}

export type EarningsGroup = ReturnType<typeof groupLines>[number];

export function modelLines(group: EarningsGroup, sales: ModelSales[]) {
  const sold = new Map(sales.map((s) => [s.model, s]));
  const costs = new Map<string, ModelCost[]>();
  for (const c of group.costs) {
    const list = costs.get(c.model) ?? [];
    list.push(c);
    costs.set(c.model, list);
  }
  const models = new Set([...sold.keys(), ...costs.keys()]);
  return Array.from(models, (name) => line(name, sold.get(name), costs.get(name) ?? []))
    .sort((a, b) => (b.revenue ?? -1) - (a.revenue ?? -1));
}

export function totals(groups: EarningsGroup[], hasSales: boolean) {
  let revenue = 0, cost = 0, profit = 0, base = 0, orders = 0, requests = 0, priced = 0;
  let matched = 0;
  for (const g of groups) {
    orders += g.orders;
    requests += g.requests;
    priced += g.priced;
    revenue += g.revenue ?? 0;
    cost += g.cost ?? 0;
    if (g.profit !== null) {
      profit += g.profit;
      base += g.revenue ?? 0;
      matched++;
    }
  }
  return {
    orders, requests, priced, matched,
    revenue: hasSales ? revenue : null,
    cost: priced ? cost : null,
    profit: matched ? profit : null,
    margin: base ? profit / base : null,
  };
}
