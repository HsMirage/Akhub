/** 路由定义：侧栏与页面切换共用。保留空 subtitle 以兼容外部引用。 */
export const ROUTES = [
  "overview",
  "profit",
  "groups",
  "accounts",
  "targets",
  "requests",
  "cost",
  "settings",
] as const;

export type Route = (typeof ROUTES)[number];

export const ROUTE_META: Record<Route, { title: string; subtitle: string }> = {
  overview: { title: "概览", subtitle: "" },
  profit: { title: "盈利总览", subtitle: "" },
  groups: { title: "分组", subtitle: "" },
  accounts: { title: "上游账号", subtitle: "" },
  targets: { title: "调度视图", subtitle: "" },
  requests: { title: "请求记录", subtitle: "" },
  cost: { title: "成本视图", subtitle: "" },
  settings: { title: "设置", subtitle: "" },
};
