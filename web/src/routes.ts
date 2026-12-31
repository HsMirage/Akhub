/** 路由定义：侧栏与页面切换共用。保留空 subtitle 以兼容外部引用，keywords 仅供命令面板检索。 */
export const ROUTES = [
  "overview",
  "profit",
  "earnings",
  "groups",
  "accounts",
  "targets",
  "requests",
  "cost",
  "settings",
] as const;

export type Route = (typeof ROUTES)[number];

export const ROUTE_META: Record<
  Route,
  { title: string; subtitle: string; keywords: string }
> = {
  overview: {
    title: "概览",
    subtitle: "",
    keywords: "配置 流量 趋势 错误 延迟 状态 概览",
  },
  profit: {
    title: "盈利总览",
    subtitle: "",
    keywords: "盈利 余额 亏本 倒挂 漏定价 薄利 风控 体检 充值",
  },
  earnings: {
    title: "每日收支",
    subtitle: "",
    keywords: "每日 收支 日报 分组 模型 营收 销售额 上游成本 利润 毛利 亏损 Sub2API",
  },
  groups: {
    title: "分组",
    subtitle: "",
    keywords: "分组 边界 下游 Key 权重 倍率 队列 降级",
  },
  accounts: {
    title: "上游账号",
    subtitle: "",
    keywords: "上游 账号 凭据 Key 模型 命名 倍率 限制 备用 同步",
  },
  targets: {
    title: "调度视图",
    subtitle: "",
    keywords: "调度 目标 模型 评分 可用性 速度 延迟 并发 冷却",
  },
  requests: {
    title: "请求记录",
    subtitle: "",
    keywords: "请求 记录 元数据 日志 状态码 错误码 Token 导出",
  },
  cost: {
    title: "成本视图",
    subtitle: "",
    keywords: "成本 费用 倍率 按次 单价 用量 占比 比价 节省",
  },
  settings: {
    title: "设置",
    subtitle: "",
    keywords: "设置 备份 恢复 汇率 下游 定价 门控 站点 凭据 存储 维护 密码 版本 升级",
  },
};
