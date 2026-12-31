/** 术语表：把控制台里最容易劝退新用户的领域概念集中解释一遍。 */
import { Modal } from "./ui";

const GROUPS: { title: string; terms: { term: string; desc: string }[] }[] = [
  {
    title: "配置链路",
    terms: [
      {
        term: "分组",
        desc: "调度的硬边界。一个分组拥有一把下游 Key、一套账号/模型/目标，跨分组不会互相调度。",
      },
      {
        term: "下游 Key",
        desc: "客户端调用 Akhub 时使用的密钥，只在本分组内有效；完整值仅在创建或重置时显示一次。",
      },
      {
        term: "上游账号",
        desc: "一套上游凭据（Base URL + API Key）。同一把 Key 要用在两个分组就复制成两个账号；只改归属直接改「所属分组」，模型会一起迁过去。",
      },
      {
        term: "上游模型名",
        desc: "上游站点模型列表里的名字。Akhub 转发请求时总是用它调用上游。",
      },
      {
        term: "下游模型名",
        desc: "客户端调用 Akhub 时填的模型名；留空就用上游模型名。多个账号填成同一个下游模型名，会作为同一个模型一起调度。在账号的「模型管理」里设置。",
      },
      {
        term: "调度目标",
        desc: "「下游模型名 + 账号 + 上游模型名」的组合，由模型目录自动生成，不单独配置。",
      },
      { term: "候选过滤", desc: "请求记录里展示本次调度淘汰了哪些目标、原因是什么。" },
    ],
  },
  {
    title: "调度规则",
    terms: [
      {
        term: "账号优先级与层",
        desc: "优先级只配在账号上（默认 0，越大越优先）。同值同层，层内按评分分配；跨层严格保底。",
      },
      {
        term: "调度权重",
        desc: "只决定同一层内怎么分流量，不会让低优先级层越过高优先级层。五个维度之和必须是 100。",
      },
      {
        term: "粘性绑定",
        desc: "同一会话的后续请求优先落在上次成功的上游，以提高缓存命中；粘性等待过久仍会切换。",
      },
      {
        term: "能力降级",
        desc: "故障切换时只允许丢弃白名单内能力（thinking 块、协议独有采样参数）；工具、图片与结构化输出永不丢弃。",
      },
      { term: "半开试运行", desc: "目标熔断后先放少量流量探测，成功则恢复，失败则继续冷却。" },
    ],
  },
  {
    title: "成本口径",
    terms: [
      {
        term: "倍率",
        desc: "上游的计费折扣系数，不是价格；只能在同一个下游模型名内比较，跨模型相加会失真。",
      },
      { term: "校准系数", desc: "编码「站 A 的 x1 约等于站 B 的 x0.7」这类跨站点差异；有效倍率 = 上游倍率 × 校准系数。" },
      { term: "分组倍率上限", desc: "绝对红线：有效倍率高于它的目标会被暂停，等于它仍然允许调用。" },
      { term: "宽限期", desc: "临时刷新失败后可短期沿用可信报价的时间。所有可用凭据都遭计费接口明确拒绝时，立即暂停调度。" },
      { term: "探针", desc: "Akhub 定时向上游查询倍率或模型目录。单个账号失败时单独处理，多账号集中失败时再判断是否为系统性故障。" },
      { term: "模型自动同步失败", desc: "最近一次后台同步未成功。系统保留原目录并自动重试。点击账号旁的异常提示查看详情。" },
    ],
  },
  {
    title: "运行与计量",
    terms: [
      { term: "RPM / TPM / 并发", desc: "每分钟请求数、每分钟 Token 数与同时在途数；留空表示不限。TPM 按请求体保守估算。" },
      { term: "保留期", desc: "请求元数据落库的天数。设为 0 表示不写历史明细，总览指标只覆盖当天且重启清零。" },
      { term: "在途 / 排队", desc: "在途是已经发出上游、尚未结束的请求；排队是等待调度名额的请求。" },
      { term: "配置版本", desc: "用于发现多个标签页同时修改配置。保存时版本不一致会提示重新加载，避免互相覆盖。" },
    ],
  },
];

export function GlossaryDialog({ open, onClose }: { open: boolean; onClose: () => void }) {
  return (
    <Modal open={open} onClose={onClose} title="术语表" size="lg">
      <div className="glossary glossary-columns">
        {GROUPS.map((group) => (
          <section key={group.title} className="glossary-group">
            <h3 className="glossary-title">{group.title}</h3>
            <dl className="glossary-list">
              {group.terms.map((item) => (
                <div key={item.term} className="glossary-item">
                  <dt>{item.term}</dt>
                  <dd>{item.desc}</dd>
                </div>
              ))}
            </dl>
          </section>
        ))}
      </div>
    </Modal>
  );
}
