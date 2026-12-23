/**
 * 统一的 Token 计费三行价格展示组件（供「模型管理」与「调度视图」复用）。
 *
 * 严格按三行对齐：
 * 1. 上游：实际折后成本价（入 / 出 / 缓读 / 缓写，基准 × 倍率收入 title）
 * 2. 下游：实际折后卖价（入 / 出 / 缓读 / 缓写）
 * 3. 官方：官方基准价（来自 models.dev 或内置国模锚点，来源与模型 ID 收入 title）
 */
import { Badge } from "./ui";

interface PriceQuad {
  input?: string | null;
  output?: string | null;
  cacheRead?: string | null;
  cacheWrite?: string | null;
}

function hasAnyPrice(quad: PriceQuad): boolean {
  return (
    quad.input != null ||
    quad.output != null ||
    quad.cacheRead != null ||
    quad.cacheWrite != null
  );
}

function formatQuad(quad: PriceQuad): string {
  const parts: string[] = [];
  if (quad.input != null || quad.output != null) {
    parts.push(`入 $${quad.input ?? "—"} / 出 $${quad.output ?? "—"}`);
  }
  if (quad.cacheRead != null) parts.push(`缓读 $${quad.cacheRead}`);
  if (quad.cacheWrite != null) parts.push(`缓写 $${quad.cacheWrite}`);
  return parts.join(" · ");
}

function officialSourceLabel(source?: string | null): string {
  if (source === "models.dev") return "models.dev";
  if (source === "builtin_domestic") return "内置国模官方锚点";
  return source || "官方目录";
}

export function TokenPriceLines({
  upstream,
  downstream,
  official,
  upstreamFallback,
  upstreamTitle,
  upstreamManual,
  officialSource,
  officialMatchedModel,
  extraDownstreamNote,
  downstreamTitle,
}: {
  upstream: PriceQuad;
  downstream: PriceQuad;
  official: PriceQuad;
  /** 当上游未采到任何 Token 单价时的占位文案（例如 "未获取到单价" 或 "倍率 0.5x"）。 */
  upstreamFallback: string;
  /** 悬停提示（通常包含基准价 × 倍率与币种口径）。 */
  upstreamTitle?: string;
  /** 是否包含管理员手动覆盖的 Token 单价。 */
  upstreamManual?: boolean;
  officialSource?: string | null;
  officialMatchedModel?: string | null;
  /** 例如未获取到 Token 单价但命中按次/按秒下游价时，保留 "0.02/次" 说明。 */
  extraDownstreamNote?: string | null;
  /** 下游价格行的悬停提示。 */
  downstreamTitle?: string;
}) {
  const hasUp = hasAnyPrice(upstream);
  const hasDown = hasAnyPrice(downstream) || Boolean(extraDownstreamNote);
  const hasOff = hasAnyPrice(official);

  const officialTitle = hasOff
    ? [
        `官方参考价（USD/MTok）`,
        `来源：${officialSourceLabel(officialSource)}`,
        officialMatchedModel ? `匹配模型：${officialMatchedModel}` : null,
      ]
        .filter(Boolean)
        .join(" · ")
    : undefined;

  return (
    <div className="price-lines">
      <div className="price-line" title={upstreamTitle}>
        <span className="price-line-tag is-upstream">上游</span>
        <span
          className={`mono price-line-val${hasUp ? " is-strong" : " is-muted"}`}
        >
          {hasUp ? formatQuad(upstream) : upstreamFallback}
        </span>
        {hasUp && upstreamManual && (
          <Badge tone="info">手动</Badge>
        )}
      </div>

      {hasDown && (
        <div
          className="price-line"
          title={downstreamTitle ?? "下游 Sub2API 折后实际卖价（USD/MTok）"}
        >
          <span className="price-line-tag is-downstream">下游</span>
          <span className="mono price-line-val is-dim">
            {hasAnyPrice(downstream) ? formatQuad(downstream) : extraDownstreamNote}
          </span>
        </div>
      )}

      {hasOff && (
        <div className="price-line" title={officialTitle}>
          <span className="price-line-tag is-official">官方</span>
          <span className="mono price-line-val is-faint">
            {formatQuad(official)}
          </span>
        </div>
      )}
    </div>
  );
}
