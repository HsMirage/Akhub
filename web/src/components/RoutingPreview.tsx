import { useEffect, useMemo, useState } from "react";
import { api } from "../lib/api";
import type { Data } from "../lib/store";
import type { Group, RoutingProjection, SchedulingWeights } from "../lib/types";
import { Badge, Button, Field } from "./ui";

const percent = (share: number) => (share * 100).toFixed(1) + "%";

export function RoutingPreview({ group, data, weights }: {
  group: Group;
  data: Data;
  weights: SchedulingWeights | null;
}) {
  const [expanded, setExpanded] = useState(false);
  const [choice, setChoice] = useState("");
  const [refresh, setRefresh] = useState(0);
  const [result, setResult] = useState<RoutingProjection | null>(null);
  const [error, setError] = useState("");
  const models = useMemo(() => data.models
    .filter((m) => m.group_id === group.id && m.enabled)
    .sort((a, b) => b.dispatch_targets - a.dispatch_targets || a.name.localeCompare(b.name)),
    [data.models, group.id]);
  const accounts = useMemo(() => new Map(data.accounts.map((a) => [a.id, a.name])), [data.accounts]);
  const model = (models.find((m) => m.name === choice) ?? models[0])?.name;

  useEffect(() => {
    setResult(null);
    setError("");
    if (!expanded || !model || !weights) return;
    const controller = new AbortController();
    const { signal } = controller;
    const timer = window.setTimeout(() => {
      void api.routingPreview(group.id, model, weights, signal).then((v) => {
        if (!signal.aborted) setResult(v);
      }).catch((cause: unknown) => {
        if (!signal.aborted) setError(cause instanceof Error ? cause.message : "无法加载分流预览");
      });
    }, 220);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [group.id, expanded, model, weights, refresh]);

  return (
    <details className="routing-preview" onToggle={(e) => setExpanded(e.currentTarget.open)}>
      <summary>预览账号分流</summary>
      <p className="settings-note">只比较权重变化。使用当前价格、优先级和健康数据，估计不复用会话时的首选比例。不会发送推理请求或保存设置。</p>
      {!model ? <p>该分组暂无已启用模型。</p> : (
        <>
          <Field label="预览模型">{(id) => (
            <select className="select" id={id} value={model} onChange={(e) => setChoice(e.target.value)}>
              {models.map((m) => <option key={m.id} value={m.name}>{m.name}</option>)}
            </select>
          )}</Field>
          <div aria-live="polite">
            {!weights ? "请先将五项权重调整为合计 100。" : error ? (
              <div className="row">
                <span role="alert">{error}</span>
                <Button size="sm" onClick={() => setRefresh((v) => v + 1)}>重试</Button>
              </div>
            ) : !result ? "正在计算…" : result.total === 0 ? "暂无可选线路，请检查账号状态和价格门控。" : (
              <>
                <div className="routing-preview-meta">
                  <Badge tone={result.backup ? "warn" : "neutral"}>{result.backup ? "备用接管" : "主用"} · 优先级 {result.priority}</Badge>
                  <span>{result.total} 个账号</span>
                  <Button size="sm" variant="ghost" onClick={() => setRefresh((v) => v + 1)}>重新计算</Button>
                </div>
                <table className="routing-comparison">
                  <thead><tr><th>账号</th><th>当前</th><th>调整后</th><th>变化</th></tr></thead>
                  <tbody>
                    {result.items.map((item) => {
                      const diff = (item.proposed - item.current) * 100;
                      return <tr key={item.account_id}>
                        <td>{accounts.get(item.account_id) ?? item.account_id}</td>
                        <td>{percent(item.current)}</td>
                        <td><strong>{percent(item.proposed)}</strong></td>
                        <td>{Math.abs(diff) < 0.05 ? "持平" : `${diff > 0 ? "+" : ""}${diff.toFixed(1)}`}</td>
                      </tr>;
                    })}
                  </tbody>
                </table>
                <p className="settings-note">{result.total === 1 ? "只有一个可选账号，单独调整权重不会改变分配。" : "变化单位为百分点。仅显示当前首选层，其他优先级和备用账号按需接管。"}{result.total > result.items.length && " 列出调整后占比最高的 50 个账号。"}</p>
              </>
            )}
          </div>
        </>
      )}
    </details>
  );
}
