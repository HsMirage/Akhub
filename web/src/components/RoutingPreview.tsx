import { useEffect, useMemo, useState } from "react";
import { api } from "../lib/api";
import type { Data } from "../lib/store";
import type { Group, ModelTraffic, RoutingProjection, SchedulingWeights } from "../lib/types";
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
  const [traffic, setTraffic] = useState<ModelTraffic | null>(null);
  const [trafficError, setTrafficError] = useState("");
  const [result, setResult] = useState<RoutingProjection | null>(null);
  const [error, setError] = useState("");
  const models = useMemo(() => data.models
    .filter((m) => m.group_id === group.id && m.enabled)
    .sort((a, b) => Number(b.listed) - Number(a.listed) || b.dispatch_targets - a.dispatch_targets || a.name.localeCompare(b.name)),
    [data.models, group.id]);
  const accounts = useMemo(() => new Map(data.accounts.map((a) => [a.id, a.name])), [data.accounts]);
  const model = (models.find((m) => m.name === choice) ?? models[0])?.name;

  // 调整权重时只重算分配，历史流量不必随每次按键重新读库。
  const enabled = data.settings.retention_days !== 0;
  useEffect(() => {
    setTraffic(null);
    setTrafficError("");
    if (!expanded || !model || !enabled) return;
    const controller = new AbortController();
    const { signal } = controller;
    void api.modelTraffic(group.id, model, signal).then((x) => {
      if (!signal.aborted) setTraffic(x);
    }).catch(() => {
      if (!signal.aborted) setTrafficError("暂时读不到历史流量，可重新计算。");
    });
    return () => controller.abort();
  }, [group.id, model, expanded, enabled, refresh]);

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
    <details className="routing-preview" onToggle={(e) => {
      setExpanded(e.currentTarget.open);
      if (e.currentTarget.open) e.currentTarget.closest(".form-section")?.scrollIntoView({ block: "start" });
    }}>
      <summary>预览账号分流</summary>
      <p className="settings-note">只比较权重变化。使用当前价格、优先级和健康数据，估计不复用会话时的首选比例。不会发送推理请求或保存设置。</p>
      {!model ? <p>该分组暂无已启用模型。</p> : (
        <>
          <Field label="预览模型">{(id) => (
            <select className="select" id={id} value={model} onChange={(e) => setChoice(e.target.value)}>
              {models.map((m) => <option key={m.id} value={m.name}>{m.name}{m.listed ? "" : " · 未上架"}</option>)}
            </select>
          )}</Field>
          <div aria-live="polite">
            {!weights ? "请先将五项权重调整为合计 100。" : error ? (
              <div className="row">
                <span role="alert">{error}</span>
                <Button size="sm" onClick={() => setRefresh((v) => v + 1)}>重试</Button>
              </div>
            ) : !result ? "正在计算…" : result.total === 0 ? (
              <div className="row">
                <span>暂无可选线路，请检查账号、密钥和价格限制。</span>
                <Button size="sm" variant="ghost" onClick={() => setRefresh((v) => v + 1)}>重新计算</Button>
              </div>
            ) : (
              <>
                <div className="routing-preview-meta">
                  <Badge tone={result.backup ? "warn" : "neutral"}>{result.backup ? "备用接管" : "主用"} · 优先级 {result.priority}</Badge>
                  <span>{result.total} 个账号 · {result.api_origins} 个上游站点</span>
                  <Button size="sm" variant="ghost" onClick={() => setRefresh((v) => v + 1)}>重新计算</Button>
                </div>
                {result.total > 1 && result.api_origins === 1 && (
                  <p className="settings-note"><Badge tone="warn">共用上游</Badge> 这些账号使用同一站点。如果站点故障，切换账号也可能失败。</p>
                )}
                <table className="routing-comparison">
                  <thead><tr><th>账号</th><th>近 1h</th><th>当前预计</th><th>调整后</th><th>变化</th></tr></thead>
                  <tbody>
                    {result.items.map((item) => {
                      const diff = (item.proposed - item.current) * 100;
                      const first = traffic?.accounts.find((a) => a.account_id === item.account_id)?.unbound_first ?? 0;
                      return <tr key={item.account_id}>
                        <td>{accounts.get(item.account_id) ?? item.account_id}</td>
                        <td>{traffic?.unbound_first ? percent(first / traffic.unbound_first) : "—"}</td>
                        <td>{percent(item.current)}</td>
                        <td><strong>{percent(item.proposed)}</strong></td>
                        <td>{Math.abs(diff) < 0.05 ? "持平" : `${diff > 0 ? "+" : ""}${diff.toFixed(1)}`}</td>
                      </tr>;
                    })}
                  </tbody>
                </table>
                <p className="settings-note">
                  {traffic ? `近 1 小时实际调度 ${traffic.dispatched} 次，沿用绑定 ${traffic.reused} 次。首选占比只算 ${traffic.unbound_first} 次未命中绑定的首次投递，其中 ${traffic.reselected} 次为重新选路。历史值含当时可用的其他层。${traffic.capped ? "仅统计最近两万条。" : ""}`
                    : !enabled ? "未保存请求记录，无法比较历史首选。" : trafficError || "正在读取首选记录…"}
                </p>
                <p className="settings-note">{result.total === 1 ? "只有一个可选账号，单独调整权重不会改变分配。" : "变化单位为百分点。仅显示当前首选层，其他优先级和备用账号按需接管。"}{result.total > result.items.length && " 列出调整后占比最高的 50 个账号。"}</p>
              </>
            )}
          </div>
        </>
      )}
    </details>
  );
}
