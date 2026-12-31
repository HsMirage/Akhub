import { useEffect, useMemo, useState } from "react";
import { api } from "../lib/api";
import { formatDuration, formatTime } from "../lib/format";
import type { Data } from "../lib/store";
import type { Group, ModelTraffic, RoutingProjection, SchedulingWeights } from "../lib/types";
import { Badge, Button, Field } from "./ui";

const percent = (share: number) => (share * 100).toFixed(1) + "%";

const measured = (value: number | null) => value === null ? "—" : percent(value);
const speed = (value: number | null) => value === null ? "—" : value.toFixed(1);
const elapsed = (value: number | null) => value === null ? "—" : formatDuration(value);
function priceGap(value: number) {
  if (value === 0) return "价差为 0 美元";
  const amount = Math.abs(value);
  const amountText = amount < 0.0001 ? "不到 0.0001" : `约 ${amount.toFixed(4)}`;
  return `比普通输入${value > 0 ? "少" : "多"}${amountText} 美元`;
}

function History({ traffic, accounts }: {
  traffic: ModelTraffic | null;
  accounts: ReadonlyMap<string, string>;
}) {
  const [accountsOpen, setAccountsOpen] = useState(false);
  if (!traffic) return null;
  const { summary: s, cache_price: price } = traffic;
  const limit = traffic.capped && "仅统计最近两万条。";
  if (!traffic.requests) {
    return <p className="settings-note" role="status">这段时间没有请求记录，可扩大时间范围。</p>;
  }
  if (!traffic.dispatched) {
    return <p className="settings-note" role="status">
      有 {traffic.requests.toLocaleString()} 条记录，未参与调度。请在请求记录中区分投递前拒绝和直连查询。{limit}
    </p>;
  }
  if (!s.final_success) {
    return <div className="callout callout-warn" role="status">
      {traffic.dispatched.toLocaleString()} 次调度均未记录成功结果。请先在请求记录中检查线路报错或客户端断开，再比较权重。{limit}
    </div>;
  }
  const rows = traffic.accounts.filter((a) => a.final_success > 0)
    .sort((a, b) => b.final_success - a.final_success);
  return (
    <section className="traffic-history" aria-label="历史缓存与输出">
      <div className="traffic-heading">
        <strong>缓存与输出</strong>
        <span>{traffic.dispatched.toLocaleString()} 次调度 · {s.final_success.toLocaleString()} 次成功{traffic.capped && " · 仅最近两万条"}</span>
      </div>
      <dl className="traffic-readings">
        <div><dt>缓存读占比</dt><dd>{measured(s.cache_hit)}</dd><small>{s.cache_samples} 次上报</small></div>
        <div><dt>持续输出中位</dt><dd>{speed(s.median_stream_tps)}</dd><small>{s.stream_speed_samples} 次 · Token/s</small></div>
        <div><dt>完成耗时中位</dt><dd>{elapsed(s.median_duration_ms)}</dd><small>P95 {elapsed(s.p95_duration_ms)}</small></div>
      </dl>
      <p className="traffic-sub traffic-reuse"><span>沿用绑定 {measured(traffic.reused_cache_hit)}（{traffic.reused_cache_samples} 次）</span> <span>未命中绑定 {measured(traffic.unbound_cache_hit)}（{traffic.unbound_cache_samples} 次）</span></p>
      {price ? (
        <div className="traffic-price">
          <strong>按当前售价，{price.estimated_net_savings_usd === null
            ? `缓存读取${priceGap(price.estimated_read_savings_usd)}`
            : `缓存读写合计${priceGap(price.estimated_net_savings_usd)}`}</strong>
          <span>已读取 {s.cache_read_tokens?.toLocaleString()} Token。每百万普通输入 ${price.input_usd_per_million}，缓存读取 ${price.read_usd_per_million}。</span>
          {price.estimated_net_savings_usd === null
            ? <span>写入用量或单价不全，仅估算读取价差。</span>
            : !!s.cache_write_tokens && <span>读取{priceGap(price.estimated_read_savings_usd)}。另有写入 {s.cache_write_tokens.toLocaleString()} Token，每百万 ${price.write_usd_per_million}。</span>}
          <span>报价同步于 {formatTime(price.refreshed_at)}，按 {formatTime(price.as_of)} 基础售价重计。未计长上下文分档和用户折扣，实际费用以账单为准。</span>
        </div>
      ) : (
        <p className="traffic-sub">{!s.cache_samples ? "没有有效的缓存读用量。" : traffic.per_call_success ? "包含按次计费的请求。" : "缺少可核对的同名模型售价或用量。"}暂不估算缓存读价差。</p>
      )}
      <details className="traffic-accounts" open={accountsOpen}>
        <summary onClick={(event) => {
          // 浏览器的 toggle 事件可能晚于下一次选择范围，先记下本次展开状态。
          event.preventDefault();
          setAccountsOpen((open) => !open);
        }}>查看最终成功账号与统计口径</summary>
        <table className="traffic-table">
          <thead><tr><th>账号</th><th>成功</th><th>缓存读</th><th>持续输出</th><th>完成</th></tr></thead>
          <tbody>{rows.map((a) => (
            <tr key={a.account_id}>
              <th scope="row">{accounts.get(a.account_id) ?? a.account_id}</th>
              <td data-label="成功">{a.final_success}</td>
              <td data-label="缓存读">{measured(a.cache_hit)}<small>{a.cache_samples} 次</small></td>
              <td data-label="持续输出">{speed(a.median_stream_tps)}<small>{a.stream_speed_samples} 次</small></td>
              <td data-label="完成">{elapsed(a.median_duration_ms)}<small>{a.duration_samples} 次</small></td>
            </tr>
          ))}</tbody>
        </table>
        <p className="traffic-sub">按最终成功账号统计，含复用和重试成功。缓存读取量除以对应总输入量，未上报不算零。命中后改选的请求只算入总体。</p>
        <p className="traffic-sub">持续输出只看最后一次成功投递，从首字算到结束。至少输出 32 Token 且持续 1 秒，剔除每秒超过 500 Token 的异常值。可能包含推理量。</p>
        <p className="traffic-sub">完成时间包括排队、重试和首字等待。P95 表示约 95% 的请求在该时间内完成。末次投递平均首字 {elapsed(s.mean_first_token_ms === null ? null : Math.round(s.mean_first_token_ms))}。请求长度和复用情况不同，不能直接按单列给账号排名。</p>
      </details>
    </section>
  );
}

type PreviewQuery<T> = (signal: AbortSignal) => Promise<T>;

// 展示时核对请求本身。只在 effect 里清空旧值，会让新范围短暂显示上一轮的费用或份额。
function usePreviewQuery<T>(query: PreviewQuery<T> | null, delay = 0) {
  const [response, setResponse] = useState<{
    query: PreviewQuery<T>;
    data?: T;
    error?: string;
  }>();
  useEffect(() => {
    if (!query) return;
    const controller = new AbortController();
    const { signal } = controller;
    const read = () => {
      void query(signal).then((data) => {
        if (!signal.aborted) setResponse({ query, data });
      }).catch((cause: unknown) => {
        if (!signal.aborted) {
          const error = cause instanceof Error && cause.message ? cause.message : "无法加载分流预览";
          setResponse({ query, error });
        }
      });
    };
    const timer = delay ? window.setTimeout(read, delay) : undefined;
    if (!delay) read();
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [query, delay]);
  return response?.query === query ? response : undefined;
}

export function RoutingPreview({ group, data, weights }: {
  group: Group;
  data: Data;
  weights: SchedulingWeights | null;
}) {
  const [expanded, setExpanded] = useState(false);
  const [minutes, setMinutes] = useState(60);
  const [choice, setChoice] = useState("");
  const [refresh, setRefresh] = useState(0);
  const models = useMemo(() => data.models
    .filter((m) => m.group_id === group.id && m.enabled)
    .sort((a, b) => Number(b.listed) - Number(a.listed) || b.dispatch_targets - a.dispatch_targets || a.name.localeCompare(b.name)),
    [data.models, group.id]);
  const accounts = useMemo(() => new Map(data.accounts.map((a) => [a.id, a.name])), [data.accounts]);
  const model = (models.find((m) => m.name === choice) ?? models[0])?.name;

  // 调整权重时只重算分配，历史流量不必随每次按键重新读库。
  const enabled = data.settings.retention_days !== 0;
  const trafficQuery = useMemo<PreviewQuery<ModelTraffic> | null>(
    () => expanded && model && enabled ? (signal) => api.modelTraffic(group.id, model, minutes, signal) : null,
    [group.id, model, minutes, expanded, enabled, refresh],
  );
  const projectionQuery = useMemo<PreviewQuery<RoutingProjection> | null>(
    () => expanded && model && weights ? (signal) => api.routingPreview(group.id, model, weights, signal) : null,
    [group.id, expanded, model, weights, refresh],
  );
  const history = usePreviewQuery(trafficQuery);
  const traffic = history?.data ?? null;
  const trafficError = history?.error ? "暂时读不到历史流量，可重新计算。" : "";
  const projection = usePreviewQuery(projectionQuery, 220);
  const result = projection?.data;
  const error = projection?.error;

  return (
    <details className="routing-preview" onToggle={(e) => {
      if (e.target !== e.currentTarget) return;
      setExpanded(e.currentTarget.open);
      if (e.currentTarget.open) e.currentTarget.closest(".form-section")?.scrollIntoView({ block: "start" });
    }}>
      <summary>预览账号分流</summary>
      <p className="settings-note">先看实际缓存和输出，再比较新请求可能选中的账号。切换预设只改变预计比例，不会改写历史、发出推理请求或保存配置。</p>
      {!model ? <p>该分组暂无已启用模型。</p> : (
        <>
          <div className="traffic-filters">
            <Field label="预览模型">{(id) => (
              <select className="select" id={id} value={model} onChange={(e) => setChoice(e.target.value)}>
                {models.map((m) => <option key={m.id} value={m.name}>{m.name}{m.listed ? "" : " · 未上架"}</option>)}
              </select>
            )}</Field>
            {enabled && <Field label="统计范围">{(id) => (
              <select className="select" id={id} value={minutes} onChange={(e) => setMinutes(Number(e.target.value))}>
                {[1, 6, 24].map((h) => <option key={h} value={h * 60}>近 {h} 小时</option>)}
              </select>
            )}</Field>}
          </div>
          <History key={model} traffic={traffic} accounts={accounts} />
          {trafficError && <div className="row" role="alert">
            <span>{trafficError}</span>
            <Button size="sm" onClick={() => setRefresh((v) => v + 1)}>重读历史</Button>
          </div>}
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
                  <thead><tr><th>账号</th><th>近 {minutes / 60}h</th><th>当前预计</th><th>调整后</th><th>变化</th></tr></thead>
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
                  {traffic ? `近 ${minutes / 60} 小时实际调度 ${traffic.dispatched} 次，沿用绑定 ${traffic.reused} 次。首选占比只算 ${traffic.unbound_first} 次未命中绑定的首次投递，其中 ${traffic.reselected} 次为重新选路。历史值含当时可用的其他层。`
                    : !enabled ? "未保存请求记录，无法比较历史首选。" : trafficError ? "实际首选份额暂不可用。" : "正在读取首选记录…"}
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
