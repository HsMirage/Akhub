/**
 * 概览页。
 *
 * 配置链是 分组 → 账号 → 账号里的模型目录（自动生成调度目标），缺任何一环
 * 都无法对外服务，而错误只会在真实调用时以 503 的形式暴露。所以配置未完成时，
 * 这一页的主体是一份引导清单：直接告诉你缺哪一步、点哪里补。
 */
import { useMemo, useState } from "react";

import type { Data } from "../lib/store";
import { useNow } from "../lib/store";
import { PROTOCOL_LABELS, TARGET_STATUS_LABELS } from "../lib/types";
import type { Route } from "../routes";
import { Badge, Button, CopyButton, EmptyState, InfoTip } from "../components/ui";
import { TrendChart } from "../components/TrendChart";
import {
  IconAlert,
  IconArrowRight,
  IconCheck,
  IconChevronDown,
  IconCube,
  IconGauge,
  IconInbox,
  IconKey,
  IconRoute,
  IconServer,
} from "../components/Icons";
import {
  formatChangeAction,
  formatChangeResult,
  formatDuration,
  formatRelative,
  formatStaleFor,
  formatTime,
  statusTone,
} from "../lib/format";
import type { TargetStatus } from "../lib/types";
import { errorCodeInfo } from "../lib/error-codes";

export function Overview({
  data,
  navigate,
}: {
  data: Data;
  navigate: (route: Route, params?: Record<string, string>) => void;
}) {
  const { overview, groups, accounts, models } = data;
  const now = useNow(15_000);
  const [guideOpen, setGuideOpen] = useState(false);
  /** 未分配账号不参与调度（§4.2.3）：概览必须把它和"已接入"区分开。 */
  const unassignedAccounts = useMemo(
    () => accounts.filter((account) => account.group_id === null).length,
    [accounts],
  );

  const requests = overview.recent_requests;
  const failures = overview.requests - overview.successful - overview.disconnected;
  const groupNames = useMemo(() => new Map(groups.map((g) => [g.id, g.name])), [groups]);
  const details = !overview.retention_off;

  const steps = [
    {
      title: "创建分组",
      desc: "分组是调度的硬边界，同时签发下游 API Key",
      done: groups.length > 0,
      route: "groups" as const,
    },
    {
      title: "接入上游账号",
      desc: "填 Base URL 与上游 Key，不需要填任何模型能力字段；还没想好归属就先建未分配账号",
      done: accounts.length > 0,
      route: "accounts" as const,
    },
    {
      title: "配置模型名",
      desc: "在账号的模型管理里获取模型；把同一个模型填成相同的下游模型名，就会合并显示",
      done: models.length > 0,
      route: "accounts" as const,
    },
    {
      title: "启用调度",
      desc: "启用模型后自动生成调度目标，按账号评分与可用性自动分配",
      done: overview.dispatch_targets > 0,
      route: "targets" as const,
    },
  ];
  const currentStep = steps.findIndex((step) => !step.done);
  const ready = currentStep === -1;
  const windowLabel = details ? `近 ${formatWindow(overview.window_secs)}` : "当日";

  const unhealthy = (Object.entries(overview.target_status) as [TargetStatus, number][]).filter(
    ([status, count]) => !["active", "disabled", "missing_model"].includes(status) && count > 0,
  );

  return (
    <>
      <Alerts
        overview={overview}
        unhealthy={unhealthy}
        navigate={navigate}
      />

      {/* 保留期为 0 时明细不落库，统计只覆盖当日——不说清楚会被误读成"没数据"（§24.2）。 */}
      {overview.retention_off && (
        <div className="callout callout-warn" role="status">
          <span style={{ flex: 1 }}>
            请求元数据保留天数当前为 0：明细不落库，这里的运行指标来自内存汇总，
            <b>只覆盖当天</b>，重启后清零。
          </span>
          <Button size="sm" variant="secondary" onClick={() => navigate("settings")}>
            去设置
          </Button>
        </div>
      )}

      {/* 核心指标一屏聚焦：流量健康、延迟、实时并发与资源拓扑，让趋势图与最近错误首屏可见。 */}
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">运行态势</h2>
          <span className="section-desc">{windowLabel} · 并发与排队为当前值</span>
          <div className="section-actions overview-scale-pills">
            <button
              type="button"
              className="scale-pill"
              onClick={() => navigate("groups")}
              title="查看分组配置"
            >
              <IconKey size={12} /> <b>{overview.groups}</b> 分组
            </button>
            <button
              type="button"
              className="scale-pill"
              onClick={() => navigate("accounts")}
              title={
                unassignedAccounts > 0
                  ? `${unassignedAccounts} 个未分配账号不参与调度`
                  : "查看上游账号"
              }
            >
              <IconServer size={12} /> <b>{accounts.length}</b> 账号
              {unassignedAccounts > 0 && <span className="text-faint">({unassignedAccounts}未分配)</span>}
            </button>
            <button
              type="button"
              className="scale-pill"
              onClick={() => navigate("targets")}
              title={`${overview.listable_models} 个已上架 / ${overview.logical_models} 个逻辑模型`}
            >
              <IconCube size={12} /> <b>{overview.listable_models}</b> 可用模型
            </button>
            {ready && (
              <Button
                size="sm"
                variant="secondary"
                icon={<IconChevronDown size={12} />}
                onClick={() => setGuideOpen((open) => !open)}
              >
                {guideOpen ? "收起接入指南" : "接入指南"}
              </Button>
            )}
          </div>
        </header>
        <div className="section-body">
          <div className="metrics overview-metrics">
            <Stat
              icon={<IconInbox size={13} />}
              label={`${windowLabel}请求`}
              value={formatMetricNumber(overview.requests)}
              hint={
                overview.success_rate === null
                  ? "暂无请求"
                  : `成功率 ${formatSuccessRate(overview.success_rate)}`
              }
              tone={
                overview.success_rate === null
                  ? undefined
                  : overview.success_rate < 0.9
                    ? "danger"
                    : overview.success_rate < 0.95
                      ? "warn"
                      : overview.success_rate >= 0.99
                        ? "success"
                        : undefined
              }
              onClick={details ? () => navigate("requests") : undefined}
            />
            <Stat
              icon={<IconGauge size={13} />}
              label="延迟 P50 / P95"
              value={`${formatMetricDuration(overview.p50_latency_ms)} / ${formatMetricDuration(overview.p95_latency_ms)}`}
              hint={`平均 ${formatMetricDuration(overview.avg_latency_ms)} · 分位数取最近 ${formatMetricNumber(overview.latency_samples)} 条`}
            />
            <Stat
              icon={<IconRoute size={13} />}
              label="实时在途 / 排队"
              value={`${formatMetricNumber(overview.in_flight)} / ${formatMetricNumber(overview.queued)}`}
              hint={
                overview.queue_timeouts > 0
                  ? `${windowLabel}队列超时 ${overview.queue_timeouts} 次`
                  : `${overview.sticky_bindings} 条粘性会话绑定`
              }
              live={overview.in_flight > 0 || overview.queued > 0}
              tone={overview.queued > 0 || overview.queue_timeouts > 0 ? "warn" : undefined}
            />
            <Stat
              icon={<IconCheck size={13} />}
              label="活跃调度目标"
              value={`${formatMetricNumber(overview.target_status.active ?? 0)} / ${formatMetricNumber(overview.dispatch_targets)}`}
              hint={unhealthy.length > 0
                ? unhealthy.map(([status, count]) => `${count} 个${TARGET_STATUS_LABELS[status]}`).join("，")
                : `${formatMetricNumber(overview.target_status.disabled ?? 0)} 个已停用`}
              tone={unhealthy.length > 0 ? "warn" : undefined}
              onClick={() => navigate("targets")}
            />
          </div>
        </div>
      </section>

      {ready && guideOpen && <ReadyPanel data={data} navigate={navigate} />}

      <div className={details ? "traffic-grid" : undefined}>
        <section className="section">
          <header className="section-head">
            <h2 className="section-title">请求趋势</h2>
            <span className="section-desc">近 {formatWindow(overview.window_secs)} · 按小时统计</span>
          </header>
          <div className="section-body">
            <TrendChart points={overview.trend} windowSecs={overview.window_secs} />
          </div>
        </section>
        {details && (
          <section className="section failure-breakdown">
            <header className="section-head">
              <h2 className="section-title">主要失败</h2>
              <span className="section-desc">{windowLabel} · 按次数</span>
              <div className="section-actions">
                <Button size="sm" onClick={() => navigate("requests", { status: "failed" })}>
                  全部 {formatMetricNumber(failures)} 次
                </Button>
              </div>
            </header>
            {overview.failure_groups.length === 0 ? (
              <div className="table-empty">没有失败请求</div>
            ) : overview.failure_groups.map((item) => {
              const group = item.group_id ? groupNames.get(item.group_id) ?? item.group_id : "未识别分组";
              const reason = errorCodeInfo(item.error_code)?.label ?? item.error_code ?? "上游返回异常";
              return (
                <button type="button" className="failure-row"
                  key={JSON.stringify([item.group_id, item.logical_model, item.http_status, item.error_code])}
                  title={`${group} · ${item.logical_model ?? "未识别模型"} · ${reason} · 最近 ${formatTime(item.last_at)}`}
                  onClick={() => navigate("requests", {
                    status: "failed", http_status: String(item.http_status),
                    ...(item.group_id && { group_id: item.group_id }),
                    ...(item.logical_model && { logical_model: item.logical_model }),
                    ...(item.error_code && { error_code: item.error_code }),
                  })}>
                  <Badge tone={statusTone(item.http_status, item.error_code)}>{item.http_status}</Badge>
                  <span className="failure-info">
                    <strong>{item.logical_model ?? "未识别模型"}</strong>
                    <span>{group} · {reason}</span>
                  </span>
                  <span className="failure-count tabular">
                    {formatMetricNumber(item.failures)} 次
                    <span className="failure-track" aria-hidden="true">
                      <i style={{ width: `${100 * item.failures / Math.max(1, failures)}%` }} />
                    </span>
                  </span>
                  <IconArrowRight size={13} />
                </button>
              );
            })}
            <button type="button" className="disconnect-link" onClick={() => navigate("requests", { error_code: "client_gone" })}>
              <span>客户端断开 · 单独统计</span>
              <b className="tabular">{formatMetricNumber(overview.disconnected)} 次</b>
              <IconArrowRight size={13} />
            </button>
          </section>
        )}
      </div>

      {!ready && (
        <section className="section">
          <header className="section-head">
            <h2 className="section-title">配置进度</h2>
            <span className="section-desc">完成后下游即可调用</span>
          </header>
          <div className="steps">
            {steps.map((step, index) => (
              <div
                key={step.title}
                className={`step is-clickable ${step.done ? "step-done" : index === currentStep ? "step-current" : ""}`}
                role="button"
                tabIndex={0}
                title={`前往「${step.title}」`}
                onClick={() => navigate(step.route)}
                onKeyDown={(event) => {
                  if (event.key === "Enter" || event.key === " ") {
                    event.preventDefault();
                    navigate(step.route);
                  }
                }}
              >
                <div className="step-num">
                  {step.done ? <IconCheck size={13} /> : index + 1}
                </div>
                <div>
                  <div className="step-title">{step.title}</div>
                  <div className="step-desc">{step.desc}</div>
                </div>
                <div className="step-action">
                  {index === currentStep ? (
                    <Button
                      variant="primary"
                      size="sm"
                      onClick={(event) => {
                        event.stopPropagation();
                        navigate(step.route);
                      }}
                      icon={<IconArrowRight size={13} />}
                    >
                      去配置
                    </Button>
                  ) : step.done ? (
                    <span className="step-link">
                      查看 <IconArrowRight size={12} />
                    </span>
                  ) : null}
                </div>
              </div>
            ))}
          </div>
        </section>
      )}

      <div className="overview-list-grid">
        <section className="section">
          <header className="section-head">
            <h2 className="section-title">最近错误</h2>
            <span className="section-desc">
              {windowLabel} · 含客户端断开
            </span>
            {details && overview.recent_errors.length > 0 && (
              <div className="section-actions">
                <Button size="sm" onClick={() => navigate("requests", { status: "error" })}>
                  查看全部
                </Button>
              </div>
            )}
          </header>
          {overview.recent_errors.length === 0 ? (
            <div className="table-empty">窗口内没有失败请求</div>
          ) : (
            <div className="table-wrap">
              <table className="data">
                <thead>
                  <tr>
                    <th>时间</th>
                    <th>请求 ID</th>
                    <th>下游模型名</th>
                    <th>状态码</th>
                    <th>错误码</th>
                  </tr>
                </thead>
                <tbody>
                  {overview.recent_errors.slice(0, 5).map((error) => (
                    <tr
                      key={error.request_id}
                      className={details ? "is-clickable" : undefined}
                      title={details ? "点击查看该请求的调度明细" : undefined}
                      onClick={details ? () => navigate("requests", { request_id: error.request_id }) : undefined}
                    >
                      <td className="cell-dim">{formatTime(error.started_at)}</td>
                      <td>
                        <div className="row" style={{ gap: 6 }}>
                          <div
                            className="mono cell-dim cell-truncate"
                            style={{ maxWidth: 82 }}
                            title={error.request_id}
                          >
                            {error.request_id}
                          </div>
                          <span onClick={(event) => event.stopPropagation()}>
                            <CopyButton
                              value={error.request_id}
                              iconOnly
                              label="复制请求 ID"
                            />
                          </span>
                        </div>
                      </td>
                      <td className="mono">{error.logical_model ?? "—"}</td>
                      <td>
                        <Badge tone={statusTone(error.http_status, error.error_code)}>
                          {error.http_status}
                        </Badge>
                      </td>
                      <td className="text-faint" title={error.error_code ?? undefined}>
                        <span className="row" style={{ gap: 4 }}>
                          {errorCodeInfo(error.error_code)?.label ?? error.error_code ?? "—"}
                          {errorCodeInfo(error.error_code) && (
                            <InfoTip
                              label={`错误码说明：${errorCodeInfo(error.error_code)?.label ?? ""}`}
                            >
                              <b>{errorCodeInfo(error.error_code)?.label}</b>
                              <br />
                              {errorCodeInfo(error.error_code)?.hint}
                            </InfoTip>
                          )}
                        </span>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        <section className="section">
          <header className="section-head">
            <h2 className="section-title">最近配置变化</h2>
            <span className="section-desc">最近 5 条管理操作</span>
          </header>
          {overview.recent_changes.length === 0 ? (
            <div className="table-empty">窗口内没有配置变化</div>
          ) : (
            <div className="table-wrap">
              <table className="data">
                <thead>
                  <tr>
                    <th>时间</th>
                    <th>动作</th>
                    <th>对象</th>
                    <th>结果</th>
                  </tr>
                </thead>
                <tbody>
                  {overview.recent_changes.slice(0, 5).map((change, index) => (
                    <tr key={`${change.occurred_at}-${change.action}-${index}`}>
                      <td className="cell-dim">{formatTime(change.occurred_at)}</td>
                      <td>
                        <div>{formatChangeAction(change.action)}</div>
                        <div className="text-faint" style={{ fontSize: 11 }}>
                          {change.actor}
                        </div>
                      </td>
                      <td>
                        <div
                          className="mono cell-dim cell-truncate"
                          style={{ maxWidth: 180 }}
                          title={change.object}
                        >
                          {change.object}
                        </div>
                      </td>
                      <td className="mono cell-dim">
                        {formatChangeResult(change.result)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      </div>

      {details && <section className="section">
        <header className="section-head">
          <h2 className="section-title">最近请求</h2>
          <span className="section-desc">只记元数据，不保存正文、图片、工具参数与思考内容</span>
          {requests.length > 0 && (
            <div className="section-actions">
              <Button size="sm" onClick={() => navigate("requests")}>
                查看全部
              </Button>
            </div>
          )}
        </header>
        {requests.length === 0 ? (
          <EmptyState
            icon={<IconInbox size={19} />}
            title={`${windowLabel}没有请求记录`}
            description={
              ready
                ? "配置已就绪。用分组 Key 向 /v1/messages 或 /v1/chat/completions 发一次请求，这里就会出现记录。"
                : "先完成上面的配置步骤。"
            }
          />
        ) : (
          <div className="table-wrap">
            <table className="data">
              <thead>
                <tr>
                  <th>时间</th>
                  <th>下游模型名</th>
                  <th>协议</th>
                  <th>耗时</th>
                  <th>状态</th>
                </tr>
              </thead>
              <tbody>
                {requests.slice(0, 6).map((record) => (
                  <tr
                    key={record.request_id}
                    className="is-clickable"
                    title="点击查看该请求的调度明细"
                    onClick={() =>
                      navigate("requests", { request_id: record.request_id })
                    }
                  >
                    <td className="cell-dim">{formatRelative(record.started_at, now)}</td>
                    <td className="mono">{record.logical_model ?? "—"}</td>
                    <td className="cell-dim">
                      {PROTOCOL_LABELS[record.protocol] ?? record.protocol} ·{" "}
                      {record.streaming ? "流式" : "普通"}
                    </td>
                    <td className="cell-dim">{formatDuration(record.duration_ms)}</td>
                    <td>
                      <Badge tone={statusTone(record.http_status, record.error_code)}>
                        {record.http_status}
                        {record.error_code ? ` ${record.error_code}` : ""}
                      </Badge>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>}
    </>
  );
}

/**
 * 顶部告警（§11.4）。
 *
 * 黄色：倍率过期但在宽限期内，仍可调度但已降权。红色：宽限期已结束硬停，
 * 或探针侧系统性故障。这两类都要求管理员动手，不能藏在列表里。
 */
function Alerts({
  overview,
  unhealthy,
  navigate,
}: {
  overview: Data["overview"];
  unhealthy: [TargetStatus, number][];
  navigate: (route: Route) => void;
}) {
  const items: { tone: "warn" | "danger"; text: string; route: Route }[] = [];
  if (overview.probe_systemic_failure) {
    items.push({
      tone: "danger",
      text: "超过半数账号在同一轮倍率刷新中失败，判定为探针侧系统性故障；所有账号宽限期已延长到 60 分钟。请检查出站网络。",
      route: "accounts",
    });
  }
  if (overview.multiplier_unknown.length > 0) {
    items.push({
      tone: "danger",
      text: `${overview.multiplier_unknown.length} 个账号倍率未知，已暂停调度。刷新成功后自动恢复。`,
      route: "accounts",
    });
  }
  if (overview.multiplier_stale.length > 0) {
    items.push({
      tone: "warn",
      text: `${overview.multiplier_stale.length} 个账号倍率已过期，最长 ${formatStaleFor(Math.max(...overview.multiplier_stale.map((a) => a.stale_for ?? 0)))}。宽限期内仍参与调度，评分已降低。`,
      route: "accounts",
    });
  }
  const hardStopped = unhealthy.filter(([status]) => status === "key_invalid" || status === "quota_exhausted");
  if (hardStopped.length > 0) {
    items.push({
      tone: "danger",
      text: hardStopped
        .map(([status, count]) => `${count} 个目标${TARGET_STATUS_LABELS[status]}`)
        .join("，"),
      route: "targets",
    });
  }
  if (items.length === 0) return null;

  return (
    <div className="alerts">
      {items.map((item) => (
        <div key={item.text} className={`callout callout-${item.tone}`}>
          <IconAlert size={15} />
          <span style={{ flex: 1 }}>{item.text}</span>
          <Button size="sm" variant="ghost" onClick={() => navigate(item.route)}>
            查看
          </Button>
        </div>
      ))}
    </div>
  );
}

/** 配置就绪后展示接入方式，省得用户去翻文档。 */
function ReadyPanel({
  data,
  navigate,
}: {
  data: Data;
  navigate: (route: Route, params?: Record<string, string>) => void;
}) {
  const firstGroup = data.groups[0];
  const sample = data.models.find((model) => model.listed && model.group_id === firstGroup?.id);
  const origin = window.location.origin;
  const keyPlaceholder = "<YOUR_GROUP_KEY>";
  const modelName = sample?.name ?? "你的下游模型名";
  const anthropicCmd = [
    "# Claude Code / Anthropic SDK",
    `export ANTHROPIC_BASE_URL=${origin}`,
    `export ANTHROPIC_AUTH_TOKEN=${keyPlaceholder}`,
  ].join("\n");
  const openaiCmd = [
    "# OpenAI 客户端",
    `curl ${origin}/v1/chat/completions \\`,
    `  -H "Authorization: Bearer ${keyPlaceholder}" \\`,
    `  -d '{"model":"${modelName}","messages":[]}'`,
  ].join("\n");

  return (
    <section className="section">
      <header className="section-head">
        <h2 className="section-title">接入方式</h2>
        <span className="section-desc">下游只需要分组 Key 与下游模型名</span>
      </header>
      <div className="section-body">
        <div className="callout callout-info">
          <span>
            分组 Key 同时接受 <code>Authorization: Bearer</code> 与{" "}
            <code>x-api-key</code>。使用 <code>x-api-key</code> 时，
            <code>/v1/models</code> 返回 Anthropic 形状。
          </span>
        </div>

        <div className="callout callout-warn">
          <IconAlert size={15} />
          <span style={{ flex: 1 }}>
            完整分组 Key 只在创建或重置时显示一次，之后无法找回。如果还没有保存，
            请到「分组」页重置一把新 Key。
          </span>
          <Button size="sm" variant="secondary" onClick={() => navigate("groups")}>
            去分组页
          </Button>
        </div>

        <div className="code-block">
          <div className="code-block-head">
            <span>Claude Code / Anthropic SDK</span>
            <CopyButton value={anthropicCmd} label="复制命令" />
          </div>
          <pre>{anthropicCmd}</pre>
        </div>

        <div className="code-block">
          <div className="code-block-head">
            <span>OpenAI 客户端</span>
            <CopyButton value={openaiCmd} label="复制命令" />
          </div>
          <pre>{openaiCmd}</pre>
        </div>

        {firstGroup && (
          <p className="field-hint" style={{ margin: 0 }}>
            当前示例使用第一个分组「{firstGroup.name}」（Key 前缀{" "}
            <span className="mono">{firstGroup.key_prefix}…</span>）。
          </p>
        )}

        {data.overview.dropped_request_records > 0 && (
          <div className="callout callout-warn">
            <IconAlert size={15} />
            <span>
              有 {data.overview.dropped_request_records} 条请求元数据因写入队列积压被丢弃。
              这不影响推理调用本身——热路径不会等待落盘。
            </span>
          </div>
        )}
      </div>
    </section>
  );
}

function Stat({
  icon,
  label,
  value,
  hint,
  onClick,
  tone,
  live,
}: {
  icon: React.ReactNode;
  label: string;
  value: React.ReactNode;
  hint?: string;
  /** 传入后整张卡片可点击，用于下钻到对应页面。 */
  onClick?: () => void;
  tone?: "success" | "warn" | "danger";
  live?: boolean;
}) {
  const className = [
    "stat",
    onClick ? "is-clickable" : "",
    tone ? `stat-${tone}` : "",
    live ? "is-live" : "",
  ]
    .filter(Boolean)
    .join(" ");
  const content = (
    <>
      <div className="stat-label">
        <span className="stat-icon" aria-hidden="true">
          {icon}
        </span>
        <span>{label}</span>
        {live && <span className="live-dot" aria-hidden="true" />}
        {onClick && (
          <span className="stat-arrow" aria-hidden="true">
            <IconArrowRight size={12} />
          </span>
        )}
      </div>
      <div className="stat-value tabular">{value}</div>
      {hint && <div className="stat-hint" title={hint}>{hint}</div>}
    </>
  );
  if (onClick) {
    return (
      <button type="button" className={className} onClick={onClick}>
        {content}
      </button>
    );
  }
  return <div className={className}>{content}</div>;
}

export const OverviewIcon = IconServer;

function formatMetricNumber(value: number | null | undefined): string {
  return value === null || value === undefined || !Number.isFinite(value)
    ? "—"
    : value.toLocaleString();
}

function formatMetricDuration(value: number | null | undefined): string {
  return value === null || value === undefined || !Number.isFinite(value)
    ? "—"
    : formatDuration(Math.round(value));
}

function formatSuccessRate(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  return `${(value * 100).toFixed(1)}%`;
}

function formatWindow(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || !Number.isFinite(seconds)) {
    return "当前";
  }
  if (seconds % 3_600 === 0) return `${seconds / 3_600} 小时`;
  return `${seconds.toLocaleString()} 秒`;
}
