/**
 * 请求趋势图（§6.2）：近 24 小时按小时聚合的请求量。
 *
 * 纯 SVG + ResizeObserver 手写，零图表库依赖：
 * - 真实像素坐标系，圆角、曲线、1px 虚线绝不拉伸变形；
 * - 支持「柱状」与「面积趋势」双视图切换；
 * - Y 轴规整刻度、小时均值参考虚线、X 轴时间刻度一目了然；
 * - 悬停 / 键盘聚焦 / 触屏点按共享毛玻璃浮卡，并自动防左右边界溢出。
 */
import { useEffect, useId, useMemo, useRef, useState } from "react";
import type { TrendPoint } from "../lib/types";
import { IconBarChart, IconLineChart } from "./Icons";
import { Segmented } from "./ui";

type ChartMode = "bar" | "area";

function hourLabel(unixSeconds: number): string {
  const date = new Date(unixSeconds * 1000);
  return `${String(date.getHours()).padStart(2, "0")}:00`;
}

function hourRangeLabel(unixSeconds: number): string {
  return `${hourLabel(unixSeconds)} – ${hourLabel(unixSeconds + 3600)}`;
}

/** 向上取一个读起来舒服的 Y 轴顶值，避免出现 137 / 2 = 68.5 这种毛刺刻度。 */
function niceAxisMax(peak: number): number {
  if (peak <= 4) return Math.max(2, peak);
  const magnitude = 10 ** Math.floor(Math.log10(peak));
  const normalized = peak / magnitude;
  const step =
    normalized <= 1.2 ? 1.2 : normalized <= 1.5 ? 1.5 : normalized <= 2 ? 2 : normalized <= 3 ? 3 : normalized <= 5 ? 5 : normalized <= 8 ? 8 : 10;
  return Math.ceil((step * magnitude) / 2) * 2;
}

function formatAxisTick(value: number): string {
  if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(1).replace(/\.0$/, "")}M`;
  if (value >= 10_000) return `${(value / 1_000).toFixed(0)}k`;
  if (value >= 1_000) return `${(value / 1_000).toFixed(1).replace(/\.0$/, "")}k`;
  return String(value);
}

/**
 * 单调三次 Hermite 曲线（Fritsch–Carlson），保证平滑且永不向下过冲穿过 0 基线。
 */
function buildSmoothPath(coords: { x: number; y: number }[]): string {
  const n = coords.length;
  if (n === 0) return "";
  if (n === 1) return `M ${coords[0]!.x.toFixed(1)} ${coords[0]!.y.toFixed(1)}`;
  if (n === 2) {
    return `M ${coords[0]!.x.toFixed(1)} ${coords[0]!.y.toFixed(1)} L ${coords[1]!.x.toFixed(1)} ${coords[1]!.y.toFixed(1)}`;
  }

  const dx: number[] = [];
  const dy: number[] = [];
  const slopes: number[] = [];
  for (let i = 0; i < n - 1; i++) {
    const dX = coords[i + 1]!.x - coords[i]!.x;
    const dY = coords[i + 1]!.y - coords[i]!.y;
    dx.push(dX);
    dy.push(dY);
    slopes.push(dX === 0 ? 0 : dY / dX);
  }

  const m: number[] = new Array(n).fill(0);
  m[0] = slopes[0]!;
  m[n - 1] = slopes[n - 2]!;
  for (let i = 1; i < n - 1; i++) {
    const s0 = slopes[i - 1]!;
    const s1 = slopes[i]!;
    if (s0 * s1 <= 0) {
      m[i] = 0;
    } else {
      m[i] = (s0 + s1) / 2;
    }
  }

  for (let i = 0; i < n - 1; i++) {
    const s = slopes[i]!;
    if (s === 0) {
      m[i] = 0;
      m[i + 1] = 0;
    } else {
      const a = m[i]! / s;
      const b = m[i + 1]! / s;
      const h = Math.hypot(a, b);
      if (h > 3) {
        const t = 3 / h;
        m[i] = t * a * s;
        m[i + 1] = t * b * s;
      }
    }
  }

  let d = `M ${coords[0]!.x.toFixed(1)} ${coords[0]!.y.toFixed(1)}`;
  for (let i = 0; i < n - 1; i++) {
    const p0 = coords[i]!;
    const p1 = coords[i + 1]!;
    const seg = dx[i]! / 3;
    const cp1x = p0.x + seg;
    const cp1y = p0.y + m[i]! * seg;
    const cp2x = p1.x - seg;
    const cp2y = p1.y - m[i + 1]! * seg;
    d += ` C ${cp1x.toFixed(1)} ${cp1y.toFixed(1)}, ${cp2x.toFixed(1)} ${cp2y.toFixed(1)}, ${p1.x.toFixed(1)} ${p1.y.toFixed(1)}`;
  }
  return d;
}

const MODE_OPTIONS: { value: ChartMode; label: React.ReactNode; title: string }[] = [
  {
    value: "bar",
    label: (
      <span className="trend-mode-opt">
        <IconBarChart size={12} /> 柱状
      </span>
    ),
    title: "按小时堆叠柱状图",
  },
  {
    value: "area",
    label: (
      <span className="trend-mode-opt">
        <IconLineChart size={12} /> 趋势
      </span>
    ),
    title: "平滑流量趋势曲线",
  },
];

export function TrendChart({ points, windowSecs }: { points: TrendPoint[]; windowSecs: number }) {
  const hours = windowSecs / 3600;
  const [active, setActive] = useState<number | null>(null);
  const [mode, setMode] = useState<ChartMode>("bar");
  const containerRef = useRef<HTMLDivElement>(null);
  const [containerWidth, setContainerWidth] = useState(720);
  const uid = useId().replace(/:/g, "");

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const update = () => {
      const w = Math.floor(el.clientWidth);
      if (w > 120) setContainerWidth(w);
    };
    update();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(update);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  const stats = useMemo(() => {
    let peak = 0;
    let peakIndex = -1;
    let totalRequests = 0;
    let totalSuccess = 0;
    let disconnected = 0;
    for (let i = 0; i < points.length; i++) {
      const p = points[i]!;
      totalRequests += p.requests;
      totalSuccess += p.success;
      disconnected += p.disconnected;
      if (p.requests > peak) {
        peak = p.requests;
        peakIndex = i;
      }
    }
    const totalFailure = totalRequests - totalSuccess - disconnected;
    const avg = hours > 0 ? totalRequests / hours : 0;
    const successRate = totalRequests > 0 ? (totalSuccess / totalRequests) * 100 : null;
    return {
      peak,
      peakPoint: peakIndex >= 0 ? points[peakIndex]! : null,
      totalRequests,
      totalSuccess,
      totalFailure,
      disconnected,
      avg,
      successRate,
    };
  }, [points, hours]);

  if (points.length === 0) {
    return <div className="trend-empty text-faint">窗口内没有请求数据</div>;
  }

  if (stats.peak === 0) {
    return (
      <div className="trend-empty text-faint">
        近 {hours} 小时没有请求进来
      </div>
    );
  }

  const axisMax = niceAxisMax(stats.peak);
  const axisMid = Math.round(axisMax / 2);

  // 真实像素布局参数
  const padLeft = 38;
  const padRight = 10;
  const padTop = 12;
  const padBottom = 24;
  const chartHeight = 148;
  const svgWidth = Math.max(260, containerWidth);
  const svgHeight = padTop + chartHeight + padBottom;
  const plotWidth = Math.max(100, svgWidth - padLeft - padRight);
  const slotWidth = plotWidth / points.length;
  const barWidth = Math.max(4, Math.min(24, slotWidth * 0.62));
  const barRadius = Math.min(4, barWidth / 2);

  const yOf = (value: number) =>
    padTop + chartHeight - (Math.max(0, value) / axisMax) * chartHeight;
  const xCenterOf = (index: number) => padLeft + (index + 0.5) * slotWidth;

  const avgY = yOf(stats.avg);
  const showAvgLine = stats.avg > 0 && stats.avg < axisMax * 0.92;

  // X 轴自动稀疏刻度：保证不拥挤重叠
  const tickStep = svgWidth < 440 ? 6 : svgWidth < 680 ? 4 : 3;
  const xTicks: number[] = [];
  for (let i = 0; i < points.length; i += tickStep) {
    xTicks.push(i);
  }
  if (points.length > 1 && xTicks[xTicks.length - 1] !== points.length - 1) {
    const lastTick = xTicks[xTicks.length - 1]!;
    if (points.length - 1 - lastTick >= Math.ceil(tickStep * 0.6)) {
      xTicks.push(points.length - 1);
    }
  }

  const lineCoords = points.map((point, index) => ({
    x: xCenterOf(index),
    y: yOf(point.requests),
  }));
  const linePath = mode === "area" ? buildSmoothPath(lineCoords) : "";
  const areaPath =
    mode === "area" && lineCoords.length > 0
      ? `${linePath} L ${lineCoords[lineCoords.length - 1]!.x.toFixed(1)} ${(padTop + chartHeight).toFixed(1)} L ${lineCoords[0]!.x.toFixed(1)} ${(padTop + chartHeight).toFixed(1)} Z`
      : "";

  const activePoint = active === null ? null : points[active];
  const activeRatio = active === null ? 0.5 : (active + 0.5) / points.length;
  const tooltipAlign =
    activeRatio < 0.18 ? "is-left" : activeRatio > 0.82 ? "is-right" : "is-center";
  const tooltipLeftPx =
    active === null ? 0 : Math.max(padLeft, Math.min(svgWidth - padRight, xCenterOf(active)));

  const gradSuccessId = `trend-grad-ok-${uid}`;
  const gradAreaId = `trend-grad-area-${uid}`;
  const gradFailId = `trend-grad-fail-${uid}`;

  return (
    <div className="trend-wrap">
      <div className="trend-legend">
        <div className="trend-legend-group">
          <span className="trend-legend-item">
            <i className="trend-swatch is-success" aria-hidden="true" />
            成功 <span className="mono trend-legend-num">{stats.totalSuccess.toLocaleString()}</span>
          </span>
          <span className="trend-legend-item">
            <i className="trend-swatch is-failure" aria-hidden="true" />
            失败 <span className="mono trend-legend-num">{stats.totalFailure.toLocaleString()}</span>
          </span>
          <span className="trend-legend-item">
            <i className="trend-swatch is-disconnected" aria-hidden="true" />
            客户端断开 <span className="mono trend-legend-num">{stats.disconnected.toLocaleString()}</span>
          </span>
          {stats.successRate !== null && (
            <span className="trend-pill tabular">
              成功率{" "}
              <b className={stats.successRate < 95 ? "text-warn" : "text-success"}>
                {stats.successRate.toFixed(1)}%
              </b>
            </span>
          )}
          <span className="trend-pill tabular hide-sm">
            峰值 <b>{stats.peak.toLocaleString()}</b>/h
          </span>
        </div>
        <span className="spacer" />
        <Segmented
          size="sm"
          value={mode}
          options={MODE_OPTIONS}
          onChange={setMode}
          label="切换趋势图展示样式"
        />
      </div>

      <div
        className="trend-canvas"
        ref={containerRef}
        onMouseLeave={() => setActive(null)}
      >
        <svg
          className="trend-chart"
          width={svgWidth}
          height={svgHeight}
          viewBox={`0 0 ${svgWidth} ${svgHeight}`}
          role="img"
          aria-label={`近 ${hours} 小时请求趋势，共 ${stats.totalRequests} 次请求、${stats.totalSuccess} 次成功、${stats.totalFailure} 次失败、${stats.disconnected} 次断开，峰值 ${stats.peak} 次/小时`}
        >
          <defs>
            <linearGradient id={gradSuccessId} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--success)" stopOpacity="0.94" />
              <stop offset="100%" stopColor="var(--success)" stopOpacity="0.56" />
            </linearGradient>
            <linearGradient id={gradAreaId} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--accent)" stopOpacity="0.32" />
              <stop offset="85%" stopColor="var(--accent)" stopOpacity="0.04" />
              <stop offset="100%" stopColor="var(--accent)" stopOpacity="0" />
            </linearGradient>
            <linearGradient id={gradFailId} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--danger)" stopOpacity="0.92" />
              <stop offset="100%" stopColor="var(--danger)" stopOpacity="0.6" />
            </linearGradient>
          </defs>

          {/* 水平网格线与 Y 轴刻度 */}
          {[
            { value: axisMax, y: padTop },
            { value: axisMid, y: padTop + chartHeight / 2 },
            { value: 0, y: padTop + chartHeight },
          ].map((tick) => (
            <g key={tick.value}>
              <line
                x1={padLeft}
                x2={svgWidth - padRight}
                y1={tick.y}
                y2={tick.y}
                className={tick.value === 0 ? "trend-axis-base" : "trend-grid-line"}
              />
              <text
                x={padLeft - 8}
                y={tick.y + 3.5}
                textAnchor="end"
                className="trend-axis-text"
              >
                {formatAxisTick(tick.value)}
              </text>
            </g>
          ))}

          {/* 悬停列背景光带 */}
          {active !== null && (
            <rect
              x={padLeft + active * slotWidth}
              y={padTop}
              width={slotWidth}
              height={chartHeight}
              rx={4}
              className="trend-hover-band"
            />
          )}

          {mode === "area" ? (
            <g>
              <path d={areaPath} fill={`url(#${gradAreaId})`} className="trend-area-fill" />
              <path d={linePath} className="trend-area-line" />
              {/* 失败时段在底部叠加柔和红色小柱，避免被总流量曲线掩盖 */}
              {points.map((point, index) => {
                const failures = point.requests - point.success - point.disconnected;
                if (failures <= 0) return null;
                const failH = Math.max(3, (failures / axisMax) * chartHeight);
                const cx = xCenterOf(index);
                const w = Math.max(3, Math.min(8, barWidth * 0.5));
                return (
                  <rect
                    key={`fail-${point.bucket_start}`}
                    x={cx - w / 2}
                    y={padTop + chartHeight - failH}
                    width={w}
                    height={failH}
                    rx={Math.min(2, w / 2)}
                    fill={`url(#${gradFailId})`}
                  />
                );
              })}
              {/* 悬停准星与发光焦点 */}
              {active !== null && lineCoords[active] && (
                <g className="trend-crosshair">
                  <line
                    x1={lineCoords[active]!.x}
                    x2={lineCoords[active]!.x}
                    y1={padTop}
                    y2={padTop + chartHeight}
                    className="trend-crosshair-line"
                  />
                  <circle
                    cx={lineCoords[active]!.x}
                    cy={lineCoords[active]!.y}
                    r={6}
                    className="trend-dot-halo"
                  />
                  <circle
                    cx={lineCoords[active]!.x}
                    cy={lineCoords[active]!.y}
                    r={3.5}
                    className="trend-dot-core"
                  />
                </g>
              )}
            </g>
          ) : (
            <g>
              {points.map((point, index) => {
                const cx = xCenterOf(index);
                const x = cx - barWidth / 2;
                const failures = point.requests - point.success - point.disconnected;
                const totalH =
                  point.requests === 0
                    ? 0
                    : Math.max(3, (point.requests / axisMax) * chartHeight);
                const successH =
                  point.requests === 0 ? 0 : (point.success / point.requests) * totalH;
                const failH = point.requests > 0 ? totalH * failures / point.requests : 0;
                const disconnectedH = point.requests > 0 ? totalH * point.disconnected / point.requests : 0;
                const isFocused = active === index;
                const isDimmed = active !== null && !isFocused;
                const topY = padTop + chartHeight - totalH;

                return (
                  <g
                    key={point.bucket_start}
                    className={`trend-bar-group${isFocused ? " is-active" : ""}${isDimmed ? " is-dimmed" : ""}`}
                  >
                    {point.requests === 0 ? (
                      <rect
                        x={x}
                        y={padTop + chartHeight - 2}
                        width={barWidth}
                        height={2}
                        rx={1}
                        className="trend-bar-empty"
                      />
                    ) : (
                      <>
                        {/* 成功主体 */}
                        {successH > 0 && (
                          <rect
                            x={x}
                            y={padTop + chartHeight - successH}
                            width={barWidth}
                            height={successH}
                            rx={failures + point.disconnected === 0 ? barRadius : 1}
                            fill={`url(#${gradSuccessId})`}
                            className="trend-bar-success"
                          />
                        )}
                        {disconnectedH > 0 && (
                          <rect x={x} y={topY + failH} width={barWidth}
                            height={Math.max(1, disconnectedH)} rx={1} fill="var(--warn)" />
                        )}
                        {/* 失败叠顶，醒目但不刺眼 */}
                        {failH > 0 && (
                          <rect
                            x={x}
                            y={topY}
                            width={barWidth}
                            height={Math.max(2, failH)}
                            rx={barRadius}
                            fill={`url(#${gradFailId})`}
                            className="trend-bar-failure"
                          />
                        )}
                      </>
                    )}
                  </g>
                );
              })}
            </g>
          )}

          {/* 均值虚线与胶囊标签置于数据图层之上，高柱不遮挡文字 */}
          {showAvgLine && (() => {
            const avgText = `均值 ${stats.avg >= 10 ? Math.round(stats.avg) : stats.avg.toFixed(1)}/h`;
            const pillW = avgText.length * 6.4 + 14;
            const pillX = svgWidth - padRight - pillW - 2;
            const pillY = Math.max(padTop + 2, avgY - 19);
            return (
              <g className="trend-avg-group" pointerEvents="none">
                <line
                  x1={padLeft}
                  x2={svgWidth - padRight}
                  y1={avgY}
                  y2={avgY}
                  className="trend-avg-line"
                />
                <rect
                  x={pillX}
                  y={pillY}
                  width={pillW}
                  height={16}
                  rx={8}
                  className="trend-avg-pill"
                />
                <text
                  x={pillX + pillW / 2}
                  y={pillY + 11.5}
                  textAnchor="middle"
                  className="trend-avg-label"
                >
                  {avgText}
                </text>
              </g>
            );
          })()}

          {/* X 轴时间刻度 */}
          {xTicks.map((index) => (
            <text
              key={points[index]!.bucket_start}
              x={xCenterOf(index)}
              y={svgHeight - 6}
              textAnchor="middle"
              className={`trend-axis-text${active === index ? " is-active" : ""}`}
            >
              {hourLabel(points[index]!.bucket_start)}
            </text>
          ))}

          {/* 透明命中区：鼠标悬停、键盘聚焦与触屏点按一致触发 */}
          {points.map((point, index) => {
            const failures = point.requests - point.success - point.disconnected;
            const label = `${hourRangeLabel(point.bucket_start)} · ${point.requests} 次请求 / ${point.success} 成功 / ${failures} 失败 / ${point.disconnected} 断开`;
            return (
              <rect
                key={`hit-${point.bucket_start}`}
                x={padLeft + index * slotWidth}
                y={padTop}
                width={slotWidth}
                height={chartHeight}
                fill="transparent"
                className="trend-hit"
                tabIndex={0}
                role="img"
                aria-label={label}
                onMouseEnter={() => setActive(index)}
                onFocus={() => setActive(index)}
                onBlur={() => setActive((current) => (current === index ? null : current))}
                onClick={() => setActive(index)}
              />
            );
          })}
        </svg>

        {activePoint && (
          <div
            className={`trend-tooltip ${tooltipAlign}`}
            style={{ left: `${tooltipLeftPx}px` }}
            role="status"
          >
            <div className="trend-tooltip-head">
              <span className="trend-tooltip-title mono">
                {hourRangeLabel(activePoint.bucket_start)}
              </span>
              {activePoint.requests > 0 && (
                <span
                  className={`trend-tooltip-rate mono ${
                    activePoint.success / activePoint.requests < 0.95
                      ? "text-warn"
                      : "text-success"
                  }`}
                >
                  {((activePoint.success / activePoint.requests) * 100).toFixed(1)}%
                </span>
              )}
            </div>
            <div className="trend-tooltip-grid">
              <span className="trend-tooltip-row">
                <span className="text-faint">总请求</span>
                <span className="mono">{activePoint.requests.toLocaleString()}</span>
              </span>
              <span className="trend-tooltip-row">
                <span className="trend-legend-item">
                  <i className="trend-swatch is-success" aria-hidden="true" />
                  成功
                </span>
                <span className="mono">{activePoint.success.toLocaleString()}</span>
              </span>
              <span className="trend-tooltip-row">
                <span className="trend-legend-item">
                  <i className="trend-swatch is-failure" aria-hidden="true" />
                  失败
                </span>
                <span className="mono">
                  {(activePoint.requests - activePoint.success - activePoint.disconnected).toLocaleString()}
                </span>
              </span>
              <span className="trend-tooltip-row">
                <span className="trend-legend-item"><i className="trend-swatch is-disconnected" />客户端断开</span>
                <span className="mono">{activePoint.disconnected.toLocaleString()}</span>
              </span>
            </div>
          </div>
        )}
      </div>

      <div className="trend-foot text-faint">
        <span>
          近 {hours} 小时合计 <b className="mono">{stats.totalRequests.toLocaleString()}</b>{" "}
          次请求 · 首尾按实际时段统计
        </span>
        {stats.peakPoint && (
          <span className="mono">
            峰值 {stats.peak.toLocaleString()} 次/小时 @ {hourLabel(stats.peakPoint.bucket_start)}
          </span>
        )}
      </div>
    </div>
  );
}
