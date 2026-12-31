import { Fragment, useEffect, useMemo, useRef, useState } from "react";
import {
  IconBarChart, IconChevronDown, IconChevronRight, IconRefresh, IconSearch,
} from "../components/Icons";
import { Button, EmptyState, InfoTip, Segmented, Skeleton } from "../components/ui";
import { api } from "../lib/api";
import {
  beijingDay, groupLines, modelLines, NANOS, shiftDay, totals,
  type EarningsGroup, type EarningsLine,
} from "../lib/earnings";
import { useNow } from "../lib/store";
import type { DailyReport, ModelSales } from "../lib/types";
import "../styles/earnings.css";

const dollars = new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", maximumFractionDigits: 2,
});
const count = new Intl.NumberFormat("zh-CN");
const clock = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai", hour: "2-digit", minute: "2-digit", second: "2-digit",
});

function money(nanos: number | null) {
  if (nanos === null) return "—";
  const n = nanos / NANOS;
  // 小额模型也要看得出盈亏方向，不能一律显示成 $0.00。
  if (n === 0 || Math.abs(n) >= 1) return dollars.format(n);
  const precision = Math.min(9, Math.max(2, 2 - Math.floor(Math.log10(Math.abs(n)))));
  return (n < 0 ? "-$" : "$") + Math.abs(n).toFixed(precision).replace(/(\.\d\d\d*?)0+$/, "$1");
}

function percent(margin: number | null) {
  return margin === null ? "—" : (margin * 100).toFixed(1) + "%";
}

function tone(value: number | null) {
  return !value ? "" : value < 0 ? "is-loss" : "is-gain";
}

function Summary({ groups, hasSales }: { groups: EarningsGroup[]; hasSales: boolean }) {
  const t = totals(groups, hasSales);
  const partial = t.matched < groups.length;
  return (
    <section className="earn-summary" aria-label="当日合计">
      <div>
        <span>销售额</span>
        <strong>{money(t.revenue)}</strong>
        <small>{hasSales ? `Sub2API 实扣 · ${count.format(t.orders)} 笔` : "未取得销售数据"}</small>
      </div>
      <div>
        <span>{partial ? "已知上游成本" : "上游成本"}</span>
        <strong>{money(t.cost)}</strong>
        <small>{t.requests ? `已计价 ${count.format(t.priced)} / ${count.format(t.requests)} 笔` : "无上游记录"}</small>
      </div>
      <div>
        <span>{partial ? "可核算毛利" : "预估毛利"}</span>
        <strong className={tone(t.profit)}>{money(t.profit)}</strong>
        <small>{partial ? `计入 ${t.matched} / ${groups.length} 个分组` : "销售额减去上游成本"}</small>
      </div>
      <div>
        <span>毛利率</span>
        <strong className={tone(t.profit)}>{percent(t.margin)}</strong>
        <small>{partial ? "仅统计可核算分组" : "毛利占销售额的比例"}</small>
      </div>
    </section>
  );
}

function Amounts({ row }: { row: EarningsLine }) {
  return (
    <>
      <td className="earn-count">
        <span>{row.revenue !== null ? count.format(row.orders) : "—"}</span>
        <span className="earn-slash"> / </span>
        {row.requests ? count.format(row.requests) : "—"}
      </td>
      <td data-label="销售额">{money(row.revenue)}</td>
      <td data-label="上游成本">
        {row.priced > 0 && row.priced < row.requests && <span className="earn-partial">已知 </span>}
        {money(row.cost)}
      </td>
      <td data-label="毛利" className={`earn-profit ${tone(row.profit)}`}>{money(row.profit)}</td>
      <td className={`earn-rate ${tone(row.profit)}`}>
        {row.margin !== null && (
          <span className="earn-scale" aria-hidden="true">
            <i style={{ width: Math.min(1, Math.abs(row.margin)) * 50 + "%" }} />
          </span>
        )}
        {percent(row.margin)}
      </td>
    </>
  );
}

function Note({ row }: { row: EarningsLine }) {
  if (row.issue) return <span className="earn-note">{row.issue}</span>;
  if (row.reference) return <span className="earn-note is-reference">参考成本</span>;
  return null;
}

function ModelRows({ date, group }: { date: string; group: EarningsGroup }) {
  const id = group.id;
  const [sales, setSales] = useState<ModelSales[] | null>(null);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    if (!id || id <= 0) return;
    const controller = new AbortController();
    const { signal } = controller;
    setError("");
    void api.modelSales(date, id, signal).then((result) => {
      if (!signal.aborted) setSales(result);
    }).catch((cause: unknown) => {
      if (!signal.aborted) setError(cause instanceof Error ? cause.message : "模型销售额读取失败");
    });
    return () => controller.abort();
  }, [date, id, retry]);

  if (id && id > 0 && !sales && !error) {
    return <tr className="earn-detail"><td colSpan={6} role="status">正在读取模型销售额…</td></tr>;
  }
  const rows = modelLines(group, sales ?? []);
  const changed = sales && (rows.reduce((sum, row) => sum + row.orders, 0) !== group.orders ||
    Math.abs(rows.reduce((sum, row) => sum + (row.revenue ?? 0), 0) - (group.revenue ?? 0)) > rows.length);
  return (
    <>
      {error && (
        <tr className="earn-detail"><td colSpan={6} role="alert">
          {error} <Button size="sm" onClick={() => setRetry((r) => r + 1)}>重试</Button>
        </td></tr>
      )}
      {changed && (
        <tr className="earn-detail"><td colSpan={6}>模型销售合计与分组数据不同，可能有新结算的请求。请刷新核对。</td></tr>
      )}
      {rows.map((row) => (
        <tr className="earn-model" key={row.name}>
          <td className="earn-name"><span>{row.name || "未记录模型名"}</span><Note row={row} /></td>
          <Amounts row={row} />
        </tr>
      ))}
      {!error && !rows.length && <tr className="earn-detail"><td colSpan={6}>暂无模型明细</td></tr>}
    </>
  );
}

type Filter = "all" | "loss" | "pending";
type Sort = "revenue" | "cost" | "profit" | "margin";
const columns: [Sort, string][] = [
  ["revenue", "销售额"], ["cost", "上游成本"], ["profit", "毛利"], ["margin", "毛利率"],
];

type LoadedReport = DailyReport & { generation: number };

function Ledger({ report }: { report: LoadedReport | null }) {
  const groups = useMemo(() => report ? groupLines(report) : [], [report]);
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState<Filter>("all");
  const [expanded, setExpanded] = useState<string | null>(null);
  const [sort, setSort] = useState<Sort>("revenue");
  const [ascending, setAscending] = useState(false);
  if (!report) return <Skeleton rows={6} />;
  const cutoff = shiftDay(beijingDay(report.generated_at * 1000), -report.retention_days);
  const losses = groups.filter((g) => (g.profit ?? 0) < 0);
  const pending = groups.filter((g) => g.issue);
  const selected = filter === "loss" ? losses : filter === "pending" ? pending : groups;
  const needle = search.trim().toLowerCase();
  const visible = selected.filter((g) => g.name.toLowerCase().includes(needle)).sort((a, b) => {
    const left = a[sort], right = b[sort];
    if (left === null || right === null) return Number(left === null) - Number(right === null);
    return ascending ? left - right : right - left;
  });

  return (
    <>
      {report.sales_error && (
        <div role="alert" className="earn-notice">
          <span>销售额暂不可用。{report.sales_error}</span>
          <a href="#/settings?tab=downstream">前往设置</a>
        </div>
      )}
      {report.directory_unavailable && (
        <div role="alert" className="earn-notice">
          无法核对完整分组名单。请检查 Sub2API 管理员令牌的分组读取权限。未绑定 ID 的成本单独显示，暂不计算毛利。
        </div>
      )}
      {report.retention_days === 0 && (
        <div className="earn-notice">请求记录保留天数为 0，新增请求不保存上游成本。</div>
      )}
      {report.retention_days > 0 && report.date <= cutoff && (
        <div className="earn-notice">上游请求仅保留 {report.retention_days} 天，这一天的成本记录可能已被清理。</div>
      )}
      {groups.length > 0 && <Summary groups={groups} hasSales={!report.sales_error} />}
      {groups.length === 0 ? (
        <EmptyState icon={<IconBarChart size={24} />} title={report.sales_error ? "暂无可显示的收支" : "这一天暂无收支记录"}
          description="可以切换日期查看其他天的明细。" />
      ) : (
        <section className="section earn-ledger" aria-label="分组和模型明细">
          <header className="earn-tools">
            <Segmented<Filter> label="筛选分组" value={filter} onChange={setFilter} options={[
              { value: "all", label: `全部 ${groups.length}` },
              { value: "loss", label: `亏损 ${losses.length}` },
              { value: "pending", label: `待核对 ${pending.length}` },
            ]} />
            <label className="input-with-icon">
              <IconSearch size={14} />
              <input className="input input-sm" type="search" value={search} aria-label="搜索分组"
                placeholder="搜索分组" onChange={(e) => setSearch(e.target.value)} />
            </label>
          </header>
          {pending.length > 0 && (
            <p className="earn-caveat">
              {pending.length} 个分组待核对，保留已知金额，不计入毛利和毛利率。
            </p>
          )}
          <table className="earn-table" aria-label="每日分组收支">
            <thead>
              <tr>
                <th scope="col">分组 / 模型</th>
                <th scope="col">销售 / 上游笔数</th>
                {columns.map(([key, title]) => (
                  <th key={key} scope="col" aria-sort={sort !== key ? "none" : ascending ? "ascending" : "descending"}>
                    <button onClick={() => { setAscending(sort === key && !ascending); setSort(key); }}>
                      {title}<span aria-hidden="true">{sort !== key ? "↕" : ascending ? "↑" : "↓"}</span>
                    </button>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {visible.map((group) => {
                const open = expanded === group.key;
                return (
                  <Fragment key={group.key}>
                    <tr className={`earn-group${open ? " is-open" : ""}`}>
                      <td className="earn-name">
                        <button aria-expanded={open} onClick={() => setExpanded(open ? null : group.key)}>
                          {open ? <IconChevronDown size={14} /> : <IconChevronRight size={14} />}
                          <span>{group.name}{group.deleted && "（已删除）"}</span>
                        </button>
                        <Note row={group} />
                      </td>
                      <Amounts row={group} />
                    </tr>
                    {open && <ModelRows date={report.date} group={group} key={report.generation} />}
                  </Fragment>
                );
              })}
            </tbody>
          </table>
          {!visible.length && (
            <div className="earn-no-results">没有符合条件的分组
              <Button variant="ghost" size="sm" onClick={() => { setSearch(""); setFilter("all"); }}>清除筛选</Button>
            </div>
          )}
          <footer className="earn-foot">
            <span>展开分组查看模型。销售按 Sub2API 实扣统计，上游按 Akhub 请求开始时间归日。</span>
            {groups.some((g) => g.reference > 0) && (
              <span>“参考成本”包含无历史报价快照的记录，按原按次价或原倍率与当前上游单价估算。</span>
            )}
          </footer>
        </section>
      )}
    </>
  );
}

export default function DailyEarnings({ refreshTick }: { refreshTick: number }) {
  const today = beijingDay(useNow());
  const yesterday = shiftDay(today, -1);
  const [chosen, setChosen] = useState<string | null>(null);
  const date = chosen ?? today;
  const [report, setReport] = useState<LoadedReport | null>(null);
  const [error, setError] = useState("");
  const [revision, refresh] = useState(0);
  const [pending, setPending] = useState(true);
  const seen = useRef(refreshTick);
  const current = report?.date === date ? report : null;

  useEffect(() => {
    if (seen.current === refreshTick) return;
    seen.current = refreshTick;
    if (!pending) refresh((v) => v + 1);
  }, [refreshTick, pending]);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    setPending(true);
    setError("");
    void api.dailyEarnings(date, signal).then((result) => {
      // 一秒内可刷新多次。只有成功收到的新日报才更新明细版本。
      if (!signal.aborted) setReport((prev) => ({ ...result, generation: (prev?.generation ?? 0) + 1 }));
    }).catch((cause: unknown) => {
      if (!signal.aborted) setError(cause instanceof Error ? cause.message : "读取每日收支失败");
    }).finally(() => {
      if (!signal.aborted) setPending(false);
    });
    return () => controller.abort();
  }, [date, revision]);

  const pick = (day: string) => {
    if (day && day <= today) setChosen(day === today ? null : day);
  };
  return (
    <div className="earn-page">
      <header className="earn-tools">
        <div className="earn-date">
          <Button size="sm" icon={<IconChevronRight className="earn-prev" />} aria-label="前一天"
            onClick={() => pick(shiftDay(date, -1))} />
          <input className="input input-sm" type="date" aria-label="收支日期" value={date}
            max={today} onChange={(e) => pick(e.target.value)} />
          <Button size="sm" icon={<IconChevronRight />} aria-label="后一天" disabled={date >= today}
            onClick={() => pick(shiftDay(date, 1))} />
          <Button size="sm" variant="ghost" aria-pressed={date === yesterday} onClick={() => pick(yesterday)}>昨天</Button>
          <Button size="sm" variant="ghost" aria-pressed={date === today} onClick={() => pick(today)}>今天</Button>
        </div>
        <div className="earn-meta">
          <span>北京时间 · 美元</span>
          <InfoTip label="收支统计口径">
            销售额取 Sub2API 实际扣费，含优惠和倍率。成本按 Akhub 成功调度的用量和上游报价估算，
            不含其他运营费用。仅两边都有记录、笔数一致且成本完整的分组参与毛利计算。
            模型按 Sub2API 发给上游的名称统计。
          </InfoTip>
          {current && <span className="tabular">{clock.format(current.generated_at * 1000)} 更新</span>}
          <Button size="sm" variant="secondary" icon={<IconRefresh size={14} />} aria-label="刷新收支"
            disabled={pending} onClick={() => refresh((v) => v + 1)} />
        </div>
      </header>
      {error && <div className="earn-notice" role="alert">{error}{current && "，当前保留上次查询结果。"}
        <Button size="sm" onClick={() => refresh((v) => v + 1)}>重试</Button>
      </div>}
      {(current || !error) && <Ledger report={current} />}
    </div>
  );
}
