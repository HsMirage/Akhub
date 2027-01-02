import { Suspense, lazy, useCallback, useEffect, useRef, useState } from "react";
import { api } from "./lib/api";
import { useData, useNow, useRoute, useTheme } from "./lib/store";
import { ROUTES, ROUTE_META, type Route } from "./routes";
import { Button, Modal, Skeleton, ToastProvider, useDismissable, useToast } from "./components/ui";
import {
  IconBarChart,
  IconBook,
  IconGauge,
  IconKey,
  IconLayers,
  IconList,
  IconLogout,
  IconMenu,
  IconMoon,
  IconRefresh,
  IconRoute,
  IconSearch,
  IconServer,
  IconSettings,
  IconShield,
  IconSun,
} from "./components/Icons";
import type { Overview as OverviewData, UpdateStatus } from "./lib/types";
import { accountNeedsAttention, formatUpdatedAgo } from "./lib/format";
import { Gate } from "./pages/Gate";
import { Overview } from "./pages/Overview";

// 除首屏 Overview / Gate 外，其余页面与重型弹层按需代码分割，
// 并在侧边栏悬停/聚焦时预加载，兼顾首屏下载体积与切页零卡顿。
const PAGE_LOADERS: Partial<Record<Route, () => Promise<unknown>>> = {
  earnings: () => import("./pages/DailyEarnings"),
  profit: () => import("./pages/ProfitOverview"),
  groups: () => import("./pages/Groups"),
  accounts: () => import("./pages/Accounts"),
  targets: () => import("./pages/Targets"),
  requests: () => import("./pages/Requests"),
  cost: () => import("./pages/Cost"),
  settings: () => import("./pages/SettingsPage"),
};

const DailyEarnings = lazy(() => import("./pages/DailyEarnings"));
const ProfitOverview = lazy(() =>
  import("./pages/ProfitOverview").then((m) => ({ default: m.ProfitOverview })),
);
const Groups = lazy(() => import("./pages/Groups").then((m) => ({ default: m.Groups })));
const Accounts = lazy(() => import("./pages/Accounts").then((m) => ({ default: m.Accounts })));
const Targets = lazy(() => import("./pages/Targets").then((m) => ({ default: m.Targets })));
const Requests = lazy(() => import("./pages/Requests").then((m) => ({ default: m.Requests })));
const Cost = lazy(() => import("./pages/Cost").then((m) => ({ default: m.Cost })));
const SettingsPage = lazy(() =>
  import("./pages/SettingsPage").then((m) => ({ default: m.Settings })),
);
const CommandPalette = lazy(() =>
  import("./components/CommandPalette").then((m) => ({ default: m.CommandPalette })),
);
const GlossaryDialog = lazy(() =>
  import("./components/GlossaryDialog").then((m) => ({ default: m.GlossaryDialog })),
);
const VersionDialog = lazy(() =>
  import("./components/VersionDialog").then((m) => ({ default: m.VersionDialog })),
);

function prefetchRoute(route: Route) {
  const loader = PAGE_LOADERS[route];
  if (loader) void loader();
}

type Session = "checking" | "gate" | "authenticated";

export default function App() {
  return (
    <ToastProvider>
      <Root />
    </ToastProvider>
  );
}

function Root() {
  const [session, setSession] = useState<Session>("checking");
  const [needsSetup, setNeedsSetup] = useState(false);
  const [masterKeyFromEnv, setMasterKeyFromEnv] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [initialOverview, setInitialOverview] = useState<OverviewData | null>(null);
  // 主题必须在这一层生效：登录页也要跟随系统偏好与用户选择，
  // 否则浅色用户每次登录都会先被闪一屏深色。
  const theme = useTheme();

  /** 并行探测初始化状态与会话：省去一次串行 RTT，并把拿到的 overview 直接交给控制台复用。 */
  const probe = useCallback(async () => {
    try {
      const [statusResult, overviewResult] = await Promise.allSettled([
        api.setupStatus(),
        api.overview(),
      ]);
      if (statusResult.status === "rejected") {
        setSession("gate");
        return;
      }
      const status = statusResult.value;
      setNeedsSetup(status.needs_setup);
      setMasterKeyFromEnv(status.master_key_from_env);
      if (status.needs_setup) {
        setSession("gate");
        return;
      }
      if (overviewResult.status === "fulfilled") {
        setInitialOverview(overviewResult.value);
        setSession("authenticated");
      } else {
        setSession("gate");
      }
    } catch {
      // 无论是会话过期还是服务暂时不可用，都退回登录页由用户重试。
      setSession("gate");
    }
  }, []);

  useEffect(() => {
    void probe();
  }, [probe]);

  const signedOut = useCallback((reason?: string) => {
    setInitialOverview(null);
    setNotice(reason ?? null);
    setSession("gate");
  }, []);

  if (session === "checking") {
    return (
      <div className="gate">
        <div className="gate-card gate-loading">
          <div className="brand-mark brand-mark-lg">A</div>
          <div className="stack" style={{ alignItems: "center", gap: 8 }}>
            <h1 style={{ fontSize: 16 }}>正在连接…</h1>
            <span className="spinner" aria-hidden="true" />
          </div>
        </div>
      </div>
    );
  }

  if (session === "gate") {
    return (
      <Gate
        needsSetup={needsSetup}
        masterKeyFromEnv={masterKeyFromEnv}
        notice={notice}
      />
    );
  }

  return (
    <Console
      theme={theme}
      initialOverview={initialOverview}
      onSignedOut={signedOut}
    />
  );
}

/** 独立计时器组件：每 30 秒只重渲染这一小块文本，不再拖累整棵控制台页面树。 */
function FreshnessBadge({
  lastUpdated,
  autoRefreshSecs,
}: {
  lastUpdated: number | null;
  autoRefreshSecs: number;
}) {
  const now = useNow(30_000);
  return (
    <span className="freshness tabular hide-md" title="最近更新时间">
      {autoRefreshSecs > 0 && <span className="live-dot" aria-hidden="true" />}
      {formatUpdatedAgo(lastUpdated, now)}
    </span>
  );
}

const NAV_GROUPS: {
  label: string;
  items: { route: Route; icon: React.ReactNode }[];
}[] = [
  {
    label: "监控",
    items: [
      { route: "overview", icon: <IconGauge /> },
      { route: "profit", icon: <IconShield /> },
      { route: "earnings", icon: <IconBarChart /> },
      { route: "targets", icon: <IconRoute /> },
      { route: "requests", icon: <IconList /> },
      { route: "cost", icon: <IconLayers /> },
    ],
  },
  {
    label: "配置",
    items: [
      { route: "groups", icon: <IconKey /> },
      { route: "accounts", icon: <IconServer /> },
      { route: "settings", icon: <IconSettings /> },
    ],
  },
];

function Console({
  theme,
  initialOverview,
  onSignedOut,
}: {
  theme: ReturnType<typeof useTheme>;
  initialOverview: OverviewData | null;
  onSignedOut: (reason?: string) => void;
}) {
  const toast = useToast();
  const { theme: mode, toggle } = theme;
  const [route, navigate, params] = useRoute(ROUTES, "overview");
  // useData 的 refresh 依赖这个回调；必须是稳定引用，否则每次渲染都会触发
  // "拉数据 → setState → 重新渲染 → 新的回调 → 再拉数据"的无限循环。
  const handleUnauthorized = useCallback(
    () => onSignedOut("登录已过期，请重新登录。"),
    [onSignedOut],
  );
  const { data, loading, error, truncated, lastUpdated, refresh, patch, refreshSoon } = useData(
    true,
    handleUnauthorized,
    initialOverview,
  );

  const [menuOpen, setMenuOpen] = useState(false);
  const menuRef = useRef<HTMLElement>(null);
  useDismissable(menuOpen, () => setMenuOpen(false), menuRef);

  // 宽屏恢复常驻侧栏，必须同时解除移动菜单的焦点和滚动限制。
  useEffect(() => {
    if (!menuOpen) return;
    const narrow = window.matchMedia("(max-width: 860px)");
    const close = () => setMenuOpen(false);
    if (!narrow.matches) close();
    narrow.addEventListener("change", close);
    return () => narrow.removeEventListener("change", close);
  }, [menuOpen]);

  const [paletteOpen, setPaletteOpen] = useState(false);
  const [glossaryOpen, setGlossaryOpen] = useState(false);
  const [conflictOpen, setConflictOpen] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  /** 统一刷新版本号：顶部手动刷新与自动刷新都会递增它，通知 Requests / Cost 等独立拉取页同步刷新。 */
  const [refreshTick, setRefreshTick] = useState(0);
  /** 自动刷新间隔（秒）；0 表示关闭。 */
  const [autoRefreshSecs, setAutoRefreshSecs] = useState(0);
  /** 版本与更新面板。 */
  const [versionOpen, setVersionOpen] = useState(false);
  /** 版本检查结果：侧边栏拿它决定版本号上要不要亮"有新版本"的小圆点。 */
  const [updateStatus, setUpdateStatus] = useState<UpdateStatus | null>(null);
  const lastUpdatedRef = useRef<number | null>(lastUpdated);
  lastUpdatedRef.current = lastUpdated;

  const meta = ROUTE_META[route];

  // 路由变化时更新浏览器标题并收起移动端菜单。
  useEffect(() => {
    document.title = `${meta.title} · Akhub`;
    setMenuOpen(false);
  }, [meta.title]);

  // 多标签页并发编辑：后端返回 config_conflict 时给出明确的"重新加载"路径。
  useEffect(() => {
    const onConflict = () => {
      setMenuOpen(false);
      setConflictOpen(true);
    };
    window.addEventListener("akhub-config-conflict", onConflict);
    return () => window.removeEventListener("akhub-config-conflict", onConflict);
  }, []);

  // 进入控制台时查一次版本。服务端缓存 30 分钟，开销可以忽略；失败也不打扰
  // 用户：面板里会把失败原因原样写出来。
  useEffect(() => {
    let alive = true;
    api
      .updateStatus()
      .then((status) => {
        if (alive) setUpdateStatus(status);
      })
      .catch(() => {});
    return () => {
      alive = false;
    };
  }, []);

  // 全局搜索快捷键。
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setMenuOpen(false);
        setPaletteOpen((current) => !current);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  // 自动刷新：静默执行；后台标签页自动暂停，回到前台若已过期立刻补刷一次。
  useEffect(() => {
    if (autoRefreshSecs <= 0) return;
    const intervalMs = autoRefreshSecs * 1000;
    const tick = () => {
      // 不在编辑弹窗下方悄悄换掉表单的配置版本。
      if (document.querySelector('[aria-modal="true"]')) return;
      void refresh();
      setRefreshTick((n) => n + 1);
    };
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") {
        tick();
      }
    }, intervalMs);
    const onVisible = () => {
      if (document.visibilityState !== "visible") return;
      const last = lastUpdatedRef.current ?? 0;
      if (Date.now() - last >= intervalMs) {
        tick();
      }
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [autoRefreshSecs, refresh]);

  const doRefresh = useCallback(async () => {
    if (refreshing) return;
    setRefreshing(true);
    setRefreshTick((n) => n + 1);
    const ok = await refresh();
    setRefreshing(false);
    if (ok) toast.success("数据已更新");
    else toast.error("刷新失败，请检查服务状态后重试");
  }, [refresh, refreshing, toast]);

  const signOut = async () => {
    try {
      await api.logout();
    } finally {
      onSignedOut();
    }
  };

  const counts: Partial<Record<Route, number>> = data
    ? {
        groups: data.groups.length,
        accounts: data.accounts.length,
        targets: data.overview.dispatch_targets,
      }
    : {};

  // 实时异常徽标：在侧边栏直接提示冷却/失效/倍率异常的账号与目标数量。
  const issues: Partial<Record<Route, number>> = data
    ? {
        accounts: data.accounts.filter(accountNeedsAttention).length,
        targets: Object.entries(data.overview.target_status).reduce(
          (sum, [status, count]) => ["active", "disabled", "missing_model"].includes(status)
            ? sum : sum + count,
          0,
        ),
      }
    : {};

  return (
    <div className={`shell${menuOpen ? " menu-open" : ""}`}>
      {menuOpen && (
        <div
          className="sidebar-scrim"
          aria-hidden="true"
          onClick={() => setMenuOpen(false)}
        />
      )}
      <aside
        id="navigation"
        ref={menuRef}
        className={`sidebar${menuOpen ? " is-open" : ""}`}
        role={menuOpen ? "dialog" : undefined}
        aria-modal={menuOpen || undefined}
        aria-label="导航"
      >
        <div className="brand">
          <div className="brand-mark">A</div>
          <div>
            <div className="brand-name">Akhub</div>
            <button
              type="button"
              className={`brand-version${updateStatus?.has_update ? " has-update" : ""}`}
              onClick={() => {
                setMenuOpen(false);
                setVersionOpen(true);
              }}
              aria-label="版本与更新"
              title={
                updateStatus?.has_update
                  ? `有新版本 v${updateStatus.latest}`
                  : "版本与更新"
              }
            >
              v{data?.settings.version ?? "…"}
              {updateStatus?.has_update && (
                <span className="brand-version-dot" aria-hidden="true" />
              )}
            </button>
          </div>
          <button
            type="button"
            className="btn btn-ghost btn-icon sidebar-close"
            aria-label="关闭导航"
            onClick={() => setMenuOpen(false)}
          >
            <IconMenu />
          </button>
        </div>

        <nav className="nav" aria-label="主导航">
          {NAV_GROUPS.map((group) => (
            <div key={group.label} className="nav-group">
              <div className="nav-label">{group.label}</div>
              {group.items.map(({ route: item, icon }) => {
                const issueCount = issues[item] ?? 0;
                return (
                  <button
                    key={item}
                    className="nav-item"
                    aria-current={route === item ? "page" : undefined}
                    onMouseEnter={() => prefetchRoute(item)}
                    onFocus={() => prefetchRoute(item)}
                    onClick={() => {
                      setMenuOpen(false);
                      navigate(item);
                    }}
                  >
                    {icon}
                    {ROUTE_META[item].title}
                    {issueCount > 0 ? (
                      <span
                        className="nav-count nav-count-warn"
                        title={`${issueCount} 项异常或冷却中`}
                      >
                        {issueCount}
                      </span>
                    ) : (
                      counts[item] !== undefined && (
                        <span className="nav-count">{counts[item]}</span>
                      )
                    )}
                  </button>
                );
              })}
            </div>
          ))}
        </nav>

        <div className="sidebar-footer">
          <a
            className="repo-link"
            href="https://mirageai.vip/"
            target="_blank"
            rel="noreferrer"
          >
            <span className="repo-link-mark repo-link-mark-accent" aria-hidden="true">
              ✦
            </span>
            幻境MirageAI
          </a>
          <a
            className="repo-link"
            href="https://github.com/HsMirage/Akhub"
            target="_blank"
            rel="noreferrer"
          >
            <span className="repo-link-mark" aria-hidden="true">↗</span>
            GitHub 仓库
          </a>
          <button className="nav-item" onClick={() => {
            setMenuOpen(false);
            setGlossaryOpen(true);
          }}>
            <IconBook />
            术语表
          </button>
          <button className="nav-item" onClick={toggle}>
            {mode === "dark" ? <IconSun /> : <IconMoon />}
            {mode === "dark" ? "浅色主题" : "深色主题"}
          </button>
          <button className="nav-item" onClick={() => void signOut()}>
            <IconLogout />
            退出登录
          </button>
        </div>
      </aside>

      <main className="main">
        <header className="topbar">
          <button
            type="button"
            className="hamburger mobile-only"
            aria-label="打开导航"
            aria-controls="navigation"
            aria-expanded={menuOpen}
            onClick={(event) => {
              event.currentTarget.focus({ preventScroll: true });
              setMenuOpen(true);
            }}
          >
            <IconMenu />
          </button>
          <div className="topbar-heading">
            <h1 className="topbar-title">{meta.title}</h1>
          </div>
          <div className="topbar-actions">
            <FreshnessBadge
              lastUpdated={lastUpdated}
              autoRefreshSecs={autoRefreshSecs}
            />
            <Button
              size="sm"
              variant="secondary"
              className="search-trigger"
              icon={<IconSearch size={13} />}
              onClick={() => setPaletteOpen(true)}
              title="搜索与跳转（Ctrl / ⌘ + K）"
              aria-label="搜索与跳转"
            >
              <span className="hide-sm">搜索</span>
              <kbd className="kbd hide-sm">⌘K</kbd>
            </Button>
            <label className="topbar-refresh-select" title="自动刷新间隔">
              <select
                className="select select-sm"
                value={autoRefreshSecs}
                aria-label="自动刷新间隔"
                onChange={(event) => setAutoRefreshSecs(Number(event.target.value))}
              >
                <option value={0}>不自动刷新</option>
                <option value={30}>每 30 秒</option>
                <option value={60}>每 1 分钟</option>
                <option value={300}>每 5 分钟</option>
              </select>
            </label>
            <Button
              size="sm"
              variant="secondary"
              icon={
                refreshing ? (
                  <span className="spinner spinner-sm" aria-hidden="true" />
                ) : (
                  <IconRefresh size={13} />
                )
              }
              onClick={() => void doRefresh()}
              disabled={refreshing}
              title="刷新数据"
              aria-label="刷新数据"
            >
              <span className="hide-sm">{refreshing ? "刷新中…" : "刷新"}</span>
            </Button>
          </div>
        </header>

        <div className="content">
          {/* key=route：切页时换一个挂载点，页面内容才能播一次进场动画，
              而不是静默替换。数据刷新不会改变 key，所以刷新不闪。 */}
          <div className="content-inner" key={route}>
            {loading && !data && <Skeleton rows={4} />}
            {error && (
              <div className="callout callout-warn" role="alert">
                <span style={{ flex: 1 }}>
                  {data ? "刷新失败，当前显示上次数据。" : "加载失败。"}
                  {error}
                </span>
                <Button
                  size="sm"
                  variant="secondary"
                  onClick={() => void doRefresh()}
                  disabled={refreshing}
                >
                  重试
                </Button>
              </div>
            )}
            {truncated.length > 0 && (
              <div className="callout callout-warn">
                <span style={{ flex: 1 }}>
                  部分数据未加载完整：{truncated.join("、")}。
                </span>
                <Button
                  size="sm"
                  variant="secondary"
                  onClick={() => void doRefresh()}
                  disabled={refreshing}
                >
                  重新加载
                </Button>
              </div>
            )}
            {data && (
              <Suspense fallback={<Skeleton rows={4} />}>
                {route === "overview" && (
                  <Overview data={data} navigate={navigate} />
                )}
                {route === "earnings" && (
                  <DailyEarnings refreshTick={refreshTick} />
                )}
                {route === "profit" && (
                  <ProfitOverview
                    data={data}
                    navigate={navigate}
                    patch={patch}
                    refreshSoon={refreshSoon}
                    refreshTick={refreshTick}
                  />
                )}
                {route === "groups" && (
                  <Groups data={data} refresh={refresh} patch={patch} refreshSoon={refreshSoon} />
                )}
                {route === "accounts" && (
                  <Accounts data={data} refresh={refresh} patch={patch} refreshSoon={refreshSoon} />
                )}
                {route === "targets" && (
                  <Targets data={data} navigate={navigate} refreshSoon={refreshSoon} />
                )}
                {route === "requests" && (
                  <Requests
                    data={data}
                    refresh={refresh}
                    refreshTick={refreshTick}
                    initialParams={params}
                  />
                )}
                {route === "cost" && (
                  <Cost data={data} navigate={navigate} refreshTick={refreshTick} />
                )}
                {route === "settings" && (
                  <SettingsPage
                    data={data}
                    patch={patch}
                    refreshSoon={refreshSoon}
                    navigate={navigate}
                    onOpenVersion={() => setVersionOpen(true)}
                  />
                )}
              </Suspense>
            )}
          </div>
        </div>
      </main>

      {data && paletteOpen && (
        <Suspense fallback={null}>
          <CommandPalette
            open={paletteOpen}
            onClose={() => setPaletteOpen(false)}
            data={data}
            navigate={navigate}
          />
        </Suspense>
      )}
      {glossaryOpen && (
        <Suspense fallback={null}>
          <GlossaryDialog open={glossaryOpen} onClose={() => setGlossaryOpen(false)} />
        </Suspense>
      )}
      {versionOpen && (
        <Suspense fallback={null}>
          <VersionDialog
            open={versionOpen}
            onClose={() => setVersionOpen(false)}
            status={updateStatus}
            onStatus={setUpdateStatus}
            onUpdated={() => void refresh()}
          />
        </Suspense>
      )}
      <Modal
        open={conflictOpen}
        title="配置已被修改"
        onClose={() => { if (!refreshing) setConflictOpen(false); }}
        closeOnOverlay={false}
        footer={
          <>
            <Button disabled={refreshing} onClick={() => setConflictOpen(false)}>取消</Button>
            <Button variant="primary" disabled={refreshing} onClick={async () => {
              if (refreshing) return;
              setRefreshing(true);
              try {
                if (await refresh()) setConflictOpen(false);
                else toast.error("未能取回最新配置，请重试。");
              } finally {
                setRefreshing(false);
              }
            }}>{refreshing ? "正在刷新…" : "刷新配置"}</Button>
          </>
        }>
        <p>其他会话更新了配置。本次保存已停止。刷新后会保留输入，请核对后再保存。</p>
      </Modal>
    </div>
  );
}
