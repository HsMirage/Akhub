import { useEffect, useState } from "react";
import { api } from "../lib/api";
import { useNow } from "../lib/store";
import type { Group, McpClient } from "../lib/types";
import { Badge, Button, ConfirmDialog, CopyButton, Drawer, Field, Skeleton, useToast } from "./ui";

const days = [1, 7, 30, 90];
const date = (value: number) => new Date(value * 1000).toLocaleString("zh-CN", { hour12: false });
const example = (origin: string) => [
  "[mcp_servers.akhub]",
  `url = ${JSON.stringify(origin + "/mcp")}`,
  'bearer_token_env_var = "AKHUB_MCP_TOKEN"',
].join("\n");

export function McpClients({ groups }: { groups: Group[] }) {
  const toast = useToast();
  const [entries, setEntries] = useState<McpClient[] | null>(null);
  const [refresh, setRefresh] = useState(0);
  const [clock, setClock] = useState({ now: 0, received: 0, limit: 0 });
  const currentTime = useNow();
  const serverTime = clock.now + Math.max(0, Math.floor((currentTime - clock.received) / 1000));
  const [loadError, setLoadError] = useState("");
  const [open, setOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [name, setName] = useState("");
  const [groupId, setGroupId] = useState("");
  const [maintain, setMaintain] = useState(false);
  const [ack, setAck] = useState(false);
  const [ttl, setTtl] = useState(7);
  const [issued, setIssued] = useState<{ client: McpClient; token: string } | null>(null);
  const [revealed, setRevealed] = useState(false);
  const [target, setTarget] = useState<McpClient | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    api.mcpClients(controller.signal).then((data) => {
      if (controller.signal.aborted) return;
      setEntries(data.clients);
      setClock({ now: data.now, received: Date.now(), limit: data.limit });
      setLoadError("");
    }).catch((err: unknown) => {
      if (!controller.signal.aborted) setLoadError(err instanceof Error ? err.message : "无法读取授权");
    });
    return () => controller.abort();
  }, [refresh]);

  const origin = issued?.client.origin ?? window.location.origin;
  const groupName = (id: string | null) => id ? groups.find((g) => g.id === id)?.name ?? "分组已删除" : "全部分组";
  const active = entries?.filter((row) => row.expires_at > serverTime).length ?? 0;
  const secure = window.location.protocol === "https:" ||
    ["localhost", "127.0.0.1", "[::1]"].includes(window.location.hostname);
  const close = () => {
    if (busy) return;
    setIssued(null);
    setRevealed(false);
    setName("");
    setGroupId("");
    setTtl(7);
    setMaintain(false);
    setAck(false);
    setOpen(false);
  };

  async function create() {
    if (busy || !name.trim() || (maintain && (!groupId || !ack))) return;
    setBusy(true);
    try {
      const result = await api.createMcpClient({
        name: name.trim(), group_id: groupId || null, access: maintain ? "manage" : "read", days: ttl,
      });
      setIssued(result);
      setRefresh((n) => n + 1);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "创建授权失败");
    } finally {
      setBusy(false);
    }
  }

  async function revoke() {
    if (!target || busy) return;
    setBusy(true);
    try {
      await api.revokeMcpClient(target.id);
      setEntries((rows) => rows?.filter((r) => r.id !== target.id) ?? null);
      setTarget(null);
      setRefresh((n) => n + 1);
      toast.success("已撤销授权，后续请求将被拒绝");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "撤销失败");
    } finally {
      setBusy(false);
    }
  }

  return (
    <>
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">MCP 客户端</h2>
          <span className="section-desc">使用独立令牌连接 AI，默认只读</span>
          <div className="section-actions">
            <Button size="sm" onClick={() => setRefresh((n) => n + 1)}>刷新列表</Button>
            <Button size="sm" variant="primary" disabled={!secure || busy || !entries || active >= clock.limit} onClick={() => setOpen(true)}>新增授权</Button>
          </div>
        </header>
        <div className="stack" style={{ gap: 12 }}>
          {!secure && <div className="callout callout-warn">请通过 HTTPS 或本机回环地址打开后台后创建授权。</div>}
          {loadError && <div role="alert" className="callout callout-danger">{loadError}</div>}
          {entries && active >= clock.limit && (
            <div className="callout callout-warn">有效授权已达上限，请先撤销不再使用的授权。</div>
          )}
          {!entries && !loadError && <Skeleton rows={2} />}
          {entries && entries.length === 0 && (
            <div className="table-empty">尚未授权客户端。可为每个 AI 单独签发令牌，并随时撤销。</div>
          )}
          {entries && entries.length > 0 && (
            <ul className="mcp-clients">
              {entries.map((row) => (
                <li key={row.id}>
                  <div>
                    <div className="row">
                      <strong>{row.name}</strong>
                      <Badge tone={row.access === "manage" ? "warn" : "neutral"}>{row.access === "manage" ? "分组维护" : "只读"}</Badge>
                      {row.expires_at <= serverTime && <Badge tone="danger">已过期</Badge>}
                    </div>
                    <div>{groupName(row.group_id)} · 到期 {date(row.expires_at)}</div>
                    <span className="mono text-faint">{row.id}</span>
                  </div>
                  <div className="row">
                    <CopyButton label="复制地址" value={row.origin + "/mcp"} />
                    <Button size="sm" variant="ghost" disabled={busy} onClick={() => setTarget(row)}>撤销</Button>
                  </div>
                </li>
              ))}
            </ul>
          )}
          {entries && <p className="settings-note">有效授权 {active} / {clock.limit}。修改管理员密码或恢复配置会撤销全部授权。令牌只在签发时展示。</p>}
        </div>
      </section>
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">连接方式</h2>
          <span className="section-desc">Streamable HTTP · Bearer 令牌</span>
        </header>
        <div className="stack" style={{ gap: 12 }}>
          <div className="row mcp-endpoint"><code>{origin}/mcp</code><CopyButton value={origin + "/mcp"} label="复制地址" /></div>
          <p>在客户端的安全凭据栏填写令牌。首次连接后调用 <code>akhub_status</code>，核对版本、分组范围与有效期。</p>
          <details>
            <summary>Codex 配置示例</summary>
            <pre className="mcp-example">{example(origin)}</pre>
            <div className="row"><CopyButton value={example(origin)} label="复制配置" /><span className="settings-note">把令牌保存到客户端的 AKHUB_MCP_TOKEN 环境变量，不要粘贴到聊天中。</span></div>
          </details>
          <p className="settings-note">只读工具可查看分组、账号、模型、线路评分、请求摘要和成本。分组维护另允许刷新倍率和修改预设。不会提供密钥、请求正文或通用管理命令。</p>
        </div>
      </section>

      <Drawer open={open} onClose={close} closeOnOverlay={false} dirty={issued !== null}
        title={issued ? "保存 MCP 令牌" : "新增 MCP 授权"}
        description={issued ? "关闭后无法再次查看。" : "每个客户端使用一份独立授权。"}
        footer={issued ? <Button variant="primary" onClick={close}>我已保存</Button> : (
          <>
            <Button disabled={busy} onClick={close}>取消</Button>
            <Button variant="primary" disabled={busy || !name.trim() || (maintain && (!groupId || !ack))} onClick={() => void create()}>
              {busy ? "创建中…" : "创建令牌"}
            </Button>
          </>
        )}>
        {issued ? (
          <div className="stack" style={{ gap: 16 }}>
            <div className="callout callout-warn">令牌属于 {issued.client.name}，可访问{groupName(issued.client.group_id)}，到期时间为 {date(issued.client.expires_at)}。</div>
            <Field label="MCP 地址">{(id) => <input id={id} className="input mono" readOnly value={origin + "/mcp"} />}</Field>
            <CopyButton label="复制地址" value={origin + "/mcp"} />
            <Field label="MCP 令牌">{(id) => <input id={id} className="input mono" type={revealed ? "text" : "password"} autoComplete="off" readOnly value={issued.token} />}</Field>
            <div className="row">
              <CopyButton label="复制令牌" value={issued.token} />
              <Button size="sm" variant="ghost" onClick={() => setRevealed(!revealed)}>{revealed ? "隐藏" : "显示"}</Button>
            </div>
            <CopyButton label="复制 Codex 配置（不含令牌）" value={example(origin)} />
          </div>
        ) : (
          <div className="form-grid">
            <Field label="客户端名称">{(id) => <input id={id} className="input" value={name} placeholder="值班助手" maxLength={48} autoComplete="off" onChange={(e) => setName(e.target.value)} />}</Field>
            <Field label="分组范围">{(id) => (
              <select id={id} className="select" value={groupId} onChange={(e) => {
                setGroupId(e.target.value); setAck(false); setMaintain(false);
              }}>
                <option value="">全部分组（只读）</option>
                {groups.map((g) => <option key={g.id} value={g.id}>{g.name}</option>)}
              </select>
            )}</Field>
            <Field label="权限" hint="选择单个分组后才能授予维护权限。">{(id) => (
              <select id={id} className="select" value={maintain ? "manage" : "read"} onChange={(e) => { setMaintain(e.target.value === "manage"); setAck(false); }}>
                <option value="read">只读</option>
                <option value="manage" disabled={!groupId}>分组维护</option>
              </select>
            )}</Field>
            <Field label="有效期">{(id) => (
              <select id={id} className="select" value={ttl} onChange={(e) => setTtl(Number(e.target.value))}>
                {days.map((d) => <option key={d} value={d}>{d} 天</option>)}
              </select>
            )}</Field>
            {maintain && <label className="callout callout-warn">
              <input type="checkbox" checked={ack} onChange={(e) => setAck(e.target.checked)} />
              我允许此客户端刷新「{groupName(groupId)}」的倍率并修改调度预设，可能影响流量和成本。
            </label>}
          </div>
        )}
      </Drawer>
      <ConfirmDialog open={target !== null} title="撤销 MCP 授权" danger confirmLabel="确认撤销"
        message={`「${target?.name ?? ""}」将不能再使用此令牌，其他客户端不受影响。`}
        onConfirm={() => void revoke()} onClose={() => { if (!busy) setTarget(null); }} />
    </>
  );
}
