import { api, ApiError, knownConfigVersion } from "./api.js";

function check(value: boolean, message: string): void {
  if (!value) throw new Error(message);
}

function response(version: number, body = "{}", status = 200): Response {
  return new Response(body, { status, headers: { "x-akhub-config-version": String(version) } });
}

let reply: (value: Response) => void = () => {};
globalThis.fetch = async () => response(10);
await api.overview();
globalThis.fetch = () => new Promise<Response>((resolve) => { reply = resolve; });
const oldRead = api.overview();
globalThis.fetch = async () => response(11);
await api.updateGroup("test", { name: "new" });
reply(response(10));
await oldRead;
check(knownConfigVersion() === 11, "旧读取响应不能覆盖成功保存的新版本");

// 服务重启后版本从 1 开始，不能简单使用 Math.max 永远保留旧版本。
globalThis.fetch = async () => response(1);
await api.overview();
check(knownConfigVersion() === 1, "重启后的新读取必须能接受重置的版本");

globalThis.fetch = async () => response(2, "<html>proxy error</html>");
let invalid: unknown;
try { await api.overview(); } catch (error) { invalid = error; }
check(invalid instanceof ApiError, "无效 JSON 不能作为成功的 null 交给页面");

check(knownConfigVersion() === 1, "无效响应不能确认新版本");
globalThis.fetch = async () => response(2);
await api.overview();
globalThis.fetch = async () => response(42);
await api.updateStatus();
await api.requests();
check(knownConfigVersion() === 2, "后台查询不能替旧表单确认其他会话的修改");
const sentVersions: string[] = [];
globalThis.fetch = async (_url, init) => {
  sentVersions.push(new Headers(init?.headers).get("x-akhub-config-version") ?? "");
  return response(2 + sentVersions.length);
};
await Promise.all([api.updateGroup("test", { name: "a" }), api.updateGroup("test", { name: "b" })]);
check(sentVersions.join(",") === "2,3", "并发保存必须串行携带上次成功响应的版本");

// 写操作一律携带乐观锁版本号，包括不改配置的那些（测试连接）。服务端把比较
// 放在配置写事务内部（见 write_config），所以带对了版本号也不会被并发的配置
// 写入判成 409——旧的"不带头部等于跳过检查"这个旁路已经删掉了。
globalThis.fetch = async (_url, init) => {
  const sent = new Headers(init?.headers).get("x-akhub-config-version");
  check(sent === "4", "测试连接也要携带乐观锁版本号，实际带了 " + sent);
  return response(4, JSON.stringify({ ok: true, message: "通了", keys: [] }));
};
await api.testAccount("acc", "glm-4.6");

globalThis.fetch = async () => response(99, JSON.stringify({ error: "保存失败" }), 500);
try { await api.updateGroup("test", { name: "failed" }); } catch { /* 失败不能污染版本。 */ }
check(knownConfigVersion() === 4, "失败响应不能推进配置版本");
globalThis.fetch = async () => new Response(null, { status: 204 });
await api.deleteGroup("test");

let deleteUrl = "";
globalThis.fetch = async (url, init) => {
  deleteUrl = String(url);
  check(init?.method === "DELETE", "deleteAccount 必须走 DELETE");
  return response(5, JSON.stringify({ deleted_ids: ["acc1", "acc2"], deleted_peers: [] }));
};
const deleted = await api.deleteAccount("acc1", {
  delete_same_name: true,
  expected_name: "shared",
  expected_group_id: "g1",
  expected_peer_ids: ["acc2"],
});
check(
  deleteUrl.includes("/accounts/acc1?") &&
    deleteUrl.includes("delete_same_name=true") &&
    deleteUrl.includes("expected_peer_ids=acc2"),
  "勾选同名联动删除时必须携带查询参数：" + deleteUrl,
);
check(Boolean(deleted && deleted.deleted_ids.length === 2), "同名联动删除必须解析返回的 deleted_ids");

let batchBody = "";
globalThis.fetch = async (url, init) => {
  check(String(url).endsWith("/accounts/batch") && init?.method === "POST", "batchAccounts 路径错误");
  batchBody = String(init?.body ?? "");
  return response(6, JSON.stringify({ action: "disable", affected_ids: ["a1", "a2"], notice: "已停用 2 个账号" }));
};
const batchRes = await api.batchAccounts({ ids: ["a1", "a2"], action: "disable" });
check(batchRes.affected_ids.length === 2 && batchBody.includes("\"disable\""), "batchAccounts 请求或响应异常");

let mediaPatchBody = "";
globalThis.fetch = async (url, init) => {
  check(String(url).endsWith("/accounts/acc-media") && init?.method === "PATCH", "updateAccount media_capabilities 路径错误");
  mediaPatchBody = String(init?.body ?? "");
  return response(7, JSON.stringify({ id: "acc-media" }));
};
await api.updateAccount("acc-media", { media_capabilities: ["gemini_veo", "minimax_video"] });
check(
  mediaPatchBody.includes("\"gemini_veo\"") && mediaPatchBody.includes("\"minimax_video\""),
  "updateAccount 必须序列化 media_capabilities 数组：" + mediaPatchBody,
);
await api.updateAccount("acc-media", { media_capabilities: null });
check(
  mediaPatchBody.includes("\"media_capabilities\":null"),
  "updateAccount 清空 media_capabilities 时必须显式发送 null：" + mediaPatchBody,
);

let modelApplyBody = "";
globalThis.fetch = async (url, init) => {
  check(String(url).endsWith("/accounts/acc-media/models/apply") && init?.method === "POST", "applyAccountModels 路径错误");
  modelApplyBody = String(init?.body ?? "");
  return response(8, "[]");
};
await api.applyAccountModels("acc-media", [
  { upstream_model: "veo-3", media_capabilities: ["gemini_veo"] },
  { upstream_model: "legacy-img", media_capabilities: null },
]);
check(
  modelApplyBody.includes("\"gemini_veo\"") && modelApplyBody.includes("\"media_capabilities\":null"),
  "applyAccountModels 必须保留数组和显式 null：" + modelApplyBody,
);

globalThis.fetch = async () => { throw new TypeError("network"); };
let network: unknown;
try { await api.overview(); } catch (error) { network = error; }
check(network instanceof ApiError && network.status === 0, "网络异常必须转为可读错误");
console.log("通过：响应乱序、重启、无效数据、串行写入、失败版本保护、204、同名删除、批量操作、网络异常、写操作一律带乐观锁");
