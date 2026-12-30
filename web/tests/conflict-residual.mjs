// 残留场景：另一名管理员修改同一个账号时，
// 冲突必须被如实拦下，但用户输入的内容不能丢，且能原地恢复。
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createServer } from "node:http";
import { spawn } from "node:child_process";
import { chromium } from "playwright-core";
import { adminWriter, setupAdmin } from "./setup.mjs";

const directory = await mkdtemp(join(tmpdir(), "akhub-residual-"));
const models = [{ id: "m1" }, { id: "m2" }];
const upstream = createServer((req, res) => {
  res.setHeader("content-type", "application/json");
  res.end(JSON.stringify(req.url === "/v1/models" ? { data: models } : { id: "x", choices: [], usage: {} }));
});
await new Promise((d) => upstream.listen(0, "127.0.0.1", d));
const allocator = createServer();
await new Promise((d) => allocator.listen(0, "127.0.0.1", d));
const port = allocator.address().port;
await new Promise((d) => allocator.close(d));
const base = "http://127.0.0.1:" + port;
const child = spawn(resolve(process.env.AKHUB_BINARY ?? "../target/debug/akhub"), [], {
  env: { ...process.env, AKHUB_DATA_DIR: join(directory, "data"), AKHUB_LISTEN: "127.0.0.1:" + port }, stdio: "ignore" });
let browser;
try {
  for (let i = 0; i < 100; i++) {
    if (child.exitCode !== null) throw new Error("测试服务提前退出");
    if (await fetch(base + "/health/ready").then((r) => r.ok, () => false)) break;
    await new Promise((d) => setTimeout(d, 100));
  }
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH });
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  await page.goto(base + "/admin");
  await setupAdmin(page, directory);
  const post = adminWriter(context, base);
  const g = await post("/groups", { name: "G", multiplier_limit: "2" });
  const a = await post("/accounts", { group_id: g.group.id, name: "A", base_url: "http://127.0.0.1:" + upstream.address().port,
    keys: [{ api_key: "k" }], preferred_protocol: "openai_chat", allow_private_network: true, multiplier_mode: "manual", manual_multiplier: "1" });
  await post("/accounts/" + a.id, { auto_sync: true }, "PATCH");
  await post("/accounts/" + a.id + "/models/sync");   // 收敛
  await page.goto(base + "/admin#/accounts");
  await page.reload();
  await page.locator("tbody tr[data-account-id]").first().waitFor();

  // 用户开始编辑。
  await page.locator("tbody tr[data-account-id]").first().locator("button").filter({ hasText: "编辑" }).first().click();
  const drawer = page.locator(".drawer").first();
  await drawer.waitFor();
  const nameField = drawer.getByLabel("名称", { exact: true });
  await nameField.fill("用户正在输入的名字");

  // 后台同步不推进修订号。真正的冲突由另一位管理员写入同一份设置触发。
  await post("/accounts/" + a.id, {
    name: "另一位管理员的修改", default_priority: 81,
    keys: [{ api_key: "rotated-fixture" }, { api_key: "another-fixture" }],
  }, "PATCH");

  async function save(editor, path) {
    const result = page.waitForResponse((r) =>
      r.request().method() === "PATCH" && r.url().endsWith(path));
    await editor.getByRole("button", { name: "保存", exact: true }).click();
    return result;
  }
  async function resolveConflict(editor, path, draft, serverName) {
    const blocked = await save(editor, path);
    assert.equal(blocked.status(), 409, "必须拦下旧版本表单");
    const dialog = page.getByRole("dialog", { name: "配置已被修改", exact: true });
    await dialog.waitFor();
    const input = editor.getByLabel("名称", { exact: true });
    assert.equal(await input.inputValue(), draft);
    const reread = page.waitForResponse((r) => r.url().endsWith("/admin/api/overview"));
    await dialog.getByRole("button", { name: "刷新配置", exact: true }).click();
    assert((await reread).ok());
    await page.locator("tbody tr").filter({hasText: serverName}).first().waitFor();
    await dialog.waitFor({state:"hidden"});
    assert.equal(await input.inputValue(), draft, "刷新后应保留草稿");
    const saved = await save(editor, path);
    assert.equal(saved.status(), 200);
    await editor.waitFor({state:"hidden"});
    return saved.request().postDataJSON();
  }

  const patch = await resolveConflict(drawer, "/accounts/" + a.id, "用户正在输入的名字", "另一位管理员的修改");
  const list = await context.request.get(base + "/admin/api/accounts");
  const saved = (await list.json()).data.find((x) => x.id === a.id);
  assert.equal(saved.name, "用户正在输入的名字");
  assert.equal(saved.default_priority, 81, "重试不能回写旧优先级");
  assert.equal(saved.keys.length, 2, "重试不能回写旧凭据池");
  assert.deepEqual(Object.keys(patch), ["name"]);

  // 同时修改分组时，重试改名不应撤销另一会话或 MCP 应用的预设。
  await page.goto(base + "/admin#/groups");
  await page.reload();
  await page.getByRole("button", { name: "编辑", exact: true }).first().click();
  const editor = page.getByRole("dialog", {name:"编辑「G」",exact:true});
  const draft = "用户修改的分组名称";
  await editor.getByLabel("名称", {exact:true}).fill(draft);
  const weights = { multiplier: 15, reliability: 15, cache_hit: 40, throughput: 15, first_token: 15 };
  await post("/groups/" + g.group.id, {name:"远端改名",weights}, "PATCH");
  const diff = await resolveConflict(editor, "/groups/" + g.group.id, draft, "远端改名");
  const actual = await (await context.request.get(base + "/admin/api/groups/" + g.group.id)).json();
  assert.equal(actual.name, draft);
  assert.deepEqual(actual.weights, weights, "后台改名不能覆盖已应用的调度预设");
  assert.deepEqual(Object.keys(diff), ["name"]);
  console.log("通过：双会话冲突被拦下，草稿保留，优先级、凭据和调度权重均未回退");
} finally { await browser?.close(); child.kill("SIGTERM"); await new Promise((d) => upstream.close(d)); }
