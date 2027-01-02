// 仅启动临时数据库与本地假上游；不连接用户的部署或真实供应商。
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createServer } from "node:http";
import { spawn } from "node:child_process";
import { chromium } from "playwright-core";
import { checkPriceGuard, checkReporting } from "./reporting.mjs";
import { checkMcp } from "./mcp.mjs";
import { checkCatalogSync } from "./model-sync.mjs";
import { adminWriter, setupAdmin } from "./setup.mjs";

const directory = await mkdtemp(join(tmpdir(), "akhub-ui-review-"));
const modelPaths = [];
let rejectChat = false;
let emptyCatalog = false;
let identifyBilling = false;
const adminPaths = [];
let autoGroup = "review";
const management = createServer((req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  adminPaths.push(path);
  res.setHeader("content-type", "application/json");
  if (path === "/api/v1/model-plaza") {
    res.end(JSON.stringify({ data: { groups: [{
      id: 17, name: "费用验收", platform: "openai", rate_multiplier: 0.5,
      models: [{ name: "review-model", pricing: {
        billing_mode: "token", input_price: 2e-6, output_price: 8e-6, cache_write_price: 0,
      } }],
    }] } }));
  } else if (path === "/api/user/self/groups") {
    res.end(JSON.stringify({ success: true, data: { [autoGroup]: { ratio: 0.5 } } }));
  } else {
    res.end(JSON.stringify({ success: true, data: { group: autoGroup } }));
  }
});
await new Promise((done) => management.listen(0, "127.0.0.1", done));
const site = `http://127.0.0.1:${management.address().port}`;
const upstream = createServer((req, res) => {
  modelPaths.push(new URL(req.url, "http://localhost").pathname);
  res.setHeader("content-type", "application/json");
  if (req.url === "/v1/sub2api/billing") {
    if (identifyBilling) {
      res.end(JSON.stringify({ object:"billing", version:1, scope:"key",
        effective_multiplier:0.4, observed_at:Math.floor(Date.now()/1000) }));
      return;
    }
    res.writeHead(403);
    res.end(JSON.stringify({ error: { code: "GROUP_DELETED", message: "private-provider-diagnostic" } }));
    return;
  }
  if (rejectChat && req.url === "/v1/chat/completions") {
    res.writeHead(404);
    res.end(JSON.stringify({ error: { message: "model not found" } }));
    return;
  }
  res.end(JSON.stringify(req.url === "/v1/models"
    ? { data: emptyCatalog ? [] : [{ id: "review-model" }] }
    : { id: "chat-review", choices: [{ message: { role: "assistant", content: "ok" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 2 } }));
});
await new Promise((done) => upstream.listen(0, "127.0.0.1", done));
const allocator = createServer();
await new Promise((done) => allocator.listen(0, "127.0.0.1", done));
const port = allocator.address().port;
await new Promise((done) => allocator.close(done));
const base = `http://127.0.0.1:${port}`;
const child = spawn(resolve(process.env.AKHUB_BINARY ?? "../target/debug/akhub"), [], {
  env: { ...process.env, AKHUB_DATA_DIR: join(directory, "data"), AKHUB_LISTEN: `127.0.0.1:${port}` },
  stdio: "ignore",
});
let browser;
try {
  for (let i = 0; i < 100; i++) {
    if (child.exitCode !== null) throw new Error("测试服务提前退出");
    if (await fetch(`${base}/health/ready`).then(r => r.ok, () => false)) break;
    await new Promise(done => setTimeout(done, 100));
  }
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH });
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(`${base}/admin`);
  await setupAdmin(page, directory);
  const post = adminWriter(context, base);
  const group = await post("/groups", { name: "验收分组", multiplier_limit: "2" });
  assert.deepEqual(group.group.weights, {
    multiplier: 20, reliability: 20, cache_hit: 20, throughput: 20, first_token: 20,
  });
  const account = await post("/accounts", {
    group_id: group.group.id, name: "验收账号", base_url: `http://127.0.0.1:${upstream.address().port}`,
    keys: [{ api_key: "review-fake-key" }], preferred_protocol: "openai_chat", allow_private_network: true,
    multiplier_mode: "manual", manual_multiplier: "1",
  });
  await post(`/accounts/${account.id}/models/refresh`);
  await post(`/accounts/${account.id}/models/apply`, { changes: [{ upstream_model: "review-model", selected: true }] });
  const inference = await context.request.post(`${base}/v1/chat/completions`, {
    headers: { authorization: `Bearer ${group.key}` }, data: { model: "review-model", messages: [{ role: "user", content: "hi" }] },
  });
  assert.equal(inference.status(), 200, "测试模型必须能通过真实网关调用");
  await page.reload();
  await checkReporting(page, base, directory);
  // 不以骨架屏消失代替加载完成。等待实际内容，覆盖分块加载和二次请求。
  const ready = {
    overview: ".overview-list-grid",
    profit: ".profit-head",
    groups: 'input[aria-label="搜索分组"]',
    accounts: "tr[data-account-id]",
    targets: ".routing-model-block",
    requests: ".request-row",
    cost: ".cost-model-name",
    settings: ".settings-tab-bar",
  };
  async function openRoute(route) {
    await page.goto(`${base}/admin#/${route}`);
    await page.locator(ready[route]).first().waitFor();
    if (route === "profit") {
      const status = page.locator(".profit-head-status");
      assert.match(await status.innerText(), /未核对下游价格/);
      assert.equal(await status.locator(".profit-status-dot.is-warning").count(), 1);
    }
    assert((await page.locator(".content-inner").innerText()).trim().length > 15, `${route} 缺少主要内容`);
  }
  for (const route of Object.keys(ready)) {
    await openRoute(route);
    if (route === "targets") {
      const filter = page.getByLabel("按模型状态筛选");
      await filter.selectOption("single");
      await page.locator(".routing-model-head").getByText("单账号", { exact: true }).first().waitFor();
      for (const state of ["no_route", "backup_only"]) {
        await filter.selectOption(state);
        await page.getByText("没有符合条件的模型", { exact: true }).waitFor();
      }
      await filter.selectOption("all");
      await page.locator(".routing-model-head").first().waitFor();
    }
    if (route === "requests") {
      const toggle = page.locator(".request-row .request-expand-button").first();
      await toggle.click();
      const details = await page.locator(".request-diagnostics").first().innerText();
      assert.match(details, /缓存读取占比\s*—/, "未上报的读量不能显示成零命中");
      assert.match(details, /全程平均/);
      assert.doesNotMatch(details, /持续输出|重试经过/, "非流式单次成功没有持续速度和重试");
      await toggle.click();
    }
    await page.screenshot({ path: join(directory, `${route}.png`), fullPage: true, animations: "disabled" });
    assert((await page.locator("body").innerText()).length > 100, `${route} 页面为空`);
  }
  // 选择 0 天时说明保留的定位信息与托管限制。取消后不得修改配置。
  const runtimeForm = page.locator("#settings-form");
  const responseDays = runtimeForm.getByLabel("Responses 状态保留", { exact: true });
  const previousDays = await responseDays.inputValue();
  await runtimeForm.getByRole("button", { name: "不存正文", exact: true }).click();
  assert.equal(await responseDays.inputValue(), "0");
  await page.locator('button[form="settings-form"]').click();
  const retentionNotice = page.getByRole("dialog", { name: "关闭 Responses 正文保存" });
  await retentionNotice.getByText(/保留 24 小时.*无法新建本地托管任务.*原到期时间/).waitFor();
  await retentionNotice.getByRole("button", { name: "取消" }).click();
  await page.getByRole("button", { name: "重置更改" }).click();
  assert.equal(await responseDays.inputValue(), previousDays);
  assert.equal((await (await context.request.get(`${base}/admin/api/settings`)).json()).response_state_days, Number(previousDays));
  await checkMcp(page, base, directory);
  await post(`/accounts/${account.id}`, { enabled: false }, "PATCH");
  await page.goto(`${base}/admin#/groups`);
  await page.reload();
  await page.getByRole("link", { name: "1 个未上架" }).click();
  await page.waitForURL(/targets\?unlisted=/);
  await page.locator(".routing-model-block").first().waitFor();
  assert.equal(await page.getByLabel("按分组筛选").inputValue(), group.group.id);
  assert.equal(await page.getByLabel("按模型状态筛选").inputValue(), "unlisted");
  await post(`/accounts/${account.id}`, { enabled: true }, "PATCH");
  await page.goto(`${base}/admin#/groups`);
  await page.reload();
  await page.getByRole("button", { name: "新建分组", exact: true }).first().click();
  const drawer = page.getByRole("dialog", { name: "新建分组", exact: true });
  await drawer.waitFor();
  const weightInputs = drawer.locator(".weights input");
  const weights = () => weightInputs.evaluateAll(inputs => inputs.map(input => Number(input.value)));
  assert.deepEqual(await weights(), [20, 20, 20, 20, 20]);
  for (const [label, expected] of [
    ["成本优先", [50, 15, 15, 10, 10]],
    ["均衡", [20, 20, 20, 20, 20]],
    ["质量优先", [10, 30, 30, 15, 15]],
    ["响应优先", [20, 30, 10, 10, 30]],
    ["缓存优先", [15, 15, 40, 15, 15]],
  ]) {
    const preset = drawer.getByRole("button", { name: label, exact: true });
    await preset.click();
    assert.deepEqual(await weights(), expected);
    assert.equal(await preset.getAttribute("aria-pressed"), "true");
    assert.match(await drawer.locator(".weights-sum").innerText(), /100 \/ 100/);
  }
  await weightInputs.first().fill("17");
  assert.equal(await drawer.locator('.preset-row [aria-pressed="true"]').count(), 0);
  await drawer.getByRole("button", { name: "恢复默认", exact: true }).click();
  assert.deepEqual(await weights(), [20, 20, 20, 20, 20]);
  await drawer.getByLabel("名称", { exact: true }).fill("未保存的分组");
  await page.keyboard.press("Escape");
  await page.getByRole("dialog", { name: "放弃未保存的修改？" }).waitFor();
  await page.getByRole("button", { name: "取消", exact: true }).last().click();
  assert.equal(await drawer.getByLabel("名称", { exact: true }).inputValue(), "未保存的分组");
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "放弃修改", exact: true }).click();
  await drawer.waitFor({ state: "hidden" });
  await page.getByRole("button", { name: "编辑", exact: true }).first().click();
  const groupEdit = page.getByRole("dialog", { name: "编辑「验收分组」", exact: true });
  await groupEdit.getByRole("button", { name: "缓存优先", exact: true }).click();
  await groupEdit.getByText("预览账号分流", { exact: true }).click();
  await groupEdit.locator(".routing-comparison").waitFor();
  assert((await groupEdit.locator(".routing-comparison").innerText()).includes("100.0%"));
  await groupEdit.getByText(/近 1 小时实际调度/).waitFor();
  const history = groupEdit.getByRole("region", { name: "历史缓存与输出" });
  await history.getByText("持续输出中位", { exact: true }).waitFor();
  await history.getByText(/暂不估算缓存读价差/).waitFor();
  assert.match(await history.locator(".traffic-readings").innerText(), /0 次上报/);
  await history.locator("summary").click();
  await history.locator(".traffic-table").waitFor();
  const range = groupEdit.getByLabel("统计范围", { exact: true });
  for (const hours of [6, 24, 1]) {
    const pending = page.waitForResponse((r) => {
      const url = new URL(r.url());
      return url.pathname.endsWith("/traffic") && url.searchParams.get("minutes") === String(hours * 60);
    });
    await range.selectOption(String(hours * 60));
    assert((await pending).ok());
    await groupEdit.getByText(new RegExp(`近 ${hours} 小时实际调度`)).waitFor();
    await history.locator(".traffic-table").waitFor();
  }
  await history.locator("summary").click();
  assert.match(await history.locator(".traffic-heading").innerText(), /次调度 · .*次成功/);
  const trafficUrl = "**/groups/*/traffic?*";
  const noSuccess = async (route) => {
    const response = await route.fetch();
    const data = await response.json();
    const minutes = new URL(route.request().url()).searchParams.get("minutes");
    const requests = minutes === "360" ? 0 : 8;
    const dispatched = minutes === "60" ? 8 : 0;
    await route.fulfill({ response, json: {
      ...data, requests, dispatched, accounts: [], cache_price: null,
      summary: { ...data.summary, final_success: 0 },
    } });
  };
  await page.route(trafficUrl, noSuccess);
  // 6 小时窗口没有请求，整个变化过程中都不能给 6 小时标题配上原先的成功样本。
  const historySwitch = await groupEdit.locator(".routing-preview").evaluateHandle((preview) => {
    let mixed = false;
    const observer = new MutationObserver(() => {
      if (preview.textContent.includes("近 6 小时实际调度") && preview.querySelector(".traffic-history")) {
        mixed = true;
      }
    });
    observer.observe(preview, { subtree: true, childList: true, characterData: true });
    return () => { observer.disconnect(); return mixed; };
  });
  for (const [value, text] of [["360", "没有请求记录"], ["1440", "8 条记录，未参与调度"], ["60", "8 次调度均未记录成功结果"]]) {
    await range.selectOption(value);
    await groupEdit.getByRole("status").filter({ hasText: text }).waitFor();
    assert.equal(await history.count(), 0, "没有成功样本时不应保留上个时间范围的缓存和速度");
  }
  assert.equal(await historySwitch.evaluate(stop => stop()), false, "切换统计范围时不能混用旧结果");
  await historySwitch.dispose();
  await page.unroute(trafficUrl, noSuccess);
  await range.selectOption("360");
  await history.waitFor();
  await range.selectOption("60");
  await groupEdit.getByText(/近 1 小时实际调度/).waitFor();
  await history.waitFor();
  await groupEdit.locator(".routing-comparison").scrollIntoViewIfNeeded();
  await page.screenshot({ path: join(directory, "mcp-routing-preview.png"), animations: "disabled" });
  const savedWeights = page.waitForResponse(response => response.request().method() === "PATCH" &&
    response.url().endsWith(`/groups/${group.group.id}`));
  await groupEdit.getByRole("button", { name: "保存", exact: true }).click();
  assert((await savedWeights).ok());
  await groupEdit.waitFor({ state: "hidden" });
  await page.reload();
  await page.getByRole("button", { name: "编辑", exact: true }).first().click();
  assert.equal(await groupEdit.getByRole("button", { name: "缓存优先", exact: true }).getAttribute("aria-pressed"), "true");
  await page.screenshot({ path: join(directory, "weights.png"), fullPage: true, animations: "disabled" });
  await groupEdit.getByRole("button", { name: "取消", exact: true }).click();
  await groupEdit.waitFor({ state: "hidden" });
  await page.goto(`${base}/admin#/accounts`);
  // 修改管理地址后先预览，再确认保存、重开和清空均没有改变模型调用地址。
  const accountRow = page.locator(`tr[data-account-id="${account.id}"]`);
  const edit = async () => {
    await accountRow.getByRole("button", { name: "编辑", exact: true }).first().click();
    const form = page.locator(".drawer").first();
    await form.waitFor();
    return form;
  };
  const saveEdit = async (form) => {
    const saved = page.waitForResponse((response) => response.request().method() === "PATCH" &&
      response.url().endsWith(`/accounts/${account.id}`));
    await form.getByRole("button", { name: "保存", exact: true }).click();
    const result = await saved;
    assert(result.ok(), `保存账号失败 ${result.status()}`);
    await form.waitFor({ state: "hidden" });
    return result.json();
  };
  // 识别会立刻持久化来源。改回开窗时的来源也必须发起更新。
  const detectionForm = await edit();
  identifyBilling = true;
  const detected = page.waitForResponse(r => r.url().endsWith("/detect-multiplier-source"));
  await detectionForm.locator("button").filter({hasText:"识别倍率来源"}).click();
  assert.equal((await (await detected).json()).multiplier_mode, "sub2api");
  await detectionForm.locator("button:enabled").filter({hasText:"识别倍率来源"}).waitFor();
  const source = detectionForm.getByLabel("倍率来源", {exact:true});
  assert.equal(await source.inputValue(), "sub2api");
  identifyBilling = false;
  await source.selectOption("manual");
  const reset = await saveEdit(detectionForm);
  assert.equal(reset.multiplier_mode, "manual", "切回手动倍率必须真正保存");
  await page.reload();
  const form = await edit();
  const address = form.getByLabel("管理地址（可选）", { exact: true });
  assert.equal(await address.inputValue(), "");
  assert.equal(await address.getAttribute("placeholder"), account.base_url);
  await address.fill(`${site}/`);
  await form.getByLabel("倍率来源", { exact: true }).selectOption("new_api");
  await form.getByLabel("访问令牌", { exact: true }).fill("temporary-management-token");
  await form.getByLabel("用户 ID", { exact: true }).fill("42");
  await form.getByText(/自动识别所属 New API 分组与倍率/).waitFor();
  assert.equal(await form.getByRole("button", { name: "拉取分组", exact: true }).count(), 0);
  // 设置独立管理地址之前，价格和余额探测合法地使用 API 站点。只检查分离后的请求。
  const beforeSplit = modelPaths.length;
  const split = await saveEdit(form);
  assert.equal(split.base_url, account.base_url);
  assert.equal(split.management_url, site);
  const refreshed = await post(`/accounts/${account.id}/refresh-multiplier`);
  assert.equal(refreshed.effective_multiplier, "0.5");
  await accountRow.getByTitle(`管理 · ${site}`, { exact: true }).waitFor();
  // 账号列表已加载后，模拟另一个会话刷新倍率。重新打开编辑时应读取网关最新快照。
  await page.reload();
  await accountRow.waitFor();
  autoGroup = "review-updated";
  const latest = await post(`/accounts/${account.id}/refresh-multiplier`);
  assert.equal(latest.effective_multiplier, "0.5");
  const checked = page.waitForResponse(r => r.request().method() === "GET" &&
    r.url().endsWith(`/accounts/${account.id}`));
  await edit();
  assert.equal(await address.inputValue(), site);
  assert((await checked).ok());
  await form.getByText(/当前自动识别分组：「review-updated」/).waitFor();
  assert(adminPaths.includes("/api/user/self/groups"));
  assert(!modelPaths.slice(beforeSplit).some((path) => path.startsWith("/api/")));
  assert(!adminPaths.some((path) => path.startsWith("/v1/")));
  await address.fill("");
  await form.getByLabel("倍率来源", { exact: true }).selectOption("manual");
  const restored = await saveEdit(form);
  assert.equal(restored.management_url, null);
  assert.equal(restored.base_url, account.base_url);
  await page.getByRole("button", { name: "模型管理", exact: true }).first().click();
  const manager = page.getByRole("dialog", { name: "模型管理 · 验收账号", exact: true });
  await manager.getByText("review-model", { exact: true }).first().waitFor();
  await manager.getByRole("button", { name: "已启用", exact: true }).click();
  await manager.getByRole("button", { name: "保存", exact: true }).click();
  const warning = page.getByRole("dialog", { name: "这些模型最近 24 小时有流量", exact: true });
  await warning.waitFor();
  for (let i = 0; i < 8; i++) {
    await page.keyboard.press("Tab");
    assert(await warning.evaluate(el => el.contains(document.activeElement)), "Tab 焦点只能留在顶层确认框");
  }
  await page.keyboard.press("Escape");
  await warning.waitFor({ state: "hidden" });
  await manager.getByRole("button", { name: "已启用", exact: true }).waitFor();
  assert.equal(await page.getByRole("dialog", { name: "放弃未保存的修改？" }).count(), 0,
    "Esc 只能关闭顶层确认，不能同时触发底层的丢弃草稿确认");
  assert.equal(await page.evaluate(() => document.body.style.overflow), "hidden", "底层弹窗仍在时不能解除滚动锁");
  await page.keyboard.press("Escape");
  await manager.waitFor({ state: "hidden" });
  assert.notEqual(await page.evaluate(() => document.body.style.overflow), "hidden", "关闭所有弹窗后必须恢复滚动");
  await page.goto(`${base}/admin#/targets`);
  await page.locator(".routing-model-block").first().click();
  await page.locator(".routing-table tbody tr").first().waitFor();
  await page.screenshot({ path: join(directory, "scores-expanded.png"), fullPage: true, animations: "disabled" });
  await page.getByRole("button", { name: /^评分明细/ }).first().click();
  const scoreTip = page.getByRole("tooltip");
  await scoreTip.getByText(/非流式评分/).waitFor();
  assert.match(await scoreTip.innerText(), /全程平均/);
  assert.match(await scoreTip.innerText(), /缓存读占比/);
  await page.keyboard.press("Escape");
  await scoreTip.waitFor({ state: "hidden" });
  await page.locator("button.routing-account-name").first().click();
  await manager.waitFor();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "深色主题", exact: true }).click();
  await page.screenshot({ path: join(directory, "dark-accounts.png"), fullPage: true, animations: "disabled" });

  // 两次路由拒绝、一次兜底复查、一次本地暂缓。列表和明细应能区分两类 503。
  rejectChat = true;
  const beforeReject = modelPaths.length;
  for (let i = 0; i < 4; i++) {
    const response = await context.request.post(`${base}/v1/chat/completions`, {
      headers: { authorization: `Bearer ${group.key}` },
      data: { model: "review-model", messages: [{ role: "user", content: "check" }] },
    });
    assert.equal(response.status(), 503);
  }
  assert.equal(modelPaths.slice(beforeReject).filter(path => path === "/v1/chat/completions").length, 3);
  // 请求记录异步入库，等本轮记录可读后再打开列表。
  let outages = [];
  for (let i = 0; i < 50; i++) {
    const records = await context.request.get(`${base}/admin/api/requests?http_status=503`);
    assert(records.ok(), `读取请求记录失败 ${records.status()}`);
    outages = (await records.json()).data;
    if (outages.length === 4) break;
    await new Promise(done => setTimeout(done, 100));
  }
  assert.equal(outages.length, 4);
  const held = outages.filter(row => row.attempts === 0);
  assert.equal(held.length, 1);
  assert.equal(held[0].probe_delay, "rejected_route");
  assert.equal(held[0].upstream_status, null);
  assert.equal(held[0].attempts_detail.length, 0);
  assert.equal(outages.filter(row => row.upstream_status === 404 && row.probe_delay === null).length, 3);
  await page.goto(`${base}/admin#/requests`);
  const blocked = page.locator(".request-row").filter({ hasText: "接口重复拒绝" });
  const explanation = blocked.getByRole("button", { name: /^错误码说明/ });
  assert.equal(await blocked.getAttribute("aria-expanded"), "false");
  await explanation.click();
  const tip = page.getByRole("tooltip");
  await tip.waitFor();
  assert.equal(await blocked.getAttribute("aria-expanded"), "false", "阅读说明不应展开请求");
  await tip.click();
  await page.keyboard.press("Escape");
  await tip.waitFor({ state: "hidden" });
  assert.equal(await blocked.getAttribute("aria-expanded"), "false", "点击浮层不应影响下面的请求行");
  await blocked.locator(".request-expand-button").click();
  assert.match(await blocked.innerText(), /未投递/);
  assert.doesNotMatch(await blocked.innerText(), /直达|上游未上报/);
  await page.locator(".request-details").getByText(/暂缓重复试探/).waitFor();
  const refused = page.locator(".request-row").filter({ hasText: "上游 404" });
  assert.equal(await refused.count(), 3);
  await refused.first().locator(".request-expand-button").click();
  await page.locator(".request-details").getByText(/404 × 1.*接口路径/).waitFor();
  // 请求列表允许横向滚动，展开后的诊断必须始终完整可读，投递表自行滚动。
  const diagnostic = page.locator(".request-details").filter({ hasText: /404 × 1.*接口路径/ }).first();
  await diagnostic.getByText(/404 端点不存在|404 失败/).waitFor();
  for (const width of [320, 390, 1024]) {
    await page.setViewportSize({ width, height: 844 });
    assert(await diagnostic.evaluate(async detail => {
      const list = detail.closest(".table-wrap");
      const summary = detail.querySelector(".request-diagnostics");
      const attempts = detail.querySelector(".table-wrap");
      if (!list || !summary || !attempts) return false;
      for (const left of [0, list.scrollWidth, 0]) {
        list.scrollLeft = left;
        await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)));
        const bounds = list.getBoundingClientRect();
        for (const item of [summary, attempts, ...summary.children]) {
          const box = item.getBoundingClientRect();
          if (box.left < bounds.left - 1 || box.right > bounds.right + 1) return false;
        }
        if (summary.scrollWidth > summary.clientWidth + 1) return false;
      }
      return true;
    }), "横向滚动后排查建议与投递明细应仍在可视范围，宽度 " + width);
  }
  await page.setViewportSize({ width: 390, height: 844 });
  for (const route of Object.keys(ready)) {
    await openRoute(route);
    await page.screenshot({ path: join(directory, `mobile-${route}.png`), fullPage: true, animations: "disabled" });
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), `${route} 不应撑宽手机页面`);
    assert(await page.locator(".card-head").evaluateAll(heads => heads.every(head => {
      const text = head.firstElementChild;
      return !head.querySelector(".card-actions") || text.getBoundingClientRect().width >= head.getBoundingClientRect().width - 64;
    })), `${route} 的说明文字不能被操作按钮挤成窄列`);
  }
  // 通过真实导航路径打开弹窗。仅检查可见性无法发现遮罩挡住操作按钮。
  const menuTrigger = page.getByRole("button", { name: "打开导航" });
  const sidebar = page.locator(".sidebar");
  async function expectMenuClosed() {
    assert.equal(await menuTrigger.getAttribute("aria-expanded"), "false");
    await sidebar.waitFor({ state: "hidden" });
    assert.equal(await page.locator(".sidebar-scrim").count(), 0);
    assert(await menuTrigger.evaluate(el => el === document.activeElement), "焦点应归还到导航按钮");
  }
  for (const title of ["版本与更新", "术语表", "搜索与跳转"]) {
    await menuTrigger.click();
    if (title === "搜索与跳转") await page.keyboard.press("Control+k");
    else await sidebar.getByRole("button", { name: title, exact: true }).click();
    const panel = page.getByRole("dialog", { name: title, exact: true });
    await panel.waitFor();
    assert.equal(await menuTrigger.getAttribute("aria-expanded"), "false", "弹窗打开时导航应已收起");
    await panel.getByRole("button", { name: "关闭", exact: true }).click();
    await panel.waitFor({ state: "hidden" });
    await expectMenuClosed();
  }
  await menuTrigger.click();
  await sidebar.locator('[aria-current="page"]').click();
  await expectMenuClosed();
  await menuTrigger.click();
  await sidebar.locator(":focus").waitFor();
  for (const key of ["Shift+Tab", "Tab"]) {
    await page.keyboard.press(key);
    assert(await sidebar.evaluate(el => el.contains(document.activeElement)), "焦点不能穿过导航遮罩");
  }
  await page.keyboard.press("Escape");
  await expectMenuClosed();
  await menuTrigger.click();
  await page.locator(".sidebar-scrim").click({ position: { x: 375, y: 64 } });
  await expectMenuClosed();
  await menuTrigger.click();
  await page.setViewportSize({ width: 1000, height: 844 });
  await page.locator(".sidebar-scrim").waitFor({ state: "detached" });
  assert.equal(await page.evaluate(() => document.body.style.overflow), "");
  await page.setViewportSize({ width: 390, height: 844 });
  await sidebar.waitFor({ state: "hidden" });

  // 历史超时和实时托管任务必须能同时看见。
  const overviewApi = "**/admin/api/overview";
  const withTimeout = async (route) => {
    const response = await route.fetch();
    const data = await response.json();
    await route.fulfill({ response, json: { ...data, in_flight: 0, queued: 0, managed_tasks: 2, queue_timeouts: 1 } });
  };
  await page.route(overviewApi, withTimeout);
  await page.goto(`${base}/admin#/overview`);
  await page.reload();
  const loadCard = page.locator(".overview-metrics .stat").filter({ hasText: "托管任务" });
  await loadCard.getByText("0 / 0 / 2", { exact: true }).waitFor();
  assert.match(await loadCard.innerText(), /队列超时 1 次/);
  await page.unroute(overviewApi, withTimeout);

  // 真实模拟一次分组被删除的计费拒绝，从概览直达暂停列表并按账号尾号查找。
  await page.setViewportSize({ width: 1440, height: 1000 });
  await post(`/accounts/${account.id}`, { multiplier_mode: "sub2api" }, "PATCH");
  const settings = await context.request.get(`${base}/admin/api/settings`);
  const probe = await context.request.post(`${base}/admin/api/accounts/${account.id}/refresh-multiplier`, {
    headers: { "x-akhub-csrf": "1", "x-akhub-config-version": settings.headers()["x-akhub-config-version"] },
  });
  assert.equal(probe.status(), 502);
  assert.doesNotMatch(await probe.text(), /private-provider-diagnostic/);
  await page.goto(`${base}/admin#/overview`);
  await page.reload();
  await page.locator(".callout").filter({ hasText: "倍率未知" }).getByRole("button", { name: "查看" }).click();
  const filter = page.getByLabel("按状态筛选", { exact: true });
  await filter.waitFor();
  assert.equal(await filter.inputValue(), "multiplier_unknown");
  await page.getByLabel("搜索账号", { exact: true }).fill(account.id.slice(-5));
  await accountRow.getByText("上游分组已删除", { exact: true }).waitFor();
  assert.doesNotMatch(await accountRow.innerText(), /private-provider-diagnostic/);
  await page.screenshot({ path: join(directory, "billing-status.png"), fullPage: true, animations: "disabled" });
  await checkCatalogSync({
    page, context, base, directory, groupId: group.group.id, post,
    upstream: `http://127.0.0.1:${upstream.address().port}`,
    empty: (value) => { emptyCatalog = value; }, other: account,
  });
  await checkPriceGuard({
    page, context, base, post, site, modelPaths, upstream: `http://127.0.0.1:${upstream.address().port}`,
  });
  assert.deepEqual(errors, [], "页面不得出现 JavaScript 错误");
  console.log(`通过首次设置、模拟上游调用、503 诊断、八页桌面与手机、深色主题、调度跳转、嵌套弹窗和草稿保护。截图目录 ${directory}`);
} finally {
  await browser?.close();
  child.kill("SIGTERM");
  await Promise.all([upstream, management].map((server) => new Promise(done => server.close(done))));
}
