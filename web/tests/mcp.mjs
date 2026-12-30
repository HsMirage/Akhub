import assert from "node:assert/strict";
import { join } from "node:path";

// 仅操作本轮创建的临时实例，凭据不写入日志或截图。
export async function checkMcp(page, base, directory) {
  async function jump(term, name) {
    await page.getByRole("button", { name: "搜索与跳转", exact: true }).click();
    await page.getByRole("textbox", { name: "搜索与跳转" }).fill(term);
    await page.getByRole("option", { name }).click();
  }

  await jump("验收分组", /验收分组.*分组配置/);
  await page.waitForURL(/groups\?group_id=/);
  await page.locator('input[aria-label="搜索分组"]').waitFor();
  assert.equal(await page.getByLabel("搜索分组").inputValue(), "验收分组");
  await jump("review-model", /模型.*review-model.*验收分组/);
  await page.waitForURL(/targets\?model=/);
  await page.locator(".routing-table tbody tr").first().waitFor();
  assert.equal(await page.getByLabel("搜索调度视图").inputValue(), "review-model");
  await jump("MCP", /AI 接入/);
  await page.waitForURL(/settings\?tab=mcp/);
  await page.reload();
  await page.getByRole("tab", { name: "AI 接入", selected: true }).waitFor();
  await page.getByRole("button", { name: "新增授权" }).click();
  const drawer = page.getByRole("dialog", { name: "新增 MCP 授权" });
  await drawer.getByLabel("客户端名称").fill("本机验收");
  assert.equal(await drawer.getByLabel("权限", { exact: true }).inputValue(), "read");
  assert.equal(await drawer.locator('option[value="manage"]').isDisabled(), true);
  await drawer.getByLabel("分组范围").selectOption({ label: "验收分组" });
  await drawer.getByLabel("权限", { exact: true }).selectOption("manage");
  const submit = drawer.getByRole("button", { name: "创建令牌" });
  assert(await submit.isDisabled());
  await drawer.getByRole("checkbox").check();
  await page.screenshot({ path: join(directory, "mcp-create.png"), animations: "disabled" });
  await submit.click();
  const saved = page.getByRole("dialog", { name: "保存 MCP 令牌" });
  const key = saved.getByLabel("MCP 令牌", { exact: true });
  assert.equal(await key.getAttribute("type"), "password");
  const secret = await key.inputValue();
  assert(secret.startsWith("akhmcp_"));
  assert.equal(await saved.getByLabel("MCP 地址").inputValue(), base + "/mcp");
  await saved.getByRole("button", { name: "我已保存" }).click();
  await saved.waitFor({ state: "hidden" });
  assert.equal(await page.getByLabel("MCP 令牌", { exact: true }).count(), 0);
  const list = page.locator(".mcp-clients");
  await list.getByText("本机验收").waitFor();
  assert(!(await list.innerText()).includes(secret));
  await page.screenshot({ path: join(directory, "mcp-clients.png"), animations: "disabled", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({ path: join(directory, "mcp-mobile.png"), animations: "disabled", fullPage: true });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), "AI 接入页不能横向溢出");
  await page.setViewportSize({ width: 1440, height: 1000 });
  const probe = () => page.request.post(base + "/mcp", {
    headers: { "Authorization": "Bearer " + secret, "Accept": "application/json, text/event-stream",
      "MCP-Protocol-Version": "2025-11-25" },
    data: { jsonrpc: "2.0", id: 1, method: "tools/list", params: {} },
  });
  const catalog = await probe();
  assert.equal(catalog.status(), 200);
  assert.equal((await catalog.json()).result.tools.length, 11);
  await list.getByRole("button", { name: "撤销" }).click();
  await page.getByRole("button", { name: "确认撤销" }).click();
  await list.waitFor({ state: "hidden" });
  assert.equal((await probe()).status(), 401);
}
