import assert from "node:assert/strict";
import { join } from "node:path";

// 已成功过的目录后来返回空列表。倍率仍然有效，先保留已有模型，恢复时再刷新。
export async function checkCatalogSync({ page, context, base, directory, groupId, upstream, post, empty, other }) {
  const account = await post("/accounts", {
    group_id: groupId, name: "目录同步验收", base_url: upstream,
    keys: [{ api_key: "catalog-test-only" }], preferred_protocol: "openai_chat",
    allow_private_network: true, multiplier_mode: "manual", manual_multiplier: "1",
  });
  const path = `/accounts/${account.id}`;
  await post(`${path}/models/refresh`);
  empty(true);
  await post(path, { auto_sync: true }, "PATCH");
  let current;
  for (let i = 0; i < 80; i++) {
    const response = await context.request.get(`${base}/admin/api${path}`);
    assert(response.ok());
    current = await response.json();
    if (current.model_sync_failure) break;
    await new Promise((resolve) => setTimeout(resolve, 75));
  }
  assert.equal(current.model_sync_failure?.code, "empty_catalog");
  assert(current.model_synced_at > 0);
  assert.equal(current.multiplier_status, "known");
  await page.goto(`${base}/admin#/accounts`);
  await page.reload();
  await page.getByRole("button", { name: /^自动同步失败 1$/ }).click();
  assert.equal(await page.getByLabel("按状态筛选", { exact: true }).inputValue(), "sync_failed");
  const row = page.locator(`tr[data-account-id="${account.id}"]`);
  await row.getByText(/预计.*重试|等待重试/).waitFor();
  assert.equal(await page.locator("tr[data-account-id]").count(), 1);
  await page.screenshot({ path: join(directory, "catalog-failed.png"), animations: "disabled" });
  await row.getByRole("button", { name: "上游目录为空" }).click();
  const dialog = page.getByRole("dialog", { name: "模型管理 · 目录同步验收" });
  await dialog.getByText(/保留上次成功的目录/).waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  await dialog.getByRole("button", { name: "编辑模型 review-model" }).waitFor();
  await page.screenshot({ path: join(directory, "mobile-catalog-failed.png"), animations: "disabled" });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
  await page.setViewportSize({ width: 1440, height: 1000 });
  const sync = dialog.getByRole("button", { name: "立即同步", exact: true });
  await dialog.getByRole("button", { name: "编辑模型 review-model" }).click();
  await dialog.getByLabel("下游模型名", { exact: true }).fill("review-alias");
  assert(await sync.isDisabled(), "正在输入的改名不能被同步覆盖");
  await dialog.locator(".model-edit-actions").getByRole("button", { name: "确定" }).click();
  await dialog.getByText("1 项未保存").waitFor();
  assert(await sync.isDisabled(), "尚未保存的改动不能被同步覆盖");
  await dialog.getByRole("button", { name: "保存", exact: true }).click();
  await dialog.getByText("1 项未保存").waitFor({ state: "hidden" });
  empty(false);
  await sync.click();
  await dialog.getByText(/自动同步已开启/).waitFor();
  await dialog.getByText("review-alias", { exact: true }).first().waitFor();
  const restored = await (await context.request.get(`${base}/admin/api${path}`)).json();
  assert.equal(restored.model_sync_failure, null);
  await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "hidden" });
  await row.waitFor({ state: "hidden" });

  // 迟到的目录响应不能覆盖另一个账号。使用服务器真实响应，只延迟送回浏览器。
  await page.getByLabel("按状态筛选", { exact: true }).selectOption("all");
  await row.getByRole("button", { name: "模型管理", exact: true }).click();
  await dialog.getByText("review-alias", { exact: true }).first().waitFor();
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const refreshPath = `${base}/admin/api${path}/models/refresh`;
  await page.route(refreshPath, async (route) => {
    const response = await route.fetch();
    await held;
    await route.fulfill({ response });
  });
  const request = page.waitForRequest(refreshPath);
  await dialog.getByRole("button", { name: "获取上游模型" }).click();
  await request;
  await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "hidden" });
  const previous = page.locator(`tr[data-account-id="${other.id}"]`);
  await previous.getByRole("button", { name: "模型管理", exact: true }).click();
  const otherDialog = page.getByRole("dialog", { name: `模型管理 · ${other.name}` });
  await otherDialog.getByRole("button", { name: "编辑模型 review-model" }).click();
  await otherDialog.getByLabel("下游模型名", { exact: true }).fill("discard-this-name");
  await otherDialog.locator(".model-edit-actions").getByRole("button", { name: "确定" }).click();
  const draft = otherDialog.getByText("discard-this-name", { exact: true }).first();
  await draft.waitFor();
  const returned = page.waitForResponse(refreshPath);
  release();
  await (await returned).finished();
  await page.unroute(refreshPath);
  await page.evaluate(() => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))));
  assert(await draft.isVisible(), "旧账号的目录响应覆盖了当前草稿");
  assert.equal(await otherDialog.getByText("review-alias", { exact: true }).count(), 0);

  const applyPath = `${base}/admin/api/accounts/${other.id}/models/apply`;
  let writes = 0;
  const count = (r) => { if (r.url() === applyPath) writes++; };
  page.on("request", count);
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "放弃修改", exact: true }).click();
  await otherDialog.waitFor({ state: "hidden" });
  await previous.getByRole("button", { name: "模型管理", exact: true }).click();
  await otherDialog.getByRole("button", { name: "编辑模型 review-model" }).waitFor();
  assert.equal(await draft.count(), 0);
  assert.equal(writes, 0, "显式放弃草稿不可在卸载时自动补交");
  page.off("request", count);

  // 保存尚未完成时关闭窗口，失败提示和待保存改动必须仍可见。
  await otherDialog.getByRole("button", { name: "编辑模型 review-model" }).click();
  await otherDialog.getByLabel("下游模型名", { exact: true }).fill("save-failed-name");
  await otherDialog.locator(".model-edit-actions").getByRole("button", { name: "确定" }).click();
  let fail;
  const saving = new Promise((resolve) => { fail = resolve; });
  await page.route(applyPath, async (route) => {
    await saving;
    await route.fulfill({ status: 500, json: { error: "模拟模型保存失败" } });
  });
  const started = page.waitForRequest(applyPath);
  await otherDialog.getByRole("button", { name: "保存", exact: true }).click();
  await started;
  await page.keyboard.press("Escape");
  fail();
  await page.getByText(/模拟模型保存失败/).waitFor();
  await page.unroute(applyPath);
  await otherDialog.getByText("1 项未保存").waitFor();
  assert(await otherDialog.getByText("save-failed-name", { exact: true }).first().isVisible());
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "放弃修改", exact: true }).click();
  await otherDialog.waitFor({ state: "hidden" });
}
