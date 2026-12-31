import assert from "node:assert/strict";
import { join } from "node:path";

export async function checkEarnings(page, base, directory) {
  const endpoint = /\/admin\/api\/daily-earnings(?:\/models)?\?/;
  const day = (ms) => new Date(ms + 8 * 3600000).toISOString().slice(0, 10);
  const stamp = Math.floor(Date.now() / 1000);
  const today = day(stamp * 1000);
  const group = (group_id, group_name, requests, actual_cost) => ({ group_id, group_name, requests, actual_cost, deleted: false });
  const cost = (group_id, group_name, model, requests, amount, priced = requests, reference = 0) => ({
    group_id, group_name, ambiguous_name: false, model, requests, priced, reference, cost_nanos: Math.round(amount * 1e9),
  });
  let modelLookups = 0;
  let firstModelSales = 250;
  await page.route(endpoint, async (route) => {
    const { pathname, searchParams } = new URL(route.request().url());
    const date = searchParams.get("date");
    if (pathname.endsWith("/models")) {
      modelLookups++;
      assert.equal(searchParams.get("group_id"), "11");
      return route.fulfill({ json: [
        { model: "deepseek-pro", requests: 2200, actual_cost: firstModelSales },
        { model: "deepseek-flash", requests: 1000, actual_cost: 50 },
      ] });
    }
    const json = {
      date, generated_at: stamp, retention_days: 30, sales_error: null, directory_unavailable: false,
      groups: [
        group(11, "DeepSeek 主力", 3200, firstModelSales + 50), group(12, "通用对话", 800, 150),
        group(13, "创意生图", 120, 80), group(14, "视频生成", 21, 70),
        group(15, "轻量推理", 135, 40), group(16, "语音合成", 18, 12),
      ],
      costs: [
        cost(11, "旧分组名", "deepseek-pro", 2200, 160),
        cost(11, "旧分组名", "deepseek-flash", 1000, 40),
        cost(12, "通用对话", "chat", 800, 124, 800, 1),
        cost(13, "创意生图", "image", 120, 88),
        cost(14, "视频生成", "video", 21, 55, 20),
        cost(15, "轻量推理", "lite", 136, 24),
      ],
    };
    if (date !== today) {
      json.groups = [group(17, "免费测试", 1, 0)];
      json.costs = [cost(17, "免费测试", "demo", 1, 0.00008)];
    }
    return route.fulfill({ json });
  });
  const viewport = page.viewportSize();
  try {
    await page.goto(`${base}/admin#/earnings`);
    await page.getByRole("button", { name: "DeepSeek 主力" }).waitFor();
    const figures = page.locator(".earn-summary strong");
    assert.deepEqual(await figures.allTextContents(), ["$652.00", "$491.00", "$118.00", "22.3%"]);
    assert.equal(modelLookups, 0);
    await page.getByRole("button", { name: "DeepSeek 主力" }).click();
    await page.getByText("deepseek-flash", { exact: true }).waitFor();
    assert.equal(modelLookups, 1);
    assert.deepEqual(await page.locator(".earn-model .earn-profit").allTextContents(), ["$90.00", "$10.00"]);
    await page.screenshot({ path: join(directory, "earnings-details.png"), animations: "disabled" });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.screenshot({ path: join(directory, "earnings-mobile.png"), animations: "disabled" });
    assert(await page.locator(".earn-page").evaluate((el) => el.scrollWidth <= el.clientWidth + 1));
    // 日报生成时间精确到秒，第二次刷新时间不变也必须重新读取模型销售额。
    firstModelSales = 251;
    await page.getByRole("button", { name: "刷新收支" }).click();
    await page.locator(".earn-model .earn-profit").filter({ hasText: "$91.00" }).waitFor();
    assert.equal(modelLookups, 2);
    await page.getByRole("tab", { name: /亏损/ }).click();
    assert.equal(await page.locator(".earn-group").count(), 1);
    assert.equal(await page.locator(".earn-profit").innerText(), "-$8.00");
    await page.getByRole("tab", { name: /待核对/ }).click();
    assert.deepEqual(await page.locator(".earn-group .earn-profit").allTextContents(), ["—", "—", "—"]);
    await page.getByRole("tab", { name: /全部/ }).click();
    await page.getByRole("button", { name: "昨天", exact: true }).click();
    await page.getByText("免费测试", { exact: true }).waitFor();
    assert.deepEqual(await figures.allTextContents(), ["$0.00", "$0.00008", "-$0.00008", "—"]);
  } finally {
    await page.setViewportSize(viewport);
    await page.unroute(endpoint);
  }
}
