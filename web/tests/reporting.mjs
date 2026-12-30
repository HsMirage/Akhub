import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { join } from "node:path";

// 在临时实例上核对实际导出，再对同一份成本数据模拟月报先发后到。
export async function checkReporting(page, base, directory) {
  let saved = false;
  for (let i = 0; i < 50; i++) {
    const r = await page.request.get(`${base}/admin/api/requests?limit=10`);
    if ((await r.json()).data.some((row) => row.logical_model === "review-model" && !row.error_code)) {
      saved = true;
      break;
    }
    await new Promise((done) => setTimeout(done, 100));
  }
  assert(saved, "等待请求记录入库超时");
  await page.goto(`${base}/admin#/requests`);
  const download = page.waitForEvent("download");
  await page.getByRole("button", { name: "导出当前页" }).click();
  const csv = await readFile(await (await download).path(), "utf8");
  assert(csv.includes("开始时间 (UTC)") && csv.includes("首次投递账号") && csv.includes("最后尝试结果"));
  assert(csv.includes('"review-model"') && csv.includes('"ok"'));
  assert(csv.includes('"目标尝试次数","档位重发次数","上游状态码"'));
  assert(csv.includes('"1","0","200","ok"'), "正常请求只尝试一个目标且没有档位重发");

  const monthly = /\/admin\/api\/cost\?period=month$/;
  let resume;
  const pause = new Promise((resolve) => { resume = resolve; });
  let finish;
  const finished = new Promise((resolve) => { finish = resolve; });
  await page.route(monthly, async (route) => {
    try {
      const original = await route.fetch();
      const body = await original.json();
      await pause;
      await route.fulfill({ json: { ...body, models: [] } });
    } finally {
      finish();
    }
  });
  await page.goto(`${base}/admin#/cost`);
  const name = page.locator(".cost-model-name").filter({ hasText: "review-model" }).first();
  await name.waitFor();
  const opening = page.waitForRequest(monthly);
  await page.getByRole("tab", { name: "本月 (UTC)" }).click();
  await opening;
  await name.waitFor({ state: "hidden" });
  await page.getByRole("tab", { name: "近 24 小时" }).click();
  await name.waitFor();
  resume();
  await finished;
  await page.unroute(monthly);
  await page.screenshot({ path: join(directory, "cost-current.png"), fullPage: true, animations: "disabled" });
  assert(await name.isVisible(), "迟到的月报不能替换当前的日统计");
  assert((await page.locator(".section-desc").first().innerText()).includes("UTC"));
  assert.equal(await page.getByRole("alert").count(), 0);
}
