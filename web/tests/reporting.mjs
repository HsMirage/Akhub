import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { join } from "node:path";

// 导出器对每个单元都加双引号。逐列验收，允许单元内的逗号、双引号与换行。
function readExport(text) {
  const csv = text.replace(/^\uFEFF/, "");
  const rows = [];
  let offset = 0;
  let row = [];
  for (const m of csv.matchAll(/"((?:[^"]|"")*)"(,|\r\n|$)/g)) {
    assert.equal(m.index, offset, "不符合预期的 CSV 单元格");
    offset += m[0].length;
    row.push(m[1].replaceAll('""', '"'));
    if (m[2] !== ",") {
      rows.push(row);
      row = [];
    }
  }
  assert.equal(offset, csv.length);
  assert.equal(row.length, 0);
  const [header, ...records] = rows;
  assert(header && records.length, "导出应包含表头和数据");
  assert.equal(new Set(header).size, header.length);
  return records.map((cells) => {
    assert.equal(cells.length, header.length, "数据行与表头列数不同");
    return Object.fromEntries(header.map((key, i) => [key, cells[i]]));
  });
}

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
  const row = readExport(csv).find((r) => r["下游模型名"] === "review-model");
  assert(row, "导出中缺少本次测试请求");
  assert.match(row["开始时间 (UTC)"], /T\d\d:\d\d:\d\d\.\d{3}Z$/);
  assert.equal(row["接口"], "chat_completions");
  assert.equal(row["上游账号"], "验收账号");
  assert.equal(row["首次投递账号"], "验收账号");
  assert.equal(row["目标尝试次数"], "1");
  assert.equal(row["档位重发次数"], "0");
  assert.equal(row["上游状态码"], "200");
  assert.equal(row["最后尝试结果"], "ok");

  const monthly = /\/admin\/api\/cost\?period=month$/;
  let resume;
  const pause = new Promise((resolve) => { resume = resolve; });
  let finish;
  const finished = new Promise((resolve) => { finish = resolve; });
  let monthLoads = 0;
  await page.route(monthly, async (route) => {
    monthLoads++;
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
  try {
    await page.getByText(/正在汇总本月用量/).waitFor();
    const overview = page.waitForResponse(/\/admin\/api\/overview(?:\?.*)?$/);
    await page.getByRole("button", { name: "刷新数据", exact: true }).click();
    assert((await overview).ok());
    await page.locator('button[aria-label="刷新数据"]:enabled').waitFor();
    const updated = page.waitForResponse(/\/admin\/api\/cost\?period=day$/);
    await page.getByRole("tab", { name: "近 24 小时" }).click();
    const daily = await updated;
    assert.equal(daily.status(), 200);
    assert.equal(await daily.finished(), null);
    await page.locator('button[title="刷新成本数据"]:enabled').waitFor();
    await name.waitFor();
  } finally {
    resume();
  }
  await finished;
  await page.unroute(monthly);
  assert.equal(monthLoads, 1, "全局刷新应保留仍在进行的月报查询");
  await page.screenshot({ path: join(directory, "cost-current.png"), fullPage: true, animations: "disabled" });
  assert(await name.isVisible(), "迟到的月报不能替换当前的日统计");
  assert((await page.locator(".section-desc").first().innerText()).includes("UTC"));
  assert.equal(await page.getByRole("alert").count(), 0);
}
