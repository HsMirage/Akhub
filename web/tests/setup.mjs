import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { join } from "node:path";

// 只对测试进程刚创建的临时目录执行首次初始化，走与用户相同的表单。
export async function setupAdmin(page, directory) {
  const token = await readFile(join(directory, "data", "setup-token"), "utf8");
  await page.locator('input[name="setup_token"]').fill(token.trim());
  await page.getByLabel("密码", { exact: true }).fill("review-only-password-123");
  await page.getByRole("button", { name: "创建管理员", exact: true }).click();
  // 手机上首次进入后台时，侧栏尚未展开。
  await page.getByRole("main").locator(".topbar").waitFor();
}

// 独立于被测页面的配置写入，模拟另一位管理员。每次读取当前版本，避免使用通配符覆盖配置。
export function adminWriter(context, base) {
  return async (path, data, method = "POST") => {
    const current = await context.request.get(`${base}/admin/api/settings`);
    const version = current.headers()["x-akhub-config-version"];
    assert(version, "配置响应缺少版本号");
    const response = await context.request.fetch(`${base}/admin/api${path}`, {
      method, headers: { "x-akhub-csrf": "1", "x-akhub-config-version": version }, data,
    });
    assert(response.ok(), `${path} 返回 ${response.status()} ${await response.text()}`);
    return response.status() === 204 ? undefined : response.json();
  };
}
