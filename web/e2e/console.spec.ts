import { expect, test } from "@playwright/test";

test("cluster page shows three nodes, each with its own report, and a reported leader", async ({ page }) => {
  await page.goto("/#/cluster");
  await expect(page.locator("article.card.node")).toHaveCount(3);
  await expect(page.locator(".badge.leader").first()).toBeVisible({ timeout: 15_000 });
  await expect(page.getByText(/observed \d+ ms ago/).first()).toBeVisible();
});

test("a PUT commits and a retry with the same request id returns the same version", async ({ page }) => {
  await page.goto("/#/commands");
  await page.getByLabel("Key").fill(`e2e:${Date.now()}`);
  await page.getByLabel("Value").fill("on");
  await page.getByRole("button", { name: "Send" }).click();
  const result = page.locator(".reply code");
  await expect(page.locator(".reply .big")).toHaveText("COMMITTED", { timeout: 15_000 });
  await expect(result).toContainText("WRITTEN version=");
  const first = await result.textContent();
  await page.getByRole("button", { name: /Retry last request/ }).click();
  await expect(page.locator("table.table tbody tr")).toHaveCount(2, { timeout: 15_000 });
  await expect(result).toHaveText(first!); // dedup: the original result, not a second write
  const rows = page.locator("table.table tbody tr td:first-child");
  await expect(rows.nth(0)).toHaveText((await rows.nth(1).textContent())!); // same clientId/requestId
});

test("replication and storage pages show live per-node data", async ({ page }) => {
  await page.goto("/#/replication");
  await expect(page.getByText(/commit \d+ · applied \d+ · last \d+/).first()).toBeVisible({ timeout: 15_000 });
  await page.goto("/#/storage");
  await expect(page.getByText("fsyncs (raft.log)")).toBeVisible();
});

test("an experiment runs from the console and reports observed steps", async ({ page }) => {
  const token = process.env.QUORUMDB_ADMIN_TOKEN;
  test.skip(!token, "set QUORUMDB_ADMIN_TOKEN (the cluster's token) to run experiments");
  await page.goto("/#/experiments");
  await page.getByLabel("Admin token").fill(token!);
  const card = page.locator("article.scenario", { hasText: "Concurrent CAS" });
  await card.getByRole("button", { name: "Run" }).click();
  await expect(page.locator(".runlog h2 .badge")).toHaveText("PASSED", { timeout: 90_000 });
  await expect(page.locator(".runlog")).toContainText("1 Written, 7 CasMismatch");
});
