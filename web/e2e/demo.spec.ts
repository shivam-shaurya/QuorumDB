import { expect, test } from "@playwright/test";

// A paced ~90 s walkthrough recorded as the demo fallback (DEMO=1 records video). Not a correctness test:
// every value on screen comes from the running cluster; the pauses only make it watchable.
test("demo walkthrough (DEMO=1 only)", async ({ page }) => {
  const token = process.env.QUORUMDB_ADMIN_TOKEN;
  test.skip(!process.env.DEMO || !token, "set DEMO=1 and QUORUMDB_ADMIN_TOKEN to record the walkthrough");
  test.setTimeout(240_000);
  const pause = (s: number) => page.waitForTimeout(s * 1000);

  await page.goto("/#/cluster");
  await expect(page.locator(".badge.leader").first()).toBeVisible({ timeout: 15_000 });
  await pause(8);

  await page.goto("/#/commands");
  await page.getByLabel("Key").fill("config:checkout_enabled");
  await page.getByLabel("Value").fill("true");
  await pause(2);
  await page.getByRole("button", { name: "Send" }).click();
  await expect(page.locator(".reply .big")).toHaveText("COMMITTED", { timeout: 15_000 });
  await pause(4);
  await page.getByRole("button", { name: /Retry last request/ }).click(); // same id: same version, no second write
  await pause(5);
  await page.getByLabel("Operation").selectOption("GET");
  await page.getByRole("button", { name: "Send" }).click();
  await pause(5);

  await page.goto("/#/replication");
  await pause(8);
  await page.goto("/#/storage");
  await pause(8);

  await page.goto("/#/experiments");
  await page.getByLabel("Admin token").fill(token!);
  await page.locator("article.scenario", { hasText: "Leader failover" }).getByRole("button", { name: "Run" }).click();
  await expect(page.locator(".runlog h2 .badge")).toHaveText(/PASSED|FAILED|ERROR/, { timeout: 120_000 });
  await page.locator(".runlog").scrollIntoViewIfNeeded();
  await pause(12);

  await page.goto("/#/cluster");
  await pause(10); // events list shows the kill, the election and the restart
  await page.goto("/#/benchmarks");
  await pause(6);
});
