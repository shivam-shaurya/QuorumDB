import { defineConfig } from "@playwright/test";

// End-to-end tests against a RUNNING gateway (docker compose up), never a mock.
// BASE_URL defaults to the local compose gateway. PW_CHROMIUM may point at an existing Chromium binary;
// otherwise run `npx playwright install chromium` once. DEMO=1 records a video of every test.
export default defineConfig({
  testDir: "e2e",
  timeout: 120_000,
  workers: 1, // tests share one cluster; experiments hold an exclusive lease
  reporter: [["list"]],
  use: {
    baseURL: process.env.BASE_URL ?? "http://127.0.0.1:8080",
    viewport: { width: 1360, height: 900 },
    video: process.env.DEMO ? "on" : "off",
    launchOptions: process.env.PW_CHROMIUM ? { executablePath: process.env.PW_CHROMIUM } : {},
  },
});
