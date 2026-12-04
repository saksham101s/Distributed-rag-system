import { defineConfig, devices } from "@playwright/test";

// End-to-end tests: a real cluster (3 shard processes + the coordinator serving the built UI, mock LLM) driven
// through Chromium. Build the UI first (`npm run build`); PYTHON points at an interpreter with requirements.txt.
const port = Number(process.env.E2E_PORT ?? 8100);

export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  expect: { timeout: 15_000 },
  fullyParallel: false,
  workers: 1,
  retries: process.env.CI ? 1 : 0,
  reporter: process.env.CI ? [["list"], ["html", { open: "never" }]] : "list",
  use: {
    baseURL: `http://localhost:${port}`,
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
  webServer: {
    command: `bash ../scripts/e2e_stack.sh`,
    url: `http://localhost:${port}/healthz`,
    timeout: 120_000,
    reuseExistingServer: false,
    env: { E2E_PORT: String(port), PYTHON: process.env.PYTHON ?? "python" },
    stdout: "ignore",
    stderr: "pipe",
  },
});
