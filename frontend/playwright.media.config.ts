import { defineConfig, devices } from "@playwright/test";
import base from "./playwright.config";

// Records the README screenshots and failover GIF frames from a real 3-shard cluster (same stack as the e2e tests).
//   npm run build && PYTHON=... npm run media && python3 ../scripts/frames_to_gif.py
export default defineConfig({
  ...base,
  testDir: "media",
  timeout: 240_000,
  retries: 0,
  reporter: "list",
  use: { ...base.use, ...devices["Desktop Chrome"], viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 },
  projects: undefined,
});
