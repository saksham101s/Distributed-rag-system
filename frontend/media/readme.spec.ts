import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { mkdirSync, readFileSync, rmSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

// README media: screenshots into docs/images/, failover GIF frames into docs/images/.frames/ (frames_to_gif.py assembles them).
const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const OUT = resolve(ROOT, "docs/images");
const FRAMES = resolve(OUT, ".frames");

const corpus = readFileSync(resolve(ROOT, "evaluation/data/mini/corpus.jsonl"), "utf8")
  .trim()
  .split("\n")
  .map((l) => JSON.parse(l) as { _id: string; title: string; text: string });
const queries = readFileSync(resolve(ROOT, "evaluation/data/mini/queries.jsonl"), "utf8")
  .trim()
  .split("\n")
  .map((l) => (JSON.parse(l) as { text: string }).text);

async function healthy(request: APIRequestContext, n = 3) {
  await expect
    .poll(async () => (await (await request.get("/api/v1/cluster/status")).json()).healthy_nodes, { timeout: 30_000 })
    .toBe(n);
}

async function theme(page: Page, scheme: "dark" | "light") {
  await page.emulateMedia({ colorScheme: scheme, reducedMotion: "reduce" });
}

test.describe.configure({ mode: "serial" });

test.beforeAll(async ({ request }) => {
  await healthy(request);
  const documents = corpus.map((d) => ({ doc_id: d._id, text: `${d.title}\n\n${d.text}`, metadata: { title: d.title } }));
  expect((await request.post("/api/v1/documents/ingest/batch", { data: { documents } })).ok()).toBe(true);
  // Traffic for the Overview charts, spread over several 10 s stats buckets (skips q01, which the Ask shot asks fresh)
  const warm = queries.slice(1, 25);
  for (let i = 0; i < warm.length; i++) {
    await request.post("/api/v1/query", { data: { query: warm[i] } });
    if (i % 4 === 3) await new Promise((r) => setTimeout(r, 10_500));
  }
});

test("screenshots", async ({ page }) => {
  await theme(page, "dark");
  await page.goto("/");
  await page.getByRole("button", { name: /Answer anyway/ }).click(); // freeze the ring scene on its key frame
  await page.waitForTimeout(1500);
  await page.screenshot({ path: `${OUT}/welcome-dark.png` });

  await page.goto("/app/overview");
  await page.waitForTimeout(1500);
  await page.screenshot({ path: `${OUT}/overview-dark.png` });

  await page.goto("/app/ask");
  const clear = page.getByRole("button", { name: "Clear conversation" });
  if (await clear.count()) await clear.click();
  await page.getByPlaceholder("Ask a question about your documents").fill("Why did checkout return 503 errors on a Friday evening?");
  await page.getByRole("button", { name: /^Ask$/ }).click();
  await expect(page.getByText(/total \d/).first()).toBeVisible();
  await page.waitForTimeout(600);
  await page.locator(".chat-scroll").evaluate((el) => el.scrollTo(0, 0));
  await page.screenshot({ path: `${OUT}/ask-dark.png` });

  await page.goto("/app/documents");
  await expect(page.getByRole("row").filter({ hasText: "pm-2024-031" })).toBeVisible();
  await page.waitForTimeout(500);
  await page.screenshot({ path: `${OUT}/documents-dark.png` });

  await theme(page, "light");
  await page.goto("/app/cluster");
  await page.waitForTimeout(1200);
  await page.screenshot({ path: `${OUT}/cluster-light.png` });
});

test("guided demo", async ({ page, request }) => {
  await theme(page, "dark");
  await page.goto("/app/demo");
  await page.getByRole("button", { name: "Play all steps" }).click();
  // Autoplay stops before "Clean up"
  await expect(page.getByRole("button", { name: "Delete sample documents" })).toBeVisible({ timeout: 120_000 });
  await expect(page.getByRole("button", { name: "Continue automatically" })).toBeVisible();
  await page.getByRole("button", { name: /Ask while it's down/ }).click(); // reopen the step that tells the story
  await page.waitForTimeout(800);
  await page.screenshot({ path: `${OUT}/demo-dark.png` });
  await page.getByRole("button", { name: /Clean up/ }).click();
  await page.getByRole("button", { name: "Delete sample documents" }).click();
  await healthy(request);
});

test("failover frames", async ({ page, request }) => {
  rmSync(FRAMES, { recursive: true, force: true });
  mkdirSync(FRAMES, { recursive: true });
  await theme(page, "dark");
  await page.setViewportSize({ width: 1280, height: 820 });
  await page.goto("/app/cluster");
  await page.waitForTimeout(1200);
  const area = page.locator(".cluster-grid");
  let n = 0;
  const shoot = async (count: number, gap = 350) => {
    for (let i = 0; i < count; i++) {
      await area.screenshot({ path: `${FRAMES}/${String(n++).padStart(3, "0")}.png` });
      await page.waitForTimeout(gap);
    }
  };
  const row = page.locator("li.shard-row").filter({ hasText: "shard_1" });
  await shoot(4);
  await row.getByRole("button", { name: /Take down/ }).click();
  await shoot(14);
  await row.getByRole("button", { name: /Recover/ }).click();
  await shoot(16);
  await healthy(request);
});
