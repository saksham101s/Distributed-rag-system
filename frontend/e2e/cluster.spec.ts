import { expect, test, type APIRequestContext, type Page } from "@playwright/test";

const DOC_TEXT =
  "Error TLS-HANDSHAKE-42 means the client and the server share no cipher suite. " +
  "Fix it by enabling TLS 1.3 on the load balancer and restarting the proxy.";

async function waitForShards(request: APIRequestContext, healthy = 3) {
  await expect
    .poll(async () => (await (await request.get("/api/v1/cluster/status")).json()).healthy_nodes, { timeout: 30_000 })
    .toBe(healthy);
}

async function openTab(page: Page, name: "Ask" | "Documents" | "Cluster") {
  await page.getByRole("navigation", { name: "Workspaces" }).getByRole("link", { name: new RegExp(`^${name}`) }).click();
}

test.beforeEach(async ({ request }) => {
  await waitForShards(request);
});

// Leave every shard healthy for the next test, even if this one failed halfway
test.afterEach(async ({ request }) => {
  for (const shard of ["shard_0", "shard_1", "shard_2"]) {
    await request.post(`/api/v1/chaos/shards/${shard}`, { data: { mode: "none" } });
  }
});

test("paste a document, see it replicated, ask about it and get a cited answer", async ({ page }) => {
  await page.goto("/app/overview");
  await openTab(page, "Documents");
  await page.getByRole("tab", { name: "Paste text" }).click();
  await page.getByPlaceholder("e.g. raft-notes").fill("tls-runbook");
  await page.getByPlaceholder("Paste the document text…").fill(DOC_TEXT);
  await page.getByRole("button", { name: /^Ingest/ }).click();

  const row = page.getByRole("row").filter({ hasText: "tls-runbook" });
  await expect(row).toBeVisible();
  await expect(row.getByText("Replicated")).toBeVisible();

  await openTab(page, "Ask");
  await page.getByPlaceholder("Ask a question about your documents").fill("What does TLS-HANDSHAKE-42 mean?");
  await page.getByRole("button", { name: /^Ask$/ }).click();

  // Streamed mock answer, a clickable [Source N] citation, and the source card marked as cited
  await expect(page.getByText(/Mock answer/)).toBeVisible();
  await expect(page.locator("button.citation").first()).toBeVisible();
  await expect(page.getByText("tls-runbook").first()).toBeVisible();
  await expect(page.getByText("cited").first()).toBeVisible();
});

test("take a shard down, keep answering from replicas, then recover it", async ({ page, request }) => {
  await request.post("/api/v1/documents/ingest", { data: { doc_id: "raft-notes", text: "Raft elects a leader and replicates its log." } });
  await page.goto("/app/cluster");
  const card = page.locator("li.shard-row").filter({ hasText: "shard_1" });
  await card.getByRole("button", { name: /Take down/ }).click();
  await expect(card.getByText("Down", { exact: true })).toBeVisible();
  await expect(page.getByText("shard_1 stopped responding and left the ring").filter({ visible: true }).first()).toBeVisible();

  // Every document still has a live replica: the answer comes back (degraded is fine)
  const answer = await (await request.post("/api/v1/query", { data: { query: "How does Raft elect a leader?" } })).json();
  expect(answer.sources.map((s: { doc_id: string }) => s.doc_id)).toContain("raft-notes");

  await card.getByRole("button", { name: /Recover/ }).click();
  await expect(card.getByText("Healthy", { exact: true })).toBeVisible();
  await expect(page.getByText("shard_1 is back in the ring").filter({ visible: true }).first()).toBeVisible();
});

test("the cluster view shows the coordinator and the add-shard form validates input", async ({ page }) => {
  await page.goto("/app/cluster");
  await expect(page.getByText("repair leader")).toBeVisible();
  await page.getByPlaceholder("shard_3").fill("shard_9");
  await page.getByPlaceholder("host:port").fill("127.0.0.1:59999"); // nothing listens there
  await page.getByRole("button", { name: /Add shard/ }).click();
  await expect(page.getByText("shard_9 registered; it joins the ring once 127.0.0.1:59999 answers")).toBeVisible();
  const card = page.locator("li.shard-row").filter({ hasText: "shard_9" });
  await card.getByRole("button", { name: /Remove/ }).click();
  await card.getByRole("button", { name: "Drain and remove" }).click();
  await expect(card).toHaveCount(0);
});

test("the welcome page leads into the guided demo and the console", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1 })).toContainText("keeps answering when a shard dies");
  await page.getByRole("link", { name: /Run the guided demo/ }).first().click();
  await expect(page).toHaveURL(/\/app\/demo$/);
  await expect(page.getByRole("heading", { level: 1, name: "Guided demo" })).toBeVisible();
  // Deep links survive a reload (the coordinator serves index.html for client routes)
  await page.goto("/app/activity");
  await expect(page.getByRole("heading", { level: 1, name: "Activity" })).toBeVisible();
});
