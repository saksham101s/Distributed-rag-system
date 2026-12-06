// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router";
import { App } from "./App";
import { FakeEventSource, jsonResponse, mockFetch } from "./test/helpers";

const status = {
  total_nodes: 3,
  healthy_nodes: 3,
  replication_factor: 2,
  ring_distribution: {},
  nodes: ["shard_0", "shard_1", "shard_2"].map((id) => ({
    shard_id: id,
    address: "x",
    healthy: true,
    vector_count: 1,
    ring_share_pct: 33,
    fault: { mode: "none", latency_ms: 0 },
  })),
  last_repair: {},
  chaos_enabled: false,
};

function authorized(init: RequestInit) {
  return (init.headers as Record<string, string> | undefined)?.authorization === "Bearer good-key";
}

function renderAt(route: string) {
  return render(
    <MemoryRouter initialEntries={[route]}>
      <App />
    </MemoryRouter>,
  );
}

beforeEach(() => {
  localStorage.clear();
  FakeEventSource.instances = [];
  vi.stubGlobal("EventSource", FakeEventSource);
  Element.prototype.scrollIntoView = vi.fn();
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("App", () => {
  it("asks for an API key on 401, then signs in with it", async () => {
    mockFetch({
      "/cluster/status": (_u, init) => (authorized(init) ? jsonResponse(status) : jsonResponse({ detail: "Missing or invalid API key." }, 401)),
      "/documents": (_u, init) => (authorized(init) ? jsonResponse({ total: 0, documents: [], errors: [] }) : jsonResponse({}, 401)),
      "/auth/stream-token": (_u, init) => (authorized(init) ? jsonResponse({ token: "tok-good", expires_at: 0 }) : jsonResponse({}, 401)),
    });
    renderAt("/app/overview");
    const input = await screen.findByLabelText("API key");

    fireEvent.change(input, { target: { value: "bad-key" } });
    fireEvent.click(screen.getByRole("button", { name: /sign in/i }));
    expect(await screen.findByText("That key was rejected.")).toBeTruthy();
    expect(localStorage.getItem("rag.apiKey")).toBeNull();

    fireEvent.change(input, { target: { value: "good-key" } });
    fireEvent.click(screen.getByRole("button", { name: /sign in/i }));
    await screen.findByRole("button", { name: /sign out/i });
    expect(localStorage.getItem("rag.apiKey")).toBe("good-key");
    // The event stream reconnects with a signed stream token, never the API key itself
    await waitFor(() => expect(FakeEventSource.instances[FakeEventSource.instances.length - 1]?.url).toContain("token=tok-good"));
    expect(FakeEventSource.instances.every((s) => !s.url.includes("good-key"))).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: /sign out/i }));
    expect(await screen.findByLabelText("API key")).toBeTruthy();
    expect(localStorage.getItem("rag.apiKey")).toBeNull();
  });

  it("navigates between workspaces from the sidebar", async () => {
    mockFetch({ "/documents": () => jsonResponse({ total: 2, documents: [], errors: [] }) });
    renderAt("/app/overview");
    FakeEventSource.instances[0].emit("cluster_status", status);

    const nav = screen.getByRole("navigation", { name: "Workspaces" });
    const labels = Array.from(nav.querySelectorAll(".nav-group a.nav-item")).map((a) => a.textContent?.replace(/\d+$/, "").trim());
    expect(labels.slice(0, 8)).toEqual(["Overview", "Documents", "Ask", "Cluster", "Guided demo", "Architecture", "Activity", "Settings"]);
    await waitFor(() => expect(within(nav).getByRole("link", { name: /Documents\s*2/ })).toBeTruthy()); // document count

    expect(await screen.findByRole("heading", { level: 1, name: "Overview" })).toBeTruthy();
    fireEvent.click(within(nav).getByRole("link", { name: "Cluster" }));
    expect(await screen.findByRole("heading", { level: 1, name: "Cluster" })).toBeTruthy();
    expect(within(nav).getByRole("link", { name: "Cluster" }).getAttribute("aria-current")).toBe("page");
  });

  it("shows the welcome page at / with links into the console and the demo", () => {
    mockFetch({ "/documents": () => jsonResponse({ total: 0, documents: [], errors: [] }) });
    renderAt("/");
    expect(screen.getByRole("heading", { level: 1 }).textContent).toMatch(/keeps answering when a shard dies/);
    expect(screen.getAllByRole("link", { name: /Run the guided demo/ })[0].getAttribute("href")).toBe("/app/demo");
    expect(screen.getAllByRole("link", { name: "Open the console" })[0].getAttribute("href")).toBe("/app/overview");
  });

  it("sends old #/ask links to the Ask page", async () => {
    mockFetch({ "/documents": () => jsonResponse({ total: 1, documents: [], errors: [] }) });
    renderAt("/#/ask");
    expect(await screen.findByLabelText("Question")).toBeTruthy();
  });
});
