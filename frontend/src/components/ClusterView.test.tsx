// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render as rtlRender, screen, waitFor } from "@testing-library/react";
import { ReactElement } from "react";
import { MemoryRouter } from "react-router";
import { ClusterView } from "./ClusterView";
import { TelemetryStrip } from "./AnswerParts";
import { jsonResponse, mockFetch, telemetry } from "../test/helpers";
import type { ClusterStatus, Telemetry } from "../lib/api";

const render = (ui: ReactElement) => rtlRender(<MemoryRouter>{ui}</MemoryRouter>);

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const node = (shard_id: string, extra = {}) => ({
  shard_id,
  address: `localhost:5005${shard_id.slice(-1)}`,
  healthy: true,
  draining: false,
  vector_count: 10,
  ring_share_pct: 33.3,
  fault: { mode: "none" as const, latency_ms: 0 },
  ...extra,
});

const status: ClusterStatus = {
  total_nodes: 3,
  healthy_nodes: 3,
  replication_factor: 2,
  write_quorum: 1,
  ring_distribution: {},
  nodes: [node("shard_0"), node("shard_1"), node("shard_2", { draining: true })],
  last_repair: { copied: 0, trimmed: 0, tombstoned: 0, errors: [], documents_seen: 0, finished_at: Date.now() / 1000, scope: "incremental", buckets_checked: 3 },
  chaos_enabled: false,
  state_backend: "redis",
  coordinator_id: "coord-a",
  repair_leader: true,
};

describe("ClusterView membership controls", () => {
  it("shows leader, repair scope and draining state", () => {
    render(<ClusterView status={status} events={[]} />);
    expect(screen.getByText("coord-a")).toBeTruthy();
    expect(screen.getByText(/repair leader, state in redis/)).toBeTruthy();
    expect(screen.getByText(/incremental: 3 changed buckets/)).toBeTruthy();
    expect(screen.getAllByText("Draining").length).toBeGreaterThan(0);
  });

  it("drains a shard only after confirmation", async () => {
    const fetch = mockFetch({ "/cluster/nodes/shard_1": () => jsonResponse({ shard_id: "shard_1", removed: true, repair: {} }) });
    render(<ClusterView status={status} events={[]} />);
    fireEvent.click(screen.getAllByRole("button", { name: /Remove/ })[1]);
    expect(fetch).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Drain and remove" }));
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(1));
    expect(fetch.mock.calls[0][0]).toContain("/api/v1/cluster/nodes/shard_1");
    expect(fetch.mock.calls[0][1]?.method).toBe("DELETE");
  });

  it("adds a shard and reports whether it joined", async () => {
    const fetch = mockFetch({
      "/cluster/nodes": () => jsonResponse({ shard_id: "shard_3", address: "localhost:50054", healthy: false }),
    });
    render(<ClusterView status={status} events={[]} />);
    fireEvent.change(screen.getByPlaceholderText("shard_3"), { target: { value: "shard_3" } });
    fireEvent.click(screen.getByRole("button", { name: /Add shard/ }));
    expect(await screen.findByText(/joins the ring once localhost:50054 answers/)).toBeTruthy();
    expect(JSON.parse(String(fetch.mock.calls[0][1]?.body))).toEqual({ shard_id: "shard_3", address: "localhost:50054" });
  });

  it("surfaces repair errors from a failed drain", async () => {
    mockFetch({ "/cluster/nodes/shard_0": () => jsonResponse({ detail: { message: "Drain incomplete: retry." } }, 409) });
    render(<ClusterView status={status} events={[]} />);
    fireEvent.click(screen.getAllByRole("button", { name: /Remove/ })[0]);
    fireEvent.click(screen.getByRole("button", { name: "Drain and remove" }));
    expect(await screen.findByText(/Drain incomplete/)).toBeTruthy();
  });
});

describe("TelemetryStrip stragglers", () => {
  it("marks skipped shards and the re-rank step", () => {
    const t = {
      ...(telemetry as Telemetry),
      retrieval_mode: "hybrid" as const,
      reranked: true,
      stragglers_skipped: ["shard_2"],
      shard_metrics: {
        ...(telemetry as Telemetry).shard_metrics,
        shard_2: { status: "skipped" as const, latency_ms: 60, items_retrieved: 0 },
      },
    };
    render(<TelemetryStrip telemetry={t} cached={false} />);
    expect(screen.getByText("1 straggler skipped")).toBeTruthy();
    expect(screen.getByText(/hybrid \+ rerank/)).toBeTruthy();
    expect(screen.getByText(/skipped after/)).toBeTruthy();
  });
});
