// Typed client for the coordinator REST + SSE API (see docs/ARCHITECTURE.md §3).
import { authHeaders, notifyAuthRequired } from "./auth";

export const API_BASE: string = import.meta.env.VITE_API_BASE ?? "";

export type FaultMode = "none" | "down" | "slow" | "wipe";

export interface NodeStatus {
  shard_id: string;
  address: string;
  healthy: boolean;
  /** Leaving the cluster: out of the ring while repair moves its documents away. */
  draining?: boolean;
  down_since?: number | null;
  vector_count: number;
  ring_share_pct: number;
  fault: { mode: FaultMode; latency_ms: number };
}

export interface RepairSummary {
  copied: number;
  trimmed: number;
  tombstoned: number;
  errors: string[];
  documents_seen: number;
  shards: string[];
  duration_ms: number;
  finished_at: number;
  /** "full" lists every document; "incremental" only digest buckets that changed; "none" = nothing changed. */
  scope?: "full" | "incremental" | "none";
  buckets_checked?: number;
}

export interface ClusterStatus {
  total_nodes: number;
  healthy_nodes: number;
  replication_factor: number;
  /** Virtual nodes per shard on the hash ring (VIRTUAL_NODES). */
  virtual_nodes?: number;
  ring_distribution: Record<string, number>;
  nodes: NodeStatus[];
  last_repair: Partial<RepairSummary>;
  chaos_enabled: boolean;
  write_quorum?: number;
  state_backend?: "redis" | "memory";
  state_degraded?: boolean;
  coordinator_id?: string;
  /** True on the coordinator that holds the repair lease (always true without Redis). */
  repair_leader?: boolean;
}

export interface Source {
  chunk_id: string;
  doc_id: string;
  text: string;
  score: number;
  shard_id: string | null;
  /** Other shards that returned this same chunk (replicas); the merge kept one copy. */
  replica_shards?: string[];
  /** BM25 score when the chunk was also a keyword hit (hybrid retrieval). */
  keyword_score?: number | null;
  /** Reciprocal-rank-fusion score (hybrid retrieval). */
  fused_score?: number | null;
  metadata: Record<string, unknown>;
}

export interface ShardMetric {
  /** "skipped": slow shard dropped because the other shards already covered all its data. */
  status: "success" | "failed" | "skipped";
  latency_ms: number;
  items_retrieved: number;
  error?: string;
}

export interface Telemetry {
  total_scatter_latency_ms: number;
  shards_queried: number;
  shards_successful: number;
  /** Shards registered with the coordinator; more than shards_queried means some were out of the ring. */
  shards_registered?: number;
  candidates_retrieved: number;
  unique_results: number;
  retrieval_mode?: "vector" | "hybrid";
  reranked?: boolean;
  rerank_latency_ms?: number;
  /** Slow shards whose results weren't waited for (their data was covered by replicas). */
  stragglers_skipped?: string[];
  degraded: boolean;
  errors: string[];
  shard_metrics: Record<string, ShardMetric>;
}

export type ReplicationStatus = "ok" | "under_replicated" | "over_replicated";

export interface DocumentEntry {
  doc_id: string;
  doc_version: number;
  ingested_at: number;
  chunk_count: number;
  replication_factor: number;
  metadata: Record<string, unknown>;
  target_shards: string[];
  replicas: { shard_id: string; doc_version: number; stale: boolean }[];
  replication_status: ReplicationStatus;
}

export interface DocumentDetail extends DocumentEntry {
  chunks: { chunk_id: string; chunk_index: number; text: string }[];
  served_by: string;
}

export interface IngestResult {
  doc_id: string;
  doc_version: number;
  chunks_created: number;
  target_shards: string[];
  failed_shards: Record<string, string>;
  status: "success" | "partial";
  characters?: number | null;
}

export interface StatsBucket {
  /** Bucket start, Unix seconds. */
  t: number;
  queries: number;
  errors: number;
  cache_hits: number;
  degraded: number;
  ingests: number;
  p50_ms: number | null;
  p95_ms: number | null;
  /** Average successful search latency per shard in this bucket. */
  shard_ms: Record<string, number>;
}

export interface Stats {
  bucket_seconds: number;
  window_seconds: number;
  series: StatsBucket[];
  totals: {
    queries: number;
    errors: number;
    cache_hits: number;
    degraded: number;
    ingests: number;
    /** Queries per minute over the window. */
    qpm: number;
    cache_hit_rate: number | null;
    p50_ms: number | null;
    p95_ms: number | null;
    shard_avg_ms: Record<string, number>;
  };
}

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

function errorMessage(body: unknown, fallback: string): string {
  const detail = (body as { detail?: unknown } | null)?.detail;
  if (typeof detail === "string") return detail;
  if (Array.isArray(detail)) return detail.map((d) => d?.msg ?? JSON.stringify(d)).join("; ");
  if (detail && typeof detail === "object" && "message" in detail) return String((detail as { message: unknown }).message);
  return fallback;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response;
  try {
    res = await fetch(`${API_BASE}${path}`, { ...init, headers: { ...init?.headers, ...authHeaders() } });
  } catch {
    throw new ApiError(0, "Can't reach the coordinator. Is it running on port 8000?");
  }
  if (res.status === 401) notifyAuthRequired();
  const body = await res.json().catch(() => null);
  if (!res.ok) throw new ApiError(res.status, errorMessage(body, `${res.status} ${res.statusText}`));
  return body as T;
}

const json = (body: unknown): RequestInit & { headers: Record<string, string> } => ({
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify(body),
});

/** URL for the cluster event stream. EventSource can't send headers, so it carries a short-lived signed stream
 * token (from api.streamToken) rather than the API key, which would end up in URLs and access logs. */
export function eventsUrl(token: string): string {
  const base = `${API_BASE}/api/v1/cluster/events`;
  return token ? `${base}?token=${encodeURIComponent(token)}` : base;
}

export const api = {
  status: () => request<ClusterStatus>("/api/v1/cluster/status"),
  stats: () => request<Stats>("/api/v1/stats"),
  streamToken: () => request<{ token: string; expires_at: number | null }>("/api/v1/auth/stream-token", { method: "POST" }),
  repair: () => request<RepairSummary>("/api/v1/cluster/repair", { method: "POST" }),
  documents: () => request<{ total: number; documents: DocumentEntry[]; errors: string[] }>("/api/v1/documents?limit=1000"),
  document: (docId: string) => request<DocumentDetail>(`/api/v1/documents/${encodeURIComponent(docId)}`),
  deleteDocument: (docId: string) =>
    request<{ doc_id: string }>(`/api/v1/documents/${encodeURIComponent(docId)}`, { method: "DELETE" }),
  ingestText: (docId: string, text: string, replicationFactor?: number) =>
    request<IngestResult>("/api/v1/documents/ingest", json({ doc_id: docId, text, replication_factor: replicationFactor })),
  upload: (file: File, replicationFactor?: number) => {
    const form = new FormData();
    form.append("file", file);
    if (replicationFactor) form.append("replication_factor", String(replicationFactor));
    return request<IngestResult>("/api/v1/documents/upload", { method: "POST", body: form });
  },
  addNode: (shardId: string, address: string) =>
    request<{ shard_id: string; address: string; healthy: boolean }>("/api/v1/cluster/nodes", json({ shard_id: shardId, address })),
  removeNode: (shardId: string) =>
    request<{ shard_id: string; removed: boolean; repair: RepairSummary }>(
      `/api/v1/cluster/nodes/${encodeURIComponent(shardId)}`,
      { method: "DELETE" },
    ),
  setFault: (shardId: string, mode: FaultMode, latencyMs = 0) =>
    request<{ mode: FaultMode }>(`/api/v1/chaos/shards/${encodeURIComponent(shardId)}`, json({ mode, latency_ms: latencyMs })),
};

// ---------- Server-Sent Events ----------

export interface SseMessage {
  event: string;
  data: string;
  id?: string;
}

/** Incremental SSE parser: feed it text chunks, it returns the complete messages seen so far. */
export function createSseParser() {
  let buffer = "";
  return (chunk: string): SseMessage[] => {
    buffer += chunk.replace(/\r\n?/g, "\n");
    const frames = buffer.split("\n\n");
    buffer = frames.pop() ?? "";
    const out: SseMessage[] = [];
    for (const frame of frames) {
      let event = "message";
      let id: string | undefined;
      const data: string[] = [];
      for (const line of frame.split("\n")) {
        if (!line || line.startsWith(":")) continue;
        const colon = line.indexOf(":");
        const field = colon === -1 ? line : line.slice(0, colon);
        const value = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
        if (field === "event") event = value;
        else if (field === "data") data.push(value);
        else if (field === "id") id = value;
      }
      if (data.length) out.push({ event, data: data.join("\n"), id });
    }
    return out;
  };
}

export interface StreamHandlers {
  onRetrieval: (payload: { sources: Source[]; telemetry: Telemetry; cached: boolean }) => void;
  onToken: (text: string) => void;
  onReset: () => void;
  onDone: (payload: { provider_used: string; model_name: string; latency_ms: number; cached: boolean }) => void;
  onError: (message: string) => void;
}

/** POSTs a query to /query/stream and dispatches its SSE events. EventSource can't POST, so this reads the body stream. */
export type RetrievalMode = "vector" | "hybrid";

export interface QueryOptions {
  /** Omitted = the coordinator's RETRIEVAL_MODE. */
  mode?: RetrievalMode;
  /** Omitted = re-rank whenever the coordinator has RERANK_MODEL set. */
  rerank?: boolean;
}

export async function streamQuery(
  query: string,
  topK: number,
  handlers: StreamHandlers,
  signal: AbortSignal,
  options: QueryOptions = {},
) {
  let res: Response;
  try {
    const init = json({ query, top_k: topK, ...options });
    res = await fetch(`${API_BASE}/api/v1/query/stream`, { ...init, headers: { ...init.headers, ...authHeaders() }, signal });
  } catch (e) {
    if (signal.aborted) return;
    handlers.onError("Can't reach the coordinator. Is it running on port 8000?");
    return;
  }
  if (!res.ok || !res.body) {
    if (res.status === 401) notifyAuthRequired();
    const body = await res.json().catch(() => null);
    handlers.onError(errorMessage(body, `${res.status} ${res.statusText}`));
    return;
  }

  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
  const parse = createSseParser();
  let finished = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      for (const msg of parse(value)) {
        const data = JSON.parse(msg.data);
        if (msg.event === "retrieval") handlers.onRetrieval(data);
        else if (msg.event === "token") handlers.onToken(data.text);
        else if (msg.event === "reset") handlers.onReset();
        else if (msg.event === "done") {
          finished = true;
          handlers.onDone(data);
        } else if (msg.event === "error") {
          finished = true;
          handlers.onError(data.message);
        }
      }
    }
  } catch (e) {
    if (signal.aborted) return;
    handlers.onError(e instanceof Error ? e.message : String(e));
    return;
  }
  if (!finished && !signal.aborted) handlers.onError("The stream ended before the answer finished.");
}
