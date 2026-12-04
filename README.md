# Distributed RAG System

[![CI](https://github.com/saksham101s/Distributed-rag-system/actions/workflows/ci.yml/badge.svg)](https://github.com/saksham101s/Distributed-rag-system/actions/workflows/ci.yml)

A sharded, replicated, self-healing **retrieval-augmented generation** backend, built from the primitives real vector
databases use: a consistent-hash ring, gRPC scatter-gather, replica repair with versioned writes, hybrid retrieval, and a
measured retrieval-quality benchmark. Python (FastAPI, gRPC asyncio, FAISS), Redis, a React UI, and OpenTelemetry, Prometheus,
Grafana and Jaeger for observability.

**Highlights**

- **Hybrid retrieval + re-ranking, measured.** Each shard keeps a FAISS index and a BM25 index; the coordinator fuses them with
  reciprocal rank fusion and can re-rank with a cross-encoder. On BEIR **SciFact**, nDCG@10 goes from **0.675 → 0.713**
  (see [Results](#results)).
- **Survives shard failure mid-query.** Every document lives on N=2 shards. A chaos test SIGKILLs a shard during a burst
  of 55 queries: every query is answered from replicas, and repair restores exact ring placement when the shard returns.
- **Tail-tolerant reads.** Once the shards that answered hold a replica of every ring range, the coordinator stops waiting
  for stragglers: a shard slowed by 1 s no longer slows queries.
- **Incremental anti-entropy repair.** Shards publish per-bucket digests of `(doc_id, version)`; repair only lists buckets
  whose digest changed, and does nothing at all when the cluster is quiet.
- **Durable and elastic.** Shards snapshot to disk and reload on restart; shards can be added or drained at runtime;
  several coordinators can share one Redis, with a lease electing the one that runs repair.
- **Answers cite their sources.** The LLM (Claude, Gemini, or an offline mock) is asked to cite `[Source N]`, and the API returns which
  chunks were cited.

---

## Architecture

```mermaid
flowchart LR
  UI["React UI<br/>(chat, documents, cluster)"] -- "REST + SSE" --> C
  subgraph C["Coordinator (FastAPI) ×N"]
    direction TB
    R["Consistent-hash ring<br/>100 vnodes / shard"]
    SG["Scatter-gather<br/>merge · RRF · re-rank"]
    REP["Heartbeat + digest repair<br/>(leader only)"]
  end
  C <-- "cache, tombstones,<br/>registry, leader lease" --> Redis[(Redis)]
  C -- "gRPC" --> S0 & S1 & S2
  subgraph S0["Shard 0"]
    F0["FAISS (flat / HNSW)<br/>+ BM25"] --- D0[(snapshot)]
  end
  subgraph S1["Shard 1"]
    F1["FAISS + BM25"] --- D1[(snapshot)]
  end
  subgraph S2["Shard 2"]
    F2["FAISS + BM25"] --- D2[(snapshot)]
  end
  C -. "OTLP traces" .-> J[Jaeger]
  S0 & S1 & S2 -. "OTLP" .-> J
  P[Prometheus] -- "/metrics" --> C
  G[Grafana] --> P & J
```

**Write path.** `doc_id` is hashed onto the ring; the document's chunks go to its `rf` (default 2) clockwise shards with a
coordinator-assigned version. Shards reject older versions, so re-ingesting is an upsert and stale replicas can never
overwrite new data. A configurable write quorum `W` decides success; the repair loop fills in the rest.

**Read path.** Semantic queries aren't keyed by `doc_id`, so they go to every healthy shard. Each shard returns its top
vector hits and (in hybrid mode) its top BM25 hits. The coordinator drops hits from stale versions, de-duplicates
replicas, fuses the two ranked lists with RRF, optionally re-ranks with a cross-encoder, and streams the LLM's cited
answer back over SSE.

**Repair.** Heartbeats every 2s move shards in and out of the ring. Repair copies missing replicas from a fresh holder and
trims copies the ring no longer assigns, guarded by versions so it is safe even if two coordinators run it at once.

The full file map, APIs, protos and data flows are in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

---

## Results

All numbers come from `python -m evaluation.run_eval` (the real coordinator and 3 in-process gRPC shards, rf=2) and
`python -m evaluation.summarize`, on a 12-core laptop CPU, with no GPU. Raw results are in [`evaluation/results/`](evaluation/results).

### Retrieval quality: BEIR SciFact (5,183 docs, 300 queries)

| retrieval | chunking | Recall@10 | MRR@10 | nDCG@10 | p50 retrieval |
|---|---|---|---|---|---|
| vector (MiniLM-L6) | fixed 500/50 | 0.815 | 0.633 | 0.675 | 11 ms |
| hybrid (vector + BM25, RRF) | fixed | 0.810 | 0.647 | 0.679 | 14 ms |
| hybrid | **sentence-aware** | 0.830 | 0.658 | 0.694 | 28 ms |
| vector + cross-encoder re-rank | fixed | 0.836 | **0.679** | **0.713** | 845 ms |
| hybrid + re-rank | fixed | **0.841** | **0.679** | 0.712 | 868 ms |
| hybrid, **HNSW** index | sentence | 0.830 | 0.657 | 0.693 | 19 ms |

- The vector baseline (0.675) is in line with the published MiniLM-L6 SciFact score (about 0.645), which suggests the benchmark harness is measuring correctly.
- Hybrid helps most with sentence-aware chunking (+0.015 nDCG). The cross-encoder is the largest single gain (+0.038), at
  roughly 0.8 s per query on CPU in this harness, so it's opt-in (`RERANK_MODEL`).
- Hybrid used to cost ~65 ms p50. Profiling showed BM25 itself took under 1 ms; the time went to FAISS's OpenMP thread
  pool spinning against the gRPC and BM25 threads. `FAISS_THREADS=1` (plus a vectorized BM25) brought it to 14-28 ms.
- HNSW gives the same quality as exact search on this corpus.
- A handwritten 22-doc / 46-query set (`evaluation/data/mini`, split into `keyword` and `paraphrase` questions) runs in CI as a
  regression gate. Hybrid + re-rank reaches nDCG@10 1.000 on it.

### Approximate search: exact vs HNSW (200k vectors, one shard, 1 thread)

| index | efSearch | p50 | recall@10 vs exact |
|---|---|---|---|
| flat (exact) | – | 13.1 ms | 1.000 |
| HNSW (M=32) | 16 | 0.05 ms | 0.994 |
| HNSW | 64 (default) | 0.13 ms | 1.000 |

The vectors here are real MiniLM embeddings plus small noise, so this is an easy case for HNSW. The SciFact row above is the
real-data check. HNSW deletes are soft and the graph is compacted at 20% dead entries and before every snapshot.

### Fault tolerance

- Every acked write is fsynced to the shard's write-ahead log before it's applied. The chaos test SIGKILLs a shard right
  after an acked write, with no snapshot taken, and the document is there after restart.
- `tests/chaos/chaos_test.py`: SIGKILL one of 3 shard processes during a 55-query burst. All 55 are answered (from
  replicas), repair re-creates the missing copies, and after the restart repair trims them so placement matches the ring.
- Tail-tolerant reads: with one shard slowed by 1 s, scatter latency stays under 500 ms and every document is still found
  (`test_slow_shard_is_skipped_once_replicas_cover_the_ring`).

---

## Quickstart

```bash
python -m venv .venv && . .venv/bin/activate
pip install --extra-index-url https://download.pytorch.org/whl/cpu torch -r requirements.txt

# 3 shards (snapshots in data/shards) + the coordinator; CHAOS_ENABLED turns on the failure buttons in the UI
export CHAOS_ENABLED=true
for i in 0 1 2; do python shard_node/shard_service.py --shard-id shard_$i --port 5005$((i+1)) --snapshot-dir data/shards & done
python coordinator/coordinator_service.py          # http://localhost:8000 (serves the UI once it's built)

(cd frontend && npm install && npm run build)      # or `npm run dev` for :5173 with hot reload
python scripts/seed_documents.py                   # a few sample documents
```

Or run everything in containers: `docker compose up --build`. This starts the coordinator (UI on **:8000**), 3 shards with volumes, Redis, Prometheus
(:9090), **Grafana** (:3000, dashboard provisioned) and **Jaeger** (:16686, a trace per query that spans the coordinator and
every shard).
`docker compose --profile ha up --build` adds a second coordinator and an nginx load balancer on **:8080**; CI starts this
stack and runs `scripts/compose_smoke.py` against it.

To use a real LLM, set `LLM_PROVIDER=claude` with `ANTHROPIC_API_KEY`, or `LLM_PROVIDER=gemini` with `GEMINI_API_KEY`. Without
either, a mock answers from the top sources (with citations), so the whole UI works offline.

### The UI

- **Ask**: answers stream token by token. Citation chips jump to their source card, and cited sources are marked. Source cards show
  the shard that served each chunk, its replicas, and whether it was a keyword match. Per-query telemetry shows per-shard
  latency, skipped stragglers, retrieval mode and re-ranking. Hybrid and vector search can be switched per question.
- **Documents**: upload `.txt`/`.md`/`.pdf`/`.docx`/`.html`, or paste text. The catalog shows each document's version, chunks, replica placement and replication health.
- **Cluster**: hash-ring share, shard health and vector counts, live event feed (SSE), coordinator / repair-leader status,
  last repair scope, **add a shard** or **drain and remove** one, run repair, and, with `CHAOS_ENABLED`, take a shard
  down, slow it, or wipe it and watch failover and repair happen.

### Key settings

| Variable | Default | |
|---|---|---|
| `REPLICATION_FACTOR` / `WRITE_QUORUM` | `2` / `1` | Copies per document / acks required |
| `RETRIEVAL_MODE` | `hybrid` | or `vector` (per request: `mode`) |
| `RERANK_MODEL` | _(off)_ | e.g. `cross-encoder/ms-marco-MiniLM-L-6-v2` |
| `CHUNK_STRATEGY` | `sentence` | or `fixed` |
| `INDEX_TYPE` | `flat` | or `hnsw` (shards; snapshots convert on load) |
| `STRAGGLER_GRACE_MS` | `50` | how long to wait for stragglers once replicas cover the ring (negative = always wait) |
| `SNAPSHOT_DIR` | _(off)_ | shard snapshot directory |
| `API_KEYS` (`key:reader,key2:admin`), `CORS_ORIGINS`, `RATE_LIMIT_PER_MINUTE`, `MAX_REQUEST_MB` | off / same-origin / off / 2 | API hardening (roles, shared rate limit) |
| `WAL_ENABLED` / `WAL_FSYNC` | `true` / `true` | shard write-ahead log (needs `SNAPSHOT_DIR`) |
| `TRACING_EXPORTER` | `none` | `console` or `otlp` (`OTEL_EXPORTER_OTLP_ENDPOINT`) |

Every setting is listed in [`docs/ARCHITECTURE.md` §6](docs/ARCHITECTURE.md#6-config--observability).

---

## API

| Method & path | |
|---|---|
| `POST /api/v1/documents/ingest` · `…/ingest/batch` · `…/upload` | Ingest text, up to 100 docs, or a file (`replication_factor`, `write_quorum`) |
| `GET /api/v1/documents` · `GET/DELETE /api/v1/documents/{id}` | Catalog with replica placement; chunks; delete everywhere |
| `POST /api/v1/query` · `POST /api/v1/query/stream` | Answer, sources, `citations` and per-shard telemetry (stream: SSE `retrieval` → `token`… → `done`) |
| `GET /api/v1/cluster/status` · `GET /api/v1/cluster/events` | Topology, health, leader, last repair; live SSE event feed |
| `POST /api/v1/cluster/nodes` · `DELETE /api/v1/cluster/nodes/{id}` | Add a shard at runtime; drain and remove one |
| `POST /api/v1/cluster/repair` | Run a repair pass now |
| `POST /api/v1/chaos/shards/{id}` | Dev-only fault injection: `down` (closes the shard's port), `slow`, `wipe`, `none` |
| `POST /api/v1/auth/stream-token` · `GET /healthz` | Short-lived token for the event stream; load-balancer health |

```bash
curl -N -X POST localhost:8000/api/v1/query/stream -H 'content-type: application/json' \
     -d '{"query": "what does error TLS-HANDSHAKE-42 mean?", "mode": "hybrid"}'
```

---

## Tests and benchmarks

```bash
python -m pytest tests/unit tests/integration          # 107 tests: ring, stores, WAL, repair, quorum, multi-coordinator, auth, API
python tests/chaos/chaos_test.py                        # real shard processes: SIGKILL during queries, crash after ack
(cd frontend && npm test)                               # 21 component tests (vitest + Testing Library)
(cd frontend && npm run build && npx playwright test)    # browser e2e against a real cluster (PYTHON=path/to/venv/python)
python -m evaluation.run_eval --dataset scifact --mode hybrid-rerank   # downloads SciFact on first run
python -m evaluation.ann_benchmark --size 200000
locust -f tests/load/locustfile.py --host=http://localhost:8000
```

CI (GitHub Actions) runs the Python suite, the chaos test, the mini benchmark (posted to the job summary), Playwright in
Chromium, the frontend typecheck/tests/build, and brings up the full compose stack (2 coordinators + LB) for a smoke test.

---

## Design decisions and trade-offs

- **AP over CP for reads.** A semantic query can't be routed by key, so it's broadcast. Replicas make any single shard
  optional, versions let the merge discard stale copies, and degraded answers are never cached.
- **Last-writer-wins by a shared version counter.** Versions come from a Redis WATCH/MULTI counter (max of wall clock and
  last + 1), so every coordinator agrees on the order without trusting clocks. (Lua was avoided: its numbers are doubles.)
- **WAL instead of shorter snapshot intervals.** A CRC-framed log fsynced per write makes acks durable; snapshots just
  bound replay time and rotate the log.
- **Rank fusion, not score fusion.** BM25 scores depend on each shard's local term statistics and aren't comparable across
  shards or with cosine similarity; RRF only uses ranks.
- **Digests instead of full listings.** XOR digests per hash bucket are order-independent and cheap to compute. The
  baseline is taken at the *start* of a clean pass, so changes made during the pass are always re-checked. A full pass still
  runs on membership changes and every 10th pass.
- **Skipping stragglers only when it's provably safe.** Only after a clean repair, with no repair pending, and only once the
  responders intersect every replica set of the ring.
- **Leader lease instead of consensus.** Only background repair needs a single owner, and repair is idempotent, so a Redis
  lease (`SET NX PX`) is enough. A brief overlap of two leaders is harmless.

Known limits are tracked in [`docs/KNOWN_ISSUES.md`](docs/KNOWN_ISSUES.md): no OCR for scanned PDFs, full-rewrite
snapshots, CPU-bound embedding and re-ranking, per-shard BM25 statistics, and per-coordinator views of shard health.
