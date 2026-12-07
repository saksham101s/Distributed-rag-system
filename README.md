<div align="center">

# Distributed RAG

**A sharded, replicated, self-healing RAG backend that keeps answering when a shard dies mid-query.**

[![CI](https://github.com/saksham101s/Distributed-rag-system/actions/workflows/ci.yml/badge.svg)](https://github.com/saksham101s/Distributed-rag-system/actions/workflows/ci.yml)
![License](https://img.shields.io/badge/license-MIT-C2410C)
![Tests](https://img.shields.io/badge/tests-114%20py%20%2B%2026%20ui-1F7A5C)
![SciFact nDCG@10](https://img.shields.io/badge/SciFact%20nDCG%4010-0.713-1F7A5C)
![Python](https://img.shields.io/badge/Python-3.12-1A1D23)
![gRPC](https://img.shields.io/badge/gRPC-asyncio-1A1D23)

[**Live site**](https://distributed-rag.onrender.com) · [**Try the demo**](https://distributed-rag.onrender.com/app/demo) (no sign-in; wakes in ~1 min if idle) · [How a query works](#how-a-query-works) · [Does it work?](#does-it-work) · [Self-hosting](#running-it-yourself)

<img src="./docs/images/failover.gif" width="720" alt="The Cluster view: shard_1 is taken down and leaves the hash ring, repair copies its documents to the surviving shards, then shard_1 recovers, rejoins the ring and repair trims the extra copies" />

<sub>A shard is taken down from the UI: it leaves the ring, repair re-copies its replicas, it comes back and repair trims them again. Recorded from a real 3-shard cluster.</sub>

</div>

---

## Why

Most RAG demos keep every vector in one process. That's fine until the index
outgrows a machine, or the machine goes away in the middle of a question.

This project builds the retrieval layer the way real vector databases do:
documents are spread over shards with a consistent-hash ring, every document
lives on two shards, queries fan out over gRPC and are merged at a
coordinator, and a repair loop puts things back when a shard dies or returns.
On top of that sits a hybrid retriever (FAISS + BM25, fused with RRF, optional
cross-encoder re-rank), measured on a public benchmark, and an LLM that has to
cite its sources.

## How a query works

```mermaid
flowchart LR
  UI["React UI<br/>(console, guided demo)"] -- "REST + SSE" --> C
  subgraph C["Coordinator (FastAPI) ×N"]
    direction TB
    R["Consistent-hash ring<br/>100 vnodes / shard"]
    SG["Scatter-gather<br/>merge · RRF · re-rank"]
    REP["Heartbeat + digest repair<br/>(leader only)"]
  end
  C <-- "cache, tombstones,<br/>registry, leader lease" --> Redis[(Redis)]
  C -- "gRPC" --> S0 & S1 & S2
  subgraph S0["Shard 0"]
    F0["FAISS (flat / HNSW)<br/>+ BM25"] --- D0[(WAL + snapshot)]
  end
  subgraph S1["Shard 1"]
    F1["FAISS + BM25"] --- D1[(WAL + snapshot)]
  end
  subgraph S2["Shard 2"]
    F2["FAISS + BM25"] --- D2[(WAL + snapshot)]
  end
  C -. "OTLP traces" .-> J[Jaeger]
  S0 & S1 & S2 -. "OTLP" .-> J
  P[Prometheus] -- "/metrics" --> C
  G[Grafana] --> P & J
```

1. **Write** — `doc_id` is hashed onto the ring and its chunks go to the next
   `rf` (default 2) shards clockwise, with a version from a shared Redis
   counter. Shards reject older versions, so re-ingesting is an upsert and a
   stale replica can never overwrite new data. Every acked write is fsynced to
   the shard's write-ahead log first; a write quorum `W` decides success.
2. **Scatter** — a semantic query can't be routed by key, so it goes to every
   healthy shard over gRPC. Each returns its top vector hits and, in hybrid
   mode, its top BM25 hits.
3. **Tail-tolerant gather** — once the shards that answered hold a replica of
   every ring range, the coordinator stops waiting for stragglers.
4. **Merge** — hits from stale versions are dropped, replicas de-duplicated,
   the two ranked lists fused with reciprocal rank fusion, and optionally
   re-ranked by a cross-encoder.
5. **Answer** — the LLM (Claude, Gemini, or an offline mock) streams back over
   SSE and has to cite `[Source N]`; the API returns which chunks were cited,
   plus per-shard latency and which shards were skipped.
6. **Repair** — heartbeats every 2 s move shards in and out of the ring. The
   leader coordinator compares per-bucket digests, copies missing replicas
   from a fresh holder and trims copies the ring no longer assigns.

The full file map, APIs, protos and data flows: [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md).

## Does it work?

All numbers come from `python -m evaluation.run_eval` (the real coordinator and
3 in-process gRPC shards, rf=2) on a 12-core laptop CPU, no GPU. Raw results
are in [`evaluation/results/`](./evaluation/results).

**Retrieval quality — BEIR SciFact** (5,183 docs, 300 queries)

| Retrieval | Chunking | Recall@10 | MRR@10 | nDCG@10 | p50 retrieval |
| --- | --- | --- | --- | --- | --- |
| vector (MiniLM-L6) | fixed 500/50 | 0.815 | 0.633 | 0.675 | 11 ms |
| hybrid (vector + BM25, RRF) | fixed | 0.810 | 0.647 | 0.679 | 14 ms |
| hybrid | **sentence-aware** | 0.830 | 0.658 | 0.694 | 28 ms |
| vector + cross-encoder re-rank | fixed | 0.836 | **0.679** | **0.713** | 845 ms |
| hybrid + re-rank | fixed | **0.841** | **0.679** | 0.712 | 868 ms |
| hybrid, **HNSW** index | sentence | 0.830 | 0.657 | 0.693 | 19 ms |

The vector baseline (0.675) lands close to the published MiniLM-L6 SciFact
score (about 0.645), a sign the harness measures correctly. The cross-encoder
is the biggest single gain (+0.038 nDCG) but costs ~0.8 s per query on CPU, so
it's opt-in. HNSW matches exact search on this corpus.

**Approximate search — exact vs HNSW** (200k vectors, one shard, 1 thread)

| Index | efSearch | p50 | Recall@10 vs exact |
| --- | --- | --- | --- |
| flat (exact) | – | 13.1 ms | 1.000 |
| HNSW (M=32) | 16 | 0.05 ms | 0.994 |
| HNSW | 64 (default) | 0.13 ms | 1.000 |

**Fault tolerance**

| Scenario | Result |
| --- | --- |
| SIGKILL 1 of 3 shard processes during a 55-query burst | **55 / 55** answered from replicas; repair restores exact ring placement on restart |
| SIGKILL right after an acked write, no snapshot taken | document is there after restart (WAL replay) |
| One shard slowed by 1 s | scatter stays under 500 ms; every document still found |

Honest caveats: one machine, one run per configuration, CPU only. The HNSW
table uses real embeddings plus small noise, an easy case for HNSW; the SciFact
row is the real-data check. A handwritten 22-doc / 46-query set runs in CI as a
regression gate.

## Screenshots

All recorded from a real 3-shard cluster with the offline mock LLM and the 22-document
evaluation corpus (`npm run media` in `frontend/` regenerates them).

<img src="./docs/images/welcome-dark.png" alt="Welcome page: the headline 'A retrieval system that keeps answering when a shard dies', links to the guided demo and the console, and the hash ring with 300 virtual nodes; a document id sits on the ring, its first owner is down and the query goes to its second copy" />

<sub>The welcome page tells one document's story on the real ring: it hashes to a point, two shards own it, one dies, the other copy answers, repair restores it.</sub>

<img src="./docs/images/overview-dark.png" alt="Overview dashboard: shards in the ring, vectors stored, copies per document, last repair and the coordinator; query latency (median and 95th percentile) and traffic charts; a shard table with ring share and average search time; the ring" />

<img src="./docs/images/demo-dark.png" alt="Guided demo: seven steps run against the live cluster; the 'Ask while it's down' step shows 2 of 3 shards searched and three sources marked 'second copy, shard_2 is down', next to the live ring and the events the cluster reported" />

<sub>The guided demo loads sample documents, asks, takes down the shard that holds most of them, asks again and marks which answers came from the second copy, then recovers and repairs.</sub>

<img src="./docs/images/ask-dark.png" alt="Ask: a streamed answer with numbered citations, retrieval telemetry (3/3 shards, 70 hits to 5 unique, hybrid, scatter 13 ms) and source cards showing which shard served each chunk, where its replica lives and whether it was a keyword match" />

<img src="./docs/images/cluster-light.png" alt="Cluster in the light theme: the hash ring with each shard's share, shard rows with vectors, ring share and failure controls (take down, slow, wipe, remove), and the add-shard form" />

<img src="./docs/images/documents-dark.png" alt="Documents: upload or paste, and the catalog with each document's chunk count, the two shards holding it and its replication status" />

## Features

- **Consistent-hash sharding** — 100 virtual nodes per shard, written from scratch; add or drain shards at runtime
- **Replication with versioned writes** — rf=2, configurable write quorum, last-writer-wins by a shared counter
- **Hybrid retrieval, measured** — FAISS (flat or HNSW) + BM25 per shard, RRF fusion, optional cross-encoder re-rank
- **Survives shard failure** — reads served from replicas, stragglers skipped once it's provably safe
- **Incremental anti-entropy repair** — per-bucket XOR digests; a quiet cluster costs nothing
- **Durable shards** — CRC-framed write-ahead log fsynced per write, plus snapshots that bound replay
- **Several coordinators** — shared Redis state, a lease elects the repair leader; nginx in front in the HA profile
- **Cited, streamed answers** — Claude, Gemini or an offline mock; SSE token stream with `[Source N]` citations
- **A console to break it** — overview dashboard, ask, upload (`.txt` `.md` `.pdf` `.docx` `.html`), watch the ring, take shards down, slow or wipe them, and a guided demo that does it step by step
- **Observable** — OpenTelemetry traces across coordinator and shards in Jaeger, Prometheus metrics, a provisioned Grafana dashboard
- **Hardened API** — API keys with reader/admin roles, rate limits, CORS and request-size limits

## Engineering notes

Things that took more than one attempt:

- **Hybrid search was 4× slower than it should be.** Profiling showed BM25
  itself took under 1 ms; the time went to FAISS's OpenMP thread pool spinning
  against the gRPC and BM25 threads. `FAISS_THREADS=1` plus a vectorized BM25
  took hybrid p50 from ~65 ms to 14–28 ms.
- **Rank fusion, not score fusion.** BM25 scores depend on each shard's local
  term statistics and aren't comparable across shards or with cosine
  similarity; RRF only uses ranks.
- **Versions without trusting clocks.** Versions come from a Redis WATCH/MULTI
  counter (max of wall clock and last + 1), so every coordinator agrees on the
  order. Lua was avoided on purpose: its numbers are doubles.
- **Skipping stragglers only when it's safe.** Only after a clean repair, with
  none pending, and only once the responders intersect every replica set of
  the ring. Degraded answers are never cached.
- **Digest repair that can't miss a change.** The baseline digest is taken at
  the *start* of a clean pass, so a write during the pass is always re-checked;
  a full pass still runs on membership changes and every 10th pass.
- **A lease instead of consensus.** Only background repair needs a single
  owner, and repair is idempotent, so a Redis `SET NX PX` lease is enough; a
  brief overlap of two leaders is harmless.

## Tech stack

| Layer | Technology |
| --- | --- |
| Coordinator | Python 3.12, FastAPI, SSE, gRPC asyncio |
| Shards | gRPC services, FAISS (`IndexFlatIP` / HNSW), BM25, write-ahead log + snapshots |
| Retrieval | `all-MiniLM-L6-v2` embeddings, RRF, `ms-marco-MiniLM-L-6-v2` cross-encoder (opt-in) |
| State | Redis (cache, tombstones, node registry, version counter, leader lease) |
| LLM | Claude (Anthropic SDK), Gemini, or an offline mock |
| UI | React 18, TypeScript, Vite, React Router, Motion, uPlot |
| Observability | OpenTelemetry → Jaeger, Prometheus, Grafana |
| Infra | Docker Compose (HA profile: 2 coordinators + nginx), GitHub Actions |
| Tests | pytest, a chaos script with real processes, Vitest + Testing Library, Playwright, Locust |

## Running it yourself

```bash
docker compose up --build              # UI on :8000, Grafana :3000, Jaeger :16686, Prometheus :9090
docker compose --profile ha up --build # + a second coordinator behind nginx on :8080
python scripts/seed_documents.py       # a few sample documents
```

The [live demo](https://distributed-rag.onrender.com) is the whole cluster in one 512 MB container on Render's free
tier: the three shards share one process (`shard_node/multi_shard.py`) and embeddings run on ONNX instead of PyTorch
(`EMBEDDING_BACKEND=onnx`, same MiniLM model). See [`deploy/render/`](./deploy/render) and [`render.yaml`](./render.yaml).

Or without Docker:

```bash
python -m venv .venv && . .venv/bin/activate
pip install --extra-index-url https://download.pytorch.org/whl/cpu torch -r requirements.txt

export CHAOS_ENABLED=true   # turns on the failure buttons in the UI
for i in 0 1 2; do python shard_node/shard_service.py --shard-id shard_$i --port 5005$((i+1)) --snapshot-dir data/shards & done
python coordinator/coordinator_service.py         # http://localhost:8000 (welcome page; console at /app, demo at /app/demo)
(cd frontend && npm install && npm run build)     # or `npm run dev` for :5173 with hot reload
```

For a real LLM set `LLM_PROVIDER=claude` with `ANTHROPIC_API_KEY`, or
`LLM_PROVIDER=gemini` with `GEMINI_API_KEY`. Without either, a mock answers from
the top sources (with citations), so everything works offline.

<details>
<summary><b>Key settings</b></summary>

| Variable | Default | |
| --- | --- | --- |
| `REPLICATION_FACTOR` / `WRITE_QUORUM` | `2` / `1` | Copies per document / acks required |
| `RETRIEVAL_MODE` | `hybrid` | or `vector` (per request: `mode`) |
| `RERANK_MODEL` | _(off)_ | e.g. `cross-encoder/ms-marco-MiniLM-L-6-v2` |
| `CHUNK_STRATEGY` | `sentence` | or `fixed` |
| `INDEX_TYPE` | `flat` | or `hnsw` (snapshots convert on load) |
| `STRAGGLER_GRACE_MS` | `50` | wait for stragglers once replicas cover the ring (negative = always wait) |
| `SNAPSHOT_DIR` | _(off)_ | shard snapshot directory |
| `WAL_ENABLED` / `WAL_FSYNC` | `true` / `true` | shard write-ahead log (needs `SNAPSHOT_DIR`) |
| `API_KEYS`, `CORS_ORIGINS`, `RATE_LIMIT_PER_MINUTE`, `MAX_REQUEST_MB` | off / same-origin / off / 2 | API hardening |
| `TRACING_EXPORTER` | `none` | `console` or `otlp` (`OTEL_EXPORTER_OTLP_ENDPOINT`) |

Every setting is in [docs/ARCHITECTURE.md §6](./docs/ARCHITECTURE.md#6-config--observability).

</details>

<details>
<summary><b>API</b></summary>

| Method & path | |
| --- | --- |
| `POST /api/v1/documents/ingest` · `…/ingest/batch` · `…/upload` | Ingest text, up to 100 docs, or a file |
| `GET /api/v1/documents` · `GET/DELETE /api/v1/documents/{id}` | Catalog with replica placement; chunks; delete everywhere |
| `POST /api/v1/query` · `POST /api/v1/query/stream` | Answer, sources, citations, per-shard telemetry (stream: SSE `retrieval` → `token`… → `done`) |
| `GET /api/v1/cluster/status` · `GET /api/v1/cluster/events` | Topology, health, leader, last repair; live event feed |
| `POST /api/v1/cluster/nodes` · `DELETE /api/v1/cluster/nodes/{id}` | Add a shard at runtime; drain and remove one |
| `POST /api/v1/cluster/repair` | Run a repair pass now |
| `POST /api/v1/chaos/shards/{id}` | Dev-only fault injection: `down`, `slow`, `wipe`, `none` |

```bash
curl -N -X POST localhost:8000/api/v1/query/stream -H 'content-type: application/json' \
     -d '{"query": "what does error TLS-HANDSHAKE-42 mean?", "mode": "hybrid"}'
```

</details>

<details>
<summary><b>Tests and benchmarks</b></summary>

```bash
python -m pytest tests/unit tests/integration       # 114 tests: ring, stores, WAL, repair, quorum, multi-coordinator, auth, API, stats
python tests/chaos/chaos_test.py                     # real shard processes: SIGKILL during queries, crash after ack
(cd frontend && npm test)                            # 26 component tests
(cd frontend && npm run build && npx playwright test) # browser e2e against a real cluster
(cd frontend && npm run media && python3 ../scripts/frames_to_gif.py)  # re-record README screenshots + GIF
python -m evaluation.run_eval --dataset scifact --mode hybrid-rerank
python -m evaluation.ann_benchmark --size 200000
locust -f tests/load/locustfile.py --host=http://localhost:8000
```

CI runs the Python suite, the chaos test, the retrieval regression gate (posted
to the job summary), Playwright in Chromium, the frontend checks, and brings up
the full HA compose stack for a smoke test.

</details>

## Status

- [x] Consistent-hash ring, gRPC shards, scatter-gather coordinator
- [x] Replication, versioned upserts and deletes, write quorum
- [x] Heartbeats, failover and digest-based anti-entropy repair
- [x] Write-ahead log, snapshots, runtime add / drain of shards
- [x] Hybrid retrieval, re-ranking, HNSW, SciFact benchmark
- [x] Multiple coordinators with a leader lease; HA compose profile
- [x] Tracing, metrics, dashboards; React UI with fault injection
- [ ] OCR for scanned PDFs, incremental snapshots, global BM25 statistics ([known issues](./docs/KNOWN_ISSUES.md))

## License

[MIT](./LICENSE)

---

<div align="center">

Built by [Saksham](https://github.com/saksham101s) · also see [Argus](https://argus-sooty-eight.vercel.app), AI code review that reads the whole codebase

</div>
