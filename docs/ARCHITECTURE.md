# Architecture — Distributed RAG System

> Source of truth for *how the code works today*. Keep it in sync with the code.
> Last verified against code: 2026-12-07 (free-tier deployment: `shard_node/multi_shard.py`, `EMBEDDING_BACKEND=onnx`, `deploy/render/`, `render.yaml`).

## 1. What it is

A sharded, replicated vector-search + RAG backend in Python:

- **Coordinator** (FastAPI, port 8000): chunks (sentence-aware) and embeds documents, routes them to shards via a
  consistent hash ring, fans queries out to all healthy shards over gRPC (**hybrid**: vectors + BM25, fused with
  reciprocal rank fusion; optional **cross-encoder re-ranking**; slow shards skipped once replicas cover the ring),
  merges and de-duplicates results, calls an LLM that **cites its sources**, caches answers in Redis, and runs a
  heartbeat loop plus an anti-entropy **repair loop** (digest-based, incremental). Several coordinators can share one
  Redis: a lease picks the one that runs repair. Streams answers and cluster events to the UI over Server-Sent Events;
  ingests uploaded files; exposes dev-only fault injection.
- **Shard nodes** (gRPC aio, ports 50051-50053): each holds an in-memory FAISS index (exact `flat` or `hnsw`), a BM25
  keyword index over the same chunks, and per-document version info, **snapshotted to disk** (`SNAPSHOT_DIR/{shard_id}.npz`) on an interval and at shutdown, and reloaded at startup.
  Plain storage: no embedding, no hashing, no knowledge of other shards.
- **Redis**: query-result cache, plus the coordinator's durable state (delete tombstones, runtime node-registry changes).
  Both fall back to process memory if Redis is unreachable (then the state is not durable).
- **Prometheus** scrapes the coordinator's `/metrics`; **Grafana** (:3000) has a provisioned overview dashboard;
  **Jaeger** (:16686) receives OTLP traces from the coordinator and every shard (all in docker-compose).
- **Frontend**: Vite + React 18 + TypeScript app in `frontend/`. In dev it runs on :5173 and proxies `/api` to the coordinator; in production the coordinator serves `frontend/dist` at `/`. It uses only the REST + SSE API (no polling). Routes: `/` welcome page (public), `/app/{overview,documents,ask,cluster,demo,architecture,activity,settings}` console; the coordinator serves `index.html` for unknown extensionless non-`api/` paths so deep links work.

```
Browser (frontend/, served from frontend/dist)
   │ HTTP JSON
   ▼
Coordinator (coordinator/coordinator_service.py)
   ├─ ConsistentHashRing (shared/consistent_hash.py)   ← write routing + repair placement
   ├─ DocumentProcessor (shared/document_processor.py) ← chunking
   ├─ EmbeddingsEngine (shared/embeddings.py)          ← MiniLM-L6-v2, 384-d, normalized (run via asyncio.to_thread)
   ├─ ScatterGatherEngine (coordinator/scatter_gather.py) ← fan-out, dedup, stale-version filter
   ├─ QueryCache (coordinator/cache.py) ── Redis       ← generation-number invalidation
   ├─ LLMGenerator (shared/llm.py)  mock | gemini | claude (run via asyncio.to_thread)
   ├─ heartbeat loop + repair loop (CoordinatorState)
   ├─ EventBus (coordinator/events.py)                 ← SSE fan-out of cluster events
   ├─ text extraction (shared/text_extraction.py)      ← .txt/.md/.pdf/.docx/.html uploads
   └─ Prometheus /metrics + OpenTelemetry (shared/telemetry.py)
   │ gRPC (proto_gen/vector_service.proto)
   ▼
Shard nodes ×3 (shard_node/shard_service.py) → FAISSVectorStore (shared/faiss_store.py)
```

## 2. File map

| Path | Role |
|---|---|
| `coordinator/coordinator_service.py` | FastAPI app (lifespan handler), `CoordinatorState` (nodes, ring, cache, tombstones, faults, `events`; `ingest`, `delete`, `repair`, `check_node_health`, `status_snapshot`, `list_documents`, `get_document`, `set_fault`), heartbeat + repair loops, REST + SSE endpoints. Entry point. |
| `coordinator/events.py` | `EventBus` (bounded per-subscriber queues, drop-oldest; last 50 non-status events kept as `history`), `ClusterEvent`, `sse()` frame formatter. |
| `coordinator/scatter_gather.py` | `ScatterGatherEngine.execute_scatter_gather(query_vector, stubs, top_k, query_text, mode, candidates, covered)`: parallel `SearchVector` collected with `asyncio.wait` as they finish, per-shard timeout, observes `rag_shard_request_duration_seconds`; once `covered(responded)` is true the rest get `STRAGGLER_GRACE_MS` then are cancelled (`status: skipped`). `merge_results()` (static): drop stale doc versions (optionally against a shared `latest_version`) → dedup by `chunk_id` → score threshold (vector list only) → sort by `score` or `keyword_score` → top_k. `rrf_fuse()` (static): reciprocal rank fusion of ranked lists (`fused_score`). |
| `coordinator/state_store.py` | `StateStore`: tombstones (`rag:tombstones` hash) and node-registry overrides (`rag:nodes` hash: `{address}` or `{removed: true}`) in Redis, memory fallback; `backend` = redis\|memory. Leader lease `acquire_lease(owner, ttl_ms)` (`rag:leader`, `SET NX PX`, renewed by the holder; always true without Redis), `lease_holder`, `release_lease`. `connect_redis(component)` (also used by the cache). `merge_node_registry(SHARD_NODES, overrides)`. |
| `coordinator/cache.py` | `QueryCache`: key `rag:cache:g{generation}:md5(lower(query)_top{k}_{mode})` (mode = `vector`/`hybrid`, `+rerank`), TTL `CACHE_TTL_SECONDS`. `invalidate_all()` = `INCR rag:cache:generation` (O(1)). |
| `coordinator/baseline_rag.py` | Standalone single-node RAG FastAPI app (no shards/gRPC). Reference/benchmark baseline. `--port` / `BASELINE_PORT` (8001). |
| `shared/wal.py` | `WriteAheadLog`: records `>II`(len, crc32) + JSON with `seq`; `append` (fsync), `replay(after_seq)` (truncates a torn tail), `rotate` → `<path>.<seq>.old`, `purge_rotated(up_to_seq)`, `reset`. `encode_vectors`/`decode_vectors` (base64 float32). |
| `scripts/compose_smoke.py` | Smoke test against `docker compose --profile ha up` (CI): ring, ingest/query on both coordinators + LB, one repair leader, Jaeger services, Grafana dashboard, Prometheus target. |
| `frontend/media/readme.spec.ts`, `frontend/playwright.media.config.ts`, `scripts/frames_to_gif.py` | `npm run media`: same stack as e2e, ingests `evaluation/data/mini`, spreads warm-up queries over stats buckets, writes `docs/images/*.png` and GIF frames to `docs/images/.frames/` (gitignored); `frames_to_gif.py` (Pillow, dev only) builds `failover.gif`. |
| `scripts/e2e_stack.sh`, `frontend/e2e/`, `frontend/playwright.config.ts` | Playwright e2e: 3 shards (50251-3) + coordinator on `E2E_PORT` (8100, mock LLM, chaos on, `REDIS_ENABLED=false`); flows: paste→replicated→cited answer, shard down/recover from the UI, add + drain a shard, welcome page → guided demo + deep-link reload. |
| `docker/nginx.conf` | LB for the `ha` compose profile: round robin over both coordinators, `proxy_next_upstream`, SSE unbuffered. |
| `shard_node/shard_service.py` | `VectorStoreServicer(shard_id, chaos_enabled, snapshot_path)`: loads the snapshot at init (a corrupt one is renamed `*.corrupt-<ts>` and the shard starts empty); `save_snapshot(force)` writes only when the store is dirty. `serve()` runs `_snapshot_loop` every `SNAPSHOT_INTERVAL_SECONDS`, and on SIGINT/SIGTERM stops the server (2s grace) then writes a final snapshot. CLI `--snapshot-dir`. RPCs: IngestVector (per-doc upsert, version-checked), SearchVector (+ BM25 `keyword_results` in hybrid mode), HealthCheck, DeleteDocument, ListDocuments (optional digest-bucket filter), FetchDocument, SetFault, DigestDocuments. Every RPC except SetFault passes `_fault_gate` (down → `UNAVAILABLE`, slow → sleep). Validates embedding dimension; search errors return gRPC status codes. CLI: `--shard-id`, `--port`. `serve(..., stop=event)` skips its own signal handlers so several shards can share one process. |
| `shard_node/multi_shard.py` | Runs several shards in one process (`shard_0=50051 shard_1=50052 …`, `--snapshot-dir`): one `serve()` per shard with a shared stop event; separate servicers, indexes, listeners and snapshots. Saves ~80 MB per extra shard (used by the 512 MB deployment). |
| `shared/config.py` | `SystemConfig` read from env vars (§6); `config.shard_nodes()` parses `SHARD_NODES`. Singleton `config`. |
| `shared/bm25.py` | `tokenize()` (lowercase alphanumerics minus stopwords) and `BM25Index` (Okapi, k1=1.2, b=0.75; inverted index keyed by the store's int ids; `add`/`remove`/`search`). |
| `shared/reranker.py` | `Reranker`: lazy, thread-safe `sentence_transformers.CrossEncoder` (`RERANK_MODEL`; empty = disabled); `rerank(query, results, top_k)` sets `rerank_score`. Singleton `reranker`. |
| `shared/digest.py` | `bucket_of(doc_id, n)` (md5, independent of the ring), `doc_hash(doc_id, version)` (blake2b-64), `bucket_digests(docs, n)` → per-bucket XOR digests + counts. |
| `shared/consistent_hash.py` | `ConsistentHashRing`: MD5 → first 32 bits, vnodes `"{node}#vnode_{i}"`, sorted list + cached hash list for bisect, clockwise walk for distinct replicas. `ring_distribution()` = % of the key space owned (arc length). `replica_sets(rf)` = every distinct rf-node set owning some arc; `covers(nodes, rf)`. |
| `shared/document_processor.py` | `DocumentChunk` model; `chunk_id_for(doc_id, i)` = `doc_id#i` (deterministic). `DocumentProcessor(chunk_size, chunk_overlap, strategy)`: `sentence` (default, `CHUNK_STRATEGY`) packs whole sentences up to 500 chars with whole-sentence overlap up to 50, word-splits over-long sentences; `fixed` = char windows snapped to spaces. `split_sentences()`. |
| `shared/embeddings.py` | `EmbeddingsEngine` lazy, thread-safe model load (`EMBEDDING_MODEL_NAME`) via SentenceTransformers or, with `EMBEDDING_BACKEND=onnx`, fastembed/onnxruntime (`_OnnxModel`, same MiniLM weights, no PyTorch, re-normalized; `EMBEDDING_THREADS`); model calls serialized (`_encode_lock`); LRU cache keyed by blake2b(backend+model+text) (`EMBED_CACHE_SIZE`), `cache_hits`/`cache_misses`; `embed_text`, `embed_batch`. Singleton `embeddings_engine`. |
| `shared/faiss_store.py` | `FAISSVectorStore(dim, shard_id, index_type)`: `IndexIDMap2` over `IndexFlatIP` (`flat`) or `IndexHNSWFlat` (`hnsw`, inner product, `HNSW_*` params; deletes are soft: `_deleted` ids are over-fetched past and filtered, `compact()` rebuilds from live vectors at 20% dead and before every snapshot; a snapshot of the other type is rebuilt on load). `bm25` index kept in sync (rebuilt from chunk text on load); `keyword_search(text, query_vec, k)` (hits carry cosine `score` + `keyword_score`). int-id ↔ chunk, `doc_to_ids`, `docs: doc_id → DocumentInfo(version, replication_factor, chunk_count)`. `upsert_document`, `add_chunks`, `search`, `delete_by_doc_id(below_version)`, `list_documents`, `get_document` (reconstructs embeddings), `count`, `clear`. Raises `ValueError` on dimension mismatch. `save(path)` / `load(path)`: one `.npz` (no pickle) holding `faiss.serialize_index` bytes + JSON metadata (chunks, docs, next_id); written to `path.tmp`, fsynced, renamed. `mutations`/`dirty` track unsaved changes. |
| `shared/text_extraction.py` | `extract_text(filename, data, content_type)` for .txt/.md/.rst/.csv/.log (UTF-8/UTF-16) and .pdf (pypdf), .docx (zip + XML, 50 MB unzipped cap), .html (HTMLParser, skips script/style/head), whitespace-normalized; `UnsupportedFileType`; `doc_id_from_filename()` slug. |
| `shared/llm.py` | `LLMGenerator`: prompt numbers sources `[Source N] (doc: …)` and asks for a `[Source N]` citation on every claim; `extract_citations(answer, sources)` → `[{index, chunk_id, doc_id}]`; the mock answer cites its top 3 sources. `generate_answer()` and `stream_answer()` (blocking generator of `StreamEvent` token/reset/done; provider failure mid-stream → `reset` + mock). Provider from `LLM_PROVIDER` + key present, else mock. Claude: `CLAUDE_MODEL` (default `claude-opus-5-5`), `CLAUDE_EFFORT`, server-side refusal fallback (`fallbacks="default"`, beta `server-side-fallback-2026-07-01`). Gemini: `GEMINI_MODEL`. Any API error or refusal → mock. |
| `shared/telemetry.py` | Prometheus metrics (§6), `setup_telemetry(exporter, service_name)` (`none`/`console`/`otlp`; OTLP/gRPC via `OTEL_EXPORTER_OTLP_*`), `instrument_fastapi`, `instrument_grpc_client`, `instrument_grpc_server`, `span()` context manager. |
| `proto_gen/` | Generated gRPC code + `.proto` (generated with grpcio-tools 1.85 → needs grpcio ≥ 1.85, protobuf ≥ 7.35.1). |
| `tests/conftest.py`, `pytest.ini` | Adds repo root to `sys.path`, `asyncio_mode=auto`, forces mock LLM and an unreachable Redis (memory cache). |
| `tests/unit/` | `test_consistent_hash.py`, `test_baseline.py` (chunking, embeddings+FAISS, mock LLM), `test_faiss_store.py` (upsert, stale writes, delete-below-version, export, dim checks, merge dedup). |
| `tests/integration/test_scatter_gather.py` | In-process gRPC servers; ingest/search and partial failure (dead port). |
| `tests/integration/test_api.py` | HTTP tests via `httpx.ASGITransport` with `svc.coordinator` monkeypatched to in-process shards: catalog/detail, upload (.md + hand-built PDF), query stream + cached stream, chaos down/none/wipe + repair, chaos 403. |
| `tests/unit/test_events.py`, `tests/unit/test_text_extraction.py` | EventBus fan-out/history/drop-oldest, SSE framing; text extraction and doc_id slugs. |
| `tests/unit/test_persistence_units.py`, `tests/fakes.py` | Snapshot round trip / dim mismatch / corrupt file / dirty-only saves; `StateStore` on a `FakeRedis` and in memory; registry merge. |
| `tests/integration/test_robustness.py` | Full-cluster restart from snapshots (repair has nothing to do), tombstone surviving a coordinator restart, write quorum (502 / 503 / clamp), runtime add + drain of a shard. |
| `tests/integration/test_repair.py` | 3 in-process shards + `CoordinatorState`: upsert, query dedup, repair after crash/restart, no resurrection of deleted docs. |
| `tests/chaos/chaos_test.py` | Script (not pytest): 3 shard subprocesses (ports 50151-3), ingest via `CoordinatorState.ingest`, SIGKILL shard_1 during a 50-query burst, repair, restart, repair, assert placement == ring. |
| `evaluation/datasets.py` | `Dataset` (corpus, queries, qrels, optional `query_kinds`), `load_dataset(name)`: built-in `mini`, a BEIR name (`scifact`, `nfcorpus`, …; downloaded and unzipped to `data/beir/`, gitignored) or a BEIR folder path. Title + text are joined as the document text. |
| `evaluation/metrics.py` | Doc-level `recall_at_k`, `mrr_at_k`, `ndcg_at_k` (graded, log2), `evaluate(run, qrels, ks, query_ids)`. |
| `evaluation/run_eval.py` | `python -m evaluation.run_eval --dataset mini\|scifact [--mode vector] [--shards 3] [--replication-factor 2] [--candidates 50]`. `EvalCluster` starts N in-process gRPC shards + a `CoordinatorState` (no Redis, mock LLM); ingests via `CoordinatorState.ingest`; each query goes through `execute_scatter_gather(top_k=candidates)` and the chunk ranking collapses to a doc ranking (best chunk wins). Prints a markdown table (overall + per `kind`) and saves `evaluation/results/{dataset}-{mode}.json` (metrics, latency p50/p95, top-10 run). |
| `evaluation/data/mini/` | Handwritten BEIR-format set: 22 fictional engineering docs (postmortems, runbooks, ADRs, policies, look-alike pairs), 46 queries tagged `keyword` / `paraphrase`, `qrels.tsv`. |
| `evaluation/results/` | Committed baseline results (see MEMORY "Retrieval baselines"). |
| `tests/unit/test_eval_metrics.py`, `tests/integration/test_retrieval_quality.py` | Metric math + mini dataset consistency; quality floor on the mini benchmark (recall@5 ≥ 0.90, MRR@10 ≥ 0.85). |
| `evaluation/ann_benchmark.py` | `python -m evaluation.ann_benchmark --size 200000`: flat vs HNSW (several `efSearch`) on real cached MiniLM embeddings + noise; build time, p50/p95, recall@10 vs exact; saves `evaluation/results/ann-<size>.json`. Needs the SciFact embedding cache. |
| `tests/unit/test_hybrid_retrieval.py`, `test_citations_rerank.py`, `test_chunking.py`, `test_hnsw_index.py` | BM25, keyword search + snapshots, RRF, keyword merge; citations, cited mock, prompt, re-ranker (fake model); sentence/fixed chunking + ids; HNSW soft deletes, compaction, snapshot type switch. |
| `tests/integration/test_multi_coordinator.py` | Two coordinators on one `FakeRedis`: lease exclusivity, expiry handover, release; registry + tombstone sync. Repair/straggler tests live in `test_repair.py`; CORS/413/429 in `test_api.py`. |
| `.github/workflows/ci.yml` | `backend` (CPU torch, HF cache, pytest, chaos script, mini benchmark → job summary), `frontend` (typecheck, vitest, build), `docker` (both image builds, `compose --profile ha up --wait`, `scripts/compose_smoke.py`); backend job also builds the UI and runs Playwright. |
| `docker/grafana/` | Provisioned Prometheus + Jaeger datasources, `dashboards/rag-overview.json` (10 panels: health, query p50/95/99, cache hits, per-shard latency/outcomes, repair). |
| `tests/load/locustfile.py` | Locust: 4:1 query:ingest against the coordinator. |
| `scripts/seed_documents.py` | POSTs 4 sample docs to a running coordinator (`--url` / `COORDINATOR_URL`). |
| `scripts/generate_pdf_guide.py` | `[input.md] [output.html]`, default `docs/ARCHITECTURE.md` → `docs/legacy/SYSTEM_ARCHITECTURE_GUIDE.html` (printable). |
| `docs/legacy/` (`SYSTEM_ARCHITECTURE_GUIDE.html`, `architecture-guide-old.pdf`) | Older generated guide artifacts (not source; may be out of date). |
| `Dockerfile` | Multi-target: `shard` (requirements-shard.txt only) and `coordinator` (CPU torch, full requirements, embedding model pre-downloaded). |
| `deploy/render/` (`Dockerfile`, `start.sh`, `requirements.txt`), `render.yaml` | The live demo in one 512 MB container (Render free tier): Redis, `multi_shard.py` with 3 shards, the coordinator on `$PORT` with ONNX embeddings, the mock LLM and chaos on, and the built UI. `start.sh` seeds sample docs plus README/ARCHITECTURE/KNOWN_ISSUES into an empty cluster and clears faults + runs repair every 10 min. ~350 MB RSS. |
| `docker-compose.yml`, `docker/prometheus.yml` | Coordinator (with `SHARD_NODES` using service names), 3 shards (each with a `shard_N_data` volume at `/data` = `SNAPSHOT_DIR`, `INDEX_TYPE`), redis (`--appendonly yes`, `redis_data` volume), prometheus, jaeger (:16686, OTLP :4317), grafana (:3000, anonymous viewer). All services export traces with `TRACING_EXPORTER=otlp`. |
| `requirements.txt` / `requirements-shard.txt` | Full stack (includes `-r requirements-shard.txt`) / shard runtime only. |
| `frontend/` | Vite + React + TS UI (deps: react, react-dom, react-router, motion, lucide-react, uplot, @fontsource IBM Plex Sans/Mono; dev: vite, typescript, vitest, jsdom, @testing-library/react, @playwright/test). `npm run dev` / `build` / `test` / `typecheck` / `e2e`. |
| `frontend/src/main.tsx`, `App.tsx` | `BrowserRouter`; `App` = `MotionConfig reducedMotion="user"` → `AppDataProvider` → `ChatProvider` → routes. Old `#/ask` style links redirect to `/app/...`. |
| `frontend/src/context/AppData.tsx` | One event stream for the app: API key, sign-in state (`rag:auth-required`), `status`, `stats`, `events`, doc count (refetched on `catalogVersion`); `useHealth()` gives the one-line health text; `ShardsContext` gives each shard a stable color slot. |
| `frontend/src/context/ChatSession.tsx` | `useChat()`: turns, busy, `ask()`, `stop()`, `clear()`. Lives above the routes so a streaming answer survives navigation; turns persist via `chatHistory`. |
| `frontend/src/layout/` | `AppShell` (sign-in gate, 240px sidebar, mobile bar + drawer below 960px, route crossfade), `Sidebar` (Workspace: Overview, Documents, Ask, Cluster; Learn: Guided demo, Architecture; System: Activity, Settings; health footer, Welcome page link, Sign out; sliding active marker), `PageHeader`, `Brand`. |
| `frontend/src/pages/` | `Welcome` (landing: animated ring scene, query path, measured results, architecture diagram, run-it block, live cluster line), `Overview` (facts strip, latency + traffic charts from stats, shard table, small ring, recent activity, getting-started when empty), `Documents`, `Ask`, `Cluster`, `Demo` (7-step guided run against the live cluster: check, load 5 `demo-*` docs, ask, take the shard holding most of them down, ask again and mark replica-served sources, recover + repair, clean up; autoplay; needs `CHAOS_ENABLED` for steps 4-6), `Architecture`, `Activity` (filterable event log), `Settings` (theme, Ask defaults, conversation, access, connection). |
| `frontend/src/lib/` | `api.ts` (typed client, `api.stats()`, `streamQuery()`, SSE parser), `auth.ts` (key in `rag.apiKey`, 401 event), `chatHistory.ts` (`rag.chat.v1`, last 30 turns), `prefs.ts` (`rag.prefs.v1`: theme system/light/dark → `data-theme` on `<html>`, search mode, top-k; `rag:prefs` event), `ring.ts` (md5 + vnode ring mirroring the Python ring exactly, `ownersOf`), `format.ts`. |
| `frontend/src/hooks/useClusterEvents.ts` | One `EventSource` on `/cluster/events` → `{status, stats, events (dedup by id, newest first, max 200), connected, catalogVersion}`. |
| `frontend/src/components/` | `ChatView`, `AnswerParts`, `DocumentsView` (upload, paste, catalog, detail drawer), `ClusterView` (`ClusterFacts`, `RingPanel`, `ShardRow` with chaos controls + two-step drain, `AddShardForm`), `EventFeed` (+ `describeEvent`), `HashRing` (SVG, one tick per vnode), `RingScene` (welcome animation, real ring positions), `TimeChart` (uPlot wrapper, theme-aware, skipped without canvas), `ArchitectureDiagram`, `Results` (SciFact + chaos tables), `SignIn`, `ui.tsx`, `Icon.tsx` (lucide map). |
| `frontend/src/styles/` | `tokens.css` (light + dark tokens, `prefers-color-scheme` unless `data-theme` set, shard slots 1-6, chart colors), `base.css` (type, buttons, fields, chips, tables, reduced motion), `app.css` (shell, sidebar, panels, ring, feed, drawer), `pages.css`, `welcome.css`. Breakpoints 1100 / 960 / 640px. |
| `frontend/src/test/`, `**/*.test.ts(x)` | vitest (26 tests): `App` (sign-in flow, sidebar order + navigation, welcome links, legacy hash redirect), `ChatView`, `ClusterView`, `AnswerParts`, `api`, `ring` (matches Python placement). `setup.ts` stubs `matchMedia`; `render.tsx` wraps in router + chat session. |

## 3. REST API (coordinator)

| Method / path | Body | Returns |
|---|---|---|
| `POST /api/v1/documents/ingest` | `{doc_id, text, metadata?, replication_factor?, write_quorum?}` (rf default `REPLICATION_FACTOR`, W default `WRITE_QUORUM`, both 1-16; W is clamped to rf) | `{doc_id, doc_version, chunks_created, target_shards[], failed_shards{shard: reason}, write_quorum, status: "success"\|"partial"}`; 502 if fewer than W targets acked (detail has `acked_shards`, `failed_shards`, `write_quorum`; acked copies are kept and repair spreads them); 503 if the ring is empty or has fewer than W healthy targets (nothing written) |
| `DELETE /api/v1/documents/{doc_id}` | none | `{doc_id, deleted_chunks{shard: n}, failed_shards{}}` |
| `POST /api/v1/query` | `{query (≤2000 chars), top_k=DEFAULT_TOP_K (1-50), mode?: vector\|hybrid (default RETRIEVAL_MODE), rerank?: bool (default: on if RERANK_MODEL set)}` | `{query, answer, sources[{chunk_id,doc_id,text,score,shard_id,replica_shards,keyword_score,fused_score,rerank_score,metadata}], telemetry, provider_used, citations[{index,chunk_id,doc_id}], cached}`; 429 + `Retry-After` past `RATE_LIMIT_PER_MINUTE` |
| `POST /api/v1/documents/upload` | multipart: `file` (.txt/.md/.pdf…), `doc_id?` (default: filename slug), `replication_factor?`, `write_quorum?`, `metadata?` (JSON object string) | ingest response + `characters`; 413 too big (`MAX_UPLOAD_MB`), 415 unsupported type, 422 unreadable / no text. Metadata gets `source=upload, filename, content_type, size_bytes`. |
| `GET /api/v1/documents?limit=100&offset=0` | none | `{total, limit, offset, documents[{doc_id, doc_version, ingested_at, chunk_count, replication_factor, metadata, target_shards, replicas[{shard_id, doc_version, stale}], replication_status: ok\|under_replicated\|over_replicated}], errors[]}`, newest first |
| `GET /api/v1/documents/{doc_id}` | none | catalog entry + `chunks[{chunk_id, chunk_index, text}]` + `served_by`; 404 if no healthy shard has it |
| `POST /api/v1/query/stream` | same as `/query` | SSE: `retrieval {sources, telemetry, cached}` → `token {text}`… (`reset {}` = drop text so far) → `done {provider_used, model_name, citations, latency_ms, cached}`; `error {message}` on failure. Cache hit = one `token` with the whole answer. |
| `GET /api/v1/cluster/status` | none | `{total_nodes, healthy_nodes, replication_factor, write_quorum, state_backend: redis\|memory, state_degraded, coordinator_id, repair_leader, tombstones, ring_distribution, nodes[{shard_id,address,healthy,draining,vector_count,ring_share_pct,fault{mode,latency_ms}}], last_repair, chaos_enabled}` |
| `POST /api/v1/cluster/nodes` | `{shard_id, address: "host:port"}` | `{shard_id, address, healthy}`; registers the shard (persisted), runs a heartbeat so it joins the ring if reachable; repair then moves its share. 409 if the id exists, 422 bad address |
| `DELETE /api/v1/cluster/nodes/{shard_id}` | none | `{shard_id, removed, repair}`: drains (out of the ring → repair copies its docs to their new targets and trims them) then unregisters (persisted). 409 if docs are still on it after the repair (it stays out of the ring; retry); 404 unknown |
| `POST /api/v1/documents/ingest/batch` | `{documents: [IngestRequest] (≤100)}` | per-doc results; ingests run 4 at a time |
| `GET /healthz` | none (no auth) | `{status: ok\|warming_up\|no_healthy_shards, coordinator_id, healthy_shards, total_shards}`; 503 unless models are loaded (`WARM_MODELS`, background load at startup) and a shard is healthy |
| `POST /api/v1/auth/stream-token`, `GET /api/v1/auth/whoami` | none | `{token, expires_in}` / `{role}` |
| `GET /api/v1/cluster/events` | `?token=` when auth is on | SSE: on connect one `cluster_status` + replay of `history` (with ids); then live `cluster_status` (each heartbeat, only while someone is subscribed), `node_down`/`node_up {shard_id, address}`, `repair_completed {summary}` (only when it changed something or errored), `document_ingested {doc_id, doc_version, chunks, target_shards, failed_shards}`, `document_deleted`, `fault_injected`, `node_added`/`node_removed {shard_id, address}`, `leader_changed {coordinator_id, leader}`, `stats` (same shape as `/stats`; on connect and each heartbeat while subscribed; local only, not stored in history). Every payload has `timestamp`. `: keepalive` after 15s idle. |
| `GET /api/v1/chaos` | none | `{enabled, shards{id: {mode, latency_ms}}}` |
| `POST /api/v1/chaos/shards/{shard_id}` | `{mode: down\|slow\|wipe\|none, latency_ms}` | 403 unless `CHAOS_ENABLED`; runs a heartbeat right away; `wipe` also requests repair |
| `POST /api/v1/cluster/repair` | none | repair summary `{copied, trimmed, tombstoned, errors[], scope: full\|incremental\|none, buckets_checked, documents_seen, shards[], duration_ms, finished_at}` (runs on any coordinator, leader or not) |
| `GET /metrics` | none | Prometheus text |
| `GET /api/v1/stats` | none | `{bucket_seconds: 10, window_seconds: 600, series[{t, queries, errors, cache_hits, degraded, ingests, p50_ms, p95_ms, shard_ms{shard: avg}}], totals{queries, errors, cache_hits, degraded, ingests, qpm, cache_hit_rate, p50_ms, p95_ms, shard_avg_ms{}}}`; in-memory, per coordinator (`coordinator/stats.py`) |
| `GET /` | none | Built UI (`frontend/dist`), mounted last, only if the build exists. `SPAStaticFiles` returns `index.html` for a 404 on a path that doesn't start with `api/` and whose last segment has no `.` (client routes like `/app/ask`). |

Query `telemetry`: `total_scatter_latency_ms, shards_queried, shards_successful, shards_registered, candidates_retrieved, unique_results, retrieval_mode, reranked, rerank_latency_ms?, stragglers_skipped[], degraded, errors[], shard_metrics{shard: {status: success|failed|skipped, latency_ms, items_retrieved, error?}}`.
Any POST larger than `MAX_REQUEST_MB` (uploads: `MAX_UPLOAD_MB`+1) by `Content-Length` gets 413 before it's read.
`shards_registered > shards_queried` means some shards were out of the ring (down) when the query ran; that isn't counted as `degraded`.
Each source also has `replica_shards[]`: the other shards that returned the same chunk, which the merge collapsed into one.

## 4. gRPC contract (`proto_gen/vector_service.proto`, package `vector_service`)

`VectorStoreService`:
- `IngestVector(IngestVectorRequest{shard_id, chunks[VectorChunk], is_replica_sync})` → `{success, inserted_count, message}`.
  Chunks are grouped by `doc_id`; each group **replaces** the stored doc unless the stored `doc_version` is newer (stale write skipped, still `success=true`).
- `SearchVector(SearchRequest{shard_id, query_vector[], top_k, query_text, mode})` → `{results[SearchResultItem(+doc_version)], keyword_results[] (mode=hybrid: BM25 top_k, `score` = cosine, `keyword_score` = BM25), shard_id, latency_ms}`. Wrong dimension → `INVALID_ARGUMENT`; failure → `INTERNAL`.
- `HealthCheck(HealthCheckRequest{client_id})` → `{shard_id, healthy, vector_count, uptime_seconds}`
- `DeleteDocument({doc_id, below_version})` → `{deleted_count}` (`below_version` 0 = unconditional)
- `ListDocuments({num_buckets?, buckets[]?})` → `{documents[DocumentSummary{doc_id, doc_version, chunk_count, replication_factor}]}` (only docs whose `bucket_of(doc_id, num_buckets)` is listed, when given)
- `DigestDocuments({num_buckets})` → `{digests[] (uint64 XOR of blake2b(doc_id, version) per bucket), counts[], document_count}`
- `ListDocuments` summaries also carry `metadata_json` (doc-level metadata, `chunk_index` removed).
- `FetchDocument({doc_id, omit_embeddings})` → `{chunks[VectorChunk]}`, with embeddings reconstructed from FAISS unless omitted; `NOT_FOUND` if absent.
- `SetFault({mode, latency_ms})` → `{mode, latency_ms, vector_count}`. `PERMISSION_DENIED` unless the shard runs with `CHAOS_ENABLED`. `wipe` clears the index once (mode unchanged).

`VectorChunk` = `{chunk_id, doc_id, text, chunk_index, metadata_json, embedding[], doc_version, replication_factor}`.
`doc_version` comes from `next_version()`: a Redis WATCH/MULTI counter, max(time_ns, last+1) (memory fallback without Redis).

Regenerate stubs (from repo root):
```bash
python -m grpc_tools.protoc -I proto_gen --python_out=proto_gen --grpc_python_out=proto_gen proto_gen/vector_service.proto
# then fix the import in vector_service_pb2_grpc.py to: from proto_gen import vector_service_pb2 as vector__service__pb2
```

## 5. Data flows

### Ingest (`CoordinatorState.ingest`)
1. `rf = replication_factor or REPLICATION_FACTOR`; `W = min(write_quorum or WRITE_QUORUM, rf)`; `version = next_version()`; `targets = ring.get_nodes(doc_id, rf)` (ring = healthy nodes only). Fewer than W targets → 503, nothing written.
2. Chunk (sentence-aware, ids `doc_id#i`) → `embed_batch` in a thread → `VectorChunk`s carrying version + rf. `version` comes from the shared Redis counter (≥ `time_ns`, strictly increasing across coordinators).
3. `IngestVector` to every target concurrently (timeout `max(5s, SHARD_TIMEOUT_SECONDS)`); check `resp.success`.
4. If ≥1 succeeded: `DeleteDocument(below_version=version)` on every other healthy shard (removes copies left by earlier ring layouts), clear tombstone (also in the state store), invalidate cache.
5. If any failed: set `repair_requested` (repair fills the missing replica). Endpoint returns `partial` if ≥W acked, else 502 (the acked copies are not rolled back).

Sharding key is `doc_id` → all chunks of a document live together on the same N shards.

### Delete (`CoordinatorState.delete`)
Records `tombstones[doc_id] = next_version()` (in memory and in the state store, so it survives a coordinator restart), sends `DeleteDocument` to every healthy shard, invalidates cache.

### Query (`POST /query`)
1. Cache lookup (thread; key includes mode and re-rank). Hit → `cached=True`.
2. `embed_text` in a thread.
3. Scatter `SearchVector` to **all healthy shards**, per-shard timeout `SHARD_TIMEOUT_SECONDS`. Depth = top_k (vector),
   `max(top_k, HYBRID_CANDIDATES)` per list (hybrid), or `max(top_k, RERANK_CANDIDATES)` when re-ranking.
   Tail-tolerant: when `straggler_check()` allows it (a clean repair has run, no repair pending, every doc rf ≥ 2), as soon
   as the responders intersect every `ring.replica_sets(rf)`, the rest get `STRAGGLER_GRACE_MS` and are then skipped.
4. Merge: vector list → `merge_results` (drop stale versions → dedup by `chunk_id`, `replica_shards` → `SCORE_THRESHOLD` → sort).
   Hybrid: the keyword list is merged the same way (by `keyword_score`, staleness judged across both lists), then
   `rrf_fuse([vector, keyword], k=RRF_K)`; `score` stays the cosine similarity for display.
5. Optional `reranker.rerank` (thread) to top_k.
6. LLM in a thread → `extract_citations` → observe latency → cache set **only if not degraded**.

### Heartbeat / membership
- Lifespan calls `load_state()` (tombstones + node overrides from the state store) and registers `SHARD_NODES` merged with the overrides (runtime adds, removals, address changes); channels use capped reconnect backoff (200ms → 2s) so restarts are noticed quickly.
- Every `HEARTBEAT_INTERVAL_SECONDS` (2s) `check_node_health()` probes all nodes **concurrently** (1s timeout), then updates state under `_lock`:
  fail & was healthy → remove from ring; success & was unhealthy → add to ring (unless `draining`). Any change sets `repair_requested`.
- Runtime add (`add_node`): registered unhealthy, persisted, one heartbeat → joins the ring if reachable.
- Runtime remove (`remove_node`): `draining=True` + out of the ring, but it stays in the active stubs, so a repair pass copies its docs to their new targets and trims them from it. If it's still healthy and holds docs afterwards → 409 (stays draining). Otherwise unregistered, channel closed, removal persisted.

### Streaming query (`POST /query/stream`)
Retrieval as above → `retrieval` event → `llm_generator.stream_answer` runs in a worker thread and hands events to the
event loop through an `asyncio.Queue` (`loop.call_soon_threadsafe`). If the client disconnects, the generator's `finally`
sets a `threading.Event` that the provider loop checks between tokens. Claude streams via `client.beta.messages.stream` with
the same refusal fallback (it continues on the same stream); a final refusal or provider error → `reset` + mock answer.
The full answer is cached after `done` unless degraded.

### Events
`EventBus.publish()` is called from heartbeats (node_up/down), ingest, delete, repair (when non-trivial), `set_fault`, and the
heartbeat loop (status snapshot, only when there are subscribers). SSE subscribers each get a bounded queue.

### Fault injection (dev-only)
`POST /chaos/shards/{id}` → `SetFault` on the shard's control port (main port + `CHAOS_CONTROL_PORT_OFFSET`, 1000; only
when the shard runs with chaos on), falling back to the main port. `down`: the shard closes its main gRPC listener (connection
refused) → heartbeats fail → ring removal → repair; `none` reopens it. `slow`: per-RPC sleep (searches past `SHARD_TIMEOUT_SECONDS` show up as timeouts). `wipe`: empties
the index, simulating a crash-restart. `none`: back to normal.

### Repair (`CoordinatorState.repair`, anti-entropy)
Runs when `repair_requested` is set, every `REPAIR_INTERVAL_SECONDS` (30s; 0 = only on request) **on the leader only**, or via `POST /cluster/repair` (any coordinator). One pass at a time per coordinator (`_repair_lock`); concurrent passes on two coordinators are safe because copies are version-checked and trims use `below_version`.
0. Drop tombstones older than `TOMBSTONE_TTL_SECONDS` (7 days), but never ones newer than the earliest `down_since` of a shard that is still down.
0b. Scope (`_repair_scope`): `DigestDocuments(REPAIR_DIGEST_BUCKETS)` on every healthy shard. **full** if there's no baseline,
   the membership signature (shard set + ring + tombstones) changed, a digest call failed, or it's the `REPAIR_FULL_EVERY`-th
   pass; else **incremental** over buckets whose digest changed on any shard, or **none** (nothing listed).
1. `ListDocuments` (all, or only the dirty buckets) on every healthy shard → `holders[doc_id][shard] = summary`.
2. Per doc: `latest` = max version. If a tombstone is newer than `latest` → delete everywhere (`below_version=tombstone`).
3. `targets = ring.get_nodes(doc_id, rf of latest copy)`; `missing` = targets without the latest version.
   `FetchDocument` from a fresh holder → `IngestVector(is_replica_sync=True)` to the missing targets.
4. Once all targets hold the latest version, `DeleteDocument(below_version=latest+1)` on holders that aren't targets (trim).
5. Invalidate cache if anything changed; store summary in `last_repair`. Baseline for the next pass = digests taken at the
   **start** of this one (so changes made during it get re-checked); dropped if the pass had errors.

Result: after a crash, survivors get extra copies to restore N; when the shard returns it reloads its snapshot (or starts empty without one), stale or missing docs are copied back, and the temporary copies are trimmed.

### Multiple coordinators
Shared through Redis (`StateStore`): tombstones, node registry, `rag:down_since`, the version counter `rag:version`
(`next_version(floor)` via WATCH/MULTI: one order across coordinators, ≥ `time_ns`), cluster events (`rag:events` capped list +
`rag:events:seq`; each coordinator `sync_events()` pulls others' events into its bus, except local-only
`cluster_status`/`node_down`/`node_up`), the repair-pending marker `rag:repair_pending`, rate-limit windows, the query cache.
On any Redis error the store switches to its memory copy (`degraded`, shown as `state_degraded`); the heartbeat calls
`maybe_reconnect()`, which writes the memory copy back, and then re-syncs. Each coordinator has a `coordinator_id` (`COORDINATOR_ID` or host-pid-random). Every heartbeat: `refresh_leadership()` takes or
renews the Redis lease (`LEADER_LEASE_SECONDS`); a coordinator that becomes leader resets its repair baseline and requests a
full pass. `sync_state()` (every `STATE_SYNC_SECONDS`, Redis only) replaces in-memory tombstones with the store's and applies
registry changes (registers new shards unhealthy, drops removed ones). The lease is released on shutdown. Query cache and its
generation counter are shared through Redis. `docker compose --profile ha` runs two coordinators behind nginx (`:8080`).

### Snapshots + write-ahead log (shard)
`SNAPSHOT_DIR` set → snapshot `{SNAPSHOT_DIR}/{shard_id}.npz` and (with `WAL_ENABLED`) WAL `{SNAPSHOT_DIR}/{shard_id}.wal`.
Every write (`upsert`/`delete`/`clear`, incl. chaos `wipe`) goes through `_write` under `_write_lock`: stale or no-op writes are
skipped, otherwise the record is appended (fsync when `WAL_FSYNC`) and then applied, so an acked write is on disk.
Startup: load the snapshot (its meta carries `wal_seq`, `saved_at`), then `_replay_wal()` applies records with seq > `wal_seq`;
state older than `SNAPSHOT_MAX_AGE_SECONDS` (default = tombstone TTL) is discarded (snapshot renamed `.stale-*`, WAL reset) so
a long-offline shard can't resurrect deleted docs. Snapshot loop checks every 1 s: saves when dirty and
`SNAPSHOT_INTERVAL_SECONDS` (30) passed or the WAL exceeds `WAL_MAX_MB` (64). `save_snapshot`: `capture()` + `wal.rotate()`
under the lock, write the file outside it, then `purge_rotated`. SIGINT/SIGTERM: stop (2 s grace) then a final save.

## 6. Config & observability

Env vars (`shared/config.py`):
`SHARD_NODES` (`shard_0=localhost:50051,shard_1=localhost:50052,shard_2=localhost:50053`), `REPLICATION_FACTOR` (2),
`VIRTUAL_NODES` (100), `SHARD_TIMEOUT_SECONDS` (1.5), `HEARTBEAT_INTERVAL_SECONDS` (2), `REPAIR_INTERVAL_SECONDS` (30),
`EMBEDDING_MODEL_NAME` (all-MiniLM-L6-v2), `EMBEDDING_BACKEND` (`sentence-transformers` | `onnx`), `EMBEDDING_THREADS` (0 = default; onnx only), `EMBEDDING_BATCH_SIZE` (16; onnx only — fastembed's default 256 overflowed 512 MB on a 107-chunk document), `EMBEDDING_DIM` (384), `DEFAULT_CHUNK_SIZE` (500), `DEFAULT_CHUNK_OVERLAP` (50),
`DEFAULT_TOP_K` (5), `SCORE_THRESHOLD` (0.0), `LLM_PROVIDER` (mock|gemini|claude), `GEMINI_API_KEY`, `GEMINI_MODEL` (gemini-2.5-flash),
`ANTHROPIC_API_KEY`, `CLAUDE_MODEL` (claude-opus-5-5), `CLAUDE_EFFORT` (medium), `REDIS_HOST`, `REDIS_PORT`, `REDIS_ENABLED` (true; false = memory state on purpose, no reconnects, not shown as degraded), `CACHE_TTL_SECONDS` (300),
`TRACING_EXPORTER` (none|console), `MAX_UPLOAD_MB` (10), `CHAOS_ENABLED` (false; coordinator and shards), `API_KEY` (empty = no auth),
`WRITE_QUORUM` (1), `TOMBSTONE_TTL_SECONDS` (604800), `SNAPSHOT_DIR` (empty = no snapshots; shards), `SNAPSHOT_INTERVAL_SECONDS` (30; shards),
`RETRIEVAL_MODE` (hybrid|vector), `RRF_K` (60), `HYBRID_CANDIDATES` (20), `RERANK_MODEL` (empty = off), `RERANK_CANDIDATES` (20),
`CHUNK_STRATEGY` (sentence|fixed), `INDEX_TYPE` (flat|hnsw; shards), `HNSW_M` (32), `HNSW_EF_CONSTRUCTION` (80), `HNSW_EF_SEARCH` (64),
`STRAGGLER_GRACE_MS` (50; negative = always wait), `REPAIR_DIGEST_BUCKETS` (256), `REPAIR_FULL_EVERY` (10),
`COORDINATOR_ID` (auto), `LEADER_LEASE_SECONDS` (10), `STATE_SYNC_SECONDS` (5), `CORS_ORIGINS` (empty = same-origin only; `*` = any),
`MAX_REQUEST_MB` (2), `RATE_LIMIT_PER_MINUTE` (0 = off), `FAISS_THREADS` (1), `EMBED_CACHE_SIZE` (50000), `WAL_ENABLED` (true),
`WAL_FSYNC` (true), `WAL_MAX_MB` (64), `SNAPSHOT_MAX_AGE_SECONDS` (= tombstone TTL), `CATALOG_CACHE_SECONDS` (10),
`API_KEYS` (`key:role,...`; roles reader|writer|admin), `STREAM_TOKEN_SECONDS` (3600), `CHAOS_CONTROL_PORT_OFFSET` (1000), `COORDINATOR_PORT` (8000), `BASELINE_PORT` (8001), `WARM_MODELS` (true), `TRACING_EXPORTER` (none|console|otlp) + standard `OTEL_EXPORTER_OTLP_*`. All are consumed.

Auth (`require_api_key` middleware): keys come from `API_KEYS` (`key:role`) plus `API_KEY` (admin); none = open. Presented as
`Authorization: Bearer <key>` or `X-API-Key` (no query-string keys). Required role: admin for POST/DELETE on `/chaos` and
`/cluster/` routes, writer for document writes, reader otherwise; 401 unknown key, 403 role too low. `GET /cluster/events`
takes `?token=` from `POST /api/v1/auth/stream-token` (`exp.role.hmac`, `STREAM_TOKEN_SECONDS`); `GET /api/v1/auth/whoami`.
`limit_requests`: 413 by `Content-Length` (bulk paths get `MAX_UPLOAD_MB`), 429 on `/query*` via `RateLimiter.allow_shared`
(Redis INCR per minute window, memory fallback) keyed by hashed key or IP. CORS (when `CORS_ORIGINS`) wraps both.
`/metrics`, `/healthz` (200/503 by healthy shards, for LBs) and the UI at `/` stay open.

Prometheus metrics: `rag_query_latency_seconds` (hist), `rag_cache_hits_total{status}`,
`rag_shard_request_duration_seconds{shard_id,status=success|timeout|error}` (hist, observed per shard search),
`rag_node_health_status{shard_id}`, `rag_documents_ingested_total`, `rag_repair_operations_total{action=copied|trimmed}`.

OpenTelemetry: TracerProvider (console exporter when `TRACING_EXPORTER=console`, otherwise spans are dropped),
FastAPI instrumentor (excludes `/metrics`), grpc.aio client instrumentor (coordinator) and server instrumentor (shards) so the trace
continues into each shard, manual spans `embed_batch`, `embed_query`, `rerank`, `llm_generate`. Service names `rag-coordinator`, `rag-<shard_id>`.

## 7. Running

```bash
pip install -r requirements.txt
python shard_node/shard_service.py --shard-id shard_0 --port 50051 --snapshot-dir data/shards   # ×3 (50052, 50053); omit --snapshot-dir for in-memory only
python coordinator/coordinator_service.py                             # :8000 (--port)
python scripts/seed_documents.py
(cd frontend && npm install && npm run dev)                          # UI on :5173 (or `npm run build`, then the coordinator serves it on :8000)
python -m pytest -v                                                   # unit + integration (pytest.ini)
python tests/chaos/chaos_test.py
python -m evaluation.run_eval --dataset mini            # retrieval benchmark (scifact: ~10 min on CPU, downloads ~3 MB)
locust -f tests/load/locustfile.py --host=http://localhost:8000
docker compose --profile ha up --build                               # + 2nd coordinator and nginx LB on :8080; Jaeger http://localhost:16686, Grafana http://localhost:3000, Prometheus :9090
python -m evaluation.ann_benchmark --size 200000                     # flat vs HNSW (after a SciFact run filled the embedding cache)
(cd frontend && npm run build && PYTHON=../.venv/bin/python npx playwright test)   # browser e2e
python scripts/compose_smoke.py                                      # against a running compose stack
```
First run downloads the MiniLM model (~90MB); the coordinator Docker image bakes it in.

## 8. Design properties (as implemented)

- **Write path**: consistent-hash routed, replication N (default 2), success if ≥W targets ack (`WRITE_QUORUM`, default 1; `partial` if some failed); repair converges the rest.
- **Versioning**: last-writer-wins by a version from the shared Redis counter (one order across coordinators, no clock skew). Shards reject older versions.
- **Read path**: broadcast to every healthy shard (vector + BM25 per shard in hybrid mode), drop stale versions, dedup by `chunk_id`, fuse by rank, optional cross-encoder re-rank. Stragglers are skipped once replicas cover the ring.
- **Placement**: converges to the ring through repair (copy then trim). Ring-routed reads would be correct after a repair pass.
- **Durability**: each acked shard write is fsynced to its WAL first; snapshot + WAL replay restores it after a crash (chaos phase 8: SIGKILL right after an ack). Plus N replicas and repair.
- **Coordinator**: one or more instances sharing Redis (tombstones, registry, cache, leader lease); only the lease holder runs background repair. Each rebuilds ring and node health from its own heartbeats. `--profile ha` in compose puts nginx in front of two.
- **Repair cost**: O(shards × buckets) per quiet pass (digests), O(changed buckets' docs) when something changed, full listing on membership changes and every `REPAIR_FULL_EVERY` passes.
