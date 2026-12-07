# Project Memory

> Running notebook shared by the user and Claude. **Read this first**, then `ARCHITECTURE.md`.
> Update at the end of every working session: status, decisions, plan progress, and the session log.

## Current status
- Working prototype with real replication: 3 gRPC shards, FastAPI coordinator, Redis cache, FAISS, mock/Gemini/Claude LLM.
- 2026-10-29: 24 of the original 26 known issues are fixed (#5 is only partly fixed, and #12 waits on the UI rework). Upserts, deletes, an anti-entropy repair loop, query dedup, tracing and Docker targets were added.
- 2026-10-29 (later): **Phase A done** (backend for the new UI): document catalog/detail, file upload (.txt/.md/.pdf), streaming answers (SSE),
  a cluster event stream (SSE), and dev-only chaos endpoints.
- UI rework done on branch `ui-rework`; the user committed it as `f25cd8c` + `6bf9cf4`, and the 41-44 follow-ups as `8a67a87` (pushed to `origin/ui-rework`; not merged into `main`).
- 2026-11-28: **Phase B written** on branch `phase-b-robustness` (off `ui-rework`): shard snapshots, tombstones + node registry in Redis, write quorum, runtime add/drain of shards. Uncommitted. **Verified 2026-11-30**: 42 pytest pass + chaos script passes. Committed 2026-12-04 as `15ad88d` (not pushed).
- 2026-12-04: **Phases C, D, E done** on branch `phase-c-retrieval` (off `phase-b-robustness`), committed step by step, merged into local `main`
  (nothing pushed). C: benchmark, hybrid BM25+RRF, cross-encoder re-rank, citations, sentence chunking, HNSW. D: OTLP + Jaeger + Grafana,
  CI workflow, CORS/size/rate limits. E: digest repair, leader lease + state sync, tail-tolerant reads. UI: add/drain shards, search mode picker.
  Tests: 85 pytest + 21 vitest + chaos script pass.
- 2026-12-04 (known-gaps pass): CI fixed (mini eval set was gitignored) and every open known issue resolved or reduced to a
  documented limit (see KNOWN_ISSUES "known-gaps pass"): shard WAL, shared Redis version counter + events + repair marker,
  Redis reconnect, tombstone retention while shards are down, roles + stream tokens, batch ingest, catalog cache, .docx/.html,
  real chaos `down`, HA compose profile (2 coordinators + nginx), compose smoke test + Playwright e2e in CI, FAISS_THREADS=1
  (hybrid p50 60 → 12 ms). Tests: 107 pytest + 21 vitest + 3 Playwright + chaos (9 phases) pass locally. Local commits on `main`
  after `5d3a14e` are **not pushed**; the compose CI job has never run (no Docker locally).
- UI follow-ups done (issues 41-44): optional `API_KEY` auth + sign-in screen, saved chat history, narrow-screen shard panel, component tests.
- (older) Tests: 30 pytest tests pass (19 before Phase A), plus 16 vitest tests in `frontend/` (`npm test`) (`python -m pytest`), plus the chaos script (`python tests/chaos/chaos_test.py`). An end-to-end HTTP smoke test (3 shard processes + uvicorn) also passed.
- Git: the fixes are committed as `7a8c141` on branch `fix-known-issues` (off `main` @ `621471e`). Phase A work is **uncommitted**
  on branch `phase-a-ui-backend`, which branches from `fix-known-issues`. Nothing is pushed to `origin` (github.com/saksham101s/Distributed-rag-system).
  The parent folder `~/Documents/Distributed-rag-system/` is not a repo; the repo is the inner `Distributed-rag-system/`.
- Python env (2026-11-30): `~/Documents/Distributed-rag-system/.venv` (parent folder), made with `python3 -m venv --without-pip` and filled with
  system pip: `python3 -m pip --python ../.venv/bin/python install --extra-index-url https://download.pytorch.org/whl/cpu torch -r requirements.txt`.
  Run tests from the repo root with `../.venv/bin/python -m pytest tests/unit tests/integration`.

## User's plan
- Goal (2026-10-29): "Fix the issues and also plan the next steps to improve the project, after that we will update the UI."
- Order: (1) fix known issues ✅ → (2) the user chose **Phase A before the UI** ✅ → (3) UI rework ✅ (2026-10-29, branch `ui-rework`).
- 2026-11-28: user said "move to phase B and if everything goes correct then move to phase C". (4) Phase B (in progress) → (5) Phase C. D and E not scheduled.
- Approach / constraints: _none given yet_.
- 2026-11-30: the project is mainly a **portfolio / resume** piece. Agreed order: verify + commit Phase B → Phase C (retrieval quality), CI (GitHub Actions),
  merge to `main` + refresh README, UI for add/drain shards (issue 49).

## Roadmap (proposed 2026-10-29; the user approved Phase A, the rest isn't decided yet)
**Phase A: backend features the new UI needs** ✅ done 2026-10-29 (see ARCHITECTURE §3)
1. `GET /api/v1/documents`: list docs with version, chunk count and which shards hold them (from `ListDocuments`).
2. Streaming answers (SSE) for `POST /query`, so the chat UI can render tokens as they arrive.
3. Cluster event stream (SSE): node up/down, repair copied/trimmed, ingest. Replaces 2s polling.
4. File upload ingest (txt/md/pdf) with server-side text extraction.
5. Dev-only chaos endpoints (pause/kill a shard) so the UI can demo failover live.

**Phase B: robustness** (issues 5, 27, 29) — written 2026-11-28, see ARCHITECTURE §5 Snapshots / Heartbeat
6. Shard snapshots: `faiss.write_index` + doc metadata to a volume, on an interval and at shutdown; load at startup.
7. Keep tombstones and node registry in Redis so a coordinator restart doesn't lose them.
8. Configurable write quorum `W` (default 1). Return 502/`partial` when fewer than W shards ack.

**Phase C: retrieval quality** ✅ 2026-12-04
0. ✅ Retrieval benchmark (`evaluation/`): mini set + BEIR SciFact, Recall@k / MRR@10 / nDCG@10, `--mode` for before/after rows.
9. Deterministic chunk ids (`doc_id#chunk_index`) and sentence/token-aware chunking.
10. Hybrid retrieval (BM25 + vectors) and an optional cross-encoder re-ranker. Add a small eval set (recall@k) to measure it.
11. Optional ANN index per shard (HNSW / IVF) behind a config flag (issue 32).
12. Citations: number sources in the prompt, return the cited source ids with the answer.

**Phase D: ops** ✅ 2026-12-04
13. OTLP exporter plus Jaeger and Grafana in docker-compose, with a Grafana dashboard for the existing metrics (issue 36).
14. CI: GitHub Actions running pytest + the chaos script.
15. API key auth, CORS allow-list, request size limits (issue 34).

**Phase E: scale-out (stretch)** ✅ 2026-12-04 (hedged reads = straggler skipping instead)
16. Multiple coordinators sharing state (Redis/etcd), and leader-only repair.
17. Merkle/digest-based repair instead of listing every doc (issue 30); hedged reads (issue 31).

**UI rework** ✅ done 2026-10-29: replaced the single HTML file with a Vite + React + TypeScript app.
Views: chat with streamed answers and source cards (shard badges, scores), document manager (upload, list, delete, placement),
live cluster topology (ring view, node health, vector counts, repair activity), and per-query telemetry (per-shard latency, degraded flag).

## Retrieval results (2026-12-04; full tables: `python -m evaluation.summarize`, raw JSON in `evaluation/results/`)
SciFact nDCG@10: vector 0.675 → hybrid (sentence chunks) 0.694 → vector + re-rank 0.713; HNSW = flat quality (0.693). Re-run after the known-gaps pass: identical quality; hybrid p50 14-28 ms (was ~65), re-rank ~0.8 s.
ANN 200k: flat p50 13.1 ms vs HNSW ef64 0.13 ms, recall 1.000.

### Original baselines (vector only, all-MiniLM-L6-v2, 500/50 char chunks, 3 shards rf=2, 50 chunk candidates)
| Dataset | Recall@1 | Recall@5 | Recall@10 | MRR@10 | nDCG@10 | Notes |
|---|---|---|---|---|---|---|
| mini (22 docs, 46 q) | 0.891 | 0.989 | 1.000 | 0.953 | 0.961 | keyword R@1 0.933, paraphrase R@1 0.871 |
| SciFact (5,183 docs, 300 q) | 0.518 | 0.745 | 0.815 | 0.633 | 0.675 | published MiniLM-L6 nDCG@10 ≈ 0.645, so the harness looks sane; retrieval p50 21 ms / p95 69 ms |

## Decisions log
| Date | Decision | Why |
|---|---|---|
| 2026-12-06 | UI v2 adds libraries: react-router, motion, lucide-react, uPlot, IBM Plex fonts (reverses the earlier "no UI libraries" stance) | User asked for a professional site with real routing, transitions and charts; chosen by the user in Q&A |
| 2026-12-06 | UI v2 design: "engineering console" (blue-graphite dark / paper light, IBM Plex, ink-inverted primary buttons, color only for status and shard identity, facts strips + tables instead of card grids); one orchestrated motion moment (welcome ring scene), everything else user-triggered | User picked this direction; avoid templated "AI" look (no eyebrows, all-caps labels, middle-dot strings, → in links) |
| 2026-12-06 | Routes: `/` public welcome page; console at `/app/*`, sidebar order Workspace (Overview, Documents, Ask, Cluster) / Learn (Guided demo, Architecture) / System (Activity, Settings); coordinator SPA fallback for deep links | User chose "portfolio landing" + "workflow order"; name is "Distributed RAG" (not Argus, that's another repo) |
| 2026-12-06 | Overview metrics come from a new in-memory rolling stats API (10 s buckets × 60), also pushed as a `stats` SSE event | User chose a stats API over querying Prometheus from the browser |
| 2026-10-25 | Docs live in `docs/` (ARCHITECTURE, MEMORY, KNOWN_ISSUES), indexed from `CLAUDE.md` | So future sessions read these instead of re-reading all the code |
| 2026-10-29 | Reads stay broadcast; placement converges via a copy-then-trim repair loop | Semantic queries aren't keyed by doc_id, so ring-routed reads don't apply; repair makes placement match the ring anyway |
| 2026-10-29 | Last-writer-wins by coordinator `time_ns()` `doc_version`; shards reject older versions | Single coordinator ⇒ one clock; this makes upserts and repair safe against races |
| 2026-10-29 | Write succeeds with ≥1 ack (`partial`), repair fills the rest | Keeps the AP bias; a configurable quorum is on the roadmap |
| 2026-10-29 | Removed README claims for FASTEST_REPLICA/READ_QUORUM, Redis Streams and Postgres instead of building them | They don't fit the design (or weren't needed); the README should only claim what exists |
| 2026-10-29 | Claude provider defaults to `claude-opus-5-5`, effort `medium`, server-side refusal fallback on | Current default model; configurable via `CLAUDE_MODEL` / `CLAUDE_EFFORT` |
| 2026-10-29 | SSE (not WebSockets) for answer streaming and cluster events | One-way server→browser traffic; works with plain `fetch`/`EventSource`, no extra dependency |
| 2026-10-29 | Chaos = shard-side `SetFault` RPC behind `CHAOS_ENABLED` (default off), not killing processes | Works the same in Docker and locally; the coordinator doesn't need process control |
| 2026-10-29 | UI: Vite + React + TS with no UI/icon/chart libraries; hand-written CSS tokens, light + dark | Small bundle (~58 KB gzip JS) and nothing to keep in sync; the views are simple enough |
| 2026-10-29 | The coordinator serves `frontend/dist` at `/`; the Vite dev server proxies `/api` | One origin in both modes, no CORS setup, one port in Docker |
| 2026-10-29 | Auth = one optional shared `API_KEY` (bearer or `X-API-Key`; `?api_key=` only for the SSE stream), empty by default | Closes the open-API gap without a user system; EventSource can't send headers. Users/roles stay out of scope for now |
| 2026-10-29 | Chat history in localStorage (30 turns), saved only when a turn starts or ends | Survives reloads with no backend storage; not saving per token keeps streaming cheap |
| 2026-11-28 | Snapshots = one `.npz` per shard (`faiss.serialize_index` + JSON metadata, no pickle), interval + shutdown, tmp+fsync+rename | Atomic, single file, no new deps; replicas + repair cover the interval window, so no WAL yet |
| 2026-11-28 | Coordinator state in Redis hashes (`rag:tombstones`, `rag:nodes` as overrides on top of `SHARD_NODES`) with memory fallback | Reuses the existing Redis; overrides keep `SHARD_NODES` meaningful instead of Redis silently taking over |
| 2026-11-28 | Write quorum W clamped to rf; 503 (nothing written) if fewer than W healthy targets, 502 (no rollback) if acks fall short | Don't write when the quorum is impossible; rolling back acked copies would race with repair |
| 2026-11-28 | Added runtime `POST/DELETE /cluster/nodes` (drain = leave ring → repair → unregister) | A persisted "node registry" needs a way to change membership; drain reuses the repair loop |
| 2026-12-04 | Benchmark = BEIR format; built-in handwritten `mini` set for tests/CI + public SciFact for headline numbers | Mini is fast and hermetic; a public benchmark makes README numbers credible and comparable |
| 2026-12-04 | The benchmark runs the real coordinator + in-process gRPC shards, scoring docs by their best chunk | Measures what users get (chunking, replication, merge), not a shortcut path |
| 2026-12-04 | Hybrid = per-shard BM25 + coordinator RRF (k=60), on by default; re-rank opt-in via `RERANK_MODEL` | BM25 scores aren't comparable across shards; rank fusion is. Re-rank is the biggest gain but ~0.8 s/query on CPU |
| 2026-12-04 | Chunk ids `doc_id#i`, sentence chunking default | Deterministic ids make upserts and repair diffs stable; sentence chunks help hybrid |
| 2026-12-04 | HNSW soft deletes + compaction (20% dead, before snapshots); flat stays default | FAISS HNSW can't remove; flat is exact and fast enough at demo scale |
| 2026-12-04 | Repair: per-bucket XOR digests, baseline taken at pass start, full pass on membership change / every 10th | Quiet clusters cost O(buckets); start-of-pass baseline can't miss concurrent writes |
| 2026-12-04 | Multi-coordinator via Redis lease (`SET NX PX`) for repair only, not consensus | Repair is idempotent and version-guarded, so brief double leadership is harmless |
| 2026-12-04 | Skip stragglers only when responders cover every ring replica set and the last repair was clean | Lower tail latency without silently missing docs in the normal case (caveat: issue 55) |
| 2026-12-04 | Benchmark embeds through an on-disk cache keyed by model + text | CPU embedding dominates benchmark time; cache makes the matrix re-runnable |
| 2026-12-04 | Shard WAL (length+crc32 framed JSON, fsync per write, rotate at snapshot, replay by seq) instead of shorter snapshot intervals | Makes an acked write durable on that shard without rewriting the index per write |
| 2026-12-04 | Versions from a Redis WATCH/MULTI counter, not Lua | Lua numbers are doubles and lose precision on 64-bit time_ns values |
| 2026-12-04 | StateStore keeps a full memory copy; Redis authoritative when reachable; writes the copy back on reconnect | Survives Redis blips without losing tombstones; other coordinators' clears still propagate |
| 2026-12-04 | `FAISS_THREADS=1` | FAISS's OpenMP pool spun against the BM25/gRPC threads; single-threaded search is 5x faster at this scale |
| 2026-12-04 | Roles via `API_KEYS` + HMAC stream tokens, not OAuth | Covers least privilege and keys-in-URLs without an identity provider |
| 2026-12-04 | HA in compose via profile `ha` (nginx, 2 coordinators); default compose stays single-coordinator | Keeps the simple path simple; the HA path is exercised by CI |
| 2026-12-04 | Not adopted: int8 re-ranker quantization (only 12% faster), concurrent embedding (30% slower) | Measured, not worth it |
| 2026-10-29 | Proto regenerated with grpcio-tools 1.85 ⇒ requires grpcio ≥ 1.85, protobuf ≥ 7.35.1 | Generated code enforces these minimums at import |

## Session log
- **2026-10-25**: Read the whole codebase. Created `CLAUDE.md`, `docs/ARCHITECTURE.md`, `docs/MEMORY.md` and `docs/KNOWN_ISSUES.md` (26 issues). Waiting for the user's plan.
- **2026-10-29**: User asked to fix the issues and plan the next steps, with the UI after. Fixed 1-4, 6-11 and 13-26, and partly fixed 5 (re-replication done, no disk persistence). Added 3 RPCs (Delete/List/Fetch), doc versions, upsert, `DELETE /documents/{id}`, `POST /cluster/repair`, the repair loop with tombstones, `merge_results` dedup, generation-based cache invalidation, OTel instrumentation, multi-target Dockerfile, `requirements-shard.txt`, `pytest.ini`/`conftest.py`, and new tests (`test_faiss_store.py`, `test_repair.py`). Rewrote the chaos test, fixed README claims, and deleted `proto/` and the tracked pycache. Logged new issues 27-36. Wrote the roadmap above. Nothing committed.
- **2026-10-29 (later)**: User said "commit it, then do phase A before the UI". Committed the fixes as `7a8c141` on new branch `fix-known-issues` (not pushed). On branch `phase-a-ui-backend`: added `GET /documents` and `GET /documents/{id}`, `POST /documents/upload`, `POST /query/stream` (SSE), `GET /cluster/events` (SSE) with `coordinator/events.py`, `GET /chaos` and `POST /chaos/shards/{id}` with the shard `SetFault` RPC. Also `shared/text_extraction.py`, `LLMGenerator.stream_answer`, `ListDocuments.metadata_json`, `FetchDocument.omit_embeddings`, and new deps python-multipart and pypdf. 10 new tests (29 total pass). Real-process smoke test passed: upload, streaming, a client disconnecting mid-stream, the event stream during a chaos down/up cycle, and clean shutdown. Logged issues 37-40.
- **2026-10-29 (UI)**: User said "yes" (commit Phase A, then the UI). Phase A was already committed and pushed by the user as `fc9b117`. New branch `ui-rework`: replaced `frontend/index.html` with a Vite + React + TS app (Ask with streaming, citations and per-shard telemetry; Documents with upload, paste, catalog, drawer and delete; Cluster with ring chart, shard cards and chaos controls, repair, and the live feed). Backend tweaks: `replica_shards` on sources (fixes issue 33), `telemetry.shards_registered`, the coordinator serves `frontend/dist` at `/`, and a Dockerfile `ui` stage. Checked in headless Chromium (Playwright in the scratchpad, not the repo): upload, paste, ask, take down → degraded query → recover, light/dark, 390px mobile. No console errors. 29 pytest + 5 vitest pass. Not committed yet. Logged issues 41-44.
- **2026-10-29 (UI follow-ups)**: The user hit `ECONNREFUSED :8000` from the Vite proxy because the coordinator wasn't running (not a bug; explained how to start it). Then they asked to do issues 41-44. Added `API_KEY` config + `require_api_key` middleware (+ `test_api_key_auth`), `API_KEY` in docker-compose; frontend `lib/auth.ts`, `SignIn`, Sign out, `lib/chatHistory.ts` + Clear conversation, the slide-over shard panel below 960px, and component tests (jsdom + @testing-library/react; `src/test/helpers.ts`, `ChatView`/`AnswerParts`/`App` tests). 30 pytest + 16 vitest pass; tsc and the build are clean. A headless Chromium check with `API_KEY` set passed: wrong key rejected, sign in, ask, reload keeps the turn, 390px panel opens and closes, sign out. No page errors. Fixed the 390px top bar (hid the brand) and the toolbar wrap. Logged issue 45 (no e2e/CI). Not committed.
- **2026-11-28**: User asked for an overview and next steps, then "move to phase B and if everything goes correct then move to phase C". New branch `phase-b-robustness`. Added `FAISSVectorStore.save/load` + dirty tracking, shard `snapshot_path`/`--snapshot-dir`, the snapshot loop and SIGTERM-safe shutdown, `coordinator/state_store.py` (Redis-backed tombstones + node registry, shared `connect_redis`), `WRITE_QUORUM`/`write_quorum`, `TOMBSTONE_TTL_SECONDS`, `POST/DELETE /cluster/nodes`, and compose volumes (+ Redis AOF). Tests: `tests/unit/test_persistence_units.py`, `tests/integration/test_robustness.py`, `tests/fakes.py`. Logged issues 46-50; resolved 5, 27, 29. The parent `.venv` is empty (no pip) and downloading uv was blocked, so the tests hadn't run when this entry was written.
- **2026-11-30**: User asked for an overview, remaining work and upgrade ideas, then a Q&A. Answers: Claude sets up the env; next = Phase C, CI, merge to main + README, add/drain UI; goal = portfolio. Built the parent `.venv` with system pip (see Current status). Phase B verified: 42 pytest pass, chaos script passes. No code changes.
- **2026-12-04**: User said yes: committed Phase B as `15ad88d` on `phase-b-robustness`. New branch `phase-c-retrieval`: added `evaluation/` (datasets, metrics, runner, mini set of 22 docs / 46 queries, results), `tests/unit/test_eval_metrics.py`, `tests/integration/test_retrieval_quality.py`. Baselines recorded above. 49 pytest pass. Logged issues 51-52. Not committed.
- **2026-12-04 (cont.)**: User authorized autonomous completion of all phases with local commits ("complete all the phase after that we will talk about the project in depth"). Commits on `phase-c-retrieval`: `da722aa` benchmark, `2a8a8b8` hybrid, `14e9fa3` re-rank/citations/embedding cache, `a019282` chunking + HNSW, `766e5fe` Phase D, `7df7e5c` Phase E, `7117c77` UI, then docs/README/results. Full SciFact matrix + 200k ANN benchmark run; added `evaluation/summarize.py`. README rewritten for the portfolio (results tables, mermaid architecture, trade-offs). Resolved issues 30, 31, 32, 36, 49, 52; logged 53-57. Merged into local `main`. Not pushed.
- **2026-12-04 (known gaps)**: User reported CI failing ("Backend tests + chaos + retrieval gate", screenshot in untracked `problem/`) and asked to fix it and resolve all known gaps before an in-depth discussion. Cause: `.gitignore` `data/` also ignored `evaluation/data/mini`; anchored to `/data/`. Bumped actions off Node 20. Then commits: perf (FAISS threads, vectorized BM25), WAL + shared versions/events + Redis reconnect + tombstone retention, batch ingest/embedding cache/catalog cache/docx+html, roles + stream tokens + shared rate limit, chaos real listener close, HA compose + `/healthz` + compose smoke + Playwright e2e in CI. redis-py retries disabled (test suite 3m22s → ~30 s). Re-ran the benchmark matrix. Not pushed.
- **2026-12-04 (repo polish)**: User asked to make the GitHub repo look like Argus. README restructured in Argus's layout (centered header, badges, failover GIF, Why / How a query works / Does it work? / Screenshots / Features / Engineering notes / Tech stack / Status); screenshots and GIF recorded from a real 3-shard cluster with the mock LLM, in `docs/images/`. Added LICENSE (MIT), CONTRIBUTING.md, SECURITY.md. Moved `yo.pdf` and `SYSTEM_ARCHITECTURE_GUIDE.html` to `docs/legacy/`. No code changes.
- **2026-12-04 (CI, compose job)**: User reported "Docker images + compose stack smoke test" failing (screenshot `problem/image copy.png`). Logs need GitHub auth (no `gh` locally); API showed the stack started and the smoke step exited 1. Reproduced the HA path without Docker (fakeredis TCP server in the scratchpad + 3 shards + 2 coordinators): passes, so the likely cause was cold model loading on the first ingest/query vs the 30 s timeout. Added `WARM_MODELS` (background model load at startup; `/healthz` 503 `warming_up` until done), longer compose healthcheck budget, and a smoke script that retries each check and prints which one failed and why.
- **2026-12-04 (CI, compose job, 2nd run)**: User shared the job log (`problem/image copy 2.png`): all smoke checks passed (warm-up fix worked) except "Prometheus scrapes the coordinator: target not up". Cause: `app.mount("/metrics", make_asgi_app())` returns 404 for `/metrics` (only `/metrics/` matches), so Prometheus never scraped the coordinator. Replaced with a `GET /metrics` + `/metrics/` route using `generate_latest`; added `test_metrics_served_at_the_path_prometheus_scrapes`. 109 pytest pass.
- **2026-12-06 (UI v2)**: User asked for a welcome page, dashboard, guided demo page, a sidebar with the workspaces in order, a professional non-"AI slop" redesign with better transitions, and to finish any remaining phases (none remained; only deliberate limits). Answers from Q&A: engineering console look, portfolio landing, guided live walkthrough, libraries react-router/motion/lucide/uPlot, name "Distributed RAG", workflow-order sidebar, new stats API, branch `ui-v2` with local commits. Built: `coordinator/stats.py` + `GET /api/v1/stats` + `stats` SSE event + SPA fallback + `virtual_nodes` in status; frontend rewritten around `context/`, `layout/`, `pages/`, `styles/` (old `styles.css` removed); TS ring mirrors the Python ring. Verified: 113 pytest, 26 vitest, 4 Playwright e2e against a real 3-shard stack, screenshots in light/dark/mobile including a full guided-demo run. Logged issues 61-62. Not pushed.
- **2026-12-07 (README media)**: User said yes to re-recording the README screenshots. Added `npm run media` (Playwright against the e2e stack, ingests the mini corpus) + `scripts/frames_to_gif.py` (Pillow, dev only), new images: welcome, overview, demo, ask, cluster, documents + failover GIF. Added `REDIS_ENABLED=false` so a deliberately memory-only stack isn't shown as "Redis down, retrying" (e2e stack uses it). Demo autoplay no longer pauses after its last step. README updated (screenshots, counts 114 py + 26 ui, tech stack, run notes). Not pushed.

- **2026-12-07 (live demo)**: User wanted live + demo links like Argus. Hugging Face Docker Spaces now need a paid plan, and free hosts give 512 MB, so the cluster was slimmed for Render's free tier (user chose this): `shard_node/multi_shard.py` (3 shards in one process, `serve(stop=...)`), `EMBEDDING_BACKEND=onnx` (fastembed, same MiniLM, no torch), `deploy/render/` + `render.yaml`, `seed_documents.py --url`. Measured locally: 355 MB → ~200 MB before the model (~350 MB with ONNX MiniLM). Tests: +5 (`test_embedding_backends.py`, `test_multi_shard.py`). Defaults unchanged for every other setup.
- **2026-12-07 (deploy fix)**: First Render deploy went OOM (>512 MB) while seeding: fastembed embeds 256 texts per call by default, so the 107-chunk ARCHITECTURE.md built attention buffers of a few hundred MB. Added `EMBEDDING_BATCH_SIZE` (16) and `MALLOC_ARENA_MAX=2` in the demo image.
