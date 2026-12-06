# Known Issues & Gaps

> Severity: 🔴 broken / wrong results · 🟠 claim in README not backed by code · 🟡 quality / perf.
> The original 26 issues were found on 2026-10-25 and worked through on 2026-10-29 (see "Resolved" at the bottom).
> Numbers are stable: new issues get the next number, resolved ones move down.

## Open

All earlier open issues were worked through on 2026-12-04 (see "Resolved (2026-12-04, known-gaps pass)"). What's left are
deliberate limits of a demo-scale system, each with the reason it's not done:

### 🟡 Known limits
39. **No OCR**: scanned (image-only) PDFs return 422. OCR needs Tesseract + Poppler system packages in the image; out of scope.
50. **Snapshots are still full rewrites**: now rare (every 30 s or when the WAL passes `WAL_MAX_MB`) and off the write path (captured
    under the lock, written outside it), and the WAL carries durability, but a very large shard would want an incremental format.
51. **Embedding throughput is hardware-bound**: ~60-80 chunks/s for MiniLM on this laptop's CPU. The code no longer makes it worse
    (model calls serialized, LRU cache for repeated text); a GPU or an ONNX/quantized model is the next step.
54. **BM25 statistics are per shard**: each shard scores keywords with its own document frequencies. RRF only uses ranks, so it
    works well in practice (SciFact: hybrid ≥ vector), but it isn't identical to one global BM25 index.
56. **Cross-encoder re-ranking costs 0.3-0.8 s/query on CPU** (0.3 s for 20 candidates in isolation, ~0.8 s p50 in the SciFact harness; int8 dynamic quantization measured only 12% faster
    with slightly different scores, so not adopted). It stays opt-in (`RERANK_MODEL`).
58. **Each coordinator has its own view of shard health**: two coordinators can disagree for up to a heartbeat (2 s) about a
    shard that just failed. Harmless for reads (both broadcast) and writes (version-checked); a shared membership service
    (etcd/Consul) would remove it.
59. **WAL fsync on every write**: adds a disk flush (~ms on an SSD) per ingest on each replica. `WAL_FSYNC=false` trades the
    last moments of acked writes for latency (replicas + repair still cover a single-shard crash).
60. **Compose CI job only verified in CI**: Docker isn't installed on the dev machine. Its first run (2026-12-04, `49f01f7`) failed in the
    smoke step; job logs need a GitHub login, so the cause was inferred: the lazily loaded embedding model made the first ingest/query
    exceed the script's 30 s timeout on the runner. Fixed by warming models at startup (readiness waits for it) and per-check retries
    with named failures. The second run's log (shared by the user) showed every check passing except Prometheus: the
    coordinator's `/metrics` was an `app.mount`, which only answers `/metrics/`, so the default scrape path got a 404 and the
    Grafana dashboard never had coordinator data. Now a plain route serving both paths (+ test). Confirm on the next push.
34b. **No end-user accounts**: API keys with roles, not users/OAuth. The UI keeps its key in localStorage.

61. Query stats (`/api/v1/stats`, the Overview charts) are in memory and per coordinator: they reset on restart, and with several coordinators each shows only the traffic it served. Prometheus has the cluster-wide numbers. (2026-12-06)
62. The guided demo's failure steps need `CHAOS_ENABLED=true`; without it the demo stops after "Ask a question" and says why. Two people running the demo on one cluster at once will interfere (same `demo-*` ids). (2026-12-06)

## Resolved (2026-12-04, known-gaps pass)
28. HA: `docker compose --profile ha` runs two coordinators behind nginx; tombstones, registry, versions, rate limits, events and
    the query cache are shared through Redis; a lease picks the repair leader (residual: 58).
34. API keys with roles (`API_KEYS`: reader / writer / admin, 401 vs 403), signed expiring stream tokens instead of `?api_key=`
    in URLs, rate limit shared through Redis (residual: 34b).
35. `baseline_rag.py --port` (default 8001).
37. Catalog listing cached until an event changes it (max `CATALOG_CACHE_SECONDS`); detail re-lists once if stale.
38. Chaos `down` closes the shard's real gRPC listener (connection refused); recovery goes through a control port.
40. Activity events shared through a capped Redis list; history survives coordinator restarts.
45. Playwright e2e in `frontend/e2e` (3 flows against a real cluster), run in CI.
46. Shard write-ahead log: fsynced before applying, replayed after the snapshot by sequence number; chaos test proves an acked
    write survives SIGKILL with no snapshot.
47. StateStore and QueryCache drop to memory on Redis errors (`state_degraded`), reconnect from the heartbeat and re-sync.
    redis-py retries disabled (an unreachable Redis cost ~4 s per call).
48. Tombstones aren't pruned while a shard that may have missed them is down (`down_since` persisted); shards discard local
    state older than `SNAPSHOT_MAX_AGE_SECONDS`.
51. Batch ingest endpoint; serialized model calls (concurrency was costing ~30%); embedding LRU (residual: 51 above).
53. Document versions from a Redis WATCH/MULTI counter: one order across coordinators regardless of clock skew.
54. Root cause was FAISS's OpenMP pool spinning, not BM25: `FAISS_THREADS=1` → hybrid p50 60 → 12 ms; BM25 vectorized anyway.
55. Straggler skipping is off while a repair runs and while a shared "repair pending" marker (set by any partial write) is uncleared.
57. CI starts the full compose stack (`--profile ha --wait`) and runs `scripts/compose_smoke.py` (first run pending: 60).

## Resolved (2026-12-04, Phases C-E)
30. Repair is digest-based and incremental (per-bucket XOR digests; full pass on membership change and every `REPAIR_FULL_EVERY`).
31. Tail-tolerant reads: stragglers skipped once responders cover every replica set (caveat 55). Still a broadcast.
32. `INDEX_TYPE=hnsw` (soft deletes + compaction); ANN benchmark in `evaluation/ann_benchmark.py`.
36. OTLP exporter + Jaeger and Grafana in docker-compose (checked by the CI compose smoke test: 57).
49. Cluster view: Add shard form, two-step Drain and remove, draining state, node_added/node_removed/leader_changed events.
52. Superseded: SciFact is the main benchmark; the mini set stays as the CI gate.

## Resolved (2026-11-28, Phase B)
5. Durability: shards snapshot to `SNAPSHOT_DIR/{shard_id}.npz` (interval + shutdown, atomic rename) and reload at startup; compose mounts a volume per shard. Remaining gap: 46.
27. Tombstones are written through to Redis (`rag:tombstones`) and loaded at coordinator startup; pruned after a TTL (48).
29. Configurable write quorum: `WRITE_QUORUM` / per-request `write_quorum` (clamped to rf); 503 if unreachable up front, 502 if acks fall short.

## Resolved (2026-10-29)
1. Duplicate results: `ScatterGatherEngine.merge_results` dedups by `chunk_id` and drops stale doc versions.
2. docker-compose shard addresses: `SHARD_NODES` env var; compose uses service names.
3. Ingest always reported success: `resp.success` checked, per-shard timeouts, `failed_shards` + `partial`/502.
4. Re-ingest duplicated chunks: shard-side per-doc upsert with versions; older copies on non-target shards are deleted; `DELETE /documents/{id}` added.
6. Ring changes didn't move data: repair loop copies to new ring targets and trims old ones.
7. `FASTEST_REPLICA`/`READ_QUORUM`: claim removed from README (semantic queries can't be ring-routed; see README CAP section).
8. Tracing: FastAPI + grpc.aio client/server instrumentors and manual spans; exporter selectable.
9. `rag_shard_request_duration_seconds` is now observed per shard search.
10. Chaos test now SIGKILLs a shard during a 50-query burst using the full stub map, then checks repair restores placement.
11. Redis Streams / Postgres claims removed; `POSTGRES_URI` removed.
13. Embedding, LLM and Redis calls run in `asyncio.to_thread`.
14. Cache invalidation is O(1) (generation counter), no `KEYS`.
15. Ring keeps a cached hash list; `get_nodes` no longer rebuilds it. `ring_distribution` now reports true key-space share.
16. Heartbeats run concurrently and update state under the lock; reconnect backoff capped at 2s.
17. All config values are used (`EMBEDDING_MODEL_NAME`, `DEFAULT_TOP_K`, `SCORE_THRESHOLD`, `REPLICATION_FACTOR`).
18. Claude model → `claude-opus-5-5` (configurable via `CLAUDE_MODEL`), refusal fallback enabled; `anthropic` added to requirements.
19. `on_event("startup")` replaced with a lifespan handler (also closes channels).
20. Stale `proto/` deleted.
21. `__pycache__` untracked; `.gitignore` and `.dockerignore` added.
22. `generate_pdf_guide.py` defaults to `docs/ARCHITECTURE.md` and takes input/output paths.
23. Multi-target Dockerfile: slim shard image (`requirements-shard.txt`), coordinator image with CPU torch and the model baked in.
24. Frontend CDN scripts pinned (React 18.3.1 production builds, Babel 7.26.10). Superseded by the Vite build (no CDN scripts now).
25. Shards validate embedding dimension; search errors return gRPC `INVALID_ARGUMENT`/`INTERNAL` instead of empty results.
26. `pytest.ini` + `tests/conftest.py` added.
12. Frontend rebuilt as a Vite + React + TS app driven by the SSE API (2026-10-29, branch `ui-rework`); the old single HTML file is removed.
33. Source attribution: the merge now returns `replica_shards`, and the UI shows "also on …" (2026-10-29).
41. UI auth: optional `API_KEY` on the coordinator (bearer / `X-API-Key`, `?api_key=` for the event stream), and a sign-in screen and Sign out in the UI (2026-10-29). Remaining limits are in 34.
42. UI component tests: vitest + jsdom + Testing Library for `ChatView`, `AnswerParts` and `App` (16 frontend tests total). A browser end-to-end suite (Playwright) is still not in the repo; see 45.
43. Below 960px the Ask side panel is a slide-over opened by a **Shards** button (2026-10-29).
44. Chat history is saved in localStorage (last 30 turns), restored on reload, with **Clear conversation** (2026-10-29).
