import os
from typing import List, Tuple
from pydantic import BaseModel


class SystemConfig(BaseModel):
    """Global configuration settings for the Distributed RAG system."""

    # Embedding Configuration
    EMBEDDING_MODEL_NAME: str = os.getenv("EMBEDDING_MODEL_NAME", "all-MiniLM-L6-v2")
    EMBEDDING_DIM: int = int(os.getenv("EMBEDDING_DIM", "384"))
    # "sentence-transformers" (PyTorch, default) or "onnx" (fastembed + onnxruntime: same MiniLM weights, no torch,
    # ~4x less memory; used by the 512 MB free deployment in deploy/render/)
    EMBEDDING_BACKEND: str = os.getenv("EMBEDDING_BACKEND", "sentence-transformers").lower()
    # Threads for the onnx backend (0 = onnxruntime's default)
    EMBEDDING_THREADS: int = int(os.getenv("EMBEDDING_THREADS", "0"))
    # Texts per model call for the onnx backend. fastembed's default (256) makes attention buffers of several hundred
    # MB for a long document, which alone overflows a 512 MB host; 16 keeps the peak small at little speed cost.
    EMBEDDING_BATCH_SIZE: int = int(os.getenv("EMBEDDING_BATCH_SIZE", "16"))
    # Shard index: "flat" (exact) or "hnsw" (approximate graph index; deletes are soft until compaction)
    INDEX_TYPE: str = os.getenv("INDEX_TYPE", "flat")
    HNSW_M: int = int(os.getenv("HNSW_M", "32"))
    HNSW_EF_CONSTRUCTION: int = int(os.getenv("HNSW_EF_CONSTRUCTION", "80"))
    HNSW_EF_SEARCH: int = int(os.getenv("HNSW_EF_SEARCH", "64"))
    # OpenMP threads FAISS uses per search. Shards serve queries concurrently, so 1 is fastest: with more, idle OpenMP
    # workers busy-wait after each search and starve the Python work that follows (hybrid p50 60 ms → 12 ms). 0 = FAISS default.
    FAISS_THREADS: int = int(os.getenv("FAISS_THREADS", "1"))

    # LRU cache of embeddings keyed by text (re-ingested chunks and repeated queries skip the model); 0 = off
    EMBED_CACHE_SIZE: int = int(os.getenv("EMBED_CACHE_SIZE", "50000"))

    # Document Chunking Configuration
    DEFAULT_CHUNK_SIZE: int = int(os.getenv("DEFAULT_CHUNK_SIZE", "500"))
    DEFAULT_CHUNK_OVERLAP: int = int(os.getenv("DEFAULT_CHUNK_OVERLAP", "50"))
    # "sentence" (pack whole sentences) or "fixed" (character windows)
    CHUNK_STRATEGY: str = os.getenv("CHUNK_STRATEGY", "sentence")

    # Vector Search Configuration
    DEFAULT_TOP_K: int = int(os.getenv("DEFAULT_TOP_K", "5"))
    SCORE_THRESHOLD: float = float(os.getenv("SCORE_THRESHOLD", "0.0"))
    # Retrieval: "vector" (FAISS only) or "hybrid" (FAISS + BM25 fused with reciprocal rank fusion)
    RETRIEVAL_MODE: str = os.getenv("RETRIEVAL_MODE", "hybrid")
    RRF_K: int = int(os.getenv("RRF_K", "60"))
    # Per-list depth fetched from each shard before fusion (at least top_k)
    HYBRID_CANDIDATES: int = int(os.getenv("HYBRID_CANDIDATES", "20"))
    # Cross-encoder re-ranking at the coordinator; empty = off (e.g. cross-encoder/ms-marco-MiniLM-L-6-v2)
    RERANK_MODEL: str = os.getenv("RERANK_MODEL", "")
    RERANK_CANDIDATES: int = int(os.getenv("RERANK_CANDIDATES", "20"))

    # Distributed Architecture Configuration
    # Comma-separated "shard_id=host:port" list of shard nodes the coordinator manages
    SHARD_NODES: str = os.getenv(
        "SHARD_NODES", "shard_0=localhost:50051,shard_1=localhost:50052,shard_2=localhost:50053"
    )
    DEFAULT_REPLICATION_FACTOR: int = int(os.getenv("REPLICATION_FACTOR", "2"))
    VIRTUAL_NODES_PER_SHARD: int = int(os.getenv("VIRTUAL_NODES", "100"))
    SHARD_TIMEOUT_SECONDS: float = float(os.getenv("SHARD_TIMEOUT_SECONDS", "1.5"))
    # Tail-tolerant reads: once the shards that answered hold a replica of every key, wait this much longer for
    # the rest, then skip them. Negative = always wait for every shard (up to SHARD_TIMEOUT_SECONDS).
    STRAGGLER_GRACE_MS: float = float(os.getenv("STRAGGLER_GRACE_MS", "50"))
    HEARTBEAT_INTERVAL_SECONDS: float = float(os.getenv("HEARTBEAT_INTERVAL_SECONDS", "2.0"))
    # Periodic anti-entropy pass; membership changes also trigger one immediately. 0 disables the periodic pass.
    REPAIR_INTERVAL_SECONDS: float = float(os.getenv("REPAIR_INTERVAL_SECONDS", "30"))
    # Incremental repair: shards report per-bucket digests and only changed buckets are listed.
    # Every REPAIR_FULL_EVERY-th pass lists everything anyway (1 = always full).
    REPAIR_DIGEST_BUCKETS: int = int(os.getenv("REPAIR_DIGEST_BUCKETS", "256"))
    REPAIR_FULL_EVERY: int = int(os.getenv("REPAIR_FULL_EVERY", "10"))
    # Several coordinators can share one Redis: a lease picks the one that runs background repair, and each one
    # reloads tombstones + node-registry changes from Redis every STATE_SYNC_SECONDS
    COORDINATOR_ID: str = os.getenv("COORDINATOR_ID", "")
    LEADER_LEASE_SECONDS: float = float(os.getenv("LEADER_LEASE_SECONDS", "10"))
    STATE_SYNC_SECONDS: float = float(os.getenv("STATE_SYNC_SECONDS", "5"))
    # Minimum shard acks for an ingest to succeed (clamped to the replication factor). 1 = AP-leaning default.
    WRITE_QUORUM: int = int(os.getenv("WRITE_QUORUM", "1"))
    # Tombstones older than this are dropped by repair (a shard offline longer than this may resurrect a deleted doc)
    TOMBSTONE_TTL_SECONDS: float = float(os.getenv("TOMBSTONE_TTL_SECONDS", str(7 * 24 * 3600)))

    # Shard persistence: each shard snapshots to {SNAPSHOT_DIR}/{shard_id}.npz and reloads it at startup.
    # Empty disables snapshots (in-memory only). Snapshots are written every SNAPSHOT_INTERVAL_SECONDS when
    # something changed, and once more at shutdown.
    SNAPSHOT_DIR: str = os.getenv("SNAPSHOT_DIR", "")
    SNAPSHOT_INTERVAL_SECONDS: float = float(os.getenv("SNAPSHOT_INTERVAL_SECONDS", "30"))
    # With snapshots on, every write is first appended to {SNAPSHOT_DIR}/{shard_id}.wal (fsynced unless WAL_FSYNC=false)
    # and replayed after the snapshot at startup, so an acked write survives a crash. A WAL past WAL_MAX_MB triggers
    # an early snapshot (which rotates it).
    WAL_ENABLED: bool = os.getenv("WAL_ENABLED", "true").lower() in ("1", "true", "yes")
    WAL_FSYNC: bool = os.getenv("WAL_FSYNC", "true").lower() in ("1", "true", "yes")
    WAL_MAX_MB: float = float(os.getenv("WAL_MAX_MB", "64"))
    # Local state (snapshot + WAL) whose last write is older than this is discarded at startup instead of loaded:
    # deletes it missed may have had their tombstones pruned since. Repair refills the shard. Default = tombstone TTL.
    SNAPSHOT_MAX_AGE_SECONDS: float = float(os.getenv("SNAPSHOT_MAX_AGE_SECONDS", os.getenv("TOMBSTONE_TTL_SECONDS", str(7 * 24 * 3600))))

    # LLM Provider Configuration ("mock", "gemini", "claude")
    LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "mock")
    GEMINI_API_KEY: str = os.getenv("GEMINI_API_KEY", "")
    GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
    ANTHROPIC_API_KEY: str = os.getenv("ANTHROPIC_API_KEY", "")
    CLAUDE_MODEL: str = os.getenv("CLAUDE_MODEL", "claude-opus-5-5")
    CLAUDE_EFFORT: str = os.getenv("CLAUDE_EFFORT", "medium")

    # Infrastructure Endpoints
    REDIS_HOST: str = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT: int = int(os.getenv("REDIS_PORT", "6379"))
    # false = single coordinator on in-memory state on purpose: no connection attempts, not reported as degraded
    REDIS_ENABLED: bool = os.getenv("REDIS_ENABLED", "true").lower() not in ("0", "false", "no")
    CACHE_TTL_SECONDS: int = int(os.getenv("CACHE_TTL_SECONDS", "300"))

    # Tracing exporter: "none" (spans created but dropped) or "console"
    TRACING_EXPORTER: str = os.getenv("TRACING_EXPORTER", "none")

    # File upload ingest
    MAX_UPLOAD_MB: float = float(os.getenv("MAX_UPLOAD_MB", "10"))
    # The document catalog (GET /documents) is cached until something changes it, or for at most this long
    # (a safety net for changes this coordinator can't see, e.g. a shard restarted from an old snapshot)
    CATALOG_CACHE_SECONDS: float = float(os.getenv("CATALOG_CACHE_SECONDS", "10"))

    # Dev-only fault injection endpoints (coordinator) and SetFault RPC (shards). Never enable in production.
    CHAOS_ENABLED: bool = os.getenv("CHAOS_ENABLED", "false").lower() in ("1", "true", "yes")
    # With chaos on, each shard also listens on port + this offset for SetFault, so "down" can close its real
    # listener (clients get connection refused, like a crash) and still be recovered. 0 = simulate "down" per RPC.
    # Coordinator: load the embedding model (and re-ranker) at startup instead of on the first request
    WARM_MODELS: bool = os.getenv("WARM_MODELS", "true").lower() == "true"
    CHAOS_CONTROL_PORT_OFFSET: int = int(os.getenv("CHAOS_CONTROL_PORT_OFFSET", "1000"))

    # Optional shared API key. When set, every /api/v1 route needs `Authorization: Bearer <key>` or `X-API-Key: <key>`
    # (or `?api_key=` on GET /cluster/events, since EventSource can't send headers). Empty means no auth (dev default).
    API_KEY: str = os.getenv("API_KEY", "")
    # More keys with roles: "key1:reader,key2:writer,key3:admin". reader = read + query; writer = + ingest/upload/
    # delete; admin = + repair, add/remove shards, chaos. API_KEY above is an admin key.
    API_KEYS: str = os.getenv("API_KEYS", "")
    # Lifetime of the signed tokens the UI uses for the event stream (so the API key never goes in a URL)
    STREAM_TOKEN_SECONDS: int = int(os.getenv("STREAM_TOKEN_SECONDS", "3600"))
    # Comma-separated browser origins allowed to call the API cross-origin; "" = same-origin only, "*" = any
    CORS_ORIGINS: str = os.getenv("CORS_ORIGINS", "")
    # Largest JSON request body (uploads use MAX_UPLOAD_MB instead)
    MAX_REQUEST_MB: float = float(os.getenv("MAX_REQUEST_MB", "2"))
    # Queries per minute per client (API key, else IP) on /query and /query/stream; 0 = unlimited.
    # Counted in Redis (shared by every coordinator) when it's reachable, else per process.
    RATE_LIMIT_PER_MINUTE: int = int(os.getenv("RATE_LIMIT_PER_MINUTE", "0"))

    def shard_nodes(self) -> List[Tuple[str, str, int]]:
        """Parses SHARD_NODES into (shard_id, host, port) tuples."""
        nodes = []
        for entry in filter(None, (e.strip() for e in self.SHARD_NODES.split(","))):
            shard_id, _, address = entry.partition("=")
            host, _, port = address.rpartition(":")
            if not shard_id or not host or not port.isdigit():
                raise ValueError(f"Invalid SHARD_NODES entry '{entry}', expected shard_id=host:port")
            nodes.append((shard_id.strip(), host.strip(), int(port)))
        return nodes


config = SystemConfig()
