"""Retrieval benchmark for the distributed RAG system.

Starts N in-process gRPC shards, ingests a dataset through the real coordinator (chunking, embedding,
ring placement, replication), runs every query through scatter-gather + merge, collapses the chunk
ranking into a document ranking, and scores it with Recall@k / MRR@10 / nDCG@10.

    python -m evaluation.run_eval --dataset mini
    python -m evaluation.run_eval --dataset scifact          # downloads BEIR SciFact to data/beir/ on first use
"""
import argparse
import asyncio
import hashlib
import json
import logging
import os
import statistics
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Hermetic by default: no Redis (memory cache/state), no LLM calls. Real values in the environment still win.
os.environ.setdefault("REDIS_HOST", "127.0.0.1")
os.environ.setdefault("REDIS_PORT", "1")
os.environ.setdefault("LLM_PROVIDER", "mock")
os.environ.setdefault("REPAIR_INTERVAL_SECONDS", "0")

import grpc  # noqa: E402
import numpy as np  # noqa: E402

from coordinator.coordinator_service import CoordinatorState  # noqa: E402
from evaluation.datasets import Dataset, load_dataset  # noqa: E402
from evaluation.metrics import Run, evaluate  # noqa: E402
from proto_gen import vector_service_pb2_grpc  # noqa: E402
from shard_node.shard_service import VectorStoreServicer  # noqa: E402
from shared.config import config  # noqa: E402
from shared.document_processor import DocumentProcessor  # noqa: E402
from shared.embeddings import embeddings_engine  # noqa: E402
from shared.reranker import Reranker  # noqa: E402

logger = logging.getLogger("RetrievalEval")
RESULTS_DIR = Path(__file__).resolve().parent / "results"
CACHE_DIR = Path(__file__).resolve().parent.parent / "data" / "embedding_cache"  # gitignored
MODES = ("vector", "hybrid", "vector-rerank", "hybrid-rerank")
DEFAULT_RERANK_MODEL = "cross-encoder/ms-marco-MiniLM-L-6-v2"


class EmbeddingCache:
    """Disk cache for chunk embeddings (keyed by model + text hash), patched over `embeddings_engine.embed_batch`
    for the duration of a run. Repeat benchmark runs then skip the embedding cost, which dominates on CPU."""

    def __init__(self, enabled: bool = True):
        self.enabled = enabled
        self.path = CACHE_DIR / f"{config.EMBEDDING_MODEL_NAME.replace('/', '_')}.npz"
        self.vectors: Dict[str, np.ndarray] = {}
        self.added = 0
        self._original = None

    def __enter__(self):
        if not self.enabled:
            return self
        if self.path.exists():
            with np.load(self.path, allow_pickle=False) as data:
                self.vectors = dict(zip(data["keys"].tolist(), data["vectors"]))
            logger.info("Embedding cache: %d vectors loaded", len(self.vectors))
        self._original = embeddings_engine.embed_batch

        def cached(texts: List[str]) -> np.ndarray:
            keys = [hashlib.sha1(t.encode("utf-8")).hexdigest() for t in texts]
            todo = [i for i, k in enumerate(keys) if k not in self.vectors]
            if todo:
                fresh = self._original([texts[i] for i in todo])
                for i, vec in zip(todo, fresh):
                    self.vectors[keys[i]] = vec
                self.added += len(todo)
            if not texts:
                return self._original(texts)
            return np.stack([self.vectors[k] for k in keys]).astype(np.float32)

        embeddings_engine.embed_batch = cached
        return self

    def __exit__(self, *exc):
        if not self.enabled:
            return
        embeddings_engine.__dict__.pop("embed_batch", None)  # back to the class method
        if self.added:
            CACHE_DIR.mkdir(parents=True, exist_ok=True)
            keys = list(self.vectors)
            np.savez(self.path, keys=np.array(keys), vectors=np.stack([self.vectors[k] for k in keys]))
            logger.info("Embedding cache: saved %d vectors (%d new)", len(keys), self.added)


class EvalCluster:
    """N in-process shard servers plus a CoordinatorState wired to them."""

    def __init__(self, shards: int = 3):
        self.shard_ids = [f"shard_{i}" for i in range(shards)]
        self.servers: List[grpc.aio.Server] = []
        self.coord: Optional[CoordinatorState] = None

    async def __aenter__(self) -> CoordinatorState:
        self.coord = CoordinatorState()
        for shard_id in self.shard_ids:
            server = grpc.aio.server()
            vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(VectorStoreServicer(shard_id=shard_id), server)
            port = server.add_insecure_port("127.0.0.1:0")
            await server.start()
            self.servers.append(server)
            await self.coord.register_node(shard_id, "127.0.0.1", port)
        return self.coord

    async def __aexit__(self, *exc):
        await self.coord.close()
        for server in self.servers:
            await server.stop(0)


async def ingest_corpus(coord: CoordinatorState, corpus: Dict[str, str], replication_factor: int, concurrency: int = 4) -> int:
    """Ingests every document; returns the number of chunks created."""
    sem = asyncio.Semaphore(concurrency)
    done = 0

    async def one(doc_id: str, text: str) -> int:
        nonlocal done
        async with sem:
            result = await coord.ingest(doc_id, text, replication_factor=replication_factor)
        if result.failed_shards:
            raise RuntimeError(f"Ingest of {doc_id} failed on {result.failed_shards}")
        done += 1
        if done % 500 == 0:
            logger.info("  ingested %d/%d documents", done, len(corpus))
        return result.chunks_created

    return sum(await asyncio.gather(*(one(d, t) for d, t in corpus.items())))


def chunks_to_doc_ranking(doc_ids: List[str]) -> List[str]:
    """A document ranks where its best chunk ranks (first occurrence wins)."""
    return list(dict.fromkeys(doc_ids))


async def retrieve(
    coord: CoordinatorState, queries: Dict[str, str], candidates: int, mode: str = "vector", rerank_candidates: int = 30
):
    """Runs every query through the cluster. Returns the doc ranking per query and per-query latencies (ms).

    `*-rerank` modes re-order the top `rerank_candidates` chunks with a cross-encoder (the rest keep their order).
    """
    if mode not in MODES:
        raise ValueError(f"Unknown mode {mode!r}; available: {MODES}")
    base_mode = mode.removesuffix("-rerank")
    reranker = Reranker(config.RERANK_MODEL or DEFAULT_RERANK_MODEL) if mode.endswith("-rerank") else None
    qids = list(queries)
    vectors = embeddings_engine.embed_batch([queries[q] for q in qids])
    stubs = await coord.get_active_stubs()
    run: Run = {}
    latencies: List[float] = []
    for qid, vec in zip(qids, vectors):
        start = time.perf_counter()
        results, telemetry = await coord.scatter_gather.execute_scatter_gather(
            vec, stubs, top_k=candidates, query_text=queries[qid], mode=base_mode, candidates=candidates)
        if reranker is not None:
            head = results[:rerank_candidates]
            results = reranker.rerank(queries[qid], head, len(head)) + results[rerank_candidates:]
        latencies.append((time.perf_counter() - start) * 1000)
        if telemetry.get("degraded"):
            raise RuntimeError(f"Query {qid} ran degraded: {telemetry.get('errors')}")
        run[qid] = chunks_to_doc_ranking([r.doc_id for r in results])
    return run, latencies


def _pct(values: List[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))]


async def run_eval(
    dataset: Dataset,
    mode: str = "vector",
    shards: int = 3,
    replication_factor: int = 2,
    candidates: int = 50,
    limit_queries: Optional[int] = None,
    embedding_cache: bool = False,
    chunking: Optional[str] = None,
) -> Dict[str, Any]:
    """Builds a cluster, ingests the corpus, evaluates the queries; returns a JSON-serializable report."""
    queries = dict(list(dataset.queries.items())[:limit_queries]) if limit_queries else dataset.queries
    with EmbeddingCache(embedding_cache):
        async with EvalCluster(shards) as coord:
            coord.doc_processor = DocumentProcessor(config.DEFAULT_CHUNK_SIZE, config.DEFAULT_CHUNK_OVERLAP, strategy=chunking)
            chunking = coord.doc_processor.strategy
            t0 = time.perf_counter()
            chunks = await ingest_corpus(coord, dataset.corpus, replication_factor)
            ingest_s = time.perf_counter() - t0
            run, latencies = await retrieve(coord, queries, candidates, mode)

    report: Dict[str, Any] = {
        "dataset": dataset.name,
        "mode": mode,
        "chunking": chunking,
        "index_type": config.INDEX_TYPE,
        "documents": len(dataset.corpus),
        "chunks": chunks,
        "shards": shards,
        "replication_factor": replication_factor,
        "candidates": candidates,
        "metrics": evaluate(run, dataset.qrels, query_ids=queries),
        "by_kind": {},
        "ingest_seconds": round(ingest_s, 2),
        "embedding_cache": embedding_cache,
        "retrieval_latency_ms": {
            "p50": round(statistics.median(latencies), 2),
            "p95": round(_pct(latencies, 95), 2),
        },
        "run": {q: docs[:10] for q, docs in run.items()},  # top 10 is all the metrics look at
    }
    for kind in sorted(set(dataset.query_kinds.values())):
        ids = [q for q in queries if dataset.query_kinds.get(q) == kind]
        report["by_kind"][kind] = evaluate(run, dataset.qrels, query_ids=ids)
    return report


def format_report(report: Dict[str, Any]) -> str:
    """Markdown summary (metrics table, per-kind breakdown, cost)."""
    m = report["metrics"]
    cols = [k for k in m if k != "queries"]
    lines = [
        f"### {report['dataset']} · mode={report['mode']} · chunking={report['chunking']} · index={report['index_type']}",
        f"{report['documents']} docs → {report['chunks']} chunks on {report['shards']} shards (rf={report['replication_factor']}), "
        f"{m['queries']} queries, {report['candidates']} chunk candidates per query",
        "",
        "| slice | " + " | ".join(cols) + " | queries |",
        "|---|" + "---|" * (len(cols) + 1),
        "| all | " + " | ".join(f"{m[c]:.3f}" for c in cols) + f" | {m['queries']} |",
    ]
    for kind, km in report["by_kind"].items():
        lines.append(f"| {kind} | " + " | ".join(f"{km[c]:.3f}" for c in cols) + f" | {km['queries']} |")
    lat = report["retrieval_latency_ms"]
    lines += ["", f"Ingest {report['ingest_seconds']}s{' (embedding cache)' if report.get('embedding_cache') else ''} · retrieval p50 {lat['p50']} ms, p95 {lat['p95']} ms (in-process gRPC, CPU)"]
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dataset", default="mini", help="mini | scifact | nfcorpus | ... | path to a BEIR folder")
    parser.add_argument("--mode", default="vector", choices=MODES)
    parser.add_argument("--chunking", default=None, choices=("sentence", "fixed"), help="default: CHUNK_STRATEGY")
    parser.add_argument("--index", default=None, choices=("flat", "hnsw"), help="shard index type (default: INDEX_TYPE)")
    parser.add_argument("--shards", type=int, default=3)
    parser.add_argument("--replication-factor", type=int, default=2)
    parser.add_argument("--candidates", type=int, default=50, help="chunks retrieved per query before collapsing to docs")
    parser.add_argument("--limit-queries", type=int, default=None)
    parser.add_argument("--no-save", action="store_true", help="don't write evaluation/results/<dataset>-<mode>.json")
    parser.add_argument("--no-embedding-cache", action="store_true",
                        help="embed everything fresh instead of reusing data/embedding_cache/ (ingest time is then real)")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.WARNING, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s", force=True)
    logger.setLevel(logging.INFO)
    logging.getLogger("EvalDatasets").setLevel(logging.INFO)

    if args.index:
        config.INDEX_TYPE = args.index
    dataset = load_dataset(args.dataset)
    logger.info("Loaded %s: %d docs, %d queries", dataset.name, len(dataset.corpus), len(dataset.queries))
    report = asyncio.run(run_eval(dataset, args.mode, args.shards, args.replication_factor, args.candidates, args.limit_queries, embedding_cache=not args.no_embedding_cache,
                                 chunking=args.chunking))
    print(format_report(report))
    if not args.no_save:
        RESULTS_DIR.mkdir(exist_ok=True)
        out = RESULTS_DIR / f"{dataset.name}-{args.mode}-{report['chunking']}-{report['index_type']}.json"
        out.write_text(json.dumps(report, indent=2))
        logger.info("Saved %s", out)


if __name__ == "__main__":
    main()
