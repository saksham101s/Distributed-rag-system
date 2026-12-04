"""Exact (flat) vs HNSW search on one shard-sized index: build time, query latency and recall@10 against exact.

Vectors are real MiniLM embeddings from the benchmark's embedding cache (run `run_eval --dataset scifact` first),
expanded with small random perturbations to reach `--size`. Queries are held-out perturbations.

    python -m evaluation.ann_benchmark --size 200000
"""
import argparse
import json
import statistics
import sys
import time
from pathlib import Path
from typing import Dict, List

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import faiss  # noqa: E402

from evaluation.run_eval import CACHE_DIR, RESULTS_DIR  # noqa: E402
from shared.config import config  # noqa: E402
from shared.faiss_store import FAISSVectorStore  # noqa: E402


def _normalize(v: np.ndarray) -> np.ndarray:
    return (v / np.linalg.norm(v, axis=1, keepdims=True)).astype(np.float32)


def make_vectors(size: int, queries: int, noise: float, seed: int = 0):
    """Real embeddings + perturbed copies (so the data keeps its real cluster structure)."""
    path = CACHE_DIR / f"{config.EMBEDDING_MODEL_NAME.replace('/', '_')}.npz"
    if not path.exists():
        raise SystemExit(f"No embedding cache at {path}; run `python -m evaluation.run_eval --dataset scifact` first")
    with np.load(path, allow_pickle=False) as data:
        base = data["vectors"].astype(np.float32)
    rng = np.random.default_rng(seed)
    picks = rng.integers(0, len(base), size=size + queries)
    vecs = _normalize(base[picks] + rng.normal(scale=noise, size=(size + queries, base.shape[1])).astype(np.float32))
    return vecs[:size], vecs[size:]


def bench(index_type: str, data: np.ndarray, queries: np.ndarray, k: int, ef_values: List[int]) -> List[Dict]:
    store = FAISSVectorStore(dim=data.shape[1], index_type=index_type)
    index = store._new_index()  # same construction and parameters as the shards use
    t0 = time.perf_counter()
    index.add_with_ids(data, np.arange(1, len(data) + 1, dtype=np.int64))
    build_s = time.perf_counter() - t0
    rows = []
    for ef in (ef_values if index_type == "hnsw" else [None]):
        if ef is not None:
            faiss.downcast_index(index.index).hnsw.efSearch = ef
        lat, ids = [], []
        for q in queries:
            s = time.perf_counter()
            _, found = index.search(q[None, :], k)
            lat.append((time.perf_counter() - s) * 1000)
            ids.append(found[0])
        rows.append({"index": index_type, "ef_search": ef, "build_s": round(build_s, 2),
                     "p50_ms": round(statistics.median(lat), 3), "p95_ms": round(sorted(lat)[int(0.95 * (len(lat) - 1))], 3),
                     "ids": ids})
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--size", type=int, default=200_000)
    parser.add_argument("--queries", type=int, default=500)
    parser.add_argument("--noise", type=float, default=0.02)
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--ef", type=int, nargs="+", default=[16, 32, 64, 128])
    args = parser.parse_args()

    faiss.omp_set_num_threads(1)  # one query at a time, like a shard serving a request
    data, queries = make_vectors(args.size, args.queries, args.noise)
    flat = bench("flat", data, queries, args.k, [])[0]
    rows = [flat] + bench("hnsw", data, queries, args.k, args.ef)
    exact_ids = flat["ids"]
    for r in rows:
        overlap = [len(set(found) & set(exact)) / args.k for found, exact in zip(r["ids"], exact_ids)]
        r["recall@10_vs_exact"] = round(float(np.mean(overlap)), 4)
    for r in rows:
        del r["ids"]

    print(f"### ANN benchmark: {args.size:,} vectors × {data.shape[1]} dims, {args.queries} queries, k={args.k}, 1 thread\n")
    print("| index | efSearch | build (s) | p50 (ms) | p95 (ms) | recall@10 vs exact |")
    print("|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['index']} | {r['ef_search'] or '-'} | {r['build_s']} | {r['p50_ms']} | {r['p95_ms']} | {r['recall@10_vs_exact']} |")
    RESULTS_DIR.mkdir(exist_ok=True)
    (RESULTS_DIR / f"ann-{args.size}.json").write_text(json.dumps({"args": vars(args), "rows": rows}, indent=2))


if __name__ == "__main__":
    main()
