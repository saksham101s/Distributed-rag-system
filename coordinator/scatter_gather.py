import asyncio
import json
import logging
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import numpy as np

from proto_gen import vector_service_pb2, vector_service_pb2_grpc
from shared.faiss_store import SearchResult
from shared.config import config
from shared.telemetry import RAG_SHARD_LATENCY

logger = logging.getLogger("ScatterGather")


class ScatterGatherEngine:
    """Executes parallel scatter-gather queries across vector shard nodes with partial failure isolation."""

    def __init__(self, timeout_seconds: float = 1.5, score_threshold: float = config.SCORE_THRESHOLD):
        self.timeout_seconds = timeout_seconds
        self.score_threshold = score_threshold

    @staticmethod
    def latest_versions(results: List[SearchResult]) -> Dict[str, int]:
        """Newest doc_version seen per doc_id."""
        latest: Dict[str, int] = {}
        for r in results:
            latest[r.doc_id] = max(latest.get(r.doc_id, 0), r.doc_version)
        return latest

    @staticmethod
    def merge_results(
        results: List[SearchResult],
        top_k: int,
        score_threshold: float = 0.0,
        latest_version: Optional[Dict[str, int]] = None,
        by_keyword: bool = False,
    ) -> List[SearchResult]:
        """Merges per-shard hits: drops chunks from stale doc versions, dedups replicas by chunk_id, sorts, cuts to top_k.

        Sorts by cosine `score` (threshold applies), or by `keyword_score` when `by_keyword` (no threshold).
        `latest_version` lets hybrid retrieval judge staleness across both lists.
        """
        latest_version = latest_version or ScatterGatherEngine.latest_versions(results)

        def key(r: SearchResult) -> float:
            return (r.keyword_score or 0.0) if by_keyword else r.score

        best: Dict[str, SearchResult] = {}
        holders: Dict[str, List[str]] = {}
        for r in results:
            if r.doc_version < latest_version.get(r.doc_id, 0) or (not by_keyword and r.score < score_threshold):
                continue
            holders.setdefault(r.chunk_id, []).append(r.shard_id)
            kept = best.get(r.chunk_id)
            if kept is None or key(r) > key(kept):
                best[r.chunk_id] = r

        merged = sorted(best.values(), key=key, reverse=True)[:top_k]
        return [
            r.model_copy(update={"replica_shards": sorted(s for s in holders[r.chunk_id] if s and s != r.shard_id)})
            for r in merged
        ]

    @staticmethod
    def rrf_fuse(ranked_lists: List[List[SearchResult]], top_k: int, k: int = 60) -> List[SearchResult]:
        """Reciprocal rank fusion: score(chunk) = sum over lists of 1 / (k + rank). Rank-based, so BM25 and cosine
        scales (and per-shard BM25 statistics) never have to be compared directly."""
        fused: Dict[str, float] = {}
        first: Dict[str, SearchResult] = {}
        keyword_scores: Dict[str, float] = {}
        for ranked in ranked_lists:
            for rank, r in enumerate(ranked, start=1):
                fused[r.chunk_id] = fused.get(r.chunk_id, 0.0) + 1.0 / (k + rank)
                first.setdefault(r.chunk_id, r)
                if r.keyword_score is not None:
                    keyword_scores[r.chunk_id] = r.keyword_score
        order = sorted(fused, key=lambda c: fused[c], reverse=True)[:top_k]
        return [
            first[c].model_copy(update={"fused_score": round(fused[c], 6), "keyword_score": keyword_scores.get(c)})
            for c in order
        ]

    @staticmethod
    def _from_pb(item: vector_service_pb2.SearchResultItem, shard_id: str, keyword: bool = False) -> SearchResult:
        return SearchResult(
            chunk_id=item.chunk_id,
            doc_id=item.doc_id,
            text=item.text,
            score=item.score,
            keyword_score=item.keyword_score if keyword else None,
            chunk_index=item.chunk_index,
            metadata=json.loads(item.metadata_json) if item.metadata_json else {},
            shard_id=shard_id,
            doc_version=item.doc_version,
        )

    async def execute_scatter_gather(
        self,
        query_vector: np.ndarray,
        shard_stubs: Dict[str, vector_service_pb2_grpc.VectorStoreServiceStub],
        top_k: int = 5,
        query_text: str = "",
        mode: str = "vector",
        candidates: Optional[int] = None,
        covered: Optional[Callable[[Set[str]], bool]] = None,
    ) -> Tuple[List[SearchResult], Dict[str, Any]]:
        """Fans out SearchVector to all active shards concurrently, merges top-K, and handles timeouts gracefully.

        mode="hybrid" (needs `query_text`): every shard also returns BM25 hits; each list is merged across shards,
        then the two are fused with RRF. Each list is `candidates` deep (default max(top_k, HYBRID_CANDIDATES)).

        `covered(responded_shard_ids)` → True once the shards that answered hold a replica of every key. From then
        on the remaining (straggling) shards get STRAGGLER_GRACE_MS more, then are skipped: their data has
        already been searched on its other replicas.
        """
        start_time = time.perf_counter()
        hybrid = mode == "hybrid" and bool(query_text.strip())
        depth = max(top_k, candidates or (config.HYBRID_CANDIDATES if hybrid else top_k))
        
        if not shard_stubs:
            logger.warning("ScatterGather: No active shard stubs available!")
            return [], {"total_scatter_latency_ms": 0.0, "shards_queried": 0, "shards_successful": 0, "candidates_retrieved": 0, "unique_results": 0, "degraded": True, "errors": ["No active shards"], "shard_metrics": {}}

        # Prepare gRPC search request
        req = vector_service_pb2.SearchRequest(
            shard_id="coordinator_fanout",
            query_vector=query_vector.tolist(),
            top_k=depth,
            query_text=query_text if hybrid else "",
            mode="hybrid" if hybrid else "vector",
        )

        async def _query_single_shard(shard_id: str, stub: vector_service_pb2_grpc.VectorStoreServiceStub):
            shard_start = time.perf_counter()
            try:
                # Wrap with asyncio.wait_for to enforce strict shard timeout
                resp: vector_service_pb2.SearchResponse = await asyncio.wait_for(
                    stub.SearchVector(req),
                    timeout=self.timeout_seconds
                )
                duration_ms = (time.perf_counter() - shard_start) * 1000.0
                RAG_SHARD_LATENCY.labels(shard_id=shard_id, status="success").observe(duration_ms / 1000.0)
                return shard_id, resp, duration_ms, None
            except asyncio.TimeoutError:
                duration_ms = (time.perf_counter() - shard_start) * 1000.0
                RAG_SHARD_LATENCY.labels(shard_id=shard_id, status="timeout").observe(duration_ms / 1000.0)
                logger.warning(f"ScatterGather: Shard '{shard_id}' TIMED OUT after {duration_ms:.2f}ms")
                return shard_id, None, duration_ms, "Timeout"
            except Exception as e:
                duration_ms = (time.perf_counter() - shard_start) * 1000.0
                RAG_SHARD_LATENCY.labels(shard_id=shard_id, status="error").observe(duration_ms / 1000.0)
                logger.error(f"ScatterGather: Shard '{shard_id}' RPC FAILED ({e}) after {duration_ms:.2f}ms")
                return shard_id, None, duration_ms, str(e)

        # Launch concurrent async scatter tasks across all active shards; collect as they finish
        loop = asyncio.get_running_loop()
        tasks = {asyncio.create_task(_query_single_shard(shard_id, stub)): shard_id for shard_id, stub in shard_stubs.items()}
        pending = set(tasks)
        results_from_shards: List[Any] = []
        responded: Set[str] = set()
        skipped: List[str] = []
        grace_deadline: Optional[float] = None
        while pending:
            wait_for = None if grace_deadline is None else max(0.0, grace_deadline - loop.time())
            done, pending = await asyncio.wait(pending, timeout=wait_for, return_when=asyncio.FIRST_COMPLETED)
            if not done:  # grace period over: skip the stragglers
                for task in pending:
                    task.cancel()
                    skipped.append(tasks[task])
                await asyncio.gather(*pending, return_exceptions=True)
                break
            for task in done:
                item = task.result()
                results_from_shards.append(item)
                if item[3] is None:
                    responded.add(item[0])
            if (grace_deadline is None and pending and covered is not None and config.STRAGGLER_GRACE_MS >= 0
                    and covered(responded)):
                grace_deadline = loop.time() + config.STRAGGLER_GRACE_MS / 1000.0

        all_retrieved_results: List[SearchResult] = []
        keyword_results: List[SearchResult] = []
        shard_metrics: Dict[str, Any] = {
            shard_id: {"status": "skipped", "latency_ms": round((time.perf_counter() - start_time) * 1000.0, 2),
                       "items_retrieved": 0}
            for shard_id in skipped
        }
        is_degraded = False
        errors_list = []

        for item in results_from_shards:
            if isinstance(item, Exception):
                is_degraded = True
                errors_list.append(str(item))
                continue
                
            shard_id, response, duration_ms, err = item
            
            if err:
                is_degraded = True
                errors_list.append(f"{shard_id}: {err}")
                shard_metrics[shard_id] = {
                    "status": "failed",
                    "error": err,
                    "latency_ms": round(duration_ms, 2),
                    "items_retrieved": 0
                }
            elif response:
                shard_items = [self._from_pb(p, shard_id) for p in response.results]
                shard_keyword = [self._from_pb(p, shard_id, keyword=True) for p in response.keyword_results]
                all_retrieved_results.extend(shard_items)
                keyword_results.extend(shard_keyword)

                shard_metrics[shard_id] = {
                    "status": "success",
                    "latency_ms": round(response.latency_ms or duration_ms, 2),
                    "items_retrieved": len(shard_items) + len(shard_keyword),
                }

        # Global merge: replicas return the same chunk, so dedup before re-ranking
        if hybrid:
            latest = self.latest_versions(all_retrieved_results + keyword_results)
            vector_ranked = self.merge_results(all_retrieved_results, depth, self.score_threshold, latest)
            keyword_ranked = self.merge_results(keyword_results, depth, latest_version=latest, by_keyword=True)
            top_k_merged = self.rrf_fuse([vector_ranked, keyword_ranked], top_k, k=config.RRF_K)
        else:
            top_k_merged = self.merge_results(all_retrieved_results, top_k, self.score_threshold)

        total_elapsed_ms = (time.perf_counter() - start_time) * 1000.0

        telemetry = {
            "total_scatter_latency_ms": round(total_elapsed_ms, 2),
            "shards_queried": len(shard_stubs),
            "shards_successful": sum(1 for m in shard_metrics.values() if m.get("status") == "success"),
            "candidates_retrieved": len(all_retrieved_results) + len(keyword_results),
            "retrieval_mode": "hybrid" if hybrid else "vector",
            "stragglers_skipped": sorted(skipped),
            "unique_results": len(top_k_merged),
            "degraded": is_degraded,
            "errors": errors_list,
            "shard_metrics": shard_metrics
        }

        return top_k_merged, telemetry
