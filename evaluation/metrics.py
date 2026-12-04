"""Standard document-level IR metrics: Recall@k, MRR@k and nDCG@k (graded relevance, log2 discount)."""
import math
from typing import Dict, Iterable, List

Qrels = Dict[str, Dict[str, int]]  # query_id -> {doc_id: relevance}
Run = Dict[str, List[str]]  # query_id -> ranked doc_ids (best first, no duplicates)


def recall_at_k(ranked: List[str], relevant: Dict[str, int], k: int) -> float:
    """Fraction of the relevant docs that appear in the top k."""
    rel = {d for d, g in relevant.items() if g > 0}
    if not rel:
        return 0.0
    return len(rel.intersection(ranked[:k])) / len(rel)


def mrr_at_k(ranked: List[str], relevant: Dict[str, int], k: int) -> float:
    """1 / rank of the first relevant doc within the top k, else 0."""
    for i, doc_id in enumerate(ranked[:k], start=1):
        if relevant.get(doc_id, 0) > 0:
            return 1.0 / i
    return 0.0


def ndcg_at_k(ranked: List[str], relevant: Dict[str, int], k: int) -> float:
    """Normalized discounted cumulative gain with linear gains (as in BEIR / trec_eval)."""
    dcg = sum(relevant.get(d, 0) / math.log2(i + 1) for i, d in enumerate(ranked[:k], start=1))
    ideal = sorted((g for g in relevant.values() if g > 0), reverse=True)[:k]
    idcg = sum(g / math.log2(i + 1) for i, g in enumerate(ideal, start=1))
    return dcg / idcg if idcg else 0.0


def evaluate(run: Run, qrels: Qrels, ks: Iterable[int] = (1, 5, 10), query_ids: Iterable[str] = None) -> Dict[str, float]:
    """Averages the metrics over `query_ids` (default: every query with judgments). Missing runs score 0."""
    ids = [q for q in (query_ids if query_ids is not None else qrels) if q in qrels]
    if not ids:
        return {}
    out: Dict[str, float] = {}
    for k in ks:
        out[f"recall@{k}"] = sum(recall_at_k(run.get(q, []), qrels[q], k) for q in ids) / len(ids)
    out["mrr@10"] = sum(mrr_at_k(run.get(q, []), qrels[q], 10) for q in ids) / len(ids)
    out["ndcg@10"] = sum(ndcg_at_k(run.get(q, []), qrels[q], 10) for q in ids) / len(ids)
    out["queries"] = len(ids)
    return out
