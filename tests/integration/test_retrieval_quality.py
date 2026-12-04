"""Retrieval-quality regression gate: the built-in mini benchmark run through 3 in-process shards."""
from evaluation.datasets import load_dataset
from evaluation.run_eval import run_eval

# Baseline (vector, MiniLM, 2026-12-04): recall@5 0.989, mrr@10 0.953. Floors leave room for model/library noise.
MIN_RECALL_AT_5 = 0.90
MIN_MRR_AT_10 = 0.85


async def test_mini_benchmark_meets_quality_floor():
    report = await run_eval(load_dataset("mini"), mode="vector", shards=3, replication_factor=2)
    m = report["metrics"]
    assert m["queries"] == 46
    assert m["recall@5"] >= MIN_RECALL_AT_5, m
    assert m["mrr@10"] >= MIN_MRR_AT_10, m
