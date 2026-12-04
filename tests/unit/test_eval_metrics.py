"""IR metrics and BEIR dataset loading used by the retrieval benchmark."""
import math

import pytest

from evaluation.datasets import load_dataset
from evaluation.metrics import evaluate, mrr_at_k, ndcg_at_k, recall_at_k
from evaluation.run_eval import chunks_to_doc_ranking


def test_recall_counts_relevant_docs_in_top_k():
    rel = {"a": 1, "b": 1}
    assert recall_at_k(["x", "a", "y", "b"], rel, 2) == 0.5
    assert recall_at_k(["x", "a", "y", "b"], rel, 4) == 1.0
    assert recall_at_k(["x"], {}, 1) == 0.0


def test_mrr_uses_first_relevant_rank():
    assert mrr_at_k(["x", "y", "a"], {"a": 1}, 10) == pytest.approx(1 / 3)
    assert mrr_at_k(["x", "y", "a"], {"a": 1}, 2) == 0.0


def test_ndcg_perfect_and_discounted():
    rel = {"a": 2, "b": 1}
    assert ndcg_at_k(["a", "b"], rel, 10) == pytest.approx(1.0)
    expected = (1 + 2 / math.log2(3)) / (2 + 1 / math.log2(3))
    assert ndcg_at_k(["b", "a"], rel, 10) == pytest.approx(expected)


def test_evaluate_averages_and_scores_missing_runs_as_zero():
    qrels = {"q1": {"a": 1}, "q2": {"b": 1}}
    out = evaluate({"q1": ["a"]}, qrels, ks=(1,))
    assert out["recall@1"] == 0.5 and out["mrr@10"] == 0.5 and out["queries"] == 2


def test_chunk_ranking_collapses_to_first_occurrence():
    assert chunks_to_doc_ranking(["a", "b", "a", "c", "b"]) == ["a", "b", "c"]


def test_builtin_mini_dataset_is_consistent():
    ds = load_dataset("mini")
    assert len(ds.corpus) >= 20 and len(ds.queries) >= 40
    assert set(ds.queries) == set(ds.qrels)
    assert all(doc in ds.corpus for rels in ds.qrels.values() for doc in rels)
    assert set(ds.query_kinds.values()) == {"keyword", "paraphrase"}
