"""BM25 index, keyword search in the shard store, and reciprocal rank fusion in the coordinator merge."""
import numpy as np

from coordinator.scatter_gather import ScatterGatherEngine
from shared.bm25 import BM25Index, tokenize
from shared.document_processor import DocumentChunk
from shared.faiss_store import FAISSVectorStore, SearchResult

DIM = 8


def _vec(seed: int) -> np.ndarray:
    v = np.random.default_rng(seed).normal(size=DIM).astype(np.float32)
    return v / np.linalg.norm(v)


def _store_with(texts):
    store = FAISSVectorStore(dim=DIM, shard_id="s")
    for i, (doc_id, text) in enumerate(texts.items()):
        chunk = DocumentChunk(chunk_id=f"{doc_id}#0", doc_id=doc_id, text=text, chunk_index=0)
        store.upsert_document(doc_id, [chunk], _vec(i)[None, :], version=1)
    return store


def _hit(chunk_id, score=0.5, kw=None, version=1, shard="s"):
    return SearchResult(chunk_id=chunk_id, doc_id=chunk_id.split("#")[0], text="", score=score, keyword_score=kw,
                        chunk_index=0, metadata={}, shard_id=shard, doc_version=version)


def test_tokenize_splits_identifiers_and_drops_stopwords():
    assert tokenize("What does TLS-HANDSHAKE-42 mean?") == ["tls", "handshake", "42", "mean"]


def test_bm25_ranks_rare_term_matches_first_and_supports_removal():
    idx = BM25Index()
    idx.add(1, "redis cache memory alert")
    idx.add(2, "postgres replica failover runbook")
    idx.add(3, "redis queue eviction policy noeviction")
    assert [i for i, _ in idx.search("noeviction policy", 3)] == [3]
    assert {i for i, _ in idx.search("redis", 3)} == {1, 3}
    idx.remove(3)
    assert idx.search("noeviction", 3) == [] and len(idx) == 2
    assert "noeviction" not in idx.postings


def test_store_keyword_search_tracks_upserts_deletes_and_snapshots(tmp_path):
    store = _store_with({"a": "error code TLS-HANDSHAKE-42 on webhook ingress", "b": "cache stampede after deploy"})
    hits = store.keyword_search("TLS-HANDSHAKE-42", _vec(0), top_k=5)
    assert [h.doc_id for h in hits] == ["a"]
    assert hits[0].keyword_score > 0 and abs(hits[0].score - 1.0) < 1e-4  # cosine to its own vector

    chunk = DocumentChunk(chunk_id="a#0", doc_id="a", text="nothing relevant now", chunk_index=0)
    store.upsert_document("a", [chunk], _vec(0)[None, :], version=2)
    assert store.keyword_search("handshake", _vec(0), 5) == []

    path = str(tmp_path / "s.npz")
    store.save(path)
    restored = FAISSVectorStore(dim=DIM, shard_id="s")
    restored.load(path)
    assert [h.doc_id for h in restored.keyword_search("stampede", _vec(1), 5)] == ["b"]

    restored.delete_by_doc_id("b")
    assert restored.keyword_search("stampede", _vec(1), 5) == []


def test_rrf_rewards_agreement_and_keeps_keyword_only_hits():
    vector = [_hit("x#0"), _hit("y#0"), _hit("z#0")]
    keyword = [_hit("y#0", kw=7.0), _hit("k#0", kw=5.0)]
    fused = ScatterGatherEngine.rrf_fuse([vector, keyword], top_k=4, k=60)
    assert [r.chunk_id for r in fused] == ["y#0", "x#0", "k#0", "z#0"]
    assert fused[0].keyword_score == 7.0 and fused[0].fused_score > fused[1].fused_score
    assert fused[1].keyword_score is None


def test_keyword_merge_dedups_replicas_and_drops_stale_versions():
    hits = [_hit("a#0", kw=3.0, shard="s1"), _hit("a#0", kw=3.5, shard="s2"), _hit("b#0", kw=9.0, version=1)]
    latest = {"a": 1, "b": 2}  # a newer version of b exists (seen in the vector list)
    merged = ScatterGatherEngine.merge_results(hits, top_k=5, latest_version=latest, by_keyword=True)
    assert [(r.chunk_id, r.shard_id, r.replica_shards) for r in merged] == [("a#0", "s2", ["s1"])]
