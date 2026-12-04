"""HNSW index option: soft deletes, upserts, compaction, snapshots and switching index type."""
import numpy as np
import pytest

from shared.document_processor import DocumentChunk
from shared.faiss_store import FAISSVectorStore

DIM = 16


def _vecs(n, seed=0):
    v = np.random.default_rng(seed).normal(size=(n, DIM)).astype(np.float32)
    return v / np.linalg.norm(v, axis=1, keepdims=True)


def _fill(store, docs=40, seed=0):
    vecs = _vecs(docs, seed)
    for i in range(docs):
        chunk = DocumentChunk(chunk_id=f"d{i}#0", doc_id=f"d{i}", text=f"doc {i}", chunk_index=0)
        store.upsert_document(f"d{i}", [chunk], vecs[i:i + 1], version=1)
    return vecs


def test_hnsw_finds_nearest_and_skips_deleted_docs():
    store = FAISSVectorStore(dim=DIM, index_type="hnsw")
    vecs = _fill(store)
    assert store.search(vecs[7], top_k=1)[0].doc_id == "d7"
    store.delete_by_doc_id("d7")
    hits = store.search(vecs[7], top_k=5)
    assert len(hits) == 5 and "d7" not in {h.doc_id for h in hits}
    assert store.count() == 39


def test_hnsw_upsert_replaces_vector():
    store = FAISSVectorStore(dim=DIM, index_type="hnsw")
    vecs = _fill(store)
    chunk = DocumentChunk(chunk_id="d3#0", doc_id="d3", text="moved", chunk_index=0)
    store.upsert_document("d3", [chunk], vecs[20:21], version=2)
    top = store.search(vecs[20], top_k=2)
    assert {h.doc_id for h in top} == {"d3", "d20"} and store.count() == 40


def test_hnsw_compacts_after_many_deletes():
    store = FAISSVectorStore(dim=DIM, index_type="hnsw")
    _fill(store)
    for i in range(9):  # the 9th delete passes 20% of 40 entries and triggers a rebuild
        store.delete_by_doc_id(f"d{i}")
    assert store._deleted == set() and store.index.ntotal == 31 == store.count()
    for i in range(9, 12):
        store.delete_by_doc_id(f"d{i}")
    assert len(store._deleted) == 3 and store.index.ntotal == 31 and store.count() == 28


@pytest.mark.parametrize("saved,loaded", [("hnsw", "hnsw"), ("flat", "hnsw"), ("hnsw", "flat")])
def test_snapshot_round_trip_and_type_switch(tmp_path, saved, loaded):
    src = FAISSVectorStore(dim=DIM, index_type=saved)
    vecs = _fill(src)
    src.delete_by_doc_id("d1")
    path = str(tmp_path / "s.npz")
    src.save(path)
    dst = FAISSVectorStore(dim=DIM, index_type=loaded)
    assert dst.load(path) == 39
    assert dst.count() == 39 and dst.search(vecs[5], top_k=1)[0].doc_id == "d5"
    assert "d1" not in {h.doc_id for h in dst.search(vecs[1], top_k=10)}


def test_unknown_index_type_rejected():
    with pytest.raises(ValueError):
        FAISSVectorStore(dim=DIM, index_type="ivf")
