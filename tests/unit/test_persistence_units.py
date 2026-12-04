"""Phase B unit tests: FAISS snapshots and the coordinator state store."""
import json

import numpy as np
import pytest

from shared.document_processor import DocumentChunk
from shared.faiss_store import FAISSVectorStore
from coordinator.state_store import StateStore, merge_node_registry
from tests.fakes import FakeRedis

DIM = 8


def _vec(seed: int) -> np.ndarray:
    v = np.random.default_rng(seed).standard_normal(DIM).astype(np.float32)
    return v / np.linalg.norm(v)


def _chunks(doc_id: str, n: int):
    return [DocumentChunk(chunk_id=f"{doc_id}-{i}", doc_id=doc_id, text=f"{doc_id} part {i}", chunk_index=i,
                          metadata={"source": "test", "chunk_index": i}) for i in range(n)]


def test_snapshot_round_trip(tmp_path):
    store = FAISSVectorStore(dim=DIM, shard_id="s0")
    store.upsert_document("d1", _chunks("d1", 3), np.stack([_vec(i) for i in range(3)]), version=7, replication_factor=2)
    store.upsert_document("d2", _chunks("d2", 2), np.stack([_vec(10 + i) for i in range(2)]), version=9, replication_factor=3)
    store.delete_by_doc_id("d2")
    store.upsert_document("d3", _chunks("d3", 1), np.stack([_vec(20)]), version=11)
    path = str(tmp_path / "snap" / "s0.npz")
    assert store.dirty
    assert store.save(path) == 2
    assert not store.dirty

    restored = FAISSVectorStore(dim=DIM, shard_id="s0")
    assert restored.load(path) == 2
    assert not restored.dirty
    assert restored.count() == 4
    assert {d.doc_id: (d.version, d.replication_factor, d.chunk_count) for d in restored.list_documents()} == \
        {"d1": (7, 2, 3), "d3": (11, 0, 1)}
    assert restored.docs["d1"].metadata == {"source": "test"}

    # Same search results, same reconstructed vectors
    q = _vec(1)
    assert [r.chunk_id for r in restored.search(q, 4)] == [r.chunk_id for r in store.search(q, 4)]
    _, chunks, vecs = restored.get_document("d1")
    assert [c.chunk_index for c in chunks] == [0, 1, 2]
    assert np.allclose(vecs, np.stack([_vec(i) for i in range(3)]), atol=1e-6)

    # New writes after a load don't collide with restored ids
    restored.upsert_document("d4", _chunks("d4", 2), np.stack([_vec(30), _vec(31)]), version=12)
    assert restored.count() == 6 and restored.dirty
    restored.delete_by_doc_id("d1")
    assert restored.count() == 3
    assert {r.doc_id for r in restored.search(q, 10)} == {"d3", "d4"}


def test_snapshot_rejects_wrong_dimension(tmp_path):
    store = FAISSVectorStore(dim=DIM)
    store.upsert_document("d1", _chunks("d1", 1), np.stack([_vec(1)]), version=1)
    path = str(tmp_path / "s.npz")
    store.save(path)
    with pytest.raises(ValueError):
        FAISSVectorStore(dim=DIM * 2).load(path)


def test_shard_moves_corrupt_snapshot_aside(tmp_path):
    from shard_node.shard_service import VectorStoreServicer
    path = tmp_path / "shard_x.npz"
    path.write_bytes(b"not a snapshot")
    servicer = VectorStoreServicer(shard_id="shard_x", snapshot_path=str(path))
    assert servicer.vector_store.count() == 0
    assert not path.exists()
    assert any(p.name.startswith("shard_x.npz.corrupt-") for p in tmp_path.iterdir())


def test_shard_saves_only_when_dirty(tmp_path):
    from shard_node.shard_service import VectorStoreServicer
    path = tmp_path / "shard_y.npz"
    servicer = VectorStoreServicer(shard_id="shard_y", snapshot_path=str(path))
    assert servicer.save_snapshot() is False  # nothing changed yet
    servicer.vector_store.clear()
    assert servicer.save_snapshot() is True and path.exists()
    assert servicer.save_snapshot() is False


@pytest.mark.parametrize("backend", ["redis", "memory"])
def test_state_store_tombstones_and_nodes(backend):
    store = StateStore(client=FakeRedis()) if backend == "redis" else StateStore(connect=False)
    assert store.backend == backend
    store.set_tombstone("a", 10)
    store.set_tombstone("b", 20)
    store.clear_tombstones("a", "missing")
    assert store.load_tombstones() == {"b": 20}

    store.save_node("shard_3", "10.0.0.4:50054")
    store.mark_node_removed("shard_1")
    assert store.load_nodes() == {"shard_3": {"address": "10.0.0.4:50054"}, "shard_1": {"removed": True}}


def test_redis_state_is_shared_between_store_instances():
    redis = FakeRedis()
    StateStore(client=redis).set_tombstone("doc", 42)
    assert StateStore(client=redis).load_tombstones() == {"doc": 42}
    assert json.loads(redis.hashes["rag:tombstones"]["doc"]) == 42


def test_merge_node_registry():
    configured = {"shard_0": "h:1", "shard_1": "h:2"}
    overrides = {"shard_1": {"removed": True}, "shard_2": {"address": "h:3"}, "shard_0": {"address": "h:9"}}
    assert merge_node_registry(configured, overrides) == {"shard_0": "h:9", "shard_2": "h:3"}


def test_query_cache_survives_redis_outage_and_reconnects(monkeypatch):
    from coordinator import cache as cache_mod
    from tests.fakes import DownRedis
    redis = FakeRedis()
    c = cache_mod.QueryCache(ttl_seconds=60)
    c.redis_client = redis
    c.set("q", 5, {"answer": "a"})
    assert c.get("q", 5) == {"answer": "a"}
    c.redis_client = DownRedis()
    assert c.get("q", 5) is None            # failure → memory mode, no exception
    c.set("q", 5, {"answer": "b"})
    assert c.get("q", 5) == {"answer": "b"}
    monkeypatch.setattr(cache_mod, "connect_redis", lambda *a, **k: redis)
    assert c.maybe_reconnect(interval=0)
    assert c.get("q", 5) is None            # generation bumped: entries cached before the outage are dropped
