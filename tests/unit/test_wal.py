"""Write-ahead log: crash recovery without a snapshot, replay after a snapshot, torn tails, rotation, stale state."""
import os
import time

import numpy as np
import pytest

from proto_gen import vector_service_pb2
from shared.config import config
from shared.wal import WriteAheadLog
from shard_node.shard_service import VectorStoreServicer


class _Ctx:
    async def abort(self, code, msg):
        raise RuntimeError(msg)


def _chunk(doc_id: str, i: int, version: int, seed: int) -> vector_service_pb2.VectorChunk:
    v = np.random.default_rng(seed).standard_normal(config.EMBEDDING_DIM).astype(np.float32)
    return vector_service_pb2.VectorChunk(chunk_id=f"{doc_id}#{i}", doc_id=doc_id, text=f"{doc_id} text {i}", chunk_index=i,
                                          embedding=(v / np.linalg.norm(v)).tolist(), doc_version=version, replication_factor=2)


async def _ingest(s: VectorStoreServicer, doc_id: str, version: int, n: int = 2):
    resp = await s.IngestVector(vector_service_pb2.IngestVectorRequest(
        chunks=[_chunk(doc_id, i, version, version * 10 + i) for i in range(n)]), _Ctx())
    assert resp.success


async def _delete(s: VectorStoreServicer, doc_id: str):
    await s.DeleteDocument(vector_service_pb2.DeleteDocumentRequest(doc_id=doc_id), _Ctx())


def _state(s: VectorStoreServicer):
    return {d.doc_id: (d.version, d.chunk_count) for d in s.vector_store.list_documents()}


async def test_acked_writes_survive_a_crash_without_any_snapshot(tmp_path):
    path = str(tmp_path / "s0.npz")
    s = VectorStoreServicer("s0", snapshot_path=path)
    await _ingest(s, "a", 1)
    await _ingest(s, "b", 2, n=3)
    await _ingest(s, "a", 3)       # upsert
    await _delete(s, "b")
    await _ingest(s, "c", 4)
    before = _state(s)
    # "Crash": no snapshot, no shutdown; a new process opens the same directory
    restored = VectorStoreServicer("s0", snapshot_path=path)
    assert _state(restored) == before == {"a": (3, 2), "c": (4, 2)}
    q = np.asarray(_chunk("a", 0, 3, 30).embedding, dtype=np.float32)
    assert restored.vector_store.search(q, 1)[0].chunk_id == "a#0"


async def test_snapshot_then_replay_only_newer_records(tmp_path):
    path = str(tmp_path / "s1.npz")
    s = VectorStoreServicer("s1", snapshot_path=path)
    await _ingest(s, "a", 1)
    await _ingest(s, "b", 2)
    assert s.save_snapshot()
    assert not [p for p in os.listdir(tmp_path) if p.endswith(".old")]  # rotated WAL purged after the snapshot
    await _delete(s, "a")
    await _ingest(s, "c", 3)
    restored = VectorStoreServicer("s1", snapshot_path=path)
    assert _state(restored) == {"b": (2, 2), "c": (3, 2)}
    assert restored.vector_store.wal_seq == s.vector_store.wal_seq


async def test_crash_between_rotation_and_snapshot_loses_nothing(tmp_path):
    path = str(tmp_path / "s2.npz")
    s = VectorStoreServicer("s2", snapshot_path=path)
    await _ingest(s, "a", 1)
    assert s.save_snapshot()
    await _ingest(s, "b", 2)
    s.wal.rotate()                  # rotated, but the snapshot write never happened
    await _ingest(s, "c", 3)
    restored = VectorStoreServicer("s2", snapshot_path=path)
    assert _state(restored) == {"a": (1, 2), "b": (2, 2), "c": (3, 2)}


async def test_torn_tail_is_truncated(tmp_path):
    path = str(tmp_path / "s3.npz")
    s = VectorStoreServicer("s3", snapshot_path=path)
    await _ingest(s, "a", 1)
    await _ingest(s, "b", 2)
    s.wal.close()
    wal_path = str(tmp_path / "s3.wal")
    size = os.path.getsize(wal_path)
    with open(wal_path, "r+b") as f:
        f.truncate(size - 7)        # crash in the middle of the last append
    restored = VectorStoreServicer("s3", snapshot_path=path)
    assert _state(restored) == {"a": (1, 2)}
    await _ingest(restored, "c", 3)  # appends continue cleanly after the truncated record
    assert _state(VectorStoreServicer("s3", snapshot_path=path)) == {"a": (1, 2), "c": (3, 2)}


async def test_stale_or_noop_writes_are_not_logged(tmp_path):
    s = VectorStoreServicer("s4", snapshot_path=str(tmp_path / "s4.npz"))
    await _ingest(s, "a", 5)
    seq = s.wal.last_seq
    await _ingest(s, "a", 4)        # older version: rejected, not logged
    await _delete(s, "missing")     # nothing to delete
    assert s.wal.last_seq == seq


async def test_state_older_than_max_age_is_discarded(tmp_path, monkeypatch):
    path = str(tmp_path / "s5.npz")
    s = VectorStoreServicer("s5", snapshot_path=path)
    await _ingest(s, "a", 1)
    assert s.save_snapshot()
    await _ingest(s, "b", 2)
    monkeypatch.setattr(config, "SNAPSHOT_MAX_AGE_SECONDS", 60.0)
    real = time.time
    monkeypatch.setattr(time, "time", lambda: real() + 3600)
    restored = VectorStoreServicer("s5", snapshot_path=path)
    assert _state(restored) == {}
    assert any(p.startswith("s5.npz.stale-") for p in os.listdir(tmp_path))


def test_wal_record_framing(tmp_path):
    wal = WriteAheadLog(str(tmp_path / "x.wal"), fsync=False)
    assert [wal.append({"op": "clear"}) for _ in range(3)] == [1, 2, 3]
    wal.rotate()
    wal.append({"op": "clear"})
    assert [r["seq"] for r in wal.replay()] == [1, 2, 3, 4]
    assert [r["seq"] for r in wal.replay(after_seq=2)] == [3, 4]
    wal.purge_rotated(3)
    assert [r["seq"] for r in wal.replay()] == [4]
    wal.close()
    assert WriteAheadLog(str(tmp_path / "x.wal")).last_seq == 4
