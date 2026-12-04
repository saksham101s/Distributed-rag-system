"""Phase B integration tests: shard snapshots across restarts, persisted tombstones across a coordinator restart,
write quorum, and adding / draining shards at runtime. In-process gRPC shards, no Redis (a fake client stands in)."""
import asyncio

import grpc
import pytest
from fastapi import HTTPException

from proto_gen import vector_service_pb2_grpc
from shard_node.shard_service import VectorStoreServicer
from coordinator.coordinator_service import CoordinatorState, _ingest_response
from coordinator.state_store import StateStore
from tests.fakes import FakeRedis

DOCS = {
    "doc_raft": "Raft elects a leader and replicates a log to followers.",
    "doc_faiss": "FAISS performs fast inner product search over dense vectors.",
    "doc_grpc": "gRPC runs over HTTP/2 and multiplexes many calls on one connection.",
    "doc_redis": "Redis caches query results with a time to live.",
    "doc_ring": "A consistent hash ring maps keys to nodes with virtual nodes.",
    "doc_cap": "The CAP theorem trades consistency against availability under partitions.",
}


async def _start_shard(shard_id: str, port: int = 0, snapshot_path=None, servicer=None):
    server = grpc.aio.server()
    servicer = servicer or VectorStoreServicer(shard_id=shard_id, snapshot_path=snapshot_path)
    vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port(f"127.0.0.1:{port}")
    await server.start()
    return server, servicer, port


class Cluster:
    def __init__(self):
        self.servers, self.servicers, self.ports = {}, {}, {}

    async def start(self, shard_id, **kw):
        self.servers[shard_id], self.servicers[shard_id], self.ports[shard_id] = await _start_shard(
            shard_id, self.ports.get(shard_id, 0), **kw)

    async def stop(self, shard_id):
        await self.servers.pop(shard_id).stop(0)

    def holders(self, doc_id):
        return sorted(s for s, sv in self.servicers.items() if s in self.servers and doc_id in sv.vector_store.docs)

    async def close(self):
        for server in self.servers.values():
            await server.stop(0)


async def _settle(coord):
    """Heartbeats until every registered shard is healthy (channels reconnected after a restart)."""
    for _ in range(40):
        await coord.check_node_health()
        if all(info["healthy"] for info in coord.nodes.values()):
            return
        await asyncio.sleep(0.25)
    raise AssertionError("shards never became healthy")


@pytest.fixture
async def cluster():
    c = Cluster()
    yield c
    await c.close()


async def _coordinator(cluster, shard_ids, store=None):
    coord = CoordinatorState(state_store=store or StateStore(connect=False))
    for s in shard_ids:
        await coord.register_node(s, "127.0.0.1", cluster.ports[s])
    return coord


async def test_shard_reloads_snapshot_after_restart(cluster, tmp_path):
    shards = ["shard_a", "shard_b", "shard_c"]
    paths = {s: str(tmp_path / f"{s}.npz") for s in shards}
    for s in shards:
        await cluster.start(s, snapshot_path=paths[s])
    coord = await _coordinator(cluster, shards)
    try:
        for doc_id, text in DOCS.items():
            await coord.ingest(doc_id, text, replication_factor=2)
        before = {s: sorted(sv.vector_store.docs) for s, sv in cluster.servicers.items()}
        for sv in cluster.servicers.values():
            sv.save_snapshot()

        # Whole cluster restarts: every shard comes back from disk with the same docs, versions and search results
        for s in shards:
            await cluster.stop(s)
        for s in shards:
            await cluster.start(s, snapshot_path=paths[s])
        assert {s: sorted(sv.vector_store.docs) for s, sv in cluster.servicers.items()} == before
        await _settle(coord)
        summary = await coord.repair()
        assert summary["copied"] == 0 and summary["trimmed"] == 0 and not summary["errors"]
        assert all(len(cluster.holders(d)) == 2 for d in DOCS)
    finally:
        await coord.close()


async def test_tombstone_survives_coordinator_restart(cluster):
    shards = ["shard_a", "shard_b", "shard_c"]
    for s in shards:
        await cluster.start(s)
    redis = FakeRedis()
    coord = await _coordinator(cluster, shards, StateStore(client=redis))
    result = await coord.ingest("doc_grpc", DOCS["doc_grpc"], replication_factor=2)
    down = result.target_shards[0]

    # A replica is down during the delete, so it keeps its copy
    stale = cluster.servicers[down]
    await cluster.stop(down)
    await coord.check_node_health()
    await coord.delete("doc_grpc")
    await coord.close()

    # New coordinator process (same Redis); the shard comes back with its old data
    coord2 = await _coordinator(cluster, [s for s in shards if s != down], StateStore(client=redis))
    try:
        await coord2.load_state()
        assert coord2.tombstones.keys() == {"doc_grpc"}
        await cluster.start(down, servicer=stale)
        await coord2.register_node(down, "127.0.0.1", cluster.ports[down])
        await coord2.repair()
        assert cluster.holders("doc_grpc") == []
    finally:
        await coord2.close()


async def test_write_quorum(cluster):
    shards = ["shard_a", "shard_b"]
    for s in shards:
        await cluster.start(s)
    coord = await _coordinator(cluster, shards)
    try:
        ok = await coord.ingest("doc_raft", DOCS["doc_raft"], replication_factor=2, write_quorum=2)
        assert ok.write_quorum == 2 and len(ok.succeeded_shards) == 2
        assert _ingest_response(ok).status == "success"

        # Quorum is clamped to the replication factor
        assert (await coord.ingest("doc_cap", DOCS["doc_cap"], replication_factor=1, write_quorum=3)).write_quorum == 1

        # A target dies before the heartbeat notices: 1 of 2 acks → 502, but the acked copy stays for repair
        await cluster.stop("shard_b")
        short = await coord.ingest("doc_faiss", DOCS["doc_faiss"], replication_factor=2, write_quorum=2)
        assert len(short.succeeded_shards) == 1 and "shard_b" in short.failed_shards
        with pytest.raises(HTTPException) as err:
            _ingest_response(short)
        assert err.value.status_code == 502 and err.value.detail["write_quorum"] == 2
        assert _ingest_response(await coord.ingest("doc_ring", DOCS["doc_ring"], replication_factor=2)).status == "partial"

        # Once the heartbeat drops it, the quorum can't be met at all → 503 before anything is written
        await coord.check_node_health()
        with pytest.raises(HTTPException) as err:
            await coord.ingest("doc_grpc", DOCS["doc_grpc"], replication_factor=2, write_quorum=2)
        assert err.value.status_code == 503
        assert "doc_grpc" not in cluster.servicers["shard_a"].vector_store.docs
    finally:
        await coord.close()


async def test_add_and_drain_node(cluster):
    shards = ["shard_a", "shard_b", "shard_c"]
    for s in shards + ["shard_d"]:
        await cluster.start(s)
    store = StateStore(client=FakeRedis())
    coord = await _coordinator(cluster, shards, store)
    try:
        for doc_id, text in DOCS.items():
            await coord.ingest(doc_id, text, replication_factor=2)

        added = await coord.add_node("shard_d", f"127.0.0.1:{cluster.ports['shard_d']}")
        assert added["healthy"] and "shard_d" in coord.ring.get_all_nodes()
        await coord.repair()
        for doc_id in DOCS:
            assert cluster.holders(doc_id) == sorted(coord.ring.get_nodes(doc_id, 2))
        with pytest.raises(HTTPException) as err:
            await coord.add_node("shard_d", "127.0.0.1:1")
        assert err.value.status_code == 409

        # Drain a shard that holds data: its docs move to the rest, nothing is lost
        victim = max(shards, key=lambda s: cluster.servicers[s].vector_store.count())
        assert cluster.servicers[victim].vector_store.count() > 0
        result = await coord.remove_node(victim)
        assert result["removed"] and victim not in coord.nodes
        assert cluster.servicers[victim].vector_store.count() == 0
        for doc_id in DOCS:
            holders = [s for s in cluster.holders(doc_id) if s != victim]
            assert holders == sorted(coord.ring.get_nodes(doc_id, 2))

        # Both changes are persisted for the next coordinator start
        assert store.load_nodes() == {"shard_d": {"address": f"127.0.0.1:{cluster.ports['shard_d']}"},
                                      victim: {"removed": True}}
    finally:
        await coord.close()
