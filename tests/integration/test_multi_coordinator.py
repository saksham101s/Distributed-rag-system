"""Several coordinators sharing one Redis (FakeRedis): leader lease for repair, and state sync."""
import grpc

from coordinator.coordinator_service import CoordinatorState
from coordinator.state_store import StateStore
from proto_gen import vector_service_pb2_grpc
from shard_node.shard_service import VectorStoreServicer
from shared.config import config
from tests.fakes import FakeRedis


async def _shard(shard_id):
    server = grpc.aio.server()
    servicer = VectorStoreServicer(shard_id=shard_id)
    vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, servicer, port


async def test_only_one_coordinator_leads_and_lease_hands_over(monkeypatch):
    monkeypatch.setattr(config, "LEADER_LEASE_SECONDS", 10)
    redis = FakeRedis()
    a = CoordinatorState(StateStore(client=redis))
    b = CoordinatorState(StateStore(client=redis))
    assert await a.refresh_leadership() is True
    assert await b.refresh_leadership() is False
    assert await a.refresh_leadership() is True  # renewal by the holder
    assert a.status_snapshot()["repair_leader"] and not b.status_snapshot()["repair_leader"]

    redis.now_ms += 11_000  # a stops renewing (crashed): the lease expires
    assert await b.refresh_leadership() is True
    assert await a.refresh_leadership() is False
    assert b.repair_requested.is_set()  # a new leader starts with a repair pass

    b.state.release_lease(b.coordinator_id)  # clean shutdown hands over immediately
    assert await a.refresh_leadership() is True
    await a.close()
    await b.close()


async def test_memory_backend_is_always_leader():
    solo = CoordinatorState(StateStore(connect=False))
    assert await solo.refresh_leadership() is True
    assert (await solo.sync_state(force=True)) == {"added": [], "removed": []}
    await solo.close()


async def test_sync_picks_up_nodes_and_tombstones_from_other_coordinators(monkeypatch):
    monkeypatch.setattr(config, "SHARD_NODES", "")
    redis = FakeRedis()
    a = CoordinatorState(StateStore(client=redis))
    b = CoordinatorState(StateStore(client=redis))
    server, _, port = await _shard("shard_x")
    try:
        await a.add_node("shard_x", f"127.0.0.1:{port}")
        assert a.nodes["shard_x"]["healthy"]

        synced = await b.sync_state(force=True)
        assert synced["added"] == ["shard_x"] and "shard_x" in b.nodes
        await b.check_node_health()
        assert b.ring.get_all_nodes() == ["shard_x"]

        await a.ingest("doc1", "Some text about leases and leaders.", replication_factor=1)
        await a.delete("doc1")
        await b.sync_state(force=True)
        assert "doc1" in b.tombstones

        await a.remove_node("shard_x")
        synced = await b.sync_state(force=True)
        assert synced["removed"] == ["shard_x"] and "shard_x" not in b.nodes and b.ring.get_all_nodes() == []
    finally:
        await a.close()
        await b.close()
        await server.stop(0)
