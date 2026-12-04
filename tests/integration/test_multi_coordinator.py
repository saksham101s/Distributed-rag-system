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


async def test_versions_are_ordered_across_coordinators_despite_clock_skew(monkeypatch):
    """Coordinator a's clock runs an hour ahead. b's later write must still win (versions come from Redis)."""
    import time as time_mod
    import coordinator.coordinator_service as svc

    redis = FakeRedis()
    a = CoordinatorState(StateStore(client=redis))
    b = CoordinatorState(StateStore(client=redis))
    real = time_mod.time_ns
    monkeypatch.setattr(svc.time, "time_ns", lambda: real() + 3600 * 10**9)
    v_a = await a.next_version()
    monkeypatch.setattr(svc.time, "time_ns", real)
    v_b = await b.next_version()
    assert v_b > v_a  # without the shared counter, b's version would be an hour "older"
    assert await a.next_version() > v_b
    await a.close()
    await b.close()


async def test_events_are_shared_between_coordinators():
    redis = FakeRedis()
    a = CoordinatorState(StateStore(client=redis))
    b = CoordinatorState(StateStore(client=redis))
    queue = b.events.subscribe()
    a.events.publish("document_deleted", {"doc_id": "x"})
    a.events.publish("node_down", {"shard_id": "s"})  # each coordinator sees this itself: not shared
    assert await a.sync_events() == 0
    assert await b.sync_events() == 1
    event = queue.get_nowait()
    assert event.type == "document_deleted" and event.data["doc_id"] == "x" and event.data["origin"] == a.coordinator_id
    assert await b.sync_events() == 0  # nothing new; own events aren't echoed back to a either
    assert await a.sync_events() == 0

    c = CoordinatorState(StateStore(client=redis))  # a restarted coordinator gets the history
    await c.sync_events(initial=True)
    assert [e.type for e in c.events.history] == ["document_deleted"]
    for coord in (a, b, c):
        await coord.close()


async def test_redis_outage_falls_back_to_memory_and_resyncs():
    redis = FakeRedis()
    from tests.fakes import DownRedis
    store = StateStore(client=redis, connector=lambda: redis)
    store.set_tombstone("before", 1)
    store.redis_client = DownRedis()          # Redis goes away mid-flight
    store.set_tombstone("during", 2)           # recorded in memory, no exception
    store.save_node("shard_9", "h:9")
    store.push_events([{"type": "document_deleted", "data": {}}])
    assert store.backend == "memory" and store.degraded
    assert store.load_tombstones() == {"before": 1, "during": 2}
    v = store.next_version(10)
    assert store.maybe_reconnect(interval=0)   # Redis is back: memory state is written back
    assert not store.degraded and store.backend == "redis"
    assert redis.hgetall("rag:tombstones") == {"before": "1", "during": "2"}
    assert "shard_9" in redis.hgetall("rag:nodes")
    assert int(redis.get("rag:version")) >= v
    assert [e["type"] for e in store.events_after(0)] == ["document_deleted"]


async def test_tombstones_outlive_ttl_while_a_shard_that_missed_them_is_down(monkeypatch):
    monkeypatch.setattr(config, "SHARD_NODES", "")
    monkeypatch.setattr(config, "TOMBSTONE_TTL_SECONDS", 60)
    import coordinator.coordinator_service as svc
    redis = FakeRedis()
    coord = CoordinatorState(StateStore(client=redis))
    await coord.register_node("shard_gone", "127.0.0.1", 1, healthy=False)  # nothing listens there
    await coord.check_node_health()
    since = coord.nodes["shard_gone"]["down_since"]
    assert since is not None and float(redis.hgetall("rag:down_since")["shard_gone"]) == since

    coord.tombstones = {"old": int((since - 3600) * 1e9), "missed": int((since + 1) * 1e9)}
    real = svc.time.time_ns
    monkeypatch.setattr(svc.time, "time_ns", lambda: real() + 7200 * 10**9)  # both are past the TTL now
    await coord._prune_tombstones()
    assert set(coord.tombstones) == {"missed"}  # the down shard may still hold "missed": keep it

    # A restarted coordinator still knows when the shard went down
    coord2 = CoordinatorState(StateStore(client=redis))
    await coord2.load_state()
    await coord2.register_node("shard_gone", "127.0.0.1", 1)
    assert coord2.nodes["shard_gone"]["down_since"] == since
    await coord.close()
    await coord2.close()
