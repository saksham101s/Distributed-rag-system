"""Coordinator-level tests: ingest upsert, replica dedup on query, and anti-entropy repair after a shard restart."""
import asyncio

import grpc
import pytest

from proto_gen import vector_service_pb2_grpc
from shard_node.shard_service import VectorStoreServicer
from shared.embeddings import embeddings_engine
from coordinator.coordinator_service import CoordinatorState

SHARDS = ["shard_a", "shard_b", "shard_c"]
DOCS = {
    "doc_raft": "Raft elects a leader and replicates a log to followers.",
    "doc_faiss": "FAISS performs fast inner product search over dense vectors.",
    "doc_grpc": "gRPC runs over HTTP/2 and multiplexes many calls on one connection.",
    "doc_redis": "Redis caches query results with a time to live.",
}


async def _start_shard(shard_id: str, port: int = 0):
    server = grpc.aio.server()
    servicer = VectorStoreServicer(shard_id=shard_id)
    vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port(f"127.0.0.1:{port}")
    await server.start()
    return server, servicer, port


@pytest.fixture
async def cluster():
    servers, servicers, ports = {}, {}, {}
    for s in SHARDS:
        servers[s], servicers[s], ports[s] = await _start_shard(s)
    coord = CoordinatorState()
    for s in SHARDS:
        await coord.register_node(s, "127.0.0.1", ports[s])
    yield coord, servers, servicers, ports
    await coord.close()
    for server in servers.values():
        await server.stop(0)


def _holders(servicers, doc_id):
    return sorted(s for s, sv in servicers.items() if doc_id in sv.vector_store.docs)


async def test_ingest_is_upsert_and_reports_shards(cluster):
    coord, _, servicers, _ = cluster
    first = await coord.ingest("doc_raft", DOCS["doc_raft"], replication_factor=2)
    assert len(first.succeeded_shards) == 2 and not first.failed_shards
    assert _holders(servicers, "doc_raft") == sorted(first.target_shards)

    await coord.ingest("doc_raft", DOCS["doc_raft"] + " Terms increase monotonically.", replication_factor=2)
    total = sum(sv.vector_store.count() for sv in servicers.values())
    assert total == 2  # one chunk x two replicas, no duplicates from the first write


async def test_query_results_are_deduplicated(cluster):
    coord, _, _, _ = cluster
    for doc_id, text in DOCS.items():
        await coord.ingest(doc_id, text, replication_factor=2)
    stubs = await coord.get_active_stubs()
    results, telemetry = await coord.scatter_gather.execute_scatter_gather(
        embeddings_engine.embed_text("How does Raft replicate its log?"), stubs, top_k=4)
    assert len({r.chunk_id for r in results}) == len(results) == 4
    assert results[0].doc_id == "doc_raft"
    assert telemetry["candidates_retrieved"] > telemetry["unique_results"]


async def test_repair_restores_replicas_after_shard_restart(cluster):
    coord, servers, servicers, ports = cluster
    for doc_id, text in DOCS.items():
        await coord.ingest(doc_id, text, replication_factor=2)

    # Crash a shard that holds data, then let the heartbeat notice
    victim = next(s for s in SHARDS if servicers[s].vector_store.count())
    lost = [d for d in DOCS if d in servicers[victim].vector_store.docs]
    await servers[victim].stop(0)
    assert await coord.check_node_health() is True
    assert victim not in coord.ring.get_all_nodes()

    # Repair re-replicates to the surviving shards so every doc has 2 copies again
    await coord.repair()
    for doc_id in DOCS:
        assert len(_holders({s: sv for s, sv in servicers.items() if s != victim}, doc_id)) == 2

    # Restart the victim empty on the same port; repair moves its share back and trims the temporary copies
    servers[victim], servicers[victim], _ = await _start_shard(victim, ports[victim])
    for _ in range(40):
        await coord.check_node_health()
        if victim in coord.ring.get_all_nodes():
            break
        await asyncio.sleep(0.25)
    assert victim in coord.ring.get_all_nodes()
    summary = await coord.repair()
    assert not summary["errors"]
    for doc_id in DOCS:
        assert _holders(servicers, doc_id) == sorted(coord.ring.get_nodes(doc_id, 2))
    assert all(d in servicers[victim].vector_store.docs for d in lost)


async def test_repair_does_not_resurrect_deleted_doc(cluster):
    coord, servers, servicers, ports = cluster
    result = await coord.ingest("doc_grpc", DOCS["doc_grpc"], replication_factor=2)
    down = result.target_shards[0]

    # One replica is unreachable while the delete happens, so it keeps its copy
    await servers[down].stop(0)
    await coord.check_node_health()
    await coord.delete("doc_grpc")
    stale_store = servicers[down].vector_store

    servers[down], servicers[down], _ = await _start_shard(down, ports[down])
    servicers[down].vector_store = stale_store  # simulate a shard that came back with its old data
    for _ in range(40):
        await coord.check_node_health()
        if down in coord.ring.get_all_nodes():
            break
        await asyncio.sleep(0.25)
    await coord.repair()
    assert _holders(servicers, "doc_grpc") == []


async def test_hybrid_query_finds_exact_identifier_across_shards(cluster):
    coord, _, _, _ = cluster
    docs = dict(DOCS, doc_tls="The webhook ingress failed verification with error code TLS-HANDSHAKE-42 after rotation.")
    for doc_id, text in docs.items():
        await coord.ingest(doc_id, text, replication_factor=2)
    stubs = await coord.get_active_stubs()
    query = "TLS-HANDSHAKE-42"
    results, telemetry = await coord.scatter_gather.execute_scatter_gather(
        embeddings_engine.embed_text(query), stubs, top_k=3, query_text=query, mode="hybrid")
    assert telemetry["retrieval_mode"] == "hybrid" and not telemetry["degraded"]
    assert results[0].doc_id == "doc_tls" and results[0].keyword_score > 0 and results[0].fused_score
    assert len({r.chunk_id for r in results}) == len(results)


async def test_incremental_repair_skips_quiet_cluster_and_targets_changed_buckets(cluster, monkeypatch):
    from shared.config import config
    monkeypatch.setattr(config, "REPAIR_FULL_EVERY", 100)
    coord, _, servicers, _ = cluster
    for doc_id, text in DOCS.items():
        await coord.ingest(doc_id, text, replication_factor=2)

    first = await coord.repair()
    assert first["scope"] == "full" and first["documents_seen"] == len(DOCS)
    quiet = await coord.repair()
    assert quiet["scope"] == "none" and quiet["documents_seen"] == 0 and not quiet["copied"]

    # Simulate disk loss on one shard that stays in the ring (no membership change)
    victim = next(s for s in SHARDS if servicers[s].vector_store.count())
    lost = sorted(d for d in DOCS if d in servicers[victim].vector_store.docs)
    servicers[victim].vector_store.clear()
    fixed = await coord.repair()
    assert fixed["scope"] == "incremental" and fixed["copied"] == len(lost)
    assert fixed["documents_seen"] < len(DOCS) or fixed["buckets_checked"] < config.REPAIR_DIGEST_BUCKETS
    assert all(len(_holders(servicers, d)) == 2 for d in DOCS)


async def test_full_repair_every_n_passes_and_on_membership_change(cluster, monkeypatch):
    from shared.config import config
    monkeypatch.setattr(config, "REPAIR_FULL_EVERY", 3)
    coord, servers, _, _ = cluster
    await coord.ingest("doc_raft", DOCS["doc_raft"], replication_factor=2)
    scopes = [(await coord.repair())["scope"] for _ in range(5)]
    assert scopes == ["full", "none", "none", "full", "none"]  # every 3rd pass lists everything

    await servers["shard_c"].stop(0)
    await coord.check_node_health()
    assert (await coord.repair())["scope"] == "full"


async def test_list_documents_bucket_filter_and_digests(cluster):
    from proto_gen import vector_service_pb2
    from shared.digest import bucket_digests, bucket_of
    coord, _, servicers, _ = cluster
    for doc_id, text in DOCS.items():
        await coord.ingest(doc_id, text, replication_factor=3)
    stub = (await coord.get_active_stubs())["shard_a"]
    wanted = bucket_of("doc_raft", 16)
    resp = await stub.ListDocuments(vector_service_pb2.ListDocumentsRequest(num_buckets=16, buckets=[wanted]))
    assert "doc_raft" in {d.doc_id for d in resp.documents}
    assert all(bucket_of(d.doc_id, 16) == wanted for d in resp.documents)

    digest = await stub.DigestDocuments(vector_service_pb2.DigestRequest(num_buckets=16))
    expected, counts = bucket_digests(((d.doc_id, d.version) for d in servicers["shard_a"].vector_store.list_documents()), 16)
    assert list(digest.digests) == expected and list(digest.counts) == counts and digest.document_count == len(DOCS)


def test_digests_are_order_independent_and_version_sensitive():
    from shared.digest import bucket_digests
    a, _ = bucket_digests([("x", 1), ("y", 2), ("z", 3)], 4)
    b, _ = bucket_digests([("z", 3), ("x", 1), ("y", 2)], 4)
    c, _ = bucket_digests([("x", 1), ("y", 9), ("z", 3)], 4)
    assert a == b and a != c


async def test_slow_shard_is_skipped_once_replicas_cover_the_ring(cluster, monkeypatch):
    from shared.config import config
    monkeypatch.setattr(config, "STRAGGLER_GRACE_MS", 20)
    coord, _, servicers, _ = cluster
    for doc_id, text in DOCS.items():
        await coord.ingest(doc_id, text, replication_factor=2)
    stubs = await coord.get_active_stubs()
    vec = embeddings_engine.embed_text("How does Raft replicate its log?")

    # Before any clean repair pass, placement isn't known to be safe: no skipping
    assert coord.straggler_check() is None
    assert (await coord.repair())["errors"] == []
    check = coord.straggler_check()
    assert check is not None and check({"shard_a", "shard_b", "shard_c"}) and not check({"shard_a"})

    servicers["shard_c"].fault_mode, servicers["shard_c"].fault_latency_ms = "slow", 1000
    results, telemetry = await coord.scatter_gather.execute_scatter_gather(vec, stubs, top_k=4, covered=check)
    assert telemetry["stragglers_skipped"] == ["shard_c"] and not telemetry["degraded"]
    assert telemetry["shard_metrics"]["shard_c"]["status"] == "skipped"
    assert telemetry["total_scatter_latency_ms"] < 500
    assert {r.doc_id for r in results} == set(DOCS)  # every doc still found via its other replica

    # Without the predicate (or with rf=1 docs) the coordinator waits for the slow shard
    _, slow = await coord.scatter_gather.execute_scatter_gather(vec, stubs, top_k=4)
    assert slow["stragglers_skipped"] == [] and slow["total_scatter_latency_ms"] >= 1000
    await coord.ingest("doc_single", "A document stored once.", replication_factor=1)
    assert coord.straggler_check() is None


async def test_no_straggler_skipping_after_a_partial_write_until_a_clean_repair(cluster, monkeypatch):
    """A write that missed a replica leaves a doc with one copy: skipping a slow shard could miss it."""
    from coordinator.state_store import StateStore
    from tests.fakes import FakeRedis
    coord, _, servicers, _ = cluster
    coord.state = StateStore(client=FakeRedis())
    for doc_id, text in DOCS.items():
        await coord.ingest(doc_id, text, replication_factor=2)
    assert (await coord.repair())["errors"] == []
    assert coord.straggler_check() is not None

    target = coord.ring.get_nodes("doc_partial", replication_factor=2)[1]
    servicers[target].fault_mode = "down"
    result = await coord.ingest("doc_partial", "Only one replica got this.", replication_factor=2)
    assert result.failed_shards and coord.straggler_check() is None
    coord.repair_requested.clear()  # even once the local flag is consumed, the marker keeps skipping off
    assert coord.straggler_check() is None
    assert coord.state.repair_pending_since() is not None  # visible to other coordinators through Redis

    servicers[target].fault_mode = "none"
    assert (await coord.repair())["errors"] == []
    assert coord.repair_pending_since is None and coord.state.repair_pending_since() is None
    assert coord.straggler_check() is not None
