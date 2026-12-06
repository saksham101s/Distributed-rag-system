import os
import sys

# Ensure project root is in sys.path for direct script execution
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import hashlib
import hmac
import socket
import uuid
import json
import logging
import asyncio
import threading
import time
from contextlib import asynccontextmanager
from typing import Any, Callable, Dict, List, Literal, Optional, Set, Tuple
from fastapi import FastAPI, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from pydantic import BaseModel, Field
import grpc

from proto_gen import vector_service_pb2, vector_service_pb2_grpc

from shared.consistent_hash import ConsistentHashRing
from shared.document_processor import DocumentProcessor
from shared.embeddings import embeddings_engine
from shared.llm import extract_citations, llm_generator, RAGResponse, StreamEvent
from shared.faiss_store import SearchResult
from shared.reranker import reranker
from shared.text_extraction import UnsupportedFileType, doc_id_from_filename, extract_text
from shared.config import config
from shared.telemetry import (
    RAG_QUERY_LATENCY, RAG_CACHE_HITS, RAG_NODE_HEALTH, RAG_DOCUMENTS_INGESTED, RAG_REPAIR_COPIES,
    setup_telemetry, instrument_fastapi, instrument_grpc_client, span,
)
from coordinator.scatter_gather import ScatterGatherEngine
from coordinator.cache import QueryCache
from coordinator.events import EventBus, sse
from coordinator.stats import QueryStats
from coordinator.state_store import StateStore, merge_node_registry

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("CoordinatorService")

# Writes and repair copies move whole documents, so they get a longer deadline than searches
WRITE_TIMEOUT_SECONDS = max(5.0, config.SHARD_TIMEOUT_SECONDS)


class IngestResult(BaseModel):
    """Outcome of writing one document to its target shards."""
    doc_id: str
    doc_version: int
    chunks_created: int
    target_shards: List[str]
    succeeded_shards: List[str]
    failed_shards: Dict[str, str]
    write_quorum: int = 1


def parse_address(address: str) -> Tuple[str, int]:
    """'host:port' → (host, port). Raises ValueError on anything else."""
    host, _, port = address.strip().rpartition(":")
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ValueError(f"Invalid shard address '{address}', expected host:port")
    return host, int(port)


class CoordinatorState:
    """Maintains gRPC channels, the consistent hash ring, the cache, node health and replica repair."""

    def __init__(self, state_store: Optional[StateStore] = None):
        self.ring = ConsistentHashRing(virtual_nodes_per_node=config.VIRTUAL_NODES_PER_SHARD)
        self.doc_processor = DocumentProcessor(chunk_size=config.DEFAULT_CHUNK_SIZE, chunk_overlap=config.DEFAULT_CHUNK_OVERLAP)
        self.scatter_gather = ScatterGatherEngine(timeout_seconds=config.SHARD_TIMEOUT_SECONDS)
        self.cache = QueryCache()

        # Mapping: shard_id -> {address, channel, stub, healthy, vector_count, last_check}
        self.nodes: Dict[str, Dict[str, Any]] = {}
        # doc_id -> version at which it was deleted, so repair doesn't resurrect it from a shard that missed the delete
        self.tombstones: Dict[str, int] = {}
        self.last_repair: Dict[str, Any] = {}
        # shard_id -> unix time it was first seen down (persisted); tombstones newer than that are kept until it's back
        self._known_down_since: Dict[str, float] = {}
        self._event_seq = 0  # last shared event (from other coordinators) re-published here
        # Catalog cache: (epoch, time, holders) from the last clean full listing; any change bumps the epoch
        self._catalog_epoch = 0
        self._catalog: Optional[Tuple[int, float, Dict[str, Dict[str, vector_service_pb2.DocumentSummary]]]] = None
        # Unix time of the oldest write (by any coordinator) that missed a replica and no clean repair has fixed yet
        self.repair_pending_since: Optional[float] = None
        self._lock = asyncio.Lock()
        self._repair_lock = asyncio.Lock()
        self.repair_requested = asyncio.Event()
        # Multi-coordinator: identity, leadership (lease in Redis), last registry/tombstone sync
        self.coordinator_id = config.COORDINATOR_ID or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.is_leader = False
        self._last_version = 0
        # Smallest replication factor of any stored doc (from ingests and full repair listings); straggler skipping
        # needs every doc to have a second copy
        self.min_replication_factor = config.DEFAULT_REPLICATION_FACTOR
        self._last_sync = 0.0
        # Incremental repair: bucket digests seen at the start of the last clean pass, and the membership they belong to
        self._repair_baseline: Optional[Dict[str, Any]] = None
        self._passes_since_full = 0
        self.events = EventBus()
        # Rolling query/ingest statistics for the dashboard (this process only)
        self.stats = QueryStats()
        self.events.listeners.append(self._invalidate_catalog)
        # shard_id -> last injected fault {"mode", "latency_ms"} (dev-only chaos endpoints)
        self.faults: Dict[str, Dict[str, Any]] = {}
        # Durable tombstones + node registry (Redis, or memory). `tombstones` above is the in-process copy.
        self.state = state_store or StateStore(connect=config.REDIS_ENABLED)

    async def _persist(self, fn, *args):
        """Runs a blocking StateStore write in a thread (the store itself falls back to memory if Redis fails)."""
        try:
            await asyncio.to_thread(fn, *args)
        except Exception as e:
            logger.error(f"State store write failed ({fn.__name__}): {e}")

    async def load_state(self) -> Dict[str, str]:
        """Loads tombstones and returns the effective node registry (SHARD_NODES + persisted runtime changes)."""
        try:
            self.tombstones.update(await asyncio.to_thread(self.state.load_tombstones))
            overrides = await asyncio.to_thread(self.state.load_nodes)
            self._known_down_since = await asyncio.to_thread(self.state.load_down_since)
            await self.sync_events(initial=True)
        except Exception as e:
            logger.error(f"Could not load coordinator state ({e}); starting from SHARD_NODES only.")
            overrides = {}
        configured = {shard_id: f"{host}:{port}" for shard_id, host, port in config.shard_nodes()}
        nodes = merge_node_registry(configured, overrides)
        logger.info(f"Coordinator state ({self.state.backend}): {len(self.tombstones)} tombstones, nodes {sorted(nodes)}")
        return nodes

    async def sync_events(self, initial: bool = False) -> int:
        """Pushes this coordinator's notable events to the shared store and re-publishes the ones other coordinators
        pushed since the last call, so every coordinator's activity feed shows the whole cluster. Returns how many
        remote events arrived."""
        outbox = self.events.take_outbox()
        if outbox:
            await asyncio.to_thread(self.state.push_events,
                                    [{**e, "origin": self.coordinator_id} for e in outbox])
        shared = await asyncio.to_thread(self.state.events_after, self._event_seq)
        arrived = 0
        for event in shared:
            self._event_seq = max(self._event_seq, event.get("seq", 0))
            if event.get("origin") == self.coordinator_id:
                continue
            # At startup the history is filled without broadcasting (nobody is subscribed yet)
            self.events.publish(event["type"], {**event["data"], "origin": event.get("origin")},
                                timestamp=event.get("timestamp"), remote=True, broadcast=not initial)
            arrived += 1
        return arrived

    async def refresh_leadership(self) -> bool:
        """Takes or renews the leader lease. Only the leader runs the background repair loop."""
        try:
            leader = await asyncio.to_thread(
                self.state.acquire_lease, self.coordinator_id, int(config.LEADER_LEASE_SECONDS * 1000))
        except Exception as e:
            logger.error(f"Leader lease check failed ({e}); not acting as leader")
            leader = False
        if leader != self.is_leader:
            self.is_leader = leader
            logger.info(f"Coordinator {self.coordinator_id} is {'now' if leader else 'no longer'} the repair leader")
            self.events.publish("leader_changed", {"coordinator_id": self.coordinator_id, "leader": leader})
            if leader:
                self._repair_baseline = None  # another coordinator may have changed things: start with a full pass
                self.repair_requested.set()
        return leader

    async def sync_state(self, force: bool = False) -> Dict[str, Any]:
        """Reloads tombstones and node-registry changes written by other coordinators (Redis backend only).
        New shards are registered (they join the ring at the next heartbeat); removed ones are dropped."""
        if self.state.backend != "redis" or (not force and time.time() - self._last_sync < config.STATE_SYNC_SECONDS):
            return {"added": [], "removed": []}
        self._last_sync = time.time()
        try:
            tombstones = await asyncio.to_thread(self.state.load_tombstones)
            overrides = await asyncio.to_thread(self.state.load_nodes)
        except Exception as e:
            logger.error(f"State sync failed: {e}")
            return {"added": [], "removed": []}
        self.tombstones = tombstones
        try:
            self.repair_pending_since = await asyncio.to_thread(self.state.repair_pending_since)
        except Exception as e:
            logger.error(f"State sync (repair pending) failed: {e}")
        configured = {shard_id: f"{host}:{port}" for shard_id, host, port in config.shard_nodes()}
        wanted = merge_node_registry(configured, overrides)
        added = [s for s in wanted if s not in self.nodes]
        removed = [s for s in self.nodes if s not in wanted and not self.nodes[s]["draining"]]
        for shard_id in added:
            host, port = parse_address(wanted[shard_id])
            await self.register_node(shard_id, host, port, healthy=False)
            self.events.publish("node_added", {"shard_id": shard_id, "address": wanted[shard_id]})
        for shard_id in removed:
            async with self._lock:
                info = self.nodes.pop(shard_id)
                self.ring.remove_node(shard_id)
            await info["channel"].close()
            RAG_NODE_HEALTH.labels(shard_id=shard_id).set(0)
            self.events.publish("node_removed", {"shard_id": shard_id, "address": info["address"]})
        if added or removed:
            logger.info(f"State sync: registered {added}, dropped {removed}")
        return {"added": added, "removed": removed}

    async def register_node(self, shard_id: str, host: str, port: int, healthy: bool = True):
        """Registers a shard node endpoint and creates its gRPC channel. With `healthy` it joins the ring right away;
        otherwise it joins at the first heartbeat that reaches it."""
        async with self._lock:
            address = f"{host}:{port}"
            # Cap reconnect backoff so a restarted shard is noticed within a few heartbeats
            channel = grpc.aio.insecure_channel(address, options=[
                ("grpc.initial_reconnect_backoff_ms", 200),
                ("grpc.min_reconnect_backoff_ms", 200),
                ("grpc.max_reconnect_backoff_ms", 2000),
            ])
            self.nodes[shard_id] = {
                "shard_id": shard_id,
                "host": host,
                "port": port,
                "address": address,
                "channel": channel,
                "stub": vector_service_pb2_grpc.VectorStoreServiceStub(channel),
                "healthy": healthy,
                "draining": False,
                "vector_count": 0,
                "last_check": time.time(),
                "down_since": self._known_down_since.get(shard_id),
            }
            if healthy:
                self.ring.add_node(shard_id)
            RAG_NODE_HEALTH.labels(shard_id=shard_id).set(1 if healthy else 0)
            logger.info(f"Registered shard node [{shard_id}] at {address}")

    async def close(self):
        """Closes every gRPC channel."""
        for info in self.nodes.values():
            await info["channel"].close()
            if "control_channel" in info:
                await info["control_channel"].close()

    async def get_active_stubs(self) -> Dict[str, vector_service_pb2_grpc.VectorStoreServiceStub]:
        """Returns dictionary of healthy shard stubs."""
        async with self._lock:
            return {shard_id: info["stub"] for shard_id, info in self.nodes.items() if info["healthy"]}

    async def check_node_health(self) -> bool:
        """Pings every node's HealthCheck concurrently and updates the ring. Returns True if membership changed."""
        async def probe(stub) -> Optional[vector_service_pb2.HealthCheckResponse]:
            try:
                req = vector_service_pb2.HealthCheckRequest(client_id="coordinator_heartbeat")
                return await asyncio.wait_for(stub.HealthCheck(req), timeout=1.0)
            except Exception:
                return None

        snapshot = list(self.nodes.items())
        responses = await asyncio.gather(*(probe(info["stub"]) for _, info in snapshot))

        changed = False
        down_changes: List[Tuple[str, Optional[float]]] = []
        async with self._lock:
            for (shard_id, info), resp in zip(snapshot, responses):
                info["last_check"] = time.time()
                if self.nodes.get(shard_id) is not info:
                    continue  # removed while we were probing
                up = resp is not None and resp.healthy
                if up and info["down_since"] is not None:
                    info["down_since"] = None
                    down_changes.append((shard_id, None))
                elif not up and info["down_since"] is None:
                    info["down_since"] = time.time()
                    down_changes.append((shard_id, info["down_since"]))
                if up:
                    if not info["healthy"]:
                        logger.info(f"HEARTBEAT: Shard node [{shard_id}] RECOVERED! Re-adding to hash ring.")
                        info["healthy"] = True
                        if not info["draining"]:
                            self.ring.add_node(shard_id)
                        changed = True
                        self.events.publish("node_up", {"shard_id": shard_id, "address": info["address"]})
                    info["vector_count"] = resp.vector_count
                    RAG_NODE_HEALTH.labels(shard_id=shard_id).set(1)
                else:
                    if info["healthy"]:
                        logger.warning(f"HEARTBEAT: Shard node [{shard_id}] FAILED / UNREACHABLE! Removing from active hash ring.")
                        info["healthy"] = False
                        self.ring.remove_node(shard_id)
                        changed = True
                        self.events.publish("node_down", {"shard_id": shard_id, "address": info["address"]})
                    RAG_NODE_HEALTH.labels(shard_id=shard_id).set(0)

        for shard_id, since in down_changes:
            await self._persist(self.state.set_down_since, shard_id, since)
        if changed:
            self.repair_requested.set()
        return changed

    async def _write_to_shards(
        self,
        stubs: Dict[str, vector_service_pb2_grpc.VectorStoreServiceStub],
        shard_ids: List[str],
        pb_chunks: List[vector_service_pb2.VectorChunk],
        is_replica_sync: bool,
    ) -> Tuple[List[str], Dict[str, str]]:
        """Sends one IngestVector to each shard concurrently. Returns (succeeded, {failed_shard: reason})."""
        async def write(shard_id: str) -> Optional[str]:
            stub = stubs.get(shard_id)
            if stub is None:
                return "shard not healthy"
            try:
                resp = await asyncio.wait_for(
                    stub.IngestVector(vector_service_pb2.IngestVectorRequest(
                        shard_id=shard_id, chunks=pb_chunks, is_replica_sync=is_replica_sync,
                    )),
                    timeout=WRITE_TIMEOUT_SECONDS,
                )
                return None if resp.success else (resp.message or "shard rejected write")
            except asyncio.TimeoutError:
                return "timeout"
            except Exception as e:
                return str(e)

        errors = await asyncio.gather(*(write(s) for s in shard_ids))
        succeeded = [s for s, err in zip(shard_ids, errors) if err is None]
        failed = {s: err for s, err in zip(shard_ids, errors) if err is not None}
        return succeeded, failed

    async def ingest(
        self,
        doc_id: str,
        text: str,
        metadata: Optional[Dict[str, Any]] = None,
        replication_factor: Optional[int] = None,
        write_quorum: Optional[int] = None,
    ) -> IngestResult:
        """Chunks, embeds and upserts a document on its ring-assigned shards, then drops older copies elsewhere.

        `write_quorum` (default WRITE_QUORUM, clamped to the replication factor) is the number of acks the caller
        needs. If fewer healthy target shards exist, nothing is written (503).
        """
        rf = replication_factor or config.DEFAULT_REPLICATION_FACTOR
        self.min_replication_factor = min(self.min_replication_factor, rf)
        quorum = max(1, min(write_quorum or config.WRITE_QUORUM, rf))
        version = await self.next_version()
        target_shards = self.ring.get_nodes(doc_id, replication_factor=rf)
        if not target_shards:
            raise HTTPException(status_code=503, detail="No active shard nodes available in hash ring.")
        if len(target_shards) < quorum:
            raise HTTPException(status_code=503, detail=(
                f"Write quorum {quorum} can't be met: only {len(target_shards)} healthy shard(s) available."
            ))

        chunks = self.doc_processor.process_document(doc_id, text, metadata)
        with span("embed_batch", chunks=len(chunks)):
            embeddings = await asyncio.to_thread(embeddings_engine.embed_batch, [c.text for c in chunks])

        pb_chunks = [
            vector_service_pb2.VectorChunk(
                chunk_id=c.chunk_id,
                doc_id=c.doc_id,
                text=c.text,
                chunk_index=c.chunk_index,
                metadata_json=json.dumps(c.metadata),
                embedding=embeddings[i].tolist(),
                doc_version=version,
                replication_factor=rf,
            )
            for i, c in enumerate(chunks)
        ]

        stubs = await self.get_active_stubs()
        succeeded, failed = await self._write_to_shards(stubs, target_shards, pb_chunks, is_replica_sync=False)

        if succeeded:
            # The doc may have lived on other shards before (ring changed, or a different replication factor)
            others = [s for s in stubs if s not in target_shards]
            await asyncio.gather(
                *(self._delete_on_shard(stubs[s], doc_id, below_version=version) for s in others),
                return_exceptions=True,
            )
            if self.tombstones.pop(doc_id, None) is not None:
                await self._persist(self.state.clear_tombstones, doc_id)
            await asyncio.to_thread(self.cache.invalidate_all)
            RAG_DOCUMENTS_INGESTED.inc()
            self.stats.record_ingest()
            self.events.publish("document_ingested", {
                "doc_id": doc_id, "doc_version": version, "chunks": len(chunks),
                "target_shards": target_shards, "failed_shards": failed,
            })
        if failed:
            # Any shard that missed the write gets filled in by the repair loop. Until then some doc may have a single
            # copy, so no coordinator may skip slow shards (straggler_check)
            self.repair_pending_since = self.repair_pending_since or time.time()
            await self._persist(self.state.mark_repair_pending, self.repair_pending_since)
            self.repair_requested.set()

        return IngestResult(
            doc_id=doc_id,
            doc_version=version,
            chunks_created=len(chunks),
            target_shards=target_shards,
            succeeded_shards=succeeded,
            failed_shards=failed,
            write_quorum=quorum,
        )

    async def _delete_on_shard(self, stub, doc_id: str, below_version: int = 0) -> int:
        resp = await asyncio.wait_for(
            stub.DeleteDocument(vector_service_pb2.DeleteDocumentRequest(doc_id=doc_id, below_version=below_version)),
            timeout=WRITE_TIMEOUT_SECONDS,
        )
        return resp.deleted_count

    async def next_version(self) -> int:
        """A document version that orders every write cluster-wide: strictly increasing across all coordinators
        sharing Redis (a WATCH/MULTI counter), and ≥ this coordinator's clock in ns so it still reads as a time."""
        floor = max(time.time_ns(), self._last_version + 1)
        version = self._last_version = await asyncio.to_thread(self.state.next_version, floor)
        return version

    async def delete(self, doc_id: str) -> Dict[str, Any]:
        """Deletes a document from every healthy shard and records a (persisted) tombstone for shards that are down."""
        self.tombstones[doc_id] = await self.next_version()
        await self._persist(self.state.set_tombstone, doc_id, self.tombstones[doc_id])
        stubs = await self.get_active_stubs()
        results = await asyncio.gather(
            *(self._delete_on_shard(stub, doc_id) for stub in stubs.values()), return_exceptions=True
        )
        deleted = {s: r for s, r in zip(stubs, results) if not isinstance(r, Exception)}
        failed = {s: str(r) for s, r in zip(stubs, results) if isinstance(r, Exception)}
        await asyncio.to_thread(self.cache.invalidate_all)
        result = {"doc_id": doc_id, "deleted_chunks": deleted, "failed_shards": failed}
        self.events.publish("document_deleted", result)
        return result

    async def repair(self) -> Dict[str, Any]:
        """Anti-entropy pass: makes every doc live (at its latest version) on exactly its ring-assigned shards.

        Copies missing/stale replicas from a shard that holds the latest version, then trims copies on shards
        the ring no longer assigns. Only healthy shards take part.
        """
        async with self._repair_lock:
            start = time.perf_counter()
            started_at = time.time()
            stubs = await self.get_active_stubs()
            summary: Dict[str, Any] = {"copied": 0, "trimmed": 0, "tombstoned": 0, "errors": []}
            await self._prune_tombstones()
            scope, buckets, snapshot = await self._repair_scope(stubs)
            if scope == "none":
                holders, list_errors = {}, []
            else:
                holders, list_errors = await self._collect_listings(buckets if scope == "incremental" else None)
            summary["errors"].extend(f"list: {e}" for e in list_errors)
            if scope == "full" and not list_errors:
                self.min_replication_factor = min(
                    [config.DEFAULT_REPLICATION_FACTOR] + [d.replication_factor or config.DEFAULT_REPLICATION_FACTOR
                                                            for held in holders.values() for d in held.values()])

            for doc_id, held in holders.items():
                try:
                    latest = max(d.doc_version for d in held.values())
                    tombstone = self.tombstones.get(doc_id)
                    if tombstone is not None and latest < tombstone:
                        for shard_id in held:
                            await self._delete_on_shard(stubs[shard_id], doc_id, below_version=tombstone)
                        summary["tombstoned"] += 1
                        continue

                    fresh = {s for s, d in held.items() if d.doc_version == latest}
                    rf = next(d.replication_factor for d in held.values() if d.doc_version == latest) \
                        or config.DEFAULT_REPLICATION_FACTOR
                    targets = self.ring.get_nodes(doc_id, replication_factor=rf)
                    missing = [t for t in targets if t not in fresh]

                    if missing:
                        source = next((s for s in targets if s in fresh), next(iter(fresh)))
                        fetched = await asyncio.wait_for(
                            stubs[source].FetchDocument(vector_service_pb2.FetchDocumentRequest(doc_id=doc_id)),
                            timeout=WRITE_TIMEOUT_SECONDS,
                        )
                        copied, failed = await self._write_to_shards(stubs, missing, list(fetched.chunks), is_replica_sync=True)
                        fresh.update(copied)
                        summary["copied"] += len(copied)
                        RAG_REPAIR_COPIES.labels(action="copied").inc(len(copied))
                        summary["errors"].extend(f"{doc_id} -> {s}: {e}" for s, e in failed.items())

                    if all(t in fresh for t in targets):
                        extras = [s for s in held if s not in targets]
                        for shard_id in extras:
                            # below_version guards against deleting a newer copy written while we were working
                            await self._delete_on_shard(stubs[shard_id], doc_id, below_version=latest + 1)
                        summary["trimmed"] += len(extras)
                        RAG_REPAIR_COPIES.labels(action="trimmed").inc(len(extras))
                except Exception as e:
                    summary["errors"].append(f"{doc_id}: {e}")

            if summary["copied"] or summary["trimmed"] or summary["tombstoned"]:
                await asyncio.to_thread(self.cache.invalidate_all)
            # Next pass compares against the digests taken at the *start* of this one, so anything that changed
            # while it ran (including its own copies and trims) is checked again
            if summary["errors"] or snapshot is None:
                self._repair_baseline = None
            else:
                self._repair_baseline = snapshot
            self._passes_since_full = 0 if scope == "full" else self._passes_since_full + 1
            summary.update({
                "scope": scope,
                "buckets_checked": len(buckets) if scope == "incremental" else (0 if scope == "none" else config.REPAIR_DIGEST_BUCKETS),
                "documents_seen": len(holders),
                "shards": sorted(stubs),
                "duration_ms": round((time.perf_counter() - start) * 1000.0, 2),
                "finished_at": time.time(),
            })
            self.last_repair = summary
            if not summary["errors"]:
                # A clean pass fixed every write that missed a replica before it started (such a write changed a
                # bucket digest after the baseline, so even an incremental pass looked at it)
                if self.repair_pending_since is not None and self.repair_pending_since < started_at:
                    self.repair_pending_since = None
                await self._persist(self.state.clear_repair_pending, started_at)
            if summary["copied"] or summary["trimmed"] or summary["tombstoned"] or summary["errors"]:
                logger.info(f"REPAIR: {summary}")
                self.events.publish("repair_completed", summary)
            return summary

    def straggler_check(self) -> Optional[Callable[[Set[str]], bool]]:
        """For tail-tolerant reads: a predicate "do these responding shards hold a replica of every key?", or None
        when skipping slow shards isn't known to be safe (no clean repair yet, repair pending, or rf < 2 docs)."""
        if (config.STRAGGLER_GRACE_MS < 0 or not self.last_repair or self.last_repair.get("errors")
                or self.repair_requested.is_set() or self._repair_lock.locked()
                or self.repair_pending_since is not None or self.min_replication_factor < 2):
            return None
        sets = self.ring.replica_sets(self.min_replication_factor)
        return lambda responded: bool(sets) and all(s & responded for s in sets)

    def _membership_signature(self, stubs: Dict[str, Any]) -> str:
        """Changes whenever the set of shards, the ring, or the tombstones change (each needs a full pass)."""
        parts = [",".join(sorted(stubs)), ",".join(sorted(self.ring.get_all_nodes())),
                 ",".join(f"{d}:{v}" for d, v in sorted(self.tombstones.items()))]
        return hashlib.sha256("|".join(parts).encode()).hexdigest()

    async def _repair_scope(self, stubs: Dict[str, Any]) -> Tuple[str, List[int], Optional[Dict[str, Any]]]:
        """Decides what this repair pass must look at: ("full" | "incremental" | "none", dirty buckets, digest snapshot).

        The snapshot is None when a digest call failed (then the pass is full and no baseline is kept).
        """
        n = max(1, config.REPAIR_DIGEST_BUCKETS)

        async def digest(shard_id: str):
            resp = await asyncio.wait_for(
                stubs[shard_id].DigestDocuments(vector_service_pb2.DigestRequest(num_buckets=n)),
                timeout=config.SHARD_TIMEOUT_SECONDS,
            )
            return shard_id, list(resp.digests)

        results = await asyncio.gather(*(digest(s) for s in stubs), return_exceptions=True)
        if any(isinstance(r, Exception) for r in results):
            return "full", [], None
        snapshot = {"signature": self._membership_signature(stubs), "buckets": n, "digests": dict(results)}

        base = self._repair_baseline
        if (base is None or base["signature"] != snapshot["signature"] or base["buckets"] != n
                or config.REPAIR_FULL_EVERY <= 1 or self._passes_since_full + 1 >= config.REPAIR_FULL_EVERY):
            return "full", [], snapshot
        dirty = sorted({
            b for shard_id, digests in snapshot["digests"].items()
            for b, d in enumerate(digests) if base["digests"][shard_id][b] != d
        })
        return ("incremental" if dirty else "none"), dirty, snapshot

    async def _prune_tombstones(self):
        """Drops tombstones older than TOMBSTONE_TTL_SECONDS so the set doesn't grow forever."""
        if config.TOMBSTONE_TTL_SECONDS <= 0:
            return
        cutoff = time.time_ns() - int(config.TOMBSTONE_TTL_SECONDS * 1e9)
        # A shard that's been down since before a tombstone was written may still hold the deleted doc: keep every
        # tombstone newer than the earliest such outage until that shard is back (or removed)
        down = [info["down_since"] for info in self.nodes.values() if info["down_since"] is not None]
        if down:
            cutoff = min(cutoff, int(min(down) * 1e9))
        expired = [d for d, v in self.tombstones.items() if v < cutoff]
        for doc_id in expired:
            del self.tombstones[doc_id]
        if expired:
            await self._persist(self.state.clear_tombstones, *expired)
            logger.info(f"Pruned {len(expired)} expired tombstones")

    async def add_node(self, shard_id: str, address: str) -> Dict[str, Any]:
        """Adds a shard at runtime (persisted). It joins the ring once a heartbeat reaches it; repair then moves its share."""
        try:
            host, port = parse_address(address)
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
        if shard_id in self.nodes:
            raise HTTPException(status_code=409, detail=f"Shard '{shard_id}' is already registered.")
        await self.register_node(shard_id, host, port, healthy=False)
        await self._persist(self.state.save_node, shard_id, f"{host}:{port}")
        self.events.publish("node_added", {"shard_id": shard_id, "address": f"{host}:{port}"})
        await self.check_node_health()
        info = self.nodes[shard_id]
        return {"shard_id": shard_id, "address": info["address"], "healthy": info["healthy"]}

    async def remove_node(self, shard_id: str) -> Dict[str, Any]:
        """Drains a shard out of the cluster (persisted): leaves the ring, repair copies its documents to their new
        targets and trims them from it, then the shard is unregistered. A down shard is dropped right away."""
        async with self._lock:
            info = self.nodes.get(shard_id)
            if info is None:
                raise HTTPException(status_code=404, detail=f"Unknown shard '{shard_id}'")
            info["draining"] = True
            self.ring.remove_node(shard_id)
        repair = await self.repair()
        if info["healthy"]:
            # Every doc it held should now be trimmed from it; if any remain, a copy failed and dropping it would lose data
            try:
                left = await asyncio.wait_for(
                    info["stub"].ListDocuments(vector_service_pb2.ListDocumentsRequest()), timeout=config.SHARD_TIMEOUT_SECONDS,
                )
                remaining = len(left.documents)
            except Exception:
                remaining = 0  # went down mid-drain: its data is only reachable via other replicas anyway
            if remaining:
                raise HTTPException(status_code=409, detail={
                    "message": f"Drain incomplete: '{shard_id}' still holds {remaining} document(s). It stays out of the ring; retry.",
                    "repair": repair,
                })
        async with self._lock:
            self.nodes.pop(shard_id, None)
        self.faults.pop(shard_id, None)
        await info["channel"].close()
        RAG_NODE_HEALTH.labels(shard_id=shard_id).set(0)
        await self._persist(self.state.mark_node_removed, shard_id)
        self.events.publish("node_removed", {"shard_id": shard_id, "address": info["address"]})
        return {"shard_id": shard_id, "removed": True, "repair": repair}

    def status_snapshot(self) -> Dict[str, Any]:
        """Cluster topology, health and ring share, as served by /cluster/status and the event stream."""
        ring_dist = self.ring.ring_distribution()
        return {
            "total_nodes": len(self.nodes),
            "healthy_nodes": sum(1 for n in self.nodes.values() if n["healthy"]),
            "replication_factor": config.DEFAULT_REPLICATION_FACTOR,
            "virtual_nodes": config.VIRTUAL_NODES_PER_SHARD,
            "write_quorum": max(1, min(config.WRITE_QUORUM, config.DEFAULT_REPLICATION_FACTOR)),
            "state_backend": self.state.backend,
            "state_degraded": self.state.degraded,
            "coordinator_id": self.coordinator_id,
            "repair_leader": self.is_leader,
            "tombstones": len(self.tombstones),
            "ring_distribution": ring_dist,
            "nodes": [
                {
                    "shard_id": shard_id,
                    "address": info["address"],
                    "healthy": info["healthy"],
                    "draining": info["draining"],
                    "vector_count": info["vector_count"],
                    "ring_share_pct": ring_dist.get(shard_id, 0.0),
                    "fault": self.faults.get(shard_id, {"mode": "none", "latency_ms": 0}),
                    "down_since": info["down_since"],
                }
                for shard_id, info in self.nodes.items()
            ],
            "last_repair": self.last_repair,
            "chaos_enabled": config.CHAOS_ENABLED,
        }

    async def _collect_listings(
        self, buckets: Optional[List[int]] = None
    ) -> Tuple[Dict[str, Dict[str, vector_service_pb2.DocumentSummary]], List[str]]:
        """ListDocuments on every healthy shard → ({doc_id: {shard_id: summary}}, errors). `buckets` limits it to
        docs in those digest buckets (incremental repair)."""
        stubs = await self.get_active_stubs()
        request = (vector_service_pb2.ListDocumentsRequest(num_buckets=config.REPAIR_DIGEST_BUCKETS, buckets=buckets)
                   if buckets else vector_service_pb2.ListDocumentsRequest())

        async def list_docs(shard_id: str):
            resp = await asyncio.wait_for(
                stubs[shard_id].ListDocuments(request),
                timeout=config.SHARD_TIMEOUT_SECONDS,
            )
            return shard_id, resp.documents

        holders: Dict[str, Dict[str, vector_service_pb2.DocumentSummary]] = {}
        errors: List[str] = []
        for item in await asyncio.gather(*(list_docs(s) for s in stubs), return_exceptions=True):
            if isinstance(item, Exception):
                errors.append(str(item))
                continue
            shard_id, docs = item
            for d in docs:
                holders.setdefault(d.doc_id, {})[shard_id] = d
        return holders, errors

    def _describe_document(self, doc_id: str, held: Dict[str, vector_service_pb2.DocumentSummary]) -> Dict[str, Any]:
        """Merges per-shard summaries of one doc into a catalog entry with its replication health."""
        latest = max(held.values(), key=lambda d: d.doc_version)
        rf = latest.replication_factor or config.DEFAULT_REPLICATION_FACTOR
        targets = self.ring.get_nodes(doc_id, replication_factor=rf)
        fresh = {s for s, d in held.items() if d.doc_version == latest.doc_version}
        if any(t not in fresh for t in targets):
            status = "under_replicated"
        elif any(s not in targets for s in held):
            status = "over_replicated"
        else:
            status = "ok"
        return {
            "doc_id": doc_id,
            "doc_version": latest.doc_version,
            "ingested_at": latest.doc_version / 1e9,
            "chunk_count": latest.chunk_count,
            "replication_factor": rf,
            "metadata": json.loads(latest.metadata_json) if latest.metadata_json else {},
            "target_shards": targets,
            "replicas": [
                {"shard_id": s, "doc_version": d.doc_version, "stale": d.doc_version != latest.doc_version}
                for s, d in sorted(held.items())
            ],
            "replication_status": status,
        }

    def _invalidate_catalog(self, _event_type: str = ""):
        self._catalog_epoch += 1

    async def _catalog_listings(self) -> Tuple[Dict[str, Dict[str, vector_service_pb2.DocumentSummary]], List[str]]:
        """Full listing for the catalog, cached until an event (ingest, delete, repair, membership, fault, or one
        from another coordinator) invalidates it, or for CATALOG_CACHE_SECONDS. Listings with errors aren't cached."""
        cached = self._catalog
        if (cached and cached[0] == self._catalog_epoch and config.CATALOG_CACHE_SECONDS > 0
                and time.time() - cached[1] < config.CATALOG_CACHE_SECONDS):
            return cached[2], []
        epoch = self._catalog_epoch
        holders, errors = await self._collect_listings()
        if not errors and epoch == self._catalog_epoch:
            self._catalog = (epoch, time.time(), holders)
        return holders, errors

    async def list_documents(self) -> Dict[str, Any]:
        """Catalog of every document on the healthy shards, newest first."""
        holders, errors = await self._catalog_listings()
        docs = [self._describe_document(doc_id, held) for doc_id, held in holders.items()]
        docs.sort(key=lambda d: d["doc_version"], reverse=True)
        return {"documents": docs, "errors": errors}

    async def get_document(self, doc_id: str, retry: bool = True) -> Optional[Dict[str, Any]]:
        """Catalog entry plus chunk texts for one document, or None if no healthy shard holds it."""
        holders, _ = await self._catalog_listings()
        held = holders.get(doc_id)
        if not held:
            return None
        entry = self._describe_document(doc_id, held)
        stubs = await self.get_active_stubs()
        source = next(r["shard_id"] for r in entry["replicas"] if not r["stale"])
        try:
            fetched = await asyncio.wait_for(
                stubs[source].FetchDocument(vector_service_pb2.FetchDocumentRequest(doc_id=doc_id, omit_embeddings=True)),
                timeout=WRITE_TIMEOUT_SECONDS,
            )
        except (grpc.aio.AioRpcError, KeyError):
            if not retry:
                raise
            self._invalidate_catalog()  # the cached listing was out of date: list again
            return await self.get_document(doc_id, retry=False)
        entry["chunks"] = [
            {"chunk_id": c.chunk_id, "chunk_index": c.chunk_index, "text": c.text}
            for c in sorted(fetched.chunks, key=lambda c: c.chunk_index)
        ]
        entry["served_by"] = source
        return entry

    def _control_stub(self, info: Dict[str, Any]):
        """Stub for the shard's chaos control port (port + CHAOS_CONTROL_PORT_OFFSET), created on first use."""
        if config.CHAOS_CONTROL_PORT_OFFSET <= 0:
            return None
        if "control_stub" not in info:
            address = f"{info['host']}:{info['port'] + config.CHAOS_CONTROL_PORT_OFFSET}"
            info["control_channel"] = grpc.aio.insecure_channel(address)
            info["control_stub"] = vector_service_pb2_grpc.VectorStoreServiceStub(info["control_channel"])
        return info["control_stub"]

    async def set_fault(self, shard_id: str, mode: str, latency_ms: int = 0) -> Dict[str, Any]:
        """Dev-only: injects a fault on one shard (down / slow / wipe / none) and lets heartbeat + repair react."""
        info = self.nodes.get(shard_id)
        if info is None:
            raise HTTPException(status_code=404, detail=f"Unknown shard '{shard_id}'")
        request = vector_service_pb2.FaultRequest(mode=mode, latency_ms=latency_ms)
        resp = None
        control = self._control_stub(info)
        if control is not None:
            # The shard's chaos control port stays up while "down" has closed its main listener
            try:
                resp = await asyncio.wait_for(control.SetFault(request), timeout=2.0)
            except (grpc.aio.AioRpcError, asyncio.TimeoutError):
                resp = None  # no control port (e.g. in-process test shards): use the main one
        if resp is None:
            try:
                resp = await asyncio.wait_for(info["stub"].SetFault(request), timeout=WRITE_TIMEOUT_SECONDS)
            except grpc.aio.AioRpcError as e:
                raise HTTPException(status_code=502, detail=f"{shard_id}: {e.details()}")
            except asyncio.TimeoutError:
                raise HTTPException(status_code=504, detail=f"{shard_id}: SetFault timed out")

        self.faults[shard_id] = {"mode": resp.mode, "latency_ms": resp.latency_ms}
        result = {"shard_id": shard_id, "requested": mode, "mode": resp.mode,
                  "latency_ms": resp.latency_ms, "vector_count": resp.vector_count}
        self.events.publish("fault_injected", result)
        # Down/up shows up at the next heartbeat; a wipe keeps the shard healthy, so ask for repair directly
        if mode == "none":
            await asyncio.sleep(0.3)  # the shard reopens its listener just after replying
        await self.check_node_health()
        if mode == "wipe":
            self.repair_requested.set()
        return result


coordinator = CoordinatorState()


async def _heartbeat_loop():
    while True:
        try:
            if await asyncio.to_thread(coordinator.state.maybe_reconnect):
                await coordinator.sync_state(force=True)
            await asyncio.to_thread(coordinator.cache.maybe_reconnect)
            await coordinator.refresh_leadership()
            await coordinator.sync_state()
            await coordinator.sync_events()
            await coordinator.check_node_health()
            if coordinator.events.subscriber_count:
                coordinator.events.publish("cluster_status", coordinator.status_snapshot())
                coordinator.events.publish("stats", coordinator.stats.snapshot())
        except Exception as e:
            logger.error(f"Heartbeat loop error: {e}")
        await asyncio.sleep(config.HEARTBEAT_INTERVAL_SECONDS)


async def _repair_loop():
    interval = config.REPAIR_INTERVAL_SECONDS or None
    while True:
        try:
            await asyncio.wait_for(coordinator.repair_requested.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        coordinator.repair_requested.clear()
        if not coordinator.is_leader:
            continue  # another coordinator holds the lease and runs repair
        try:
            await coordinator.repair()
        except Exception as e:
            logger.error(f"Repair loop error: {e}")


# None = no warm-up started (tests), False = loading, True = models loaded
_models_ready: Dict[str, Optional[bool]] = {"ready": None}


async def _warm_models():
    """Loads the embedding model (and the re-ranker when enabled) in the background, so the first request doesn't
    pay for the import + load (tens of seconds on a small CPU). `/healthz` reports not-ready until it's done."""
    _models_ready["ready"] = False
    try:
        await asyncio.to_thread(embeddings_engine.embed_text, "warm-up")
        if reranker.enabled:
            await asyncio.to_thread(lambda: reranker.model)
        logger.info("Models loaded")
    except Exception as e:
        logger.error(f"Model warm-up failed ({e}); they'll load on first use")
    _models_ready["ready"] = True


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Registers the shard topology (SHARD_NODES + persisted runtime changes), loads tombstones, and runs the
    heartbeat + repair loops."""
    for shard_id, address in (await coordinator.load_state()).items():
        host, port = parse_address(address)
        await coordinator.register_node(shard_id, host, port)
    tasks = [asyncio.create_task(_heartbeat_loop()), asyncio.create_task(_repair_loop())]
    if config.WARM_MODELS:
        tasks.append(asyncio.create_task(_warm_models()))
    yield
    for t in tasks:
        t.cancel()
    try:  # hand the repair lease over right away instead of letting it expire
        await asyncio.to_thread(coordinator.state.release_lease, coordinator.coordinator_id)
    except Exception as e:
        logger.warning(f"Could not release the leader lease: {e}")
    await coordinator.close()


setup_telemetry(config.TRACING_EXPORTER, service_name="rag-coordinator")
instrument_grpc_client()

app = FastAPI(
    title="Distributed RAG Coordinator API",
    description="Coordinator microservice for sharded vector search, scatter-gather queries, caching, and fault tolerance.",
    version="2.6.0",
    lifespan=lifespan,
)

ROLE_RANK = {"reader": 1, "writer": 2, "admin": 3}


def _key_roles() -> Dict[str, str]:
    """Configured API keys → role. API_KEY is an admin key; API_KEYS adds "key:role" entries."""
    roles: Dict[str, str] = {}
    for entry in filter(None, (e.strip() for e in config.API_KEYS.split(","))):
        key, _, role = entry.rpartition(":")
        if key and role in ROLE_RANK:
            roles[key] = role
        else:
            logger.error(f"Ignoring malformed API_KEYS entry (expected key:reader|writer|admin)")
    if config.API_KEY:
        roles[config.API_KEY] = "admin"
    return roles


def _required_role(method: str, path: str) -> str:
    """Least role a request needs: cluster changes and chaos = admin, document writes = writer, the rest = reader."""
    if method in ("POST", "DELETE", "PUT", "PATCH"):
        if path.startswith("/api/v1/chaos") or path.startswith("/api/v1/cluster/"):
            return "admin"
        if path.startswith("/api/v1/documents"):
            return "writer"
    return "reader"


def _token_secret(roles: Dict[str, str]) -> bytes:
    """Signing key for stream tokens, derived from the configured keys (so every coordinator agrees, and rotating
    the keys invalidates outstanding tokens)."""
    return hashlib.sha256(("rag-stream-token\x00" + "\x00".join(sorted(roles))).encode()).digest()


def issue_stream_token(role: str, roles: Dict[str, str], now: Optional[float] = None) -> Tuple[str, int]:
    """A short-lived token for GET /cluster/events: `<expiry>.<role>.<hmac>`."""
    expires = int((now or time.time()) + config.STREAM_TOKEN_SECONDS)
    payload = f"{expires}.{role}"
    sig = hmac.new(_token_secret(roles), payload.encode(), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}", expires


def verify_stream_token(token: str, roles: Dict[str, str], now: Optional[float] = None) -> Optional[str]:
    """The token's role if its signature is valid and it hasn't expired, else None."""
    try:
        expires, role, sig = token.split(".")
        expected = hmac.new(_token_secret(roles), f"{expires}.{role}".encode(), hashlib.sha256).hexdigest()
        if hmac.compare_digest(sig, expected) and int(expires) > (now or time.time()) and role in ROLE_RANK:
            return role
    except ValueError:
        pass
    return None


def _presented_key(request: Request) -> str:
    """The API key a request carries, from Authorization: Bearer or X-API-Key."""
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return request.headers.get("x-api-key", "")


def _role_for(request: Request, roles: Dict[str, str]) -> Optional[str]:
    key = _presented_key(request)
    for known, role in roles.items():
        if key and hmac.compare_digest(key.encode(), known.encode()):
            return role
    if request.url.path == "/api/v1/cluster/events" and request.query_params.get("token"):
        return verify_stream_token(request.query_params["token"], roles)
    return None


@app.middleware("http")
async def require_api_key(request: Request, call_next):
    """With API keys configured, /api/ requests need a key (or, for the event stream, a stream token) whose role is
    high enough: 401 without a valid one, 403 if the role is too low. /metrics and the UI stay open."""
    roles = _key_roles()
    if roles and request.url.path.startswith("/api/") and request.method != "OPTIONS":
        role = _role_for(request, roles)
        if role is None:
            return JSONResponse(status_code=401, content={"detail": "Missing or invalid API key."}, headers={"WWW-Authenticate": "Bearer"})
        needed = _required_role(request.method, request.url.path)
        if ROLE_RANK[role] < ROLE_RANK[needed]:
            return JSONResponse(status_code=403, content={"detail": f"This API key's role ({role}) can't do that; it needs {needed}."})
        request.state.role = role
    return await call_next(request)


class RateLimiter:
    """`per_minute` requests per client.

    With a Redis client (`redis_getter()`), a fixed one-minute window counted with INCR, shared by every coordinator.
    Otherwise (or if Redis fails) a per-process token bucket refilled continuously.
    """

    def __init__(self, per_minute: int, redis_getter: Optional[Callable[[], Any]] = None):
        self.per_minute = per_minute
        self._buckets: Dict[str, Tuple[float, float]] = {}  # client -> (tokens, last refill time)
        self._redis_getter = redis_getter

    def allow_shared(self, client: str) -> Tuple[bool, float]:
        """Redis-backed check when Redis is available, else the in-process bucket. Blocking (run it in a thread)."""
        redis_client = self._redis_getter() if self._redis_getter and self.per_minute > 0 else None
        if redis_client is not None:
            now = time.time()
            window = int(now // 60)
            key = f"rag:ratelimit:{client}:{window}"
            try:
                count = int(redis_client.incr(key))
                if count == 1:
                    redis_client.expire(key, 120)
                if count <= self.per_minute:
                    return True, 0.0
                return False, (window + 1) * 60 - now
            except Exception as e:
                logger.warning(f"Rate limiter: Redis failed ({e}); using the in-process limit")
        return self.allow(client)

    def allow(self, client: str, now: Optional[float] = None) -> Tuple[bool, float]:
        """In-process token bucket. Returns (allowed, seconds until the next token)."""
        if self.per_minute <= 0:
            return True, 0.0
        now = time.monotonic() if now is None else now
        rate = self.per_minute / 60.0
        tokens, last = self._buckets.get(client, (float(self.per_minute), now))
        tokens = min(float(self.per_minute), tokens + (now - last) * rate)
        if tokens >= 1.0:
            self._buckets[client] = (tokens - 1.0, now)
            return True, 0.0
        self._buckets[client] = (tokens, now)
        if len(self._buckets) > 10_000:  # forget idle clients
            self._buckets = {c: v for c, v in self._buckets.items() if now - v[1] < 120}
        return False, (1.0 - tokens) / rate


rate_limiter = RateLimiter(config.RATE_LIMIT_PER_MINUTE, redis_getter=lambda: coordinator.cache.redis_client)
RATE_LIMITED_PATHS = ("/api/v1/query", "/api/v1/query/stream")
UPLOAD_PATH = "/api/v1/documents/upload"
BULK_PATHS = (UPLOAD_PATH, "/api/v1/documents/ingest/batch")


@app.middleware("http")
async def limit_requests(request: Request, call_next):
    """413 for oversized bodies (by Content-Length), 429 when a client exceeds RATE_LIMIT_PER_MINUTE on queries."""
    if request.method in ("POST", "PUT", "PATCH"):
        limit_mb = config.MAX_UPLOAD_MB + 1 if request.url.path in BULK_PATHS else config.MAX_REQUEST_MB
        try:
            length = int(request.headers.get("content-length", "0"))
        except ValueError:
            return JSONResponse(status_code=400, content={"detail": "Invalid Content-Length header."})
        if length > limit_mb * 1024 * 1024:
            return JSONResponse(status_code=413, content={"detail": f"Request body is larger than {limit_mb:g} MB."})
    if request.method == "POST" and request.url.path in RATE_LIMITED_PATHS:
        client = _presented_key(request) or (request.client.host if request.client else "unknown")
        allowed, retry_after = await asyncio.to_thread(rate_limiter.allow_shared, hashlib.sha256(client.encode()).hexdigest())
        if not allowed:
            return JSONResponse(status_code=429, content={"detail": "Rate limit exceeded; slow down."},
                                headers={"Retry-After": str(max(1, int(retry_after + 0.999)))})
    return await call_next(request)


# Added after the other middleware so it wraps them, and 401/413/429 responses still carry CORS headers.
# No origins configured = no CORS headers: the UI is served from the same origin (or proxied by Vite in dev).
_cors_origins = [o.strip() for o in config.CORS_ORIGINS.split(",") if o.strip()]
if _cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_cors_origins,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "X-API-Key", "Content-Type"],
    )

@app.get("/metrics", include_in_schema=False)
@app.get("/metrics/", include_in_schema=False)
async def metrics() -> Response:
    """Prometheus exposition (open, no auth). A plain route, not `app.mount`: a mount only answers `/metrics/`, so
    Prometheus' default `/metrics` scrape got a 404 and the target showed as down."""
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)
instrument_fastapi(app)


# Request/Response Models
class IngestDocRequest(BaseModel):
    doc_id: str = Field(min_length=1, max_length=256)
    text: str
    metadata: Optional[Dict[str, Any]] = None
    replication_factor: Optional[int] = Field(default=None, ge=1, le=16)
    write_quorum: Optional[int] = Field(default=None, ge=1, le=16)


class IngestDocResponse(BaseModel):
    doc_id: str
    doc_version: int
    chunks_created: int
    target_shards: List[str]
    failed_shards: Dict[str, str]
    write_quorum: int = 1
    status: str  # "success" | "partial"
    characters: Optional[int] = None  # set for file uploads: length of the extracted text


class DistributedQueryRequest(BaseModel):
    query: str = Field(max_length=2000)
    top_k: int = Field(default=config.DEFAULT_TOP_K, ge=1, le=50)
    mode: Optional[Literal["vector", "hybrid"]] = None  # default RETRIEVAL_MODE
    rerank: Optional[bool] = None  # default: on when RERANK_MODEL is set

    @property
    def retrieval_mode(self) -> str:
        return self.mode or config.RETRIEVAL_MODE

    @property
    def use_rerank(self) -> bool:
        return reranker.enabled and (self.rerank if self.rerank is not None else True)

    @property
    def cache_mode(self) -> str:
        """Retrieval settings that change the answer, so they're part of the cache key."""
        return self.retrieval_mode + ("+rerank" if self.use_rerank else "")


class DistributedQueryResponse(BaseModel):
    query: str
    answer: str
    sources: List[Dict[str, Any]]
    telemetry: Dict[str, Any]
    provider_used: str
    citations: List[Dict[str, Any]] = []  # sources the answer cites: {index (1-based), chunk_id, doc_id}
    cached: bool = False


class AddNodeRequest(BaseModel):
    shard_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.-]+$")
    address: str = Field(min_length=3, max_length=256, description="host:port of the shard's gRPC server")


class FaultInjectionRequest(BaseModel):
    mode: Literal["none", "down", "slow", "wipe"]
    latency_ms: int = Field(default=0, ge=0, le=30000)


def _ingest_response(result: IngestResult, characters: Optional[int] = None) -> IngestDocResponse:
    if not result.succeeded_shards:
        raise HTTPException(status_code=502, detail={"message": "No target shard accepted the write.", "failed_shards": result.failed_shards})
    if len(result.succeeded_shards) < result.write_quorum:
        # Not rolled back: the acked copies stay and repair copies them to the other targets
        raise HTTPException(status_code=502, detail={
            "message": f"Write quorum not met: {len(result.succeeded_shards)} of {result.write_quorum} required acks.",
            "doc_version": result.doc_version, "acked_shards": result.succeeded_shards,
            "failed_shards": result.failed_shards, "write_quorum": result.write_quorum,
        })
    return IngestDocResponse(
        doc_id=result.doc_id,
        doc_version=result.doc_version,
        chunks_created=result.chunks_created,
        target_shards=result.target_shards,
        failed_shards=result.failed_shards,
        write_quorum=result.write_quorum,
        status="partial" if result.failed_shards else "success",
        characters=characters,
    )


def _format_sources(results: List[SearchResult]) -> List[Dict[str, Any]]:
    return [
        {
            "chunk_id": r.chunk_id,
            "doc_id": r.doc_id,
            "text": r.text,
            "score": round(r.score, 4),
            "shard_id": r.shard_id,
            "replica_shards": r.replica_shards,
            "keyword_score": round(r.keyword_score, 4) if r.keyword_score is not None else None,
            "fused_score": r.fused_score,
            "rerank_score": r.rerank_score,
            "metadata": r.metadata
        }
        for r in results
    ]


async def _retrieve(
    query: str, top_k: int, mode: str = "vector", rerank: bool = False
) -> Tuple[List[SearchResult], Dict[str, Any]]:
    """Embeds the query (off the event loop), scatter-gathers it across the healthy shards (vector or hybrid),
    and optionally re-ranks the top RERANK_CANDIDATES with the cross-encoder."""
    with span("embed_query"):
        query_vec = await asyncio.to_thread(embeddings_engine.embed_text, query)
    active_stubs = await coordinator.get_active_stubs()
    rerank = rerank and reranker.enabled
    fetch = max(top_k, config.RERANK_CANDIDATES) if rerank else top_k
    results, telemetry = await coordinator.scatter_gather.execute_scatter_gather(
        query_vector=query_vec, shard_stubs=active_stubs, top_k=fetch, query_text=query, mode=mode,
        covered=coordinator.straggler_check(),
    )
    telemetry["reranked"] = rerank
    if rerank:
        start = time.perf_counter()
        with span("rerank", candidates=len(results)):
            results = await asyncio.to_thread(reranker.rerank, query, results, top_k)
        telemetry["rerank_latency_ms"] = round((time.perf_counter() - start) * 1000.0, 2)
        telemetry["unique_results"] = len(results)
    # Shards already out of the ring aren't queried, so they don't count as "degraded"; report them separately
    telemetry["shards_registered"] = len(coordinator.nodes)
    return results, telemetry


def _require_chaos():
    if not config.CHAOS_ENABLED:
        raise HTTPException(status_code=403, detail="Fault injection is disabled. Start the coordinator and shards with CHAOS_ENABLED=true.")


@app.post("/api/v1/documents/ingest", response_model=IngestDocResponse)
async def ingest_document(req: IngestDocRequest):
    """Chunks, embeds and upserts a document onto its primary + replica shards (consistent hashing)."""
    if not req.text.strip():
        raise HTTPException(status_code=400, detail="Document text cannot be empty.")
    result = await coordinator.ingest(req.doc_id, req.text, req.metadata, req.replication_factor, req.write_quorum)
    return _ingest_response(result)


class BatchIngestRequest(BaseModel):
    documents: List[IngestDocRequest] = Field(min_length=1, max_length=100)


@app.post("/api/v1/documents/ingest/batch")
async def ingest_documents_batch(req: BatchIngestRequest):
    """Ingests up to 100 documents in one request. Each document succeeds or fails on its own:
    `results[i]` is the normal ingest response plus `status`, or `{doc_id, status: "failed", status_code, detail}`."""
    sem = asyncio.Semaphore(4)

    async def one(doc: IngestDocRequest) -> Dict[str, Any]:
        if not doc.text.strip():
            return {"doc_id": doc.doc_id, "status": "failed", "status_code": 400, "detail": "Document text cannot be empty."}
        async with sem:
            try:
                result = await coordinator.ingest(doc.doc_id, doc.text, doc.metadata, doc.replication_factor, doc.write_quorum)
                return _ingest_response(result).model_dump()
            except HTTPException as e:
                return {"doc_id": doc.doc_id, "status": "failed", "status_code": e.status_code, "detail": e.detail}

    results = await asyncio.gather(*(one(d) for d in req.documents))
    failed = sum(1 for r in results if r["status"] == "failed")
    return {"results": results, "succeeded": len(results) - failed, "failed": failed}


@app.post("/api/v1/documents/upload", response_model=IngestDocResponse)
async def upload_document(
    file: UploadFile = File(...),
    doc_id: Optional[str] = Form(default=None, max_length=256),
    replication_factor: Optional[int] = Form(default=None, ge=1, le=16),
    write_quorum: Optional[int] = Form(default=None, ge=1, le=16),
    metadata: Optional[str] = Form(default=None, description="JSON object merged into the document metadata"),
):
    """Ingests an uploaded .txt/.md/.pdf/.docx/.html file. doc_id defaults to a slug of the filename."""
    max_bytes = int(config.MAX_UPLOAD_MB * 1024 * 1024)
    data = await file.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise HTTPException(status_code=413, detail=f"File exceeds MAX_UPLOAD_MB={config.MAX_UPLOAD_MB:g}.")
    if not data:
        raise HTTPException(status_code=400, detail="Uploaded file is empty.")

    extra: Dict[str, Any] = {}
    if metadata:
        try:
            extra = json.loads(metadata)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="metadata must be a JSON object.")
        if not isinstance(extra, dict):
            raise HTTPException(status_code=400, detail="metadata must be a JSON object.")

    try:
        text = await asyncio.to_thread(extract_text, file.filename or "", data, file.content_type)
    except UnsupportedFileType as e:
        raise HTTPException(status_code=415, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=422, detail=f"Could not read '{file.filename}': {e}")
    if not text:
        raise HTTPException(status_code=422, detail="No extractable text in file (a scanned PDF needs OCR first).")

    meta = {**extra, "source": "upload", "filename": file.filename, "content_type": file.content_type, "size_bytes": len(data)}
    result = await coordinator.ingest(doc_id or doc_id_from_filename(file.filename or ""), text, meta, replication_factor, write_quorum)
    return _ingest_response(result, characters=len(text))


@app.get("/api/v1/documents")
async def list_documents(limit: int = Query(default=100, ge=1, le=1000), offset: int = Query(default=0, ge=0)):
    """Lists documents (newest first) with version, chunk count, metadata, replica placement and replication health."""
    catalog = await coordinator.list_documents()
    docs = catalog["documents"]
    return {"total": len(docs), "limit": limit, "offset": offset,
            "documents": docs[offset:offset + limit], "errors": catalog["errors"]}


@app.get("/api/v1/documents/{doc_id}")
async def get_document(doc_id: str):
    """One document's catalog entry plus its chunk texts."""
    doc = await coordinator.get_document(doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail=f"Document '{doc_id}' not found on any healthy shard.")
    return doc


@app.delete("/api/v1/documents/{doc_id}")
async def delete_document(doc_id: str):
    """Removes a document from every healthy shard."""
    return await coordinator.delete(doc_id)


@app.post("/api/v1/query", response_model=DistributedQueryResponse)
async def query_distributed_rag(req: DistributedQueryRequest):
    """Distributed scatter-gather query across shard nodes with caching, score merging, and LLM synthesis."""
    if not req.query.strip():
        raise HTTPException(status_code=400, detail="Query string cannot be empty.")

    start_time = time.perf_counter()

    cached_res = await asyncio.to_thread(coordinator.cache.get, req.query, req.top_k, req.cache_mode)
    if cached_res:
        RAG_CACHE_HITS.labels(status="hit").inc()
        cached_res["cached"] = True
        coordinator.stats.record_query((time.perf_counter() - start_time) * 1000.0, cached=True)
        return DistributedQueryResponse(**cached_res)
    RAG_CACHE_HITS.labels(status="miss").inc()

    merged_results, telemetry = await _retrieve(req.query, req.top_k, req.retrieval_mode, req.use_rerank)

    # Blocking SDK call, so run it in a thread
    with span("llm_generate", provider=llm_generator.provider, chunks=len(merged_results)):
        llm_resp: RAGResponse = await asyncio.to_thread(llm_generator.generate_answer, req.query, merged_results)

    RAG_QUERY_LATENCY.observe(time.perf_counter() - start_time)
    coordinator.stats.record_query((time.perf_counter() - start_time) * 1000.0, telemetry=telemetry)

    response_dict = {
        "query": req.query,
        "answer": llm_resp.answer,
        "sources": _format_sources(llm_resp.sources),
        "telemetry": telemetry,
        "provider_used": llm_resp.provider_used,
        "citations": extract_citations(llm_resp.answer, llm_resp.sources),
        "cached": False
    }

    # Don't cache degraded answers: they may be missing results from a shard that is down
    if not telemetry.get("degraded"):
        await asyncio.to_thread(coordinator.cache.set, req.query, req.top_k, response_dict, req.cache_mode)

    return DistributedQueryResponse(**response_dict)


@app.post("/api/v1/query/stream")
async def query_stream(req: DistributedQueryRequest):
    """Same as /query, streamed as Server-Sent Events.

    Events: `retrieval` {sources, telemetry, cached} → `token` {text}… (`reset` {} = discard text so far)
    → `done` {provider_used, model_name, latency_ms, cached}. On failure: `error` {message}.
    """
    if not req.query.strip():
        raise HTTPException(status_code=400, detail="Query string cannot be empty.")

    async def stream():
        start_time = time.perf_counter()
        try:
            cached_res = await asyncio.to_thread(coordinator.cache.get, req.query, req.top_k, req.cache_mode)
            if cached_res:
                RAG_CACHE_HITS.labels(status="hit").inc()
                coordinator.stats.record_query((time.perf_counter() - start_time) * 1000.0, cached=True)
                yield sse("retrieval", {"sources": cached_res["sources"], "telemetry": cached_res["telemetry"], "cached": True})
                yield sse("token", {"text": cached_res["answer"]})
                yield sse("done", {"provider_used": cached_res["provider_used"], "model_name": cached_res.get("model_name", ""),
                                   "citations": cached_res.get("citations", []),
                                   "latency_ms": round((time.perf_counter() - start_time) * 1000.0, 2), "cached": True})
                return
            RAG_CACHE_HITS.labels(status="miss").inc()

            merged_results, telemetry = await _retrieve(req.query, req.top_k, req.retrieval_mode, req.use_rerank)
            sources = _format_sources(merged_results)
            yield sse("retrieval", {"sources": sources, "telemetry": telemetry, "cached": False})

            # Bridge the blocking provider stream (worker thread) onto the event loop
            loop = asyncio.get_running_loop()
            queue: asyncio.Queue = asyncio.Queue()
            stop = threading.Event()

            def produce():
                try:
                    for event in llm_generator.stream_answer(req.query, merged_results, should_stop=stop.is_set):
                        loop.call_soon_threadsafe(queue.put_nowait, event)
                except Exception as e:
                    loop.call_soon_threadsafe(queue.put_nowait, e)
                finally:
                    loop.call_soon_threadsafe(queue.put_nowait, None)

            producer = asyncio.create_task(asyncio.to_thread(produce))
            parts: List[str] = []
            done: Optional[StreamEvent] = None
            try:
                with span("llm_generate_stream", provider=llm_generator.provider, chunks=len(merged_results)):
                    while (event := await queue.get()) is not None:
                        if isinstance(event, Exception):
                            raise event
                        if event.type == "token":
                            parts.append(event.text)
                            yield sse("token", {"text": event.text})
                        elif event.type == "reset":
                            parts.clear()
                            yield sse("reset", {})
                        elif event.type == "done":
                            done = event
            finally:
                stop.set()  # also runs when the client disconnects mid-stream
                await producer

            latency = time.perf_counter() - start_time
            RAG_QUERY_LATENCY.observe(latency)
            coordinator.stats.record_query(latency * 1000.0, telemetry=telemetry)
            citations = extract_citations("".join(parts), merged_results)
            yield sse("done", {"provider_used": done.provider_used if done else "", "model_name": done.model_name if done else "",
                               "citations": citations, "latency_ms": round(latency * 1000.0, 2), "cached": False})

            if done and not telemetry.get("degraded"):
                await asyncio.to_thread(coordinator.cache.set, req.query, req.top_k, {
                    "query": req.query, "answer": "".join(parts), "sources": sources, "telemetry": telemetry,
                    "provider_used": done.provider_used, "model_name": done.model_name, "citations": citations, "cached": False,
                }, req.cache_mode)
        except Exception as e:
            logger.error(f"Streaming query failed: {e}")
            coordinator.stats.record_error()
            yield sse("error", {"message": str(e)})

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/healthz")
async def healthz():
    """Readiness for load balancers and container healthchecks (no auth): 200 once the models are loaded and at
    least one shard is in the ring, else 503."""
    healthy = sum(1 for n in coordinator.nodes.values() if n["healthy"])
    warming = _models_ready["ready"] is False
    status = "warming_up" if warming else ("ok" if healthy else "no_healthy_shards")
    body = {"status": status, "coordinator_id": coordinator.coordinator_id,
            "healthy_shards": healthy, "total_shards": len(coordinator.nodes)}
    return JSONResponse(status_code=200 if status == "ok" else 503, content=body)


@app.get("/api/v1/auth/whoami")
async def whoami(request: Request):
    """Whether auth is on, and the caller's role (so the UI can hide what it can't do)."""
    enabled = bool(_key_roles())
    return {"auth_enabled": enabled, "role": getattr(request.state, "role", None) if enabled else "admin"}


@app.post("/api/v1/auth/stream-token")
async def stream_token(request: Request):
    """A signed, short-lived token for GET /cluster/events?token=… (EventSource can't send headers, and the API key
    shouldn't end up in URLs and access logs)."""
    roles = _key_roles()
    if not roles:
        return {"token": "", "expires_at": None}
    token, expires = issue_stream_token(request.state.role, roles)
    return {"token": token, "expires_at": expires}


@app.get("/api/v1/stats")
async def get_stats():
    """Rolling query statistics for the dashboard: 10 s buckets over the last 10 minutes (this coordinator only).

    Each bucket: queries, errors, cache_hits, degraded, ingests, p50_ms / p95_ms (null when empty), shard_ms
    (average search latency per shard). `totals` covers the whole window. Also streamed as `stats` on /cluster/events.
    """
    return coordinator.stats.snapshot()


@app.get("/api/v1/cluster/status")
async def get_cluster_status():
    """Returns cluster nodes, health, ring key distribution %, vector counts and the last repair pass."""
    return coordinator.status_snapshot()


@app.get("/api/v1/cluster/events")
async def cluster_events(request: Request):
    """Server-Sent Events stream of cluster activity.

    On connect: one `cluster_status` snapshot, then recent notable events (replayed, same ids). Live events after that:
    `cluster_status` (every heartbeat), `node_down`, `node_up`, `repair_completed`, `document_ingested`,
    `document_deleted`, `fault_injected`. A `: keepalive` comment is sent every 15s of silence.
    """
    queue = coordinator.events.subscribe()

    async def stream():
        try:
            yield sse("cluster_status", coordinator.status_snapshot())
            yield sse("stats", coordinator.stats.snapshot())
            for event in list(coordinator.events.history):
                yield sse(event.type, {**event.data, "timestamp": event.timestamp}, event.id)
            while not await request.is_disconnected():
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                yield sse(event.type, {**event.data, "timestamp": event.timestamp}, event.id)
        finally:
            coordinator.events.unsubscribe(queue)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.post("/api/v1/cluster/repair")
async def trigger_repair():
    """Runs an anti-entropy repair pass now and returns its summary."""
    return await coordinator.repair()


@app.post("/api/v1/cluster/nodes")
async def add_node(req: AddNodeRequest):
    """Registers a new shard at runtime. It's persisted (Redis) so it survives a coordinator restart."""
    return await coordinator.add_node(req.shard_id, req.address)


@app.delete("/api/v1/cluster/nodes/{shard_id}")
async def remove_node(shard_id: str):
    """Drains a shard (moves its documents to the remaining shards) and unregisters it. Persisted."""
    return await coordinator.remove_node(shard_id)


@app.get("/api/v1/chaos")
async def chaos_status():
    """Whether fault injection is enabled, and the current fault on each shard."""
    return {
        "enabled": config.CHAOS_ENABLED,
        "shards": {s: coordinator.faults.get(s, {"mode": "none", "latency_ms": 0}) for s in coordinator.nodes},
    }


@app.post("/api/v1/chaos/shards/{shard_id}")
async def inject_fault(shard_id: str, req: FaultInjectionRequest):
    """Dev-only. mode: `down` (shard fails every RPC), `slow` (+latency_ms per RPC), `wipe` (clear its index, like a
    crash-restart), `none` (recover). Requires CHAOS_ENABLED=true on the coordinator and the shards."""
    _require_chaos()
    return await coordinator.set_fault(shard_id, req.mode, req.latency_ms)


# Serve the built UI (frontend/dist) at / when it exists. Mounted last so every API route above takes precedence.
UI_DIST = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "frontend", "dist"))


class SPAStaticFiles(StaticFiles):
    """Static files with a single-page-app fallback: an unknown path without a file extension (a client-side
    route such as /app/ask) gets index.html, so deep links and reloads work. API paths and missing assets still 404."""

    async def get_response(self, path: str, scope):
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as e:
            last = path.rsplit("/", 1)[-1]
            if e.status_code != 404 or path.startswith("api/") or "." in last:
                raise
            return await super().get_response("index.html", scope)


if os.path.isdir(UI_DIST):
    app.mount("/", SPAStaticFiles(directory=UI_DIST, html=True), name="ui")
else:
    logger.info(f"UI build not found at {UI_DIST}; run `npm run build` in frontend/ to serve it from the coordinator.")


if __name__ == "__main__":
    import argparse
    import uvicorn
    parser = argparse.ArgumentParser(description="Distributed RAG coordinator (REST API + UI)")
    parser.add_argument("--port", type=int, default=int(os.getenv("COORDINATOR_PORT", "8000")))
    uvicorn.run(app, host="0.0.0.0", port=parser.parse_args().port)
