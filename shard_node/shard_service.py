import os
import sys

# Ensure project root is in sys.path for direct script execution
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import time
import json
import logging
import argparse
import asyncio
import signal
import threading
from typing import Awaitable, Callable, Dict, List, Optional

import grpc
import numpy as np

from proto_gen import vector_service_pb2, vector_service_pb2_grpc

from shared.digest import bucket_digests, bucket_of
from shared.faiss_store import FAISSVectorStore, SearchResult
from shared.wal import WriteAheadLog, decode_vectors, encode_vectors
from shared.document_processor import DocumentChunk
from shared.config import config
from shared.telemetry import setup_telemetry, instrument_grpc_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("ShardNodeService")


class VectorStoreServicer(vector_service_pb2_grpc.VectorStoreServiceServicer):
    """gRPC Servicer implementing vector storage and similarity search for a single shard."""

    def __init__(self, shard_id: str, chaos_enabled: bool = config.CHAOS_ENABLED, snapshot_path: Optional[str] = None,
                 wal_enabled: bool = config.WAL_ENABLED):
        self.shard_id = shard_id
        self.vector_store = FAISSVectorStore(dim=config.EMBEDDING_DIM, shard_id=shard_id)
        self.start_time = time.time()
        self.chaos_enabled = chaos_enabled
        self.fault_mode = "none"
        self.fault_latency_ms = 0
        self.snapshot_path = snapshot_path
        self._snapshot_lock = threading.Lock()
        # Serializes "append to WAL, then apply" against snapshot capture + WAL rotation
        self._write_lock = threading.Lock()
        self.wal: Optional[WriteAheadLog] = None
        self.last_write_at: Optional[float] = None
        # Set by serve() when chaos is on: closes / reopens the shard's real gRPC listener for the "down" fault
        self.listener_control: Optional[Callable[[bool], Awaitable[None]]] = None
        if snapshot_path:
            self.load_snapshot()
            if wal_enabled:
                self.wal = WriteAheadLog(f"{os.path.splitext(snapshot_path)[0]}.wal", fsync=config.WAL_FSYNC)
                self._replay_wal()

    def load_snapshot(self) -> int:
        """Loads the snapshot file if there is one. A corrupt snapshot is moved aside and the shard starts empty."""
        if not self.snapshot_path or not os.path.exists(self.snapshot_path):
            logger.info(f"[{self.shard_id}] No snapshot at {self.snapshot_path}; starting empty.")
            return 0
        try:
            return self.vector_store.load(self.snapshot_path)
        except Exception as e:
            broken = f"{self.snapshot_path}.corrupt-{int(time.time())}"
            os.replace(self.snapshot_path, broken)
            logger.error(f"[{self.shard_id}] Could not load snapshot ({e}); moved it to {broken} and starting empty.")
            return 0

    def _replay_wal(self) -> int:
        """Re-applies WAL records newer than the snapshot. Discards all local state if its newest write is older than
        SNAPSHOT_MAX_AGE_SECONDS (deletes it missed may no longer have tombstones)."""
        records = list(self.wal.replay(after_seq=self.vector_store.wal_seq))
        newest = max([self.vector_store.snapshot_saved_at or 0.0] + [r.get("ts", 0.0) for r in records])
        if newest and config.SNAPSHOT_MAX_AGE_SECONDS > 0 and time.time() - newest > config.SNAPSHOT_MAX_AGE_SECONDS:
            logger.warning(f"[{self.shard_id}] Local state is {(time.time() - newest) / 86400:.1f} days old "
                           f"(> SNAPSHOT_MAX_AGE_SECONDS); discarding it. Repair will refill this shard.")
            self.vector_store.clear()
            self.wal.reset()
            if os.path.exists(self.snapshot_path):
                os.replace(self.snapshot_path, f"{self.snapshot_path}.stale-{int(time.time())}")
            return 0
        for record in records:
            self._apply(record)
        if records:
            logger.info(f"[{self.shard_id}] Replayed {len(records)} WAL records after the snapshot "
                        f"(now {len(self.vector_store.docs)} docs)")
        return len(records)

    def _apply(self, record: Dict) -> bool:
        """Applies one WAL-shaped change to the store (used live and on replay)."""
        op = record["op"]
        if op == "upsert":
            chunks = [DocumentChunk(**c) for c in record["chunks"]]
            vecs = decode_vectors(record["vectors"], self.vector_store.dim) if chunks else None
            applied = self.vector_store.upsert_document(record["doc_id"], chunks, vecs, version=record["version"],
                                                        replication_factor=record["replication_factor"])
        elif op == "delete":
            applied = self.vector_store.delete_by_doc_id(record["doc_id"], below_version=record.get("below_version", 0)) > 0
        elif op == "clear":
            self.vector_store.clear()
            applied = True
        else:
            raise ValueError(f"unknown WAL op {op!r}")
        if "seq" in record:
            self.vector_store.wal_seq = record["seq"]
        return applied

    def _write(self, record: Dict) -> bool:
        """Logs (fsynced) then applies a change. Changes that wouldn't do anything aren't logged."""
        with self._write_lock:
            store = self.vector_store
            current = store.docs.get(record.get("doc_id", ""))
            if record["op"] == "upsert" and current is not None and record["version"] and current.version > record["version"]:
                return False
            if record["op"] == "delete" and (current is None or (record.get("below_version") and current.version >= record["below_version"])):
                return False
            if self.wal is not None:
                record = {**record, "ts": time.time()}
                record["seq"] = self.wal.append(record)
            self.last_write_at = time.time()
            return self._apply(record)

    def save_snapshot(self, force: bool = False) -> bool:
        """Writes a snapshot if snapshots are enabled and the store changed (or `force`). Thread-safe; blocking.

        The store is captured and the WAL rotated together under the write lock, so the snapshot holds exactly the
        records up to its `wal_seq`; the rotated WAL is deleted only once the snapshot is on disk."""
        if not self.snapshot_path:
            return False
        with self._snapshot_lock:
            if not force and not self.vector_store.dirty:
                return False
            with self._write_lock:
                captured = self.vector_store.capture()
                if self.wal is not None:
                    self.wal.rotate()
            self.vector_store.write_snapshot(self.snapshot_path, captured)
            if self.wal is not None:
                self.wal.purge_rotated(captured["meta"]["wal_seq"])
            return True

    def wal_over_limit(self) -> bool:
        return self.wal is not None and self.wal.bytes_written > config.WAL_MAX_MB * 1024 * 1024

    async def _fault_gate(self, context):
        """Applies the injected fault (if any) before serving an RPC."""
        if self.fault_mode == "down":
            await context.abort(grpc.StatusCode.UNAVAILABLE, f"[{self.shard_id}] injected fault: down")
        elif self.fault_mode == "slow" and self.fault_latency_ms > 0:
            await asyncio.sleep(self.fault_latency_ms / 1000.0)

    async def IngestVector(self, request: vector_service_pb2.IngestVectorRequest, context) -> vector_service_pb2.IngestVectorResponse:
        """Upserts chunks into the local FAISS index. Each doc_id in the request replaces any older copy of that doc."""
        await self._fault_gate(context)
        start = time.perf_counter()
        try:
            by_doc: Dict[str, List[vector_service_pb2.VectorChunk]] = {}
            for item in request.chunks:
                if len(item.embedding) != config.EMBEDDING_DIM:
                    raise ValueError(
                        f"chunk {item.chunk_id}: embedding has {len(item.embedding)} dims, expected {config.EMBEDDING_DIM}"
                    )
                by_doc.setdefault(item.doc_id, []).append(item)

            inserted, skipped = 0, []
            for doc_id, items in by_doc.items():
                chunks = [
                    DocumentChunk(
                        chunk_id=item.chunk_id,
                        doc_id=item.doc_id,
                        text=item.text,
                        chunk_index=item.chunk_index,
                        metadata=json.loads(item.metadata_json) if item.metadata_json else {},
                    )
                    for item in items
                ]
                vecs = np.array([list(item.embedding) for item in items], dtype=np.float32)
                applied = self._write({
                    "op": "upsert", "doc_id": doc_id, "version": items[0].doc_version,
                    "replication_factor": items[0].replication_factor,
                    "chunks": [c.model_dump(exclude={"embedding"}) for c in chunks], "vectors": encode_vectors(vecs),
                })
                if applied:
                    inserted += len(chunks)
                else:
                    skipped.append(doc_id)

            elapsed_ms = (time.perf_counter() - start) * 1000.0
            source = "repair" if request.is_replica_sync else "ingest"
            logger.info(
                f"[{self.shard_id}] {source}: upserted {inserted} chunks in {elapsed_ms:.2f}ms "
                f"(stale skipped: {skipped or 'none'}, total vectors: {self.vector_store.count()})"
            )
            message = f"[{self.shard_id}] Upserted {inserted} vectors."
            if skipped:
                message += f" Skipped stale writes for: {', '.join(skipped)}."
            return vector_service_pb2.IngestVectorResponse(success=True, inserted_count=inserted, message=message)
        except Exception as e:
            logger.error(f"[{self.shard_id}] Ingest error: {e}")
            return vector_service_pb2.IngestVectorResponse(success=False, inserted_count=0, message=str(e))

    async def SearchVector(self, request: vector_service_pb2.SearchRequest, context) -> vector_service_pb2.SearchResponse:
        """Executes similarity vector search on local FAISS index."""
        await self._fault_gate(context)
        start = time.perf_counter()
        if len(request.query_vector) != config.EMBEDDING_DIM:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"query_vector has {len(request.query_vector)} dims, expected {config.EMBEDDING_DIM}",
            )
        try:
            query_vec = np.array(request.query_vector, dtype=np.float32)
            top_k = request.top_k or config.DEFAULT_TOP_K
            results: List[SearchResult] = self.vector_store.search(query_vec, top_k=top_k)
            keyword: List[SearchResult] = []
            if request.mode == "hybrid" and request.query_text.strip():
                keyword = self.vector_store.keyword_search(request.query_text, query_vec, top_k=top_k)

            def to_pb(r: SearchResult) -> vector_service_pb2.SearchResultItem:
                return vector_service_pb2.SearchResultItem(
                    chunk_id=r.chunk_id,
                    doc_id=r.doc_id,
                    text=r.text,
                    score=r.score,
                    chunk_index=r.chunk_index,
                    metadata_json=json.dumps(r.metadata),
                    shard_id=self.shard_id,
                    doc_version=r.doc_version,
                    keyword_score=r.keyword_score or 0.0,
                )

            pb_items = [to_pb(r) for r in results]
            pb_keyword = [to_pb(r) for r in keyword]
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            logger.info(f"[{self.shard_id}] Search ({request.mode or 'vector'}) completed in {elapsed_ms:.2f}ms. "
                        f"Returned {len(pb_items)} vector + {len(pb_keyword)} keyword items.")
            return vector_service_pb2.SearchResponse(
                results=pb_items, keyword_results=pb_keyword, shard_id=self.shard_id, latency_ms=elapsed_ms)
        except Exception as e:
            logger.error(f"[{self.shard_id}] Search error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, f"search failed: {e}")

    async def HealthCheck(self, request: vector_service_pb2.HealthCheckRequest, context) -> vector_service_pb2.HealthCheckResponse:
        """Returns node health, vector count, and uptime."""
        await self._fault_gate(context)
        return vector_service_pb2.HealthCheckResponse(
            shard_id=self.shard_id,
            healthy=True,
            vector_count=self.vector_store.count(),
            uptime_seconds=time.time() - self.start_time,
        )

    async def DeleteDocument(self, request: vector_service_pb2.DeleteDocumentRequest, context) -> vector_service_pb2.DeleteDocumentResponse:
        """Removes every chunk of a document (optionally only if older than `below_version`)."""
        await self._fault_gate(context)
        before = len(self.vector_store.doc_to_ids.get(request.doc_id, ()))
        deleted = before if self._write({"op": "delete", "doc_id": request.doc_id, "below_version": request.below_version}) else 0
        return vector_service_pb2.DeleteDocumentResponse(deleted_count=deleted)

    async def ListDocuments(self, request: vector_service_pb2.ListDocumentsRequest, context) -> vector_service_pb2.ListDocumentsResponse:
        """Lists the documents held by this shard, with versions, for the coordinator's repair loop."""
        await self._fault_gate(context)
        docs = self.vector_store.list_documents()
        if request.num_buckets and request.buckets:
            wanted = set(request.buckets)
            docs = [d for d in docs if bucket_of(d.doc_id, request.num_buckets) in wanted]
        return vector_service_pb2.ListDocumentsResponse(documents=[
            vector_service_pb2.DocumentSummary(
                doc_id=info.doc_id,
                doc_version=info.version,
                chunk_count=info.chunk_count,
                replication_factor=info.replication_factor,
                metadata_json=json.dumps(info.metadata),
            )
            for info in docs
        ])

    async def DigestDocuments(self, request: vector_service_pb2.DigestRequest, context) -> vector_service_pb2.DigestResponse:
        """Per-bucket digests of (doc_id, version), so repair can skip buckets that haven't changed."""
        await self._fault_gate(context)
        if not 1 <= request.num_buckets <= 65536:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "num_buckets must be 1-65536")
        docs = self.vector_store.list_documents()
        digests, counts = bucket_digests(((d.doc_id, d.version) for d in docs), request.num_buckets)
        return vector_service_pb2.DigestResponse(digests=digests, counts=counts, document_count=len(docs))

    async def FetchDocument(self, request: vector_service_pb2.FetchDocumentRequest, context) -> vector_service_pb2.FetchDocumentResponse:
        """Returns a document's chunks with their embeddings so it can be copied to another shard."""
        await self._fault_gate(context)
        info, chunks, vecs = self.vector_store.get_document(request.doc_id)
        if info is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"doc '{request.doc_id}' not on {self.shard_id}")
        return vector_service_pb2.FetchDocumentResponse(chunks=[
            vector_service_pb2.VectorChunk(
                chunk_id=c.chunk_id,
                doc_id=c.doc_id,
                text=c.text,
                chunk_index=c.chunk_index,
                metadata_json=json.dumps(c.metadata),
                embedding=[] if request.omit_embeddings else vecs[i].tolist(),
                doc_version=info.version,
                replication_factor=info.replication_factor,
            )
            for i, c in enumerate(chunks)
        ])

    async def SetFault(self, request: vector_service_pb2.FaultRequest, context) -> vector_service_pb2.FaultResponse:
        """Dev-only fault injection: take the shard down, slow it, or wipe its in-memory index (simulated crash-restart)."""
        if not self.chaos_enabled:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "fault injection disabled (set CHAOS_ENABLED=true)")
        mode = request.mode or "none"
        if mode not in ("none", "down", "slow", "wipe"):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"unknown fault mode '{mode}'")
        if mode == "wipe":
            self._write({"op": "clear"})  # logged, so a wipe survives a restart like a real data loss would
            self.start_time = time.time()
        else:
            previous = self.fault_mode
            self.fault_mode = mode
            self.fault_latency_ms = max(0, request.latency_ms) if mode == "slow" else 0
            if self.listener_control is not None and (mode == "down") != (previous == "down"):
                # Close (or reopen) the real listener after this reply is sent
                asyncio.get_running_loop().call_later(0.05, lambda: asyncio.ensure_future(self.listener_control(mode != "down")))
        logger.warning(f"[{self.shard_id}] CHAOS: fault mode={self.fault_mode} latency_ms={self.fault_latency_ms} (request: {mode})")
        return vector_service_pb2.FaultResponse(
            mode=self.fault_mode, latency_ms=self.fault_latency_ms, vector_count=self.vector_store.count()
        )


async def _snapshot_loop(servicer: VectorStoreServicer, interval: float):
    """Saves a snapshot every `interval` seconds when the index changed, or sooner once the WAL passes WAL_MAX_MB."""
    last = time.monotonic()
    while True:
        await asyncio.sleep(min(interval, 1.0))
        if time.monotonic() - last < interval and not servicer.wal_over_limit():
            continue
        last = time.monotonic()
        try:
            await asyncio.to_thread(servicer.save_snapshot)
        except Exception as e:
            logger.error(f"[{servicer.shard_id}] Snapshot failed: {e}")


async def serve(shard_id: str, port: int, snapshot_dir: str = config.SNAPSHOT_DIR,
                stop: Optional[asyncio.Event] = None):
    """Starts the gRPC AsyncIO server for the shard node; on SIGINT/SIGTERM drains RPCs and writes a final snapshot.

    Pass `stop` to run several shards in one process (shard_node/multi_shard.py): the caller then owns signal
    handling and sets the event to shut every shard down.

    With CHAOS_ENABLED (and CHAOS_CONTROL_PORT_OFFSET > 0) a second listener on port + offset serves the same RPCs,
    so the "down" fault can stop the main listener for real and SetFault("none") can still bring it back."""
    setup_telemetry(config.TRACING_EXPORTER, service_name=f"rag-{shard_id}")
    instrument_grpc_server()
    snapshot_path = os.path.join(snapshot_dir, f"{shard_id}.npz") if snapshot_dir else None
    servicer = VectorStoreServicer(shard_id=shard_id, snapshot_path=snapshot_path)
    listen_addr = f"0.0.0.0:{port}"

    async def start_main() -> grpc.aio.Server:
        s = grpc.aio.server()
        vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(servicer, s)
        s.add_insecure_port(listen_addr)
        await s.start()
        return s

    main = {"server": await start_main()}
    logger.info(f"Starting gRPC Shard Node [{shard_id}] listening on {listen_addr} "
                f"(snapshots: {snapshot_path or 'disabled'}, WAL: {'on' if servicer.wal else 'off'})...")

    control = None
    if config.CHAOS_ENABLED and config.CHAOS_CONTROL_PORT_OFFSET > 0:
        control = grpc.aio.server()
        vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(servicer, control)
        control.add_insecure_port(f"0.0.0.0:{port + config.CHAOS_CONTROL_PORT_OFFSET}")
        await control.start()

        async def set_listening(listening: bool):
            if listening and main["server"] is None:
                main["server"] = await start_main()
                logger.warning(f"[{shard_id}] CHAOS: main listener reopened on {listen_addr}")
            elif not listening and main["server"] is not None:
                server, main["server"] = main["server"], None
                await server.stop(0)
                logger.warning(f"[{shard_id}] CHAOS: main listener closed (connections refused); "
                               f"control port {port + config.CHAOS_CONTROL_PORT_OFFSET} still up")

        servicer.listener_control = set_listening

    if stop is None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except (NotImplementedError, RuntimeError):
                pass  # e.g. Windows: fall back to Ctrl+C raising KeyboardInterrupt
    snapshot_task = None
    if snapshot_path and config.SNAPSHOT_INTERVAL_SECONDS > 0:
        snapshot_task = asyncio.create_task(_snapshot_loop(servicer, config.SNAPSHOT_INTERVAL_SECONDS))

    try:
        await stop.wait()
    finally:
        logger.info(f"Shutting down gRPC Shard Node [{shard_id}]...")
        if snapshot_task:
            snapshot_task.cancel()
        for server in (main["server"], control):
            if server is not None:
                await server.stop(grace=2.0)
        if snapshot_path:
            await asyncio.to_thread(servicer.save_snapshot)
        if servicer.wal is not None:
            servicer.wal.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Distributed RAG gRPC Shard Node")
    parser.add_argument("--shard-id", type=str, default="shard_0", help="Unique identifier for this shard node")
    parser.add_argument("--port", type=int, default=50051, help="Port to listen for gRPC connections")
    parser.add_argument("--snapshot-dir", type=str, default=config.SNAPSHOT_DIR,
                        help="Directory for {shard_id}.npz snapshots (default: SNAPSHOT_DIR; empty = in-memory only)")
    args = parser.parse_args()

    asyncio.run(serve(shard_id=args.shard_id, port=args.port, snapshot_dir=args.snapshot_dir))
