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
from typing import Dict, List, Optional

import grpc
import numpy as np

from proto_gen import vector_service_pb2, vector_service_pb2_grpc

from shared.digest import bucket_digests, bucket_of
from shared.faiss_store import FAISSVectorStore, SearchResult
from shared.document_processor import DocumentChunk
from shared.config import config
from shared.telemetry import setup_telemetry, instrument_grpc_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("ShardNodeService")


class VectorStoreServicer(vector_service_pb2_grpc.VectorStoreServiceServicer):
    """gRPC Servicer implementing vector storage and similarity search for a single shard."""

    def __init__(self, shard_id: str, chaos_enabled: bool = config.CHAOS_ENABLED, snapshot_path: Optional[str] = None):
        self.shard_id = shard_id
        self.vector_store = FAISSVectorStore(dim=config.EMBEDDING_DIM, shard_id=shard_id)
        self.start_time = time.time()
        self.chaos_enabled = chaos_enabled
        self.fault_mode = "none"
        self.fault_latency_ms = 0
        self.snapshot_path = snapshot_path
        self._snapshot_lock = threading.Lock()
        if snapshot_path:
            self.load_snapshot()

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

    def save_snapshot(self, force: bool = False) -> bool:
        """Writes a snapshot if snapshots are enabled and the store changed (or `force`). Thread-safe; blocking."""
        if not self.snapshot_path:
            return False
        with self._snapshot_lock:
            if not force and not self.vector_store.dirty:
                return False
            self.vector_store.save(self.snapshot_path)
            return True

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
                applied = self.vector_store.upsert_document(
                    doc_id, chunks, vecs,
                    version=items[0].doc_version,
                    replication_factor=items[0].replication_factor,
                )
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
        deleted = self.vector_store.delete_by_doc_id(request.doc_id, below_version=request.below_version)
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
            self.vector_store.clear()
            self.start_time = time.time()
        else:
            self.fault_mode = mode
            self.fault_latency_ms = max(0, request.latency_ms) if mode == "slow" else 0
        logger.warning(f"[{self.shard_id}] CHAOS: fault mode={self.fault_mode} latency_ms={self.fault_latency_ms} (request: {mode})")
        return vector_service_pb2.FaultResponse(
            mode=self.fault_mode, latency_ms=self.fault_latency_ms, vector_count=self.vector_store.count()
        )


async def _snapshot_loop(servicer: VectorStoreServicer, interval: float):
    """Saves a snapshot every `interval` seconds when the index changed."""
    while True:
        await asyncio.sleep(interval)
        try:
            await asyncio.to_thread(servicer.save_snapshot)
        except Exception as e:
            logger.error(f"[{servicer.shard_id}] Snapshot failed: {e}")


async def serve(shard_id: str, port: int, snapshot_dir: str = config.SNAPSHOT_DIR):
    """Starts the gRPC AsyncIO server for the shard node; on SIGINT/SIGTERM drains RPCs and writes a final snapshot."""
    setup_telemetry(config.TRACING_EXPORTER, service_name=f"rag-{shard_id}")
    instrument_grpc_server()
    server = grpc.aio.server()
    snapshot_path = os.path.join(snapshot_dir, f"{shard_id}.npz") if snapshot_dir else None
    servicer = VectorStoreServicer(shard_id=shard_id, snapshot_path=snapshot_path)
    vector_service_pb2_grpc.add_VectorStoreServiceServicer_to_server(servicer, server)

    listen_addr = f"0.0.0.0:{port}"
    server.add_insecure_port(listen_addr)
    logger.info(f"Starting gRPC Shard Node [{shard_id}] listening on {listen_addr} "
                f"(snapshots: {snapshot_path or 'disabled'})...")
    await server.start()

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
        await server.stop(grace=2.0)
        if snapshot_path:
            await asyncio.to_thread(servicer.save_snapshot)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Distributed RAG gRPC Shard Node")
    parser.add_argument("--shard-id", type=str, default="shard_0", help="Unique identifier for this shard node")
    parser.add_argument("--port", type=int, default=50051, help="Port to listen for gRPC connections")
    parser.add_argument("--snapshot-dir", type=str, default=config.SNAPSHOT_DIR,
                        help="Directory for {shard_id}.npz snapshots (default: SNAPSHOT_DIR; empty = in-memory only)")
    args = parser.parse_args()

    asyncio.run(serve(shard_id=args.shard_id, port=args.port, snapshot_dir=args.snapshot_dir))
