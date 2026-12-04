import faiss
import json
import os
import threading
import time
import logging
from typing import List, Dict, Any, Optional, Set, Tuple
import numpy as np
from pydantic import BaseModel
from shared.bm25 import BM25Index
from shared.config import config
from shared.document_processor import DocumentChunk

logger = logging.getLogger("FAISSVectorStore")

SNAPSHOT_FORMAT = 1
INDEX_TYPES = ("flat", "hnsw")
# HNSW can't remove vectors: deleted ids are skipped at search time, and the index is rebuilt from the live
# vectors once they pass this share (and before every snapshot)
HNSW_COMPACT_RATIO = 0.2


class SearchResult(BaseModel):
    """Represents a vector similarity search result."""
    chunk_id: str
    doc_id: str
    text: str
    score: float
    chunk_index: int
    metadata: Dict[str, Any]
    shard_id: Optional[str] = None
    doc_version: int = 0
    replica_shards: List[str] = []  # other shards that returned this same chunk (set by the coordinator merge)
    keyword_score: Optional[float] = None  # BM25 score, if the chunk was a keyword hit
    fused_score: Optional[float] = None  # reciprocal-rank-fusion score (hybrid retrieval only)
    rerank_score: Optional[float] = None  # cross-encoder score, if re-ranking ran


class DocumentInfo(BaseModel):
    """Per-document bookkeeping kept alongside the index."""
    doc_id: str
    version: int = 0
    replication_factor: int = 0
    chunk_count: int = 0
    metadata: Dict[str, Any] = {}


class FAISSVectorStore:
    """In-memory FAISS index wrapper with custom ID mapping, per-document versions and metadata storage."""

    def __init__(self, dim: int = 384, shard_id: str = "shard_standalone", index_type: Optional[str] = None):
        self.dim = dim
        self.shard_id = shard_id
        self.index_type = (index_type or config.INDEX_TYPE).lower()
        if self.index_type not in INDEX_TYPES:
            raise ValueError(f"Unknown index type {self.index_type!r}; use one of {INDEX_TYPES}")
        if config.FAISS_THREADS > 0:
            faiss.omp_set_num_threads(config.FAISS_THREADS)  # process-wide; see FAISS_THREADS in config
        self._lock = threading.RLock()
        self.index = self._new_index()
        # HNSW only: ids removed from the bookkeeping but still in the graph
        self._deleted: Set[int] = set()

        # Internal mapping: int_id -> DocumentChunk
        self.id_to_chunk: Dict[int, DocumentChunk] = {}
        # Tracking: chunk_id -> int_id
        self.chunk_id_to_int: Dict[str, int] = {}
        # Tracking: doc_id -> int_ids, and doc_id -> version / replication info
        self.doc_to_ids: Dict[str, Set[int]] = {}
        self.docs: Dict[str, DocumentInfo] = {}
        # Keyword index over the same int ids (rebuilt from chunk text on load, so snapshots don't store it)
        self.bm25 = BM25Index()
        self._next_id: int = 1
        # Bumped on every change; a snapshot records the value it saved so unchanged stores aren't rewritten
        self.mutations: int = 0
        self.saved_mutations: int = 0
        # Last write-ahead-log record applied to this store (set by the shard), and the snapshot's save time on load
        self.wal_seq: int = 0
        self.snapshot_saved_at: Optional[float] = None

    def _new_index(self) -> faiss.Index:
        """Inner product on normalized vectors = cosine. IndexIDMap2 gives explicit ids and reconstruction by id."""
        if self.index_type == "hnsw":
            base = faiss.IndexHNSWFlat(self.dim, config.HNSW_M, faiss.METRIC_INNER_PRODUCT)
            base.hnsw.efConstruction = config.HNSW_EF_CONSTRUCTION
            base.hnsw.efSearch = config.HNSW_EF_SEARCH
        else:
            base = faiss.IndexFlatIP(self.dim)
        return faiss.IndexIDMap2(base)

    def compact(self) -> int:
        """Rebuilds the index from live vectors only (drops soft-deleted HNSW entries). Returns the live count."""
        with self._lock:
            live = sorted(self.id_to_chunk)
            vecs = (np.vstack([self.index.reconstruct(int(i)) for i in live]).astype(np.float32)
                    if live else np.empty((0, self.dim), dtype=np.float32))
            self.index = self._new_index()
            if live:
                self.index.add_with_ids(vecs, np.array(live, dtype=np.int64))
            self._deleted.clear()
            return len(live)

    def _check_vectors(self, embeddings: np.ndarray) -> np.ndarray:
        vecs = np.asarray(embeddings, dtype=np.float32)
        if vecs.ndim == 1:
            vecs = np.expand_dims(vecs, axis=0)
        if vecs.ndim != 2 or vecs.shape[1] != self.dim:
            raise ValueError(f"Expected vectors of dimension {self.dim}, got shape {vecs.shape}")
        return vecs

    def add_chunks(self, chunks: List[DocumentChunk], embeddings: np.ndarray) -> List[int]:
        """Appends document chunks and embedding vectors to the index (no replacement)."""
        if not chunks:
            return []
        vecs = self._check_vectors(embeddings)
        if len(chunks) != len(vecs):
            raise ValueError(f"Mismatch between chunks ({len(chunks)}) and embeddings ({len(vecs)})")

        with self._lock:
            assigned_ids = []
            for chunk in chunks:
                # Re-adding a known chunk_id replaces the old vector instead of duplicating it
                old_id = self.chunk_id_to_int.get(chunk.chunk_id)
                if old_id is not None:
                    self._remove_ids([old_id])

                int_id = self._next_id
                self._next_id += 1
                assigned_ids.append(int_id)
                self.id_to_chunk[int_id] = chunk
                self.chunk_id_to_int[chunk.chunk_id] = int_id
                self.bm25.add(int_id, chunk.text)
                self.doc_to_ids.setdefault(chunk.doc_id, set()).add(int_id)
                info = self.docs.setdefault(chunk.doc_id, DocumentInfo(doc_id=chunk.doc_id))
                info.chunk_count = len(self.doc_to_ids[chunk.doc_id])

            self.index.add_with_ids(vecs, np.array(assigned_ids, dtype=np.int64))
            self.mutations += 1
            logger.info(f"[{self.shard_id}] Added {len(chunks)} vectors to FAISS index. Total count: {self.index.ntotal}")
            return assigned_ids

    def upsert_document(
        self,
        doc_id: str,
        chunks: List[DocumentChunk],
        embeddings: np.ndarray,
        version: int = 0,
        replication_factor: int = 0,
    ) -> bool:
        """Atomically replaces every chunk of `doc_id`. Returns False (and changes nothing) if `version` is older than the stored one."""
        vecs = self._check_vectors(embeddings) if chunks else np.empty((0, self.dim), dtype=np.float32)
        if len(chunks) != len(vecs):
            raise ValueError(f"Mismatch between chunks ({len(chunks)}) and embeddings ({len(vecs)})")
        if any(c.doc_id != doc_id for c in chunks):
            raise ValueError(f"All chunks must belong to doc_id '{doc_id}'")

        with self._lock:
            current = self.docs.get(doc_id)
            if current is not None and version and current.version > version:
                logger.info(f"[{self.shard_id}] Ignoring stale write for {doc_id} (v{version} < v{current.version})")
                return False
            self.delete_by_doc_id(doc_id)
            if chunks:
                self.add_chunks(chunks, vecs)
            info = self.docs.setdefault(doc_id, DocumentInfo(doc_id=doc_id))
            info.version = version
            info.replication_factor = replication_factor
            info.chunk_count = len(chunks)
            info.metadata = {k: v for k, v in (chunks[0].metadata if chunks else {}).items() if k != "chunk_index"}
            self.mutations += 1
            return True

    def search(self, query_vector: np.ndarray, top_k: int = 5) -> List[SearchResult]:
        """Searches FAISS index for top-k most similar chunks by cosine similarity."""
        query_vector = self._check_vectors(query_vector)
        with self._lock:
            if self.index.ntotal == 0 or top_k <= 0:
                return []

            # Over-fetch past soft-deleted HNSW entries (they're filtered out below)
            k = min(top_k + len(self._deleted), self.index.ntotal)
            scores, ids = self.index.search(query_vector[:1], k)

            results = []
            for score, int_id in zip(scores[0], ids[0]):
                if int_id == -1 or int_id not in self.id_to_chunk:
                    continue
                chunk = self.id_to_chunk[int_id]
                info = self.docs.get(chunk.doc_id)
                results.append(SearchResult(
                    chunk_id=chunk.chunk_id,
                    doc_id=chunk.doc_id,
                    text=chunk.text,
                    score=float(score),
                    chunk_index=chunk.chunk_index,
                    metadata=chunk.metadata,
                    shard_id=self.shard_id,
                    doc_version=info.version if info else 0,
                ))
                if len(results) == top_k:
                    break
            return results

    def keyword_search(self, query_text: str, query_vector: np.ndarray, top_k: int = 5) -> List[SearchResult]:
        """BM25 top-k. Each hit also gets its cosine similarity to `query_vector` as `score`, so it's comparable for display."""
        query_vector = self._check_vectors(query_vector)[0]
        with self._lock:
            hits = self.bm25.search(query_text, top_k)
            results = []
            for int_id, bm25_score in hits:
                chunk = self.id_to_chunk.get(int_id)
                if chunk is None:
                    continue
                info = self.docs.get(chunk.doc_id)
                cosine = float(np.dot(self.index.reconstruct(int(int_id)), query_vector))
                results.append(SearchResult(
                    chunk_id=chunk.chunk_id,
                    doc_id=chunk.doc_id,
                    text=chunk.text,
                    score=cosine,
                    keyword_score=float(bm25_score),
                    chunk_index=chunk.chunk_index,
                    metadata=chunk.metadata,
                    shard_id=self.shard_id,
                    doc_version=info.version if info else 0,
                ))
            return results

    def _remove_ids(self, int_ids: List[int]):
        if not int_ids:
            return
        if self.index_type == "hnsw":
            self._deleted.update(i for i in int_ids if i in self.id_to_chunk)
        else:
            self.index.remove_ids(faiss.IDSelectorBatch(np.array(int_ids, dtype=np.int64)))
        for int_id in int_ids:
            self.bm25.remove(int_id)
            chunk = self.id_to_chunk.pop(int_id, None)
            if chunk is None:
                continue
            self.chunk_id_to_int.pop(chunk.chunk_id, None)
            doc_ids = self.doc_to_ids.get(chunk.doc_id)
            if doc_ids is not None:
                doc_ids.discard(int_id)

    def delete_by_doc_id(self, doc_id: str, below_version: int = 0) -> int:
        """Removes all chunks of `doc_id`. With `below_version`, only if the stored version is older than it."""
        with self._lock:
            info = self.docs.get(doc_id)
            if info is None:
                return 0
            if below_version and info.version >= below_version:
                return 0
            target_ids = list(self.doc_to_ids.pop(doc_id, set()))
            self._remove_ids(target_ids)
            self.docs.pop(doc_id, None)
            self.mutations += 1
            if target_ids:
                logger.info(f"[{self.shard_id}] Removed {len(target_ids)} vectors for doc_id {doc_id}")
            if self._deleted and len(self._deleted) > HNSW_COMPACT_RATIO * max(1, self.index.ntotal):
                self.compact()
            return len(target_ids)

    def list_documents(self) -> List[DocumentInfo]:
        """Returns a snapshot of every document held by this store."""
        with self._lock:
            return [info.model_copy() for info in self.docs.values()]

    def get_document(self, doc_id: str) -> Tuple[Optional[DocumentInfo], List[DocumentChunk], np.ndarray]:
        """Returns (info, chunks ordered by chunk_index, their embeddings) so the document can be copied to another shard."""
        with self._lock:
            info = self.docs.get(doc_id)
            int_ids = sorted(self.doc_to_ids.get(doc_id, set()), key=lambda i: self.id_to_chunk[i].chunk_index)
            if info is None or not int_ids:
                return info, [], np.empty((0, self.dim), dtype=np.float32)
            vecs = np.vstack([self.index.reconstruct(int(i)) for i in int_ids]).astype(np.float32)
            return info.model_copy(), [self.id_to_chunk[i] for i in int_ids], vecs

    def count(self) -> int:
        """Returns the number of live vectors."""
        with self._lock:
            return self.index.ntotal - len(self._deleted)

    def clear(self):
        """Clears all vectors and metadata."""
        with self._lock:
            self.index = self._new_index()
            self._deleted.clear()
            self.id_to_chunk.clear()
            self.chunk_id_to_int.clear()
            self.doc_to_ids.clear()
            self.docs.clear()
            self.bm25 = BM25Index()
            self._next_id = 1
            self.mutations += 1
            self.snapshot_saved_at = None

    @property
    def dirty(self) -> bool:
        """True if the store changed since the last save() / load()."""
        return self.mutations != self.saved_mutations

    def capture(self) -> Dict[str, Any]:
        """Consistent in-memory copy of the store for a snapshot (taken under the lock; cheap compared with writing it)."""
        with self._lock:
            if self._deleted:
                self.compact()
            return {
                "index_bytes": faiss.serialize_index(self.index),
                "mutations": self.mutations,
                "meta": {
                    "format": SNAPSHOT_FORMAT,
                    "index_type": self.index_type,
                    "shard_id": self.shard_id,
                    "dim": self.dim,
                    "next_id": self._next_id,
                    "wal_seq": self.wal_seq,
                    "saved_at": time.time(),
                    "chunks": {str(i): c.model_dump(exclude={"embedding"}) for i, c in self.id_to_chunk.items()},
                    "docs": {d: info.model_dump() for d, info in self.docs.items()},
                },
            }

    def write_snapshot(self, path: str, captured: Dict[str, Any]) -> int:
        """Atomically writes a captured snapshot to one `.npz` file (tmp + fsync + rename), outside the store lock,
        so a crash mid-write leaves the previous snapshot intact. Returns the document count."""
        meta = captured["meta"]
        meta_bytes = np.frombuffer(json.dumps(meta).encode("utf-8"), dtype=np.uint8)
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "wb") as f:
            np.savez(f, index=captured["index_bytes"], meta=meta_bytes)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        self.saved_mutations = captured["mutations"]
        logger.info(f"[{self.shard_id}] Snapshot saved to {path}: {len(meta['docs'])} docs, {len(meta['chunks'])} vectors "
                    f"(wal seq {meta['wal_seq']})")
        return len(meta["docs"])

    def save(self, path: str) -> int:
        """capture() + write_snapshot(). Returns the document count."""
        return self.write_snapshot(path, self.capture())

    def load(self, path: str) -> int:
        """Replaces the store's contents with the snapshot at `path`. Returns the document count.

        Raises ValueError if the snapshot is for a different dimension or is internally inconsistent.
        """
        with np.load(path, allow_pickle=False) as data:
            index = faiss.deserialize_index(data["index"])
            meta = json.loads(data["meta"].tobytes().decode("utf-8"))
        if meta.get("format") != SNAPSHOT_FORMAT:
            raise ValueError(f"Unsupported snapshot format {meta.get('format')}")
        if meta["dim"] != self.dim or index.d != self.dim:
            raise ValueError(f"Snapshot dimension {meta['dim']} does not match store dimension {self.dim}")
        chunks = {int(i): DocumentChunk(**c) for i, c in meta["chunks"].items()}
        if index.ntotal != len(chunks):
            raise ValueError(f"Snapshot has {index.ntotal} vectors but {len(chunks)} chunk records")

        with self._lock:
            self.index = index
            self._deleted.clear()
            self.id_to_chunk = chunks
            self.chunk_id_to_int = {c.chunk_id: i for i, c in chunks.items()}
            self.doc_to_ids = {}
            for i, c in chunks.items():
                self.doc_to_ids.setdefault(c.doc_id, set()).add(i)
            self.docs = {d: DocumentInfo(**info) for d, info in meta["docs"].items()}
            self.bm25 = BM25Index()
            for i, c in chunks.items():
                self.bm25.add(i, c.text)
            self._next_id = max(meta["next_id"], max(chunks, default=0) + 1)
            self.wal_seq = int(meta.get("wal_seq", 0))
            self.snapshot_saved_at = meta.get("saved_at")
            if meta.get("index_type", "flat") != self.index_type:
                logger.info(f"[{self.shard_id}] Snapshot index is {meta.get('index_type', 'flat')}; rebuilding as {self.index_type}")
                self.compact()
            self.saved_mutations = self.mutations
        logger.info(f"[{self.shard_id}] Snapshot loaded from {path}: {len(self.docs)} docs, {index.ntotal} vectors")
        return len(self.docs)
