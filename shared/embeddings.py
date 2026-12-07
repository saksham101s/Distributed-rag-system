import hashlib
import logging
import os
import threading
from collections import OrderedDict
from typing import List

import numpy as np

from shared.config import config

logger = logging.getLogger("EmbeddingsEngine")


class _OnnxModel:
    """fastembed/onnxruntime stand-in with the slice of the SentenceTransformer API the engine uses."""

    def __init__(self, model_name: str, threads: int = 0, batch_size: int = 16):
        from fastembed import TextEmbedding
        name = model_name if "/" in model_name else f"sentence-transformers/{model_name}"
        # The demo image bakes the model into FASTEMBED_CACHE_PATH; pass it explicitly so a cold start never re-downloads
        self._model = TextEmbedding(model_name=name, threads=threads or None,
                                    cache_dir=os.getenv("FASTEMBED_CACHE_PATH") or None)
        self._batch_size = max(1, batch_size)

    def encode(self, texts: List[str], **_: object) -> np.ndarray:
        vecs = np.asarray(list(self._model.embed(texts, batch_size=self._batch_size)), dtype=np.float32)
        vecs = np.where(np.isfinite(vecs), vecs, 0.0)  # never let a NaN/inf row reach FAISS
        norms = np.linalg.norm(vecs, axis=1, keepdims=True)
        return (vecs / np.where(norms == 0, 1.0, norms)).astype(np.float32, copy=False)


class EmbeddingsEngine:
    """Wraps a local embedding model (default all-MiniLM-L6-v2), via SentenceTransformers or, with
    EMBEDDING_BACKEND=onnx, via fastembed/onnxruntime (same weights, no PyTorch).

    - Model calls are serialized: the model already uses every core, and concurrent calls (parallel ingests)
      oversubscribe them (measured: 78 → 53 chunks/s with 4 at once on an 12-thread CPU).
    - An LRU cache keyed by text skips chunks it has seen: re-ingesting an edited document only embeds the chunks
      that changed (sentence chunking keeps unchanged boundaries), and repeated queries skip the model.
    """

    def __init__(self, model_name: str = config.EMBEDDING_MODEL_NAME, dim: int = config.EMBEDDING_DIM,
                 cache_size: int = config.EMBED_CACHE_SIZE, backend: str = config.EMBEDDING_BACKEND):
        if backend not in ("sentence-transformers", "onnx"):
            raise ValueError(f"Unknown EMBEDDING_BACKEND '{backend}' (use sentence-transformers or onnx)")
        self.model_name = model_name
        self.backend = backend
        self.dim = dim
        self._model = None
        self._load_lock = threading.Lock()
        self._encode_lock = threading.Lock()
        self._cache: "OrderedDict[bytes, np.ndarray]" = OrderedDict()
        self._cache_lock = threading.Lock()
        self.cache_size = cache_size
        self.cache_hits = 0
        self.cache_misses = 0

    @property
    def model(self):
        """Lazy, thread-safe loader for the embedding model."""
        if self._model is None:
            with self._load_lock:
                if self._model is None:
                    logger.info(f"Loading local embedding model: {self.model_name} ({self.backend})")
                    if self.backend == "onnx":
                        self._model = _OnnxModel(self.model_name, config.EMBEDDING_THREADS, config.EMBEDDING_BATCH_SIZE)
                    else:
                        from sentence_transformers import SentenceTransformer
                        self._model = SentenceTransformer(self.model_name)
        return self._model

    def _key(self, text: str) -> bytes:
        return hashlib.blake2b(f"{self.backend}\x00{self.model_name}\x00{text}".encode("utf-8"), digest_size=16).digest()

    def _encode(self, texts: List[str]) -> np.ndarray:
        with self._encode_lock:
            vecs = self.model.encode(texts, convert_to_numpy=True, normalize_embeddings=True, show_progress_bar=False)
        return np.asarray(vecs, dtype=np.float32)

    def embed_text(self, text: str) -> np.ndarray:
        """Embeds a single string into a normalized float32 vector."""
        return self.embed_batch([text])[0]

    def embed_batch(self, texts: List[str]) -> np.ndarray:
        """Embeds a list of strings into a normalized float32 matrix (N x dim), reusing cached vectors."""
        if not texts:
            return np.empty((0, self.dim), dtype=np.float32)
        if self.cache_size <= 0:
            return self._encode(texts)
        keys = [self._key(t) for t in texts]
        out: List[np.ndarray] = [None] * len(texts)  # type: ignore[list-item]
        with self._cache_lock:
            for i, k in enumerate(keys):
                vec = self._cache.get(k)
                if vec is not None:
                    self._cache.move_to_end(k)
                    out[i] = vec
        missing = [i for i, v in enumerate(out) if v is None]
        if missing:
            # Duplicate texts within one call are embedded once
            unique = list(dict.fromkeys(texts[i] for i in missing))
            encoded = dict(zip(unique, self._encode(unique)))
            with self._cache_lock:
                for text, vec in encoded.items():
                    self._cache[self._key(text)] = vec
                while len(self._cache) > self.cache_size:
                    self._cache.popitem(last=False)
            for i in missing:
                out[i] = encoded[texts[i]]
        self.cache_hits += len(texts) - len(missing)
        self.cache_misses += len(missing)
        return np.vstack(out).astype(np.float32, copy=False)


# Global singleton instance
embeddings_engine = EmbeddingsEngine()
