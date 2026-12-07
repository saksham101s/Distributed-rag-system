"""EMBEDDING_BACKEND=onnx: fastembed is loaded lazily, vectors come back normalized, and bad backends fail fast."""
import sys
import types

import numpy as np
import pytest

from shared.embeddings import EmbeddingsEngine


@pytest.fixture
def fake_fastembed(monkeypatch):
    class Created(list):
        pass

    created = Created()
    batch_sizes = []

    class TextEmbedding:
        def __init__(self, model_name, threads=None, cache_dir=None):
            created.append((model_name, threads))

        def embed(self, texts, batch_size=256):
            batch_sizes.append(batch_size)
            for t in texts:
                if t == "bad":
                    yield np.array([np.nan, 1.0, 0.0, 0.0], dtype=np.float32)
                else:
                    yield np.full(4, float(len(t)), dtype=np.float32)  # deliberately not unit length

    monkeypatch.setitem(sys.modules, "fastembed", types.SimpleNamespace(TextEmbedding=TextEmbedding))
    created.batch_sizes = batch_sizes
    return created


def test_onnx_backend_embeds_normalized_vectors(fake_fastembed):
    engine = EmbeddingsEngine(dim=4, backend="onnx")
    vecs = engine.embed_batch(["ab", "abcd"])
    assert fake_fastembed == [("sentence-transformers/all-MiniLM-L6-v2", None)]  # short name gets the HF org
    assert vecs.shape == (2, 4) and vecs.dtype == np.float32
    assert np.allclose(np.linalg.norm(vecs, axis=1), 1.0)
    assert fake_fastembed.batch_sizes == [16]  # small batches: fastembed's default of 256 overflows 512 MB hosts
    engine.embed_text("ab")
    assert len(fake_fastembed) == 1  # model loaded once, repeated text served from the cache


def test_onnx_backend_never_returns_nan(fake_fastembed):
    vec = EmbeddingsEngine(dim=4, backend="onnx").embed_text("bad")
    assert np.isfinite(vec).all() and np.isclose(np.linalg.norm(vec), 1.0)


def test_cache_keys_differ_per_backend():
    assert EmbeddingsEngine(backend="onnx")._key("x") != EmbeddingsEngine()._key("x")


def test_unknown_backend_is_rejected():
    with pytest.raises(ValueError):
        EmbeddingsEngine(backend="tensorflow")
