"""In-memory BM25 (Okapi) keyword index keyed by integer ids, kept next to a shard's FAISS index.

Postings are kept as dicts (cheap to update) and compiled lazily into numpy arrays per term, so a query scores
every matching chunk with a few vectorized operations instead of a Python loop per posting.
"""
import math
import re
from collections import Counter
from typing import Dict, List, Optional, Tuple

import numpy as np

_TOKEN = re.compile(r"[a-z0-9]+")
STOPWORDS = frozenset(
    "a an and are as at be but by can do does for from has have how i if in into is it its of on or our so that the "
    "their then there these they this to was we were what when where which who why will with you your".split()
)


def tokenize(text: str) -> List[str]:
    """Lowercase alphanumeric tokens without stopwords. `TLS-HANDSHAKE-42` → tls, handshake, 42."""
    return [t for t in _TOKEN.findall(text.lower()) if t not in STOPWORDS]


class BM25Index:
    """Inverted index with Okapi BM25 scoring. Not thread-safe; the owning store holds the lock."""

    def __init__(self, k1: float = 1.2, b: float = 0.75):
        self.k1 = k1
        self.b = b
        self.postings: Dict[str, Dict[int, int]] = {}  # term -> {id: term frequency}
        self.doc_len: Dict[int, int] = {}
        self.doc_terms: Dict[int, List[str]] = {}  # id -> distinct terms, so remove() touches only its postings
        self.total_len = 0
        # Compiled per-term (ids, tfs) arrays; dropped whenever the term's postings change
        self._compiled: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
        self._len_array = np.zeros(0, dtype=np.float32)  # doc length by id (ids are small, increasing ints)

    def __len__(self) -> int:
        return len(self.doc_len)

    def _set_len(self, doc_id: int, length: int) -> None:
        if doc_id >= len(self._len_array):
            grown = np.zeros(max(doc_id + 1, 2 * len(self._len_array), 1024), dtype=np.float32)
            grown[: len(self._len_array)] = self._len_array
            self._len_array = grown
        self._len_array[doc_id] = length

    def add(self, doc_id: int, text: str) -> None:
        if doc_id < 0:
            raise ValueError("BM25 ids must be non-negative")
        if doc_id in self.doc_len:
            self.remove(doc_id)
        counts = Counter(tokenize(text))
        for term, tf in counts.items():
            self.postings.setdefault(term, {})[doc_id] = tf
            self._compiled.pop(term, None)
        length = sum(counts.values())
        self.doc_len[doc_id] = length
        self.doc_terms[doc_id] = list(counts)
        self.total_len += length
        self._set_len(doc_id, length)

    def remove(self, doc_id: int) -> None:
        length = self.doc_len.pop(doc_id, None)
        if length is None:
            return
        self.total_len -= length
        self._set_len(doc_id, 0)
        for term in self.doc_terms.pop(doc_id, []):
            self._compiled.pop(term, None)
            plist = self.postings.get(term)
            if plist is not None:
                plist.pop(doc_id, None)
                if not plist:
                    del self.postings[term]

    def _arrays(self, term: str) -> Optional[Tuple[np.ndarray, np.ndarray]]:
        compiled = self._compiled.get(term)
        if compiled is None:
            plist = self.postings.get(term)
            if not plist:
                return None
            compiled = (np.fromiter(plist.keys(), dtype=np.int64, count=len(plist)),
                        np.fromiter(plist.values(), dtype=np.float32, count=len(plist)))
            self._compiled[term] = compiled
        return compiled

    def search(self, query: str, top_k: int) -> List[Tuple[int, float]]:
        """Top-k (id, score) by BM25, best first. Only docs sharing at least one query term are scored."""
        n = len(self.doc_len)
        if n == 0 or top_k <= 0:
            return []
        avgdl = self.total_len / n or 1.0
        ids_parts, score_parts = [], []
        for term in set(tokenize(query)):
            arrays = self._arrays(term)
            if arrays is None:
                continue
            ids, tfs = arrays
            df = len(ids)
            idf = math.log(1 + (n - df + 0.5) / (df + 0.5))
            norm = tfs + self.k1 * (1 - self.b + self.b * self._len_array[ids] / avgdl)
            ids_parts.append(ids)
            score_parts.append(idf * tfs * (self.k1 + 1) / norm)
        if not ids_parts:
            return []
        if len(ids_parts) == 1:
            ids, scores = ids_parts[0], score_parts[0].astype(np.float64)
        else:
            # Sum each id's per-term contributions
            all_ids = np.concatenate(ids_parts)
            ids, inverse = np.unique(all_ids, return_inverse=True)
            scores = np.bincount(inverse, weights=np.concatenate(score_parts).astype(np.float64), minlength=len(ids))
        k = min(top_k, len(ids))
        top = np.argpartition(-scores, k - 1)[:k] if k < len(ids) else np.arange(len(ids))
        # Best first; ties broken by id so results are deterministic
        order = sorted(top.tolist(), key=lambda i: (-scores[i], int(ids[i])))
        return [(int(ids[i]), float(scores[i])) for i in order]
