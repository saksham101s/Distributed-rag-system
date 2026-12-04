"""In-memory BM25 (Okapi) keyword index keyed by integer ids, kept next to a shard's FAISS index."""
import heapq
import math
import re
from collections import Counter
from typing import Dict, List, Tuple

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

    def __len__(self) -> int:
        return len(self.doc_len)

    def add(self, doc_id: int, text: str) -> None:
        if doc_id in self.doc_len:
            self.remove(doc_id)
        counts = Counter(tokenize(text))
        for term, tf in counts.items():
            self.postings.setdefault(term, {})[doc_id] = tf
        length = sum(counts.values())
        self.doc_len[doc_id] = length
        self.doc_terms[doc_id] = list(counts)
        self.total_len += length

    def remove(self, doc_id: int) -> None:
        length = self.doc_len.pop(doc_id, None)
        if length is None:
            return
        self.total_len -= length
        for term in self.doc_terms.pop(doc_id, []):
            plist = self.postings.get(term)
            if plist is not None:
                plist.pop(doc_id, None)
                if not plist:
                    del self.postings[term]

    def search(self, query: str, top_k: int) -> List[Tuple[int, float]]:
        """Top-k (id, score) by BM25, best first. Only docs sharing at least one query term are scored."""
        n = len(self.doc_len)
        if n == 0 or top_k <= 0:
            return []
        avgdl = self.total_len / n or 1.0
        scores: Dict[int, float] = {}
        for term in set(tokenize(query)):
            plist = self.postings.get(term)
            if not plist:
                continue
            idf = math.log(1 + (n - len(plist) + 0.5) / (len(plist) + 0.5))
            for doc_id, tf in plist.items():
                norm = tf + self.k1 * (1 - self.b + self.b * self.doc_len[doc_id] / avgdl)
                scores[doc_id] = scores.get(doc_id, 0.0) + idf * tf * (self.k1 + 1) / norm
        return heapq.nlargest(top_k, scores.items(), key=lambda kv: kv[1])
