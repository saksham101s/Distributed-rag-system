"""Order-independent digests of a shard's (doc_id, version) set, split into hash buckets.

The repair loop compares each shard's bucket digests with the ones it saw at the start of the last pass that
finished cleanly, and only lists and repairs the buckets that changed.
"""
import hashlib
from typing import Iterable, List, Tuple

MASK64 = (1 << 64) - 1


def bucket_of(doc_id: str, num_buckets: int) -> int:
    """Stable bucket for a doc id (independent of the hash ring, so ring changes don't move buckets)."""
    return int.from_bytes(hashlib.md5(doc_id.encode("utf-8")).digest()[:4], "big") % num_buckets


def doc_hash(doc_id: str, version: int) -> int:
    return int.from_bytes(hashlib.blake2b(f"{doc_id}\x00{version}".encode("utf-8"), digest_size=8).digest(), "big")


def bucket_digests(docs: Iterable[Tuple[str, int]], num_buckets: int) -> Tuple[List[int], List[int]]:
    """(digests, counts) per bucket. A digest is the XOR of its docs' hashes, so it's independent of order."""
    digests = [0] * num_buckets
    counts = [0] * num_buckets
    for doc_id, version in docs:
        b = bucket_of(doc_id, num_buckets)
        digests[b] ^= doc_hash(doc_id, version)
        counts[b] += 1
    return digests, counts
