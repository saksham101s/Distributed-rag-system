import math
import threading
import time
from typing import Any, Dict, List, Optional

# 60 buckets of 10 s = the last 10 minutes, fine-grained enough for a live dashboard
BUCKET_SECONDS = 10
BUCKET_COUNT = 60


def _percentile(values: List[float], pct: float) -> Optional[float]:
    """Nearest-rank percentile, or None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100.0 * len(ordered)))
    return round(ordered[rank - 1], 2)


class _Bucket:
    __slots__ = ("start", "latencies", "errors", "cache_hits", "degraded", "ingests", "shard_ms", "shard_n")

    def __init__(self, start: int):
        self.start = start
        self.latencies: List[float] = []
        self.errors = 0
        self.cache_hits = 0
        self.degraded = 0
        self.ingests = 0
        self.shard_ms: Dict[str, float] = {}
        self.shard_n: Dict[str, int] = {}


class QueryStats:
    """Rolling in-memory query statistics for the dashboard: latency percentiles, throughput, cache hits,
    degraded answers, errors, ingests and per-shard search latency, in BUCKET_SECONDS buckets.

    Per coordinator process (not shared between coordinators) and reset on restart; Prometheus keeps the long history.
    """

    def __init__(self, bucket_seconds: int = BUCKET_SECONDS, bucket_count: int = BUCKET_COUNT,
                 clock=time.time):
        self.bucket_seconds = bucket_seconds
        self.bucket_count = bucket_count
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: Dict[int, _Bucket] = {}

    def _bucket(self) -> _Bucket:
        start = int(self._clock() // self.bucket_seconds) * self.bucket_seconds
        bucket = self._buckets.get(start)
        if bucket is None:
            bucket = self._buckets[start] = _Bucket(start)
            oldest = start - self.bucket_seconds * (self.bucket_count - 1)
            for key in [k for k in self._buckets if k < oldest]:
                del self._buckets[key]
        return bucket

    def record_query(self, latency_ms: float, cached: bool = False, telemetry: Optional[Dict[str, Any]] = None):
        """One answered query. `telemetry` is the scatter-gather telemetry (absent for cache hits)."""
        with self._lock:
            b = self._bucket()
            b.latencies.append(float(latency_ms))
            if cached:
                b.cache_hits += 1
            if telemetry:
                if telemetry.get("degraded"):
                    b.degraded += 1
                for shard_id, m in (telemetry.get("shard_metrics") or {}).items():
                    if m.get("status") == "success":
                        b.shard_ms[shard_id] = b.shard_ms.get(shard_id, 0.0) + float(m.get("latency_ms", 0.0))
                        b.shard_n[shard_id] = b.shard_n.get(shard_id, 0) + 1

    def record_error(self):
        with self._lock:
            self._bucket().errors += 1

    def record_ingest(self, count: int = 1):
        with self._lock:
            self._bucket().ingests += count

    def snapshot(self) -> Dict[str, Any]:
        """Every bucket of the window (empty ones included, oldest first) plus totals over the window."""
        with self._lock:
            now_start = int(self._clock() // self.bucket_seconds) * self.bucket_seconds
            starts = [now_start - self.bucket_seconds * i for i in range(self.bucket_count - 1, -1, -1)]
            series = []
            all_latencies: List[float] = []
            totals = {"queries": 0, "errors": 0, "cache_hits": 0, "degraded": 0, "ingests": 0}
            shard_ms: Dict[str, float] = {}
            shard_n: Dict[str, int] = {}
            for start in starts:
                b = self._buckets.get(start)
                if b is None:
                    series.append({"t": start, "queries": 0, "errors": 0, "cache_hits": 0, "degraded": 0,
                                   "ingests": 0, "p50_ms": None, "p95_ms": None, "shard_ms": {}})
                    continue
                n = len(b.latencies)
                all_latencies.extend(b.latencies)
                totals["queries"] += n
                totals["errors"] += b.errors
                totals["cache_hits"] += b.cache_hits
                totals["degraded"] += b.degraded
                totals["ingests"] += b.ingests
                for s, ms in b.shard_ms.items():
                    shard_ms[s] = shard_ms.get(s, 0.0) + ms
                    shard_n[s] = shard_n.get(s, 0) + b.shard_n[s]
                series.append({
                    "t": start, "queries": n, "errors": b.errors, "cache_hits": b.cache_hits, "degraded": b.degraded,
                    "ingests": b.ingests, "p50_ms": _percentile(b.latencies, 50), "p95_ms": _percentile(b.latencies, 95),
                    "shard_ms": {s: round(ms / b.shard_n[s], 2) for s, ms in b.shard_ms.items()},
                })
        window = self.bucket_seconds * self.bucket_count
        q = totals["queries"]
        return {
            "bucket_seconds": self.bucket_seconds,
            "window_seconds": window,
            "series": series,
            "totals": {
                **totals,
                "qpm": round(q / (window / 60.0), 2),
                "cache_hit_rate": round(totals["cache_hits"] / q, 4) if q else None,
                "p50_ms": _percentile(all_latencies, 50),
                "p95_ms": _percentile(all_latencies, 95),
                "shard_avg_ms": {s: round(ms / shard_n[s], 2) for s, ms in shard_ms.items()},
            },
        }
