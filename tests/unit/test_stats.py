"""Rolling dashboard statistics (coordinator/stats.py)."""
from coordinator.stats import QueryStats


class Clock:
    def __init__(self, t: float = 1_000_000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def test_buckets_percentiles_and_totals():
    clock = Clock()
    stats = QueryStats(bucket_seconds=10, bucket_count=6, clock=clock)
    telemetry = {"degraded": False, "shard_metrics": {
        "shard_0": {"status": "success", "latency_ms": 4.0}, "shard_1": {"status": "failed", "latency_ms": 1500.0}}}
    for ms in (10, 20, 30, 40):
        stats.record_query(ms, telemetry=telemetry)
    stats.record_query(5, cached=True)
    stats.record_ingest(2)
    clock.t += 10
    stats.record_query(100, telemetry={"degraded": True, "shard_metrics": {}})
    stats.record_error()

    snap = stats.snapshot()
    assert len(snap["series"]) == 6 and snap["window_seconds"] == 60
    prev, last = snap["series"][-2], snap["series"][-1]
    assert prev["queries"] == 5 and prev["cache_hits"] == 1 and prev["ingests"] == 2
    assert prev["p50_ms"] == 20 and prev["p95_ms"] == 40
    assert prev["shard_ms"] == {"shard_0": 4.0}  # failed shard calls don't count toward latency
    assert last["degraded"] == 1 and last["errors"] == 1
    assert snap["series"][0]["p50_ms"] is None  # empty buckets are still listed
    t = snap["totals"]
    assert t["queries"] == 6 and t["cache_hit_rate"] == round(1 / 6, 4) and t["p95_ms"] == 100
    assert t["qpm"] == 6.0


def test_old_buckets_fall_out_of_the_window():
    clock = Clock()
    stats = QueryStats(bucket_seconds=10, bucket_count=3, clock=clock)
    stats.record_query(50)
    clock.t += 60
    stats.record_query(70)
    snap = stats.snapshot()
    assert snap["totals"]["queries"] == 1 and snap["totals"]["p50_ms"] == 70
    assert snap["totals"]["cache_hit_rate"] == 0.0
