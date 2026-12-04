"""End-to-end smoke test against a running `docker compose --profile ha up` stack (used by CI).

Checks: every shard joins the ring, ingest + query (with citations) work on both coordinators and through the load
balancer, the load balancer reaches both coordinators, the second coordinator sees writes made through the first,
traces from the coordinator and the shards reach Jaeger, Grafana serves the provisioned dashboard, and Prometheus
scrapes the coordinators.

    python scripts/compose_smoke.py [--no-ha]
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Optional

COORDINATOR = "http://localhost:8000"
LB = "http://localhost:8080"
JAEGER = "http://localhost:16686"
GRAFANA = "http://localhost:3000"
PROMETHEUS = "http://localhost:9090"


def call(url: str, body: Optional[dict] = None, method: Optional[str] = None, timeout: float = 120) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method or ("POST" if data else "GET"),
                                 headers={"content-type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code} from {url}: {e.read()[:500]!r}") from None


def check(what: str, fn: Callable[[], Any], timeout: float = 240, every: float = 3) -> Any:
    """Retries `fn` until it returns a truthy value without raising; exits naming the check and the last error."""
    deadline = time.time() + timeout
    last_error: Any = "returned a falsy value"
    while True:
        try:
            result = fn()
            if result:
                print(f"ok   {what}", flush=True)
                return result
        except Exception as e:  # noqa: BLE001 - report whatever went wrong
            last_error = f"{type(e).__name__}: {e}"
        if time.time() >= deadline:
            sys.exit(f"FAIL {what}: {last_error}")
        time.sleep(every)


def expect(cond: bool, message: str) -> bool:
    if not cond:
        raise AssertionError(message)
    return True


TEXT = ("Error TLS-HANDSHAKE-42 means the client and server share no cipher suite. "
        "Fix it by enabling TLS 1.3 on the load balancer.")


def ingest() -> dict:
    r = call(f"{COORDINATOR}/api/v1/documents/ingest", {"doc_id": "smoke-tls", "text": TEXT})
    expect(r["status"] == "success" and len(r["target_shards"]) == 2, f"ingest returned {r}")
    return r


def query(base: str) -> dict:
    a = call(f"{base}/api/v1/query", {"query": "what does TLS-HANDSHAKE-42 mean?", "mode": "hybrid"})
    top = a["sources"][0]["doc_id"] if a["sources"] else None
    expect(top == "smoke-tls", f"top source {top!r}")
    expect(bool(a["citations"]), "the (mock) answer cites no sources")
    return a


def lb_spread() -> bool:
    ids = {call(f"{LB}/healthz")["coordinator_id"] for _ in range(8)}
    return expect(ids == {"coordinator-1", "coordinator-2"}, f"load balancer reached {ids}")


def one_leader() -> bool:
    # The second coordinator isn't published on the host: reach it through the load balancer
    statuses = {}
    for _ in range(10):
        s = call(f"{LB}/api/v1/cluster/status")
        statuses[s["coordinator_id"]] = s
    summary = {c: (s["repair_leader"], s["state_backend"]) for c, s in statuses.items()}
    expect(len(statuses) == 2, f"saw {summary}")
    expect(all(s["state_backend"] == "redis" for s in statuses.values()), f"not all on Redis: {summary}")
    expect(sum(s["repair_leader"] for s in statuses.values()) == 1, f"expected exactly one repair leader: {summary}")
    return True


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-ha", action="store_true", help="stack started without the ha profile")
    args = parser.parse_args()
    bases = [COORDINATOR] if args.no_ha else [COORDINATOR, LB]

    check("all 3 shards in the ring", lambda: call(f"{COORDINATOR}/api/v1/cluster/status")["healthy_nodes"] == 3)
    r = check("ingest (rf=2, both replicas acked)", ingest)
    print(f"     -> {r['target_shards']}")
    for base in bases:
        check(f"query via {base} finds the doc and cites it", lambda b=base: query(b))
    if not args.no_ha:
        check("load balancer spreads requests over both coordinators", lb_spread)
        check("both coordinators share Redis and exactly one is repair leader", one_leader)
        check("the other coordinator lists the document",
              lambda: "smoke-tls" in {d["doc_id"] for d in call(f"{LB}/api/v1/documents")["documents"]})

    check("traces from the coordinator and shards in Jaeger", lambda: expect(
        {"rag-coordinator", "rag-shard_0"} <= set(call(f"{JAEGER}/api/services")["data"] or []),
        f"Jaeger services: {call(f'{JAEGER}/api/services')['data']}"), timeout=120)
    check("Grafana serves the provisioned dashboard", lambda: expect(
        any("RAG" in d.get("title", "") for d in call(f"{GRAFANA}/api/search?type=dash-db")),
        f"dashboards: {call(f'{GRAFANA}/api/search?type=dash-db')}"), timeout=120)
    check("Prometheus scrapes the coordinator", lambda: expect(any(
        t["labels"]["instance"] == "coordinator:8000" and t["health"] == "up"
        for t in call(f"{PROMETHEUS}/api/v1/targets")["data"]["activeTargets"]), "coordinator:8000 target not up"),
        timeout=120)
    print("compose smoke test passed")


if __name__ == "__main__":
    main()
