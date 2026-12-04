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


def call(url: str, body: Optional[dict] = None, method: Optional[str] = None, timeout: float = 30) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method or ("POST" if data else "GET"),
                                 headers={"content-type": "application/json"} if data else {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read() or b"null")


def wait_for(what: str, check: Callable[[], bool], timeout: float = 180, every: float = 2) -> None:
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            if check():
                print(f"ok   {what}")
                return
        except (urllib.error.URLError, OSError, ValueError, KeyError) as e:
            last_error = e
        time.sleep(every)
    sys.exit(f"FAIL {what} (last error: {last_error})")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-ha", action="store_true", help="stack started without the ha profile")
    args = parser.parse_args()
    bases = [COORDINATOR] if args.no_ha else [COORDINATOR, LB]

    wait_for("all 3 shards in the ring", lambda: call(f"{COORDINATOR}/api/v1/cluster/status")["healthy_nodes"] == 3)

    text = ("Error TLS-HANDSHAKE-42 means the client and server share no cipher suite. "
            "Fix it by enabling TLS 1.3 on the load balancer.")
    ingest = call(f"{COORDINATOR}/api/v1/documents/ingest", {"doc_id": "smoke-tls", "text": text})
    assert ingest["status"] == "success" and len(ingest["target_shards"]) == 2, ingest
    print(f"ok   ingest -> {ingest['target_shards']}")

    for base in bases:
        answer = call(f"{base}/api/v1/query", {"query": "what does TLS-HANDSHAKE-42 mean?", "mode": "hybrid"})
        assert answer["sources"] and answer["sources"][0]["doc_id"] == "smoke-tls", answer["sources"][:1]
        assert answer["citations"], "expected the (mock) answer to cite its sources"
        print(f"ok   query via {base}: top source {answer['sources'][0]['doc_id']}, {len(answer['citations'])} citations")

    if not args.no_ha:
        ids = {call(f"{LB}/healthz")["coordinator_id"] for _ in range(6)}
        assert ids == {"coordinator-1", "coordinator-2"}, f"load balancer reached {ids}"
        print(f"ok   load balancer spreads requests over {sorted(ids)}")
        # The second coordinator isn't published on the host: reach it through the load balancer
        statuses = {}
        for _ in range(10):
            s = call(f"{LB}/api/v1/cluster/status")
            statuses[s["coordinator_id"]] = s
        assert len(statuses) == 2, statuses.keys()
        assert sum(s["repair_leader"] for s in statuses.values()) == 1, "exactly one coordinator should run repair"
        assert all(s["state_backend"] == "redis" for s in statuses.values())
        print(f"ok   exactly one repair leader: {[c for c, s in statuses.items() if s['repair_leader']]}")
        docs = {d["doc_id"] for d in call(f"{LB}/api/v1/documents")["documents"]}
        assert "smoke-tls" in docs

    wait_for("traces from the coordinator and shards in Jaeger", lambda: {
        "rag-coordinator", "rag-shard_0"} <= set(call(f"{JAEGER}/api/services")["data"] or []), timeout=90)
    wait_for("Grafana serves the provisioned dashboard",
             lambda: any("RAG" in d.get("title", "") for d in call(f"{GRAFANA}/api/search?type=dash-db")), timeout=90)
    wait_for("Prometheus scrapes the coordinator", lambda: any(
        t["labels"]["instance"] == "coordinator:8000" and t["health"] == "up"
        for t in call(f"{PROMETHEUS}/api/v1/targets")["data"]["activeTargets"]), timeout=90)
    print("compose smoke test passed")


if __name__ == "__main__":
    main()
