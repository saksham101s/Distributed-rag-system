#!/usr/bin/env bash
# Starts the demo cluster in one container: Redis, 3 shards (one process), the coordinator on $PORT.
# Seeds sample documents into an empty cluster and clears injected faults every 10 minutes.
set -u
cd "$(dirname "$0")/../.."
PORT="${PORT:-10000}"
redis-server --port 6379 --save "" --appendonly no --dir /tmp --maxmemory 32mb --daemonize yes
python shard_node/multi_shard.py shard_0=50051 shard_1=50052 shard_2=50053 &
SHARDS=$!
python coordinator/coordinator_service.py --port "$PORT" &
COORD=$!
api="http://127.0.0.1:$PORT/api/v1"

for _ in $(seq 1 180); do curl -fs "http://127.0.0.1:$PORT/healthz" >/dev/null && break; sleep 1; done
for _ in $(seq 1 30); do
  [ "$(curl -fs "$api/cluster/status" | python -c 'import json,sys; print(json.load(sys.stdin)["healthy_nodes"])' 2>/dev/null)" = "3" ] && break
  sleep 1
done
if [ "$(curl -fs "$api/documents" | python -c 'import json,sys; print(json.load(sys.stdin)["total"])' 2>/dev/null)" = "0" ]; then
  python scripts/seed_documents.py --url "$api/documents/ingest" || true
  for f in README.md docs/ARCHITECTURE.md docs/KNOWN_ISSUES.md; do
    curl -fs -X POST "$api/documents/upload" -F "file=@$f" >/dev/null || true
  done
fi

# A visitor may leave a shard down or slow: clear every fault and repair every 10 minutes
( while sleep 600; do
    for s in shard_0 shard_1 shard_2; do
      curl -fs -X POST "$api/chaos/shards/$s" -H 'content-type: application/json' -d '{"mode":"none"}' >/dev/null || true
    done
    curl -fs -X POST "$api/cluster/repair" >/dev/null || true
  done ) &
HEAL=$!

# If either process dies, stop the other (shards get SIGTERM and shut down cleanly) and exit so the host restarts us
wait -n "$COORD" "$SHARDS"
kill -TERM "$COORD" "$SHARDS" "$HEAL" 2>/dev/null
wait "$COORD" "$SHARDS" 2>/dev/null
exit 1
