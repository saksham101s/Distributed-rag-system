#!/usr/bin/env bash
# Starts 3 shards + a coordinator (mock LLM, chaos on, in-memory state, built UI) on test ports for the Playwright
# end-to-end tests, and stops them all when it's stopped. Used by frontend/playwright.config.ts.
#   PYTHON=... E2E_PORT=8100 scripts/e2e_stack.sh
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON="${PYTHON:-python}"
PORT="${E2E_PORT:-8100}"
export CHAOS_ENABLED=true LLM_PROVIDER=mock REDIS_ENABLED=false REPAIR_INTERVAL_SECONDS=5 HEARTBEAT_INTERVAL_SECONDS=1
export SHARD_NODES="shard_0=127.0.0.1:50251,shard_1=127.0.0.1:50252,shard_2=127.0.0.1:50253"

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT INT TERM

for i in 0 1 2; do
  "$PYTHON" shard_node/shard_service.py --shard-id "shard_$i" --port "5025$((i + 1))" &
  pids+=($!)
done
"$PYTHON" coordinator/coordinator_service.py --port "$PORT" &
pids+=($!)
wait
