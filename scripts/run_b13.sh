#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
[ -x ./server ] && [ -x ./client ] && [ -x ./lb ] || { echo "error: run 'make' first (server/client/lb binaries missing)" >&2; exit 1; }
source scripts/backend.sh
REQUESTS=${1:-30000}; SCHED=${2:-fcfs}; SLOW=4
CFG="$ROOT/config_via_lb.json"

for algo in rr probe inflight; do
    out="results/b13_$algo"; rm -rf "$out"; mkdir -p "$out/scratch" "$out/workload"
    # Stage ONLY the A27 *.txt files: stray files (e.g. Windows *:Zone.Identifier
    # streams) must never become workload files.
    cp workload/*.txt "$out/workload/"
    echo "=== B13: algo=$algo sched=$SCHED slow=backend$SLOW requests=$REQUESTS files=$(ls "$out/workload" | wc -l) ==="
    bash scripts/start_backends.sh "$SCHED" "$SLOW" "$out/run" > /dev/null
    ./lb --algo "$algo" --config "$CFG" --health-log "$out/health.csv" \
         --request-log "$out/lb_requests.csv" > "$out/lb.log" 2>&1 < /dev/null &
    LBPID=$!
    sleep 2.2                                   # let every prober complete its first probe
    ( cd "$out/scratch" && "$ROOT/client" load "$ROOT/$out/workload" --requests "$REQUESTS" \
          --config "$CFG" > "../client.log" 2>&1 )
    kill -INT $LBPID; wait $LBPID || true
    bash scripts/stop_backends.sh "$out/run"
    rm -rf "$out/scratch" "$out"/run/backend*/served
    tail -7 "$out/lb.log"
done
echo "B13 complete"
