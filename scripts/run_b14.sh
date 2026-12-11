#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
[ -x ./server ] && [ -x ./client ] && [ -x ./lb ] || { echo "error: run 'make' first (server/client/lb binaries missing)" >&2; exit 1; }
source scripts/backend.sh
MODE=${1:?mode}; KILL_AFTER=${2:-5}; DOWN_FOR=${3:-6}; SETTLE=${4:-6}
VICTIM=2
CFG="$ROOT/config_via_lb.json"
out="results/b14_${MODE}${TAG:-}"; rm -rf "$out"; mkdir -p "$out/scratch" "$out/workload"
cp workload/*.txt "$out/workload/"
export LC_ALL=C      # EPOCHREALTIME must use "." as the decimal separator
ts() { echo "$EPOCHREALTIME"; }

bash scripts/start_backends.sh fcfs 4 "$out/run" > /dev/null          # all backends equal here
extra=""; [ "$MODE" = "retry" ] && extra="--retry"
./lb --algo "${ALGO:-inflight}" $extra --config "$CFG" --health-log "$out/health.csv" \
     --request-log "$out/lb_requests.csv" > "$out/lb.log" 2>&1 < /dev/null &
LBPID=$!
sleep 2.2

( cd "$out/scratch" && exec "$ROOT/client" load "$ROOT/$out/workload" --requests 1000000000 \
      --config "$CFG" > "../client.log" 2>&1 ) &
LOADPID=$!
echo "load_start $(ts)" > "$out/events.txt"
sleep "$KILL_AFTER"
VPID=$(cat "$out/run/backend$VICTIM/pid")
kill -9 "$VPID"
# Stamp the kill only once the process is really gone (its sockets are closed).
# A killed child stays a zombie ("Z") until reaped, and `kill -0` succeeds on
# zombies, so look at the process state instead. Stamping *before* the process
# dies lets a probe that fires in the gap see a live backend and inflates the
# measured detection time by a whole interval.
while [ -r "/proc/$VPID/stat" ]; do
    read -r _ _ pstate _ < "/proc/$VPID/stat" || break
    [ "$pstate" = "Z" ] && break
    sleep 0.001
done
echo "kill $EPOCHREALTIME backend$VICTIM" >> "$out/events.txt"
sleep "$DOWN_FOR"
echo "restart $(ts) backend$VICTIM" >> "$out/events.txt"
start_backend "$VICTIM" 4 fcfs "$out/run"
sleep "$SETTLE"
echo "client_stop $(ts)" >> "$out/events.txt"
kill -KILL $LOADPID 2>/dev/null || true
wait $LOADPID 2>/dev/null || true
echo "load_end $(ts)" >> "$out/events.txt"

kill -INT $LBPID; wait $LBPID || true
bash scripts/stop_backends.sh "$out/run"
rm -rf "$out/scratch" "$out"/run/backend*/served
cat "$out/events.txt"; tail -7 "$out/lb.log"
