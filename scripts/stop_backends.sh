#!/usr/bin/env bash
# Gracefully stop all backends (SIGINT => each writes its metrics CSV).
source "$(dirname "$0")/backend.sh"
RUNDIR=${1:-run}
for i in 1 2 3 4; do kill_backend "$i" "$RUNDIR" INT; done
for i in 1 2 3 4; do
    pid=$(cat "$RUNDIR/backend$i/pid" 2>/dev/null || true)
    while [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
done
