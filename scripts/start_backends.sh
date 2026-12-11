#!/usr/bin/env bash

set -euo pipefail
source "$(dirname "$0")/backend.sh"
SCHED=${1:-fcfs}; SLOW=${2:-4}; RUNDIR=${3:-run}
mkdir -p "$RUNDIR"
for i in 1 2 3 4; do
    threads=4; [ "$i" = "$SLOW" ] && threads=1
    start_backend "$i" "$threads" "$SCHED" "$RUNDIR"
    echo "backend $i: port $((9000+i)) threads=$threads sched=$SCHED"
done
sleep 0.7
