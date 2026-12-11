#!/usr/bin/env bash


ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
Q=8192

# start_backend <i> <server_threads> <sched> <rundir>
start_backend() {
    local i=$1 threads=$2 sched=$3 rundir=$4
    local d="$rundir/backend$i"
    mkdir -p "$d/served"
    # Pre-populate storage: every backend holds the workload files, so a GET
    # succeeds wherever the LB sends it (see README: independent storage).
    cp -n "$ROOT"/workload/*.txt "$d/served/" 2>/dev/null || true
    cat > "$d/config.json" << EOC
{ "server": { "ip": "127.0.0.1", "port": $((9000 + i)),
              "server_threads": $threads, "client_threads": 8 } }
EOC
    local qarg=""
    if [ "$sched" = "rr" ] || [ "$sched" = "drr" ]; then qarg="--quantum $Q"; fi
    ( cd "$ROOT" && exec setsid ./server --sched "$sched" $qarg --file "$d/served" \
        --config "$d/config.json" --metrics-out "$d/metrics.csv" \
        > "$d/server.log" 2>&1 < /dev/null ) &
    echo $! > "$d/pid"
}

# kill_backend <i> <rundir> <signal>
kill_backend() {
    local i=$1 rundir=$2 sig=${3:-INT}
    local pf="$rundir/backend$i/pid"
    [ -f "$pf" ] && kill -$sig "$(cat "$pf")" 2>/dev/null || true
}
