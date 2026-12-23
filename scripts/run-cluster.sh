#!/usr/bin/env bash
# Starts a local 3-node cluster on ports 7101-7103, with everything it writes
# under ./data. Stop it with stop-cluster.sh.
#
#   scripts/run-cluster.sh           all three nodes, nothing but the database
#   scripts/run-cluster.sh --demo    the same with the inspector on 8101-8103
#   scripts/run-cluster.sh 2         only node 2, in the mode used last
#
# Demo mode tracks what every node does, and flushes memtables at 4MB instead of
# 64MB so that there is something to see.
#
# WRITE_BUFFER (memtable bytes) and SNAPSHOT_THRESHOLD (log entries between Raft
# snapshots) override the defaults.
set -euo pipefail

cd "$(dirname "$0")/.."

BIN=./bin/lakestored
PEERS="1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"

if [[ ! -x "$BIN" ]]; then
    echo "error: $BIN not built, run 'make build' first" >&2
    exit 1
fi

demo=0
ids=()
for arg in "$@"; do
    if [[ "$arg" == "--demo" ]]; then demo=1; else ids+=("$arg"); fi
done

mkdir -p data
if [[ ${#ids[@]} -gt 0 ]]; then
    [[ -f data/demo ]] && demo=1
else
    ids=(1 2 3)
    if [[ $demo == 1 ]]; then touch data/demo; else rm -f data/demo; fi
fi

failed=0
started=()
for id in "${ids[@]}"; do
    pidfile="data/node${id}.pid"
    if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
        echo "node $id was already running, stop it first to change its mode"
        continue
    fi
    args=(--id "$id" --listen "127.0.0.1:$((7100 + id))" --data-dir "data/node${id}" --peers "$PEERS")
    [[ $demo == 1 ]] && args+=(--debug-listen "127.0.0.1:$((8100 + id))")
    buffer="${WRITE_BUFFER:-$((demo * 4194304))}"
    nohup "$BIN" "${args[@]}" --engine-write-buffer "$buffer" \
        --snapshot-threshold "${SNAPSHOT_THRESHOLD:-8192}" \
        >> "data/node${id}.log" 2>&1 < /dev/null &
    echo $! > "$pidfile"
    started+=("$id")
done

answers() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

for id in ${started[@]+"${started[@]}"}; do
    pid="$(cat "data/node${id}.pid")"
    port=$((demo == 1 ? 8100 + id : 7100 + id))
    for _ in $(seq 100); do
        if answers "$port" || ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "node $id is up (pid $pid)"
    else
        echo "node $id failed to start:" >&2
        tail -3 "data/node${id}.log" >&2
        rm -f "data/node${id}.pid"
        failed=1
    fi
done
if [[ $demo == 1 && $failed == 0 ]]; then
    echo
    echo "Open http://127.0.0.1:8101 to watch it work."
fi
exit $failed
