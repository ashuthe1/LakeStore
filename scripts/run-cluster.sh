#!/usr/bin/env bash
# Starts a local 3-node cluster: gRPC on ports 7101-7103, inspectors on
# 8101-8103, everything it writes under ./data. Stop it with stop-cluster.sh.
#
#   scripts/run-cluster.sh        all three nodes
#   scripts/run-cluster.sh 2      only node 2, e.g. after killing it
#
# WRITE_BUFFER (bytes) is the memtable size. The default here is much smaller
# than the engine's 64MB so that flushes and compactions are easy to watch.
# SNAPSHOT_THRESHOLD is the number of log entries between Raft snapshots.
set -euo pipefail

cd "$(dirname "$0")/.."

BIN=./bin/lakestored
PEERS="1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"
WRITE_BUFFER="${WRITE_BUFFER:-4194304}"
SNAPSHOT_THRESHOLD="${SNAPSHOT_THRESHOLD:-8192}"

if [[ ! -x "$BIN" ]]; then
    echo "error: $BIN not built, run 'make build' first" >&2
    exit 1
fi

mkdir -p data
ids=("$@")
[[ ${#ids[@]} -eq 0 ]] && ids=(1 2 3)

for id in "${ids[@]}"; do
    pidfile="data/node${id}.pid"
    if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
        echo "node $id already running (pid $(cat "$pidfile"))"
        continue
    fi
    nohup "$BIN" \
        --id "$id" \
        --listen "127.0.0.1:$((7100 + id))" \
        --debug-listen "127.0.0.1:$((8100 + id))" \
        --data-dir "data/node${id}" \
        --peers "$PEERS" \
        --engine-write-buffer "$WRITE_BUFFER" \
        --snapshot-threshold "$SNAPSHOT_THRESHOLD" \
        >> "data/node${id}.log" 2>&1 < /dev/null &
    echo $! > "$pidfile"
done

sleep 0.5
failed=0
for id in "${ids[@]}"; do
    pid="$(cat "data/node${id}.pid")"
    if kill -0 "$pid" 2>/dev/null; then
        echo "node $id is up (pid $pid), inspector http://127.0.0.1:$((8100 + id))"
    else
        echo "node $id failed to start:" >&2
        tail -3 "data/node${id}.log" >&2
        rm -f "data/node${id}.pid"
        failed=1
    fi
done
exit $failed
