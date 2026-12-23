#!/usr/bin/env bash
# Stops the local cluster, or just the given nodes, and waits until they are
# gone so that they can be started again right away.
set -euo pipefail

cd "$(dirname "$0")/.."

ids=("$@")
[[ ${#ids[@]} -eq 0 ]] && ids=(1 2 3)

for id in "${ids[@]}"; do
    pidfile="data/node${id}.pid"
    if [[ -f "$pidfile" ]]; then
        kill "$(cat "$pidfile")" 2>/dev/null || true
    fi
done

for id in "${ids[@]}"; do
    pidfile="data/node${id}.pid"
    if [[ ! -f "$pidfile" ]]; then
        echo "node $id isn't running"
        continue
    fi
    pid="$(cat "$pidfile")"
    for _ in $(seq 100); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "node $id (pid $pid) is still shutting down after 10s" >&2
        exit 1
    fi
    rm -f "$pidfile"
    echo "node $id stopped"
done
