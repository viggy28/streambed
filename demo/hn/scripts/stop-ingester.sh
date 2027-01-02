#!/usr/bin/env bash
# Stops only the HN ingester. Postgres, MinIO, and Streambed keep running.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DEMO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
PID_FILE="$DEMO_DIR/.local/run/hn-ingester.pid"

if [[ ! -f "$PID_FILE" ]] || ! kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  rm -f "$PID_FILE"
  echo "hn-ingester is not running"
  exit 0
fi

pid="$(cat "$PID_FILE")"
echo "==> Stopping hn-ingester (PID $pid)"
kill "$pid"
for _ in $(seq 1 20); do
  kill -0 "$pid" 2>/dev/null || break
  sleep 0.25
done
if kill -0 "$pid" 2>/dev/null; then
  kill -KILL "$pid"
fi
rm -f "$PID_FILE"
