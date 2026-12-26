#!/usr/bin/env bash
set -euo pipefail

TMPDIR="$(mktemp -d)"
trap 'if [[ -n ${PID:-} ]]; then kill "$PID" 2>/dev/null || true; wait "$PID" || true; fi; rm -rf "$TMPDIR"' EXIT

go build -o "$TMPDIR/server" ./cmd/minidynamo
go build -o "$TMPDIR/client" ./cmd/dynamocli
"$TMPDIR/server" \
  -id=node-1 \
  -raft-addr=127.0.0.1:17001 \
  -http-addr=127.0.0.1:18081 \
  -data-dir="$TMPDIR/node-1" \
  -bootstrap=true &
PID=$!

for _ in $(seq 1 40); do
  kill -0 "$PID"
  if curl -sf http://127.0.0.1:18081/readyz >/dev/null; then
    break
  fi
  sleep 0.2
done
kill -0 "$PID"
curl -fsS http://127.0.0.1:18081/readyz >/dev/null

echo "=== PUT user-101 ==="
"$TMPDIR/client" -addr http://127.0.0.1:18081 put user-101 Ganesh; echo
echo "=== Strong GET user-101 ==="
"$TMPDIR/client" -addr http://127.0.0.1:18081 get user-101; echo
echo "=== Stale local GET user-101 ==="
"$TMPDIR/client" -addr http://127.0.0.1:18081 -stale get user-101; echo
echo "=== Cluster Status ==="
"$TMPDIR/client" -addr http://127.0.0.1:18081 status; echo
echo "=== DELETE user-101 ==="
"$TMPDIR/client" -addr http://127.0.0.1:18081 delete user-101; echo
echo "=== Prometheus /metrics ==="
curl -s http://127.0.0.1:18081/metrics
