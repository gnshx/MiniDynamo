#!/usr/bin/env bash
set -euo pipefail

TMPDIR="$(mktemp -d)"
trap 'kill "$PID" 2>/dev/null || true; rm -rf "$TMPDIR"' EXIT

go run ./cmd/minidynamo \
  -id=node-1 \
  -raft-addr=127.0.0.1:17001 \
  -http-addr=127.0.0.1:18081 \
  -data-dir="$TMPDIR/node-1" \
  -bootstrap=true &
PID=$!

for _ in $(seq 1 40); do
  if curl -sf http://127.0.0.1:18081/readyz >/dev/null; then
    break
  fi
  sleep 0.2
done

echo "=== PUT user-101 ==="
go run ./cmd/dynamocli -addr http://127.0.0.1:18081 put user-101 Ganesh; echo
echo "=== Strong GET user-101 ==="
go run ./cmd/dynamocli -addr http://127.0.0.1:18081 get user-101; echo
echo "=== Stale local GET user-101 ==="
go run ./cmd/dynamocli -addr http://127.0.0.1:18081 -stale get user-101; echo
echo "=== Cluster Status ==="
go run ./cmd/dynamocli -addr http://127.0.0.1:18081 status; echo
echo "=== DELETE user-101 ==="
go run ./cmd/dynamocli -addr http://127.0.0.1:18081 delete user-101; echo
echo "=== Prometheus /metrics ==="
curl -s http://127.0.0.1:18081/metrics
