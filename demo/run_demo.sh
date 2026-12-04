#!/usr/bin/env bash
# End-to-end demo without Docker (uses local Python processes).
#
# It starts the sample upstream and the gateway, then shows:
#   1. a normal upload that completes;
#   2. an oversized upload where the client sends only part of the body,
#      stops and waits - it still receives the 413 receipt with the reason;
#   3. the next upload, which completes normally (drain & reuse mode).
#
# Usage:  bash demo/run_demo.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${PYTHON:-python3}"
GW_PORT="${GW_PORT:-18000}"
UP_PORT="${UP_PORT:-18080}"
LIMIT=16384
WORK="$(mktemp -d)"
trap 'kill $GW_PID $UP_PID 2>/dev/null || true; rm -rf "$WORK"' EXIT

echo "== starting upstream (limit ${LIMIT} bytes) and gateway (drain mode) =="
"$PY" -I "$ROOT/upstream/app.py" --host 127.0.0.1 --port "$UP_PORT" \
    --max-bytes "$LIMIT" --store-dir "$WORK/data" \
    >"$WORK/upstream.log" 2>&1 &
UP_PID=$!
"$PY" -I "$ROOT/gateway/app.py" --host 127.0.0.1 --port "$GW_PORT" \
    --upstream-host 127.0.0.1 --upstream-port "$UP_PORT" --mode drain \
    >"$WORK/gateway.log" 2>&1 &
GW_PID=$!

for _ in $(seq 1 50); do
    if "$PY" -c "import socket,sys; socket.create_connection(('127.0.0.1',$GW_PORT),0.5).close()" 2>/dev/null; then
        break
    fi
    sleep 0.1
done

dd if=/dev/urandom of="$WORK/ok.bin" bs=1024 count=8 status=none
dd if=/dev/urandom of="$WORK/big.bin" bs=1024 count=128 status=none

echo
echo "== [1/3] normal upload (8 KiB, under the 16 KiB limit) =="
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/ok.bin" \
    --gateway "http://127.0.0.1:$GW_PORT/upload"

echo
echo "== [2/3] oversized upload: send 20 KiB then PAUSE and wait for 413 =="
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/big.bin" \
    --gateway "http://127.0.0.1:$GW_PORT/upload" \
    --pause-after 20480 --then-upload "$WORK/ok.bin"

echo
echo "== upstream accounting (bytes it actually received) =="
"$PY" - "$UP_PORT" <<'EOF'
import json, sys, urllib.request
port = sys.argv[1]
stats = json.load(urllib.request.urlopen(f"http://127.0.0.1:{port}/stats"))
print(json.dumps(stats, indent=2))
assert stats["last_reject_received_bytes"] == 20480, stats
assert stats["total_bytes_received"] < 131072, "whole oversized file leaked!"
print("OK: the oversized 128 KiB file never reached the upstream in full;")
print(f"    only {stats['last_reject_received_bytes']} bytes were received before 413.")
EOF

echo
echo "== gateway log (drain + keep-alive reuse) =="
grep -E "stopping body forwarding|early 413|drained|relayed" "$WORK/gateway.log" || true
