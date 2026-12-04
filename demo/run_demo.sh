#!/usr/bin/env bash
# End-to-end demo without Docker (uses local Python processes).
#
# It starts the sample upstream and the gateway, then shows:
#   1. a normal upload that completes;
#   2. an oversized upload where the client sends only part of the body,
#      stops and waits - it still receives the 413 receipt with the reason;
#   3. the next upload, which completes normally (drain & reuse mode);
#   4. Expect: 100-continue - the gateway answers 100, then the body is sent;
#   5. Expect: 100-continue with a declared size over the limit - the gateway
#      answers 413 before the body, the client sends no bytes, and the next
#      upload succeeds.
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
echo "== [1/5] normal upload (8 KiB, under the 16 KiB limit) =="
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/ok.bin" \
    --gateway "http://127.0.0.1:$GW_PORT/upload"

echo
echo "== [2/5] oversized upload: send 20 KiB then PAUSE and wait for 413 =="
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/big.bin" \
    --gateway "http://127.0.0.1:$GW_PORT/upload" \
    --pause-after 20480 --then-upload "$WORK/ok.bin"

echo
echo "== [3/5] upstream accounting (bytes it actually received) =="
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

echo
echo "== [4/5] Expect: 100-continue, 8 KiB declared (under the limit) =="
echo "   gateway must answer 100 first; only then is the body sent."
# Reset counters so the final accounting covers just these Expect steps.
"$PY" -c "import urllib.request; urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:$UP_PORT/stats/reset', method='POST')).read()"
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/ok.bin" \
    --gateway "http://127.0.0.1:$GW_PORT/upload" \
    --expect-continue

echo
echo "== [5/5] Expect: 100-continue, 128 KiB declared (over the limit) =="
echo "   gateway must answer 413 before the body; the client must send"
echo "   nothing and then succeed on the next upload."
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/big.bin" \
    --gateway "http://127.0.0.1:$GW_PORT/upload" \
    --expect-continue --then-upload "$WORK/ok.bin" \
    --then-expect-continue

echo
echo "== upstream accounting after the Expect demos =="
"$PY" - "$UP_PORT" <<'EOF'
import json, sys, urllib.request
port = sys.argv[1]
stats = json.load(urllib.request.urlopen(f"http://127.0.0.1:{port}/stats"))
print(json.dumps(stats, indent=2))
# Only the two 8 KiB allowed Expect uploads reached the upstream; the
# oversized 128 KiB Expect request was refused by the gateway before any
# body byte, so the upstream neither received it nor rejected it mid-body.
assert stats["uploads_completed"] >= 2, stats
assert stats["uploads_rejected"] == 0, stats
assert stats["total_bytes_received"] <= 2 * 8192, stats
print("OK: oversized Expect request was refused before its body;")
print("    the following Expect upload completed normally.")
EOF

echo
echo "== gateway log (Expect handshake) =="
grep -E "answering 100 Continue|pre-body 413|relayed" "$WORK/gateway.log" || true
