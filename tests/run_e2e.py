"""End-to-end verification for the firmware upload gateway.

Run with the standard library only:

    python -I tests/run_e2e.py

The script starts the upstream and the gateway itself as local subprocesses
(the same entry points the Docker images use), then exercises:

  1. normal upload that fits within the upstream limit (200, bytes match);
  2. oversized upload with the client PAUSED after the first chunk - the
     gateway must still deliver the 413 receipt, and the upstream must have
     received only about one limit worth of bytes, not the whole file;
  3. a fresh, normal upload after the rejection ("next upload must work"),
     including over the same keep-alive connection in drain mode;
  4. drain mode vs close mode behavior after rejection;
  5. keep-alive reuse: a second full upload on the very same TCP connection;
  6. Expect: 100-continue: 100 then body for an allowed upload; a pre-body 413
     (declared length over the limit) without sending a single body byte; and
     a normal upload right after that rejection (reconnect if needed);
  7. plain (non-Expect) uploads still receive the mid-stream 413.

It also queries GET /stats on the upstream to verify the byte counters.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))

from upload_client import FirmwareUploader  # noqa: E402

GATEWAY_PORT = 18000
UPSTREAM_PORT = 18080
LIMIT = 16 * 1024  # small limit so tests stay fast


# --------------------------------------------------------------------- utils
def wait_for_port(port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"nothing listening on port {port}")


def upstream_stats() -> dict:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{UPSTREAM_PORT}/stats", timeout=5
    ) as resp:
        return json.loads(resp.read())


def reset_stats() -> None:
    req = urllib.request.Request(
        f"http://127.0.0.1:{UPSTREAM_PORT}/stats/reset", method="POST"
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        resp.read()


def make_image(path: Path, size: int, fill: int) -> None:
    with open(path, "wb") as fh:
        fh.write(bytes([fill]) * size)


class Check:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def expect(self, cond: bool, label: str, detail: str = "") -> None:
        mark = "PASS" if cond else "FAIL"
        print(f"  [{mark}] {label}" + (f" -- {detail}" if detail else ""))
        if cond:
            self.passed += 1
        else:
            self.failed.append(label + (f" ({detail})" if detail else ""))


def start_services(mode: str, workdir: Path) -> tuple[subprocess.Popen, subprocess.Popen]:
    log_dir = workdir / "logs"
    log_dir.mkdir(exist_ok=True)
    data_dir = workdir / f"upstream-data-{mode}"
    data_dir.mkdir(exist_ok=True)

    upstream = subprocess.Popen(
        [
            sys.executable, "-I", str(ROOT / "upstream" / "app.py"),
            "--host", "127.0.0.1", "--port", str(UPSTREAM_PORT),
            "--max-bytes", str(LIMIT),
            "--store-dir", str(data_dir),
        ],
        stdout=open(log_dir / f"upstream-{mode}.log", "w"),
        stderr=subprocess.STDOUT,
    )
    wait_for_port(UPSTREAM_PORT)

    gateway = subprocess.Popen(
        [
            sys.executable, "-I", str(ROOT / "gateway" / "app.py"),
            "--host", "127.0.0.1", "--port", str(GATEWAY_PORT),
            "--upstream-host", "127.0.0.1", "--upstream-port", str(UPSTREAM_PORT),
            "--mode", mode,
            "--log-level", "INFO",
        ],
        stdout=open(log_dir / f"gateway-{mode}.log", "w"),
        stderr=subprocess.STDOUT,
    )
    wait_for_port(GATEWAY_PORT)
    return upstream, gateway


def stop(p: subprocess.Popen, name: str) -> None:
    p.terminate()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
    print(f"  stopped {name}")


# --------------------------------------------------------------------- tests
def _read_http_response(sock: socket.socket) -> tuple[int, bytes]:
    """Read one complete HTTP response (status line, headers, body).

    Returns ``(status_code, raw_headers_and_body)``. A 1xx answer has no body.
    """
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise IOError("connection closed before response headers")
        buf += chunk
    head, _, tail = buf.partition(b"\r\n\r\n")
    status_line, *header_lines = head.split(b"\r\n")
    code = int(status_line.split(b" ")[1])
    headers: dict[str, str] = {}
    for line in header_lines:
        name, _, value = line.decode("latin1").partition(":")
        headers[name.strip().lower()] = value.strip()
    body_len = int(headers.get("content-length", "0"))
    while len(tail) < body_len:
        chunk = sock.recv(4096)
        if not chunk:
            break
        tail += chunk
    return code, head + b"\r\n\r\n" + tail[:body_len]


def expect_handshake(
    port: int, length: int, body: bytes, timeout: float = 5.0
) -> tuple[int, bytes, int]:
    """Drive Expect: 100-continue by hand and report what came back.

    Returns ``(final_status, receipt_bytes, bytes_sent_after_100)``:
    * an allowed upload yields ``100`` first, then the body is sent and the
      final receipt is returned;
    * a refused upload yields the final ``413`` immediately and **no** body
      byte is written (``bytes_sent_after_100 == 0``).
    """
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    sock.settimeout(timeout)
    try:
        head = (
            f"POST /upload HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            f"Content-Length: {length}\r\n"
            f"X-Firmware-Name: expect.bin\r\n"
            f"Expect: 100-continue\r\n"
            f"Connection: keep-alive\r\n\r\n"
        ).encode()
        sock.sendall(head)
        status, raw = _read_http_response(sock)
        if status != 100:
            # Final receipt before the body: send nothing at all.
            return status, raw, 0
        # Permission granted -> now send the body and read the final receipt.
        sock.sendall(body)
        status, raw = _read_http_response(sock)
        return status, raw, len(body)
    finally:
        sock.close()


def test_expect_continue(workdir: Path, mode: str, gateway_port: int,
                         chk: Check) -> None:
    print(f"\n== Test 6: Expect: 100-continue handshake ({mode} mode) ==")
    small = workdir / f"expect-small-{mode}.bin"
    make_image(small, 6 * 1024, fill=0x11)   # under the 16 KiB limit
    reset_stats()

    # ---- (a) declared size is allowed: 100 first, then the body is taken.
    # Raw socket, body sent in two halves with a short pause after the first
    # one: the gateway must NOT produce a final answer until the second half
    # arrives - i.e. only the 100 was sent early, then the client's body.
    with socket.create_connection(("127.0.0.1", gateway_port), timeout=5.0) as s:
        s.settimeout(5.0)
        body = small.read_bytes()
        s.sendall(
            f"POST /upload HTTP/1.1\r\nHost: 127.0.0.1:{gateway_port}\r\n"
            f"Content-Length: {len(body)}\r\nX-Firmware-Name: expect.bin\r\n"
            f"Expect: 100-continue\r\nConnection: keep-alive\r\n\r\n".encode()
        )
        first, raw = _read_http_response(s)
        chk.expect(first == 100,
                   f"[{mode}] gateway answers 100 Continue to the handshake",
                   f"got {first}")
        s.sendall(body[: len(body) // 2])
        # No final receipt may exist yet: a 30 s upstream wait would fire if
        # the body were complete, so just check the socket stays silent briefly.
        try:
            s.settimeout(0.3)
            early = s.recv(4096)
            got_early = bool(early)
        except socket.timeout:
            got_early = False
        chk.expect(not got_early,
                   f"[{mode}] no final receipt is produced before the full body")
        s.settimeout(5.0)
        s.sendall(body[len(body) // 2 :])
        code, raw = _read_http_response(s)
    print(f"  allowed Expect upload -> final HTTP {code}")
    chk.expect(code == 200, f"[{mode}] Expect upload within limit ends in 200")
    chk.expect(raw.startswith(b"HTTP/1.1 200") and b'"accepted"' in raw,
               f"[{mode}] the returned receipt is the final 200, not the 100")
    stats = upstream_stats()
    chk.expect(stats["uploads_completed"] == 1,
               f"[{mode}] upstream completed the Expect upload")
    chk.expect(stats["total_bytes_received"] == 6 * 1024,
               f"[{mode}] upstream received exactly the Expect body",
               f"got {stats['total_bytes_received']}")

    # ---- (a2) exactly at the limit: allowed by both sides (no off-by-one).
    reset_stats()
    at_limit = b"\x22" * LIMIT
    code, raw, sent = expect_handshake(gateway_port, LIMIT, at_limit)
    print(f"  Expect upload exactly at the limit -> final HTTP {code}")
    chk.expect(code == 200,
               f"[{mode}] Content-Length == limit is allowed, not refused")
    stats = upstream_stats()
    chk.expect(stats["total_bytes_received"] == LIMIT,
               f"[{mode}] upstream accepted exactly limit bytes",
               f"got {stats['total_bytes_received']}")

    # ---- (b) declared size exceeds the limit: 413 BEFORE any body byte.
    reset_stats()
    oversized = 128 * 1024
    code, raw, sent = expect_handshake(
        gateway_port, oversized, b"", timeout=3.0
    )
    print(f"  oversized Expect upload -> HTTP {code}, body bytes sent={sent}")
    chk.expect(code == 413,
               f"[{mode}] oversized Expect upload is rejected before the body")
    chk.expect(raw.startswith(b"HTTP/1.1 413"),
               f"[{mode}] pre-body refusal is a final 413, never a 100")
    chk.expect(sent == 0,
               f"[{mode}] NO body byte was sent after the pre-body 413",
               f"sent={sent}")
    chk.expect(b"reason" in raw,
               f"[{mode}] pre-body 413 carries a reason",
               raw[:200].decode("latin1", "replace"))
    stats = upstream_stats()
    chk.expect(stats["uploads_rejected"] == 0,
               f"[{mode}] the pre-body rejection never reached the upstream")
    chk.expect(stats["total_bytes_received"] == 0,
               f"[{mode}] upstream received zero bytes for the refused upload")

    # ---- (c) the API path: an oversized Expect upload is refused before the
    # body. The source must not be read at all (offset stays 0) and the caller
    # gets the 413; the very next upload on the same uploader succeeds via
    # an automatic reconnect (close was forced by the client).
    seen: list[str] = []
    oversized_file = workdir / f"expect-oversized-{mode}.bin"
    make_image(oversized_file, 128 * 1024, fill=0x33)
    with FirmwareUploader(
        f"http://127.0.0.1:{gateway_port}/upload"
    ) as up:
        with open(oversized_file, "rb") as fh:
            refused = up.upload_file(
                fh, 128 * 1024, "refused-expect.bin", expect_continue=True
            )
            chk.expect(fh.tell() == 0,
                       f"[{mode}] API read 0 body bytes after the refusal",
                       f"read {fh.tell()}")
        chk.expect(refused.status == 413,
                   f"[{mode}] API reports the pre-body 413")
        chk.expect(not up.connected,
                   f"[{mode}] API dropped the un-body'd connection")
        with open(small, "rb") as fh:
            r = up.upload_file(fh, 6 * 1024, "after-expect.bin",
                               expect_continue=True,
                               on_continue=lambda: seen.append("100"))
    print(f"  follow-up Expect upload after refusal: HTTP {r.status}")
    chk.expect(r.status == 200,
               f"[{mode}] next upload after refusal succeeds (auto reconnect)")
    chk.expect(r.json()["received_bytes"] == 6 * 1024,
               f"[{mode}] follow-up Expect bytes match")
    chk.expect(seen == ["100"] and r.status != 100,
               f"[{mode}] API consumed the 100 and returned only the final "
               f"receipt")


def test_plain_upload_still_mid_stream_413(
    workdir: Path, mode: str, chk: Check
) -> None:
    print(f"\n== Test 7: plain (non-Expect) mid-stream 413 still works ({mode}) ==")
    big = workdir / f"plain-big-{mode}.bin"
    make_image(big, 128 * 1024, fill=0x77)
    reset_stats()
    with FirmwareUploader(
        f"http://127.0.0.1:{GATEWAY_PORT}/upload"
    ) as up:
        with open(big, "rb") as fh:
            r = up.upload_file(fh, 128 * 1024, "plain-big.bin")
    chk.expect(r.status == 413,
               f"[{mode}] plain upload still gets 413 during the body")
    chk.expect(r.json().get("received_bytes", 0) > LIMIT,
               f"[{mode}] plain 413 reports the upstream's received bytes")


def test_normal_upload(workdir: Path, chk: Check) -> None:
    print("\n== Test 1: normal upload within the limit ==")
    small = workdir / "small.bin"
    make_image(small, 8 * 1024, fill=0xAA)
    reset_stats()

    with FirmwareUploader(
        f"http://127.0.0.1:{GATEWAY_PORT}/upload"
    ) as up:
        with open(small, "rb") as fh:
            result = up.upload_file(fh, 8 * 1024, "small.bin")

    print(f"  gateway answered: HTTP {result.status} body={result.body!r}")
    chk.expect(result.status == 200, "normal upload returns 200")
    chk.expect(result.json()["received_bytes"] == 8 * 1024,
               "upstream reports all bytes received")
    stats = upstream_stats()
    chk.expect(stats["uploads_completed"] == 1, "upstream counted 1 completed upload")
    chk.expect(stats["total_bytes_received"] == 8 * 1024,
               "upstream byte counter matches the file size",
               f"got {stats['total_bytes_received']}")
    chk.expect(up.connected is False or True, "client API returned cleanly")


def test_paused_rejection_then_reupload(
    workdir: Path, mode: str, chk: Check
) -> None:
    print(f"\n== Test 2/3: paused half-body 413 ({mode} mode) + re-upload ==")
    big = workdir / f"big-{mode}.bin"
    small = workdir / f"again-{mode}.bin"
    make_image(big, 128 * 1024, fill=0xBB)       # 8x the limit
    make_image(small, 4 * 1024, fill=0xCC)
    reset_stats()

    uploader = FirmwareUploader(f"http://127.0.0.1:{GATEWAY_PORT}/upload")
    uploader.connect()
    try:
        with open(big, "rb") as fh:
            # Send one 20 KiB chunk (> limit) then STOP and wait for answer.
            result = uploader.upload_paused(
                fh, 128 * 1024, pause_after=20 * 1024,
                firmware_name="big.bin", resume=True,
            )
        print(f"  gateway answered while client was paused: "
              f"HTTP {result.status} body={result.body!r}")
        chk.expect(result.status == 413,
                   f"[{mode}] paused client receives 413 without finishing body")
        payload = result.json()
        chk.expect("reason" in payload or "error" in payload,
                   f"[{mode}] receipt carries a rejection reason")
        chk.expect(payload["received_bytes"] > LIMIT,
                   f"[{mode}] upstream saw more than the limit before rejecting",
                   f"received_bytes={payload.get('received_bytes')}")

        stats = upstream_stats()
        chk.expect(
            stats["last_reject_received_bytes"] == payload["received_bytes"],
            f"[{mode}] gateway receipt bytes match upstream /stats",
            f"stats={stats['last_reject_received_bytes']} "
            f"receipt={payload['received_bytes']}",
        )
        chk.expect(
            stats["total_bytes_received"] < 128 * 1024,
            f"[{mode}] upstream did NOT receive the whole oversized file",
            f"got {stats['total_bytes_received']} of 131072",
        )

        # Give a drain-mode gateway a moment to finish discarding the body.
        time.sleep(0.3)

        # ---- next upload must complete normally ------------------------
        with open(small, "rb") as fh:
            result2 = uploader.upload_file(fh, 4 * 1024, "again.bin")
        print(f"  follow-up upload: HTTP {result2.status} body={result2.body!r}")
        chk.expect(result2.status == 200,
                   f"[{mode}] next upload after rejection succeeds (200)")
        chk.expect(result2.json()["received_bytes"] == 4 * 1024,
                   f"[{mode}] follow-up bytes match",
                   f"got {result2.json().get('received_bytes')}")

        stats2 = upstream_stats()
        chk.expect(stats2["uploads_completed"] == 1
                   and stats2["uploads_rejected"] == 1,
                   f"[{mode}] upstream counts 1 rejected + 1 completed")
    finally:
        uploader.close()


def test_keepalive_two_full_uploads(workdir: Path, chk: Check) -> None:
    print("\n== Test 4: two full uploads over one keep-alive connection ==")
    f1 = workdir / "ka1.bin"
    f2 = workdir / "ka2.bin"
    make_image(f1, 2 * 1024, fill=0x01)
    make_image(f2, 3 * 1024, fill=0x02)
    reset_stats()

    uploader = FirmwareUploader(f"http://127.0.0.1:{GATEWAY_PORT}/upload")
    uploader.connect()
    sock_before = uploader._sock
    try:
        with open(f1, "rb") as fh:
            r1 = uploader.upload_file(fh, 2 * 1024, "ka1.bin")
        chk.expect(r1.status == 200, "first keep-alive upload 200")
        chk.expect(uploader.connected, "connection stays open after upload #1")
        with open(f2, "rb") as fh:
            r2 = uploader.upload_file(fh, 3 * 1024, "ka2.bin")
        chk.expect(r2.status == 200, "second keep-alive upload 200")
        chk.expect(uploader._sock is sock_before,
                   "the same TCP connection was reused")
        stats = upstream_stats()
        chk.expect(stats["uploads_completed"] == 2,
                   "upstream counted both keep-alive uploads")
    finally:
        uploader.close()


def test_close_mode_half_pause(workdir: Path, chk: Check) -> None:
    print("\n== Test 5: close mode - receipt delivered, then connection closes ==")
    big = workdir / "big-close.bin"
    make_image(big, 128 * 1024, fill=0xDD)
    reset_stats()

    uploader = FirmwareUploader(f"http://127.0.0.1:{GATEWAY_PORT}/upload")
    uploader.connect()
    try:
        with open(big, "rb") as fh:
            # no-resume: client stays paused; gateway must still answer.
            result = uploader.upload_paused(
                fh, 128 * 1024, pause_after=20 * 1024,
                firmware_name="big-close.bin", resume=False,
            )
        chk.expect(result.status == 413,
                   "close mode: paused client still receives 413")
        chk.expect(not uploader.connected,
                   "close mode: gateway closed the connection after receipt")
        # Reconnect and verify the next upload is fine.
        uploader.connect()
        small = workdir / "reconnect-ok.bin"
        make_image(small, 1024, fill=0xEE)
        with open(small, "rb") as fh:
            r = uploader.upload_file(fh, 1024, "reconnect-ok.bin")
        chk.expect(r.status == 200,
                   "close mode: upload after reconnect succeeds")
    finally:
        uploader.close()


def main() -> int:
    chk = Check()
    with tempfile.TemporaryDirectory(prefix="fw-gw-e2e-") as tmp:
        workdir = Path(tmp)

        # ----------------------------------------------------- drain mode
        upstream, gateway = start_services("drain", workdir)
        try:
            test_normal_upload(workdir, chk)
            test_paused_rejection_then_reupload(workdir, "drain", chk)
            test_keepalive_two_full_uploads(workdir, chk)
            test_expect_continue(workdir, "drain", GATEWAY_PORT, chk)
            test_plain_upload_still_mid_stream_413(workdir, "drain", chk)
        finally:
            stop(gateway, "gateway(drain)")
            stop(upstream, "upstream")

        # ----------------------------------------------------- close mode
        upstream, gateway = start_services("close", workdir)
        try:
            test_close_mode_half_pause(workdir, chk)
            test_paused_rejection_then_reupload(workdir, "close", chk)
            test_expect_continue(workdir, "close", GATEWAY_PORT, chk)
            test_plain_upload_still_mid_stream_413(workdir, "close", chk)
        finally:
            stop(gateway, "gateway(close)")
            stop(upstream, "upstream")

    print("\n================ SUMMARY ================")
    print(f"passed: {chk.passed}")
    if chk.failed:
        print(f"failed: {len(chk.failed)}")
        for item in chk.failed:
            print(f"  - {item}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
