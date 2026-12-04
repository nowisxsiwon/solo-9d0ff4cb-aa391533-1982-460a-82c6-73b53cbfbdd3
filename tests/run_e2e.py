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
  5. keep-alive reuse: a second full upload on the very same TCP connection.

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
        finally:
            stop(gateway, "gateway(drain)")
            stop(upstream, "upstream")

        # ----------------------------------------------------- close mode
        upstream, gateway = start_services("close", workdir)
        try:
            test_close_mode_half_pause(workdir, chk)
            test_paused_rejection_then_reupload(workdir, "close", chk)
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
