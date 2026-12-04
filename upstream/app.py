"""Sample firmware-upstream server (device update station).

Behavior
--------
* Receives ``POST /upload`` requests with a ``Content-Length`` body and
  streams the body to disk (every byte is counted as it arrives).
* When more than ``MAX_FIRMWARE_BYTES`` have been received it rejects the
  upload mid-stream with HTTP ``413 Payload Too Large`` and closes the
  connection (a device station that rejects firmware during reception).
* Exposes ``GET /stats`` so a demo can verify exactly how many bytes the
  upstream actually received, and ``POST /stats/reset`` to reset counters.

The implementation only uses the Python standard library so the container
image needs no third-party packages.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import time
from contextlib import suppress
from http import HTTPStatus

logger = logging.getLogger("upstream")

# After a mid-stream reject the sender may still have bytes in flight. Closing
# a socket while unread data sits in its receive queue makes the kernel send an
# RST, which can discard the 413 receipt the sender has not read yet. So the
# upstream briefly drains what is still arriving (bounded - the client cannot
# make this unbounded) before closing.
REJECT_LINGER_TIMEOUT = 2.0
REJECT_LINGER_MAX_BYTES = 4 * 1024 * 1024


class UpstreamStats:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.uploads_completed = 0
        self.uploads_rejected = 0
        self.total_bytes_received = 0
        self.last_received_bytes = 0
        self.last_reject_received_bytes: int | None = None
        self.last_firmware_name: str | None = None
        self.last_status: str | None = None

    def snapshot(self) -> dict:
        return {
            "uploads_completed": self.uploads_completed,
            "uploads_rejected": self.uploads_rejected,
            "total_bytes_received": self.total_bytes_received,
            "last_received_bytes": self.last_received_bytes,
            "last_reject_received_bytes": self.last_reject_received_bytes,
            "last_firmware_name": self.last_firmware_name,
            "last_status": self.last_status,
        }

    async def reset(self) -> None:
        async with self.lock:
            self.uploads_completed = 0
            self.uploads_rejected = 0
            self.total_bytes_received = 0
            self.last_received_bytes = 0
            self.last_reject_received_bytes = None
            self.last_firmware_name = None
            self.last_status = None


class FirmwareUpstream:
    def __init__(self, host: str, port: int, max_bytes: int, store_dir: str) -> None:
        self.host = host
        self.port = port
        self.max_bytes = max_bytes
        self.store_dir = store_dir
        self.stats = UpstreamStats()
        self._server: asyncio.AbstractServer | None = None

    # ------------------------------------------------------------------ core
    async def handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        try:
            while True:
                close_after = await self._handle_one(reader, writer)
                await writer.drain()
                if close_after or reader.at_eof():
                    break
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception:
            logger.exception("upstream: connection from %r failed", peer)
        finally:
            with suppress(Exception):
                writer.close()
            with suppress(Exception):
                await writer.wait_closed()

    async def _handle_one(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        """Handle one request. Returns True when the connection must close."""
        try:
            request_line = await reader.readuntil(b"\r\n")
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            return True
        try:
            method, target, _version = request_line.decode().rstrip("\r\n").split(" ", 2)
        except ValueError:
            await self._send_simple(writer, HTTPStatus.BAD_REQUEST, b"bad request\n")
            return True

        headers: dict[str, str] = {}
        while True:
            try:
                line = await reader.readuntil(b"\r\n")
            except asyncio.IncompleteReadError:
                return True
            if line == b"\r\n":
                break
            name, _, value = line.decode().partition(":")
            headers[name.strip().lower()] = value.strip()

        path = target.split("?", 1)[0]
        conn = headers.get("connection", "").lower()
        keep_alive = _version_keepalive(headers) and conn != "close"

        if method == "GET" and path == "/health":
            await self._send_json(
                writer,
                HTTPStatus.OK,
                {"status": "ok", "max_firmware_bytes": self.max_bytes},
                keep_alive,
            )
            return not keep_alive
        if method == "GET" and path == "/stats":
            await self._send_json(
                writer, HTTPStatus.OK, self.stats.snapshot(), keep_alive
            )
            return not keep_alive
        if method == "POST" and path == "/stats/reset":
            await self.stats.reset()
            await self._send_json(writer, HTTPStatus.OK, {"reset": True}, keep_alive)
            return not keep_alive
        if method != "POST" or path != "/upload":
            await self._send_simple(
                writer, HTTPStatus.NOT_FOUND, b"not found\n", keep_alive
            )
            return not keep_alive

        return await self._handle_upload(reader, writer, headers, keep_alive)

    async def _handle_upload(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        headers: dict[str, str],
        keep_alive: bool,
    ) -> bool:
        name = headers.get("x-firmware-name", "firmware.bin")
        if "content-length" not in headers:
            # Chunked / length-less uploads are not part of this scenario.
            await self._send_json(
                writer,
                HTTPStatus.LENGTH_REQUIRED,
                {"error": "Content-Length is required"},
                keep_alive,
            )
            return not keep_alive
        try:
            length = int(headers["content-length"])
            if length < 0:
                raise ValueError
        except ValueError:
            await self._send_json(
                writer,
                HTTPStatus.BAD_REQUEST,
                {"error": "invalid Content-Length"},
                keep_alive,
            )
            return not keep_alive

        received = 0
        rejected = False
        # Stream straight to disk so memory use stays O(chunk size).
        safe_name = name.replace("/", "_").replace("\\", "_")
        with open(f"{self.store_dir}/{safe_name}.partial", "wb") as sink:
            while received < length:
                chunk = await reader.read(min(64 * 1024, length - received))
                if not chunk:
                    # Sender vanished mid body. Nothing to answer; close.
                    logger.warning("upstream: sender gone after %d bytes", received)
                    return True
                sink.write(chunk)
                received += len(chunk)
                if received > self.max_bytes:
                    rejected = True
                    break

        if rejected:
            async with self.stats.lock:
                self.stats.uploads_rejected += 1
                self.stats.total_bytes_received += received
                self.stats.last_reject_received_bytes = received
                self.stats.last_received_bytes = received
                self.stats.last_firmware_name = name
                self.stats.last_status = "rejected"
            body = json.dumps(
                {
                    "error": "firmware image too large",
                    "reason": f"received {received} bytes, limit is "
                    f"{self.max_bytes} bytes",
                    "limit_bytes": self.max_bytes,
                    "received_bytes": received,
                }
            ).encode()
            logger.info(
                "upstream: REJECT %s after %d/%d bytes (limit %d)",
                name, received, length, self.max_bytes,
            )
            # A mid-stream reject: tell the sender and stop reading. The
            # remaining request body is abandoned; linger briefly first so
            # closing does not reset the connection under the receipt.
            await self._send_json(
                writer, HTTPStatus.REQUEST_ENTITY_TOO_LARGE, body, False
            )
            await _linger_after_reject(reader, writer)
            return True

        async with self.stats.lock:
            self.stats.uploads_completed += 1
            self.stats.total_bytes_received += received
            self.stats.last_received_bytes = received
            self.stats.last_firmware_name = name
            self.stats.last_status = "accepted"
        body = json.dumps(
            {
                "status": "accepted",
                "firmware": name,
                "received_bytes": received,
                "stored_as": f"{safe_name}.partial",
            }
        ).encode()
        logger.info("upstream: ACCEPT %s (%d bytes)", name, received)
        await self._send_json(writer, HTTPStatus.OK, body, keep_alive)
        return not keep_alive

    # ------------------------------------------------------------- responses
    async def _send_json(
        self,
        writer: asyncio.StreamWriter,
        status: HTTPStatus,
        payload: dict | bytes,
        keep_alive: bool,
    ) -> None:
        if isinstance(payload, dict):
            payload = json.dumps(payload).encode()
        await self._send(writer, status, payload, "application/json", keep_alive)

    async def _send_simple(
        self,
        writer: asyncio.StreamWriter,
        status: HTTPStatus,
        payload: bytes,
        keep_alive: bool = False,
    ) -> None:
        await self._send(writer, status, payload, "text/plain", keep_alive)

    async def _send(
        self,
        writer: asyncio.StreamWriter,
        status: HTTPStatus,
        body: bytes,
        content_type: str,
        keep_alive: bool,
    ) -> None:
        head = (
            f"HTTP/1.1 {status.value} {status.phrase}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: {'keep-alive' if keep_alive else 'close'}\r\n"
            f"Date: {time.strftime('%a, %d %b %Y %H:%M:%S GMT', time.gmtime())}\r\n"
            f"\r\n"
        ).encode()
        writer.write(head + body)
        await writer.drain()

    # ------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self.handle_client, self.host, self.port
        )
        addr = self._server.sockets[0].getsockname()
        logger.info("upstream listening on %s (limit %d bytes)", addr, self.max_bytes)

    async def serve_forever(self) -> None:
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()


def _version_keepalive(headers: dict[str, str]) -> bool:
    # Only HTTP/1.1 traffic is expected; treat missing as keep-alive.
    return headers.get("connection", "").lower() != "close"


async def _linger_after_reject(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """Discard in-flight body bytes for a short, bounded time before closing.

    Closing a TCP socket with unread data in its receive queue triggers an RST
    and may throw away the 413 receipt still in the sender's buffers. Draining
    until the sender goes quiet (EOF, idle timeout, or byte cap) lets the
    receipt be delivered. Bounded so a misbehaving sender cannot hold us.
    """
    deadline = asyncio.get_running_loop().time() + REJECT_LINGER_TIMEOUT
    drained = 0
    while drained < REJECT_LINGER_MAX_BYTES:
        remaining_time = deadline - asyncio.get_running_loop().time()
        if remaining_time <= 0:
            break
        try:
            chunk = await asyncio.wait_for(reader.read(64 * 1024), remaining_time)
        except (asyncio.TimeoutError, ConnectionError):
            break
        if not chunk:
            break  # sender already stopped/closed
        drained += len(chunk)
    if drained:
        logger.debug("upstream: lingered over %d bytes after reject", drained)


async def amain() -> None:
    parser = argparse.ArgumentParser(description="Firmware upstream sample server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=64 * 1024,
        help="Reject an upload once more than this many bytes were received",
    )
    parser.add_argument("--store-dir", default="/data")
    parser.add_argument(
        "--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING")
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    import os

    os.makedirs(args.store_dir, exist_ok=True)
    server = FirmwareUpstream(args.host, args.port, args.max_bytes, args.store_dir)
    await server.start()
    await server.serve_forever()


if __name__ == "__main__":
    with suppress(KeyboardInterrupt):
        asyncio.run(amain())
