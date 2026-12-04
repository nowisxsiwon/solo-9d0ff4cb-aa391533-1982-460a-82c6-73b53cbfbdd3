"""Firmware upload gateway (HTTP/1.1 reverse proxy, streaming).

The gateway accepts HTTP/1.1 POST requests carrying a ``Content-Length`` body
and forwards the request body to the upstream *as the bytes arrive* - it never
buffers a whole firmware image.

Mid-stream rejection (the core scenario)
----------------------------------------
The upstream (device update station) may answer **while the request body is
still in flight**, typically with ``413 Payload Too Large``. The gateway then:

1. stops forwarding request bytes to the upstream immediately;
2. relays the upstream status line, reason and body to the uploader even when
   the uploader has paused sending and is blocked waiting for an answer;
3. after sending that receipt it either
     a. closes the client connection (the client reconnects for the next
        upload), or
     b. reads and discards the rest of *this* request body and keeps the
        keep-alive connection open for the next request.

Only the Python standard library is used, so the container image needs no
third-party packages.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from http import HTTPStatus

logger = logging.getLogger("gateway")

# RFC 9112 / RFC 7230 hop-by-hop headers - never forwarded end-to-end.
HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
)

KEEPALIVE_IDLE_TIMEOUT = 60.0
DRAIN_TIMEOUT = 10.0
UPSTREAM_RESPONSE_TIMEOUT = 30.0
COPY_CHUNK = 64 * 1024


class GatewayError(Exception):
    def __init__(self, status: HTTPStatus, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


@dataclass
class ResponseHead:
    status: HTTPStatus
    reason: str
    headers: list[tuple[str, str]]


class UploadGateway:
    def __init__(
        self,
        host: str,
        port: int,
        upstream_host: str,
        upstream_port: int,
        drain: bool,
        drain_timeout: float = DRAIN_TIMEOUT,
    ) -> None:
        self.host = host
        self.port = port
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        # drain=True  -> swallow the remainder of a rejected body and reuse
        #                the keep-alive connection;
        # drain=False -> answer then close (client reconnects).
        self.drain = drain
        self.drain_timeout = drain_timeout
        self._server: asyncio.AbstractServer | None = None

    # ============================================================== accept
    async def handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        logger.info("gateway: client connected %r", peer)
        try:
            while True:
                try:
                    close_after = await asyncio.wait_for(
                        self._handle_one(reader, writer),
                        timeout=KEEPALIVE_IDLE_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    close_after = True
                except asyncio.IncompleteReadError:
                    close_after = True
                except GatewayError as exc:
                    await self._send_error(writer, exc, close=True)
                    close_after = True
                except (ConnectionError, BrokenPipeError):
                    close_after = True
                except Exception:
                    logger.exception("gateway: request handling failed")
                    with suppress(Exception):
                        await self._send_error(
                            writer,
                            GatewayError(HTTPStatus.BAD_GATEWAY, "gateway error"),
                            close=True,
                        )
                    close_after = True

                with suppress(Exception):
                    await writer.drain()
                if close_after or reader.at_eof():
                    break
        finally:
            logger.info("gateway: client disconnecting %r", peer)
            with suppress(Exception):
                writer.close()
            with suppress(Exception):
                await writer.wait_closed()

    async def _handle_one(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        """Proxy one request; return True when the client connection must close."""
        request_line = await reader.readuntil(b"\r\n")
        try:
            method, target, version = (
                request_line.decode("latin1").rstrip("\r\n").split(" ", 2)
            )
        except ValueError as exc:
            raise GatewayError(
                HTTPStatus.BAD_REQUEST, "malformed request line"
            ) from exc
        if version not in ("HTTP/1.1", "HTTP/1.0"):
            raise GatewayError(
                HTTPStatus.HTTP_VERSION_NOT_SUPPORTED, "only HTTP/1.1 is supported"
            )

        headers: list[tuple[str, str]] = []
        header_lc: dict[str, str] = {}
        while True:
            line = await reader.readuntil(b"\r\n")
            if line == b"\r\n":
                break
            name, _, value = line.decode("latin1").partition(":")
            name, value = name.strip(), value.strip()
            if not name:
                raise GatewayError(HTTPStatus.BAD_REQUEST, "malformed header")
            headers.append((name, value))
            header_lc[name.lower()] = value

        wants_keepalive = version == "HTTP/1.1" and header_lc.get(
            "connection", ""
        ).lower() != "close"

        if method != "POST":
            raise GatewayError(
                HTTPStatus.METHOD_NOT_ALLOWED, "this gateway only accepts POST"
            )
        if "transfer-encoding" in header_lc:
            raise GatewayError(
                HTTPStatus.NOT_IMPLEMENTED,
                "only Content-Length request bodies are supported",
            )
        if "content-length" not in header_lc:
            raise GatewayError(
                HTTPStatus.LENGTH_REQUIRED, "Content-Length is required"
            )
        try:
            content_length = int(header_lc["content-length"])
            if content_length < 0:
                raise ValueError
        except ValueError as exc:
            raise GatewayError(
                HTTPStatus.BAD_REQUEST, "invalid Content-Length"
            ) from exc

        forwarded = [
            (name, value)
            for name, value in headers
            if name.lower() not in HOP_BY_HOP and name.lower() != "expect"
        ]
        forwarded.append(("X-Gateway", "firmware-upload-gateway"))
        # One request per upstream connection: the upstream closes anyway after
        # a mid-stream reject, and this keeps the framing trivial.
        forwarded.append(("Connection", "close"))

        upstream_reader, upstream_writer = await asyncio.open_connection(
            self.upstream_host, self.upstream_port
        )
        try:
            await self._write_request_head(
                upstream_writer, method, target, forwarded
            )
            return await self._pump_and_relay(
                client_reader=reader,
                client_writer=writer,
                upstream_reader=upstream_reader,
                upstream_writer=upstream_writer,
                content_length=content_length,
                wants_keepalive=wants_keepalive,
            )
        finally:
            with suppress(Exception):
                upstream_writer.close()
            with suppress(Exception):
                await upstream_writer.wait_closed()

    # ====================================================== pump + early 413
    async def _pump_and_relay(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        upstream_reader: asyncio.StreamReader,
        upstream_writer: asyncio.StreamWriter,
        content_length: int,
        wants_keepalive: bool,
    ) -> bool:
        head_holder: asyncio.Future[ResponseHead] = (
            asyncio.get_running_loop().create_future()
        )

        async def watch_upstream() -> None:
            # Fulfils head_holder as soon as the upstream sends response
            # headers. A well-behaved upstream only answers after the full
            # body, so an early fulfilment means a mid-stream reject.
            try:
                logger.debug("watcher: waiting for upstream response head")
                head = await self._read_response_head(upstream_reader)
                logger.debug(
                    "watcher: got upstream head %s", head.status.value
                )
            except Exception as exc:  # noqa: BLE001 - surfaced via the future
                logger.debug("watcher: failed: %r", exc)
                if not head_holder.done():
                    head_holder.set_exception(exc)
                return
            if not head_holder.done():
                head_holder.set_result(head)

        # A dedicated reader task pulls the request body off the client socket
        # and hands chunks over a bounded queue. This is essential: when the
        # uploader pauses mid-body and the upstream answers early (413), the
        # pump must be able to wake on the upstream response instead of being
        # stuck inside a read() that never returns.
        queue: asyncio.Queue[bytes | BaseException] = asyncio.Queue(maxsize=4)
        eof = object()

        async def client_body_reader() -> None:
            remaining = content_length
            try:
                while remaining > 0:
                    chunk = await client_reader.read(min(COPY_CHUNK, remaining))
                    if not chunk:
                        raise GatewayError(
                            HTTPStatus.BAD_REQUEST,
                            "client closed before sending the complete body",
                        )
                    await queue.put(chunk)  # backpressure if the pump stalls
                    remaining -= len(chunk)
                await queue.put(b"")  # clean EOF marker
            except asyncio.CancelledError:
                raise  # task cancellation must propagate, not be queued
            except Exception as exc:  # noqa: BLE001 - delivered via the queue
                with suppress(asyncio.QueueFull):
                    queue.put_nowait(exc)

        watcher = asyncio.create_task(watch_upstream())
        reader_task = asyncio.create_task(client_body_reader())
        bytes_forwarded = 0
        early = False
        upstream_write_failed = False

        async def next_item() -> bytes | BaseException:
            # Wait for either the next body chunk or an early upstream reply.
            getter = asyncio.ensure_future(queue.get())
            done, _pending = await asyncio.wait(
                {getter, head_holder}, return_when=asyncio.FIRST_COMPLETED
            )
            if head_holder in done:
                getter.cancel()
                with suppress(asyncio.CancelledError):
                    await getter
                return eof  # type: ignore[return-value]
            return getter.result()

        try:
            while bytes_forwarded < content_length:
                if head_holder.done():
                    early = True  # 413 (or any early answer): stop forwarding
                    break
                item = await next_item()
                if item is eof:
                    early = True
                    break
                if isinstance(item, BaseException):
                    raise item
                chunk = item
                try:
                    upstream_writer.write(chunk)
                    await upstream_writer.drain()
                except (ConnectionError, BrokenPipeError, RuntimeError) as exc:
                    # Upstream rejected and closed mid-write. If its response
                    # head already arrived, handle it as an early response.
                    upstream_write_failed = True
                    logger.info(
                        "gateway: upstream closed mid-body after %d bytes (%s)",
                        bytes_forwarded, exc,
                    )
                    break
                bytes_forwarded += len(chunk)
                logger.debug(
                    "gateway: forwarded %d/%d bytes",
                    bytes_forwarded, content_length,
                )

            if early:
                logger.info(
                    "gateway: upstream answered after %d/%d bytes - "
                    "stopping body forwarding",
                    bytes_forwarded, content_length,
                )

            if not early and not upstream_write_failed:
                # Whole body forwarded; now wait for the ordinary response.
                try:
                    await asyncio.wait_for(
                        asyncio.shield(head_holder), UPSTREAM_RESPONSE_TIMEOUT
                    )
                except asyncio.TimeoutError as exc:
                    raise GatewayError(
                        HTTPStatus.BAD_GATEWAY, "upstream response timeout"
                    ) from exc

            # Surface watcher exceptions (bad head / dropped upstream).
            if not head_holder.done():
                # Write failed without any response headers at all.
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY,
                    "upstream closed the connection without a response",
                )
            head = head_holder.result()
        finally:
            if not watcher.done():
                watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher

        # ------------------------------------------------ relay the receipt
        # In drain mode the reply is sent BEFORE draining (a paused client
        # only resumes after reading it); in close mode we announce close.
        will_close = early and not (self.drain and wants_keepalive)
        if not early:
            will_close = not wants_keepalive
        await self._relay_response(
            upstream_reader, client_writer, head, will_close
        )

        if not early:
            # Normal completion: the request body was fully consumed, the
            # keep-alive connection can serve the next upload directly.
            logger.info(
                "gateway: relayed %d %s (body fully forwarded)",
                head.status.value, head.status.phrase,
            )
            if not reader_task.done():
                reader_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await reader_task
            return not wants_keepalive

        # -------------------------------------------------- early rejection
        remaining = content_length - bytes_forwarded
        logger.info(
            "gateway: early %s relayed; %d request bytes remain unread",
            head.status.value, remaining,
        )
        if not self.drain or not wants_keepalive:
            # Strategy A: close so the client reconnects next time.
            if not reader_task.done():
                reader_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await reader_task
            return True

        # Strategy B: read & discard the rest of this body from the queue
        # (the reader task keeps pulling it off the socket), then reuse the
        # connection. If the client never finishes sending, give up and close.
        drained = 0
        try:
            while drained < remaining:
                item = await asyncio.wait_for(
                    queue.get(), timeout=self.drain_timeout
                )
                if isinstance(item, BaseException):
                    raise item
                if item == b"":
                    break  # reader saw a clean EOF of the body
                drained += len(item)
            await reader_task
        except asyncio.TimeoutError:
            logger.warning(
                "gateway: drain timed out after %d/%d bytes - closing",
                drained, remaining,
            )
            if not reader_task.done():
                reader_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await reader_task
            return True
        logger.info(
            "gateway: drained %d leftover bytes; keep-alive connection reusable",
            drained,
        )
        return False

    # ============================================================== helpers
    async def _write_request_head(
        self,
        upstream_writer: asyncio.StreamWriter,
        method: str,
        target: str,
        headers: list[tuple[str, str]],
    ) -> None:
        lines = [f"{method} {target} HTTP/1.1\r\n"]
        lines.extend(f"{name}: {value}\r\n" for name, value in headers)
        lines.append("\r\n")
        upstream_writer.write("".join(lines).encode("latin1"))
        await upstream_writer.drain()

    async def _read_response_head(
        self, reader: asyncio.StreamReader
    ) -> ResponseHead:
        status_line = await reader.readuntil(b"\r\n")
        version, _, rest = (
            status_line.decode("latin1").rstrip("\r\n").partition(" ")
        )
        if not version.startswith("HTTP/"):
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY, "bad upstream status line"
            )
        code_text, _, reason = rest.partition(" ")
        try:
            status = HTTPStatus(int(code_text))
        except ValueError as exc:
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY, "bad upstream status code"
            ) from exc
        headers: list[tuple[str, str]] = []
        while True:
            line = await reader.readuntil(b"\r\n")
            if line == b"\r\n":
                break
            name, _, value = line.decode("latin1").partition(":")
            headers.append((name.strip(), value.strip()))
        return ResponseHead(status=status, reason=reason, headers=headers)

    async def _relay_response(
        self,
        upstream_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        head: ResponseHead,
        will_close: bool,
    ) -> None:
        # Read the (small JSON) upstream response body. The sample upstream
        # always sends Content-Length; support close-delimited as a fallback.
        header_lc = {name.lower(): value for name, value in head.headers}
        body = b""
        if "content-length" in header_lc:
            try:
                n = int(header_lc["content-length"])
                body = await upstream_reader.readexactly(n)
            except (asyncio.IncompleteReadError, ValueError) as exc:
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY, "truncated upstream response"
                ) from exc
        else:
            body = await upstream_reader.read()  # until upstream closes

        out_headers: list[tuple[str, str]] = []
        for name, value in head.headers:
            if name.lower() in HOP_BY_HOP or name.lower() == "content-length":
                continue
            out_headers.append((name, value))
        out_headers.append(("Content-Length", str(len(body))))
        out_headers.append(
            ("Connection", "close" if will_close else "keep-alive")
        )
        out_headers.append(("Via", "1.1 firmware-upload-gateway"))

        lines = [f"HTTP/1.1 {head.status.value} {head.status.phrase}\r\n"]
        lines.extend(f"{name}: {value}\r\n" for name, value in out_headers)
        lines.append("\r\n")
        client_writer.write("".join(lines).encode("latin1") + body)
        await client_writer.drain()

    async def _send_error(
        self, writer: asyncio.StreamWriter, exc: GatewayError, close: bool
    ) -> None:
        body = (
            f'{{"error":"{exc.message}","status":{exc.status.value}}}'
        ).encode()
        head = (
            f"HTTP/1.1 {exc.status.value} {exc.status.phrase}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: {'close' if close else 'keep-alive'}\r\n\r\n"
        ).encode()
        with suppress(Exception):
            writer.write(head + body)
            await writer.drain()

    # ============================================================== lifecycle
    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self.handle_client, self.host, self.port
        )
        addr = self._server.sockets[0].getsockname()
        logger.info(
            "gateway listening on %s -> upstream %s:%d (drain=%s)",
            addr, self.upstream_host, self.upstream_port, self.drain,
        )

    async def serve_forever(self) -> None:
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()


async def amain() -> None:
    parser = argparse.ArgumentParser(description="Firmware upload gateway")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--upstream-host", default="upstream")
    parser.add_argument("--upstream-port", type=int, default=8080)
    parser.add_argument(
        "--mode",
        choices=("drain", "close"),
        default="drain",
        help="after a mid-stream reject: drain+reuse the connection or close",
    )
    parser.add_argument("--drain-timeout", type=float, default=DRAIN_TIMEOUT)
    parser.add_argument(
        "--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING")
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    gateway = UploadGateway(
        host=args.host,
        port=args.port,
        upstream_host=args.upstream_host,
        upstream_port=args.upstream_port,
        drain=(args.mode == "drain"),
        drain_timeout=args.drain_timeout,
    )
    await gateway.start()
    await gateway.serve_forever()


if __name__ == "__main__":
    with suppress(KeyboardInterrupt):
        asyncio.run(amain())
