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

Expect: 100-continue handshake
------------------------------
A client may send ``Expect: 100-continue`` and wait for permission before
sending the body. The gateway answers the handshake itself, using the same
``--max-bytes`` limit as the device update station (kept in sync via
``GET /health``):

* ``Content-Length`` already above the limit -> answer ``413`` with the reason
  *before* any body byte arrives, then close (or drain, in drain mode) so the
  client can retry without sending the body;
* otherwise -> answer ``100 Continue`` first and then stream the body on to the
  upstream as it arrives.

Expect is never forwarded upstream: one handshake is answered once, by the
gateway. Ordinary (non-Expect) uploads keep the original behavior, including
mid-stream 413 responses.

Only the Python standard library is used, so the container image needs no
third-party packages.
"""

from __future__ import annotations

import argparse
import asyncio
import json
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
BODY_IDLE_TIMEOUT = 30.0
UPSTREAM_RESPONSE_TIMEOUT = 30.0
COPY_CHUNK = 64 * 1024
# How long / how often the gateway asks the update station for its current
# upload limit (GET /health -> max_firmware_bytes).
LIMIT_LOOKUP_TIMEOUT = 2.0
LIMIT_CACHE_TTL = 15.0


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
        max_bytes: int | None = None,
        body_idle_timeout: float = BODY_IDLE_TIMEOUT,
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
        # A client that stalls mid-body (including right after a 100 Continue)
        # is cut off instead of blocking a connection forever.
        self.body_idle_timeout = body_idle_timeout
        # Upload limit used to answer Expect: 100-continue. When not given
        # explicitly it is asked from the update station (GET /health) and
        # cached, so the two sides cannot drift apart.
        self.max_bytes = max_bytes
        self._max_bytes_override = max_bytes
        self._limit_cache: tuple[float, int] | None = None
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

        expect_value = header_lc.get("expect")
        if expect_value is not None and (
            expect_value.strip().lower() != "100-continue"
        ):
            raise GatewayError(
                HTTPStatus.EXPECTATION_FAILED,
                "only Expect: 100-continue is supported",
            )
        expects_continue = expect_value is not None

        forwarded = [
            (name, value)
            for name, value in headers
            if name.lower() not in HOP_BY_HOP and name.lower() != "expect"
        ]
        forwarded.append(("X-Gateway", "firmware-upload-gateway"))
        # One request per upstream connection: the upstream closes anyway after
        # a mid-stream reject, and this keeps the framing trivial.
        forwarded.append(("Connection", "close"))

        # ---- Expect: 100-continue: the gateway answers the handshake itself,
        # using the same limit as the device update station. Expect is never
        # forwarded, so the upstream cannot answer the handshake a second time.
        if expects_continue:
            limit = await self._upload_limit()
            if limit is not None and content_length > limit:
                logger.info(
                    "gateway: pre-body 413 for %s: declared %d bytes > limit %d",
                    target, content_length, limit,
                )
                await self._send_size_rejection(
                    writer, content_length, limit
                )
                # Nothing of the body was invited. If a client ignored Expect
                # and pushed bytes anyway, read a little off the socket so the
                # close does not turn into a reset that could discard the
                # receipt. Well-behaved clients send no body, so this returns
                # immediately on EOF or after a short grace period.
                with suppress(Exception):
                    await asyncio.wait_for(
                        reader.read(min(COPY_CHUNK, content_length)),
                        timeout=0.5,
                    )
                return True
            logger.info(
                "gateway: answering 100 Continue for %s (%d bytes, limit %s)",
                target, content_length, limit,
            )

        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                self.upstream_host, self.upstream_port
            )
        except OSError as exc:
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY,
                "device update station unavailable",
            ) from exc
        try:
            await self._write_request_head(
                upstream_writer, method, target, forwarded
            )
            if expects_continue:
                # The upstream side is reachable; now invite the body.
                await self._send_continue(writer)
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
                    chunk = await asyncio.wait_for(
                        client_reader.read(min(COPY_CHUNK, remaining)),
                        timeout=self.body_idle_timeout,
                    )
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
    async def _upload_limit(self) -> int | None:
        """Current upload limit of the device update station.

        Asked from ``GET /health`` (``max_firmware_bytes``) and cached briefly,
        so the handshake uses exactly the same limit as the upstream. Returns
        ``None`` when the station cannot be asked; the gateway then still
        invites the body and lets the station reject it mid-stream.
        """
        if self._max_bytes_override is not None:
            return self._max_bytes_override
        now = asyncio.get_running_loop().time()
        if self._limit_cache is not None:
            cached_at, cached = self._limit_cache
            if now - cached_at < LIMIT_CACHE_TTL:
                return cached
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self.upstream_host, self.upstream_port
                ),
                timeout=LIMIT_LOOKUP_TIMEOUT,
            )
        except (OSError, asyncio.TimeoutError) as exc:
            logger.warning("gateway: cannot ask upstream limit: %r", exc)
            return None
        try:
            writer.write(
                b"GET /health HTTP/1.1\r\n"
                b"Host: " + self.upstream_host.encode("latin1") + b"\r\n"
                b"Connection: close\r\n\r\n"
            )
            await writer.drain()
            raw = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"), timeout=LIMIT_LOOKUP_TIMEOUT
            )
            headers_lc: dict[str, str] = {}
            for line in raw.split(b"\r\n")[1:]:
                name, _, value = line.decode("latin1").partition(":")
                if name:
                    headers_lc[name.strip().lower()] = value.strip()
            n = int(headers_lc.get("content-length", "0"))
            body = await asyncio.wait_for(
                reader.readexactly(n), timeout=LIMIT_LOOKUP_TIMEOUT
            )
            limit = int(json.loads(body)["max_firmware_bytes"])
        except (OSError, ValueError, KeyError, asyncio.TimeoutError,
                asyncio.IncompleteReadError, asyncio.LimitOverrunError) as exc:
            logger.warning("gateway: bad upstream /health answer: %r", exc)
            return None
        finally:
            with suppress(Exception):
                writer.close()
            with suppress(Exception):
                await writer.wait_closed()
        # The upstream rejects *above* the limit; mirror that comparison.
        self._limit_cache = (now, limit)
        logger.info("gateway: upstream upload limit is %d bytes", limit)
        return limit

    async def _send_continue(self, writer: asyncio.StreamWriter) -> None:
        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        await writer.drain()

    async def _send_size_rejection(
        self,
        writer: asyncio.StreamWriter,
        content_length: int,
        limit: int,
    ) -> None:
        """Pre-body 413 for an Expect upload whose declared size is too large."""
        body = json.dumps(
            {
                "error": "firmware image too large",
                "reason": f"declared {content_length} bytes, limit is "
                f"{limit} bytes",
                "limit_bytes": limit,
                "received_bytes": 0,
                "rejected_before_body": True,
            }
        ).encode()
        head = (
            f"HTTP/1.1 {HTTPStatus.REQUEST_ENTITY_TOO_LARGE.value} "
            f"{HTTPStatus.REQUEST_ENTITY_TOO_LARGE.phrase}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n"
            f"Via: 1.1 firmware-upload-gateway\r\n\r\n"
        ).encode()
        writer.write(head + body)
        await writer.drain()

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
        "--max-bytes",
        type=int,
        default=None,
        help="upload limit for answering Expect: 100-continue; default: ask "
        "the upstream (GET /health -> max_firmware_bytes)",
    )
    parser.add_argument(
        "--body-idle-timeout",
        type=float,
        default=BODY_IDLE_TIMEOUT,
        help="seconds a client may stall mid-body before the request is aborted",
    )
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
        max_bytes=args.max_bytes,
        body_idle_timeout=args.body_idle_timeout,
    )
    await gateway.start()
    await gateway.serve_forever()


if __name__ == "__main__":
    with suppress(KeyboardInterrupt):
        asyncio.run(amain())
