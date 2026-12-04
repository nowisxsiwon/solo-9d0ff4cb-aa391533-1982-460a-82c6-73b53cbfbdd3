"""Client API and CLI for the firmware upload gateway.

Two ways of uploading
---------------------
* :class:`FirmwareUploader.upload_file` / :func:`upload_file` - normal upload,
  the whole body is streamed and the response returned.
* :class:`FirmwareUploader.upload_paused` / ``--pause-after`` - send only the
  first N bytes, stop sending (while the socket stays open) and wait for the
  gateway's rejection receipt; optionally resume sending the rest afterwards
  so the gateway can drain and reuse the keep-alive connection.

Everything is implemented on raw sockets with the standard library so the
"pause while waiting" behavior is fully under our control (high-level HTTP
clients keep writing the body in the background and cannot pause on demand).
"""

from __future__ import annotations

import argparse
import json
import socket
from dataclasses import dataclass
from typing import BinaryIO

CRLF = b"\r\n"
DEFAULT_GATEWAY_URL = "http://localhost:8000/upload"


@dataclass
class UploadResult:
    status: int
    reason: str
    headers: dict[str, str]
    body: bytes

    def json(self) -> dict:
        return json.loads(self.body.decode())

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300


def _split_url(url: str) -> tuple[str, int, str]:
    scheme, _, rest = url.partition("://")
    if scheme != "http":
        raise ValueError(f"only http:// URLs are supported, got {url!r}")
    hostport, _, path = rest.partition("/")
    if ":" in hostport:
        host, port_text = hostport.rsplit(":", 1)
        port = int(port_text)
    else:
        host, port = hostport, 80
    return host, port, "/" + path


class FirmwareUploader:
    """Blocking (socket-level) firmware upload client.

    A single instance holds one TCP connection and can therefore perform
    several uploads over the same keep-alive connection, which is exactly what
    the "re-upload after rejection" and "drain & reuse" demos need.
    """

    def __init__(self, gateway_url: str = DEFAULT_GATEWAY_URL, timeout: float = 30.0):
        self.host, self.port, self.path = _split_url(gateway_url)
        self.timeout = timeout
        self._sock: socket.socket | None = None

    # ------------------------------------------------------------- connection
    def connect(self) -> None:
        if self._sock is not None:
            return
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock = sock

    def close(self) -> None:
        if self._sock is not None:
            with suppress_oserror():
                self._sock.close()
            self._sock = None

    @property
    def connected(self) -> bool:
        return self._sock is not None

    def __enter__(self) -> "FirmwareUploader":
        self.connect()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------ public API
    def upload_file(
        self,
        fileobj: BinaryIO,
        content_length: int,
        firmware_name: str = "firmware.bin",
        extra_headers: dict[str, str] | None = None,
    ) -> UploadResult:
        """Stream a complete firmware image and return the gateway receipt."""
        self.connect()
        self._send_head(content_length, firmware_name, extra_headers)
        self._send_exactly(fileobj, content_length)
        return self._read_response()

    def upload_paused(
        self,
        fileobj: BinaryIO,
        content_length: int,
        pause_after: int,
        firmware_name: str = "firmware.bin",
        resume: bool = True,
        extra_headers: dict[str, str] | None = None,
    ) -> UploadResult:
        """Send ``pause_after`` bytes, then stop and wait for the receipt.

        The socket stays open with the rest of the body unsent. When
        ``resume`` is true the remaining bytes are sent afterwards, allowing a
        drain-mode gateway to reuse the connection for a subsequent upload.
        """
        if pause_after > content_length:
            raise ValueError("pause_after cannot exceed content_length")
        self.connect()
        self._send_head(content_length, firmware_name, extra_headers)
        first = fileobj.read(pause_after)
        if len(first) != pause_after:
            raise IOError("source ended before pause_after bytes")
        self._send_all(first)
        result = self._read_response()
        # A close-mode gateway (or an upstream policy) may have answered and
        # closed the connection; the rest of this request is then abandoned,
        # so resume sending is skipped instead of raising.
        if resume and pause_after < content_length and self._sock is not None:
            self._send_exactly(fileobj, content_length - pause_after)
        return result

    def upload_bytes(
        self, data: bytes, firmware_name: str = "firmware.bin"
    ) -> UploadResult:
        import io

        return self.upload_file(io.BytesIO(data), len(data), firmware_name)

    # --------------------------------------------------------------- internals
    def _send_head(
        self,
        content_length: int,
        firmware_name: str,
        extra_headers: dict[str, str] | None,
    ) -> None:
        assert self._sock is not None
        lines = [
            f"POST {self.path} HTTP/1.1",
            f"Host: {self.host}:{self.port}",
            f"Content-Length: {content_length}",
            f"X-Firmware-Name: {firmware_name}",
            "Connection: keep-alive",
        ]
        for name, value in (extra_headers or {}).items():
            lines.append(f"{name}: {value}")
        head = ("\r\n".join(lines) + "\r\n\r\n").encode("latin1")
        self._send_all(head)

    def _send_exactly(self, fileobj: BinaryIO, n: int) -> None:
        remaining = n
        while remaining > 0:
            chunk = fileobj.read(min(64 * 1024, remaining))
            if not chunk:
                raise IOError(f"source ended with {remaining} bytes still expected")
            self._send_all(chunk)
            remaining -= len(chunk)

    def _send_all(self, data: bytes) -> None:
        assert self._sock is not None
        view = memoryview(data)
        while view:
            sent = self._sock.send(view)
            if sent == 0:
                raise BrokenPipeError("gateway closed the connection while sending")
            view = view[sent:]

    def _read_response(self) -> UploadResult:
        assert self._sock is not None
        buf = self._read_until_headers_end()
        head, _, rest = buf.partition(CRLF + CRLF)
        status_line, *header_lines = head.split(CRLF)
        _version, _, status_rest = status_line.decode("latin1").partition(" ")
        code_text, _, reason = status_rest.partition(" ")
        status = int(code_text)
        headers: dict[str, str] = {}
        for line in header_lines:
            name, _, value = line.decode("latin1").partition(":")
            headers[name.strip().lower()] = value.strip()

        body_len = int(headers.get("content-length", "0"))
        body = self._read_n(rest, body_len)
        result = UploadResult(
            status=status, reason=reason, headers=headers, body=body
        )
        if headers.get("connection", "").lower() == "close":
            # Gateway told us to reconnect for the next request.
            self.close()
        return result

    def _read_until_headers_end(self) -> bytes:
        assert self._sock is not None
        chunks: list[bytes] = []
        while b"\r\n\r\n" not in b"".join(chunks):
            chunk = self._sock.recv(4096)
            if not chunk:
                if chunks:
                    raise IOError("connection closed in the middle of response headers")
                raise BrokenPipeError("gateway closed without answering")
            chunks.append(chunk)
        return b"".join(chunks)

    def _read_n(self, already: bytes, n: int) -> bytes:
        assert self._sock is not None
        data = bytearray(already[:n])
        while len(data) < n:
            chunk = self._sock.recv(min(64 * 1024, n - len(data)))
            if not chunk:
                raise IOError("connection closed before full response body")
            data.extend(chunk)
        return bytes(data[:n])


class suppress_oserror:
    def __enter__(self) -> None:
        return None

    def __exit__(self, exc_type, exc, tb) -> bool:
        return exc_type is not None and issubclass(exc_type, OSError)


# Convenience module-level helper ------------------------------------------
def upload_file(
    path: str,
    gateway_url: str = DEFAULT_GATEWAY_URL,
    firmware_name: str | None = None,
) -> UploadResult:
    import os

    name = firmware_name or os.path.basename(path)
    size = os.path.getsize(path)
    with open(path, "rb") as fh, FirmwareUploader(gateway_url) as uploader:
        return uploader.upload_file(fh, size, name)


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Firmware upload client")
    parser.add_argument("file", help="firmware image file to upload")
    parser.add_argument(
        "--gateway", default=DEFAULT_GATEWAY_URL, help="gateway upload URL"
    )
    parser.add_argument("--name", help="X-Firmware-Name header value")
    parser.add_argument(
        "--pause-after",
        type=int,
        default=None,
        help="send only this many bytes, then stop and wait for the response",
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="with --pause-after: do not send the rest of the body afterwards",
    )
    parser.add_argument(
        "--then-upload",
        default=None,
        help="after this request, upload another file on the (reused or "
        "reconnected) connection",
    )
    args = parser.parse_args()

    import os

    name = args.name or os.path.basename(args.file)
    size = os.path.getsize(args.file)
    uploader = FirmwareUploader(args.gateway)
    try:
        with open(args.file, "rb") as fh:
            if args.pause_after is not None:
                result = uploader.upload_paused(
                    fh,
                    size,
                    pause_after=args.pause_after,
                    firmware_name=name,
                    resume=not args.no_resume,
                )
            else:
                result = uploader.upload_file(fh, size, name)
        _print_result("upload #1", result)

        if args.then_upload:
            name2 = os.path.basename(args.then_upload)
            size2 = os.path.getsize(args.then_upload)
            with open(args.then_upload, "rb") as fh:
                result2 = uploader.upload_file(fh, size2, name2)
            _print_result("upload #2 (after rejection)", result2)
    finally:
        uploader.close()


def _print_result(label: str, result: UploadResult) -> None:
    print(f"--- {label} ---")
    print(f"HTTP {result.status} {result.reason}")
    try:
        print(json.dumps(result.json(), indent=2, ensure_ascii=False))
    except (ValueError, UnicodeDecodeError):
        print(result.body[:500])


if __name__ == "__main__":
    _cli()
