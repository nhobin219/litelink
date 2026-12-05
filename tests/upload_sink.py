"""Disk-backed loopback S3 sink; all state is bounded by its fixture lifetime."""

from __future__ import annotations

import hashlib
import shutil
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit


class Sink:
    def __init__(self, root: Path, *, tls: bool = False):
        self.tls = tls
        self.rejected = threading.Event()
        self.received = 0
        self.root = root
        self.requests: list[tuple[str, str]] = []
        self.refuse: str | None = None
        self.refuse_abort = False
        self.lock = threading.Lock()
        self.server: Any = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            fixtures = Path(__file__).parent / "fixtures"
            context.load_cert_chain(
                fixtures / "upload-cert.pem", fixtures / "upload-key.pem"
            )
            self.server.socket = context.wrap_socket(
                self.server.socket, server_side=True
            )

        self.server.sink = self
        self.thread = threading.Thread(target=self.server.serve_forever)

    @property
    def endpoint(self):
        return (
            f"{'https' if self.tls else 'http'}://127.0.0.1:{self.server.server_port}"
        )

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    @property
    def object(self):
        return self.root / "object"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: Any

    def setup(self):
        super().setup()
        # A source failure can leave the SDK socket open; bound fixture I/O.
        self.connection.settimeout(2)

    def log_message(self, format, *args):
        pass

    def respond(self, status=200, body=b"", **headers):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for key, value in headers.items():
            self.send_header(key, value)

        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self):
        self.respond(200 if self.server.sink.object.exists() else 404)

    def do_PUT(self):
        self.handle_s3("put")

    def do_POST(self):
        self.handle_s3("post")

    def do_DELETE(self):
        self.handle_s3("abort")

    def copy_exact(self, source, output, remaining):
        while remaining:
            chunk = source.read(min(remaining, 1 << 20))
            if not chunk:
                raise ValueError("short body")

            output.write(chunk)
            self.server.sink.received += len(chunk)
            remaining -= len(chunk)

    def read_chunks(self, source, output):
        while True:
            line = source.readline(8192)
            if not line.endswith(b"\r\n"):
                raise ValueError("short chunk header")

            size = int(line.split(b";", 1)[0], 16)
            if size == 0:
                while True:
                    trailer = source.readline(8192)
                    if trailer == b"\r\n":
                        return

                    if not trailer.endswith(b"\r\n"):
                        raise ValueError("short trailer")

            self.copy_exact(source, output, size)
            if source.read(2) != b"\r\n":
                raise ValueError("short chunk")

    def handle_s3(self, method):
        sink = self.server.sink
        url = urlsplit(self.path)
        query = parse_qs(url.query, keep_blank_values=True)
        part = query.get("partNumber", [None])[0]
        action = (
            f"part{part}"
            if part
            else "create"
            if "uploads" in query
            else "complete"
            if method == "post"
            else method
        )
        with sink.lock:
            sink.requests.append((action, url.path))

        # Content-Length and HTTP chunk framing must both finish before PUT
        # becomes visible (L3/I4). HTTPS SDK uploads also wrap aws-chunked
        # data inside HTTP chunks; validate that framing and decoded length.
        target = sink.root / (f"part{part}" if part else f"body-{action}")
        try:
            with target.open("wb") as output:
                if self.headers.get("Transfer-Encoding") == "chunked":
                    self.read_chunks(self.rfile, output)
                else:
                    self.copy_exact(
                        self.rfile, output, int(self.headers.get("Content-Length", "0"))
                    )

            if "aws-chunked" in self.headers.get("Content-Encoding", ""):
                decoded = target.with_suffix(".decoded")
                with target.open("rb") as source, decoded.open("wb") as output:
                    self.read_chunks(source, output)

                if decoded.stat().st_size != int(
                    self.headers["x-amz-decoded-content-length"]
                ):
                    raise ValueError("short decoded body")

                decoded.replace(target)

        except (ValueError, OSError):
            sink.rejected.set()
            self.close_connection = True
            return

        if action == sink.refuse or (action == "abort" and sink.refuse_abort):
            self.respond(
                403,
                b"<Error><Code>AccessDenied</Code><Message>refused</Message></Error>",
            )
            return

        if action == "create":
            self.respond(
                body=b"<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>one</UploadId></InitiateMultipartUploadResult>"
            )
        elif action == "complete":
            with sink.object.open("wb") as output:
                for path in sorted(
                    sink.root.glob("part*"), key=lambda p: int(p.name[4:])
                ):
                    with path.open("rb") as source:
                        shutil.copyfileobj(source, output, 1 << 20)

            self.respond(
                body=b'<CompleteMultipartUploadResult><Location>/bucket/key</Location><Bucket>bucket</Bucket><Key>key</Key><ETag>"full"</ETag></CompleteMultipartUploadResult>'
            )
        elif action == "put":
            target.replace(sink.object)
            self.respond(ETag='"full"')
        elif action == "abort":
            for path in sink.root.glob("part*"):
                path.unlink()

            self.respond(204)
        else:
            self.respond(ETag=f'"part-{part}"')


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()
