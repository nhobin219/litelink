"""Disk-backed loopback S3 sink; all state is bounded by its fixture lifetime."""

from __future__ import annotations

import hashlib
import shutil
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit


class Sink:
    def __init__(self, root: Path):
        self.root = root
        self.requests: list[tuple[str, str]] = []
        self.refuse: str | None = None
        self.refuse_abort = False
        self.lock = threading.Lock()
        self.server: Any = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.sink = self
        self.thread = threading.Thread(target=self.server.serve_forever)

    @property
    def endpoint(self):
        return f"http://127.0.0.1:{self.server.server_port}"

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
    server: Any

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

        # A short/disconnected body never becomes visible, as with S3 PUT.
        target = sink.root / (f"part{part}" if part else f"body-{action}")
        remaining = int(self.headers.get("Content-Length", "0"))
        with target.open("wb") as output:
            while remaining:
                chunk = self.rfile.read(min(remaining, 1 << 20))
                if not chunk:
                    return

                output.write(chunk)
                remaining -= len(chunk)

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
