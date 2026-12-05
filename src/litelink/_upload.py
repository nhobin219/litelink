"""Bounded data-file uploads; S3 failures never publish a prefix (SPEC §5)."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

from boto3.s3.transfer import TransferConfig, create_transfer_manager
from pyiceberg.io import FileIO
from pyiceberg.io.pyarrow import PyArrowFileIO
from s3transfer.utils import OSUtils

from litelink._config import LogConfig
from litelink._s3 import S3Options, s3_client


class Uploader(Protocol):
    """Return only after all source bytes arrive; on S3 never commit a prefix.

    A failed S3 upload leaves previous or complete bytes, possibly an invisible
    incomplete multipart upload. Local FileIO writes can leave a torn file.
    """

    def upload(self, source: Path, destination: str) -> None: ...


class S3Uploader:
    """Stream filename-backed parts with a call-scoped classic transfer manager."""

    def __init__(
        self, client, config: Callable[[], LogConfig], osutil: OSUtils
    ) -> None:
        self._client = client
        self._settings = config
        self._osutil = osutil

    @property
    def _config(self) -> TransferConfig:
        settings = self._settings()
        settings.validate_upload()
        return TransferConfig(
            multipart_threshold=settings.upload_part_size,
            multipart_chunksize=settings.upload_part_size,
            max_concurrency=settings.upload_concurrency,
            preferred_transfer_client="classic",
        )

    def upload(self, source: Path, destination: str) -> None:
        config = self._config
        size = source.stat().st_size
        if size > config.multipart_chunksize * 10_000:
            msg = f"upload_part_size cannot carry {size} bytes in 10,000 parts: {config.multipart_chunksize}"
            raise ValueError(msg)

        location = urlsplit(destination)
        # I4: a stale holder may overwrite a registered key. Arrow closes an
        # output stream on exception, committing a prefix; s3transfer gates
        # Complete on every part succeeding and aborts a failed transfer.
        with create_transfer_manager(self._client, config, self._osutil) as manager:
            manager.upload(
                str(source), location.netloc, location.path.lstrip("/")
            ).result()


class FileIOUploader:
    """Copy locally through FileIO, retaining its in-place failure semantics."""

    def __init__(self, io: FileIO) -> None:
        self._io = io

    def upload(self, source: Path, destination: str) -> None:
        with (
            source.open("rb") as reading,
            self._io.new_output(destination).create(overwrite=True) as writing,
        ):
            shutil.copyfileobj(reading, writing, 1 << 20)


def uploader_for(
    prefix: str, options: S3Options, settings: Callable[[], LogConfig] = LogConfig
) -> Uploader:
    """Build from the same resolved options as the published FileIO."""
    options = options.resolved()
    if prefix.startswith("file://"):
        return FileIOUploader(PyArrowFileIO(options.catalog_properties()))

    return S3Uploader(
        s3_client(options),
        settings,
        OSUtils(),
    )


def upload_bytes(uploader: Uploader, payload: bytes, destination: str) -> None:
    """Send a small generated file through the same upload/failure path.

    The scratch file lives only for this call; its size is the payload size.
    It requires a writable system temp directory, lives outside the table store,
    and is removed on success or failure. Hint publication logs failures.
    """
    with tempfile.NamedTemporaryFile() as source:
        source.write(payload)
        source.flush()
        uploader.upload(Path(source.name), destination)
