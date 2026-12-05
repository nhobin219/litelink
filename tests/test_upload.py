"""Pin bounded uploads and the no-prefix contract against a loopback S3 sink."""

from __future__ import annotations

import json
import subprocess
import sys
import tracemalloc
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest
from botocore.exceptions import ClientError, ConnectionClosedError
from s3transfer.utils import OSUtils

import litelink
from litelink import LogConfig
from litelink._lease_store import S3Store
from litelink._s3 import S3Options, s3_client
from litelink._table import LogTable
from litelink._upload import S3Uploader, uploader_for
from tests.upload_sink import Sink, digest

MIB = 1 << 20
INCIDENT = 538_954_194


@pytest.fixture
def sink(tmp_path):
    root = tmp_path / "sink"
    root.mkdir()
    with Sink(root) as service:
        yield service


def options(sink):
    return S3Options(sink.endpoint, "test", "secret", "us-east-1")


def source_file(tmp_path, size):
    path = tmp_path / "source"
    with path.open("wb") as file:
        file.truncate(size)

    return path


def table(uploader):
    return LogTable(Mock(), Mock(), Mock(), "s3://bucket", uploader)


class BrokenRead:
    def __init__(self, file):
        self.file = file

    def __getattr__(self, name):
        return getattr(self.file, name)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.file.close()

    def read(self, size=-1):
        position = self.file.tell()
        if (
            self.file.seekable()
            and self.file.name
            and Path(self.file.name).stat().st_size < 16 * MIB
            and position >= MIB
        ) or 17 * MIB <= position < 32 * MIB:
            raise OSError("source read failed")

        return self.file.read(min(size, MIB) if size >= 0 else MIB)


class BrokenOS(OSUtils):
    def open(self, filename, mode):
        return BrokenRead(super().open(filename, mode))


def failing_uploader(sink):
    uploader = uploader_for("s3://bucket", options(sink))
    assert isinstance(uploader, S3Uploader)
    uploader._osutil = BrokenOS()
    return uploader


def assert_absent(sink, uploader, *, complete=False):
    with pytest.raises(ClientError) as error:
        uploader._client.head_object(Bucket="bucket", Key="key")

    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    if not complete:
        assert not any(action == "complete" for action, _ in sink.requests)


@pytest.mark.slow
@pytest.mark.parametrize("size", [64 * MIB, 512 * MIB, INCIDENT])
def test_put_python_heap_independent_of_file_size(tmp_path, sink, size):
    source = source_file(tmp_path, size)
    uploader = uploader_for("s3://bucket", options(sink))
    tracemalloc.start()
    try:
        table(uploader).put(source, "key")
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()

    print(f"heap {size}: {peak / MIB:.3f} MiB")
    assert peak <= 32 * MIB
    assert digest(source) == digest(sink.object)


@pytest.mark.slow
def test_put_rss_at_incident_size(tmp_path, sink):
    source = source_file(tmp_path, INCIDENT)
    # Only the child uploads; the disk-backed sink lives in the parent. Linux
    # VmHWM measures peak resident bytes, excluding the source's page cache.
    script = """
import json
import sys
from pathlib import Path
from unittest.mock import Mock
from litelink._s3 import S3Options
from litelink._table import LogTable
from litelink._upload import uploader_for

def rss(field):
    return int(next(line.split()[1] for line in Path("/proc/self/status").read_text().splitlines() if line.startswith(field + ":"))) * 1024

uploader = uploader_for("s3://bucket", S3Options(sys.argv[2], "test", "secret", "us-east-1"))
baseline = rss("VmRSS")
LogTable(Mock(), Mock(), Mock(), "s3://bucket", uploader).put(Path(sys.argv[1]), "key")
print(json.dumps({"baseline": baseline, "peak": rss("VmHWM")}))
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(source), sink.endpoint],
        capture_output=True,
        text=True,
        check=True,
    )
    measured = json.loads(result.stdout)
    growth = measured["peak"] - measured["baseline"]
    print(f"RSS {measured}, growth {growth / MIB:.3f} MiB")
    assert growth <= 96 * MIB
    assert digest(source) == digest(sink.object)


def test_source_error_mid_multipart_commits_nothing(tmp_path, sink):
    uploader = failing_uploader(sink)
    with pytest.raises(OSError, match="source read failed"):
        table(uploader).put(source_file(tmp_path, 40 * MIB), "key")

    assert ("abort", "/bucket/key") in sink.requests
    assert_absent(sink, uploader)


def test_source_error_below_threshold_commits_nothing(tmp_path, sink):
    uploader = failing_uploader(sink)
    with pytest.raises(OSError, match="source read failed"):
        table(uploader).put(source_file(tmp_path, 4 * MIB), "key")

    assert_absent(sink, uploader)


@pytest.mark.parametrize("refused", ["part3", "complete"])
def test_refused_part_aborts(tmp_path, sink, refused):
    sink.refuse = refused
    uploader = uploader_for("s3://bucket", options(sink))
    with pytest.raises(ClientError, match="AccessDenied"):
        table(uploader).put(source_file(tmp_path, 40 * MIB), "key")

    assert ("abort", "/bucket/key") in sink.requests
    assert_absent(sink, uploader, complete=refused == "complete")


def test_refused_abort_raises_the_upload_error(tmp_path, sink):
    sink.refuse_abort = True
    uploader = failing_uploader(sink)
    with pytest.raises(OSError, match="source read failed"):
        table(uploader).put(source_file(tmp_path, 40 * MIB), "key")

    assert ("abort", "/bucket/key") in sink.requests
    assert_absent(sink, uploader)


def test_failed_put_keeps_registered_bytes(tmp_path, sink):
    source = source_file(tmp_path, 40 * MIB)
    owner = uploader_for("s3://bucket", options(sink))
    table(owner).put(source, "key")
    before = digest(sink.object)
    sink.requests.clear()
    with pytest.raises(OSError, match="source read failed"):
        table(failing_uploader(sink)).put(source, "key")

    assert digest(sink.object) == before == digest(source)
    assert ("abort", "/bucket/key") in sink.requests
    assert not any(action == "complete" for action, _ in sink.requests)


def test_retry_overwrites_with_full_bytes(tmp_path, sink):
    source = source_file(tmp_path, 40 * MIB)
    owner = uploader_for("s3://bucket", options(sink))
    table(owner).put(source, "key")
    before = digest(source)
    assert digest(sink.object) == before
    sink.requests.clear()
    with pytest.raises(OSError):
        table(failing_uploader(sink)).put(source, "key")

    assert digest(sink.object) == before
    assert not any(action == "complete" for action, _ in sink.requests)
    sink.requests.clear()
    settings = LogConfig(upload_part_size=5 * MIB)
    table(uploader_for("s3://bucket", options(sink), lambda: settings)).put(
        source, "key"
    )
    assert digest(sink.object) == before
    assert sink.object.stat().st_size == source.stat().st_size
    assert sum(action.startswith("part") for action, _ in sink.requests) == 8
    assert ("complete", "/bucket/key") in sink.requests


@pytest.mark.parametrize("explicit", [True, False])
def test_uploader_targets_the_file_io_endpoint(tmp_path, sink, monkeypatch, explicit):
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "https://unexpected.invalid")
    monkeypatch.setattr(S3Store, "verify", lambda self: None)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    s3 = options(sink) if explicit else S3Options(None, "test", "secret", "us-east-1")
    uploader = uploader_for("s3://bucket", s3)
    assert isinstance(uploader, S3Uploader)
    lease = litelink.lease("s3://bucket", "events", owner="a", s3_options=s3)
    assert isinstance(lease._store, S3Store)
    assert (
        uploader._client.meta.endpoint_url
        == lease._store.client.meta.endpoint_url
        == (sink.endpoint if explicit else "https://s3.amazonaws.com")
    )
    if explicit:
        assert lease._store.client.meta.config.s3["addressing_style"] == "path"

    assert uploader._config.preferred_transfer_client == "classic"
    assert uploader._config.max_concurrency == 4
    assert (
        uploader._config.multipart_chunksize
        == uploader._config.multipart_threshold
        == 16 * MIB
    )
    if not explicit:
        return

    assert s3.catalog_properties()["s3.endpoint"] == sink.endpoint
    table(uploader).put(source_file(tmp_path, MIB), "key")
    assert sink.requests == [("put", "/bucket/key")]


def test_local_put_streams_in_chunks(tmp_path, monkeypatch):
    source = source_file(tmp_path, 64 * MIB)
    destination = tmp_path / "destination"
    uploader = uploader_for(tmp_path.as_uri(), S3Options())
    local = LogTable(Mock(), Mock(), Mock(), tmp_path.as_uri(), uploader)
    tracemalloc.start()
    try:
        local.put(source, "destination")
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()

    assert peak <= 4 * MIB
    assert digest(source) == digest(destination)
    with pytest.raises(RuntimeError, match="uploader"):
        table(None).put(source, "key")

    original_open = Path.open

    def broken_open(path, *args, **kwargs):
        file = original_open(path, *args, **kwargs)
        return BrokenRead(file) if path == source else file

    monkeypatch.setattr(Path, "open", broken_open)
    with pytest.raises(OSError, match="source read failed"):
        local.put(source, "destination")

    assert 0 < destination.stat().st_size < source.stat().st_size


def test_upload_policy_defaults_and_override(tmp_path, sink):
    defaults = LogConfig.from_json("{}")
    assert defaults.upload_concurrency == 4
    assert defaults.upload_part_size == 16 * MIB
    settings = LogConfig(upload_concurrency=2, upload_part_size=5 * MIB)
    assert LogConfig.from_json(settings.to_json()) == settings
    uploader = uploader_for("s3://bucket", options(sink), lambda: settings)
    assert isinstance(uploader, S3Uploader)
    assert uploader._config.max_concurrency == 2
    table(uploader).put(source_file(tmp_path, 12 * MIB), "key")
    assert sum(action.startswith("part") for action, _ in sink.requests) == 3
    assert digest(sink.object) == digest(tmp_path / "source")


@pytest.mark.parametrize(
    "field,value",
    [
        ("upload_concurrency", 0),
        ("upload_concurrency", -1),
        ("upload_concurrency", 1.5),
        ("upload_concurrency", True),
        ("upload_part_size", 5 * MIB - 1),
        ("upload_part_size", 5 * 1024 * MIB + 1),
        ("upload_part_size", 5.5 * MIB),
        ("upload_part_size", True),
    ],
)
def test_upload_policy_refused(tmp_path, field, value):
    with pytest.raises(ValueError, match=field):
        litelink.new(
            tmp_path,
            "refused",
            schema=pa.schema([("value", pa.int64())]),
            config=LogConfig(**{field: value}),
        )


def test_upload_refuses_too_many_parts(tmp_path, sink):
    source = Mock(spec=Path)
    source.stat.return_value.st_size = 16 * MIB * 10_000 + 1
    uploader = uploader_for("s3://bucket", options(sink))
    with pytest.raises(ValueError, match="10,000 parts"):
        uploader.upload(source, "s3://bucket/key")

    assert sink.requests == []


def test_upload_settings_follow_set_config(tmp_path, monkeypatch):
    providers = []
    original = uploader_for

    def build(prefix, options, settings):
        providers.append(settings)
        return original(prefix, options, settings)

    monkeypatch.setattr("litelink._published.uploader_for", build)
    with litelink.new(
        tmp_path, "settings", schema=pa.schema([("value", pa.int64())])
    ) as log:
        remote = log._published.require()
        settings = LogConfig(upload_concurrency=2, upload_part_size=5 * MIB)
        log.set_config(settings)
        # Even an already-open handle asks the injected policy at each upload.
        policy = log._buffer.config()
        assert policy == settings
        assert providers[-1]() == settings
        assert remote._uploader is not None


def test_hint_uses_uploader(tmp_path):
    with litelink.new(
        tmp_path, "hint", schema=pa.schema([("value", pa.int64())])
    ) as log:
        remote = log._published.require()
        uploader = Mock()
        payloads = []
        uploader.upload.side_effect = lambda source, destination: payloads.append(
            (source.read_bytes(), destination)
        )
        remote._uploader = uploader
        remote.publish_pointer()
        assert len(payloads) == 1
        assert remote.metadata_location.endswith(
            payloads[0][0].decode() + ".metadata.json"
        )
        assert payloads[0][1].endswith("/metadata/version-hint.text")


def test_upload_concurrency_bound():
    LogConfig(upload_concurrency=32).validate_upload()
    with pytest.raises(
        ValueError, match="upload_concurrency must be an integer between 1 and 32: 33"
    ):
        LogConfig(upload_concurrency=33).validate_upload()


def test_hint_temp_failure_is_reported(tmp_path, monkeypatch, caplog):
    with litelink.new(
        tmp_path, "hint", schema=pa.schema([("value", pa.int64())])
    ) as log:
        remote = log._published.require()
        before = remote.metadata_location
        monkeypatch.setattr(
            "litelink._upload.tempfile.NamedTemporaryFile",
            Mock(side_effect=PermissionError("scratch denied")),
        )
        remote.publish_pointer()
        assert remote.metadata_location == before
        assert "Could not publish version hint" in caplog.text
        assert "version-hint.text" in caplog.text
        assert "scratch denied" in caplog.text


@pytest.mark.filterwarnings("ignore:Unverified HTTPS request")
@pytest.mark.parametrize("existing", [False, True])
def test_https_cut_off_body_never_visible(tmp_path, existing):
    """Unlike HTTP pre-signing, HTTPS streams aws-chunked bytes before failure."""
    root = tmp_path / "tls-sink"
    root.mkdir()
    with Sink(root, tls=True) as sink:
        source = source_file(tmp_path, 12 * MIB)
        owner = uploader_for("s3://bucket", options(sink))
        assert isinstance(owner, S3Uploader)
        owner._client._endpoint.http_session._verify = False
        if existing:
            table(owner).put(source, "key")
            assert digest(sink.object) == digest(source)

        uploader = S3Uploader(
            s3_client(options(sink), retries={"max_attempts": 0}), LogConfig, BrokenOS()
        )
        uploader._client._endpoint.http_session._verify = False
        sink.received = 0
        with pytest.raises(ConnectionClosedError) as error:
            table(uploader).put(source, "key")

        assert "source read failed" in str(error.value.__context__)
        assert sink.rejected.wait(5), "sink must reject the interrupted request"
        assert sink.received > 0, "source failure must occur after bytes reach the wire"
        if existing:
            assert digest(sink.object) == digest(source)
        else:
            assert_absent(sink, uploader)
