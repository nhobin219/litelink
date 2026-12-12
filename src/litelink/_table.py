"""The staging and published tables, and the pyiceberg calls that reach them.

Everything that knows pyiceberg's shape lives here, so the rest of the library
deals in offsets, paths and offset ranges. Several methods exist only because
pyiceberg's own behaviour needed working around — each says which.
"""

from __future__ import annotations

import contextlib
import json
import logging
import random
import shutil
import sqlite3
import threading
import time
import uuid
import weakref
from collections import OrderedDict
from dataclasses import dataclass
from functools import lru_cache
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple, Protocol

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import FileSelector, FileSystem, FileType
from pyiceberg.catalog import METADATA_LOCATION, Catalog
from pyiceberg.catalog.sql import IcebergTables, SqlCatalog
from pyiceberg.conversions import from_bytes
from pyiceberg.exceptions import (
    CommitFailedException,
    NoSuchTableError,
    ValidationException,
)
from pyiceberg.io import load_file_io
from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO, schema_to_pyarrow
from pyiceberg.serializers import FromInputFile
from pyiceberg.table import StaticTable
from pyiceberg.table import Table as IcebergTable
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import EMPTY_DICT

from litelink._arrow import _absent, _cast_to
from litelink._fs import fsync
from litelink._predicates import offset_below, offset_in
from litelink._s3 import S3Options
from litelink._statistics import TierStatistics, rollup
from litelink._upload import Uploader, upload_bytes

if TYPE_CHECKING:
    from collections.abc import (
        Callable,
        Collection,
        Iterable,
        Iterator,
        Mapping,
        Sequence,
    )
    from datetime import datetime

    from pyiceberg.io import FileIO, InputStream
    from pyiceberg.manifest import DataFile as IcebergDataFile
    from pyiceberg.schema import Schema
    from pyiceberg.table import Table, Transaction
    from pyiceberg.table.metadata import TableMetadata
    from pyiceberg.table.snapshots import Snapshot
    from pyiceberg.typedef import Properties

    from litelink._layout import Layout

# Bounded: a commit that keeps losing is contention worth surfacing, not
# something to retry forever behind a caller's back.
# Eight, not five. Every loser of a CAS reloads and re-commits, so under real
# contention — a writer sealing while two maintainers commit disjoint ranges —
# five immediate attempts were exhausted in a 45 s run. The cost of an extra
# attempt is one reload; the cost of exhausting them is a pass that did its
# whole rewrite and threw the result away.
#
# Forty, not eight, because this loop is the only retry (pyiceberg's is off,
# `commit.retry.num-retries` in `METADATA_PROPERTIES`). Forty is the number of
# commits eight of these would make around pyiceberg's five, with about 14 s of
# expected waiting, where eight alone wait about 1.3 s. Measured in one
# session, a maintainer cycling swap, eviction, property commit and expiry
# beside a sealer committing back to back (~8 commits a second): with pyiceberg
# retrying inside eight attempts here, every maintenance commit landed after
# ~35 lost races; with it off and eight here, 5-6 swaps and evictions in 20 s
# exhausted them; with forty, none did. At a seal every 100 ms or slower, eight
# never run out either. The whole loop can outlast a claim's 30 s TTL, since it
# does not renew one; SPEC §4a gives the worst case and what still holds.
_COMMIT_ATTEMPTS = 40
# The first backoff ceiling, doubling per attempt. Small enough that an
# uncontended retry is imperceptible, and by the last attempt wide enough that
# several committers land on different milliseconds.
_COMMIT_BACKOFF_MS = 20
# And the ceiling stops doubling here, pyiceberg's longest wait in its four
# retries, so forty attempts wait about as long as eight around pyiceberg's
# five would (13.8 s expected, 27.7 s at most: 20 + 40 + ... + 640 ms, then
# 33 waits of up to 800) rather than 20 ms x 2**39.
_COMMIT_BACKOFF_CAP_MS = 800

# Iceberg keeps every metadata.json ever written unless told otherwise, which on
# a stream that seals every few minutes is a file per seal, forever. The first
# two bound it to the current version plus a few for rollback. Manifests are
# NOT covered — see `expire_snapshots`.
METADATA_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "10",
    # Each commit otherwise writes its own manifest, and litelink commits one
    # file per seal — so a table of N data files becomes N manifest avro files,
    # and deriving the tier boundary means opening every one of them. Measured
    # at 60 files: 60 manifests and a 45 ms boundary read, against 1 manifest
    # and 2.3 ms with merging on.
    #
    # It is not a trade against write cost, which is what makes the choice easy.
    # Accumulated manifests slow every later commit too, since each rewrites a
    # manifest list naming all of them: the same 60 seals ran at a 110 ms median
    # unmerged and 65 ms merged.
    #
    # min-count 2 merges on essentially every commit, which is as close as this
    # property gets to the one manifest a stream actually wants. Iceberg's
    # default is 100 — sized for batch jobs, and hours of accumulation for a
    # stream that seals every few minutes.
    "commit.manifest-merge.enabled": "true",
    "commit.manifest.min-count-to-merge": "2",
    # But one manifest per table means a merge rewrites every live entry, and
    # a seal decodes and re-writes all of them: ~600 B of Avro and several KB
    # of Python objects per data file. A streamcast seal role at ~7,400 staging
    # files was OOM-killed at its 512 MiB limit this way (streamcast#295).
    # Measured on a 27-column table of 7,400 17 KiB files, a fresh process
    # sealing five times peaks at 439 MiB with one 4.3 MiB manifest, and at
    # 230 MiB once the table is in 1 MiB bins (192 MiB at 8,000 files once the
    # duplicate-file check walks one bin at a time too, `LogTable._add_files`).
    #
    # 1 MiB bounds the rewrite: pyiceberg packs bins from the oldest manifest
    # with a lookback of one, so a full manifest is a bin of its own and is
    # never rewritten, and a commit rewrites only the newest bin, about 1,700
    # entries of that table. A bin closes once it is within one new manifest
    # (its Avro header, a few KB) of the target. The cost is one more manifest
    # per bin rather than one per table, which every planner and walk opens; a
    # table under one bin has one, as before. pyiceberg's 8 MiB default bounds it too, but only at
    # ~13,000 files of that table, past where the seal role already died.
    #
    # min-count 2 stays: it is what merges the new one-entry manifest into the
    # newest bin on every commit. Raising it lets small manifests pile up
    # between merges, which is the 60-manifest cost above, and the target
    # alone already bounds what a merge rewrites.
    #
    # pyiceberg (0.12) reads the target from the table, not from this dict, so
    # an older litelink writer commits within it too once a writer of this one
    # has added it (`ensure_metadata_properties`). A manifest written before then
    # is larger than a bin and stays whole until compaction or eviction
    # rewrites it, and a seal still decodes it in full for the span and the
    # rollup: 339 MiB at 7,400 files in that state.
    "commit.manifest.target-size-bytes": "1048576",
    # pyiceberg's own retry off, so `LogTable._commit` owns every retry (#247).
    # pyiceberg 0.12 retries a commit that lost the pointer's compare-and-swap
    # up to four times by default (`Transaction.commit_transaction`), whenever
    # the transaction has a snapshot producer: every `register`,
    # `replace_range` and `evict_below`. It rebuilds the snapshot onto the new
    # head without calling back into litelink, so none of `register`'s checks
    # (coverage, straddle, duplicate file) runs again. Two owners registering
    # different files for one range then both land, and the range is served
    # twice: §4's files cover non-overlapping ranges, and nothing repairs two
    # that overlap. `_commit`'s retry reloads and re-runs the whole operation,
    # checks included, which is what makes a lost race harmless.
    #
    # Not a smaller number: any pyiceberg retry of an append skips the checks.
    # The deletes lose the validation pyiceberg's retry runs, and
    # `LogTable._range_unchanged` runs it on each attempt instead.
    #
    # Read from the table on each commit (`self._table.metadata.properties`),
    # never from this dict, and 0 makes the loop one attempt that raises
    # `CommitFailedException`. So it binds every pyiceberg 0.12 writer of the
    # table once a writer of this version has added it, older litelink writers
    # included (`ensure_metadata_properties`), and they keep it, adding only
    # properties they know. Measured on 0.15.1 to 0.15.3: their `_commit`
    # re-runs `register`'s checks, so their register race lands one file where
    # pyiceberg's retry lands both, but their deletes have no per-attempt
    # check, so a swap or eviction that lost to a change in its range replays
    # rather than raising. That needs a lapsed claim, and serves no row twice,
    # but costs one of three things: evicted rows kept in staging; a merged
    # file removed that nothing queues; or, for a swap replaying over a merged
    # file that partly overlaps its range, that file rewritten copy-on-write at
    # a path no SQLite row named first (I2) and the overlapping merge removed
    # unqueued. A rollback to 0.15.3 leaves the property on every table, so
    # those writers then go without delete validation until it is removed by
    # hand (SPEC §4a says why one release, not two).
    "commit.retry.num-retries": "0",
}


@dataclass(frozen=True, slots=True)
class DataFile:
    """One Iceberg data file, as the maintenance passes need to see it."""

    path: str
    size: int
    rows: int
    # The offsets it holds, `[start, end)` like every range in litelink.
    start: int
    end: int


# The FileIOs this process has built, by the properties and scheme they were
# built for. Bounded, because explicit credentials that rotate make new keys;
# _SinglePutFileIO avoids the filesystem-cache cycle, so eviction releases
# unreferenced clients without waiting for cyclic collection.
_FILE_IOS: OrderedDict[tuple[tuple[tuple[str, str], ...], str], FileIO] = OrderedDict()
_FILE_IOS_LIMIT = 64
_FILE_IOS_LOCK = threading.Lock()


def shared_file_io(properties: Mapping[str, str], location: str | None) -> FileIO:
    """The process's one FileIO for `properties` and `location`'s scheme (#137).

    pyiceberg builds a new FileIO on every `load_table` and every commit, and
    each brings its own `S3FileSystem` — credentials, client, connection pool.
    Upstream `PyArrowFileIO` also sits in a reference cycle (`fs_by_scheme` is an
    `lru_cache` of a bound method), so reference counting never frees one: its
    connections close only when the cycle collector runs. Python 3.14's
    collector is incremental and falls behind a reader that reloads every few
    milliseconds — measured, 1,013 open S3 connections against 53 on 3.13, until
    the object store ran out of file descriptors.

    Shared instead: every load and commit with the same properties reuses one
    FileIO, and so one connection pool. The scheme is part of the key because
    pyiceberg picks the implementation from it. Safe to share across threads:
    pyarrow's filesystems are thread-safe, and a FileIO holds nothing else.
    Our Arrow FileIO also breaks that cycle so the entry bound releases
    evicted clients even when cyclic collection has not run.
    """
    scheme = location.partition("://")[0] if location and "://" in location else ""
    key = (tuple(sorted(properties.items())), scheme)
    with _FILE_IOS_LOCK:
        io = _FILE_IOS.get(key)
        if io is not None:
            _FILE_IOS.move_to_end(key)
            return io

        io = load_file_io(dict(properties), location)
        if type(io) is PyArrowFileIO:
            io = _SinglePutFileIO(dict(properties))

        _FILE_IOS[key] = io
        while len(_FILE_IOS) > _FILE_IOS_LIMIT:
            _FILE_IOS.popitem(last=False)

        return io


# What the immutable-object cache may hold, per process (#184): about two
# hundred manifests of the several hundred KB a busy log's run to. Bounded by
# bytes, so a log whose manifests grow costs the same memory, not more; an
# object above a quarter of it is not cached, so one large manifest cannot
# evict everything else.
IMMUTABLE_CACHE_BYTES = 64 * 1024 * 1024


class _ImmutableObjects:
    """Bytes of immutable metadata objects read from object storage, by the
    credentials that read them and the location, least recently used evicted
    first.

    **Scoped by credentials.** Keyed by location alone, a FileIO whose
    credentials cannot read an object would be served the bytes another one
    fetched — an open with a revoked or wrong key succeeding, which the
    published table's open relies on failing. So each entry belongs to the
    FileIO properties that fetched it, and one budget bounds them all.

    Never stale, so there is nothing to invalidate. Every manifest, manifest
    list and `metadata.json` is written once under a name no write reuses —
    pyiceberg names them by UUID — so a location means the same bytes for as
    long as it exists. `version-hint.text`, the one metadata object rewritten
    in place, is not among them.
    """

    def __init__(self, budget: int) -> None:
        self._budget = budget
        self._held: OrderedDict[tuple[object, str], bytes] = OrderedDict()
        self._size = 0
        self._lock = threading.Lock()

    def get(self, scope: object, location: str) -> bytes | None:
        key = (scope, location)
        with self._lock:
            data = self._held.get(key)
            if data is not None:
                self._held.move_to_end(key)

            return data

    def put(self, scope: object, location: str, data: bytes) -> None:
        if len(data) > self._budget // 4:
            return

        key = (scope, location)
        with self._lock:
            if key in self._held:
                return

            self._held[key] = data
            self._size += len(data)
            while self._size > self._budget:
                _, evicted = self._held.popitem(last=False)
                self._size -= len(evicted)

    def clear(self) -> None:
        with self._lock:
            self._held.clear()
            self._size = 0


_IMMUTABLE = _ImmutableObjects(IMMUTABLE_CACHE_BYTES)


def _immutable(location: str) -> bool:
    """Whether `location` is a metadata object no write ever replaces, on
    object storage. Local files are not cached: reading one again costs no
    request, and the page cache already holds it."""
    scheme = location.partition("://")[0] if "://" in location else ""
    if scheme in ("", "file"):
        return False

    name = location.rpartition("/")[2]

    return name.endswith(".avro") or name.endswith(".metadata.json")


class _CachedFile(PyArrowFile):
    """A `PyArrowFile` read through `_IMMUTABLE`: fetched once per process and
    set of credentials while it stays in the cache, then served from memory."""

    def __init__(
        self, location: str, path: str, fs: FileSystem, buffer_size: int, scope: object
    ) -> None:
        super().__init__(location, path, fs, buffer_size)
        self._scope = scope

    def _data(self) -> bytes:
        data = _IMMUTABLE.get(self._scope, self.location)
        if data is None:
            with super().open() as stream:
                data = stream.read()

            _IMMUTABLE.put(self._scope, self.location, data)

        return data

    def __len__(self) -> int:
        return len(self._data())

    def exists(self) -> bool:
        cached = _IMMUTABLE.get(self._scope, self.location) is not None
        return cached or super().exists()

    def open(self, seekable: bool = True) -> InputStream:  # noqa: ARG002
        # A BytesIO is an InputStream in all but the name of one `__exit__`
        # parameter, which only a keyword call could tell apart.
        return BytesIO(self._data())  # ty: ignore[invalid-return-type]


class _SinglePutFileIO(PyArrowFileIO):
    """`PyArrowFileIO`, writing an object smaller than a part to S3 in one
    request rather than three (#171).

    pyarrow's S3 output stream opens a multipart upload as soon as it opens —
    `CreateMultipartUpload`, then `UploadPart`, then `CompleteMultipartUpload`,
    each a billed write — even for `version-hint.text`, whose whole content is
    a version number. Measured against rustfs: a 5-byte write was those three
    requests. With `allow_delayed_open` the stream buffers until it holds a
    part's worth: a smaller object goes up as one `PutObject`, a larger one as
    the multipart upload it was. Every object a commit writes — `metadata.json`,
    the manifest list, its manifests, the hint — and every seal a flushed
    publish pushes is under a part, so this is most of a log's writes.

    pyiceberg offers no property for it, so the filesystem it builds is rebuilt
    from its own options with the one changed. The option is pyarrow 21's,
    hence litelink's floor there.
    """

    def __init__(self, properties: Properties = EMPTY_DICT) -> None:
        super().__init__(properties)
        # A cached bound method owns this FileIO, which owns the cache. A
        # weak reference keeps the same per-instance filesystem reuse without
        # retaining evicted clients until the cycle collector catches up.
        owner = weakref.ref(self)

        def initialize(scheme: str, netloc: str | None = None) -> FileSystem:
            io = owner()
            if io is None:
                raise ReferenceError("FileIO has been released")

            return io._initialize_fs(scheme, netloc)

        self.fs_by_scheme = lru_cache(initialize)

    def _initialize_s3_fs(self, netloc: str | None) -> FileSystem:
        built = super()._initialize_s3_fs(netloc)
        rebuild, (options,) = built.__reduce__()
        if options.get("allow_delayed_open"):
            return built

        return rebuild({**options, "allow_delayed_open": True})

    def new_input(self, location: str) -> PyArrowFile:
        """Read immutable metadata on object storage through the process's
        cache (#184).

        A maintainer re-reads the same manifests tick after tick — span, file
        lists and statistics each walk them, and pyiceberg's merging commit
        reads the manifest the last commit wrote — and on S3 each read is a
        GET of several hundred KB. Measured on a log publishing every tick:
        five manifest reads a tick for two new manifests.
        """
        source = super().new_input(location)
        if not _immutable(location):
            return source

        return _CachedFile(
            location,
            source._path,
            source._filesystem,
            source._buffer_size,
            # The credentials and endpoint this FileIO reads with: what
            # `shared_file_io` keys it by, and what scopes its entries.
            tuple(sorted(self.properties.items())),
        )


class _Catalog(SqlCatalog):
    """`SqlCatalog`, loading and committing through `shared_file_io`.

    Two overrides, because a load builds two FileIOs: one to read the metadata
    file, which `SqlCatalog` gets from `load_file_io` directly, and the table's
    own, from `_load_file_io`. `_convert_orm_to_iceberg` is pyiceberg 0.12's
    body with only that first call changed; the FileIO-count test in
    `test_publish` fails if an upgrade routes around either.

    A third, `_write_metadata`, makes a local metadata file durable before the
    catalog names it (#198).
    """

    def _load_file_io(
        self, properties: Properties = EMPTY_DICT, location: str | None = None
    ) -> FileIO:
        # litelink's own table properties say nothing to a FileIO, and some
        # change with every push (`ISSUED_PROPERTY`): left in the key, each
        # push would build a new FileIO, which is the leak this prevents.
        relevant = {
            k: v for k, v in properties.items() if not k.startswith("litelink.")
        }
        return shared_file_io({**self.properties, **relevant}, location)

    def _convert_orm_to_iceberg(self, orm_table: IcebergTables) -> Table:
        if not (metadata_location := orm_table.metadata_location):
            msg = f"Table property {METADATA_LOCATION} is missing"
            raise NoSuchTableError(msg)

        if not (table_namespace := orm_table.table_namespace):
            msg = f"Table property {IcebergTables.table_namespace} is missing"
            raise NoSuchTableError(msg)

        if not (table_name := orm_table.table_name):
            msg = f"Table property {IcebergTables.table_name} is missing"
            raise NoSuchTableError(msg)

        io = shared_file_io(self.properties, metadata_location)
        metadata = FromInputFile.table_metadata(io.new_input(metadata_location))
        return IcebergTable(
            identifier=Catalog.identifier_to_tuple(table_namespace) + (table_name,),
            metadata=metadata,
            metadata_location=metadata_location,
            io=self._load_file_io(metadata.properties, metadata_location),
            catalog=self,
        )

    @staticmethod
    def _write_metadata(
        metadata: TableMetadata, io: FileIO, metadata_path: str
    ) -> None:
        """Write the table's metadata JSON and, on a local filesystem, make it
        durable BEFORE the catalog is pointed at it.

        pyiceberg writes the JSON through the FileIO and commits the SQL row
        straight after. On an object store a finished PUT is durable, so that
        order is safe there, and it is all Iceberg was built for. On the local
        filesystem the staging table lives on, the file's bytes sit in the
        page cache while SQLite fsyncs the pointer -- so a power loss or a
        hard reset inside the filesystem's commit window keeps the pointer and
        drops the contents: a catalog naming an EMPTY metadata file, and a log
        that cannot be opened (#198; found on a broker whose VM was reset
        mid-commit). I1 already orders data files and manifests this way
        (`_fs.fsync`, file and directory); the metadata JSON is the one commit
        artefact pyiceberg writes rather than litelink, and the one it missed.
        """
        SqlCatalog._write_metadata(metadata, io, metadata_path)
        if (local := _local_path(metadata_path)) is not None:
            fsync(local)


def _local_path(location: str) -> Path | None:
    """The path a `file://` or bare location names on this machine; None for a
    remote one, whose store makes its own durability promise."""
    scheme, separator, rest = location.partition("://")
    if not separator:
        return Path(location)

    return Path(rest) if scheme == "file" else None


# The catalog names each `SqlCatalog` is built with, and the key its rows are
# stored under in `iceberg_tables`. Spelled once, so a raw read of that table
# and the catalog cannot disagree about which rows are ours — and always through
# `catalog_name`, which keeps a log written before #98 on the names it stored.
PUBLISHED_CATALOG = "published"
STAGING_CATALOG = "staging"
_LEGACY_CATALOG = {PUBLISHED_CATALOG: "archive", STAGING_CATALOG: "local"}


def catalog_name(database: Path, name: str) -> str:
    """`name`, or its pre-#98 spelling if that is what `database` holds.

    An old log's catalog keys its rows `archive` and `local`, and a catalog
    built under another name sees none of them. Asked of the file rather than
    renamed in it: the catalogs are replicated, and a sidecar mid-replication
    is a poor moment to rewrite one.
    """
    legacy = _LEGACY_CATALOG[name]
    if not database.exists():
        return name

    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        names = {
            str(row[0])
            for row in connection.execute(
                "SELECT DISTINCT catalog_name FROM iceberg_tables"
            ).fetchall()
        }
    except sqlite3.Error:
        return name
    finally:
        connection.close()

    return legacy if legacy in names and name not in names else name


class PublishedCatalog(Protocol):
    @property
    def name(self) -> str: ...
    def catalog(self, warehouse: str, properties: Mapping[str, str]) -> _Catalog: ...
    def recorded_location(self, table_id: str) -> str | None: ...


class SqlitePublishedCatalog:
    """The file-backed published catalog, including its legacy names."""

    def __init__(self, layout: Layout) -> None:
        self._layout = layout

    @property
    def name(self) -> str:
        return catalog_name(self._layout.published_db, PUBLISHED_CATALOG)

    def catalog(self, warehouse: str, properties: Mapping[str, str]) -> _Catalog:
        return _Catalog(
            self.name,
            uri=self._layout.published_catalog_uri,
            warehouse=warehouse,
            **properties,
        )

    def recorded_location(self, table_id: str) -> str | None:
        return _recorded_location(self._layout, table_id=table_id)


class PublishedAbsent(LookupError):
    """No published table exists at the prefix yet.

    Distinct from a mismatch, because the two want opposite handling: absent is
    the ordinary state of a log whose first publish has not run, and a reader
    simply leaves that leg out of the union. A mismatch means the catalog names
    somewhere the log is not pointed, which no reader should quietly work
    around.
    """


def _recorded_location(layout: Layout, *, table_id: str | None = None) -> str | None:
    """Where the published table's catalog entry says its metadata is, without
    a read.

    Straight out of the catalog's own SQLite file, because the question — does
    this entry belong to the prefix being opened? — has to be answerable when
    the bucket it names is unreachable. `load_table` would fetch the metadata
    to tell us, and that fetch is exactly the one that can fail for reasons
    other than "there is no table".

    None means there is definitely no entry — the catalog was readable and had
    no row. Callers distinguish that from "cannot tell", so the two must not be
    conflated: the empty string is used below as a third value meaning "carry on
    and let pyiceberg decide". `LookupError` means the question could not be
    answered, which is NOT the same thing: answering None there sends the caller
    down the create path against an entry that still exists, and every open of
    that log then fails on a unique constraint. A log nobody can open, from a
    query that was only ever an optimisation.

    The schema is pyiceberg's, not ours: table `iceberg_tables`, keyed by
    catalog name, namespace and table name. Verified against a real catalog
    rather than assumed. If a future version changes it, the query fails, the
    caller falls back to loading, and pyiceberg answers for itself — slower and
    correct, instead of fast and destructive.
    """
    if not layout.published_db.exists():
        return None

    namespace, _, name = (layout.table_id if table_id is None else table_id).rpartition(
        "."
    )
    connection = sqlite3.connect(f"file:{layout.published_db}?mode=ro", uri=True)
    try:
        row = connection.execute(
            "SELECT metadata_location FROM iceberg_tables"
            " WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?",
            (catalog_name(layout.published_db, PUBLISHED_CATALOG), namespace, name),
        ).fetchone()
    except sqlite3.Error as exc:
        msg = f"cannot read the published catalog's own table: {exc}"
        raise LookupError(msg) from exc
    finally:
        connection.close()

    return None if row is None or row[0] is None else str(row[0])


# Where a published table says which of its metadata JSONs is current, written
# beside them at every commit. `SqlCatalog` keeps that pointer in the catalog
# rather than in the warehouse (§7), so without this the local `published.db` is
# the ONLY thing that names the published table's current metadata — and
# `open_published` says what that costs: a re-point drops the row, and "a drop
# that is not followed by a create destroys the only record of where the
# PREVIOUS published table's metadata is."
#
# The name is the one DuckDB's iceberg extension looks for, so a reader can
# scan the directory rather than being handed a pointer:
#
#     iceberg_scan(dir, version_name_format = '%s%s.metadata.json')
#
# **That parameter is needed, and it is the cost of not copying anything.**
# DuckDB's default format is `v%s%s.metadata.json`, the Hadoop convention, and
# pyiceberg names its metadata `00003-<uuid>.metadata.json` — so the hint holds
# that stem and the format has to stop prepending a `v`. Both spellings were
# verified against duckdb 1.5.5.
#
# **Rejected: the Hadoop convention, by copying.** Writing the metadata a
# second time as `v3.metadata.json` and putting `3` in the hint reads with
# DuckDB's defaults and with anything else expecting a Hadoop table — verified
# too. It also adds an object per commit that nothing collects: deleting the
# previous one races a reader between its hint read and its metadata read,
# which is the race `pending_delete` exists to avoid for snapshots and would
# have to be extended to cover. Growth with no collector, or a new class of
# deletion to sequence — against one parameter in one documented query.
VERSION_HINT = "version-hint.text"


def _hint_for(metadata_location: str) -> tuple[str, str]:
    """Where the hint goes for a metadata pointer, and what it should say."""
    directory, _, name = metadata_location.rpartition("/")

    return f"{directory}/{VERSION_HINT}", name.removesuffix(".metadata.json")


def _published_location(io: FileIO, layout: Layout, prefix: str) -> str | None:
    """What the published table at `prefix` says its current metadata is, or
    None.

    Read from the bucket, which is the point: it answers for a published table
    this log has no catalog row for. The directory is reconstructed from the layout
    — `{prefix}/{name}/metadata` — rather than from a table handle, because
    there is no handle yet; that is the situation.

    It must be reconstructed the SAME way `create_table` is told to lay the
    published table out. It once was not: this rebuilt pyiceberg's default
    `{prefix}/{namespace}/{name}/metadata` while the table location had been
    set explicitly to `{prefix}/{name}`, so `publish_pointer` — which derives
    its path from the live metadata location — wrote the hint to one place and
    this looked for it in another. Every write was correct and every read said
    ABSENT, which is the one answer that makes the caller create an empty table
    over a live published table.

    **None means ABSENT, never "could not tell".** An earlier version swallowed
    every failure into None, and the caller reads None as "nothing here yet,
    create one" — so one 503, one expired token, one throttled GET on this
    single object was indistinguishable from a virgin prefix, and the repair
    built an empty table over a live published table. Then `publish_pointer`
    republished the hint onto the empty lineage, destroying the last pointer to
    the real one; after a re-point has dropped the catalog row, that hint is
    all there is. The sibling `load_table` branch refuses exactly this, in
    those words.

    So a read that fails RAISES. Callers that would rather carry on — a guard
    that must not fail closed on a bad minute in object storage — catch it
    themselves and say so.
    """
    directory = f"{layout.published_table_location(prefix)}/metadata"
    source = io.new_input(f"{directory}/{VERSION_HINT}")
    if not source.exists():
        return None

    version = source.open().read().decode().strip()

    return f"{directory}/{version}.metadata.json" if version else None


def forget_published_entry(layout: Layout) -> bool:
    """Drop the published table's catalog row, so the next open must ADOPT.

    For a restore: a row that survived onto this machine describes a published
    table as it was when the replica was taken, and `open_published` reads
    `version-hint.text` only when there is no row. A stale row therefore wins
    over the bucket's own pointer, silently and in the losing direction.

    Returns whether a row was there. Touches the table `SqlCatalog` owns
    directly rather than through pyiceberg, because constructing a catalog to
    drop one row would create the catalog's own tables as a side effect — and
    on a fresh restore there is no `published.db` at all, which is the ordinary
    case and must stay a no-op.
    """
    if not layout.published_db.exists():
        return False

    namespace, _, name = layout.table_id.rpartition(".")
    connection = sqlite3.connect(layout.published_db)
    try:
        cursor = connection.execute(
            "DELETE FROM iceberg_tables"
            " WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?",
            (catalog_name(layout.published_db, PUBLISHED_CATALOG), namespace, name),
        )
        connection.commit()
    except sqlite3.Error:
        # No such table means no entry, which is what this wanted anyway.
        return False
    finally:
        connection.close()

    return bool(cursor.rowcount)


def published_span(
    layout: Layout, prefix: str, options: S3Options
) -> tuple[int, int] | None:
    """`[start, end)` of the published table at `prefix`, read from the bucket
    alone.

    Answers "what does that published table hold" WITHOUT touching
    `published.db`, which is what makes it usable as a pre-flight check. The
    catalog row is keyed by table id, so while a log is pointed at one
    published table the row names that one — `open_published` on a different
    prefix therefore either raises on the boundary check or, with
    `repair=True`, drops the row as a side effect of a read.

    Two objects instead: the version hint, then the metadata it names. `None`
    when the published table has no hint, which covers both "nothing has been
    pushed there" and "it is not a litelink published table". A hint that
    cannot be READ raises instead, because `_published_location` no longer conflates the
    two — the caller decides whether a bad minute in object storage is fatal,
    and `_refuse_published_ahead` treats it as "cannot tell" and passes.
    """
    io = shared_file_io(options.resolved().catalog_properties(), prefix)
    location = _published_location(io, layout, prefix)
    if location is None:
        return None

    table = StaticTable.from_metadata(location, options.resolved().catalog_properties())

    return LogTable(None, layout, table, prefix).span()  # ty: ignore


# The published table property `retire()` sets: JSON `{"through": …, "at": …}`.
RETIRED_PROPERTY = "litelink.retired"


def published_retired(
    layout: Layout, prefix: str, options: S3Options
) -> dict[str, object] | None:
    """The retirement the published table at `prefix` records, read from the
    bucket alone.

    Like `published_span`: the version hint, then the metadata it names,
    with no catalog involved — so `restore` can ask before it builds anything.
    None when the published table has no hint or records no retirement.
    """
    io = shared_file_io(options.resolved().catalog_properties(), prefix)
    location = _published_location(io, layout, prefix)
    if location is None:
        return None

    table = StaticTable.from_metadata(location, options.resolved().catalog_properties())
    raw = table.properties.get(RETIRED_PROPERTY)

    return None if raw is None else json.loads(raw)


def published_columns(
    layout: Layout, prefix: str, options: S3Options
) -> tuple[str, ...] | None:
    """The column names of the published table at `prefix`, read from the
    bucket alone.

    The sibling of `published_span` and for the same reason: a pre-flight
    check has to ask about a published table this log is not pointed at yet,
    and `open_published` on a different prefix either raises on the boundary
    check or drops a catalog row as a side effect.

    `None` when the published table has no version hint, which covers both
    "nothing has been pushed there" and "not a litelink published table" —
    neither of which the caller can conclude anything from.
    """
    io = shared_file_io(options.resolved().catalog_properties(), prefix)
    location = _published_location(io, layout, prefix)
    if location is None:
        return None

    table = StaticTable.from_metadata(location, options.resolved().catalog_properties())

    return tuple(field.name for field in table.schema().fields)


# The log's own shape, carried on its published table so a restore with no
# WAL replica can rebuild the log exactly (#144). Iceberg has one string type
# and one binary type and keeps no Arrow field metadata, so its schema alone
# cannot say what the log declared: `SCHEMA_PROPERTY` is the declared Arrow
# schema as hex IPC, exactly as `buffer.db` stores it, and `SORT_PROPERTY`
# the `sort_by` as JSON.
SCHEMA_PROPERTY = "litelink.arrow_schema"
SORT_PROPERTY = "litelink.sort_by"

# The highest offset the log had issued when it last published, set by every
# push in the commit that registers it. The published table's end trails what
# the log issued by everything it had buffered, sealed or loaded and not yet
# published; a restore with no WAL replica starts above this, not only above
# the end, or it would hand those offsets to different rows (#144).
ISSUED_PROPERTY = "litelink.issued_through"


def published_issued_through(
    layout: Layout, prefix: str, options: S3Options
) -> int | None:
    """`ISSUED_PROPERTY` of the published table at `prefix`, or None when it
    has none — no table, or one only an older version published."""
    io = shared_file_io(options.resolved().catalog_properties(), prefix)
    location = _published_location(io, layout, prefix)
    if location is None:
        return None

    table = StaticTable.from_metadata(location, options.resolved().catalog_properties())
    raw = table.properties.get(ISSUED_PROPERTY)

    return None if raw is None else int(raw)


class PublishedShape(NamedTuple):
    """What a published table records about its log's shape.

    `schema` and `sort_by` are the stamped originals — the declared Arrow
    schema and `sort_by` exactly — or None for a table no 0.10+ publish has
    stamped. `iceberg` and `declared_sort` are what Iceberg itself records:
    the table's schema as Arrow with `large_*` types narrowed and no metadata,
    and its declared sort order. Those are not the log's shape: Iceberg has
    one string type and one binary type and keeps no Arrow field metadata, so
    they are only what a caller's shape can be checked against.
    """

    schema: pa.Schema | None
    sort_by: tuple[str, ...] | None
    iceberg: pa.Schema
    declared_sort: tuple[str, ...]


def published_shape(
    layout: Layout, prefix: str, options: S3Options
) -> PublishedShape | None:
    """What the published table at `prefix` records about its log's shape,
    read from the bucket alone — or None when there is no table."""

    io = shared_file_io(options.resolved().catalog_properties(), prefix)
    location = _published_location(io, layout, prefix)
    if location is None:
        return None

    table = StaticTable.from_metadata(location, options.resolved().catalog_properties())
    raw_schema = table.properties.get(SCHEMA_PROPERTY)
    raw_sort = table.properties.get(SORT_PROPERTY)
    converted = schema_to_pyarrow(table.schema(), include_field_ids=False)
    iceberg_schema = table.schema()

    return PublishedShape(
        schema=(
            None
            if raw_schema is None
            else pa.ipc.read_schema(pa.py_buffer(bytes.fromhex(raw_schema)))
        ),
        sort_by=None if raw_sort is None else tuple(json.loads(raw_sort)),
        iceberg=pa.schema(
            [narrow(field) for field in converted if field.name != OFFSET_COLUMN]
        ),
        declared_sort=tuple(
            iceberg_schema.find_column_name(sort_field.source_id) or ""
            for sort_field in table.sort_order().fields
        ),
    )


OFFSET_COLUMN = "litelink_offset"


def narrow(field: pa.Field) -> pa.Field:
    """`field` with pyiceberg's `large_*` Arrow types narrowed to the plain
    ones, recursively, and no metadata."""

    def narrow_type(kind: pa.DataType) -> pa.DataType:
        if pa.types.is_large_string(kind):
            return pa.string()

        if pa.types.is_large_binary(kind):
            return pa.binary()

        if pa.types.is_large_list(kind) or pa.types.is_list(kind):
            return pa.list_(narrow(kind.value_field))

        if pa.types.is_map(kind):
            return pa.map_(narrow(kind.key_field), narrow(kind.item_field))

        if pa.types.is_struct(kind):
            return pa.struct([narrow(kind.field(i)) for i in range(kind.num_fields)])

        return kind

    return pa.field(field.name, narrow_type(field.type), nullable=field.nullable)


class LogTable:
    """One of a log's Iceberg tables: the staging table, or — through
    `open_published` — the published one.

    Holds a pyiceberg `Table`, which is a snapshot-in-time view, and reloads it
    whenever the current state matters. §7 is explicit that a cached pointer
    silently serves a stale snapshot.
    """

    def __init__(
        self,
        catalog: SqlCatalog,
        layout: Layout,
        table: Table,
        warehouse: str | None = None,
        uploader: Uploader | None = None,
    ) -> None:
        """Take the loaded table. `create` and `load` are what load it.

        Assigning only, so that a caller holding a `Table` from anywhere — a
        fixture, a different catalog — can build one of these around it.
        """
        self._uploader = uploader
        self._catalog = catalog
        self._layout = layout
        # Guards the handle below and the caches keyed off it — NOT the work
        # done with them. A compaction reads files, writes Parquet and commits;
        # only the commit and the cache reads belong in here. Holding it across
        # the whole pass is what made a read wait 21.5 s behind one.
        #
        # Safe to hold so briefly because a pyiceberg table is an immutable
        # view of one snapshot: a caller that took the handle keeps working
        # against the snapshot it read, and `reload` only changes which
        # snapshot the NEXT caller sees.
        self._lock = threading.RLock()
        self._table = table
        # Where this table's files live. The staging table derives it from the
        # layout; the published table is told, because its prefix is the
        # caller's.
        self._warehouse = warehouse or layout.warehouse_uri
        # Which of the two this is. The PUBLISHED table writes a pointer to its
        # own metadata, because its catalog can be lost or pointed away from.
        # The staging table's catalog sits in the same directory as its warehouse —
        # lose one and you have lost the other, so a hint beside it would answer a
        # question nobody can be in a position to ask.
        self._is_published = warehouse is not None
        # Snapshot-derived facts, cached against the metadata pointer. See
        # `span`. The file count rides along because reading the manifests
        # produces it for free, and counting files any other way means
        # materialising every file's metadata.
        # Two caches, both keyed by the metadata pointer, because they come from
        # different depths of the metadata tree. Counts are summarised in the
        # manifest list; per-file bounds are only in the manifest entries, which
        # means opening each manifest.
        self._span_at: str | None = None
        self._span: tuple[int, int] | None = None
        self._counts_at: str | None = None
        # The staging entry walk, cached against the same pointer. Manifest MERGING
        # already collapses one manifest per commit into one for the table —
        # measured at 216 data files in a single manifest — but that is the
        # wrong axis: the cost is decoding one entry per data FILE, each
        # carrying per-column statistics, and merging cannot reduce their
        # number. Measured 14.4 ms at 216 files against 0.0 ms for the manifest
        # list, and an `advance` pass asks three times over.
        self._files_at: str | None = None
        self._files: list[DataFile] = []
        # Every column's rollup, for tier selection (#90), against the same
        # pointer — so the statistics a read decides on are the snapshot it
        # reads, and are computed once per commit rather than per query.
        self._statistics_at: str | None = None
        self._statistics: TierStatistics | None = None
        # Run after every commit that lands, on the table the writer holds —
        # which stores the new version's rollup for every other process (#90).
        # None on the published table and on a reader's.
        self.after_commit: Callable[[], None] | None = None
        self._file_count = 0
        self._record_count = 0

    @classmethod
    def create(
        cls, layout: Layout, schema: pa.Schema, sort_by: Sequence[str]
    ) -> LogTable:
        """Create the table and declare its sort order.

        TWO commits, not one: the catalog row lands first and the sort order
        after it. Nothing in this library reads that declaration back — `open`
        takes `sort_by` from `meta` (§4) — so it is there for anything reading
        the Iceberg table directly. `litelink.restore` cares about the split, since
        the first commit is what makes a root openable; see there.

        §4 wants the order declared as table metadata AND applied at write
        time. The declaration used to be what made `sort_by` recoverable by
        `open`; `meta` carries it now, because a failover rebuilds this table
        and has to be told what to declare.
        """
        catalog = cls._catalog_for(layout)
        catalog.create_namespace_if_not_exists(layout.table_id.split(".")[0])
        catalog.create_table(
            layout.table_id,
            schema=schema,
            location=layout.table_location,
            properties=METADATA_PROPERTIES,
        )

        table = cls(catalog, layout, catalog.load_table(layout.table_id))
        table.set_sort_order(sort_by)

        return table

    @classmethod
    def load(cls, layout: Layout, *, readonly: bool) -> LogTable:
        """Load an existing table. Raises if there is none."""
        catalog = cls._catalog_for(layout)
        table = cls(catalog, layout, catalog.load_table(layout.table_id))
        if not readonly:
            table.ensure_metadata_properties()

        return table

    @staticmethod
    def _catalog_for(layout: Layout) -> SqlCatalog:
        return _Catalog(
            catalog_name(layout.catalog_db, STAGING_CATALOG),
            uri=layout.catalog_uri,
            warehouse=layout.warehouse_uri,
        )

    @classmethod
    def open_published(
        cls,
        layout: Layout,
        prefix: str,
        options: S3Options,
        schema: pa.Schema,
        sort_by: Sequence[str] = (),
        *,
        published_catalog: PublishedCatalog,
        uploader: Uploader | None = None,
        repair: bool = False,
    ) -> LogTable:
        """The published table, created on first use (§5).

        Its catalog is a SQLite file beside the staging one and its warehouse
        is the published prefix — §2's two-catalog shape. Created lazily rather
        than at `litelink.new`, because a log has a published table long before
        anything is pushed to it, and creating a remote one costs a round trip
        a log that never publishes should not pay.

        The schema is the staging table's, so the two cannot drift: one declared
        shape, and the published table is the same rows later.

        The catalog entry is keyed by table id, not by warehouse, so an entry
        made for a DIFFERENT prefix would be found here and hand back a table
        whose metadata still lives in the old bucket. So it is checked against
        the prefix asked for, and replaced when it does not match.

        Checked HERE rather than dropped when the published table is re-pointed,
        which is what this did first. Re-pointing is three durable writes — the
        URI, the watermark, the catalog entry — and a crash between any two
        leaves them disagreeing; no ordering avoids it, because the damage
        differs in each direction. A check at open is a repair that runs every
        time, so a half-finished re-point corrects itself.

        It is also what keeps pointing away and back working. Dropping the
        entry eagerly meant pointing back at a published table that still held
        data built a fresh empty table over it, and rows already evicted from
        staging were then reachable from nowhere.

        Adopting a published table that holds data but has no entry here IS
        supported, and is what makes a re-point reversible. The published table
        names its own current metadata in `version-hint.text` beside it, written at
        every commit, so a prefix with no catalog row is registered from that
        rather than created empty over the top of it.

        **Only a repairing caller adopts.** `register_table` is a write to
        `published.db`, and a reader promised to make none — so a reader still
        gets `PublishedAbsent` here and sees the published table once a
        maintenance pass has adopted it. Same rule as the drop above, for the
        same reason.
        """
        # Asked BEFORE the catalog is constructed, because constructing one
        # creates its tables in `published.db` and registering the namespace
        # adds a row — writes, from a path that promised to make none. A reader
        # against a published table never published to should touch nothing at
        # all.
        boundary = prefix.rstrip("/") + "/"
        if not repair:
            try:
                known = published_catalog.recorded_location(layout.table_id)
            except LookupError:
                # Could not tell offline. Fall through and let pyiceberg
                # answer, accepting the local writes that costs.
                known = ""

            if known is None:
                msg = f"no published table at {prefix!r} yet"
                raise PublishedAbsent(msg)

        catalog = published_catalog.catalog(
            prefix, options.resolved().catalog_properties()
        )
        catalog.create_namespace_if_not_exists(layout.table_id.split(".")[0])

        # Read OFFLINE, before deciding anything. Whether the entry belongs to
        # this prefix is answerable from the local catalog row, and asking it
        # that way is what separates "this names another published table" from
        # "this names ours and object storage is having a bad minute".
        #
        # On a separator, not a bare prefix: `s3://b/one` is a prefix of
        # `s3://b/one-more` as a string, so a plain `startswith` accepts a
        # SIBLING published table's entry as this one's, and the log then reads
        # and writes into the neighbour it was pointed away from.
        try:
            recorded = published_catalog.recorded_location(layout.table_id)
        except LookupError:
            # Could not tell. Let pyiceberg answer: it either loads the table
            # or says there is none. Slower than the offline read, and it must
            # still answer the SAME question — returning the loaded table here
            # skipped the prefix check entirely, so a process that hit a locked
            # catalog adopted the published table it had been pointed away from
            # and read, pushed and reconciled its watermark from it for the rest
            # of its life.
            try:
                recorded = catalog.load_table(layout.table_id).metadata_location
            except NoSuchTableError:
                recorded = None

        # The entry this repair displaces, kept so a failed create can put it
        # back. See below.
        displaced: str | None = None
        if recorded is not None and not recorded.startswith(boundary):
            # Another prefix's table, found by table id. No read of the old
            # bucket is needed to know this, which matters when the published
            # table being left has already been taken away.
            if not repair:
                # Only a caller holding the maintenance lease may fix it.
                # Dropping and recreating is a mutation of shared state, and it
                # was reachable from any read of the published table — two
                # processes cold-opening after a re-point would both find the
                # mismatch, and the second's drop could land after the first had
                # already created, uploaded and committed, taking the live entry
                # with it. A reader that cannot fix it must not pretend it can.
                msg = (
                    f"the published catalog names {recorded!r}, which is not "
                    f"under {prefix!r} — a maintenance pass repairs this"
                )
                raise ValueError(msg)

            # The entry goes; the objects do not, because pointing away from a
            # published table is not deleting one. Held onto, though: the create
            # below can fail — the new prefix may not exist yet, which this
            # design explicitly allows — and a half-done move that leaves
            # NEITHER entry is worse than not moving.
            #
            # It is no longer the only record of where the previous published
            # table's metadata is. It was, and that is what made a roll-back build an
            # empty table over unreachable data; `version-hint.text` in the
            # bucket is that record now, and it survives this drop because it
            # is not here.
            catalog.drop_table(layout.table_id)
            displaced, recorded = recorded, None

        if recorded is None:
            if not repair:
                # Absent, not wrong. A published table that nothing has pushed
                # to yet is an ordinary state, and a reader that needs the
                # published table before the first publish should get a union
                # without that leg — not an error, and not a table created as a
                # side effect of reading.
                msg = f"no published table at {prefix!r} yet"
                raise PublishedAbsent(msg)

            # ADOPT BEFORE CREATING. This is what makes re-attaching to a
            # published table expressible, which `open_published` used to say
            # plainly it was not: "Adopting an archive that holds data but has
            # no entry here is a different operation and is NOT supported: this
            # creates an empty table at the prefix rather than discovering what
            # is already there."
            #
            # Discovering it is what `version-hint.text` is for. No listing is
            # involved — that is one GET of a known key, not the paginated walk
            # of the prefix this design refuses everywhere else.
            published = _published_location(
                shared_file_io(options.resolved().catalog_properties(), prefix),
                layout,
                prefix,
            )
            try:
                if published is None:
                    table = catalog.create_table(
                        layout.table_id,
                        schema=schema,
                        location=layout.published_table_location(prefix),
                        properties=METADATA_PROPERTIES,
                    )
                else:
                    # Deliberately unguarded, like the load below. A hint naming
                    # metadata that cannot be read is a broken published table,
                    # and the fallback available here — create an empty table —
                    # is the single worst response to it: it writes over data
                    # that is still there, having just been told where it is.
                    table = catalog.register_table(layout.table_id, published)
            except Exception:
                if displaced is not None:
                    # Put the old entry back. The repair is meant to move the
                    # log from one published table to another, and a half-done
                    # move that leaves NEITHER is the one outcome worse than not
                    # moving at all.
                    catalog.register_table(layout.table_id, displaced)

                raise

            # AFTER the rollback window, not inside it. These two are commits
            # against a table that now exists, so a failure here cannot be
            # repaired by re-registering the displaced entry — the row for this
            # table id is already taken, and `register_table` would raise
            # `TableAlreadyExistsError` from inside the handler, masking the
            # real error and skipping the rollback the comment promises.
            if published is None:
                opened = cls(catalog, layout, table, prefix, uploader)
                # DECLARED, like the staging table's (§4). The published table
                # is the same rows later and is clustered the same way, so a
                # table that does not say so is lying about itself to every
                # reader that is not this library — and `sort_by` was therefore
                # unanswerable from the published table alone.
                if sort_by:
                    opened.set_sort_order(sort_by)

                # So a freshly created published table names its own metadata
                # from the start, rather than only from its first commit.
                opened.publish_pointer()
                table = opened._table  # the declaration's commit reloaded it
        else:
            # Deliberately unguarded. Catching everything here and rebuilding
            # meant a 503, a timeout or an expired token read as "there is no
            # table" — and the repair then dropped the only pointer to a live
            # published table and wrote an empty table over it, while the
            # watermark still promised eviction that those rows were safe. A failed read
            # of OUR OWN metadata is an error, not an absence.
            table = catalog.load_table(layout.table_id)

        return cls(catalog, layout, table, prefix, uploader)

    @staticmethod
    def forget(layout: Layout) -> None:
        """Drop this log's staging catalog row, leaving the root unopenable.

        `create` is two commits and only the first makes a root openable, so a
        failure in the second needs undoing — see `litelink.restore`. The
        objects it may have written stay: a metadata JSON nothing references is
        inert, and the alternative is deleting files on a path already handling
        a failure.
        """
        LogTable._catalog_for(layout).drop_table(layout.table_id)

    @staticmethod
    def exists_for(layout: Layout) -> bool:
        """Whether the staging catalog (`catalog.db`) holds a table for this
        log.

        Not whether `catalog.db` is there. It is per-stream since 0.2, so its
        presence does say this log exists — but its ABSENCE has two meanings,
        and one of them is a live log that has not been migrated, whose catalog
        is still at the root. That case raises rather than answering False, for
        the reason spelled out below.

        Read straight out of the catalog's own SQLite, like `_recorded_location`
        and for the same reason — the question has to be answerable without
        loading the table, whose metadata may not exist yet. **Raises
        `LookupError` when it cannot tell**, which is the same refusal
        `_recorded_location` makes and for a sharper reason. `catalog.db` runs
        in `journal_mode=delete` with no busy timeout on this connection, so a
        read landing in another process's commit window returns `SQLITE_BUSY`.
        Answering False there tells `litelink.restore` it is resuming an
        interrupted restore when it is looking at a LIVE log — and the resume
        path then reserves 2**20 offsets on it, deletes every `extent` row
        including queued cuts, wipes `sealing` and `claim`, drops the published
        catalog row, and deletes buffered rows below the frontier.
        """
        if layout.is_legacy():
            # A LIVE pre-0.2 log. False here is the destructive answer: it
            # tells `litelink.restore` it is resuming an interrupted restore,
            # and the resume path then burns 2**20 offsets on a log that is
            # still being written to, empties its buffer, and writes a fresh
            # empty catalog beside the real one — measured at 300 readable rows
            # down to 240, with eight Parquet files stranded and referenced by
            # nothing. Raising routes every caller to the same refusal a busy
            # catalog gets, which is the safe direction.
            msg = (
                f"the log at {layout.root}/{layout.name} uses the pre-0.2 "
                f"layout, whose catalogs sit at the root. Migrate it with "
                f"litelink 0.5.1 (`python -m litelink.migrate --root "
                f"{layout.root} --name {layout.name} --apply`), the last release "
                f"that carries the migration"
            )
            raise LookupError(msg)

        if not layout.catalog_db.exists():
            return False

        namespace, _, name = layout.table_id.rpartition(".")
        connection = sqlite3.connect(f"file:{layout.catalog_db}?mode=ro", uri=True)
        try:
            row = connection.execute(
                "SELECT 1 FROM iceberg_tables"
                " WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?",
                (catalog_name(layout.catalog_db, STAGING_CATALOG), namespace, name),
            ).fetchone()
        except sqlite3.Error as exc:
            msg = f"cannot read the local catalog's own table: {exc}"
            raise LookupError(msg) from exc
        finally:
            connection.close()

        return row is not None

    def exists(self) -> bool:
        return True

    # -- shape --------------------------------------------------------------

    def arrow_schema(self) -> pa.Schema:
        """The table's schema as pyarrow, `offset` included.

        Not byte-identical to what was passed to `create`: Iceberg has one
        string type, so a pyarrow `string` comes back as `large_string`. The
        logical schema is the same, and both map to the same SQLite affinity
        and the same DuckDB cast, but an equality assertion against the
        original will fail.
        """
        return schema_to_pyarrow(self._table.schema())

    def sort_by(self) -> tuple[str, ...]:
        """The declared sort order, as column names (§4)."""
        names = {f.field_id: f.name for f in self._table.schema().fields}

        return tuple(names[f.source_id] for f in self._table.sort_order().fields)

    def set_sort_order(self, sort_by: Sequence[str]) -> None:
        """Declare the sort order. Does NOT reorder existing data.

        An EMPTY order is a real value meaning unsorted, not a no-op: returning
        early on it would leave the table declaring a key its files do not
        follow.
        """
        self._commit(lambda: self._apply_sort_order(sort_by))

    def _apply_sort_order(self, sort_by: Sequence[str]) -> None:
        with self._table.update_sort_order() as update:
            for column in sort_by:
                update.asc(column, IdentityTransform())

    # -- state ------------------------------------------------------------

    def reload(self) -> None:
        """Point at the current snapshot, never at an older one.

        The load happens INSIDE the lock, which looks like holding a mutex
        across I/O for no reason and is not. Loading outside it and assigning
        after let two concurrent reloads land in completion order rather than
        snapshot order: a slow load of an older snapshot finishing last
        installs it, and the handle goes backwards.

        A reader then straddles the regression. `Reader.query` resolves a floor
        from the newer snapshot, reads the buffer tail above it, and resolves
        again — landing on the older one. Its table leg scans the older snapshot
        while its buffer leg holds only rows above the newer boundary, so
        everything in between is in neither: rows silently missing from the
        answer, which is the failure this whole read path is arranged to make
        impossible.

        A catalog resolve is ~0.5 ms and reads already serialise on the
        reader's own lock, so ordering costs nothing worth having.
        """
        with self._lock:
            self._table = self._catalog.load_table(self._layout.table_id)

    @property
    def metadata_location(self) -> str:
        return str(self._table.metadata_location)

    @property
    def properties(self) -> dict[str, str]:
        return dict(self._table.properties)

    def is_empty(self) -> bool:
        return self._table.current_snapshot() is None

    def snapshot_count(self) -> int:
        """How many snapshots the table still carries — expiry's visible effect."""
        return int(self._table.inspect.snapshots().num_rows)

    def offset_field_id(self) -> int:
        return self._table.schema().find_field("litelink_offset").field_id

    # -- reads from statistics --------------------------------------------

    def data_files(self) -> list[DataFile]:
        """Current data files with their offset ranges, ordered by offset.

        Ranges come from manifest column statistics, so no data file is
        opened — which is what makes the tier boundary cheap enough for §7 to
        derive it on every read.
        """
        with self._lock:
            # Staging is a bounded window; published history is not. Rare
            # whole-history callers may read it, but must not pin it here.
            if self._is_published:
                return self._read_files()

            location = self.metadata_location
            if location == self._files_at:
                return self._files

            self._files = self._read_files()
            self._files_at = location

            return self._files

    def _read_files(self) -> list[DataFile]:
        """The entry walk itself. Cached only on staging by `data_files`."""
        if self.is_empty():
            return []

        files = self._table.inspect.files()
        field = self._table.schema().find_field("litelink_offset")
        found = [
            DataFile(
                path=self._name(path),
                size=int(size),
                rows=int(rows),
                start=from_bytes(field.field_type, dict(lower)[field.field_id]),
                # Iceberg's upper bound is the last offset held.
                end=from_bytes(field.field_type, dict(upper)[field.field_id]) + 1,
            )
            for path, size, rows, lower, upper in zip(
                files["file_path"].to_pylist(),
                files["file_size_in_bytes"].to_pylist(),
                files["record_count"].to_pylist(),
                files["lower_bounds"].to_pylist(),
                files["upper_bounds"].to_pylist(),
                strict=True,
            )
        ]

        return sorted(found, key=lambda f: f.start)

    def paths_among(self, candidates: Collection[str]) -> set[str]:
        """Candidate paths held by the current snapshot, without retaining history.

        Publish reconciliation asks only about in-flight intents. Path identity
        proves that their register landed; matching offset ranges cannot (I4).
        A failed walk propagates before the caller retires any intent.
        """
        if not candidates:
            return set()

        with self._lock:
            snapshot = self._table.current_snapshot()
            if snapshot is None:
                return set()

            wanted = set(candidates)
            return {
                path
                for manifest in snapshot.manifests(self._table.io)
                for entry in manifest.fetch_manifest_entry(
                    self._table.io, discard_deleted=True
                )
                if (path := self._name(entry.data_file.file_path)) in wanted
            }

    def files_overlapping(self, start: int, end: int) -> list[DataFile]:
        """Uncached current files overlapping `[start, end)`, ordered by offset.

        A swap needs only the files touching its staging candidates. Manifests
        still decode history transiently, but only overlaps become summaries;
        no whole-history Arrow metrics table or retained list is needed.
        """
        with self._lock:
            snapshot = self._table.current_snapshot()
            if snapshot is None:
                return []

            field = self._table.schema().find_field("litelink_offset")
            found = []
            for manifest in snapshot.manifests(self._table.io):
                for entry in manifest.fetch_manifest_entry(
                    self._table.io, discard_deleted=True
                ):
                    file = entry.data_file
                    low = from_bytes(
                        field.field_type, file.lower_bounds[field.field_id]
                    )
                    high = (
                        from_bytes(field.field_type, file.upper_bounds[field.field_id])
                        + 1
                    )
                    if high > start and low < end:
                        found.append(
                            DataFile(
                                path=self._name(file.file_path),
                                size=file.file_size_in_bytes,
                                rows=file.record_count,
                                start=low,
                                end=high,
                            )
                        )

            return sorted(found, key=lambda f: f.start)

    def span(self) -> tuple[int, int] | None:
        """`[start, end)` over the current snapshot — §7's tier boundary.

        Cached against `metadata_location`, which is the version pointer: an
        unchanged pointer is the same snapshot, so the span cannot have moved.
        This does not weaken §7's "resolve per query, never pin" — the resolve
        still happens, at ~0.5 ms, and is what decides whether the cache stands.

        The caching is not an optimisation so much as a correction. §7 describes
        this read as ~0.6 ms and "fixed rather than proportional", but reading
        it from manifests costs time proportional to FILE COUNT — measured at
        1.0 ms for one file and 46 ms for 64. Between commits that work is
        entirely redundant, and on a read-heavy log it was nearly all of the
        per-query overhead.
        """
        with self._lock:
            self._refresh()

            return self._span

    def snapshot(self) -> tuple[str, tuple[int, int] | None]:
        """The metadata pointer and the span it belongs to, read together.

        Two calls could not be paired safely: a commit between them hands a
        reader a new snapshot with an old boundary, or the reverse, and each
        tear corrupts the union differently — one duplicates the rows in the
        gap, the other loses them.
        """
        with self._lock:
            self._refresh()

            return self.metadata_location, self._span

    def file_count(self) -> int:
        """How many data files the current snapshot holds.

        From the manifest list, which summarises each manifest — so this reads
        one file rather than opening every manifest. Measured at 60 files:
        0.65 ms against 42.9 ms for the entry walk.
        """
        with self._lock:
            self._refresh_counts()

            return self._file_count

    def record_count(self) -> int:
        """How many rows the current snapshot holds.

        Also summarised in the manifest list. Counting by scanning instead reads
        the offset column out of every Parquet file — correct, and proportional
        to the data, which is the wrong shape for anything polling.
        """
        with self._lock:
            self._refresh_counts()

            return self._record_count

    def _refresh_counts(self) -> None:
        location = self.metadata_location
        if location == self._counts_at:
            return

        snapshot = self._table.current_snapshot()
        files = records = 0
        if snapshot is not None:
            for manifest in snapshot.manifests(self._table.io):
                # Live entries are ADDED plus EXISTING; DELETED are tombstones
                # a compaction or eviction left behind.
                files += (manifest.added_files_count or 0) + (
                    manifest.existing_files_count or 0
                )
                records += (manifest.added_rows_count or 0) + (
                    manifest.existing_rows_count or 0
                )

        self._file_count, self._record_count = files, records
        self._counts_at = location

    def _refresh(self) -> None:
        location = self.metadata_location
        if location != self._span_at:
            self._span = self._read_span()
            self._span_at = location

    def _read_span(self) -> tuple[int, int] | None:
        """Offset bounds straight off the manifest entries.

        Deliberately not `inspect.files()`, which materialises an 18-column
        Arrow table — including `readable_metrics`, which decodes the bounds of
        every column — to answer a question about one. Measured at roughly half
        the cost across file counts, and it still opens no data file.
        """
        snapshot = self._table.current_snapshot()
        if snapshot is None:
            return None

        field = self._table.schema().find_field("litelink_offset")
        lows: list[int] = []
        highs: list[int] = []
        for manifest in snapshot.manifests(self._table.io):
            for entry in manifest.fetch_manifest_entry(
                self._table.io, discard_deleted=True
            ):
                lows.append(
                    from_bytes(
                        field.field_type, entry.data_file.lower_bounds[field.field_id]
                    )
                )
                highs.append(
                    from_bytes(
                        field.field_type, entry.data_file.upper_bounds[field.field_id]
                    )
                )

        # Iceberg's upper bounds are the last offset held.
        return None if not lows else (min(lows), max(highs) + 1)

    def statistics_at(self, location: str) -> TierStatistics | None:
        """Every column's rollup over the snapshot at `location`, or None.

        None when the table has moved past `location`: the statistics a read
        decides on must be of the snapshot it reads, and a caller holding an
        older pointer gets "unknown" rather than a newer snapshot's rollup.
        Unknown includes the tier, which is the safe answer.
        """
        with self._lock:
            if self.metadata_location != location:
                return None

            if self._statistics_at != location:
                # Folded one manifest at a time, never from `live_files`' list:
                # that holds every live file with every column's bounds at
                # once, on every staging commit. Traced at 7,400 files in
                # 1 MiB bins, 77 MiB for the list against 18 MiB folded. One
                # manifest is at most the target in `METADATA_PROPERTIES`.
                self._statistics = rollup(
                    "staging",
                    self._table.schema(),
                    self._live_data_files(self._table.current_snapshot()),
                )
                self._statistics_at = location

            return self._statistics

    def live_files(self) -> tuple[Schema, list[IcebergDataFile]]:
        """The current snapshot's schema and live data files, with metrics.

        Read together under the lock, so a column rollup's record count, file
        count and every column come from one snapshot and cannot disagree.
        """
        with self._lock:
            entries = list(self._live_data_files(self._table.current_snapshot()))

            return self._table.schema(), entries

    def _live_data_files(self, snapshot: Snapshot | None) -> Iterator[IcebergDataFile]:
        """`snapshot`'s live data files, decoding one manifest at a time.

        Live entries are ADDED plus EXISTING. A caller that folds them holds
        one manifest's entries, not the table's; it consumes this under the
        lock, with the schema, so both come from one snapshot.
        """
        if snapshot is None:
            return

        for manifest in snapshot.manifests(self._table.io):
            for entry in manifest.fetch_manifest_entry(
                self._table.io, discard_deleted=True
            ):
                yield entry.data_file

    def _name(self, path: object) -> str:
        """How this table names a file: a plain path for the staging table, the
        full URI for the published table.

        The published table's files are URIs even when it is a local directory
        (#98). Everything that records a file tells the two tiers apart by the
        scheme — the deletion queue above all, where a published file keyed
        like a staging one would be unlinked once the staging table stopped
        naming it, while the published table still did.
        """
        return str(path) if self._is_published else _plain(path)

    def file_paths(self) -> set[str]:
        return {f.path for f in self.data_files()}

    def referenced_paths(self) -> set[str]:
        """Every file any live snapshot needs — data and Iceberg's own.

        I6's deletion veto covers historical snapshots too. Walk each immutable
        manifest once, retaining only names across manifests: file inspection
        also builds Arrow tables of every column's metrics for the whole
        history, while the veto needs no metrics. Deleted entries are excluded
        just as in `inspect.all_files()`; a file still live in an older snapshot
        is found in that snapshot's manifest.
        """
        paths: set[str] = set()
        seen: set[str] = set()
        table = self._table
        for snapshot in table.snapshots():
            paths.add(self._name(snapshot.manifest_list))
            for manifest in snapshot.manifests(table.io):
                paths.add(self._name(manifest.manifest_path))
                if manifest.manifest_path in seen:
                    continue

                seen.add(manifest.manifest_path)
                paths.update(
                    self._name(entry.data_file.file_path)
                    for entry in manifest.fetch_manifest_entry(
                        table.io, discard_deleted=True
                    )
                )

        return paths

    def referenced_metadata(self) -> set[str]:
        """Every metadata file a live snapshot or the table itself still needs:
        the manifest lists and manifests of every snapshot, and the
        `metadata.json` files the table names.

        What the sweep compares its listing against (#152). It deletes only
        metadata, so data-file paths are no part of its decision. It reads
        manifest lists only, avoiding every snapshot's data-file entries even
        on a table carrying thousands of snapshots.
        """
        return self.metadata_paths(self._table.snapshots()) | self.live_metadata()

    def metadata_paths(self, snapshots: Iterable[Snapshot]) -> set[str]:
        """Manifest lists and manifests belonging to `snapshots`.

        Iceberg's own bookkeeping, which `expire_snapshots` does not delete —
        verified against pyiceberg 0.11.1: expiring four of five snapshots left
        all ten avro files on disk. Two per commit accumulates fast on a stream
        that seals every few minutes.
        """
        paths: set[str] = set()
        for snapshot in snapshots:
            paths.add(self._name(snapshot.manifest_list))
            paths.update(
                self._name(manifest.manifest_path)
                for manifest in snapshot.manifests(self._table.io)
            )

        return paths

    def expiring_paths(self, snapshots: Iterable[Snapshot]) -> set[str]:
        """Everything to delete once `snapshots` expire (#111).

        `metadata_paths`, plus the manifests each snapshot's commit wrote and
        merged away before it landed. With manifest merging on, a commit writes
        its new files' manifest as `{commit}-m0`, folds it and the manifests
        it inherits into `{commit}-m1`, and lists only `-m1`. The `-m0` was never
        in any snapshot, so nothing that walks snapshots can find it. Measured
        on a long-running box, 99% of `-m0` files were never deleted.

        Found by name instead of by listing the directory. pyiceberg numbers a
        commit's manifests from 0 and the merge writes last, so every number
        below the highest the snapshot lists is a file this commit wrote.
        Anything still referenced is vetoed by `drain`, as for any other queued path.
        """
        snapshots = list(snapshots)
        paths = self.metadata_paths(snapshots)
        for snapshot in snapshots:
            commit = _commit_uuid(snapshot.manifest_list)
            if commit is None:
                continue

            written: dict[int, str] = {}
            for manifest in snapshot.manifests(self._table.io):
                directory, _, name = manifest.manifest_path.rpartition("/")
                prefix = f"{commit}-m"
                if name.startswith(prefix) and name.endswith(".avro"):
                    number = name.removeprefix(prefix).removesuffix(".avro")
                    if number.isdigit():
                        written[int(number)] = directory

            if written:
                highest = max(written)
                directory = written[highest]
                paths.update(
                    self._name(f"{directory}/{commit}-m{number}.avro")
                    for number in range(highest)
                    if number not in written
                )

        return paths

    def metadata_files(self) -> list[tuple[str, datetime]]:
        """Every manifest, manifest list and `metadata.json` in this table's
        `metadata/` directory, with when each was written.

        A LISTING, which nothing else in this library does: every file a commit
        writes is meant to be found from SQLite or from a snapshot. This is
        for the files that rule misses — what a commit writes before it loses
        the compare-and-swap or crashes, which pyiceberg leaves behind, and the
        manifests merged away before #112 (#113). Named the way
        `referenced_paths` names them, so the two compare.

        Through the table's own FileIO, so an object store is listed with the
        credentials every other read uses. Empty for a FileIO other than
        pyarrow's, which this library does not configure.
        """
        io = self._table.io
        if not isinstance(io, PyArrowFileIO):
            return []

        location = f"{self._table.location().rstrip('/')}/metadata"
        scheme, netloc, path = PyArrowFileIO.parse_location(location, io.properties)
        fs = io.fs_by_scheme(scheme, netloc)
        listed = fs.get_file_info(FileSelector(path, allow_not_found=True))
        # Every listed name as a URI, which `_name` then turns into this table's
        # form: a plain path for the staging table, the URI for the published
        # one — `file://` included, for a published table on local disk.
        prefix = f"{scheme}://"

        return [
            (self._name(f"{prefix}{info.path}"), info.mtime)
            for info in listed
            if info.type == FileType.File
            and info.mtime is not None
            and (info.path.endswith(".avro") or info.path.endswith(".metadata.json"))
        ]

    def live_metadata(self) -> set[str]:
        """The `metadata.json` files this table still names: the current one and
        the previous versions its log keeps (`previous-versions-max`)."""
        return {self._name(self._table.metadata_location)} | {
            self._name(entry.metadata_file)
            for entry in self._table.metadata.metadata_log
        }

    def anchors(self) -> set[str]:
        """Files certainly live and certainly on disk: the current
        `metadata.json` and the current snapshot's manifest list.

        What the sweep checks its listing against before trusting it.
        """
        current = self._table.current_snapshot()
        names = {self._name(self._table.metadata_location)}
        if current is not None:
            names.add(self._name(current.manifest_list))

        return names

    def snapshots(self) -> list[Snapshot]:
        """Every snapshot the table keeps, oldest first."""
        return sorted(self._table.snapshots(), key=lambda s: s.timestamp_ms)

    def current_snapshot(self) -> Snapshot | None:
        """The snapshot the table is at, or None before its first commit."""
        return self._table.current_snapshot()

    def data_paths(self, snapshots: Iterable[Snapshot]) -> set[str]:
        """The data files `snapshots` reference, named as `_name` names them.

        One manifest walk per snapshot, so for the few a retired log's
        published table keeps, not for a live table's whole history.
        """
        paths: set[str] = set()
        for snapshot in snapshots:
            for manifest in snapshot.manifests(self._table.io):
                paths.update(
                    self._name(entry.data_file.file_path)
                    for entry in manifest.fetch_manifest_entry(
                        self._table.io, discard_deleted=True
                    )
                )

        return paths

    def expire_snapshots(self, snapshot_ids: Sequence[int]) -> None:
        """Expire these snapshots' metadata, by id. Deletes no file — see §6."""
        if not snapshot_ids:
            return

        self._commit(
            lambda: (
                self._table.maintenance.expire_snapshots()
                .by_ids(list(snapshot_ids))
                .commit()
            )
        )

    def snapshots_older_than(self, cutoff: datetime) -> list[Snapshot]:
        """Snapshots eligible for expiry, excluding the current one."""
        current = self._table.current_snapshot()
        current_id = None if current is None else current.snapshot_id

        return [
            snapshot
            for snapshot in self._table.snapshots()
            if snapshot.timestamp_ms / 1000 < cutoff.timestamp()
            and snapshot.snapshot_id != current_id
        ]

    def snapshot_ages(self) -> dict[str, datetime]:
        """File path -> when the snapshot that added it committed.

        §2 stamps no ingest column, so a file's age is its snapshot's commit
        time and nothing else.
        """
        snapshots = self._table.inspect.snapshots()
        committed = dict(
            zip(
                snapshots["snapshot_id"].to_pylist(),
                snapshots["committed_at"].to_pylist(),
                strict=True,
            )
        )

        entries = self._table.inspect.entries()
        ages: dict[str, datetime] = {}
        for snapshot_id, data_file in zip(
            entries["snapshot_id"].to_pylist(),
            entries["data_file"].to_pylist(),
            strict=True,
        ):
            added = committed.get(snapshot_id)
            if added is not None:
                ages[self._name(data_file["file_path"])] = added

        return ages

    # -- commits ------------------------------------------------------------
    #
    # Iceberg commits are optimistic: the commit asserts the branch has not
    # moved. pyiceberg 0.12 would retry a lost append or delete itself, onto
    # the new head and without re-running any check of ours, so every table
    # sets `commit.retry.num-retries` to 0 (`METADATA_PROPERTIES`) and pyiceberg
    # raises instead. §11 already says what should happen then — "the loser
    # refreshes and retries" — so that lives here rather than in each caller,
    # and each attempt re-runs the operation, and with it its checks, on the
    # reloaded table.
    #
    # This is what makes a second process possible. A manager process running
    # maintenance beside a capturing writer loses the race whenever a seal
    # commits mid-compaction; without the retry it dies on
    # CommitFailedException, which is exactly what it did before this existed.

    def _commit(self, operation: Callable[[], None]) -> None:
        """Run a commit, refreshing and retrying if the branch moved under it.

        Safe to replay because a failed commit landed nothing: the range a
        compaction rewrites sits below the boundary a concurrent seal appends
        above, so the second attempt selects the same files as the first.
        """
        for attempt in range(_COMMIT_ATTEMPTS):
            try:
                with self._lock:
                    operation()
            except CommitFailedException:
                if attempt == _COMMIT_ATTEMPTS - 1:
                    raise

                # Backed off, with jitter, before the retry. Five immediate
                # attempts against a contended branch is a thundering herd:
                # every loser reloads and re-commits at once, so they collide
                # again, and the exception that escapes is not a failure of the
                # work but of the timing. Reachable in ordinary operation now
                # that passes claim ranges rather than a role — two maintainers
                # on disjoint offsets is the point of that, and it means two of
                # them committing to one Iceberg branch. Range-disjointness
                # makes their DATA independent; it does nothing about the
                # single branch pointer they both swap.
                ceiling = min(_COMMIT_BACKOFF_MS * 2**attempt, _COMMIT_BACKOFF_CAP_MS)
                time.sleep(random.uniform(0, ceiling) / 1000)
                self.reload()
                # Refreshed, so check it is still the same table. The catalog
                # row is keyed by table id, not by identity, so if it names
                # another table than the one this handle opened — a half-done
                # re-point by an earlier version — the reload silently re-binds
                # this operation to it, and the retry commits paths that live in
                # the other bucket.
                self._verify_identity()
            else:
                self.reload()
                # After the reload, so it names the metadata this commit
                # actually produced rather than the one it was built from.
                self.publish_pointer()
                if self.after_commit is not None:
                    # Best effort: the commit has landed, and what follows is a
                    # cache other processes can do without — a reader with no
                    # stored row for its version rolls it up itself.
                    with contextlib.suppress(Exception):
                        self.after_commit()

                return

    def _verify_identity(self) -> None:
        """Refuse to keep operating on a table that left this warehouse.

        The one durable write in a push with no watermark fence around it is
        the Iceberg commit itself, and `_commit`'s retry is where it can change
        which table it means.
        """
        location = str(self._table.metadata_location)
        boundary = self._warehouse.rstrip("/") + "/"
        if not location.startswith(boundary):
            msg = (
                f"the table moved out of {self._warehouse!r} while this commit "
                f"was in flight (now {location!r}); it was not retried"
            )
            raise RuntimeError(msg)

    def uri(self, rel_path: str) -> str:
        """Where a root-relative file lives in this table's warehouse."""
        return f"{self._warehouse.rstrip('/')}/{rel_path}"

    def put(self, source: Path, rel_path: str) -> None:
        """Upload a local file into this table's warehouse (§5 step 1).

        Returns only after all source bytes arrive. On S3, failure leaves the
        previous or complete bytes, never a prefix (I4), even when a stalled
        holder overwrites a registered key. An abort-capable transport replaces
        FileIO for S3 because Arrow closes on exception and commits a prefix.
        Both use the same S3Options. Local FileIO can leave a torn file.

        Overwrites the same per-attempt name on retry, with identical bytes.
        """
        if self._uploader is None:
            raise RuntimeError("put requires a published-table uploader")

        self._uploader.upload(source, self.uri(rel_path))

    def relative(self, uri: str) -> str | None:
        """The root-relative path of a file in this table's warehouse — the
        inverse of `uri` — or None for a file somewhere else."""
        prefix = f"{self._warehouse.rstrip('/')}/"

        return uri.removeprefix(prefix) if uri.startswith(prefix) else None

    def get(self, uri: str, destination: Path) -> None:
        """Download a file of this table to `destination`, streamed, through
        the table's FileIO (§5)."""
        with (
            self._table.io.new_input(uri).open() as reading,
            destination.open("wb") as writing,
        ):
            shutil.copyfileobj(reading, writing, 1 << 20)

    def publish_pointer(self) -> None:
        """Record which metadata JSON is current, beside them in the warehouse.

        Called after every published commit, so the bucket always names its own
        current metadata. Two things need that and neither can get it from
        `published.db`: re-attaching to a published table this log was pointed
        away from (the catalog row is gone — that is what re-pointing does),
        and reading the published table from anywhere that is not this machine.

        **Best effort, and it has to be.** The commit has already landed; the
        table is correct whether or not this succeeds. Raising here would turn a
        published table that took the commit into a failed publish and send the
        caller into a retry of work that is done. A hint that fails to write is
        a hint that still names the previous metadata — behind, never wrong, and
        corrected by the next commit. Failures log a warning with the cause,
        including an unwritable system temp directory needed for the hint.

        Written AFTER the commit, never as part of it. A hint published from
        inside an attempt would name metadata that a CAS retry then superseded,
        pointing readers at a snapshot the table moved off.

        Published after `_commit`'s reload rather than before it, though that
        turns out not to be load-bearing: pyiceberg updates the handle in place
        when a commit lands, so `metadata_location` already names the winner
        before the reload re-reads it from the catalog. Measured — publishing
        first produces the same hint. Kept in this order because reading the
        pointer at the point the table is known-current needs no argument.
        """
        if not self._is_published:
            return

        path, version = _hint_for(str(self._table.metadata_location))
        try:
            if self._uploader is None:
                raise RuntimeError("publish_pointer requires an uploader")

            upload_bytes(self._uploader, version.encode(), path)
        except Exception:
            # The commit succeeded; report a stale hint without inviting a
            # retry of the committed work (I4). Include local scratch failures.
            logging.getLogger(__name__).warning(
                "Could not publish version hint %s", path, exc_info=True
            )
            return

    def remove(self, path: str) -> None:
        """Delete a file from this table's warehouse.

        Through the catalog's FileIO, like `get`, so one set of
        credentials reaches object storage and a delete cannot be aimed
        somewhere the table does not point.
        """
        self._table.io.delete(path)

    def register(
        self,
        paths: list[str],
        end: int | None = None,
        published_through: int = 0,
        start: int | None = None,
        properties: dict[str, str] | None = None,
    ) -> bool:
        """Add already-written files to the table, in ONE commit (§4 step 2),
        with `properties` set in the same commit.

        `add_files` rather than `append`: pyiceberg's append writes the file
        itself and commits afterwards, so a crash in between orphans a file
        under a name nothing recorded — exactly what I2 exists to prevent.

        `end` is the exclusive end of the range these files cover, and passing
        it makes the commit a no-op if the range is already in the table —
        here, or published through `published_through` (the last offset the
        published table holds). That is what closes the race two owners can
        otherwise win.

        Iceberg already serialises them: both compare-and-swap against the same
        pointer, one moves it, the other raises `CommitFailedException`. What
        broke it was OUR retry — reloading and trying again, which succeeds,
        because per-attempt names mean the second file does not collide with
        the first. The CAS was doing its job and we were overriding it.

        Re-checked on every attempt rather than once, because `_commit` reloads
        between them: the loser's retry now sees the winner's file covering its
        range and does nothing. Both orderings are safe — a writer that reloads
        after the winner never attempts at all.

        That holds only while pyiceberg leaves the retry to `_commit`, which
        `commit.retry.num-retries = 0` in `METADATA_PROPERTIES` makes it do:
        pyiceberg's own retry rebuilds the append onto the new head without
        calling back here, so the loser's file lands beside the winner's.

        Takes a `list`, deliberately, not a `Sequence`: a `str` satisfies
        `Sequence[str]`, so a single path passed unwrapped type-checks and then
        registers the file's CHARACTERS. That is not hypothetical — it is what
        happened when this signature changed.

        **Several paths per commit, because a commit is the expensive part.**
        Measured against S3: 648 ms to upload a file and 4.1 s to register it,
        because each commit reads the new file's footer, writes a manifest, a
        manifest list and a fresh metadata.json, and rewrites the catalog
        pointer — none of which gets cheaper for holding one file instead of
        twenty. One commit per file made `publish` take 83 s over sixteen files
        and starved the sealer that shared its thread.

        Returns whether the files were added. False means the range was already
        covered, so these files are redundant — and the caller has to queue it for
        deletion, or it is a file on disk that nothing records.
        """
        added = True

        def add() -> None:
            nonlocal added
            if end is not None and (self._covers(end) or published_through + 1 >= end):
                added = False

                return

            self._refuse_straddle(start)
            added = True
            with self._table.transaction() as transaction:
                self._add_files(transaction, paths)
                if properties:
                    transaction.set_properties(properties)

        self._commit(add)

        return added

    def _add_files(self, transaction: Transaction, paths: list[str]) -> None:
        """`add_files`, with pyiceberg's duplicate-file check run here, one
        manifest at a time.

        The check is the same: a path the transaction's current snapshot
        already names as a live data file is refused with the `ValueError`
        pyiceberg raises, and after a staged `delete` (`replace_range`) that
        snapshot is the post-delete one, as it is for pyiceberg. pyiceberg
        reads data manifests only, and these tables have no others: its
        `delete` falls back to copy-on-write and writes no delete files.

        Only the walk differs. pyiceberg 0.12 maps every data manifest onto its
        process-wide `ThreadPoolExecutor`, each worker decoding a whole
        manifest before filtering it, so a commit holds about min(manifests,
        workers) 1 MiB bins at once. A seal role at 54,000 files in 30
        manifests peaked at 352 MiB on 12 workers and 626 MiB on 32, and at
        187-190 MiB on either with this walk, which holds one.

        Not a cap on pyiceberg's workers, though that would bound every
        pyiceberg walk and not just this one: `max-workers` is read once, when
        the first call in the process creates that executor, and never again
        (`pyiceberg/utils/concurrent.py`). A library cannot order itself before
        its host's first pyiceberg call, and a cap set from here would also
        throttle the host's own pyiceberg work. Nor the check turned off,
        which drops the guard against registering a file twice, every row of
        it then served twice. Walking in turn cost no seal time where it was
        measured: decoding in parallel bought none on an 8-CPU box
        (docs/SPEC.md §4 has the figures).
        """
        candidates = set(paths)
        referenced = [
            data_file.file_path
            for data_file in self._live_data_files(
                transaction.table_metadata.current_snapshot()
            )
            if data_file.file_path in candidates
        ]
        if referenced:
            msg = (
                "Cannot add files that are already referenced by table, files: "
                f"{', '.join(referenced)}"
            )
            raise ValueError(msg)

        transaction.add_files(paths, check_duplicate_files=False)

    def _refuse_straddle(self, start: int | None) -> None:
        """Refuse a range that PARTIALLY overlaps what this table holds.

        The last line of defence, and the only one that cannot be reasoned
        around. `_covers` declines a range entirely covered, which makes a
        replayed push harmless — but a range that starts inside the span and
        ends beyond it is admitted, and those rows are then in two files at
        once, in the immutable tier, with nothing able to repair it.

        Everything upstream is arranged so this cannot arise: compaction skips
        files the published table holds, so a merge never straddles its span.
        That argument has a gap, and it is narrow enough to have survived several
        reviews — a crash between a register and the row recording it, then a
        compaction-config change before the next publish backfills, regroups
        pushed-but-unrecorded files into a mergeable run. The upstream fix for
        each such path is a fresh piece of reasoning; this is one check that
        holds however the reasoning turns out.

        The test is `start < covered[1]`, with no lower bound, and the missing
        lower bound is the point. `covered[0] <= start` was there first and was a
        hole rather than a safety condition: it exempted exactly the range that
        starts BELOW the span and reaches past it, engulfing the whole thing —
        every published offset in two files at once, which is the worst version
        of what this exists to stop, not an excused one.

        Nothing legitimate is refused. `publish` pushes only files above the
        published table's span, so a batch whose first file starts below
        `covered[1]` necessarily contains `covered[1] - 1` — the last row of the
        published table's top file, a real published row — and is a genuine
        overlap however it is shaped. Whole-batch replays are excused earlier,
        by `_covers`.

        Refusing costs a stall, and the stall is worse than this used to say.
        The straddling file never lands, the watermark stops, eviction pins
        below it, and **nothing re-cuts a staging straddler**. The
        refusal is still right — a loud permanent stall beats a silent permanent
        duplication — but calling it recoverable was wrong, and the operator's
        only route today is to lower the compaction target so the straddler is
        left alone, or to start a fresh published prefix.

        Reaching it at all takes a crash between a register and the rows
        recording it, and then a compaction-target change before the next
        publish backfills those rows from the published table's manifest. SPEC
        §4a records the window and what would close it.
        """
        if start is None:
            return

        covered = self.span()
        if covered is not None and start < covered[1]:
            msg = (
                f"refusing a range starting at {start}, which reaches into this "
                f"table's span {covered} without being covered by it: "
                "admitting it would put those offsets in two files at once"
            )
            raise ValueError(msg)

    def _covers(self, end: int) -> bool:
        """Whether the table already holds everything below `end`.

        Data files cover contiguous, non-overlapping offset ranges (§4), so the
        span's end answers this on its own.

        An EMPTY table answers False, which is why `register` also consults the
        published watermark. A writer stalled between renewing its lease and
        registering, while another owner sealed the same range, published it and
        evicted the table to nothing, would otherwise resume and re-add its
        stale file — and a staging table holding only [100, 200) under a
        published table holding [0, 1000) serves 200-999 from no leg at all,
        until eviction drops it again up to `staging_retention` later.
        """
        span = self.span()

        return span is not None and span[1] >= end

    def replace_range(
        self,
        start: int,
        end: int,
        paths: Sequence[str],
        properties: Mapping[str, str] | None = None,
        *,
        expected: Collection[str] | None = None,
    ) -> None:
        """Swap `[start, end)` for already-written files, in one snapshot (§6),
        setting `properties` in the same commit.

        `expected` is the caller's own list of the files it decided to replace,
        by path; the commit raises `ValidationException` and lands nothing once
        the files over the range are any others (`_range_unchanged`).

        `overwrite()` would do this in a single call, but it writes the output
        itself — putting a path on disk this process only learns about
        afterwards, which is what the deletion queue exists to avoid.

        Several paths are accepted in one snapshot, so a range replaced by more
        than one file never has a commit deleting a sub-range of a file the
        next commit still needs.
        """

        unchanged = self._range_unchanged(start, end, expected)

        def swap() -> None:
            unchanged()
            with self._table.transaction() as transaction:
                transaction.delete(delete_filter=offset_in(start, end))
                self._add_files(transaction, list(paths))
                if properties:
                    transaction.set_properties(dict(properties))

        self._commit(swap)

    def evict_below(self, end: int, *, expected: Collection[str] | None = None) -> None:
        """Drop every file below `end` from the current snapshot (§8).

        `expected` is the caller's list of the files it decided to drop, as
        for `replace_range`."""
        unchanged = self._range_unchanged(None, end, expected)

        def evict() -> None:
            unchanged()
            self._table.delete(delete_filter=offset_below(end))

        self._commit(evict)

    def _range_unchanged(
        self, start: int | None, end: int, expected: Collection[str] | None
    ) -> Callable[[], None]:
        """A check for each attempt of a commit that deletes over
        `[start, end)` (`start` None: everything below `end`), raising
        `ValidationException` once the live files there are not the ones the
        commit was decided on: `expected` when the caller passes it, or else
        the ones the first attempt sees.

        It stands in for the validation pyiceberg's own retry runs, which is
        off with that retry (`commit.retry.num-retries`, #247). At the default
        serializable isolation pyiceberg checks that no file in the delete's
        range was added or removed since the snapshot its first attempt was
        built on. `_commit`'s retry re-runs the delete by its filter on the
        reloaded table, so without this it removes whatever is in the range
        by then: a merged output that landed in it, which is in nobody's
        deletion queue, or, for a swap, a range eviction has already emptied,
        which the swap then refills with the rows eviction removed (I8). The
        claims keep every other pass off the range, so this finds a change only
        if one lapsed; the cost of trusting that wrongly is rows put back.

        `expected` moves the baseline back to the caller's decision. A baseline
        taken at the first attempt is a statement about whatever the table held
        when that attempt ran, and `_table` can be reloaded between the
        decision and the commit (a seal on another thread of the same handle
        commits through this `LogTable` and reloads it, RUNTIME.md), so a
        change that landed in that window would be in the baseline and the
        first attempt would commit over it. Passing it costs nothing, since
        every caller already holds the list: it is what the caller queues for
        deletion, or, for a retired log's truncate, what it removes. Each
        attempt runs the check under `_lock`, on the `_table` the commit is
        built from, and the commit's compare-and-swap requires the branch to
        still be at that snapshot, so a commit that lands removed exactly the
        files checked.

        Set and compared as paths, which are unique per attempt, so a file
        merged away and another merged in over the same offsets still differ.
        A seal appends above the span and compaction rewrites inside it, so
        the ordinary races a delete loses (a seal, a disjoint merge, a property
        commit) leave its range as it was and the retry goes ahead. The set
        is held, not the snapshot, so an expiry between attempts does not
        fail the check, as it fails pyiceberg's (`Cannot find starting
        snapshot`, #243).

        Raises the exception pyiceberg's validation raises, so a caller handles
        one outcome for a range that changed: `_commit` does not retry it, and
        nothing landed. Costs one walk of the current snapshot per attempt,
        one manifest at a time (SPEC §4a gives the bound).
        """
        baseline: set[str] | None = None if expected is None else set(expected)

        def check() -> None:
            nonlocal baseline
            held = self._paths_overlapping(start, end)
            if baseline is None:
                baseline = held

                return

            if held != baseline:
                span = f"[{start}, {end})" if start is not None else f"below {end}"
                msg = (
                    f"the files {span} changed since this commit was decided: "
                    f"{sorted(held ^ baseline)}; nothing was committed"
                )
                raise ValidationException(msg)

        return check

    def _paths_overlapping(self, start: int | None, end: int) -> set[str]:
        """The live files of the loaded snapshot holding an offset in
        `[start, end)`, by path. Called under `_lock`, inside `_commit`."""
        field = self._table.schema().find_field("litelink_offset")
        held = set()
        for data_file in self._live_data_files(self._table.current_snapshot()):
            low = from_bytes(field.field_type, data_file.lower_bounds[field.field_id])
            high = from_bytes(field.field_type, data_file.upper_bounds[field.field_id])
            if low < end and (start is None or high >= start):
                held.add(self._name(data_file.file_path))

        return held

    def expire_snapshots_older_than(self, cutoff: datetime) -> None:
        """Expire snapshot METADATA. Does not delete any file — see §6.

        Nothing to expire commits nothing. pyiceberg would otherwise commit an
        empty removal, a fresh `metadata.json` and a catalog swap, on every
        maintenance pass; on a published table that is a remote commit to
        learn nothing changed (#113).
        """

        def expire() -> None:
            if self.snapshots_older_than(cutoff):
                self._table.maintenance.expire_snapshots().older_than(cutoff).commit()

        self._commit(expire)

    def scan_range(self, start: int, end: int, schema: pa.Schema) -> pa.Table:
        """Read a staging offset slice as `schema`, without Iceberg's Arrow
        projection.

        This planning reader has no production caller. It plans against the
        pinned snapshot, then reads native Parquet through the shared reader
        used by `read_slice`; merges use `read_slice` with already-listed files
        instead of planning again (§6).

        PyIceberg 0.12 rebuilds lists/maps of structs without their null mask.
        The shared reader preserves parent validity (I17) with the read edge's
        null-aware cast. Retention removes whole files (§8), so no row deletes
        need applying here. Offset filters still prune row groups.

        `schema` is the log's declared table schema. Its types are the widths
        sealing writes. Logs are immutable (§9), but a 0.5 release's
        `add_column` could widen one in place. Each file is aligned by name:
        columns it predates read null, since 0.5 only added nullable columns,
        never renamed or dropped them.
        """
        scan = self._table.scan(row_filter=offset_in(start, end))
        tables = [
            _read_offsets(task.file.file_path, start, end, schema)
            for task in scan.plan_files()
        ]

        return pa.concat_tables(tables) if tables else schema.empty_table()

    def read_slice(
        self, data_file: DataFile, start: int, end: int, schema: pa.Schema
    ) -> pa.Table:
        """Read `[start, end)` of one data file this table listed, as `schema`,
        restored as `scan_range` restores each file it plans.

        What a merge reads its run with (§6), rather than `scan_range`. A scan
        plans the table to find its files, and planning reads the snapshot's
        manifest list and every entry of its manifest: once per input, a merge
        of N files decodes N × N entries, and reads them from a snapshot that
        `staging_snapshot_retention` expires and drains while a long pass runs
        (#243). The merge already holds its files as `DataFile`s, listed live
        under its claim, so planning adds no selection. Taking a `DataFile`
        rather than a path keeps this to files a table listed.

        `schema` uses the declared column widths so the row-group byte budget
        matches the native files; Iceberg's canonical large types would widen
        strings and move compaction's row-group cuts. Every slice of one merge
        must share that schema because the output file is written in the first
        slice's schema.
        """
        return _read_offsets(data_file.path, start, end, schema)

    def ensure_metadata_properties(self) -> None:
        """Apply the metadata-retention properties to a table that predates them."""
        missing = {
            key: value
            for key, value in METADATA_PROPERTIES.items()
            if self._table.properties.get(key) != value
        }
        if not missing:
            return

        self._commit(lambda: self._set_properties(missing))

    def set_properties(self, properties: dict[str, str]) -> None:
        """Commit table properties, publishing the pointer like any commit."""
        self._commit(lambda: self._set_properties(properties))

    def _set_properties(self, properties: dict[str, str]) -> None:
        with self._table.transaction() as transaction:
            transaction.set_properties(properties)


def _read_offsets(path: str, start: int, end: int, schema: pa.Schema) -> pa.Table:
    """`[start, end)` of the Parquet file at `path`, aligned and cast to `schema`
    (`LogTable.scan_range`, `LogTable.read_slice`)."""
    native = pq.read_table(
        path,
        # These are individual files in an unpartitioned log. A caller's
        # `key=value` ancestor is not a Hive partition.
        partitioning=None,
        filters=[("litelink_offset", ">=", start), ("litelink_offset", "<", end)],
    )
    # Parquet retains nested types and required children; the cast restores
    # declared types and nullability around null parents.
    aligned = pa.Table.from_arrays(
        [
            native.column(field.name)
            if field.name in native.column_names
            else _absent(field.type, native.num_rows)
            for field in schema
        ],
        names=schema.names,
    )
    restored = _cast_to(aligned.to_reader(), schema).read_all()

    return pa.Table.from_arrays(restored.columns, schema=schema)


class HintedTable(LogTable):
    """A published table followed through its `version-hint.text` rather than
    a catalog row: a retired log's (#181).

    A retired log's published table used to be frozen at retirement, so the
    catalog row its local directory kept named its current metadata for good.
    `litelink.truncate` now moves it on, from any machine and through no
    catalog this directory knows of, and the hint is the one record every
    commit updates (`publish_pointer`). So a reader follows the hint.

    Read-only: no catalog, so `_commit` has nothing to commit through.
    """

    def __init__(self, layout: Layout, prefix: str, options: S3Options) -> None:
        self._properties = options.resolved().catalog_properties()
        self._io = shared_file_io(self._properties, prefix)
        self._prefix = prefix
        super().__init__(None, layout, self._load(layout), prefix)  # ty: ignore

    def _load(self, layout: Layout) -> IcebergTable:
        location = _published_location(self._io, layout, self._prefix)
        if location is None:
            msg = f"no published table at {self._prefix!r}"
            raise PublishedAbsent(msg)

        return StaticTable.from_metadata(location, self._properties)

    def reload(self) -> None:
        """Re-read the hint, and the metadata only when the hint has moved."""
        with self._lock:
            location = _published_location(self._io, self._layout, self._prefix)
            if location is None or location == self._table.metadata_location:
                return

            self._table = StaticTable.from_metadata(location, self._properties)


def _commit_uuid(manifest_list: str) -> str | None:
    """The commit a manifest list belongs to, from pyiceberg's name for it.

    `snap-{snapshot id}-{attempt}-{commit uuid}.avro`, and the same uuid
    prefixes every manifest that commit wrote. None for a name of any other
    shape, such as one written by another engine.
    """
    name = manifest_list.rpartition("/")[2].removesuffix(".avro")
    commit = name[-36:]
    if not name.startswith("snap-") or len(commit) != 36 or name[-37] != "-":
        return None

    try:
        uuid.UUID(commit)
    except ValueError:
        return None

    return commit


def _plain(path: object) -> str:
    """Iceberg records `file://` URIs; the filesystem wants plain paths."""
    return str(path).removeprefix("file://")
