"""Local storage reclamation: compact, evict, expire (SPEC §6, §8, §12)."""

from __future__ import annotations

import json
import os
import random
import threading
import time
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import DataScan

import litelink
import litelink._claim as claims
import litelink._maintenance as maintenance
from litelink._claim import EVERYTHING, Claim, new_owner
from litelink._config import DEFAULT_COMPACT_SIZE
from litelink._handle import LogConfig, WriteHandle, validate
from litelink._layout import Layout
from litelink._maintenance import _covered, merges, stable_prefix, stretches
from litelink._table import DataFile
from tests.conftest import sqlite_backend
from tests.test_log import SCHEMA, open_log, read_all, rows

if TYPE_CHECKING:
    from collections.abc import Callable


def seal_files(log: WriteHandle, count: int, per_file: int = 4) -> None:
    """Produce `count` sealed files, each holding `per_file` rows."""
    for i in range(count):
        log.extend(rows(per_file, start=i * per_file))
        log.seal(flush=True)


def test_compaction_merges_adjacent_small_files(tmp_path: Path) -> None:
    with open_log(
        tmp_path, LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    ) as log:
        seal_files(log, 4)
        assert len(log._table.data_files()) == 4

        # The trailing run is still open; flushed, it merges now.
        log.compact(flush=True)

        log.advance()

        assert len(log._table.data_files()) == 1
        assert len(read_all(log)) == 16
        assert log.staging_extent() == (1, 17)


def test_compaction_needs_compact_min_files(tmp_path: Path) -> None:
    """Below the threshold the pass must leave the files alone."""
    with open_log(
        tmp_path, LogConfig(target_seal_size=1 << 30, compact_min_files=5)
    ) as log:
        seal_files(log, 4)
        log.advance()

        assert len(log._table.data_files()) == 4


def test_compaction_leaves_full_files_alone(tmp_path: Path) -> None:
    """A file already at the target on disk forms a run of its own.

    A one-byte target, which every file exceeds, is what makes this test about
    "already full" rather than about conversion. Under the default these files
    WOULD merge — correctly, into one published-shaped file. See
    `test_compaction_converts_sealed_files_into_larger_ones`.
    """
    config = LogConfig(
        target_seal_size=2048,
        target_compact_size=1,
        compact_min_files=2,
    )
    with open_log(tmp_path, config) as log:
        log.extend(rows(200))
        log.seal(flush=True)
        before = len(log._table.data_files())
        assert before >= 3, "the target must be crossed several times"

        log.advance()

        assert len(log._table.data_files()) == before


def test_compaction_output_is_re_sorted(tmp_path: Path) -> None:
    """§6 step 2: re-sorted, not merely concatenated."""
    import pyarrow.parquet as pq

    config = LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    with litelink.new(
        tmp_path, "s", schema=SCHEMA, sort_by=("event_ts",), config=config
    ) as log:
        for ts in (500, 100, 400, 200):
            log.append({"event_ts": ts, "key": "k", "payload": ""})
            log.seal(flush=True)

        # The trailing run is still open; flushed, it merges now.
        log.compact(flush=True)

        log.advance()

        merged = log._table.data_files()
        assert len(merged) == 1
        written = pq.read_table(merged[0].path)["event_ts"].to_pylist()
        assert written == [100, 200, 400, 500]


def test_compaction_preserves_every_row(tmp_path: Path) -> None:
    config = LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    with open_log(tmp_path, config) as log:
        seal_files(log, 5, per_file=3)
        before = read_all(log)

        log.advance()

        assert read_all(log) == before


def test_eviction_drops_files_past_staging_retention(tmp_path: Path) -> None:
    """§8. Eviction drops what the published table holds, and the rows stay
    readable from there — a local-only log publishes to a local directory (#98)."""
    config = LogConfig(
        # Every file final — at the target on its own — so this is about
        # retention, not about recompaction candidates, which eviction holds.
        target_compact_size=1,
        staging_retention=timedelta(microseconds=1),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.extend(rows(2, start=12))
        assert len(log._table.data_files()) == 3

        log.publish(flush=True)
        log.advance()

        assert log._table.data_files() == []
        # The buffer is untouched: retention governs the table, and buffer rows
        # are removed at seal and nowhere else (§8).
        assert log.buffered_rows() == 2
        assert len(read_all(log)) == 14, "every row, the evicted ones published"


def test_eviction_never_drops_what_is_not_published(tmp_path: Path) -> None:
    """I4 holds for every log (#98): a local-only log's retention used to
    delete the only copy, and now waits for `publish` like any other.

    Falsify by skipping the published table clamp in `Maintenance.evict`: every sealed
    file leaves, and twelve rows with it.
    """
    config = LogConfig(
        compact_min_files=99, staging_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.advance()

        assert len(log._table.data_files()) == 3, "nothing is published yet"
        assert len(read_all(log)) == 12


def test_no_eviction_without_staging_retention(tmp_path: Path) -> None:
    with open_log(tmp_path, LogConfig(compact_min_files=99)) as log:
        seal_files(log, 3)
        log.advance()

        assert len(log._table.data_files()) == 3
        assert len(read_all(log)) == 12


def test_expiry_drops_old_snapshots(tmp_path: Path) -> None:
    config = LogConfig(
        compact_min_files=99, staging_snapshot_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        assert log._table.snapshot_count() == 3

        log.advance()

        # The current snapshot is never expired, whatever its age.
        assert log._table.snapshot_count() == 1
        assert len(read_all(log)) == 12


def test_eviction_waits_for_the_published_table_to_hold_the_file(
    tmp_path: Path,
) -> None:
    """I4, and the only line of `advance` that is correctness (§5, §8).

    With a published table configured the local copy stops being the only one once the
    published table holds that FILE — a row `publish` writes when the copy exists, naming
    the bucket it went to (§4a). Not a watermark: one summarised the same facts
    and was the only boundary in the log that could move backwards.
    """
    # Every file final: this is about eviction, not recompaction candidates.
    config = LogConfig(staging_retention=timedelta(0), target_compact_size=1)
    log = litelink.new(
        tmp_path,
        "s",
        schema=SCHEMA,
        sort_by=("event_ts",),
        config=config,
        published="s3://bucket/prefix",
    )
    try:
        seal_files(log, 3)
        before = log.staging_files()

        assert before == 3

        # Nothing published yet: retention says evict everything, I4 says none.
        # `evict`, the routine under test: `advance` would also publish, to a
        # bucket this test never stands up.
        log.evict()

        assert log.staging_files() == before, "evicted with an empty published table"

        # The published table now holds the first file, and only that one.
        first = min(log._table.data_files(), key=lambda f: f.start)
        log._buffer.confirm_published(first.end - 1)
        log.evict()

        assert log.staging_files() == before - 1, "did not evict what was published"
    finally:
        log.close()


def test_reads_stay_correct_across_a_compaction(tmp_path: Path) -> None:
    """I8: once readable, a row stays readable."""
    config = LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.extend(rows(4, start=12))
        before = read_all(log)

        log.advance()

        assert read_all(log) == before
        assert [r[0] for r in read_all(log)] == list(range(1, 17))


def test_eviction_alone_does_not_free_disk(tmp_path: Path) -> None:
    """§12: local disk holds staging_retention + staging_snapshot_retention of data.

    Eviction removes a file from the current snapshot; the bytes stay on disk,
    referenced by the previous snapshot, until expiry deletes them. Conflating
    the two is how a disk-space calculation comes out a whole retention window
    short.
    """
    config = LogConfig(
        target_compact_size=1,  # every file final: eviction, not candidates
        compact_min_files=99,
        staging_retention=timedelta(microseconds=1),
        staging_snapshot_retention=timedelta(days=365),  # nothing may expire
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        local = tmp_path / "s" / "data"
        on_disk = {p.name for p in local.rglob("*.parquet")}
        assert len(on_disk) == 3

        log.publish(flush=True)
        log.advance()

        assert log._table.data_files() == [], "evicted from the table"
        assert {p.name for p in local.rglob("*.parquet")} == on_disk, (
            "still on disk, held by the pre-eviction snapshot"
        )

    with open_log(
        tmp_path,
        LogConfig(
            compact_min_files=99, staging_snapshot_retention=timedelta(microseconds=1)
        ),
    ) as log:
        log.advance()

        assert list((tmp_path / "s" / "data").rglob("*.parquet")) == [], (
            "expiry is what deletes bytes"
        )


def test_sweep_spares_an_in_flight_seal(tmp_path: Path) -> None:
    """The one unreferenced file that must survive.

    A seal writes its Parquet before committing it, so between those two steps
    the file is on disk and no snapshot names it. `sealing` is what tells the
    sweep it is not an orphan — without that guard, an advance() interleaved
    with a seal deletes the file the very next step is about to register.
    """
    config = LogConfig(
        compact_min_files=99, staging_snapshot_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        log.extend(rows(3))
        rel_path = log._layout.seal_path(1, 4, "tok")
        log._buffer.claim_seal(1, 4, rel_path)

        written = tmp_path / rel_path
        written.parent.mkdir(parents=True, exist_ok=True)
        written.write_bytes(b"not really parquet, but on disk and uncommitted")

        log.advance()

        assert written.exists(), "sweep deleted a file `sealing` had claimed"


def test_recovery_queues_a_crashed_compaction_by_name(tmp_path: Path) -> None:
    """§11: no snapshot was committed, so the output is dead — and it is named.

    The point is that recovery resolves one known path. Nothing scans a
    directory to discover that this file was garbage.

    QUEUED rather than unlinked, because the owner being recovered from may not
    be dead. A maintainer stalled past its lease can wake between the check and
    the removal and commit the very file about to be deleted, taking the whole
    range with it. The queue's drain re-reads what the table references at
    unlink time, so the last word belongs to a check made when the file is
    actually removed — the same route an abandoned seal has always taken.
    """
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        rel_path = log._layout.compaction_path(1, "deadbeef")
        log._buffer.claim_compaction(1, 4, rel_path)
        half_written = tmp_path / rel_path
        half_written.parent.mkdir(parents=True, exist_ok=True)
        half_written.write_bytes(b"a compaction that never committed")

    with open_log(tmp_path, config) as recovered:
        assert rel_path in recovered._buffer.queued_deletions()
        assert recovered._buffer.pending_compaction() is None

        recovered._maintenance.drain()

        assert not half_written.exists()
        # The inputs were never superseded, so the table is already correct.
        assert len(read_all(recovered)) == 4


def test_recovery_never_removes_a_file_the_table_adopted(tmp_path: Path) -> None:
    """The reason recovery queues instead of unlinking.

    An owner recovered from may still be alive — stalled past its lease — and
    can commit its output between the check and the removal. Here the file IS
    referenced, standing in for that commit having landed, and the drain must
    refuse it. Unlinking on the strength of an earlier read would take the
    whole range: the sources it superseded were queued before the commit and
    drain away behind it.
    """
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        live = log._table.data_files()[0]
        # Claimed as though a crashed compaction had produced it, while the
        # table in fact references it.
        log._buffer.claim_compaction(
            live.start, live.end, log._layout.relative(live.path)
        )

    with open_log(tmp_path, config) as recovered:
        recovered._maintenance.drain()

        assert Path(live.path).exists(), "a referenced file must survive recovery"
        assert len(read_all(recovered)) == 4


def tracked_paths(log: WriteHandle) -> set[Path]:
    """Every file the log can account for without listing a directory.

    Referenced by a live snapshot, claimed by an in-flight seal or compaction,
    or queued for deletion. If a file on disk is in none of these, nothing
    short of a filesystem walk could ever find it again.
    """
    tracked = {Path(path) for path in log._table.referenced_paths()}
    for pending in (log._buffer.pending_seal(), log._buffer.pending_compaction()):
        if pending is not None:
            tracked.add(log.root / pending[2])

    tracked |= {log.root / p for p in log._buffer.queued_deletions()}

    return tracked


def assert_nothing_untracked(log: WriteHandle) -> set[Path]:
    on_disk = set(log.root.rglob("data/**/*.parquet"))
    untracked = on_disk - tracked_paths(log)
    assert untracked == set(), f"{len(untracked)} file(s) findable only by scanning"

    return on_disk


def test_no_data_file_is_untracked_through_a_full_lifecycle(tmp_path: Path) -> None:
    """The property that lets reclamation be a keyed read instead of a walk.

    Every Parquet file this library creates must be findable from SQLite or
    from a live snapshot at all times — including mid-seal, mid-compaction, and
    while superseded files await their grace period. The test is allowed to
    walk the filesystem; the library is not.
    """
    config = LogConfig(
        target_seal_size=1 << 30,
        compact_min_files=2,
        staging_retention=timedelta(days=365),
        staging_snapshot_retention=timedelta(days=365),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 4)
        assert_nothing_untracked(log)

        # Flushed, because the trailing run is still open. Compacts; the
        # sources are superseded but not yet deletable.
        log.compact(flush=True)
        on_disk = assert_nothing_untracked(log)
        assert len(on_disk) == 5, "4 sources awaiting deletion, plus the merge"
        assert len(log._buffer.queued_deletions()) == 4

        # Mid-seal: written, not yet committed, claimed by `sealing`.
        log.extend(rows(3, start=16))
        rel_path = log._layout.seal_path(17, 20, "tok")
        log._buffer.claim_seal(17, 20, rel_path)
        log._write_and_commit(17, 20, rel_path)
        assert_nothing_untracked(log)


def test_manifests_a_commit_merged_away_are_reclaimed(tmp_path: Path) -> None:
    """#111: with manifest merging on, each seal writes an `-m0` manifest and
    folds it into an `-m1` before committing. Only the `-m1` is in a snapshot,
    so a reclaim that walks snapshots never found the `-m0`. On a long-running
    box that was 99% of them, and metadata grew with every seal.

    After expiry, the only unreferenced manifest left is the one the current
    snapshot's own commit merged away, which goes when that snapshot expires.

    Falsify by having `expire` enqueue `metadata_paths` instead of
    `expiring_paths`: one orphan per seal stays on disk.
    """
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 8)
        log._maintenance.expire()

        manifests = set(log.root.rglob("metadata/*-m*.avro"))
        referenced = {Path(path) for path in log._table.referenced_paths()}
        unreferenced = manifests - referenced
        assert len(unreferenced) <= 1, sorted(p.name for p in unreferenced)
        assert len(read_all(log)) == 32


def test_queued_files_are_deleted_once_the_grace_period_passes(tmp_path: Path) -> None:
    config = LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        # Flushed, because the trailing run is still open.
        log.compact(flush=True)
        assert len(log._buffer.queued_deletions()) == 3
        assert len(list((tmp_path / "s" / "data").rglob("*.parquet"))) == 4

    # Reopen with a grace period short enough that the queue is due. The
    # deadline is evaluated against the CURRENT setting, not one frozen at
    # enqueue time, so lowering it takes effect on what is already queued.
    impatient = LogConfig(
        target_seal_size=1 << 30,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(microseconds=1),
    )
    with open_log(tmp_path, impatient) as log:
        # Staging's files only: `advance` also publishes the merged file,
        # which lands under `published/`.
        log.advance()

        assert log._buffer.queued_deletions() == []
        assert len(list((tmp_path / "s" / "data").rglob("*.parquet"))) == 1
        assert len(read_all(log)) == 12


def test_a_referenced_file_is_never_deleted_by_the_drain(tmp_path: Path) -> None:
    """Belt and braces: the queue is a hint, a live reference is a veto."""
    config = LogConfig(
        compact_min_files=99, staging_snapshot_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        live = log._table.data_files()[0]
        # Queue a file that is still referenced, which the grace period alone
        # would happily let through.
        log._maintenance._enqueue([live.path])

        log.advance()

        assert Path(live.path).exists()
        assert len(read_all(log)) == 4


def test_iceberg_metadata_does_not_grow_without_bound(tmp_path: Path) -> None:
    """Iceberg's own bookkeeping leaks in two ways, neither self-correcting.

    metadata.json is written per commit and kept forever unless the table
    properties say otherwise. Manifest and manifest-list avro accumulate two
    per commit and survive expire_snapshots — verified against pyiceberg
    0.11.1. On a stream sealing every five minutes that is ~576 avro files a
    day that nothing would ever remove.
    """
    config = LogConfig(
        compact_min_files=99, staging_snapshot_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 8)
        # The staging table's, since `advance` now publishes too.
        staging = metadata_dir(log)
        avro_before = len(list(staging.glob("*.avro")))
        assert avro_before >= 8, "one manifest list per commit, at least"

        log.advance()
        log.advance()  # the second pass retires what the first only queued

        metadata = list(staging.glob("*.metadata.json"))
        assert len(metadata) <= 11, f"{len(metadata)} metadata files for 8 commits"
        assert len(list(staging.glob("*.avro"))) < avro_before, (
            "expired snapshots' manifests were never reclaimed"
        )
        assert len(read_all(log)) == 32, "the data is still readable"


def test_metadata_properties_are_applied_to_an_existing_table(tmp_path: Path) -> None:
    """A table created before these properties existed must pick them up."""
    open_log(tmp_path).close()

    # Reach past litelink to strip the property, standing in for a table created
    # before these defaults existed.
    layout = Layout(tmp_path, "s")
    catalog = SqlCatalog(
        "staging", uri=layout.catalog_uri, warehouse=layout.warehouse_uri
    )
    table = catalog.load_table("litelink.s")
    with table.transaction() as transaction:
        transaction.remove_properties("write.metadata.delete-after-commit.enabled")

    assert (
        "write.metadata.delete-after-commit.enabled"
        not in catalog.load_table("litelink.s").properties
    )

    with open_log(tmp_path) as reopened:
        assert (
            reopened._table.properties["write.metadata.delete-after-commit.enabled"]
            == "true"
        )


def test_counts_from_the_manifest_list_match_the_files(tmp_path: Path) -> None:
    """The summaries are a shortcut, so they have to agree with the long way.

    `file_count` and `record_count` read the manifest LIST, which summarises
    each manifest — one file, rather than opening every manifest to walk its
    entries. The risk is the arithmetic: live files are ADDED plus EXISTING, and
    compaction and eviction both leave DELETED tombstones behind that must not
    be counted.
    """
    config = LogConfig(
        target_compact_size=1,  # every file final: eviction, not candidates
        target_seal_size=1 << 40,
        compact_min_files=2,
        staging_retention=timedelta(microseconds=1),
    )

    with open_log(tmp_path, config) as log:
        table = log._table

        def agrees(stage: str) -> None:
            table._counts_at = table._span_at = None
            files = table.data_files()

            assert table.file_count() == len(files), stage
            assert table.record_count() == sum(f.rows for f in files), stage

        for i in range(4):
            log.extend(rows(50, start=i * 50))
            log.seal(flush=True)

        agrees("after seals")

        log._maintenance.compact()
        agrees("after compaction")

        log.extend(rows(50, start=200))
        log.seal(flush=True)
        agrees("seal after compaction")

        log.publish(flush=True)
        log._maintenance.evict()
        agrees("after eviction")

        assert table.file_count() == 0, "eviction removed everything"


def test_manifests_are_merged_rather_than_accumulated(tmp_path: Path) -> None:
    """One manifest per seal is what made the boundary read expensive.

    Each commit writes its own manifest, so N data files became N manifest avro
    files and deriving the boundary meant opening every one. Measured at 60
    files: 60 manifests and a 45 ms read, against 1 manifest and 2.3 ms merged.
    """
    config = LogConfig(compact_min_files=99)
    with open_log(tmp_path, config) as log:
        for i in range(8):
            log.extend(rows(20, start=i * 20))
            log.seal(flush=True)

        table = log._table._table
        snapshot = table.current_snapshot()
        assert snapshot is not None
        manifests = snapshot.manifests(table.io)

        assert log.staging_files() == 8, "eight seals, eight data files"
        assert len(manifests) < 8, (
            f"{len(manifests)} manifests for 8 files — not merging"
        )


def sized(*sizes: int) -> list[DataFile]:
    """Files of the given sizes on disk, adjacent and in order."""
    return [
        DataFile(
            path=f"{offset}.parquet", size=size, rows=1, start=offset, end=offset + 1
        )
        for offset, size in enumerate(sizes, start=1)
    ]


def test_full_files_stand_alone_and_split_the_rest_into_stretches() -> None:
    """A file at the target is never merged again; the files between full ones
    form stretches, and only the last can grow."""
    grouped = stretches(sized(10, 500, 10, 20, 300, 5), 100)

    assert [[f.size for f in st.files] for st in grouped] == [
        [10],
        [500],
        [10, 20],
        [300],
        [5],
    ]
    assert [st.open for st in grouped] == [False, False, False, False, True]


def test_the_open_stretch_merges_every_step() -> None:
    """The in-progress file absorbs the files after it once they add up to a
    step (#162); a closed stretch merges at `compact_min_files`. Nothing here
    is published: the floor is past every file."""
    unpublished = 1

    def due(*sizes: int, min_files: int = 4, flush: bool = False) -> list[int]:
        found = []
        for st in stretches(sized(*sizes), 100):
            for run in merges(st, 100, 12, min_files, unpublished, flush=flush):
                found.append(len(run))

        return found

    assert due(60, 5, 6) == [], "11 is under the step of 12"
    assert due(60, 5, 6, flush=True) == [3], "unless flushed"
    assert due(60, 5, 6, 2) == [4], "13 reaches the step"
    assert due(5, 6, 200, min_files=3) == [], "two files, three needed"
    assert due(5, 6, 200, min_files=2) == [2]


def test_an_unpublished_file_never_grows_a_published_one() -> None:
    """Once the in-progress file holds published rows, it absorbs published
    files only: folding in a seal nobody has published would leave those rows
    only inside an unfinished file, which the next flush would have to upload.
    The seals after the floor wait for a flush, or merge on their own once they
    fill a target, so a log that stops flushing is never stuck."""
    files = sized(40, 10, 10, 10, 10)
    floor = files[3].start  # the first three are published

    (st,) = stretches(files, 100)
    assert merges(st, 100, 12, 2, floor, flush=False) == [files[:3]]
    assert merges(st, 100, 12, 2, floor, flush=True) == [files[:3]], (
        "not even under flush"
    )

    stuck = sized(40, 10, 30, 30, 30, 30)
    (st,) = stretches(stuck, 100)
    floor = stuck[2].start
    runs = merges(st, 100, 1000, 2, floor, flush=False)
    assert runs == [stuck[2:]], "a whole target of unpublished seals goes alone"


def test_the_open_stretch_grows_at_max_files_candidates() -> None:
    """`compact_max_files` counts the published candidates after the
    in-progress file: at that many it grows, however far below the step they
    are, and one fewer leaves it as it is."""
    files = sized(40, 1, 1, 1)
    floor = files[-1].end  # everything is published
    (st,) = stretches(files, 100)

    def runs(max_files: int | None) -> list[list[DataFile]]:
        return merges(st, 100, 50, 2, floor, flush=False, max_files=max_files)

    assert runs(None) == [], "3 bytes is under the step of 50"
    assert runs(3) == [files], "three candidates reach three"
    assert runs(2) == [files], "and pass two"
    assert runs(4) == [], "three candidates are one short of four"


def test_max_files_counts_only_published_candidates() -> None:
    """A seal above the floor is neither counted nor folded (#162): it waits
    for a flush to publish it. The seals above the floor still merge on their
    own once they fill a target."""
    files = sized(40, 1, 1, 1, 1, 1)
    floor = files[3].start  # the in-progress file and two candidates
    (st,) = stretches(files, 100)

    assert merges(st, 100, 50, 2, floor, flush=False, max_files=2) == [files[:3]], (
        "two published candidates, and only those folded"
    )
    assert merges(st, 100, 50, 2, floor, flush=False, max_files=3) == [], (
        "the three seals above the floor do not count"
    )

    stuck = sized(40, 1, 1, 30, 30, 30, 30)
    (st,) = stretches(stuck, 100)
    floor = stuck[3].start
    assert merges(st, 100, 1000, 2, floor, flush=False, max_files=2) == [
        stuck[:3],
        stuck[3:],
    ], "the seals above the floor go alone at a whole target, as before"


def test_an_owed_in_progress_file_waits_for_its_swap() -> None:
    """With `compact_max_files` set, an in-progress file still owed its swap
    grows by neither trigger, nor by flush; without it, the step still grows
    it, as before."""
    files = sized(40, 30, 30)
    floor = files[-1].end
    (st,) = stretches(files, 100)

    def runs(max_files: int | None, *, flush: bool = False) -> list[list[DataFile]]:
        return merges(
            st, 100, 50, 2, floor, flush=flush, max_files=max_files, head_owed=True
        )

    assert runs(2) == [], "the count is reached, the swap is not"
    assert runs(5) == [], "the step is reached, the swap is not"
    assert runs(5, flush=True) == [], "nor under flush"
    assert runs(None) == [files], "without the setting the step grows it"
    assert merges(st, 100, 50, 2, floor, flush=False, max_files=2, head_owed=False) == [
        files
    ], "swapped, it grows"


def test_compact_max_files_round_trips_and_is_validated(tmp_path: Path) -> None:
    """Persisted with the log's policy like `target_compact_size`: it survives
    `to_json`/`from_json` and a reopen, a record written before it reads as
    None, and only None or an integer of at least 1 is accepted."""
    config = LogConfig(compact_max_files=7)
    assert LogConfig.from_json(config.to_json()) == config
    assert json.loads(config.to_json())["compact_max_files"] == 7

    older = json.loads(LogConfig().to_json())
    del older["compact_max_files"]
    assert LogConfig.from_json(json.dumps(older)).compact_max_files is None

    with open_log(tmp_path) as log:
        log.set_config(replace(log.config, compact_max_files=3))

    with litelink.open(tmp_path, "s") as log:
        assert log.config.compact_max_files == 3

    for good in (None, 1, 60):
        validate(SCHEMA, (), LogConfig(compact_max_files=good), None)

    for bad in (0, -1, True, "3", 2.0):
        with pytest.raises(ValueError, match="compact_max_files"):
            validate(SCHEMA, (), LogConfig(compact_max_files=bad), None)  # ty: ignore[invalid-argument-type]

    with open_log(tmp_path / "other") as log, pytest.raises(ValueError):
        log.set_config(replace(log.config, compact_max_files=0))


def test_the_open_stretch_is_never_settled() -> None:
    """Files not yet written will join it — pushing it now would publish
    something compaction will replace."""
    assert stable_prefix(sized(60, 60, 20), 100, 3) == 0


def test_a_full_file_settles_what_compaction_leaves_before_it() -> None:
    """A closed stretch under `compact_min_files` will never be merged, so it is
    settled, and so is the full file after it."""
    assert stable_prefix(sized(60, 60, 100), 100, 3) == 3


def test_nothing_before_a_mergeable_run_is_settled() -> None:
    """Compaction is about to rewrite it, and the watermark is a prefix, so the
    files ahead of it cannot be published past it either."""
    assert stable_prefix(sized(200, 200, 10, 10, 10), 100, 2) == 2


def test_a_stranded_small_file_is_still_settled() -> None:
    """The regression that made a single explicit seal block the published table
    forever. A small file between full neighbours can never be merged, so
    waiting for it to grow waits forever, and the watermark never advances past
    it again."""
    assert stable_prefix(sized(200, 5, 200, 150), 100, 2) == 4


def test_eviction_outlives_the_snapshot_that_added_the_file(tmp_path: Path) -> None:
    """`staging_retention` must not depend on `staging_snapshot_retention`.

    A file's age came from the snapshot that added it, and expiry deletes that
    snapshot — after which the file was in no age map at all, `evict` could not
    classify it as stale, and it stayed on local disk for ever.

    The two settings are sized by unrelated things: §6 says `staging_snapshot_retention`
    must exceed the longest SCAN, §8 says `staging_retention` must exceed the
    longest hot LOOKBACK. So the ordinary configuration has expiry running in
    minutes and retention in days — and every file lost its age long before it
    was old enough to evict. Retention silently did nothing.
    """
    config = LogConfig(
        target_compact_size=1,  # every file final: eviction, not candidates
        target_seal_size=1 << 30,
        compact_min_files=2,
        staging_retention=timedelta(microseconds=1),
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 4)
        files = log._table.data_files()
        assert len(files) == 4
        log.publish(flush=True)

        # A commit AFTER the last seal, which is what makes every remaining
        # file's adding snapshot expirable. Iceberg always keeps the current
        # snapshot, so without this the newest file stays dateable and drags
        # the rest out with it — which is why the fault only appears once a log
        # has been running a while, and never in a test that just seals.
        # Eviction itself is the commit that does it in practice.
        log._table.evict_below(files[0].end)
        log._maintenance.expire()

        remaining = log._table.data_files()
        assert remaining, "the fixture must leave files behind to evict"
        assert not set(log._table.snapshot_ages()) & {f.path for f in remaining}, (
            "the fixture must leave every remaining file undateable"
        )

        log._maintenance.evict()

        assert log._table.data_files() == [], (
            "a file whose adding snapshot has expired must still be evictable"
        )


def test_compaction_converts_sealed_files_into_larger_ones(tmp_path: Path) -> None:
    """The job the split gives it: seal at the size a hot read wants to scan,
    compact to the size object storage wants to receive — on disk, where the
    target is stated, and AT it (#162): a file is cut on the writer's own
    `tell()`, so it lands at the target rather than under it, overshooting by at
    most the row group that crossed it."""
    config = LogConfig(
        target_seal_size=4096,
        target_compact_size=1 << 30,
        # Small, so a file can be cut every few seals: it ends only between
        # row groups.
        target_row_group_size=4096,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        log.extend(rows(1200))
        log.seal()
        sealed = log._table.data_files()
        assert len(sealed) >= 6, "several full seals to convert"

        # Room for about three seals per file, on disk.
        seal = max(f.size for f in sealed)
        target = 3 * seal
        log.set_config(replace(config, target_compact_size=target))
        log.advance()

        *finished, last = log._table.data_files()
        assert finished, "compaction must finish a file"
        assert all(target <= f.size < target + 2 * seal for f in finished), (
            "a finished file is at the target, overshooting by one row group"
        )
        # The last is the in-progress file, or finished too when the final row
        # group happened to carry it past the target.
        assert last.size < target + 2 * seal
        assert log.scan().read_all().num_rows == 1200


def test_compaction_streams_a_row_group_at_a_time(tmp_path: Path) -> None:
    """`target_row_group_size` is what compaction holds and sorts, not the
    file: each row group is sorted by `sort_by` on its own and covers a narrow
    slice of offsets, while the file as a whole is not re-sorted."""
    config = LogConfig(
        target_seal_size=4096,
        target_row_group_size=8192,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
    )
    with litelink.new(
        tmp_path, "s", schema=SCHEMA, sort_by=("event_ts",), config=config
    ) as log:
        # Timestamps that fall as offsets rise, so a sort is visible.
        log.extend(
            [
                {"event_ts": 10_000 - i, "key": "k", "payload": "x" * 20}
                for i in range(1200)
            ]
        )
        log.seal()
        assert len(log._table.data_files()) >= 4

        # The trailing run is still open; flushed, it merges now.
        log.compact(flush=True)

        log.advance()

        (merged,) = log._table.data_files()
        parquet = pq.ParquetFile(merged.path)
        assert parquet.metadata.num_row_groups > 1, "one row group per 8 KiB"
        previous_high = -1
        for g in range(parquet.metadata.num_row_groups):
            group = parquet.read_row_group(g)
            stamps = group["event_ts"].to_pylist()
            offsets = group["litelink_offset"].to_pylist()
            assert stamps == sorted(stamps), "each row group sorted by sort_by"
            assert min(offsets) > previous_high, "row groups follow offset order"
            previous_high = max(offsets)

        assert log.scan().read_all().num_rows == 1200


def test_only_compacted_files_are_eligible_for_the_published_table(
    tmp_path: Path,
) -> None:
    """Eligibility falls out of the existing rule, with nothing added.

    `publish` pushes what compaction has finished with. Raise the compaction
    target above the seal size and a freshly sealed file is a merge candidate
    by definition — so it is not settled, and not published, until it has been
    converted. No separate eligibility flag, and no way for the two to disagree
    about which files are still in play.
    """
    config = LogConfig(
        target_seal_size=4096,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        log.extend(rows(200))
        log.seal()
        sealed = log._table.data_files()

        settled = stable_prefix(
            sealed,
            config.compact_size,
            config.compact_min_files,
        )

        assert settled == 0, (
            "sealed files are merge candidates, so none may be published yet"
        )


def test_the_compaction_target_defaults_to_iceberg_s(tmp_path: Path) -> None:
    """Conversion is on by default, including with no published table.

    File count is a read cost locally too: every file a query cannot prune is
    opened, which a wide scan pays per file.
    """
    config = LogConfig(target_seal_size=4096, compact_min_files=2)

    assert config.compact_size == DEFAULT_COMPACT_SIZE == 512 * 1024 * 1024

    with open_log(
        tmp_path, replace(config, staging_snapshot_retention=timedelta(0))
    ) as log:
        log.extend(rows(1200))
        log.seal()
        before = len(log._table.data_files())
        assert before >= 4

        # The trailing run is still open; flushed, it merges now.
        log.compact(flush=True)

        log.advance()

        assert len(log._table.data_files()) < before, (
            "the conversion must run without a published table configured"
        )
        assert log.scan().read_all().num_rows == 1200


def test_an_empty_row_group_row_ceiling_is_refused() -> None:
    config = LogConfig(target_row_group_rows=0)
    with pytest.raises(ValueError, match="target_row_group_rows"):
        validate(SCHEMA, (), config, None)


def test_a_step_outside_the_target_is_refused() -> None:
    for step in (0, 101):
        config = LogConfig(target_compact_size=100, target_compact_step_size=step)
        with pytest.raises(ValueError, match="target_compact_step_size"):
            validate(SCHEMA, (), config, None)


def test_the_tighter_staging_limit_wins(tmp_path: Path) -> None:
    """Both limits are ceilings: a day's window would keep every file here,
    and the cap keeps only the newest that fit."""
    config = LogConfig(
        target_compact_size=1,  # every file final: eviction, not candidates
        target_seal_size=1 << 30,
        staging_retention=timedelta(days=1),
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 6)
        log.publish(flush=True)
        files = log._table.data_files()
        cap = files[-1].size + files[-2].size
        log.set_config(replace(config, staging_max_bytes=cap))
        log._maintenance.evict()

        kept = log._table.data_files()
        assert [f.path for f in kept] == [f.path for f in files[-2:]], (
            "the newest files that fit under the cap stay, nothing more"
        )
        assert len(read_all(log)) == 24, "the evicted rows read from published"


def test_an_empty_byte_cap_is_refused() -> None:
    with pytest.raises(ValueError, match="staging_max_bytes"):
        validate(SCHEMA, (), LogConfig(staging_max_bytes=0), None)


def test_a_log_that_kept_everything_is_bounded_by_the_default_cap(
    tmp_path: Path,
) -> None:
    """`staging_retention=None` was "keep everything", and the default, before
    the cap existed. A config stored then has no `staging_max_bytes`, which
    reads as the default — so such a log is bounded with nothing to change."""
    from litelink._buffer import CONFIG_KEY
    from litelink._config import DEFAULT_STAGING_MAX_BYTES

    with open_log(tmp_path, LogConfig()) as log:
        stored = json.loads(log._buffer.get_meta(CONFIG_KEY) or "{}")
        stored["staging_retention"] = None
        del stored["staging_max_bytes"]
        stored["staging_rows"] = 1000  # retired; ignored
        log._buffer.set_meta(CONFIG_KEY, json.dumps(stored))

    with open_log(tmp_path) as log:
        assert log.config.staging_retention is None
        assert log.config.staging_max_bytes == DEFAULT_STAGING_MAX_BYTES


def test_unbounded_staging_is_refused() -> None:
    config = LogConfig(staging_retention=None, staging_max_bytes=None)
    with pytest.raises(ValueError, match="staging_max_bytes"):
        validate(SCHEMA, (), config, None)


def test_an_empty_row_group_size_is_refused() -> None:
    config = LogConfig(target_row_group_size=0)
    with pytest.raises(ValueError, match="target_row_group_size"):
        validate(SCHEMA, (), config, None)


def test_the_passes_can_be_run_separately(tmp_path: Path) -> None:
    """`advance` is one call for all three; the parts are callable alone.

    Their costs differ by orders of magnitude now that conversion reads and
    rewrites whole files while eviction and expiry are metadata commits, so a
    deployment may want them on different schedules. Running them separately
    has to reach the same state as running them together.
    """
    config = LogConfig(
        target_seal_size=4096,
        target_compact_size=8 * 4096,
        compact_min_files=2,
        staging_retention=timedelta(microseconds=1),
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        log.extend(rows(1200))
        log.seal()
        before = len(log._table.data_files())
        assert before >= 4

        log.compact(flush=True)
        converted = len(log._table.data_files())
        assert converted < before, "compaction must run on its own"

        log.publish(flush=True)
        log.evict()
        log.reclaim()

        # All but the in-progress file, which stays local until it is
        # finished and swapped (#162).
        assert len(log._table.data_files()) <= 1, "eviction must run on its own"
        # Every row still reads: the evicted ones from the published table,
        # the unsealed tail from the buffer, which eviction never touches.
        assert log.scan().read_all().num_rows == 1200
        assert log.buffered_rows() > 0, "the tail never reached the seal target"


def test_a_pass_defers_to_a_claim_over_the_range_it_wanted(tmp_path: Path) -> None:
    """Exclusion is by range now, not by role (§4a).

    What stops two maintainers compacting the same run to the same
    deterministic path — a torn file rather than a conflict Iceberg could
    resolve — is that the second finds the range claimed. It skips rather than
    raising: another owner working there is ordinary, not an error, and the
    work is still there next pass.
    """
    with open_log(
        tmp_path, LogConfig(target_seal_size=4096, compact_min_files=2)
    ) as log:
        seal_files(log, 3)
        before = len(log._table.data_files())

        assert before >= 2

        held = log._lease("maintain")

        assert held.acquire()

        try:
            log.compact(flush=True)

            assert len(log._table.data_files()) == before, (
                "compacted a range another owner had claimed"
            )
        finally:
            held.release()

        log.compact(flush=True)

        assert len(log._table.data_files()) < before, "did not compact once free"


def test_two_owners_compact_disjoint_ranges_at_once(tmp_path: Path) -> None:
    """The point of claiming a range instead of a role (§4a).

    Two operations on disjoint offsets commute, so nothing needs to serialise
    them. Under one lease per role the second waited on the first for the whole
    of its work — reading and rewriting Parquet, none of which touches anything
    the other reads.
    """
    with open_log(
        tmp_path, LogConfig(target_seal_size=4096, compact_min_files=2)
    ) as log:
        seal_files(log, 4)
        files = sorted(log._table.data_files(), key=lambda f: f.start)

        assert len(files) >= 4

        # One owner is working on the bottom of the log.
        low = log._buffer.claim("compact", files[0].start, files[1].end, "other-owner")

        assert low.acquire()

        try:
            # A second owner claims the top, and is not refused.
            high = log._buffer.claim("compact", files[2].start, files[-1].end, "mine")

            assert high.acquire(), "disjoint ranges must not exclude each other"

            high.release()

            # Overlapping, and it is.
            clash = log._buffer.claim("compact", files[1].start, files[2].end, "mine")

            assert not clash.acquire(), "overlapping ranges must exclude"
        finally:
            low.release()


def test_eviction_only_ever_removes_whole_files(tmp_path: Path) -> None:
    """A row floor lands mid-file; the boundary must not.

    `evict_below` filters by ROW, so a boundary inside a file makes pyiceberg
    rewrite it copy-on-write — and the replacement lands at a path this library
    never learns, which breaks the rule every reclamation rests on: a file's
    path is in SQLite before the file exists (I2). The superseded original is
    left out of the deletion queue too, so once expiry drops the snapshots
    naming it, nothing can name it again. `drain` is a keyed read and this
    design refuses directory scans, so it is unreclaimable for good.

    The age limit is file-aligned — it is some file's `end` — and so are the
    size limit and the published table clamp; the snap to a file edge is the
    guard that keeps it so for whatever bound comes next.
    """
    config = LogConfig(
        target_seal_size=1 << 30,
        target_compact_size=1 << 30,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 5)
        files = log._table.data_files()
        before = {f.path for f in files}
        assert len(before) == 5

        # A cap of a file and a half: the raw bound falls inside a file.
        log.set_config(
            replace(
                config,
                staging_retention=None,
                staging_max_bytes=files[-1].size * 3 // 2,
            )
        )
        log._maintenance.evict()

        after = log._table.data_files()
        assert {f.path for f in after} <= before, (
            "eviction must not introduce a file, which is what a copy-on-write "
            "rewrite of a straddling file would do"
        )
        # Whole files only: every survivor keeps the exact range it was sealed
        # with.
        assert after, "the newest file fits under the cap"
        assert all(f.rows == 4 for f in after), "a file was split by the boundary"


def test_compaction_will_not_merge_across_a_push_in_flight(
    tmp_path: Path,
) -> None:
    """A copy that is intended but not confirmed is coverage the swap cannot
    replace (#160): it may land with cuts of its own. Merging across it would
    leave a staging file straddling what the published table then holds, and
    nothing re-cuts a staging straddler. So compaction leaves everything below
    an unconfirmed intent alone."""
    config = LogConfig(
        target_seal_size=4096,
        target_compact_size=8 * 4096,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
    )
    log = litelink.new(
        tmp_path,
        "s",
        schema=SCHEMA,
        sort_by=("event_ts",),
        config=config,
        published="s3://bucket/prefix",
    )
    try:
        log.extend(rows(1200))
        log.seal()
        files = sorted(log._table.data_files(), key=lambda f: f.start)

        assert len(files) >= 4

        # A push of the first two is in flight.
        for f in files[:2]:
            log._buffer.intend_file(f"s3://bucket/prefix/{f.path}", f.start, f.end, 1)

        boundary = files[1].end - 1
        log.compact(flush=True)

        merged = log._table.data_files()

        assert {f.path for f in files[:2]} <= {f.path for f in merged}, (
            "files under an unconfirmed intent are not merged"
        )
        assert all(f.start > boundary or (f.end - 1) <= boundary for f in merged)
        assert log.scan().read_all().num_rows == 1200
    finally:
        log.close()


def test_a_gap_in_the_published_table_stops_the_walk(tmp_path: Path) -> None:
    """Coverage must join adjacent ranges without inventing rows between them:
    the watermark covers the first file, an in-flight copy the third, and
    nothing the second."""
    log = litelink.new(
        tmp_path,
        "s",
        schema=SCHEMA,
        sort_by=("event_ts",),
        published="s3://bucket/prefix",
    )
    with log:
        seal_files(log, 3, per_file=4)
        files = sorted(log._table.data_files(), key=lambda f: f.start)

        # The first file, then a hole, then the third.
        log._buffer.confirm_published(files[0].end - 1)
        log._buffer.intend_file(
            "s3://bucket/prefix/s/data/c.parquet", files[2].start, files[2].end, 1
        )

        for include_intents in (False, True):
            assert (
                log._maintenance.published_prefix(
                    files, include_intents=include_intents
                )
                == files[0].end
            ), "a range the published table does not hold must stop the walk"


def test_a_merge_will_not_resurrect_rows_evicted_since_it_chose_its_run(
    tmp_path: Path,
) -> None:
    """A claim taken after the premise was read isolates nothing on its own.

    Compaction lists the files once and claims per run, so eviction can claim
    that range, commit its removal and release it in between. The sources are
    still on disk under I6's grace, so the merge reads them happily and
    `_commit` retries the swap onto the fresh table — committing evicted rows
    back into the log, with a fresh `named_at` that shields them for another
    whole retention period.
    """
    config = LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        run = sorted(log._table.data_files(), key=lambda f: f.start)
        rows_before = len(read_all(log))

        assert len(run) == 3

        # Eviction happened after this run was chosen and before the merge
        # takes its claim.
        log._table.evict_below(run[0].end)
        remaining = len(read_all(log))

        assert remaining < rows_before, "the setup must actually evict"

        log._maintenance._rewrite_run(log._table, run)

        assert len(read_all(log)) == remaining, (
            "the merge put back rows eviction had removed"
        )


# -- a merge over a long run: read by name, renewed by time, fresh commit -------


def merge_due(tmp_path: Path, files: int, **config: Any) -> WriteHandle:
    """A log of `files` small seals whose open stretch is due at once: a 1 KiB
    step decides WHEN, not what is read."""
    log = open_log(
        tmp_path,
        LogConfig(target_seal_size=1 << 30, target_compact_step_size=1024, **config),
    )
    seal_files(log, files)

    return log


def offsets(log: WriteHandle) -> list[int]:
    return sorted(log.scan().read_all()["litelink_offset"].to_pylist())


def on_read(
    monkeypatch: pytest.MonkeyPatch,
    before: dict[int, Callable[[], None]] | None = None,
    after: Callable[[int], None] | None = None,
) -> list[int]:
    """Hook each Parquet read a merge makes of an input: `before[n]` runs before
    the n-th (from 1), `after(n)` after each. Reads the hooks themselves make
    are passed straight through, so another handle can work inside one."""
    real = pq.read_table
    count: list[int] = []
    busy: list[bool] = []

    def read_table(*args: Any, **kwargs: Any) -> pa.Table:
        if busy:
            return real(*args, **kwargs)

        busy.append(True)
        try:
            n = len(count) + 1
            if before is not None and n in before:
                before[n]()

            out = real(*args, **kwargs)
            count.append(n)
            if after is not None:
                after(n)

        finally:
            busy.clear()

        return out

    monkeypatch.setattr(pq, "read_table", read_table)

    return count


def test_a_merge_plans_the_table_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A merge reads each input from the `DataFile` its run names, so writing it
    plans the table not at all. Planning per input decodes the whole manifest
    each time: N × N entries for N inputs, 99% of an hour-long pass at 4,000
    files (#243).

    Falsify by reading each slice through `scan_range` again in `_write_merge`:
    one plan per input, 40.
    """
    with merge_due(tmp_path, 40) as log:
        writing: list[bool] = []
        plans: list[int] = []
        real_plan = DataScan.plan_files
        real_write = maintenance.Maintenance._write_merge

        def plan_files(self: DataScan) -> Any:
            if writing:
                plans.append(1)

            return real_plan(self)

        def write_merge(self: maintenance.Maintenance, *args: Any) -> Any:
            writing.append(True)
            try:
                return real_write(self, *args)
            finally:
                writing.clear()

        monkeypatch.setattr(DataScan, "plan_files", plan_files)
        monkeypatch.setattr(maintenance.Maintenance, "_write_merge", write_merge)
        log.compact()

        assert log.staging_files() == 1, "the run must have merged"
        assert len(plans) == 0, f"planned the table {len(plans)} times mid-merge"
        assert offsets(log) == list(range(1, 161))


def test_a_merge_outlives_the_snapshot_it_started_from(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another process seals, expires and drains while the merge reads, as the
    clean role does once a pass outlasts `staging_snapshot_retention` (I6). The
    merge reads its files by name, so the drained manifest list of the snapshot
    it started from is never opened, and it commits.

    Falsify by reading each slice through `scan_range` in `_write_merge`: the
    next input's plan opens the drained `snap-*.avro` (`FileNotFoundError`).
    """
    with merge_due(tmp_path, 12, staging_snapshot_retention=timedelta(0)) as log:

        def expire_and_drain() -> None:
            with litelink.open(tmp_path, "s") as other:
                other.extend(rows(1, start=999))
                other.seal(flush=True)
                other.reclaim("staging")

        on_read(monkeypatch, before={3: expire_and_drain})
        log.compact()

        assert log.staging_files() == 2, "the run merged, and the late seal stands"
        assert offsets(log) == list(range(1, 50)), "every offset once, the late one too"


def test_a_merge_commits_after_its_starting_snapshot_expired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another process seals and expires (no drain) between the merge's writing
    and its commit. The swap is built on the table re-read before it, so its
    retry after losing to the seal starts from a snapshot that still exists.

    Falsify by deleting the `table.reload()` before the premise check in
    `_commit_merge`: the swap is built on the snapshot the pass started from,
    loses to the seal, and pyiceberg's retry raises `ValidationException:
    Cannot find starting snapshot`.
    """
    with merge_due(tmp_path, 12) as log:
        real = maintenance.Maintenance._commit_merge

        def commit_merge(self: maintenance.Maintenance, *args: Any) -> None:
            with litelink.open(tmp_path, "s") as other:
                other.extend(rows(1, start=999))
                other.seal(flush=True)
                other._table.expire_snapshots_older_than(datetime.now(UTC))

            real(self, *args)

        monkeypatch.setattr(maintenance.Maintenance, "_commit_merge", commit_merge)
        log.compact()

        assert log.staging_files() == 2, "the run merged, and the late seal stands"
        assert offsets(log) == list(range(1, 50))
        assert not log._buffer.pending_outputs(), "the merge's claim is cleared"


def test_a_slow_merge_keeps_its_claim_against_an_opening_handle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """31 s pass between inputs, past the 30 s TTL, and after the second input
    another handle opens the log, as a seal role restarted after an OOM kill
    does. Opening recovers every lapsed claim; the merge renews by time after
    each input, so its claim is live, and `recover()` leaves its output alone.

    Falsify by not calling `renewal()` after each read in `_write_merge`: the
    only renewal is per row group, one for all 12 inputs, so the claim has
    lapsed, the opening handle takes it and queues the output, and the merge
    raises `lost the claim on this range mid-pass`.
    """
    with merge_due(tmp_path, 12) as log:
        skew = [0.0]
        real_now, real_monotonic = claims._now_ms, time.monotonic
        # Both clocks, as real time passing moves both: the claim's expiry
        # is on `_now_ms`, the renewal's schedule on `time.monotonic`.
        monkeypatch.setattr(claims, "_now_ms", lambda: real_now() + int(skew[0] * 1000))
        monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + skew[0])

        def opened() -> None:
            litelink.open(tmp_path, "s").close()

        def slow(_: int) -> None:
            skew[0] += 31.0

        reads = on_read(monkeypatch, before={3: opened}, after=slow)
        log.compact()

        assert len(reads) == 12, "one read per input"
        assert log.staging_files() == 1, "the merge committed"
        (merged,) = log._table.data_files()
        assert Path(merged.path).exists()
        queued = set(log._buffer.queued_deletions())
        assert log._maintenance._key(merged.path) not in queued, (
            "the opening handle recovered the live merge's output"
        )
        assert offsets(log) == list(range(1, 49))


def test_a_merge_aborts_when_its_run_changed_before_the_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run file leaves the table between the merge's writing and its commit,
    through an eviction that took no claim. The merge re-reads the table and
    finds the live files over its range are no longer its run: it commits
    nothing, queues its outputs, and puts back no evicted row (I8).

    Without the re-read, pyiceberg refuses this swap too, by raising
    (`ValidationException: Deleted data files were found`): it validates from
    the snapshot the pass started on. The re-read narrows that window to
    milliseconds, so the premise check is what refuses it. Falsify by deleting
    the check in `_commit_merge` and keeping the reload: the swap commits the
    evicted rows back.
    """
    with merge_due(tmp_path, 12) as log:
        run = log._table.data_files()
        real = maintenance.Maintenance._commit_merge
        written: list[list[tuple[str, int, int, int]]] = []

        def commit_merge(
            self: maintenance.Maintenance,
            table: Any,
            files: list[DataFile],
            outputs: list[tuple[str, int, int, int]],
            renew: Any,
        ) -> None:
            written.append(outputs)
            with litelink.open(tmp_path, "s") as other:
                other._table.evict_below(run[2].end)

            real(self, table, files, outputs, renew)

        monkeypatch.setattr(maintenance.Maintenance, "_commit_merge", commit_merge)
        log.compact()

        log._table.reload()
        assert [f.path for f in log._table.data_files()] == [f.path for f in run[3:]]
        assert offsets(log) == list(range(run[3].start, 49)), "no evicted row is back"
        (outputs,) = written
        queued = set(log._buffer.queued_deletions())
        assert outputs, "the merge wrote before it re-read"
        assert all(rel in queued for rel, _, _, _ in outputs), "outputs left unnamed"
        assert not log._buffer.pending_outputs(), "the merge's claim is cleared"


def test_a_merge_aborts_when_a_file_is_added_inside_its_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unclaimed addition after reading must survive the range swap (I8).

    Falsify by checking only that the run is a subset of the live files:
    all inputs remain, but the swap drops the added file and its rows.
    """
    with merge_due(tmp_path, 12) as log:
        run = log._table.data_files()
        added = tmp_path / "added.parquet"
        native = pq.read_table(run[2].path, partitioning=None)
        real = maintenance.Maintenance._commit_merge
        written: list[list[tuple[str, int, int, int]]] = []
        snapshots: list[tuple[str, tuple[int, int] | None]] = []

        def commit_merge(
            self: maintenance.Maintenance,
            table: Any,
            files: list[DataFile],
            outputs: list[tuple[str, int, int, int]],
            renew: Any,
        ) -> None:
            written.append(outputs)
            with litelink.open(tmp_path, "s") as other:
                # Deliberately bypass the claim, as the defensive guard covers.
                other._maintenance._enqueue([str(added)])
                pq.write_table(native, added)
                other._table.register([str(added)])
                snapshots.append(other._table.snapshot())

            real(self, table, files, outputs, renew)

        monkeypatch.setattr(maintenance.Maintenance, "_commit_merge", commit_merge)
        log.compact()

        log._table.reload()
        assert log._table.snapshot() == snapshots[0], "the pass committed"
        assert {f.path for f in log._table.data_files()} == {
            *(f.path for f in run),
            str(added),
        }
        assert added.exists()
        assert offsets(log) == sorted(
            [*range(1, 49), *native["litelink_offset"].to_pylist()]
        )
        (outputs,) = written
        queued = set(log._buffer.queued_deletions())
        assert outputs
        assert all(rel in queued for rel, _, _, _ in outputs)
        assert not any(log._maintenance._key(f.path) in queued for f in run)
        assert not log._buffer.pending_outputs()


def test_a_merge_checks_its_claim_after_the_commit_manifest_walk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lost claim after a slow listing refuses the commit (I2, SPEC §4a).

    Falsify by moving the checkpoint before reload and data_files: the
    listing loses the claim after the last check and the swap still commits.
    """
    with merge_due(tmp_path, 12) as log:
        run = log._table.data_files()
        real = maintenance.Maintenance._commit_merge

        def commit_merge(
            self: maintenance.Maintenance,
            table: Any,
            files: list[DataFile],
            outputs: list[tuple[str, int, int, int]],
            renew: Any,
        ) -> None:
            walked = []
            listing = table.data_files

            def data_files() -> list[DataFile]:
                result = listing()
                walked.append(True)
                return result

            def still_held() -> bool:
                return not walked and renew()

            with monkeypatch.context() as patch:
                patch.setattr(table, "data_files", data_files)
                real(self, table, files, outputs, still_held)

        monkeypatch.setattr(maintenance.Maintenance, "_commit_merge", commit_merge)
        with pytest.raises(RuntimeError, match="lost the claim"):
            log.compact()

        log._table.reload()
        assert log._table.data_files() == run
        assert log._buffer.pending_outputs(), "recovery still owns the outputs"
        queued = set(log._buffer.queued_deletions())
        assert not any(log._maintenance._key(f.path) in queued for f in run)


def test_the_coverage_walk_agrees_with_the_offsets_it_stands_for() -> None:
    """`_covered` is an optimisation of a set membership test; prove it is one.

    I4 asks whether the published table holds a local file's rows. The honest way to
    answer is to build the set of offsets the published table holds and test the file's
    against it, which is unaffordable; the walk is what makes it affordable, so
    it has to give the same answer for every shape — overlapping published
    ranges, duplicates, gaps, ranges reaching in from below.
    """
    random.seed(20260822)
    for _ in range(4000):
        ranges = []
        for _ in range(random.randint(0, 4)):
            start = random.randint(0, 12)
            ranges.append((start, start + random.randint(0, 6)))

        lo = random.randint(0, 12)
        hi = lo + random.randint(0, 6)

        held: set[int] = set()
        for start, end in ranges:
            held |= set(range(start, end))

        assert _covered(sorted(ranges), lo, hi) == (set(range(lo, hi)) <= held), (
            f"disagreed on {sorted(ranges)} covering [{lo}, {hi})"
        )


def test_eviction_will_not_commit_after_its_claim_has_lapsed(tmp_path: Path) -> None:
    """The merge path asks this before its commit; eviction did not.

    A claim expires 30 s after it is taken, and nothing between the acquire and
    the commit consulted it again. Lapsed, a compaction may claim a run below
    the boundary and pass its own premise check truthfully — the sources ARE
    still live — and then this commit removes them while the merge, whose claim
    is valid throughout, commits them back.
    """
    # Every file final: this is about eviction, not recompaction candidates.
    config = LogConfig(
        staging_retention=timedelta(0),
        target_seal_size=1 << 30,
        target_compact_size=1,
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.publish(flush=True)
        before = log.staging_files()

        assert before == 3

        # The eviction claim lapses and another owner takes the range, which is
        # what "no longer ours" actually means: an expired claim nobody wants
        # may still be renewed, by design.
        original = Claim.acquire
        rival: list[Claim] = []

        def lapsing(self: Claim) -> bool:
            if not original(self):
                return False

            if self.kind != "evict":
                return True

            with self.store.write() as cur:
                cur.execute(
                    "UPDATE claim SET expires_at = 1 WHERE id = ?", (self.row_id,)
                )

            taker = Claim(
                self.store,
                "compact",
                self.start,
                (self.end - 1),
                new_owner(),
            )
            assert original(taker)
            rival.append(taker)

            return True

        Claim.acquire = lapsing
        try:
            with pytest.raises(RuntimeError, match="lost the"):
                log.evict()

        finally:
            Claim.acquire = original
            for taker in rival:
                taker.release()

        assert log.staging_files() == before, "committed without holding the claim"


def test_drain_needs_no_claim_and_still_keeps_what_is_referenced(
    tmp_path: Path,
) -> None:
    """`drain` takes no claim (#118): a queued name can never become
    referenced again, so the veto plus the grace period are the whole of its
    safety. It runs while another owner holds the entire log — and a due entry
    that a live snapshot still references is kept, not unlinked.

    Falsify by dropping the reference veto in `drain`: the live file is
    unlinked and the log can no longer read its rows.
    """
    config = LogConfig(
        target_seal_size=1 << 30,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.compact(flush=True)
        live = log._table.data_files()[0]
        # Queued with a stamp long past, while the current snapshot names it:
        # what a compaction's recovery leaves when the commit had in fact
        # landed.
        log._buffer.enqueue_deletions([log._maintenance._key(live.path)], 0)
        superseded = [
            p
            for p in log._buffer.due_deletions(2**62)
            if p != log._maintenance._key(live.path)
        ]
        assert superseded, "expected superseded files awaiting deletion"

        other = log._buffer.claim("maintain", 0, EVERYTHING, new_owner())
        assert other.acquire()
        try:
            # Expires the snapshot that still named them, then drains.
            log.reclaim("staging")
        finally:
            other.release()

        due = set(log._buffer.due_deletions(2**62))
        assert not set(superseded) & due, "drain waited on another owner's claim"
        assert Path(live.path).exists(), "a referenced file was unlinked"
        assert log._maintenance._key(live.path) in due, "and it stays queued"
        assert len(read_all(log)) == 12


def test_eviction_reads_the_policy_the_log_records(tmp_path: Path) -> None:
    """`set_config` writes durable state; a maintainer has to hear about it.

    The same reasoning the published location already earned, applied to the
    settings beside it. Eviction is where it shows: it decides deletions from
    `staging_retention` and `staging_max_bytes`, so a process holding the copy it read
    at open goes on deleting the only copy of rows the durable policy now says
    to keep — and §8 reads as an obligation, not a hint.
    """
    config = LogConfig(staging_retention=timedelta(0), target_seal_size=1 << 30)
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        before = log.staging_files()

        assert before == 3

        # Another process lifts the window to keep everything.
        keep = LogConfig(staging_retention=None, staging_max_bytes=1 << 40)
        log._buffer.set_meta("config", keep.to_json())
        log.evict()

        assert log.staging_files() == before, (
            "evicted against the policy this process happened to read at open"
        )


def test_a_refreshed_policy_reaches_compaction_publish_and_the_buffer(
    tmp_path: Path,
) -> None:
    """One owner, or compaction and publish can disagree about what is in play.

    `WriteHandle` used to keep its own copy of the policy beside `Maintenance`'s, kept
    in step by `set_config` writing both. Refreshing only one of them left
    compaction reading the new policy while `publish` read the old — and `runs`
    exists precisely so those two cannot disagree, because a file `publish`
    settles under one grouping and compaction merges under another leaves the
    published table holding rows rewritten underneath it. The buffer's seal target is
    the third copy, and a stale one sizes every file the log writes.
    """
    config = LogConfig(staging_retention=timedelta(0), target_seal_size=4096)
    with open_log(tmp_path, config) as log:
        seal_files(log, 2)
        raised = LogConfig(
            staging_retention=None,
            staging_max_bytes=1 << 40,
            target_seal_size=1 << 20,
            target_compact_size=1 << 23,
        )
        log._buffer.set_meta("config", raised.to_json())

        log.evict()

        assert log.config.target_compact_size == raised.target_compact_size, (
            "publish reads the policy through WriteHandle; it must be the refreshed one"
        )
        assert log._maintenance.config.staging_max_bytes == raised.staging_max_bytes
        assert log._buffer.config().target_seal_size == raised.target_seal_size, (
            "the buffer sizes every file the log writes; it reads the same row"
        )


def test_maintenance_survives_the_policy_changing_underneath_it(
    tmp_path: Path,
) -> None:
    """The hazard removing the cached copy introduces, and why it is tolerable.

    A value that was stable for a whole pass is now read live, so it can change
    between two reads inside one decision — `stable_prefix` alone reads three
    fields. What keeps that safe is that the policy is a POLICY: it decides how
    big to cut and when to merge, never which rows go where. A torn read makes
    a badly-sized file, not a wrong one.

    The one place it could have been an invariant is `runs`, which compaction
    and `publish` share so they cannot disagree about what is in play — and per
    segment I4 closes that: a file the published table holds is never merged again, so
    a disagreement costs an undersized published file, which `_push` already
    documents as tolerated.
    """
    config = LogConfig(
        target_seal_size=4096, compact_min_files=2, staging_max_bytes=1 << 30
    )
    with open_log(tmp_path, config) as log:
        stop = threading.Event()
        churned = 0
        failures: list[str] = []

        def flip() -> None:
            nonlocal churned
            sizes = (8192, 16384, 32768)
            while not stop.is_set():
                churned += 1
                try:
                    log.set_config(
                        replace(
                            config,
                            target_compact_size=sizes[churned % 3],
                            compact_min_files=2 + (churned % 3),
                            # The OPTIONAL fields too, which the first version
                            # of this test missed: it churned only ints, and a
                            # torn read of two ints is merely an odd size. A
                            # field seen as an int by the guard and as None by
                            # the arithmetic after it is `int - None`.
                            staging_max_bytes=None if churned % 2 else 1 << 30,
                            staging_retention=timedelta(0)
                            if churned % 3
                            else timedelta(seconds=30),
                        )
                    )
                except RuntimeError:
                    pass
                except Exception as exc:  # noqa: BLE001
                    failures.append(f"{type(exc).__name__}: {exc}")

        thread = threading.Thread(target=flip, daemon=True)
        thread.start()
        try:
            written = 0
            for _ in range(12):
                log.extend(rows(120, start=written))
                written += 120
                log.seal(flush=True)
                try:
                    log.advance()
                except RuntimeError:
                    pass
        finally:
            stop.set()
            thread.join(timeout=5)

        assert not failures, failures[:3]
        assert churned > 1, "the policy never actually changed"

        offsets = [r[0] for r in read_all(log)]

        assert len(set(offsets)) == len(offsets), (
            "duplicate rows under a churning policy"
        )
        assert log.scan().read_all().num_rows == len(offsets)


def test_a_decision_reads_the_policy_once(tmp_path: Path) -> None:
    """The invariant itself, rather than a crash staged to prove it.

    Each `self.config` is now an independent read of the durable row, so two
    of them inside one decision can disagree — and here they did arithmetic on
    each other: an optional limit seen as an int by the guard and as None by
    the arithmetic after it is `int - None`, a TypeError out of `advance()`. The
    shipped maintainer catches RuntimeError and CommitFailedException, so that
    stopped maintenance entirely.

    Counting the reads tests that directly. Staging the crash instead means
    engineering an exact ordering, which is a test of the harness rather than
    of the code — the first attempt at this passed against the broken version
    because the values happened to line up harmlessly.
    """
    config = LogConfig(
        target_seal_size=1 << 30,
        staging_max_bytes=1 << 30,
        staging_retention=timedelta(0),
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        original = log._buffer.config
        reads = 0

        def counting() -> LogConfig:
            nonlocal reads
            reads += 1

            return original()

        log._buffer.config = counting  # ty: ignore[invalid-assignment]
        try:
            boundary = log._maintenance._retention_boundary()

        finally:
            log._buffer.config = original  # ty: ignore[invalid-assignment]

        assert isinstance(boundary, int)
        assert reads == 1, (
            f"read the policy {reads} times in one decision; two reads can "
            "disagree, and these two do arithmetic on each other"
        )


def test_the_published_prefix_is_always_a_file_boundary(tmp_path: Path) -> None:
    """What `_push`'s arithmetic rests on.

    It splits `pending` at `published_prefix` and counts the part below as
    settled, which is only a prefix count if the split lands on a file edge —
    otherwise `pending[:settled]` names a different set than the one the split
    described, and the watermark is written from the wrong file.

    Files are ordered by offset and the walk stops at the first file the
    published table does not fully hold, so the answer is either 0 or some file's `end`,
    and everything below it is a prefix. Asserted over random coverage
    rather than argued.
    """
    random.seed(20260823)
    log = litelink.new(
        tmp_path,
        "s",
        schema=SCHEMA,
        sort_by=("event_ts",),
        published="s3://bucket/prefix",
    )
    with log:
        seal_files(log, 5, per_file=4)
        files = sorted(log._table.data_files(), key=lambda f: f.start)

        assert len(files) == 5

        for trial in range(40):
            with sqlite_backend(log._buffer).write() as cur:
                cur.execute("DELETE FROM extent_intent")
                cur.execute("DELETE FROM meta WHERE k = 'published_through'")

            # A watermark anywhere, mid-file included, and in-flight copies of
            # a random subset of the files.
            last = files[-1].end
            log._buffer.confirm_published(random.randrange(0, last + 1) - 1)
            for index, data_file in enumerate(files):
                if random.random() < 0.6:
                    log._buffer.intend_file(
                        f"s3://bucket/prefix/s/data/{trial}-{index}.parquet",
                        data_file.start,
                        data_file.end,
                        1,
                    )

            frozen = log._maintenance.published_prefix(
                files, include_intents=random.random() < 0.5
            )
            below = [f for f in files if f.start < frozen]
            above = [f for f in files if f.start >= frozen]

            assert frozen == 0 or frozen in {f.end for f in files}, (
                f"{frozen} is not a file boundary"
            )
            assert files[: len(below)] == below, "the split is not a prefix"
            assert files[len(below) :] == above, "the remainder is not a suffix"


def test_coverage_is_read_in_one_statement(tmp_path: Path) -> None:
    """The union is one query, so it is one snapshot.

    Read as two statements, the watermark and `extent_intent` are two separate WAL
    reads — and a confirm committing between them moves a range out of the
    first after the second was taken, so it appears in NEITHER. Compaction's
    read is safe only when it overstates coverage; that understates it, which
    is the straddle this record exists to prevent, reopened by the shape of the
    query rather than by the design.

    Asserted by counting the statements, because the race itself is
    microseconds wide and a test that tried to land inside it would be a test
    of the harness.
    """
    with open_log(tmp_path, LogConfig(target_seal_size=4096)) as log:
        seal_files(log, 2)
        log._buffer.intend_file("s3://bucket/prefix/data/a.parquet", 1, 5, 99)

        statements: list[str] = []

        def watching(sql: str) -> None:
            if ("extent" in sql or "meta" in sql) and "SELECT" in sql:
                statements.append(sql)

        # SQLite's own hook: `Connection.execute` is read-only and cannot be
        # wrapped.
        sqlite_backend(log)._writer.set_trace_callback(watching)
        try:
            log._buffer.published_ranges(0, include_intents=True)

        finally:
            sqlite_backend(log)._writer.set_trace_callback(None)

        assert len(statements) == 1, (
            f"coverage read in {len(statements)} statements; two snapshots can "
            "disagree and a range can fall out of both"
        )
        assert "extent_intent" in statements[0], "the intents must be in that statement"
        assert "meta" in statements[0], "and the watermark"


def test_the_deletion_grace_starts_at_the_commit(tmp_path: Path) -> None:
    """A reader cannot hold a file the commit has not yet superseded.

    Superseded files are queued BEFORE the commit, because a crash in between
    would lose the only record of their paths. But the grace period is about
    readers still holding them (I6), so it has to be measured from when they
    actually left the table — stamped at the queueing, a merge slower than
    `staging_snapshot_retention` burns the whole grace before it commits, and the
    originals are due the instant they stop being referenced.

    Worse for an attempt that aborts and is retried later: it commits against
    a stamp spent whenever the first attempt began.
    """
    config = LogConfig(target_seal_size=1 << 30, compact_min_files=2)
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        sources = [f.path for f in log._table.data_files()]

        assert len(sources) == 3

        # Queued as a slow merge would leave them: long before the commit.
        stale = int(datetime.now(UTC).timestamp()) - 86_400
        log._buffer.enqueue_deletions(
            [log._maintenance._key(p) for p in sources], stale
        )

        assert log._buffer.due_deletions(stale + 1), "the setup must look overdue"

        log.compact(flush=True)

        # After the merge that superseded them, the clock reads from now.
        overdue = log._buffer.due_deletions(stale + 1)

        assert not overdue, (
            f"still due against a stamp from before the commit: {overdue}"
        )


def test_eviction_restamps_what_it_drops(tmp_path: Path) -> None:
    """Eviction is a supersession commit, and re-dates what it drops to it.

    A path already queued with an old stamp would otherwise keep that stamp through the `INSERT OR IGNORE`, leave the
    table already overdue, and be drained out from under a reader streaming
    it. The stamp is what the reader's grace rests on, so it is asserted
    directly.
    """
    # Every file final: this is about eviction, not recompaction candidates.
    config = LogConfig(
        staging_retention=timedelta(0),
        target_seal_size=1 << 30,
        target_compact_size=1,
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.publish(flush=True)
        dropped = [log._maintenance._key(f.path) for f in log._table.data_files()]

        assert len(dropped) == 3

        # Already queued with a day-old stamp.
        stale = int(datetime.now(UTC).timestamp()) - 86_400
        log._buffer.enqueue_deletions(dropped, stale)

        assert log._buffer.due_deletions(stale + 1), "the setup must look overdue"

        log.evict()

        # Only what actually LEFT the table. Eviction keeps the newest file,
        # and one it did not supersede is rightly still carrying the stamp
        # invented above.
        still = {log._maintenance._key(f.path) for f in log._table.data_files()}
        removed = [p for p in dropped if p not in still]

        assert removed, "eviction dropped nothing, so this asserts nothing"

        overdue = [p for p in log._buffer.due_deletions(stale + 1) if p in removed]

        assert not overdue, f"evicted files still due against a spent stamp: {overdue}"


def test_expiry_restamps_the_metadata_it_supersedes(tmp_path: Path) -> None:
    """The restamp has to speak the queue's key language.

    `metadata_paths` returns absolute paths and the queue is keyed
    root-relative, so passing them raw makes the UPDATE match nothing —
    silently, because that is what SQL does. Expiry's own trailing `drain()`
    then unlinks every just-superseded manifest in the same call with no grace,
    out from under a reader that planned its scan through them.

    Tested at the mapping rather than by staging the route, because the route
    needs a manifest shared between snapshots and this log merges manifests on
    every commit — the natural case is rare, while the mistake is not.
    """
    with open_log(tmp_path, LogConfig(target_seal_size=1 << 30)) as log:
        maintenance = log._maintenance
        absolute = str(log._layout.absolute("s/metadata/shared-m0.avro"))
        stale = int(datetime.now(UTC).timestamp()) - 86_400

        maintenance._enqueue([absolute])
        with sqlite_backend(log._buffer).write() as cur:
            cur.execute("UPDATE pending_delete SET superseded_at = ?", (stale,))

        assert log._buffer.due_deletions(stale + 1), "the setup must look overdue"

        # Exactly what `expire` does after its commit.
        log._buffer.restamp_deletions(
            (maintenance._key(p) for p in [absolute]),
            int(datetime.now(UTC).timestamp()),
        )

        assert not log._buffer.due_deletions(stale + 1), (
            "the restamp matched nothing: it must key paths the way the "
            "enqueue beside it does"
        )


def metadata_dir(log: WriteHandle) -> Path:
    return Path(log._table.metadata_location.removeprefix("file://")).parent


def strand(log: WriteHandle, name: str, *, age: timedelta) -> Path:
    """A file in the staging table's `metadata/` that no commit recorded, as a
    commit that lost its compare-and-swap or crashed before it leaves one."""
    path = metadata_dir(log) / name
    path.write_bytes(b"stranded")
    written = (datetime.now(UTC) - age).timestamp()
    os.utime(path, (written, written))

    return path


@pytest.fixture
def sweep_now(monkeypatch: pytest.MonkeyPatch) -> None:
    """No age floor and no listing interval, so a test sees each pass act."""
    monkeypatch.setattr(maintenance, "SWEEP_MIN_AGE", timedelta(0))
    monkeypatch.setattr(maintenance, "SWEEP_INTERVAL", timedelta(0))


def test_the_sweep_deletes_stranded_metadata_and_nothing_live(
    tmp_path: Path, sweep_now: None
) -> None:
    """A stranded manifest, manifest list and `metadata.json` go; every file a
    live snapshot or the table's metadata log names stays, and the log reads.

    Falsify by dropping `live_metadata()` from the live set: the previous
    `metadata.json` versions the table keeps are deleted, and the assertion on
    them fails.
    """
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        before = set(metadata_dir(log).iterdir())
        stranded = {
            strand(log, f"{uuid.uuid4()}-m0.avro", age=timedelta(hours=2)),
            strand(log, f"snap-1-1-{uuid.uuid4()}.avro", age=timedelta(hours=2)),
            strand(log, f"00099-{uuid.uuid4()}.metadata.json", age=timedelta(hours=2)),
        }

        log.advance()

        assert not any(p.exists() for p in stranded)
        live = {Path(p) for p in log._table.referenced_paths()} | {
            Path(p) for p in log._table.live_metadata()
        }
        assert before & live <= set(metadata_dir(log).iterdir()), (
            "a file the table still names was deleted"
        )
        assert len(before & live) > 3, "the test must hold live files to keep"
        assert len(read_all(log)) == 12


def test_the_sweep_leaves_young_files_for_a_commit_in_flight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit writes its files before the swap that makes them live, so a
    young unreferenced file may be one about to be committed. The age floor
    holds even at a zero retention.

    Falsify by setting `SWEEP_MIN_AGE` to zero: the young file is deleted.
    """
    monkeypatch.setattr(maintenance, "SWEEP_INTERVAL", timedelta(0))
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        young = strand(log, f"{uuid.uuid4()}-m0.avro", age=timedelta(minutes=5))
        old = strand(log, f"{uuid.uuid4()}-m0.avro", age=timedelta(hours=2))

        log.advance()

        assert young.exists()
        assert not old.exists()


def test_the_sweep_works_a_backlog_down_in_batches(
    tmp_path: Path, sweep_now: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A backlog is listed once and deleted `SWEEP_BATCH` a pass, so no pass
    stalls on it; a file stranded meanwhile waits for the next listing.

    Falsify by deleting the whole list in one pass: the first pass leaves
    nothing, and the count after it fails.
    """
    monkeypatch.setattr(maintenance, "SWEEP_BATCH", 2)
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        backlog = [
            strand(log, f"{uuid.uuid4()}-m0.avro", age=timedelta(hours=2))
            for _ in range(5)
        ]

        log.advance()
        assert sum(p.exists() for p in backlog) == 3

        monkeypatch.setattr(maintenance, "SWEEP_INTERVAL", timedelta(hours=4))
        late = strand(log, f"{uuid.uuid4()}-m0.avro", age=timedelta(hours=2))
        log.advance()
        log.advance()

        assert not any(p.exists() for p in backlog)
        assert late.exists(), "listed again only once the interval passes"


def test_the_sweep_refuses_a_listing_that_names_files_differently(
    tmp_path: Path, sweep_now: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If the listing does not contain the current metadata as the table names
    it, every comparison is meaningless and the sweep would delete the table.
    It deletes nothing instead.

    Falsify by removing the anchor check: the listing below names the live
    files as `file://` URIs, so none match `live` and every one is deleted.
    """
    # A day's retention, so expiry and drain delete nothing and every file
    # that goes would have been the sweep's doing.
    config = LogConfig(
        compact_min_files=99, staging_snapshot_retention=timedelta(days=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 2)
        table = log._table
        real = table.metadata_files
        monkeypatch.setattr(
            table, "metadata_files", lambda: [(f"file://{p}", t) for p, t in real()]
        )
        before = set(metadata_dir(log).iterdir())
        old = datetime.now(UTC) - timedelta(days=2)
        for path in before:
            os.utime(path, (old.timestamp(), old.timestamp()))

        log.advance()

        assert before <= set(metadata_dir(log).iterdir())
        assert len(read_all(log)) == 8


def test_a_failing_sweep_never_fails_the_pass(
    tmp_path: Path,
    sweep_now: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Housekeeping: a failure is logged and the next pass lists again.

    Falsify by letting the exception out of `_sweep`: `advance` raises.
    """
    config = LogConfig(compact_min_files=99, staging_snapshot_retention=timedelta(0))
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        stranded = strand(log, f"{uuid.uuid4()}-m0.avro", age=timedelta(hours=2))
        table = log._table
        real = table.remove

        def refuse(path: str) -> None:
            raise PermissionError(path)

        monkeypatch.setattr(table, "remove", refuse)
        log.advance()

        assert stranded.exists()
        assert "retried on the next pass" in caplog.text

        monkeypatch.setattr(table, "remove", real)
        log.advance()

        assert not stranded.exists()


def test_an_expiry_with_nothing_to_expire_commits_nothing(tmp_path: Path) -> None:
    """pyiceberg commits an empty removal — a new `metadata.json` and a catalog
    swap — when nothing is old enough. On the published table, every `publish`
    would pay a remote commit to learn nothing changed.

    Falsify by dropping the guard in `expire_snapshots_older_than`: the
    metadata location moves.
    """
    config = LogConfig(
        compact_min_files=99, staging_snapshot_retention=timedelta(days=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 2)
        before = log._table.metadata_location

        log._maintenance.expire()

        assert log._table.metadata_location == before
