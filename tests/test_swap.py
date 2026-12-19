"""Publishing early, growing one in-progress file, swapping it in finished.

A flushed publish pushes seals compaction is not finished with. They stay
recompaction candidates (#160): compaction rewrites them into the log's one
in-progress file, a step at a time, until that file reaches the target (#162),
and `publish` then replaces their published copies with it in one commit over
the same rows. Every log has a published table (#98), a local directory by
default, so none of this needs object storage.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from litelink import LogConfig, WriteHandle
from litelink._buffer import Buffer
from litelink._layout import is_compacted
from litelink._maintenance import CONFIG_KEY, Maintenance, stretches
from litelink._table import LogTable
from tests.test_log import open_log, read_all, rows

if TYPE_CHECKING:
    from collections.abc import Callable

    from litelink._claim import Claim
    from litelink._table import DataFile

PER_SEAL = 4
# Enough seals for the in-progress file to reach a target of a few seals:
# merged, small seals shed most of their per-file overhead, so it grows slowly.
PASSES = 60


def seal(log: WriteHandle, index: int) -> None:
    """The `index`th seal of `PER_SEAL` rows: offsets from `index * PER_SEAL + 1`."""
    log.extend(rows(PER_SEAL, start=index * PER_SEAL))
    log.seal(flush=True)


def published_files(log: WriteHandle) -> list[DataFile]:
    published = log._published.require()
    published.reload()

    return published.data_files()


def sized_log(tmp_path: Path, **overrides: Any) -> WriteHandle:
    """A log whose compaction target is three seals on disk, with a row group
    per seal so a file can be cut after any of them."""
    settings: dict[str, Any] = {
        "target_seal_size": 1 << 30,
        "target_row_group_rows": PER_SEAL,
        "compact_min_files": 2,
        "staging_snapshot_retention": timedelta(0),
        "published_snapshot_retention": timedelta(0),
    }
    config = LogConfig(**(settings | overrides))
    log = open_log(tmp_path, config)
    seal(log, 0)
    size = log._table.data_files()[0].size
    log.set_config(replace(config, target_compact_size=size * 3))

    return log


def finished(log: WriteHandle, files: list[DataFile]) -> list[DataFile]:
    return [
        f for f in files if is_compacted(f.path) and f.size >= log.config.compact_size
    ]


def test_a_flushing_log_publishes_every_pass_and_swaps_in_finished_files(
    tmp_path: Path,
) -> None:
    """The whole lifecycle under `advance(flush=True)`: every pass publishes
    what it sealed; the in-progress file absorbs those seals locally; once it is
    finished, it replaces their early copies — and an unfinished one is never
    uploaded."""
    with sized_log(tmp_path) as log:
        for index in range(1, PASSES):
            seal(log, index)
            log.advance(flush=True)

            assert log.published_through() == (index + 1) * PER_SEAL, (
                "a flushed pass publishes everything it sealed"
            )
            files = published_files(log)
            assert not [
                f
                for f in files
                if is_compacted(f.path) and f.size < log.config.compact_size
            ], "an in-progress file is never uploaded"
            assert all(a.end <= b.start for a, b in zip(files, files[1:], strict=False))

        swapped = finished(log, published_files(log))
        assert swapped, "finished files replaced their early copies"
        assert swapped[0].start == 1
        assert len(read_all(log)) == PASSES * PER_SEAL, "every row, exactly once"


def test_without_flush_a_finished_file_is_published_as_it_is(
    tmp_path: Path,
) -> None:
    """Nothing is published early, so nothing is owed a swap: the in-progress
    file is pushed once, when it is finished."""
    with sized_log(tmp_path) as log:
        for index in range(1, PASSES):
            seal(log, index)
            log.advance()

        files = published_files(log)
        assert files, "finished files were published"
        assert all(f.size >= log.config.compact_size for f in files)
        assert all(is_compacted(f.path) for f in files)
        assert log._buffer.awaiting_swaps() == set()
        assert len(read_all(log)) == PASSES * PER_SEAL


def test_eviction_keeps_the_in_progress_region_until_its_swap(
    tmp_path: Path,
) -> None:
    """Dropped before it is merged, an early copy would stay in the published
    table at seal size for good; dropped before its swap, a finished file would
    never replace them. So on every pass, each early copy still published has
    its rows local, and a swapped file goes like any published file."""
    with sized_log(tmp_path, staging_retention=timedelta(0)) as log:
        for index in range(1, PASSES):
            seal(log, index)
            log.advance(flush=True)

            local = log._table.data_files()
            for early in published_files(log):
                if is_compacted(early.path):
                    continue

                assert any(
                    f.start <= early.start and early.end <= f.end for f in local
                ), f"early copy [{early.start}, {early.end}) has nothing to replace it"

        log.advance(flush=True)
        assert not finished(log, log._table.data_files()), "a swapped file is evicted"
        assert finished(log, published_files(log))
        assert len(read_all(log)) == PASSES * PER_SEAL


def test_a_flushed_advance_never_folds_unpublished_rows_into_the_file(
    tmp_path: Path,
) -> None:
    """Published before compacting: the in-progress file only absorbs seals the
    published table already has, so it never straddles the floor and a flush
    is never kept from publishing a row."""
    with sized_log(tmp_path) as log:
        for index in range(1, PASSES):
            seal(log, index)
            log.advance(flush=True)
            floor = log.published_through() + 1
            assert all(
                f.end <= floor or f.start >= floor for f in log._table.data_files()
            )


def test_a_swap_interrupted_before_its_commit_is_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Uploaded, never committed: the finished file is still owed, so the next
    pass uploads and commits it."""
    real = LogTable.replace_range

    def dying(self: LogTable, *args: Any, **kwargs: Any) -> None:
        if self._is_published:
            msg = "the process died before the commit"
            raise RuntimeError(msg)

        real(self, *args, **kwargs)

    with sized_log(tmp_path) as log:
        monkeypatch.setattr(LogTable, "replace_range", dying)
        died = None
        for index in range(1, PASSES):
            seal(log, index)
            try:
                log.advance(flush=True)
            except RuntimeError:
                died = index
                break

        assert died is not None, "a finished file was owed a swap"
        monkeypatch.undo()
        assert log._buffer.intents(log._published.uri), "intended, not committed"
        assert not finished(log, published_files(log)), "the early copies serve"
        assert len(read_all(log)) == (died + 1) * PER_SEAL

        log.advance(flush=True)

        assert finished(log, published_files(log))
        assert log._buffer.intents(log._published.uri) == [], "intent resolved"
        assert len(read_all(log)) == (died + 1) * PER_SEAL


def test_an_oversized_seal_keeps_the_in_progress_file_readable_in_slices(
    tmp_path: Path,
) -> None:
    """A seal larger than a row group, under a `sort_by` that is not arrival
    order, is split by offset, so the in-progress file's row groups stay
    disjoint and each step reads it a row group at a time — not whole, which
    at the default target is gigabytes of Arrow, every step."""
    from litelink._maintenance import input_slices

    with sized_log(tmp_path, target_row_group_rows=PER_SEAL - 1) as log:
        for index in range(1, 30):
            log.extend(
                [
                    {
                        "event_ts": 1000 + (i * 7919) % 97,
                        "key": f"k{i % 3}",
                        "payload": "",
                    }
                    for i in range(index * PER_SEAL, (index + 1) * PER_SEAL)
                ]
            )
            log.seal(flush=True)
            log.advance()
            for f in log._table.data_files():
                if is_compacted(f.path) and f.rows > PER_SEAL:
                    assert len(input_slices(f)) > 1, "read whole"


def test_a_codec_change_never_cuts_a_file_inside_a_published_one(
    tmp_path: Path,
) -> None:
    """An in-progress file uploaded as itself, then rewritten under a codec
    that inflates it past the target: cut at an internal row group, the next
    file would start inside the published copy, no swap could line up with it,
    and every push would refuse it for good. Below the watermark a file ends
    only where a staging file did."""
    import pyarrow as pa

    import litelink

    per_seal = 8
    schema = pa.schema(
        [
            pa.field("event_ts", pa.int64(), nullable=False),
            pa.field("payload", pa.string()),
        ]
    )
    config = LogConfig(
        target_seal_size=1 << 30,
        # Two seals per row group, so the uploaded file has an internal
        # boundary inside what the published table holds as one file.
        target_row_group_rows=2 * per_seal,
        # Above one uncompressed seal, below two.
        target_compact_size=30_000,
        compact_min_files=2,
        staging_snapshot_retention=timedelta(0),
        published_snapshot_retention=timedelta(0),
    )

    def seal_big(log: WriteHandle, index: int) -> None:
        log.extend(
            [
                {"event_ts": 1000 + i, "payload": "a" * 20_000}
                for i in range(index * per_seal, (index + 1) * per_seal)
            ]
        )
        log.seal(flush=True)

    with litelink.new(
        tmp_path, "s", schema=schema, sort_by=("event_ts",), config=config
    ) as log:
        for index in range(5):
            seal_big(log, index)

        log.advance()
        log.advance(flush=True)  # the in-progress file, uploaded as itself
        log.set_config(replace(config, compression="none"))
        # One rewrite inflates the file past the target before its first
        # row group ends — the cut a published copy cannot line up with.
        seal_big(log, 5)
        log.advance()
        for index in range(6, 10):
            seal_big(log, index)
            log.advance(flush=True)

        assert log.published_through() == 10 * per_seal, "publishing never wedged"
        assert log.scan().read_all().num_rows == 10 * per_seal


def test_an_alternating_maintainer_never_uploads_a_growing_file(
    tmp_path: Path,
) -> None:
    """Plain passes between flushes: the newest seals stay as they are until a
    flush publishes them, and only then join the in-progress file — so no
    flush ever has rows that exist only inside an unfinished file."""
    with sized_log(tmp_path) as log:
        log.advance(flush=True)
        for index in range(1, PASSES):
            seal(log, index)
            # Flushing more often than a target fills, as a deployment does: a
            # whole target of unpublished seals is the escape for a log that
            # has stopped flushing, and merges on its own.
            if index % 2 == 0:
                log.advance(flush=True)
                assert log.published_through() == (index + 1) * PER_SEAL
            else:
                log.advance()

            assert not [
                f
                for f in published_files(log)
                if is_compacted(f.path) and f.size < log.config.compact_size
            ], "an in-progress file is never uploaded"

        assert finished(log, published_files(log)), "finished files swapped in"
        assert len(read_all(log)) == PASSES * PER_SEAL


def test_a_log_that_stops_flushing_still_publishes(tmp_path: Path) -> None:
    """Flushed once, then never again: the in-progress file holds published
    rows and takes no unpublished seal, so the seals after it merge on their
    own once they fill a target — and are published, finished."""
    with sized_log(tmp_path) as log:
        seal(log, 1)
        log.advance(flush=True)
        flushed = log.published_through()
        for index in range(2, PASSES):
            seal(log, index)
            log.advance()

        assert log.published_through() > flushed, "publishing was never stuck"
        assert len(read_all(log)) == PASSES * PER_SEAL


def test_retire_swaps_the_tail_in_although_it_is_unfinished(
    tmp_path: Path,
) -> None:
    """A retired log compacts no more, so `retire` folds what a flush pushed
    early into the in-progress file and swaps it in unfinished: the published
    table ends with one tail file under the target, not the seals, for good."""
    with sized_log(tmp_path) as log:
        for index in range(1, 6):
            seal(log, index)
            log.advance(flush=True)

        # Two more seals than the last finished file absorbed, pushed early.
        for index in range(6, 8):
            seal(log, index)
            log.advance(flush=True)

        log.retire()

        *finished_files, tail = published_files(log)
        target = log.config.compact_size
        assert all(f.size >= target for f in finished_files), (
            "only the last file is under the target"
        )
        assert tail.end == 8 * PER_SEAL + 1
        assert log._table.span() is None, "nothing left local"
        assert len(read_all(log)) == 8 * PER_SEAL


# -- compact_max_files ------------------------------------------------------
#
# A count trigger for the in-progress file: once that many published
# candidates wait after it, it grows, and the next publish swaps it in
# unfinished over the copies it absorbed and its own previous version. The
# target here is never reached, so only the count grows the file.

NEVER = 1 << 30
# Enough flushed passes for a few files to finish under `sized_log`'s target.
TODAY_PASSES = 16


def counting_log(
    tmp_path: Path, max_files: int | None, **overrides: Any
) -> WriteHandle:
    """`sized_log` with a target no test reaches, and `compact_max_files`."""
    log = sized_log(tmp_path, **overrides)
    log.set_config(
        replace(log.config, target_compact_size=NEVER, compact_max_files=max_files)
    )

    return log


def head(log: WriteHandle) -> DataFile:
    """The in-progress file: the open stretch's first."""
    *_, last = stretches(log._table.data_files(), log.config.compact_size)
    assert last.open, "no file is in progress"

    return last.files[0]


def heads(log: WriteHandle) -> list[DataFile]:
    """The in-progress file, if there is one."""
    grouped = stretches(log._table.data_files(), log.config.compact_size)

    return [grouped[-1].files[0]] if grouped and grouped[-1].open else []


def owed(log: WriteHandle, data_file: DataFile) -> bool:
    return log._layout.relative(data_file.path) in log._buffer.awaiting_swaps()


def uri(log: WriteHandle, data_file: DataFile) -> str:
    published = log._published.require()

    return published.uri(log._layout.relative(data_file.path))


def exactly_once(log: WriteHandle, count: int) -> None:
    """Every row once: the scan's offsets are `count` distinct ones, and the
    published table's files are disjoint and hold exactly what the watermark
    names."""
    offsets = log.scan().read_all().column("litelink_offset").to_pylist()
    assert len(offsets) == len(set(offsets)) == count, "every row, exactly once"
    files = published_files(log)
    assert all(a.end <= b.start for a, b in zip(files, files[1:], strict=False))
    assert sum(f.rows for f in files) == log.published_through()


def unfinished_uploads(log: WriteHandle) -> list[DataFile]:
    """The compacted files the published table holds under the target."""
    target = log.config.compact_size

    return [f for f in published_files(log) if is_compacted(f.path) and f.size < target]


def orphans(log: WriteHandle) -> set[str]:
    """Data objects in the published directory that nothing references and
    nothing will delete: neither the published table nor the deletion queue
    names them."""
    root = Path(log._published.uri.removeprefix("file://"))
    present = {f"file://{p}" for p in root.rglob("*.parquet")}
    named = {f.path for f in published_files(log)} | set(log._buffer.queued_deletions())

    return present - named


def during_merges(
    monkeypatch: pytest.MonkeyPatch, hook: Callable[[list[DataFile]], None]
) -> list[int]:
    """Run `hook(run)` once, inside the next merge, after `_rewrite_run` has
    re-read its premise under the claim and before a byte is written; returns
    a list that records each call."""
    real = Maintenance._write_merge
    calls: list[int] = []

    def hooked(self: Maintenance, table: LogTable, run: list[DataFile], *a: Any) -> Any:
        if not calls:
            calls.append(len(run))
            hook(run)

        return real(self, table, run, *a)

    monkeypatch.setattr(Maintenance, "_write_merge", hooked)

    return calls


def owed_head_with_a_candidate(
    log: WriteHandle, monkeypatch: pytest.MonkeyPatch
) -> int:
    """With `compact_max_files=1`: leave the in-progress file owed a swap with
    a published candidate after it, which is how a publish running beside a
    growth leaves it; the next seal's index.

    The candidate cannot come from one thread's passes, which swap before they
    push: it is pushed by a flushed publish run from inside the growth.
    """
    seal(log, 1)
    log.advance(flush=True)  # pushes 0 and 1, grows them
    seal(log, 2)

    def beside(run: list[DataFile]) -> None:
        seal(log, 3)
        log.publish(flush=True)

    calls = during_merges(monkeypatch, beside)
    log.advance(flush=True)  # swaps, pushes 2, grows; 3 is pushed beside it
    monkeypatch.undo()
    assert calls, "the growth ran"
    current = head(log)
    assert owed(log, current), "the grown file is owed its swap"
    after = [f for f in log._table.data_files() if f.start >= current.end]
    assert [f.start for f in after] == [3 * PER_SEAL + 1]
    assert log.published_through() >= after[0].end - 1, "and the candidate is published"

    return 4


def test_the_swap_replaces_the_previous_in_progress_version(tmp_path: Path) -> None:
    """Each version of the in-progress file grown by count is swapped in over
    the published copies it absorbed and the version before it, in one commit:
    the published table holds one compacted file from the file's start, and
    each version it replaced waits in the deletion queue."""
    with counting_log(
        tmp_path, 2, published_snapshot_retention=timedelta(hours=1)
    ) as log:
        versions: list[str] = []
        for index in range(1, 12):
            seal(log, index)
            log.advance(flush=True)

            compacted = [f for f in published_files(log) if is_compacted(f.path)]
            assert len(compacted) <= 1
            if compacted:
                assert compacted[0].start == 1, "every version starts where it did"
                if not versions or versions[-1] != compacted[0].path:
                    versions.append(compacted[0].path)

        assert len(versions) >= 3, "swapped in unfinished, version after version"
        queued = set(log._buffer.queued_deletions())
        live = {f.path for f in published_files(log)}
        for previous in versions[:-1]:
            assert previous in queued, "the previous version is queued for deletion"
            assert previous not in live

        exactly_once(log, 12 * PER_SEAL)


def test_compact_max_files_none_is_todays_behaviour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """None, and a config written before the setting existed, behave alike and
    as before: the in-progress file grows by step only and is never uploaded
    unfinished, its debt moving to each version until it is finished."""
    commits: list[int] = []
    real = LogTable._commit

    def counted(self: LogTable, operation: Any) -> None:
        if self._is_published:
            commits[-1] += 1

        real(self, operation)

    monkeypatch.setattr(LogTable, "_commit", counted)

    def trace(root: Path, *, absent: bool) -> list[Any]:
        commits.append(0)
        steps: list[Any] = []
        with sized_log(root) as log:
            if absent:
                stored = json.loads(log._buffer.get_meta(CONFIG_KEY) or "{}")
                del stored["compact_max_files"]
                log._buffer.set_meta(CONFIG_KEY, json.dumps(stored))
            else:
                log.set_config(replace(log.config, compact_max_files=None))

            assert log.config.compact_max_files is None
            held_owed = False
            for index in range(1, TODAY_PASSES):
                seal(log, index)
                log.advance(flush=True)

                assert not unfinished_uploads(log), "never uploaded unfinished"
                staging = log._table.data_files()
                debts = {
                    (f.start, f.end)
                    for f in staging
                    if log._layout.relative(f.path) in log._buffer.awaiting_swaps()
                }
                held_owed |= any((f.start, f.end) in debts for f in heads(log))
                steps.append(
                    (
                        [(f.start, f.end, f.size) for f in staging],
                        [(f.start, f.end, f.size) for f in published_files(log)],
                        sorted(debts),
                    )
                )

            assert held_owed, "an unfinished file carried its debt"
            assert finished(log, published_files(log)), "and was swapped finished"
            exactly_once(log, TODAY_PASSES * PER_SEAL)

        return steps

    assert trace(tmp_path / "absent", absent=True) == trace(
        tmp_path / "none", absent=False
    )
    assert commits[0] == commits[1], "the same published commits"


@pytest.mark.slow
def test_a_slow_stream_keeps_its_published_files_under_max_files(
    tmp_path: Path,
) -> None:
    """One seal per flushed pass and a target never reached: without the
    setting, every seal stays published as itself. With it, the published table
    holds the in-progress file and at most `compact_max_files` copies, and
    every row exactly once, after every pass."""
    max_files = 5
    with counting_log(tmp_path, max_files) as log:
        for index in range(1, 200):
            seal(log, index)
            log.advance(flush=True)

            files = published_files(log)
            done = [f for f in files if f.size >= log.config.compact_size]
            assert len(files) <= max_files + 1 + len(done), f"pass {index}"
            assert sum(f.rows for f in files) == (index + 1) * PER_SEAL
            assert all(a.end <= b.start for a, b in zip(files, files[1:], strict=False))

        exactly_once(log, 200 * PER_SEAL)


def test_a_swap_interrupted_after_upload_is_retried_before_the_head_grows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Uploaded, never committed: the in-progress file is still owed, so it
    does not grow — though a candidate waits after it — and the next pass
    uploads the same file to the same name and commits it. Grown instead, its
    debt would move to the new version and the uploaded object would be left
    in the bucket with nothing to delete it."""
    with counting_log(tmp_path, 1) as log:
        index = owed_head_with_a_candidate(log, monkeypatch)
        interrupted = head(log)

        real = LogTable.replace_range

        def dying(self: LogTable, *args: Any, **kwargs: Any) -> None:
            if self._is_published:
                msg = "the process died before the commit"
                raise RuntimeError(msg)

            real(self, *args, **kwargs)

        monkeypatch.setattr(LogTable, "replace_range", dying)
        with pytest.raises(RuntimeError, match="before the commit"):
            log.advance(flush=True)

        monkeypatch.undo()
        landed = Path(uri(log, interrupted).removeprefix("file://"))
        assert landed.exists(), "uploaded"
        assert head(log).path == interrupted.path, "not grown while owed"

        log.advance(flush=True)
        assert uri(log, interrupted) in {f.path for f in published_files(log)}, (
            "the retry committed the same name"
        )
        for _ in range(3):
            seal(log, index)
            index += 1
            log.advance(flush=True)

        log.reclaim("published")
        assert orphans(log) == set(), "no object left unreferenced and unqueued"
        exactly_once(log, index * PER_SEAL)


def test_a_swap_whose_commit_landed_unacknowledged_is_cleared_by_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The commit lands, then the process loses it: the next pass finds the
    file's name in the published table, clears its debt without swapping it
    again, and the next version is swapped over it."""
    with counting_log(tmp_path, 2) as log:
        index = 1
        while not owed(log, head(log)):
            seal(log, index)
            index += 1
            log.advance(flush=True)

        landed = head(log)
        real = Buffer.confirm_published

        def lost(self: Buffer, through: int, uris: Any = ()) -> None:
            if any(is_compacted(u) for u in uris):
                msg = "the acknowledgement was lost"
                raise RuntimeError(msg)

            real(self, through, uris)

        monkeypatch.setattr(Buffer, "confirm_published", lost)
        with pytest.raises(RuntimeError, match="acknowledgement"):
            log.advance(flush=True)

        monkeypatch.undo()
        assert uri(log, landed) in {f.path for f in published_files(log)}
        assert owed(log, landed), "still owed, as far as the log knows"

        commits: list[str] = []
        real_replace = LogTable.replace_range

        def counted(self: LogTable, *args: Any, **kwargs: Any) -> None:
            if self._is_published:
                commits.append(str(args[2]))

            real_replace(self, *args, **kwargs)

        monkeypatch.setattr(LogTable, "replace_range", counted)
        log.advance(flush=True)
        monkeypatch.undo()
        assert not commits, "cleared by path, not swapped again"
        assert not owed(log, landed)
        assert log._buffer.intents(log._published.uri) == [], "intent confirmed"
        exactly_once(log, index * PER_SEAL)

        while uri(log, landed) in {f.path for f in published_files(log)}:
            assert index < 20, "the landed version was never replaced"
            seal(log, index)
            index += 1
            log.advance(flush=True)

        compacted = [f for f in published_files(log) if is_compacted(f.path)]
        assert [f.start for f in compacted] == [1], "the next version replaced it"
        exactly_once(log, index * PER_SEAL)


def test_compaction_beside_a_flushed_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Publish swaps the in-progress file only while it is owed, and
    compaction grows it only once it is not, so neither acts on a version the
    other is working on: (a) a compaction run while a swap uploads leaves the
    owed file alone; (b) a publish run while a growth writes swaps nothing it
    reads; (c) a growth planned before the setting was turned on, and so
    before the gate, is refused under its claim."""
    # (a) compaction from inside the swap's upload.
    with counting_log(tmp_path / "a", 1) as log:
        index = owed_head_with_a_candidate(log, monkeypatch)
        swapping = head(log)
        real_put = LogTable.put
        ran: list[str] = []

        def put(self: LogTable, source: Path, rel_path: str) -> None:
            if is_compacted(rel_path) and not ran:
                ran.append(rel_path)
                log.compact()
                assert head(log).path == swapping.path, "the owed file is left alone"

            real_put(self, source, rel_path)

        monkeypatch.setattr(LogTable, "put", put)
        log.advance(flush=True)
        monkeypatch.undo()
        assert ran == [log._layout.relative(swapping.path)], "the swap uploaded it"
        assert uri(log, swapping) in {f.path for f in published_files(log)}
        exactly_once(log, index * PER_SEAL)

    # (b) a flushed publish from inside a growth of a file owed nothing and
    # never published as itself: a merge that crashed between its staging
    # commit and recording its debt leaves exactly that.
    with counting_log(tmp_path / "b", 1) as log:
        index = owed_head_with_a_candidate(log, monkeypatch)
        growing = head(log)
        log._buffer.clear_swap(log._layout.relative(growing.path))

        def beside(run: list[DataFile]) -> None:
            assert run[0].path == growing.path
            before = published_files(log)
            seal(log, index)
            log.publish(flush=True)
            after = published_files(log)
            low, high = run[0].start, run[-1].end
            assert [f.path for f in after if f.start < high and f.end > low] == [
                f.path for f in before if f.start < high and f.end > low
            ], "nothing the merge reads was swapped"
            assert after[-1].end == (index + 1) * PER_SEAL + 1, "the seal was pushed"

        calls = during_merges(monkeypatch, beside)
        log.compact()
        monkeypatch.undo()
        assert calls, "the growth ran"
        grown = head(log)
        assert owed(log, grown), "the new version owes its swap"
        log.advance(flush=True)
        assert uri(log, grown) in {f.path for f in published_files(log)}, (
            "and is swapped over everything before it"
        )
        exactly_once(log, (index + 1) * PER_SEAL)

    # (c) a growth planned under None, gated only by the read under its claim.
    with sized_log(tmp_path / "c") as log:
        seal(log, 1)
        log.advance(flush=True)
        planned = head(log)
        assert owed(log, planned), "grown by step, unfinished, owed"
        seal(log, 2)
        log.publish(flush=True)  # a candidate after it, its step reached
        real_claim = Buffer.claim
        flipped: list[bool] = []

        def claim(self: Buffer, kind: str, *args: Any, **kwargs: Any) -> Claim:
            if kind == "compact" and not flipped:
                # Planned already, from a policy without the setting.
                flipped.append(True)
                log.set_config(replace(log.config, compact_max_files=1))

            return real_claim(self, kind, *args, **kwargs)

        monkeypatch.setattr(Buffer, "claim", claim)
        log.compact()
        monkeypatch.undo()
        assert flipped, "a growth was planned"
        assert head(log).path == planned.path, "refused under the claim"
        assert owed(log, planned)

        seal(log, 3)
        log.advance(flush=True)
        assert uri(log, planned) in {f.path for f in published_files(log)}, (
            "swapped, then grown"
        )
        exactly_once(log, 4 * PER_SEAL)


@pytest.mark.slow
def test_enabling_then_disabling_max_files_on_a_backlog(tmp_path: Path) -> None:
    """A log that flushed hundreds of seals without the setting holds them all
    published. Turned on, the first growth folds them all and the next publish
    swaps them out. Turned off again, the swapped version stays, nothing is
    uploaded unfinished, and the finished file is swapped over it."""
    max_files = 10
    with counting_log(tmp_path, None) as log:
        index = 1
        for index in range(1, 300):
            seal(log, index)
            if index % 30 == 0:
                log.advance(flush=True)

        index = 300
        log.advance(flush=True)
        assert len(published_files(log)) == 300, "every seal published as itself"

        log.set_config(replace(log.config, compact_max_files=max_files))
        for _ in range(2):
            seal(log, index)
            index += 1
            log.advance(flush=True)

        files = published_files(log)
        assert len(files) <= max_files + 1, "within two passes"
        exactly_once(log, index * PER_SEAL)
        (swapped,) = [f for f in files if is_compacted(f.path)]

        log.set_config(replace(log.config, compact_max_files=None))
        for _ in range(15):
            seal(log, index)
            index += 1
            log.advance(flush=True)
            assert [f.path for f in unfinished_uploads(log)] == [swapped.path], (
                "nothing uploaded unfinished once it is off"
            )

        # A target the next growth crosses, finishing the file.
        log.set_config(
            replace(
                log.config,
                target_compact_size=swapped.size + 1,
                target_compact_step_size=1,
            )
        )
        for _ in range(2):
            seal(log, index)
            index += 1
            log.advance(flush=True)

        files = published_files(log)
        finished_files = finished(log, files)
        assert [f.start for f in finished_files] == [1], "finished, and swapped"
        assert swapped.path not in {f.path for f in files}, "over the last version"
        exactly_once(log, index * PER_SEAL)

        # The next in-progress file grows by step, owes its swap, and waits.
        for _ in range(3):
            seal(log, index)
            index += 1
            log.advance(flush=True)
            assert not unfinished_uploads(log), "not uploaded unfinished"

        assert owed(log, head(log)), "it grew"
        exactly_once(log, index * PER_SEAL)
