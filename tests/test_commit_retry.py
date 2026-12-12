"""A commit that loses the pointer's compare-and-swap is retried by litelink's
`_commit`, which re-runs every check on fresh metadata, and never by pyiceberg,
which re-runs none of them (#247, SPEC §4a)."""

from __future__ import annotations

import shutil
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.table import Transaction

import litelink
from litelink._handle import LogConfig
from litelink._layout import Layout
from litelink._maintenance import Maintenance
from litelink._table import METADATA_PROPERTIES, LogTable
from tests.test_log import open_log, rows
from tests.test_maintain import merge_due, offsets, seal_files
from tests.test_swap import PASSES, published_files, sized_log
from tests.test_swap import seal as seal_rows

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from litelink import WriteHandle

RETRIES = "commit.retry.num-retries"
SMALL = pa.schema([pa.field("x", pa.int64())])


def seal(log: WriteHandle, count: int, start: int = 0) -> None:
    """`count` one-row seals, each its own staging commit."""
    for i in range(start, start + count):
        log.extend([{"x": i}])
        log.seal(flush=True)


def covering(root: Path, offset: int, names: list[str]) -> list[str]:
    """Copies of one sealed file holding `offset` alone, under `names`, in
    `root`: different files for one offset range, as two owners of that range
    each write their own."""
    source = root / f"elsewhere-{names[0]}"
    with litelink.new(source, "s", schema=SMALL) as log:
        seal(log, offset)
        (sealed,) = [f for f in log._table.data_files() if f.start == offset]  # noqa: SLF001

    paths = []
    for name in names:
        path = root / f"{name}.parquet"
        shutil.copy(sealed.path, path)
        paths.append(str(path))

    return paths


def strip(table: LogTable) -> None:
    """Leave `table` as 0.15.3 and earlier wrote it: no retry property."""

    def remove() -> None:
        with table._table.transaction() as transaction:  # noqa: SLF001
            transaction.remove_properties(RETRIES)

    table._commit(remove)  # noqa: SLF001
    table.reload()
    assert RETRIES not in table.properties, "the setup must remove it"


def register_race(
    root: Path, monkeypatch: pytest.MonkeyPatch, one: str, two: str
) -> list[bool]:
    """Two handles register `one` and `two` for `[2, 3)`. The second commits
    from a hook at the point where the first has staged its files and not yet
    committed, so the first loses the CAS. Returns the second's result, then
    the first's, after checking each offset is in exactly one file."""
    first = LogTable.load(Layout(root, "s"), readonly=True)
    second = LogTable.load(Layout(root, "s"), readonly=True)
    add_files = LogTable._add_files  # noqa: SLF001
    results: list[bool] = []

    def racing(table: LogTable, transaction: Transaction, paths: list[str]) -> None:
        add_files(table, transaction, paths)
        if table is first and not results:
            results.append(second.register([two], end=3, start=2))

    monkeypatch.setattr(LogTable, "_add_files", racing)
    results.append(first.register([one], end=3, start=2))
    monkeypatch.setattr(LogTable, "_add_files", add_files)

    reader = LogTable.load(Layout(root, "s"), readonly=True)
    covers = sorted((f.start, f.end) for f in reader.data_files())
    assert covers == [(1, 2), (2, 3)], "every offset in exactly one file"

    return results


def test_two_owners_registering_one_range_land_one_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two handles register different files for `[2, 3)` at once, the first
    losing the CAS to the second. Its retry must see the range covered and add
    nothing: one file covers offset 2, and the first `register` reports it
    added nothing, so its caller queues its file.

    Falsify by deleting `commit.retry.num-retries` from `METADATA_PROPERTIES`:
    pyiceberg retries the append onto the new head without calling back into
    litelink, both `register` calls return True, and offset 2 is in two files,
    against §4's non-overlapping ranges.
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 1)

    one, two = covering(tmp_path, 2, ["race-one", "race-two"])

    assert register_race(root, monkeypatch, one, two) == [True, False]


def race_on_delete(
    monkeypatch: pytest.MonkeyPatch, other: Callable[[], None]
) -> list[int]:
    """Run `other` once, from inside the first commit that stages a delete,
    after the delete is staged and before the commit, so that commit loses
    the CAS to whatever `other` commits. Returns one entry per staged delete:
    two means `_commit` rebuilt the operation after the lost race, which
    pyiceberg's own retry never does."""
    real = Transaction.delete
    calls: list[int] = []

    def delete(transaction: Transaction, *args: Any, **kwargs: Any) -> None:
        real(transaction, *args, **kwargs)
        calls.append(len(calls))
        if len(calls) == 1:
            other()

    monkeypatch.setattr(Transaction, "delete", delete)

    return calls


def seal_elsewhere(root: Path, rows_from: int) -> Callable[[], None]:
    """A seal by another handle on the same log, as a seal role commits while
    the maintenance role holds its claim."""

    def run() -> None:
        with litelink.open(root, "s") as other:
            other.extend(rows(1, start=rows_from))
            other.seal(flush=True)

    return run


def test_a_merge_that_loses_to_a_seal_lands_on_litelink_s_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A compaction swap loses the CAS to a seal committing above it. With
    pyiceberg's retry off, `_commit` reloads, re-runs the swap and lands it,
    and the seal stands.

    Falsify by setting `_COMMIT_ATTEMPTS` to 1: the lost race escapes as
    `CommitFailedException` and the pass fails where it succeeded before.
    """
    with merge_due(tmp_path, 12) as log:
        deletes = race_on_delete(monkeypatch, seal_elsewhere(tmp_path, 999))
        log.compact()

        assert len(deletes) == 2, "the swap lost once and litelink retried it"
        assert log.staging_files() == 2, "the run merged, and the seal stands"
        assert offsets(log) == list(range(1, 50)), "every offset once"


def test_an_eviction_that_loses_to_a_seal_lands_on_litelink_s_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An eviction loses the CAS to a seal committing above it. `_commit`
    reloads and re-runs it, the evicted files leave, and the seal stands.

    Falsify by setting `_COMMIT_ATTEMPTS` to 1: the lost race escapes as
    `CommitFailedException`.
    """
    config = LogConfig(
        target_compact_size=1, staging_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.publish(flush=True)
        assert log.staging_files() == 3

        deletes = race_on_delete(monkeypatch, seal_elsewhere(tmp_path, 999))
        log.evict()

        assert len(deletes) == 2, "the eviction lost once and litelink retried it"
        (sealed,) = log._table.data_files()  # noqa: SLF001
        assert (sealed.start, sealed.end) == (13, 14), "only the seal is staged"
        assert offsets(log) == list(range(1, 14)), "every offset once"


def two_tables(root: Path) -> tuple[LogTable, LogTable]:
    return (
        LogTable.load(Layout(root, "s"), readonly=False),
        LogTable.load(Layout(root, "s"), readonly=False),
    )


def test_a_swap_retried_after_an_eviction_of_its_range_commits_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A swap of `[1, 3)` loses the CAS to an eviction below 2, as it can once
    a claim lapses. The retry finds the range's files changed and raises, as
    pyiceberg's own validated retry does, and the evicted row stays evicted
    (I8).

    Falsify by deleting the `unchanged()` call in `replace_range`: the retry
    deletes what is left of the range and adds the output, putting offset 1
    back into the staging table.
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 3)

    (merged,) = covering(tmp_path, 1, ["merged"])
    swapping, evicting = two_tables(root)
    race_on_delete(monkeypatch, lambda: evicting.evict_below(2))

    with pytest.raises(ValidationException, match="changed"):
        swapping.replace_range(1, 3, [merged])

    reader = LogTable.load(Layout(root, "s"), readonly=True)
    assert [(f.start, f.end) for f in reader.data_files()] == [(2, 3), (3, 4)]
    assert merged not in {f.path for f in reader.data_files()}


def test_an_eviction_retried_after_a_merge_in_its_range_commits_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An eviction below 3 loses the CAS to a swap that replaced `[1, 2)`
    with another file, as it can once a claim lapses. The retry finds the
    range's files changed and raises, as pyiceberg's own validated retry does,
    and the merged file stays in the table rather than leaving it unqueued.

    Falsify by deleting the `unchanged()` call in `evict_below`: the retry
    removes the merged file, which no deletion queue names (I2).
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 3)

    (merged,) = covering(tmp_path, 1, ["merged"])
    evicting, swapping = two_tables(root)
    race_on_delete(monkeypatch, lambda: swapping.replace_range(1, 2, [merged]))

    with pytest.raises(ValidationException, match="changed"):
        evicting.evict_below(3)

    reader = LogTable.load(Layout(root, "s"), readonly=True)
    assert [(f.start, f.end) for f in reader.data_files()] == [(1, 2), (2, 3), (3, 4)]
    assert merged in {f.path for f in reader.data_files()}


def test_an_existing_table_gains_the_retry_property_on_open(tmp_path: Path) -> None:
    """A staging table written before the property gets it at a writer's
    open, through `ensure_metadata_properties`, and a lost register race on it
    is then retried by litelink.

    Falsify by deleting the property from `METADATA_PROPERTIES`: the open adds
    nothing.
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 1)

    strip(LogTable.load(Layout(root, "s"), readonly=True))
    with litelink.open(root, "s") as log:
        assert log._table.properties.get(RETRIES) == "0"  # noqa: SLF001


def test_a_publish_adds_the_retry_property_to_the_published_table(
    tmp_path: Path,
) -> None:
    """A published table written before the property gets it at the next
    publish, as staging gets it at open.

    Falsify by deleting the property from `METADATA_PROPERTIES`: the publish
    adds nothing.
    """
    config = LogConfig(target_compact_size=1)
    with open_log(tmp_path, config) as log:
        seal_files(log, 1)
        log.publish(flush=True)
        published = log._published.require()  # noqa: SLF001
        strip(published)

        seal_files(log, 1)
        log.publish(flush=True)
        published.reload()

        assert published.properties.get(RETRIES) == "0"


def test_an_open_by_a_version_without_the_property_keeps_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """0.15.3 and earlier add the properties they know and remove none, and
    pyiceberg reads the retry count from the table, so an older writer on a
    table this version opened keeps it, and its register race is retried by
    its own `_commit`, which re-runs the coverage check.

    Falsify by having `ensure_metadata_properties` remove the property when
    it does not know it, standing in for a writer that strips it: pyiceberg
    retries again, and both registers land.
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 1)

    monkeypatch.delitem(METADATA_PROPERTIES, RETRIES)
    with litelink.open(root, "s") as log:
        assert log._table.properties.get(RETRIES) == "0"  # noqa: SLF001

    one, two = covering(tmp_path, 2, ["race-one", "race-two"])
    assert register_race(root, monkeypatch, one, two) == [True, False]


def test_commit_retries_forty_times_with_a_capped_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`_commit` is the only retry, so it makes the 40 attempts eight of its
    own around pyiceberg's five would, waiting at most 800 ms between two,
    and then raises.

    Falsify by setting `_COMMIT_ATTEMPTS` back to 8 (eight attempts), or by
    removing the cap from the backoff (the last waits run to minutes).
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 1)

    table = LogTable.load(Layout(root, "s"), readonly=True)
    waits: list[float] = []
    monkeypatch.setattr(time, "sleep", waits.append)
    attempts: list[int] = []

    def lose() -> None:
        attempts.append(len(attempts))
        msg = "the pointer moved"
        raise CommitFailedException(msg)

    with pytest.raises(CommitFailedException):
        table._commit(lose)  # noqa: SLF001

    assert len(attempts) == 40
    assert len(waits) == 39, "a wait between every two attempts"
    assert max(waits) <= 0.8
    assert max(waits[10:]) > 0.1, "the backoff still grows to the cap"


def test_a_swap_decided_before_an_eviction_of_its_range_commits_nothing(
    tmp_path: Path,
) -> None:
    """A swap decides to replace `[1, 3)`, an eviction below 2 lands under a
    lapsed claim, and the swapping handle's table is reloaded before the swap
    commits, as a seal on another thread of the handle reloads it. The first
    attempt already sees the eviction, so only the caller's own list shows
    the range changed: the swap raises and the evicted row stays evicted (I8).

    Falsify by ignoring `expected` in `LogTable._range_unchanged`: the first
    attempt takes the evicted range as its baseline and the swap refills
    offset 1.
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 3)

    (merged,) = covering(tmp_path, 1, ["merged"])
    swapping, evicting = two_tables(root)
    decided = [f.path for f in swapping.data_files() if f.start < 3]
    evicting.evict_below(2)
    swapping.reload()

    with pytest.raises(ValidationException, match="changed"):
        swapping.replace_range(1, 3, [merged], expected=decided)

    reader = LogTable.load(Layout(root, "s"), readonly=True)
    assert [(f.start, f.end) for f in reader.data_files()] == [(2, 3), (3, 4)]


def test_an_eviction_decided_before_a_merge_in_its_range_commits_nothing(
    tmp_path: Path,
) -> None:
    """An eviction decides to drop the files below 3, a swap replaces `[1, 2)`
    under a lapsed claim, and the evicting handle's table is reloaded before
    the eviction commits. The eviction raises on the caller's list, and the
    merged file, which no deletion queue names, stays in the table.

    Falsify by ignoring `expected` in `LogTable._range_unchanged`: the
    eviction removes the merged file unqueued (I2).
    """
    root = tmp_path / "log"
    with litelink.new(root, "s", schema=SMALL) as log:
        seal(log, 3)

    (merged,) = covering(tmp_path, 1, ["merged"])
    evicting, swapping = two_tables(root)
    decided = [f.path for f in evicting.data_files() if f.end <= 3]
    swapping.replace_range(1, 2, [merged])
    evicting.reload()

    with pytest.raises(ValidationException, match="changed"):
        evicting.evict_below(3, expected=decided)

    reader = LogTable.load(Layout(root, "s"), readonly=True)
    assert merged in {f.path for f in reader.data_files()}


def test_eviction_checks_the_files_it_decided_to_drop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Eviction decides what to drop, queues it, and commits. Between the
    queueing and the commit, a swap under a lapsed claim replaces the first
    file it dropped, and the handle's table is reloaded. The eviction raises
    rather than removing the merged file, which nothing queued.

    Falsify by removing `expected=dropped` from `Maintenance.evict`'s
    call to `evict_below`: the eviction commits and the merged file leaves
    the table named by no deletion queue.
    """
    config = LogConfig(
        target_compact_size=1, staging_retention=timedelta(microseconds=1)
    )
    with open_log(tmp_path, config) as log:
        seal_files(log, 3)
        log.publish(flush=True)
        first = log._table.data_files()[0]  # noqa: SLF001
        merged = str(tmp_path / "merged.parquet")
        shutil.copy(first.path, merged)
        enqueue = Maintenance._enqueue  # noqa: SLF001
        raced: list[bool] = []

        def racing(maintenance: Maintenance, paths: Any) -> None:
            enqueue(maintenance, paths)
            if not raced:
                raced.append(True)
                other = LogTable.load(Layout(tmp_path, "s"), readonly=False)
                other.replace_range(first.start, first.end, [merged])
                log._table.reload()  # noqa: SLF001

        monkeypatch.setattr(Maintenance, "_enqueue", racing)
        with pytest.raises(ValidationException, match="changed"):
            log.evict("staging")

        assert raced, "the race ran"
        log._table.reload()  # noqa: SLF001
        assert merged in {f.path for f in log._table.data_files()}  # noqa: SLF001


def test_a_published_swap_checks_the_files_it_decided_to_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A finished merged file is swapped into the published table for the
    early copies it decided to replace. Just before the commit, an eviction
    removes the first of them under a lapsed claim and reloads the published
    table. The swap raises rather than refilling the evicted rows (I8).

    Falsify by removing `expected=superseded` from `_swap_merged`'s call to
    `replace_range`: the swap commits over the eviction, and the merged file
    lands in the published table.
    """
    real = LogTable.replace_range
    raced: list[str] = []

    def racing(
        table: LogTable, start: int, end: int, *args: Any, **kwargs: Any
    ) -> None:
        if table._is_published and not raced:  # noqa: SLF001
            (uri,) = args[0]
            raced.append(uri)
            inside = [f for f in table.data_files() if f.start >= start]
            table.evict_below(min(f.end for f in inside))

        real(table, start, end, *args, **kwargs)

    with sized_log(tmp_path) as log:
        monkeypatch.setattr(LogTable, "replace_range", racing)
        with pytest.raises(ValidationException, match="changed"):  # noqa: PT012
            for index in range(1, PASSES):
                seal_rows(log, index)
                log.advance(flush=True)

        assert raced, "a finished file was swapped"
        assert raced[0] not in {f.path for f in published_files(log)}
