"""A staging commit's manifest work is bounded by the manifest target, not the
table (streamcast#295).

litelink merges manifests on every commit, and under pyiceberg's 8 MiB default
target a merge rewrites one manifest naming every live file, which is what
OOM-killed a seal role at 7,400 small files. `commit.manifest.target-size-bytes`
caps what a merge rewrites, and the staging rollup folds one manifest at a time
instead of listing every file.

The shipped target is 1 MiB, about 7,000 entries of this one-column table, so
the tests that need full bins scale it down 100x: the shape of the bins is the
same, and it shows in tens of seals instead of thousands. The scaled target
reads the shipped one, so a table property that is missing fails here too.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.manifest import ManifestEntryStatus, ManifestFile

import litelink
from litelink._layout import Layout
from litelink._statistics import rollup
from litelink._table import METADATA_PROPERTIES, LogTable
from litelink._tiers import encode

if TYPE_CHECKING:
    from pathlib import Path

    from pyiceberg.io import FileIO
    from pyiceberg.manifest import ManifestEntry

    from litelink import WriteHandle

TARGET = "commit.manifest.target-size-bytes"
SCHEMA = pa.schema([pa.field("x", pa.int64())])


def scaled_target() -> int:
    """The shipped target over 100: about 15 entries a bin here, since a
    one-entry manifest of this table is ~4.2 KB of Avro header and each entry
    ~145 B more."""
    return int(METADATA_PROPERTIES[TARGET]) // 100


def seal(log: WriteHandle, count: int, start: int = 0) -> None:
    """`count` one-row seals, each its own staging commit."""
    for i in range(start, start + count):
        log.extend([{"x": i}])
        log.seal(flush=True)


def manifests(table: LogTable) -> list[ManifestFile]:
    """The current snapshot's manifests, newest first as pyiceberg lists them."""
    table.reload()
    snapshot = table._table.current_snapshot()  # noqa: SLF001
    assert snapshot is not None
    return list(snapshot.manifests(table._table.io))  # noqa: SLF001


def live(manifest: ManifestFile) -> int:
    return (manifest.added_files_count or 0) + (manifest.existing_files_count or 0)


def strip_target(root: Path) -> None:
    """Leave the staging table as 0.15.2 and earlier wrote it: every other
    property, and no manifest target."""
    table = LogTable.load(Layout(root, "s"), readonly=True)

    def remove() -> None:
        with table._table.transaction() as transaction:  # noqa: SLF001
            transaction.remove_properties(TARGET)

    table._commit(remove)  # noqa: SLF001
    table.reload()
    assert TARGET not in table.properties, "the setup must remove it"


def test_staging_commit_rewrites_only_the_newest_manifest_bin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Past two full bins, a seal leaves every manifest but the newest as it
    was, and the one it rewrites is within the target.

    Falsify by deleting the target from `METADATA_PROPERTIES` (no shipped
    target to scale), or by setting it to 8 MiB, pyiceberg's default: the
    scaled target is then above this table, and there is one manifest,
    rewritten whole by every seal.
    """
    target = scaled_target()
    monkeypatch.setitem(METADATA_PROPERTIES, TARGET, str(target))
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 40)
        before = manifests(log._table)  # noqa: SLF001

        seal(log, 1, start=40)
        after = manifests(log._table)  # noqa: SLF001
        read = log.scan().read_all().column("x").to_pylist()

    assert sorted(read) == list(range(41)), "every bin reads back"
    assert sum(live(m) for m in after) == 41
    assert len(after) >= 3, "two full bins and the newest"
    assert len(after) <= 4, "the bins merge, not one manifest per seal"
    assert all(live(m) > 1 for m in after[1:]), "the older bins are merged"
    kept = {m.manifest_path for m in before}
    assert all(m.manifest_path in kept for m in after[1:])
    assert after[0].manifest_path not in kept
    assert after[0].manifest_length <= target


def test_staging_statistics_never_hold_every_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rollup a seal stores is the same as one over every live file, and is
    folded without `live_files`, which lists them all at once.

    Merging is off so the table has a manifest per seal, and the fold has to
    visit each.

    Falsify by rolling up `live_files()` in `statistics_at` again: the seal's
    store fails (`after_commit` suppresses it) and the stored row is of an
    older version. Or by yielding only the first manifest's files: the stored
    rollup counts one file and misses the others' bounds.
    """
    monkeypatch.setitem(METADATA_PROPERTIES, "commit.manifest-merge.enabled", "false")
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        table = log._table  # noqa: SLF001

        def refuse(_: LogTable) -> None:
            msg = "the staging rollup must not list every live file"
            raise AssertionError(msg)

        monkeypatch.setattr(LogTable, "live_files", refuse)
        seal(log, 3)

        # Walked here, not through `LogTable`, so the expectation does not share
        # the walk it checks.
        files = [
            entry.data_file
            for manifest in manifests(table)
            for entry in manifest.fetch_manifest_entry(
                table._table.io,  # noqa: SLF001
                discard_deleted=True,
            )
        ]
        assert len(files) == 3, "a manifest per seal"
        expected = rollup("staging", table._table.schema(), files)  # noqa: SLF001
        assert expected.file_count == 3
        _, found = log._buffer.tiers()  # noqa: SLF001
        offsets, statistics, version = found["staging"]

        assert version == table.metadata_location
        assert offsets == (1, 4)
        assert statistics == encode(log._buffer.shape().table, expected)  # noqa: SLF001


def test_existing_table_gains_manifest_target_on_open(tmp_path: Path) -> None:
    """A staging table written before the target gets it at a writer's open,
    through `ensure_metadata_properties`.

    Falsify by deleting the target from `METADATA_PROPERTIES`: the open adds
    nothing.
    """
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 1)

    strip_target(tmp_path)
    with litelink.open(tmp_path, "s") as log:
        assert log._table.properties.get(TARGET) == "1048576"  # noqa: SLF001


def test_an_open_that_dies_before_the_target_commit_leaves_it_to_the_next(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash between loading the table and committing the property leaves
    the table as it was, and the next writer's open commits it.

    Falsify by deleting the target from `METADATA_PROPERTIES`: the second open
    has nothing to add either.
    """
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 1)

    strip_target(tmp_path)
    commit = LogTable._set_properties  # noqa: SLF001

    def die(_: LogTable, __: dict[str, str]) -> None:
        msg = "killed before the property commit"
        raise RuntimeError(msg)

    monkeypatch.setattr(LogTable, "_set_properties", die)
    with pytest.raises(RuntimeError, match="killed"):
        litelink.open(tmp_path, "s")

    monkeypatch.setattr(LogTable, "_set_properties", commit)
    assert TARGET not in LogTable.load(Layout(tmp_path, "s"), readonly=True).properties

    with litelink.open(tmp_path, "s") as log:
        assert log._table.properties.get(TARGET) == METADATA_PROPERTIES[TARGET]  # noqa: SLF001
        assert log.scan().read_all().num_rows == 1


def test_the_target_commit_retries_past_a_concurrent_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The property commit that loses the pointer's CAS to another commit
    reloads, retries and lands, keeping the other commit's change.

    The other commit runs from a hook at the point where this one has built its
    update and not yet committed it. pyiceberg applies a property update to the
    catalog's current metadata, so the CAS is lost only when the pointer moves
    inside the catalog's own commit; the hook raises what the catalog raises
    then, after the other commit has landed.

    Falsify by deleting the target from `METADATA_PROPERTIES`: nothing is
    committed, and the property is missing.
    """
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 1)

    strip_target(tmp_path)
    commit = LogTable._set_properties  # noqa: SLF001
    calls: list[dict[str, str]] = []

    def racing(table: LogTable, properties: dict[str, str]) -> None:
        calls.append(properties)
        if len(calls) == 1:
            other = LogTable.load(Layout(tmp_path, "s"), readonly=True)
            other.set_properties({"raced": "yes"})
            msg = "the pointer moved"
            raise CommitFailedException(msg)

        commit(table, properties)

    monkeypatch.setattr(LogTable, "_set_properties", racing)
    with litelink.open(tmp_path, "s") as log:
        properties = log._table.properties  # noqa: SLF001

    assert [list(c) for c in calls] == [[TARGET], ["raced"], [TARGET]]
    assert properties.get(TARGET) == METADATA_PROPERTIES[TARGET]
    assert properties.get("raced") == "yes"


def test_an_open_by_a_version_without_the_target_keeps_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """0.15.2 and earlier add the properties they know and remove none, and
    pyiceberg reads the target from the table, so an older writer on a table
    this version opened keeps it and commits within it.

    The table is created with the scaled target, so the older writer's 40
    seals fill bins: under pyiceberg's 8 MiB default they would be one
    manifest.

    Falsify by deleting the target from `METADATA_PROPERTIES`: the table never
    has it. Or by having `ensure_metadata_properties` remove a
    `commit.manifest.*` key it does not know: the older writer's seals merge
    into one manifest.
    """
    target = scaled_target()
    monkeypatch.setitem(METADATA_PROPERTIES, TARGET, str(target))
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 1)

    monkeypatch.delitem(METADATA_PROPERTIES, TARGET)
    with litelink.open(tmp_path, "s") as log:
        seal(log, 40, start=1)
        table = log._table  # noqa: SLF001
        after = manifests(table)

        assert table.properties.get(TARGET) == str(target)

    assert sum(live(m) for m in after) == 41
    assert len(after) >= 3, "the older writer's commits fill bins"
    assert after[0].manifest_length <= target


def test_a_manifest_over_the_target_from_before_it_is_never_rewritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The one large manifest a table built up under the 8 MiB default stays
    as it is once the target arrives: it is a bin of its own, and later seals
    merge beside it.

    Falsify by setting the shipped target to 8 MiB, pyiceberg's default: the
    scaled target is then above the old manifest, and every seal rewrites it
    with the new entry.
    """
    target = scaled_target()
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 1)

    strip_target(tmp_path)
    with monkeypatch.context() as old:
        old.delitem(METADATA_PROPERTIES, TARGET)
        with litelink.open(tmp_path, "s") as log:
            seal(log, 49, start=1)
            (large,) = manifests(log._table)  # noqa: SLF001

    monkeypatch.setitem(METADATA_PROPERTIES, TARGET, str(target))
    with litelink.open(tmp_path, "s") as log:
        seal(log, 3, start=50)
        after = manifests(log._table)  # noqa: SLF001

    assert [m.manifest_path for m in after[1:]] == [large.manifest_path]
    assert live(after[0]) == 3
    assert large.manifest_length > target, "the old manifest outgrew the target"


def test_a_seal_decodes_no_manifest_on_pyiceberg_pool_but_the_merged_bin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Past several full bins, the only manifests a seal decodes on pyiceberg's
    shared executor are the newest bin and the seal's own, which the merge
    rewrites. Everything else it walks, the duplicate-file check included, it
    walks on the committing thread, one manifest at a time.

    pyiceberg's executor is the only place a seal decodes manifests in
    parallel, so what it decodes is what can be held at once. pyiceberg's own
    duplicate check decodes every data manifest there, about min(manifests,
    workers) bins at once whatever the target. Recorded by thread, not by
    timing: pyiceberg's `executor.map` never runs a task on its caller.

    Falsify by passing `check_duplicate_files=True` to `add_files` in
    `LogTable._add_files`: the pool decodes every manifest of the table.
    """
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        table = log._table  # noqa: SLF001
        seal(log, 1)
        # Two one-entry manifests and a tenth: about three entries a bin. The
        # length depends on the paths in the entries, so it is read rather
        # than fixed; any merge needs two one-entry manifests to fit.
        (single,) = manifests(table)
        size = single.manifest_length
        table.set_properties({TARGET: str(2 * size + size // 10)})
        seal(log, 29, start=1)
        sealed = 30
        # Until a seal has just opened a bin, so the next one merges into it.
        while live(manifests(table)[0]) != 1:
            seal(log, 1, start=sealed)
            sealed += 1

        before = manifests(table)
        assert len(before) >= 6, "several full bins"

        caller = threading.get_ident()
        pooled: set[str] = set()
        walked: set[str] = set()
        decode = ManifestFile.fetch_manifest_entry

        def spy(
            manifest: ManifestFile, io: FileIO, discard_deleted: bool = True
        ) -> list[ManifestEntry]:
            seen = walked if threading.get_ident() == caller else pooled
            seen.add(manifest.manifest_path)

            return decode(manifest, io, discard_deleted=discard_deleted)

        monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", spy)
        seal(log, 1, start=sealed)
        monkeypatch.undo()
        after = manifests(table)

    assert {m.manifest_path for m in before[1:]} <= {m.manifest_path for m in after}
    assert {m.manifest_path for m in before} <= walked, "the spy sees every walk"
    assert len(after) == len(before), "the seal merged into the newest bin"
    assert before[0].manifest_path in pooled, "the merge, on the pool"
    assert len(pooled) <= 2, f"{len(pooled)} of {len(before)} manifests pooled"


def test_a_file_the_table_names_is_refused_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The duplicate-file check litelink runs instead of pyiceberg's refuses
    a path any manifest of the current snapshot names, and commits nothing.

    Falsify by skipping the check in `LogTable._add_files` (the `ValueError`
    is never raised and the file is registered twice), or by checking only the
    newest manifest (the oldest manifest's file is admitted). Merging is off,
    so each seal has a manifest of its own.
    """
    monkeypatch.setitem(METADATA_PROPERTIES, "commit.manifest-merge.enabled", "false")
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 3)
        table = log._table  # noqa: SLF001
        *_, oldest = manifests(table)
        assert len(manifests(table)) == 3
        (entry, *_) = oldest.fetch_manifest_entry(table._table.io)  # noqa: SLF001
        location = table.metadata_location

        with pytest.raises(ValueError, match="already referenced"):
            table.register([entry.data_file.file_path])

        table.reload()
        assert table.metadata_location == location, "nothing committed"


def test_staging_statistics_after_eviction_count_only_live_files(
    tmp_path: Path,
) -> None:
    """After an eviction, the stored staging rollup counts the EXISTING files
    and leaves out the DELETED tombstones the rewritten manifest also holds.

    The expectation reads entry statuses itself, not `discard_deleted`, so it
    does not share the filter it checks.

    Falsify by passing `discard_deleted=False` in `_live_data_files`: the
    stored rollup counts six files and keeps the evicted offsets' minimum.
    """
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 6)
        table = log._table  # noqa: SLF001
        table.evict_below(4)

        statuses = [
            (entry.status, entry.data_file)
            for manifest in manifests(table)
            for entry in manifest.fetch_manifest_entry(
                table._table.io,  # noqa: SLF001
                discard_deleted=False,
            )
        ]
        kinds = sorted(status.name for status, _ in statuses)
        assert kinds == ["DELETED"] * 3 + ["EXISTING"] * 3, "the case under test"
        files = [f for status, f in statuses if status != ManifestEntryStatus.DELETED]
        expected = rollup("staging", table._table.schema(), files)  # noqa: SLF001
        _, found = log._buffer.tiers()  # noqa: SLF001
        offsets, statistics, version = found["staging"]

        assert version == table.metadata_location
        assert offsets == (4, 7)
        assert expected.file_count == 3
        assert statistics == encode(log._buffer.shape().table, expected)  # noqa: SLF001
