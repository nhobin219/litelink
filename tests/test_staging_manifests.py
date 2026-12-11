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

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyiceberg.exceptions import CommitFailedException

import litelink
from litelink._layout import Layout
from litelink._statistics import rollup
from litelink._table import METADATA_PROPERTIES, LogTable
from litelink._tiers import encode

if TYPE_CHECKING:
    from pathlib import Path

    from pyiceberg.manifest import ManifestFile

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

    Falsify by deleting the target from `METADATA_PROPERTIES`: the table never
    has it.
    """
    with litelink.new(tmp_path, "s", schema=SCHEMA) as log:
        seal(log, 1)

    monkeypatch.delitem(METADATA_PROPERTIES, TARGET)
    with litelink.open(tmp_path, "s") as log:
        seal(log, 1, start=1)
        table = log._table  # noqa: SLF001
        table.reload()

        assert table.properties.get(TARGET) == "1048576"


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
