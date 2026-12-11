"""Compaction of a log a 0.5 release widened in place (SPEC §6, §9).

Logs are immutable now, but 0.5's `add_column` widened one in place: files
sealed before the change lack the added column, and every later release still
reads them, a column a file predates reading null. Compaction has to align
them the same way, keeping null versus empty collections (#238) and null
parents with required children (#236).

The release tests write the log with litelink 0.5.1 from PyPI, as
`test_upgrade` does, rather than forging its layout; the offline test pins
the alignment itself with no network.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import textwrap
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import litelink
from litelink import LogConfig

if TYPE_CHECKING:
    from pathlib import Path

RELEASE = "0.5.1"

STRUCT = pa.struct([pa.field("a", pa.int64(), nullable=False), ("b", pa.string())])
NESTED = pa.list_(pa.struct([pa.field("a", pa.int64(), nullable=False)]))

# Each generation is the column `add_column` adds before it (None for the
# first), then its rows; `target_seal_size=1` seals each row as its own file. Types by name: the release's
# process builds them from the same names.
GENERATIONS: dict[str, list[tuple[tuple[str, str] | None, list[dict]]]] = {
    # The round-2 review's reproduction, exactly.
    "scalar": [
        (None, [{"x": 1}, {"x": 2}]),
        (("y", "int64"), [{"x": 3, "y": 30}, {"x": 4, "y": None}]),
    ],
    "struct": [
        (None, [{"x": 1}, {"x": 2}]),
        (("s", "struct"), [{"x": 3, "s": None}, {"x": 4, "s": {"a": 4, "b": None}}]),
    ],
    "nested": [
        (None, [{"x": 1}, {"x": 2}]),
        (
            ("n", "nested"),
            [{"x": 3, "n": None}, {"x": 4, "n": []}, {"x": 5, "n": [None, {"a": 5}]}],
        ),
    ],
    "generations": [
        (None, [{"x": 1}]),
        (("y", "int64"), [{"x": 2, "y": 20}, {"x": 3, "y": None}]),
        (
            ("s", "struct"),
            [
                {"x": 4, "y": 40, "s": None},
                {"x": 5, "y": None, "s": {"a": 5, "b": "e"}},
            ],
        ),
        (
            ("n", "nested"),
            [
                {"x": 6, "y": 60, "s": None, "n": None},
                {"x": 7, "y": None, "s": {"a": 7, "b": None}, "n": []},
                {"x": 8, "y": 80, "s": None, "n": [None, {"a": 8}]},
            ],
        ),
    ],
}

WRITE = textwrap.dedent(
    """
    import json, os
    import pyarrow as pa
    import litelink

    types = {
        "int64": pa.int64(),
        "struct": pa.struct(
            [pa.field("a", pa.int64(), nullable=False), ("b", pa.string())]
        ),
        "nested": pa.list_(pa.struct([pa.field("a", pa.int64(), nullable=False)])),
    }
    config = litelink.LogConfig(
        target_seal_size=1, target_compact_size=1 << 20, compact_min_files=2
    )
    scenarios = json.loads(os.environ["LITELINK_TEST_GENERATIONS"])
    for name, generations in scenarios.items():
        schema = pa.schema([("x", pa.int64())])
        with litelink.new(
            os.environ["LITELINK_TEST_ROOT"], name, schema=schema, config=config
        ) as log:
            for column, rows in generations:
                if column is not None:
                    log.add_column(column[0], types[column[1]])
                log.extend(rows)
                log.seal()
    print(json.dumps({"version": litelink.__version__}))
    """
)


def _expected(name: str) -> list[dict]:
    """Every row at its offset, with the columns it predates as null."""
    columns = ["x"] + [c[0] for c, _ in GENERATIONS[name] if c is not None]
    rows = [row for _, rows in GENERATIONS[name] for row in rows]

    return [
        {"litelink_offset": offset, **{c: row.get(c) for c in columns}}
        for offset, row in enumerate(rows, start=1)
    ]


@pytest.fixture(scope="module")
def released(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Every scenario's log, written and widened by the released litelink."""
    if shutil.which("uv") is None:
        pytest.skip("uv is not on PATH")

    root = tmp_path_factory.mktemp("released")
    env = {
        **os.environ,
        "LITELINK_TEST_ROOT": str(root),
        "LITELINK_TEST_GENERATIONS": json.dumps(GENERATIONS),
    }
    # Out of this checkout: `uv run` would otherwise resolve the project and
    # import this source tree rather than the release.
    done = subprocess.run(  # noqa: S603
        [
            "uv",
            "run",
            "--no-project",
            "--isolated",
            "--with",
            f"litelink=={RELEASE}",
            "python",
            "-c",
            WRITE,
        ],  # fmt: skip
        env=env,
        cwd=root,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    if done.returncode != 0 and "Failed to fetch" in done.stderr:
        pytest.skip(f"could not install litelink {RELEASE}: no network")

    assert done.returncode == 0, done.stderr
    report = json.loads(done.stdout.strip().splitlines()[-1])
    assert report["version"] == RELEASE, "the release, not this checkout, wrote it"

    return root


@pytest.mark.release
@pytest.mark.parametrize("name", list(GENERATIONS))
def test_compaction_aligns_files_a_released_widening_predates(
    released: Path, name: str
) -> None:
    """A 0.5.1 log widened by a scalar, a struct, a nested collection, or three
    times over compacts to one file holding every offset's complete value:
    null for a column a file predates, and null versus empty preserved.

    Falsify by reading only the columns each file has in `scan_range`
    (`native.schema.field(field.name)`): the older files raise `KeyError`.
    """
    # In place: the catalog records absolute paths, so a log cannot be
    # copied, and each case compacts only its own scenario's log.
    expected = _expected(name)
    with litelink.open(released, name) as log:
        assert log.staging_files() == len(expected), "one sealed file per row"
        assert log.scan().read_all().to_pylist() == expected, "read before"

        log.compact(flush=True)

        assert log.staging_files() == 1
        # The persisted file, not a read's restoration of it.
        persisted = pq.ParquetFile(log._table.data_files()[0].path).read()  # noqa: SLF001
        assert persisted.sort_by("litelink_offset").to_pylist() == expected
        assert log.scan().read_all().to_pylist() == expected

    with litelink.open(released, name) as log:
        assert log.scan().read_all().to_pylist() == expected, "after reopen"


def test_read_slice_aligns_a_file_to_a_wider_declared_schema(tmp_path: Path) -> None:
    """Offline: a slice of a file that lacks declared nullable columns reads
    them as null in the declared types, including a struct with a required
    child and a list of structs, ready for one Parquet writer.

    Falsify by reading only the columns each file has in `_read_offsets`: the
    absent columns raise `KeyError`. Falsify `_absent` by `pa.nulls`: the
    struct's required child is null and the Parquet writer refuses it.
    """
    config = LogConfig(target_seal_size=1)
    narrow = pa.schema([("x", pa.int64())])
    with litelink.new(tmp_path, "s", schema=narrow, config=config) as log:
        log.extend([{"x": 1}, {"x": 2}, {"x": 3}])
        log.seal(flush=True)
        declared = log._buffer.shape().table  # noqa: SLF001
        wider = pa.schema([*declared, pa.field("s", STRUCT), pa.field("n", NESTED)])

        # Exercise the reader a merge uses with its already-listed file.
        sliced = pa.concat_tables(
            [
                log._table.read_slice(data_file, 2, 4, wider)  # noqa: SLF001
                for data_file in log._table.data_files()  # noqa: SLF001
            ]
        ).sort_by("litelink_offset")

    assert sliced.schema.equals(wider)
    assert sliced.to_pylist() == [
        {"litelink_offset": offset, "x": offset, "s": None, "n": None}
        for offset in (2, 3)
    ]
    sink = pa.BufferOutputStream()
    pq.write_table(sliced, sink)
    assert pq.read_table(sink.getvalue()).to_pylist() == sliced.to_pylist()
