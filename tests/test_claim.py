"""Ownership that outlives the process holding it (SPEC §13.6, §11).

§11 records the hazard in both directions: a maintenance process redoing the
writer's in-flight seal, and a writer deleting a maintenance process's
half-written compaction. A lock cannot resolve it, because a lock says nothing
about a process that is no longer running.
"""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest

import litelink
from litelink import LogConfig, WriteHandle
from litelink._claim import Claim, Renewal, new_owner
from litelink._handle import EVERYTHING
from litelink._layout import Layout
from litelink._sqlite import SqliteBackend
from litelink._transaction import WriteLock
from tests.conftest import sqlite_backend

if TYPE_CHECKING:
    from pathlib import Path

SCHEMA = pa.schema([pa.field("event_ts", pa.int64()), pa.field("key", pa.string())])


def open_log(root: Path, config: LogConfig | None = None) -> WriteHandle:
    if Layout(root, "s").buffer_db.exists():
        return litelink.open(root, "s")

    return litelink.new(root, "s", schema=SCHEMA, sort_by=("event_ts",), config=config)


def rows(n: int, start: int = 0) -> list[dict[str, object]]:
    return [{"event_ts": i, "key": f"k{i}"} for i in range(start, start + n)]


def test_a_lease_is_never_a_passenger_in_another_transaction(tmp_path: Path) -> None:
    """A lease write must be its own transaction, or it is not a claim at all.

    The connection is shared, and every buffer write takes `Buffer._lock`
    around an explicit BEGIN. A lease statement issued without that lock lands
    INSIDE whatever transaction is open — an append's — and then commits or
    rolls back with it. A rolled-back append took the lease row with it and
    left its holder believing it held a role the table no longer recorded.

    Observed as two sealers writing the same file, with pyiceberg refusing the
    second: "Cannot add files that are already referenced by table".
    """
    with open_log(tmp_path) as log:
        buffer = log._buffer
        lease = buffer.claim("seal", 0, EVERYTHING, new_owner())
        acquired = threading.Event()
        taken: list[bool] = []

        def take() -> None:
            taken.append(lease.acquire())
            acquired.set()

        with (
            pytest.raises(RuntimeError, match="roll back"),
            sqlite_backend(buffer).write(),
        ):
            grabber = threading.Thread(target=take)
            grabber.start()
            # Without the lock on the lease, this lands inside the transaction
            # below and is undone by it.
            acquired.wait(0.5)
            raise RuntimeError("roll back")

        grabber.join(5)

        assert taken == [True], f"the lease was never taken: {taken}"
        assert lease.held(), "an unrelated rollback erased a held lease"


def test_a_second_owner_is_refused(tmp_path: Path) -> None:
    with open_log(tmp_path) as log:
        ours = log._lease("seal")
        theirs = log._buffer.claim("seal", 0, EVERYTHING, new_owner())

        assert ours.acquire()
        assert not theirs.acquire(), "two owners held the same role"

        ours.release()

        assert theirs.acquire(), "release did not free it"


def test_one_log_hands_out_a_distinct_owner_every_time(tmp_path: Path) -> None:
    """Which is what lets the lease be the only guard.

    An owner fixed per WriteHandle would be re-entered by every thread sharing it, and
    the role would exclude nothing inside a process. Minting per attempt means
    the second caller is a stranger to the row, wherever it is running.
    """
    with open_log(tmp_path) as log:
        ours = log._lease("seal")

        assert ours.acquire()
        assert not log._lease("seal").acquire(), "a second attempt re-entered"
        assert ours.acquire(), "a retry could not re-take the lease it holds"


def test_an_expired_lease_can_be_taken_over(tmp_path: Path) -> None:
    """A killed process must not strand the role forever.

    Safe because the takeover replays rather than duplicates: `sealing` records
    the range and its path before the file exists (I2), so redoing it writes the
    same file to the same name.
    """
    with open_log(tmp_path) as log:
        dying = log._buffer.claim(
            "seal",
            0,
            EVERYTHING,
            new_owner(),
            ttl_ms=1,
        )

        assert dying.acquire()
        time.sleep(0.05)
        assert log._lease("seal").acquire(), "an expired lease blocked its successor"


def test_recovery_leaves_another_owners_seal_alone(tmp_path: Path) -> None:
    """§11's hazard, in the direction that loses data.

    A second opener must not redo an in-flight seal it does not own — that is
    how it ends up re-registering a file the owner is about to register itself.
    """

    holder = open_log(tmp_path)
    holder.extend(rows(4))
    path = holder._layout.seal_path(1, 5, "tok")
    holder._buffer.claim_seal(1, 5, path)

    # Someone else holds the seal role and is still working. Taken on the
    # holder's own connection so it outlives the WriteHandle opened below.
    other = holder._buffer.claim("seal", 0, EVERYTHING, new_owner())
    assert other.acquire()

    with open_log(tmp_path) as reopened:
        assert reopened._buffer.pending_seal() is not None, (
            "recovery replayed a seal another owner held"
        )

    other.release()

    with open_log(tmp_path) as after:
        assert after._buffer.pending_seal() is None, "did not replay once free"

    holder.close()


def test_maintain_does_nothing_while_another_owner_holds_the_range(
    tmp_path: Path,
) -> None:
    """The local routines skip a range another owner holds, and `publish` —
    which claims the whole log — raises, after them.

    The passes claim the ranges they work on (§4a), so compaction leaves
    claimed work for the next pass. A refused publish is not that: maintenance
    is meant to run in one process, so a second owner is a deployment error,
    and `advance` says so rather than quietly publishing nothing.

    Falsify by swallowing the refused publish in `advance`: no raise.
    """
    with open_log(
        tmp_path, LogConfig(target_seal_size=4096, compact_min_files=2)
    ) as log:
        for i in range(3):
            log.extend(rows(4, start=i * 4))
            log.seal(flush=True)

        before = len(log._table.data_files())

        assert before >= 2

        other = log._buffer.claim("maintain", 0, EVERYTHING, new_owner())

        assert other.acquire()

        with pytest.raises(RuntimeError, match="another owner"):
            log.advance()

        assert len(log._table.data_files()) == before, (
            "worked on a range another owner had claimed"
        )

        other.release()
        # Flushed: the trailing run is still open, so only a flush merges it.
        log.compact(flush=True)

        assert len(log._table.data_files()) < before


def test_a_rejected_maintain_does_not_strand_the_lease(tmp_path: Path) -> None:
    """A refusal must not lock out the process that could have done the work."""
    log = litelink.new(
        tmp_path, "s", schema=SCHEMA, sort_by=("event_ts",), published="s3://bucket/x"
    )
    # publish() refuses without credentials reaching a real endpoint; what matters
    # is that a refusal hands the lease back rather than holding it for its TTL.
    with pytest.raises(Exception):  # noqa: B017, PT011 - any refusal will do
        log.publish()

    other = log._buffer.claim("maintain", 0, EVERYTHING, new_owner())

    assert other.acquire(), "the refused call kept the lease"

    log.close()


def test_threads_in_one_process_still_exclude_each_other(tmp_path: Path) -> None:
    """The lease alone, with no in-process flag behind it.

    Two threads calling `seal` are two owners, so one loses on the same row that
    would refuse another process — nothing here knows it is in one process.

    Asserted on the FILES, not on the return values. Both calls report the same
    cut, because the cut is what `seal` promises and both threads asked for the
    same one; what the lease decides is which of them writes it, and writing it
    twice is the failure worth catching.
    """
    with open_log(tmp_path, config=LogConfig(target_seal_size=1 << 30)) as log:
        log.extend(rows(200))
        started = threading.Event()
        results: list[object] = []

        def seal_twice() -> None:
            started.set()
            results.append(log.seal(flush=True))

        first = threading.Thread(target=seal_twice)
        first.start()
        started.wait(5)
        results.append(log.seal(flush=True))
        first.join(10)

        assert log.staging_files() == 1, "two threads each wrote a file"
        assert log.staging_rows() == 200
        assert set(results) == {201}, f"threads disagreed on the cut: {results}"


def test_a_separate_process_can_seal(tmp_path: Path) -> None:
    """The point of the exercise.

    A sealing thread starves the appending one through the GIL, because a seal
    is CPU-bound in pure Python. A sealing process does not share the GIL, and
    the lease is what makes it safe for the sealer to be somewhere else.

    The writer's threshold is set out of reach so that nothing it does can seal;
    everything here is the other process's work.
    """
    config = LogConfig(target_seal_size=1 << 30)
    with litelink.new(
        tmp_path, "s", schema=SCHEMA, sort_by=("event_ts",), config=config
    ) as log:
        log.extend(rows(500))

        assert log.staging_extent() is None, "the writer sealed something itself"

    sealer = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(f"""
                import litelink
                with litelink.open({str(tmp_path)!r}, "s") as log:
                    end = log.seal(flush=True)
                    print("SEALED", end, log.staging_rows())
            """),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert sealer.returncode == 0, sealer.stderr
    assert "SEALED 501 500" in sealer.stdout, f"{sealer.stdout}\n{sealer.stderr}"

    with litelink.open(tmp_path, "s") as reopened:
        assert reopened.staging_rows() == 500, "the other process's seal is not visible"
        assert reopened.buffered_rows() == 0, "buffer was not cleared"
        assert len(reopened.scan().read_all()) == 500


def test_a_writer_defers_to_a_sealer_in_another_process(tmp_path: Path) -> None:
    """No configuration decides this — the lease does.

    A writer sealing in-process still tries; it simply loses. So an
    operator adds a sealer process without changing the writer, and if that
    process dies the writer takes the role back when the lease lapses.
    """
    # Nothing seals here, so the only seals are the explicit ones below and
    # the assertions are not racing this log's own thread.
    config = LogConfig(target_seal_size=1 << 30)
    with open_log(tmp_path, config=config) as log:
        log.extend(rows(400))

        elsewhere = log._buffer.claim("seal", 0, EVERYTHING, new_owner())
        assert elsewhere.acquire(), "could not simulate another sealer"

        # The cut is recorded either way — that is `seal`'s promise and it does
        # not depend on who holds the lease. What the holder owns is the WRITE.
        assert log.seal(flush=True) == 401, "did not record the cut"
        assert log.staging_files() == 0, "wrote a file while another held the role"

        elsewhere.release()

        assert log.seal(flush=True) == 401, "did not take the role back once free"
        assert log.staging_files() == 1, "the queued cut was never written"


def test_a_replayed_seal_hands_the_lease_back(tmp_path: Path) -> None:
    """Every exit from a seal releases, including the one that only recovers.

    The replay path returns early, and returning early past the release left
    the seal role dead for its whole TTL: the drain loop above it exits with
    groups still queued and nothing able to pick them up for 30 seconds.
    """

    config = LogConfig(target_seal_size=1 << 30)
    with open_log(tmp_path, config=config) as log:
        log.extend(rows(50))

        # A seal that committed but never retired its group.
        log._buffer.close_open_group()
        group = log._buffer.pending_group()
        assert group is not None
        start, end = group
        path = log._layout.seal_path(start, end, "tok")
        log._buffer.claim_seal(start, end, path)
        log._write_and_commit(start, end, path)

        assert log.seal() == end, "the replay did not finish the seal"

        # The role must be free again immediately, not in thirty seconds.
        taker = log._buffer.claim("seal", 0, EVERYTHING, new_owner())

        assert taker.acquire(), "the replay path kept the seal lease"


def test_a_lapsed_writer_cannot_commit_or_clear_a_successors_claim(
    tmp_path: Path,
) -> None:
    """A stalled writer wakes believing it still owns the seal. It does not.

    Unique per-attempt names removed an accidental fence: under the old shared
    name, a lapsed writer's `register` failed with "already referenced by
    table". With its own name it succeeds, and the range lands in the table
    TWICE — silent duplicate rows, which is worse than the torn file the
    unique names were introduced to prevent.

    Two guards replace that accident. The commit is fenced on the lease, and
    the file is queued for deletion when the fence rejects it so that it stays
    nameable. And `finish_seal` clears only the claim it is given, so a lapsed
    writer cannot wipe the record its successor is working under.
    """
    config = LogConfig(target_seal_size=1 << 30)
    with open_log(tmp_path, config=config) as log:
        log.extend(rows(40))
        log._buffer.close_open_group()
        group = log._buffer.pending_group()

        assert group is not None
        start, end = group
        path = log._layout.seal_path(start, end, "lapsed")
        log._buffer.claim_seal(start, end, path)

        # A lease this writer no longer holds.
        lapsed = log._buffer.claim("seal", 0, EVERYTHING, new_owner(), ttl_ms=1)

        assert lapsed.acquire()
        time.sleep(0.05)
        stolen = log._buffer.claim("seal", 0, EVERYTHING, new_owner())

        assert stolen.acquire(), "could not simulate the takeover"

        with pytest.raises(RuntimeError, match="lost the claim on this seal range"):
            log._write_and_commit(start, end, path, lapsed)

        assert log.staging_files() == 0, "a lapsed writer committed anyway"
        assert path in log._buffer.queued_deletions(), (
            "its file is on disk and reachable from nothing"
        )

        # And it cannot clear a claim that is no longer its own.
        log._buffer.claim_seal(start, end, "someone-elses")

        assert not log._buffer.finish_seal(end, path), "wiped a successor's claim"
        assert log._buffer.pending_seal() is not None


def test_a_lapsed_claim_renews_only_while_nobody_has_taken_it(
    tmp_path: Path,
) -> None:
    """Expiry alone does not end a claim; being TAKEN does.

    Refusing to renew once expired was tried and is worse: a slow but
    uncontested operation then fails deterministically for ever, since the TTL
    is fixed and every retry recomputes the same work and dies at the same
    place. What ends a claim is the taker deleting its row on the way in, so a
    renew that matches nothing is exactly a renew that lost.
    """
    with open_log(tmp_path) as log:
        stalled = log._buffer.claim("seal", 0, 100, new_owner())

        assert stalled.acquire()

        # Expired in place, and nobody wants the range.
        with sqlite_backend(log._buffer).write() as cur:
            cur.execute(
                "UPDATE claim SET expires_at = 1 WHERE id = ?", (stalled.row_id,)
            )

        assert not stalled.held()
        assert stalled.renew(), "an uncontested holder must be able to carry on"
        assert stalled.held()

        # Now expire it again and let another owner take the range.
        with sqlite_backend(log._buffer).write() as cur:
            cur.execute(
                "UPDATE claim SET expires_at = 1 WHERE id = ?", (stalled.row_id,)
            )

        taker = log._buffer.claim("seal", 50, 150, new_owner())

        assert taker.acquire()
        assert not stalled.renew(), "renewed a range another owner had taken"

        taker.release()


def test_a_buffer_with_the_inclusive_column_names_is_renamed_on_open(
    tmp_path: Path,
) -> None:
    """`claim` and `compacting` named their range `lo`/`hi` before every range
    became half-open. A writer's open renames them to `start_offset` and
    `end_offset`, keeping their rows, and claims still exclude exactly what
    overlaps.

    Falsify by dropping `_rename_range_columns` from `Buffer._create`: the
    claim insert names a column the old table does not have.
    """

    open_log(tmp_path).close()
    db = Layout(tmp_path, "s").buffer_db
    with sqlite3.connect(db) as con:
        for table in ("claim", "compacting"):
            con.execute(f"ALTER TABLE {table} RENAME COLUMN start_offset TO lo")
            con.execute(f"ALTER TABLE {table} RENAME COLUMN end_offset TO hi")

        con.execute("INSERT INTO compacting (lo, hi, rel_path) VALUES (1, 5, 'x')")

    with litelink.open(tmp_path, "s") as log:
        for table in ("claim", "compacting"):
            with sqlite_backend(log._buffer).read() as cur:
                columns = {row[1] for row in cur.execute(f"PRAGMA table_info({table})")}

            assert {"start_offset", "end_offset"} <= columns
            assert not {"lo", "hi"} & columns

        # Read through the renamed columns by recovery, which queued its file.
        assert log._buffer.pending_outputs() == []
        assert "x" in log._buffer.queued_deletions()

        held = log._buffer.claim("compact", 10, 20, new_owner())
        assert held.acquire()
        assert not log._buffer.claim("compact", 19, 30, new_owner()).acquire()
        adjacent = log._buffer.claim("compact", 20, 30, new_owner())
        assert adjacent.acquire(), "[10, 20) and [20, 30) do not overlap"
        held.release()
        adjacent.release()


class _CommitThenRaise:
    """A connection whose COMMIT lands and then raises — an error, or a
    signal, arriving inside it (#187)."""

    def __init__(
        self, connection: sqlite3.Connection | sqlite3.Cursor, error: BaseException
    ) -> None:
        self._connection = connection
        self._error = error

    def cursor(self) -> _CommitThenRaise:
        assert isinstance(self._connection, sqlite3.Connection)
        return _CommitThenRaise(self._connection.cursor(), self._error)

    def __getattr__(self, name: str) -> object:
        return getattr(self._connection, name)

    def execute(self, sql: str, parameters: tuple[object, ...] = ()) -> sqlite3.Cursor:
        result = self._connection.execute(sql, parameters)
        if sql == "COMMIT":
            raise self._error

        return result


@pytest.mark.parametrize(
    "error",
    [sqlite3.OperationalError("disk I/O error"), KeyboardInterrupt()],
    ids=["operational error", "keyboard interrupt"],
)
def test_a_failure_inside_commit_raises_itself_and_orphans_no_claim(
    tmp_path: Path, error: BaseException
) -> None:
    """The original error propagates — a KeyboardInterrupt stays one, so a
    stop signal is not swallowed by a per-pass `except Exception` — and the
    row the COMMIT already wrote is gone, so the next pass over the range is
    not refused for the TTL.

    Falsify with the bare ROLLBACK: `acquire` raises "cannot rollback - no
    transaction is active", and the second claim is refused.
    """
    open_log(tmp_path).close()
    connection = sqlite3.connect(Layout(tmp_path, "s").buffer_db, isolation_level=None)
    try:
        backend = SqliteBackend(
            _CommitThenRaise(connection, error),  # ty: ignore[invalid-argument-type]
            connection,
            connection,
            WriteLock(),
        )
        claim = Claim(
            backend,
            "publish",
            1,
            10,
            new_owner(),
        )
        with pytest.raises(type(error)) as raised:
            claim.acquire()

        assert raised.value is error
        assert connection.execute("SELECT COUNT(*) FROM claim").fetchone() == (0,)
        assert claim.row_id is None

        other = Claim(
            SqliteBackend(connection, connection, connection, WriteLock()),
            "publish",
            1,
            10,
            new_owner(),
        )
        assert other.acquire()
    finally:
        connection.close()


def test_a_stop_signal_during_failed_claim_cleanup_propagates(tmp_path: Path) -> None:
    """Falsify by suppressing BaseException around acquire's cleanup: the
    first OperationalError replaces the KeyboardInterrupt that follows it.
    """
    errors = [sqlite3.OperationalError("first commit"), KeyboardInterrupt()]

    class InterruptedCleanup(_CommitThenRaise):
        def cursor(self) -> InterruptedCleanup:
            assert isinstance(self._connection, sqlite3.Connection)
            return InterruptedCleanup(self._connection.cursor(), errors[0])

        def execute(
            self, sql: str, parameters: tuple[object, ...] = ()
        ) -> sqlite3.Cursor:
            result = self._connection.execute(sql, parameters)
            if sql == "COMMIT":
                raise errors.pop(0)

            return result

    with open_log(tmp_path) as log:
        backend = sqlite_backend(log)
        real = backend._writer
        backend._writer = InterruptedCleanup(real, errors[0])  # ty: ignore[invalid-assignment]
        claim = log._buffer.claim("publish", 1, 10, new_owner())
        try:
            with pytest.raises(KeyboardInterrupt):
                claim.acquire()

            assert claim.row_id is None
            assert errors == []
        finally:
            backend._writer = real


def test_renewal_renews_only_when_due() -> None:
    """`Renewal` asks after every step and renews once per `every` of its clock:
    at the first call, whatever the clock says, then each time `every` has
    passed since the last renewal. A renewal that finds the claim taken raises,
    as `checkpoint` does.

    Falsify by renewing on every call, or never after the first: the count
    differs. Falsify the raise by ignoring `renew`'s answer.
    """
    now = [100.0]
    answers: list[bool] = []

    def renew() -> bool:
        answers.append(True)

        return True

    renewal = Renewal(renew, 10.0, lambda: now[0])
    renewal()
    assert len(answers) == 1, "the first call renews"

    for step in (3.0, 3.0, 3.0):
        now[0] += step
        renewal()

    assert len(answers) == 1, "9 s of a 10 s interval renews nothing"

    now[0] += 1.0
    renewal()
    assert len(answers) == 2, "due at 10 s since the last renewal"

    now[0] += 9.9
    renewal()
    assert len(answers) == 2, "the interval counts from the renewal, not the start"

    lost = Renewal(lambda: False, 10.0, lambda: now[0])
    with pytest.raises(RuntimeError, match="lost the claim"):
        lost()
