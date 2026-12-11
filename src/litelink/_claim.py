"""Per-operation ownership of an offset RANGE (SPEC §4a, §13.6).

Two questions have to be answered before a maintenance pass may start work, and
only one of them is answerable from the data. **May these two run together** is
interval arithmetic: offsets are immutable and files cover contiguous
non-overlapping ranges (§4), so two operations on disjoint ranges commute, and
whether they are disjoint is a comparison of two integers. **Is this in-flight
record live work, or did the process holding it die** is not derivable from
anything; only a deadline answers it.

So a claim carries both: a range, and an owner with an expiry. One row per
OPERATION rather than one per role, which is what lets several passes run at
once without excluding each other by kind — a compaction merging one run and a
publish pushing another have nothing to say to each other.

**The check and the insert are one transaction.** Reading the live claims,
deciding, and then inserting leaves exactly the window the decision was meant to
close: eviction sees no claim and decides to drop everything below 500, a
compaction claims [400, 600) and starts merging, eviction commits its removal,
and the merge commits rows 400-500 back. Both sides declaring in a transaction
that saw the other's absence is what makes the ordering total, which is why
eviction claims a range rather than merely consulting the claims of others.

It lives in the buffer database because that is already the coordinator (I16),
and because a claim has to outlive the process holding it — a Python lock cannot
say anything about a process that is no longer running.

**Expiry rather than release** is what makes a crash survivable. A holder that
exits cleanly releases; one that is killed leaves a claim that lapses, after
which another process may take it and replay whatever the first left behind.
Recovery ownership follows operation ownership: §11 records the hazard, where
opening a log replayed another process's in-flight work — a maintenance process
redoing the writer's seal, a writer deleting a half-written compaction. The
claim's `rel_path` is what says which file that work was writing.
"""

from __future__ import annotations

import contextlib
import os
import threading
import time
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from contextlib import AbstractContextManager

    from litelink._backend import BackendErrors, Cursor

# Long enough that a slow seal does not lose its own lease mid-operation — a
# compaction over a large table is seconds — and short enough that a killed
# process does not strand its work for long.
DEFAULT_TTL_MS = 30_000
# How often a pass that renews by time (`Renewal`) renews: a third of the TTL, so
# a step may take twice this after a renewal and the claim still holds.
RENEW_EVERY_S = DEFAULT_TTL_MS / 3 / 1000

# Above every offset the log will ever assign. What an operation claims when it
# is not an operation on an interval at all — retiring the log, a bulk load —
# so that it excludes every pass rather than
# commuting with one it has nothing in common with.
EVERYTHING = 1 << 62

# What a pass raises when a renewal finds its claim taken (`checkpoint`, `Renewal`).
LOST = "lost the claim on this range mid-pass"


def new_owner() -> str:
    """A fresh identity for one attempt to hold a role.

    A UUID, because being unique is the whole job and nothing derived does it
    safely: process ids are reused once a process exits, thread idents once a
    thread does. An owner built from either could be inherited by something new,
    which would let a stranger re-enter a lease as though it were its own.

    Being unique per attempt is also what lets one mechanism cover both cases.
    Callers mint an owner per acquisition rather than per handle, so two threads
    sharing a handle are two owners, and the row that refuses a second holder in
    another process refuses one in another thread on the same terms.

    The pid and thread are for whoever reads the table wanting to know who is
    holding it. They are diagnostic, not identity: nothing compares them, and
    two owners differing only there are still two owners.
    """
    return f"{uuid.uuid4()}:pid={os.getpid()}:thread={threading.get_ident()}"


class ClaimStore(Protocol):
    """The four capabilities a durable range claim needs from one store."""

    def write(self) -> AbstractContextManager[Cursor]: ...
    def read(self) -> AbstractContextManager[Cursor]: ...
    def insert_id(self, cursor: Cursor, sql: str, params: Sequence[object]) -> int: ...
    @property
    def errors(self) -> BackendErrors: ...


@dataclass(slots=True)
class Claim:
    """One operation's durable range claim.

    The store serializes the overlap check and insert in one write. Without
    its mutex a claim write can land inside a transaction another thread has
    open on the same connection — an append's `BEGIN IMMEDIATE` — and then it
    commits or rolls back with that transaction rather than on its own. A
    rolled-back append took the claim row with it, leaving its holder believing
    it held work the table no longer recorded: observed as two sealers writing
    the same file, and pyiceberg refusing the second with "already referenced
    by table".

    Cleanup runs in a separate write after a failed commit acknowledgement,
    so an orphan cannot strand the range until expiry (I16).
    """

    store: ClaimStore
    kind: str
    # The claimed offsets, `[start, end)`.
    start: int
    end: int
    owner: str
    rel_path: str | None = None
    ttl_ms: int = DEFAULT_TTL_MS
    row_id: int | None = None

    def acquire(self) -> bool:
        """Take the range, if no live claim of another owner overlaps it.

        Check and insert in ONE write transaction, which is the whole point —
        see the module docstring. `BEGIN IMMEDIATE` takes the write lock up
        front, so whichever transaction commits second saw the first, and there
        is no interval in which both believe they own the range.
        """
        now = _now_ms()
        try:
            with self.store.write() as cursor:
                # Ranges are half-open, so [a, b) and [c, d) overlap exactly
                # when a < d and b > c.
                clash = cursor.execute(
                    "SELECT 1 FROM claim WHERE expires_at > ? AND owner <> ? "
                    "AND start_offset < ? AND end_offset > ? LIMIT 1",
                    (now, self.owner, self.end, self.start),
                ).fetchone()
                if clash is not None:
                    return False

                # Expired overlapping rows go, in the same transaction. One
                # row per operation means nothing overwrites them the way a
                # per-role row did, so without this the table grows for ever —
                # and a lapsed holder would still find its own row and renew
                # itself back to life over the range someone else now owns.
                cursor.execute(
                    "DELETE FROM claim WHERE expires_at <= ?"
                    " AND start_offset < ? AND end_offset > ?",
                    (now, self.end, self.start),
                )
                self.row_id = self.store.insert_id(
                    cursor,
                    "INSERT INTO claim"
                    " (owner, expires_at, kind, start_offset, end_offset, rel_path) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        self.owner,
                        now + self.ttl_ms,
                        self.kind,
                        self.start,
                        self.end,
                        self.rel_path,
                    ),
                )
        except BaseException:
            # Clear the volatile identity before cleanup: a stop signal there
            # must propagate without leaving this object claiming ownership.
            self.row_id = None
            # COMMIT may have landed. Only this attempt's owner is removed;
            # database errors are best-effort, while stop signals propagate.
            with contextlib.suppress(self.store.errors.any):
                with self.store.write() as cursor:
                    cursor.execute(
                        "DELETE FROM claim"
                        " WHERE owner = ? AND start_offset = ? AND end_offset = ?",
                        (self.owner, self.start, self.end),
                    )

            raise

        return True

    def renew(self) -> bool:
        """Extend the claim. False means we no longer hold it.

        A holder that stalls past its TTL can find its claim reclaimed, and must
        find that out rather than carry on: the new owner may already be
        replaying the work it was doing.

        An expired claim that NOBODY has taken may still renew, and must. The
        alternative was tried and is worse: refusing once expired makes a slow
        but uncontested operation fail deterministically and for ever, with no
        configuration escape — one upload or one large merge over the fixed
        30 s TTL, and every retry recomputes the same work and dies at the same
        place. Slowness became fatal instead of merely slow.

        What makes that safe is the row, not the clock. Whoever takes an
        overlapping range DELETES this row on the way in (see `acquire`), so a
        renew that matches nothing is exactly a renew that lost. SQLite
        serialises the two, so either this extends first — and the taker then
        sees a live claim and is refused — or the taker deletes first and this
        matches nothing. There is no order in which both win.
        """
        if self.row_id is None:
            return False

        now = _now_ms()
        with self.store.write() as cursor:
            cursor = cursor.execute(
                "UPDATE claim SET expires_at = ? WHERE id = ? AND owner = ?",
                (now + self.ttl_ms, self.row_id, self.owner),
            )

            return cursor.rowcount == 1

    def held(self) -> bool:
        """Whether we hold it right now, unexpired."""
        if self.row_id is None:
            return False

        with self.store.read() as cursor:
            row = cursor.execute(
                "SELECT owner, expires_at FROM claim WHERE id = ?", (self.row_id,)
            ).fetchone()

        return row is not None and row[0] == self.owner and row[1] > _now_ms()

    def release(self) -> None:
        """Give it up, so the next operation need not wait out the TTL."""
        if self.row_id is None:
            return

        with self.store.write() as cursor:
            cursor.execute(
                "DELETE FROM claim WHERE id = ? AND owner = ?",
                (self.row_id, self.owner),
            )

        self.row_id = None


class Renewal:
    """Renew a claim by elapsed time rather than by units of work.

    A pass that renews per unit of work keeps its claim only while each unit is
    shorter than the TTL, and the units are sized for something else: a merge's
    row group is 64 MiB of Arrow, and gathering one from thousands of small
    inputs takes longer than the TTL many times over (#243). Any `open` then
    recovers the lapsed range from under the merge. Calling this after every
    step instead renews as soon as `every` has passed, whatever the steps are.

    A renewal is one SQLite write, so asking at every step and renewing at most
    once per `every` keeps a pass of thousands of quick steps from writing the
    buffer thousands of times. `every` must leave room under the TTL for the
    longest single step, which is why callers use a third of it.

    The first call renews whatever the clock says: this cannot know how long
    ago the claim was taken or last renewed, and the caller's premise re-read
    between the two can be a manifest walk.

    `clock` is injected so a test drives it; callers pass `time.monotonic`, so a
    wall-clock step does not postpone a renewal. A failed renewal raises, as
    `checkpoint` does: a claim ends by being taken (`renew`), and another owner
    may already be redoing the work.
    """

    def __init__(
        self, renew: Callable[[], bool], every: float, clock: Callable[[], float]
    ) -> None:
        self._renew = renew
        self._every = every
        self._clock = clock
        self._last: float | None = None

    def __call__(self) -> None:
        """Renew if `every` has passed since the last renewal; raise if lost."""
        now = self._clock()
        if self._last is not None and now - self._last < self._every:
            return

        if not self._renew():
            raise RuntimeError(LOST)

        self._last = now


def _now_ms() -> int:
    return int(time.time() * 1000)
