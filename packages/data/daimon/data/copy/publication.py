"""What a source owes, read in one place, and the boundary that makes it readable.

`debts` is the one read of what a source owes: its marks, its pending threads, the rooms whose
no-access answer is unconfirmed, each parent owing a listing, the daily re-check under way or
due, a server-wide refusal and whether any room was read. `publish` is the one write that makes
a source readable: under the work row's lock and only from `started`, after which each room
reads once its own copy has ended (`formal/data_copy/ReadReady.tla`); with `complete`, only when
the first copy is complete and nothing is owed (`formal/data_copy/CopyDebt.tla`,
`PublishedAtBoundary`). `read_marks` and `PENDING`
are the run's reads too (`Store.work`), so a run and `debts` agree on what waits.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Final

from daimon.core.data_store.query import all_rows, first_row
from daimon.core.directory import DAY_KINDS, ROOM_KINDS
from daimon.core.ids import SourceId
from daimon.data.copy.state import (
    FAIL_PAUSE,
    CannotRead,
    CannotReadReason,
    Debts,
    Mark,
    NotStarted,
    ParentListing,
    PendingThread,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

#: The first copy is the source's one fact (`data.still_copying`). The re-check's due time
#: against the clock read now, not at the transaction's start: a publication that waited for
#: the work row past it owes it (`CopyDebt.tla`, ClockAtStart). No room read: the first copy
#: ended, the last inventory counted a channel that holds messages and no room is `scanned`
#: (`CopyDebt.tla`, NoneRead).
_WORK = (
    "SELECT f.first_copy, rewalk_room IS NOT NULL AS rewalking, "
    "(rewalk_room IS NULL AND rewalk_due_at <= "
    "coalesce(CAST(:n AS timestamptz), clock_timestamp())) AS recheck_due, "
    "server_cannot_read, (NOT f.first_copy AND server_channels > 0 AND NOT EXISTS (SELECT 1 "
    "FROM data.copy_positions c WHERE c.source_id = :s AND c.state = 'scanned')) "
    "AS no_room_read, (SELECT count(*) FROM data.copy_positions c WHERE c.source_id = :s "
    "AND c.unconfirmed) AS unconfirmed FROM data.source_work "
    "CROSS JOIN LATERAL (SELECT data.still_copying(:s) AS first_copy) f WHERE source_id = :s"
)
_PARENTS = (
    "SELECT parent_id, name, full_listed, listed_through, due, held_reason, held_since "
    "FROM data.parent_listings WHERE source_id = :s AND (NOT full_listed OR due) "
    "ORDER BY name, parent_id"
)
#: A source's marks, the run's and `debts`' alike, but those of a room the bot cannot read:
#: they wait for the room (`CopyDebt.tla`, `RowsOwe`).
_MARKS = (
    "SELECT m.channel_id, m.day, m.kind, m.seq, m.walk_seq, m.walked_through, m.refused_at, "
    "m.refusals "
    "FROM data.day_marks m WHERE m.source_id = :s AND NOT EXISTS (SELECT 1 FROM "
    "data.copy_positions c WHERE c.source_id = m.source_id AND c.channel_id = m.channel_id "
    "AND c.state = 'cannot_read') ORDER BY m.seq"
)
_CANNOT_READ = (
    "SELECT room_key, channel_id, reason FROM data.copy_positions "
    "WHERE source_id = :s AND state = 'cannot_read' ORDER BY room_key"
)
#: A source's pending threads but those the bot cannot read: they wait for the thread.
PENDING: Final = (
    "SELECT p.thread_id, p.parent_id, p.name, p.archived_at, p.head, c.state = 'cannot_read' "
    "IS TRUE AS cannot_read, p.refused_at IS NOT NULL AS refused "
    "FROM data.pending_threads p LEFT JOIN data.copy_positions c "
    "ON c.source_id = p.source_id AND c.channel_id = p.thread_id WHERE p.source_id = :s "
    "ORDER BY p.thread_id"
)


#: The kinds of mark this copy settles. A later version may write another kind: it is never
#: settled here and holds the source back (`Debts.unknown_kinds`), never an error.
KNOWN_KINDS: Final[frozenset[str]] = frozenset((*DAY_KINDS, *ROOM_KINDS, "thread_gone"))
#: The kinds of mark the copy sets aside, neither settled as a mark nor unknown: `review`, its
#: own hold on a day it no longer finds (`daimon.data.copy.review`), which hides the day and is
#: not read again as a mark; what it owes is counted from its candidate rows.
HELD_KINDS: Final[frozenset[str]] = frozenset({"review"})


async def read_marks(
    conn: AsyncConnection, source: SourceId
) -> tuple[tuple[Mark, ...], tuple[str, ...]]:
    """The one read of a source's mark rows: those of the kinds this copy settles, and the
    other kinds found, each once, which it cannot settle. Each kind is in one class: settled
    (`KNOWN_KINDS`), set aside (`HELD_KINDS`) or unknown."""
    rows = (await conn.execute(text(_MARKS), {"s": source})).mappings().all()
    kinds: list[str] = [r["kind"] for r in rows]
    known = tuple(
        Mark.model_validate(dict(r)) for r, k in zip(rows, kinds, strict=True) if k in KNOWN_KINDS
    )
    return known, tuple(sorted(set(kinds) - KNOWN_KINDS - HELD_KINDS))


_IN_REVIEW = (
    "SELECT count(*) AS held, count(a.record_id) AS approved FROM data.review_candidates c "
    "LEFT JOIN data.review_approvals a ON a.source_id = c.source_id "
    "AND a.record_id = c.record_id AND a.stage = c.stage WHERE c.source_id = :s"
)
#: The held days whose read Discord refused `FAIL_PAUSE` times in a row.
_HELD_PAUSED = (
    "SELECT channel_id, day FROM data.day_marks WHERE source_id = :s AND kind = 'review' "
    f"AND refusals >= {FAIL_PAUSE} ORDER BY channel_id, day"
)


class _InReview(BaseModel):
    model_config = ConfigDict(frozen=True)

    held: int
    approved: int


class _HeldDay(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: str
    day: date


class _WorkDebt(BaseModel):
    model_config = ConfigDict(frozen=True)

    first_copy: bool
    rewalking: bool
    recheck_due: bool | None
    server_cannot_read: CannotReadReason | None
    no_room_read: bool
    unconfirmed: int


async def debts(conn: AsyncConnection, source: SourceId, *, now: datetime | None) -> Debts:
    """The one read of what a source owes, in the caller's transaction (its workspace named):
    its marks, its pending threads, the rooms whose no-access answer is unconfirmed, each
    parent owing a listing, a daily re-check under way or due by `now` (the database's
    clock, read at this statement, when None) and not started, the days held for review, those
    approved and those whose read is paused;
    a server-wide refusal; and, owing nothing, the rooms the bot cannot read and whether it
    read none."""
    args = {"s": source}
    work = await first_row(conn, _WorkDebt, _WORK, {**args, "n": now})
    parents = await all_rows(conn, ParentListing, _PARENTS, args)
    marks, unknown_kinds = await read_marks(conn, source)
    pending = await all_rows(conn, PendingThread, PENDING, args)
    cannot_read = await all_rows(conn, CannotRead, _CANNOT_READ, args)
    held = await first_row(conn, _InReview, _IN_REVIEW, args)
    held_paused = await all_rows(conn, _HeldDay, _HELD_PAUSED, args)
    return Debts(
        first_copy=None if work is None else work.first_copy,
        parents=tuple(parents),
        marks=marks,
        pending=sum(not p.cannot_read for p in pending),
        rewalking=work is not None and work.rewalking,
        recheck_due=work is not None and work.recheck_due is True,
        cannot_read=tuple(cannot_read),
        server_cannot_read=None if work is None else work.server_cannot_read,
        no_room_read=work is not None and work.no_room_read,
        unconfirmed=0 if work is None else work.unconfirmed,
        refused_threads=tuple(p.thread_id for p in pending if p.refused and not p.cannot_read),
        unknown_kinds=unknown_kinds,
        in_review=0 if held is None else held.held,
        approved=0 if held is None else held.approved,
        held_paused=tuple((d.channel_id, d.day) for d in held_paused),
    )


#: The source's work row, held to the commit: every fenced write, `publish`, `start` and each
#: lifecycle command take it first, before the source's own row, so they never interleave.
LOCK_WORK: Final = text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE")
_PUBLISH = (
    "UPDATE data.sources SET publication = 'published' WHERE id = :s "
    "AND publication IN ('started', 'shadow')"
)
_IS_PUBLISHED = "SELECT publication = 'published' FROM data.sources WHERE id = :s"


async def publish(
    conn: AsyncConnection, source: SourceId, *, now: datetime | None, complete: bool = False
) -> Debts | None:
    """The publication, in the caller's read committed transaction, its workspace named: the
    work row FOR UPDATE first, so every writer of a debt that holds it (a run's fenced write,
    the chat process's marks FOR KEY SHARE) has committed, or waits for this commit. A room is
    readable when its own copy has reached its end (`open_rooms`), so what the rest of the
    source owes is not asked: publication writes `published` and returns None. It writes only
    from `started`; any other source but one already published raises `NotStarted`. With
    `complete` the first copy must be done and nothing owed, a daily re-check due by `now` and
    not started counted, and some room read (`Debts.publishable`), else nothing is written and
    what is owed is returned (`CopyDebt.tla`: PubCheck, PubCommit; `ReadReady.tla`: Publish)."""
    await conn.execute(LOCK_WORK, {"s": source})
    if complete:
        owed = await debts(conn, source, now=now)
        if not owed.publishable():
            return owed
    changed = await conn.execute(text(_PUBLISH), {"s": source})
    if (
        changed.rowcount == 0
        and (await conn.execute(text(_IS_PUBLISHED), {"s": source})).scalar() is not True
    ):
        raise NotStarted(f"source {source} is not started: it cannot be published")
    return None
