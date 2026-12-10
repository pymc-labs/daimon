"""What the copy does next: which sources have work, and what a run does before each unit.

The worker asks which sources are due (`NextWork.due`, and `runnable` for one source). A run
then asks before each unit (`daimon.data.copy.order.choose`), one row or one item at a time:
the source's schedule, the first due mark, the next item of the first copy's list, of the pass
for new messages, of the daily re-check and of the sweep, a walk's next stored day and a room's
position. Each is a read in a transaction of its own; nothing here writes.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from datetime import date, datetime, timedelta
from typing import Literal

from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import RoomKey, SourceId, TenantId
from daimon.data.copy import review
from daimon.data.copy.lease import Leased
from daimon.data.copy.publication import KNOWN_KINDS
from daimon.data.copy.review import SETTLE, ReviewDay
from daimon.data.copy.state import (
    MARK_WAITED,
    REWALK_DAYS,
    REWALK_START,
    Lease,
    LeaseLost,
    Mark,
    ParentListing,
    PendingThread,
    Position,
    Schedule,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncConnection

_DUE = "SELECT tenant_id, source_id FROM data.due_sources(CAST(:n AS timestamptz))"
_RUNNABLE = (
    f"SELECT EXISTS (SELECT 1 FROM ({_DUE}) d WHERE d.source_id = :s) "
    "OR EXISTS (SELECT 1 FROM data.source_work WHERE source_id = :s AND lease_until >= now()) "
    "AS runnable"
)
_POSITIONS = (
    "SELECT room_key, channel_id, committed_day, scanned_head, state, reason "
    "FROM data.copy_positions c WHERE source_id = :s"
)
_NEXT_STORED_DAY = (
    "SELECT min(CAST(payload->>'day' AS date)) AS day FROM data.records "
    "WHERE source_id = :s AND payload->>'channel' = :c "
    "AND (CAST(:a AS date) IS NULL OR CAST(payload->>'day' AS date) > CAST(:a AS date))"
)
#: The sweep's next stored day after its position, in (room, day) order: of a room recorded
#: before its pass began that the bot may read and this run does not skip, up to `sweep_upto`.
#: The sweep's next stored day, and the last day its read covers: the day before the room's
#: next stored day, or the sweep's own last day (`:u`), so a day the copy lacks between two
#: stored ones is read too.
_NEXT_SWEEP = (
    "SELECT c.room_key, c.channel_id, c.committed_day, c.scanned_head, c.state, c.reason, d.day, "
    "least(CAST(:u AS date), coalesce((SELECT min(CAST(n.payload->>'day' AS date)) - 1 "
    "FROM data.records n WHERE n.source_id = :s AND n.payload->>'room' = d.room "
    "AND CAST(n.payload->>'day' AS date) > d.day), CAST(:u AS date))) AS through "
    "FROM (SELECT DISTINCT payload->>'room' AS room, CAST(payload->>'day' AS date) AS day "
    "FROM data.records WHERE source_id = :s AND CAST(payload->>'day' AS date) <= :u "
    "AND (payload->>'room', CAST(payload->>'day' AS date)) > (:r, CAST(:d AS date))) d "
    "JOIN data.copy_positions c ON c.source_id = :s AND c.room_key = d.room "
    "WHERE c.born <= :b AND c.state <> 'cannot_read' "
    "AND c.channel_id <> ALL(CAST(:skip AS text[])) ORDER BY d.room, d.day LIMIT 1"
)
_SCHEDULE = (
    "SELECT data.still_copying(w.source_id) AS still_copying, EXISTS (SELECT 1 FROM "
    "data.copy_positions c WHERE c.source_id = w.source_id AND c.unconfirmed) AS unconfirmed, "
    "w.served, w.mark_run, w.copy_item, w.copy_born, w.new_due_at, w.new_room, w.new_pass, "
    "w.rewalk_due_at, w.rewalk_since, w.rewalk_room, w.rewalk_day, w.rewalk_born, "
    "w.sweep_room, w.sweep_day, w.sweep_upto, w.sweep_born, w.sweep_due_at, w.sweep_tick "
    "FROM data.source_work w WHERE w.source_id = :s AND w.lease_epoch = :e"
)
#: A mark of a room the bot can read, of a kind this copy settles, not skipped, and due
#: (`Mark.due`): deleted threads first, then whole-room deletes, days, whole-room edits.
_DUE_MARK = (
    "SELECT m.channel_id, m.day, m.kind, m.seq, m.walk_seq, m.walked_through, m.refused_at, "
    "m.refusals, data.paused(m.refusals) AS paused FROM data.day_marks m "
    "WHERE m.source_id = :s AND m.kind = ANY(:kinds) "
    "AND m.channel_id <> ALL(CAST(:skip AS text[])) AND NOT EXISTS (SELECT 1 FROM "
    "data.copy_positions c WHERE c.source_id = m.source_id AND c.channel_id = m.channel_id "
    f"AND c.state = 'cannot_read') AND {MARK_WAITED} "
    "ORDER BY CASE m.kind WHEN 'thread_gone' THEN 0 WHEN 'room_delete' THEN 1 "
    "WHEN 'room_edit' THEN 3 ELSE 2 END, m.seq LIMIT 1"
)
#: `copy`'s items, each by its key: rooms still `scanning` (not a found thread's: its own row
#: serves it), parents owing a listing, found threads; not skipped or held in this run. A
#: parent whose whole-room delete Discord refused is asked nothing until that mark may be
#: tried again, which asks for it first (`data.due_sources` holds the same rule).
_COPY_ITEMS = (
    "(SELECT '1:' || c.room_key AS k, 'room' AS what, c.room_key AS id, c.born "
    "FROM data.copy_positions c WHERE c.source_id = :s AND c.state = 'scanning' "
    "AND c.channel_id <> ALL(CAST(:skip AS text[])) AND NOT EXISTS (SELECT 1 FROM "
    "data.pending_threads p WHERE p.source_id = c.source_id AND p.thread_id = c.channel_id) "
    "UNION ALL SELECT '2:' || l.parent_id, 'list', l.parent_id, l.born "
    "FROM data.parent_listings l WHERE l.source_id = :s AND (NOT l.full_listed OR l.due) "
    "AND l.parent_id <> ALL(CAST(:held AS text[])) AND NOT EXISTS (SELECT 1 FROM "
    "data.day_marks m WHERE m.source_id = l.source_id AND m.channel_id = l.parent_id "
    f"AND m.kind = 'room_delete' AND NOT {MARK_WAITED}) "
    "UNION ALL SELECT '3:' || p.thread_id, 'pending', p.thread_id, p.born "
    "FROM data.pending_threads p WHERE p.source_id = :s "
    "AND p.thread_id <> ALL(CAST(:skip AS text[]))) q"
)
#: `copy`'s next item after `:c` of its pass's list: those born up to `:cb`.
_NEXT_COPY = f"SELECT what, id FROM {_COPY_ITEMS} WHERE k > :c AND born <= :cb ORDER BY k LIMIT 1"
#: Whether `copy` owes any item at all, so that its pass starts over.
_COPY_MORE = f"SELECT 1 AS one FROM {_COPY_ITEMS} LIMIT 1"
#: A room the pass for new messages owes: the last inventory lists it, and the bot could not
#: read it, or it lists a newest message and the scan reached an older one (message ids grow).
#: The pass's start (`Outcomes.new_pass`) makes its list of these rooms.
NEW_OWED = (
    "c.listed_head IS NOT NULL AND (c.state = 'cannot_read' OR c.state = 'scanned' AND "
    "c.listed_head <> '' AND (c.scanned_head IS NULL OR "
    "CAST(c.scanned_head AS numeric) < CAST(nullif(c.listed_head, '') AS numeric)))"
)
_NEXT_NEW = (
    f"{_POSITIONS} AND c.new_pass = :p AND c.room_key > :c "
    f"AND c.channel_id <> ALL(CAST(:skip AS text[])) AND {NEW_OWED} ORDER BY c.room_key LIMIT 1"
)
#: The re-check's rooms from where it got to: recorded before it began, with a day committed
#: since its first day, readable and not skipped.
_NEXT_DAILY = (
    f"{_POSITIONS} AND room_key >= :r AND committed_day >= :since AND state <> 'cannot_read' "
    "AND born <= :born AND channel_id <> ALL(CAST(:skip AS text[])) ORDER BY room_key LIMIT 2"
)
_PAUSED = (
    "SELECT DISTINCT channel_id FROM data.day_marks WHERE source_id = :s "
    "AND data.room_paused(source_id, channel_id)"
)
_PARENT = (
    "SELECT parent_id, name, full_listed, listed_through, due, held_reason, held_since, "
    "list_before, list_started FROM data.parent_listings WHERE source_id = :s AND parent_id = :i"
)
_PENDING = (
    "SELECT p.thread_id, p.parent_id, p.name, p.archived_at, p.head, c.state = 'cannot_read' "
    "IS TRUE AS cannot_read, p.refused_at IS NOT NULL AS refused "
    "FROM data.pending_threads p LEFT JOIN data.copy_positions c "
    "ON c.source_id = p.source_id AND c.channel_id = p.thread_id "
    "WHERE p.source_id = :s AND p.thread_id = :i"
)


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Due(_Row):
    tenant_id: TenantId
    source_id: SourceId


class _Runnable(_Row):
    runnable: bool


class _Item(_Row):
    what: str
    id: str


class _Channel(_Row):
    channel_id: str


class _One(_Row):
    one: int


class SweepDay(Position):
    """The sweep's next stored day of a room, and the last day its read covers."""

    day: date
    through: date


class _MinDay(_Row):
    day: date | None


async def runnable(conn: AsyncConnection, source: SourceId, now: datetime | None) -> bool:
    """Whether a worker has the source's work to do now: it is due and free (`Store.due`, by
    the schedule's clock `now`, the database's when None), or a run holds its lease. Work
    that waits on Discord, the budget or the clock is not."""
    got = await first_row(conn, _Runnable, _RUNNABLE, {"n": now, "s": source})
    return got is not None and got.runnable


class NextWork(Leased):
    """The store's questions of what to do next, each read alone."""

    async def due(self) -> tuple[tuple[TenantId, SourceId], ...]:
        """Every source with work due and a free lease, across workspaces, the one whose last
        run ended longest ago first: ids only."""
        async with self.engine.begin() as conn:
            rows = await all_rows(conn, _Due, _DUE, {"n": None if self.now is None else self.now()})
        return tuple((r.tenant_id, r.source_id) for r in rows)

    async def schedule(self, lease: Lease) -> Schedule:
        """The source's schedule (`Schedule`), read while the lease is still this run's: else
        `LeaseLost`."""
        async with self._begin(lease.tenant) as conn:
            row = await first_row(conn, Schedule, _SCHEDULE, {"s": lease.source, "e": lease.epoch})
        if row is None:
            raise LeaseLost(f"source {lease.source}: lease {lease.epoch} is no longer current")
        return row

    async def due_mark(self, lease: Lease, now: datetime, skip: Collection[str]) -> Mark | None:
        """The first mark that may be tried now (`Mark.due`), in the order of marks."""
        args = {"s": lease.source, "kinds": sorted(KNOWN_KINDS), "skip": sorted(skip), "now": now}
        async with self._begin(lease.tenant) as conn:
            return await first_row(conn, Mark, _DUE_MARK, args)

    def _held(self, held: Collection[str]) -> list[str]:
        """The parents `copy` leaves out: those held in this run, and those this run asks
        nothing more about (`held_this_run`)."""
        return sorted({*held, *self.held_this_run})

    async def next_copy(
        self,
        lease: Lease,
        sch: Schedule,
        skip: Collection[str],
        held: Collection[str],
        now: datetime,
    ) -> Position | ParentListing | PendingThread | None:
        """`copy`'s next item after its position, of its pass's list (`copy_born`), not
        skipped or held: a room to scan, a parent to list, or a found thread."""
        args = {"s": lease.source, "skip": sorted(skip), "held": self._held(held), "now": now}
        at = {"c": sch.copy_item or "", "cb": sch.copy_born}
        async with self._begin(lease.tenant) as conn:
            found = await first_row(conn, _Item, _NEXT_COPY, {**args, **at})
            if found is None:
                return None
            one = {"s": lease.source, "i": found.id}
            if found.what == "room":
                query = f"{_POSITIONS} AND room_key = :i"
                return await first_row(conn, Position, query, one)
            if found.what == "list":
                return await first_row(conn, ParentListing, _PARENT, one)
            return await first_row(conn, PendingThread, _PENDING, one)

    async def copy_more(
        self, lease: Lease, skip: Collection[str], held: Collection[str], now: datetime
    ) -> bool:
        """Whether `copy` owes any item at all, whatever its list, but those skipped or held."""
        args = {"s": lease.source, "skip": sorted(skip), "held": self._held(held), "now": now}
        async with self._begin(lease.tenant) as conn:
            return await first_row(conn, _One, _COPY_MORE, args) is not None

    async def next_new(self, lease: Lease, sch: Schedule, skip: Collection[str]) -> Position | None:
        """The pass for new messages' next room of its list after its position, still owed."""
        args = {"s": lease.source, "p": sch.new_pass, "c": sch.new_room or "", "skip": sorted(skip)}
        async with self._begin(lease.tenant) as conn:
            return await first_row(conn, Position, _NEXT_NEW, args)

    async def next_daily(
        self, lease: Lease, sch: Schedule, skip: Collection[str]
    ) -> tuple[Position, date] | None:
        """The re-check's next room and day after where it got to: among the rooms recorded
        before it began and not skipped, each day from its first to the room's last committed
        day, at most `REWALK_DAYS` on. None: it has read them all. A skipped room's days are
        passed over until the next re-check; a day refused keeps its mark."""
        since, born = sch.rewalk_since, sch.rewalk_born
        if since is None or born is None:
            return None
        end = since + timedelta(days=REWALK_DAYS)
        room, day = sch.rewalk_room or REWALK_START, sch.rewalk_day
        args = {"s": lease.source, "r": room, "since": since, "born": born, "skip": sorted(skip)}
        async with self._begin(lease.tenant) as conn:
            rows = await all_rows(conn, Position, _NEXT_DAILY, args)
        for p in rows:
            last = min(p.committed_day or since, end)
            if p.room_key != room or day is None:
                return p, since
            if day < last:
                return p, day + timedelta(days=1)
        return None

    async def next_sweep(
        self, lease: Lease, sch: Schedule, skip: Collection[str]
    ) -> SweepDay | None:
        """The sweep's next room and stored day after where it got to, and the last day its
        read covers (`_NEXT_SWEEP`). None: it has read them all, or its pass has not begun."""
        if sch.sweep_born is None or sch.sweep_upto is None:
            return None
        args = {
            "s": lease.source,
            "u": sch.sweep_upto,
            "r": sch.sweep_room or "",
            "d": sch.sweep_day or date.min,
            "b": sch.sweep_born,
            "skip": sorted(skip),
        }
        async with self._begin(lease.tenant) as conn:
            return await first_row(conn, SweepDay, _NEXT_SWEEP, args)

    async def next_review(
        self, lease: Lease, now: datetime, skip: Collection[str]
    ) -> ReviewDay | Literal["settle"] | None:
        """The held days' next unit, once nothing else is due: `settle` while it may remove a
        day (`review.settle_due`) and this run has not skipped it (`SETTLE`); else an approved
        day this run has not read again (`review.to_confirm`); else None."""
        async with self._begin(lease.tenant) as conn:
            if SETTLE not in skip and await review.settle_due(conn, lease.source, lease.epoch):
                return "settle"
            return await review.to_confirm(conn, lease.source, lease.epoch, now, sorted(skip))

    async def paused_rooms(self, lease: Lease) -> frozenset[str]:
        """The paused rooms (`data.room_paused`), a held day's mark included: a run asks
        nothing about them until an operator lets it (`retry`)."""
        async with self._begin(lease.tenant) as conn:
            rows = await all_rows(conn, _Channel, _PAUSED, {"s": lease.source})
        return frozenset(r.channel_id for r in rows)

    async def next_stored_day(
        self, lease: Lease, channel_id: str, after: date | None
    ) -> date | None:
        """The first day stored for the room's channel after `after` (from the first when
        None), whether or not the ordered scan has reached it."""
        args = {"s": lease.source, "c": channel_id, "a": after}
        async with self._begin(lease.tenant) as conn:
            found = await first_row(conn, _MinDay, _NEXT_STORED_DAY, args)
        return None if found is None else found.day

    async def position(self, lease: Lease, key: RoomKey) -> Position | None:
        """A room's position now."""
        async with self._begin(lease.tenant) as conn:
            query = f"{_POSITIONS} AND room_key = :k"
            return await first_row(conn, Position, query, {"s": lease.source, "k": key})

    async def positions_of(self, lease: Lease, channels: Collection[str]) -> Mapping[str, Position]:
        """The positions of these channels, by channel id."""
        query = f"{_POSITIONS} AND channel_id = ANY(CAST(:c AS text[]))"
        async with self._begin(lease.tenant) as conn:
            rows = await all_rows(conn, Position, query, {"s": lease.source, "c": sorted(channels)})
        return {p.channel_id: p for p in rows}
