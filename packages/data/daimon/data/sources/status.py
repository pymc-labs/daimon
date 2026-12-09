"""Where each source of a workspace stands, worked out from what it owes, and its publication.

`state_of` is the one place the order of the states lives: retired, purging or purged (an
operator stopped it, over all else); Demo chat off; not started (no work row); stopped (Discord
refused the bot the whole server, or it can read no room); the first copy; waiting on Discord
(a parent's listing held for a reason, or a mark whose read Discord refused); catching up
(anything else owed); up to date (nothing owed). No run's result is read. Being published is
not a state: `readable` sits beside it, so a source not yet readable still says what it owes.
`publish_source` never reads `state_of`: the copy's `publish` decides, under the work row's
lock.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Final, Literal

from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import SourceId, TenantId
from daimon.data.connectors.discord import holder_of
from daimon.data.copy import NEW_EVERY, REWALK_DAYS, Debts, Store, debts
from daimon.data.sources.plan import SERVER_SOURCE, demo_chat
from daimon.data.store import Publication
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

type Closed = Literal["retired", "purging", "purged"]
"""A source an operator stopped: nobody reads it and it does not copy."""
type SourceState = Literal[
    Closed, "off", "not_started", "stopped", "first_copy", "waiting", "catching_up", "up_to_date"
]
"""Where a source stands, the first that holds in this order."""

CLOSED: Final[tuple[Closed, ...]] = ("retired", "purging", "purged")
type HeldWhat = Literal[
    "refused", "not_readable", "paging_stuck", "day", "thread_gone", "room", "thread"
]
"""What Discord holds back in a room: its listing refused, the room not readable, paging that
cannot advance, a day's read refused, a deleted thread's check refused, a room's walk refused,
a found thread's read refused."""


@dataclass(frozen=True, slots=True)
class HeldRoom:
    """One room Discord holds back, and what: a line of the status."""

    name: str
    what: HeldWhat
    day: date | None = None


@dataclass(frozen=True, slots=True)
class Late:
    """What the copy may read now and what waits, and work overdue: the pass for new messages
    and the daily re-check due more than `NEW_EVERY` ago, a re-check begun a day or more ago."""

    marks_now: int
    marks_waiting: int
    """Marks Discord refused twice or more, waiting before the next try (`Mark.due`)."""
    new_due_at: datetime | None = None
    recheck_began: date | None = None
    recheck_due_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class SourceStatus:
    """A source's status: its state, whether people can read it, what it holds, what the
    marks owed hide, and when it is tried again."""

    source: SourceId
    guild_id: str
    state: SourceState
    readable: bool
    rooms: int
    days: int
    hidden_days: int
    hidden_rooms: int
    held: tuple[HeldRoom, ...]
    marks: int
    pending_threads: int
    continue_at: datetime | None
    stop: str | None = None
    """Why the whole source waits (`Debts.stop_line`)."""
    cannot_read: tuple[str, ...] = ()
    """One line per room the bot cannot read (`CannotRead.line`)."""
    all_excluded: bool = False
    """The last inventory found every channel left out by the operator: the copy is empty by
    choice."""
    late: Late | None = None
    """What is due now, and what is overdue."""


def state_of(publication: Publication, off: bool, owed: Debts) -> SourceState:
    """The first state that holds, in the one fixed order."""
    if publication in CLOSED:
        return publication
    if off:
        return "off"
    if owed.first_copy is None:
        return "not_started"
    if owed.stop_line() is not None:
        return "stopped"
    if owed.first_copy:
        return "first_copy"
    if owed.held():
        return "waiting"
    if not owed.none():
        return "catching_up"
    return "up_to_date"


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Source(_Row):
    id: SourceId
    connection: str
    publication: Publication


class ServerSource(_Row):
    """The workspace's source of a server, and its publication."""

    id: SourceId
    publication: Publication


class _Counts(_Row):
    rooms: int
    days: int
    all_excluded: bool


class _Work(_Row):
    continue_at: datetime | None
    new_due_at: datetime | None
    rewalk_due_at: datetime | None
    rewalk_since: date | None
    now: datetime


class _Name(_Row):
    channel_id: str
    name: str


_SOURCES = (
    "SELECT id, connection, publication FROM data.sources WHERE kind = 'discord' "
    "ORDER BY connection, id"
)
_SOURCE = "SELECT id, connection, publication FROM data.sources WHERE id = :s"
_WORK = (
    "SELECT continue_at, new_due_at, rewalk_due_at, rewalk_since, now() AS now "
    "FROM data.source_work WHERE source_id = :s"
)
_COUNTS = (
    "SELECT (SELECT count(*) FROM data.copy_positions WHERE source_id = :s) AS rooms, "
    "(SELECT count(*) FROM data.records WHERE source_id = :s) AS days, coalesce((SELECT "
    "all_excluded FROM data.source_work WHERE source_id = :s), false) AS all_excluded"
)
#: Each channel's name: a parent's from its listing row, a found thread's from its row, a
#: copied thread's as a thread of its parent.
_NAMES = (
    "SELECT parent_id AS channel_id, '#' || name AS name FROM data.parent_listings "
    "WHERE source_id = :s UNION ALL "
    "SELECT p.thread_id, 'a thread in #' || coalesce(l.name, p.parent_id) "
    "FROM data.pending_threads p LEFT JOIN data.parent_listings l "
    "ON l.source_id = p.source_id AND l.parent_id = p.parent_id WHERE p.source_id = :s "
    "UNION ALL SELECT c.channel_id, 'a thread in #' || coalesce(l.name, split_part("
    "split_part(c.room_key, '/', 1), ':', 3)) FROM data.copy_positions c "
    "LEFT JOIN data.parent_listings l ON l.source_id = c.source_id "
    "AND l.parent_id = split_part(split_part(c.room_key, '/', 1), ':', 3) "
    "WHERE c.source_id = :s AND c.room_key LIKE '%/%'"
)


def held_rooms(owed: Debts, names: Mapping[str, str]) -> tuple[HeldRoom, ...]:
    """One line per room Discord holds back: parents first, then refused marks, then found
    threads whose read was refused."""
    out = [
        HeldRoom(names.get(p.parent_id, f"#{p.name or p.parent_id}"), p.held_reason)
        for p in owed.parents
        if p.held_reason is not None
    ]
    for m in owed.marks:
        if m.refused_at is None:
            continue
        name = names.get(m.channel_id, f"#{m.channel_id}")
        match m.kind:
            case "edit" | "delete":
                out.append(HeldRoom(name, "day", m.day))
            case "thread_gone":
                out.append(HeldRoom(name, "thread_gone"))
            case "room_edit" | "room_delete":
                out.append(HeldRoom(name, "room"))
    out.extend(HeldRoom(names.get(t, f"#{t}"), "thread") for t in owed.refused_threads)
    return tuple(out)


def cannot_read_lines(owed: Debts, names: Mapping[str, str]) -> tuple[str, ...]:
    """One line per room Discord said the bot cannot read, by its display name ("#general",
    "a thread in #team"); none for a thread whose parent has its own line."""
    channels = {c.room_key for c in owed.cannot_read if c.room_key == holder_of(c.room_key)}
    return tuple(
        c.line(names.get(c.channel_id, f"#{c.channel_id}"))
        for c in owed.cannot_read
        if c.room_key in channels or holder_of(c.room_key) not in channels
    )


async def _names(conn: AsyncConnection, source: SourceId) -> dict[str, str]:
    rows = await all_rows(conn, _Name, _NAMES, {"s": source})
    return {r.channel_id: r.name for r in reversed(rows)}


def late(owed: Debts, work: _Work, now: datetime | None) -> Late:
    """What is due and what is overdue, at `now` (the database's clock when None)."""
    at = work.now if now is None else now
    due = sum(1 for m in owed.marks if m.due(at))

    def overdue(when: datetime | None) -> datetime | None:
        return when if when is not None and when + NEW_EVERY < at else None

    began = None if work.rewalk_since is None else work.rewalk_since + timedelta(days=REWALK_DAYS)
    return Late(
        marks_now=due,
        marks_waiting=len(owed.marks) - due,
        new_due_at=overdue(work.new_due_at),
        recheck_began=began if began is not None and began < at.date() else None,
        recheck_due_at=None if began is not None else overdue(work.rewalk_due_at),
    )


async def _status(
    conn: AsyncConnection, row: _Source, off: bool, owed: Debts, now: datetime | None = None
) -> SourceStatus:
    work = await first_row(conn, _Work, _WORK, {"s": row.id})
    counts = await first_row(conn, _Counts, _COUNTS, {"s": row.id})
    names = await _names(conn, row.id)
    return SourceStatus(
        source=row.id,
        guild_id=row.connection,
        state=state_of(row.publication, off, owed),
        readable=row.publication == "published",
        rooms=0 if counts is None else counts.rooms,
        days=0 if counts is None else counts.days,
        hidden_days=sum(1 for m in owed.marks if m.kind == "delete"),
        hidden_rooms=sum(1 for m in owed.marks if m.kind in ("room_delete", "thread_gone")),
        held=held_rooms(owed, names),
        marks=len(owed.marks),
        pending_threads=owed.pending,
        continue_at=None if work is None else work.continue_at,
        stop=owed.stop_line(),
        cannot_read=cannot_read_lines(owed, names),
        all_excluded=counts is not None and counts.all_excluded,
        late=None if work is None else late(owed, work, now),
    )


async def source_status(
    store: AsyncEngine, settings: Settings, tenant: TenantId, *, now: datetime | None = None
) -> tuple[SourceStatus, ...]:
    """Each Discord source of the workspace, read in one transaction; no request is made.
    `now` is the schedule's clock (the database's when None)."""
    async with store.begin() as conn:
        off = not await demo_chat(conn, settings, tenant)
        rows = await all_rows(conn, _Source, _SOURCES, {})
        return tuple(
            [await _status(conn, r, off, await debts(conn, r.id, now=now), now) for r in rows]
        )


async def find_source(store: AsyncEngine, tenant: TenantId, guild_id: str) -> ServerSource | None:
    """The workspace's source of the server (`SERVER_SOURCE`), in whatever state, if it has
    one."""
    async with store.begin() as conn:
        await scope(conn, tenant)
        return await first_row(conn, ServerSource, SERVER_SOURCE, {"g": guild_id})


async def publish_source(
    store: AsyncEngine,
    settings: Settings,
    tenant: TenantId,
    guild_id: str,
    *,
    now: datetime | None = None,
    complete: bool = False,
) -> SourceId | SourceStatus | None:
    """Publish the server's copy (`Store.publish`): its id when it is published (or already
    was); None when the workspace has no source of the server. A room reads when its own copy
    has ended, so publication does not wait for the rest; with ``complete`` it does, and
    otherwise writes nothing and returns the status of what is owed. Raises `FeatureOff`
    when Demo chat is off, `NotStarted` when the source is retired, purging or purged."""
    found = await find_source(store, tenant, guild_id)
    if found is None:
        return None
    source = found.id
    clock = None if now is None else (lambda: now)
    owed = await Store(store, settings, now=clock).publish(tenant, source, complete=complete)
    if owed is None:
        return source
    async with store.begin() as conn:
        await scope(conn, tenant)
        row = await first_row(conn, _Source, _SOURCE, {"s": source})
        if row is None:
            return None
        return await _status(conn, row, False, owed)
