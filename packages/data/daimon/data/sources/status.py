"""Where each source of a workspace stands, from what it owes, and the reads its status lines
are made from.

`source_reports` reads every Discord source of the workspace in one transaction, what each
owes once (`debts`), and hands each to the status parts (`daimon.data.status.read`), which
take its state from `state_of`. `held_rooms` and `cannot_read_lines` name the rooms Discord
holds back and those the bot cannot read; `late` says what is due and what is overdue.
`publish_source` never reads `state_of`: the copy's `publish` decides, under the work row's
lock, and a refusal comes back as a `SourceStatus`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Literal

from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import SourceId, TenantId
from daimon.data.connectors.discord import holder_of
from daimon.data.copy import NEW_EVERY, REWALK_DAYS, Debts, Store, debts, fingerprint, stop_of
from daimon.data.sources.plan import SERVER_SOURCE, demo_chat
from daimon.data.status import Context, Part, SourceState, StatusReport, read, state_of
from daimon.data.store import Publication
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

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
    """Marks Discord refused twice or more, waiting before the next try (`Mark.due`), but those
    paused for an operator."""
    new_due_at: datetime | None = None
    recheck_began: date | None = None
    recheck_due_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class SourceStatus:
    """Why `publish` wrote nothing: the source's state, the rooms Discord holds back, why the
    whole source waits and the rooms the bot cannot read."""

    source: SourceId
    guild_id: str
    state: SourceState
    held: tuple[HeldRoom, ...]
    stop: str | None = None
    """Why the whole source waits (`Debts.stop_line`)."""
    cannot_read: tuple[str, ...] = ()
    """One line per room the bot cannot read (`CannotRead.line`)."""
    in_review: int = 0
    """Days held for review (`Debts.in_review`)."""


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


class Work(_Row):
    """The source's schedule, from its work row, and the database's clock."""

    continue_at: datetime | None
    new_due_at: datetime | None
    rewalk_due_at: datetime | None
    rewalk_since: date | None
    all_excluded: bool
    """The last inventory found every channel left out by the operator: the copy is empty by
    choice."""
    now: datetime


class _Name(_Row):
    channel_id: str
    name: str


class Progress(_Row):
    """How far a first copy got: the rooms whose own copy has ended (`scanned`, as a room must be
    to read) of the rooms it will read, and the days stored."""

    rooms_read: int
    rooms: int
    days: int


_SOURCES = (
    "SELECT id, connection, publication FROM data.sources WHERE kind = 'discord' "
    "ORDER BY connection, id"
)
_SOURCE = "SELECT id, connection, publication FROM data.sources WHERE id = :s"
_WORK = (
    "SELECT continue_at, new_due_at, rewalk_due_at, rewalk_since, all_excluded, now() AS now "
    "FROM data.source_work WHERE source_id = :s"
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


#: The rooms the copy will read: each recorded room the bot can read (one the operator left out
#: has no row) and each found thread not yet recorded, as `PENDING` counts them; with the days
#: stored, in one statement.
_PROGRESS = (
    "SELECT count(*) FILTER (WHERE r.state = 'scanned') AS rooms_read, count(*) AS rooms, "
    "(SELECT count(*) FROM data.records d WHERE d.source_id = :s) AS days FROM ("
    "SELECT c.state FROM data.copy_positions c WHERE c.source_id = :s "
    "AND c.state <> 'cannot_read' UNION ALL SELECT 'scanning' FROM data.pending_threads p "
    "WHERE p.source_id = :s AND NOT EXISTS (SELECT 1 FROM data.copy_positions c "
    "WHERE c.source_id = p.source_id AND c.channel_id = p.thread_id)) r"
)


def held_rooms(owed: Debts, names: Mapping[str, str]) -> tuple[HeldRoom, ...]:
    """One line per room Discord holds back: parents first, then refused marks but the paused
    ones (`Mark.paused`, which wait for an operator), then found threads whose read was
    refused."""
    out = [
        HeldRoom(names.get(p.parent_id, f"#{p.name or p.parent_id}"), p.held_reason)
        for p in owed.parents
        if p.held_reason is not None
    ]
    for m in owed.marks:
        if m.refused_at is None or m.paused:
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


async def room_names(conn: AsyncConnection, source: SourceId) -> dict[str, str]:
    """Each of the source's channels by the name a person knows it by."""
    rows = await all_rows(conn, _Name, _NAMES, {"s": source})
    return {r.channel_id: r.name for r in reversed(rows)}


async def work(conn: AsyncConnection, source: SourceId) -> Work | None:
    """The source's schedule; None when it has no work row."""
    return await first_row(conn, Work, _WORK, {"s": source})


async def progress(conn: AsyncConnection, source: SourceId) -> Progress:
    """How far the source's first copy got, in one statement."""
    found = await first_row(conn, Progress, _PROGRESS, {"s": source})
    return Progress(rooms_read=0, rooms=0, days=0) if found is None else found


def late(owed: Debts, work: Work, now: datetime | None) -> Late:
    """What is due and what is overdue, at `now` (the database's clock when None)."""
    at = work.now if now is None else now
    due = sum(1 for m in owed.marks if m.due(at))
    paused = sum(1 for m in owed.marks if m.paused)

    def overdue(when: datetime | None) -> datetime | None:
        return when if when is not None and when + NEW_EVERY < at else None

    began = None if work.rewalk_since is None else work.rewalk_since + timedelta(days=REWALK_DAYS)
    return Late(
        marks_now=due,
        marks_waiting=len(owed.marks) - due - paused,
        new_due_at=overdue(work.new_due_at),
        recheck_began=began if began is not None and began < at.date() else None,
        recheck_due_at=None if began is not None else overdue(work.rewalk_due_at),
    )


async def source_reports(
    store: AsyncEngine,
    settings: Settings,
    tenant: TenantId,
    parts: Sequence[Part],
    *,
    now: datetime | None = None,
) -> tuple[StatusReport, ...]:
    """Each Discord source of the workspace and its lines from `parts`, read in one
    transaction, with the stop of the deployment's bot credential read once for all; no
    request is made. `now` is the schedule's clock (the database's when None)."""
    async with store.begin() as conn:
        off = not await demo_chat(conn, settings, tenant)
        token = None if settings.discord is None else settings.discord.bot_token
        stop = None if token is None else await stop_of(conn, fingerprint(token))
        rows = await all_rows(conn, _Source, _SOURCES, {})
        found: list[StatusReport] = []
        for r in rows:
            owed = await debts(conn, r.id, now=now)
            at = Context(
                conn, settings, tenant, r.id, r.connection, r.publication, off, owed, now, stop
            )
            found.append(await read(at, parts))
        return tuple(found)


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
    otherwise writes nothing and returns why. Raises `FeatureOff` when Demo chat is off,
    `NotStarted` when the source is retired, purging or purged."""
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
        names = await room_names(conn, row.id)
        return SourceStatus(
            source=row.id,
            guild_id=row.connection,
            state=state_of(row.publication, False, owed),
            held=held_rooms(owed, names),
            stop=owed.stop_line(),
            cannot_read=cannot_read_lines(owed, names),
            in_review=owed.in_review,
        )
