"""The copy's store: the numbered lease and every write of a run, each fenced.

A worker takes a source's lease (`take`): the lease's number rises, only with Demo chat on in
the source's workspace. Every write of the run then starts with `fence`, one statement that
checks the number is still the run's, renews the lease and reads Demo chat again, in the
write's own short transaction: no row is `LeaseLost`, off is `FeatureOff`, and either rolls the
write back. So a second worker, a slow one and a dead one are one case: a run that lost its
lease commits nothing (`formal/data_copy/CopyLease.tla`, `LostLeaseCommitsNothing`). The
lease's times are the database's, read when the statement runs (`clock_timestamp()`, not the
transaction's start, which may be before a wait for the row), so workers whose clocks disagree
agree on who holds it.

`draw` takes a request's token from the bot's rate budget and reads Demo chat in the same
statement: off rolls the token back. It needs no lease, so a client that plans a copy before
any source exists draws the same way.

The fence's UPDATE also holds the source's work row until the write commits, which is how a
run's write of a debt is coordinated with `publish` (`CopyDebt.tla`, `PublishedAtBoundary`).
Take and fence then read the source's state in a statement of their own: a source that is not
live (`LIVE`: retired, purging or purged) is never taken, and a write to it is `LeaseLost`. A
retire holds the work row to its commit, and an UPDATE that waited for it re-reads only the row
it updates, so the state is never joined into the lease's UPDATE
(`formal/data_lifecycle/Lifecycle.tla`).

A day's write, and every physical delete of a stored day, is `days`'s, in the fenced
transaction a method here opens.

What a run does next is asked here before each unit (`daimon.data.copy.order.choose`), one
row or one item at a time. The transaction that writes a unit's outcome also stamps it
(`_stamp`): the unit's kind goes to the back of the line and the kind's position moves past
the item. `_fenced` refuses to commit a write made while a unit runs unless it stamped or names
why it does not (`exempt`).
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Final, Literal

import structlog
from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.data_store.failures import log_failure
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.directory import NO_DAY, ROOM_KINDS, MarkKind
from daimon.core.ids import BotId, RoomKey, SourceId, TenantId
from daimon.core.limits.discord_budget import (
    TAKE_SQL,
    Draw,
    DrawClass,
    cool,
    parse_draw,
    refused,
    take_params,
)
from daimon.data.copy.days import Refusal, delete_room_rows, mark_refused, write_day
from daimon.data.copy.deadline import Deadline
from daimon.data.copy.publication import KNOWN_KINDS, debts, publish
from daimon.data.copy.state import (
    LEASE,
    LIVE,
    MARK_WAIT,
    MARK_WAIT_MAX,
    NEW_EVERY,
    NEW_START,
    REWALK_DAYS,
    REWALK_EVERY,
    REWALK_START,
    SWEEP_GAP,
    CannotReadReason,
    DayWrite,
    Deadlocked,
    Debts,
    FeatureOff,
    HeldReason,
    Lease,
    LeaseLost,
    Mark,
    NotStarted,
    ParentListing,
    PendingThread,
    Position,
    ProviderKind,
    Schedule,
    Serving,
    Work,
)
from daimon.data.demo_chat import DEMO_CHAT_ROWS, demo_chat_on
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

_TAKE = (
    "UPDATE data.source_work SET lease_epoch = lease_epoch + 1, lease_holder = :h, "
    "lease_until = clock_timestamp() + make_interval(secs => :f) WHERE source_id = :s "
    "AND (lease_until IS NULL OR lease_until < clock_timestamp()) "
    f"RETURNING lease_epoch, {DEMO_CHAT_ROWS} AS features"
)
_FENCE = (
    "UPDATE data.source_work SET lease_until = clock_timestamp() + make_interval(secs => :f) "
    f"WHERE source_id = :s AND lease_epoch = :e RETURNING {DEMO_CHAT_ROWS} AS features"
)
_LIVE = "SELECT publication = ANY(:l) FROM data.sources WHERE id = :s"
_DRAW = f"SELECT b.wait, b.why, {DEMO_CHAT_ROWS} AS features FROM ({TAKE_SQL}) AS b"
_DUE = "SELECT tenant_id, source_id FROM data.due_sources(CAST(:n AS timestamptz))"
_RUNNABLE = (
    f"SELECT EXISTS (SELECT 1 FROM ({_DUE}) d WHERE d.source_id = :s) "
    "OR EXISTS (SELECT 1 FROM data.source_work WHERE source_id = :s AND lease_until >= now()) "
    "AS runnable"
)
_NOW = "SELECT clock_timestamp() AS at"
_NEXT_SEQ = "SELECT nextval('data.change_seq') AS n"
_HOLD = f"SELECT {DEMO_CHAT_ROWS} AS features FROM data.source_work WHERE source_id = :s FOR UPDATE"
_RELEASE = (
    "UPDATE data.source_work SET lease_holder = NULL, lease_until = NULL, continue_at = :c, "
    "continue_wait = :w, run_ended_at = clock_timestamp() "
    "WHERE source_id = :s AND lease_epoch = :e"
)
#: Postgres's code for a transaction it aborted to break a deadlock.
_DEADLOCK: Final = "40P01"


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Taken(_Row):
    lease_epoch: int
    features: str


class _Fenced(_Row):
    features: str


class _Drawn(_Row):
    wait: float
    why: str
    features: str


class _Due(_Row):
    tenant_id: TenantId
    source_id: SourceId


class _At(_Row):
    at: datetime


class _Seq(_Row):
    n: int


class _WorkRow(_Row):
    kind: ProviderKind
    connection: str
    excluded: list[str]


class _Item(_Row):
    what: str
    id: str


class _One(_Row):
    one: int


class _SweepDay(Position):
    day: date


class _Number(_Row):
    new_pass: int


class _MinDay(BaseModel):
    model_config = ConfigDict(frozen=True)

    day: date | None


class _Kind(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: MarkKind


_WORK = (
    "SELECT s.kind, s.connection, s.excluded FROM data.source_work w "
    "JOIN data.sources s ON s.id = w.source_id WHERE w.source_id = :s"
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
_CONSUME = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c "
    "AND (CAST(:d AS date) IS NULL OR day = CAST(:d AS date)) AND kind = ANY(:k) AND seq < :q"
)
#: Every room an inventory lists is recorded, `scanning`, unless it has a row: the source is
#: still copying until it is copied.
_ROOM_ROWS = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id) "
    "SELECT :s, :t, k, c FROM unnest(CAST(:k AS text[]), CAST(:c AS text[])) AS r(k, c) "
    "ON CONFLICT (source_id, room_key) DO NOTHING"
)
#: Each room's newest message as the run's inventory lists it ('' when it lists the room with
#: none, NULL when it does not list the room), so the database finds the rooms a pass for new
#: messages owes.
_LISTED_HEADS = (
    "UPDATE data.copy_positions c SET listed_head = l.h FROM (SELECT c2.room_key, "
    "CASE WHEN f.k IS NOT NULL THEN coalesce(f.h, '') END AS h FROM "
    "data.copy_positions c2 LEFT JOIN unnest(CAST(:k AS text[]), CAST(:h AS text[])) "
    "AS f(k, h) ON f.k = c2.room_key WHERE c2.source_id = :s) l "
    "WHERE c.source_id = :s AND c.room_key = l.room_key AND c.listed_head IS DISTINCT FROM l.h"
)
#: The first inventory's schedule: the pass for new messages is due now and the re-check in a
#: day, the sweep of older days with it, and the copy's first list is every room recorded so
#: far. A due time also says the source has had an inventory (`data.still_copying`).
_SCHEDULE_FIRST = (
    "UPDATE data.source_work SET new_due_at = coalesce(new_due_at, :now), "
    "rewalk_due_at = coalesce(rewalk_due_at, :later), "
    "sweep_due_at = coalesce(sweep_due_at, :later), copy_born = CASE WHEN copy_born = 0 "
    "THEN nextval('data.change_seq') ELSE copy_born END WHERE source_id = :s"
)
#: Only a change into `cannot_read` is unconfirmed: a room already `cannot_read` that is refused
#: again keeps what it was.
_CANNOT_READ = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state, "
    "reason, unconfirmed) VALUES (:s, :t, :k, :c, 'cannot_read', :r, true) "
    "ON CONFLICT (source_id, room_key) DO UPDATE SET state = 'cannot_read', "
    "reason = excluded.reason, unconfirmed = data.copy_positions.unconfirmed "
    "OR data.copy_positions.state <> 'cannot_read'"
)
_CONFIRM = "UPDATE data.copy_positions SET unconfirmed = false WHERE source_id = :s AND unconfirmed"
_REVERT = (
    "UPDATE data.copy_positions SET state = 'scanning', reason = NULL, unconfirmed = false "
    "WHERE source_id = :s AND unconfirmed"
)
_SERVER_SEEN = (
    "UPDATE data.source_work SET server_cannot_read = NULL, server_channels = :n, "
    "all_excluded = :x WHERE source_id = :s"
)
_SERVER_CANNOT_READ = "UPDATE data.source_work SET server_cannot_read = :r WHERE source_id = :s"
_WALK_RESTART = (
    "UPDATE data.day_marks SET walk_seq = nextval('data.change_seq'), walked_through = NULL "
    "WHERE source_id = :s AND channel_id = :c AND kind = :k AND day = :n"
)
_WALK_END = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :n "
    "AND kind = ANY(:k) AND seq < :q RETURNING kind"
)
#: Whether a room under the channel (a forum's post, a channel's thread) holds a stored day:
#: the channel's whole-room mark hides it (`data.room_state`), and a walk does not read it.
_UNDER = (
    "SELECT 1 AS one FROM data.copy_positions c JOIN data.records r "
    "ON r.source_id = c.source_id AND r.payload->>'channel' = c.channel_id "
    "WHERE c.source_id = :s AND c.parent_channel = :c LIMIT 1"
)
_REFUSED_PENDING = (
    "UPDATE data.pending_threads SET refused_at = now() WHERE source_id = :s AND thread_id = :i"
)
#: A thread to read again, with no head: a row a listing wrote keeps its own.
_KEEP_PENDING = (
    "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name) "
    "VALUES (:s, :t, :i, :p, :n) ON CONFLICT (source_id, thread_id) DO NOTHING"
)
_PARENT_ROWS = (
    "INSERT INTO data.parent_listings (source_id, tenant_id, parent_id, name) "
    "SELECT :s, :t, i, n FROM unnest(CAST(:i AS text[]), CAST(:n AS text[])) AS p(i, n) "
    "ON CONFLICT (source_id, parent_id) DO UPDATE SET name = excluded.name "
    "WHERE data.parent_listings.name <> excluded.name"
)
_ALL_DUE = "UPDATE data.parent_listings SET due = true WHERE source_id = :s"
_REWALK_ON = (
    "UPDATE data.source_work SET rewalk_room = :k, rewalk_day = NULL, rewalk_since = :since, "
    "rewalk_born = nextval('data.change_seq') WHERE source_id = :s"
)
_REWALK_OFF = (
    "UPDATE data.source_work SET rewalk_due_at = :due, rewalk_room = NULL, rewalk_day = NULL, "
    "rewalk_since = NULL, rewalk_born = NULL WHERE source_id = :s"
)
_SWEEP_ON = (
    "UPDATE data.source_work SET sweep_upto = :u, sweep_room = NULL, sweep_day = NULL, "
    "sweep_born = nextval('data.change_seq') WHERE source_id = :s"
)
_SWEEP_OFF = (
    "UPDATE data.source_work SET sweep_due_at = :due, sweep_room = NULL, sweep_day = NULL, "
    "sweep_upto = NULL, sweep_born = NULL, sweep_tick = 0 WHERE source_id = :s"
)
#: The sweep's next stored day after its position, in (room, day) order: of a room recorded
#: before its pass began that the bot may read and this run does not skip, up to `sweep_upto`.
_NEXT_SWEEP = (
    "SELECT c.room_key, c.channel_id, c.committed_day, c.scanned_head, c.state, c.reason, d.day "
    "FROM (SELECT DISTINCT payload->>'room' AS room, CAST(payload->>'day' AS date) AS day "
    "FROM data.records WHERE source_id = :s AND CAST(payload->>'day' AS date) <= :u "
    "AND (payload->>'room', CAST(payload->>'day' AS date)) > (:r, CAST(:d AS date))) d "
    "JOIN data.copy_positions c ON c.source_id = :s AND c.room_key = d.room "
    "WHERE c.born <= :b AND c.state <> 'cannot_read' "
    "AND c.channel_id <> ALL(CAST(:skip AS text[])) ORDER BY d.room, d.day LIMIT 1"
)
_LISTED = (
    "UPDATE data.parent_listings SET full_listed = true, listed_through = :m, due = false, "
    "held_reason = NULL, held_since = NULL, access = NULL, list_before = NULL, "
    "list_started = NULL WHERE source_id = :s AND parent_id = :p"
)
_LIST_SLICE = (
    "UPDATE data.parent_listings SET list_before = :b, list_started = :st "
    "WHERE source_id = :s AND parent_id = :p"
)
_HOLD_PARENT = (
    "UPDATE data.parent_listings SET held_reason = :r, held_since = coalesce(held_since, now()), "
    "access = coalesce(CAST(:a AS text), access) WHERE source_id = :s AND parent_id = :p"
)
_ADD_PENDING = (
    "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name, "
    "archived_at, head) SELECT :s, :t, i, p, n, a, h FROM unnest(CAST(:i AS text[]), "
    "CAST(:p AS text[]), CAST(:n AS text[]), CAST(:a AS timestamptz[]), CAST(:h AS text[])) "
    "AS f(i, p, n, a, h) ON CONFLICT (source_id, thread_id) DO UPDATE SET "
    "head = excluded.head, archived_at = excluded.archived_at, name = excluded.name"
)
_SCHEDULE = (
    "SELECT data.still_copying(w.source_id) AS still_copying, EXISTS (SELECT 1 FROM "
    "data.copy_positions c WHERE c.source_id = w.source_id AND c.unconfirmed) AS unconfirmed, "
    "w.served, w.mark_run, w.copy_item, w.copy_born, w.new_due_at, w.new_room, w.new_pass, "
    "w.rewalk_due_at, w.rewalk_since, w.rewalk_room, w.rewalk_day, w.rewalk_born, "
    "w.sweep_room, w.sweep_day, w.sweep_upto, w.sweep_born, w.sweep_due_at, w.sweep_tick "
    "FROM data.source_work w WHERE w.source_id = :s AND w.lease_epoch = :e"
)
#: A mark `m` may be tried at `:now` (`Mark.due`; `data.due_sources` holds the same rule).
_MARK_WAITED = (
    "(m.refusals < 2 OR m.refused_at IS NULL OR m.refused_at + make_interval(secs => "
    f"least({MARK_WAIT_MAX.total_seconds()}, {MARK_WAIT.total_seconds()} "
    "* power(2, m.refusals - 2))) <= :now)"
)
#: A mark of a room the bot can read, of a kind this copy settles, not skipped, and due
#: (`Mark.due`): deleted threads first, then whole-room deletes, days, whole-room edits.
_DUE_MARK = (
    "SELECT m.channel_id, m.day, m.kind, m.seq, m.walk_seq, m.walked_through, m.refused_at, "
    "m.refusals FROM data.day_marks m WHERE m.source_id = :s AND m.kind = ANY(:kinds) "
    "AND m.channel_id <> ALL(CAST(:skip AS text[])) AND NOT EXISTS (SELECT 1 FROM "
    "data.copy_positions c WHERE c.source_id = m.source_id AND c.channel_id = m.channel_id "
    f"AND c.state = 'cannot_read') AND {_MARK_WAITED} "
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
    f"AND m.kind = 'room_delete' AND NOT {_MARK_WAITED}) "
    "UNION ALL SELECT '3:' || p.thread_id, 'pending', p.thread_id, p.born "
    "FROM data.pending_threads p WHERE p.source_id = :s "
    "AND p.thread_id <> ALL(CAST(:skip AS text[]))) q"
)
#: `copy`'s next item after `:c` of its pass's list: those born up to `:cb`.
_NEXT_COPY = f"SELECT what, id FROM {_COPY_ITEMS} WHERE k > :c AND born <= :cb ORDER BY k LIMIT 1"
#: Whether `copy` owes any item at all, so that its pass starts over.
_COPY_MORE = f"SELECT 1 AS one FROM {_COPY_ITEMS} LIMIT 1"
_COPY_PASS = (
    "UPDATE data.source_work SET copy_born = nextval('data.change_seq'), copy_item = NULL "
    "WHERE source_id = :s"
)
#: A room the pass for new messages owes: the last inventory lists it, and the bot could not
#: read it, or it lists a newest message and the scan reached an older one (message ids grow).
_SHORT = (
    "c.listed_head IS NOT NULL AND (c.state = 'cannot_read' OR c.state = 'scanned' AND "
    "c.listed_head <> '' AND (c.scanned_head IS NULL OR "
    "CAST(c.scanned_head AS numeric) < CAST(nullif(c.listed_head, '') AS numeric)))"
)
_NEW_NUMBER = (
    "UPDATE data.source_work SET new_pass = new_pass + 1 WHERE source_id = :s RETURNING new_pass"
)
_NEW_COHORT = (
    "UPDATE data.copy_positions c SET new_pass = :p WHERE c.source_id = :s "
    f"AND c.channel_id <> ALL(CAST(:skip AS text[])) AND {_SHORT}"
)
_NEW_START = "UPDATE data.source_work SET new_room = :r WHERE source_id = :s"
_NEW_DONE = "UPDATE data.source_work SET new_room = NULL, new_due_at = :due WHERE source_id = :s"
_NEXT_NEW = (
    f"{_POSITIONS} AND c.new_pass = :p AND c.room_key > :c "
    f"AND c.channel_id <> ALL(CAST(:skip AS text[])) AND {_SHORT} ORDER BY c.room_key LIMIT 1"
)
#: The re-check's rooms from where it got to: recorded before it began, with a day committed
#: since its first day, readable and not skipped.
_NEXT_DAILY = (
    f"{_POSITIONS} AND room_key >= :r AND committed_day >= :since AND state <> 'cannot_read' "
    "AND born <= :born AND channel_id <> ALL(CAST(:skip AS text[])) ORDER BY room_key LIMIT 2"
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
#: What a copy from the start sets back, by table and column: every room's place, newest
#: message and state, each parent's listing, the schedule's run and each pass's place, and
#: how often Discord refused a mark. The one list: a column that records how far a copy got
#: belongs here, or a resumed source keeps it. A row keeps its `born`: it is the row's own.
#: A mark's refusal goes with it safely, since every room is `scanning` again and reads
#: nothing until its own copy has ended.
RESET: Final[Mapping[str, Mapping[str, str]]] = {
    "copy_positions": {
        "state": "'scanning'",
        "committed_day": "NULL",
        "scanned_head": "NULL",
        "reason": "NULL",
        "unconfirmed": "false",
        "listed_head": "NULL",
        "new_pass": "NULL",
    },
    "parent_listings": {
        "full_listed": "false",
        "listed_through": "NULL",
        "list_before": "NULL",
        "list_started": "NULL",
    },
    "source_work": {
        "first_copy": "true",
        "continue_at": "NULL",
        "rewalk_since": "NULL",
        "rewalk_room": "NULL",
        "rewalk_day": "NULL",
        "rewalk_born": "NULL",
        "new_room": "NULL",
        "copy_item": "NULL",
        "copy_born": "0",
        "mark_run": "0",
        "sweep_room": "NULL",
        "sweep_day": "NULL",
        "sweep_upto": "NULL",
        "sweep_due_at": "NULL",
        "sweep_born": "NULL",
        "sweep_tick": "0",
        "continue_wait": "false",
    },
    "day_marks": {"refusals": "0", "refused_at": "NULL"},
}


class Unstamped(RuntimeError):
    """A write made while a unit runs commits only with its stamp or a named reason not to: a
    runner's or the store's mistake, and the write rolls back."""


@dataclass(slots=True)
class _Tx:
    """A fenced write's transaction, and whether it stamped its unit."""

    conn: AsyncConnection
    stamped: bool = False


def _stamp_sql(unit: Serving) -> str:
    """The stamp's columns: a mark unit counts toward the marks in a row; any other unit moves
    its kind to the back of the line, ends the marks in a row and moves its kind's position."""
    if unit.kind is None:
        return "mark_run = least(mark_run + 1, 100)"
    sets = [
        "served = array_append(array_remove(served, CAST(:k AS text)), CAST(:k AS text))",
        "mark_run = 0",
    ]
    if unit.sweep:
        sets += [
            "sweep_room = :i",
            "sweep_day = :d",
            "sweep_tick = 0",
            "sweep_due_at = coalesce(CAST(:a AS timestamptz), now()) + make_interval(secs => :g)",
        ]
    elif unit.item is not None:
        sets += {
            "copy": ["copy_item = :i"],
            "new": ["new_room = :i"],
            "daily": [
                "rewalk_room = :i",
                "rewalk_day = :d",
                "sweep_tick = least(sweep_tick + 1, 100)",
            ],
        }[unit.kind]
    return ", ".join(sets)


async def _live(conn: AsyncConnection, source: SourceId) -> bool:
    """Whether the source is live, read now: after the caller's UPDATE of its work row."""
    return (await conn.execute(text(_LIVE), {"s": source, "l": list(LIVE)})).scalar() is True


async def reset_progress(conn: AsyncConnection, source: SourceId) -> None:
    """Set back everything `RESET` lists, in the caller's transaction, which holds the work
    row: the source copies again from the start, and no room reads until its own copy has
    ended again. Its marks (Discord's refusals of them forgotten), pending threads and stored
    days stay."""
    for table, columns in RESET.items():
        sets = ", ".join(f"{column} = {value}" for column, value in columns.items())
        await conn.execute(
            text(f"UPDATE data.{table} SET {sets} WHERE source_id = :s"), {"s": source}
        )


@dataclass
class Store:
    """The copy's tables for one deployment. Each run's lease is passed to every write; the
    store keeps the leases it took and has not given back (`holding`), for a worker that stops
    in the middle of a run. `now` is the schedule's clock (`continue_at`, the due times) and is
    the database's unless a test injects one; the lease's times are always the database's.
    `deadline` is the running run's, which bounds every transaction."""

    engine: AsyncEngine
    settings: Settings
    now: Callable[[], datetime] | None = None
    lease_for: timedelta = LEASE
    deadline: Deadline | None = None
    serving: Serving | None = None
    """The unit the running run is doing (`Serving`)."""
    held_this_run: set[str] = field(default_factory=set[str])
    """Channels this run asks nothing more about: one whose write was aborted twice
    (`Deadlocked`), and one refused when a whole-room delete's walk ended (`walk_end`). Each
    is skipped like a refused channel and, as a parent, not listed or checked again."""
    progress: int = 0
    """Stamped outcomes committed by this store: a run that adds none made no progress."""
    holding: dict[SourceId, Lease] = field(default_factory=dict[SourceId, Lease])
    """The leases taken and not yet given back."""

    @asynccontextmanager
    async def _begin(self, tenant: TenantId) -> AsyncGenerator[AsyncConnection]:
        """A transaction in the source's workspace, bounded to what the run has left."""
        async with self.engine.begin() as conn:
            await scope(conn, tenant)
            if self.deadline is not None:
                ms = self.deadline.statement_ms()
                await conn.execute(text(f"SET LOCAL statement_timeout = {ms}"))
            yield conn

    @asynccontextmanager
    async def _fenced(self, lease: Lease, *, exempt: str | None = None) -> AsyncGenerator[_Tx]:
        """A write's transaction: the fence first, then the write. While a unit runs it commits
        only if the write stamped the unit (`_stamp`) or names why it is not the unit's outcome
        (`exempt`); else `Unstamped` rolls it back. The unit is stamped, and counts as progress,
        once the transaction has committed."""
        async with self.engine.begin() as conn:
            await self.fence(conn, lease)
            tx = _Tx(conn)
            yield tx
            if self.serving is not None and not tx.stamped and exempt is None:
                raise Unstamped("a unit's write commits only with its stamp")
        if tx.stamped and self.serving is not None:
            self.serving.stamped = True
            self.progress += 1

    async def _stamp(self, tx: _Tx, lease: Lease) -> None:
        """The unit's outcome is written: stamp it in the outcome's own transaction. One stamp
        a unit; with no unit running (a direct write) there is nothing to stamp."""
        unit = self.serving
        if unit is None:
            return
        if unit.stamped or tx.stamped:
            raise Unstamped("a unit writes one outcome")
        args = {"s": lease.source, "k": unit.kind, "i": unit.item, "d": unit.day}
        if unit.sweep:
            args |= {"a": self._at(), "g": SWEEP_GAP.total_seconds()}
        sql = f"UPDATE data.source_work SET {_stamp_sql(unit)} WHERE source_id = :s"
        await tx.conn.execute(text(sql), args)
        tx.stamped = True

    def _at(self) -> datetime | None:
        """A refusal's time on the schedule's clock: None, the database's, unless injected."""
        return None if self.now is None else self.now()

    async def _retried[T](
        self, lease: Lease, write: Callable[[], Awaitable[T]], channel_id: str, own: Refusal | None
    ) -> T:
        """A write that deletes marks can deadlock with the chat process's mark writer, and
        Postgres aborts one of the two: it is tried once more. A second abort is a refusal: the
        mark the unit was selected for, at the number it had then (else `own`, the write's own
        debt), gets its refusal, the unit is stamped, the channel is skipped for the rest of
        the run, and `Deadlocked` ends the step."""
        for _ in range(2):
            try:
                return await write()
            except DBAPIError as err:
                if getattr(err.orig, "sqlstate", None) != _DEADLOCK:
                    raise
        mark = None if self.serving is None else self.serving.mark
        target = (
            own if mark is None else Refusal(mark.channel_id, mark.day, mark.kind, mark.seq + 1)
        )
        async with self._fenced(lease) as tx:
            if target is not None:
                await mark_refused(tx.conn, lease, target, at=self._at())
            await self._stamp(tx, lease)
        self.held_this_run.add(channel_id)
        raise Deadlocked(f"source {lease.source}: channel {channel_id} deadlocked twice")

    def _on(self, tenant: TenantId, rows_json: str) -> bool:
        return demo_chat_on(self.settings, tenant, rows_json)

    async def clock(self) -> datetime:
        """The schedule's time now: the injected clock's, else the database's."""
        if self.now is not None:
            return self.now()
        return await self.db_now()

    async def db_now(self) -> datetime:
        """The database's clock read now, not the transaction's start: a listing's start, read
        just before its first request and kept to the write that completes it."""
        async with self.engine.connect() as conn:
            got = await first_row(conn, _At, _NOW, {})
        if got is None:
            raise RuntimeError("the database gave no time")
        return got.at

    async def due(self) -> tuple[tuple[TenantId, SourceId], ...]:
        """Every source with work due and a free lease, across workspaces, the one whose last
        run ended longest ago first: ids only."""
        async with self.engine.begin() as conn:
            rows = await all_rows(conn, _Due, _DUE, {"n": None if self.now is None else self.now()})
        return tuple((r.tenant_id, r.source_id) for r in rows)

    async def take(self, tenant: TenantId, source: SourceId, holder: str) -> Lease | None:
        """Take the source's lease, only while it is free, the source live and Demo chat on in
        its workspace; None otherwise, with nothing written."""
        args = {"h": holder, "f": self.lease_for.total_seconds(), "s": source}
        try:
            async with self._begin(tenant) as conn:
                row = await first_row(conn, _Taken, _TAKE, args)
                if row is None:
                    return None
                if not await _live(conn, source):
                    raise NotStarted(f"source {source} is not live")
                if not self._on(tenant, row.features):
                    raise FeatureOff(f"Demo chat is off in workspace {tenant}")
                # Kept before the commit: a take cancelled once it has committed still holds
                # the lease, and a stopping worker gives it back (one never committed is a
                # release that changes nothing).
                lease = self.holding[source] = Lease(tenant, source, row.lease_epoch, holder)
        except (NotStarted, FeatureOff):
            return None
        return lease

    async def fence(self, conn: AsyncConnection, lease: Lease) -> None:
        """The first statement of every write: the lease's number must still be this run's, the
        source live and Demo chat on; it renews the lease. Raises `LeaseLost` or `FeatureOff`,
        so the caller's transaction rolls back."""
        await scope(conn, lease.tenant)
        if self.deadline is not None:
            ms = self.deadline.statement_ms()
            await conn.execute(text(f"SET LOCAL statement_timeout = {ms}"))
        args = {"f": self.lease_for.total_seconds(), "s": lease.source, "e": lease.epoch}
        row = await first_row(conn, _Fenced, _FENCE, args)
        if row is None or not await _live(conn, lease.source):
            raise LeaseLost(f"source {lease.source}: lease {lease.epoch} is no longer current")
        if not self._on(lease.tenant, row.features):
            raise FeatureOff(f"Demo chat is off in workspace {lease.tenant}")

    async def draw(
        self, tenant: TenantId, bot: BotId, draw: DrawClass, *, route: str | None
    ) -> Draw:
        """One request's token from the bot's budget, with Demo chat read in the same
        statement: off raises `FeatureOff` and the token goes back."""
        async with self._begin(tenant) as conn:
            row = await first_row(conn, _Drawn, _DRAW, take_params(bot, draw, route=route))
            if row is None:
                raise RuntimeError("the budget's take gave no row")
            if not self._on(tenant, row.features):
                raise FeatureOff(f"Demo chat is off in workspace {tenant}")
            return parse_draw(row.wait, row.why)

    async def cool(self, tenant: TenantId, bot: BotId, *, on: str, seconds: float) -> None:
        """A 429's cooldown on the bot's budget, `on` the whole bot (``"global"``) or one
        route: every taker honours it. Writes no row of the copy."""
        async with self._begin(tenant) as conn:
            await cool(conn, bot, scope=on, seconds=seconds)

    async def refusal(self, tenant: TenantId, bot: BotId, status: int) -> None:
        """One refused answer (401, 403 or 429) counted on the bot's budget: past the limit,
        every take waits. Writes no row of the copy."""
        async with self._begin(tenant) as conn:
            await refused(conn, bot, status=status)

    async def renew(self, lease: Lease) -> None:
        """Keep the lease through a long unit: a fenced write of nothing."""
        async with self._fenced(lease, exempt="the lease kept through a unit"):
            pass

    async def next_seq(self) -> int:
        """A change number, taken before a read's first page."""
        async with self.engine.connect() as conn:
            got = await first_row(conn, _Seq, _NEXT_SEQ, {})
            await conn.commit()
        if got is None:
            raise RuntimeError("the change sequence gave no number")
        return got.n

    async def release(
        self, lease: Lease, *, continue_at: datetime | None = None, wait: bool = False
    ) -> bool:
        """Give the lease back, and when to continue; `wait`: that time is Discord's or the
        budget's, which a fresh mark does not cut short (`data.due_sources`). The run's end is
        stamped with the database's clock: the source waits behind those whose last run ended
        earlier (`run_ended_at`). Bounded like any statement: when it cannot run, the lease
        lapses at its own time and the next take continues. Whether the lease is no longer
        this run's: given back now, or already taken over."""
        args = {"c": continue_at, "w": wait, "s": lease.source, "e": lease.epoch}
        try:
            async with self._begin(lease.tenant) as conn:
                await conn.execute(text(_RELEASE), args)
        except DBAPIError as err:
            log_failure(
                log, "data.copy.release_failed", err, level="warning", source=str(lease.source)
            )
            return False
        if self.holding.get(lease.source) == lease:
            del self.holding[lease.source]
        return True

    async def debts(self, conn: AsyncConnection, source: SourceId) -> Debts:
        """What the source owes, in the caller's transaction, by the schedule's clock."""
        return await debts(conn, source, now=None if self.now is None else self.now())

    async def owed(self, lease: Lease) -> bool:
        """Whether the source owes anything (`debts`)."""
        async with self._begin(lease.tenant) as conn:
            return not (await self.debts(conn, lease.source)).none()

    async def publish(
        self, tenant: TenantId, source: SourceId, *, complete: bool = False
    ) -> Debts | None:
        """The publication (`publish`), with Demo chat read in the statement that holds the work
        row: None published (or already). Off raises `FeatureOff`; a source that is not
        `started` raises `NotStarted`. With `complete`, nothing is written
        and what is owed is returned unless the first copy is done and nothing is owed."""
        async with self._begin(tenant) as conn:
            row = await first_row(conn, _Fenced, _HOLD, {"s": source})
            if row is None:
                return await self.debts(conn, source)
            if not self._on(tenant, row.features):
                raise FeatureOff(f"Demo chat is off in workspace {tenant}")
            return await publish(
                conn, source, now=None if self.now is None else self.now(), complete=complete
            )

    async def work(self, lease: Lease) -> Work:
        """What the run reads of its source once: who it is and what is left out."""
        async with self._begin(lease.tenant) as conn:
            row = await first_row(conn, _WorkRow, _WORK, {"s": lease.source})
        if row is None:
            raise LeaseLost(f"source {lease.source} has no work row")
        return Work(kind=row.kind, connection=row.connection, excluded=frozenset(row.excluded))

    async def commit_day(self, lease: Lease, write: DayWrite) -> None:
        """One day, in one fenced transaction (`days.write_day`), stamped unless more of its
        unit follows (`DayWrite.intermediate`). Refused twice by a deadlock, its debt is the
        day's mark."""
        exempt = "a resumed day read again, more of its unit to come"

        async def body() -> None:
            async with self._fenced(lease, exempt=exempt if write.intermediate else None) as tx:
                await write_day(tx.conn, lease, write, at=self._at())
                if not write.intermediate:
                    await self._stamp(tx, lease)

        own = Refusal(write.channel_id, write.day, "edit", write.read_seq)
        await self._retried(lease, body, write.channel_id, own)

    async def consume(
        self,
        lease: Lease,
        channel_id: str,
        day: date | None,
        seq: int,
        kinds: frozenset[MarkKind],
    ) -> None:
        """The marks of `kinds` older than `seq`, for the day (every day when None): their
        read succeeded."""
        args = {"s": lease.source, "c": channel_id, "d": day, "k": sorted(kinds), "q": seq}

        async def body() -> None:
            async with self._fenced(lease) as tx:
                await tx.conn.execute(text(_CONSUME), args)
                await self._stamp(tx, lease)

        await self._retried(lease, body, channel_id, None)

    async def walk_restart(self, lease: Lease, mark: Mark) -> None:
        """A whole room's walk starts: a new number, from the first stored day."""
        args = {"s": lease.source, "c": mark.channel_id, "k": mark.kind, "n": NO_DAY}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_WALK_RESTART), args)
            await self._stamp(tx, lease)

    async def walk_end(
        self, lease: Lease, mark: Mark, *, there: bool = False
    ) -> Literal["ended", "again", "ask"]:
        """A walk that has read every stored day of its room: the room's marks older than its
        number go (a delete walk answers an edit mark too), `ended`; or the mark is newer than
        the walk, which starts again from the first day, `again`.

        A whole-room delete also hides the rooms under its room, whose days the walk does not
        read, so it goes only with them: while one holds a stored day, nothing is written and
        the answer is `ask`. The runner then asks the provider for the room: gone, the room is
        deleted with them (`delete_room`); refused, the mark keeps its refusal; there (`there`,
        asked after the walk began), the walk ends."""
        if mark.walk_seq is None:
            raise ValueError("a walk ends only once it has started")
        args = {"s": lease.source, "c": mark.channel_id, "n": NO_DAY}
        if mark.kind == "room_delete" and not there:
            async with self._begin(lease.tenant) as conn:
                if await first_row(conn, _One, _UNDER, args) is not None:
                    return "ask"
        kinds = list(ROOM_KINDS) if mark.kind == "room_delete" else ["room_edit"]
        walked = {**args, "k": kinds, "q": mark.walk_seq}

        async def body() -> Literal["ended", "again"]:
            async with self._fenced(lease) as tx:
                gone = await all_rows(tx.conn, _Kind, _WALK_END, walked)
                cleared = mark.kind in {g.kind for g in gone}
                if not cleared:
                    await tx.conn.execute(text(_WALK_RESTART), {**args, "k": mark.kind})
                await self._stamp(tx, lease)
            return "ended" if cleared else "again"

        return await self._retried(lease, body, mark.channel_id, None)

    async def next_stored_day(
        self, lease: Lease, channel_id: str, after: date | None
    ) -> date | None:
        """The first day stored for the room's channel after `after` (from the first when
        None), whether or not the ordered scan has reached it."""
        args = {"s": lease.source, "c": channel_id, "a": after}
        async with self._begin(lease.tenant) as conn:
            found = await first_row(conn, _MinDay, _NEXT_STORED_DAY, args)
        return None if found is None else found.day

    async def delete_room(
        self, lease: Lease, channel_id: str, room: RoomKey, *, before: int, seq: int | None = None
    ) -> int:
        """Discord said the room is gone (10003), answering a request made after change number
        `before`: `delete_room_rows`, fenced (`seq`: only marks older than it go). Returns the
        days deleted. Refused twice by a deadlock, its debt is the room's whole deletion, a
        `room_delete` mark older than `before`, which hides the room until it is read again."""

        async def body() -> int:
            async with self._fenced(lease) as tx:
                deleted = await delete_room_rows(
                    tx.conn, lease.tenant, lease.source, channel_id, room, seq=seq
                )
                await self._stamp(tx, lease)
            return deleted

        own = Refusal(channel_id, NO_DAY, "room_delete", before)
        return await self._retried(lease, body, channel_id, own)

    async def inventory(
        self,
        lease: Lease,
        rooms: Mapping[RoomKey, str],
        channels: int,
        heads: Mapping[RoomKey, str | None],
        *,
        all_excluded: bool,
    ) -> None:
        """Discord answered the run's server-wide questions and listed `rooms` (key to channel
        id) of the `channels` that hold messages in the server's whole channel list, readable or
        not, less those left out (`all_excluded`: the operator left out every channel the copy
        reads, so the copy is empty by choice): the source's stop (`cannot_read_server`) is
        lifted, every unconfirmed no-access answer is the room's own, and each room is
        recorded, `scanning`, unless it has a row, with its newest message as listed (`heads`,
        None when it holds none). A room is no longer owed only by its scan reaching its newest
        message, Discord's no-access answer, Discord saying it is gone (`delete_room`) or an
        operator leaving it out: never by missing from a listing. With `channels` above 0 and
        no room `scanned`, nothing is published (`CopyDebt.tla`, NoneRead). The first sets
        the schedule (`_SCHEDULE_FIRST`)."""
        keys = sorted(rooms)
        args = {"s": lease.source, "t": lease.tenant, "k": keys, "c": [rooms[k] for k in keys]}
        listed = sorted(heads)
        now = await self.clock()
        async with self._fenced(lease, exempt="the run's start") as tx:
            seen = {"s": lease.source, "n": channels, "x": all_excluded}
            await tx.conn.execute(text(_SERVER_SEEN), seen)
            await tx.conn.execute(text(_CONFIRM), {"s": lease.source})
            await tx.conn.execute(text(_ROOM_ROWS), args)
            at = {"s": lease.source, "k": listed, "h": [heads[k] for k in listed]}
            await tx.conn.execute(text(_LISTED_HEADS), at)
            first = {"s": lease.source, "now": now, "later": now + REWALK_EVERY}
            await tx.conn.execute(text(_SCHEDULE_FIRST), first)

    async def cannot_read_server(self, lease: Lease, reason: CannotReadReason) -> None:
        """Discord refused the bot a server-wide question (the channel list, its own member or
        roles) for want of access: the source is stopped, and every room or thread whose
        no-access answer is unconfirmed is `scanning` again, since the bot may have lost the
        server before that answer. Nothing is discharged and nothing published until
        `inventory` records an answer (`CopyDebt.tla`, Stop)."""
        async with self._fenced(lease, exempt="the source stops: the run ends") as tx:
            await tx.conn.execute(text(_SERVER_CANNOT_READ), {"s": lease.source, "r": reason})
            await tx.conn.execute(text(_REVERT), {"s": lease.source})

    async def cannot_read(
        self,
        lease: Lease,
        channel_id: str,
        room: RoomKey,
        reason: CannotReadReason,
        *,
        again: PendingThread | None = None,
    ) -> None:
        """Discord said the bot has no access to the room (or thread): it is `cannot_read`, with
        why, and gets a whole-room mark, refused, so every stored day of it stays hidden. Its
        marks and its pending row then wait for it, and it keeps the first copy owed no longer.
        Until a server-wide question is answered the answer is unconfirmed, and owed. The pass
        for new messages reads the room again, and a run its pending thread; once a scan
        reaches the newest message it is `scanned` and its marks are read. `again`, a thread
        the daily re-check found it cannot read, gets its pending row unless it has one, so a
        run reads it again (`CopyDebt.tla`, the re-check's no-access answer). The whole-room
        mark is the one refusal written whatever its number: it must hide the room."""
        args = {"s": lease.source, "t": lease.tenant, "k": room, "c": channel_id, "r": reason}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_CANNOT_READ), args)
            hide = Refusal(channel_id, NO_DAY, "room_edit", None)
            await mark_refused(tx.conn, lease, hide, at=self._at())
            if again is not None:
                found = {"s": lease.source, "t": lease.tenant, "i": again.thread_id}
                await tx.conn.execute(
                    text(_KEEP_PENDING), {**found, "p": again.parent_id, "n": again.name}
                )
            await self._stamp(tx, lease)

    async def parent_rows(self, lease: Lease, parents: Mapping[str, str]) -> None:
        """Each thread parent (id to name) gets its listing row, owing a full listing, unless
        it has one; a renamed one takes its new name."""
        if not parents:
            return
        ids = sorted(parents)
        args = {"s": lease.source, "t": lease.tenant, "i": ids, "n": [parents[i] for i in ids]}
        async with self._fenced(lease, exempt="the run's start") as tx:
            await tx.conn.execute(text(_PARENT_ROWS), args)

    async def start_daily(self, lease: Lease, rewalk_since: date) -> None:
        """The daily tick, in one write: every parent's listing is due and the re-check
        starts from `rewalk_since`, over the rooms recorded by now."""
        args = {"s": lease.source, "k": REWALK_START, "since": rewalk_since}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_ALL_DUE), args)
            await tx.conn.execute(text(_REWALK_ON), args)
            await self._stamp(tx, lease)

    async def daily_done(self, lease: Lease, due: datetime) -> None:
        """The re-check has read every room and day of its window: the next is due at `due`."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_REWALK_OFF), {"s": lease.source, "due": due})
            await self._stamp(tx, lease)

    async def sweep_start(self, lease: Lease, upto: date) -> None:
        """The sweep's pass starts, over the days up to `upto` of the rooms recorded by now."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_SWEEP_ON), {"s": lease.source, "u": upto})
            await self._stamp(tx, lease)

    async def sweep_done(self, lease: Lease, due: datetime) -> None:
        """The sweep has read every day of its pass: it rests until `due`."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_SWEEP_OFF), {"s": lease.source, "due": due})
            await self._stamp(tx, lease)

    async def listed(self, lease: Lease, parent_id: str, started: datetime) -> None:
        """A complete listing of one parent: listed through `started` (the database's clock
        before its first request), its debt cleared."""
        args = {"s": lease.source, "p": parent_id, "m": started}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_LISTED), args)
            await self._stamp(tx, lease)

    async def list_slice(
        self, lease: Lease, parent_id: str, before: datetime, started: datetime
    ) -> None:
        """A slice of a parent's listing is read and its threads written: the next slice asks
        for threads archived before `before`; `started` is the database's clock before the
        listing's first request, kept to the write that completes it."""
        args = {"s": lease.source, "p": parent_id, "b": before, "st": started}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_LIST_SLICE), args)
            await self._stamp(tx, lease)

    async def hold_parent(
        self,
        lease: Lease,
        parent_id: str,
        reason: HeldReason,
        *,
        no_access: CannotReadReason | None = None,
    ) -> None:
        """A parent's listing is still owed, and why; when it was first held stays. With
        `no_access` Discord said the bot cannot read the parent itself (a forum has no days
        to scan, so this is its own access fact): its posts are hidden until a complete
        listing (`listed`) clears it, and no other answer does: a later failure of any kind
        holds the listing and keeps the fact."""
        args = {"s": lease.source, "p": parent_id, "r": reason, "a": no_access}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_HOLD_PARENT), args)
            await self._stamp(tx, lease)

    async def add_pending(self, lease: Lease, threads: Sequence[PendingThread]) -> None:
        """Threads a listing found, each with the head it saw, before the parent's row moves."""
        if not threads:
            return
        args = {
            "s": lease.source,
            "t": lease.tenant,
            "i": [p.thread_id for p in threads],
            "p": [p.parent_id for p in threads],
            "n": [p.name for p in threads],
            "a": [p.archived_at for p in threads],
            "h": [p.head for p in threads],
        }
        async with self._fenced(lease, exempt="found threads, before the outcome") as tx:
            await tx.conn.execute(text(_ADD_PENDING), args)

    async def refused_mark(
        self, lease: Lease, channel_id: str, day: date, kind: MarkKind, *, before: int
    ) -> None:
        """A read Discord refused: the mark of what it was to read, with when and one more
        refusal while it is older than `before`, the number taken before the read."""
        async with self._fenced(lease) as tx:
            await mark_refused(
                tx.conn, lease, Refusal(channel_id, day, kind, before), at=self._at()
            )
            await self._stamp(tx, lease)

    async def refused_pending(self, lease: Lease, thread_id: str) -> None:
        """A found thread's read Discord refused: its pending row says when."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_REFUSED_PENDING), {"s": lease.source, "i": thread_id})
            await self._stamp(tx, lease)

    async def ended_unit(self, lease: Lease) -> None:
        """A unit whose outcome has no row of its own (a refusal that leaves the room owed by
        its position): only its stamp."""
        async with self._fenced(lease) as tx:
            await self._stamp(tx, lease)

    async def confirm(self, lease: Lease) -> None:
        """Discord answered a server-wide question just before (the bot's own member): every
        unconfirmed no-access answer is the room's own (`CopyDebt.tla`, EndRun)."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_CONFIRM), {"s": lease.source})
            await self._stamp(tx, lease)

    async def copy_pass(self, lease: Lease) -> None:
        """`copy` starts its list over: the items recorded by now, from the first."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_COPY_PASS), {"s": lease.source})
            await self._stamp(tx, lease)

    async def new_pass(self, lease: Lease, now: datetime, skip: Collection[str]) -> None:
        """A pass for new messages starts over the rooms it owes now (`_SHORT`), but those
        skipped in this run: they are its list, and a room that falls short later waits for
        the next. With none, the pass is done and the next is due `NEW_EVERY` on. It is also
        how a pass ends: one that left a room short starts the next at once."""
        args = {"s": lease.source, "skip": sorted(skip)}
        async with self._fenced(lease) as tx:
            number = await first_row(tx.conn, _Number, _NEW_NUMBER, args)
            assert number is not None, "the fence holds the work row"
            cohort = await tx.conn.execute(text(_NEW_COHORT), {**args, "p": number.new_pass})
            if cohort.rowcount:
                await tx.conn.execute(text(_NEW_START), {**args, "r": NEW_START})
            else:
                await tx.conn.execute(text(_NEW_DONE), {**args, "due": now + NEW_EVERY})
            await self._stamp(tx, lease)

    # --- what to do next: one row, or one item, a question at a time ------------------------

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
    ) -> tuple[Position, date] | None:
        """The sweep's next room and stored day after where it got to (`_NEXT_SWEEP`). None:
        it has read them all, or its pass has not begun."""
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
            found = await first_row(conn, _SweepDay, _NEXT_SWEEP, args)
        return None if found is None else (found, found.day)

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


async def runnable(conn: AsyncConnection, source: SourceId, now: datetime | None) -> bool:
    """Whether a worker has the source's work to do now: it is due and free (`Store.due`, by
    the schedule's clock `now`, the database's when None), or a run holds its lease. Work
    that waits on Discord, the budget or the clock is not."""
    got = await first_row(conn, _Runnable, _RUNNABLE, {"n": now, "s": source})
    return got is not None and got.runnable


class _Runnable(BaseModel):
    model_config = ConfigDict(frozen=True)

    runnable: bool
