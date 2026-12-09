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
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Final

import structlog
from daimon.core.audience import scope
from daimon.core.config import Settings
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
from daimon.data.copy.days import delete_room_rows, mark_refused, write_day
from daimon.data.copy.deadline import Deadline
from daimon.data.copy.publication import PENDING, debts, publish, read_marks
from daimon.data.copy.state import (
    LEASE,
    LIVE,
    REWALK_START,
    CannotReadReason,
    DayWrite,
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
    SourceWork,
    Work,
    WorkColumn,
    WorkUpdate,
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
_NOW = "SELECT clock_timestamp() AS at"
_NEXT_SEQ = "SELECT nextval('data.change_seq') AS n"
_HOLD = f"SELECT {DEMO_CHAT_ROWS} AS features FROM data.source_work WHERE source_id = :s FOR UPDATE"
_RELEASE = (
    "UPDATE data.source_work SET lease_holder = NULL, lease_until = NULL, continue_at = :c "
    "WHERE source_id = :s AND lease_epoch = :e"
)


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


class _Owed(_Row):
    room_key: RoomKey


class _WorkRow(SourceWork):
    kind: ProviderKind
    connection: str
    excluded: list[str]


class _MinDay(BaseModel):
    model_config = ConfigDict(frozen=True)

    day: date | None


class _Kind(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: MarkKind


_WORK = (
    "SELECT w.first_copy, w.new_due_at, w.rewalk_due_at, w.rewalk_since, w.rewalk_room, "
    "w.rewalk_day, w.continue_at, s.kind, s.connection, s.excluded "
    "FROM data.source_work w JOIN data.sources s ON s.id = w.source_id WHERE w.source_id = :s"
)
_POSITIONS = (
    "SELECT room_key, channel_id, committed_day, scanned_head, state, reason "
    "FROM data.copy_positions WHERE source_id = :s"
)
_LISTINGS = (
    "SELECT parent_id, name, full_listed, listed_through, due, held_reason, held_since "
    "FROM data.parent_listings WHERE source_id = :s ORDER BY parent_id"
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
#: The rooms the first copy must reach, recorded while it runs; a room with a row keeps it.
_ROOM_ROWS = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id) "
    "SELECT :s, :t, k, c FROM unnest(CAST(:k AS text[]), CAST(:c AS text[])) AS r(k, c) "
    "WHERE EXISTS (SELECT 1 FROM data.source_work WHERE source_id = :s AND first_copy) "
    "ON CONFLICT (source_id, room_key) DO NOTHING"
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
#: The rooms that keep the first copy owed: `scanning`, or `scanned` short of the newest
#: message the run's inventory lists (`:k` to `:h`; message ids grow); with none, its end.
_END_FIRST_COPY = (
    "WITH owed AS (SELECT c.room_key FROM data.copy_positions c "
    "LEFT JOIN unnest(CAST(:k AS text[]), CAST(:h AS text[])) AS l(k, h) ON l.k = c.room_key "
    "WHERE c.source_id = :s AND (c.state = 'scanning' OR c.state = 'scanned' "
    "AND l.h IS NOT NULL AND (c.scanned_head IS NULL "
    "OR CAST(c.scanned_head AS numeric) < CAST(l.h AS numeric)))), "
    "ended AS (UPDATE data.source_work SET first_copy = false WHERE source_id = :s "
    "AND first_copy AND NOT EXISTS (SELECT 1 FROM owed) RETURNING source_id) "
    "SELECT room_key FROM owed ORDER BY room_key"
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
    "UPDATE data.source_work SET rewalk_room = :k, rewalk_day = NULL, rewalk_since = :since "
    "WHERE source_id = :s"
)
_LISTED = (
    "UPDATE data.parent_listings SET full_listed = true, listed_through = :m, due = false, "
    "held_reason = NULL, held_since = NULL, access = NULL WHERE source_id = :s AND parent_id = :p"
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
#: The schedule's columns `finish` may set, each by its own name.
_FINISH: Mapping[WorkColumn, str] = {
    "new_due_at": "new_due_at = :new_due_at",
    "rewalk_due_at": "rewalk_due_at = :rewalk_due_at",
    "rewalk_since": "rewalk_since = :rewalk_since",
    "rewalk_room": "rewalk_room = :rewalk_room",
    "rewalk_day": "rewalk_day = :rewalk_day",
}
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
    """The copy's tables for one deployment. It holds no lease of its own: each run's lease is
    passed to every write. `now` is the schedule's clock (`continue_at`, the due times) and is
    the database's unless a test injects one; the lease's times are always the database's.
    `deadline` is the running run's, which bounds every transaction."""

    engine: AsyncEngine
    settings: Settings
    now: Callable[[], datetime] | None = None
    lease_for: timedelta = LEASE
    deadline: Deadline | None = None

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
    async def _fenced(self, lease: Lease) -> AsyncGenerator[AsyncConnection]:
        """A write's transaction: the fence first, then the write."""
        async with self.engine.begin() as conn:
            await self.fence(conn, lease)
            yield conn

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
        """Every source with work due and a free lease, across workspaces: ids only."""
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
        except (NotStarted, FeatureOff):
            return None
        return Lease(tenant, source, row.lease_epoch, holder)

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
        async with self._fenced(lease):
            pass

    async def next_seq(self) -> int:
        """A change number, taken before a read's first page."""
        async with self.engine.connect() as conn:
            got = await first_row(conn, _Seq, _NEXT_SEQ, {})
            await conn.commit()
        if got is None:
            raise RuntimeError("the change sequence gave no number")
        return got.n

    async def release(self, lease: Lease, *, continue_at: datetime | None = None) -> None:
        """Give the lease back, and when to continue. Bounded like any statement: when it
        cannot run, the lease lapses at its own time and the next take continues."""
        args = {"c": continue_at, "s": lease.source, "e": lease.epoch}
        try:
            async with self._begin(lease.tenant) as conn:
                await conn.execute(text(_RELEASE), args)
        except DBAPIError:
            log.warning("data.copy.release_failed", source=str(lease.source))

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
        """Everything the run reads of its source, in one transaction."""
        args = {"s": lease.source}
        async with self._begin(lease.tenant) as conn:
            row = await first_row(conn, _WorkRow, _WORK, args)
            marks, _ = await read_marks(conn, lease.source)
            pending = await all_rows(conn, PendingThread, PENDING, args)
            positions = await all_rows(conn, Position, _POSITIONS, args)
            parents = await all_rows(conn, ParentListing, _LISTINGS, args)
        if row is None:
            raise LeaseLost(f"source {lease.source} has no work row")
        return Work(
            kind=row.kind,
            connection=row.connection,
            source=SourceWork.model_validate(row, from_attributes=True),
            marks=marks,
            pending=tuple(pending),
            positions={p.room_key: p for p in positions},
            excluded=frozenset(row.excluded),
            parents={p.parent_id: p for p in parents},
        )

    async def commit_day(self, lease: Lease, write: DayWrite) -> None:
        """One day, in one fenced transaction (`days.write_day`)."""
        async with self._fenced(lease) as conn:
            await write_day(conn, lease, write)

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
        async with self._fenced(lease) as conn:
            await conn.execute(text(_CONSUME), args)

    async def walk_restart(self, lease: Lease, mark: Mark) -> None:
        """A whole room's walk starts: a new number, from the first stored day."""
        args = {"s": lease.source, "c": mark.channel_id, "k": mark.kind, "n": NO_DAY}
        async with self._fenced(lease) as conn:
            await conn.execute(text(_WALK_RESTART), args)

    async def walk_end(self, lease: Lease, mark: Mark) -> bool:
        """A walk that has read every stored day: the room's marks older than its number go (a
        delete walk answers an edit mark too). True when its own mark went; else the mark is
        newer than the walk, which starts again from the first day."""
        if mark.walk_seq is None:
            raise ValueError("a walk ends only once it has started")
        kinds = list(ROOM_KINDS) if mark.kind == "room_delete" else ["room_edit"]
        args = {"s": lease.source, "c": mark.channel_id, "n": NO_DAY}
        async with self._fenced(lease) as conn:
            gone = await all_rows(conn, _Kind, _WALK_END, {**args, "k": kinds, "q": mark.walk_seq})
            cleared = mark.kind in {g.kind for g in gone}
            if not cleared:
                await conn.execute(text(_WALK_RESTART), {**args, "k": mark.kind})
        return cleared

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
        self, lease: Lease, channel_id: str, room: RoomKey, *, seq: int | None = None
    ) -> int:
        """Discord said the room is gone (10003): `delete_room_rows`, fenced. Returns the days
        deleted."""
        async with self._fenced(lease) as conn:
            return await delete_room_rows(
                conn, lease.tenant, lease.source, channel_id, room, seq=seq
            )

    async def finish(self, lease: Lease, update: WorkUpdate) -> None:
        """Set the schedule's fields a step names."""
        if not update.fields():
            return
        async with self._fenced(lease) as conn:
            await self._set_work(conn, lease, update)

    async def inventory(
        self,
        lease: Lease,
        rooms: Mapping[RoomKey, str],
        channels: int,
        *,
        all_excluded: bool,
    ) -> None:
        """Discord answered the run's server-wide questions and listed `rooms` (key to channel
        id) of the `channels` that hold messages in the server's whole channel list, readable or
        not, less those left out (`all_excluded`: the operator left out every channel the copy
        reads, so the copy is empty by choice): the source's stop (`cannot_read_server`) is
        lifted, every unconfirmed no-access answer is the room's own, and while the first copy
        runs each room is recorded,
        `scanning`, unless it has a row. A room leaves the first copy only by its scan reaching
        its newest message, Discord's no-access answer, Discord saying it is gone
        (`delete_room`) or an operator leaving it out: never by missing from a listing. With
        `channels` above 0 and no room `scanned`, nothing is published (`CopyDebt.tla`,
        NoneRead)."""
        keys = sorted(rooms)
        args = {"s": lease.source, "t": lease.tenant, "k": keys, "c": [rooms[k] for k in keys]}
        async with self._fenced(lease) as conn:
            seen = {"s": lease.source, "n": channels, "x": all_excluded}
            await conn.execute(text(_SERVER_SEEN), seen)
            await conn.execute(text(_CONFIRM), {"s": lease.source})
            await conn.execute(text(_ROOM_ROWS), args)

    async def cannot_read_server(self, lease: Lease, reason: CannotReadReason) -> None:
        """Discord refused the bot a server-wide question (the channel list, its own member or
        roles) for want of access: the source is stopped, and every room or thread whose
        no-access answer is unconfirmed is `scanning` again, since the bot may have lost the
        server before that answer. Nothing is discharged and nothing published until
        `inventory` records an answer (`CopyDebt.tla`, Stop)."""
        async with self._fenced(lease) as conn:
            await conn.execute(text(_SERVER_CANNOT_READ), {"s": lease.source, "r": reason})
            await conn.execute(text(_REVERT), {"s": lease.source})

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
        run reads it again (`CopyDebt.tla`, the re-check's no-access answer)."""
        args = {"s": lease.source, "t": lease.tenant, "k": room, "c": channel_id, "r": reason}
        async with self._fenced(lease) as conn:
            await conn.execute(text(_CANNOT_READ), args)
            await mark_refused(conn, lease, channel_id, NO_DAY, "room_edit")
            if again is not None:
                found = {"s": lease.source, "t": lease.tenant, "i": again.thread_id}
                await conn.execute(
                    text(_KEEP_PENDING), {**found, "p": again.parent_id, "n": again.name}
                )

    async def end_first_copy(
        self, lease: Lease, heads: Mapping[RoomKey, str | None], update: WorkUpdate
    ) -> tuple[RoomKey, ...]:
        """End the first copy, with the schedule's fields `update` sets, only when no room it
        recorded is `scanning` and each `scanned` room in `heads` (the run's inventory: room to
        its newest message, None when it holds none) reached that message. Else nothing is
        written and the rooms that keep it owed are returned: `publish` refuses meanwhile
        (`CopyDebt.tla`, `RDone`). The runner calls it only once Discord answered a
        server-wide question just before (the bot's own member), so every unconfirmed
        no-access answer is the room's own (`CopyDebt.tla`, EndRun)."""
        keys = sorted(heads)
        args = {"s": lease.source, "k": keys, "h": [heads[k] for k in keys]}
        async with self._fenced(lease) as conn:
            await conn.execute(text(_CONFIRM), {"s": lease.source})
            owed = tuple(r.room_key for r in await all_rows(conn, _Owed, _END_FIRST_COPY, args))
            if not owed:
                await self._set_work(conn, lease, update)
        return owed

    async def _set_work(self, conn: AsyncConnection, lease: Lease, update: WorkUpdate) -> None:
        fields = update.fields()
        if not fields:
            return
        sets = ", ".join(_FINISH[name] for name, _ in fields)
        await conn.execute(
            text(f"UPDATE data.source_work SET {sets} WHERE source_id = :s"),
            {**dict(fields), "s": lease.source},
        )

    async def parent_rows(self, lease: Lease, parents: Mapping[str, str]) -> None:
        """Each thread parent (id to name) gets its listing row, owing a full listing, unless
        it has one; a renamed one takes its new name."""
        if not parents:
            return
        ids = sorted(parents)
        args = {"s": lease.source, "t": lease.tenant, "i": ids, "n": [parents[i] for i in ids]}
        async with self._fenced(lease) as conn:
            await conn.execute(text(_PARENT_ROWS), args)

    async def start_daily(self, lease: Lease, rewalk_since: date) -> None:
        """The daily tick, in one write: every parent's listing is due and the re-check
        starts from `rewalk_since`."""
        args = {"s": lease.source, "k": REWALK_START, "since": rewalk_since}
        async with self._fenced(lease) as conn:
            await conn.execute(text(_ALL_DUE), args)
            await conn.execute(text(_REWALK_ON), args)

    async def listed(self, lease: Lease, parent_id: str, started: datetime) -> None:
        """A complete listing of one parent: listed through `started` (the database's clock
        before its first request), its debt cleared."""
        args = {"s": lease.source, "p": parent_id, "m": started}
        async with self._fenced(lease) as conn:
            await conn.execute(text(_LISTED), args)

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
        async with self._fenced(lease) as conn:
            await conn.execute(text(_HOLD_PARENT), args)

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
        async with self._fenced(lease) as conn:
            await conn.execute(text(_ADD_PENDING), args)

    async def refused_mark(
        self, lease: Lease, channel_id: str, day: date, kind: MarkKind = "edit"
    ) -> None:
        """A read Discord refused: the day's mark, with when, before anything moves past it."""
        async with self._fenced(lease) as conn:
            await mark_refused(conn, lease, channel_id, day, kind)

    async def refused_pending(self, lease: Lease, thread_id: str) -> None:
        """A found thread's read Discord refused: its pending row says when."""
        async with self._fenced(lease) as conn:
            await conn.execute(text(_REFUSED_PENDING), {"s": lease.source, "i": thread_id})
