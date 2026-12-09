"""The copy's store: the numbered lease and every write of a run, each fenced.

A worker takes a source's lease (`take`): the lease's number rises, only with Demo chat on in
the source's workspace. Every write of the run then starts with `fence`, one statement that
checks the number is still the run's, renews the lease and reads Demo chat again, in the
write's own short transaction: no row is `LeaseLost`, off is `FeatureOff`, and either rolls the
write back. So a second worker, a slow one and a dead one are one case: a run that lost its
lease commits nothing (`formal/data_copy/CopyLease.tla`, `LostLeaseCommitsNothing`). The
lease's times are the database's, so workers whose clocks disagree agree on who holds it.

`draw` takes a request's token from the bot's rate budget and reads Demo chat in the same
statement: off rolls the token back. It needs no lease, so a client that plans a copy before
any source exists draws the same way.

The fence's UPDATE also holds the source's work row until the write commits, which is how a
run's write of a debt is coordinated with `publish` (`CopyDebt.tla`, `PublishedAtBoundary`).

Every physical delete of a stored day goes through `_delete_days`; a room's whole removal
through `delete_room_rows`.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import structlog
from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.data_store import all_rows, first_row
from daimon.core.directory import NO_DAY, ROOM_KINDS, MarkKind
from daimon.core.features.narrow import NarrowFeatureRow, resolve_narrow
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ids import BotId, RecordId, RoomKey, SourceId, TenantId
from daimon.core.limits.discord_budget import (
    DEMO_CHAT,
    TAKE_SQL,
    Draw,
    DrawClass,
    parse_draw,
    take_params,
)
from daimon.data.copy.deadline import Deadline
from daimon.data.copy.state import (
    LEASE,
    REWALK_START,
    DayWrite,
    Debts,
    FeatureOff,
    HeldReason,
    Lease,
    LeaseLost,
    Mark,
    ParentListing,
    PendingThread,
    Position,
    ProviderKind,
    SourceWork,
    Work,
    WorkUpdate,
    WrongDay,
    debts,
)
from daimon.data.engine.flush import record_id
from daimon.data.store import (
    delete_records,
    replace_record,
    stored_record,
    write_record,
)
from pydantic import BaseModel, ConfigDict, TypeAdapter
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log = structlog.get_logger(__name__)

#: Demo chat's workspace row, as the store's view of main's features shows it: read in the
#: statement that takes the lease, fences a write or draws a token.
_DEMO_CHAT_ROWS = (
    "(SELECT coalesce(json_agg(json_build_object('key', f.key, 'value', f.value, "
    "'locked', f.locked)), '[]'::json)::text FROM data.ws_feature_values f "
    f"WHERE f.key = '{DEMO_CHAT}' AND f.tier = 'workspace')"
)
_TAKE = (
    "UPDATE data.source_work SET lease_epoch = lease_epoch + 1, lease_holder = :h, "
    "lease_until = now() + make_interval(secs => :f) WHERE source_id = :s "
    f"AND (lease_until IS NULL OR lease_until < now()) RETURNING lease_epoch, {_DEMO_CHAT_ROWS}"
)
_FENCE = (
    "UPDATE data.source_work SET lease_until = now() + make_interval(secs => :f) "
    f"WHERE source_id = :s AND lease_epoch = :e RETURNING {_DEMO_CHAT_ROWS}"
)
_DRAW = f"SELECT b.wait, b.why, {_DEMO_CHAT_ROWS} FROM ({TAKE_SQL}) AS b"
_RELEASE = (
    "UPDATE data.source_work SET lease_holder = NULL, lease_until = NULL, continue_at = :c "
    "WHERE source_id = :s AND lease_epoch = :e"
)
#: The work row held for the publication, with Demo chat read in the same statement.
_HOLD_FOR_PUBLISH = (
    f"SELECT {_DEMO_CHAT_ROWS} FROM data.source_work WHERE source_id = :s FOR UPDATE"
)
_LOCK_WORK = text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE")
_PUBLISH = (
    "UPDATE data.sources SET publication = 'published' WHERE id = :s "
    "AND publication IN ('started', 'shadow')"
)


class _DemoChatRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    key: str
    value: str
    locked: bool


_DEMO_CHAT_JSON: TypeAdapter[list[_DemoChatRow]] = TypeAdapter(list[_DemoChatRow])


def demo_chat_on(settings: Settings, tenant: TenantId, rows_json: str) -> bool:
    """Demo chat in the workspace, from its row as `_DEMO_CHAT_ROWS` reads it and the
    deployment's settings, by main's own rule (`resolve_narrow`)."""
    rows = [
        NarrowFeatureRow(r.key, r.value, r.locked) for r in _DEMO_CHAT_JSON.validate_json(rows_json)
    ]
    place = FeaturePlace(tenant, "discord")
    return resolve_narrow(FEATURES[DEMO_CHAT], settings, place, rows).on


def day_id(source: SourceId, room: RoomKey, day: date) -> RecordId:
    """The record id of a room's day: a re-read of the day finds it again. A day's record
    carries `room`, `day` (ISO) and `channel` in its payload: the store finds a room's stored
    days by them."""
    return record_id(source, f"{room}@{day.isoformat()}")


class _Epoch(BaseModel):
    model_config = ConfigDict(frozen=True)

    lease_epoch: int
    features: str


class _WorkRow(SourceWork):
    kind: ProviderKind
    connection: str
    excluded: list[str]


class _Day(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId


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
_MARKS = (
    "SELECT channel_id, day, kind, seq, walk_seq, walked_through, refused_at "
    "FROM data.day_marks WHERE source_id = :s ORDER BY seq"
)
_PENDING = (
    "SELECT thread_id, parent_id, name, archived_at, head FROM data.pending_threads "
    "WHERE source_id = :s ORDER BY thread_id"
)
_POSITIONS = (
    "SELECT room_key, channel_id, committed_day, scanned_head FROM data.copy_positions "
    "WHERE source_id = :s"
)
_LISTINGS = (
    "SELECT parent_id, name, full_listed, listed_through, due, held_reason, held_since "
    "FROM data.parent_listings WHERE source_id = :s ORDER BY parent_id"
)
_DAYS_AFTER = (
    "SELECT id FROM data.records WHERE source_id = :s AND payload->>'room' = :k "
    "AND payload->>'day' > :d"
)
_NEXT_STORED_DAY = (
    "SELECT min(CAST(payload->>'day' AS date)) AS day FROM data.records "
    "WHERE source_id = :s AND payload->>'channel' = :c "
    "AND (CAST(:a AS date) IS NULL OR CAST(payload->>'day' AS date) > CAST(:a AS date))"
)
_CONSUME_READ = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :d "
    "AND kind IN ('edit', 'delete') AND seq < :q"
)
_CONSUME = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c "
    "AND (CAST(:d AS date) IS NULL OR day = CAST(:d AS date)) AND kind = ANY(:k) AND seq < :q"
)
_POSITION = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, "
    "committed_day, scanned_head) VALUES (:s, :t, :k, :c, :d, :h) "
    "ON CONFLICT (source_id, room_key) DO UPDATE SET committed_day = "
    "GREATEST(data.copy_positions.committed_day, excluded.committed_day), "
    "scanned_head = coalesce(excluded.scanned_head, data.copy_positions.scanned_head)"
)
_THREAD_DONE = "DELETE FROM data.pending_threads WHERE source_id = :s AND thread_id = :i"
_WALKED = (
    "UPDATE data.day_marks SET walked_through = :d WHERE source_id = :s AND channel_id = :c "
    "AND kind = :k AND day = :n"
)
_REWALKED = "UPDATE data.source_work SET rewalk_room = :k, rewalk_day = :d WHERE source_id = :s"
_WALK_RESTART = (
    "UPDATE data.day_marks SET walk_seq = nextval('data.change_seq'), walked_through = NULL "
    "WHERE source_id = :s AND channel_id = :c AND kind = :k AND day = :n"
)
_WALK_END = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :n "
    "AND kind = ANY(:k) AND seq < :q RETURNING kind"
)
_REFUSED_MARK = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind, refused_at) "
    "VALUES (:s, :t, :c, :d, :k, now()) ON CONFLICT (source_id, channel_id, kind, day) "
    "DO UPDATE SET refused_at = now()"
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
    "held_reason = NULL, held_since = NULL WHERE source_id = :s AND parent_id = :p"
)
_HOLD_PARENT = (
    "UPDATE data.parent_listings SET held_reason = :r, held_since = coalesce(held_since, now()) "
    "WHERE source_id = :s AND parent_id = :p"
)
_ADD_PENDING = (
    "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name, "
    "archived_at, head) SELECT :s, :t, i, p, n, a, h FROM unnest(CAST(:i AS text[]), "
    "CAST(:p AS text[]), CAST(:n AS text[]), CAST(:a AS timestamptz[]), CAST(:h AS text[])) "
    "AS f(i, p, n, a, h) ON CONFLICT (source_id, thread_id) DO UPDATE SET "
    "head = excluded.head, archived_at = excluded.archived_at, name = excluded.name"
)
#: The schedule's columns `finish` may set, each by its own name.
_FINISH: Mapping[str, str] = {
    name: f"{name} = :{name}"
    for name in (
        "first_copy",
        "new_due_at",
        "rewalk_due_at",
        "rewalk_since",
        "rewalk_room",
        "rewalk_day",
    )
}
_ROOM_DAYS = (
    "SELECT id FROM data.records WHERE source_id = :s "
    "AND (payload->>'channel' = :c OR starts_with(payload->>'room', :u))"
)
_ROOM_POSITIONS = (
    "DELETE FROM data.copy_positions WHERE source_id = :s "
    "AND (channel_id = :c OR starts_with(room_key, :u)) RETURNING channel_id"
)
_ROOM_PENDING = (
    "DELETE FROM data.pending_threads WHERE source_id = :s AND (thread_id = :c OR parent_id = :c)"
)
_ROOM_MARKS = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = ANY(:c) "
    "AND (CAST(:q AS bigint) IS NULL OR seq < CAST(:q AS bigint))"
)
_ROOM_LISTING = "DELETE FROM data.parent_listings WHERE source_id = :s AND parent_id = :c"


class _Channel(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: str


async def _delete_days(conn: AsyncConnection, tenant: TenantId, ids: Sequence[RecordId]) -> int:
    """The one physical delete of stored days: every path that removes a day comes here."""
    if not ids:
        return 0
    return await delete_records(conn, tenant, ids)


async def delete_room_rows(
    conn: AsyncConnection,
    tenant: TenantId,
    source: SourceId,
    channel_id: str,
    room: RoomKey,
    *,
    seq: int | None = None,
) -> int:
    """A room gone, in the caller's transaction, which must hold the source's work row (a
    fenced write, or one that raises the lease's number): its days and its threads' days, its
    and its threads' positions, its pending threads, its and its threads' marks (only those
    older than `seq` when given) and its listing row. Returns the days deleted."""
    args = {"s": source, "c": channel_id, "u": f"{room}/"}
    days = await all_rows(conn, _Day, _ROOM_DAYS, args)
    deleted = await _delete_days(conn, tenant, [d.id for d in days])
    threads = await all_rows(conn, _Channel, _ROOM_POSITIONS, args)
    await conn.execute(text(_ROOM_PENDING), args)
    channels = sorted({channel_id, *(t.channel_id for t in threads)})
    await conn.execute(text(_ROOM_MARKS), {"s": source, "c": channels, "q": seq})
    await conn.execute(text(_ROOM_LISTING), args)
    return deleted


async def publish(conn: AsyncConnection, source: SourceId, *, now: datetime | None) -> Debts | None:
    """The publication boundary, in the caller's read committed transaction, its workspace
    named: the work row FOR UPDATE first, so every writer of a debt that holds it (a run's
    fenced write, the chat process's marks FOR KEY SHARE) has committed and is read below, or
    waits for this commit. Then the first copy must be complete and nothing owed, a daily
    re-check due by `now` and not started counted. Publishes and returns None, or writes
    nothing and returns what is owed (`CopyDebt.tla`: PubCheck, PubCommit)."""
    await conn.execute(_LOCK_WORK, {"s": source})
    owed = await debts(conn, source, now=now)
    if owed.first_copy is not False or not owed.none():
        return owed
    await conn.execute(text(_PUBLISH), {"s": source})
    return None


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
    async def _begin(self, tenant: TenantId) -> AsyncIterator[AsyncConnection]:
        """A transaction in the source's workspace, bounded to what the run has left."""
        async with self.engine.begin() as conn:
            await scope(conn, tenant)
            if self.deadline is not None:
                ms = self.deadline.statement_ms()
                await conn.execute(text(f"SET LOCAL statement_timeout = {ms}"))
            yield conn

    @asynccontextmanager
    async def _fenced(self, lease: Lease) -> AsyncIterator[AsyncConnection]:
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
            got = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        assert isinstance(got, datetime)
        return got

    async def due(self) -> tuple[tuple[TenantId, SourceId], ...]:
        """Every source with work due and a free lease, across workspaces: ids only."""
        async with self.engine.begin() as conn:
            rows = await conn.execute(
                text("SELECT tenant_id, source_id FROM data.due_sources(CAST(:n AS timestamptz))"),
                {"n": None if self.now is None else self.now()},
            )
            return tuple((TenantId(t), SourceId(s)) for t, s in rows.tuples().all())

    async def take(self, tenant: TenantId, source: SourceId, holder: str) -> Lease | None:
        """Take the source's lease, only while it is free and Demo chat is on in its
        workspace; None otherwise, with nothing written."""
        args = {"h": holder, "f": self.lease_for.total_seconds(), "s": source}
        try:
            async with self._begin(tenant) as conn:
                row = (await conn.execute(text(_TAKE), args)).tuples().first()
                if row is None:
                    return None
                epoch, rows_json = row
                if not self._on(tenant, str(rows_json)):
                    raise FeatureOff(f"Demo chat is off in workspace {tenant}")
        except FeatureOff:
            return None
        return Lease(tenant, source, int(epoch), holder)

    async def fence(self, conn: AsyncConnection, lease: Lease) -> None:
        """The first statement of every write: the lease's number must still be this run's and
        Demo chat on; it renews the lease. Raises `LeaseLost` or `FeatureOff`, so the caller's
        transaction rolls back."""
        await scope(conn, lease.tenant)
        if self.deadline is not None:
            ms = self.deadline.statement_ms()
            await conn.execute(text(f"SET LOCAL statement_timeout = {ms}"))
        args = {"f": self.lease_for.total_seconds(), "s": lease.source, "e": lease.epoch}
        rows_json = (await conn.execute(text(_FENCE), args)).scalar()
        if rows_json is None:
            raise LeaseLost(f"source {lease.source}: lease {lease.epoch} is no longer current")
        if not self._on(lease.tenant, str(rows_json)):
            raise FeatureOff(f"Demo chat is off in workspace {lease.tenant}")

    async def draw(
        self, tenant: TenantId, bot: BotId, draw: DrawClass, *, route: str | None
    ) -> Draw:
        """One request's token from the bot's budget, with Demo chat read in the same
        statement: off raises `FeatureOff` and the token goes back."""
        async with self._begin(tenant) as conn:
            row = (await conn.execute(text(_DRAW), take_params(bot, draw, route=route))).one()
            wait, why, rows_json = row
            if not self._on(tenant, str(rows_json)):
                raise FeatureOff(f"Demo chat is off in workspace {tenant}")
            return parse_draw(float(wait), str(why))

    async def renew(self, lease: Lease) -> None:
        """Keep the lease through a long unit: a fenced write of nothing."""
        async with self._fenced(lease):
            pass

    async def next_seq(self) -> int:
        """A change number, taken before a read's first page."""
        async with self.engine.connect() as conn:
            got = (await conn.execute(text("SELECT nextval('data.change_seq')"))).scalar_one()
        return int(got)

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

    async def publish(self, tenant: TenantId, source: SourceId) -> Debts | None:
        """The boundary (`publish`), with Demo chat read in the statement that holds the work
        row: None published (or already); else nothing written and what is owed. Off raises
        `FeatureOff`."""
        async with self._begin(tenant) as conn:
            rows_json = (await conn.execute(text(_HOLD_FOR_PUBLISH), {"s": source})).scalar()
            if rows_json is None:
                return await self.debts(conn, source)
            if not self._on(tenant, str(rows_json)):
                raise FeatureOff(f"Demo chat is off in workspace {tenant}")
            return await publish(conn, source, now=None if self.now is None else self.now())

    async def work(self, lease: Lease) -> Work:
        """Everything the run reads of its source, in one transaction."""
        args = {"s": lease.source}
        async with self._begin(lease.tenant) as conn:
            row = await first_row(conn, _WorkRow, _WORK, args)
            marks = await all_rows(conn, Mark, _MARKS, args)
            pending = await all_rows(conn, PendingThread, _PENDING, args)
            positions = await all_rows(conn, Position, _POSITIONS, args)
            parents = await all_rows(conn, ParentListing, _LISTINGS, args)
        if row is None:
            raise LeaseLost(f"source {lease.source} has no work row")
        return Work(
            kind=row.kind,
            connection=row.connection,
            source=SourceWork.model_validate(row, from_attributes=True),
            marks=tuple(marks),
            pending=tuple(pending),
            positions={p.room_key: p for p in positions},
            excluded=frozenset(row.excluded),
            parents={p.parent_id: p for p in parents},
        )

    async def commit_day(self, lease: Lease, write: DayWrite) -> None:
        """One day, in one fenced transaction: the day written (or deleted when it holds
        nothing now; nothing written when Discord refused it, its mark kept with when), stored
        days in `empty_between` deleted, the day's edit and delete marks older than its read
        deleted, and on the room's last day the stored days after it deleted; then the scan's
        position and finished thread, the walk's `walked_through` or the re-check's position.
        A head comes only with the room's last day (`CopyLease.tla`, EarlyHead).
        """
        if write.head is not None and not write.last:
            raise WrongDay(f"{write.room} {write.day}: a head comes only with the last day")
        tenant, source = lease.tenant, lease.source
        async with self._fenced(lease) as conn:
            if write.refused:
                await self._mark_refused(conn, lease, write.channel_id, write.day, "edit")
            elif not write.position_only:
                await self._put_day(conn, lease, write)
                if write.empty_between is not None:
                    lo, hi = write.empty_between
                    gone = [
                        day_id(source, write.room, lo + timedelta(days=i))
                        for i in range((hi - lo).days)
                    ]
                    await _delete_days(conn, tenant, gone)
                args = {"s": source, "c": write.channel_id, "d": write.day, "q": write.read_seq}
                await conn.execute(text(_CONSUME_READ), args)
            if write.last and not write.position_only:
                args = {"s": source, "k": write.room, "d": write.day.isoformat()}
                after = await all_rows(conn, _Day, _DAYS_AFTER, args)
                await _delete_days(conn, tenant, [d.id for d in after])
            await self._move(conn, lease, write)

    async def _put_day(self, conn: AsyncConnection, lease: Lease, write: DayWrite) -> None:
        """The day as read now: written, replaced, left alone when unchanged, or deleted."""
        rid = day_id(lease.source, write.room, write.day)
        record = write.record
        if record is None:
            await _delete_days(conn, lease.tenant, [rid])
            return
        names = (
            record.payload.get("room"),
            record.payload.get("day"),
            record.payload.get("channel"),
        )
        if (record.id, record.tenant_id, record.source_id) != (rid, lease.tenant, lease.source) or (
            names != (write.room, write.day.isoformat(), write.channel_id)
        ):
            raise WrongDay(f"the record of {write.room} {write.day} is not the day's own")
        have = await stored_record(conn, lease.tenant, rid)
        if have is None:
            await write_record(conn, record)
        elif not have.unchanged(record):
            await replace_record(conn, record)

    async def _move(self, conn: AsyncConnection, lease: Lease, write: DayWrite) -> None:
        """The positions a day's write moves, in its transaction."""
        source = lease.source
        if write.unit == "scan":
            args = {
                "s": source,
                "t": lease.tenant,
                "k": write.room,
                "c": write.channel_id,
                "d": None if write.position_only else write.day,
                "h": write.head,
            }
            await conn.execute(text(_POSITION), args)
            if write.thread_done is not None:
                await conn.execute(text(_THREAD_DONE), {"s": source, "i": write.thread_done})
        if write.walk is not None:
            args = {"s": source, "c": write.channel_id, "k": write.walk, "d": write.day}
            await conn.execute(text(_WALKED), {**args, "n": NO_DAY})
        if write.rewalk is not None:
            room, day = write.rewalk
            await conn.execute(text(_REWALKED), {"s": source, "k": room, "d": day})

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
        fields = update.fields()
        if not fields:
            return
        sets = ", ".join(_FINISH[name] for name in fields)
        async with self._fenced(lease) as conn:
            await conn.execute(
                text(f"UPDATE data.source_work SET {sets} WHERE source_id = :s"),
                {**fields, "s": lease.source},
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

    async def hold_parent(self, lease: Lease, parent_id: str, reason: HeldReason) -> None:
        """A parent's listing is still owed, and why; when it was first held stays."""
        args = {"s": lease.source, "p": parent_id, "r": reason}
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
            await self._mark_refused(conn, lease, channel_id, day, kind)

    async def _mark_refused(
        self, conn: AsyncConnection, lease: Lease, channel_id: str, day: date, kind: MarkKind
    ) -> None:
        args = {"s": lease.source, "t": lease.tenant, "c": channel_id, "d": day, "k": kind}
        await conn.execute(text(_REFUSED_MARK), args)
