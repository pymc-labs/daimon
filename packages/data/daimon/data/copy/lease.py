"""The copy's numbered lease, the fence every write of a run starts with, and the stamp of
the unit a write ends.

A worker takes a source's lease (`take`): the lease's number rises, only with Server history on in
the source's workspace. Every write of the run then starts with `fence`, one statement that
checks the number is still the run's, renews the lease and reads Server history again, in the
write's own short transaction: no row is `LeaseLost`, off is `FeatureOff`, and either rolls the
write back. So a second worker, a slow one and a dead one are one case: a run that lost its
lease commits nothing (`formal/data_copy/CopyLease.tla`, `LostLeaseCommitsNothing`). The
lease's times are the database's, read when the statement runs (`clock_timestamp()`, not the
transaction's start, which may be before a wait for the row), so workers whose clocks disagree
agree on who holds it.

The fence's UPDATE also holds the source's work row until the write commits, which is how a
run's write of a debt is coordinated with `publish` (`CopyDebt.tla`, `PublishedAtBoundary`).
It changes no key column, so its lock (FOR NO KEY UPDATE) waits for `publish`'s FOR UPDATE and
holds it back, but not the chat process's writer of marks, whose FOR KEY SHARE it does not
block (`daimon.data.marks`). A write that must decide against every mark committed takes the
row FOR UPDATE as well (`review.settle`).
Take and fence then read the source's state in a statement of their own: a source that is not
live (`LIVE`: retired, purging or purged) is never taken, and a write to it is `LeaseLost`. A
retire holds the work row to its commit, and an UPDATE that waited for it re-reads only the row
it updates, so the state is never joined into the lease's UPDATE
(`formal/data_lifecycle/Lifecycle.tla`).

Giving the lease back (`release`) is one row's update that decides whether the source waits
`LEASE` for its next run, so it gets the first unit's floor (`STATEMENT_FLOOR`) however late it
runs, not the little left of the deadline: a run that stops at its budget ends within its budget
plus that floor.

The transaction that writes a unit's outcome also stamps it (`_stamp`): the unit's kind goes to
the back of the line and the kind's position moves past the item. `_fenced` refuses to commit a
write made while a unit runs unless it stamped or names why it does not (`exempt`).

`Leased` holds the store's fields and is the base of each part of `Store`.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Final

import structlog
from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.data_store.failures import log_failure
from daimon.core.data_store.query import first_row
from daimon.core.ids import SourceId, TenantId
from daimon.data.copy.days import Refusal, mark_refused
from daimon.data.copy.deadline import Deadline
from daimon.data.copy.state import (
    LEASE,
    LIVE,
    SWEEP_GAP,
    Deadlocked,
    FeatureOff,
    Lease,
    LeaseLost,
    NotStarted,
    Serving,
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
_NOW = "SELECT clock_timestamp() AS at"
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


class _At(_Row):
    at: datetime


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


@dataclass
class Leased:
    """The copy's tables for one deployment, under a run's lease. Each run's lease is passed to
    every write; the store keeps the leases it took and has not given back (`holding`), for a
    worker that stops in the middle of a run. `now` is the schedule's clock (`continue_at`, the
    due times) and is the database's unless a test injects one; the lease's times are always
    the database's. `deadline` is the running run's, which bounds every transaction."""

    engine: AsyncEngine
    settings: Settings
    now: Callable[[], datetime] | None = None
    lease_for: timedelta = LEASE
    deadline: Deadline | None = None
    serving: Serving | None = None
    """The unit the running run is doing (`Serving`)."""
    held_this_run: set[str] = field(default_factory=set[str])
    """Channels this run asks nothing more about: one with a mark paused for an operator when
    the run began (`NextWork.paused_rooms`), one whose write was aborted twice (`Deadlocked`),
    and one refused when a whole-room delete's walk ended (`walk_end`). Each is skipped like a
    refused channel and, as a parent, not listed or checked again."""
    progress: int = 0
    """Stamped outcomes committed by this store: a run that adds none made no progress."""
    holding: dict[SourceId, Lease] = field(default_factory=dict[SourceId, Lease])
    """The leases taken and not yet given back."""

    @asynccontextmanager
    async def _begin(
        self, tenant: TenantId, *, floored: bool = False
    ) -> AsyncGenerator[AsyncConnection]:
        """A transaction in the source's workspace, bounded to what the run has left; when
        `floored`, at least the run's floor however late (`Deadline.statement_ms`)."""
        async with self.engine.begin() as conn:
            await scope(conn, tenant)
            if self.deadline is not None:
                ms = self.deadline.statement_ms(floored=floored)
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

    async def take(self, tenant: TenantId, source: SourceId, holder: str) -> Lease | None:
        """Take the source's lease, only while it is free, the source live and Server history on in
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
                    raise FeatureOff(f"Server history is off in workspace {tenant}")
                # Kept before the commit: a take cancelled once it has committed still holds
                # the lease, and a stopping worker gives it back (one never committed is a
                # release that changes nothing).
                lease = self.holding[source] = Lease(tenant, source, row.lease_epoch, holder)
        except (NotStarted, FeatureOff):
            return None
        return lease

    async def fence(self, conn: AsyncConnection, lease: Lease) -> None:
        """The first statement of every write: the lease's number must still be this run's, the
        source live and Server history on; it renews the lease. Raises `LeaseLost` or `FeatureOff`,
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
            raise FeatureOff(f"Server history is off in workspace {lease.tenant}")

    async def renew(self, lease: Lease) -> None:
        """Keep the lease through a long unit: a fenced write of nothing."""
        async with self._fenced(lease, exempt="the lease kept through a unit"):
            pass

    async def release(
        self, lease: Lease, *, continue_at: datetime | None = None, wait: bool = False
    ) -> bool:
        """Give the lease back, and when to continue; `wait`: that time is Discord's or the
        budget's, which a fresh mark does not cut short (`data.due_sources`). The run's end is
        stamped with the database's clock: the source waits behind those whose last run ended
        earlier (`run_ended_at`). Given the run's floor however late: when it still cannot
        run, the lease lapses at its own time and the next take continues. Whether the lease is
        no longer this run's: given back now, or already taken over."""
        args = {"c": continue_at, "w": wait, "s": lease.source, "e": lease.epoch}
        try:
            async with self._begin(lease.tenant, floored=True) as conn:
                await conn.execute(text(_RELEASE), args)
        except DBAPIError as err:
            log_failure(
                log, "data.copy.release_failed", err, level="warning", source=str(lease.source)
            )
            return False
        if self.holding.get(lease.source) == lease:
            del self.holding[lease.source]
        return True
