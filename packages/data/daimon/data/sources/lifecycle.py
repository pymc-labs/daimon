"""Retire, resume and purge a server's source: what `daimon sources retire | resume | purge` do
and print (`formal/data_lifecycle/Lifecycle.tla`).

Each command takes the source's work row FOR UPDATE first, as `publish` and every fenced write
of a run do, and reads the source's state only once it holds the row, so a command and a copy
run never interleave. Retire makes the source unreadable and stops its copying: it is no longer
live (`LIVE`), which `Store.take` and `Store.fence` check, and the lease's number moves, so a
run holding the lease commits nothing more. Resume makes a retired source `started` again and
copies it from the start (`reset_progress`), since nothing marked what changed while it was
retired; nobody reads it until it is published again. Purge deletes a retired source's copy for
good: confirmed with the lifecycle number the operator was shown, it writes `purging`, deletes
the stored days in batches, each its own transaction, and ends in `_finish`. A purge that stops
part way is continued by running it again; nothing leaves `purging` or `purged`. Retire, resume
and the start of a purge each raise the lifecycle number.

None of them reads Demo chat: they only reduce what is stored or readable.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Final

from daimon.core.audience import scope
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.errors import DaimonError
from daimon.core.ids import RecordId, SourceId, TenantId
from daimon.data.copy import LIVE, LOCK_WORK, remove_days, reset_progress
from daimon.data.sources import words
from daimon.data.sources.batches import BatchStopped, deadlock_retried
from daimon.data.sources.status import find_source
from daimon.data.store import Publication
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

type Hook = Callable[[str], Awaitable[None]]
"""Called at a named point: "retire:locked" (the work row held, nothing written), "resume:told"
(the operator told, nothing written), "purge:begun" and "purge:batch". Tests hold or kill a
command there."""
type Say = Callable[[str], None]
"""Prints a line while the command runs."""

#: The publications `resume` moves a source from.
RESUMES_FROM: Final[tuple[Publication, ...]] = ("retired",)
#: How many stored days a purge deletes in one transaction.
BATCH: Final = 100

_STATE = "SELECT publication, lifecycle_gen FROM data.sources WHERE id = :s"
_MOVE = (
    "UPDATE data.sources SET publication = :to, lifecycle_gen = lifecycle_gen + 1 "
    "WHERE id = :s AND publication = ANY(:from)"
)
_LEASE_MOVES = (
    "UPDATE data.source_work SET lease_epoch = lease_epoch + 1, lease_holder = NULL, "
    "lease_until = NULL WHERE source_id = :s"
)
_DAYS = "SELECT count(*) AS days FROM data.records WHERE source_id = :s"
#: A purge begins only from the state and the number the operator was shown.
_BEGIN_PURGE = (
    "UPDATE data.sources SET publication = 'purging', lifecycle_gen = lifecycle_gen + 1 "
    "WHERE id = :s AND publication = 'retired' AND lifecycle_gen = :g"
)
#: A batch of stored days, locked in id order as every writer of days locks them.
_BATCH = "SELECT id FROM data.records WHERE source_id = :s ORDER BY id LIMIT :n FOR UPDATE"
#: Every other table that holds rows of a source, emptied by `_finish`; the work row last.
_SOURCE_TABLES: Final = (
    "review_approvals",
    "review_candidates",
    "day_marks",
    "pending_threads",
    "parent_listings",
    "copy_positions",
    "access_exprs",
    "runs",
    "sync_state",
    "source_work",
)
_PURGED = "UPDATE data.sources SET publication = 'purged' WHERE id = :s AND publication = 'purging'"


class _State(BaseModel):
    model_config = ConfigDict(frozen=True)

    publication: Publication
    lifecycle_gen: int


class _Stored(BaseModel):
    model_config = ConfigDict(frozen=True)

    days: int


class _Day(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId


class PurgeStopped(DaimonError):
    """Postgres kept aborting one of the purge's batches as a deadlock: the source stays
    `purging`, every batch before it deleted, and running the purge again continues it. The
    message is the line the operator reads."""


async def _no_hook(point: str) -> None:
    del point


async def _held(conn: AsyncConnection, source: SourceId) -> _State:
    """The work row FOR UPDATE, then the source's state, read under it."""
    await conn.execute(LOCK_WORK, {"s": source})
    state = await first_row(conn, _State, _STATE, {"s": source})
    if state is None:
        raise LookupError(f"source {source} is gone")
    return state


async def _move(
    conn: AsyncConnection, source: SourceId, to: Publication, *, only_from: tuple[Publication, ...]
) -> bool:
    """Move the source to `to` and raise its lifecycle number, if it is in `only_from`."""
    done = await conn.execute(text(_MOVE), {"s": source, "to": to, "from": list(only_from)})
    return done.rowcount == 1


async def retire(
    store: AsyncEngine, tenant: TenantId, guild: str, *, hook: Hook = _no_hook
) -> list[str]:
    """Stop the server's source: nobody reads it, no run takes it, and a run that holds its
    lease commits nothing more."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    async with store.begin() as conn:
        await scope(conn, tenant)
        state = await _held(conn, found.id)
        await hook("retire:locked")
        if not await _move(conn, found.id, "retired", only_from=LIVE):
            return words.unchanged(guild, state.publication)
        await conn.execute(text(_LEASE_MOVES), {"s": found.id})
    return words.retired(guild)


async def resume(
    store: AsyncEngine, tenant: TenantId, guild: str, *, say: Say, hook: Hook = _no_hook
) -> list[str]:
    """Copy a retired source again from the start, unreadable until it is published. `say`
    tells the operator what it will cost before anything changes."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    async with store.begin() as conn:
        await scope(conn, tenant)
        state = await _held(conn, found.id)
        if state.publication not in RESUMES_FROM:
            if state.publication in ("purging", "purged"):
                return words.cannot_resume(guild)
            return words.nothing_to_resume(guild, state.publication)
        say(words.resume_will(guild))
        await hook("resume:told")
        await _move(conn, found.id, "started", only_from=RESUMES_FROM)
        await reset_progress(conn, found.id)
    return words.resumed(guild)


async def purge(
    store: AsyncEngine,
    tenant: TenantId,
    guild: str,
    *,
    say: Say,
    confirm: int | None = None,
    hook: Hook = _no_hook,
) -> list[str]:
    """Delete a retired source's copy for good. Without `confirm` it says what it would delete
    and the number to confirm with; with the number it was shown it begins. A purge begun is
    continued by running it again, with or without the number."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    async with store.begin() as conn:
        await scope(conn, tenant)
        state = await _held(conn, found.id)
        match state.publication:
            case "purged":
                return words.already_purged(guild)
            case "purging":
                say(words.purge_continues(guild))
            case "retired" if confirm is None:
                stored = await first_row(conn, _Stored, _DAYS, {"s": found.id})
                days = 0 if stored is None else stored.days
                return words.purge_asks(guild, days, state.lifecycle_gen)
            case "retired":
                begun = await conn.execute(text(_BEGIN_PURGE), {"s": found.id, "g": confirm})
                if begun.rowcount == 0:
                    return words.changed(guild, "purge")
            case _:
                return words.retire_first(guild, state.publication)
    await hook("purge:begun")
    try:
        removed = await _purge_batches(store, tenant, found.id, hook)
    except BatchStopped as stopped:
        raise PurgeStopped(words.purge_stopped(guild)) from stopped
    return words.purged(guild, removed)


async def _purge_batches(store: AsyncEngine, tenant: TenantId, source: SourceId, hook: Hook) -> int:
    """The purge's batches of days, then its last step; how many days were deleted. Each is
    one transaction, tried again when Postgres aborts it as a deadlock (`deadlock_retried`)."""

    async def batch() -> int | None:
        async with store.begin() as conn:
            await scope(conn, tenant)
            days = await all_rows(conn, _Day, _BATCH, {"s": source, "n": BATCH})
            if not days:
                return None
            return await remove_days(conn, tenant, source, [d.id for d in days], approved=False)

    async def finish() -> None:
        async with store.begin() as conn:
            await _finish(conn, tenant, source)

    removed = 0
    while (deleted := await deadlock_retried(batch)) is not None:
        removed += deleted
        await hook("purge:batch")
    await deadlock_retried(finish)
    return removed


async def _finish(conn: AsyncConnection, tenant: TenantId, source: SourceId) -> None:
    """A purge's last step, in one transaction holding the work row from its first statement
    to its commit: every other row of the source goes, then `purged`. The one place that
    empties a source."""
    await scope(conn, tenant)
    await conn.execute(LOCK_WORK, {"s": source})
    for table in _SOURCE_TABLES:
        await conn.execute(text(f"DELETE FROM data.{table} WHERE source_id = :s"), {"s": source})
    await conn.execute(text(_PURGED), {"s": source})
