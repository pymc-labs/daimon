"""Scrub a person's name and account from the copied days: what `daimon sources scrub` does.

A scrub finds the days that name the person by key, in who each day names
(`daimon.data.store.PersonRef`), never by name. Its first transaction holds, in the store's
lock order, the work rows of every source of the workspace (`hold_workspace_work`, retired
ones too), then the scrub gate exclusively (`take_exclusive`), so every day write in flight
has committed and none starts. It then lists the work rows again: a source started since the
first list is not held, and its purge could end while the scrub marks its days, so the scrub
lets everything go and starts over, a few times at most (`ScrubBusy`). With every work row
held, a purge's last step either committed before (its source has no day left to mark) or
waits for the scrub's commit and then deletes its marks. Under the gate it refuses when a
stored day was copied before who a day names was kept, a purge stopped part way included
(`unready`), keeps the person's key for good
(`entomb`) and writes a `delete` mark on every stored day that names them
(`hide_named_days`): from that commit those days cannot be read. Then batches, each its own
transaction, delete those days' words, chunks and vectors (`clear_named`); the command
returns once no stored day names the person. The copy reads each day again and renders the
person as "name removed", under the gate (`daimon.data.connectors.discord.days`); a day
Discord will not give again keeps its mark and stays hidden.

With Demo chat off, nothing copies, so nothing is read again; the command still hides and
deletes what is stored.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final

from daimon.core.db_transient import sqlstate
from daimon.core.errors import DaimonError
from daimon.core.ids import TenantId
from daimon.data.connectors.discord import person_key
from daimon.data.marks import hide_named_days, hold_workspace_work, started_since
from daimon.data.sources import words
from daimon.data.store import Unready, clear_named, entomb, take_exclusive, unready
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

type Hook = Callable[[str], Awaitable[None]]
"""Called at a named point: "scrub:held" (the work rows held), "scrub:gate" (the gate held too,
nothing written), "scrub:restart" (a source started meanwhile; all let go), "scrub:marked"
(the days marked, not committed), "scrub:committed" (the days hidden) and "scrub:batch" (a
batch's words deleted). Tests hold a scrub there."""

#: How many days one batch clears.
BATCH: Final = 50
#: How many times a batch Postgres aborted to break a deadlock is tried again. A copy's write
#: of a day takes its day rows across several statements, so it can meet a batch in the other
#: order; one of the two is aborted, and each tries again.
BATCH_TRIES: Final = 3
_DEADLOCK: Final = "40P01"
#: How many times a scrub starts over when a source was started while it took the work rows.
RESTARTS: Final = 3


class ScrubRefused(DaimonError):
    """Stored days were copied before who a day names was kept: they cannot be found by key,
    so nothing was written. Copying the source again (retire, then resume) rebuilds them;
    finishing a purge that stopped part way deletes them."""

    def __init__(self, sources: list[Unready]) -> None:
        days = sum(s.days for s in sources)
        super().__init__(f"{days} stored days were copied before who they name was kept")
        self.sources: list[Unready] = sources


class ScrubBusy(DaimonError):
    """Each time the scrub took the work rows, another source was started: nothing written."""


@dataclass(frozen=True, slots=True)
class Scrubbed:
    """What a scrub did: the days that named the person, each hidden until the copy reads it
    again, and how many of them had their words deleted by this scrub."""

    named: int
    removed: int


async def _no_hook(point: str) -> None:
    del point


async def _hide(store: AsyncEngine, tenant: TenantId, key: str, restarts: int, hook: Hook) -> int:
    """The first transaction: the work rows, the gate, the work rows again, the old-copy
    check, the tombstone and the marks; how many days it hid."""
    for _ in range(restarts + 1):
        async with store.begin() as conn:
            held = await hold_workspace_work(conn, tenant)
            await hook("scrub:held")
            await take_exclusive(conn, tenant)
            await hook("scrub:gate")
            if await started_since(conn, tenant, held):
                await conn.rollback()
                await hook("scrub:restart")
                continue
            if old := await unready(conn, tenant):
                raise ScrubRefused(old)
            await entomb(conn, tenant, key)
            hidden = await hide_named_days(conn, tenant, key)
            await hook("scrub:marked")
            return hidden
    raise ScrubBusy("sources kept starting while the scrub took their work rows")


async def _clear(store: AsyncEngine, tenant: TenantId, key: str, batch: int, hook: Hook) -> int:
    """Batches until no stored day names the person; how many days' words were deleted."""
    removed = 0
    aborted = 0
    while True:
        try:
            async with store.begin() as conn:
                cleared = await clear_named(conn, tenant, key, batch)
        except DBAPIError as error:
            aborted += 1
            if sqlstate(error) != _DEADLOCK or aborted >= BATCH_TRIES:
                raise
            continue
        if cleared is None:
            return removed
        removed += cleared
        await hook("scrub:batch")


async def scrub_person(
    store: AsyncEngine,
    tenant: TenantId,
    key: str,
    *,
    batch: int = BATCH,
    max_restarts: int = RESTARTS,
    hook: Hook = _no_hook,
) -> Scrubbed:
    """Scrub the person whose key is ``key`` from the workspace's copied days; returns once no
    stored day names them. ``ScrubRefused`` or ``ScrubBusy`` when nothing was written."""
    named = await _hide(store, tenant, key, max_restarts, hook)
    await hook("scrub:committed")
    return Scrubbed(named, await _clear(store, tenant, key, batch, hook))


async def scrub(store: AsyncEngine, tenant: TenantId, guild: str, user: str) -> list[str]:
    """`scrub`'s lines: what it did and what it does not cover, or why it wrote nothing."""
    key = person_key(guild, user)
    try:
        done = await scrub_person(store, tenant, key)
    except ScrubRefused as refused:
        return words.scrub_refused(guild, user, refused.sources)
    except ScrubBusy:
        return words.scrub_busy(guild, user)
    return words.scrubbed(guild, user, done.named, done.removed)
