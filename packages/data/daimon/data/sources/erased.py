"""Erased accounts: the copy worker takes each one's name out of the workspace's copied days.

When a person erases their account, main's purge records a request in `data.erasures` for each
workspace with a copy where the account had a Discord identity
(`daimon.core.data_store.erasure`). Until the request is taken, the copy renders the person as
"name removed" (`daimon.data.store.gate`). `ERASED` is the copy worker's side task that takes
the requests (`take_erasures`), each in turn: the scrub (`scrub_person`, the one way a name
leaves the copy), then, in one transaction, "an erased account" in place of the person as the
maker of their changes in the change journal (`forget_maker`) and the request deleted. The
person's key then stays only in the workspace's tombstones. A request taken again after a
stop or a failure does each step again and changes nothing more. A refused scrub keeps its
request with the reason and is tried again after `RETRY`; `ErasedPart` says what waits. No
status line or log names the person.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, Literal

import structlog
from daimon.core.audience import scope
from daimon.core.changes import forget_maker
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import TenantId
from daimon.data.service import SideContext, SideTask
from daimon.data.sources import words
from daimon.data.sources.batches import BatchStopped
from daimon.data.sources.scrub import ScrubBusy, ScrubRefused, scrub_person
from daimon.data.status import Context, Line, Slot
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

#: Seconds between the side task's looks for requests.
POLL: Final = 60.0
#: Seconds before a refused request is tried again.
RETRY: Final = 600.0

type Refusal = Literal["old_copy", "busy", "stopped"]
"""Why a scrub wrote nothing or stopped: days stored before who a day names was kept, sources
that kept starting, or batches Postgres kept aborting (`data.erasures.refused`)."""

_DUE = "SELECT d AS tenant_id FROM data.erasures_due() AS d"
_WAITING = (
    "SELECT person_key FROM data.erasures WHERE tenant_id = :t AND try_at <= now() "
    "ORDER BY requested_at, person_key"
)
_REFUSED = text(
    "UPDATE data.erasures SET refused = :r, try_at = now() + make_interval(secs => :after) "
    "WHERE tenant_id = :t AND person_key = :k"
)
_DONE = text("DELETE FROM data.erasures WHERE tenant_id = :t AND person_key = :k")
_COUNTS = (
    "SELECT count(*) FILTER (WHERE refused IS DISTINCT FROM 'old_copy') AS waiting, "
    "count(*) FILTER (WHERE refused = 'old_copy') AS old_copy "
    "FROM data.erasures WHERE tenant_id = :t"
)


async def take_erasures(store: AsyncEngine, stop: asyncio.Event | None = None) -> int:
    """Take every request that is due, workspace by workspace, until ``stop`` is set; how many
    were finished."""
    async with store.begin() as conn:
        workspaces = await all_rows(conn, _Due, _DUE, {})
    finished = 0
    for due in workspaces:
        tenant = due.tenant_id
        async with store.begin() as conn:
            await scope(conn, tenant)
            waiting = await all_rows(conn, _Waiting, _WAITING, {"t": tenant})
        for request in waiting:
            if stop is not None and stop.is_set():
                return finished
            if await _take(store, tenant, request.person_key):
                finished += 1
    return finished


async def _take(store: AsyncEngine, tenant: TenantId, key: str) -> bool:
    """One request: the scrub, then the journal and the request's end together; whether it
    finished."""
    try:
        await scrub_person(store, tenant, key)
    except ScrubRefused:
        return await _refused(store, tenant, key, "old_copy")
    except ScrubBusy:
        return await _refused(store, tenant, key, "busy")
    except BatchStopped:
        return await _refused(store, tenant, key, "stopped")
    async with store.begin() as conn:
        await forget_maker(conn, tenant, key)
        await conn.execute(_DONE, {"t": tenant, "k": key})
    log.info("data.erasure.done", tenant=str(tenant))
    return True


async def _refused(store: AsyncEngine, tenant: TenantId, key: str, why: Refusal) -> bool:
    async with store.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(_REFUSED, {"t": tenant, "k": key, "r": why, "after": RETRY})
    log.warning("data.erasure.refused", tenant=str(tenant), reason=why)
    return False


async def _run(ctx: SideContext) -> None:
    while not ctx.stop.is_set():
        await take_erasures(ctx.engine, ctx.stop)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ctx.stop.wait(), timeout=POLL)


#: The copy worker's side task for erased accounts, on its event loop: a stop cancels a scrub
#: in flight, whose batch rolls back, and the request is taken again at the next start.
ERASED: Final = SideTask("erased_accounts", _run)


class _Due(BaseModel):
    model_config = ConfigDict(frozen=True)

    tenant_id: TenantId


class _Waiting(BaseModel):
    model_config = ConfigDict(frozen=True)

    person_key: str


class _Counts(BaseModel):
    model_config = ConfigDict(frozen=True)

    waiting: int
    old_copy: int


@dataclass(frozen=True, slots=True)
class ErasedPart:
    """Erased accounts whose names wait to be taken out of the copied days
    (`erasure.waiting`), and those the scrub refuses until the copy is made again
    (`erasure.old_copy`, a problem): counts only."""

    slot: Slot = "erasure"

    async def lines(self, at: Context) -> Sequence[Line]:
        counts = await first_row(at.conn, _Counts, _COUNTS, {"t": at.tenant})
        out: list[Line] = []
        if counts is not None and counts.waiting:
            out.append(Line("erasure.waiting", "waiting", words.erasures_waiting(counts.waiting)))
        if counts is not None and counts.old_copy:
            line = words.erasures_old_copy(at.guild, counts.old_copy)
            out.append(Line("erasure.old_copy", "problem", line))
        return out
