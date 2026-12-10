"""Erased accounts: the copy worker takes each one's name out of the workspace's copied days.

When a person erases their account, main's purge records a request in `data.erasures` for each
workspace with a copy where the account had a Discord identity
(`daimon.core.data_store.erasure`). Until the request is taken, the copy renders the person as
"name removed" (`daimon.data.store.gate`). `ERASED` is the copy worker's side task that takes
the requests (`take_erasures`), each in turn: the scrub (`scrub_person`, the one way a name
leaves the copy), then, in one transaction, "an erased account" in place of the person as the
maker of their changes in the change journal (`forget_maker`) and the request deleted. Before
it, the worker takes the workspace's erasure lock, which a journal row's write holds shared
(`change_journal_maker`), and lets it go at once: every write that began before the request
was there has committed by then, so the rewrite finds its row, and every later write sees the
request and is written with "an erased account". No write waits longer than the lock takes.
The person's key then stays only in the workspace's tombstones. A request taken again after a
stop or a failure does each step again and changes nothing more. A
refused scrub keeps its request with the reason, and for days copied before who a day names
was kept, the sources that hold them; it is tried again after `RETRY`. `ErasedPart` says what
waits and what to run. No status line or log names the person.

While a request waits, the reader's rule withholds the days it touches
(`daimon.data.store.people.ERASURE_DAYS`), and a read's release refuses what it read when a
request committed after it opened (`daimon.data.store.read`).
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
from daimon.data.store import ERASURE_DAYS, Unready
from pydantic import BaseModel, ConfigDict, RootModel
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
    "UPDATE data.erasures SET refused = :r, blocked = CAST(:b AS jsonb), "
    "try_at = now() + make_interval(secs => :after) WHERE tenant_id = :t AND person_key = :k"
)
#: The lock a journal row's write holds shared (`data.journal_maker`), taken in a transaction
#: of its own and let go at its commit: no journal write waits on the rewrite.
_FENCE = text("SELECT pg_advisory_xact_lock(data.erasure_lock(:t))")
_DONE = text("DELETE FROM data.erasures WHERE tenant_id = :t AND person_key = :k")
_COUNTS = (
    "SELECT count(*) FILTER (WHERE refused IS DISTINCT FROM 'old_copy') AS waiting, "
    "count(*) FILTER (WHERE refused = 'old_copy') AS old_copy, "
    "(SELECT CAST(b.blocked AS text) FROM data.erasures b WHERE b.tenant_id = :t "
    "AND b.refused = 'old_copy' ORDER BY b.try_at DESC LIMIT 1) AS blocked, "
    f"(SELECT count(*) FROM {ERASURE_DAYS}(:t, ARRAY(SELECT k.person_key FROM data.erasures k "
    "WHERE k.tenant_id = :t)) AS d WHERE NOT d.named) AS unknown "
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
    except ScrubRefused as refused:
        return await _refused(store, tenant, key, "old_copy", refused.sources)
    except ScrubBusy:
        return await _refused(store, tenant, key, "busy")
    except BatchStopped:
        return await _refused(store, tenant, key, "stopped")
    async with store.begin() as conn:
        await conn.execute(_FENCE, {"t": tenant})
    async with store.begin() as conn:
        await forget_maker(conn, tenant, key)
        await conn.execute(_DONE, {"t": tenant, "k": key})
    log.info("data.erasure.done", tenant=str(tenant))
    return True


async def _refused(
    store: AsyncEngine,
    tenant: TenantId,
    key: str,
    why: Refusal,
    blocked: Sequence[Unready] = (),
) -> bool:
    detail = _Blocked(list(blocked)).model_dump_json() if blocked else None
    args = {"t": tenant, "k": key, "r": why, "b": detail, "after": RETRY}
    async with store.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(_REFUSED, args)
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


_Blocked = RootModel[list[Unready]]
"""The sources whose days stopped a try (`data.erasures.blocked`)."""


class _Counts(BaseModel):
    model_config = ConfigDict(frozen=True)

    waiting: int
    old_copy: int
    blocked: str | None
    unknown: int


@dataclass(frozen=True, slots=True)
class ErasedPart:
    """Erased accounts whose names wait to be taken out of the copied days
    (`erasure.waiting`); those the scrub refuses until days copied before who a day names was
    kept are copied again or their purge is finished (`erasure.old_copy`, a problem, with the
    scrub's own remedy for each source that holds them); and how many such days are hidden
    meanwhile (`erasure.unknown`): counts only."""

    slot: Slot = "erasure"

    async def lines(self, at: Context) -> Sequence[Line]:
        counts = await first_row(at.conn, _Counts, _COUNTS, {"t": at.tenant})
        out: list[Line] = []
        if counts is not None and counts.waiting:
            out.append(Line("erasure.waiting", "waiting", words.erasures_waiting(counts.waiting)))
        if counts is not None and counts.old_copy:
            blocked = _Blocked.model_validate_json(counts.blocked).root if counts.blocked else []
            line = words.erasures_old_copy(counts.old_copy, blocked)
            out.append(Line("erasure.old_copy", "problem", line))
        if counts is not None and counts.unknown:
            out.append(Line("erasure.unknown", "note", words.erasures_unknown(counts.unknown)))
        return out
