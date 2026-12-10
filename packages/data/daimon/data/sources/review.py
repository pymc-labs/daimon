"""What an operator does about what the copy will not do alone: `review` lists the days held
for review, `approve-delete --set <digest>` approves removing exactly those, `retry --room`
lets the copy ask again about a room Discord refused too often, and `clear-stop` clears the
stop of every bot token Discord refused but the deployment's own.

None asks Discord. `review` and `approve-delete` act on the server's source in its workspace;
`approve-delete` refuses a set that changed since `review` showed it
(`daimon.data.copy.review.approve_delete`). `retry` takes the source's work row first, as
every writer of a mark does. `clear-stop` acts on bot credentials, which belong to no
workspace; it names none of them.
"""

from __future__ import annotations

import math
from datetime import timedelta
from typing import Final

from daimon.core.audience import scope
from daimon.core.ids import TenantId
from daimon.data.copy import (
    LOCK_WORK,
    SWEEP_GAP,
    SWEEP_REST,
    approve_delete,
    clear_stop,
    fingerprint,
    review_set,
)
from daimon.data.sources import words
from daimon.data.sources.status import find_source, room_names
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

#: Who an approval from the command line is recorded as.
OPERATOR: Final = "daimon sources approve-delete"
#: The room's paused marks (`data.paused`), tried again.
_RETRY = (
    "UPDATE data.day_marks SET refusals = 0, refused_at = NULL WHERE source_id = :s "
    "AND channel_id = :c AND data.paused(refusals)"
)


def sweep_days(stored: int) -> int:
    """How many days the copy's re-read of old days takes to go round `stored` days, one a
    `SWEEP_GAP`, with its rest after."""
    return math.ceil(stored * SWEEP_GAP / timedelta(days=1)) + SWEEP_REST.days


async def review(store: AsyncEngine, tenant: TenantId, guild: str) -> list[str]:
    """`review`'s lines: each held day by room, why it is held, and the command that approves
    removing them, with the digest of exactly this set."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    async with store.begin() as conn:
        await scope(conn, tenant)
        held = await review_set(conn, found.id)
        names = await room_names(conn, found.id)
    days = sorted((names.get(d.channel_id, d.channel_id), d.day, d.why) for d in held.days)
    return words.review_lines(guild, days, held.digest, sweep_days(held.stored))


async def approve(store: AsyncEngine, tenant: TenantId, guild: str, digest: str) -> list[str]:
    """`approve-delete`'s lines: the held days approved for removal if `digest` is still
    theirs."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    done = await approve_delete(store, tenant, found.id, digest, OPERATOR)
    return words.approve_lines(guild, done)


async def retry(store: AsyncEngine, tenant: TenantId, guild: str, room: str) -> list[str]:
    """`retry`'s lines: what Discord refused too often in the room, asked again at the next
    pass, under the source's work row."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    async with store.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(LOCK_WORK, {"s": found.id})
        done = await conn.execute(text(_RETRY), {"s": found.id, "c": room})
    return words.retried(guild, done.rowcount)


async def clear(store: AsyncEngine, current: SecretStr | None) -> list[str]:
    """`clear-stop`'s lines: the stop of every bot token Discord refused but the deployment's
    own (`current`) cleared. Neither token is shown."""
    done = await clear_stop(store, None if current is None else fingerprint(current))
    return words.cleared_lines(done)
