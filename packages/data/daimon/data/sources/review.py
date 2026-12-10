"""What an operator does about what the copy will not do alone: `review` lists the days held
for review, `approve-delete --set <digest>` approves removing exactly those, `retry --room`
lets the copy ask again for days Discord refused too often, and `clear-stop --credential`
lifts the stop on a bot token Discord refused, once the secret was changed.

None asks Discord. `review` and `approve-delete` act on the server's source in its workspace;
`approve-delete` refuses a set that changed since `review` showed it
(`daimon.data.copy.review.approve_delete`). `retry` takes the source's work row first, as
every writer of a mark does. `clear-stop` acts on the deployment's credential, which belongs
to no workspace.
"""

from __future__ import annotations

import re
from typing import Final

from daimon.core.audience import scope
from daimon.core.ids import TenantId
from daimon.data.copy import (
    FAIL_PAUSE,
    LOCK_WORK,
    Fingerprint,
    approve_delete,
    clear_stop,
    review_set,
)
from daimon.data.sources import words
from daimon.data.sources.status import find_source, room_names
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

#: Who an approval from the command line is recorded as.
OPERATOR: Final = "daimon sources approve-delete"
_FINGERPRINT = re.compile(r"[0-9a-f]{16}")
_RETRY = (
    "UPDATE data.day_marks SET refusals = 0, refused_at = NULL WHERE source_id = :s "
    f"AND channel_id = :c AND refusals >= {FAIL_PAUSE}"
)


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
    return words.review_lines(guild, days, held.digest)


async def approve(store: AsyncEngine, tenant: TenantId, guild: str, digest: str) -> list[str]:
    """`approve-delete`'s lines: the held days approved for removal if `digest` is still
    theirs."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    done = await approve_delete(store, tenant, found.id, digest, OPERATOR)
    return words.approve_lines(guild, done)


async def retry(store: AsyncEngine, tenant: TenantId, guild: str, room: str) -> list[str]:
    """`retry`'s lines: the room's days Discord refused too often, tried again at the next
    pass, under the source's work row."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)
    async with store.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(LOCK_WORK, {"s": found.id})
        done = await conn.execute(text(_RETRY), {"s": found.id, "c": room})
    return words.retried(guild, done.rowcount)


async def clear(store: AsyncEngine, credential: str) -> list[str]:
    """`clear-stop`'s lines: the bot token's stop lifted, named by the fingerprint `status`
    printed."""
    if not _FINGERPRINT.fullmatch(credential):
        return words.credential_not_stopped(credential)
    if await clear_stop(store, Fingerprint(credential)):
        return words.credential_stopped(credential)
    return words.credential_not_stopped(credential)
