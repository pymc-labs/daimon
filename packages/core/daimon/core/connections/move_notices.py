"""One message to a workspace's admins about the servers that became connections and do not work
until an admin does something: no `https` address, or a key Daimon never had."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Final

import structlog
from daimon.core.config import Settings
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connection_moves as moves
from daimon.core.stores.connection_moves import MoveRow, Need
from daimon.core.workflows import publish_asks
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_SHOWN: Final = 10
_WHY: Final[dict[Need, str]] = {
    "https": "It has no https address. Add it again once it has one.",
    "key": "Enter its key again in its connection.",
}


def card(rows: Sequence[MoveRow]) -> PostedCard:
    """What an admin reads: each server once, with the agents that use it."""
    agents: dict[tuple[uuid.UUID | None, str, Need], list[str]] = {}
    for row in rows:
        if row.needs is not None:
            agents.setdefault((row.connection_id, row.name, row.needs), []).append(row.agent_name)
    facts = [
        f"{name}, used by {', '.join(sorted(used))}: {_WHY[needs]}"
        for (_, name, needs), used in agents.items()
    ]
    if len(facts) > _SHOWN:
        facts = [*facts[:_SHOWN], f"And {len(facts) - _SHOWN} more under Connections."]
    return PostedCard(
        kind="workflow",
        state="applied",
        headline="These servers do not work until an admin fixes them",
        facts=tuple(facts),
    )


async def tell_admins(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    platform: str,
    send: Callable[[uuid.UUID, str, PostedCard], Awaitable[object | None]],
    now: datetime,
) -> int:
    """Send each workspace's message once, to every admin. One that reached nobody as the chat
    failed is sent again next round."""
    async with sessions.begin() as session:
        untold = await moves.claim_untold(session, platform=platform, now=now)
    told = 0
    for tenant_id, rows in untold.items():
        async with sessions() as session:
            admins = await publish_asks.reviewers(session, settings, tenant_id, None)
        reached = 0
        for admin in admins:
            try:
                sent = await send(tenant_id, admin.platform_user_id, card(rows))
            except Exception as err:  # named boundary: a chat API call for one admin
                log.warning("connections.move_notice_failed", error=type(err).__name__)
                continue
            reached += sent is not None
        told += reached
        if admins and not reached:
            async with sessions.begin() as session:
                await moves.unclaim(session, tenant_id=tenant_id, claimed_at=now)
        elif not admins:
            names = sorted({row.name for row in rows})
            log.warning("connections.move_no_admin", tenant_id=str(tenant_id), servers=names)
    return told
