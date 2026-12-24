"""One message to a workspace's admins, on the platform it is in, about the servers of its agents
that became connections: who may use each now, what no longer works, and what an admin has to do."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Final

import structlog
from daimon.core.config import Settings
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connections as store
from daimon.core.stores.connection_moves import MoveRow, Need
from daimon.core.stores.connections import ShareRow
from daimon.core.workflows import publish_asks
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_SHOWN: Final = 10
_WHY: Final[dict[Need, str]] = {
    "https": "It has no https address. Add it again once it has one.",
    "key": "Enter its key again in its connection.",
}


def _who(shares: Sequence[ShareRow]) -> str:
    approved = [share for share in shares if share.state == "approved"]
    if any(share.audience == "everyone" for share in approved):
        return "everyone here"
    if not approved:
        return "nobody until an admin picks who"
    return "1 person" if len(approved) == 1 else f"{len(approved)} people"


def card(
    rows: Sequence[MoveRow], names: dict[uuid.UUID, str], shares: Sequence[ShareRow]
) -> PostedCard:
    """What an admin reads: each connection once, by its name, with the agents that used it."""
    by_connection: dict[uuid.UUID, list[MoveRow]] = {}
    for row in rows:
        if (connection_id := row.connection_id) and connection_id in names and row.entry:
            by_connection.setdefault(connection_id, []).append(row)
    facts: list[str] = []
    for connection_id, used in by_connection.items():
        agents = ", ".join(sorted({row.agent_name for row in used}))
        who = _who([share for share in shares if share.connection_id == connection_id])
        facts.append(f"{names[connection_id]}, used by {agents}. Who may use it: {who}.")
        facts += [
            f"{names[connection_id]}: {why}"
            for need, why in _WHY.items()
            if any(row.needs == need for row in used)
        ]
        if stopped := sorted({task for row in used for task in row.stopped}):
            facts.append(
                f"These stop using {names[connection_id]}, as the person they run for may not "
                f"use it: {', '.join(stopped)}."
            )
    if len(facts) > _SHOWN:
        facts = [*facts[:_SHOWN], f"And {len(facts) - _SHOWN} more under Connections."]
    return PostedCard(
        kind="workflow",
        state="applied",
        headline="Your agents' servers are connections now",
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
            conns = await store.list_connections(session, tenant_id=tenant_id)
            shares = await store.list_shares(session, tenant_id=tenant_id)
        message = card(rows, {conn.id: conn.name for conn in conns}, shares)
        if not message.facts:
            continue
        reached = 0
        for admin in admins:
            try:
                sent = await send(tenant_id, admin.platform_user_id, message)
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
