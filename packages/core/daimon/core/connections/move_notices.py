"""One message to a workspace's admins, on the platform it is in, about the servers of its agents
that became connections: who may use each now, what no longer works, and what an admin has to do."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Final

import structlog
from daimon.core.config import Settings
from daimon.core.connections.access import NO_CODING_TOOL_SIGN_IN
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connections as store
from daimon.core.stores.connection_moves import MoveRow, Need
from daimon.core.stores.connections import ShareRow
from daimon.core.web_links import OPEN_IN_WEB, WebAt
from daimon.core.workflows import publish_asks
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_SHOWN: Final = 10
_ANYWHERE: Final = "People who may use one can use it from any agent here"
_WHY: Final[dict[Need, str]] = {
    "https": "It has no https address, so nobody can use it yet.",
    "key": "It needs its key again, so nobody can use it yet.",
}
#: What an admin does about it: in the web app, and in chat where there is none.
_NEXT: Final[dict[Need, tuple[str, str]]] = {
    "https": (
        "Once it has one, add it again under Connections.",
        'Once it has one, tell Daimon "add a connection" and the address.',
    ),
    "key": (
        "Enter its key again under Connections.",
        'Tell Daimon "enter the key for {name}".',
    ),
}
_SHARE: Final = ("Share it under Connections.", 'Tell Daimon "share {name} with" and who.')
_REST: Final = ("under Connections", 'if you ask Daimon "list the connections"')


def _who(shares: Sequence[ShareRow]) -> str | None:
    approved = [share for share in shares if share.state == "approved"]
    if any(share.audience == "everyone" for share in approved):
        return "everyone here"
    spaces = sum(share.audience == "space" for share in approved)
    people = len(approved) - spaces
    counts = ((people, "person", "people"), (spaces, "Space", "Spaces"))
    return " and ".join(f"{n} {one if n == 1 else many}" for n, one, many in counts if n) or None


def card(
    rows: Sequence[MoveRow],
    names: dict[uuid.UUID, str],
    shares: Sequence[ShareRow],
    *,
    platform: str,
    url: str | None,
) -> PostedCard:
    """What an admin reads: each connection once, by its name, with the agents that used it, and
    what to do about it at `url` (the web app's page of connections) or in chat."""
    chat = url is None
    by_connection: dict[uuid.UUID, list[MoveRow]] = {}
    for row in rows:
        if (connection_id := row.connection_id) and connection_id in names and row.entry:
            by_connection.setdefault(connection_id, []).append(row)
    facts: list[str] = []
    for connection_id, used in by_connection.items():
        agents = ", ".join(sorted({row.agent_name for row in used}))
        name = names[connection_id]
        share = _SHARE[chat].format(name=name)
        who = _who([each for each in shares if each.connection_id == connection_id])
        facts.append(
            f"{name}, used by {agents}. Who may use it: {who or 'nobody until an admin picks who'}."
            + ("" if who else f" {share}")
        )
        facts += [
            f"{name}: {why} {_NEXT[need][chat].format(name=name)}"
            for need, why in _WHY.items()
            if any(row.needs == need for row in used)
        ]
        if stopped := sorted({task for row in used for task in row.stopped}):
            facts.append(
                f"These stop using {name}, as the person they run for may not use it: "
                f"{', '.join(stopped)}. {share}"
            )
    if len(facts) > _SHOWN:
        facts = [*facts[:_SHOWN], f"See {len(facts) - _SHOWN} more {_REST[chat]}."]
    if facts:
        tools = "" if platform in NO_CODING_TOOL_SIGN_IN else ", and from their own coding tools"
        facts.insert(0, f"{_ANYWHERE}{tools}.")
    return PostedCard(
        kind="workflow",
        state="applied",
        headline="Your agents' servers are connections now",
        facts=tuple(facts),
        buttons=() if url is None else (CardButton(label=OPEN_IN_WEB, style="link", url=url),),
    )


async def tell_admins(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    platform: str,
    send: Callable[[uuid.UUID, str, PostedCard], Awaitable[object | None]],
    links: WebAt,
    now: datetime,
) -> int:
    """Send each workspace's message once, to every admin. One that reached nobody as the chat
    failed is sent again next round; one claimed and never marked sent, as the process ended, is
    sent again after `CLAIM_LAPSES`."""
    async with sessions.begin() as session:
        untold = await moves.claim_untold(session, platform=platform, now=now)
    told = 0
    for tenant_id, rows in untold.items():
        async with sessions() as session:
            admins = await publish_asks.reviewers(session, settings, tenant_id, None)
            conns = await store.list_connections(session, tenant_id=tenant_id)
            shares = await store.list_shares(session, tenant_id=tenant_id)
        web = await links(tenant_id, None, None)
        message = card(
            rows,
            {conn.id: conn.name for conn in conns},
            shares,
            platform=platform,
            url=None if web is None else web.connections(),
        )
        if not message.facts:
            async with sessions.begin() as session:
                await moves.sent(session, tenant_id=tenant_id, claimed_at=now)
            continue
        reached = 0
        for admin in admins:
            try:
                sent = await send(tenant_id, admin.platform_user_id, message)
            except Exception as err:  # named boundary: a chat API call for one admin
                log.warning("connection.move_notice_failed", error=type(err).__name__)
                continue
            reached += sent is not None
        told += reached
        async with sessions.begin() as session:
            if admins and not reached:
                await moves.unclaim(session, tenant_id=tenant_id, claimed_at=now)
            else:
                await moves.sent(session, tenant_id=tenant_id, claimed_at=now)
        if not admins:
            names = sorted({row.name for row in rows})
            log.warning("connection.move_admin_missed", tenant_id=str(tenant_id), servers=names)
    return told
