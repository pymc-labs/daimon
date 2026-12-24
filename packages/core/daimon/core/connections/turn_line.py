"""The line that tells an agent which connections it was given, before it reads a message.

Those tools are not in the agent's own list, so without it a prompt that says "file it in
Linear" finds nothing. The line is made for each message, by the rule `what_can_i_use` lists
by, so it follows a change inside a running session and never names what this room may not use.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import UTC, datetime

import structlog
from daimon.core.call_place import of_bound_key, of_personal, of_routine
from daimon.core.config import Settings
from daimon.core.confirmation import card_words
from daimon.core.connections.access import Sessions
from daimon.core.connections.agent_use import (
    AgentTurn,
    AgentUse,
    agent_chat_turn,
    agent_use,
    routine_turn,
)
from daimon.core.fire.subject import RoutineFacts
from daimon.core.stores import connections as store
from daimon.core.stores.identity import find_platform_principal

log = structlog.get_logger(__name__)

_NAME_WIDTH = 80


def line_of(use: AgentUse, *, attended: bool, only: Collection[str] | None = None) -> str:
    """The line, empty where nothing given can be used now. `only` is what a workflow step's
    tool list leaves. Where nobody is there to approve a change, only reads are named."""
    names = [
        card_words(reach.handle, limit=_NAME_WIDTH)
        for reach in use.usable
        if reach.given and not reach.connection.paused and (only is None or reach.handle in only)
    ]
    if not names:
        return ""
    *head, last = names
    have = f"{', '.join(head)} and {last}" if head else last
    how = "use_tool to read, make_change to change" if attended else "use_tool to read"
    return f"<connections>\nYou have {have}: {how}.\n</connections>\n\n"


async def connections_line(
    sessions: Sessions, settings: Settings, turn: AgentTurn, *, only: Collection[str] | None = None
) -> str:
    """`line_of` for `turn`, read now, to put in front of the message. A failed read costs the
    turn the line, never its reply."""
    try:
        async with sessions() as session:
            given = await store.agent_connections(
                session, tenant_id=turn.place.tenant_id, agent_id=turn.agent_id
            )
        if not given:
            return ""
        use = await agent_use(sessions, settings, turn, now=datetime.now(UTC))
    except Exception:  # named boundary: the message goes out without the line
        log.warning("connections.line_unreadable", exc_info=True)
        return ""
    if not isinstance(use, AgentUse):
        return ""
    return line_of(use, attended=turn.person is not None, only=only)


async def routine_line(
    sessions: Sessions,
    settings: Settings,
    row: RoutineFacts,
    *,
    platform: str,
    agent_id: str,
    held: str | None = None,
) -> str:
    """`connections_line` for a routine's run, which has no turn record to read it from."""
    async with sessions() as session:
        owner = (
            await find_platform_principal(
                session,
                tenant_id=row.tenant_id,
                platform=platform,
                external_id=row.created_by_user_id,
            )
            if row.created_by_user_id
            else None
        )
        place = of_routine(row, platform=platform, owner=owner and owner.account_id, held=held)
        turn = await routine_turn(session, place, agent_id)
    return await connections_line(sessions, settings, turn)


async def agent_chat_line(
    sessions: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    person: uuid.UUID,
    agent_id: str,
    platform: str,
    room: str | None,
    by_key: bool,
) -> str:
    """`connections_line` for a message a person's own coding tool sends an agent: in the
    channel its key speaks in, else to that person alone."""
    place = (
        of_personal(tenant_id, person=person)
        if room is None
        else of_bound_key(tenant_id, platform=platform, person=person, room=room, held=None)
    )
    async with sessions() as session:
        turn = await agent_chat_turn(session, place, agent_id, by_key=by_key or room is not None)
    return await connections_line(sessions, settings, turn)


__all__ = ["agent_chat_line", "connections_line", "line_of", "routine_line"]
