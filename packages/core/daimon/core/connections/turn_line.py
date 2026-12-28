"""The line that tells an agent which connections it can use, before it reads a message.

Those tools are not in the agent's own list, so without it a prompt that says "file it in
Linear" finds nothing. The line is made for each message, by the rule `what_can_i_use` lists
by, so it follows a change inside a running session and never names what this room may not use.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import replace
from datetime import UTC, datetime

import structlog
from daimon.core.call_place import of_bound_key, of_personal, of_routine
from daimon.core.config import Settings
from daimon.core.confirmation import card_words
from daimon.core.connections.access import Sessions
from daimon.core.connections.agent_use import (
    AgentTurn,
    AgentUse,
    agent_use,
    owner_turn,
)
from daimon.core.connections.model import lists_per_person
from daimon.core.fire.subject import RoutineFacts
from daimon.core.private_job import attached_reads, private_use
from daimon.core.stores import connections as store
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn.outcomes import current_outcome

log = structlog.get_logger(__name__)

_NAME_WIDTH = 80
_NAMES = 8
_WAITING_WIDTH = 600
MORE_OF_THEIR_OWN = "They have more connections of their own here: what_can_i_use lists them."


def line_of(use: AgentUse, *, attended: bool, only: Collection[str] | None = None) -> str:
    """The line, empty where nothing can be used now. `only` is what a workflow step's tool list
    leaves. Past `_NAMES` it counts the rest and says where they are. It also says what waits for
    their yes (`AgentUse.waits`) and, alone with its person, what works only elsewhere (`away`),
    so it does not take one they name for one they lack. Where only the asker has more here
    (`AgentUse.theirs`), a sentence says so and names none: the line stays in the conversation
    and others read it. It is left out of a workflow step's."""
    names = [
        card_words(reach.handle, limit=_NAME_WIDTH)
        for reach in use.usable
        if not reach.connection.paused and (only is None or reach.handle in only)
    ]
    said: list[str] = []
    if names:
        rest = len(names) - _NAMES
        *head, last = (
            names if rest <= 0 else [*names[:_NAMES], f"{rest} more that what_can_i_use lists"]
        )
        have = f"{', '.join(head)} and {last}" if head else last
        how = "use_tool, or make_change for one that asks first" if attended else "use_tool"
        said.append(f"You have {have}: {how}.")
    if attended:
        more = filter(None, (use.waits, use.away))
        said.extend(card_words(line, limit=_WAITING_WIDTH) for line in more)
    if only is None and (use.theirs or use.theirs_waiting):
        said.append(MORE_OF_THEIR_OWN)
    return "<connections>\n{}\n</connections>\n\n".format("\n".join(said)) if said else ""


async def _titles(
    sessions: Sessions, settings: Settings, use: AgentUse, *, tenant_id: uuid.UUID
) -> dict[str, Mapping[str, str]]:
    """What a person reads for a connection's tool while it runs, by the names a call may give
    the connection: the operator's title, or the server's. Of a server that lists tools per person
    (`lists_per_person`) only the operator's: what it told one person is not kept for another."""
    conns = {reach.connection.id: reach.connection for reach in use.usable}
    noted = [found for found, conn in conns.items() if not lists_per_person(conn)]
    titles: dict[uuid.UUID, dict[str, str]] = {found: {} for found in conns}
    async with sessions() as session:
        rows = await store.titles(session, tenant_id=tenant_id, connection_ids=noted)
    for found, tool, title in rows:
        titles[found][tool] = title
    for found, conn in conns.items():
        titles[found] |= settings.mcp_identity.tool_titles.get(conn.signed_server or "", {})
    names = [(name, reach) for reach in use.usable for name in reach.names]
    names += [(reach.handle, reach) for reach in use.usable]  # last, so a handle wins
    return {name.casefold(): titles[reach.connection.id] for name, reach in names}


async def connections_line(
    sessions: Sessions,
    settings: Settings,
    turn: AgentTurn,
    *,
    only: Collection[str] | None = None,
    private: bool = False,
) -> str:
    """`line_of` for `turn`, read now, to put in front of the message. A failed read costs the
    turn the line, never its reply. A `private` job's names only what it may use."""
    try:
        async with sessions() as session:
            if not await store.list_connections(session, tenant_id=turn.place.tenant_id):
                return ""
        use = await agent_use(sessions, settings, turn, now=datetime.now(UTC))
        if private and isinstance(use, AgentUse):
            use = replace(
                private_use(
                    use, attached_reads(settings, proven_private_run=turn.place.private_run)
                ),
                by_name=(),  # a private job lists nothing more than it may use
            )
        if isinstance(use, AgentUse) and (observed := current_outcome.get()) is not None:
            observed.tool_titles = {
                **observed.tool_titles,
                **await _titles(sessions, settings, use, tenant_id=turn.place.tenant_id),
            }
    except Exception:  # named boundary: the message goes out without the line
        log.warning("connection.line_read_failed", exc_info=True)
        return ""
    if not isinstance(use, AgentUse):
        return ""
    return line_of(use, attended=turn.asks, only=only)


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
        turn = await owner_turn(session, place, agent_id)
    return await connections_line(sessions, settings, turn, private=row.private)


async def agent_chat_line(
    sessions: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    person: uuid.UUID,
    agent_id: str,
    platform: str,
    room: str | None,
) -> str:
    """`connections_line` for a message a person's own coding tool sends an agent: in the
    channel its key speaks in, else to that person alone."""
    place = (
        of_personal(tenant_id, person=person)
        if room is None
        else of_bound_key(tenant_id, platform=platform, person=person, room=room, held=None)
    )
    async with sessions() as session:
        turn = await owner_turn(session, place, agent_id)
    return await connections_line(sessions, settings, turn)


async def app_reads_company_data(
    sessions: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    person: uuid.UUID,
    agent_id: str,
) -> bool:
    """Whether the person can use a connection kept to its Spaces through this agent, from
    their own coding tool."""
    async with sessions() as session:
        turn = await owner_turn(session, of_personal(tenant_id, person=person), agent_id)
    use = await agent_use(sessions, settings, turn, now=datetime.now(UTC))
    return isinstance(use, AgentUse) and any(
        r.connection.kept_to_spaces for r in (*use.usable, *use.waiting)
    )


__all__ = [
    "MORE_OF_THEIR_OWN",
    "agent_chat_line",
    "app_reads_company_data",
    "connections_line",
    "line_of",
    "routine_line",
]
