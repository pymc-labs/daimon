"""Give a connection to a Daimon agent, take it back, and let it be used in front of outsiders.

Giving is one row. The agent holds no copy of the connection's address or key: each call it
makes is checked and sent by Daimon, as for a person. The row names the connection for this
agent: its tool rules and call records go by that name, whatever the connection is called.
"""

from __future__ import annotations

import re
import uuid
from typing import Final

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_editing import system_agent_rejection
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Deps,
    Done,
    Outcome,
    Refused,
    keys_missing,
    manages,
)
from daimon.core.connections.review import ask_admins
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.features.model_input import is_isolated
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import connections as store
from daimon.core.stores.connections import AgentNameTaken, ConnectionRow, ConnectionToolRow
from daimon.core.stores.security_audit import append_event
from daimon.core.tool_safety import get_mcp_server_name_rejection
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

GONE: Final = "This connection is gone. Ask an admin."
NOT_GIVEN: Final = "The agent does not have this connection. Give it to the agent first."
OUTSIDE_AUDIT: Final = "connection_outside"
_NO_TOOLS: Final = (
    "This agent does not have Daimon's tools, so it cannot use connections. Ask an admin."
)
_NAME_KEPT: Final = "The agent cannot use this name for a server. Choose another."
_NAME_TAKEN: Final = "The agent already uses this name for another server. Choose another."
_NAME: Final = re.compile(r"[A-Za-z0-9_.-]{1,64}")


def built_in_by_admin(actor: Actor, agent: BetaManagedAgentsAgent) -> bool:
    """Whether this is the built-in Daimon and an admin: nobody edits that agent, but an admin
    may give it a connection and take one back, as a giving changes no part of the agent. The
    caller still refuses a channel's own agent from outside that channel."""
    return actor.admin and system_agent_rejection(agent) is not None


def giving_refusal(
    deps: Deps, conn: ConnectionRow, agent: BetaManagedAgentsAgent
) -> Refused | None:
    """Why this connection cannot be given to this agent as both are now."""
    if conn.paused:
        return Refused("This connection is paused. Resume it first, or ask an admin.")
    if (missing := keys_missing(deps.fernet, conn.sign_in)) is not None:
        return Refused(missing)
    if conn.sign_in == "key" and conn.key_ciphertext is None:
        return Refused("This connection has no saved key yet. Save its key first.")
    return no_connections(agent)


def no_connections(agent: BetaManagedAgentsAgent) -> Refused | None:
    """Why this agent can use no connection at all."""
    return Refused(_NO_TOOLS) if is_isolated(agent) else None


async def add_to_agent(
    session: AsyncSession,
    conn: ConnectionRow,
    agent_id: str,
    *,
    by: uuid.UUID,
    name: str | None = None,
) -> None:
    """Record the giving; one already given stays as it is. Without a `name` the agent uses the
    connection's key, or the next free one like it. Raises `AgentNameTaken`."""
    if name is None:
        held = await store.agent_connections(session, tenant_id=conn.tenant_id, agent_id=agent_id)
        taken = {row.name for _, row in held}
        free = (conn.key, *(f"{conn.key}-{n}" for n in range(2, len(taken) + 3)))
        name = next(each for each in free if each not in taken)
    await store.give_agent(
        session,
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        agent_id=agent_id,
        name=name,
        given_by=by,
    )


async def _read(
    deps: Deps, actor: Actor, connection_id: uuid.UUID
) -> tuple[ConnectionRow, list[ConnectionToolRow]] | Refused:
    async with deps.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=actor.person.tenant_id, connection_id=connection_id
        )
        if conn is None:
            return Refused(GONE)
        return conn, await store.list_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id
        )


async def give(
    deps: Deps,
    actor: Actor,
    connection_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    *,
    name: str | None = None,
) -> Outcome:
    """Give the connection to an agent, which calls it `name` (its key when none is given). Only
    the person who added it or an admin may, because the agent keeps using it after an unshare.
    The caller has already checked that the actor may change that agent, or `built_in_by_admin`.
    A refusal leaves everything as it was."""
    found = await _read(deps, actor, connection_id)
    if isinstance(found, Refused):
        return found
    conn, tools = found
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if (refusal := giving_refusal(deps, conn, agent)) is not None:
        return refusal
    if name is not None and (
        _NAME.fullmatch(name) is None
        or get_mcp_server_name_rejection(name)
        or get_reserved_mcp_rejection(server_name=name, url=conn.url, public_url=deps.public_url)
    ):
        return Refused(_NAME_KEPT)
    try:
        async with deps.sessions.begin() as session:
            await add_to_agent(session, conn, agent.id, by=actor.person.account_id, name=name)
            if not actor.admin:
                await ask_admins(session, conn)
    except AgentNameTaken:
        return Refused(_NAME_TAKEN)
    except IntegrityError:
        return Refused(GONE)  # removed since it was read
    text = f"{conn.name} is given to the agent."
    if not any(t.state == "approved" for t in tools):
        text += " Its tools stay off until an admin approves them."
    return Done(text, connection=conn)


async def take(deps: Deps, actor: Actor, connection_id: uuid.UUID, agent_id: str) -> Outcome:
    """Take the connection from an agent. The caller has checked the actor as for `give`."""
    found = await _read(deps, actor, connection_id)
    if isinstance(found, Refused):
        return found
    conn, _ = found
    async with deps.sessions.begin() as session:
        await store.ungive_agent(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, agent_id=agent_id
        )
    return Done(f"{conn.name} is taken from the agent.", connection=conn)


async def set_outside(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, agent_id: str, *, outside: bool
) -> Outcome:
    """Whether this agent may use the connection where people from outside read. Only an admin
    decides; each try is audited."""
    found = await _read(deps, actor, connection_id)
    if isinstance(found, Refused):
        return found
    conn, _ = found
    person = actor.person
    async with deps.sessions.begin() as session:
        changed = actor.admin and await store.set_agent_outside(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            agent_id=agent_id,
            outside=outside,
        )
        await append_event(
            session,
            tenant_id=conn.tenant_id,
            account_id=person.account_id,
            agent_id=derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=agent_id),
            platform=person.platform,
            platform_user_id=person.platform_user_id,
            tool_name=OUTSIDE_AUDIT,
            operation=OUTSIDE_AUDIT,
            outcome="allowed" if changed else "denied",
            reason=("on" if outside else "off")
            if changed
            else ("not_given" if actor.admin else "not_admin"),
            scope=f"connection:{conn.id}",
        )
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    if not changed:
        return Refused(NOT_GIVEN)
    can = "can now" if outside else "can no longer"
    return Done(f"The agent {can} use {conn.name} where people from outside read.", connection=conn)


__all__ = [
    "GONE",
    "NOT_GIVEN",
    "OUTSIDE_AUDIT",
    "add_to_agent",
    "built_in_by_admin",
    "give",
    "giving_refusal",
    "no_connections",
    "set_outside",
    "take",
]
