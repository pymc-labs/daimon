"""Give a connection to a Daimon agent, and take it back.

Giving is one row. The agent holds no copy of the connection's address or key: each call it
makes is checked and sent by Daimon, with the connection's own saved key, as for a person.
"""

from __future__ import annotations

import uuid
from typing import Final

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.connections.model import NOT_YOURS, Actor, Deps, Done, Outcome, Refused, manages
from daimon.core.features.model_input import is_isolated
from daimon.core.stores import connections as store
from sqlalchemy.exc import IntegrityError

GONE: Final = "This connection is gone. Ask an admin."
_PERSON: Final = (
    "A connection where each person signs in cannot be given to an agent. Ask an admin."
)
_SIGNED: Final = (
    "A connection signed by Daimon cannot be given to an agent. "
    "Ask whoever runs Daimon to allow the agent on that server."
)
_NO_TOOLS: Final = (
    "This agent does not have Daimon's tools, so it cannot use connections. Ask an admin."
)


async def give(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> Outcome:
    """Give the connection to an agent. Only the person who added it or an admin may, because
    the agent keeps using it after an unshare. The caller has already checked that the actor
    may change that agent. A refusal leaves everything as it was."""
    async with deps.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=actor.person.tenant_id, connection_id=connection_id
        )
        tools = (
            await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
            if conn
            else []
        )
    if conn is None:
        return Refused(GONE)
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if conn.paused:
        return Refused("This connection is paused. Resume it first, or ask an admin.")
    if conn.sign_in == "person":
        return Refused(_PERSON)
    if conn.sign_in == "signed":
        return Refused(_SIGNED)
    if conn.sign_in == "key" and conn.key_ciphertext is None:
        return Refused("This connection has no saved key yet. Save its key first.")
    if is_isolated(agent):
        return Refused(_NO_TOOLS)
    try:
        async with deps.sessions.begin() as session:
            await store.give_agent(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                agent_id=agent.id,
                given_by=actor.person.account_id,
            )
    except IntegrityError:
        return Refused(GONE)  # removed since it was read
    text = f"{conn.name} is given to the agent."
    if not any(t.state == "approved" for t in tools):
        text += " Its tools stay off until an admin approves them."
    return Done(text, connection=conn)


async def take(deps: Deps, actor: Actor, connection_id: uuid.UUID, agent_id: str) -> Outcome:
    """Take the connection from an agent. The caller has already checked that the actor may
    change that agent."""
    async with deps.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=actor.person.tenant_id, connection_id=connection_id
        )
    if conn is None:
        return Refused(GONE)
    async with deps.sessions.begin() as session:
        await store.ungive_agent(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, agent_id=agent_id
        )
    return Done(f"{conn.name} is taken from the agent.", connection=conn)


__all__ = ["GONE", "give", "take"]
