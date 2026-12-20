"""Give a connection to a Daimon agent, take it back, and keep what the agent holds in step.

An agent calls the connection's server itself, so the agent's own setup is the only thing that
limits what it can do there. `sync` writes that setup from the connection's review: an unreviewed
tool stays off, a read tool is always allowed, a change tool follows the connection's changes
setting, and a paused connection has every tool off. The decisions that change it call `sync`.

| Sign-in | What the agent is given |
| --- | --- |
| none, person | the connection's address (a person signs the agent in as for any server) |
| key | the connection's address, and its saved key, copied to the agent |
| signed | the operator entry's address for agents, only when the entry already allows the agent |

An agent kept by Daimon's own harness is refused: its relay reads only one setting for a whole
server, so it would let the tools that are off run.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Final

import anthropic
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.beta_managed_agents_mcp_tool_config_params import (
    BetaManagedAgentsMCPToolConfigParams,
)
from anthropic.types.beta.beta_managed_agents_url_mcp_server_params import (
    BetaManagedAgentsURLMCPServerParams,
)
from daimon.core.agent_mcp_credentials import (
    agent_mcp_write_lock,
    forget_mirrored_mcp_token,
    store_agent_mcp_token,
)
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.connections.model import (
    NOT_YOURS,
    RETRY_AFTER,
    Actor,
    Deps,
    Done,
    Outcome,
    Refused,
    manages,
    tool_permission,
)
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_attach import (
    McpServerReplaceRefusedError,
    McpToolsetConfig,
    attach_mcp_server_to_agent,
)
from daimon.core.mcp_connection_names import DOOR_CONNECTION_REFUSAL, DoorConnectionRefused
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent, update_agent
from daimon.core.stores import agent_mcp_credentials as credentials
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, ConnectionToolRow
from mux.contracts.errors import ProviderError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

GONE: Final = "This connection is gone. Ask an admin."
KEY_COPIES_LEFT: Final = (
    "Some saved copies of its key could not be deleted. Ask whoever runs Daimon to delete them."
)
_ONE_AT_A_TIME: Final = "The agent was being changed at the same time. Try again."
_HARNESS: Final = "This agent cannot be given connections yet. Choose another agent."
_KEY_HELD: Final = "This agent already holds a key for this server. Ask an admin."
_NOT_ALLOWED: Final = (
    "This agent is not allowed to use this connection's server. An operator has to allow it. "
    "Ask an admin."
)
_NAME_TAKEN: Final = (
    "This agent already has a different server under this connection's name. Ask an admin."
)


def toolset_config(conn: ConnectionRow, tools: list[ConnectionToolRow]) -> McpToolsetConfig:
    """What an agent's setup says about each tool of the connection. Everything is off by
    default; only a reviewed tool the changes setting allows is on, and it asks first when
    that setting says so. The agent's own server reads the tool in a wording Daimon does not
    see, so a tool is on only while every wording of it is approved. A paused connection turns
    on nothing."""
    unapproved = {t.name for t in tools if t.state != "approved" or t.kind is None}
    configs: list[BetaManagedAgentsMCPToolConfigParams] = []
    for tool in {t.name: t for t in tools}.values() if not conn.paused else ():
        if tool.name in unapproved or tool.name == INSTRUCTIONS or tool.kind is None:
            continue
        permission = tool_permission(conn.changes, tool.kind)
        if permission == "auto":
            configs.append(
                {"name": tool.name, "enabled": True, "permission_policy": {"type": "always_allow"}}
            )
        elif permission == "ask":
            configs.append(
                {"name": tool.name, "enabled": True, "permission_policy": {"type": "always_ask"}}
            )
    return {
        "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
        "configs": configs,
    }


def _gone(err: Exception) -> bool:
    return isinstance(err, anthropic.NotFoundError) or (
        isinstance(err, ProviderError) and err.category == "not_found"
    )


async def address_for(deps: Deps, conn: ConnectionRow, agent_id: str) -> str | Refused:
    """The address the agent is given, or why it gets none. An adapter passes it to its own
    agent-change decision before `give`."""
    match conn.sign_in:
        case "none" | "key" | "person":
            return conn.url
        case "signed":
            agent = await retrieve_agent(
                deps.client,
                agent_id,
                scope=resource_scope(tenant_id=str(conn.tenant_id)),
                records=deps.sessions,
            )
            if deps.public_url is None or conn.signed_server is None:
                return Refused(_NOT_ALLOWED)
            # Imported here: at module level this would load `mcp_tool_annotations` before
            # `daimon.core.turn`, which it needs loaded first.
            from daimon.core.mcp_tool_annotations import tenant_relay_catalogues

            allowed = await tenant_relay_catalogues(
                deps.identity,
                public_url=deps.public_url,
                sessionmaker=deps.sessions,
                tenant_id=conn.tenant_id,
                agent_name=agent.name,
            )
            entry = allowed.entries.get(
                canonical_mcp_url(relay_url(deps.public_url, conn.signed_server))
            )
            return Refused(_NOT_ALLOWED) if entry is None else entry.url


async def _attach(
    deps: Deps, conn: ConnectionRow, agent_id: str, *, replace_allowed: bool
) -> Refused | None:
    """Write the connection into one agent's setup, with its saved key where it has one.
    A refusal is decided before the agent is changed, so a refused write leaves it as it was."""
    address = await address_for(deps, conn, agent_id)
    if isinstance(address, Refused):
        return address
    async with deps.sessions() as session:
        tools = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    agent_uuid = derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=agent_id)
    try:
        async with agent_mcp_write_lock(
            deps.sessions, tenant_id=conn.tenant_id, agent_id=agent_uuid
        ) as session:
            if conn.sign_in == "key" and conn.key_ciphertext is not None and not replace_allowed:
                held = await credentials.list_credentials(
                    session, tenant_id=conn.tenant_id, agent_id=agent_uuid
                )
                if any(same_mcp_url(c.mcp_server_url, address) for c in held):
                    return Refused(_KEY_HELD)
            await attach_mcp_server_to_agent(
                deps.client,
                agent_id,
                server_name=conn.key,
                door_names=deps.identity.door_names,
                url=address,
                replace_allowed=replace_allowed,
                scope=resource_scope(tenant_id=str(conn.tenant_id)),
                records=deps.sessions,
                config=toolset_config(conn, tools),
            )
            if conn.sign_in == "key" and conn.key_ciphertext is not None:
                await store_agent_mcp_token(
                    session,
                    fernet=deps.fernet,
                    tenant_id=conn.tenant_id,
                    agent_id=agent_uuid,
                    mcp_server_url=address,
                    plaintext_token=decrypt_token(deps.fernet, conn.key_ciphertext),
                    replace_allowed=replace_allowed,
                )
    except McpServerReplaceRefusedError:
        return Refused(_NAME_TAKEN)
    except DoorConnectionRefused:
        return Refused(DOOR_CONNECTION_REFUSAL)
    except anthropic.ConflictError:
        return Refused(_ONE_AT_A_TIME)
    return None


async def give(deps: Deps, actor: Actor, connection_id: uuid.UUID, agent_id: str) -> Outcome:
    """Give the connection to an agent (its Managed Agents id). Only the person who added it
    or an admin may, because a shared key copied to an agent would outlive an unshare. The
    caller has already checked that the actor may change that agent. An admin may replace a
    server the agent holds under the connection's name; anyone else is refused. A refused give
    leaves the agent as it was."""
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
    if agent_id.startswith(DAIMON_ID_PREFIXES):
        return Refused(_HARNESS)
    if conn.sign_in == "key" and conn.key_ciphertext is None:
        return Refused("This connection has no saved key yet. Save its key first.")
    try:
        async with deps.sessions.begin() as session:
            added = await store.give_agent(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                agent_id=agent_id,
                given_by=actor.person.account_id,
            )
    except IntegrityError:
        return Refused(GONE)  # removed since it was read
    try:
        refused = await _attach(deps, conn, agent_id, replace_allowed=actor.admin)
    except BaseException:
        if added:
            await _forget(deps, conn, agent_id)
        raise
    if refused is not None:
        if added:
            await _forget(deps, conn, agent_id)
        return refused
    async with deps.sessions() as session:
        still = await store.get_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if still is None:
        # Removed while the server was being attached: the removal found no agent to clean.
        await detach(deps, conn, agent_id)
        return Refused(GONE)
    text = f"{conn.name} is given to the agent."
    if not any(t.state == "approved" for t in tools):
        text += " Its tools stay off until an admin approves them."
    return Done(text, connection=conn)


async def _forget(deps: Deps, conn: ConnectionRow, agent_id: str) -> None:
    async with deps.sessions.begin() as session:
        await store.ungive_agent(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, agent_id=agent_id
        )


async def detach(deps: Deps, conn: ConnectionRow, agent_id: str) -> bool:
    """Take the connection out of an agent's setup, with the agent's saved sign-in or key for
    its address and the copies of it: whatever the sign-in kind, so a later give never reuses
    an old one. False when copies could not all be deleted. An agent that is gone is done."""
    scope = resource_scope(tenant_id=str(conn.tenant_id))
    agent_uuid = derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=agent_id)
    address = conn.url

    async def apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        nonlocal address
        address = next((s.url for s in fresh.mcp_servers or [] if s.name == conn.key), conn.url)
        servers: list[BetaManagedAgentsURLMCPServerParams] = [
            {"name": s.name, "type": "url", "url": s.url}
            for s in fresh.mcp_servers or []
            if s.name != conn.key
        ]
        tools = [
            t.model_dump(mode="json", exclude_none=True)
            for t in fresh.tools
            if not (t.type == "mcp_toolset" and t.mcp_server_name == conn.key)
        ]
        return await update_agent(
            deps.client,
            fresh.id,
            version=fresh.version,
            payload={"mcp_servers": servers, "tools": tools},
            scope=scope,
            records=deps.sessions,
        )

    try:
        async with agent_mcp_write_lock(
            deps.sessions, tenant_id=conn.tenant_id, agent_id=agent_uuid
        ) as session:
            await update_agent_with_version_retry(
                deps.client, agent_id, apply, scope=scope, records=deps.sessions
            )
            had_sign_in = await credentials.delete_credential(
                session, tenant_id=conn.tenant_id, agent_id=agent_uuid, mcp_server_url=address
            )
    except (anthropic.NotFoundError, ProviderError) as err:
        if not _gone(err):
            raise
        return True
    if not (had_sign_in or conn.sign_in == "key"):
        return True  # nothing was stored, so no copy of it was made
    failed = await forget_mirrored_mcp_token(
        deps.client,
        sessionmaker=deps.sessions,
        tenant_id=conn.tenant_id,
        agent_id=agent_uuid,
        mcp_server_url=address,
    )
    return not failed


async def take(deps: Deps, actor: Actor, connection_id: uuid.UUID, agent_id: str) -> Outcome:
    """Take the connection from an agent. The caller has already checked that the actor may
    change that agent."""
    async with deps.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=actor.person.tenant_id, connection_id=connection_id
        )
    if conn is None:
        return Refused(GONE)
    clean = await detach(deps, conn, agent_id)
    await _forget(deps, conn, agent_id)
    return Done(
        f"{conn.name} is taken from the agent.",
        connection=conn,
        notice="" if clean else KEY_COPIES_LEFT,
    )


async def held_refusal(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: str,
    servers: Collection[str] | None,
) -> str | None:
    """Why an edit of the agent's servers or tool settings is refused: it touches a server the
    agent holds as a connection (`servers` names those it touches, None for all of them), which
    only taking the connection from the agent changes. None where it is free to go on."""
    if servers is not None and not servers:
        return None
    async with sessions() as session:
        held = await store.agent_connections(session, tenant_id=tenant_id, agent_id=agent_id)
    taken = next((c for c in held if servers is None or c.key in servers), None)
    if taken is None:
        return None
    return f"{taken.name} is a connection. Take the connection from the agent instead."


async def sync(deps: Deps, tenant_id: uuid.UUID, connection_id: uuid.UUID) -> tuple[str, ...]:
    """Bring every agent that holds the connection in line with its review, changes setting,
    key and pause. Returns the agents that could not be updated, after trying all of them; each
    is marked to be tried again after `RETRY_AFTER` (see `retry_unsynced`), and one that went
    through is cleared."""
    async with deps.sessions() as session:
        conn = await store.get_connection(session, tenant_id=tenant_id, connection_id=connection_id)
        held = (
            await store.list_agents(session, tenant_id=tenant_id, connection_id=connection_id)
            if conn
            else []
        )
    if conn is None:
        return ()
    failed: list[str] = []
    for row in held:
        try:
            refused = await _attach(deps, conn, row.agent_id, replace_allowed=True)
        except Exception as err:
            if _gone(err):
                await _forget(deps, conn, row.agent_id)
                continue
            log.warning(
                "connection_agent.sync_failed", agent_id=row.agent_id, error=type(err).__name__
            )
            refused = Refused("")
        else:
            if refused is not None:
                log.warning("connection_agent.sync_refused", agent_id=row.agent_id)
        if refused is not None:
            failed.append(row.agent_id)
        async with deps.sessions.begin() as session:
            await store.set_sync_due(
                session,
                tenant_id=tenant_id,
                connection_id=connection_id,
                agent_id=row.agent_id,
                due=None if refused is None else deps.clock() + RETRY_AFTER,
            )
    return tuple(failed)


async def retry_unsynced(deps: Deps, *, platform: str, now: datetime) -> int:
    """One round: bring the connections of the agents whose update failed and is due on
    `platform` in line again, once per connection. The agents taken are held back for
    `RETRY_AFTER`, so two processes never run one; a failure never stops the others. How many
    connections were tried."""
    async with deps.sessions.begin() as session:
        due = await store.claim_unsynced(
            session, platform=platform, now=now, retry_at=now + RETRY_AFTER
        )
    tried = {(row.tenant_id, row.connection_id) for row in due}
    for tenant_id, connection_id in tried:
        try:
            await sync(deps, tenant_id, connection_id)
        except Exception as err:
            # Boundary: the provider and the database; the agents are due again later.
            log.warning("connection_agent.retry_failed", error=type(err).__name__)
    return len(tried)


__all__ = [
    "GONE",
    "KEY_COPIES_LEFT",
    "address_for",
    "detach",
    "give",
    "held_refusal",
    "retry_unsynced",
    "sync",
    "take",
    "toolset_config",
]
