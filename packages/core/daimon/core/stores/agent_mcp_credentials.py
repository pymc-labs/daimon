"""Async store for agent_mcp_credentials.

Keys saved before connections, one per (tenant_id, agent_id, mcp_server_url); the move reads them.
No try/except — DB exceptions propagate to the caller's boundary.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from daimon.core._models import AgentMcpCredential, ConnectorToken, McpOAuthFlow
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.stores.domain import AgentMcpCredentialRow
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def list_credentials(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> tuple[AgentMcpCredentialRow, ...]:
    """Every stored credential for this agent, oldest first."""
    result = await session.execute(
        select(AgentMcpCredential)
        .where(
            AgentMcpCredential.tenant_id == tenant_id,
            AgentMcpCredential.agent_id == agent_id,
        )
        .order_by(AgentMcpCredential.created_at)
    )
    return tuple(AgentMcpCredentialRow.model_validate(orm) for orm in result.scalars())


async def list_credential_revisions(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> tuple[tuple[uuid.UUID, str, datetime], ...]:
    """Read owned capability identities/generations, never encrypted tokens."""
    result = await session.execute(
        select(
            AgentMcpCredential.id, AgentMcpCredential.mcp_server_url, AgentMcpCredential.updated_at
        )
        .where(AgentMcpCredential.tenant_id == tenant_id, AgentMcpCredential.agent_id == agent_id)
        .order_by(AgentMcpCredential.created_at)
    )
    return tuple((identity, url, updated_at) for identity, url, updated_at in result)


async def delete_credential(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
) -> bool:
    """Delete the credential for one server. ``True`` when a row was removed.

    Matches every row for the same server in `canonical_mcp_url` form: rows
    written by the setup panel kept the URL as typed.
    """
    result = await session.execute(
        select(AgentMcpCredential).where(
            AgentMcpCredential.tenant_id == tenant_id,
            AgentMcpCredential.agent_id == agent_id,
        )
    )
    rows = [orm for orm in result.scalars() if same_mcp_url(orm.mcp_server_url, mcp_server_url)]
    for orm in rows:
        await session.delete(orm)
    return bool(rows)


async def list_connection_metadata(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> list[tuple[uuid.UUID, str, str | None, str]]:
    """Read connection owners, kinds, names and endpoints across the workspace."""
    credentials = await session.execute(
        select(AgentMcpCredential.agent_id, AgentMcpCredential.mcp_server_url).where(
            AgentMcpCredential.tenant_id == tenant_id
        )
    )
    found: list[tuple[uuid.UUID, str, str | None, str]] = [
        (agent, "credential", None, url) for agent, url in credentials.tuples()
    ]
    connectors = await session.execute(
        select(ConnectorToken.agent_id, ConnectorToken.server_url).where(
            ConnectorToken.tenant_id == tenant_id
        )
    )
    found.extend((agent, "connector", None, url) for agent, url in connectors.tuples())
    flows = await session.execute(
        select(
            McpOAuthFlow.account_id,
            McpOAuthFlow.agent_id,
            McpOAuthFlow.server_name,
            McpOAuthFlow.mcp_server_url,
        )
        .where(McpOAuthFlow.tenant_id == tenant_id, McpOAuthFlow.completed_at.is_not(None))
        .order_by(McpOAuthFlow.completed_at.desc())
    )
    seen: set[tuple[uuid.UUID, uuid.UUID, str]] = set()
    for account, agent, name, url in flows.tuples():
        identity = account, agent, url.rstrip("/")
        if identity not in seen:
            seen.add(identity)
            found.append((agent, "sign-in", name, url))
    return found
