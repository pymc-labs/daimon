"""Row reads for the live contained-run checks."""

from __future__ import annotations

import uuid

from daimon.core._models import (
    Connection,
    ConnectionApproval,
    ConnectionConsent,
    ConnectionTool,
    LeadIntakeExecution,
    SelfHostedAgentRecord,
    TaskContinuation,
)
from daimon.core.stores.domain import TaskContinuationRow
from mux.contracts.resources import AgentSpec
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def record_definition(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> AgentSpec | None:
    row = await session.get(SelfHostedAgentRecord, agent_id)
    if row is None or row.tenant_id != tenant_id or row.archived_at is not None:
        return None
    try:
        definition = AgentSpec.model_validate(row.spec)
        names = [server.name for server in definition.mcp_servers or ()]
        return definition if definition.name == row.name and len(names) == len(set(names)) else None
    except ValueError:
        return None


async def private_fire_routine_id(
    session: AsyncSession, *, tenant_id: uuid.UUID, fire_id: uuid.UUID
) -> uuid.UUID | None:
    return await session.scalar(
        select(LeadIntakeExecution.routine_id).where(
            LeadIntakeExecution.id == fire_id,
            LeadIntakeExecution.tenant_id == tenant_id,
        )
    )


async def watch_row(
    session: AsyncSession, *, tenant_id: uuid.UUID, watch_id: uuid.UUID
) -> TaskContinuationRow | None:
    row = await session.scalar(
        select(TaskContinuation).where(
            TaskContinuation.id == watch_id,
            TaskContinuation.tenant_id == tenant_id,
        )
    )
    return None if row is None else TaskContinuationRow.model_validate(row)


async def connector_allows(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    server: str,
    tool: str,
    prepared_url: str | None,
    agent_id: str,
    platform: str | None,
    channel_id: str | None,
    require_consent: bool,
    require_connection: bool,
) -> bool:
    connections = (
        await session.scalars(
            select(Connection).where(
                Connection.tenant_id == tenant_id,
                (Connection.key == server) | (Connection.signed_server == server),
            )
        )
    ).all()
    if len(connections) > 1:
        return False
    if not connections:
        return not require_connection and not require_consent
    connection = connections[0]
    if prepared_url is not None and connection.url != prepared_url:
        return False
    if connection.paused or connection.withdrawn:
        return False
    if require_consent and not await _has_consent(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        connection_id=connection.id,
        platform=platform,
        channel_id=channel_id,
    ):
        return False
    row = await session.get(ConnectionTool, (connection.id, tool))
    if row is not None and row.level in ("none", "ask"):
        return False
    if not connection.preapproved and connection.added_by != account_id:
        approved = await session.get(ConnectionApproval, (connection.id, account_id))
        if approved is None:
            return False
    return True


async def _has_consent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: str,
    connection_id: uuid.UUID,
    platform: str | None,
    channel_id: str | None,
) -> bool:
    if platform is None or channel_id is None:
        return False
    return (
        await session.scalar(
            select(ConnectionConsent.id).where(
                ConnectionConsent.tenant_id == tenant_id,
                ConnectionConsent.account_id == account_id,
                ConnectionConsent.agent_id == agent_id,
                ConnectionConsent.connection_id == connection_id,
                ConnectionConsent.platform == platform,
                ConnectionConsent.place_id == channel_id,
            )
        )
        is not None
    )


async def consent_for_server(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: str,
    server: str,
    platform: str | None,
    channel_id: str | None,
) -> bool:
    connection = await session.scalar(
        select(Connection).where(
            Connection.tenant_id == tenant_id,
            (Connection.key == server) | (Connection.signed_server == server),
        )
    )
    return connection is not None and await _has_consent(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        connection_id=connection.id,
        platform=platform,
        channel_id=channel_id,
    )


async def connection_for_server(
    session: AsyncSession, *, tenant_id: uuid.UUID, server: str
) -> bool:
    return (
        await session.scalar(
            select(Connection.id).where(
                Connection.tenant_id == tenant_id,
                (Connection.key == server) | (Connection.signed_server == server),
            )
        )
        is not None
    )
