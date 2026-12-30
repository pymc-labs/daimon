"""Row reads for the live contained-run checks."""

from __future__ import annotations

import uuid

from daimon.core._models import (
    ConnectionApproval,
    ConnectionTool,
    LeadIntakeExecution,
    SelfHostedAgentRecord,
    TaskContinuation,
)
from daimon.core.stores.connection_consents import ConsentKey, held
from daimon.core.stores.connections import list_connections
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX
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
    run_kind: str,
    run_id: uuid.UUID,
) -> bool:
    from daimon.core.call_place import CallPlace, of_bound_key, of_personal
    from daimon.core.connections.agent_use import room_of, works_in

    connections = [
        row
        for row in await list_connections(session, tenant_id=tenant_id)
        if row.key == server or row.signed_server == server
    ]
    if len(connections) > 1:
        return False
    if not connections:
        return not require_connection and not require_consent
    connection = connections[0]
    if prepared_url is not None and connection.url != prepared_url:
        return False
    if connection.paused or connection.withdrawn:
        return False
    if channel_id is not None and channel_id.startswith(DM_SCOPE_PREFIX):
        place = of_personal(tenant_id, person=account_id)
    elif channel_id is not None and platform is not None:
        room_id = channel_id
        if run_kind == "watch_report":
            wake = await watch_row(session, tenant_id=tenant_id, watch_id=run_id)
            if wake is None:
                return False
            room_id = wake.parent_channel_id
        place = of_bound_key(
            tenant_id, platform=platform, person=account_id, room=room_id, held=None
        )
    else:
        place = CallPlace.unknown(tenant_id, platform or "")
    if not works_in(connection, place, room_of(place, None, None, {})):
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
    return connection_id in await held(
        session,
        ConsentKey(tenant_id, account_id, agent_id, platform, channel_id),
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
    connections = [
        row
        for row in await list_connections(session, tenant_id=tenant_id)
        if row.key == server or row.signed_server == server
    ]
    return len(connections) == 1 and await _has_consent(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        connection_id=connections[0].id,
        platform=platform,
        channel_id=channel_id,
    )


async def connection_for_server(
    session: AsyncSession, *, tenant_id: uuid.UUID, server: str
) -> bool:
    connections = [
        row
        for row in await list_connections(session, tenant_id=tenant_id)
        if row.key == server or row.signed_server == server
    ]
    return len(connections) == 1
