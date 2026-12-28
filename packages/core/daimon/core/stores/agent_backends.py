"""Persistence for backend preferences; callers own the policy fence/transaction."""

from __future__ import annotations

import uuid
from collections.abc import Collection

from daimon.core._models import Account, AgentBackendRevisionRecord, Tenant
from daimon.core.stores import read_persisted_columns
from daimon.core.stores.domain import AgentBackendRevision, HostRule
from mux.contracts.ids import Provider
from pydantic import JsonValue
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def actor_exists(session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID) -> bool:
    tenant = await session.scalar(
        select(Tenant.id)
        .where(Tenant.id == tenant_id, Tenant.archived_at.is_(None))
        .with_for_update(read=True, key_share=True)
    )
    if tenant is None:
        return False
    return (
        await session.scalar(
            select(Account.id)
            .where(
                Account.id == account_id,
                Account.tenant_id == tenant_id,
            )
            .with_for_update(read=True, key_share=True)
        )
        is not None
    )


async def current(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    local: int | None = None,
    persisted: bool = False,
) -> AgentBackendRevision | None:
    """Use persisted columns for authority; ordinary callers retain ORM semantics."""
    query = select(AgentBackendRevisionRecord).where(
        AgentBackendRevisionRecord.tenant_id == tenant_id,
        AgentBackendRevisionRecord.agent_id == agent_id,
    )
    if local is not None:
        query = query.where(AgentBackendRevisionRecord.local == local)
    query = query.order_by(AgentBackendRevisionRecord.local.desc()).limit(1)
    if persisted:
        row = (await read_persisted_columns(session, query)).mappings().one_or_none()
    else:
        row = await session.scalar(query)
    return AgentBackendRevision.model_validate(row) if row is not None else None


async def current_many(
    session: AsyncSession, tenant_id: uuid.UUID, agent_ids: Collection[uuid.UUID]
) -> dict[uuid.UUID, AgentBackendRevision]:
    """`current` for many agents in one read; an agent with no revision is absent."""
    if not agent_ids:
        return {}
    rows = await session.scalars(
        select(AgentBackendRevisionRecord)
        .where(
            AgentBackendRevisionRecord.tenant_id == tenant_id,
            AgentBackendRevisionRecord.agent_id.in_(list(agent_ids)),
        )
        .distinct(AgentBackendRevisionRecord.agent_id)
        .order_by(AgentBackendRevisionRecord.agent_id, AgentBackendRevisionRecord.local.desc())
    )
    return {row.agent_id: AgentBackendRevision.model_validate(row) for row in rows}


async def has_backend_preference_by_name(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_name: str, backend: Provider
) -> bool:
    """Conservative refusal guard; friendly names must never authorize selection."""
    latest = (
        select(AgentBackendRevisionRecord)
        .where(AgentBackendRevisionRecord.tenant_id == tenant_id)
        .distinct(AgentBackendRevisionRecord.agent_id)
        .order_by(AgentBackendRevisionRecord.agent_id, AgentBackendRevisionRecord.local.desc())
        .subquery()
    )
    return bool(
        await session.scalar(
            select(
                select(latest.c.agent_id)
                .where(latest.c.agent_name == agent_name, latest.c.backend == backend)
                .exists()
            )
        )
    )


async def current_by_name(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_name: str
) -> AgentBackendRevision | None:
    """The latest revision of an agent named `agent_name`; a refusal guard only, as
    `has_backend_preference_by_name`: a friendly name never authorizes."""
    row = await session.scalar(
        select(AgentBackendRevisionRecord)
        .where(
            AgentBackendRevisionRecord.tenant_id == tenant_id,
            AgentBackendRevisionRecord.agent_name == agent_name,
        )
        .order_by(AgentBackendRevisionRecord.created_at.desc())
        .limit(1)
    )
    return AgentBackendRevision.model_validate(row) if row is not None else None


async def put_revision(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    local: int,
    backend: Provider | None,
    digest: str,
    previous_local: int | None,
    agent_name: str,
    preview_digest: str,
    model: str | None = None,
    profile: str | None = None,
    requires: JsonValue | None = None,
    thread_mode: str | None = None,
    effort: str | None = None,
    hosts: HostRule | None = None,
) -> AgentBackendRevision:
    row = AgentBackendRevisionRecord(
        tenant_id=tenant_id,
        agent_id=agent_id,
        local=local,
        backend=backend,
        model=model,
        profile=profile,
        requires=requires,
        thread_mode=thread_mode,
        effort=effort,
        hosts=None if hosts is None or hosts.any_host else hosts.model_dump(mode="json"),
        digest=digest,
        previous_local=previous_local,
        agent_name=agent_name,
        preview_digest=preview_digest,
    )
    session.add(row)
    await session.flush()
    return AgentBackendRevision.model_validate(row)
