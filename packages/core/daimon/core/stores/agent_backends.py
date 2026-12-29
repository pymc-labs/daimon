"""Persistence for backend preferences; callers own the policy fence/transaction."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Collection
from contextlib import asynccontextmanager
from datetime import datetime
from typing import cast

from daimon.core._models import Account, AgentBackendRevisionRecord, Tenant
from daimon.core.stores import read_persisted_columns
from daimon.core.stores.domain import AgentBackendRevision, HostRule
from mux.contracts.ids import Provider
from pydantic import JsonValue
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

_REVISION_VIEW = "agent_backend_revision_view"


@asynccontextmanager
async def revision_view(
    session: AsyncSession, row: AgentBackendRevision | None
) -> AsyncIterator[AsyncSession]:
    """Show one unsaved revision only on this snapshot session, then restore it."""
    if row is None:
        yield session
        return
    if _REVISION_VIEW in session.info:
        raise ValueError("revision view already active")
    session.info[_REVISION_VIEW] = row
    try:
        yield session
    finally:
        del session.info[_REVISION_VIEW]


def _view_row(session: AsyncSession, tenant_id: uuid.UUID) -> AgentBackendRevision | None:
    row = session.info.get(_REVISION_VIEW)
    return row if isinstance(row, AgentBackendRevision) and row.tenant_id == tenant_id else None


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
    view = _view_row(session, tenant_id)
    if view is not None and view.agent_id == agent_id and (local is None or local == view.local):
        return view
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
    result = {row.agent_id: AgentBackendRevision.model_validate(row) for row in rows}
    view = _view_row(session, tenant_id)
    if view is not None and view.agent_id in agent_ids:
        result[view.agent_id] = view
    return result


async def has_backend_preference_by_name(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_name: str, backend: Provider
) -> bool:
    """Conservative refusal guard; friendly names must never authorize selection."""
    view = _view_row(session, tenant_id)
    query = select(AgentBackendRevisionRecord).where(
        AgentBackendRevisionRecord.tenant_id == tenant_id
    )
    if view is not None:
        query = query.where(AgentBackendRevisionRecord.agent_id != view.agent_id)
    latest = (
        query.distinct(AgentBackendRevisionRecord.agent_id)
        .order_by(AgentBackendRevisionRecord.agent_id, AgentBackendRevisionRecord.local.desc())
        .subquery()
    )
    saved_match = bool(
        await session.scalar(
            select(
                select(latest.c.agent_id)
                .where(latest.c.agent_name == agent_name, latest.c.backend == backend)
                .exists()
            )
        )
    )
    return saved_match or bool(
        view is not None and view.agent_name == agent_name and view.backend == backend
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
        .order_by(
            AgentBackendRevisionRecord.created_at.desc(),
            AgentBackendRevisionRecord.agent_id.desc(),
            AgentBackendRevisionRecord.local.desc(),
        )
        .limit(1)
    )
    saved = AgentBackendRevision.model_validate(row) if row is not None else None
    view = _view_row(session, tenant_id)
    if view is None or view.agent_name != agent_name:
        return saved
    if saved is None or (view.created_at, view.agent_id, view.local) > (
        saved.created_at,
        saved.agent_id,
        saved.local,
    ):
        return view
    return saved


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
    created_at: datetime | None = None,
) -> AgentBackendRevision:
    if _REVISION_VIEW in session.info:
        raise ValueError("revision view is read-only")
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
        **({"created_at": created_at} if created_at is not None else {}),
    )
    session.add(row)
    await session.flush()
    return AgentBackendRevision.model_validate(row)


async def save_revision(session: AsyncSession, row: AgentBackendRevision) -> AgentBackendRevision:
    """Persist exactly the row prepared by the switch writer."""
    return await put_revision(
        session,
        tenant_id=row.tenant_id,
        agent_id=row.agent_id,
        local=row.local,
        backend=row.backend,
        model=row.model,
        profile=row.profile,
        requires=cast(JsonValue, row.model_dump(mode="json").get("requires")),
        thread_mode=row.thread_mode,
        effort=row.effort,
        hosts=row.hosts,
        digest=row.digest,
        previous_local=row.previous_local,
        agent_name=row.agent_name,
        preview_digest=row.preview_digest,
        created_at=row.created_at,
    )
