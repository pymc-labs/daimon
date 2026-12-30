"""A revision view must answer exactly as the database does after saving its row."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.stores import agent_backends
from daimon.core.stores.domain import AgentBackendRevision
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.parametrize(
    "state",
    [
        "empty",
        "existing",
        "same_name_other_id",
        "later_same_name_other_id",
        "equal_created_at",
        "renamed",
        "other_tenant",
        "local",
        "id_not_asked",
        "same",
    ],
)
async def test_revision_view_equals_saving_the_same_row(
    db_session: AsyncSession, state: str
) -> None:
    tenant = await make_tenant(db_session)
    agent_id = uuid.UUID(int=1)
    other_id = uuid.UUID(int=2)
    old: AgentBackendRevision | None = None
    if state != "empty":
        old = await agent_backends.put_revision(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            local=1,
            backend="openai",
            agent_name="Old Name" if state == "renamed" else "Data Analyst",
            digest="old",
            previous_local=None,
            preview_digest="old",
        )
    tie = datetime.now(UTC)
    if state in {"same_name_other_id", "later_same_name_other_id", "equal_created_at"}:
        await agent_backends.put_revision(
            db_session,
            tenant_id=tenant.id,
            agent_id=other_id,
            local=1,
            backend="openai",
            agent_name="Data Analyst",
            digest="other",
            previous_local=None,
            preview_digest="other",
            created_at=(
                tie
                if state == "equal_created_at"
                else tie + timedelta(days=1)
                if state == "later_same_name_other_id"
                else None
            ),
        )
    if state == "same":
        assert old is not None
        row = old
    else:
        row = AgentBackendRevision(
            tenant_id=tenant.id,
            agent_id=agent_id,
            local=1 if state == "empty" else 2,
            backend="gemini",
            model="gemini-3.8-flash",
            profile="gemini.inline_reuse",
            agent_name="Data Analyst",
            digest="new",
            previous_local=None if state == "empty" else 1,
            preview_digest="new",
            created_at=tie if state == "equal_created_at" else datetime.now(UTC),
        )
    from daimon.core.stores.agent_backends import revision_view, save_revision

    query_tenant = uuid.uuid4() if state == "other_tenant" else tenant.id

    async def reads() -> tuple[object, ...]:
        return (
            await agent_backends.current(
                db_session, query_tenant, agent_id, local=1 if state == "local" else None
            ),
            await agent_backends.current_many(
                db_session,
                query_tenant,
                [other_id] if state == "id_not_asked" else [agent_id, other_id],
            ),
            await agent_backends.has_backend_preference_by_name(
                db_session, tenant_id=query_tenant, agent_name="Data Analyst", backend="gemini"
            ),
            await agent_backends.has_backend_preference_by_name(
                db_session, tenant_id=query_tenant, agent_name="Old Name", backend="openai"
            ),
            await agent_backends.current_by_name(
                db_session, tenant_id=query_tenant, agent_name="Data Analyst"
            ),
        )

    before = await reads()
    async with revision_view(db_session, None if state == "same" else row):
        if state == "same":
            assert "agent_backend_revision_view" not in db_session.info
        proposed = await reads()
    assert await reads() == before, "leaving the view restores the snapshot's ordinary read"
    if state != "same":
        await save_revision(db_session, row)
    assert proposed == await reads()


async def test_revision_view_refuses_a_revision_write(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    row = AgentBackendRevision(
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        local=1,
        backend="gemini",
        agent_name="Data Analyst",
        digest="new",
        previous_local=None,
        preview_digest="new",
        created_at=datetime.now(UTC),
    )
    from daimon.core.stores.agent_backends import revision_view

    async with revision_view(db_session, row) as session:
        with pytest.raises(ValueError, match="revision view is read-only"):
            await agent_backends.put_revision(
                session,
                tenant_id=tenant.id,
                agent_id=row.agent_id,
                local=1,
                backend="gemini",
                agent_name=row.agent_name,
                digest=row.digest,
                previous_local=None,
                preview_digest=row.preview_digest,
            )
