"""Daimon-owned memory stores for self-hosted agents: archiving an agent and deleting a tenant."""

from __future__ import annotations

import uuid
from typing import cast

from anthropic import AsyncAnthropic
from daimon.core.memory_resource import archive_memory_store_for_agent
from daimon.core.memory_store import selfhosted_store
from daimon.core.stores import selfhosted_memory
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, personal_scope
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _seed(
    factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, account_id: uuid.UUID
) -> uuid.UUID:
    """An agent with one shared and one personal memory; returns its id."""
    agent_id = uuid.uuid4()
    for scope, owner in ((SHARED_SCOPE, None), (personal_scope(account_id), account_id)):
        store = await selfhosted_store(
            factory,
            tenant_id=tenant_id,
            agent_id=agent_id,
            scope=scope,
            create=True,
            account_id=owner,
        )
        assert store is not None and await store.create("/a.md", "x"), f"seeded {scope}"
    return agent_id


async def test_archiving_an_agent_retires_its_stores_and_erasure_still_finds_them(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Archive stamps every live store, touches no Anthropic store, and keeps personal
    memories countable for a later erasure."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = await _seed(db_session_factory, tenant.id, account.id)

    # Any Anthropic call would fail on this stand-in.
    no_anthropic = cast(AsyncAnthropic, object())
    await archive_memory_store_for_agent(
        no_anthropic, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
    )

    async with db_session_factory() as session:
        for scope in (SHARED_SCOPE, personal_scope(account.id)):
            found = await selfhosted_memory.get_store_id(
                session, tenant_id=tenant.id, agent_id=agent_id, scope=scope
            )
            assert found is None, f"{scope} store archived"
        count = await selfhosted_memory.count_for_account(session, account_id=account.id)
    assert count == 1, "the archived personal memory is still found by person"
    fresh = await selfhosted_store(
        db_session_factory, tenant_id=tenant.id, agent_id=agent_id, scope=SHARED_SCOPE, create=True
    )
    assert fresh is not None and await fresh.records() == [], "a new store starts empty"


async def test_deleting_a_tenant_deletes_its_memory(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Both tables cascade from the tenant, so nothing outlives a deleted workspace."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    await _seed(db_session_factory, tenant.id, account.id)

    async with db_session_factory() as session, session.begin():
        await delete_tenant(session, tenant_id=tenant.id, doors=())

    async with db_session_factory() as session:
        shared = await selfhosted_memory.list_shared_stores(session, tenant_id=tenant.id)
        personal = await selfhosted_memory.count_for_account(session, account_id=account.id)
    assert (shared, personal) == ([], 0), "stores and memories gone with the tenant"
