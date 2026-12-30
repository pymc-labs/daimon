"""A person's own data in a workspace: only theirs, never through an agent key."""

from __future__ import annotations

import datetime as dt
import uuid
from typing import cast

import pytest
from anthropic import AsyncAnthropic
from daimon.core.authz import Subject
from daimon.core.coding_keys import list_my_coding_keys, revoke_my_coding_key
from daimon.core.memory_store import selfhosted_store
from daimon.core.profile import (
    ProfileRefused,
    disconnect_token,
    forget_personal_memory,
    list_connections,
    list_erasable_memory_agents,
    resolve_agent_names,
)
from daimon.core.stores.agent_memory_stores import (
    insert_personal_memory_store,
    mark_personal_memory_store_archived,
)
from daimon.core.stores.mcp_tokens import create_mcp_token_row
from daimon.core.stores.microsoft_user_tokens import (
    count_microsoft_user_tokens,
    upsert_microsoft_user_token,
)
from daimon.core.stores.selfhosted_memory import personal_scope
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = dt.datetime(2026, 11, 3, 12, 0, tzinfo=dt.UTC)
ME = Subject()


async def test_forget_clears_only_that_agents_memory(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    me = await make_account(db_session, tenant=tenant)
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    agents = (uuid.uuid4(), uuid.uuid4())
    stores: list[str] = []
    for agent in agents:
        store = await client.beta.memory_stores.create(name="p", description="d")
        await client.beta.memory_stores.memories.create(store.id, path="/a.md", content="x")
        await insert_personal_memory_store(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent,
            account_id=me.id,
            memory_store_id=store.id,
        )
        stores.append(store.id)

    removed = await forget_personal_memory(
        db_session, client, subject=ME, tenant_id=tenant.id, account_id=me.id, agent_id=agents[0]
    )
    assert removed == 1, "one file went"
    assert state.memories[stores[0]] == [], "that agent's memory is empty"
    assert len(state.memories[stores[1]]) == 1, "the other agent's memory is untouched"


async def test_self_hosted_personal_memory_forgets_with_no_anthropic_call(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A self-hosted agent's personal memory forgets the same way."""
    tenant = await make_tenant(db_session, platform="discord")
    me = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent = uuid.uuid4()
    store = await selfhosted_store(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent,
        scope=personal_scope(me.id),
        create=True,
        account_id=me.id,
    )
    assert store is not None and await store.create("/a.md", "x"), "seeded"
    no_anthropic = cast(AsyncAnthropic, object())  # any call would fail

    refs = await list_erasable_memory_agents(
        db_session_factory,
        None,
        subject=ME,
        tenant_id=tenant.id,
        account_id=me.id,
        records=db_session_factory,
    )
    assert [(ref.id, ref.name) for ref in refs] == [(str(agent), "Removed agent")]

    removed = await forget_personal_memory(
        db_session, no_anthropic, subject=ME, tenant_id=tenant.id, account_id=me.id, agent_id=agent
    )
    await db_session.commit()
    assert removed == 1 and await store.records() == [], "forgotten"


async def test_erasable_agents_are_the_union_of_only_own_live_pointer_rows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    me, other = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    shared, provider_only, archived, other_only, other_provider = [uuid.uuid4() for _ in range(5)]
    for agent_id, account_id in (
        (shared, me.id),
        (provider_only, me.id),
        (archived, me.id),
        (other_provider, other.id),
    ):
        await insert_personal_memory_store(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=account_id,
            memory_store_id=f"memstore_{agent_id.hex}",
        )
    await mark_personal_memory_store_archived(
        db_session, tenant_id=tenant.id, agent_id=archived, account_id=me.id
    )
    await db_session.commit()
    for agent_id, account_id in ((shared, me.id), (other_only, other.id)):
        store = await selfhosted_store(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            scope=personal_scope(account_id),
            create=True,
            account_id=account_id,
        )
        assert store is not None and await store.create("/secret.md", "private")

    refs = await list_erasable_memory_agents(
        db_session_factory,
        None,
        subject=ME,
        tenant_id=tenant.id,
        account_id=me.id,
        records=db_session_factory,
    )
    assert {ref.id for ref in refs} == {str(shared), str(provider_only)}
    assert all(ref.name == "Removed agent" for ref in refs)
    assert "/secret.md" not in repr(refs)


async def test_forgetting_with_an_agent_the_person_has_no_memory_with_refuses(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    me = await make_account(db_session, tenant=tenant)
    client = build_fake_anthropic(make_fake_memory_store_handler(FakeMemoryStoreState()))
    with pytest.raises(ProfileRefused):
        await forget_personal_memory(
            db_session,
            client,
            subject=ME,
            tenant_id=tenant.id,
            account_id=me.id,
            agent_id=uuid.uuid4(),
        )


async def test_a_memory_store_the_provider_no_longer_has_refuses_forgetting(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    me = await make_account(db_session, tenant=tenant)
    client = build_fake_anthropic(make_fake_memory_store_handler(FakeMemoryStoreState()))
    agent = uuid.uuid4()
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent,
        account_id=me.id,
        memory_store_id="memstore_gone",
    )
    with pytest.raises(ProfileRefused):
        await forget_personal_memory(
            db_session, client, subject=ME, tenant_id=tenant.id, account_id=me.id, agent_id=agent
        )


async def test_an_agent_key_manages_no_personal_data(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    me = await make_account(db_session, tenant=tenant)
    key = Subject(via_agent_key=True)
    with pytest.raises(ProfileRefused):
        await list_connections(db_session, subject=key, tenant_id=tenant.id, account_id=me.id)
    with pytest.raises(ProfileRefused):
        await list_erasable_memory_agents(
            db_session_factory, None, subject=key, tenant_id=tenant.id, account_id=me.id
        )
    with pytest.raises(ProfileRefused):
        await disconnect_token(
            db_session, subject=key, tenant_id=tenant.id, account_id=me.id, kind="microsoft"
        )


async def test_disconnecting_microsoft_deletes_only_the_persons_own_token(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="teams", workspace_id="org-1")
    me = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    for account, user in ((me, "u-me"), (other, "u-other")):
        await make_platform_principal(
            db_session, platform="teams", external_id=user, tenant=tenant, account=account
        )
        await upsert_microsoft_user_token(
            db_session,
            tenant_id=tenant.id,
            user_id=user,
            encrypted_refresh_token=b"enc",
            scopes="mail",
            now=NOW,
        )

    shown = await list_connections(db_session, subject=ME, tenant_id=tenant.id, account_id=me.id)
    assert [c.kind for c in shown] == ["microsoft"], "the person sees their saved account"

    gone = await disconnect_token(
        db_session, subject=ME, tenant_id=tenant.id, account_id=me.id, kind="microsoft"
    )
    assert gone == 1, "one token went"
    assert await count_microsoft_user_tokens(db_session, tenant_id=tenant.id, user_id="u-me") == 0
    assert (
        await count_microsoft_user_tokens(db_session, tenant_id=tenant.id, user_id="u-other") == 1
    ), "another person's token stays"


async def test_my_coding_keys_list_and_revoke_only_my_own(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    me = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    jtis: dict[str, uuid.UUID] = {}
    for name, account in (("mine", me), ("theirs", other)):
        jtis[name] = uuid.uuid4()
        await create_mcp_token_row(
            db_session,
            jti=jtis[name],
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=str(uuid.uuid4()),
            label=None,
            created_at=NOW,
            purpose="coding",
        )
    listed = await list_my_coding_keys(db_session, tenant_id=tenant.id, account_id=me.id, now=NOW)
    assert [k.jti for k in listed] == [jtis["mine"]], "only my key lists"

    for name, expected in (("theirs", False), ("mine", True)):
        done = await revoke_my_coding_key(
            db_session, jti=jtis[name], tenant_id=tenant.id, account_id=me.id, now=NOW
        )
        assert done is expected, f"revoking {name} returns {expected}"
    assert (
        await list_my_coding_keys(db_session, tenant_id=tenant.id, account_id=me.id, now=NOW) == []
    )


async def test_pointer_session_is_closed_before_provider_name_lookup(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_engine: AsyncEngine,
) -> None:
    from daimon.core.ma_identity import derive_agent_uuid

    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        me = await make_account(session, tenant=tenant)
    observed: list[int] = []
    watching = False
    ma_handler = make_fake_ma_handler()

    def handler(request):
        if watching and request.method == "GET" and "/agents" in request.url.path:
            observed.append(db_engine.sync_engine.pool.checkedout())
        return ma_handler(request)

    client = build_fake_anthropic(handler)
    agent = await client.beta.agents.create(
        name="helper",
        model="claude-sonnet-4-6",
        metadata={"daimon_tenant": str(tenant.id), "daimon_name": "helper"},
    )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    async with committing_sessionmaker.begin() as session:
        await insert_personal_memory_store(
            session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=me.id,
            memory_store_id="memstore_unused",
        )
    watching = True
    refs = await list_erasable_memory_agents(
        committing_sessionmaker,
        client,
        subject=ME,
        tenant_id=tenant.id,
        account_id=me.id,
        records=committing_sessionmaker,
    )
    assert refs[0].name == "helper"
    assert observed and all(count == 0 for count in observed), observed


async def test_name_lookup_without_a_catalog_returns_no_names() -> None:
    import httpx

    tenant_id, agent_id = uuid.uuid4(), uuid.uuid4()
    assert await resolve_agent_names(None, tenant_id=tenant_id, agent_ids={agent_id}) == {}
    client = build_fake_anthropic(
        lambda _request: httpx.Response(400, json={"error": {"message": "unavailable"}})
    )
    assert await resolve_agent_names(client, tenant_id=tenant_id, agent_ids={agent_id}) == {}
