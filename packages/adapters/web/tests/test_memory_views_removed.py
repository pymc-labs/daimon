"""The web agent panel has no route that reads stored notes."""

from __future__ import annotations

from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_memory_stores import insert_memory_store
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    make_fake_memory_store_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import agent_client, agent_people, sign_in_token


async def test_agent_panel_routes_never_open_a_planted_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    state = FakeMemoryStoreState()
    handler = make_fake_memory_store_handler(state)
    store = await build_fake_anthropic(handler).beta.memory_stores.create(name="m")
    opened: list[str] = []

    def read(request, _match):
        opened.append(str(request.url))
        return handler(request)

    agents.router.add("GET", r"/v1/memory_stores/.*", read)
    async with db_session_factory.begin() as db:
        await insert_memory_store(
            db,
            tenant_id=owner.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w"),
            memory_store_id=store.id,
        )
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        for path in (
            "/api/agents/ag_w/knowledge",
            "/api/agents/ag_w/knowledge/paths?store=shared",
            "/api/agents/ag_w/knowledge/content?store=shared&path=/notes.md",
        ):
            assert (await client.get(path)).status_code == 404
    assert opened == []
