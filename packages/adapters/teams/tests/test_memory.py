"""The `memory` command, driven through the real SDK route against a fake MA memory store."""

from __future__ import annotations

import asyncio
import json

import pytest
from anthropic import AsyncAnthropic
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.stores.agent_memory_stores import insert_memory_store
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    ENTRA_TENANT_ID,
    TeamsApiFake,
    build_teams_runtime,
    make_message_activity,
    post_activity,
    running_service,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)


async def _anthropic(
    db_factory: async_sessionmaker[AsyncSession],
    memories: dict[str, str] | None,
    *,
    name: str = "daimon",
) -> AsyncAnthropic:
    """A fake MA with the `daimon` agent and `name`; `memories` seeds `name`'s store,
    None means no store."""
    client = build_fake_anthropic(
        combine_handlers(
            make_fake_memory_store_handler(FakeMemoryStoreState()), make_fake_ma_handler()
        )
    )
    for agent_name in dict.fromkeys(("daimon", name)):
        agent = await client.beta.agents.create(
            name=agent_name,
            model="claude-sonnet-4-6",
            metadata={"daimon_tenant": str(TENANT), "daimon_name": agent_name},
        )
    if memories is not None:
        store = await client.beta.memory_stores.create(name="m", description="d")
        for path, content in memories.items():
            await client.beta.memory_stores.memories.create(store.id, path=path, content=content)
        async with db_factory.begin() as session:
            await insert_memory_store(
                session,
                tenant_id=TENANT,
                agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=str(agent.id)),
                memory_store_id=store.id,
            )
    return client


async def _replies(
    db_factory: async_sessionmaker[AsyncSession],
    fake: TeamsApiFake,
    anthropic: AsyncAnthropic,
    texts: list[str],
) -> list[str]:
    """Send each text into the 1:1 chat; each reply card's JSON, in order."""
    async with running_service(
        build_teams_runtime(db_factory, anthropic=anthropic), fake
    ) as service:
        for n, text in enumerate(texts):
            await post_activity(service, make_message_activity(text=text, activity_id=f"a-{n}"))
            async with asyncio.timeout(10):
                while len(fake.activity_requests) == n:
                    await asyncio.sleep(0.01)
    return [json.dumps(r.body, ensure_ascii=False) for r in fake.activity_requests]


async def _seed_personal(
    db_factory: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    aad_object_id: str,
    files: dict[str, str],
) -> str:
    """Bind a personal store for the Teams user, as their first chat session would."""
    from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
    from daimon.core.stores.identity import get_or_create_platform_principal

    agent = await find_agent_by_daimon_tag(anthropic, tenant_id=TENANT, name="daimon")
    assert agent is not None
    store = await anthropic.beta.memory_stores.create(name=f"personal {aad_object_id}")
    for path, content in files.items():
        await anthropic.beta.memory_stores.memories.create(store.id, path=path, content=content)
    async with db_factory.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=TENANT, platform="teams", external_id=aad_object_id
        )
        await insert_personal_memory_store(
            session,
            tenant_id=TENANT,
            agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=str(agent.id)),
            account_id=principal.account_id,
            memory_store_id=store.id,
        )
    return store.id


async def test_memory_only_forgets_the_senders_notes_without_showing_them(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:

    from .conftest import AAD_OBJECT_ID, OTHER_AAD_OBJECT_ID

    anthropic = await _anthropic(db_session_factory, {"/team.md": "shared secret"})
    mine = await _seed_personal(
        db_session_factory,
        anthropic,
        aad_object_id=AAD_OBJECT_ID,
        files={"/style.md": "private secret"},
    )
    theirs = await _seed_personal(
        db_session_factory,
        anthropic,
        aad_object_id=OTHER_AAD_OBJECT_ID,
        files={"/other.md": "someone else"},
    )
    from daimon.core.memory_store import AnthropicMemoryStore
    from daimon.core.memory_view import MemoryRequest, personal_memory_reply

    prepared = await personal_memory_reply(
        AnthropicMemoryStore(anthropic, mine),
        agent_name="daimon",
        request=MemoryRequest("forget_ask"),
        command="memory",
    )
    assert prepared.hint is not None
    code = prepared.hint.split()[-1]
    invalid, old_mine, old_path, preview, done = await _replies(
        db_session_factory,
        teams_api_fake,
        anthropic,
        [
            "memory",
            "memory mine",
            "memory /team.md",
            "memory forget-mine",
            f"memory forget-mine {code}",
        ],
    )
    for answer in (invalid, old_mine, old_path):
        assert "Memory views are gone." in answer and "forget-mine" in answer
    for answer in (invalid, preview):
        assert "/team.md" not in answer and "shared secret" not in answer
        assert "/style.md" not in answer and "private secret" not in answer
    assert code in preview
    assert "Deleted 1 file" in done
    assert "/style.md" not in done and "private secret" not in done
    remaining = [
        item.path
        async for item in await anthropic.beta.memory_stores.memories.list(mine, path_prefix="/")
    ]
    kept = [
        item.path
        async for item in await anthropic.beta.memory_stores.memories.list(theirs, path_prefix="/")
    ]
    assert remaining == [] and kept == ["/other.md"]
