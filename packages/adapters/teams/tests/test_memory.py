"""The `memory` command, driven through the real SDK route against a fake MA memory store."""

from __future__ import annotations

import asyncio
import json
import re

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
        start = len(fake.activity_requests)
        for n, text in enumerate(texts):
            await post_activity(
                service, make_message_activity(text=text, activity_id=f"a-{start + n}")
            )
            async with asyncio.timeout(10):
                while len(fake.activity_requests) == start + n:
                    await asyncio.sleep(0.01)
    return [json.dumps(r.body, ensure_ascii=False) for r in fake.activity_requests[start:]]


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
    invalid, old_mine, old_path, preview = await _replies(
        db_session_factory,
        teams_api_fake,
        anthropic,
        [
            "memory",
            "memory mine",
            "memory /team.md",
            "memory forget-mine",
        ],
    )
    code = re.search(r"memory forget-mine ([0-9a-f]{6})", preview)
    assert code is not None
    before_confirm = await anthropic.beta.memory_stores.memories.list(mine, path_prefix="/")
    assert [item.path async for item in before_confirm] == ["/style.md"]
    (done,) = await _replies(
        db_session_factory,
        teams_api_fake,
        anthropic,
        [f"memory forget-mine {code.group(1)}"],
    )
    for answer in (invalid, old_mine, old_path):
        assert "Memory views are gone." in answer and "forget-mine" in answer
    for answer in (invalid, preview):
        assert "/team.md" not in answer and "shared secret" not in answer
        assert "/style.md" not in answer and "private secret" not in answer
    assert code.group(1) in preview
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


async def test_forget_mine_in_a_shared_channel_stays_held_even_if_answered_in_a_dm(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from unittest.mock import AsyncMock

    from daimon.adapters.teams.commands import CommandContext
    from daimon.adapters.teams.memory import show_memory
    from daimon.core.stores.shared_channels import mark_channel_shared

    from .conftest import AAD_OBJECT_ID, CHANNEL_ID, make_inbound

    anthropic = await _anthropic(db_session_factory, {"/team.md": "team"})
    mine = await _seed_personal(
        db_session_factory,
        anthropic,
        aad_object_id=AAD_OBJECT_ID,
        files={"/mine.md": "private"},
    )
    async with db_session_factory.begin() as session:
        await mark_channel_shared(
            session,
            tenant_id=TENANT,
            platform="teams",
            channel_id=CHANNEL_ID,
            source="platform",
        )
    asked = make_inbound("memory forget-mine", conversation=CHANNEL_ID, kind="channel")
    dm = make_inbound("memory forget-mine", conversation="a:direct", kind="dm")
    for inbound, asked_in in ((asked, None), (dm, asked)):
        sent = AsyncMock()
        await show_memory(
            CommandContext(
                inbound=inbound,
                tenant_id=TENANT,
                args="forget-mine",
                is_admin=False,
                runtime=build_teams_runtime(db_session_factory, anthropic=anthropic),
                send=sent,
                asked_in=asked_in,
            )
        )
        text = json.dumps(sent.await_args.args[0].model_dump(by_alias=True))
        assert "Personal notes aren't used in this channel." in text
        assert "/mine.md" not in text and "private" not in text
    records = await anthropic.beta.memory_stores.memories.list(mine, path_prefix="/")
    assert [row.path async for row in records] == ["/mine.md"]


async def test_forget_mine_does_not_find_an_agent_hidden_from_this_channel(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from unittest.mock import AsyncMock

    from daimon.adapters.teams.commands import CommandContext
    from daimon.adapters.teams.memory import show_memory
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    from .conftest import CHANNEL_ID, make_inbound

    anthropic = await _anthropic(db_session_factory, {"/team.md": "team"})
    async with db_session_factory.begin() as session:
        await set_access_policy(
            session,
            tenant_id=TENANT,
            policy=TenantAccessPolicy(
                channel_rules={CHANNEL_ID: ChannelRule(readers="own", writers="own")}
            ),
        )
    sent = AsyncMock()
    await show_memory(
        CommandContext(
            inbound=make_inbound("memory forget-mine", conversation=CHANNEL_ID, kind="channel"),
            tenant_id=TENANT,
            args="forget-mine",
            is_admin=False,
            runtime=build_teams_runtime(db_session_factory, anthropic=anthropic),
            send=sent,
        )
    )
    text = json.dumps(sent.await_args.args[0].model_dump(by_alias=True))
    assert "No agent is available here." in text
    assert "/team.md" not in text


async def test_forget_mine_uses_the_channels_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from unittest.mock import AsyncMock

    from daimon.adapters.teams.commands import CommandContext
    from daimon.adapters.teams.memory import show_memory
    from daimon.core.scope import ChannelScopeRef
    from daimon.core.stores.scoped_config_write import set_fields

    from .conftest import CHANNEL_ID, make_inbound

    anthropic = await _anthropic(db_session_factory, None, name="helper")
    async with db_session_factory.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=TENANT, channel_id=CHANNEL_ID),
            tenant_id=TENANT,
            agent_name="helper",
        )
    sent = AsyncMock()
    await show_memory(
        CommandContext(
            inbound=make_inbound("memory forget-mine", conversation=CHANNEL_ID, kind="channel"),
            tenant_id=TENANT,
            args="forget-mine",
            is_admin=False,
            runtime=build_teams_runtime(db_session_factory, anthropic=anthropic),
            send=sent,
        )
    )
    text = json.dumps(sent.await_args.args[0].model_dump(by_alias=True))
    assert "no personal memory with helper" in text
