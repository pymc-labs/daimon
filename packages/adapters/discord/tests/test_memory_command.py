"""/memory forget-mine command and resolution wiring."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
from daimon.adapters.discord.commands.memory import VIEWS_GONE, MemoryCog, _resolve_agent
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.memory_store import selfhosted_store
from daimon.core.stores.agent_memory_stores import insert_memory_store
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.selfhosted_memory import personal_scope
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import bare_settings
from discord.ext import commands
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec as RecordAgentSpec
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
)

GUILD_ID = 123456789


def _interaction(runtime: DiscordRuntime) -> MagicMock:
    interaction = MagicMock()
    interaction.client.runtime = runtime
    interaction.guild_id = GUILD_ID
    interaction.channel_id = 42
    interaction.user.id = 777
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    return interaction


async def _setup(
    db_session, db_session_factory, *, seed: dict[str, str], opened: list[str] | None = None
):
    """Create tenant + MA agent + channel-resolvable config + bound store."""
    # make_tenant derives tenant_id from (platform, workspace_id) itself — it
    # doesn't take an id= override — so passing the same workspace_id the
    # command derives from (str(GUILD_ID)) with the default platform="discord"
    # reproduces the exact tenant_id the command will compute.
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
    tenant = await make_tenant(db_session, workspace_id=str(GUILD_ID))
    assert tenant.id == tenant_id
    mem_state = FakeMemoryStoreState()
    upstream = combine_handlers(make_fake_memory_store_handler(mem_state), make_fake_ma_handler())

    def handler(request: httpx.Request) -> httpx.Response:
        if (
            opened is not None
            and request.method == "GET"
            and request.url.path.startswith("/v1/memory_stores/")
        ):
            opened.append(str(request.url))
        return upstream(request)

    client = build_fake_anthropic(handler)
    agent = await client.beta.agents.create(
        name="daimon",
        model="claude-sonnet-4-6",
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": "daimon"},
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id))
    store = await client.beta.memory_stores.create(name="m", description="d")
    for path, content in seed.items():
        await client.beta.memory_stores.memories.create(store.id, path=path, content=content)
    await insert_memory_store(
        db_session, tenant_id=tenant_id, agent_id=agent_uuid, memory_store_id=store.id
    )
    await db_session.commit()

    runtime = MagicMock(spec=DiscordRuntime)
    runtime.anthropic = client
    runtime.sessionmaker = db_session_factory
    runtime.settings = bare_settings()
    runtime.turn_deps = MagicMock(membership_resolver=None)
    # deployment_default supplies agent_name when no channel/tenant override exists
    from daimon.core.scope import DeploymentDefault

    runtime.deployment_default = DeploymentDefault(agent_name="daimon", environment_name="default")
    return runtime


async def _seed_personal(db_session, runtime, *, user_id: int, files: dict[str, str]) -> str:
    """Bind a personal store for the member `user_id`, as their first chat session would."""
    from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
    from daimon.core.stores.identity import get_or_create_platform_principal

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
    agent = await find_agent_by_daimon_tag(runtime.anthropic, tenant_id=tenant_id, name="daimon")
    assert agent is not None
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant_id, platform="discord", external_id=str(user_id)
    )
    store = await runtime.anthropic.beta.memory_stores.create(name=f"personal {user_id}")
    for path, content in files.items():
        await runtime.anthropic.beta.memory_stores.memories.create(
            store.id, path=path, content=content
        )
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
        account_id=principal.account_id,
        memory_store_id=store.id,
    )
    await db_session.commit()
    return store.id


async def _paths(runtime, store_id: str) -> list[str]:
    page = await runtime.anthropic.beta.memory_stores.memories.list(store_id, path_prefix="/")
    return sorted([item.path async for item in page])


async def _say(runtime, *, user_id: int, path: str | None) -> str:
    cog = MemoryCog(MagicMock())
    interaction = _interaction(runtime)
    interaction.user.id = user_id
    await cog.memory.callback(cog, interaction, path=path)
    sent = interaction.followup.send.call_args
    assert sent.kwargs.get("ephemeral") is True
    # The erasure result is a card and never contains stored content.
    return (
        sent.args[0]
        if sent.args
        else "\n".join(component_text(sent.kwargs["view"].to_components()))
    )


async def test_only_forgetting_is_available_and_old_forms_explain_the_change(
    db_session, db_session_factory
) -> None:
    assert MemoryCog.memory.name == "memory"
    assert MemoryCog.memory.guild_only is True
    bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
    await bot.add_cog(MemoryCog(bot))
    registered = bot.tree.get_command("memory")
    assert registered is not None
    assert registered.to_dict(bot.tree)["dm_permission"] is False
    await bot.close()
    runtime = await _setup(db_session, db_session_factory, seed={"/team.md": "shared secret"})
    for path in (None, "mine", "/team.md", "mine /team.md"):
        assert await _say(runtime, user_id=777, path=path) == VIEWS_GONE


async def test_forget_mine_clears_only_the_invokers_notes_without_displaying_them(
    db_session, db_session_factory
) -> None:
    import re

    from daimon.core.stores.agent_memory_stores import get_personal_memory_store_id
    from daimon.core.stores.identity import find_platform_principal

    runtime = await _setup(db_session, db_session_factory, seed={"/team.md": "shared secret"})
    mine = await _seed_personal(
        db_session, runtime, user_id=777, files={"/style.md": "private secret"}
    )
    theirs = await _seed_personal(
        db_session, runtime, user_id=888, files={"/other.md": "someone else"}
    )
    asked = await _say(runtime, user_id=777, path="forget-mine")
    assert "/style.md" not in asked and "private secret" not in asked
    assert "/team.md" not in asked and "shared secret" not in asked
    found = re.search(r"forget-mine ([0-9a-f]{6})", asked)
    assert found is not None
    assert await _paths(runtime, mine) == ["/style.md"]
    wrong_person = await _say(runtime, user_id=888, path=f"forget-mine {found.group(1)}")
    assert "Nothing was deleted" in wrong_person
    assert await _paths(runtime, mine) == ["/style.md"]
    assert await _paths(runtime, theirs) == ["/other.md"]
    done = await _say(runtime, user_id=777, path=f"forget-mine {found.group(1)}")
    assert "/style.md" not in done and "private secret" not in done
    assert await _paths(runtime, mine) == []
    assert await _paths(runtime, theirs) == ["/other.md"]
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
    async with db_session_factory() as session:
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="discord", external_id="777"
        )
        assert principal is not None
        (agent,) = [a async for a in runtime.anthropic.beta.agents.list() if a.name == "daimon"]
        assert (
            await get_personal_memory_store_id(
                session,
                tenant_id=tenant_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
                account_id=principal.account_id,
            )
            == mine
        )


async def test_self_hosted_agent_resolves_its_own_store_for_forgetting(
    db_session, db_session_factory
) -> None:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
    await make_tenant(db_session, workspace_id=str(GUILD_ID))
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant_id, platform="discord", external_id="777"
    )
    await db_session.commit()
    record = await create_owned_record(
        db_session_factory,
        RecordAgentSpec(name="daimon", model=ModelRef(provider="selfhosted", id="test-model")),
        scope=owned_scope(tenant_id, None),
        tenant_id=tenant_id,
    )
    store = await selfhosted_store(
        db_session_factory,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(record.id)),
        scope=personal_scope(principal.account_id),
        create=True,
        account_id=principal.account_id,
    )
    assert store is not None and await store.create("/mine.md", "private")
    runtime = MagicMock(spec=DiscordRuntime)
    runtime.anthropic = build_fake_anthropic(make_fake_ma_handler())
    runtime.sessionmaker = db_session_factory
    runtime.settings = bare_settings()
    runtime.turn_deps = MagicMock(membership_resolver=None)
    from daimon.core.scope import DeploymentDefault

    runtime.deployment_default = DeploymentDefault(agent_name="daimon", environment_name="default")
    resolved = await _resolve_agent(runtime, _interaction(runtime))
    assert resolved is not None and resolved.daimon_memory
    asked = await _say(runtime, user_id=777, path="forget-mine")
    import re

    code = re.search(r"forget-mine ([0-9a-f]{6})", asked)
    assert code is not None and [row.path for row in await store.records()] == ["/mine.md"]
    done = await _say(runtime, user_id=777, path=f"forget-mine {code.group(1)}")
    assert "Deleted 1 file" in done
    assert await store.records() == []


async def test_forget_mine_in_a_shared_channel_keeps_personal_notes(
    db_session, db_session_factory
) -> None:
    from daimon.core.stores.shared_channels import mark_channel_shared

    runtime = await _setup(db_session, db_session_factory, seed={"/team.md": "team"})
    mine = await _seed_personal(db_session, runtime, user_id=777, files={"/mine.md": "private"})
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
    await mark_channel_shared(
        db_session, tenant_id=tenant_id, platform="discord", channel_id="42", source="platform"
    )
    await db_session.commit()
    for arg in ("forget-mine", "forget-mine abcdef"):
        text = await _say(runtime, user_id=777, path=arg)
        assert text == "Personal notes aren't used in this channel."
        assert "/mine.md" not in text and "private" not in text
    assert await _paths(runtime, mine) == ["/mine.md"]


async def test_forget_mine_does_not_find_an_agent_hidden_from_this_channel(
    db_session, db_session_factory
) -> None:
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    opened: list[str] = []
    runtime = await _setup(db_session, db_session_factory, seed={"/team.md": "team"}, opened=opened)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
    await set_access_policy(
        db_session,
        tenant_id=tenant_id,
        policy=TenantAccessPolicy(channel_rules={"42": ChannelRule(readers="own", writers="own")}),
    )
    await db_session.commit()
    text = await _say(runtime, user_id=777, path="forget-mine")
    assert "No agent" in text
    assert "/team.md" not in text and "team" not in text
    assert opened == []
