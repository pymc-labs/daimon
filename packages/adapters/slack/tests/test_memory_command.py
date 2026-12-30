"""Slack /memory only erases the invoking person's notes."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.slack.blockkit import ERROR_COLOR, NEUTRAL_COLOR
from daimon.adapters.slack.memory import handle_memory_command
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.agent_memory_stores import insert_memory_store
from daimon.testing.factories import make_tenant
from daimon.testing.slack_notices import shown_text
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
)
from slack_sdk.errors import SlackApiError

TEAM_ID = "T123"


async def _setup(db_session, db_session_factory, *, seed: dict[str, str]):
    # make_tenant derives tenant_id from (platform, workspace_id) itself — it
    # doesn't take an id= override — so passing the same workspace_id the
    # command derives from (TEAM_ID) with platform="slack" reproduces the
    # exact tenant_id the command will compute (same approach as the Discord
    # /memory tests).
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM_ID)
    tenant = await make_tenant(db_session, platform="slack", workspace_id=TEAM_ID)
    assert tenant.id == tenant_id
    mem_state = FakeMemoryStoreState()
    client = build_fake_anthropic(
        combine_handlers(make_fake_memory_store_handler(mem_state), make_fake_ma_handler())
    )
    agent = await client.beta.agents.create(
        name="daimon",
        model="claude-sonnet-4-6",
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": "daimon"},
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id))
    store = await client.beta.memory_stores.create(name="m", description="d")
    for p, c in seed.items():
        await client.beta.memory_stores.memories.create(store.id, path=p, content=c)
    await insert_memory_store(
        db_session, tenant_id=tenant_id, agent_id=agent_uuid, memory_store_id=store.id
    )
    await db_session.commit()

    runtime = MagicMock(spec=SlackRuntime)
    runtime.anthropic = client
    runtime.sessionmaker = db_session_factory
    runtime.deployment_default = DeploymentDefault(agent_name="daimon", environment_name="default")
    web = MagicMock()
    web.chat_postEphemeral = AsyncMock()
    web.users_info = AsyncMock(return_value={"user": {"team_id": TEAM_ID}})
    web.conversations_info = AsyncMock(return_value={"channel": {"is_ext_shared": False}})
    return runtime, web


def _payload(text: str = "") -> dict[str, str]:
    return {"team_id": TEAM_ID, "user_id": "U1", "channel_id": "C1", "text": text}


async def _seed_personal(db_session, runtime, *, user_id: str, files: dict[str, str]) -> str:
    """Bind a personal store for the Slack user, as their first chat session would."""
    from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
    from daimon.core.stores.identity import get_or_create_platform_principal

    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM_ID)
    agent = await find_agent_by_daimon_tag(runtime.anthropic, tenant_id=tenant_id, name="daimon")
    assert agent is not None
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant_id, platform="slack", external_id=user_id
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


async def test_only_forget_mine_returns_no_stored_paths_or_content(
    db_session, db_session_factory
) -> None:
    import re

    from daimon.core.stores.agent_memory_stores import get_personal_memory_store_id
    from daimon.core.stores.identity import find_platform_principal

    runtime, web = await _setup(db_session, db_session_factory, seed={"/team.md": "shared secret"})
    mine = await _seed_personal(
        db_session, runtime, user_id="U1", files={"/style.md": "private secret"}
    )
    theirs = await _seed_personal(
        db_session, runtime, user_id="U2", files={"/other.md": "someone else"}
    )

    async def say(user_id: str, argument: str) -> str:
        await handle_memory_command(runtime, {**_payload(argument), "user_id": user_id}, web)
        kwargs = web.chat_postEphemeral.call_args.kwargs
        assert kwargs["user"] == user_id
        return shown_text(kwargs)

    async def paths(store_id: str) -> list[str]:
        page = await runtime.anthropic.beta.memory_stores.memories.list(store_id, path_prefix="/")
        return [item.path async for item in page]

    for argument in ("", "mine", "/team.md", "mine /style.md"):
        text = await say("U1", argument)
        assert "Memory views are gone." in text and "forget-mine" in text
        assert "/team.md" not in text and "shared secret" not in text
        assert "/style.md" not in text and "private secret" not in text
    asked = await say("U1", "forget-mine")
    assert "/style.md" not in asked and "private secret" not in asked
    assert web.chat_postEphemeral.call_args.kwargs["attachments"][0]["color"] == NEUTRAL_COLOR
    code = re.search(r"forget-mine ([0-9a-f]{6})", asked)
    assert code is not None
    await say("U2", f"forget-mine {code.group(1)}")
    assert web.chat_postEphemeral.call_args.kwargs["attachments"][0]["color"] == ERROR_COLOR
    assert await paths(mine) == ["/style.md"] and await paths(theirs) == ["/other.md"]
    done = await say("U1", f"forget-mine {code.group(1)}")
    assert "Deleted 1 file" in done
    assert await paths(mine) == [] and await paths(theirs) == ["/other.md"]
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM_ID)
    async with db_session_factory() as session:
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id="U1"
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


@pytest.mark.parametrize("lookup_fails", [False, True])
async def test_forget_mine_in_a_shared_channel_does_not_read_or_clear_personal_notes(
    db_session, db_session_factory, lookup_fails: bool
) -> None:
    from daimon.core.stores.shared_channels import mark_channel_shared

    runtime, web = await _setup(db_session, db_session_factory, seed={"/team.md": "team"})
    mine = await _seed_personal(db_session, runtime, user_id="U1", files={"/mine.md": "private"})
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM_ID)
    await mark_channel_shared(
        db_session, tenant_id=tenant_id, platform="slack", channel_id="C1", source="platform"
    )
    await db_session.commit()
    if lookup_fails:
        web.conversations_info.side_effect = SlackApiError(
            "lookup failed", {"ok": False, "error": "ratelimited"}
        )
    for arg in ("forget-mine", "forget-mine abcdef"):
        await handle_memory_command(runtime, _payload(arg), web)
        text = shown_text(web.chat_postEphemeral.call_args.kwargs)
        assert text == "Personal notes aren't used in this channel."
        assert "/mine.md" not in text and "private" not in text
    records = await runtime.anthropic.beta.memory_stores.memories.list(mine, path_prefix="/")
    assert [row.path async for row in records] == ["/mine.md"]


async def test_failed_channel_lookup_in_an_unshared_channel_still_allows_forgetting(
    db_session, db_session_factory
) -> None:
    import re

    runtime, web = await _setup(db_session, db_session_factory, seed={})
    mine = await _seed_personal(db_session, runtime, user_id="U1", files={"/mine.md": "private"})
    theirs = await _seed_personal(db_session, runtime, user_id="U2", files={"/theirs.md": "other"})
    web.conversations_info.side_effect = SlackApiError(
        "lookup failed", {"ok": False, "error": "ratelimited"}
    )
    await handle_memory_command(runtime, _payload("forget-mine"), web)
    asked = shown_text(web.chat_postEphemeral.call_args.kwargs)
    code = re.search(r"forget-mine ([0-9a-f]{6})", asked)
    assert code is not None
    await handle_memory_command(runtime, _payload(f"forget-mine {code.group(1)}"), web)
    assert "Deleted 1 file" in shown_text(web.chat_postEphemeral.call_args.kwargs)
    mine_rows = await runtime.anthropic.beta.memory_stores.memories.list(mine, path_prefix="/")
    other_rows = await runtime.anthropic.beta.memory_stores.memories.list(theirs, path_prefix="/")
    assert [row.path async for row in mine_rows] == []
    assert [row.path async for row in other_rows] == ["/theirs.md"]


async def test_missing_agent_for_forget_mine_keeps_error_styling(
    db_session, db_session_factory
) -> None:
    runtime, web = await _setup(db_session, db_session_factory, seed={})
    runtime.deployment_default = DeploymentDefault(agent_name="missing", environment_name="default")
    await handle_memory_command(runtime, _payload("forget-mine"), web)
    sent = web.chat_postEphemeral.call_args.kwargs
    assert "not found" in shown_text(sent)
    assert sent["attachments"][0]["color"] == ERROR_COLOR


async def test_forget_mine_does_not_find_an_agent_hidden_from_this_channel(
    db_session, db_session_factory
) -> None:
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    runtime, web = await _setup(db_session, db_session_factory, seed={"/team.md": "team"})
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM_ID)
    await set_access_policy(
        db_session,
        tenant_id=tenant_id,
        policy=TenantAccessPolicy(channel_rules={"C1": ChannelRule(readers="own", writers="own")}),
    )
    await db_session.commit()
    await handle_memory_command(runtime, _payload("forget-mine"), web)
    text = shown_text(web.chat_postEphemeral.call_args.kwargs)
    assert text == "No agent is available here."
    assert "/team.md" not in text


@pytest.mark.parametrize("standing", ["other-team", "lookup-fails", "no-team", "live-shared"])
async def test_forget_mine_for_an_unproven_slack_member_is_held(
    db_session, db_session_factory, standing: str
) -> None:
    runtime, web = await _setup(db_session, db_session_factory, seed={"/team.md": "team"})
    mine = await _seed_personal(db_session, runtime, user_id="U1", files={"/mine.md": "private"})
    if standing == "other-team":
        web.users_info.return_value = {"user": {"team_id": "T-OTHER"}}
    elif standing == "lookup-fails":
        web.users_info.side_effect = SlackApiError(
            "lookup failed", {"ok": False, "error": "ratelimited"}
        )
    elif standing == "no-team":
        web.users_info.return_value = {"user": {}}
    else:
        web.conversations_info.return_value = {"channel": {"is_ext_shared": True}}
    await handle_memory_command(runtime, _payload("forget-mine"), web)
    text = shown_text(web.chat_postEphemeral.call_args.kwargs)
    assert text == "Personal notes aren't used in this channel."
    records = await runtime.anthropic.beta.memory_stores.memories.list(mine, path_prefix="/")
    assert [row.path async for row in records] == ["/mine.md"]
