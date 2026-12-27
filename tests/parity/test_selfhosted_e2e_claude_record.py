"""A Claude agent moved to a self-hosted model, end to end, by each documented way: its record
stays at Anthropic, its reply runs on the harness with Daimon's tools that find it and the
records kept there, and no model call or conversation goes to Anthropic."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from daimon.adapters.discord import timer_delivery
from daimon.adapters.discord.timer_delivery import ChannelAccess
from daimon.core import channel_backend
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, ChannelRule, TenantAccessPolicy
from daimon.core.authz import Place, Subject
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import load_settings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake, poll_wakes_once
from daimon.core.direct_messages import run_dm_timer
from daimon.core.mcp_oauth import discovery
from daimon.core.model_switch import SwitchRefusal
from daimon.core.scope import ChannelScopeRef, ScopeContext
from daimon.core.stores import scoped_config_write, selfhosted_catalog
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Platform, TaskContinuationRow
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.thread_model_flow import build_thread_pick
from daimon.core.thread_model_switch import pick_thread
from daimon.core.thread_models import conversation_key
from daimon.core.turn.admission import capture_backend_source
from daimon.testing.builders import skill_listed
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.membership import FixtureMembershipResolver
from mux.contracts.config import BackendConfig
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.fake_model_server import say
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from . import selfhosted_e2e as kit
from .selfhosted_e2e import (
    ASK,
    CHANNEL,
    E2E,
    MODEL,
    PERSON,
    PLATFORM,
    PROMPT,
    THREAD,
    replying,
    selfhosted_e2e,
)
from .test_selfhosted_e2e_paths import GUILD, MEMBER, ROOM, SelfHostedDiscord

RECORDS = MARouter()
SEEN: list[str] = []
WRITER, WRITER_ID = "Writer", "agent_writer"
ALLOW = {"enabled": True, "permission_policy": {"type": "always_allow"}}
DAIMON_TOOLS = {
    "type": "mcp_toolset",
    "mcp_server_name": "daimon-mcp",
    "configs": [],
    "default_config": ALLOW,
}


def _records(request: httpx.Request) -> httpx.Response:
    SEEN.append(f"{request.method} {request.url.path}")
    return RECORDS.dispatch(request)


@asynccontextmanager
async def _claude_kit(
    engine: AsyncEngine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    channel: str,
    **place: Any,
) -> AsyncIterator[E2E]:
    """The kit on an install with an Anthropic key, whose fake serves records only, and the
    team's Claude agent `Writer` answering in `channel`."""
    RECORDS.routes.clear()
    SEEN.clear()
    monkeypatch.setattr(kit, "_NoAnthropic", lambda: build_fake_anthropic(_records))
    # Daimon's MCP server listens on loopback here; a deployment's is public HTTPS.
    monkeypatch.setattr(discovery, "assert_public_https_url", lambda url, **_: url)
    sm = async_sessionmaker(engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch, **place) as running:
        writer = ma_agent(
            id=WRITER_ID,
            name=WRITER,
            tenant_id=running.tenant_id,
            tools=[
                {"type": "agent_toolset_20260401", "configs": [], "default_config": ALLOW},
                DAIMON_TOOLS,
            ],
            mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": running.deps.public_url}],
        )
        RECORDS.add_agent_list(writer)
        RECORDS.add_agent(writer)
        # The workspace's environment, as a keyed install provisions it.
        workspace = ma_environment(id="env_workspace", name="e2e", tenant_id=running.tenant_id)
        RECORDS.add_environment_list(workspace)
        RECORDS.add_environment(workspace)
        title = f"{str(running.tenant_id)[:8]}-notes"
        listed = skill_listed(id="sk_notes", display_title=title, latest_version="1")
        RECORDS.add("GET", r"/v1/skills$", lambda _r, _m: list_response([listed.model_dump()]))
        async with sm() as db, db.begin():
            await scoped_config_write.set_fields(
                db,
                scope=ChannelScopeRef(tenant_id=running.tenant_id, channel_id=channel),
                tenant_id=running.tenant_id,
                agent_name=WRITER,
            )
        yield running


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    async with _claude_kit(db_committing_engine, tmp_path, monkeypatch, CHANNEL) as running:
        yield running


@pytest.fixture
async def discord_e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    async with _claude_kit(
        db_committing_engine,
        tmp_path,
        monkeypatch,
        ROOM,
        platform="discord",
        workspace_id=GUILD,
        person=MEMBER,
    ) as running:
        yield running


async def _pin(e2e: E2E, platform: Platform, channel: str) -> None:
    """`daimon channels rule set` pinning `channel` to the self-hosted model."""
    async with e2e.sessionmaker() as db, db.begin():
        await set_channel_backend(
            db,
            channel_ref(e2e.tenant_id, platform, channel),
            BackendConfig(backend="selfhosted", profile="selfhosted.loop", model=MODEL),
        )


async def _switch_agent(e2e: E2E) -> None:
    """`daimon agents backend set Writer selfhosted --model MODEL`, as the CLI runs it."""
    actor = channel_backend.BackendActor(
        tenant_id=e2e.tenant_id,
        account_id=e2e.account_id,
        subject=Subject(is_admin=True, operator=True),
    )
    settings = e2e.deps.settings or load_settings()
    service = channel_backend.make_backend_service(
        e2e.sessionmaker,
        settings.turn,
        capture_source=partial(
            capture_backend_source,
            e2e.deps,
            context=ScopeContext(
                tenant_id=e2e.tenant_id, account_id=e2e.account_id, platform="cli"
            ),
            subject=actor.subject,
            place=Place(),
            is_dm=False,
            slack_turn_context_id=None,
            private_dm_id=None,
            external_user_id=PERSON,
            explicit_target_name=WRITER,
        ),
        deployment=settings,
    )
    agent = await channel_backend.load_backend_agent(
        e2e.deps.anthropic, e2e.sessionmaker, tenant_id=e2e.tenant_id, agent_name=WRITER
    )
    preview = await service.preview(agent, "selfhosted", model=MODEL)
    # As on OpenAI: its tools, connectors and memory come along. Its plain Anthropic
    # environment has no package, network rule or file to lose.
    assert preview.allowed and preview.declared_drops == (), preview
    await service.set_backend(agent, "selfhosted", preview.setting_revision, actor, model=MODEL)


def _script_its_tools(e2e: E2E) -> None:
    """A reply that calls `list_timers` (needs the executing agent) and `list_skills` (the
    skill library at Anthropic, opened with the key), then says "Done"."""
    SEEN.clear()
    calls = [
        {"tool": {"call_id": f"c{n}", "name": "daimon-mcp__call_tool", "arguments": {"name": name}}}
        for n, name in enumerate(("list_timers", "list_skills"), 1)
    ]
    e2e.pi.script([PROMPT, ASK, *calls, *replying("Done")[2:]])
    e2e.gateway.script([say("Checking")])


async def _replies_with_its_tools(e2e: E2E) -> None:
    _script_its_tools(e2e)
    reply = await e2e.reply("Which timers and skills are here?")
    assert reply.outcome.state.error is None
    await _answered_with_its_tools(e2e, reply.text)


async def _answered_with_its_tools(e2e: E2E, text: str, *, builtins: bool = True) -> None:
    """Both tools answered, one gateway request is billed once, and nothing but records is
    asked of Anthropic. `builtins`: its file and shell tools were offered."""
    assert "Done" in text, text
    results = {
        sent["id"]: json.loads(sent["value"])
        for sent in e2e.pi.records("command")
        if sent.get("id") in ("dialog-1", "dialog-2")
    }
    assert [results[d]["is_error"] for d in ("dialog-1", "dialog-2")] == [False, False], results
    assert "sk_notes" in json.dumps(results["dialog-2"]), results
    assert "GET /v1/skills" in SEEN, SEEN
    assert not [seen for seen in SEEN if "/sessions" in seen or "/messages" in seen], SEEN
    assert len(e2e.gateway.requests) == 1
    bridge = json.loads(e2e.pi.records("start")[-1]["bridge"])
    offered = {tool["name"] for tool in bridge["tools"]}
    assert "daimon-mcp__memory_view" in offered, offered
    assert ({"bash", "write"} <= offered) is builtins, offered
    assert [row.reason for row in await e2e.ledger()] == ["turn_debit"]


async def test_a_team_nobody_set_up_replies_on_the_deployments_harness(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no stored setup, the harness settings alone carry the reply, tools and bill."""
    async with e2e.sessionmaker() as db, db.begin():
        setup = await selfhosted_catalog.own_setup(db, tenant_id=e2e.tenant_id)
        assert setup is not None
        await db.execute(
            text("DELETE FROM selfhosted_setups WHERE tenant_id = :team"), {"team": e2e.tenant_id}
        )
    monkeypatch.setenv("DAIMON_SELFHOSTED__HARNESS_URL", setup.harness_origin)
    monkeypatch.setenv("DAIMON_SELFHOSTED__ALLOW_INSECURE_HTTP", "true")
    monkeypatch.setenv("DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY", kit.HARNESS_TOKEN)
    await _pin(e2e, PLATFORM, CHANNEL)
    await _replies_with_its_tools(e2e)


async def _timer_due(e2e: E2E, parent: str, scope: str) -> TaskContinuationRow:
    """A timer `Writer` set for the Discord member in `parent`, due now."""
    request = ContinuationRequest(
        tenant_id=e2e.tenant_id,
        platform="discord",
        parent_channel_id=parent,
        thread_id=scope,
        requester_account_id=e2e.account_id,
        requester_external_user_id=MEMBER,
        target_ma_agent_id=WRITER_ID,
        target_name=WRITER,
        requested_work="check the timers and skills",
        reason="timer",
        idempotency_key=uuid.uuid4(),
    )
    await enqueue_wake(
        e2e.sessionmaker, request, available_at=datetime.now(UTC) - timedelta(seconds=1)
    )
    async with e2e.sessionmaker() as db:
        row = await get_continuation(db, idempotency_key=request.idempotency_key)
    assert row is not None
    return row


async def test_a_claude_agent_set_to_a_self_hosted_model_replies_with_its_tools(
    e2e: E2E,
) -> None:
    await _switch_agent(e2e)
    await _replies_with_its_tools(e2e)


@pytest.mark.parametrize("sealed", [False, True], ids=["open", "sealed"])
async def test_a_claude_agent_in_a_channel_pinned_to_a_self_hosted_model_replies_with_its_tools(
    e2e: E2E, sealed: bool
) -> None:
    """A channel with limited readers seals the reply: its credential binds to the turn's
    origin, and its tools still answer."""
    await _pin(e2e, PLATFORM, CHANNEL)
    if sealed:
        async with e2e.sessionmaker.begin() as db:
            await set_access_policy(
                db,
                tenant_id=e2e.tenant_id,
                policy=TenantAccessPolicy(
                    channel_rules={CHANNEL: ChannelRule(readers="inside")},
                ),
            )
    await _replies_with_its_tools(e2e)
    await e2e.assert_answered_by(WRITER_ID)


async def test_a_claude_agent_whose_thread_is_switched_to_a_self_hosted_model_replies_with_its_tools(
    e2e: E2E,
) -> None:
    thread = conversation_key(channel_id=CHANNEL, thread_id=THREAD, is_dm=False)
    assert thread is not None
    settings = e2e.deps.settings or load_settings()
    pick = await build_thread_pick(
        turn_deps=e2e.deps,
        sessionmaker=e2e.sessionmaker,
        anthropic=e2e.deps.anthropic,
        settings=settings,
        default=e2e.deps.deployment_default,
        tenant_id=e2e.tenant_id,
        platform=PLATFORM,
        user_id=PERSON,
        admin=True,
        channel_id=CHANNEL,
        conversation_id=thread,
    )
    assert pick is not None
    done = await pick_thread(pick, f"selfhosted:{MODEL}", thread_id=thread, admin=True)
    assert not isinstance(done, SwitchRefusal), done
    await _replies_with_its_tools(e2e)


async def test_a_claude_agents_timer_in_a_channel_pinned_to_a_self_hosted_model_replies_with_its_tools(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The timer's agent is the Claude agent it was set for, read at Anthropic; a timer has no
    sandbox opt-in, so its file and shell tools stay off."""
    await _pin(discord_e2e, "discord", ROOM)
    _script_its_tools(discord_e2e)
    await _timer_due(discord_e2e, ROOM, f"{CHANNEL_SCOPE_PREFIX}{uuid.uuid4()}")
    member = MagicMock(spec=discord.Member)
    member.id, member.roles = MEMBER, []
    member.guild = MagicMock(owner_id=1)
    member.guild_permissions = discord.Permissions.none()
    monkeypatch.setattr(
        timer_delivery,
        "require_channel_timer_access",
        AsyncMock(return_value=ChannelAccess(member=member, category_id=None)),
    )
    driver = SelfHostedDiscord(e2e=discord_e2e)
    bot = driver._make_bot(driver._make_runtime(discord_e2e.sessionmaker, MARouter()))
    channel = MagicMock(send=AsyncMock())
    bot.get_partial_messageable = MagicMock(return_value=channel)
    await poll_wakes_once(
        discord_e2e.sessionmaker,
        platform="discord",
        open_thread=bot._open_wake_thread,
        now=datetime.now(UTC),
    )
    for task in list(bot._bg_tasks):
        await task
    posted = "".join(call.kwargs["content"] for call in channel.send.await_args_list)
    await _answered_with_its_tools(discord_e2e, posted, builtins=False)


async def test_a_claude_agents_dm_timer_on_a_self_hosted_model_replies_with_its_tools(
    discord_e2e: E2E,
) -> None:
    """A private timer of a Claude agent set to a self-hosted model runs as that agent."""
    await _switch_agent(discord_e2e)
    async with discord_e2e.sessionmaker.begin() as db:
        await set_dm_enabled(db, tenant_id=discord_e2e.tenant_id, enabled=True)
    _script_its_tools(discord_e2e)
    row = await _timer_due(discord_e2e, "dm", f"dm:{uuid.uuid4()}")

    # The owner is a member of the server.
    deps = replace(discord_e2e.deps, membership_resolver=FixtureMembershipResolver(MEMBER))
    reply = await run_dm_timer(deps, row, prompt="check the timers and skills")

    assert reply.producing_agent_id == WRITER_ID, reply
    await _answered_with_its_tools(discord_e2e, reply.text, builtins=False)
