"""A Claude agent moved to a self-hosted model, end to end, by each documented way: its record
stays at Anthropic, its reply runs on the harness with Daimon's tools that find it and the
records kept there, and no model call or conversation goes to Anthropic."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from functools import partial
from pathlib import Path

import httpx
import pytest
from daimon.core import channel_backend
from daimon.core.authz import Place, Subject
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import load_settings
from daimon.core.mcp_oauth import discovery
from daimon.core.model_switch import SwitchRefusal
from daimon.core.scope import ChannelScopeRef, ScopeContext
from daimon.core.stores import scoped_config_write
from daimon.core.thread_model_flow import build_thread_pick
from daimon.core.thread_model_switch import pick_thread
from daimon.core.thread_models import conversation_key
from daimon.core.turn.admission import capture_backend_source
from daimon.testing.builders import skill_listed
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.config import BackendConfig
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.fake_model_server import say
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

RECORDS = MARouter()
SEEN: list[str] = []
WRITER = "Writer"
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


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    """The kit on an install with an Anthropic key, whose fake serves records only, and the
    team's Claude agent `Writer` answering in the channel."""
    RECORDS.routes.clear()
    SEEN.clear()
    monkeypatch.setattr(kit, "_NoAnthropic", lambda: build_fake_anthropic(_records))
    # Daimon's MCP server listens on loopback here; a deployment's is public HTTPS.
    monkeypatch.setattr(discovery, "assert_public_https_url", lambda url, **_: url)
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as running:
        writer = ma_agent(
            id="agent_writer",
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
                scope=ChannelScopeRef(tenant_id=running.tenant_id, channel_id=CHANNEL),
                tenant_id=running.tenant_id,
                agent_name=WRITER,
            )
        yield running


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
    # As on OpenAI: its tools, connectors and memory come along; Anthropic's sandbox does not.
    assert preview.allowed and preview.declared_drops == ("sandbox",), preview
    await service.set_backend(agent, "selfhosted", preview.setting_revision, actor, model=MODEL)


async def _replies_with_its_tools(e2e: E2E) -> None:
    """A reply that calls `list_timers` (needs the executing agent) and `list_skills` (the
    skill library at Anthropic, opened with the key): both answer, one gateway request is
    billed once, and nothing but records is asked of Anthropic."""
    SEEN.clear()
    calls = [
        {"tool": {"call_id": f"c{n}", "name": "daimon-mcp__call_tool", "arguments": {"name": name}}}
        for n, name in enumerate(("list_timers", "list_skills"), 1)
    ]
    e2e.pi.script([PROMPT, ASK, *calls, *replying("Done")[2:]])
    e2e.gateway.script([say("Checking")])

    reply = await e2e.reply("Which timers and skills are here?")

    assert reply.outcome.state.error is None
    assert "Done" in reply.text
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
    assert {"bash", "write", "daimon-mcp__memory_view"} <= offered, offered
    assert [row.reason for row in await e2e.ledger()] == ["turn_debit"]


async def test_a_claude_agent_set_to_a_self_hosted_model_replies_with_its_tools(
    e2e: E2E,
) -> None:
    await _switch_agent(e2e)
    await _replies_with_its_tools(e2e)


async def test_a_claude_agent_in_a_channel_pinned_to_a_self_hosted_model_replies_with_its_tools(
    e2e: E2E,
) -> None:
    async with e2e.sessionmaker() as db, db.begin():
        await set_channel_backend(
            db,
            channel_ref(e2e.tenant_id, PLATFORM, CHANNEL),
            BackendConfig(backend="selfhosted", profile="selfhosted.loop", model=MODEL),
        )
    await _replies_with_its_tools(e2e)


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
