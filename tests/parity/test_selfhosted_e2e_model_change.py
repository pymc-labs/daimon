"""A self-hosted agent given another self-hosted model, end to end, by each way there is: the
reply runs on the new model with everything the agent's own record has."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core.agent_fork import fork_agent
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject
from daimon.core.backend_capture import for_agent
from daimon.core.channel_backend import (
    AgentBackendService,
    BackendActor,
    load_backend_agent,
    make_backend_service,
    record_born_backend,
)
from daimon.core.config import load_settings
from daimon.core.defaults.owned import owned_scope
from daimon.core.mcp_oauth import discovery
from daimon.core.model_switch import SwitchRefusal
from daimon.core.scope import ChannelScopeRef
from daimon.core.stores import scoped_config_write
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.thread_model_flow import build_thread_pick
from daimon.core.thread_model_switch import pick_thread
from daimon.core.thread_models import conversation_key
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.testing.fake_model_server import say
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from . import selfhosted_e2e as kit
from .selfhosted_e2e import (
    CHANNEL,
    E2E,
    MODEL,
    OTHER_MODEL,
    PERSON,
    PLATFORM,
    THREAD,
    replying,
    selfhosted_e2e,
)

INSTRUCTIONS = "You are Scribe, who signs every answer."


def _keyless() -> AsyncAnthropic:
    """A keyless install's client: Daimon's own records are listed, Anthropic is never reached."""
    refuse = httpx.MockTransport(lambda _request: httpx.Response(401, json={}))
    return AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        http_client=httpx.AsyncClient(transport=refuse),
        max_retries=0,
    )


def _loopback(url: str, **_: object) -> str:
    return url


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    # Daimon's MCP server listens on loopback here; a deployment's is public HTTPS.
    monkeypatch.setattr(discovery, "assert_public_https_url", _loopback)
    monkeypatch.setattr(kit, "_NoAnthropic", _keyless)
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as running:
        yield running


async def _scribe(
    e2e: E2E, origin: str, tools: tuple[ToolSpec, ...] | None = None
) -> tuple[str, str]:
    """A self-hosted agent on `MODEL` answering the channel, by name and id. A `seeded` record
    names Daimon's server; one from `init` or `agents convert` names none; or a `fork` of it."""
    server = MCPConnection(name="daimon-mcp", url=str(e2e.deps.public_url))
    record = await SelfHostedAgents(e2e.sessionmaker).create(
        owned_scope(e2e.tenant_id, None),
        AgentSpec(
            name="scribe",
            model=ModelRef(provider="selfhosted", id=MODEL),
            system=INSTRUCTIONS,
            tools=tools,
            mcp_servers=(server,) if origin == "seeded" else None,
            skills=(SkillRef(id="marimo_notebooks"),),
        ),
        key="scribe",
    )
    async with e2e.sessionmaker.begin() as db:
        await record_born_backend(
            db,
            tenant_id=e2e.tenant_id,
            record_id=record.ref.id,
            agent_name="scribe",
            provider="selfhosted",
            model=MODEL,
        )
    name, agent_id = "scribe", record.ref.id
    if origin == "fork":
        copy = await fork_agent(
            e2e.deps.anthropic,
            e2e.sessionmaker,
            tenant_id=e2e.tenant_id,
            source_name=name,
            new_name="scribe-copy",
            public_url=e2e.deps.public_url,
            subject=Subject(is_admin=True),
            default_agent_name=None,
        )
        name, agent_id = "scribe-copy", copy.agent.id
    async with e2e.sessionmaker.begin() as db:
        await scoped_config_write.set_fields(
            db,
            scope=ChannelScopeRef(tenant_id=e2e.tenant_id, channel_id=CHANNEL),
            tenant_id=e2e.tenant_id,
            agent_name=name,
        )
    return name, agent_id


def _service(e2e: E2E) -> tuple[AgentBackendService, BackendActor]:
    settings = e2e.deps.settings or load_settings()
    subject = Subject(is_admin=True)
    actor = BackendActor(tenant_id=e2e.tenant_id, account_id=e2e.account_id, subject=subject)
    capture = for_agent(e2e.deps, account_id=e2e.account_id, subject=subject)
    return make_backend_service(
        e2e.sessionmaker, settings.turn, capture_source=capture, deployment=settings
    ), actor


async def _change_agent(e2e: E2E, name: str) -> None:
    """`daimon agents backend set <name> selfhosted --model OTHER_MODEL`, and the app's edit."""
    service, actor = _service(e2e)
    agent = await load_backend_agent(
        e2e.deps.anthropic, e2e.sessionmaker, tenant_id=e2e.tenant_id, agent_name=name
    )
    preview = await service.preview(agent, "selfhosted", model=OTHER_MODEL)
    assert preview.allowed and preview.declared_drops == (), preview
    await service.set_backend(
        agent, "selfhosted", preview.setting_revision, actor, model=OTHER_MODEL
    )


async def _change_thread(e2e: E2E, _name: str) -> None:
    """`/model`, or a pick on a reply's card: this thread only."""
    thread = conversation_key(channel_id=CHANNEL, thread_id=THREAD, is_dm=False)
    assert thread is not None
    pick = await build_thread_pick(
        turn_deps=e2e.deps,
        sessionmaker=e2e.sessionmaker,
        anthropic=e2e.deps.anthropic,
        settings=e2e.deps.settings or load_settings(),
        default=e2e.deps.deployment_default,
        tenant_id=e2e.tenant_id,
        platform=PLATFORM,
        user_id=PERSON,
        admin=True,
        channel_id=CHANNEL,
        conversation_id=thread,
    )
    assert pick is not None
    done = await pick_thread(pick, f"selfhosted:{OTHER_MODEL}", thread_id=thread, admin=True)
    assert not isinstance(done, SwitchRefusal), done


CHANGES = pytest.mark.parametrize(
    "change", [_change_agent, _change_thread], ids=["agent", "thread"]
)


@pytest.mark.parametrize("origin", ["seeded", "init", "fork"])
@CHANGES
async def test_a_self_hosted_agent_on_another_self_hosted_model_keeps_everything(
    e2e: E2E, change: Callable[[E2E, str], Awaitable[None]], origin: str
) -> None:
    name, agent_id = await _scribe(e2e, origin)
    await change(e2e, name)
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hello")

    assert reply.outcome.state.error is None, reply.outcome.state.error
    start = e2e.pi.records("start")[-1]
    assert INSTRUCTIONS in start["system"] and "Unavailable capabilities" not in start["system"]
    offered = {tool["name"] for tool in json.loads(start["bridge"])["tools"]}
    assert {"bash", "write", "daimon-mcp__memory_view"} <= offered, offered
    assert "\nSkill marimo_notebooks:" in start["system"], start["system"]
    assert e2e.gateway.requests[-1].body["model"] == "m2"
    await e2e.assert_answered_by(agent_id)


@pytest.mark.parametrize("kept", [(), ("read",)], ids=["none", "one"])
@CHANGES
async def test_a_restricted_tool_list_stays_restricted_on_another_self_hosted_model(
    e2e: E2E, change: Callable[[E2E, str], Awaitable[None]], kept: tuple[str, ...]
) -> None:
    tools = tuple(ToolSpec(name=name, kind="builtin") for name in kept)
    name, agent_id = await _scribe(e2e, "seeded", tools)
    await change(e2e, name)
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hello")

    assert reply.outcome.state.error is None, reply.outcome.state.error
    offered = json.loads(e2e.pi.records("start")[-1]["bridge"])["tools"]
    own = [tool["name"] for tool in offered if not tool["name"].startswith("daimon-mcp__")]
    assert own == list(kept), own
    assert e2e.gateway.requests[-1].body["model"] == "m2"
    await e2e.assert_answered_by(agent_id)
