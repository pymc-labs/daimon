"""Server history's search, shown to the model by name in a Discord chat where it is on.

Over the real server as `create_mcp_app` builds it, with a data store: the list a caller gets
from `tools/list`, and for a Claude chat that list less the tools its session's toolset turns
off (`place_toolset`, `session_tools`), as the model sees it. Search still finds the tool for
what people ask. A conversation begun before the tool was listed gets it on its next message.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from daimon.adapters.mcp.data_store import DataStore
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core import session_update_ops
from daimon.core.capability_tools import LISTED_BY_NAME, listed_by_name
from daimon.core.config import McpSettings, Settings
from daimon.core.described.views import FEATURE_TOOLS
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.features.toolset import place_toolset
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.session_compat import (
    DEFAULT_MA_CAPABILITIES,
    ReplaceToolsAndMcpServers,
    ReuseAsIs,
    UpdateInPlace,
    decide_session_compatibility,
)
from daimon.core.session_snapshot import (
    desired_snapshot,
    hash_tools,
    session_tools,
    snapshot_from_created_session,
)
from daimon.core.session_update_ops import AppliedOps, apply_update_ops
from daimon.core.stores.domain import FeatureTarget, Platform
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.tool_safety import DAIMON_SERVER_NAME, OPEN_TOOL_SAFETY
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_agent_payload
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.sources.chat_world import NOW
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .harness import fully_configured_settings

TOOL = "search_server_history"
AGENT = "ag"
CHANNEL = "c1"

#: What people ask for when they mean Server history (`naming-and-use.md`, the offline
#: ranking's searches): the tool search finds it among its five for each.
PLAIN_SEARCHES = (
    "read channel messages",
    "search messages",
    "search past messages",
    "messages on a date",
    "what was discussed in a channel recently",
    "discord channel history",
    "find where someone mentioned a word",
    "chat history",
    "server history",
)

#: Callers whose list is not changed for this, each with its reason.
NOT_LISTED_BY_NAME = {
    "a provider turn": (
        "An OpenAI or Gemini turn's list of tools is captured when it is set up, and the "
        "server must list it nothing a workspace turns on later (`captured_tool_list`). It "
        "finds the tool with the tool search."
    ),
}

#: A Daimon MCP toolset on by default, as a seeded agent has it.
_TOOLSET: list[dict[str, Any]] = [
    {
        "type": "mcp_toolset",
        "mcp_server_name": DAIMON_SERVER_NAME,
        "configs": [],
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    }
]


async def _store_ready(main: async_sessionmaker[AsyncSession], data_engine: AsyncEngine) -> None:
    """The data store's check at start, passed: nothing here reads the store."""


def _settings() -> Settings:
    return fully_configured_settings()


@pytest.fixture
def server(sessionmaker: async_sessionmaker[AsyncSession]) -> FastMCP:
    """The production server with a data store, so Server history's tools are registered."""
    from sqlalchemy.ext.asyncio import create_async_engine

    store = DataStore(create_async_engine("postgresql+asyncpg://data:p@h/d"), _store_ready)
    app = create_mcp_app(
        settings=_settings(),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
        data_store=store,
    )
    return app.state.mcp


async def _workspace(
    sessionmaker: async_sessionmaker[AsyncSession], platform: Platform, history: str
) -> uuid.UUID:
    async with sessionmaker() as session, session.begin():
        tenant = await make_tenant(session, platform=platform)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="server_history",
            value=history,
            set_by=None,
            surface="chat",
        )
        return tenant.id


def _as(monkeypatch: pytest.MonkeyPatch, tenant_id: uuid.UUID, **claims: object) -> None:
    token = AccessToken(
        token="t",
        client_id="c",
        scopes=[],
        claims={"sub": str(uuid.uuid4()), "role": "user", "tenant_id": str(tenant_id), **claims},
    )
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
    )


def _claims(caller: str, tenant_id: uuid.UUID, platform: str) -> dict[str, object]:
    """The credential of each kind of caller: a Claude chat's, a person's own MCP client's
    (Claude Code, the plugin), and a provider turn's."""
    agent = str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT))
    claims: dict[str, dict[str, object]] = {
        "a Claude chat": {"platform": platform, "chat_agent_id": agent},
        "a person's MCP client": {"platform": platform},
        "a provider turn": {
            "platform": platform,
            "chat_agent_id": agent,
            "daimon_chat_execution": True,
            "no_confirmation_surface": True,
        },
    }
    return claims[caller]


async def _session_off(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, platform: str
) -> frozenset[str]:
    """The Daimon tools a new Claude session at the place has turned off, from the same
    `session_tools` every session path sends."""
    agent = ma_agent(id=AGENT, tools=_TOOLSET)
    place = FeaturePlace.of(tenant_id, platform, CHANNEL)
    toolset = await place_toolset(sessionmaker, _settings(), place, agent)
    tools = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=None, toolset=toolset
    )
    [daimon] = [
        tool.model_dump(mode="json")
        for tool in tools
        if getattr(tool, "mcp_server_name", None) == DAIMON_SERVER_NAME
    ]
    return frozenset(c["name"] for c in daimon["configs"] if c.get("enabled") is False)


async def _seen(
    server: FastMCP,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    caller: str,
    tenant_id: uuid.UUID,
    platform: str,
) -> set[str]:
    """The tools the model is shown by name, before any search: the server's list, and for a
    Claude chat that list less what its session turns off. Both agree on Server history's: a
    session that kept an older list still has it Off where it is Off."""
    _as(monkeypatch, tenant_id, **_claims(caller, tenant_id, platform))
    async with Client(server) as client:
        listed = {tool.name for tool in await client.list_tools()}
    if caller == "a Claude chat":
        session_off = await _session_off(sessionmaker, tenant_id, platform)
        assert TOOL not in listed & session_off, "the server lists no tool its session has off"
        listed -= session_off
    return listed


async def _found(server: FastMCP, query: str) -> list[str]:
    async with Client(server) as client:
        result = await client.call_tool("search_tools", {"query": query})
    text = "\n".join(getattr(block, "text", "") for block in result.content)
    return re.findall(r"^### (\w+)", text, re.MULTILINE)


def test_the_listed_tool_is_server_historys_search() -> None:
    listed = dict(LISTED_BY_NAME)
    assert listed == {TOOL: "server_history"}
    assert TOOL in FEATURE_TOOLS["server_history"]
    assert listed_by_name("discord") == frozenset({TOOL}), "Discord, from the feature's spec"
    assert listed_by_name("teams") == frozenset()
    assert listed_by_name("discord", frozenset({TOOL})) == frozenset()
    assert listed_by_name("slack") == listed_by_name(None) == frozenset()


@pytest.mark.parametrize("caller", ["a Claude chat", "a person's MCP client"])
@pytest.mark.parametrize(
    ("platform", "history", "shown"),
    [
        ("discord", "on", True),
        ("discord", "off", False),
        ("slack", "on", False),
        ("teams", "on", False),
    ],
    ids=["discord, on", "discord, off", "slack, on", "teams, on"],
)
async def test_server_history_is_shown_by_name_only_in_discord_where_it_is_on(
    server: FastMCP,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    caller: str,
    platform: Platform,
    history: str,
    shown: bool,
) -> None:
    tenant_id = await _workspace(sessionmaker, platform, history)
    seen = await _seen(server, sessionmaker, monkeypatch, caller, tenant_id, platform)
    assert {"search_tools", "call_tool"} <= seen, "the tool search stays"
    assert (TOOL in seen) is shown, f"{caller} on {platform} with it {history}: {sorted(seen)}"


@pytest.mark.parametrize("caller", ["a Claude chat", "a person's MCP client"])
async def test_the_tool_search_finds_server_history_for_what_people_ask(
    server: FastMCP,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    caller: str,
) -> None:
    tenant_id = await _workspace(sessionmaker, "discord", "on")
    _as(monkeypatch, tenant_id, **_claims(caller, tenant_id, "discord"))
    missed = {
        query: hits for query in PLAIN_SEARCHES if TOOL not in (hits := await _found(server, query))
    }
    assert missed == {}, "the tool search misses it"


async def test_where_it_is_off_the_tool_search_does_not_find_it(
    server: FastMCP,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = await _workspace(sessionmaker, "discord", "off")
    _as(monkeypatch, tenant_id, **_claims("a Claude chat", tenant_id, "discord"))
    assert TOOL not in await _found(server, "search past messages")


async def test_a_provider_turn_keeps_its_list_and_finds_it_by_search(
    server: FastMCP,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`NOT_LISTED_BY_NAME` records why; the list is the same with Server history on or off."""
    assert set(NOT_LISTED_BY_NAME) == {"a provider turn"}
    seen, found = {}, {}
    for history in ("on", "off"):
        tenant_id = await _workspace(sessionmaker, "discord", history)
        seen[history] = await _seen(
            server, sessionmaker, monkeypatch, "a provider turn", tenant_id, "discord"
        )
        found[history] = TOOL in await _found(server, "search past messages")
    assert TOOL not in seen["on"] and seen["on"] == seen["off"]
    assert found == {"on": True, "off": False}


@pytest.mark.parametrize(("platform", "updated"), [("discord", True), ("slack", False)])
async def test_a_conversation_begun_before_the_listing_gets_it_on_its_next_message(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    platform: Platform,
    updated: bool,
) -> None:
    """A Claude session started before the tool was listed was sent its tools without it.
    Its next message finds them changed and updates the session in place, through the real
    reconciliation, so it is listed what a new session is; elsewhere nothing changes."""
    monkeypatch.setattr(
        session_update_ops, "resolve_hidden_mcp_server_names", AsyncMock(return_value=frozenset())
    )
    tenant_id = await _workspace(sessionmaker, platform, "on")
    state = FakeSessionsState(ma=FakeMAState())
    state.ma.agents[AGENT] = ma_agent_payload(id=AGENT, tools=_TOOLSET)
    sent: list[dict[str, Any]] = []

    def capture(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.count("/") == 3:
            sent.append(json.loads(request.content))
        raise NotHandled

    client = build_fake_anthropic(
        combine_handlers(capture, make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    created = await client.beta.sessions.create(agent=AGENT, environment_id="env")
    agent = ma_agent(id=AGENT, tools=_TOOLSET)
    place = FeaturePlace.of(tenant_id, platform, CHANNEL)
    now = await place_toolset(sessionmaker, _settings(), place, agent)
    before = replace(now, listed=frozenset())
    sent_then = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=None, toolset=before
    )
    recorded = snapshot_from_created_session(
        created, env_sha256=None, env_file_id=None, repo_token_issued_at=None, vault_id=None,
        sent_skills=created.agent.skills,
    ).model_copy(update={"tools_sha256": hash_tools(sent_then)})  # fmt: skip
    desired = desired_snapshot(
        agent, hidden_mcp_server_names=frozenset(), environment_id="env", env_sha256=None,
        repo_url=None, repo_branch=None, memory_store_id=None, vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY, toolset=now,
    )  # fmt: skip
    decision = decide_session_compatibility(
        recorded=recorded, desired=desired, capabilities=DEFAULT_MA_CAPABILITIES, now=NOW
    )
    if not updated:
        assert isinstance(decision, ReuseAsIs), "a session elsewhere is left as it is"
        return
    assert isinstance(decision, UpdateInPlace) and ReplaceToolsAndMcpServers() in decision.ops
    result = await apply_update_ops(
        client, MagicMock(), ops=(ReplaceToolsAndMcpServers(),), session_id=created.id,
        recorded=recorded, agent=agent, tenant_id=tenant_id, agent_uuid=uuid.uuid4(),
        account_id=uuid.uuid4(), mcp=McpSettings(), tool_safety=OPEN_TOOL_SAFETY, fernet=None,
        github_fallback_pat=None, github_app_id=None, github_app_private_key=None,
        toolset=now, now=NOW,
    )  # fmt: skip
    assert isinstance(result, AppliedOps)
    again = decide_session_compatibility(
        recorded=result.snapshot, desired=desired, capabilities=DEFAULT_MA_CAPABILITIES, now=NOW
    )
    assert isinstance(again, ReuseAsIs)
    [daimon] = [
        tool for body in sent if "agent" in body for tool in body["agent"]["tools"]
        if tool.get("mcp_server_name") == DAIMON_SERVER_NAME
    ]  # fmt: skip
    named = {c["name"]: c for c in daimon["configs"]}
    assert named[TOOL]["enabled"] is True, "the update names the tool, on"
    assert named[TOOL]["permission_policy"] == daimon["default_config"]["permission_policy"]


#: A call of the tool where its feature cannot run: what the person is told.
ELSEWHERE = f"Server history isn't available here, so {TOOL} can't run. Nothing was done."


@pytest.mark.parametrize("caller", ["a Claude chat", "a person's MCP client"])
@pytest.mark.parametrize("platform", ["slack", "teams"])
async def test_outside_discord_server_history_is_not_shown_found_or_run_even_set_on(
    server: FastMCP,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    caller: str,
    platform: Platform,
) -> None:
    """Server history copies Discord only: its feature is declared for Discord, so on Slack and
    Teams, set on, the tool is not listed, not found, its session has it off, and a call is
    refused in the feature's own words."""
    tenant_id = await _workspace(sessionmaker, platform, "on")
    assert TOOL not in await _seen(server, sessionmaker, monkeypatch, caller, tenant_id, platform)
    if caller == "a Claude chat":
        assert TOOL in await _session_off(sessionmaker, tenant_id, platform)
    found = {query: TOOL in await _found(server, query) for query in PLAIN_SEARCHES}
    assert not any(found.values()), found
    async with Client(server) as client:
        with pytest.raises(ToolError) as refused:
            await client.call_tool(TOOL, {})
    assert str(refused.value) == ELSEWHERE
