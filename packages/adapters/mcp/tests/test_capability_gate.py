"""A capability feature Off refuses its tools at the server, on every path.

Drives the real app: the live registry, the real identity middleware and `call_tool` proxy.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import mcp.types as mt
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.middleware.capability_gate import CapabilityGateMiddleware, caller_places
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools._pageless import WATCH_TOOLS
from daimon.adapters.mcp.tools._web_url import tenant_links
from daimon.adapters.mcp.tools.skill_loading import session_skills
from daimon.core.agent_chat_requester import UNREAD, record_driver
from daimon.core.agent_skill_files import MAX_EDIT_BYTES
from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.config import (
    ArtifactPagesSettings,
    ComputeSettings,
    NotebookSettings,
    ReportHostSettings,
    SelfKnowledgeSettings,
    Settings,
    WebSettings,
)
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.features.tool_gate import SELF_KNOWLEDGE_TOOLS, STOP_TOOLS, server_gate_key
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_hold import HOLD_CLAIM
from daimon.core.own_tools import LEAD_INTAKE_STEP_TOOLS
from daimon.core.private_job import ONLY_TO_OWNER
from daimon.core.repo_memory_tools import REPO_MEMORY_TOOLS
from daimon.core.routine_approval import revision_now
from daimon.core.routine_place import RUN_UNAVAILABLE
from daimon.core.scope import DeploymentDefault
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.skill_loading import SKILL_LOADER_TOOLS, CallerSkills, LoadableSkill
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.stores.session_settle_state import (
    SessionProvenance,
    erase_agent_chat_provenance_for_account,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import RENAMED_DAIMON_TOOLS
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_routine, make_tenant
from daimon.testing.ma import no_agents
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity
from .test_tool_schema_snapshot import (
    _fully_configured_settings,  # pyright: ignore[reportPrivateUsage]
)

OFF = "is turned off here"
UNSET = "isn't set up here yet"


def _set_up() -> Settings:
    """Every capability's setup present, so only a feature Off refuses."""
    return _fully_configured_settings().model_copy(
        update={
            "report_host": ReportHostSettings(
                host_url=HttpUrl("http://report-host:8002"), admin_secret=SecretStr("r" * 32)
            ),
            "compute": ComputeSettings(
                enabled=True,
                deployment_id="d",
                cloud_run_project="p",
                cloud_run_service_account="s@p.iam.gserviceaccount.com",
            ),
            "web": WebSettings(public_url=HttpUrl("https://app.example.com/")),
        }
    )


async def _app(
    sessionmaker: async_sessionmaker[AsyncSession], settings: Settings | None = None
) -> FastMCP:
    app = create_mcp_app(
        anthropic=no_agents(),
        settings=settings or _set_up(),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
    )
    return app.state.mcp


async def _tenant(sessionmaker: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with sessionmaker() as session, session.begin():
        return (await make_tenant(session)).id


async def _set(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    key: str,
    value: str,
    target: FeatureTarget | None = None,
) -> None:
    async with sessionmaker() as session, session.begin():
        await set_feature_value(
            session,
            tenant_id=tenant_id,
            target=target or FeatureTarget("workspace"),
            key=key,
            value=value,
            set_by=None,
            surface="chat",
        )


async def _enable(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    *names: str,
) -> None:
    """The agent's toolset lists only these Daimon tools, by name."""
    await record_enabled_daimon_tools(
        sessionmaker,
        tenant_id=tenant_id,
        agent_id=agent_id,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": False},
                "configs": [{"name": name, "enabled": True} for name in names],
            }
        ],
    )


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


async def _error(client: Client[FastMCPTransport], tool: str, arguments: dict[str, object]) -> str:
    try:
        await client.call_tool(tool, arguments)
    except ToolError as exc:
        return str(exc)
    return ""


#: How a caller that is no lead intake workflow step is answered about such a step's tools.
STEP_ONLY = "Only a lead intake workflow's step can use this tool."


async def test_every_capability_tool_when_its_feature_is_off_is_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    registered = {t.name for t in await mcp.local_provider.list_tools()}
    gated = {tool for tools in CAPABILITY_TOOLS.values() for tool in tools}
    assert gated <= registered, f"capability tools missing from the registry: {gated - registered}"
    tenant_id = await _tenant(sessionmaker)
    for key in CAPABILITY_TOOLS:
        await _set(sessionmaker, tenant_id, key, "off")
    _as(monkeypatch, tenant_id, platform="cli")
    async with Client(mcp) as client:
        for key, tools in sorted(CAPABILITY_TOOLS.items()):
            for tool in sorted(tools - STOP_TOOLS):
                message = await _error(client, tool, {})
                # A lead intake step's own tools are refused to any other caller first,
                # whatever the feature says (`own_tool_set`): they never run either way.
                step_only = tool in LEAD_INTAKE_STEP_TOOLS and STEP_ONLY in message
                assert OFF in message or step_only, f"{tool} ran with {key} Off: {message!r}"
        for tool in sorted(STOP_TOOLS):
            message = await _error(client, tool, {})
            assert OFF not in message, f"{tool} must stay callable to stop running work"


@pytest.mark.parametrize("proxied", [False, True])
async def test_a_call_to_a_renamed_tool_says_its_new_name(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, proxied: bool
) -> None:
    """A conversation from before the rename may still ask for `fly_*`. No old name
    runs anything: the caller is told where the tool went, in plain words."""
    mcp = await _app(sessionmaker)
    registered = {t.name for t in await mcp.local_provider.list_tools()}
    assert set(RENAMED_DAIMON_TOOLS.values()) <= registered, "every new name is a real tool"
    assert not set(RENAMED_DAIMON_TOOLS) & registered, "no old name is kept as a second tool"
    _as(monkeypatch, await _tenant(sessionmaker), platform="cli")
    async with Client(mcp) as client:
        for old_name, new_name in sorted(RENAMED_DAIMON_TOOLS.items()):
            message = (
                await _error(client, "call_tool", {"name": old_name, "arguments": {}})
                if proxied
                else await _error(client, old_name, {})
            )
            assert f"{old_name} is now called {new_name}. Call {new_name} instead." in message
            assert "Unknown tool" not in message


async def test_repo_memory_tools_when_memory_is_off_for_the_workspace_are_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    await _set(sessionmaker, tenant_id, "repo_memory", "off")
    _as(monkeypatch, tenant_id, platform="cli")
    async with Client(mcp) as client:
        for tool in sorted(REPO_MEMORY_TOOLS):
            message = await _error(client, tool, {})
            assert OFF in message, f"{tool} ran with repo_memory Off: {message!r}"


async def test_a_capability_tool_when_its_feature_is_on_is_not_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    _as(monkeypatch, tenant_id, platform="cli")
    async with Client(mcp) as client:
        message = await _error(client, "list_routines", {})
    assert OFF not in message, f"routines is On by default: {message!r}"


async def test_a_proxied_call_when_the_feature_is_off_is_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    await _set(sessionmaker, tenant_id, "routines", "off")
    _as(monkeypatch, tenant_id, platform="cli")
    async with Client(mcp) as client:
        message = await _error(client, "call_tool", {"name": "list_routines", "arguments": {}})
    assert OFF in message, f"the call_tool proxy reached list_routines: {message!r}"
    assert message.endswith("Ask an admin or an owner to turn it on."), "an owner may turn it on"


@pytest.mark.parametrize(
    ("caller", "off", "call", "says_off"),
    [
        ("person", "artifacts", ("artifact_publish", {}), True),
        ("person", None, ("artifact_publish", {}), False),
        ("new set", "notebooks", ("publish", {"what": "notebook"}), True),
        ("new set", "notebooks", ("publish", {"what": "report"}), False),
        ("held", "artifacts", ("artifact_publish", {}), False),
    ],
    ids=["off", "on", "merged-tool-off", "merged-tool-other-part", "held-caller"],
)
async def test_a_proxied_call_to_a_tool_that_waits_for_approval_says_when_it_is_off(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    caller: str,
    off: str | None,
    call: tuple[str, dict[str, str]],
    says_off: bool,
) -> None:
    """The proxy's own refusal sends the caller to the tool's listed name, which a feature
    that is Off here does not list. Refused either way; a held caller is not told more."""
    mcp = await _app(sessionmaker)
    tenant_id, agent_id = await _tenant(sessionmaker), uuid.uuid4()
    for feature in ("artifacts", "notebooks"):
        await _set(sessionmaker, tenant_id, feature, "off" if feature == off else "on")
    claims: dict[str, object] = {"chat_agent_id": str(agent_id)}
    if caller == "new set":
        await _enable(sessionmaker, tenant_id, agent_id, "publish", "call_tool")
    if caller == "held":
        claims[HOLD_CLAIM] = {"platform": "discord", "channel_id": "C1", "client": False}
    _as(monkeypatch, tenant_id, platform="discord", **claims)
    async with Client(mcp) as client:
        message = await _error(client, "call_tool", {"name": call[0], "arguments": call[1]})
    assert (OFF in message) is says_off, message
    assert ("can't run through call_tool" in message) is not says_off, message


async def test_an_agent_key_when_its_channel_turns_the_feature_off_is_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    await _set(sessionmaker, tenant_id, "github", "off", FeatureTarget("channel", channel_id="c1"))
    agent_id = str(uuid.uuid4())
    # Self-hosted: the key's agent is looked up in the records, where it has none.
    key = {"platform": "discord", "agent_id": agent_id, "anthropic_disabled": True}
    _as(monkeypatch, tenant_id, **key, bound_channel_id="c1")
    async with Client(mcp) as client:
        bound = await _error(client, "github_connect", {})
        _as(monkeypatch, tenant_id, **key, bound_channel_id="c2")
        elsewhere = await _error(client, "github_connect", {})
    assert OFF in bound, f"the key bound to the Off channel reached github_connect: {bound!r}"
    assert OFF not in elsewhere, f"a key in another channel was refused: {elsewhere!r}"


async def test_an_agent_key_whose_agent_has_the_web_app_off_is_kept_from_the_web_app(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The key's derived uuid maps to its agent, whose agent-tier Off then applies."""
    tenant_id = await _tenant(sessionmaker)
    web = WebSettings(public_url="https://app.example.com/")  # type: ignore[arg-type]
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=MagicMock(spec=AsyncAnthropic),  # type: ignore[arg-type]
        settings=_set_up().model_copy(update={"web": web}),
        deployment_default=DeploymentDefault(),
    )
    derived = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_k")
    runtime.resolver_cache.derived_agent_ids[(tenant_id, derived)] = "agent_k"
    auth = auth_identity(
        uuid.uuid4(),
        tenant_id,
        is_admin=False,
        is_platform_admin=False,
        platform="discord",
        agent_id=derived,
    )
    assert await tenant_links(runtime, auth) is not None, "On: the caller gets links"
    await _set(sessionmaker, tenant_id, "web_awareness", "off", FeatureTarget("agent", "agent_k"))
    assert await tenant_links(runtime, auth) is None, "Off at the key's agent: no web_url"
    web_tool = await _gate(sessionmaker, auth, "list_web_invites", runtime)
    lookup = await _gate(sessionmaker, auth, "list_web_people", runtime)
    assert OFF in web_tool, f"the key's agent has the web app Off but reached it: {web_tool!r}"
    assert OFF not in lookup, f"allowances and owners need the people lookup: {lookup!r}"


async def test_the_tool_list_when_a_feature_is_off_drops_its_tools_for_an_external_client(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    _as(monkeypatch, tenant_id, platform="cli")
    notebooks = CAPABILITY_TOOLS["notebooks"]
    async with Client(mcp) as client:
        before = {t.name for t in await client.list_tools()}
        await _set(sessionmaker, tenant_id, "notebooks", "off")
        after = {t.name for t in await client.list_tools()}
    assert before & notebooks, "the notebook tools are listed while notebooks is On"
    assert not after & notebooks, f"Off notebook tools listed: {after & notebooks}"
    assert "get_long_job" in after, "a stop tool stays listed though long jobs is Off"


async def test_cloud_computers_stay_off_until_a_workspace_turns_them_on(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Off by default even once the operator set compute up: nothing is offered or runs."""
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    _as(monkeypatch, tenant_id, platform="cli")
    launch = {"template": "mmm", "origin_context_id": str(uuid.uuid4())}
    # The ones listed by name; the rest are found through search.
    compute = frozenset({"compute_launch_session", "compute_extend_session"})
    async with Client(mcp) as client:
        before = {t.name for t in await client.list_tools()}
        refused = await _error(client, "compute_launch_session", launch)
        await _set(sessionmaker, tenant_id, "compute", "on")
        after = {t.name for t in await client.list_tools()}
        allowed = await _error(client, "compute_launch_session", launch)
        # Turned Off again with a machine running: list and stop stay, the rest is refused.
        await _set(sessionmaker, tenant_id, "compute", "off")
        on_machine = {
            "session_id": str(uuid.uuid4()),
            "origin_context_id": launch["origin_context_id"],
        }
        run = await _error(client, "compute_run_bash", {**on_machine, "command": "id"})
        kept = [
            await _error(client, "compute_list_sessions", {"origin_context_id": str(uuid.uuid4())}),
            await _error(client, "compute_stop_session", on_machine),
        ]
    assert not before & compute, f"cloud computer tools listed while Off: {before & compute}"
    assert refused == (
        "Cloud computers is turned off here, so compute_launch_session can't run. "
        "Nothing was done. Ask a server admin to turn it on."
    ), "only a server admin can turn it on, so the refusal names one"
    assert compute <= after, "a workspace On offers them"
    assert OFF not in allowed, f"the gate let the call through: {allowed!r}"
    assert OFF in run, f"a command ran with cloud computers Off: {run!r}"
    assert not [message for message in kept if OFF in message], "list and stop stay callable"


async def test_the_tool_list_for_a_chat_credential_is_left_whole(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A native turn checks its live catalogue against its allowlist: the list must not shrink."""
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    _as(monkeypatch, tenant_id, platform="discord", chat_agent_id=str(uuid.uuid4()))
    async with Client(mcp) as client:
        before = {t.name for t in await client.list_tools()}
        await _set(sessionmaker, tenant_id, "routines", "off")
        after = {t.name for t in await client.list_tools()}
    assert before == after, f"a chat credential's list changed: {before ^ after}"


async def test_notebook_tools_when_the_server_lacks_a_host_leave_a_chat_credentials_list(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker can't judge the notebook host, so the server drops the tools from a chat
    credential's whole list too, and refuses a call as not set up rather than turned off."""
    unset = _set_up().model_copy(update={"notebook": NotebookSettings()})
    mcp = await _app(sessionmaker, unset)
    tenant_id = await _tenant(sessionmaker)
    notebooks = CAPABILITY_TOOLS["notebooks"]
    _as(monkeypatch, tenant_id, platform="discord", chat_agent_id=str(uuid.uuid4()))
    async with Client(mcp) as client:
        listed = {t.name for t in await client.list_tools()}
        message = await _error(client, "list_notebooks", {})
    assert not listed & notebooks, f"notebook tools listed without a host: {listed & notebooks}"
    assert "publish_report" in listed, "a tool that is set up stays listed"
    assert f"{FEATURES['notebooks'].name} {UNSET}" in message, f"wrong refusal: {message!r}"
    assert OFF not in message, f"a missing host is not a feature turned off: {message!r}"


async def test_page_tools_outside_the_listed_workspaces_leave_every_list_and_are_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`DAIMON_ARTIFACT_PAGES__WORKSPACES` without the caller's workspace: no page tool exists."""
    settings = _set_up().model_copy(
        update={"artifact_pages": ArtifactPagesSettings(workspaces=(uuid.uuid4(),))}
    )
    mcp = await _app(sessionmaker, settings)
    tenant_id = await _tenant(sessionmaker)
    pages = CAPABILITY_TOOLS["artifacts"]
    _as(monkeypatch, tenant_id, platform="discord", chat_agent_id=str(uuid.uuid4()))
    async with Client(mcp) as client:
        listed_tools = await client.list_tools()
        message = await _error(client, "artifact_list", {})
    listed = {t.name for t in listed_tools}
    assert not listed & pages, f"page tools listed: {listed & pages}"
    assert "publish_report" in listed, "other tools stay listed"
    assert message == "artifact_list isn't available here. Nothing was done."
    _assert_pageless(listed_tools)


@pytest.mark.parametrize("listed", [False, True], ids=["none-listed", "off-here"])
async def test_without_pages_the_watch_tools_stay_discords_alone(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, listed: bool
) -> None:
    """With no workspace listed, or artifacts off where it runs, a Slack caller sees no watch
    tool and is refused one."""
    pages = ArtifactPagesSettings(workspaces="*" if listed else ())
    mcp = await _app(sessionmaker, _set_up().model_copy(update={"artifact_pages": pages}))
    tenant_id = await _tenant(sessionmaker)
    if listed:
        await _set(sessionmaker, tenant_id, "artifacts", "off")
    _as(monkeypatch, tenant_id, platform="slack")
    async with Client(mcp) as client:
        listed = {t.name for t in await client.list_tools()}
        message = await _error(client, "list_watches", {})
    assert not listed & WATCH_TOOLS, f"watch tools listed: {listed & WATCH_TOOLS}"
    assert message == "list_watches isn't available here. Nothing was done."


def _assert_pageless(tools: list[mt.Tool]) -> None:
    """The watch tools stay listed but never offer or name pages."""
    watch = {t.name: t for t in tools if t.name in ("create_watch", "rotate_watch_key")}
    assert set(watch) == {"create_watch", "rotate_watch_key"}, "the watch tools stay listed"
    for tool in watch.values():
        text = json.dumps(tool.input_schema) + (tool.description or "")
        assert not re.search("page|artifact", text, re.I), f"{tool.name} names pages: {text}"
    assert watch["create_watch"].input_schema["properties"]["source"]["enum"] == [
        "poll",
        "callback",
    ]


async def test_watch_tools_name_no_pages_where_artifacts_is_off(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    mcp = await _app(sessionmaker)
    tenant_id = await _tenant(sessionmaker)
    _as(monkeypatch, tenant_id, platform="discord")
    await _set(sessionmaker, tenant_id, "artifacts", "on")
    async with Client(mcp) as client:
        [before] = [t for t in await client.list_tools() if t.name == "create_watch"]
        await _set(sessionmaker, tenant_id, "artifacts", "off")
        after = await client.list_tools()
    assert "page_event" in before.input_schema["properties"]["source"]["enum"], "pages are on"
    _assert_pageless(after)


def test_server_gate_key_covers_every_gated_tool_but_the_stop_tools() -> None:
    for key, tools in {**CAPABILITY_TOOLS, "repo_memory": REPO_MEMORY_TOOLS}.items():
        for tool in tools:
            expected = None if tool in STOP_TOOLS else key
            assert server_gate_key(tool) == expected, f"{tool} should be gated by {expected}"
    assert server_gate_key("search_tools") is None, "an ungated tool needs no feature read"


async def _two_running_origins(
    sessionmaker: async_sessionmaker[AsyncSession], channels: tuple[str, str]
) -> tuple[uuid.UUID, AuthIdentity]:
    """A session with one running turn in each of `channels` (same thread name)."""
    ma_agent = "agent_gate"
    now = datetime.now(UTC)
    async with sessionmaker() as session, session.begin():
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        for channel in channels:
            await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                parent_channel_id=channel,
                thread_id=channel,
                responder_ma_agent_id=ma_agent,
                responder_name="daimon",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                expires_at=now + timedelta(minutes=5),
                now=now,
                sender_foreign=False,
                shared_channel=False,
                chat_session_id="session-1",
            )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=ma_agent),
        chat_session_id="session-1",
    )
    return tenant.id, auth


class _Context:
    """The part of a middleware context the gate reads."""

    def __init__(self, auth: AuthIdentity, tool: str) -> None:
        self.message = SimpleNamespace(name=tool, arguments={})
        self.fastmcp_context = SimpleNamespace(get_state=self._state)
        self._auth = auth

    async def _state(self, _name: str) -> AuthIdentity:
        return self._auth


async def _gate(
    sessionmaker: async_sessionmaker[AsyncSession],
    auth: AuthIdentity,
    tool: str,
    runtime: McpRuntime | None = None,
) -> str:
    gate = CapabilityGateMiddleware(
        runtime
        or McpRuntime(
            session_factory=sessionmaker,
            client=MagicMock(spec=AsyncAnthropic),  # type: ignore[arg-type]
            settings=_set_up(),
            deployment_default=DeploymentDefault(),
        )
    )

    async def ran(_context: object) -> str:
        return "ran"

    try:
        return str(await gate.on_call_tool(_Context(auth, tool), ran))  # type: ignore[arg-type]
    except ToolError as exc:
        return str(exc)


async def test_a_session_with_two_running_turns_is_refused_when_either_place_has_it_off(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Turns in different channels cannot be told apart, so a channel Off in either refuses."""
    tenant_id, auth = await _two_running_origins(sessionmaker, ("chan-a", "chan-b"))
    await _set(
        sessionmaker, tenant_id, "routines", "off", FeatureTarget("channel", channel_id="chan-b")
    )
    refused = await _gate(sessionmaker, auth, "list_routines")
    assert OFF in refused, f"one turn's channel is Off, yet the call ran: {refused!r}"
    other = await _gate(sessionmaker, auth, "github_connect")
    assert OFF not in other, f"a feature that is On in both places was refused: {other!r}"


async def test_connection_tools_need_both_features_in_a_running_session(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Claim 10: a session from before the block is refused at its next call, every tool."""
    tenant_id, auth = await _two_running_origins(sessionmaker, ("chan-a", "chan-a"))
    await _set(sessionmaker, tenant_id, "connections", "on")
    tools = sorted(CAPABILITY_TOOLS["connections"])
    agent = FeatureTarget("agent", agent_id="agent_gate")
    for value, runs in (("ask", True), ("off", False), ("on", True)):
        await _set(sessionmaker, tenant_id, "agent_connections", value, agent)
        said = {tool: await _gate(sessionmaker, auth, tool) for tool in tools}
        assert all((text == "ran") is runs for text in said.values()), f"{value}: {said}"
    await _set(sessionmaker, tenant_id, "connections", "off")
    assert all([OFF in await _gate(sessionmaker, auth, tool) for tool in tools]), "On is no way in"


async def test_a_session_with_two_turns_in_one_place_reads_that_place(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id, auth = await _two_running_origins(sessionmaker, ("chan-a", "chan-a"))
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=MagicMock(spec=AsyncAnthropic),  # type: ignore[arg-type]
        settings=_set_up(),
        deployment_default=DeploymentDefault(),
    )
    places = await caller_places(runtime, auth, None)
    assert [(p.channel_id, p.thread_id) for p in places] == [("chan-a", None)], (
        f"two turns in one channel and thread are one place: {places}"
    )
    await _set(
        sessionmaker, tenant_id, "routines", "off", FeatureTarget("channel", channel_id="chan-a")
    )
    assert OFF in await _gate(sessionmaker, auth, "list_routines"), "that place's Off holds"


async def test_self_knowledge_tools_follow_the_feature_for_every_caller(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Off: hidden and refused, the `call_tool` proxy too; On (the default), they read this
    release's docs, web pages left out where the web app is Off. A chat credential's list,
    the catalogue a pinned provider install keeps exactly, never changes with it."""
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs/slack.md").write_text("# Slack\n\nInstall the app.\n")
    (tmp_path / "docs/web.md").write_text("---\nknowledge: web\n---\n# Web\n")
    roots = SelfKnowledgeSettings(docs_root=tmp_path / "docs", source_root=tmp_path)
    mcp = await _app(sessionmaker, _set_up().model_copy(update={"self_knowledge": roots}))
    tenant_id = await _tenant(sessionmaker)
    page, search = {"page": "slack.md"}, {"query": "Daimon's own documentation"}
    await _set(sessionmaker, tenant_id, "self_knowledge", "off")
    _as(monkeypatch, tenant_id, platform="discord", chat_agent_id=str(uuid.uuid4()))
    async with Client(mcp) as client:
        chat_before = {t.name for t in await client.list_tools()}
        chat_found_off = str(await client.call_tool("search_tools", search))
    _as(monkeypatch, tenant_id, platform="cli")
    async with Client(mcp) as client:
        hidden = str(await client.call_tool("search_tools", search))
        refused = await _error(client, "read_daimon_docs", page)
        proxied = await _error(client, "call_tool", {"name": "read_daimon_docs", "arguments": page})
        await _set(sessionmaker, tenant_id, "self_knowledge", "on")
        shown = str(await client.call_tool("search_tools", search))
        read = await client.call_tool("call_tool", {"name": "read_daimon_docs", "arguments": page})
        web_on = await _error(client, "read_daimon_docs", {"page": "web.md"})
        await _set(sessionmaker, tenant_id, "web_awareness", "off")
        web_off = await _error(client, "read_daimon_docs", {"page": "web.md"})
    _as(monkeypatch, tenant_id, platform="discord", chat_agent_id=str(uuid.uuid4()))
    async with Client(mcp) as client:
        chat_after = {t.name for t in await client.list_tools()}
        chat_found_on = str(await client.call_tool("search_tools", search))
    assert "read_daimon_docs" not in hidden, "Off: search does not find it"
    assert OFF in refused and OFF in proxied, f"Off refuses, the proxy too: {proxied!r}"
    assert "read_daimon_docs" in shown, "On, search finds it"
    assert "Install the app." in str(read.content), f"On reads the page: {read.content!r}"
    assert not web_on, f"a web page reads where the web app is On: {web_on!r}"
    assert "no page" in web_off, f"a web page is hidden where the web app is Off: {web_off!r}"
    assert chat_before == chat_after, "a chat credential's list is left whole"
    assert "read_daimon_docs" not in chat_found_off, "Off: a chat credential's search skips it"
    assert "read_daimon_docs" in chat_found_on, "On: and finds it"
    assert not chat_after & SELF_KNOWLEDGE_TOOLS, "behind search: a pinned catalogue keeps"


_LOADER_AGENT = "agent_loader"


async def _live_session(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    grant: str,
    loadable: tuple[tuple[str, str], ...],
) -> None:
    """A live chat session with a running turn whose Daimon credential signs `grant`,
    recording `loadable`."""
    fields = ("ma_agent_id", "model_id", "system_sha256", "skills_sha256", "environment_id")
    config = SessionSnapshot.model_validate(
        {
            **dict.fromkeys((*fields, "tools_sha256", "mcp_servers_sha256", "agent_name"), "x"),
            **dict.fromkeys(("repo_url", "repo_branch", "memory_store_id", "vault_id")),
            "env_sha256": None,
            "agent_version": 1,
            "chat_session_id": grant,
            "loadable_skills": loadable,
        }
    )
    thread = str(uuid.uuid4())
    now = datetime.now(UTC)
    async with sessionmaker() as session, session.begin():
        await create_thread_session(
            session,
            tenant_id=tenant_id,
            platform="discord",
            thread_id=thread,
            account_id=account_id,
            ma_session_id=f"sess_{grant}",
            effective_config=config,
        )
        await create_origin(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            platform="discord",
            parent_channel_id=thread,
            thread_id=thread,
            responder_ma_agent_id=_LOADER_AGENT,
            responder_name="daimon",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now + timedelta(minutes=5),
            now=now,
            sender_foreign=False,
            shared_channel=False,
            chat_session_id=grant,
        )


def _chat(
    monkeypatch: pytest.MonkeyPatch,
    tenant_id: uuid.UUID,
    account: uuid.UUID,
    grant: str,
    **claims: object,
) -> None:
    """Call as `account`'s chat credential for the session that `grant` names."""
    _as(
        monkeypatch,
        tenant_id,
        sub=str(account),
        platform="discord",
        chat_agent_id=str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_LOADER_AGENT)),
        chat_session_id=grant,
        **claims,
    )


async def test_the_skill_loader_follows_the_calling_sessions_recorded_skills(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Inert and fail-closed: with nothing Dynamic, search reads no session; only a session
    that recorded skills to load finds the loader by search; a Dynamic value at the place
    alone shows nothing, every other call refuses, and no tool list ever changes."""
    mcp = await _app(sessionmaker)
    tenant_id, account = await _tenant_and_account(sessionmaker)
    await _live_session(sessionmaker, tenant_id, account, "grant-a", (("skill_a", "1"),))
    await _live_session(sessionmaker, tenant_id, account, "grant-none", ())
    search = {"query": "load_skill loadable skills this conversation loads only when needed"}
    reads: list[str | None] = []

    async def counted(runtime: McpRuntime, auth: AuthIdentity) -> CallerSkills:
        reads.append(auth.chat_session_id)
        return await session_skills(runtime, auth)

    monkeypatch.setattr(capability_gate, "session_skills", counted)
    _chat(monkeypatch, tenant_id, account, "grant-a")
    async with Client(mcp) as client:
        inert = str(await client.call_tool("search_tools", search))
    assert "load_skill" not in inert and not reads, "nothing Dynamic: search reads no session"
    await _set(sessionmaker, tenant_id, "channel_skills", "dynamic")
    load: dict[str, object] = {"name": "load_skill", "arguments": {"name": "pdf"}}
    seen: dict[str, tuple[str, str, set[str]]] = {}
    for grant in ("grant-a", "grant-none", "grant-unknown"):
        _chat(monkeypatch, tenant_id, account, grant)
        async with Client(mcp) as client:
            found = str(await client.call_tool("search_tools", search))
            refused = await _error(client, "call_tool", load)
            listed = {t.name for t in await client.list_tools()}
        seen[grant] = (found, refused, listed)
    _as(monkeypatch, tenant_id, platform="cli")
    async with Client(mcp) as client:
        cli = {t.name for t in await client.list_tools()}
    assert "load_skill" in seen["grant-a"][0], "a session with skills to load finds it"
    for grant in ("grant-none", "grant-unknown"):
        found, refused, _ = seen[grant]
        assert "load_skill" not in found, f"{grant}: Dynamic at the place alone shows nothing"
        assert "no skills to load" in refused, f"{grant}: and a call refuses: {refused!r}"
    lists = [listed for _, _, listed in seen.values()]
    assert all(listed == lists[0] for listed in lists), "the chat tool list never changes"
    assert not (lists[0] | cli) & SKILL_LOADER_TOOLS, "the loader is behind search for everyone"


async def _routine_of(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, *, private: bool
) -> tuple[uuid.UUID, uuid.UUID]:
    async with sessionmaker() as session, session.begin():
        row = await new_routine(session, tenant_id, created_by_user_id="u-owner")
        await set_routine_private(session, row.id, private=private)
        current = await get_routine(session, row.id, tenant_id=tenant_id)
        assert current is not None
        execution = await new_routine_execution(
            session, tenant_id=tenant_id, routine_id=row.id,
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            revision=await revision_now(session, current),
        )  # fmt: skip
    return row.id, execution


@pytest.mark.parametrize("private", [True, False], ids=["private", "shared"])
async def test_a_private_job_lists_the_skill_loader_where_it_has_skills_to_load(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, private: bool
) -> None:
    """It has no search to find the loader by."""
    mcp = await _app(sessionmaker)
    tenant_id, account = await _tenant_and_account(sessionmaker)
    await _live_session(sessionmaker, tenant_id, account, "grant-a", (("skill_a", "1"),))
    await _live_session(sessionmaker, tenant_id, account, "grant-none", ())
    routine_id, execution = await _routine_of(sessionmaker, tenant_id, private=private)
    for grant, loads in (("grant-a", True), ("grant-none", False)):
        _chat(
            monkeypatch, tenant_id, account, grant,
            routine_id=str(routine_id), execution_id=str(execution),
            routine_started_private=private,
        )  # fmt: skip
        async with Client(mcp) as client:
            listed = {t.name for t in await client.list_tools()}
        expected = SKILL_LOADER_TOOLS if private and loads else set[str]()
        assert listed & SKILL_LOADER_TOOLS == expected, grant
    _chat(
        monkeypatch, tenant_id, account, "grant-a",
        routine_id=str(routine_id), execution_id=str(uuid.uuid4()),
    )  # fmt: skip
    async with Client(mcp) as client:
        assert await client.list_tools() == [], "a fire that ended lists no tools"


@pytest.mark.parametrize("private", [True, False], ids=["private", "shared"])
async def test_a_private_job_calls_no_tool_off_its_list_whatever_started_it(
    sessionmaker: async_sessionmaker[AsyncSession], private: bool
) -> None:
    """A live fire checks the private list even without an owner-DM proof."""
    tenant_id, account = await _tenant_and_account(sessionmaker)
    routine_id, execution = await _routine_of(sessionmaker, tenant_id, private=private)
    run = auth_identity(
        account, tenant_id, role=Role.USER, platform="discord", chat_agent_id=uuid.uuid4(),
        routine_id=routine_id, execution_id=execution, routine_started_private=private,
    )  # fmt: skip
    for tool in ("report_routine_problem", "memory_create", "search_tools", "call_tool"):
        assert await _gate(sessionmaker, run, tool) == (ONLY_TO_OWNER if private else "ran"), tool
    assert await _gate(sessionmaker, run, "where_am_i") == "ran"
    expired = replace(run, execution_id=uuid.uuid4())
    assert await _gate(sessionmaker, expired, "where_am_i") == (
        RUN_UNAVAILABLE if private else "ran"
    )


@pytest.mark.parametrize("private", [False, True], ids=["shared-start", "private-start"])
@pytest.mark.parametrize("change", ["edited", "deleted", "kind"])
async def test_a_routine_keeps_its_starting_kind_after_a_change(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    private: bool,
    change: str,
) -> None:
    tenant_id, account = await _tenant_and_account(sessionmaker)
    routine_id, execution = await _routine_of(sessionmaker, tenant_id, private=private)
    run = auth_identity(
        account, tenant_id, role=Role.USER, platform="discord", chat_agent_id=uuid.uuid4(),
        routine_id=routine_id, execution_id=execution, routine_started_private=private,
    )  # fmt: skip
    async with sessionmaker() as session, session.begin():
        if change == "edited":
            await session.execute(
                text("UPDATE routines SET trigger_message = 'Edited' WHERE id = :id"),
                {"id": routine_id},
            )
        elif change == "deleted":
            await session.execute(text("DELETE FROM routines WHERE id = :id"), {"id": routine_id})
        else:
            await set_routine_private(session, routine_id, private=not private)
    assert await _gate(sessionmaker, run, "where_am_i") == (RUN_UNAVAILABLE if private else "ran")
    assert await _gate(sessionmaker, run, "send_message") == (
        RUN_UNAVAILABLE if private else "ran"
    ), "a shared run keeps its message tool"
    mcp = await _app(sessionmaker)
    _chat(
        monkeypatch, tenant_id, account, "grant-a",
        routine_id=str(routine_id), execution_id=str(execution),
        routine_started_private=private,
    )  # fmt: skip
    async with Client(mcp) as client:
        listed = {tool.name for tool in await client.list_tools()}
    assert bool(listed) is not private


@pytest.mark.parametrize("change", ["unchanged", "edited", "private", "deleted"])
async def test_an_older_routine_credential_needs_an_unchanged_shared_row(
    sessionmaker: async_sessionmaker[AsyncSession], change: str
) -> None:
    tenant_id, account = await _tenant_and_account(sessionmaker)
    routine_id, execution = await _routine_of(sessionmaker, tenant_id, private=False)
    run = auth_identity(
        account, tenant_id, role=Role.USER, platform="discord", chat_agent_id=uuid.uuid4(),
        routine_id=routine_id, execution_id=execution,
    )  # fmt: skip
    async with sessionmaker() as session, session.begin():
        if change == "edited":
            await session.execute(
                text("UPDATE routines SET trigger_message = 'Edited' WHERE id = :id"),
                {"id": routine_id},
            )
        elif change == "private":
            await set_routine_private(session, routine_id)
        elif change == "deleted":
            await session.execute(text("DELETE FROM routines WHERE id = :id"), {"id": routine_id})
    assert await _gate(sessionmaker, run, "where_am_i") == (
        "ran" if change == "unchanged" else RUN_UNAVAILABLE
    )


async def test_the_loader_serves_only_the_calling_sessions_skills(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A recorded skill loads, held turn or not, with files it can't serve named; another
    session's skill, or the same grant under another account, is refused."""
    from daimon.adapters.mcp.tools import skill_loading as tools

    mcp = await _app(sessionmaker)
    tenant_id, account = await _tenant_and_account(sessionmaker)
    async with sessionmaker() as session, session.begin():
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None, "the tenant exists"
        other = (await make_account(session, tenant=tenant)).id
    await _live_session(
        sessionmaker, tenant_id, account, "grant-a", (("skill_a", "1"), ("skill_c", "1"))
    )
    await _live_session(sessionmaker, tenant_id, other, "grant-b", (("skill_b", "1"),))
    named = {"skill_a": "Report", "skill_b": "Secret", "skill_c": "Plain"}

    async def skills(
        _c: object, _s: object, held: tuple[tuple[str, str], ...]
    ) -> tuple[LoadableSkill, ...]:
        return tuple(LoadableSkill(i, v, named[i], "") for i, v in held)

    async def skill(_c: object, _s: object, skill_id: str, version: str) -> LoadableSkill:
        return LoadableSkill(skill_id, version, named[skill_id], "")

    async def files(_c: object, _s: object, found: LoadableSkill) -> dict[str, bytes]:
        extra = {} if found.name == "Plain" else {"logo.png": b"\x89PNG\xff"}
        return {"SKILL.md": f"# {found.name}".encode(), **extra}

    monkeypatch.setattr(tools, "fetch_loadable_skills", skills)
    monkeypatch.setattr(tools, "fetch_loadable_skill", skill)
    monkeypatch.setattr(tools, "fetch_skill_files", files)

    async def call(grant: str, sub: uuid.UUID, name: str, **claims: object) -> str:
        _chat(monkeypatch, tenant_id, sub, grant, **claims)
        async with Client(mcp) as client:
            try:
                return str(await client.call_tool("load_skill", {"name": name}))
            except ToolError as exc:
                return f"refused: {exc}"

    held = {HOLD_CLAIM: {"platform": "discord", "channel_id": "C1", "client": False}}
    served = await call("grant-a", account, "Report")
    by_id = await call("grant-a", account, "skill_a", **held)
    assert "# Report" in served and "logo.png" in served, served
    assert f"over {MAX_EDIT_BYTES:,} bytes" in served, "a file it can't serve is named"
    link = re.search(r'curl -fsSL "https?://[^"]+/skill-files/([^"]+)" \| tar -xz', served)
    assert link, f"a skill with other files gets the command that saves them: {served}"
    assert "15 minutes" in served, "and how long its link works"
    assert "skill-files" not in await call("grant-a", account, "Plain"), "none for SKILL.md alone"
    assert "# Report" in by_id, f"a held turn loads its own skill, by id too: {by_id}"
    assert (await call("grant-a", account, "Secret")).startswith("refused"), "another session's"
    assert (await call("grant-a", account, "skill_b")).startswith("refused"), "by id neither"
    assert "no skills to load" in await call("grant-a", other, "Report"), "another account"
    described = {t.name: t.description for t in await mcp.local_provider.list_tools()}
    assert f"{MAX_EDIT_BYTES:,}" in (described["load_skill"] or ""), "it states the size limit"


_UNREADABLE = "Couldn't check whether this tool is turned on here. Nothing was done. Try again."
#: The grant an agent-chat session's Daimon credential signs (`chat_session_id`).
_GRANT = "agent-chat-grant"


def _runtime(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, *agents: str
) -> McpRuntime:
    """A runtime that already knows `agents` by their derived uuids, as after a first lookup."""
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=MagicMock(spec=AsyncAnthropic),  # type: ignore[arg-type]
        settings=_set_up(),
        deployment_default=DeploymentDefault(),
    )
    for agent in agents:
        derived = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent)
        runtime.resolver_cache.derived_agent_ids[(tenant_id, derived)] = agent
    return runtime


async def _sent(
    sessionmaker: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID | None,
    *,
    grant: str | None = _GRANT,
    channel: str | None = None,
    session_id: str = "sesn_chat",
    resumed_by_person: bool = False,
) -> None:
    """A send on an agent-chat session, or a signed-in person's resume of it, recorded as
    the send paths record it."""
    await record_driver(
        sessionmaker,
        managed_session_id=session_id,
        signed_in_person=resumed_by_person,
        session_status="idle",
        earlier=UNREAD,
        provenance=SessionProvenance(grant=grant, channel_id=channel, account_id=account_id),
        resuming=resumed_by_person,
    )


def _agent_chat(
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent: str,
    *,
    grant: str = _GRANT,
    **fields: object,
) -> AuthIdentity:
    """The credential of an agent-chat session's own agent: a chat execution with no turn
    origin, no routine and no agent key, signing the session's grant."""
    return auth_identity(
        account_id,
        tenant_id,
        role=Role.USER,
        platform="discord",
        is_chat_execution=True,
        chat_agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent),
        chat_session_id=grant,
        **fields,
    )


async def _tenant_and_account(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> tuple[uuid.UUID, uuid.UUID]:
    async with sessionmaker() as session, session.begin():
        tenant = await make_tenant(session)
        return tenant.id, (await make_account(session, tenant=tenant)).id


async def test_an_agent_chat_session_reads_its_own_agents_tier(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Its session's tools were chosen with its agent (`agent_chat.py`), so the gate reads that
    agent's tier too. Cloud computers is a capability: an Off set above is a ceiling; below
    the default or an On, the agent's own value decides."""
    tenant_id, account_id = await _tenant_and_account(sessionmaker)
    await _sent(sessionmaker, account_id)
    runtime = _runtime(sessionmaker, tenant_id, "agent_chat")
    auth = _agent_chat(account_id, tenant_id, "agent_chat")
    agent = FeatureTarget("agent", "agent_chat")
    await _set(sessionmaker, tenant_id, "compute", "on", agent)
    agent_on = await _gate(sessionmaker, auth, "compute_launch_session", runtime)
    await _set(sessionmaker, tenant_id, "compute", "off")
    workspace_off = await _gate(sessionmaker, auth, "compute_launch_session", runtime)
    await _set(sessionmaker, tenant_id, "compute", "on")
    await _set(sessionmaker, tenant_id, "compute", "off", agent)
    agent_off = await _gate(sessionmaker, auth, "compute_launch_session", runtime)
    assert agent_on == "ran", f"On for the agent, default for the workspace: {agent_on!r}"
    assert OFF in workspace_off, (
        f"an Off above is a ceiling the agent can't lift: {workspace_off!r}"
    )
    assert OFF in agent_off, f"Off for the agent, On for the workspace, yet it ran: {agent_off!r}"


async def test_an_agent_chat_session_keeps_the_channel_its_tools_were_chosen_for(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A session a channel-bound key started was given that channel's tools. A channel Off set
    after the session was made still refuses, though its agent has the feature On."""
    tenant_id, account_id = await _tenant_and_account(sessionmaker)
    await _sent(sessionmaker, account_id, channel="chan-k")
    runtime = _runtime(sessionmaker, tenant_id, "agent_chat")
    auth = _agent_chat(account_id, tenant_id, "agent_chat")
    await _set(sessionmaker, tenant_id, "compute", "on", FeatureTarget("agent", "agent_chat"))
    before = await _gate(sessionmaker, auth, "compute_launch_session", runtime)
    await _set(
        sessionmaker, tenant_id, "compute", "off", FeatureTarget("channel", channel_id="chan-k")
    )
    after = await _gate(sessionmaker, auth, "compute_launch_session", runtime)
    assert before == "ran", f"On for the agent, nothing set for the channel: {before!r}"
    assert OFF in after, f"Off for the session's channel, yet it ran: {after!r}"


async def test_a_chat_thread_after_its_turn_ended_keeps_the_workspace(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A chat thread's credential outlives its turn's origin. With no agent-chat session
    recorded for its grant, it reads the workspace as before: an agent On lets nothing
    through that the workspace's default Off refuses."""
    tenant_id, account_id = await _tenant_and_account(sessionmaker)
    runtime = _runtime(sessionmaker, tenant_id, "agent_turn")
    ended = _agent_chat(account_id, tenant_id, "agent_turn", grant="turn-session")
    await _set(sessionmaker, tenant_id, "compute", "on", FeatureTarget("agent", "agent_turn"))
    refused = await _gate(sessionmaker, ended, "compute_launch_session", runtime)
    assert await caller_places(runtime, ended, None) == [FeaturePlace(tenant_id, "discord")]
    assert OFF in refused, f"the ended turn's credential gained its agent's On: {refused!r}"


async def test_an_agent_chat_session_whose_agent_cant_be_found_is_refused(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leaving the agent out would drop an agent-tier Off without a word, so the call is refused,
    as any place the gate can't read is."""
    tenant_id, account_id = await _tenant_and_account(sessionmaker)
    await _sent(sessionmaker, account_id)
    await _set(sessionmaker, tenant_id, "compute", "on")
    # Self-hosted: the agent is looked up in the records, where it has none.
    missing = _agent_chat(account_id, tenant_id, "agent_gone", anthropic_disabled=True)
    gone = await _gate(sessionmaker, missing, "compute_launch_session")

    async def unreachable(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("the provider can't be reached")

    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.capability_gate.find_agent_by_derived_uuid_cached",
        unreachable,
    )
    failed = await _gate(
        sessionmaker, _agent_chat(account_id, tenant_id, "agent_x"), "list_routines"
    )
    assert gone == _UNREADABLE, f"an agent that isn't found must refuse: {gone!r}"
    assert failed == _UNREADABLE, f"a lookup that fails must refuse: {failed!r}"


_CALLERS = (
    "plain client",
    "agent key",
    "agent key not found",
    "hub",
    "chat turn",
    "chat turn naming its origin",
    "chat thread after its turn ended",
    "routine",
    "routine not found",
    "agent chat",
    "agent chat resumed by a signed-in person",
    "agent chat without a platform",
    "agent chat with no send recorded",
    "agent chat recorded before its grant was",
    "agent chat of another account",
    "agent chat whose account was erased",
)


@pytest.mark.parametrize("caller", _CALLERS)
async def test_each_caller_kind_reads_the_places_it_is_known_by(
    sessionmaker: async_sessionmaker[AsyncSession], caller: str
) -> None:
    """Only a recorded agent-chat session gains its channel and agent; every other kind keeps
    the places it had, a session no send of this release recorded too."""
    now = datetime.now(UTC)
    async with sessionmaker() as session, session.begin():
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        other = await make_account(session, tenant=tenant)
        routine = await make_routine(
            session, tenant=tenant, agent_id="agent_routine", channel_id="chan-r"
        )
        origins = {}
        for grant, expires in (("turn-session", 5), ("ended-session", -5)):
            origins[grant] = await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                parent_channel_id="chan-t",
                thread_id="thread-t",
                responder_ma_agent_id="agent_turn",
                responder_name="daimon",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                expires_at=now + timedelta(minutes=expires),
                now=now,
                sender_foreign=False,
                shared_channel=False,
                chat_session_id=grant,
            )
    t = tenant.id
    recorded = {
        "agent chat": (account.id, _GRANT),
        "agent chat resumed by a signed-in person": (account.id, _GRANT),
        "agent chat without a platform": (account.id, _GRANT),
        "agent chat recorded before its grant was": (account.id, None),
        "agent chat of another account": (other.id, _GRANT),
        "agent chat whose account was erased": (account.id, _GRANT),
    }
    if caller in recorded:
        owner, grant = recorded[caller]
        resumed = caller == "agent chat resumed by a signed-in person"
        await _sent(sessionmaker, owner, grant=grant, channel="chan-k", resumed_by_person=resumed)
    if caller == "agent chat whose account was erased":
        # What the account's erasure runs (`erasure.ERASABLE`).
        async with sessionmaker.begin() as db:
            await erase_agent_chat_provenance_for_account(db, account_id=account.id)
    agents = ("agent_key", "agent_hub", "agent_turn", "agent_routine", "agent_chat")
    runtime = _runtime(sessionmaker, t, *agents)

    def derived(agent: str) -> uuid.UUID:
        return derive_agent_uuid(tenant_id=t, ma_agent_id=agent)

    def who(**fields: object) -> AuthIdentity:
        return auth_identity(account.id, t, role=Role.USER, is_admin=False, **fields)

    def turn(agent: str, **fields: object) -> AuthIdentity:
        return who(
            platform="discord", is_chat_execution=True, chat_agent_id=derived(agent), **fields
        )

    in_turn = turn("agent_turn", chat_session_id="turn-session")
    turn_place = FeaturePlace(t, "discord", "chan-t", "thread-t", agent_id="agent_turn")
    workspace = FeaturePlace(t, "discord")
    chat = turn("agent_chat", chat_session_id=_GRANT)
    chat_place = FeaturePlace(t, "discord", "chan-k", agent_id="agent_chat")
    known: dict[str, tuple[AuthIdentity, str | None, FeaturePlace]] = {
        "plain client": (who(platform="cli"), None, FeaturePlace(t, "cli")),
        "agent key": (
            who(platform="discord", agent_id=derived("agent_key"), bound_channel_id="chan-k"),
            None,
            FeaturePlace(t, "discord", "chan-k", agent_id="agent_key"),
        ),
        # The key's tier is extra: a failed or empty lookup leaves it out, never refusing.
        "agent key not found": (
            who(platform="discord", agent_id=uuid.uuid4(), anthropic_disabled=True),
            None,
            workspace,
        ),
        # As `hub._auth_for` builds it: the signed-in person with the agent they named.
        "hub": (
            who(platform="discord", agent_id=derived("agent_hub"), platform_user_id="u-1"),
            None,
            FeaturePlace(t, "discord", agent_id="agent_hub"),
        ),
        "chat turn": (in_turn, None, turn_place),
        "chat turn naming its origin": (in_turn, str(origins["turn-session"].id), turn_place),
        "chat thread after its turn ended": (
            turn("agent_turn", chat_session_id="ended-session"),
            str(origins["ended-session"].id),
            workspace,
        ),
        "routine": (
            turn("agent_routine", routine_id=routine.id, execution_id=uuid.uuid4()),
            None,
            FeaturePlace(t, "discord", "chan-r", agent_id="agent_routine"),
        ),
        "routine not found": (turn("agent_routine", routine_id=uuid.uuid4()), None, workspace),
        "agent chat": (chat, None, chat_place),
        # A session made before this release is found once a person resumes it, too.
        "agent chat resumed by a signed-in person": (chat, None, chat_place),
        # As its session's tools were chosen (`agent_chat.py`: `auth.platform or "mcp"`).
        "agent chat without a platform": (
            who(
                is_chat_execution=True, chat_agent_id=derived("agent_chat"), chat_session_id=_GRANT
            ),
            None,
            FeaturePlace(t, "mcp", "chan-k", agent_id="agent_chat"),
        ),
        # Until its next send records it, a session made before this release reads as before.
        "agent chat with no send recorded": (chat, None, workspace),
        "agent chat recorded before its grant was": (chat, None, workspace),
        "agent chat of another account": (chat, None, workspace),
        "agent chat whose account was erased": (chat, None, workspace),
    }
    assert set(known) == set(_CALLERS)
    auth, named, place = known[caller]
    assert await caller_places(runtime, auth, named) == [place]


@pytest.mark.parametrize(
    ("surface", "decided"),
    [({"no_confirmation_surface": True}, True), ({}, False)],
)
async def test_a_provider_steps_daimon_call_is_decided_by_its_lanes_step(
    monkeypatch: pytest.MonkeyPatch, surface: dict[str, bool], decided: bool
) -> None:
    """A provider turn's credential (its row's surface) is decided by the step running in
    its lane; a Managed Agents credential is decided in its session instead."""
    from daimon.adapters.mcp.middleware import capability_gate

    asked: list[tuple[uuid.UUID, object, object]] = []

    async def no_step(_sm: object, _s: object, *, run_id: uuid.UUID, **kw: object) -> None:
        asked.append((run_id, kw["execution_id"], kw["calls"]))

    monkeypatch.setattr(capability_gate, "running_step_decider", no_step)
    run, grant = uuid.uuid4(), uuid.uuid4()
    auth = AuthIdentity(
        account_id=uuid.uuid4(), tenant_id=uuid.uuid4(), role=Role.USER,
        workflow_run_id=run, execution_id=grant, **surface,
    )  # fmt: skip
    runtime = SimpleNamespace(session_factory=None, settings=None, connections="deps")
    refused = await capability_gate.step_refusal(runtime, auth, "remember", {})  # type: ignore[arg-type]
    assert (refused is not None, asked) == (
        (True, [(run, grant, "deps")]) if decided else (False, [])
    )


async def test_a_selfhosted_steps_daimon_call_is_decided_by_its_lanes_step(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The credential a self-hosted step's harness gets names its run and lane, so the
    server's step decider rules its Daimon calls as it does a provider step's."""
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.middleware import capability_gate
    from daimon.core.lead_intake_execution import WorkflowExecution
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
    from mux.contracts.ids import ModelRef, Scope
    from mux.contracts.resources import AgentSpec

    tenant_id, account_id = await _tenant_and_account(sessionmaker)
    records = SelfHostedAgents(sessionmaker)
    harness = await records.create(
        resource_scope(tenant_id=str(tenant_id), account_id=str(account_id)),
        AgentSpec(name="harness", model=ModelRef(provider="selfhosted", id="m")),
        key="harness",
    )
    run, grant, secret = uuid.uuid4(), uuid.uuid4(), b"s" * 32
    minted = await mint_turn_mcp_authorization(
        sessionmaker,
        scope=Scope(
            tenant_id=str(tenant_id),
            account_id=str(account_id),
            principal_id="caller",
            authorization_id="admitted",
        ),
        agent=harness.ref,
        agents=records,
        secret=secret,
        deadline_s=300,
        workflow_execution=WorkflowExecution(run, grant),
    )
    verifier = DaimonJWTVerifier(secret=secret, sessionmaker=sessionmaker)
    access = await verifier.verify_token(minted.header.get_secret_value().removeprefix("Bearer "))
    assert access is not None, "the harness credential verifies"
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: access
    )
    asked: list[tuple[uuid.UUID, object]] = []

    async def no_step(_sm: object, _s: object, *, run_id: uuid.UUID, **kw: object) -> None:
        asked.append((run_id, kw["execution_id"]))

    monkeypatch.setattr(capability_gate, "running_step_decider", no_step)
    async with Client(await _app(sessionmaker)) as client:
        refused = await _error(client, "list_routines", {})
    assert (refused, asked) == (capability_gate._NO_STEP, [(run, grant)])  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("report_host", [True, False])
async def test_a_merged_tool_is_gated_by_the_part_its_call_stands_for(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    report_host: bool,
) -> None:
    """`publish` stands for the notebook tools and the report tool, each behind its own
    capability: a call is refused only for a part that is not set up, and the tool
    leaves the list only when no part is."""
    update: dict[str, object] = {"notebook": NotebookSettings()}
    if not report_host:
        update["report_host"] = ReportHostSettings()
    mcp = await _app(sessionmaker, _set_up().model_copy(update=update))
    ran: list[str] = []

    async def publish(what: str) -> str:
        ran.append(what)
        return what

    mcp.tool(publish, name="publish")
    tenant_id, agent_id = await _tenant(sessionmaker), uuid.uuid4()
    # An agent with the new set, which lists `publish` by name.
    await _enable(sessionmaker, tenant_id, agent_id, "publish")
    _as(monkeypatch, tenant_id, platform="discord", chat_agent_id=str(agent_id))
    async with Client(mcp) as client:
        listed = {t.name for t in await client.list_tools()}
        refused = await _error(client, "publish", {"what": "notebook"})
        if report_host:
            assert (await client.call_tool("publish", {"what": "report"})).data == "report"
        else:
            assert UNSET in await _error(client, "publish", {"what": "report"})
    assert f"{FEATURES['notebooks'].name} {UNSET}" in refused
    assert ("publish" in listed) is report_host, "listed while one part is set up"
    assert ran == (["report"] if report_host else [])


@pytest.mark.parametrize(
    ("running", "tool", "allowed"),
    [
        ("daimon-mcp/read_window", "read_window", True),
        ("daimon-mcp/read_window", "remember", False),
        ("daimon-mcp/remember", "remember", False),
        (None, "read_window", False),
    ],
)
async def test_an_action_steps_own_call_runs_only_its_running_steps_listed_tool(
    monkeypatch: pytest.MonkeyPatch, running: str | None, tool: str, allowed: bool
) -> None:
    from contextlib import nullcontext

    from daimon.adapters.mcp.middleware import capability_gate

    async def found(_s: object, **_kw: object) -> str | None:
        return running

    monkeypatch.setattr(capability_gate, "running_action_tool", found)
    auth = AuthIdentity(
        account_id=uuid.uuid4(), tenant_id=uuid.uuid4(), role=Role.USER,
        workflow_run_id=uuid.uuid4(), execution_id=uuid.uuid4(), action_step=True,
    )  # fmt: skip
    runtime = SimpleNamespace(session_factory=nullcontext, settings=None)
    refused = await capability_gate.step_refusal(runtime, auth, tool, {})  # type: ignore[arg-type]
    assert (refused is None) is allowed, refused
    assert not auth.holds_own_authority, "no admin standing"
