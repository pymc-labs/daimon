"""Registration proves the exact owner-approved provider call before queuing work."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import _conversation_calls
from daimon.adapters.mcp.tools import long_jobs as tools
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.long_jobs_selfhosted import AGENT_KEY, MODEL_KEY
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import long_jobs as store
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import set_funding_mode
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Client
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import async_sessionmaker

from ..harness import auth_identity


@pytest.mark.parametrize(
    "mode", ["approved", "provider_sealed", "unapproved", "different_command", "deadline_over"]
)
async def test_start_binds_approved_provider_identity_before_any_launch(
    db_engine, db_clean, monkeypatch, mode
):
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://unused/db"),
        anthropic=AnthropicSettings(api_key=SecretStr("fake")),
        _env_file=None,
    )
    async with sm.begin() as db:
        tenant = await make_tenant(db)
        owner = await make_account(db, tenant=tenant)
        await set_funding_mode(db, tenant_id=tenant.id, funding_mode="operator_funded")
        await set_feature_value(
            db,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="long_jobs",
            value="on",
            set_by=None,
            surface="chat",
        )
    auth = auth_identity(
        owner.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="user",
        chat_session_id="chat",
        seal_ids=frozenset({"provider-seal"}) if mode == "provider_sealed" else frozenset(),
    )
    origin_id = str(uuid.uuid4())
    origin = SimpleNamespace(
        attended=True,
        helper_of=None,
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        session_thread_id="thread",
        responder_ma_agent_id="agent_job",
        responder_name="worker",
    )
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(tools, "require_turn_origin", AsyncMock(return_value=origin))
    monkeypatch.setattr(tools._session_gate, "session_card_gap", AsyncMock(return_value=None))
    monkeypatch.setattr(
        _conversation_calls,
        "get_live_thread_session",
        AsyncMock(return_value=SimpleNamespace(ma_session_id="ses_parent")),
    )
    monkeypatch.setattr(
        tools, "resolve", AsyncMock(return_value=SimpleNamespace(environment_name="default"))
    )
    env = ma_environment(id="env_job", updated_at="2026-10-23T00:00:00Z")
    monkeypatch.setattr(tools, "find_environment_by_daimon_tag", AsyncMock(return_value=env))
    now = datetime.now(UTC).isoformat()
    arguments = dict(command="sleep 600", title="fit", origin_context_id=origin_id)
    if mode == "deadline_over":
        arguments["deadline_minutes"] = 71
    wire_args = dict(arguments)
    if mode == "different_command":
        wire_args["command"] = "echo different"
    events = [
        {
            "id": "call_approved",
            "type": "agent.mcp_tool_use",
            "mcp_server_name": "daimon-mcp",
            "name": "start_long_job",
            "input": wire_args,
            "processed_at": now,
        }
    ]
    if mode != "unapproved":
        events.append(
            {
                "id": "allow",
                "type": "user.tool_confirmation",
                "tool_use_id": "call_approved",
                "result": "allow",
                "processed_at": now,
            }
        )
    agent = ma_agent(id="agent_job", version=8)
    parent = ma_session(
        id="ses_parent",
        agent=agent,
        environment_id=env.id,
        metadata={
            "daimon_tenant": str(tenant.id),
            "daimon_account": str(owner.id),
            "daimon_channel": "channel",
            "daimon_thread": "thread",
            **({} if mode == "provider_sealed" else {"daimon_sealed": "prior-seal"}),
            "daimon_private_dm": "private-grant",
        },
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/ses_parent$",
        lambda _r, _m: httpx.Response(200, json=parent.model_dump(mode="json")),
    )
    router.add("GET", r"/v1/sessions/ses_parent/events$", lambda _r, _m: list_response(events))
    # No session-create route: any attempt to launch during registration fails.
    ma = build_fake_anthropic(router.dispatch)
    mcp = MCPTestServer("long jobs")
    tools.register_long_job_tools(
        mcp,
        McpRuntime(
            session_factory=sm, client=ma, settings=settings, deployment_default=DeploymentDefault()
        ),
    )
    try:
        async with Client(mcp) as client:
            if mode not in {"approved", "provider_sealed"}:
                with pytest.raises(ToolError):
                    await client.call_tool("start_long_job", arguments)
            else:
                first = await client.call_tool("start_long_job", arguments)
                second = await client.call_tool("start_long_job", arguments)
                assert first.data is not None and second.data is not None
                assert (
                    json.loads(first.content[0].text)["id"]
                    == json.loads(second.content[0].text)["id"]
                )
        async with sm.begin() as db:
            rows = await store.list_jobs(db, tenant_id=tenant.id, owner_account_id=owner.id)
            assert len(rows) == (1 if mode in {"approved", "provider_sealed"} else 0)
            if rows:
                [row] = rows
                assert row.source_metadata == {
                    "daimon_channel": "channel",
                    "daimon_thread": "thread",
                    "daimon_sealed": "provider-seal" if mode == "provider_sealed" else "prior-seal",
                    "daimon_private_dm": "private-grant",
                }
                assert row.owner_account_id == owner.id and row.parent_session_id == parent.id
                assert row.agent_id == agent.id and row.agent_version == 8
                assert row.environment_id == env.id and row.thread_id == "thread"
                assert row.tool_use_id == "call_approved" and row.worker_session_id is None
                assert row.state == "queued"
    finally:
        await ma.close()


#: Whichever agent answers a self-hosted reply: the setup's own, another self-hosted
#: record, or an agent stored on another backend on its own choice of model.
ANSWERING = ["sh_agent_setup", "sh_agent_1", "dm_agent_2", "agent_3"]


@pytest.mark.parametrize("responder", ANSWERING)
@pytest.mark.parametrize("mode", ["approved", "unapproved", "environment_changed"])
async def test_a_selfhosted_start_binds_its_journaled_approval_without_anthropic(
    db_engine, db_clean, monkeypatch, mode, responder
):
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://unused/db"), _env_file=None
    )
    async with sm.begin() as db:
        tenant = await make_tenant(db)
        owner = await make_account(db, tenant=tenant)
        await set_funding_mode(db, tenant_id=tenant.id, funding_mode="operator_funded")
        await set_feature_value(
            db,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="long_jobs",
            value="on",
            set_by=None,
            surface="chat",
        )
    auth = auth_identity(
        owner.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="user",
        anthropic_disabled=True,
    )
    origin_id = str(uuid.uuid4())
    origin = SimpleNamespace(
        attended=True,
        helper_of=None,
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        responder_ma_agent_id=responder,
        responder_name="worker",
    )
    arguments = dict(command="sleep 600", title="fit", origin_context_id=origin_id)
    record = _conversation_calls.ConversationCalls(
        "sh_session_parent",
        {"daimon_tenant": str(tenant.id)},
        (
            _conversation_calls.RecordedCall(
                "call-1", "start_long_job", dict(arguments), approved=mode != "unapproved"
            ),
        ),
        late_auto_calls=True,
        agent_id="sh_agent_setup",
        agent_version=4,
        environment_id="sh_env_1",
        model="model-x",
    )
    approved_at = None if mode == "environment_changed" else datetime(2026, 12, 1, tzinfo=UTC)
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(tools, "require_turn_origin", AsyncMock(return_value=origin))
    monkeypatch.setattr(tools._session_gate, "session_card_gap", AsyncMock(return_value=None))
    monkeypatch.setattr(tools, "get_conversation_calls", AsyncMock(return_value=record))
    monkeypatch.setattr(tools, "approved_environment", AsyncMock(return_value=approved_at))
    ma = build_fake_anthropic(MARouter().dispatch)  # No routes: any Anthropic call fails.
    mcp = MCPTestServer("self-hosted long jobs")
    tools.register_long_job_tools(
        mcp,
        McpRuntime(
            session_factory=sm, client=ma, settings=settings, deployment_default=DeploymentDefault()
        ),
    )
    try:
        async with Client(mcp) as client:
            if mode != "approved":
                with pytest.raises(ToolError):
                    await client.call_tool("start_long_job", arguments)
            else:
                await client.call_tool("start_long_job", arguments)
        async with sm.begin() as db:
            rows = await store.list_jobs(db, tenant_id=tenant.id, owner_account_id=owner.id)
        assert len(rows) == (mode == "approved")
        if rows:
            [row] = rows
            assert (row.agent_id, row.agent_version, row.environment_id) == (
                responder,
                4,
                "sh_env_1",
            )
            assert row.environment_updated_at == approved_at
            assert row.parent_session_id == "sh_session_parent" and row.tool_use_id == "call-1"
            assert row.source_metadata[MODEL_KEY] == "model-x"
            assert row.source_metadata[AGENT_KEY] == "sh_agent_setup"
    finally:
        await ma.close()


@pytest.mark.parametrize("platform", ["slack", "teams"])
async def test_start_refuses_origins_without_completion_before_registration_or_spend(
    monkeypatch, platform
):
    from unittest.mock import MagicMock

    auth = auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, platform="discord", platform_user_id="user"
    )
    origin = SimpleNamespace(attended=True, platform=platform, helper_of=None)
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(tools, "require_turn_origin", AsyncMock(return_value=origin))
    approval = AsyncMock()
    registration = AsyncMock()
    admission = AsyncMock()
    monkeypatch.setattr(tools._session_gate, "session_card_gap", approval)
    monkeypatch.setattr(tools.store, "register", registration)
    monkeypatch.setattr(tools, "require_admission", admission)
    sm = MagicMock(spec=async_sessionmaker)
    sm.begin.side_effect = AssertionError("Unsupported origins must not access job storage")
    router = MARouter()  # No routes: any provider call fails this test.
    ma = build_fake_anthropic(router.dispatch)
    mcp = MCPTestServer("unsupported long jobs")
    tools.register_long_job_tools(
        mcp,
        McpRuntime(
            session_factory=sm,
            client=ma,
            settings=Settings(
                database=DatabaseSettings(url="postgresql+asyncpg://unused/db"),
                anthropic=AnthropicSettings(api_key=SecretStr("fake")),
                _env_file=None,
            ),
            deployment_default=DeploymentDefault(),
        ),
    )
    try:
        async with Client(mcp) as client:
            with pytest.raises(
                ToolError, match="long jobs report back only in Discord threads for now"
            ):
                await client.call_tool(
                    "start_long_job",
                    {
                        "command": "sleep 600",
                        "title": "fit",
                        "origin_context_id": str(uuid.uuid4()),
                    },
                )
        approval.assert_not_awaited()
        registration.assert_not_awaited()
        admission.assert_not_awaited()
        sm.begin.assert_not_called()
    finally:
        await ma.close()


async def test_start_refuses_a_daimon_owned_agent_before_any_read(monkeypatch):
    from unittest.mock import MagicMock

    auth = auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, platform="discord", platform_user_id="user"
    )
    origin = SimpleNamespace(
        attended=True, platform="discord", helper_of=None, responder_ma_agent_id="dm_agent_1"
    )
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(tools, "require_turn_origin", AsyncMock(return_value=origin))
    registration = AsyncMock()
    monkeypatch.setattr(tools.store, "register", registration)
    sm = MagicMock(spec=async_sessionmaker)
    sm.begin.side_effect = AssertionError("A refused agent must not access job storage")
    ma = build_fake_anthropic(MARouter().dispatch)
    mcp = MCPTestServer("owned agent long jobs")
    tools.register_long_job_tools(
        mcp,
        McpRuntime(
            session_factory=sm,
            client=ma,
            settings=Settings(
                database=DatabaseSettings(url="postgresql+asyncpg://unused/db"),
                anthropic=AnthropicSettings(api_key=SecretStr("fake")),
                _env_file=None,
            ),
            deployment_default=DeploymentDefault(),
        ),
    )
    try:
        async with Client(mcp) as client:
            with pytest.raises(ToolError, match="Long jobs are not available for this agent"):
                await client.call_tool(
                    "start_long_job",
                    {
                        "command": "sleep 600",
                        "title": "fit",
                        "origin_context_id": str(uuid.uuid4()),
                    },
                )
        registration.assert_not_awaited()
    finally:
        await ma.close()
