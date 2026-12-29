"""Execution credentials cannot borrow a concurrent human origin via MCP."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.defaults.metadata import BUILTIN_AGENT_NAME
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores.domain import ChatPlatform, Role, TurnOriginRow
from daimon.core.stores.task_continuations import list_pending_continuations
from daimon.core.stores.turn_origins import bind_origin_session, create_origin, delete_origin
from daimon.testing import ma_agent
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import MARouter
from mux.testing.drivers.anthropic.ma import build_fake_anthropic, list_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SECRET = "origin-session-grant-test-secret!"


SOURCE = "agent_source"
TARGET = "agent_destination"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("execution", ["routine", "timer", "human"])
@pytest.mark.parametrize("selection", ["empty", "borrowed", "own"])
async def test_live_origin_grant_cannot_be_borrowed_by_unattended_execution(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    platform: ChatPlatform,
    execution: str,
    selection: str,
) -> None:
    db = committing_sessionmaker
    now = datetime.now(UTC)
    human_grant, caller_grant = str(uuid.uuid4()), str(uuid.uuid4())
    async with db.begin() as session:
        tenant = await make_tenant(session, platform=platform)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=platform, external_id="caller", tenant=tenant, account=account
        )

        async def origin(thread: str, grant: str, attended: bool) -> TurnOriginRow:
            made = await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform=platform,
                parent_channel_id="parent",
                thread_id=thread,
                responder_ma_agent_id=SOURCE,
                responder_name="source",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                now=now,
                expires_at=now + timedelta(hours=1),
                attended=attended,
                chat_session_id=grant,
                sender_foreign=False,
                shared_channel=False,
                # Only a person's message may request a fresh start.
                platform_message_id="M1" if attended else None,
            )
            await bind_origin_session(
                session, origin_id=made.id, chat_session_id=grant, human_invocation=attended
            )
            return made

        human = await origin("human-thread", human_grant, True)
        own = (
            None
            if execution == "routine"
            else await origin("4242", caller_grant, execution == "human")
        )
        # A routine also receives a real isolated session credential. Its lack
        # of an origin never permits sole-running-human discovery.
        token, _, _ = await mint_chat_mcp_token(
            session,
            account_id=account.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=SOURCE),
            secret=SECRET.encode(),
            now=now,
            chat_session_id=caller_grant,
        )
    target = ma_agent(id=TARGET, name=BUILTIN_AGENT_NAME, tenant_id=tenant.id)
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([target.model_dump(mode="json")]))
    router.add_agent(target)
    client = build_fake_anthropic(router.dispatch)
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test")),
            anthropic=AnthropicSettings(api_key=SecretStr("offline")),
            mcp=McpSettings(jwt_secret=SecretStr(SECRET), public_url=HttpUrl("https://test/mcp")),
        ),
        sessionmaker=db,
        anthropic=client,
    )
    selected = (
        ""
        if selection == "empty"
        else str(own.id if selection == "own" and own is not None else human.id)
    )
    reply = await call_mcp_tool(
        app,
        token=token,
        name="call_tool",
        arguments={
            "name": "start_fresh_task",
            "arguments": {"origin_context_id": selected},
        },
    )
    allowed = execution == "human" and selection == "own"
    result = reply.get("result", reply)
    assert result.get("isError") is (not allowed), reply
    if allowed:
        assert "Starting fresh" in str(result), reply
    async with db() as session:
        human_rows = await list_pending_continuations(
            session, tenant_id=tenant.id, platform=platform, thread_id=human.thread_id
        )
        rows = await list_pending_continuations(
            session, tenant_id=tenant.id, platform=platform, thread_id="4242"
        )
    assert human_rows == [] and rows == [], "a fresh start queues no hand-off turn"
    if own is not None:
        async with db.begin() as session:
            await delete_origin(session, origin_id=own.id)
    if allowed:
        ended = await call_mcp_tool(
            app,
            token=token,
            name="call_tool",
            arguments={
                "name": "start_fresh_task",
                "arguments": {"origin_context_id": selected},
            },
        )
        assert ended.get("result", ended).get("isError") is True, ended
