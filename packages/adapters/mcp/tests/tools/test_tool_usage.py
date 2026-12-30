"""Workspace totals through the MCP tool and its live admin gate."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import uuid4

from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.tool_usage import register_tool_usage
from daimon.core.config import DatabaseSettings, DiscordSettings, Settings
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.accounts import delete_account
from daimon.core.stores.company_data_calls import Call, add_calls
from daimon.core.stores.routines import create_routine
from daimon.core.turn_hold import TurnHold
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.mcp_server import MCPTestServer
from daimon.testing.sim.discord import DiscordAPI
from daimon.testing.sim.network import ProviderNetwork
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import production_identity_middleware

SECRET = b"synthetic-report-test-signing-key"
WORKSPACE = "999999999999999999"
ADMIN = "111111111111111111"
MEMBER = "222222222222222222"


async def test_tool_usage_from_chat_and_routine_credentials(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    now = datetime.now(UTC)
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        other = await make_tenant(db)
        former = await make_account(db, tenant=tenant)
        other_account = await make_account(db, tenant=other)
        admin = await make_platform_principal(
            db, platform="discord", external_id=ADMIN, tenant=tenant
        )
        member = await make_platform_principal(
            db, platform="discord", external_id=MEMBER, tenant=tenant
        )
        call = Call(
            id=uuid4(),
            at=now,
            tenant_id=tenant.id,
            account_id=admin.account_id,
            agent_id=None,
            server="data",
            tool="search",
            place="room",
            entry="chat",
            routine_id=None,
            platform="discord",
            outcome="answered",
            reason=None,
            sitting_id=None,
            ms=20,
            server_ms=10,
        )
        await add_calls(
            db,
            [
                call,
                replace(
                    call,
                    id=uuid4(),
                    account_id=former.id,
                    place=None,
                    outcome="refused",
                    reason="not_allowed",
                    ms=40,
                    server_ms=None,
                ),
                replace(
                    call,
                    id=uuid4(),
                    account_id=former.id,
                    place="app",
                    entry="coding_tool",
                    ms=60,
                    server_ms=30,
                ),
                replace(
                    call, id=uuid4(), place="private", entry="workflow", server_ms=None, ms=None
                ),
                replace(call, id=uuid4(), tool="get_record", entry="routine", server_ms=None),
                replace(call, id=uuid4(), tool="older", at=now - timedelta(days=31)),
                replace(call, id=uuid4(), tenant_id=other.id, account_id=other_account.id),
                replace(
                    call, id=uuid4(), tenant_id=other.id, account_id=other_account.id, tool="other"
                ),
            ],
        )
        assert await delete_account(db, account_id=former.id) == 1
        tokens = {}
        for person in (admin, member):
            routine = await create_routine(
                db,
                tenant_id=tenant.id,
                created_by_user_id=person.external_id,
                agent_id="agent",
                agent_name="daimon",
                cron_expr="0 9 * * *",
                timezone_="UTC",
                trigger_message="Summarise tool usage.",
                channel_id="123",
            )
            for origin in ("chat", "routine", "held"):
                tokens[person.external_id, origin], _, _ = await mint_chat_mcp_token(
                    db,
                    account_id=person.account_id,
                    agent_id=uuid4(),
                    secret=SECRET,
                    now=now,
                    chat_session_id=f"session-{uuid4()}",
                    routine_execution=None if origin == "chat" else (routine.id, uuid4()),
                    hold=TurnHold(platform="discord", channel_id="123", client=False)
                    if origin == "held"
                    else None,
                )

    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://unused/db")),
        discord=DiscordSettings(bot_token=SecretStr("offline")),
        _env_file=None,  # pyright: ignore[reportCallIssue]
    )
    async with AsyncAnthropic(api_key="offline") as anthropic:
        mcp = MCPTestServer(
            name="tool-usage", auth=DaimonJWTVerifier(secret=SECRET, sessionmaker=sessions)
        )
        mcp.add_middleware(production_identity_middleware(sessions, settings=settings))
        register_tool_usage(mcp, McpRuntime(sessions, anthropic, settings, DeploymentDefault()))
        app = mcp.http_app()

        async def report(user: str, origin: str, **arguments: object) -> dict[str, Any]:
            rpc = await call_mcp_tool(
                app,
                token=tokens[user, origin],
                name="get_tool_usage",
                arguments=arguments,
            )
            assert "result" in rpc, rpc
            return cast(dict[str, Any], rpc["result"])

        discord = DiscordAPI(guild=int(WORKSPACE), owner=int(ADMIN))
        with ProviderNetwork({discord.host: discord}).installed():
            chat = await report(ADMIN, "chat", limit=1)
            assert not chat.get("isError"), chat
            assert chat["structuredContent"] == {
                "days": 30,
                "tools": [
                    {
                        "tool": "search",
                        "calls": 4,
                        "people": 1,
                        "former_member_calls": 2,
                        "by_place": {"room": 1, "unknown": 1, "app": 1, "private": 1},
                        "by_entry": {"chat": 2, "coding_tool": 1, "workflow": 1},
                        "outcomes": [["answered", None, 3], ["refused", "not_allowed", 1]],
                        "p50_ms": 40,
                        "p95_ms": 58,
                        "server_p50_ms": 20,
                        "server_p95_ms": 29,
                    }
                ],
                "total_tools": 2,
                "note": "Calls made while the database was unavailable may be missing.",
            }
            routine = await report(ADMIN, "routine", limit=1)
            assert routine.get("structuredContent") == chat["structuredContent"], routine
            every = await report(ADMIN, "routine", days=32)
            rows = every["structuredContent"]["tools"]
            assert [(row["tool"], row["by_entry"], row["server_p50_ms"]) for row in rows] == [
                ("search", {"chat": 2, "coding_tool": 1, "workflow": 1}, 20),
                ("get_record", {"routine": 1}, None),
                ("older", {"chat": 1}, 10),
            ]
            for user, origin in [(MEMBER, "chat"), (MEMBER, "routine"), (ADMIN, "held")]:
                refused = await report(user, origin)
                assert refused["isError"] is True, refused
                assert "structuredContent" not in refused
            for field, invalid, maximum in [("days", 0, 90), ("limit", 201, 200)]:
                bad = await report(ADMIN, "routine", **{field: invalid})
                assert bad["isError"] is True, bad
                assert f"{field} must be from 1 to {maximum}." in bad["content"][0]["text"]
