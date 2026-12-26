"""The main MCP endpoint is stateless: any instance answers any request.

A session id held in one process's memory stranded clients after a redeploy or
on a second instance ("server terminated the MCP session", 404). These run the
production factory over `httpx.ASGITransport` against real Postgres.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

import httpx
import httpx2
import pytest
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.stores import accounts
from daimon.core.stores.domain import Role
from daimon.testing.asgi import INIT_HEADERS, asgi_lifespan, parse_jsonrpc_response
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from fastmcp import Context, FastMCP
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import CLIENT_CAPABILITIES_META_KEY, PROTOCOL_VERSION_META_KEY
from mcp.types.version import HANDSHAKE_PROTOCOL_VERSIONS, MODERN_PROTOCOL_VERSIONS
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.types import ASGIApp

from .harness import registered_account_token

_LIST: dict[str, object] = {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}
_SEARCH: dict[str, object] = {
    "jsonrpc": "2.0",
    "id": 3,
    "method": "tools/call",
    "params": {"name": "search_tools", "arguments": {"query": "archive agent"}},
}


pytestmark = pytest.mark.usefixtures("platform_admin_edge")

#: One handshake era and the stateless one. A request of the stateless era is turned back
#: before any tool, because it would keep an account's visibility rules between requests.
ERAS = ["2025-06-18", MODERN_PROTOCOL_VERSIONS[-1]]
_MODERN_ENVELOPE = {
    PROTOCOL_VERSION_META_KEY: MODERN_PROTOCOL_VERSIONS[-1],
    CLIENT_CAPABILITIES_META_KEY: {},
}


def _assert_sent_to_handshake(response: httpx.Response) -> None:
    """The answer a client reads as "use initialize": the SDK's unsupported-version error,
    naming the handshake versions, and nothing that ran a tool."""
    assert response.status_code == 400, response.text
    error = response.json()["error"]
    assert error["code"] == -32022, error
    assert error["data"]["supported"] == list(HANDSHAKE_PROTOCOL_VERSIONS), error
    assert "result" not in response.json()


def _app(sessionmaker: async_sessionmaker[AsyncSession]) -> Starlette:
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://x/mcp")),
        ),
        sessionmaker=sessionmaker,
    )


@contextlib.asynccontextmanager
async def _client(app: ASGIApp) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)  # pyright: ignore[reportArgumentType]
    async with asgi_lifespan(app), httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        yield c


async def _tokens(sessionmaker: async_sessionmaker[AsyncSession]) -> tuple[str, str]:
    """(admin, member) tokens in one tenant."""
    async with sessionmaker() as s, s.begin():
        tenant = await make_tenant(s, platform="discord", workspace_id="guild-stateless")
        admin = await make_account(s, tenant=tenant)
        await accounts.set_role(s, admin.id, Role.ADMIN)
        member = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, tenant=tenant, account=admin, platform="discord", external_id="admin"
        )
        await make_platform_principal(
            s, tenant=tenant, account=member, platform="discord", external_id="member"
        )
    return await registered_account_token(
        sessionmaker, account_id=admin.id
    ), await registered_account_token(sessionmaker, account_id=member.id)


@pytest.mark.parametrize("era", ERAS)
async def test_admin_visibility_does_not_carry_over_on_a_shared_session_id(
    sessionmaker: async_sessionmaker[AsyncSession], era: str
) -> None:
    # fastmcp keys the visibility rules by the client's session id header: an
    # admin's request on it must not widen a member's later request on it.
    admin, member = await _tokens(sessionmaker)
    app = _app(sessionmaker)

    async def found(token: str) -> str:
        headers = {
            **INIT_HEADERS,
            "Authorization": f"Bearer {token}",
            "Mcp-Session-Id": "shared",
            "Mcp-Protocol-Version": era,
        }
        response = await c.post("/mcp", json=_SEARCH, headers=headers)
        if era in MODERN_PROTOCOL_VERSIONS:
            _assert_sent_to_handshake(response)
            return ""
        assert response.status_code == 200, response.text
        return str(parse_jsonrpc_response(response)["result"])

    async with _client(app) as c:
        admin_result = await found(admin)
        member_result = await found(member)
    if era not in MODERN_PROTOCOL_VERSIONS:
        assert "archive_agent" in admin_result, "an admin finds admin tools with no initialize"
    assert "archive_agent" not in member_result, "a member never sees an earlier admin's tools"


@pytest.mark.parametrize("era", ERAS)
async def test_visibility_rules_do_not_accumulate_on_a_resent_session_id(
    sessionmaker: async_sessionmaker[AsyncSession], era: str
) -> None:
    admin, _ = await _tokens(sessionmaker)
    app = _app(sessionmaker)
    mcp: FastMCP = app.state.mcp

    @mcp.tool
    async def count_visibility_rules(ctx: Context) -> int:  # pyright: ignore[reportUnusedFunction]
        # fastmcp's own state key for the rules enable_components appends.
        return len(await ctx.get_state("_visibility_rules") or [])

    call: dict[str, object] = {
        "jsonrpc": "2.0",
        "id": 4,
        "method": "tools/call",
        "params": {"name": "count_visibility_rules", "arguments": {}},
    }
    headers = {
        **INIT_HEADERS,
        "Authorization": f"Bearer {admin}",
        "Mcp-Session-Id": "resent",
        "Mcp-Protocol-Version": era,
    }
    counts: list[int] = []
    async with _client(app) as c:
        for _ in range(3):
            response = await c.post("/mcp", json=call, headers=headers)
            if era in MODERN_PROTOCOL_VERSIONS:
                _assert_sent_to_handshake(response)
                continue
            assert response.status_code == 200, response.text
            counts.append(response.json()["result"]["structuredContent"]["result"])
    if era not in MODERN_PROTOCOL_VERSIONS:
        assert counts[0] == counts[1] == counts[2], f"rules must not pile up per request: {counts}"


async def test_an_admin_request_never_widens_a_plain_tokens_next_request(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    admin, member = await _tokens(sessionmaker)
    app = _app(sessionmaker)
    headers = {**INIT_HEADERS, "Mcp-Protocol-Version": "2025-06-18"}

    async def listed(token: str, extra: dict[str, str]) -> set[str]:
        response = await c.post(
            "/mcp", json=_LIST, headers={**headers, "Authorization": f"Bearer {token}", **extra}
        )
        assert response.status_code == 200, response.text
        return {t["name"] for t in parse_jsonrpc_response(response)["result"]["tools"]}

    async with _client(app) as c:
        plain_before = await listed(member, {})
        await listed(admin, {})
        await listed(admin, {"Mcp-Session-Id": "x"})
        plain_after = await listed(member, {})
        plain_resent = await listed(member, {"Mcp-Session-Id": "x"})
    assert plain_before == plain_after == plain_resent


@pytest.mark.parametrize("how", ["header", "body", "header and body"])
async def test_a_request_of_the_stateless_era_never_reaches_a_tool(
    sessionmaker: async_sessionmaker[AsyncSession], how: str
) -> None:
    admin, _ = await _tokens(sessionmaker)
    app = _app(sessionmaker)
    call: dict[str, object] = {
        "jsonrpc": "2.0",
        "id": 9,
        "method": "tools/call",
        "params": {
            "name": "search_tools",
            "arguments": {"query": "archive agent"},
            **({"_meta": _MODERN_ENVELOPE} if "body" in how else {}),
        },
    }
    headers = {**INIT_HEADERS, "Authorization": f"Bearer {admin}"}
    if "header" in how:
        headers["Mcp-Protocol-Version"] = MODERN_PROTOCOL_VERSIONS[-1]
    async with _client(app) as c:
        response = await c.post("/mcp", json=call, headers=headers)
    _assert_sent_to_handshake(response)
    assert response.json()["id"] == 9, "the refusal answers the request it refuses"


@pytest.mark.parametrize("version", [None, MODERN_PROTOCOL_VERSIONS[-1]], ids=["none", "modern"])
async def test_a_body_nested_too_deep_to_read_is_refused_not_a_server_error(
    sessionmaker: async_sessionmaker[AsyncSession], version: str | None
) -> None:
    admin, _ = await _tokens(sessionmaker)
    headers = {**INIT_HEADERS, "Authorization": f"Bearer {admin}"}
    if version is not None:
        headers["Mcp-Protocol-Version"] = version
    async with _client(_app(sessionmaker)) as c:
        response = await c.post("/mcp", content=b"[" * 100_000, headers=headers)
    assert response.status_code == 400, response.text


async def test_an_sdk_2_client_in_auto_mode_falls_back_to_initialize_and_keeps_its_own_tools(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    admin, member = await _tokens(sessionmaker)
    app = _app(sessionmaker)
    async with _client(app):
        for token, sees_admin_tools in (
            (admin, True),
            (member, False),
            (admin, True),
            (member, False),
        ):
            sdk_http = httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),  # pyright: ignore[reportArgumentType]
                base_url="http://t",
                headers={"Authorization": f"Bearer {token}"},
            )
            transport = streamable_http_client("http://t/mcp", http_client=sdk_http)
            async with Client(transport, mode="auto") as client:
                assert client.session.initialize_result is not None, "it fell back to initialize"
                assert client.session.discover_result is None, (
                    "and never settled on the new revision"
                )
                found = await client.call_tool("search_tools", {"query": "archive agent"})
                assert ("archive_agent" in str(found.content)) is sees_admin_tools
