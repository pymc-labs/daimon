"""Middleware identity test via FastMCP's in-memory Client.

agent-chat narrowing tests use HTTP ASGI
transport because enable_components/disable_components require a real
session context (per test_rbac.py convention).
"""

from __future__ import annotations

import uuid

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.mcp_identity import (
    IdentityMiddleware,
)
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.core.host_memory import HOST_MEMORY_TAG
from daimon.core.host_web_fetch import HOST_WEB_FETCH_TAG, PINNED_HOST_TOOLS
from daimon.testing.asgi import call_mcp_tool, mcp_session
from daimon.testing.factories import make_account
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.server.context import Context
from fastmcp.server.transforms import Visibility
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

from .harness import McpError, auth_identity, production_identity_middleware


async def _list_tools(app: ASGIApp, *, token: str) -> list[str]:
    """Initialize an MCP HTTP session and call tools/list; return tool names."""
    result = await mcp_session(app, token=token, method="tools/list")
    tools_payload = result.get("result", result)
    return [t["name"] for t in tools_payload.get("tools", [])]  # type: ignore[union-attr]


def _make_narrowing_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    token_map: dict[str, dict[str, str]],
) -> ASGIApp:
    """Build a minimal FastMCP app with IdentityMiddleware and two tools.

    Tools:
      - ``agent_tool`` tagged {"agent-chat"} — visible only to agent sessions
      - ``regular_tool`` with no tags — visible by default, hidden when narrowed

    Uses StaticTokenVerifier so token claims are supplied directly without
    a real DB lookup (the middleware resolvers use get_access_token() claims).
    """
    mcp = FastMCP(name="narrowing-test", auth=StaticTokenVerifier(tokens=token_map))
    mcp.add_middleware(production_identity_middleware(sessionmaker))

    @mcp.tool(tags={"agent-chat"})  # pyright: ignore[reportArgumentType]
    async def agent_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "agent"

    @mcp.tool
    async def regular_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "regular"

    return mcp.http_app()  # pyright: ignore[reportReturnType]


async def _fixture_is_admin_resolver_false(_ctx: object) -> str | None:
    return None


async def _fixture_internal_resolver_false(_ctx: object) -> str | None:
    return None


async def test_identity_middleware_sets_auth_state_on_tool_call(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    assert len(captured) == 1, "middleware should run on tool call"
    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.account_id == account_id, "should carry account_id"
    assert got.tenant_id == tenant_id, "should carry tenant_id"


async def test_identity_middleware_populates_platform_and_external_id_from_claims(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Middleware reads platform and external_id from injected claims.

    The in-memory Client transport bypasses HTTP auth — get_access_token() returns
    None, so platform and external_id are None in the in-memory test path.
    Non-None claim injection is tested end-to-end via HTTP in
    test_server_http_auth.py::test_verified_token_carries_platform_and_external_id_claims.

    This test verifies that when the token carries platform/external_id claims
    the middleware passes them through without error (the None path is the in-memory
    transport path; the non-None path requires the HTTP transport).
    """
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    assert len(captured) == 1, "middleware should run on tool call"
    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    # In-memory transport: get_access_token() returns None → claims are None.
    # HTTP transport with StaticTokenVerifier is tested in test_server_http_auth.py.
    assert got.platform is None, "platform is None when no access token present"
    assert got.external_id is None, "external_id is None when no access token present"


async def test_identity_middleware_platform_external_id_none_when_claims_absent(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    assert len(captured) == 1, "middleware should not raise when platform/external_id claims absent"
    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity even with no claims"
    assert got.platform is None, "platform should be None when claim absent"
    assert got.external_id is None, "external_id should be None when claim absent"


#: The two protocol eras a client can speak: the handshake era refuses at the
#: handshake, the stateless era refuses at the call. A refusal in both.
PROTOCOL_ERAS = ["legacy", "2026-07-28"]


@pytest.mark.parametrize("era", PROTOCOL_ERAS)
async def test_identity_middleware_rejects_missing_tenant_id(
    era: str,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """If tenant_resolver returns None, middleware raises AuthorizationError."""
    account_id = uuid.uuid4()

    async def fixture_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str | None:
        return None

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    ran: list[str] = []

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        ran.append("whoami")
        auth = await ctx.get_state("auth")
        return f"account={auth.account_id}" if auth else "none"

    # The middleware raises on every request. A client in the handshake era
    # meets it at the handshake (an MCP error); one in the stateless era meets
    # it at the call (a tool error). Either way the tool never runs.
    with pytest.raises((McpError, ToolError)) as refused:
        async with Client(mcp, mode=era) as client:  # pyright: ignore[reportArgumentType]
            await client.call_tool("whoami", {})
    assert "tenant_id" in str(refused.value).lower(), (
        "missing tenant_id should produce a recognisable error"
    )
    assert ran == [], "the tool never runs without a tenant"


async def test_auth_identity_default_agent_id_is_none() -> None:
    """AuthIdentity.agent_id defaults to None when not supplied."""
    from daimon.core.stores.domain import Role

    identity = auth_identity(uuid.uuid4(), uuid.uuid4(), role=Role.USER)
    assert identity.agent_id is None, "agent_id should default to None"


async def test_identity_middleware_populates_agent_id_when_claim_present(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Middleware decodes the agent_id JWT claim into AuthIdentity.agent_id.

    Note: when agent_id is present, agent-chat narrowing fires and hides all tools
    that lack the "agent-chat" tag. The whoami tool here is tagged "agent-chat"
    so it remains callable — the base behavior (agent_id populated on
    AuthIdentity) is unchanged; the agent-chat narrowing is an additive layer.
    """
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str:
        return str(agent_id)

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool(tags={"agent-chat"})  # pyright: ignore[reportArgumentType]
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.agent_id == agent_id, "agent_id claim should land on AuthIdentity"


async def test_identity_middleware_agent_id_none_when_claim_absent(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """When the agent_id resolver returns None, AuthIdentity.agent_id is None."""
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.agent_id is None, "agent_id should be None when claim is absent"


@pytest.mark.parametrize("era", PROTOCOL_ERAS)
async def test_identity_middleware_malformed_binding_never_reaches_a_tool(
    era: str,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Malformed agent identity refuses initialization, without invoking a tool."""
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str:
        return "not-a-uuid"

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    with pytest.raises((McpError, ToolError), match="malformed agent_id") as refused:
        async with Client(mcp, mode=era) as client:  # pyright: ignore[reportArgumentType]
            await client.call_tool("whoami", {})
    assert "not-a-uuid" not in str(refused.value), "the refusal does not echo the credential"
    assert captured == [], "malformed agent credentials never become a person"


async def test_identity_middleware_populates_platform_user_id_from_injected_claim(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Middleware reads platform_user_id from the injected claim (no DB call).

    The verifier injects platform_user_id into AccessToken.claims after its DB
    JOIN; the middleware reads it inline.

    The in-memory Client transport bypasses HTTP auth — get_access_token() returns
    None in this path. The non-None claim injection path is tested end-to-end at
    the HTTP layer in test_server_http_auth.py. This test verifies the middleware
    handles the absent-claim case (None) without error.
    """
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.platform_user_id is None, (
        "platform_user_id is None when no access token present (in-memory transport)"
    )


async def test_identity_middleware_platform_user_id_none_when_claim_absent(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """When platform_user_id claim is absent, AuthIdentity.platform_user_id is None.

    No DB lookup is performed — platform_user_id comes exclusively from the
    verifier-injected claim.
    """
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.platform_user_id is None, (
        "platform_user_id should be None when no platform_user_id claim is present"
    )


async def test_identity_middleware_populates_is_admin_from_claim(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Middleware sets AuthIdentity.is_admin=True when both is_admin and internal claims present (trusted internal token)."""
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    async def fixture_is_admin_resolver(_ctx: object) -> str:
        return "true"

    async def fixture_internal_resolver(_ctx: object) -> str:
        return "true"

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=fixture_is_admin_resolver,
            internal_resolver=fixture_internal_resolver,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.is_admin is True, (
        "middleware should populate is_admin=True when is_admin resolver returns 'true'"
    )


async def test_identity_middleware_defaults_is_admin_false_when_claim_absent(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Middleware sets AuthIdentity.is_admin=False when is_admin claim absent."""
    account_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.is_admin is False, (
        "middleware should default is_admin=False when is_admin claim is absent"
    )


# ---------------------------------------------------------------------------
# agent-chat narrowing + fail-closed guard
#
# These tests use HTTP ASGI transport (not in-memory Client) because
# disable_components/enable_components need a real session context.
# ---------------------------------------------------------------------------


async def test_identity_middleware_agent_id_narrows_to_agent_chat_tools(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """When agent_id is a valid UUID, only agent-chat-tagged tools are visible.

    The middleware calls disable_components(match_all=True) then
    enable_components(tags={"agent-chat"}), so only agent_tool is listed
    and regular_tool is hidden.
    """
    agent_id = uuid.uuid4()
    token = "agent-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "agent_id": str(agent_id),
            "client_id": "test",
        }
    }
    app = _make_narrowing_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "agent_tool" in tool_names, (
        "agent_tool (tagged agent-chat) must be visible for agent session"
    )
    assert "regular_tool" not in tool_names, (
        "regular_tool (no agent-chat tag) must be hidden when agent_id narrows to agent-chat"
    )


async def test_identity_middleware_no_agent_id_exposes_regular_tools_not_agent_chat(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """When agent_id is None, the agent-chat narrowing branch does NOT fire.

    regular_tool is visible (it has no tag and is not hidden by a baseline
    Visibility transform in this minimal app). agent_tool tagged agent-chat is
    visible too — no baseline Visibility(False, tags={"agent-chat"}) is set in
    this minimal test app, so the absence of narrowing means both tools show.

    The key assertion (fail-closed for malformed/absent agent_id) is that NO
    admin enable fires (no admin tags present) and NO disable_components(match_all)
    fires to narrow the session. Both tools being visible confirms no narrowing ran.
    """
    token = "user-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            # No agent_id claim
            "client_id": "test",
        }
    }
    app = _make_narrowing_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "regular_tool" in tool_names, (
        "regular_tool must be visible when agent_id is absent (no narrowing fired)"
    )
    # Both tools visible confirms the narrowing branch did not fire and no
    # disable_components(match_all=True) ran.
    assert "agent_tool" in tool_names, (
        "agent_tool must also be visible when agent_id is absent "
        "(no disable_components ran — both tools are in their default state)"
    )


async def test_identity_middleware_malformed_agent_id_fails_closed(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Malformed agent bindings refuse the request instead of widening tool access."""
    token = "bad-agent-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "agent_id": "not-a-uuid",  # malformed binding cannot become a person
            "client_id": "test",
        }
    }
    app = _make_narrowing_app(sessionmaker, token_map)

    result = await mcp_session(app, token=token, method="tools/list")
    assert "error" in result
    assert "result" not in result


# ---------------------------------------------------------------------------
# live DB role OR internal-token is_admin gate
# ---------------------------------------------------------------------------


async def test_db_role_admin_grants_admin(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """ADMIN-01: a caller whose live DB role is ADMIN gets admin elevation.

    role resolver returns "admin"; is_admin and internal claims are absent.
    AuthIdentity.is_admin must be True and admin-tagged components enabled.
    This is the primary admin path after 88-04 writes account.role from Discord perms.
    """
    account_id_a = uuid.uuid4()
    tenant_id_a = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id_a)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id_a)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "admin"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.is_admin is True, (
        "live DB role==ADMIN must grant admin even when is_admin and internal claims are absent "
        "(ADMIN-01 — live-role path, independent of any baked claim)"
    )


async def test_discord_vault_token_baked_is_admin_without_internal_does_not_elevate(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """ADMIN-01: a Discord vault token with is_admin=True but no internal claim must NOT elevate.

    This is the adversarial stale-pre-sweep credential shape: role=user,
    is_admin claim True (baked before 88-01 stripped it), internal claim absent.
    The gate must DENY admin elevation — correctness does NOT depend on the 88-06
    sweep having stripped is_admin from the credential (closes #162 escalation).
    """
    account_id_b = uuid.uuid4()
    tenant_id_b = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id_b)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id_b)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    async def fixture_is_admin_resolver_true(_ctx: object) -> str:
        return "true"  # stale baked is_admin claim on a Discord vault token

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=fixture_is_admin_resolver_true,
            internal_resolver=_fixture_internal_resolver_false,  # NO internal claim
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.is_admin is False, (
        "a Discord vault token with is_admin=True but NO internal claim must NOT grant admin "
        "(ADMIN-01 — baked is_admin alone never elevates; escalation #162 closed at gate "
        "independent of the 88-06 sweep)"
    )


async def test_internal_token_is_admin_claim_still_grants_admin(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """ADMIN-02: an internal token (is_admin=True + internal=True) still grants admin.

    role=user, is_admin claim True, internal claim True — the mint_internal_mcp_token
    shape (CLI/scheduler/headless). Admin must be preserved; stripping it entirely would
    break the operator-level and routine-runner admin path.
    """
    account_id_c = uuid.uuid4()
    tenant_id_c = uuid.uuid4()
    captured: list[AuthIdentity | None] = []

    async def fixture_subject_resolver(_ctx: object) -> str:
        return str(account_id_c)

    async def fixture_tenant_resolver(_ctx: object) -> str:
        return str(tenant_id_c)

    async def fixture_role_resolver(_ctx: object) -> str:
        return "user"

    async def fixture_agent_id_resolver(_ctx: object) -> str | None:
        return None

    async def fixture_is_admin_resolver_true(_ctx: object) -> str:
        return "true"

    async def fixture_internal_resolver_true(_ctx: object) -> str:
        return "true"

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=fixture_subject_resolver,
            tenant_resolver=fixture_tenant_resolver,
            role_resolver=fixture_role_resolver,
            agent_id_resolver=fixture_agent_id_resolver,
            is_admin_resolver=fixture_is_admin_resolver_true,
            internal_resolver=fixture_internal_resolver_true,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        auth = await ctx.get_state("auth")
        captured.append(auth)
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    got = captured[0]
    assert isinstance(got, AuthIdentity), "state should be AuthIdentity"
    assert got.is_admin is True, (
        "an internal token (is_admin=True AND internal=True) must still grant admin "
        "(ADMIN-02 — CLI/scheduler/headless admin must not be stripped)"
    )


# ---------------------------------------------------------------------------
# platform-tagged visibility (re-derives a prior throwaway spike's findings —
# see the tool-visibility quick-task RESEARCH.md; nothing here was ported
# from committed source, since the spike was never committed)
# ---------------------------------------------------------------------------


async def _call_platform_tool(
    app: ASGIApp, *, token: str, tool_name: str, arguments: dict[str, object]
) -> dict[str, object]:
    """Initialize an MCP HTTP session and call a tool; return the JSON-RPC result."""
    result = await call_mcp_tool(app, token=token, name=tool_name, arguments=arguments)
    return result.get("result", result)  # type: ignore[return-value]


def _make_platform_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    token_map: dict[str, dict[str, str]],
) -> ASGIApp:
    """Build a minimal FastMCP app with the discord/slack Visibility baselines.

    Unlike ``_make_narrowing_app`` (no baseline transforms), this app carries
    ``Visibility(False, tags={"discord"})`` and ``Visibility(False,
    tags={"slack"})`` — the same deny-by-default baselines ``server.py``
    registers — so a token's ``platform`` claim is what makes a
    platform-tagged tool visible at all.

    Tools:
      - ``discord_tool`` tagged {"discord"}
      - ``slack_tool`` tagged {"slack"}
      - ``shared_tool`` tagged {"discord", "slack"}
      - ``untagged_tool`` — no tags, always visible by default
      - ``agent_tool`` tagged {"agent-chat"}
    """
    mcp = FastMCP(name="platform-test", auth=StaticTokenVerifier(tokens=token_map))
    mcp.add_middleware(production_identity_middleware(sessionmaker))
    mcp.add_transform(Visibility(False, tags={"discord"}))
    mcp.add_transform(Visibility(False, tags={"slack"}))

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def discord_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "discord"

    @mcp.tool(tags={"slack"})  # pyright: ignore[reportArgumentType]
    async def slack_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "slack"

    @mcp.tool(tags={"discord", "slack"})  # pyright: ignore[reportArgumentType]
    async def shared_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "shared"

    @mcp.tool
    async def untagged_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "untagged"

    @mcp.tool(tags={"agent-chat"})  # pyright: ignore[reportArgumentType]
    async def agent_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "agent"

    return mcp.http_app()  # pyright: ignore[reportReturnType]


@pytest.mark.parametrize("stored", [True, False], ids=["no settings to ask with", "no account"])
async def test_a_chat_person_nobody_asked_about_is_not_known_to_be_present(
    sessionmaker: async_sessionmaker[AsyncSession], stored: bool
) -> None:
    account_id, tenant_id = uuid.uuid4(), uuid.uuid4()
    if stored:
        async with sessionmaker.begin() as session:
            account = await make_account(session)
        account_id, tenant_id = account.id, account.tenant_id
    token = "chat-token"
    claims = {
        "sub": str(account_id),
        "tenant_id": str(tenant_id),
        "role": "user",
        "client_id": "test",
        "platform": "discord",
        "platform_user_id": "U1",
    }
    captured: list[AuthIdentity] = []
    mcp = FastMCP(name="test", auth=StaticTokenVerifier(tokens={token: claims}))
    mcp.add_middleware(production_identity_middleware(sessionmaker))

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        captured.append(await ctx.get_state("auth"))
        return "ok"

    await call_mcp_tool(mcp.http_app(), token=token, name="whoami", arguments={})  # pyright: ignore[reportArgumentType]

    assert [each.absence for each in captured] == ["unknown"]


async def test_platform_visibility_discord_token_sees_discord_and_shared_and_untagged(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    token = "discord-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            "platform": "discord",
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "discord_tool" in tool_names, "a discord caller must see discord-tagged tools"
    assert "shared_tool" in tool_names, "a discord caller must see dual-tagged tools"
    assert "untagged_tool" in tool_names, "an untagged tool must stay visible to every platform"
    assert "slack_tool" not in tool_names, "a discord caller must not see slack-only tools"


async def test_platform_visibility_slack_token_sees_slack_and_shared_and_untagged(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    token = "slack-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            "platform": "slack",
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "slack_tool" in tool_names, "a slack caller must see slack-tagged tools"
    assert "shared_tool" in tool_names, "a slack caller must see dual-tagged tools"
    assert "untagged_tool" in tool_names, "an untagged tool must stay visible to every platform"
    assert "discord_tool" not in tool_names, "a slack caller must not see discord-only tools"


async def test_platform_visibility_cli_token_sees_neither_platform_tag(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A CLI token's platform="cli" matches no baseline tag — CLI loses the
    platform-tagged tools by construction, not by special-casing."""
    token = "cli-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            "platform": "cli",
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "untagged_tool" in tool_names, "an untagged tool must stay visible to a cli caller"
    assert "discord_tool" not in tool_names, "a cli caller must not see discord-only tools"
    assert "slack_tool" not in tool_names, "a cli caller must not see slack-only tools"


async def test_platform_visibility_slack_token_can_call_shared_tool(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A dual-tagged tool is callable when the middleware enabled only one of
    its two tags — enabling {"slack"} is enough to clear a {"discord","slack"}
    tool's Visibility(False, tags={...}) baseline on either tag alone."""
    token = "slack-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            "platform": "slack",
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    result = await _call_platform_tool(app, token=token, tool_name="shared_tool", arguments={})

    assert result.get("isError") is not True, f"shared_tool call must succeed; got {result!r}"


async def test_platform_visibility_slack_token_calling_discord_tool_is_unknown_tool(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A slack caller directly calling a discord-only tool gets a generic
    unknown-tool error, not any daimon gate copy — this is the error-UX
    trade the decision to keep runtime gates was made against."""
    token = "slack-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            "platform": "slack",
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    result = await _call_platform_tool(app, token=token, tool_name="discord_tool", arguments={})

    assert result.get("isError") is True, (
        f"a hidden tool must be uncallable, not just unlisted; got {result!r}"
    )


async def test_platform_visibility_agent_narrowing_overrides_platform_enable(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A discord token that ALSO carries a valid agent_id narrows to
    agent-chat tools only — the platform enable must sit before
    disable_components(match_all=True) so narrowing still wins."""
    agent_id = uuid.uuid4()
    token = "discord-agent-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            "platform": "discord",
            "agent_id": str(agent_id),
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "agent_tool" in tool_names, "an agent-narrowed session must see agent-chat tools"
    assert "discord_tool" not in tool_names, (
        "agent-chat narrowing must override the earlier platform enable"
    )
    assert "shared_tool" not in tool_names, (
        "agent-chat narrowing must override the earlier platform enable"
    )


async def test_platform_visibility_no_platform_claim_sees_neither_tag(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Fail-closed: a token with no platform claim at all enables neither
    baseline tag — untagged_tool stays visible, discord_tool/slack_tool do
    not."""
    token = "no-platform-token"
    token_map = {
        token: {
            "sub": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "role": "user",
            "client_id": "test",
            # No platform claim.
        }
    }
    app = _make_platform_app(sessionmaker, token_map)

    tool_names = await _list_tools(app, token=token)

    assert "untagged_tool" in tool_names, "an untagged tool must stay visible with no platform"
    assert "discord_tool" not in tool_names, "no platform claim must not enable discord tools"
    assert "slack_tool" not in tool_names, "no platform claim must not enable slack tools"


@pytest.mark.parametrize(("agent", "expected"), [(True, "c-1"), (False, None)])
async def test_identity_middleware_binds_a_channel_only_for_an_agent_key(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    agent: bool,
    expected: str | None,
) -> None:
    """The verifier's `bound_channel_id` reaches the identity only beside an agent id."""
    account_id, tenant_id = uuid.uuid4(), uuid.uuid4()
    token = AccessToken(token="t", client_id="c", scopes=[], claims={"bound_channel_id": "c-1"})
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
    )
    captured: list[AuthIdentity] = []

    async def subject(_ctx: object) -> str:
        return str(account_id)

    async def tenant(_ctx: object) -> str:
        return str(tenant_id)

    async def role(_ctx: object) -> str:
        return "user"

    async def agent_id(_ctx: object) -> str | None:
        return str(uuid.uuid4()) if agent else None

    mcp = FastMCP(name="test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=subject,
            tenant_resolver=tenant,
            role_resolver=role,
            agent_id_resolver=agent_id,
            is_admin_resolver=_fixture_is_admin_resolver_false,
            internal_resolver=_fixture_internal_resolver_false,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool(tags={"agent-chat"})
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        captured.append(await ctx.get_state("auth"))
        return "ok"

    async with Client(mcp) as client:
        await client.call_tool("whoami", {})

    assert captured[0].bound_channel_id == expected


@pytest.mark.parametrize("rule", ["unrelated", "allowed", "denied"])
@pytest.mark.parametrize("with_file", [False, True])
async def test_selfhosted_mcp_dispatch_blocks_legacy_helpers_and_preserves_neutral_tools(
    db_session: AsyncSession,
    rule: str,
    with_file: bool,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.anthropic_guard import require_anthropic_allowed
    from daimon.core.mux_backend import managed_agents
    from fastmcp.exceptions import ToolError
    from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

    # A keyed install with no Claude agent: agent records stay reachable, any other
    # request to Anthropic fails the test.
    records = MARouter()
    records.add_agent_list()
    no_model = build_fake_anthropic(records.dispatch)

    import re
    from datetime import UTC, datetime

    from aioresponses import aioresponses
    from cryptography.fernet import Fernet
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools.channels import register_channel_tools
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.config import AgentIdentitySettings, CryptoSettings, DatabaseSettings, Settings
    from daimon.core.github_credentials import build_multifernet, encrypt_token
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores.agent_avatars import generate_default_png, replace_avatar
    from daimon.core.stores.file_uploads import create_upload, store_upload_content
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
    from daimon.testing.access_policy import seed_access_policy
    from daimon.testing.factories import make_account, make_tenant
    from mux.contracts.ids import ModelRef, Scope
    from mux.contracts.resources import AgentSpec
    from pydantic import HttpUrl, PostgresDsn, SecretStr
    from yarl import URL

    tenant_row = await make_tenant(db_session, platform="slack", workspace_id="T_TEST")
    account_row = await make_account(db_session, tenant=tenant_row)
    avatar = await replace_avatar(
        db_session,
        tenant_id=tenant_row.id,
        agent_name="local-agent",
        png=generate_default_png("local-agent"),
        source="upload",
    )
    from daimon.testing.factories import make_platform_principal

    await make_platform_principal(
        db_session, tenant=tenant_row, account=account_row, platform="slack", external_id="U_CALLER"
    )
    tenant, account = tenant_row.id, account_row.id
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    await upsert_slack_bot_token(
        db_session, team_id="T_TEST", encrypted_token=encrypt_token(fernet, "xoxb-test")
    )
    await seed_access_policy(
        db_session,
        tenant_id=tenant,
        policy=TenantAccessPolicy(
            agent_rules={
                "unrelated-agent" if rule == "unrelated" else "local-agent": AgentRule(
                    runs_in=("C_other" if rule == "denied" else "C1",)
                )
            }
        ),
    )
    handles: list[str] = []
    if with_file:
        now = datetime.now(UTC)
        upload, upload_token = await create_upload(
            db_session,
            tenant_id=tenant,
            title="report",
            display_filename="report.txt",
            content_type="text/plain",
            now=now,
        )
        await store_upload_content(
            db_session, upload_token=upload_token, data=b"report bytes", now=now
        )
        handles.append(upload.id)
    await db_session.commit()
    agent = await SelfHostedAgents(sessionmaker).create(
        Scope(
            tenant_id=str(tenant),
            account_id=str(account),
            principal_id="test",
            authorization_id="test",
        ),
        AgentSpec(name="local-agent", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
        key="local-agent",
    )
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=no_model,
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            crypto=CryptoSettings(keys=(SecretStr(key),)),
            agent_identity=AgentIdentitySettings(enabled=True),
            _env_file=None,  # type: ignore[call-arg]
        ),
        deployment_default=DeploymentDefault(),
        fernet=fernet,
    )
    runtime.settings.mcp.public_url = HttpUrl("https://daimon.example/mcp")
    token = AccessToken(
        token="t",
        client_id="c",
        scopes=[],
        claims={
            "anthropic_disabled": True,
            "platform": "slack",
            "external_id": "T_TEST",
            "platform_user_id": "U_CALLER",
            "chat_agent_id": str(derive_agent_uuid(tenant_id=tenant, ma_agent_id=agent.ref.id)),
        },
    )
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
    )

    async def subject(_ctx: object) -> str:
        return str(account)

    async def tenant_resolver(_ctx: object) -> str:
        return str(tenant)

    async def role(_ctx: object) -> str:
        return "user"

    async def no_agent(_ctx: object) -> str | None:
        return None

    mcp = FastMCP(name="selfhosted-guard-test")
    middleware = IdentityMiddleware(
        subject_resolver=subject,
        tenant_resolver=tenant_resolver,
        role_resolver=role,
        agent_id_resolver=no_agent,
        is_admin_resolver=_fixture_is_admin_resolver_false,
        internal_resolver=_fixture_internal_resolver_false,
        sessionmaker=sessionmaker,
    )
    mcp.add_middleware(middleware)

    @mcp.tool
    async def legacy_resource() -> str:  # pyright: ignore[reportUnusedFunction]
        _ = managed_agents(no_model).sessions
        return "unexpected"

    register_channel_tools(mcp, runtime)

    @mcp.tool
    async def provider_probe() -> str:  # pyright: ignore[reportUnusedFunction]
        require_anthropic_allowed()
        return "allowed"

    @mcp.resource("test://anthropic")
    async def provider_resource() -> str:  # pyright: ignore[reportUnusedFunction]
        _ = managed_agents(no_model).sessions
        return "unexpected"

    @mcp.prompt
    async def provider_prompt() -> str:  # pyright: ignore[reportUnusedFunction]
        _ = managed_agents(no_model).sessions
        return "unexpected"

    async with Client(mcp) as client:
        with pytest.raises(McpError, match="unavailable during a self-hosted turn"):
            await client.read_resource("test://anthropic")
        with pytest.raises(McpError, match="unavailable during a self-hosted turn"):
            await client.get_prompt("provider_prompt")
        with pytest.raises(ToolError, match="unavailable during a self-hosted turn"):
            await client.call_tool("legacy_resource", {})
        with aioresponses() as http:
            http.get(  # pyright: ignore[reportUnknownMemberType]
                re.compile(r"https://slack\.com/api/conversations\.info.*"),
                payload={"ok": True, "channel": {"id": "C1", "is_private": False}},
            )
            http.get(  # pyright: ignore[reportUnknownMemberType]
                re.compile(r"https://slack\.com/api/users\.info.*"),
                payload={"ok": True, "user": {"id": "U_CALLER", "is_restricted": False}},
                repeat=True,  # the access check and the attribution name both look it up
            )
            http.post(  # pyright: ignore[reportUnknownMemberType]
                "https://slack.com/api/chat.postMessage",
                payload={"ok": True, "ts": "1700000001.000100"},
            )
            http.post(  # pyright: ignore[reportUnknownMemberType]
                re.compile(r"https://slack\.com/api/files\.getUploadURLExternal.*"),
                payload={
                    "ok": True,
                    "upload_url": "https://files.slack.com/upload/test",
                    "file_id": "F_REPORT",
                },
            )
            http.post("https://files.slack.com/upload/test", body="OK", content_type="text/plain")  # pyright: ignore[reportUnknownMemberType]
            http.post(  # pyright: ignore[reportUnknownMemberType]
                re.compile(r"https://slack\.com/api/files\.completeUploadExternal.*"),
                payload={"ok": True, "files": [{"id": "F_REPORT"}]},
            )
            arguments = {
                "channel_id": "C1",
                "content": "requested report",
                "file_handles": handles,
                "plan": {"threads": 0, "places": 1, "people": 0},
            }
            if rule == "denied":
                with pytest.raises(ToolError, match="only in certain channels"):
                    await client.call_tool("send_message", arguments)
                assert ("POST", URL("https://slack.com/api/chat.postMessage")) not in http.requests
            else:
                result = await client.call_tool("send_message", arguments)
                assert "1700000001.000100" in str(result.data)
                post = http.requests[("POST", URL("https://slack.com/api/chat.postMessage"))][0]
                assert post.kwargs["json"]["text"] == "requested report\nrequested by someone", (  # pyright: ignore[reportUnknownMemberType]
                    "a post outside the requester's conversation says who asked"
                )
                assert post.kwargs["json"]["username"] == "local-agent", (  # pyright: ignore[reportUnknownMemberType]
                    "a self-hosted agent's post carries its name, as on every model"
                )
                assert (
                    post.kwargs["json"]["icon_url"]
                    == (  # pyright: ignore[reportUnknownMemberType]
                        f"https://daimon.example/avatars/{avatar.token}/{avatar.sha256[:12]}.png"
                    )
                ), "and its picture"
                if with_file:
                    uploaded = http.requests[("POST", URL("https://files.slack.com/upload/test"))][
                        0
                    ]
                    assert uploaded.kwargs["data"] == b"report bytes"  # pyright: ignore[reportUnknownMemberType]
        with pytest.raises(ToolError, match="unavailable during a self-hosted turn"):
            await client.call_tool("provider_probe", {})
        token.claims["anthropic_disabled"] = False
        assert (await client.call_tool("provider_probe", {})).data == "allowed"
    await middleware.drain_audit()
    require_anthropic_allowed()  # A completed request must restore its caller's context.


def _make_host_memory_app(
    sessionmaker: async_sessionmaker[AsyncSession], claims: dict[str, object]
) -> ASGIApp:
    """The production host-tool baseline: hidden by tag, shown per credential."""
    mcp = FastMCP(name="host-memory-test", auth=StaticTokenVerifier(tokens={"t": claims}))
    mcp.add_middleware(production_identity_middleware(sessionmaker))
    mcp.add_transform(Visibility(False, tags={HOST_MEMORY_TAG}))
    mcp.add_transform(Visibility(False, tags={HOST_WEB_FETCH_TAG}))
    mcp.add_transform(AgentChatAwareBM25SearchTransform(always_visible=list(PINNED_HOST_TOOLS)))

    @mcp.tool(tags={HOST_WEB_FETCH_TAG})  # pyright: ignore[reportArgumentType]
    async def web_fetch() -> str:  # pyright: ignore[reportUnusedFunction]
        return "page"

    @mcp.tool(tags={HOST_MEMORY_TAG})  # pyright: ignore[reportArgumentType]
    async def memory_view() -> str:  # pyright: ignore[reportUnusedFunction]
        return "memory"

    @mcp.tool
    async def other_tool() -> str:  # pyright: ignore[reportUnusedFunction]
        return "other"

    return mcp.http_app()  # pyright: ignore[reportReturnType]


@pytest.mark.parametrize(
    ("extra", "memory", "fetch"),
    [
        ({"no_confirmation_surface": True}, True, True),
        ({}, False, False),
        ({"no_confirmation_surface": True, "anthropic_disabled": True}, True, True),
        ({"anthropic_disabled": True}, True, True),
    ],
)
async def test_host_tool_visibility_when_credential_varies_then_provider_and_selfhosted_turns_only(
    sessionmaker: async_sessionmaker[AsyncSession],
    extra: dict[str, object],
    memory: bool,
    fetch: bool,
) -> None:
    claims: dict[str, object] = {
        "sub": str(uuid.uuid4()),
        "tenant_id": str(uuid.uuid4()),
        "role": "user",
        "client_id": "test",
        "platform": "discord",
        **extra,
    }
    names = await _list_tools(_make_host_memory_app(sessionmaker, claims), token="t")
    assert ("memory_view" in names) is memory, f"host memory listed by name for {extra}"
    assert ("web_fetch" in names) is fetch, f"host page fetch listed by name for {extra}"
    assert "other_tool" not in names, "the rest stays behind search"
