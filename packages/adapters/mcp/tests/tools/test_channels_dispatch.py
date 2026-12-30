"""Dispatch tests: shared channel tool names route by auth.platform."""

from __future__ import annotations

import uuid
from unittest.mock import MagicMock

import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools.channels import (
    _slack_unsupported,  # pyright: ignore[reportPrivateUsage]
    register_channel_tools,
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpSettings,
    Settings,
    SlackSettings,
)
from daimon.core.scope import DeploymentDefault
from daimon.testing.asgi import call_mcp_tool, mcp_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.mcp_server import MCPTestServer
from fastmcp.exceptions import ToolError
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

from ..harness import registered_account_token

_SECRET = b"a" * 32


_ONE_POST = {"threads": 0, "places": 1, "people": 0}
_ONE_THREAD = {"threads": 1, "places": 1, "people": 0}


async def _call_tool(
    app: ASGIApp, *, token: str, tool_name: str, arguments: dict[str, object]
) -> dict[str, object]:
    """Initialize an MCP HTTP session and call a tool; return the JSON-RPC result."""
    result = await call_mcp_tool(app, token=token, name=tool_name, arguments=arguments)
    return result.get("result", result)  # type: ignore[return-value]


async def _list_tool_names(app: ASGIApp, *, token: str) -> list[str]:
    """Initialize an MCP HTTP session and call tools/list; return tool names."""
    result = await mcp_session(app, token=token, method="tools/list")
    tools_payload = result.get("result", result)
    return [t["name"] for t in tools_payload.get("tools", [])]  # type: ignore[union-attr]


def _make_app(sessionmaker: async_sessionmaker[AsyncSession]) -> ASGIApp:
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            # Slack settings present (so register_channel_tools' discord-or-slack
            # gate fires) with NO crypto keys and NO discord settings — this
            # deliberately leaves both platform impls unconfigured so a Slack
            # caller hits the Slack-only crypto-keys error and a Discord caller
            # hits the Discord-only bot-token error, pinning the dispatch.
            slack=SlackSettings(
                signing_secret=SecretStr("x" * 32), app_token=SecretStr("xapp-test")
            ),
            _env_file=None,  # type: ignore[call-arg]  # isolate from repo .env (DAIMON_DISCORD__BOT_TOKEN etc.)
        ),
        sessionmaker=sessionmaker,
    )


def _output_text(call_result: dict[str, object]) -> str:
    content = call_result.get("content", [])  # type: ignore[union-attr]
    return " ".join(item.get("text", "") for item in content if isinstance(item, dict))  # type: ignore[union-attr]


def test_slack_unsupported_message() -> None:
    with pytest.raises(ToolError, match="isn't available here yet"):
        _slack_unsupported("search_messages")


@pytest.mark.asyncio
async def test_register_channel_tools_registers_shared_names() -> None:
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://x/y"),  # pyright: ignore[reportArgumentType]
        anthropic=AnthropicSettings(api_key=SecretStr("k")),
    )
    runtime = McpRuntime(
        session_factory=MagicMock(),  # type: ignore[arg-type]  # unused by registration
        client=MagicMock(),  # type: ignore[arg-type]  # unused by registration
        settings=settings,
        deployment_default=DeploymentDefault(),
    )
    mcp = MCPTestServer(name="test")
    register_channel_tools(mcp, runtime)

    tools = await mcp.list_tools()
    tool_names = {tool.name for tool in tools}
    assert {
        "list_channels",
        "list_threads",
        "read_channel",
        "read_thread",
        "get_message",
        "parse_link",
        "send_message",
        "send_direct_message",
        "search_messages",
        "create_thread",
        "rename_thread",
        "set_display_identity",
    } <= tool_names, "all shared channel tool names must be registered once"


# ---------------------------------------------------------------------------
# Behavioral dispatch through the REGISTERED tools (real IdentityMiddleware +
# JWT verifier + DB-backed Tenant.platform), not just direct impl calls.
# ---------------------------------------------------------------------------


async def _seed_slack_bound_account(db_session: AsyncSession, *, workspace_id: str) -> uuid.UUID:
    tenant = await make_tenant(db_session, platform="slack", workspace_id=workspace_id)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    return account.id


@pytest.mark.asyncio
async def test_slack_caller_tools_list_omits_list_threads(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Slack caller's tools/list no longer contains list_threads (tagged
    {"discord"} — see the tool-visibility quick task). ``parse_link`` is NOT
    covered here any more: it is now dual-tagged {"discord","slack"} and
    routes to a real Slack branch (see the dispatch test below). The tool's
    runtime gate (channels.py's ``_slack_unsupported("list_threads")``
    branch) survives as defense-in-depth against a transform regression, but
    a Slack caller can no longer reach it through the registered surface at
    all: the tool is both unlisted and uncallable, and a direct
    ``tools/call`` returns the registry's own unknown-tool error, not the
    gate copy."""
    account_id = await _seed_slack_bound_account(db_session, workspace_id="slack-list-threads")
    token = await registered_account_token(sessionmaker, account_id=account_id, secret=_SECRET)
    app = _make_app(sessionmaker)

    tool_names = await _list_tool_names(app, token=token)

    assert "list_threads" not in tool_names, (
        "list_threads is discord-only tagged; a Slack caller must not see it"
    )

    call_result = await _call_tool(
        app, token=token, tool_name="list_threads", arguments={"channel_id": "C_TEST"}
    )

    assert call_result.get("isError") is True, (
        f"a hidden tool must be uncallable, not just unlisted; got {call_result!r}"
    )
    output_text = _output_text(call_result)
    assert "list_threads isn't available here yet" not in output_text, (
        "a Slack caller calling a hidden tool must hit the registry's unknown-tool "
        f"error, not the runtime gate copy (unreachable through the registered "
        f"surface); got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_parse_link_slack_caller_routes_to_slack_branch(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Slack-token caller reaches the Slack branch through the registered
    parse_link tool: a Slack permalink in, a SlackParsedLink-shaped result
    out (channel_id + message_ts, no guild_id)."""
    account_id = await _seed_slack_bound_account(db_session, workspace_id="slack-parse-link")
    token = await registered_account_token(sessionmaker, account_id=account_id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="parse_link",
        arguments={"url": "https://acme.slack.com/archives/C0123456789/p1717171717000100"},
    )

    assert call_result.get("isError") is not True, (
        f"a Slack caller's parse_link call must succeed; got {call_result!r}"
    )
    output_text = _output_text(call_result)
    assert '"channel_id":"C0123456789"' in output_text.replace(" ", ""), (
        f"the Slack branch's result must carry the parsed channel_id; got {output_text!r}"
    )
    assert '"message_ts":"1717171717.000100"' in output_text.replace(" ", ""), (
        f"the Slack branch's result must carry the dotted message_ts; got {output_text!r}"
    )
    assert "guild_id" not in output_text, (
        "a Slack parse_link result must not carry Discord's guild_id field"
    )


@pytest.mark.asyncio
async def test_search_messages_slack_caller_no_longer_hits_unsupported_branch(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """search_messages used to be Slack-unsupported; it now routes to the Slack
    search impl. With no DAIMON_CRYPTO__KEYS configured on the runtime, the
    Slack impl's ``slack_read_client`` fails with a Slack-specific error the
    old "not supported on Slack yet" branch could never produce — pinning that
    the dispatch now reaches ``_slack_search_messages_impl`` instead. Needs a
    linked PlatformPrincipal (platform_user_id) since the search impl checks
    slack identity before the crypto-keys check, unlike the other
    Slack-unsupported tools which never reach identity resolution."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-search-messages")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app, token=token, tool_name="search_messages", arguments={"content": "q"}
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "search_messages isn't available here yet" not in output_text, (
        "search_messages must no longer hit the Slack-unsupported branch"
    )
    assert (
        "Slack tools are unavailable: this Daimon install has no encryption key" in output_text
    ), (
        f"Slack caller's search_messages must hit the Slack-only crypto-keys error; "
        f"got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_send_message_slack_caller_no_longer_hits_unsupported_branch(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """send_message used to be Slack-unsupported; it now routes to the Slack send
    impl. With no DAIMON_CRYPTO__KEYS configured on the runtime, the Slack impl's
    ``slack_web_client`` fails with a Slack-specific error the old "not supported
    on Slack yet" branch could never produce — pinning that the dispatch now
    reaches ``_slack_send_message_impl`` instead. Needs a linked PlatformPrincipal
    (platform_user_id) since the send impl resolves slack identity before
    touching crypto."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-send-message")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="send_message",
        arguments={"channel_id": "C_TEST", "content": "hi", "plan": _ONE_POST},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "send_message isn't available here yet" not in output_text, (
        "send_message must no longer hit the Slack-unsupported branch"
    )
    assert (
        "Slack tools are unavailable: this Daimon install has no encryption key" in output_text
    ), f"Slack caller's send_message must hit the Slack-only crypto-keys error; got {output_text!r}"


@pytest.mark.asyncio
async def test_read_channel_slack_caller_routes_to_slack_impl_and_fails_on_missing_crypto(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Slack-bound caller's read_channel call routes to the Slack impl.

    With no DAIMON_CRYPTO__KEYS configured on the runtime, the Slack impl's
    ``slack_web_client`` fails with a Slack-specific error the Discord impl
    could never produce ("Slack tools are unavailable: …no encryption key"). That
    error only surfaces past the identity gates, so the caller needs a linked
    PlatformPrincipal (platform_user_id) for the tenant's platform.
    """
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-read-channel")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app, token=token, tool_name="read_channel", arguments={"channel_id": "C_TEST"}
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert (
        "Slack tools are unavailable: this Daimon install has no encryption key" in output_text
    ), f"Slack caller's read_channel must hit the Slack-only crypto-keys error; got {output_text!r}"


@pytest.mark.asyncio
async def test_read_channel_discord_caller_routes_to_discord_impl_and_fails_on_missing_bot_token(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The same registered read_channel tool routes a Discord-bound caller to the
    Discord impl, producing the Discord-side error instead — the asymmetry with
    the Slack test above pins the platform-based dispatch without needing full
    end-to-end Discord/Slack fixtures."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="discord-read-channel")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="U_DISCORD_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app, token=token, tool_name="read_channel", arguments={"channel_id": "C_TEST"}
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "Discord tools are unavailable" in output_text, (
        f"Discord caller's read_channel must hit the Discord-side bot-token error; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_read_channel_slack_caller_rejects_discord_before_param(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Slack caller passing Discord's before param gets a ToolError, not a
    silent first page — repeating page 1 reads as a completed sweep (#74)."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-before-param")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_channel",
        arguments={"channel_id": "C_TEST", "before": "1000"},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "before isn't accepted here" in output_text, (
        f"Slack caller's before param must be rejected, not dropped; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_read_channel_discord_caller_rejects_slack_cursor_param(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Discord caller passing Slack's cursor param gets a ToolError, not a
    silent first page."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="discord-cursor-param")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="U_DISCORD_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_channel",
        arguments={"channel_id": "C_TEST", "cursor": "CURSOR_1"},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "cursor isn't accepted here" in output_text, (
        f"Discord caller's cursor param must be rejected, not dropped; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_read_thread_slack_caller_rejects_discord_before_param(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Slack caller passing before to read_thread gets a ToolError — Slack
    threads page with cursor, so dropping it would replay page 1 as a sweep."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-thread-before")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_thread",
        arguments={"thread_id": "C_TEST:1717171717.123456", "before": "1000"},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "before isn't accepted here" in output_text, (
        f"Slack caller's before param must be rejected, not dropped; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_read_thread_discord_caller_rejects_slack_cursor_param(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Discord caller passing Slack's cursor to read_thread gets a ToolError,
    not a silent first page."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="discord-thread-cursor")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="U_DISCORD_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_thread",
        arguments={"thread_id": "123", "cursor": "CURSOR_1"},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "cursor isn't accepted here" in output_text, (
        f"Discord caller's cursor param must be rejected, not dropped; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_read_channel_slack_caller_treats_empty_pagination_params_as_absent(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """MCP clients often send "" for an optional param they mean to omit.

    An empty before must not trip the Discord-only rejection, and an empty
    cursor must not be forwarded to Slack — the call proceeds into the Slack
    impl and fails on the missing crypto keys like any other routed call.
    """
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-empty-params")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_channel",
        arguments={"channel_id": "C_TEST", "before": "", "cursor": ""},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert (
        "Slack tools are unavailable: this Daimon install has no encryption key" in output_text
    ), f"empty pagination params must read as absent, not as misuse; got {output_text!r}"


@pytest.mark.asyncio
async def test_read_channel_discord_caller_treats_empty_cursor_as_absent(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """An empty cursor from a Discord caller must not trip the Slack-only rejection."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="discord-empty-params")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="U_DISCORD_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_channel",
        arguments={"channel_id": "C_TEST", "before": "", "cursor": ""},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "Discord tools are unavailable" in output_text, (
        f"empty pagination params must read as absent, not as misuse; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_read_thread_slack_caller_treats_empty_before_as_absent(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """An empty before on read_thread must not trip the Discord-only rejection."""
    tenant = await make_tenant(
        db_session, platform="slack", workspace_id="slack-thread-empty-before"
    )
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="read_thread",
        arguments={"thread_id": "C_TEST:1717171717.123456", "before": ""},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert (
        "Slack tools are unavailable: this Daimon install has no encryption key" in output_text
    ), f"an empty before must read as absent, not as misuse; got {output_text!r}"


@pytest.mark.asyncio
async def test_create_thread_slack_caller_routes_to_slack_impl_and_fails_on_missing_crypto(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A Slack-bound caller's create_thread call routes to the Slack impl.

    With no DAIMON_CRYPTO__KEYS configured on the runtime, the Slack impl's
    ``slack_web_client`` fails with a Slack-specific error the Discord impl
    could never produce. Needs a linked PlatformPrincipal for the tenant's
    platform since the Slack impl resolves identity before touching crypto.
    """
    tenant = await make_tenant(db_session, platform="slack", workspace_id="slack-create-thread")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SLACK_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="create_thread",
        arguments={"channel_id": "C_TEST", "name": "t", "content": "hi", "plan": _ONE_THREAD},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert (
        "Slack tools are unavailable: this Daimon install has no encryption key" in output_text
    ), (
        f"Slack caller's create_thread must hit the Slack-only crypto-keys error; got {output_text!r}"
    )


@pytest.mark.asyncio
async def test_create_thread_discord_caller_routes_to_discord_impl_and_fails_on_missing_bot_token(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The same registered create_thread tool routes a Discord-bound caller to
    the Discord impl, producing the Discord-side bot-token error instead — the
    asymmetry with the Slack test above pins the platform-based dispatch.

    A valid name ("t") is passed: ``_create_thread_impl`` validates ``name``
    before ``_require_bot_token``, so an empty/invalid name would surface the
    name-validation error instead of the bot-token error this test pins.
    """
    tenant = await make_tenant(db_session, platform="discord", workspace_id="discord-create-thread")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="U_DISCORD_CALLER",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()
    token = await registered_account_token(sessionmaker, account_id=account.id, secret=_SECRET)
    app = _make_app(sessionmaker)

    call_result = await _call_tool(
        app,
        token=token,
        tool_name="create_thread",
        arguments={"channel_id": "C_TEST", "name": "t", "content": "hi", "plan": _ONE_THREAD},
    )

    assert call_result.get("isError") is True
    output_text = _output_text(call_result)
    assert "Discord tools are unavailable" in output_text, (
        f"Discord caller's create_thread must hit the Discord-side bot-token error; got {output_text!r}"
    )


async def test_a_slack_caller_cannot_replace_a_channel_file(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """replace_channel_file is Teams-only: a Slack caller neither sees nor reaches it."""
    account_id = await _seed_slack_bound_account(db_session, workspace_id="slack-replace-file")
    token = await registered_account_token(sessionmaker, account_id=account_id, secret=_SECRET)
    app = _make_app(sessionmaker)

    assert "replace_channel_file" not in await _list_tool_names(app, token=token), (
        "a Slack caller must not be offered replace_channel_file"
    )
    call_result = await _call_tool(
        app,
        token=token,
        tool_name="replace_channel_file",
        arguments={"channel_id": "C_TEST", "link": "x", "version": "1", "file_handle": "h"},
    )
    assert call_result.get("isError") is True, (
        f"a Teams-only tool must be uncallable from Slack; got {call_result!r}"
    )
