"""Unit tests for the GitHub App install-link MCP tool.

The install-URL builder's own unit test lives in core's tree
(``packages/core/tests/test_github_app_auth.py``); these tests cover the
tool and the posting path only. Discord REST calls are faked at transport
level via the sibling ``conftest.py``'s ``patch_discord_http`` (same trick
``test_credential_requests.py`` uses), never via method-level mocks.
"""

from __future__ import annotations

import importlib.util
import inspect
import re
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import discord.http
import pytest
from aioresponses import aioresponses
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.github_app import (
    PostAppInstallLinkResult,
    _post_app_install_link_impl,  # pyright: ignore[reportPrivateUsage]
    register_github_app_tools,
)
from daimon.adapters.mcp.tools.teams import _send as teams_send_module
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    GithubAppSettings,
    Settings,
)
from daimon.core.github_app_auth import build_app_install_url
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.mcp_server import MCPTestServer
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from yarl import URL

from ..harness import auth_identity

# Load patch_discord_http directly from the sibling conftest.py by file path —
# same trick test_credential_requests.py uses to dodge the "from conftest
# import ..." collision with the parent tests/conftest.py.
_conftest_path = Path(__file__).parent / "conftest.py"
_spec = importlib.util.spec_from_file_location("_tools_conftest", _conftest_path)
assert _spec is not None and _spec.loader is not None
_tools_conftest = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_tools_conftest)
patch_discord_http = _tools_conftest.patch_discord_http


_VIEW_CHANNEL = 1 << 10
_SEND_MESSAGES = 1 << 11
_SEND_MESSAGES_IN_THREADS = 1 << 38


# ---------------------------------------------------------------------------
# Helpers (mirrors test_credential_requests.py)
# ---------------------------------------------------------------------------


def _runtime(
    *,
    with_discord: bool = True,
    app_slug: str | None = "acme-daimon",
    github_app_slug: str | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> McpRuntime:
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://x/y"),  # pyright: ignore[reportArgumentType]
        anthropic=AnthropicSettings(api_key=SecretStr("k")),
        discord=DiscordSettings(bot_token=SecretStr("test-bot-token")) if with_discord else None,
        github_app=GithubAppSettings(app_slug=github_app_slug or app_slug),
    )
    return McpRuntime(
        session_factory=session_factory or MagicMock(),  # type: ignore[arg-type]
        client=MagicMock(),  # type: ignore[arg-type]
        settings=settings,
        deployment_default=DeploymentDefault(),
    )


def _auth_identity(
    *,
    platform: str | None = "discord",
    external_id: str | None = "111",
    platform_user_id: str | None = "42",
    is_admin: bool = False,
) -> AuthIdentity:
    return auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        role=Role.USER,
        is_admin=is_admin,
        platform=platform,
        external_id=external_id,
        platform_user_id=platform_user_id,
    )


def _guild_payload(*, guild_id: str = "111") -> dict[str, Any]:
    return {
        "id": guild_id,
        "name": "test-guild",
        "owner_id": "1",
        "afk_timeout": 0,
        "verification_level": 0,
        "default_message_notifications": 0,
        "explicit_content_filter": 0,
        "roles": [],
        "emojis": [],
        "features": [],
        "mfa_level": 0,
        "system_channel_flags": 0,
        "premium_tier": 0,
        "preferred_locale": "en-US",
        "nsfw_level": 0,
        "premium_progress_bar_enabled": False,
        "stickers": [],
        "region": "us-east",
    }


def _everyone_role(guild_id: str, perms: int) -> dict[str, Any]:
    return {
        "id": guild_id,
        "name": "@everyone",
        "permissions": str(perms),
        "position": 0,
        "color": 0,
        "hoist": False,
        "managed": False,
        "mentionable": False,
        "flags": 0,
    }


def _member_payload(user_id: str = "42") -> dict[str, Any]:
    return {
        "user": {
            "id": user_id,
            "username": "caller",
            "discriminator": "0001",
            "global_name": "caller",
            "avatar": None,
            "bot": False,
            "flags": 0,
        },
        "roles": [],
        "joined_at": "2024-01-01T00:00:00+00:00",
        "deaf": False,
        "mute": False,
        "flags": 0,
    }


def _text_channel_payload(*, channel_id: str = "222", guild_id: str = "111") -> dict[str, Any]:
    return {
        "id": channel_id,
        "type": 0,
        "guild_id": guild_id,
        "name": "general",
        "position": 0,
        "permission_overwrites": [],
        "nsfw": False,
        "rate_limit_per_user": 0,
        "parent_id": None,
    }


def _message_payload(*, message_id: str, channel_id: str = "222") -> dict[str, Any]:
    return {
        "id": message_id,
        "channel_id": channel_id,
        "author": {
            "id": "1",
            "username": "bot",
            "discriminator": "0001",
            "global_name": "bot",
            "avatar": None,
            "bot": True,
            "flags": 0,
        },
        "content": "x",
        "timestamp": "2026-05-09T00:00:00+00:00",
        "edited_timestamp": None,
        "tts": False,
        "mention_everyone": False,
        "mentions": [],
        "mention_roles": [],
        "attachments": [],
        "embeds": [],
        "type": 0,
        "pinned": False,
        "flags": 0,
    }


def _patch_successful_post(
    monkeypatch: pytest.MonkeyPatch,
    *,
    message_id: str,
    posted: dict[str, Any] | None = None,
    can_send: bool = True,
) -> None:
    perms = (_VIEW_CHANNEL | _SEND_MESSAGES) if can_send else _VIEW_CHANNEL

    async def handler(route: discord.http.Route, kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", perms)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload()
        if route.method == "POST" and route.path == "/channels/{channel_id}/messages":
            if posted is not None:
                posted.update(kwargs)
            return _message_payload(message_id=message_id)
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    patch_discord_http(monkeypatch, handler)


def _outbound_request_count(monkeypatch: pytest.MonkeyPatch) -> list[discord.http.Route]:
    captured: list[discord.http.Route] = []

    async def handler(route: discord.http.Route, kwargs: dict[str, Any]) -> Any:
        captured.append(route)
        raise AssertionError(f"unexpected outbound request {route.method} {route.path}")

    patch_discord_http(monkeypatch, handler)
    return captured


# ---------------------------------------------------------------------------
# 1. Happy path: posts one message with exactly one link-style button, no
#    custom id
# ---------------------------------------------------------------------------


async def test_post_app_install_link_posts_link_button_with_no_custom_id(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    runtime = _runtime(session_factory=db_session_factory, app_slug="acme-daimon")
    auth = _auth_identity()
    posted: dict[str, Any] = {}
    _patch_successful_post(monkeypatch, message_id="9301", posted=posted)

    result = await _post_app_install_link_impl(
        runtime, auth, channel_id="222", purpose="reading a private repo"
    )

    assert result.message_id == "9301", "result must report the posted message id"
    assert result.channel_id == "222", "result must report the target channel id"
    assert result.install_url == "https://github.com/apps/acme-daimon/installations/new", (
        "result must report the exact install URL"
    )

    components = posted["json"]["components"]
    assert len(components) == 1, "exactly one action row must be posted"
    buttons = components[0]["components"]
    assert len(buttons) == 1, "exactly one button must be posted"
    button = buttons[0]
    assert button["style"] == discord.ButtonStyle.link.value, "button must use the link style"
    assert button["label"] == "Install GitHub App", "a button says what it does"
    assert button["url"] == "https://github.com/apps/acme-daimon/installations/new", (
        "button url must be the built install URL"
    )
    assert "custom_id" not in button, (
        "a link button must carry no custom_id — nothing dispatches this button"
    )


async def test_app_install_button_checks_private_membership_but_allows_public_thread(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    thread_type = 12
    posts: list[str] = []

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL | _SEND_MESSAGES_IN_THREADS)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            if str(route.channel_id) == "222":
                return _text_channel_payload()
            return {
                "id": "999",
                "parent_id": "222",
                "owner_id": "1",
                "name": "install-thread",
                "type": thread_type,
                "message_count": 1,
                "member_count": 1,
                "thread_metadata": {
                    "archived": False,
                    "auto_archive_duration": 1440,
                    "archive_timestamp": "2026-05-09T00:00:00+00:00",
                },
                "guild_id": "111",
            }
        if route.path == "/channels/{channel_id}/thread-members/{user_id}":
            raise discord.NotFound(
                MagicMock(status=404), {"code": 10007, "message": "Unknown Member"}
            )
        if route.method == "POST" and route.path == "/channels/{channel_id}/messages":
            posts.append(str(route.channel_id))
            return _message_payload(message_id="9302", channel_id="999")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    patch_discord_http(monkeypatch, handler)
    runtime = _runtime(session_factory=db_session_factory)
    with pytest.raises(ToolError, match="missing view_channel permission"):
        await _post_app_install_link_impl(
            runtime, _auth_identity(), channel_id="999", purpose="repo"
        )
    assert posts == []

    thread_type = 11
    result = await _post_app_install_link_impl(
        runtime, _auth_identity(), channel_id="999", purpose="repo"
    )
    assert result.message_id == "9302"
    assert posts == ["999"]


# ---------------------------------------------------------------------------
# 2. Result model carries no success-shaped field
# ---------------------------------------------------------------------------


async def test_result_model_has_no_success_shaped_field() -> None:
    forbidden_words = ("installed", "success", "completed", "connected", "verified")
    field_names = set(PostAppInstallLinkResult.model_fields)
    offending = {
        name for name in field_names if any(word in name.lower() for word in forbidden_words)
    }
    assert not offending, f"result model must carry no success-shaped field, found {offending}"


# ---------------------------------------------------------------------------
# 3. Platform-bound callers
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# 4. Caller with no platform-bound identity is rejected
# ---------------------------------------------------------------------------


async def test_post_app_install_link_rejects_missing_platform_user_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = _runtime()
    auth = _auth_identity(platform_user_id=None)
    captured = _outbound_request_count(monkeypatch)

    with pytest.raises(ToolError, match="platform-bound identity"):
        await _post_app_install_link_impl(
            runtime, auth, channel_id="222", purpose="reading a private repo"
        )
    assert captured == [], "a rejected call with no platform-bound identity must post nothing"


async def test_post_app_install_link_uses_the_github_app_slug_when_the_legacy_one_is_unset(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A deployment configured only for App mode still posts the install link."""
    runtime = _runtime(
        session_factory=db_session_factory, app_slug=None, github_app_slug="acme-app"
    )
    posted: dict[str, Any] = {}
    _patch_successful_post(monkeypatch, message_id="9302", posted=posted)

    result = await _post_app_install_link_impl(
        runtime, _auth_identity(), channel_id="222", purpose="reading a private repo"
    )

    assert result.install_url == "https://github.com/apps/acme-app/installations/new"


# ---------------------------------------------------------------------------
# 5. Unset slug is rejected, posts nothing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_post_app_install_link_rejects_unset_slug(
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
) -> None:
    runtime = _runtime(app_slug=None)
    auth = _auth_identity(platform=platform)
    captured = _outbound_request_count(monkeypatch)

    with pytest.raises(ToolError, match="no GitHub App install link set up") as refused:
        await _post_app_install_link_impl(
            runtime, auth, channel_id="222", purpose="reading a private repo"
        )
    assert captured == [], "an unset slug must post zero outbound Discord requests"

    assert "DAIMON_" not in str(refused.value), "operator refusal must not expose settings names"


async def test_teams_install_link_posts_the_app_link_as_markdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Teams gets the real install link: it is public, unlike a Connect GitHub link."""
    from unittest.mock import AsyncMock

    delivered = AsyncMock(return_value=SimpleNamespace(activity_id="activity-2"))
    monkeypatch.setattr(teams_send_module, "_teams_send_message_impl", delivered)
    result = await _post_app_install_link_impl(
        _runtime(app_slug="acme-app"),
        _auth_identity(platform="teams"),
        channel_id="222",
        purpose="reading a private repo",
    )
    assert result.message_id == "activity-2", "the posted activity id should come back"
    assert result.install_url == "https://github.com/apps/acme-app/installations/new", (
        "Teams should report the link it posted"
    )
    content = delivered.await_args.kwargs["content"]
    assert content.startswith("reading a private repo\n\n"), "the purpose leads the message"
    assert "[Install the GitHub App](https://github.com/apps/acme-app/installations/new)" in (
        content
    ), "the install link should be a markdown link"
    assert "Discord or Slack" not in content, "Teams must not be sent elsewhere"


async def test_post_app_install_link_rejects_caller_without_send_permission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = _runtime()
    auth = _auth_identity()
    _patch_successful_post(monkeypatch, message_id="9302", can_send=False)

    with pytest.raises(ToolError, match="missing send_messages permission"):
        await _post_app_install_link_impl(
            runtime, auth, channel_id="222", purpose="reading a private repo"
        )


# ---------------------------------------------------------------------------
# 7. Tool registration
# ---------------------------------------------------------------------------


async def test_post_github_app_install_link_is_registered() -> None:
    mcp = MCPTestServer(name="test")
    register_github_app_tools(mcp, _runtime())
    tools = await mcp.list_tools()
    by_name = {t.name: t for t in tools}
    assert "post_github_app_install_link" in by_name, "the tool must be registered"


async def test_impl_signature_has_no_token_secret_or_value_parameter() -> None:
    params = set(inspect.signature(_post_app_install_link_impl).parameters)
    forbidden = {p for p in params if any(w in p.lower() for w in ("token", "secret", "value"))}
    assert not forbidden, (
        f"_post_app_install_link_impl must not accept a secret-bearing parameter, found {forbidden}"
    )


@pytest.mark.parametrize("is_private", [False, True])
async def test_slack_install_link_checks_access_before_posting(
    sessionmaker: async_sessionmaker[AsyncSession],
    is_private: bool,
) -> None:
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    async with sessionmaker.begin() as session:
        await upsert_slack_bot_token(
            session, team_id="T_TEST", encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=build_stub_anthropic(),
        settings=_runtime().settings,
        deployment_default=DeploymentDefault(),
        fernet=fernet,
    )
    auth = _auth_identity(platform="slack", external_id="T_TEST", platform_user_id="U_TEST")
    with aioresponses() as transport:
        transport.get(
            re.compile(r"https://slack\.com/api/conversations\.info.*"),
            payload={
                "ok": True,
                "channel": {"id": "C_TEST", "is_private": is_private},
            },
        )
        transport.get(
            re.compile(r"https://slack\.com/api/users\.info.*"),
            payload={
                "ok": True,
                "user": {"id": "U_TEST", "is_restricted": False},
            },
        )
        if is_private:
            transport.get(
                re.compile(r"https://slack\.com/api/conversations\.members.*"),
                payload={
                    "ok": True,
                    "members": [],
                    "response_metadata": {"next_cursor": ""},
                },
            )
            with pytest.raises(ToolError, match="missing channel access"):
                await _post_app_install_link_impl(
                    runtime, auth, channel_id="C_TEST", purpose="read our repo"
                )
            assert (
                "POST",
                URL("https://slack.com/api/chat.postMessage"),
            ) not in transport.requests, "denial must post nothing"
        else:
            transport.post(
                "https://slack.com/api/chat.postMessage", payload={"ok": True, "ts": "123.456"}
            )
            result = await _post_app_install_link_impl(
                runtime, auth, channel_id="C_TEST", purpose="read our repo"
            )
            assert result.message_id == "123.456", (
                "Slack result should report the message timestamp"
            )
            payload = transport.requests[("POST", URL("https://slack.com/api/chat.postMessage"))][
                0
            ].kwargs["json"]
            buttons = [
                element
                for block in payload["blocks"]
                if block["type"] == "actions"
                for element in block["elements"]
            ]
            assert len(buttons) == 1, "install invitation must have one button"
            assert buttons[0]["url"] == build_app_install_url("acme-daimon"), (
                "URL must use configured slug"
            )
            assert buttons[0]["action_id"], "Slack link must have an inert action identifier"
            assert "value" not in buttons[0], "install link should carry no credential request"
