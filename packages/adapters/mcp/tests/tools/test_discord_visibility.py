"""Unit tests for _check_thread_view — thread-aware visibility helper.

Each test uses a transport-level patched discord.http.HTTPClient via
patch_discord_http so discord.py's real constructors run on the stub payload.
"""

from __future__ import annotations

import importlib.util
import uuid
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import discord.http
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools.discord._client import (
    _resolve_channel,
    _resolve_member,
    rest_client,
)
from daimon.adapters.mcp.tools.discord._visibility import (
    _check_create_thread_permission,
    _check_thread_view,
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    Settings,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from fastmcp.exceptions import ToolError
from pydantic import SecretStr

from ..harness import auth_identity

# Load patch_discord_http directly from the sibling conftest.py by file path.
_conftest_path = Path(__file__).parent / "conftest.py"
_spec = importlib.util.spec_from_file_location("_tools_conftest", _conftest_path)
assert _spec is not None and _spec.loader is not None
_tools_conftest = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_tools_conftest)
patch_discord_http = _tools_conftest.patch_discord_http


# ---------------------------------------------------------------------------
# Permission flag constants (Discord docs).
# ---------------------------------------------------------------------------

_VIEW_CHANNEL = 1 << 10  # 1024
_SEND_MESSAGES = 1 << 11  # 2048
_MANAGE_THREADS = 1 << 34
_CREATE_PUBLIC_THREADS = 1 << 35
_SEND_MESSAGES_IN_THREADS = 1 << 38


# ---------------------------------------------------------------------------
# Payload helpers (per-file, no cross-test-file imports)
# ---------------------------------------------------------------------------


def _guild_payload(*, guild_id: str = "111", owner_id: str = "1") -> dict[str, Any]:
    return {
        "id": guild_id,
        "name": "test-guild",
        "owner_id": owner_id,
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


def _text_channel_payload(
    *,
    channel_id: str = "222",
    guild_id: str = "111",
    permission_overwrites: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "id": channel_id,
        "type": 0,
        "guild_id": guild_id,
        "name": "general",
        "position": 0,
        "permission_overwrites": permission_overwrites or [],
        "nsfw": False,
        "rate_limit_per_user": 0,
        "parent_id": None,
    }


def _forum_channel_payload(
    *,
    channel_id: str = "333",
    guild_id: str = "111",
    permission_overwrites: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "id": channel_id,
        "type": 15,
        "guild_id": guild_id,
        "name": "forum",
        "position": 0,
        "permission_overwrites": permission_overwrites or [],
        "nsfw": False,
        "rate_limit_per_user": 0,
        "parent_id": None,
    }


def _thread_payload(
    *,
    thread_id: str = "999",
    parent_id: str = "222",
    guild_id: str = "111",
    thread_type: int = 11,
    archived: bool = False,
    last_message_id: str | None = None,
) -> dict[str, Any]:
    """Build a Thread payload with ALL required keys for Thread._from_data."""
    payload: dict[str, Any] = {
        "id": thread_id,
        "parent_id": parent_id,
        "owner_id": "1",
        "name": "test-thread",
        "type": thread_type,
        "message_count": 5,
        "member_count": 2,
        "thread_metadata": {
            "archived": archived,
            "auto_archive_duration": 1440,
            "archive_timestamp": "2026-05-09T00:00:00+00:00",
        },
        "guild_id": guild_id,
    }
    if last_message_id is not None:
        payload["last_message_id"] = last_message_id
    return payload


def _runtime_with_discord_token() -> McpRuntime:
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://x/y"),  # pyright: ignore[reportArgumentType]
        anthropic=AnthropicSettings(api_key=SecretStr("k")),
        discord=DiscordSettings(bot_token=SecretStr("test-bot-token")),
    )
    return McpRuntime(
        session_factory=MagicMock(),  # type: ignore[arg-type]
        client=MagicMock(),  # type: ignore[arg-type]
        settings=settings,
        deployment_default=DeploymentDefault(),
    )


def _auth(*, external_id: str = "111", platform_user_id: str = "42") -> AuthIdentity:
    return auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        role=Role.USER,
        platform="discord",
        external_id=external_id,
        platform_user_id=platform_user_id,
    )


# ---------------------------------------------------------------------------
# Test plumbing: resolve member + channel, then exercise _check_thread_view
# ---------------------------------------------------------------------------


async def _setup_thread_test(
    monkeypatch: pytest.MonkeyPatch,
    handler: Any,
    *,
    thread_id: str = "999",
) -> tuple[discord.Client, discord.Thread, discord.Member]:
    """Common plumbing: patch HTTP, resolve member + channel, return (client, thread, member)."""
    patch_discord_http(monkeypatch, handler)
    async with rest_client("test-token") as c:
        guild, member = await _resolve_member(c, "111", "42")
        thread_raw = await _resolve_channel(c, thread_id)
        assert isinstance(thread_raw, discord.Thread), (
            f"expected Thread, got {type(thread_raw).__name__}"
        )
        return c, thread_raw, member


async def _setup_channel_test(
    monkeypatch: pytest.MonkeyPatch,
    handler: Any,
    *,
    channel_id: str,
) -> tuple[discord.Client, discord.TextChannel | discord.ForumChannel, discord.Member]:
    """Common plumbing for _check_create_thread_permission: patch HTTP, resolve
    member + a text or forum channel, return (client, channel, member)."""
    patch_discord_http(monkeypatch, handler)
    async with rest_client("test-token") as c:
        _, member = await _resolve_member(c, "111", "42")
        channel_raw = await _resolve_channel(c, channel_id)
        assert isinstance(channel_raw, (discord.TextChannel, discord.ForumChannel)), (
            f"expected TextChannel or ForumChannel, got {type(channel_raw).__name__}"
        )
        return c, channel_raw, member


@pytest.mark.parametrize(
    ("payload", "message", "unavailable"),
    [
        ({"code": 10007}, "caller is not a member of this guild", False),
        ({"code": 10004}, "check your Discord membership", True),
        ({"code": 10013}, "check your Discord membership", True),
        ("<html>not found</html>", "check your Discord membership", True),
    ],
)
async def test_resolve_member_404(
    payload: dict[str, int] | str, message: str, unavailable: bool
) -> None:
    client = MagicMock()
    guild = MagicMock(spec=discord.Guild)
    client.fetch_guild = AsyncMock(return_value=guild)
    guild.fetch_member = AsyncMock(
        side_effect=discord.NotFound(MagicMock(status=404, reason="Not Found"), payload)
    )

    with pytest.raises(ToolError, match=message) as caught:
        await _resolve_member(client, "111", "42")

    assert isinstance(caught.value, ToolFailedForNow) is unavailable


async def test_resolve_member_guild_404_is_unavailable() -> None:
    client = MagicMock()
    client.fetch_guild = AsyncMock(
        side_effect=discord.NotFound(MagicMock(status=404, reason="Not Found"), {"code": 10004})
    )
    with pytest.raises(ToolFailedForNow, match="check your Discord membership"):
        await _resolve_member(client, "111", "42")


async def test_member_permissions_come_from_the_guild_payload_roles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`GET /guilds/{id}` alone carries the roles `permissions_for` needs.

    @everyone grants nothing; the member's role grants view and send, and the
    channel's overwrite for that role denies send. No roles request is made.
    """
    staff = {**_everyone_role("111", _VIEW_CHANNEL | _SEND_MESSAGES), "id": "555", "name": "staff"}

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {**_guild_payload(), "roles": [_everyone_role("111", 0), staff]}
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return {**_member_payload(), "roles": ["555"]}
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload(
                permission_overwrites=[
                    {"id": "555", "type": 0, "allow": "0", "deny": str(_SEND_MESSAGES)}
                ]
            )
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="222")
    permissions = channel.permissions_for(member)

    assert permissions.view_channel, "the member's guild role grants view"
    assert not permissions.send_messages, "the channel's role overwrite denies send"


# ---------------------------------------------------------------------------
# Test 1: public thread + parent grants view_channel -> passes, no thread-members probe
# ---------------------------------------------------------------------------


async def test_public_thread_passes_when_parent_grants_view_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Public thread (type 11) with parent view_channel -> _check_thread_view returns
    without raising and without hitting the thread-members route."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            # First call returns parent channel (222), second returns thread (999)
            # _resolve_channel is called with "999" so it fetches the thread
            return _thread_payload(thread_type=11)
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    c, thread, member = await _setup_thread_test(monkeypatch, handler)

    # Register the parent channel in the guild cache so thread.parent resolves
    parent = discord.TextChannel(
        state=c._connection,
        guild=thread.guild,
        data=_text_channel_payload(channel_id="222", guild_id="111"),
    )
    thread.guild._add_channel(parent)  # pyright: ignore[reportPrivateUsage]

    # Should pass without raising
    await _check_thread_view(c, thread, member, "42")


# ---------------------------------------------------------------------------
# Test 2: parent denies view_channel -> ToolError
# ---------------------------------------------------------------------------


async def test_thread_denied_when_parent_denies_view_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parent channel denies view_channel via overwrite -> ToolError."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", 0)],  # no permissions
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _thread_payload(thread_type=11)
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    c, thread, member = await _setup_thread_test(monkeypatch, handler)

    # Register parent with deny overwrite
    parent = discord.TextChannel(
        state=c._connection,
        guild=thread.guild,
        data=_text_channel_payload(
            channel_id="222",
            guild_id="111",
            permission_overwrites=[
                {"id": "111", "type": 0, "allow": "0", "deny": str(_VIEW_CHANNEL)}
            ],
        ),
    )
    thread.guild._add_channel(parent)  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(ToolError, match="missing view_channel permission"):
        await _check_thread_view(c, thread, member, "42")


# ---------------------------------------------------------------------------
# Test 3: private thread, no manage_threads, thread-members 404
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({"code": 10007}, "missing view_channel permission"),
        ({"code": 10004}, "check your Discord thread membership"),
        ({"code": 10013}, "check your Discord thread membership"),
        ("<html>not found</html>", "check your Discord thread membership"),
    ],
)
async def test_private_thread_requires_known_membership(
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, int] | str,
    message: str,
) -> None:

    thread_members_route_hit = False

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        nonlocal thread_members_route_hit
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _thread_payload(thread_type=12)  # private thread
        if route.path == "/channels/{channel_id}/thread-members/{user_id}":
            thread_members_route_hit = True
            raise discord.NotFound(MagicMock(status=404), payload)
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    c, thread, member = await _setup_thread_test(monkeypatch, handler)

    # Register parent with view_channel
    parent = discord.TextChannel(
        state=c._connection,
        guild=thread.guild,
        data=_text_channel_payload(channel_id="222", guild_id="111"),
    )
    thread.guild._add_channel(parent)  # pyright: ignore[reportPrivateUsage]

    expected = ToolError if payload == {"code": 10007} else ToolFailedForNow
    with pytest.raises(expected, match=message):
        await _check_thread_view(c, thread, member, "42")

    assert thread_members_route_hit, (
        "thread-members route must be probed for private thread membership"
    )


# ---------------------------------------------------------------------------
# Test 4: private thread, parent grants manage_threads -> passes, no thread-members call
# ---------------------------------------------------------------------------


async def test_private_thread_passes_with_manage_threads_perm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Private thread, parent grants manage_threads -> passes WITHOUT calling thread-members."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL | _MANAGE_THREADS)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _thread_payload(thread_type=12)
        if route.path == "/channels/{channel_id}/thread-members/{user_id}":
            raise AssertionError(
                "thread-members route must not be called when manage_threads granted"
            )
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    c, thread, member = await _setup_thread_test(monkeypatch, handler)

    # Register parent
    parent = discord.TextChannel(
        state=c._connection,
        guild=thread.guild,
        data=_text_channel_payload(channel_id="222", guild_id="111"),
    )
    thread.guild._add_channel(parent)  # pyright: ignore[reportPrivateUsage]

    # Should pass without raising
    await _check_thread_view(c, thread, member, "42")


# ---------------------------------------------------------------------------
# Test 5: private thread, no manage_threads, thread-members succeeds -> passes
# ---------------------------------------------------------------------------


async def test_private_thread_passes_when_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Private thread, no manage_threads, but thread-members route returns valid payload -> passes."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _thread_payload(thread_type=12)
        if route.path == "/channels/{channel_id}/thread-members/{user_id}":
            return {
                "id": "999",
                "user_id": "42",
                "join_timestamp": "2026-05-09T00:00:00+00:00",
                "flags": 0,
            }
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    c, thread, member = await _setup_thread_test(monkeypatch, handler)

    # Register parent
    parent = discord.TextChannel(
        state=c._connection,
        guild=thread.guild,
        data=_text_channel_payload(channel_id="222", guild_id="111"),
    )
    thread.guild._add_channel(parent)  # pyright: ignore[reportPrivateUsage]

    # Should pass without raising
    await _check_thread_view(c, thread, member, "42")


# ---------------------------------------------------------------------------
# Test 6: administrator -> passes with no parent fetch and no membership probe
# ---------------------------------------------------------------------------


async def test_admin_bypasses_all_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Caller with administrator permission -> passes with no parent fetch and no membership probe."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", 1 << 3)],  # ADMINISTRATOR
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _thread_payload(thread_type=12)
        if route.path == "/channels/{channel_id}/thread-members/{user_id}":
            raise AssertionError("thread-members route must not be called for admin")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    c, thread, member = await _setup_thread_test(monkeypatch, handler)

    # Should pass without raising — admin bypasses everything
    await _check_thread_view(c, thread, member, "42")


# ---------------------------------------------------------------------------
# _check_create_thread_permission
# ---------------------------------------------------------------------------


async def test_create_thread_admin_bypasses_all_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Administrator short-circuits before any channel-side check."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", 1 << 3)],  # ADMINISTRATOR, no other perms
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload(channel_id="222")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="222")

    _check_create_thread_permission(channel, member)


async def test_create_thread_text_channel_passes_with_full_permissions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Text channel: view_channel + create_public_threads + send_messages_in_threads -> passes."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [
                    _everyone_role(
                        "111",
                        _VIEW_CHANNEL | _CREATE_PUBLIC_THREADS | _SEND_MESSAGES_IN_THREADS,
                    )
                ],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload(channel_id="222")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="222")

    _check_create_thread_permission(channel, member)


async def test_create_thread_text_channel_denied_without_view_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Text channel: caller lacks view_channel -> ToolError."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", 0)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload(
                channel_id="222",
                permission_overwrites=[
                    {"id": "111", "type": 0, "allow": "0", "deny": str(_VIEW_CHANNEL)}
                ],
            )
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="222")

    with pytest.raises(ToolError, match="missing view_channel permission"):
        _check_create_thread_permission(channel, member)


async def test_create_thread_text_channel_denied_without_create_public_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Text channel: caller has view_channel but not create_public_threads -> ToolError."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload(channel_id="222")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="222")

    with pytest.raises(ToolError, match="missing create_public_threads permission"):
        _check_create_thread_permission(channel, member)


async def test_create_thread_text_channel_denied_without_send_messages_in_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Text channel: view_channel + create_public_threads but not
    send_messages_in_threads -> ToolError."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL | _CREATE_PUBLIC_THREADS)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _text_channel_payload(channel_id="222")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="222")

    with pytest.raises(ToolError, match="missing send_messages_in_threads permission"):
        _check_create_thread_permission(channel, member)


async def test_create_thread_forum_channel_passes_without_create_public_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Forum channel: view_channel + send_messages -> passes WITHOUT
    create_public_threads (the C-2 regression guard)."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL | _SEND_MESSAGES)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _forum_channel_payload(channel_id="333")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="333")

    _check_create_thread_permission(channel, member)


async def test_create_thread_forum_channel_denied_without_send_messages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Forum channel: caller lacks send_messages -> ToolError."""

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [_everyone_role("111", _VIEW_CHANNEL)],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return _member_payload()
        if route.path == "/channels/{channel_id}":
            return _forum_channel_payload(channel_id="333")
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    _c, channel, member = await _setup_channel_test(monkeypatch, handler, channel_id="333")

    with pytest.raises(ToolError, match="missing send_messages permission"):
        _check_create_thread_permission(channel, member)


@pytest.mark.parametrize("case", ["thread_writers", "thread_send", "thread_create", "allowed"])
async def test_lead_destination_uses_thread_and_native_permissions(
    monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from datetime import UTC, datetime

    from daimon.adapters.mcp.tools.lead_intake import authorize_effect_destination
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.lead_intake import IntakeConfig
    from daimon.core.lead_intake_service import IntakeAccess

    permissions = (
        _VIEW_CHANNEL
        | _SEND_MESSAGES
        | (1 << 16)
        | _CREATE_PUBLIC_THREADS
        | _SEND_MESSAGES_IN_THREADS
    )
    if case == "thread_send":
        permissions &= ~_SEND_MESSAGES_IN_THREADS
    if case == "thread_create":
        permissions &= ~_CREATE_PUBLIC_THREADS

    async def handler(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        if route.path == "/guilds/{guild_id}":
            return {
                **_guild_payload(),
                "roles": [
                    _everyone_role("111", 0),
                    {**_everyone_role("111", permissions), "id": "555"},
                ],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return {**_member_payload(), "roles": ["555"]}
        if route.path == "/channels/{channel_id}":
            return _thread_payload() if str(route.channel_id) == "999" else _text_channel_payload()
        raise AssertionError(f"unexpected route {route.method} {route.path}")

    patch_discord_http(monkeypatch, handler)
    config = IntakeConfig(
        agent_id=uuid.uuid4(),
        guild_id="111",
        channel_id="222",
        source_connection_id="gmail",
        crm_connection_id="crm",
        portal_id="3",
        reconciliation_start=datetime.now(UTC),
    )
    policy = TenantAccessPolicy(
        channel_rules={"999": ChannelRule(writers="none")} if case == "thread_writers" else {}
    )
    access = IntakeAccess(
        thread_id=None if case == "thread_create" else "999",
        create_thread=case == "thread_create",
    )
    async with rest_client("synthetic") as client:
        _, member = await _resolve_member(client, "111", "42")
        if case == "allowed":
            await authorize_effect_destination(
                _runtime_with_discord_token(),
                _auth(),
                client,
                member,
                config,
                policy,
                access,
                frozenset(),
            )
        else:
            with pytest.raises(ToolError):
                await authorize_effect_destination(
                    _runtime_with_discord_token(),
                    _auth(),
                    client,
                    member,
                    config,
                    policy,
                    access,
                    frozenset(),
                )
