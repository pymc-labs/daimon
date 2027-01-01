"""The model-facing card cannot inherit an admin's private view."""

from __future__ import annotations

import re
import uuid
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import discord.http
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools.discord._models import ChannelRow
from daimon.adapters.mcp.tools.here import (  # pyright: ignore[reportPrivateUsage]
    _require_thread_in_channel,
    _setter_display_name,
    _where_am_i_impl,
)
from daimon.core.access_policy import ChannelRule
from daimon.core.here_card import HereCard
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.room_spaces import TEAM_ROLE, save_setup_thread_of_a_ruled_agent
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity
from .conftest import patch_discord_http
from .test_discord import (  # pyright: ignore[reportPrivateUsage]
    _everyone_role,
    _guild_payload,
    _member_payload,
    _runtime_with_discord_token,
    _text_channel_payload,
    _thread_payload,
)

GUEST_ROLE = "710000000000000002"

#: "1:1" as the chat, not inside a time such as "21:15".
_ONE_TO_ONE = re.compile(r"(?<![\d:])1:1(?![\d:])")


def _auth(*, platform: str = "discord") -> AuthIdentity:
    return auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        is_platform_admin=False,
        platform=platform,
        external_id="123456",
        platform_user_id="123",
        signed_in_person=True,
    )


def _runtime() -> MagicMock:
    runtime = MagicMock()
    runtime.settings.github.fallback_pat = None
    runtime.settings.github.app_id = None
    runtime.settings.github.app_private_key = None
    runtime.settings.mcp.public_url = None
    runtime.session_factory.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
    runtime.session_factory.return_value.__aexit__ = AsyncMock(return_value=None)
    return runtime


def test_answer_roles_do_not_invent_an_empty_check_or_include_everyone() -> None:
    auth = _auth()
    assert auth.answer_role_ids is None
    assert replace(auth, verified_role_ids=("123456", "guest")).answer_role_ids == ("guest",)


async def test_admin_channel_turn_gets_member_card_and_unknown_bot_visibility() -> None:
    runtime = _runtime()
    caller = SimpleNamespace(inside_channel_id=None, home_place=lambda _id: None)
    rows = [
        ChannelRow(id="here", name="here", type="text", category_id="cat"),
        ChannelRow(id="sibling", name="sibling", type="text", category_id="cat"),
    ]
    with (
        patch(
            "daimon.adapters.mcp.tools.here.load_isolation_view",
            new=AsyncMock(return_value=caller),
        ),
        patch(
            "daimon.adapters.mcp.tools.here._list_channels_impl", new=AsyncMock(return_value=rows)
        ),
        patch("daimon.adapters.mcp.tools.here.load_here_card", new=AsyncMock()) as load,
    ):
        await _where_am_i_impl(runtime, _auth(), "here", None)
    assert load.await_args.kwargs["is_admin"] is False
    assert load.await_args.kwargs["bot_can_view"] is None
    assert load.await_args.kwargs["category_id"] == "cat"
    assert load.await_args.kwargs["requester_id"] == "123"
    assert load.await_args.kwargs["event_role_ids"] is None
    assert "category_channels_bot_can_view" not in load.await_args.kwargs
    assert callable(load.await_args.kwargs["resolve_setter_display"])


@pytest.mark.parametrize(
    ("role", "target"), [(GUEST_ROLE, None), (TEAM_ROLE, "room-agent")], ids=["outside", "staff"]
)
async def test_where_am_i_names_a_setup_threads_target_to_the_team_only(
    monkeypatch: pytest.MonkeyPatch,
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    role: str,
    target: str | None,
) -> None:
    """Only the target's own rule names the room, and that shows it to the team alone."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="111")
    await save_setup_thread_of_a_ruled_agent(
        db_session, tenant_id=tenant.id, room="222", thread="901", guest_role=GUEST_ROLE
    )
    await db_session.commit()
    router = MARouter()
    agents = [
        ma_agent(id=f"ag_{name}", name=name, tenant_id=tenant.id)
        for name in ("room-agent", "space-agent", "daimon")
    ]
    router.add_agent_list(*agents)
    for agent in agents:
        router.add_agent(agent)
    router.add("GET", r"/v1/skills", lambda _r, _m: list_response([]))

    async def discord_answers(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
        return {
            "/guilds/{guild_id}": {**_guild_payload(), "roles": [_everyone_role("111", 1 << 10)]},
            "/guilds/{guild_id}/members/{member_id}": _member_payload("123"),
            "/guilds/{guild_id}/channels": [_text_channel_payload()],
            "/channels/{channel_id}": _thread_payload(thread_id="901", parent_id="222"),
        }[route.path]

    patch_discord_http(monkeypatch, discord_answers)
    runtime = replace(
        _runtime_with_discord_token(session_factory=sessionmaker),
        client=build_fake_anthropic(router.dispatch),
    )
    auth = replace(_auth(), tenant_id=tenant.id, external_id="111", verified_role_ids=("111", role))

    card = await _where_am_i_impl(runtime, auth, "222", "901")

    assert (card.agent_name, card.configuration_target_name) == ("daimon", target)


async def test_slack_setter_uses_plain_display_name() -> None:
    client = MagicMock()
    client.users_info = AsyncMock(
        return_value={"user": {"profile": {"display_name": "Alex"}, "name": "fallback"}}
    )
    with patch(
        "daimon.adapters.mcp.tools.here.slack_web_client", new=AsyncMock(return_value=client)
    ):
        assert await _setter_display_name(_runtime(), _auth(platform="slack"), "U123") == "Alex"


async def test_discord_setter_uses_plain_member_name() -> None:
    member = SimpleNamespace(display_name="Alex")
    guild = MagicMock()
    guild.fetch_member = AsyncMock(return_value=member)
    client = MagicMock()
    client.fetch_guild = AsyncMock(return_value=guild)
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=None)
    with (
        patch("daimon.adapters.mcp.tools.here._require_bot_token", return_value="token"),
        patch("daimon.adapters.mcp.tools.here.rest_client", return_value=context),
    ):
        assert await _setter_display_name(_runtime(), _auth(), "789") == "Alex"


async def test_discord_thread_must_belong_to_requested_channel() -> None:
    client = MagicMock()
    client.fetch_channel = AsyncMock(return_value=MagicMock(spec=discord.Thread, parent_id=999))
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=None)
    with (
        patch("daimon.adapters.mcp.tools.here._require_bot_token", return_value="token"),
        patch("daimon.adapters.mcp.tools.here.rest_client", return_value=context),
        pytest.raises(ToolError, match="thread does not belong to this channel"),
    ):
        await _require_thread_in_channel(_runtime(), _auth(), "222", "333")


async def test_slack_thread_must_belong_to_requested_channel() -> None:
    client = MagicMock()
    client.conversations_replies = AsyncMock(return_value={"messages": [{"ts": "111.000001"}]})
    with (
        patch(
            "daimon.adapters.mcp.tools.here.slack_web_client", new=AsyncMock(return_value=client)
        ),
        pytest.raises(ToolError, match="thread does not belong to this channel"),
    ):
        await _require_thread_in_channel(_runtime(), _auth(platform="slack"), "C1", "222.000002")


async def test_tool_checks_thread_before_loading_card() -> None:
    caller = SimpleNamespace(inside_channel_id=None, home_place=lambda _id: None)
    with (
        patch(
            "daimon.adapters.mcp.tools.here.load_isolation_view", new=AsyncMock(return_value=caller)
        ),
        patch(
            "daimon.adapters.mcp.tools.here._list_channels_impl",
            new=AsyncMock(return_value=[ChannelRow(id="here", name="here", type="text")]),
        ),
        patch(
            "daimon.adapters.mcp.tools.here._require_thread_in_channel",
            new=AsyncMock(side_effect=ToolError("thread does not belong to this channel")),
        ) as check,
        patch("daimon.adapters.mcp.tools.here.load_here_card", new=AsyncMock()) as load,
        pytest.raises(ToolError, match="thread does not belong to this channel"),
    ):
        await _where_am_i_impl(_runtime(), _auth(), "here", "thread")
    check.assert_awaited_once()
    load.assert_not_awaited()


@pytest.mark.parametrize(
    ("isolation", "rows", "message"),
    [
        ("home", (), "outside this conversation's home"),
        (None, (), "missing channel access"),
    ],
)
async def test_tool_refuses_home_boundary_and_missing_channel_access(
    isolation: str | None, rows: tuple[ChannelRow, ...], message: str
) -> None:
    runtime = _runtime()
    caller = SimpleNamespace(inside_channel_id=None, home_place=lambda _id: isolation)
    with (
        patch(
            "daimon.adapters.mcp.tools.here.load_isolation_view",
            new=AsyncMock(return_value=caller),
        ),
        patch(
            "daimon.adapters.mcp.tools.here._list_channels_impl", new=AsyncMock(return_value=rows)
        ),
        patch("daimon.adapters.mcp.tools.here.load_here_card", new=AsyncMock()) as load,
        pytest.raises(ToolError, match=message),
    ):
        await _where_am_i_impl(runtime, _auth(), "here", None)
    load.assert_not_awaited()


async def test_teams_channel_turn_lists_its_channels_and_names_the_setter_from_storage() -> None:
    caller = SimpleNamespace(inside_channel_id=None, home_place=lambda _id: None)
    rows = [SimpleNamespace(id="19:ops@thread.tacv2"), SimpleNamespace(id="19:dev@thread.tacv2")]
    with (
        patch(
            "daimon.adapters.mcp.tools.here.load_isolation_view", new=AsyncMock(return_value=caller)
        ),
        patch(
            "daimon.adapters.mcp.tools.here._teams_list_channels_impl",
            new=AsyncMock(return_value=rows),
        ),
        patch("daimon.adapters.mcp.tools.here.load_here_card", new=AsyncMock()) as load,
        patch(
            "daimon.adapters.mcp.tools.here.caller_is_foreign", new=AsyncMock(return_value=False)
        ),
    ):
        await _where_am_i_impl(
            _runtime(),
            _auth(platform="teams"),
            "19:ops@thread.tacv2",
            "19:ops@thread.tacv2;messageid=1",
        )
    kwargs = load.await_args.kwargs
    assert kwargs["visible_channel_ids"] == {row.id for row in rows}, "the caller's channels"
    assert kwargs["thread_id"] == "19:ops@thread.tacv2;messageid=1", "the post's thread"
    assert kwargs["resolve_setter_display"] is None, "the card falls back to the stored name"


def _no_agent_card() -> HereCard:
    return HereCard(
        platform="teams",
        agent_name=None,
        tier=None,
        channel_rule=ChannelRule(),
        who_may_answer="",
        reads_kept_inside=False,
        bot_can_view=True,
        effective_writers="any",
        effective_readers="any",
        text="No agent answers here\nAn admin can pick one in setup, in a 1:1 chat with Daimon.",
    )


@pytest.mark.parametrize("foreign", [False, True])
async def test_teams_card_for_a_guest_from_another_organisation_names_no_one_to_one_chat(
    foreign: bool,
) -> None:
    caller = SimpleNamespace(inside_channel_id=None, home_place=lambda _id: None)
    rows = [SimpleNamespace(id="19:ops@thread.tacv2")]
    with (
        patch(
            "daimon.adapters.mcp.tools.here.load_isolation_view", new=AsyncMock(return_value=caller)
        ),
        patch(
            "daimon.adapters.mcp.tools.here._teams_list_channels_impl",
            new=AsyncMock(return_value=rows),
        ),
        patch(
            "daimon.adapters.mcp.tools.here.load_here_card",
            AsyncMock(return_value=_no_agent_card()),
        ),
        patch(
            "daimon.adapters.mcp.tools.here.caller_is_foreign", new=AsyncMock(return_value=foreign)
        ),
    ):
        card = await _where_am_i_impl(
            _runtime(), _auth(platform="teams"), "19:ops@thread.tacv2", None
        )

    assert card.foreign is foreign
    if foreign:
        assert _ONE_TO_ONE.search(card.text) is None, card.text
        assert "Someone in the organisation that added Daimon can pick one" in card.text
    else:
        assert "1:1 chat" in card.text, "a local sender is told as before"


@pytest.mark.parametrize(
    "thread_id",
    ["19:dev@thread.tacv2;messageid=1", "19:ops@thread.tacv2", "a:chat;setup=abc"],
)
async def test_teams_thread_must_name_the_requested_channel(thread_id: str) -> None:
    with pytest.raises(ToolError, match="thread does not belong to this channel"):
        await _require_thread_in_channel(
            _runtime(), _auth(platform="teams"), "19:ops@thread.tacv2", thread_id
        )


async def test_a_teams_channel_the_caller_cannot_list_is_refused() -> None:
    caller = SimpleNamespace(inside_channel_id=None, home_place=lambda _id: None)
    with (
        patch(
            "daimon.adapters.mcp.tools.here.load_isolation_view", new=AsyncMock(return_value=caller)
        ),
        patch(
            "daimon.adapters.mcp.tools.here._teams_list_channels_impl",
            new=AsyncMock(return_value=[]),
        ),
        patch("daimon.adapters.mcp.tools.here.load_here_card", new=AsyncMock()) as load,
        pytest.raises(ToolError, match="missing channel access"),
    ):
        await _where_am_i_impl(_runtime(), _auth(platform="teams"), "19:ops@thread.tacv2", None)
    load.assert_not_awaited()
