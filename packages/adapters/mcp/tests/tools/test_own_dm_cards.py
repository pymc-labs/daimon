"""Daimon's own cards in the requester's own Discord direct message, and nowhere else by DM."""

from __future__ import annotations

import ast
import datetime as dt
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import discord
import discord.http
import pytest
from daimon.adapters.mcp import tools as tools_package
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._own_card import post_own_card
from daimon.adapters.mcp.tools.discord._app_install_button import (
    _post_app_install_button_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._credential_button import (
    _post_credential_button_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import AnthropicSettings, DatabaseSettings, DiscordSettings, Settings
from daimon.core.host_calls import card_custom_id
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.core.stores.turn_origins import create_origin, mark_reach_read
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import make_platform_principal, make_tenant
from fastmcp.exceptions import ToolError
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

pytestmark = pytest.mark.asyncio

_GUILD, _MAYA, _DM = "111", "42", "333"


def _person(user_id: str) -> dict[str, Any]:
    return {
        "id": user_id,
        "username": "maya",
        "discriminator": "0001",
        "global_name": "Maya",
        "avatar": None,
        "bot": False,
        "flags": 0,
    }


@dataclass
class _Discord:
    """The routes a card in a DM takes: the server, its member, the chat, the post."""

    recipient: str = _MAYA
    #: How Discord answers the member lookup: found, 404 unknown member, 404 unknown guild.
    member: int | None = None
    posted: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])

    async def handler(self, route: discord.http.Route, kwargs: dict[str, Any]) -> object:
        if route.path == "/guilds/{guild_id}":
            return {
                "id": _GUILD,
                "name": "Acme",
                "owner_id": "1",
                "roles": [],
                "emojis": [],
                "features": [],
            }
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            if self.member is not None:
                response = MagicMock(status=404, reason="Not Found")
                raise discord.NotFound(response, {"code": self.member, "message": "gone"})
            return {
                "user": _person(_MAYA),
                "roles": [],
                "joined_at": "2026-01-01T00:00:00+00:00",
                "deaf": False,
                "mute": False,
                "flags": 0,
            }
        if route.path == "/channels/{channel_id}":
            return {"id": _DM, "type": 1, "recipients": [_person(self.recipient)]}
        if route.method == "POST" and route.path == "/channels/{channel_id}/messages":
            self.posted.append(kwargs["json"])
            return {
                "id": "9101",
                "channel_id": _DM,
                "author": _person("1"),
                "content": "",
                "timestamp": "2026-01-01T00:00:00+00:00",
                "edited_timestamp": None,
                "tts": False,
                "mention_everyone": False,
                "mentions": [],
                "mention_roles": [],
                "attachments": [],
                "embeds": [],
                "pinned": False,
                "type": 0,
            }
        raise AssertionError(f"unexpected route {route.method} {route.path}")


@pytest.fixture
def chat(monkeypatch: pytest.MonkeyPatch) -> _Discord:
    api = _Discord()

    async def request(
        _self: object,
        route: discord.http.Route,
        **kwargs: Any,
    ) -> object:
        if "form" in kwargs:
            raise AssertionError("no card here carries a file")
        return await api.handler(route, kwargs)

    async def login(_self: object, _token: str) -> dict[str, Any]:
        return {**_person("1"), "bot": True}

    monkeypatch.setattr(discord.http.HTTPClient, "request", request)
    monkeypatch.setattr(discord.http.HTTPClient, "static_login", login)
    return api


def _runtime(sessionmaker: async_sessionmaker[AsyncSession]) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=MagicMock(),  # type: ignore[arg-type]
        settings=Settings(
            database=DatabaseSettings(url="postgresql+asyncpg://x/y"),  # pyright: ignore[reportArgumentType]
            anthropic=AnthropicSettings(api_key=SecretStr("k")),
            discord=DiscordSettings(bot_token=SecretStr("t")),
        ),
        deployment_default=DeploymentDefault(),
    )


async def _turn(db: AsyncSession) -> tuple[AuthIdentity, TurnOriginRow]:
    """Maya's running turn in her private conversation with Daimon."""
    tenant = await make_tenant(db, platform="discord", workspace_id=_GUILD)
    maya = await make_platform_principal(db, platform="discord", external_id=_MAYA, tenant=tenant)
    now = dt.datetime.now(dt.UTC)
    origin = await create_origin(
        db,
        tenant_id=tenant.id,
        account_id=maya.account_id,
        platform="discord",
        parent_channel_id=_DM,
        thread_id=f"dm:{uuid.uuid4()}",
        responder_ma_agent_id="agent_x",
        responder_name="Researcher",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
        expires_at=now + dt.timedelta(minutes=10),
        now=now,
        chat_session_id="session-1",
    )
    await db.commit()
    auth = AuthIdentity(
        account_id=maya.account_id,
        tenant_id=tenant.id,
        role=Role.USER,
        platform="discord",
        external_id=_GUILD,
        platform_user_id=_MAYA,
        chat_session_id="session-1",
    )
    return auth, origin


_EXPIRES = dt.datetime(2030, 1, 1, tzinfo=dt.UTC)
Post = Callable[[McpRuntime, AuthIdentity, TurnOriginRow], Awaitable[str]]


async def _approval(runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow) -> str:
    card = PostedCard(
        kind="call",
        state="requested",
        headline="Researcher wants to run search",
        facts=("```json\n{}\n```",),
        buttons=(
            CardButton(
                label="Approve", style="primary", custom_id=card_custom_id(uuid.uuid4(), "approve")
            ),
        ),
        footer="Only {requester} can approve. Expires {expires}.",
        requester_platform_user_id=_MAYA,
        expires_at_unix=int(_EXPIRES.timestamp()),
    )
    return await post_own_card(runtime, auth, origin=origin, card=card)


async def _key_form(runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow) -> str:
    return await _post_credential_button_impl(
        runtime,
        auth,
        channel_id=origin.parent_channel_id,
        kind="env",
        target="ACME_API_KEY",
        token="tok-1",
        agent_name="Researcher",
        purpose="reading Acme",
        expires_at=_EXPIRES,
        responder_name="Researcher",
    )


async def _install_link(runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow) -> str:
    return await _post_app_install_button_impl(
        runtime, auth, channel_id=origin.parent_channel_id, slug="acme-app", purpose="skills"
    )


_POSTERS = pytest.mark.parametrize("post", [_approval, _key_form, _install_link])


def _words(message: dict[str, Any]) -> str:
    def walk(parts: list[dict[str, Any]]) -> list[str]:
        return [t for p in parts for t in (p.get("content", ""), *walk(p.get("components", [])))]

    return "\n".join(w for w in (message.get("content") or "", *walk(message["components"])) if w)


@_POSTERS
async def test_a_card_in_the_requesters_own_dm_mentions_nobody(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    chat: _Discord,
    post: Post,
) -> None:
    auth, origin = await _turn(db_session)

    assert await post(_runtime(db_session_factory), auth, origin) == "9101", "it is posted"

    ((message),) = chat.posted
    words = _words(message)
    assert "<@" not in words, f"its one reader is not named: {words!r}"
    assert not message["allowed_mentions"].get("parse") and not message["allowed_mentions"].get(
        "users"
    ), "nobody is pinged"
    if post is not _install_link:
        assert "-# Server: Acme" in words, "a card names the server it is from"
        assert f"-# Expires <t:{int(_EXPIRES.timestamp())}:t>." in words, "and when it ends"


@_POSTERS
@pytest.mark.parametrize(
    ("change", "refusal"),
    [
        ({"recipient": "43"}, "not the requester's"),
        ({"member": 10007}, "not a member"),
        ({"member": 10004}, "Try again"),
    ],
    ids=["another-persons-dm", "left-the-server", "membership-unknown"],
)
async def test_a_dm_that_may_not_take_a_card_gets_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    chat: _Discord,
    post: Post,
    change: dict[str, Any],
    refusal: str,
) -> None:
    auth, origin = await _turn(db_session)
    for name, value in change.items():
        setattr(chat, name, value)

    with pytest.raises(ToolError, match=refusal):
        await post(_runtime(db_session_factory), auth, origin)
    assert chat.posted == [], "nothing is posted"


@_POSTERS
async def test_a_turn_held_to_a_channel_posts_no_card_in_a_dm(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    chat: _Discord,
    post: Post,
) -> None:
    """The hold that keeps a turn's words in its channel keeps its cards there too."""
    auth, origin = await _turn(db_session)
    held = replace(auth, hold=TurnHold("discord", "222", client=False))

    with pytest.raises(ToolError, match="held to the channel"):
        await post(_runtime(db_session_factory), held, origin)
    assert chat.posted == [], "nothing is posted"


async def test_a_turn_that_read_a_limited_room_may_still_ask_its_own_person(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], chat: _Discord
) -> None:
    """The read latch leaves one place open, the caller's own DM, on Discord as on Slack."""
    auth, origin = await _turn(db_session)
    await mark_reach_read(db_session, origin_id=origin.id)
    await db_session.commit()

    await _approval(_runtime(db_session_factory), auth, origin)
    assert len(chat.posted) == 1, "the card reaches the one person who may read it"

    chat.posted.clear()
    chat.recipient = "43"
    with pytest.raises(ToolError, match="not the requester's"):
        await _approval(_runtime(db_session_factory), auth, origin)
    assert chat.posted == [], "and nobody else's DM"


#: Discord posts with buttons that are no card of the turn's conversation, and why.
_NOT_THE_TURNS_CARD = {
    "secret_shares.py": "a secret someone sends another person, which that person opens",
    "github_request_delivery.py": "a request to an admin, sent to them",
    "github_connect.py": "posted in a thread of the server only, which it finds itself",
}


async def test_every_card_the_tool_server_posts_goes_through_the_shared_place() -> None:
    """A poster that finds its own channel would decide again who may see a card."""
    root = Path(tools_package.__file__).parent
    own: set[str] = set()
    for path in root.rglob("*.py"):
        for function in ast.walk(ast.parse(path.read_text())):
            if not isinstance(function, ast.AsyncFunctionDef):
                continue
            calls = [n for n in ast.walk(function) if isinstance(n, ast.Call)]
            sends = any(
                isinstance(c.func, ast.Attribute)
                and c.func.attr == "send"
                and any(k.arg == "view" for k in c.keywords)
                for c in calls
            )
            placed = any(isinstance(c.func, ast.Name) and c.func.id == "card_place" for c in calls)
            if sends and not placed:
                own.add(str(path.relative_to(root)))
    assert own == set(_NOT_THE_TURNS_CARD), "post a card through `_card_place.card_place`"
