"""Daimon's own cards in the requester's own Discord direct message, and nowhere else by DM."""

from __future__ import annotations

import ast
import datetime as dt
import json
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import discord
import discord.http
import httpx
import pytest
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.mcp import tools as tools_package
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._own_card import post_own_card
from daimon.adapters.mcp.tools.discord._app_install_button import (
    _post_app_install_button_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._credential_button import (
    _post_credential_button_impl,  # pyright: ignore[reportPrivateUsage]
    edit_card_state,
)
from daimon.adapters.mcp.tools.github_connect import (
    _github_connect_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.workflows import _post  # pyright: ignore[reportPrivateUsage]
from daimon.core.config import (
    AnthropicSettings,
    CryptoSettings,
    DatabaseSettings,
    DiscordSettings,
    GithubAppSettings,
    McpSettings,
    Settings,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.host_calls import card_custom_id
from daimon.core.posted_controls import CardButton, CardState, PostedCard
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import CredentialRequestRow, Role, TurnOriginRow
from daimon.core.stores.github_connect import digest, get_invitation
from daimon.core.stores.turn_origins import create_origin, mark_reach_read
from daimon.core.turn_hold import TurnHold
from daimon.core.workflows import chat_cards
from daimon.testing.factories import make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent_payload
from fastmcp.exceptions import ToolError
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text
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
    #: The kind of channel the chat's id names; 1 is a direct message.
    type: int = 1
    posted: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    edited: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    #: Whether Discord names the server the card is from.
    names: bool = True
    guild_roles: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    fail_posts: int = 0
    #: What a failed post raises; without one, Discord refuses it.
    post_error: Exception | None = None

    async def handler(self, route: discord.http.Route, kwargs: dict[str, Any]) -> object:
        if route.path == "/guilds/{guild_id}":
            if not self.names:
                raise discord.NotFound(MagicMock(status=404, reason="Not Found"), "gone")
            return {
                "id": _GUILD,
                "name": "Acme",
                "owner_id": "1",
                "roles": self.guild_roles,
                "channels": [],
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
            if str(getattr(route, "channel_id", "")) == "444":
                return {
                    "id": "444",
                    "type": 0,
                    "guild_id": _GUILD,
                    "name": "requests",
                    "position": 0,
                    "permission_overwrites": [],
                    "parent_id": None,
                }
            if self.type == 11:
                return {
                    "id": _DM,
                    "parent_id": "444",
                    "owner_id": "1",
                    "name": "request",
                    "type": 11,
                    "message_count": 0,
                    "member_count": 2,
                    "thread_metadata": {
                        "archived": False,
                        "auto_archive_duration": 1440,
                        "archive_timestamp": "2026-01-01T00:00:00+00:00",
                    },
                    "guild_id": _GUILD,
                }
            if self.type != 1:
                return {"id": _DM, "type": 0, "guild_id": _GUILD, "name": "general", "position": 0}
            return {"id": _DM, "type": 1, "recipients": [_person(self.recipient)]}
        if route.path.startswith("/channels/{channel_id}/messages"):
            if route.method == "POST" and self.fail_posts:
                self.fail_posts -= 1
                if self.post_error is not None:
                    raise self.post_error
                raise discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "blocked")
            (self.posted if route.method == "POST" else self.edited).append(kwargs["json"])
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


async def _workflow_card(runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow) -> str:
    place = await _post(runtime, auth, origin, chat_cards.notice("Paused Weekly report"))
    assert (place.channel_id, place.thread_id) == (_DM, None), "its later edits find the chat"
    return place.message_id


_POSTERS = pytest.mark.parametrize("post", [_approval, _key_form, _install_link, _workflow_card])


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
    assert "-# Server: Acme" in words, "a card names the server it is from"
    if post in (_approval, _key_form):
        assert f"-# Expires <t:{int(_EXPIRES.timestamp())}:t>." in words, "and when it ends"
    assert "-# ```" not in words, "small print would show a code block's backticks"


@pytest.mark.parametrize("names", [True, False], ids=["named", "discord-does-not-say"])
@pytest.mark.parametrize("state", ["refused", "replaced"])
async def test_a_card_that_ends_in_a_dm_still_names_its_server(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    chat: _Discord,
    state: CardState,
    names: bool,
) -> None:
    auth, origin = await _turn(db_session)
    chat.names = names
    row = CredentialRequestRow(
        token="crq_x",
        kind="connection_sign_in",
        tenant_id=auth.tenant_id,
        agent_id=uuid.uuid4(),
        account_id=auth.account_id,
        target="Docs",
        mcp_server_url="https://docs.example.com",
        requester_platform_user_id=_MAYA,
        channel_id=_DM,
        platform="discord",
        origin_thread_id=origin.thread_id,
        posted_message_id="9101",
        idempotency_key=uuid.uuid4(),
        created_at=_EXPIRES,
        expires_at=_EXPIRES,
        used_at=_EXPIRES,
    )
    refusal = "sign_in_declined" if state == "refused" else None
    await edit_card_state(_runtime(db_session_factory), row=row, state=state, refusal=refusal)

    ((message),) = chat.edited
    assert ("-# Server: Acme" in _words(message)) is names, "and it ends when nobody can name it"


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


def _github_runtime(
    sessionmaker: async_sessionmaker[AsyncSession], tenant: uuid.UUID
) -> McpRuntime:
    """A deployment where GitHub is set up, whose one agent is the turn's own."""

    def answer(_request: httpx.Request) -> httpx.Response:
        agent = ma_agent_payload(id="agent_x", name="Researcher", tenant_id=tenant)
        return httpx.Response(200, json={"data": [agent], "has_more": False, "next_page": None})

    key = Fernet.generate_key().decode()
    runtime = _runtime(sessionmaker)
    return replace(
        runtime,
        client=AsyncAnthropic(
            api_key="k", http_client=httpx.AsyncClient(transport=httpx.MockTransport(answer))
        ),
        fernet=build_multifernet((key,)),
        settings=runtime.settings.model_copy(
            update={
                "mcp": McpSettings(public_url=HttpUrl("https://mcp.test/mcp")),
                "crypto": CryptoSettings(keys=(SecretStr(key),)),
                "github_app": GithubAppSettings(
                    app_id="42",
                    app_slug="sample-app",
                    private_key=SecretStr("pem"),
                    client_id="client",
                    client_secret=SecretStr("secret"),
                ),
            }
        ),
    )


async def _sign_in(
    sessions: async_sessionmaker[AsyncSession], auth: AuthIdentity, origin: TurnOriginRow
) -> str:
    result = await _github_connect_impl(
        _github_runtime(sessions, auth.tenant_id),
        replace(auth, is_admin=True, is_platform_admin=True),
        origin_context_id=str(origin.id),
        requested_work="Read the docs repo",
    )
    return result.status


async def test_the_github_sign_in_link_is_on_the_card_in_the_requesters_own_dm(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], chat: _Discord
) -> None:
    auth, origin = await _turn(db_session)

    assert await _sign_in(db_session_factory, auth, origin) == "sent", "the card is posted"

    (message,) = chat.posted
    (link,) = re.findall(r'"url": "([^"]+)"', json.dumps(message["components"]))
    assert "-# Server: Acme" in _words(message), "the card names the server it is from"
    async with db_session_factory() as session:
        token = digest(link.removeprefix("https://mcp.test/oauth/github/connect/"))
        invitation = await get_invitation(session, token)
    assert invitation is not None, "the button is the sign-in link itself"
    assert (invitation.origin_platform, invitation.requester_platform_user_id) == (
        "discord",
        _MAYA,
    ), "bound to the person who asked"


@pytest.mark.parametrize(
    ("change", "held"),
    [
        ({"recipient": "43"}, False),
        ({"member": 10007}, False),
        ({"member": 10004}, False),
        ({"type": 0}, False),
        ({}, True),
    ],
    ids=["another-persons-dm", "left-the-server", "membership-unknown", "a-channel", "held"],
)
async def test_no_github_link_lives_where_its_card_may_not_be_posted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    chat: _Discord,
    change: dict[str, Any],
    held: bool,
) -> None:
    auth, origin = await _turn(db_session)
    for name, value in change.items():
        setattr(chat, name, value)
    if held:
        auth = replace(auth, hold=TurnHold("discord", "222", client=False))
        with pytest.raises(ToolError, match="held to the channel"):
            await _sign_in(db_session_factory, auth, origin)
    else:
        status = await _sign_in(db_session_factory, auth, origin)
        assert status == "delivery_failed", "it is refused"
    assert chat.posted == [], "nothing is posted"
    async with db_session_factory() as session:
        left = await session.scalar(text("SELECT count(*) FROM github_connect_invitations"))
    assert left == 0, "and no link stays usable"


#: Discord posts with buttons that are no card of the turn's conversation, and why.
_NOT_THE_TURNS_CARD = {
    "secret_shares.py::send": "a secret someone sends another person, which that person opens",
    "secret_shares.py::share_secret_with_impl": "the sender's half of the same secret",
    "github_request_delivery.py::deliver_shared_admin_card": "a request to the admins, not its asker",
    "github_request_delivery.py::deliver_private_request_card": "in a server, the asker's thread; "
    "a DM's card goes through the shared place in `_discord_place`",
    "github_connect.py::_post_discord_connect_card": "in a server, the turn's own thread, "
    "which it finds itself; a DM's card goes through the shared place",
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
                own.add(f"{path.relative_to(root)}::{function.name}")
    assert own == set(_NOT_THE_TURNS_CARD), "post a card through `_card_place.card_place`"
