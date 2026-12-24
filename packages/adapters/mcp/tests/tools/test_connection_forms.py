"""The chat tools that ask a person to connect a server, enter its key or sign in: one card in a
chat, a link where a chat shows no card, and nobody is offered one they could not use. The rules
are the core's; the presses are tested in the Discord adapter."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools import connection_forms as forms
from daimon.core.config import DiscordSettings, McpIdentitySettings, WebSettings
from daimon.core.connections.agent_use import YOUR_OWN
from daimon.core.connections.calls import NO_OWN_SIGN_IN, CallDeps
from daimon.core.connections.model import NOT_YOURS, Deps
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.stores import connections as store
from daimon.core.stores.domain import CredentialRequestRow, TurnOriginRow
from daimon.testing.connection_server import (
    URL,
    ConnectionServer,
    Wants,
    public_address,
    request_cards,
)
from daimon.testing.crypto import make_fernet
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.shared_helpers import walk
from fastmcp.exceptions import ToolError
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_turns import AGENT, Turns, agent_turns
from .conftest import patch_discord_http
from .test_credential_requests import (
    _SEND_MESSAGES,
    _VIEW_CHANNEL,
    _everyone_role,
    _guild_payload,
    _member_payload,
    _message_payload,
    _text_channel_payload,
)

WORK = "file this bug"


@dataclass
class Scene:
    """Ana's workspace with one agent, a server that is not connected yet, and what Discord got."""

    turns: Turns
    server: ConnectionServer
    posts: list[dict[str, Any]] = field(default_factory=list)

    def auth(self, **fields: Any) -> AuthIdentity:
        return self.turns.auth(**({"external_id": "111", "platform_user_id": "1000"} | fields))

    def coding_tool(self) -> AuthIdentity:
        return self.auth(chat_agent_id=None, chat_session_id=None)

    async def room(self, **fields: Any) -> TurnOriginRow:
        """A turn in a channel, by default one Ana's own message began."""
        place = {"parent_channel_id": "222", "thread_id": "222", "platform_channel_id": "222"}
        return await self.turns.turn(dm=False, **(place | fields))

    async def web(self) -> TurnOriginRow:
        return await self.turns.turn(
            platform="web", parent_channel_id="web", thread_id="w1", platform_channel_id=None
        )

    async def add(
        self, origin: TurnOriginRow | None, auth: AuthIdentity | None = None, url: str = URL
    ) -> str:
        return await forms.add_connection_impl(
            self.turns.runtime,
            auth or self.auth(),
            origin_context_id=None if origin is None else str(origin.id),
            url=url,
            name=None,
            requested_work=WORK,
        )

    async def connected(self, sign_in: store.SignIn, *, by_ana: bool = True) -> str:
        """A connection everyone may use; its handle."""
        by = self.turns.ana.id if by_ana else self.turns.ben.id
        async with self.turns.runtime.session_factory.begin() as session:
            conn = await store.create_connection(
                session, tenant_id=self.turns.tenant.id, key="docs", name="Docs", url=URL,
                sign_in=sign_in, signed_server=None, added_by=by,
            )  # fmt: skip
            await store.add_share(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, audience="everyone",
                state="approved", requested_by=by,
            )  # fmt: skip
        return conn.key

    async def requests(self) -> list[CredentialRequestRow]:
        async with self.turns.runtime.session_factory() as session:
            return await request_cards(session)

    async def connections(self) -> list[store.ConnectionRow]:
        async with self.turns.runtime.session_factory() as session:
            return await store.list_connections(session, tenant_id=self.turns.tenant.id)


@pytest.fixture
async def scene(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> Scene:
    sessions, server, fernet = committing_sessionmaker, ConnectionServer(), make_fernet()
    settings = make_settings().model_copy(
        update={
            "discord": DiscordSettings(bot_token=SecretStr("test")),
            "web": WebSettings(public_url=HttpUrl("https://app.example.com")),
        }
    )
    turns = await agent_turns(sessions, settings)

    def clock() -> datetime:
        return datetime.now(UTC)

    changes = Deps(
        sessions=sessions, client=turns.runtime.client, fernet=fernet,
        identity=McpIdentitySettings(), public_url=None, clock=clock,
    )  # fmt: skip
    upstream = UpstreamDeps(
        sessions=sessions, fernet=fernet, identity=McpIdentitySettings(), clock=clock,
        resolve=public_address, wire=httpx.MockTransport(server),
    )  # fmt: skip
    deps = CallDeps(
        upstream=upstream, settings=settings, tools=ToolsCache(),
        app_root_url="https://daimon.example.com", changes=changes,
    )  # fmt: skip
    turns.runtime = replace(turns.runtime, connections=deps)
    await turns.feature("connections", "on")
    scene = Scene(turns, server)

    async def discord(route: Any, kwargs: dict[str, Any]) -> Any:
        match (route.method, route.path):
            case (_, "/guilds/{guild_id}"):
                everyone = _everyone_role("111", _VIEW_CHANNEL | _SEND_MESSAGES)
                return {**_guild_payload(), "roles": [everyone]}
            case (_, "/guilds/{guild_id}/members/{member_id}"):
                return _member_payload()
            case (_, "/channels/{channel_id}"):
                return _text_channel_payload()
            case ("POST", "/channels/{channel_id}/messages"):
                scene.posts.append(kwargs)
            case ("PATCH", "/channels/{channel_id}/messages/{message_id}"):
                pass
            case other:
                raise AssertionError(f"unexpected route {other}")
        return _message_payload(message_id=str(9000 + len(scene.posts)))

    patch_discord_http(monkeypatch, discord)
    return scene


async def test_connecting_a_server_posts_one_card_with_the_work_that_waits(scene: Scene) -> None:
    origin = await scene.room()
    said = await scene.add(origin)
    [row] = await scene.requests()
    [post] = scene.posts
    assert URL.removeprefix("https://") in repr(
        [getattr(i, "content", "") for i in walk(post)] + [post]
    ), "the address is in view"
    for answer in ("For everyone here", "Only for me", "Cancel"):
        assert answer in repr(post), "one button for each answer"
    assert (row.kind, row.mcp_server_url, row.requested_work) == ("connect", URL, WORK)
    assert row.own_turn and row.posted_message_id == "9001" and row.connection_id is None
    assert row.target_ma_agent_id == AGENT and await scene.connections() == [], (
        "nothing is saved before the press"
    )
    assert "http" not in said, "the card is there, so no link"

    await scene.add(origin)
    first, second = await scene.requests()
    assert first.used_at is not None and second.used_at is None, "one card works at a time"


@pytest.mark.parametrize(("where", "next_step"), [("web", "by yourself"), ("dm", "write to you")])
async def test_a_chat_with_no_card_gets_a_link_to_the_same_request(
    scene: Scene, where: str, next_step: str
) -> None:
    origin = await (scene.web() if where == "web" else scene.turns.turn())
    said = await scene.add(origin)
    [row] = await scene.requests()
    page = f"https://app.example.com/w/{scene.turns.tenant.id}/integrations/mcp"
    assert f"{page}?request={row.idempotency_key}" in said and next_step in said
    assert row.token not in said, "the link carries no secret"
    assert scene.posts == [] and row.posted_message_id is None and row.own_turn
    assert await scene.connections() == []


async def test_with_no_web_app_the_person_is_told_where_to_go(scene: Scene) -> None:
    runtime = scene.turns.runtime
    scene.turns.runtime = replace(
        runtime, settings=runtime.settings.model_copy(update={"web": None})
    )
    said = await scene.add(await scene.web())
    assert "Connections in the web app" in said and "http" not in said


async def test_only_the_askers_own_turn_gets_a_card(scene: Scene) -> None:
    with pytest.raises(ToolError, match=YOUR_OWN):
        await scene.add(await scene.room(helper_of=(await scene.room()).id))
    with pytest.raises(ToolError):
        await scene.add(await scene.room(attended=False))
    ben = scene.auth(account_id=scene.turns.ben.id, platform_user_id="77")
    with pytest.raises(ToolError, match=YOUR_OWN):
        await scene.add(await scene.room(), ben)
    with pytest.raises(ToolError):
        await scene.add(await scene.room(), scene.auth(eval_item_id="item-1"))
    assert await scene.requests() == [] and scene.posts == []


@pytest.mark.parametrize(("wants", "sign_in"), [("none", "none"), ("key", "key")])
async def test_a_coding_tool_adds_it_and_never_has_to_say_which_sign_in(
    scene: Scene, wants: Wants, sign_in: str
) -> None:
    scene.server.wants = wants
    said = await scene.add(None, scene.coding_tool())
    [conn] = await scene.connections()
    assert conn.sign_in == sign_in and conn.key in said
    assert ("shared key" in said) is (wants == "key")
    assert await scene.requests() == [] and scene.posts == []


async def test_a_new_key_is_asked_for_on_the_same_card(scene: Scene) -> None:
    handle = await scene.connected("key")
    origin = await scene.room()
    await forms.set_connection_key_impl(
        scene.turns.runtime,
        scene.auth(),
        connection=handle,
        origin_context_id=str(origin.id),
        requested_work=WORK,
    )
    [row] = await scene.requests()
    [conn] = await scene.connections()
    assert (row.kind, row.connection_id, row.requested_work) == ("connect", conn.id, WORK)
    assert len(scene.posts) == 1


async def test_someone_who_does_not_manage_a_connection_gets_no_key_form(scene: Scene) -> None:
    handle = await scene.connected("key", by_ana=False)
    with pytest.raises(ToolError, match=NOT_YOURS):
        await forms.set_connection_key_impl(
            scene.turns.runtime, scene.coding_tool(), connection=handle, origin_context_id=None
        )


async def test_a_connection_with_another_sign_in_gets_no_sign_in_card(scene: Scene) -> None:
    handle = await scene.connected("key")
    with pytest.raises(ToolError, match=NO_OWN_SIGN_IN):
        await forms.sign_in_to_connection_impl(
            scene.turns.runtime,
            scene.coding_tool(),
            connection=handle,
            sign_out=False,
            origin_context_id=None,
        )
