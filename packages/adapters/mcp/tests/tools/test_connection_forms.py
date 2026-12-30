"""The chat tools that ask a person to connect a server, enter its key or sign in: one card in a
chat, a link where a chat shows no card, and nobody is offered one they could not use. The rules
are the core's; the presses are tested in the Discord adapter."""

from __future__ import annotations

import asyncio
import re
import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import discord
import httpx
import pytest
import yarl
from aioresponses import aioresponses
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools import connection_forms as forms
from daimon.adapters.mcp.tools.teams._client import TeamsBotClient
from daimon.core.config import DiscordSettings, HubSettings, McpIdentitySettings, WebSettings
from daimon.core.connections.agent_use import IN_AN_APP, NO_CARD, YOUR_OWN
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import NO_KEY
from daimon.core.connections.model import NOT_YOURS, Deps
from daimon.core.connections.sign_in import NO_OWN_SIGN_IN, SIGN_IN_NOT_SET_UP
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.stores import connections as store
from daimon.core.stores.domain import CredentialRequestRow, TurnOriginRow
from daimon.core.stores.session_settle_state import SessionProvenance, record_agent_chat_driver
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
from daimon.testing.sim.teams import BotFrameworkAPI, roster_member
from fastmcp.exceptions import ToolError
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_turns import AGENT, DM, GRANT, Turns, agent_turns
from .conftest import patch_discord_http
from .test_credential_requests import (
    _SEND_MESSAGES,
    _SLACK_TEAM_ID,
    _SLACK_USER_ID,
    _VIEW_CHANNEL,
    _everyone_role,
    _guild_payload,
    _member_payload,
    _message_payload,
    _register_slack_post_defaults,
    _seed_slack_bot_token,
    _text_channel_payload,
)

WORK = "file this bug"


@dataclass
class Scene:
    """Ana's workspace with one agent, a server that is not connected yet, and what Discord got."""

    turns: Turns
    server: ConnectionServer
    posts: list[dict[str, Any]] = field(default_factory=list)
    # Whose private chat with the bot Discord channel 333 is, and whether it takes messages.
    private: str = "1000"
    open: bool = True

    def auth(self, **fields: Any) -> AuthIdentity:
        return self.turns.auth(**({"external_id": "111", "platform_user_id": "1000"} | fields))

    def coding_tool(self) -> AuthIdentity:
        return self.auth(chat_agent_id=None, chat_session_id=None)

    def coding_tools_sign_in(self) -> None:
        """This Daimon has the sign-in that coding tools use."""
        hub = HubSettings(
            public_url=HttpUrl("https://daimon.example.com"),
            discord_client_id="id",
            discord_client_secret=SecretStr("secret"),
        )
        deps = self.turns.runtime.connections
        assert deps is not None
        settings = deps.settings.model_copy(update={"hub": hub})
        self.turns.runtime = replace(
            self.turns.runtime, connections=replace(deps, settings=settings)
        )

    async def room(self, **fields: Any) -> TurnOriginRow:
        """A turn in a channel, by default one Ana's own message began."""
        place = {"parent_channel_id": "222", "thread_id": "222", "platform_channel_id": "222"}
        return await self.turns.turn(dm=False, **(place | fields))

    async def web(self) -> TurnOriginRow:
        return await self.turns.turn(
            platform="web", parent_channel_id="web", thread_id="w1", platform_channel_id=None
        )

    def link(self, row: CredentialRequestRow) -> str:
        page = f"https://app.example.com/w/{self.turns.tenant.id}/integrations/connections"
        return f"{page}?request={row.idempotency_key}"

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
                requested_by=by,
            )  # fmt: skip
        return conn.key

    async def requests(self) -> list[CredentialRequestRow]:
        async with self.turns.runtime.session_factory() as session:
            return await request_cards(session)

    async def connections(self) -> list[store.ConnectionRow]:
        async with self.turns.runtime.session_factory() as session:
            return await store.list_connections(session, tenant_id=self.turns.tenant.id)


async def _scene(sessions: async_sessionmaker[AsyncSession], platform: str = "discord") -> Scene:
    server, fernet = ConnectionServer(), make_fernet()
    settings = make_settings().model_copy(
        update={
            "discord": DiscordSettings(bot_token=SecretStr("test")),
            "web": WebSettings(public_url=HttpUrl("https://app.example.com")),
        }
    )
    turns = await agent_turns(sessions, settings, platform)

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
    return Scene(turns, server)


@pytest.fixture
async def scene(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> Scene:
    scene = await _scene(committing_sessionmaker)

    async def answer(route: Any, kwargs: dict[str, Any]) -> Any:
        match (route.method, route.path):
            case (_, "/guilds/{guild_id}"):
                everyone = _everyone_role("111", _VIEW_CHANNEL | _SEND_MESSAGES)
                return {**_guild_payload(), "roles": [everyone]}
            case (_, "/guilds/{guild_id}/members/{member_id}"):
                return _member_payload()
            case (_, "/channels/{channel_id}") if route.channel_id == 333:
                person = {**_message_payload(message_id="1")["author"], "id": scene.private}
                return {"id": "333", "type": 1, "last_message_id": None, "recipients": [person]}
            case ("POST", "/channels/{channel_id}/messages") if not scene.open:
                raise discord.Forbidden(
                    MagicMock(status=403, reason="Forbidden"),
                    {"message": "Cannot send messages to this user", "code": 50007},
                )
            case (_, "/channels/{channel_id}"):
                return _text_channel_payload()
            case ("POST", "/channels/{channel_id}/messages"):
                scene.posts.append(kwargs)
            case ("PATCH", "/channels/{channel_id}/messages/{message_id}"):
                pass
            case other:
                raise AssertionError(f"unexpected route {other}")
        return _message_payload(message_id=str(9000 + len(scene.posts)))

    patch_discord_http(monkeypatch, answer)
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


async def _link_only(scene: Scene, origin: TurnOriginRow, next_step: str) -> None:
    said = await scene.add(origin)
    [row] = await scene.requests()
    assert scene.link(row) in said and next_step in said, said
    assert row.token not in said, "the link carries no secret"
    assert scene.posts == [] and row.posted_message_id is None and row.own_turn
    assert await scene.connections() == [], "nothing is saved before the press"


async def test_the_web_chat_gets_a_link_to_the_same_request(scene: Scene) -> None:
    await _link_only(scene, await scene.web(), "by yourself")


@pytest.mark.parametrize("theirs", [True, False], ids=["the asker's", "somebody else's"])
async def test_a_teams_private_chat_gets_the_card_when_it_is_the_askers(
    committing_sessionmaker: async_sessionmaker[AsyncSession], theirs: bool
) -> None:
    scene, person = await _scene(committing_sessionmaker, "teams"), str(uuid.uuid4())
    teams, chat = BotFrameworkAPI(tenant="entra"), "a:their-chat"
    teams.rosters[chat] = [roster_member(person if theirs else str(uuid.uuid4()))]

    async def route(request: httpx.Request) -> httpx.Response:
        if request.url.host == "login.microsoftonline.com":
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        return await teams.handle(request)

    client = TeamsBotClient(
        httpx.AsyncClient(transport=httpx.MockTransport(route)),
        client_id="app", client_secret="secret", tenant_id="entra",
    )  # fmt: skip
    scene.turns.runtime = replace(scene.turns.runtime, teams_client=client)
    origin = await scene.turns.turn(parent_channel_id=chat, thread_id=chat)
    said = await scene.add(origin, scene.auth(external_id="entra", platform_user_id=person))
    [row] = await scene.requests()
    assert (scene.link(row) in said) is not theirs, said
    assert theirs or "by yourself" in said, "the link goes on by itself too"
    assert (row.posted_message_id is not None) is theirs and row.channel_id == chat
    assert len(teams.activities) == theirs, "somebody else's chat gets no card"


async def test_a_private_chat_gets_the_card(scene: Scene) -> None:
    said = await scene.add(await scene.turns.turn(parent_channel_id="333"))
    [row], [post] = await scene.requests(), scene.posts
    assert (row.channel_id, row.origin_thread_id, row.posted_message_id) == ("333", DM, "9001")
    assert "Only for me" in repr(post) and "http" not in said, "the card is there, so no link"
    for words in ("Server: test-guild", "For everyone in test-guild"):
        assert words in repr(post), "nobody else is here, and its person may be in several"
    assert "<@" not in repr(post), "its one reader is not named"


@pytest.mark.parametrize(
    ("whose", "takes"), [("1000", False), ("77", True)], ids=["it is closed", "somebody else's"]
)
async def test_a_private_chat_that_takes_no_card_gets_the_link_and_still_goes_on(
    scene: Scene, whose: str, takes: bool
) -> None:
    scene.private, scene.open = whose, takes
    said = await scene.add(await scene.turns.turn(parent_channel_id="333"))
    [row] = await scene.requests()
    assert scene.posts == [] and row.posted_message_id is None, "nobody else sees a card"
    assert scene.link(row) in said and "by yourself" in said, said


@pytest.mark.parametrize("theirs", [True, False], ids=["the asker's", "somebody else's"])
async def test_a_slack_private_chat_gets_the_card_when_it_is_the_askers(
    committing_sessionmaker: async_sessionmaker[AsyncSession], theirs: bool
) -> None:
    scene = await _scene(committing_sessionmaker, "slack")
    fernet = await _seed_slack_bot_token(committing_sessionmaker)
    scene.turns.runtime = replace(scene.turns.runtime, fernet=fernet)
    auth = scene.auth(external_id=_SLACK_TEAM_ID, platform_user_id=_SLACK_USER_ID)
    chat = {"id": "D1", "is_im": True, "user": _SLACK_USER_ID if theirs else "U_OTHER"}
    with aioresponses() as slack:
        info = re.compile(r"https://slack\.com/api/conversations\.info.*")
        for send in (slack.get, slack.post):
            send(info, payload={"ok": True, "channel": chat}, repeat=True)
        _register_slack_post_defaults(slack, channel_id="D1")
        said = await scene.add(await scene.turns.turn(), auth)
        sent = slack.requests.get(("POST", yarl.URL("https://slack.com/api/chat.postMessage")), [])
    [row] = await scene.requests()
    assert (scene.link(row) in said) is not theirs and len(sent) == theirs, said
    if theirs:
        assert row.channel_id == "D1" and row.posted_message_id == "1700000009.000900"
        assert sent[0].kwargs["json"].get("thread_ts") is None, "at the top of the chat"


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


@pytest.mark.parametrize(
    ("wants", "next_step"),
    [
        ("none", "what_can_i_use lists its tools."),
        ("key", "shared key"),
        ("person", "once the person has signed in: what_can_i_use has their link."),
    ],
)
async def test_a_coding_tool_adds_it_and_never_has_to_say_which_sign_in(
    scene: Scene, wants: Wants, next_step: str
) -> None:
    """It hears what comes next, and the same when it asks for a server its person has."""
    scene.server.wants = wants
    said = await scene.add(None, scene.coding_tool())
    [conn] = await scene.connections()
    assert conn.sign_in == wants and said.startswith(f"{conn.name} is added. ")
    with pytest.raises(ToolError) as again:
        await scene.add(None, scene.coding_tool())
    assert f"already: {conn.name}. " in str(again.value) and await scene.connections() == [conn]
    page = f"https://app.example.com/w/{scene.turns.tenant.id}/integrations/connections"
    for heard in (said, str(again.value)):
        assert next_step in heard
        assert ("shared key" in heard) is (wants == "key")
        panel = page in heard and str(conn.id) in heard
        assert panel is (wants == "key"), "the panel that asks for it"
    assert await scene.requests() == [] and scene.posts == []


async def test_a_call_a_coding_tool_sends_twice_at_once_adds_one_connection(scene: Scene) -> None:
    both = asyncio.Barrier(2)

    async def together(request: httpx.Request) -> httpx.Response:
        """The server answers neither call before both have asked it."""
        async with asyncio.timeout(10):
            await both.wait()
        return scene.server(request)

    deps = scene.turns.runtime.connections
    assert deps is not None
    upstream = replace(deps.upstream, wire=httpx.MockTransport(together))
    scene.turns.runtime = replace(scene.turns.runtime, connections=replace(deps, upstream=upstream))
    said = await asyncio.gather(*(scene.add(None, scene.coding_tool()) for _ in range(2)))
    [conn] = await scene.connections()
    assert said[0] == said[1] and said[0].startswith(f"{conn.name} is added. ")


async def test_a_coding_tool_adds_no_server_whose_sign_in_this_daimon_cannot_offer(
    scene: Scene,
) -> None:
    scene.server.wants = "person"
    deps = scene.turns.runtime.connections
    assert deps is not None
    scene.turns.runtime = replace(scene.turns.runtime, connections=replace(deps, app_root_url=None))
    with pytest.raises(ToolError, match=re.escape(SIGN_IN_NOT_SET_UP)):
        await scene.add(None, scene.coding_tool())
    assert await scene.connections() == []


async def test_a_coding_tool_is_never_told_to_enter_a_key_its_person_does_not_manage(
    scene: Scene,
) -> None:
    await scene.connected("key", by_ana=False)
    with pytest.raises(ToolError, match=re.escape(NO_KEY)):
        await scene.add(None, scene.coding_tool())


@pytest.mark.parametrize("signs_in", [True, False])
async def test_an_agent_asked_from_a_coding_tool_says_what_that_tool_can_do_itself(
    scene: Scene, signs_in: bool
) -> None:
    """No card reaches the person there, and sending the same message again changes nothing."""
    if signs_in:
        scene.coding_tools_sign_in()
    async with scene.turns.runtime.session_factory.begin() as session:
        await record_agent_chat_driver(
            session, managed_session_id="sesn_1", signed_in=True, send=True,
            new_session=True, provenance=SessionProvenance(GRANT, None, scene.turns.ana.id),
        )  # fmt: skip
    with pytest.raises(ToolError, match=re.escape(IN_AN_APP if signs_in else NO_CARD)):
        await scene.add(None)
    assert await scene.connections() == [] and await scene.requests() == []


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
