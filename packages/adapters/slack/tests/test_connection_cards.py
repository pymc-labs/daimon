"""The one card that connects a server, on Slack: each press goes to the core as the person who
pressed, and what comes back is drawn. A key or a sign-in link reaches nobody else."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any

import httpx
import pytest
from aioresponses.core import CallbackResult
from cryptography.fernet import Fernet
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.connection_cards import (
    press_connection_card,
    press_run_card,
    retire_lapsed_sign_ins,
    run_connect_submission,
)
from daimon.adapters.slack.credential_forms import build_credential_modal
from daimon.adapters.slack.credential_requests import handle_credential_request_click
from daimon.adapters.slack.direct_messages import handle_direct_message
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.slack.workflow_cards import card_sender
from daimon.core.config import CryptoSettings, McpIdentitySettings, SlackSettings
from daimon.core.confirmation import ConfirmationPrompt
from daimon.core.connections import connect
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed
from daimon.core.connections.here import Here
from daimon.core.connections.model import NOT_YOURS, Actor, Deps, Person
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.continuity.wakes import poll_wakes_once
from daimon.core.credential_requests import (
    CredentialRequestKind,
    build_button_value,
    mint_request_token,
)
from daimon.core.defaults.mcp_merge import DAIMON_MCP_SERVER_NAME
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.posted_controls import PostedCard, card_for_request
from daimon.core.posted_controls.lifecycle import drain_card_edits
from daimon.core.posted_controls.slack_blocks import build_card_blocks
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import agent_owners
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.credential_requests import (
    create_credential_request,
    peek_credential_request,
)
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import CredentialRequestRow, FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.tool_safety import ToolCall
from daimon.testing.connect_contract import (
    CONTRACT,
    PRIVATE_CONTRACT,
    Card,
    Places,
    PrivateRooms,
    Told,
    Who,
    private_rooms,
)
from daimon.testing.connection_server import (
    KEY,
    URL,
    ConnectionServer,
    finish_sign_in,
    public_address,
    ready_turns,
)
from daimon.testing.factories import make_tenant
from daimon.testing.first_use_contract import FIRST_USE, Press, Pressed, shared_by_admin
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_fakes import deps_for
from daimon.testing.workflows import make_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    make_fake_ma_handler,
)
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import FakeSlackWebClient, shown_text
from .credential_helpers import _EPHEMERAL_URL, _VIEWS_OPEN_URL, _chat_updates

_TEAM, _CHANNEL, _CARD_TS, _THREAD = "T_CONN", "C_CONN", "1700000002.000200", "1700000001.000100"
_AGENT = "agent_01Helper"
_ROOT = "https://daimon.example.com"
_WORK = "file this bug"
_SLACK = SlackSettings(
    signing_secret=SecretStr("s"), app_token=SecretStr("xapp"), client_id="c",
    client_secret=SecretStr("s"),
)  # fmt: skip
ADMIN, OWNER, MEMBER = "U_ADMIN", "U_OWNER", "U_MEMBER"
_POST_URL = _EPHEMERAL_URL.with_path("/api/chat.postMessage")
_USERS_INFO = re.compile(r"https://slack\.com/api/users\.info.*")


def _admins_only(mock: Any) -> None:
    """users.info says ADMIN is a workspace admin and everyone else is not."""
    for key, found in list(mock._matches.items()):  # pyright: ignore[reportPrivateUsage]
        if getattr(found, "url_or_pattern", None) == _USERS_INFO:
            del mock._matches[key]  # pyright: ignore[reportPrivateUsage]

    def info(url: Any, **_: object) -> CallbackResult:
        user = url.query.get("user")
        user_fields = {"id": user, "deleted": False, "is_bot": False, "team_id": _TEAM}
        admin = {"is_admin": user == ADMIN, "is_owner": False, "is_primary_owner": False}
        return CallbackResult(payload={"ok": True, "user": {**user_fields, **admin}})

    mock.get(_USERS_INFO, callback=info, repeat=True)


@dataclass
class Scene:
    """A workspace with an admin, an agent its owner made, and a member who owns nothing."""

    runtime: SlackRuntime
    deps: CallDeps
    server: ConnectionServer
    slack: FakeSlackWebClient
    tenant_id: uuid.UUID
    accounts: dict[str, uuid.UUID]

    def click(
        self, user: str, action: dict[str, Any], *, ts: str = _CARD_TS, channel: str = _CHANNEL
    ) -> dict[str, Any]:
        return {
            "type": "block_actions",
            "team": {"id": _TEAM},
            "user": {"id": user},
            "channel": {"id": channel},
            "container": {"message_ts": ts},
            "message": {"ts": ts},
            "trigger_id": "TRIGGER_TEST",
            "actions": [action],
        }

    async def post(
        self, user: str, card: Proposed, kind: CredentialRequestKind = "connect", **more: Any
    ) -> CredentialRequestRow:
        """The row the chat tool saves with the card it posts."""
        async with self.runtime.sessionmaker.begin() as session:
            return await create_credential_request(
                session,
                token=mint_request_token(),
                kind=kind,
                tenant_id=self.tenant_id,
                agent_id=derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=_AGENT),
                account_id=self.accounts[user],
                target=card.name,
                mcp_server_url=card.url,
                connection_id=card.connection_id,
                shown=card.shown.model_dump(mode="json"),
                own_turn=True,
                requester_platform_user_id=user,
                channel_id=_CHANNEL,
                platform="slack",
                parent_channel_id=_CHANNEL,
                origin_thread_id=_THREAD,
                posted_message_id=_CARD_TS,
                expires_at=more.pop("expires_at", datetime.now(UTC) + timedelta(minutes=30)),
                idempotency_key=uuid.uuid4(),
                target_ma_agent_id=_AGENT,
                target_name="helper",
                requested_work=_WORK,
            )

    async def card(self, user: str) -> CredentialRequestRow:
        person = Person(self.tenant_id, self.accounts[user], "slack", user, _TEAM)
        found = await connect.propose(
            self.deps,
            Actor(person, admin=user == ADMIN),
            url=URL,
            name=None,
            here=Here(),
        )
        assert isinstance(found, Proposed), found
        return await self.post(user, found)

    async def press(self, user: str, row: CredentialRequestRow, choice: str | None = None) -> None:
        choice = "me" if choice is None and row.connection_id is None else choice
        action = {
            "action_id": "credential_request", "value": build_button_value(row.token, choice),
        }  # fmt: skip
        await handle_credential_request_click(self.runtime, self.click(user, action))

    async def enter(self, user: str, row: CredentialRequestRow, key: str = KEY) -> None:
        """The key form, sent."""
        await run_connect_submission(
            self.runtime, team_id=_TEAM, user_id=user, channel_id=_CHANNEL,
            message_ts=_CARD_TS, value=key,
            token=build_button_value(row.token, "me" if row.connection_id is None else None),
        )  # fmt: skip

    def private(self) -> str:
        """What the presser alone read, as every ephemeral Slack drew it."""
        posts = self.slack.mock.requests.get(("POST", _EPHEMERAL_URL), [])
        return "\n".join(shown_text(p.kwargs.get("json") or {}) for p in posts)

    def posted(self) -> list[dict[str, Any]]:
        """Every message posted where the chat reads it."""
        posts = self.slack.mock.requests.get(("POST", _POST_URL), [])
        return [post.kwargs["json"] for post in posts]

    def forms(self) -> list[Any]:
        return self.slack.mock.requests.get(("POST", _VIEWS_OPEN_URL), [])

    def card_now(self) -> str:
        return "\n".join(shown_text(update) for update in _chat_updates(self.slack))

    def clear(self) -> None:
        self.slack.mock.requests.clear()

    async def connection(self) -> store.ConnectionRow | None:
        async with self.runtime.sessionmaker() as session:
            found = await store.list_connections(session, tenant_id=self.tenant_id)
        return found[0] if found else None

    async def used(self, row: CredentialRequestRow) -> bool:
        async with self.runtime.sessionmaker() as session:
            now = await peek_credential_request(session, token=row.token)
        assert now is not None
        return now.used_at is not None

    async def goes_on(self) -> list[tuple[uuid.UUID, str | None, str | None]]:
        async with self.runtime.sessionmaker() as session:
            return await ready_turns(session)


@pytest.fixture
async def scene(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: FakeSlackWebClient,
) -> Scene:
    _admins_only(fake_slack_web_client.mock)
    sessions, server, state = committing_sessionmaker, ConnectionServer(), FakeMAState()
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    crypto = CryptoSettings(keys=(SecretStr(key),))
    settings = make_settings().model_copy(update={"crypto": crypto, "slack": _SLACK})
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        accounts = {
            user: (
                await get_or_create_platform_principal(
                    session, tenant_id=tenant.id, platform="slack", external_id=user
                )
            ).account_id
            for user in (ADMIN, OWNER, MEMBER)
        }
        await set_role(session, accounts[ADMIN], Role.ADMIN)
        for user in (OWNER, MEMBER):
            await upsert_member(
                session, tenant_id=tenant.id, platform_user_id=user, is_admin=False,
                is_guest=False, now=datetime.now(UTC),
            )  # fmt: skip
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        await agent_owners.set_owner(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT),
            owner_account_id=accounts[OWNER],
            source="created",
        )
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"), key="connections",
            value="on", set_by=None, surface="chat",
        )  # fmt: skip
        await upsert_slack_bot_token(
            session, team_id=_TEAM, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
    agent = ma_agent(id=_AGENT, name="helper", tenant_id=tenant.id).model_dump(mode="json")
    agent["metadata"]["daimon_account"] = str(accounts[OWNER])
    state.agents[_AGENT] = agent
    client = build_fake_anthropic(make_fake_ma_handler(state))

    def clock() -> datetime:
        return datetime.now(UTC)

    changes = Deps(
        sessions=sessions, client=client, fernet=fernet, identity=McpIdentitySettings(),
        public_url=None, clock=clock,
    )  # fmt: skip
    upstream = UpstreamDeps(
        sessions=sessions, fernet=fernet, identity=McpIdentitySettings(), clock=clock,
        resolve=public_address, wire=httpx.MockTransport(server),
    )  # fmt: skip
    deps = CallDeps(
        upstream=upstream, settings=settings, tools=ToolsCache(), app_root_url=_ROOT,
        changes=changes,
    )  # fmt: skip
    runtime = SlackRuntime(
        settings=settings,
        anthropic=client,
        sessionmaker=sessions,
        billing_config=None,
        http_client=httpx.AsyncClient(),
        resolver_cache=new_resolver_cache(),
        turn_deps=replace(deps_for(None, None), fernet=fernet),
        deployment_default=DeploymentDefault(),
        connections=deps,
    )
    return Scene(runtime, deps, server, fake_slack_web_client, tenant.id, accounts)


def self_links(scene: Scene) -> list[str]:
    """Every url a button in a private notice carried."""
    posts = scene.slack.mock.requests.get(("POST", _EPHEMERAL_URL), [])
    return [
        element["url"]
        for post in posts
        for block in post.kwargs["json"].get("blocks", [])
        for element in block.get("elements", [])
        if "url" in element
    ]


@dataclass
class _Chat:
    """The scene as the shared contract sees it: a thread both people read."""

    scene: Scene
    platform = "slack"

    @property
    def deps(self) -> CallDeps:
        return self.scene.deps

    @property
    def server(self) -> ConnectionServer:
        return self.scene.server

    def person(self, who: Who) -> Person:
        user = ADMIN if who == "admin" else MEMBER
        return Person(self.scene.tenant_id, self.scene.accounts[user], "slack", user, _TEAM)

    def places(self, who: Who) -> Places:
        return {
            "channel_id": _CHANNEL, "parent_channel_id": _CHANNEL, "origin_thread_id": _THREAD,
            "posted_message_id": _CARD_TS,
        }  # fmt: skip

    @staticmethod
    def _posted(row: CredentialRequestRow) -> list[dict[str, Any]]:
        return build_card_blocks(card_for_request(row, state="requested"), token=row.token)

    def sent(self) -> str:
        scene = self.scene
        return repr(scene.slack.mock) + scene.private() + scene.card_now()

    async def card(self, row: CredentialRequestRow) -> Card:
        updates = _chat_updates(self.scene.slack)
        return _drawn(updates[-1] if updates else {"blocks": self._posted(row)})

    async def lapse(self) -> None:
        await retire_lapsed_sign_ins(self.scene.runtime)

    async def press(
        self, who: Who, row: CredentialRequestRow, label: str, key: str | None = None
    ) -> Told:
        scene, user = self.scene, ADMIN if who == "admin" else MEMBER
        before, asked = len(scene.private()), len(scene.forms())
        links = set(self_links(scene))
        # The card as posted: an old copy of it on somebody's screen may be pressed too.
        [action] = [b for b in _buttons(self._posted(row)) if b["text"]["text"] == label]
        await handle_credential_request_click(
            scene.runtime, scene.click(user, action, channel=row.channel_id)
        )
        if key is not None and len(scene.forms()) > asked:
            form = scene.forms()[-1].kwargs["json"]["view"]
            await run_connect_submission(
                scene.runtime, team_id=_TEAM, user_id=user, value=key,
                **json.loads(form["private_metadata"]),
            )  # fmt: skip
        link = next((n for n in self_links(scene) if n not in links), None)
        return Told("" if link else scene.private()[before:].strip(), link)

    async def _pressed(
        self, handle: Callable[[dict[str, Any]], Awaitable[None]], *presses: Press
    ) -> Pressed:
        """The message posted last, pressed as it was posted."""
        scene = self.scene
        posted, told = scene.posted()[-1], list[str]()
        for press in presses:
            if callable(press):
                await press()
                continue
            who, label = press
            before = len(scene.private())
            [action] = [b for b in _buttons(_blocks(posted)) if b["text"]["text"] == label]
            user = ADMIN if who == "admin" else MEMBER
            await handle(scene.click(user, action, channel=posted["channel"]))
            told.append(scene.private()[before:].strip())
        await drain_card_edits(1)
        return Pressed(_drawn(posted), tuple(told), _drawn(_chat_updates(scene.slack)[-1]))

    async def ask(self, prompt: ConfirmationPrompt, *presses: tuple[Who, str]) -> Pressed:
        cards, before = self.scene.runtime.confirmations, len(self.scene.posted())
        hook = cards.hook(
            self.scene.slack.client, team_id=_TEAM, channel=_CHANNEL, thread_ts=_THREAD
        )
        waiting = asyncio.create_task(hook(prompt))
        while len(self.scene.posted()) == before:
            await asyncio.sleep(0.01)
        pressed = await self._pressed(cards.handle_click, *presses)
        return replace(pressed, result=await asyncio.wait_for(waiting, 5))

    async def run_card(self, card: PostedCard, *presses: Press) -> Pressed:
        scene = self.scene
        assert await card_sender(scene.runtime)(scene.tenant_id, MEMBER, card)
        assert scene.posted()[-1]["channel"] == MEMBER, "to the person themselves"
        return await self._pressed(partial(press_run_card, scene.runtime), *presses)


def _blocks(message: dict[str, Any]) -> list[dict[str, Any]]:
    inside = [b for part in message.get("attachments") or [] for b in part["blocks"]]
    return [*(message.get("blocks") or []), *inside]


def _drawn(message: dict[str, Any]) -> Card:
    blocks = _blocks(message)
    parts = [part for b in blocks for part in (b.get("text"), *b.get("elements", []))]
    words = [part["text"] for part in parts if part and part["type"] == "mrkdwn"]
    return Card(
        "\n".join([shown_text(message), *words]), tuple(b["text"]["text"] for b in _buttons(blocks))
    )


def _buttons(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = (block["elements"] for block in blocks if block["type"] == "actions")
    return [button for row in rows for button in row]


@pytest.mark.parametrize("rule", CONTRACT, ids=lambda rule: rule.__name__)
async def test_the_card_does_what_it_does_in_every_chat(scene: Scene, rule: Any) -> None:
    await rule(_Chat(scene))


@pytest.mark.parametrize("rule", FIRST_USE, ids=lambda rule: rule.__name__)
async def test_a_person_is_asked_once_before_a_shared_connection_is_used(
    scene: Scene, rule: Any
) -> None:
    await rule(_Chat(scene))


@dataclass
class _Private(_Chat):
    """A private chat of each person with the agent, and the app that goes on there."""

    rooms: PrivateRooms = field(kw_only=True)
    app: SlackApp = field(kw_only=True)

    @classmethod
    async def of(cls, scene: Scene) -> _Private:
        chat, whos = _Chat(scene), ("admin", "member")
        channels: dict[Who, str] = {"admin": "D_ADMIN", "member": "D_MEMBER"}
        rooms = await private_rooms(
            scene.runtime.sessionmaker, {who: chat.person(who) for who in whos},
            workspace_id=_TEAM, channels=channels,
            routes={who: f"{_TEAM}:{channel}" for who, channel in channels.items()},
        )  # fmt: skip
        turns = replace(
            rooms.turns, fernet=scene.deps.upstream.fernet, settings=scene.runtime.settings,
            public_url=f"{_ROOT}/mcp",
        )  # fmt: skip
        scene.runtime = replace(scene.runtime, anthropic=turns.anthropic, turn_deps=turns)
        return cls(scene, rooms=rooms, app=SlackApp(runtime=scene.runtime))

    def places(self, who: Who) -> Places:
        return self.rooms.places(who, _CARD_TS)

    async def poll(self) -> list[str]:
        before = len(self.scene.posted())
        await poll_wakes_once(
            self.scene.runtime.sessionmaker, platform="slack",
            open_thread=self.app._open_wake_thread, now=datetime.now(UTC),  # pyright: ignore[reportPrivateUsage]
        )  # fmt: skip
        while tasks := list(self.app._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(*tasks)
        posts = self.scene.posted()[before:]
        assert all(p["channel"] == "D_MEMBER" and not p.get("thread_ts") for p in posts), posts
        return [shown_text(post) for post in posts]


@pytest.mark.parametrize("rule", (*CONTRACT, *PRIVATE_CONTRACT), ids=lambda rule: rule.__name__)
async def test_a_private_chat_does_what_a_channel_does_and_goes_on(scene: Scene, rule: Any) -> None:
    await rule(await _Private.of(scene))


_YES = ToolCall(
    tool_use_id="tu_1", server_name=DAIMON_MCP_SERVER_NAME, tool_name="use_my_connections",
    input={"connection": "Tracker", "origin_context_id": str(uuid.uuid4())},
)  # fmt: skip
_WRITE = ToolCall(
    tool_use_id="tu_1", server_name="issues", tool_name="create_issue", input={"title": "A bug"}
)


async def _press_the_card_in_a_private_chat(
    scene: Scene, call: ToolCall, title: str, answer: int, result: str, *, late_post: bool
) -> None:
    release = scene.slack.hold_post_answers() if late_post else None
    chat = await _Private.of(scene)
    await shared_by_admin(chat)
    chat.rooms.calls.append(call)
    asking = asyncio.create_task(
        handle_direct_message(
            scene.runtime,
            {
                "type": "message",
                "channel_type": "im",
                "channel": "D_MEMBER",
                "user": MEMBER,
                "ts": "1700000005.000500",
                "text": "file it",
            },
            team_id=_TEAM,
        )  # fmt: skip
    )
    while not (cards := [p for p in scene.posted() if p.get("attachments")]):
        assert not asking.done(), f"the card came before the answer: {scene.posted()}"
        await asyncio.sleep(0.01)
    [card] = cards
    assert card["channel"] == "D_MEMBER" and not card.get("thread_ts"), "in the private chat"
    assert title in shown_text(card), shown_text(card)
    [buttons] = [b for a in card["attachments"] for b in a["blocks"] if b["type"] == "actions"]
    press = {"action_id": buttons["elements"][answer]["action_id"]}
    other = {"action_id": buttons["elements"][1 - answer]["action_id"]}
    if release is None:
        await _press_twice(scene, chat, press)
    else:  # both presses are made while Slack's answer to the post is held back
        admin, person = (
            asyncio.create_task(scene.runtime.confirmations.handle_click(click))
            for click in (
                scene.click(ADMIN, other, channel="D_MEMBER"),  # an admin pressing the other button
                scene.click(MEMBER, press, channel="D_MEMBER"),
            )
        )
        await asyncio.sleep(0.05)
        assert not (admin.done() or person.done()), "the presses wait for the card"
        release.set()
        await asyncio.wait_for(asyncio.gather(admin, person), 30)
    await asyncio.wait_for(asking, 30)
    assert chat.rooms.answers() == [result], "the person's press is the answer"


async def _press_twice(scene: Scene, chat: _Private, press: dict[str, str]) -> None:
    await scene.runtime.confirmations.handle_click(scene.click(ADMIN, press, channel="D_MEMBER"))
    assert chat.rooms.answers() == [], "nobody else answers, an admin neither"
    await scene.runtime.confirmations.handle_click(scene.click(MEMBER, press, channel="D_MEMBER"))


_CARDS = pytest.mark.parametrize(
    ("call", "title"),
    [(_YES, "Use Tracker?"), (_WRITE, "issues")],
    ids=["the first yes", "a tool that asks first"],
)


@_CARDS
@pytest.mark.parametrize(("answer", "result"), [(0, "allow"), (1, "deny")])
async def test_a_private_chat_shows_the_approval_card_to_its_person_alone(
    scene: Scene, call: ToolCall, title: str, answer: int, result: str
) -> None:
    await _press_the_card_in_a_private_chat(scene, call, title, answer, result, late_post=False)


@pytest.mark.parametrize(("answer", "result"), [(0, "allow"), (1, "deny")])
async def test_a_press_before_slack_has_answered_the_post_is_still_the_answer(
    scene: Scene, answer: int, result: str
) -> None:
    """The card shows, and is pressed, while Slack's answer to the post is still on its way."""
    await _press_the_card_in_a_private_chat(scene, _WRITE, "issues", answer, result, late_post=True)


async def test_the_buttons_of_a_card_route_to_one_handler_by_ids_of_their_own(
    scene: Scene,
) -> None:
    row = await scene.card(OWNER)
    ids = [b["action_id"] for b in _buttons(_Chat(scene)._posted(row))]
    assert len(set(ids)) == 3 and {i.partition(":")[0] for i in ids} == {"credential_request"}


async def test_the_key_form_is_the_connect_form_of_this_card(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await scene.card(OWNER)
    await scene.press(OWNER, row)
    [opened] = scene.forms()
    view = opened.kwargs["json"]["view"]
    expected = build_credential_modal(
        kind="connect", token=f"{row.token}:me", channel_id=_CHANNEL, message_ts=_CARD_TS,
        target=row.target, agent_name="helper",
        note="Only you use this key, until Example is shared.",
    )  # fmt: skip
    assert view == expected and view["callback_id"] == "credential_request__connect"


async def test_a_press_from_another_conversation_is_no_longer_valid(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await scene.card(OWNER)
    await scene.press(OWNER, row)
    scene.clear()
    await run_connect_submission(
        scene.runtime, team_id=_TEAM, user_id=OWNER, channel_id="C_ELSEWHERE",
        message_ts=_CARD_TS, token=f"{row.token}:me", value=KEY,
    )  # fmt: skip
    assert scene.private() and await scene.connection() is None and not await scene.used(row)
    await press_connection_card(
        scene.runtime, scene.slack.client, row=row, team_id=_TEAM, user_id=OWNER,
        channel_id="C_ELSEWHERE", message_ts=_CARD_TS, trigger_id="T", choice="me",
    )  # fmt: skip


async def test_a_requester_who_no_longer_manages_the_connection_is_refused(scene: Scene) -> None:
    async with scene.runtime.sessionmaker.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.tenant_id, key="docs", name="Docs", url=URL, sign_in="key",
            signed_server=None, added_by=scene.accounts[MEMBER],
        )  # fmt: skip
    row = await scene.post(MEMBER, connect.key_card(conn))
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(text("UPDATE connections SET added_by = NULL"))
    await scene.enter(MEMBER, row)
    after = await scene.connection()
    assert after is not None and after.key_ciphertext is None
    assert NOT_YOURS in scene.private() + scene.card_now()


async def test_a_later_person_signs_in_once(scene: Scene) -> None:
    scene.server.wants = "person"
    async with scene.runtime.sessionmaker.begin() as session:
        await upsert_member(
            session, tenant_id=scene.tenant_id, platform_user_id=MEMBER, is_admin=False,
            is_guest=False, now=datetime.now(UTC),
        )  # fmt: skip
        conn = await store.create_connection(
            session, tenant_id=scene.tenant_id, key="docs", name="Docs", url=URL,
            sign_in="person", signed_server=None, added_by=scene.accounts[ADMIN],
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, audience="everyone",
            requested_by=scene.accounts[ADMIN],
        )  # fmt: skip
    person = Person(scene.tenant_id, scene.accounts[MEMBER], "slack", MEMBER, _TEAM)
    card = await connect.sign_in_card(scene.deps, Actor(person, admin=False), conn, here=Here())
    assert isinstance(card, Proposed)
    row = await scene.post(MEMBER, card, card.kind)
    await scene.press(MEMBER, row)
    link = next(link for link in self_links(scene) if link.startswith(_ROOT))
    await finish_sign_in(scene.deps, link)
    assert await scene.goes_on() == [(scene.accounts[MEMBER], _THREAD, _WORK)]


async def test_a_sign_in_link_slack_would_not_take_is_told_to_the_presser(scene: Scene) -> None:
    """Only the message with the link fails; the presser is told, not left waiting."""
    mock = scene.slack.mock
    for key, found in list(mock._matches.items()):  # pyright: ignore[reportPrivateUsage]
        if str(getattr(found, "url_or_pattern", "")) == str(_EPHEMERAL_URL):
            del mock._matches[key]  # pyright: ignore[reportPrivateUsage]

    def post(_url: Any, **kwargs: Any) -> CallbackResult:
        has_link = "url" in json.dumps(kwargs.get("json") or {})
        return CallbackResult(
            payload={"ok": False, "error": "channel_not_found"} if has_link else {"ok": True}
        )

    mock.post(_EPHEMERAL_URL, callback=post, repeat=True)
    scene.server.wants = "person"
    await scene.press(MEMBER, await scene.card(MEMBER))
    assert connect.LINK_NOT_SENT in scene.private()


async def test_a_card_that_ran_out_is_marked_and_never_opens_the_form(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await scene.card(OWNER)
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(
            text("UPDATE credential_requests SET expires_at = now() - interval '1 minute'")
        )
    await scene.press(OWNER, row)
    assert not scene.forms() and scene.private() and scene.card_now()
