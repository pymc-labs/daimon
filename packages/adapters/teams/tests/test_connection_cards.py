"""The one card that connects a server, on Teams, through the real service: each press goes to
the core as the person who pressed, Teams is answered within its five seconds, and a key or a
sign-in link reaches nobody else."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, cast

import httpx
import pytest
import structlog
from cryptography.fernet import Fernet
from daimon.adapters.teams.connection_cards import BUSY, WORKING
from daimon.adapters.teams.http_service import TeamsHttpService
from daimon.core.config import CryptoSettings, McpIdentitySettings
from daimon.core.connections import connect, requests
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Actor, Deps, Person
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.continuity.wakes import poll_wakes_once
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.github_credentials import build_multifernet, decrypt_token
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.posted_controls import WRONG_REQUESTER_MESSAGE, card_for_request
from daimon.core.posted_controls.teams_card import CREDENTIAL_DIALOG, build_adaptive_card
from daimon.core.stores import agent_owners, connection_moves
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.credential_requests import peek_credential_request
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import CredentialRequestRow, FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.teams_installations import record_teams_installation
from daimon.core.tool_safety import ToolCall
from daimon.testing.connect_contract import (
    AGENT,
    CONTRACT,
    EVERYONE,
    ME,
    PERSONAL_CONTRACT,
    Card,
    Places,
    PrivateRooms,
    Told,
    Who,
    asked,
    private_turns,
)
from daimon.testing.connection_server import (
    KEY,
    ConnectionServer,
    finish_sign_in,
    public_address,
    ready_turns,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_connections import moved_row
from daimon.testing.sim.teams import answered_in_time
from daimon.testing.workflows import make_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    make_fake_ma_handler,
)
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    ADMIN_TEAM,
    CHANNEL_ID,
    DIRECT_CHAT_ID,
    ENTRA_TENANT_ID,
    THREAD_ID,
    TeamsApiFake,
    assert_teams_accepts,
    build_teams_runtime,
    make_invoke,
    make_message_activity,
    post_activity,
    running_service,
    settle,
    teams_settings,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
ADMIN, MEMBER = str(uuid.UUID(int=20)), str(uuid.UUID(int=21))
_ROOT = "https://daimon.example.com"
_CARD_ID = "m-7"  # the message `make_invoke` presses on


@dataclass
class _Wire(httpx.AsyncBaseTransport):
    """The way to the server. It holds every request while `slow`."""

    server: ConnectionServer
    slow: bool = False
    open: asyncio.Event = field(default_factory=asyncio.Event)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self.slow:
            await self.open.wait()
        await request.aread()
        return self.server(request)


@dataclass
class Scene:
    """An organisation with an admin and a member, in a channel thread both read. It is one
    chat of the shared contract."""

    service: TeamsHttpService
    deps: CallDeps
    wire: _Wire
    teams: TeamsApiFake
    accounts: dict[str, uuid.UUID]
    platform = "teams"

    @property
    def server(self) -> ConnectionServer:
        return self.wire.server

    def person(self, who: Who) -> Person:
        return _person(who, self.accounts)

    def places(self, who: Who = "member") -> Places:
        return {
            "channel_id": THREAD_ID, "parent_channel_id": CHANNEL_ID,
            "origin_thread_id": THREAD_ID, "posted_message_id": _CARD_ID,
        }  # fmt: skip

    @staticmethod
    def posted(row: CredentialRequestRow) -> dict[str, Any]:
        return build_adaptive_card(card_for_request(row, state="requested"), token=row.token)

    def edits(self) -> list[dict[str, Any]]:
        """Each new drawing of the card."""
        puts = [r for r in self.teams.activity_requests if r.method == "PUT"]
        for request in puts:
            assert_teams_accepts(request)
            assert request.url.endswith(f"/activities/{_CARD_ID}"), "the pressed card itself"
        return [_card_of(request.body) for request in puts]

    async def card(self, row: CredentialRequestRow) -> Card:
        drawn = [self.posted(row), *self.edits()][-1]
        return Card("\n".join(_words(drawn)), tuple(a["title"] for a in _actions(drawn)))

    async def send(self, name: str, value: dict[str, object], who: Who, chat: str) -> Any:
        user = ADMIN if who == "admin" else MEMBER
        kind = "channel" if chat.startswith("19:") else "personal"
        invoke = make_invoke(name, value, user=user, chat=chat, kind=kind)
        return await answered_in_time(post_activity(self.service, invoke))

    async def click(
        self, who: Who, row: CredentialRequestRow, label: str, *, chat: str | None = None
    ) -> Any:
        """Teams' answer to a press on the card as posted: an old copy may be pressed too."""
        [action] = [a for a in _actions(self.posted(row)) if a["title"] == label]
        chat = chat or row.channel_id
        if action["type"] == "Action.Execute":
            value: dict[str, object] = {"action": action, "trigger": "manual"}
            return await self.send("adaptiveCard/action", value, who, chat)
        return await self.send("task/fetch", {"data": action["data"]}, who, chat)

    async def enter(
        self, who: Who, form: dict[str, Any], key: str, *, chat: str = THREAD_ID
    ) -> Any:
        """The key form, sent as Teams sends it: the button's data and the typed field."""
        [save] = _actions(_dialog(form))
        return await self.send("task/submit", {"data": save["data"] | {"secret": key}}, who, chat)

    async def press(
        self, who: Who, row: CredentialRequestRow, label: str, key: str | None = None
    ) -> Told:
        before = len(self.told_alone())
        answer = await self.click(who, row, label)
        if key is not None and _asks(answer):
            answer = await self.enter(who, answer, key, chat=row.channel_id)
        await settle(self.service.turns)
        after = self.told_alone()[before:]
        told = [_told(answer), *(_link_or_words(_card_of(r.body)) for r in after)]
        link = next((t.link for t in told if t.link), None)
        return Told("" if link else "\n".join(t.words for t in told if t.words), link)

    def told_alone(self) -> list[Any]:
        """Each message only the presser reads."""
        return self.teams.private_requests

    async def used(self, row: CredentialRequestRow) -> bool:
        async with self.deps.upstream.sessions() as session:
            now = await peek_credential_request(session, token=row.token)
        assert now is not None
        return now.used_at is not None

    async def connections(self) -> list[store.ConnectionRow]:
        async with self.deps.upstream.sessions() as session:
            return await store.list_connections(session, tenant_id=TENANT)

    async def round(self) -> None:
        """One round of the cards this process sends and of the presses it finishes."""
        once = self.service.turns._run_cards  # pyright: ignore[reportPrivateUsage]
        assert once is not None
        await once()


@dataclass
class _Private(Scene):
    """A 1:1 chat of each person with the agent, and the app that goes on there."""

    rooms: PrivateRooms = field(kw_only=True)

    def places(self, who: Who = "member") -> Places:
        chat = DIRECT_CHAT_ID if who == "member" else "a:admins-chat"
        return {
            "channel_id": chat, "parent_channel_id": chat,
            "origin_thread_id": chat, "posted_message_id": _CARD_ID,
        }  # fmt: skip

    def told_alone(self) -> list[Any]:
        assert not self.teams.private_requests, "a 1:1 chat needs no message for one reader"
        return [r for r in self.teams.activity_requests if r.method == "POST"]

    async def poll(self) -> list[str]:
        turns, before = self.service.turns, len(self.teams.activity_requests)
        await poll_wakes_once(
            self.deps.upstream.sessions,
            platform="teams",
            open_thread=turns._open_wake_thread,
            now=datetime.now(UTC),  # pyright: ignore[reportPrivateUsage]
        )
        await settle(turns)
        sent = self.teams.activity_requests[before:]
        assert all(f"/{DIRECT_CHAT_ID}/" in r.url for r in sent), "in the person's own chat"
        return [str(r.body["text"]) for r in sent if r.body.get("text")]


def _card_of(body: dict[str, object]) -> dict[str, Any]:
    [attachment] = cast("list[dict[str, Any]]", body["attachments"])
    return attachment["content"]


def _dialog(answer: Any) -> dict[str, Any]:
    return answer["task"]["value"]["card"]["content"]


def _words(node: Any) -> list[str]:
    if isinstance(node, list):
        return [word for child in cast("list[Any]", node) for word in _words(child)]
    if not isinstance(node, dict):
        return []
    fields = cast("dict[str, Any]", node)
    own = [fields["text"]] if isinstance(fields.get("text"), str) else []
    return own + [w for key in ("body", "items", "columns") for w in _words(fields.get(key))]


def _actions(node: Any) -> list[dict[str, Any]]:
    """Every button of a card, in order."""
    if isinstance(node, list):
        return [action for child in cast("list[Any]", node) for action in _actions(child)]
    if not isinstance(node, dict):
        return []
    fields = cast("dict[str, Any]", node)
    own = cast("list[dict[str, Any]]", fields.get("actions") or [])
    return [a for key in ("body", "items", "columns") for a in _actions(fields.get(key))] + own


def _asks(answer: Any) -> bool:
    """Whether a press was answered by a form."""
    return answer.get("task", {}).get("type") == "continue" and "secret" in json.dumps(answer)


def _link_or_words(card: dict[str, Any]) -> Told:
    links = [a["url"] for a in _actions(card) if a["type"] == "Action.OpenUrl"]
    return Told(link=links[0]) if links else Told("\n".join(_words(card)))


def _told(answer: Any) -> Told:
    """What an answer to a press says to the presser: a toast, a dialog, or nothing yet."""
    if answer is None or answer == {}:
        return Told()
    if "task" not in answer:
        words = answer["value"] if isinstance(answer.get("value"), str) else ""
        return Told("" if words == WORKING else words)
    task = answer["task"]
    if task is None:
        return Told()
    if task["type"] == "message":
        return Told(task["value"])
    return _link_or_words(_dialog(answer))


def _person(who: Who, accounts: dict[str, uuid.UUID]) -> Person:
    user = ADMIN if who == "admin" else MEMBER
    return Person(TENANT, accounts[user], "teams", user, ENTRA_TENANT_ID)


@asynccontextmanager
async def _scene(
    sessions: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake, *, private: bool
) -> AsyncIterator[Scene]:
    wire, state = _Wire(ConnectionServer()), FakeMAState()
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    teams = teams_settings().model_copy(update={"admin_team_id": ADMIN_TEAM})
    settings = make_settings().model_copy(
        update={"crypto": CryptoSettings(keys=(SecretStr(key),)), "teams": teams}
    )
    await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)
    async with sessions.begin() as session:
        accounts = {
            user: (
                await get_or_create_platform_principal(
                    session, tenant_id=TENANT, platform="teams", external_id=user
                )
            ).account_id
            for user in (ADMIN, MEMBER)
        }
        await set_role(session, accounts[ADMIN], Role.ADMIN)
        await set_dm_enabled(session, tenant_id=TENANT, enabled=True)
        await agent_owners.set_owner(
            session,
            tenant_id=TENANT,
            agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=AGENT),
            owner_account_id=accounts[MEMBER],
            source="created",
        )
        await set_feature_value(
            session,
            tenant_id=TENANT,
            target=FeatureTarget("workspace"),
            key="connections",
            value="on",
            set_by=None,
            surface="chat",
        )
        await record_teams_installation(
            session, tenant_id=TENANT, team_id="19:team@thread.tacv2", group_id="g-1", name="Sim"
        )
    agent = ma_agent(id=AGENT, name="helper", tenant_id=TENANT).model_dump(mode="json")
    agent["metadata"]["daimon_account"] = str(accounts[MEMBER])
    state.agents[AGENT] = agent
    client = build_fake_anthropic(make_fake_ma_handler(state))

    def clock() -> datetime:
        return datetime.now(UTC)

    changes = Deps(
        sessions=sessions, client=client, fernet=fernet, identity=McpIdentitySettings(),
        public_url=None, clock=clock,
    )  # fmt: skip
    upstream = UpstreamDeps(
        sessions=sessions, fernet=fernet, identity=McpIdentitySettings(), clock=clock,
        resolve=public_address, wire=wire,
    )  # fmt: skip
    deps = CallDeps(
        upstream=upstream, settings=settings, tools=ToolsCache(), app_root_url=_ROOT,
        changes=changes,
    )  # fmt: skip
    base = build_teams_runtime(sessions, anthropic=client, admins=(ADMIN,))
    runtime = replace(
        base, settings=settings, connections=deps, turn_deps=replace(base.turn_deps, fernet=fernet)
    )
    rooms = None
    if private:
        whos: tuple[Who, ...] = ("admin", "member")
        rooms = await private_turns(sessions, {who: _person(who, accounts) for who in whos})
        turns = replace(rooms.turns, fernet=fernet, settings=settings, public_url=f"{_ROOT}/mcp")
        runtime = replace(runtime, anthropic=turns.anthropic, turn_deps=turns)
    async with running_service(runtime, teams_api_fake) as service:
        found = (service, deps, wire, teams_api_fake, accounts)
        yield Scene(*found) if rooms is None else _Private(*found, rooms=rooms)
        wire.open.set()
        await settle(service.turns)


@pytest.fixture
async def scene(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> AsyncIterator[Scene]:
    async with _scene(service_session_factory, teams_api_fake, private=False) as found:
        yield found


@pytest.fixture
async def private(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> AsyncIterator[_Private]:
    async with _scene(service_session_factory, teams_api_fake, private=True) as found:
        assert isinstance(found, _Private)
        yield found


@pytest.mark.parametrize("rule", CONTRACT, ids=lambda rule: rule.__name__)
async def test_the_card_does_what_it_does_in_every_chat(scene: Scene, rule: Any) -> None:
    await rule(scene)


@pytest.mark.parametrize("rule", (*CONTRACT, *PERSONAL_CONTRACT), ids=lambda rule: rule.__name__)
async def test_a_private_chat_does_what_a_channel_does_and_goes_on(
    private: _Private, rule: Any
) -> None:
    await rule(private)


@pytest.mark.parametrize(("answer", "result"), [(0, "allow"), (1, "deny")])
async def test_a_private_chat_shows_the_approval_card_to_its_person_alone(
    private: _Private, answer: int, result: str
) -> None:
    title = "A bug"
    private.rooms.calls.append(
        ToolCall(
            tool_use_id="tu_1",
            server_name="issues",
            tool_name="create_issue",
            input={"title": title},
        )
    )
    message = make_message_activity(
        text="file it", aad_object_id=MEMBER, conversation_id=DIRECT_CHAT_ID
    )
    await post_activity(private.service, message)
    async with asyncio.timeout(10):
        while not (cards := [r for r in private.told_alone() if "Approve" in repr(r.body)]):
            await asyncio.sleep(0.01)
    [card] = cards
    assert_teams_accepts(card)
    assert f"/{DIRECT_CHAT_ID}/" in card.url and title in repr(card.body), "in the private chat"
    press: dict[str, object] = {
        "action": _actions(_card_of(card.body))[answer],
        "trigger": "manual",
    }
    await private.send("adaptiveCard/action", press, "admin", DIRECT_CHAT_ID)
    assert private.rooms.answers() == [], "nobody else answers, an admin neither"
    await private.send("adaptiveCard/action", press, "member", DIRECT_CHAT_ID)
    await settle(private.service.turns)
    assert private.rooms.answers() == [result], "the person's press is the answer"


async def test_a_slow_server_is_waited_for_after_teams_was_answered(scene: Scene) -> None:
    row = await asked(scene, "member")
    scene.wire.slow = True
    answer = await scene.click("member", row, ME)
    again = await scene.click("member", row, ME)
    assert (answer["value"], again["value"]) == (WORKING, BUSY), "Teams sends a late press again"
    assert not scene.edits() and not await scene.used(row), "the card says nothing untrue meanwhile"
    scene.wire.open.set()
    await settle(scene.service.turns)
    assert "Tracker is connected for you." in (await scene.card(row)).words
    assert [conn.name for conn in await scene.connections()] == ["Tracker"], "and once"


async def test_a_key_checked_slowly_is_answered_for_after(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await asked(scene, "member")
    for key in ("sk-wrong", KEY):
        scene.wire.slow = True
        scene.wire.open.clear()
        form = await scene.click("member", row, ME)
        assert (await scene.enter("member", form, key))["task"]["value"] == WORKING
        scene.wire.open.set()
        await settle(scene.service.turns)
        [refused] = scene.teams.private_requests
        assert_teams_accepts(refused)
        to = cast("dict[str, Any]", refused.body["recipient"])
        assert to["aadObjectId"] == MEMBER, "a refused key is said to the presser alone"
        assert await scene.used(row) == (key == KEY)
    assert "Tracker is connected for you." in (await scene.card(row)).words


async def test_a_press_whose_process_died_is_answered_by_the_next_round(scene: Scene) -> None:
    row = await asked(scene, "member")
    assert await connect.hold(scene.deps, row, "me"), "the press was kept before Teams was answered"
    await scene.round()
    assert not await scene.used(row), "the process that took it may still be at it"
    async with scene.deps.upstream.sessions.begin() as session:
        await session.execute(
            text(
                "UPDATE credential_requests SET shown = jsonb_set(shown, '{pressed_at}',"
                " to_jsonb(now() - interval '2 minutes'))"
            )
        )
    await scene.round()
    await scene.round()
    assert "Tracker is connected for you." in (await scene.card(row)).words
    async with scene.deps.upstream.sessions() as session:
        assert len(await ready_turns(session)) == 1, "the agent goes on once"


async def test_a_press_that_failed_says_so_and_can_be_made_again(scene: Scene) -> None:
    row = await asked(scene, "member")
    scene.server.answer = RuntimeError("the library broke")
    assert (await scene.press("member", row, ME)).words
    assert [conn.name for conn in await scene.connections()] == []
    scene.server.answer = None
    assert await scene.press("member", row, ME) == Told()
    assert await scene.used(row)


async def test_a_key_is_stored_for_the_connection_and_shown_nowhere(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await asked(scene, "member")
    with structlog.testing.capture_logs() as logs:
        form = await scene.click("member", row, ME)
        wrong = await scene.enter("member", form, "sk-wrong-and-secret")
        assert _asks(wrong), "a refused key is typed again"
        done = await scene.enter("member", wrong, KEY)
        await settle(scene.service.turns)
    [conn] = await scene.connections()
    fernet = scene.deps.upstream.fernet
    assert conn.key_ciphertext is not None and fernet is not None
    assert decrypt_token(fernet, conn.key_ciphertext) == KEY and await scene.used(row)
    everything = repr(logs) + repr([wrong, done]) + repr(scene.teams.requests)
    assert KEY not in everything and "sk-wrong-and-secret" not in everything


async def test_the_key_form_is_the_dialog_of_this_card(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await asked(scene, "member")
    form = await scene.click("member", row, EVERYONE)
    assert form["task"]["value"]["title"] == "Shared key"
    [box] = [e for e in _dialog(form)["body"] if e["type"] == "Input.Text"]
    assert (box["label"], box["style"]) == ("Key", "Password") and "value" not in box
    data = [a["data"]["dialog_id"] for a in _actions(scene.posted(row)) if "dialog_id" in a["data"]]
    assert set(data) == {CREDENTIAL_DIALOG}


async def test_someone_elses_key_changes_nothing(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await asked(scene, "member")
    assert WRONG_REQUESTER_MESSAGE in (await scene.press("admin", row, EVERYONE)).words
    form = await scene.click("member", row, EVERYONE)
    assert _told(await scene.enter("admin", form, KEY)).words
    assert not await scene.connections() and not await scene.used(row), "the card still works"
    assert not scene.edits()


async def test_a_press_from_another_conversation_is_no_longer_valid(scene: Scene) -> None:
    row = await asked(scene, "member")
    elsewhere = "19:elsewhere@thread.tacv2;messageid=1700000000002"
    assert _told(await scene.click("member", row, ME, chat=elsewhere)).words
    await settle(scene.service.turns)
    assert not await scene.connections() and not await scene.used(row)


async def test_a_request_card_is_decided_by_an_admin_alone(scene: Scene) -> None:
    row = await asked(scene, "member")
    await scene.press("member", row, ME)
    [conn] = await scene.connections()
    member = Actor(scene.person("member"), admin=False)
    await requests.share(scene.deps.changes, member, conn.id, audience="everyone")
    before = len(scene.teams.activity_requests)
    await scene.round()
    [sent] = scene.teams.activity_requests[before:]
    assert DIRECT_CHAT_ID in sent.url, "to the admin's own chat"
    assert_teams_accepts(sent)
    buttons = {a["title"]: a for a in _actions(_card_of(sent.body)) if "verb" in a}

    async def decide(who: Who, title: str) -> Any:
        value: dict[str, object] = {"action": buttons[title], "trigger": "manual"}
        user = ADMIN if who == "admin" else MEMBER
        invoke = make_invoke("adaptiveCard/action", value, user=user, chat=DIRECT_CHAT_ID)
        return await answered_in_time(post_activity(scene.service, invoke))

    approve, *_, decline = buttons
    assert "Only an admin" in (await decide("member", decline))["value"]
    decided = await decide("admin", decline)
    assert decided["type"].endswith("card.adaptive"), "the decided card replaces the pressed one"
    assert "already decided" in (await decide("admin", approve))["value"]
    async with scene.deps.upstream.sessions() as session:
        assert await queue.list_open(session, tenant_id=TENANT) == []


async def test_an_admin_is_told_what_moved_and_picks_who_may_use_it(scene: Scene) -> None:
    await scene.press("member", await asked(scene, "member"), ME)
    [conn] = await scene.connections()
    member = Actor(scene.person("member"), admin=False)
    await requests.share(scene.deps.changes, member, conn.id, audience="everyone")
    note = moved_row(tenant_id=TENANT, agent_id=AGENT, connection_id=conn.id)
    async with scene.deps.upstream.sessions.begin() as session:
        await session.execute(
            text("""UPDATE connection_requests SET payload = '{"moved": true}'""")
        )
        await connection_moves.save(session, note)
    before = len(scene.teams.activity_requests)
    await scene.round()
    ask, told = scene.teams.activity_requests[before:]
    for sent in (ask, told):
        assert DIRECT_CHAT_ID in sent.url, "to the admin's own chat"
        assert_teams_accepts(sent)
    assert "Your agents' servers are connections now" in _words(_card_of(told.body))
    assert "helper used Tracker. Who may use it?" in _words(_card_of(ask.body))
    [everyone] = [a for a in _actions(_card_of(ask.body)) if a["title"] == "Everyone here"]
    press: dict[str, object] = {"action": everyone, "trigger": "manual"}
    decided = await scene.send("adaptiveCard/action", press, "admin", DIRECT_CHAT_ID)
    assert decided["type"].endswith("card.adaptive"), "the card shows what was decided"
    async with scene.deps.upstream.sessions() as session:
        shares = await store.list_shares(session, tenant_id=TENANT)
    assert [(s.audience, s.state) for s in shares] == [("everyone", "approved")]


async def test_a_person_signs_in_and_their_work_goes_on(scene: Scene) -> None:
    scene.server.wants = "person"
    row = await asked(scene, "member")
    link = (await scene.press("member", row, ME)).link
    assert link is not None and link not in repr(scene.teams.requests), "in their dialog alone"
    await finish_sign_in(scene.deps, link)
    assert await scene.used(row)
