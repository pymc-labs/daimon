"""What the one card that connects a server does, the same in every chat: from the card to the
work that goes on. Each adapter's tests run `CONTRACT` through its own drawing and presses, in a
channel and in a private chat, and `PERSONAL_CONTRACT` where a private chat goes on by itself.
`PRIVATE_CONTRACT` adds the rules of a chat Daimon keeps a conversation for (Discord, Slack)."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Final, Literal, NotRequired, Protocol, TypedDict

import httpx
import structlog
from anthropic.types.beta.sessions import (
    BetaManagedAgentsAgentMCPToolUseEvent,
    BetaManagedAgentsSessionRequiresAction,
    BetaManagedAgentsSessionStatusIdleEvent,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.connections import connect
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import CallDeps, call
from daimon.core.connections.connect import Proposed
from daimon.core.connections.here import Here
from daimon.core.connections.model import Actor, Person, Refused
from daimon.core.credential_requests import CredentialRequestKind, mint_request_token
from daimon.core.direct_messages import owner_dm_turn, start_dm
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE, WRONG_REQUESTER_MESSAGE
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.credential_requests import (
    create_credential_request,
    peek_credential_request,
)
from daimon.core.stores.direct_messages import (
    DirectMessageRow,
    delete_conversations_for_account,
    set_dm_enabled,
)
from daimon.core.stores.domain import CredentialRequestRow, Role
from daimon.core.stores.retention import delete_credential_requests, delete_task_continuations
from daimon.core.stores.task_continuations import list_pending_continuations
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.core.turn.admission import admit
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.builders import file_meta
from daimon.testing.connection_server import (
    KEY,
    URL,
    ConnectionServer,
    Wants,
    finish_sign_in,
    ready_turns,
)
from daimon.testing.factories import make_ledger_entry
from daimon.testing.hang_limit import hang_limit
from daimon.testing.shared_helpers import vault_obj
from daimon.testing.turn_fakes import deps_for
from daimon.testing.turn_router import ENV_ID, build_turn_router, turn_events
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    list_response,
    make_fake_memory_store_handler,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import (
    DEFAULT_AGENT_NAME,
    DEFAULT_ENV_NAME,
    ma_session,
)
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

Who = Literal["admin", "member"]
AGENT: Final = "agent_01Helper"
WORK: Final = "file this bug"
EVERYONE: Final = "For everyone here"
ME: Final = "Only for me"
CANCEL: Final = "Cancel"
SOURCE: Final = "chan-source"
WRONG: Final = "sk-wrong-and-secret"
ANSWER: Final = "The bug is filed."
READERS: Final = "People in #growth can read the answers."


@dataclass(frozen=True, slots=True)
class Card:
    """The card everyone in the chat sees, as it stands: its words and its buttons."""

    words: str
    buttons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Told:
    """What the presser alone got back."""

    words: str = ""
    link: str | None = None


class Places(TypedDict):
    """Where a card sits: the place columns of a request row."""

    channel_id: str
    parent_channel_id: str
    origin_thread_id: str
    posted_message_id: NotRequired[str]


class ConnectChat(Protocol):
    """One chat of a workspace with an admin and a member."""

    @property
    def platform(self) -> str: ...
    @property
    def deps(self) -> CallDeps: ...
    @property
    def server(self) -> ConnectionServer: ...
    def person(self, who: Who) -> Person: ...
    def places(self, who: Who) -> Places:
        """Where a card for `who` sits: a private chat is theirs alone."""
        ...

    async def card(self, row: CredentialRequestRow) -> Card: ...
    def sent(self) -> str:
        """Everything the chat app was asked to send so far, as text."""
        ...

    async def press(
        self, who: Who, row: CredentialRequestRow, label: str, key: str | None = None
    ) -> Told:
        """Press the drawn button `label`, and send `key` in the form that opens, if any."""
        ...

    async def lapse(self) -> None:
        """One round of this chat's own sweep that draws the cards whose link ran out."""
        ...


async def _post(
    chat: ConnectChat, who: Who, card: Proposed, kind: CredentialRequestKind = "connect"
) -> CredentialRequestRow:
    """The row the chat tool saves with the card it posts."""
    person = chat.person(who)
    async with chat.deps.upstream.sessions.begin() as session:
        return await create_credential_request(
            session,
            token=mint_request_token(),
            kind=kind,
            tenant_id=person.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=person.tenant_id, ma_agent_id=AGENT),
            account_id=person.account_id,
            target=card.name,
            mcp_server_url=card.url,
            connection_id=card.connection_id,
            shown=card.shown.model_dump(mode="json"),
            own_turn=True,
            requester_platform_user_id=person.platform_user_id,
            platform=chat.platform,
            expires_at=datetime.now(UTC) + timedelta(minutes=30),
            idempotency_key=uuid.uuid4(),
            target_ma_agent_id=AGENT,
            target_name="helper",
            requested_work=WORK,
            **chat.places(who),
        )


async def asked(
    chat: ConnectChat, who: Who, *, space: tuple[uuid.UUID, str] | None = None, room: bool = True
) -> CredentialRequestRow:
    """The card a person's agent asks them with."""
    here = Here(READERS if room else None, space)
    actor = Actor(chat.person(who), admin=who == "admin")
    found = await connect.propose(chat.deps, actor, url=URL, name="Tracker", here=here)
    assert isinstance(found, Proposed), found
    return await _post(chat, who, found)


@dataclass(frozen=True, slots=True)
class _Left:
    """What the presses left behind."""

    connections: list[str]
    shares: list[str]
    usable: list[str]
    """What the presser's own tools use without a question."""
    goes_on: list[tuple[uuid.UUID, str | None, str | None]]


async def _left(chat: ConnectChat, who: Who) -> _Left:
    person, sessions = chat.person(who), chat.deps.upstream.sessions
    usable = list[str]()
    for reach in await reachable(sessions, person, now=chat.deps.upstream.clock()):
        used = await call(chat.deps, person, reach.connection.key, "find_bug", {}, via="use_tool")
        if not isinstance(used, Refused):
            usable.append(reach.connection.name)
    async with sessions() as session:
        return _Left(
            [c.name for c in await store.list_connections(session, tenant_id=person.tenant_id)],
            [s.audience for s in await store.list_shares(session, tenant_id=person.tenant_id)],
            usable,
            await ready_turns(session),
        )


def _done(chat: ConnectChat, who: Who, *shares: str) -> _Left:
    """One connection, the presser's yes to it, and the waiting work going on once, as them."""
    work = (chat.person(who).account_id, chat.places(who)["origin_thread_id"], WORK)
    return _Left(["Tracker"], list(shares), ["Tracker"], [work])


_NOTHING: Final = _Left([], [], [], [])


async def for_everyone(chat: ConnectChat) -> None:
    """Whoever adds it shares it, an admin or not, with nobody to wait for."""
    row = await asked(chat, "member")
    card = await chat.card(row)
    assert card.buttons == (EVERYONE, ME, CANCEL), "every answer is on the one card"
    for word in ("Connect Tracker?", "mcp.tracker.example.com", READERS, "until you stop it"):
        assert word in card.words, f"{word} is in view before the press: {card.words}"
    assert await chat.press("member", row, EVERYONE) == Told(), "the card itself says it"
    assert await _left(chat, "member") == _done(chat, "member", "everyone")
    after = await chat.card(row)
    assert "Everyone here can use it." in after.words and after.buttons == ()
    other = await _left(chat, "admin")
    assert other.usable == [], "the press is a yes of the presser alone"


async def only_for_me(chat: ConnectChat) -> None:
    row = await asked(chat, "admin")
    assert await chat.press("admin", row, ME) == Told()
    assert await _left(chat, "admin") == _done(chat, "admin")
    assert "Tracker is connected for you." in (await chat.card(row)).words


async def cancelled(chat: ConnectChat) -> None:
    chat.server.wants = "key"
    row = await asked(chat, "member")
    assert await chat.press("member", row, CANCEL) == Told(), "and no key is asked for"
    assert await _left(chat, "member") == _NOTHING
    assert "Tracker is not connected." in (await chat.card(row)).words
    assert (await chat.card(row)).buttons == ()


async def in_a_private_chat(chat: ConnectChat) -> None:
    """No readers to name."""
    row = await asked(chat, "member", room=False)
    card = await chat.card(row)
    assert "can read" not in card.words and card.buttons == (EVERYONE, ME, CANCEL)
    assert await chat.press("member", row, ME) == Told()
    assert await _left(chat, "member") == _done(chat, "member")


async def _used(chat: ConnectChat, row: CredentialRequestRow) -> bool:
    async with chat.deps.upstream.sessions() as session:
        found = await peek_credential_request(session, token=row.token)
    assert found is not None
    return found.used_at is not None


async def with_a_key(chat: ConnectChat) -> None:
    """The card says others would use the key too, the form follows the press, and keeps what the
    press chose. The key is stored for the connection and is nowhere else: not in a log, a message
    or the card."""
    chat.server.wants = "key"
    row = await asked(chat, "member", room=False)
    assert "the others use this key too" in (await chat.card(row)).words
    with structlog.testing.capture_logs() as logs:
        wrong = await chat.press("member", row, EVERYONE, WRONG)
        assert wrong.words and await _left(chat, "member") == _NOTHING, "a wrong key saves nothing"
        assert (await chat.card(row)).buttons == (EVERYONE, ME, CANCEL), "and is typed again"
        right = await chat.press("member", row, EVERYONE, KEY)
    assert right == Told()
    assert await _left(chat, "member") == _done(chat, "member", "everyone")
    async with chat.deps.upstream.sessions() as session:
        [conn] = await store.list_connections(session, tenant_id=chat.person("member").tenant_id)
    fernet = chat.deps.upstream.fernet
    assert conn.key_ciphertext is not None and fernet is not None
    assert decrypt_token(fernet, conn.key_ciphertext) == KEY and await _used(chat, row)
    everything = repr(logs) + wrong.words + (await chat.card(row)).words + chat.sent()
    assert KEY not in everything and WRONG not in everything


async def with_a_sign_in(chat: ConnectChat) -> None:
    """The link is the presser's alone, and what the press chose holds once they are back."""
    chat.server.wants = "person"
    row = await asked(chat, "member")
    told = await chat.press("member", row, EVERYONE)
    assert told.link is not None and told.link not in (await chat.card(row)).words
    left = await _left(chat, "member")
    assert (left.shares, left.usable, left.goes_on) == ([], [], []), "nothing before they are back"
    assert (await finish_sign_in(chat.deps, told.link)).kind == "done"
    assert await _left(chat, "member") == _done(chat, "member", "everyone")


async def a_link_nobody_used(chat: ConnectChat) -> None:
    """The card waits while the link lives, then says it expired and how to ask again."""
    chat.server.wants = "person"
    row = await asked(chat, "member")
    assert (await chat.press("member", row, ME)).link is not None
    waiting = await chat.card(row)
    await chat.lapse()
    assert await chat.card(row) == waiting, "the link is still good"
    async with chat.deps.upstream.sessions.begin() as session:
        await session.execute(
            text("UPDATE mcp_oauth_flows SET expires_at = now() - interval '1 minute'")
        )
    await chat.lapse()
    ended = await chat.card(row)
    assert "expired" in ended.words and "Ask" in ended.words and ended.buttons == ()
    await chat.lapse()
    assert await chat.card(row) == ended, "drawn once"
    assert (await _left(chat, "member")).goes_on == [], "the work does not go on"


async def pressed_twice(chat: ConnectChat) -> None:
    """At once and once more: the first answer is the only one."""
    row = await asked(chat, "admin")
    await asyncio.gather(*(chat.press("admin", row, ME) for _ in range(2)))
    assert await _left(chat, "admin") == _done(chat, "admin")
    assert (await chat.press("admin", row, EVERYONE)).words, "the presser is told"
    assert await _left(chat, "admin") == _done(chat, "admin"), "and nobody else gets it"


async def pressed_by_another_person(chat: ConnectChat) -> None:
    """An admin neither: a yes is the asker's own. The card still works for the asker, and
    nobody's key is shown."""
    chat.server.wants = "key"
    row = await asked(chat, "member")
    before = await chat.card(row)
    said = [await chat.press("admin", row, label, KEY) for label in (EVERYONE, ME, CANCEL)]
    assert all(told.words for told in said)
    refusals = (WRONG_REQUESTER_MESSAGE, NO_LONGER_VALID_MESSAGE)
    assert any(words in said[0].words for words in refusals), (
        "the first press says it is not theirs"
    )
    for who in ("admin", "member"):
        assert await _left(chat, who) == _NOTHING
    assert await chat.card(row) == before, "it still waits for them"
    assert not await _used(chat, row)
    assert KEY not in "".join(told.words for told in said) + chat.sent()


async def pressed_too_late(chat: ConnectChat) -> None:
    row = await asked(chat, "member")
    async with chat.deps.upstream.sessions.begin() as session:
        await session.execute(
            text("UPDATE credential_requests SET expires_at = now() - interval '1 minute'")
        )
    assert (await chat.press("member", row, EVERYONE)).words
    assert await _left(chat, "member") == _NOTHING
    assert (await chat.card(row)).buttons == ()


async def removed_before_the_press(chat: ConnectChat) -> None:
    """The sign-in card of a connection that went away since gives no link and no yes."""
    chat.server.wants = "person"
    person = chat.person("member")
    async with chat.deps.upstream.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=person.tenant_id, key="tracker", name="Tracker", url=URL,
            sign_in="person", signed_server=None, added_by=person.account_id,
        )  # fmt: skip
    here = Here(READERS)
    card = await connect.sign_in_card(chat.deps, Actor(person, admin=False), conn, here=here)
    assert isinstance(card, Proposed), card
    row = await _post(chat, "member", card, card.kind)
    drawn = await chat.card(row)
    assert READERS in drawn.words
    async with chat.deps.upstream.sessions.begin() as session:
        await store.delete_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    told = await chat.press("member", row, drawn.buttons[0])
    assert told.link is None and told.words
    assert await _left(chat, "member") == _NOTHING


CONTRACT: Final[tuple[Callable[[ConnectChat], Awaitable[None]], ...]] = (
    for_everyone,
    only_for_me,
    cancelled,
    in_a_private_chat,
    with_a_key,
    with_a_sign_in,
    a_link_nobody_used,
    pressed_twice,
    pressed_by_another_person,
    pressed_too_late,
    removed_before_the_press,
)


# A private chat


class PrivateChat(ConnectChat, Protocol):
    """A private chat of each person with the agent."""

    @property
    def rooms(self) -> PrivateRooms: ...
    async def poll(self) -> list[str]:
        """One round of the wake poller, to the end: what the agent said in the private chat."""
        ...


@dataclass(frozen=True, slots=True)
class PrivateRooms:
    """The private conversation of each person, and the turns the agent runs there."""

    turns: TurnDeps
    sent: list[dict[str, Any]]
    chats: dict[Who, DirectMessageRow]
    calls: list[ToolCall]
    """The tools the agent asks to use, one in each turn that runs from now on."""

    def places(self, who: Who, message: str) -> Places:
        chat = self.chats[who]
        return {
            "channel_id": chat.channel_id, "parent_channel_id": chat.channel_id,
            "origin_thread_id": chat.scope_id, "posted_message_id": message,
        }  # fmt: skip

    def asked(self) -> list[str]:
        """What the agent was asked to do, a line for each turn that ran."""
        events = [event for body in self.sent for event in body["events"]]
        blocks = [e["content"] for e in events if e["type"] == "user.message"]
        return ["\n".join(b["text"] for b in found if b["type"] == "text") for found in blocks]

    async def while_it_waits[T](
        self, who: Who, start: Callable[[], Awaitable[T]], happens: Callable[[], Awaitable[None]]
    ) -> T:
        """`happens` while the turn that `start` begins waits for another reply of this person."""
        platform, owner = self.chats[who].platform, self.chats[who].external_user_id
        engine: AsyncEngine = self.turns.sessionmaker.kw["bind"]
        tried = asyncio.Event()

        def watch(_c: object, _cur: object, sql: str, params: object, *_: object) -> None:
            if "pg_try_advisory_xact_lock" in sql and f"owner_dm:{platform}:{owner}" in str(params):
                tried.set()

        async with hang_limit("the turn runs after the other reply"):
            async with owner_dm_turn(self.turns, platform=platform, owner=owner, wait=True):
                event.listen(engine.sync_engine, "before_cursor_execute", watch)
                try:
                    turn = asyncio.ensure_future(start())
                    await tried.wait()
                finally:
                    event.remove(engine.sync_engine, "before_cursor_execute", watch)
                assert not turn.done() and self.asked() == [], "it waits for the running reply"
                await happens()
            return await turn

    def answers(self) -> list[str]:
        """What each tool that asked first got back: `allow` or `deny`."""
        events = [event for body in self.sent for event in body["events"]]
        return [e["result"] for e in events if e["type"] == "user.tool_confirmation"]


class _AsksFirst(httpx.AsyncByteStream):
    """A turn whose one tool waits for a yes or a no, then ends."""

    def __init__(self, call: ToolCall, rooms: PrivateRooms) -> None:
        self._call, self._rooms = call, rooms

    async def __aiter__(self) -> AsyncIterator[bytes]:
        call, now, before = self._call, datetime.now(UTC), len(self._rooms.answers())
        use = call.tool_use_id
        asks = BetaManagedAgentsSessionRequiresAction(type="requires_action", event_ids=[use])
        pause = [
            BetaManagedAgentsAgentMCPToolUseEvent(
                id=use, type="agent.mcp_tool_use", name=call.tool_name, input=dict(call.input),
                mcp_server_name=call.server_name or "", processed_at=now,
            ),
            BetaManagedAgentsSessionStatusIdleEvent(
                id="evt_ask", type="session.status_idle", stop_reason=asks, processed_at=now
            ),
        ]  # fmt: skip
        yield sse_response([event.model_dump(mode="json") for event in pause]).content
        while len(self._rooms.answers()) == before:
            await asyncio.sleep(0.01)
        yield sse_response(turn_events(agent_text=ANSWER)).content


async def private_turns(
    sessions: async_sessionmaker[AsyncSession], people: dict[Who, Person]
) -> PrivateRooms:
    """The turns `AGENT` runs for these people, with no conversation yet."""
    tenant_id = people["member"].tenant_id
    async with sessions.begin() as session:
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None, "the scene made the workspace"
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("100"))
    sent: list[dict[str, Any]] = []
    calls: list[ToolCall] = []
    turns = MARouter()

    def asks_first(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        if not calls:
            raise NotHandled
        headers = {"content-type": "text/event-stream"}
        return httpx.Response(200, headers=headers, stream=_AsksFirst(calls.pop(0), rooms))

    turns.add("GET", r"/v1/sessions/[^/]+/events/stream", asks_first)
    build_turn_router(
        str(tenant_id), agent_id=AGENT, agent_text=ANSWER, fresh_event_ids=True,
        sent_event_bodies=sent, router=turns,
    )  # fmt: skip

    def create(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        body = json.loads(request.content)
        made = ma_session(
            id=f"sess_{uuid.uuid4().hex}", agent_id=AGENT, environment_id=ENV_ID,
            # A mounted file comes back with fields of its own that nothing here reads.
            resources=[r for r in body.get("resources", []) if r["type"] != "file"],
            metadata=body.get("metadata", {}),
        )  # fmt: skip
        turns.add_session(made, with_archive=True)
        return httpx.Response(200, json=made.model_dump(mode="json"))

    turns.add("POST", r"/v1/sessions", create)

    def keep_file(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        """An agent's saved keys reach its session as a file."""
        made = f"file_{uuid.uuid4().hex}"
        kept = file_meta(id=made, filename=".env", size_bytes=len(request.content))
        return httpx.Response(200, json=kept.model_dump(mode="json"))

    turns.add("POST", r"/v1/files", keep_file)

    def mount(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        """A session already made gets a later key's file the same way."""
        now = datetime.now(UTC).isoformat()
        made = {"id": f"sesrsc_{uuid.uuid4().hex}", "created_at": now, "updated_at": now}
        return httpx.Response(200, json={**json.loads(request.content), **made})

    turns.add("POST", r"/v1/sessions/[^/]+/resources", mount)
    # A session that gives way to a new one leaves no files and no log to carry over.
    for listing in (
        r"/v1/files",
        r"/v1/sessions/[^/]+/events",
        r"/v1/sessions/[^/]+/resources",
    ):
        turns.add("GET", listing, lambda _request, _match: list_response([]))

    def create_vault(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        body = json.loads(request.content)
        return httpx.Response(
            200,
            json=vault_obj(f"vlt_{uuid.uuid4().hex}", body["display_name"], "2026-04-24T00:00:00Z"),
        )

    def store_vault_credential(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        body = json.loads(request.content)
        auth = dict(body["auth"])
        auth.pop("token", None)
        return httpx.Response(
            200,
            json={
                "id": f"vcrd_{uuid.uuid4().hex}",
                "type": "vault_credential",
                "vault_id": match.group(1),
                "metadata": body.get("metadata") or {},
                "auth": auth,
                "created_at": "2026-04-24T00:00:00Z",
                "updated_at": "2026-04-24T00:00:00Z",
            },
        )

    turns.add("POST", r"/v1/vaults", create_vault)
    turns.add(
        "GET",
        r"/v1/vaults/(vlt_[^/]+)/credentials",
        lambda _request, _match: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    turns.add("POST", r"/v1/vaults/(vlt_[^/]+)/credentials", store_vault_credential)
    turns.add(
        "POST",
        r"/v1/vaults/(vlt_[^/]+)/archive",
        lambda _request, match: httpx.Response(
            200,
            json={"id": match.group(1), "type": "vault", "archived_at": "2026-04-24T00:00:00Z"},
        ),
    )
    stores = make_fake_memory_store_handler()

    async def member(_tenant: uuid.UUID, _workspace: str, user: str) -> Membership:
        return Membership(is_member=True, is_admin=user == people["admin"].platform_user_id)

    deps = replace(
        deps_for(build_fake_anthropic(combine_handlers(stores, turns.dispatch)), sessions),
        membership_resolver=CachedMembershipResolver(member),
        tool_safety=ToolSafetyPolicy(enabled=True),
        deployment_default=DeploymentDefault(
            agent_name=DEFAULT_AGENT_NAME, environment_name=DEFAULT_ENV_NAME
        ),
    )
    rooms = PrivateRooms(deps, sent, {}, calls)
    return rooms


async def private_rooms(
    sessions: async_sessionmaker[AsyncSession],
    people: dict[Who, Person],
    *,
    workspace_id: str,
    channels: dict[Who, str],
    routes: dict[Who, str],
) -> PrivateRooms:
    """Each person's private conversation with `AGENT`, moved from the channel `SOURCE`."""
    rooms = await private_turns(sessions, people)
    deps, tenant_id = rooms.turns, people["member"].tenant_id
    for who, person in people.items():
        user = person.platform_user_id
        admission = await admit(
            deps, event_role_ids=None,
                  origin="chat", requester_org=RequesterOrg.HOST, tenant_id=tenant_id,
            platform=person.platform, external_user_id=user, channel_id=SOURCE, is_dm=True,
            role=Role.ADMIN if who == "admin" else Role.USER, now=datetime.now(UTC),
        )  # fmt: skip
        rooms.chats[who] = await start_dm(
            deps, admission, tenant_id=tenant_id, platform=person.platform,
            workspace_id=workspace_id, route_key=routes[who], channel_id=channels[who],
            external_user_id=user, source_url="https://chat.example.com/source",
            source_channel_id=SOURCE, source_thread_id=None, context=[],
        )  # fmt: skip
    return rooms


_PrivateRule = Callable[[PrivateChat], Awaitable[None]]


async def _asked_and_pressed(chat: PrivateChat, wants: Wants) -> str | None:
    """A member connects the server for themselves; the link they sign in with, if any."""
    chat.server.wants = wants
    row = await asked(chat, "member", room=False)
    told = await chat.press("member", row, ME, KEY if wants == "key" else None)
    assert told.link or not told.words, f"nothing went wrong: {told.words}"
    return told.link


def _goes_on(wants: Wants) -> _PrivateRule:
    async def rule(chat: PrivateChat) -> None:
        """The agent goes on once, for the same person, in the same private chat."""
        link = await _asked_and_pressed(chat, wants)
        if link is not None:
            assert await chat.poll() == [], "nothing goes on before they signed in"
            assert (await finish_sign_in(chat.deps, link)).kind == "done", "they are back"
        assert await chat.poll() == [ANSWER], "the answer is in the private chat"
        [asked] = chat.rooms.asked()
        assert WORK in asked, f"the agent goes on with the work that waited: {asked}"
        assert await chat.poll() == [] and len(chat.rooms.asked()) == 1, "and only once"

    rule.__name__ = f"goes_on_with_{wants}"
    return rule


async def pressed_twice_goes_on_once(chat: PrivateChat) -> None:
    row = await asked(chat, "member", room=False)
    await asyncio.gather(*(chat.press("member", row, ME) for _ in range(2)))
    await asyncio.gather(chat.poll(), chat.poll())
    assert len(chat.rooms.asked()) == 1, "two presses and two polls are one turn"
    async with chat.deps.upstream.sessions.begin() as session:
        for sweep in (delete_credential_requests, delete_task_continuations):
            gone = await sweep(session, before=datetime.now(UTC), limit=10)
            assert gone == 1, "the regular clean-up removes the card and its work"


async def _switched_off(chat: PrivateChat) -> None:
    async with chat.deps.upstream.sessions.begin() as session:
        await set_dm_enabled(session, tenant_id=chat.person("member").tenant_id, enabled=False)


async def _deleted(chat: PrivateChat) -> None:
    async with chat.deps.upstream.sessions.begin() as session:
        await delete_conversations_for_account(session, account_id=chat.person("member").account_id)


async def _sealed(chat: PrivateChat) -> None:
    async with chat.deps.upstream.sessions.begin() as session:
        await set_access_policy(
            session,
            tenant_id=chat.person("member").tenant_id,
            policy=TenantAccessPolicy.model_validate({"sealed_channel_ids": [SOURCE]}),
        )


def _over(end: _PrivateRule) -> _PrivateRule:
    async def rule(chat: PrivateChat) -> None:
        """What was asked in a private chat ends with it, whatever the person had done by then."""
        waiting = await asked(chat, "member", room=False)
        link = await _asked_and_pressed(chat, "person")
        assert link is not None, "they are asked to sign in"
        await end(chat)
        told = await chat.press("member", waiting, ME)
        assert told.words and told.link is None, "the press is answered, and gives no link"
        card = await chat.card(waiting)
        assert "Nothing was changed for Tracker." in card.words and card.buttons == (), card
        assert (await finish_sign_in(chat.deps, link)).kind == "refused", "the page says so too"
        left = await _left(chat, "member")
        assert (left.usable, left.goes_on) == ([], []), "no yes and no work is left"
        assert await chat.poll() == [] and chat.rooms.asked() == [], "and nothing ran"

    rule.__name__ = f"over_when{end.__name__}"
    return rule


def _over_after_the_press(end: _PrivateRule) -> _PrivateRule:
    async def rule(chat: PrivateChat) -> None:
        """The work of a private chat that ended before its turn began never runs."""
        await _asked_and_pressed(chat, "none")
        await end(chat)
        assert await chat.poll() == [] and chat.rooms.asked() == [], "nothing ran, nothing is said"
        person, scope = chat.person("member"), chat.places("member")["origin_thread_id"]
        async with chat.deps.upstream.sessions() as session:
            waits = await list_pending_continuations(
                session, tenant_id=person.tenant_id, platform=chat.platform, thread_id=scope
            )
        assert waits == [], "and nothing waits for the chat to come back"

    rule.__name__ = f"over_after_the_press_when{end.__name__}"
    return rule


PERSONAL_CONTRACT: Final[tuple[_PrivateRule, ...]] = (
    *(_goes_on(wants) for wants in ("none", "key", "person")),
    pressed_twice_goes_on_once,
    _over(_switched_off),
    _over_after_the_press(_switched_off),
)
#: A chat Daimon keeps a conversation for may also be deleted, or its source channel sealed.
PRIVATE_CONTRACT: Final[tuple[_PrivateRule, ...]] = (
    *PERSONAL_CONTRACT,
    *(rule(end) for rule in (_over, _over_after_the_press) for end in (_deleted, _sealed)),
)

__all__ = [
    "AGENT",
    "CONTRACT",
    "PERSONAL_CONTRACT",
    "PRIVATE_CONTRACT",
    "WORK",
    "Card",
    "ConnectChat",
    "PrivateRooms",
    "Told",
    "Who",
    "asked",
    "private_rooms",
    "private_turns",
]
