"""What the one card that connects a server does, the same in every chat: from the card to the
work that goes on. Each adapter's tests run `CONTRACT` through its own drawing and presses."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final, Literal, NotRequired, Protocol, TypedDict

from daimon.core.connections import connect
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed
from daimon.core.connections.here import Here
from daimon.core.connections.model import Actor, Person
from daimon.core.credential_requests import CredentialRequestKind, mint_request_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import connection_consents
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import CredentialRequestRow
from daimon.testing.connection_server import (
    KEY,
    URL,
    ConnectionServer,
    finish_sign_in,
    ready_turns,
)
from sqlalchemy import text

Who = Literal["admin", "member"]
AGENT: Final = "agent_01Helper"
WORK: Final = "file this bug"
EVERYONE: Final = "For everyone here"
ME: Final = "Only for me"
CANCEL: Final = "Cancel"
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
    def places(self) -> Places: ...
    async def card(self, row: CredentialRequestRow) -> Card: ...
    async def press(
        self, who: Who, row: CredentialRequestRow, label: str, key: str | None = None
    ) -> Told:
        """Press the drawn button `label`, and send `key` in the form that opens, if any."""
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
            **chat.places(),
        )


async def asked(
    chat: ConnectChat, who: Who, *, space: tuple[uuid.UUID, str] | None = None, room: bool = True
) -> CredentialRequestRow:
    """The card a person's agent asks them with."""
    here = Here(chat.places()["origin_thread_id"], READERS if room else None, space)
    actor = Actor(chat.person(who), admin=who == "admin")
    found = await connect.propose(chat.deps, actor, url=URL, name="Tracker", here=here)
    assert isinstance(found, Proposed), found
    return await _post(chat, who, found)


@dataclass(frozen=True, slots=True)
class _Left:
    """What the presses left behind."""

    connections: list[str]
    shares: list[tuple[str, str]]
    requests: int
    yeses: int
    goes_on: list[tuple[uuid.UUID, str | None, str | None]]


async def _left(chat: ConnectChat, who: Who, *, later: timedelta = timedelta()) -> _Left:
    person, now = chat.person(who), datetime.now(UTC) + later
    thread = chat.places()["origin_thread_id"]
    key = ConsentKey(person.tenant_id, person.account_id, AGENT, chat.platform, thread)
    async with chat.deps.upstream.sessions() as session:
        shares = await store.list_shares(session, tenant_id=person.tenant_id)
        return _Left(
            [c.name for c in await store.list_connections(session, tenant_id=person.tenant_id)],
            [(share.audience, share.state) for share in shares],
            len(await queue.list_open(session, tenant_id=person.tenant_id)),
            len(await connection_consents.held(session, key, now=now)),
            await ready_turns(session),
        )


def _done(chat: ConnectChat, who: Who, *shares: tuple[str, str], requests: int = 0) -> _Left:
    """One connection, one yes for it here, and the waiting work going on once, as the asker."""
    work = (chat.person(who).account_id, chat.places()["origin_thread_id"], WORK)
    return _Left(["Tracker"], list(shares), requests, 1, [work])


_NOTHING: Final = _Left([], [], 0, 0, [])


async def for_everyone_by_an_admin(chat: ConnectChat) -> None:
    row = await asked(chat, "admin")
    card = await chat.card(row)
    assert card.buttons == (EVERYONE, ME, CANCEL), "every answer is on the one card"
    for word in ("Connect Tracker?", "mcp.tracker.example.com", READERS, "find_bug", "file_bug"):
        assert word in card.words, f"{word} is in view before the press: {card.words}"
    assert await chat.press("admin", row, EVERYONE) == Told(), "the card itself says it"
    assert await _left(chat, "admin") == _done(chat, "admin", ("everyone", "approved"))
    after = await chat.card(row)
    assert "Everyone here can use it." in after.words and after.buttons == ()


async def for_everyone_by_a_member(chat: ConnectChat) -> None:
    """Theirs at once; the admins are asked, and nothing waits for them."""
    row = await asked(chat, "member")
    assert await chat.press("member", row, EVERYONE) == Told()
    left = await _left(chat, "member")
    assert left == _done(chat, "member", ("everyone", "pending"), requests=1)
    assert "An admin was asked to share it." in (await chat.card(row)).words


async def only_for_me(chat: ConnectChat) -> None:
    """Nobody is asked anything, an admin's card neither, and the yes runs out in a day."""
    row = await asked(chat, "admin")
    assert await chat.press("admin", row, ME) == Told()
    assert await _left(chat, "admin") == _done(chat, "admin")
    assert "Tracker is connected for you." in (await chat.card(row)).words
    assert (await _left(chat, "admin", later=timedelta(hours=25))).yeses == 0, "asked again"


async def cancelled(chat: ConnectChat) -> None:
    chat.server.wants = "key"
    row = await asked(chat, "member")
    assert await chat.press("member", row, CANCEL) == Told(), "and no key is asked for"
    assert await _left(chat, "member") == _NOTHING
    assert "Tracker is not connected." in (await chat.card(row)).words
    assert (await chat.card(row)).buttons == ()


async def in_a_private_chat(chat: ConnectChat) -> None:
    row = await asked(chat, "member", room=False)
    card = await chat.card(row)
    assert "can read" not in card.words and card.buttons == (EVERYONE, ME, CANCEL)


async def with_a_key(chat: ConnectChat) -> None:
    """The form follows the press, and keeps what the press chose."""
    chat.server.wants = "key"
    row = await asked(chat, "member")
    wrong = await chat.press("member", row, EVERYONE, "sk-wrong")
    assert wrong.words and await _left(chat, "member") == _NOTHING, "a wrong key saves nothing"
    assert (await chat.card(row)).buttons == (EVERYONE, ME, CANCEL), "and is typed again"
    assert await chat.press("member", row, EVERYONE, KEY) == Told()
    left = await _left(chat, "member")
    assert left == _done(chat, "member", ("everyone", "pending"), requests=1)
    assert KEY not in (await chat.card(row)).words


async def with_a_sign_in(chat: ConnectChat) -> None:
    """The link is the presser's alone, and what the press chose holds once they are back."""
    chat.server.wants = "person"
    row = await asked(chat, "member")
    told = await chat.press("member", row, EVERYONE)
    assert told.link is not None and told.link not in (await chat.card(row)).words
    left = await _left(chat, "member")
    assert (left.shares, left.yeses, left.goes_on) == ([], 0, []), "nothing before they are back"
    assert (await finish_sign_in(chat.deps, told.link)).kind == "done"
    left = await _left(chat, "member")
    assert left == _done(chat, "member", ("everyone", "pending"), requests=1)


async def pressed_twice(chat: ConnectChat) -> None:
    """At once and once more: the first answer is the only one."""
    row = await asked(chat, "admin")
    await asyncio.gather(*(chat.press("admin", row, ME) for _ in range(2)))
    assert await _left(chat, "admin") == _done(chat, "admin")
    assert (await chat.press("admin", row, EVERYONE)).words, "the presser is told"
    assert await _left(chat, "admin") == _done(chat, "admin"), "and nobody else gets it"


async def pressed_by_another_person(chat: ConnectChat) -> None:
    """An admin neither: a yes is the asker's own."""
    chat.server.wants = "key"
    row = await asked(chat, "member")
    for label in (EVERYONE, ME, CANCEL):
        assert (await chat.press("admin", row, label, KEY)).words
    for who in ("admin", "member"):
        assert await _left(chat, who) == _NOTHING
    assert (await chat.card(row)).buttons == (EVERYONE, ME, CANCEL), "it still waits for them"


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
    here = Here(chat.places()["origin_thread_id"], READERS)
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
    for_everyone_by_an_admin,
    for_everyone_by_a_member,
    only_for_me,
    cancelled,
    in_a_private_chat,
    with_a_key,
    with_a_sign_in,
    pressed_twice,
    pressed_by_another_person,
    pressed_too_late,
    removed_before_the_press,
)

__all__ = ["AGENT", "CONTRACT", "WORK", "Card", "ConnectChat", "Told", "Who", "asked"]
