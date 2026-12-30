"""The one question a person is asked before anything uses a connection somebody else added, the
same in every chat: "Use Tracker?", in the conversation, and once by private message for a routine
that lacks the yes. Each adapter's tests run `FIRST_USE` through its own drawing and presses."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final, Protocol

from daimon.core.call_place import CallPlace
from daimon.core.confirmation import (
    ApprovedConfirmation,
    ConfirmationAnswer,
    ConfirmationPrompt,
    ConnectionCard,
    prompt_for_tool_call,
)
from daimon.core.connections import approval, chat_cards, sign_in
from daimon.core.connections.access import reachable
from daimon.core.connections.agent_safety import ALREADY, connection_card, inner_verdict
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.calls import ByAgent, Caller, call
from daimon.core.connections.model import Actor, Done, Reach, Refused
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connections as store
from daimon.core.stores.connections import SignIn
from daimon.core.stores.platform_names import (
    ChannelSighting,
    KnownName,
    upsert_channel_names,
    upsert_user_names,
)
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from daimon.testing.connect_contract import AGENT, Card, ConnectChat, Who
from daimon.testing.connection_server import URL, finish_own_sign_in, run_asks

Press = tuple[Who, str] | Callable[[], Awaitable[object]]
"""A person's press on a button, or what happens between presses (they sign in)."""

USE, NOT_NOW, STOP = "Use it", "Not now", "Stop these"
_BUTTONS: Final = (USE, NOT_NOW)
_ROOM: Final = "100"
_ROUTINE: Final = ("routine", "r1")


@dataclass(frozen=True, slots=True)
class Pressed:
    """A card and what its presses did: as it was posted, what each presser alone read, and how it
    stands after. `result` is what a turn that waits on it got."""

    posted: Card
    told: tuple[str, ...]
    after: Card
    result: ConfirmationAnswer | ApprovedConfirmation | None = None

    @property
    def answer(self) -> ConfirmationAnswer | None:
        found = self.result
        return found.answer if isinstance(found, ApprovedConfirmation) else found


class UseChat(ConnectChat, Protocol):
    """A chat that posts these two cards. Each press is a person and a button of the card as it was
    posted: an old copy of it on somebody's screen may be pressed too."""

    async def ask(self, prompt: ConfirmationPrompt, *presses: tuple[Who, str]) -> Pressed:
        """The approval card of a running turn, pressed until it is answered and after."""
        ...

    async def run_card(self, card: PostedCard, *presses: Press) -> Pressed:
        """The private card to a routine's owner. `told` has one entry for each press."""
        ...


async def shared_by_admin(
    chat: ConnectChat, *, preapproved: bool = False, sign_in: SignIn = "none"
) -> store.ConnectionRow:
    """What Ana, an admin, added and shared with everyone."""
    admin, now = chat.person("admin"), datetime.now(UTC)
    async with chat.deps.upstream.sessions.begin() as session:
        await upsert_member(
            session, tenant_id=admin.tenant_id, is_admin=False, is_guest=False, now=now,
            platform_user_id=chat.person("member").platform_user_id,
        )  # fmt: skip
        await upsert_user_names(
            session, tenant_id=admin.tenant_id, platform=admin.platform,
            names={admin.platform_user_id: KnownName("Ana")},
        )  # fmt: skip
        await upsert_channel_names(
            session, tenant_id=admin.tenant_id, platform=admin.platform,
            names={_ROOM: ChannelSighting("growth", kind="standard")},
        )  # fmt: skip
        conn = await store.create_connection(
            session, tenant_id=admin.tenant_id, key="tracker", name="Tracker", url=URL,
            sign_in=sign_in, signed_server=None, added_by=admin.account_id,
            preapproved=preapproved,
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, audience="everyone",
            requested_by=admin.account_id,
        )  # fmt: skip
    return conn


def _turns(chat: ConnectChat) -> dict[str, AgentTurn]:
    """The member's turns: the first is where the card comes, the last a routine of theirs."""
    person = chat.person("member")
    place = CallPlace(
        person.tenant_id, "turn", person.platform, "dm", person.account_id,
        person.platform_user_id, None, attended=True,
    )  # fmt: skip
    here = AgentTurn(place, AGENT, person, asks=True, own=True, asked=True)
    return {
        "here": here,
        "another agent": replace(here, agent_id="agent_other"),
        "another room": replace(here, place=replace(place, kind="channel", room_id=_ROOM)),
        "a routine": AgentTurn(
            replace(place, entry="routine", attended=False), AGENT, person, task=_ROUTINE
        ),
    }


async def _question(chat: ConnectChat, turn: AgentTurn) -> ConfirmationPrompt | str:
    """The card the turn would ask with, or why it asks nothing."""
    asked = ToolCall(
        tool_use_id="tu_1", server_name=DAIMON_SERVER_NAME, tool_name="use_my_connections",
        input={"connection": "Tracker"},
    )  # fmt: skip
    deps = chat.deps
    card = await connection_card(
        deps.upstream.sessions, deps.settings, turn, "helper", asked, client=None, admin=False
    )
    if isinstance(card, Refused):
        return card.text
    assert isinstance(card, ConnectionCard), card
    return prompt_for_tool_call(
        asked,
        requester_platform_user_id=chat.person("member").platform_user_id,
        now=datetime.now(UTC),
        connection_card=card,
    )


async def _runs(chat: ConnectChat) -> dict[str, bool]:
    """Whether the server is read for the member in each of their turns, and in their coding
    tool."""
    deps, who = chat.deps, chat.person("member")
    callers: dict[str, Caller] = {"their coding tool": who}
    for name, turn in _turns(chat).items():
        rules = inner_verdict(deps.upstream.sessions, deps.settings.tool_safety, turn)
        callers[name] = ByAgent(turn, rules)
    return {
        name: not isinstance(
            await call(deps, caller, "tracker", "find_bug", {}, via="use_tool"), Refused
        )
        for name, caller in callers.items()
    }


async def _nothing_asks(chat: ConnectChat, turns: dict[str, AgentTurn]) -> None:
    refused = [name for name, ran in (await _runs(chat)).items() if not ran]
    assert refused == [], "it is used everywhere"
    for name, turn in turns.items():
        if turn.asks:
            assert await _question(chat, turn) == ALREADY, f"{name} asks again"


async def asked_once(chat: UseChat) -> None:
    """The person asked says yes once, for every agent, room, routine and coding tool of theirs. A
    stop ends it everywhere, and the next use asks again."""
    conn, turns, person = await shared_by_admin(chat), _turns(chat), chat.person("member")
    sessions = chat.deps.upstream.sessions
    assert set((await _runs(chat)).values()) == {False}, "nothing is used before the yes"
    prompt = await _question(chat, turns["here"])
    assert isinstance(prompt, ConfirmationPrompt), prompt
    pressed = await chat.ask(prompt, ("admin", USE), ("member", USE), ("member", NOT_NOW))
    assert pressed.posted.buttons == _BUTTONS
    for words in ("Use Tracker?", "Shared by Ana", "mcp.tracker.example.com"):
        assert words in pressed.posted.words, pressed.posted.words
    for unsaid in ("use_my_connections", str(conn.id)):
        assert unsaid not in pressed.posted.words
    assert pressed.told[0], "nobody else answers for them, an admin neither"
    assert pressed.answer == "approved", "the first press of theirs is the answer"
    assert pressed.after.buttons == ()

    # What the tool that asked keeps, once the press on its card is proven.
    now = datetime.now(UTC)
    assert isinstance(await approval.approve(sessions, person, conn.id, now=now), Done)
    await _nothing_asks(chat, turns)

    assert isinstance(await approval.stop(sessions, person, conn.id, now=now), Done)
    assert set((await _runs(chat)).values()) == {False}
    assert isinstance(await _question(chat, turns["here"]), ConfirmationPrompt), "it asks again"


async def not_now(chat: UseChat) -> None:
    await shared_by_admin(chat)
    prompt = await _question(chat, _turns(chat)["here"])
    assert isinstance(prompt, ConfirmationPrompt), prompt
    pressed = await chat.ask(prompt, ("admin", NOT_NOW), ("member", NOT_NOW), ("member", USE))
    assert pressed.told[0] and pressed.answer == "denied"
    assert NOT_NOW in pressed.after.words and pressed.after.buttons == ()


async def never_asked_while_preapproved(chat: UseChat) -> None:
    await shared_by_admin(chat, preapproved=True)
    await _nothing_asks(chat, _turns(chat))


async def a_routine_asks_its_owner(chat: UseChat) -> None:
    """The private card a routine sends takes its owner's press alone, and is the same yes."""
    conn, person = await shared_by_admin(chat), chat.person("member")
    await _runs(chat)
    async with chat.deps.upstream.sessions() as session:
        kind, place = _ROUTINE
        [ask] = await run_asks(session, kind=kind, place_id=place)
    assert ask.account_id == person.account_id, "the run that lacked the yes left one question"
    card = chat_cards.ask_card(ask, chat_cards.Task("Weekly report", "#growth"), Reach(conn))
    pressed = await chat.run_card(
        card, ("admin", USE), ("member", STOP), ("member", USE), ("member", USE)
    )
    assert pressed.posted.buttons == (*_BUTTONS, STOP)
    for words in ("Use Tracker?", "Weekly report", "#growth", "mcp.tracker.example.com"):
        assert words in pressed.posted.words, pressed.posted.words
    assert chat_cards.NOT_YOURS in pressed.told[0], "an admin does not answer for them"
    assert "You won't get these any more" in pressed.told[1], "and the card still answers"
    assert pressed.told[2:] == ("", ""), "the card says it, and a second press the same"
    assert approval.ALLOWED.format(name="Tracker") in pressed.after.words
    assert pressed.after.buttons == ()
    await _nothing_asks(chat, _turns(chat))


async def a_routine_asks_its_owner_to_sign_in(chat: UseChat) -> None:
    """Where each person signs in, the owner's one card asks for that: the press shows them alone
    their link and leaves the card, and once they are in, a press says they can use it. Nothing
    else is sent to anybody, and no press is a yes without the sign-in."""
    conn, person = await shared_by_admin(chat, sign_in="person"), chat.person("member")
    sessions = chat.deps.upstream.sessions
    await _runs(chat)
    async with sessions() as session:
        kind, place = _ROUTINE
        [ask] = await run_asks(session, kind=kind, place_id=place)
    [reach] = [r for r in await reachable(sessions, person, now=datetime.now(UTC))]
    card = chat_cards.ask_card(ask, chat_cards.Task("Weekly report", "#growth"), reach)
    assert card.headline == "🔐 Sign in to Tracker?"
    button = "Sign in"

    async def no_yes_without_it() -> None:
        done = await approval.approve(sessions, person, conn.id, now=datetime.now(UTC))
        assert done == Refused(approval.SIGN_IN_FIRST.format(name="Tracker"))
        assert set((await _runs(chat)).values()) == {False}

    async def signs_in() -> None:
        link = await sign_in.start_sign_in(chat.deps, Actor(person, admin=False), conn.id)
        assert isinstance(link, str)
        await finish_own_sign_in(chat.deps, link)

    pressed = await chat.run_card(
        card, ("admin", button), ("member", button), no_yes_without_it, signs_in,
        ("member", button),
    )  # fmt: skip
    assert pressed.posted.buttons == (button, NOT_NOW, STOP)
    for words in ("Weekly report", "#growth", "mcp.tracker.example.com"):
        assert words in pressed.posted.words, pressed.posted.words
    assert chat_cards.NOT_YOURS in pressed.told[0], "an admin does not get their link"
    link = r"https://[^\s|>)]+state=[^\s|>)]+"
    named = {
        "discord": rf"\[Open sign-in\]\({link}\)$",
        "slack": rf"<{link}\|Open sign-in>$",
        "teams": rf"{link}$",  # a toast is plain text
    }
    assert re.search(named[person.platform], pressed.told[1]), (
        f"the owner alone reads their link: {pressed.told}"
    )
    assert pressed.told[2] == "", "once in, the card says they can use it"
    assert approval.ALLOWED.format(name="Tracker") in pressed.after.words
    assert pressed.after.buttons == ()
    await _nothing_asks(chat, _turns(chat))


FIRST_USE: Final[tuple[Callable[[UseChat], Awaitable[None]], ...]] = (
    asked_once,
    not_now,
    never_asked_while_preapproved,
    a_routine_asks_its_owner,
    a_routine_asks_its_owner_to_sign_in,
)

__all__ = [
    "FIRST_USE",
    "Pressed",
    "UseChat",
    "a_routine_asks_its_owner",
    "a_routine_asks_its_owner_to_sign_in",
    "shared_by_admin",
]
