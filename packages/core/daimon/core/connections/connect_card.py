"""What a connection's request card shows, kept with the card (`credential_requests.shown`).

The card is drawn from the saved rows alone, in the chat apps and the web app alike, and a press
does what `Shown` says it does: it is what the person agreed to. Words from a server are plain
text here, cut short.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Final, Literal, NamedTuple

from daimon.core.stores.connections import SignIn
from daimon.core.stores.domain import CredentialRequestRow
from pydantic import BaseModel, ConfigDict

#: The kinds of request card a connection has.
CONNECT_KINDS: Final = frozenset({"connect", "connection_sign_in"})

Choice = Literal["everyone", "me", "cancel"]
"""What a press on a card that connects a server answers: it is for everyone (or the room's
Space), for the presser alone, or nothing."""

_NAME_CHARS: Final = 64
_WAITS: Final = "Others can use its tools once an admin approves them."
_WAITS_IF: Final = "Sharing it leaves its tools for you to approve."


class CardAction(NamedTuple):
    """One button; `choice` is None on a card with one. `in_place` where a press is all it takes:
    no form and no link of its presser's own follows it."""

    label: str
    choice: Choice | None = None
    in_place: bool = False


class Shown(BaseModel):
    """What one card says. `connects` is False for a card that only asks for a new shared key.
    `needs` is what the person enters or does, None when a press is enough. `conversation` is
    the one the press is also a yes for, None where the person's own message did not ask;
    `stands`, asked in a private chat: for all of theirs with the agent, until they stop it.
    `readers` says who can read the answers there. `space_id` and `space` are what "everyone"
    is in a room of one Space.

    `admin` is whether its person is an admin, for whom a share stands at once and approves
    tools: `approves` names them in lines, `named` holds the wordings those are. Both are empty
    where the server lists no tool before a key or a sign-in: its tools then wait for their
    approval. `choice` is what they pressed, kept while they enter a key or
    sign in. `pressed` and `pressed_at` are a press that is being answered (`connect.hold`)."""

    model_config = ConfigDict(frozen=True)

    sign_in: SignIn
    address: str
    needs: Literal["key", "sign_in"] | None = None
    connects: bool = True
    conversation: str | None = None
    stands: bool = False
    readers: str | None = None
    space_id: uuid.UUID | None = None
    space: str = ""
    admin: bool = False
    approves: tuple[str, ...] = ()
    named: tuple[str, ...] | None = None
    choice: Literal["everyone", "me"] | None = None
    pressed: Choice | None = None
    pressed_at: datetime | None = None


def plain(text: str, limit: int = _NAME_CHARS) -> str:
    """Text a server or a model chose, as plain words on a card."""
    return re.sub(r"\s+", " ", re.sub(r"[^\w .:/+-]", "", text)).strip()[:limit]


def shown_of(row: CredentialRequestRow) -> Shown | None:
    return None if row.shown is None else Shown.model_validate(row.shown)


def _where(shown: Shown | None, agent: str) -> str:
    """Where the agent may use it after the press."""
    if shown is None or shown.conversation is None:
        return f"{agent} asks you before it uses it."
    if shown.stands:
        return f"{agent} can use it in your private chats until you stop it."
    return f"{agent} can use it here until tomorrow."


def actions(kind: str, shown: Shown | None) -> tuple[CardAction, ...]:
    """The buttons of the open card. A press is good only for one of these choices."""
    if kind == "connection_sign_in" or shown is None:
        return (CardAction("🔗 Get my sign-in link"),)
    if not shown.connects:
        return (CardAction("🔐 Enter it privately"),)
    everyone = f"For {plain(shown.space)}" if shown.space_id else "For everyone here"
    at_once = shown.needs is None
    return (
        CardAction(everyone, "everyone", at_once),
        CardAction("Only for me", "me", at_once),
        CardAction("Cancel", "cancel", True),
    )


def requested(
    kind: str, shown: Mapping[str, Any] | None, *, name: str, agent: str
) -> tuple[str, tuple[str, ...], tuple[CardAction, ...]]:
    """The open card: its headline, its facts and its buttons."""
    card = None if shown is None else Shown.model_validate(shown)
    name, buttons = plain(name), actions(kind, card)
    address = () if card is None else (card.address.removeprefix("https://"),)
    readers = (card.readers,) if card is not None and card.readers else ()
    if kind == "connection_sign_in" or card is None:
        facts = (*address, "Only you use this sign-in.", _where(card, agent), *readers)
        return f"🔌 Sign in to {name}", facts, buttons
    if not card.connects:
        facts = (*address, "Everyone who uses it through Daimon uses this key.")
        return f"🔑 The shared key for {name}", facts, buttons
    approves = (card.approves or (_WAITS_IF,)) if card.admin and card.choice != "me" else ()
    return f"🔌 Connect {name}?", (*address, _where(card, agent), *readers, *approves), buttons


def applied(
    kind: str, shown: Mapping[str, Any] | None, *, name: str, agent: str
) -> tuple[str, ...]:
    """The card after its press did what it says."""
    name = plain(name)
    card = None if shown is None else Shown.model_validate(shown)
    if kind == "connection_sign_in" or card is None:
        return f"✅ You are signed in to {name}.", _where(card, agent)
    if not card.connects:
        return (f"✅ The shared key for {name} is saved.",)
    if card.choice != "everyone":
        return f"✅ {name} is connected for you.", _where(card, agent)
    if not card.admin:
        asked = "An admin has to share it, in the web app or by asking Daimon."
        return f"✅ {name} is connected.", asked, _where(card, agent)
    who = f"People in {plain(card.space)}" if card.space_id else "Everyone here"
    return f"✅ {name} is connected.", f"{who} can use it.", *(card.approves or (_WAITS,))


__all__ = [
    "CONNECT_KINDS",
    "CardAction",
    "Choice",
    "Shown",
    "actions",
    "applied",
    "plain",
    "requested",
    "shown_of",
]
