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

from daimon.core.notice_facts import brief
from daimon.core.stores.connections import SignIn
from daimon.core.stores.domain import CredentialRequestRow
from pydantic import BaseModel, ConfigDict

#: The kinds of request card a connection has.
CONNECT_KINDS: Final = frozenset({"connect", "connection_sign_in"})

Choice = Literal["everyone", "me", "cancel"]
"""What a press on a card that connects a server answers: it is for everyone (or the room's
Space), for the presser alone, or nothing."""

_NAME_CHARS: Final = 64
_YOURS: Final = "Your agents and coding tools can use it until you stop it."
_SHARED_KEY: Final = "If you share it, the others use this key too."
_HERE: Final = re.compile(r"\b([Ee]veryone) here\b")


class CardAction(NamedTuple):
    """One button; `choice` is None on a card with one. `in_place` where a press is all it takes:
    no form and no link of its presser's own follows it."""

    label: str
    choice: Choice | None = None
    in_place: bool = False


class Shown(BaseModel):
    """What one card says. `connects` is False for a card that only asks for a new shared key.
    `needs` is what the person enters or does, None when a press is enough. `readers` says who can
    read the answers where they ask. `space_id` and `space` are what "everyone" is in a room of one
    Space; `team` is False for a guest, who may share with nobody wider than named people, and
    `admin` keeps for the press that an admin asked.
    `choice` is what they pressed, kept while they enter a key or
    sign in. `pressed` and `pressed_at` are a press that is being answered (`connect.hold`)."""

    model_config = ConfigDict(frozen=True)

    sign_in: SignIn
    address: str
    needs: Literal["key", "sign_in"] | None = None
    connects: bool = True
    readers: str | None = None
    space_id: uuid.UUID | None = None
    space: str = ""
    team: bool = True
    admin: bool = False
    choice: Literal["everyone", "me"] | None = None
    pressed: Choice | None = None
    pressed_at: datetime | None = None


def plain(text: str, limit: int = _NAME_CHARS) -> str:
    """Text a server or a model chose, as plain words on a card."""
    return re.sub(r"\s+", " ", re.sub(r"[^\w .:/+-]", "", text)).strip()[:limit]


def in_server(words: str, server: str | None) -> str:
    """`words` of a card for a direct message, where "everyone here" is everyone in `server`."""
    if server is None:
        return words
    return _HERE.sub(lambda found: f"{found[1]} in {brief(server)}", words)


def shown_of(row: CredentialRequestRow) -> Shown | None:
    return None if row.shown is None else Shown.model_validate(row.shown)


def actions(kind: str, shown: Shown | None) -> tuple[CardAction, ...]:
    """The buttons of the open card. A press is good only for one of these choices."""
    if kind == "connection_sign_in" or shown is None:
        return (CardAction("🔗 Get my sign-in link"),)
    if not shown.connects:
        return (CardAction("🔐 Enter it privately"),)
    everyone = f"For {plain(shown.space)}" if shown.space_id else "For everyone here"
    at_once = shown.needs is None
    return (
        *((CardAction(everyone, "everyone", at_once),) if shown.team else ()),
        CardAction("Only for me", "me", at_once),
        CardAction("Cancel", "cancel", True),
    )


def requested(
    kind: str, shown: Mapping[str, Any] | None, *, name: str
) -> tuple[str, tuple[str, ...], tuple[CardAction, ...]]:
    """The open card: its headline, its facts and its buttons."""
    card = None if shown is None else Shown.model_validate(shown)
    name, buttons = plain(name), actions(kind, card)
    address = () if card is None else (card.address.removeprefix("https://"),)
    readers = (card.readers,) if card is not None and card.readers else ()
    if kind == "connection_sign_in" or card is None:
        facts = (*address, "Only you use this sign-in.", _YOURS, *readers)
        return f"🔌 Sign in to {name}", facts, buttons
    if not card.connects:
        facts = (*address, "Everyone who uses it through Daimon uses this key.")
        return f"🔑 The shared key for {name}", facts, buttons
    key = (_SHARED_KEY,) if card.needs == "key" else ()
    return f"🔌 Connect {name}?", (*address, _YOURS, *key, *readers), buttons


def key_note(row: CredentialRequestRow, choice: str | None, *, server: str | None = None) -> str:
    """Who uses the key that is typed into the form behind the button `choice`. `server` is
    named in a form that opens in a direct message."""
    card, name = shown_of(row), plain(row.target)
    if card is None or not card.connects:
        return f"Everyone who uses {name} through Daimon uses this key."
    if choice != "everyone":
        return f"Only you use this key, until {name} is shared."
    return in_server(f"{_who(card)} will use this key too.", server)


def _who(card: Shown) -> str:
    return f"People in {plain(card.space)}" if card.space_id else "Everyone here"


def applied(kind: str, shown: Mapping[str, Any] | None, *, name: str) -> tuple[str, ...]:
    """The card after its press did what it says."""
    name = plain(name)
    card = None if shown is None else Shown.model_validate(shown)
    if kind == "connection_sign_in" or card is None:
        return f"✅ You are signed in to {name}.", _YOURS
    if not card.connects:
        return (f"✅ The shared key for {name} is saved.",)
    if card.choice != "everyone":
        return f"✅ {name} is connected for you.", _YOURS
    return f"✅ {name} is connected.", f"{_who(card)} can use it."


__all__ = [
    "CONNECT_KINDS",
    "CardAction",
    "Choice",
    "Shown",
    "actions",
    "applied",
    "in_server",
    "key_note",
    "plain",
    "requested",
    "shown_of",
]
