"""What a connection's request card shows, kept with the card (`credential_requests.shown`).

The card is drawn from the saved rows alone, in the chat apps and the web app alike, and a press
does what `Shown` says it does: it is what the person agreed to. Words from a server are plain
text here, cut short.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Final, Literal

from daimon.core.stores.connections import SignIn
from daimon.core.stores.domain import CredentialRequestRow
from pydantic import BaseModel, ConfigDict

#: The kinds of request card a connection has.
CONNECT_KINDS: Final = frozenset({"connect", "connection_sign_in"})

_NAME_CHARS: Final = 64
_ALONE: Final = "Only you have it."


class Shown(BaseModel):
    """What one card says. `connects` is False for a card that only asks for a new shared key.
    `needs` is what the person enters or does, None when a press is enough. `address` is the
    address, or the host of one the card keeps short. `conversation` is the private chat the
    card is in, None in a room: there the press is also their yes to the agent using it."""

    model_config = ConfigDict(frozen=True)

    sign_in: SignIn
    address: str
    needs: Literal["key", "sign_in"] | None = None
    connects: bool = True
    conversation: str | None = None


def plain(text: str, limit: int = _NAME_CHARS) -> str:
    """Text a server or a model chose, as plain words on a card."""
    return re.sub(r"\s+", " ", re.sub(r"[^\w .:/+-]", "", text)).strip()[:limit]


def shown_of(row: CredentialRequestRow) -> Shown | None:
    return None if row.shown is None else Shown.model_validate(row.shown)


def _where(shown: Shown | None, agent: str) -> str:
    """Where the agent may use it after the press."""
    if shown is None or shown.conversation is None:
        return f"{agent} asks you before it uses your sign-in."
    return f"{agent} can use it in this chat until tomorrow."


def requested(
    kind: str, shown: Mapping[str, Any] | None, *, name: str, agent: str
) -> tuple[str, tuple[str, ...], str]:
    """The open card: its headline, its facts and its button."""
    card = None if shown is None else Shown.model_validate(shown)
    name = plain(name)
    address = () if card is None else (f"Address: {card.address}",)
    if kind == "connection_sign_in" or card is None:
        facts = (*address, "Only you use this sign-in.", _where(card, agent))
        return f"🔌 Sign in to {name}", facts, "🔗 Get my sign-in link"
    if not card.connects:
        facts = (*address, "Everyone who uses it through Daimon uses this key.")
        return f"🔑 The shared key for {name}", facts, "🔐 Enter it privately"
    button = {"key": "🔐 Enter the key privately", "sign_in": "🔗 Sign in"}.get(
        card.needs or "", "Connect"
    )
    return f"🔌 Connect {name}", (*address, *_use(card, agent)), button


def _use(card: Shown, agent: str) -> tuple[str, str]:
    if card.conversation is None:
        return _ALONE, f"{agent} can use it in a private chat with you."
    return _ALONE, _where(card, agent)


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
    return f"✅ {name} is connected.", *_use(card, agent)


__all__ = ["CONNECT_KINDS", "Shown", "applied", "plain", "requested", "shown_of"]
