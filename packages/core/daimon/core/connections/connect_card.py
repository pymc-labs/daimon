"""What a connection's request card shows, kept with the card (`credential_requests.shown`).

The card is drawn from the saved rows alone, in the chat apps and the web app alike, and a press
does what `Shown` says it does: it is what the person agreed to. Words from a server are plain
text here, cut short.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any, Final, Literal

from daimon.core.stores.connections import SignIn, ToolKind, ToolNote
from daimon.core.stores.domain import CredentialRequestRow
from pydantic import BaseModel, ConfigDict

#: The kinds of request card a connection has.
CONNECT_KINDS: Final = frozenset({"connect", "connection_sign_in"})

Standing = Literal["admin", "owner", "member"]
"""What the asker may do for the agent: approve tools, change the agent, or neither."""

Result = Literal["everyone", "admin_asked", "admin_gives", "approve_next", "key_saved"]
"""How a press ended: everyone who uses the agent can use it; the asker can, and an admin is
asked about its tools (`approve_next`: the asker, who is one); an admin is asked to give it; or
only a key was saved."""

_TOOL_CHARS: Final = 1500
_NAME_CHARS: Final = 64
_HERE: Final = "You can use it in this chat at once."


class ShownTool(BaseModel):
    """One wording the card names. The press approves it only while the server still sends it."""

    model_config = ConfigDict(frozen=True)

    name: str
    digest: str
    suggested: ToolKind


class Shown(BaseModel):
    """What one card says. `gives` is False for a card that only asks for a new shared key.
    `needs` is what the person enters or does, None when a press is enough. `tools` are all
    `count` of the tools that wait, or none where they do not fit. `address` is the address, or
    the host of one the card keeps short. `account` is whose account a signed connection uses.
    `conversation` is the private chat of someone who may not change the agent: their press is
    also their yes there. `result` comes with the press."""

    model_config = ConfigDict(frozen=True)

    sign_in: SignIn
    standing: Standing
    address: str
    needs: Literal["key", "sign_in"] | None = None
    gives: bool = True
    ready: bool = False
    tools: tuple[ShownTool, ...] = ()
    count: int = 0
    account: str | None = None
    conversation: str | None = None
    result: Result | None = None

    @property
    def approves(self) -> bool:
        """Whether the press approves the tools on the card for everyone who uses the agent."""
        return self.gives and self.standing == "admin" and self.needs is None and bool(self.tools)


def plain(text: str, limit: int = _NAME_CHARS) -> str:
    """Text a server or a model chose, as plain words on a card."""
    return re.sub(r"\s+", " ", re.sub(r"[^\w .:/+-]", "", text)).strip()[:limit]


def _names(tools: Iterable[ShownTool], kind: ToolKind) -> str:
    return ", ".join(plain(tool.name) or "?" for tool in tools if tool.suggested == kind)


def shown_tools(notes: Iterable[ToolNote]) -> tuple[tuple[ShownTool, ...], int]:
    """The tools for a card and how many there are; none of them where their names do not fit,
    since a card never approves what it does not name."""
    tools = tuple(ShownTool(name=n.name, digest=n.digest, suggested=n.suggested) for n in notes)
    fits = sum(len(plain(tool.name)) + 2 for tool in tools) <= _TOOL_CHARS
    return (tools if fits else ()), len(tools)


def shown_of(row: CredentialRequestRow) -> Shown | None:
    return None if row.shown is None else Shown.model_validate(row.shown)


def _tool_lines(shown: Shown) -> tuple[str, ...]:
    if not shown.count:
        return ()
    if not shown.tools:
        return (f"It has {shown.count} tools. An admin checks them after.",)
    kinds: Mapping[str, str] = {
        "Tools that read": _names(shown.tools, "read"),
        "Tools that change things": _names(shown.tools, "change"),
    }
    return tuple(f"{label}: {names}" for label, names in kinds.items() if names)


def _who(shown: Shown, agent: str) -> str:
    match shown.sign_in:
        case "person":
            return f"Each person who uses {agent} signs in with their own account."
        case "signed":
            return f"Each person who uses {agent} uses their own account."
        case "key":
            return f"Everyone who uses {agent} uses it with one shared key."
        case "none":
            return f"Everyone who uses {agent} can use it."


def _admin(shown: Shown, agent: str) -> tuple[str, ...]:
    """Whether an admin has a part in it."""
    if shown.standing == "member":
        asked = f"An admin is asked to give it to {agent}."
        return (asked,) if shown.conversation is None else (_HERE, asked)
    if shown.ready:
        return ()
    if shown.approves:
        return ("You approve the tools below for them.",)
    if shown.standing == "admin":
        return ("You can use it at once. You approve its tools for everyone else after.",)
    return ("You can use it at once. An admin is asked to approve its tools for everyone else.",)


def requested(
    kind: str, shown: Mapping[str, Any] | None, *, name: str, agent: str
) -> tuple[str, tuple[str, ...], str]:
    """The open card: its headline, its facts and its button."""
    card = None if shown is None else Shown.model_validate(shown)
    name = plain(name)
    if kind == "connection_sign_in" or card is None:
        if card is not None and card.needs is None:
            account = () if card.account is None else (f"Account: {card.account}",)
            facts = (f"Address: {card.address}", *account)
            return f"🔌 Let {agent} use {name} as you", facts, "Use my account"
        facts = (
            *(() if card is None else (f"Address: {card.address}",)),
            f"Only you use this sign-in, through {agent}.",
        )
        return f"🔌 Sign in to {name}", facts, "🔗 Get my sign-in link"
    if not card.gives:
        facts = (f"Address: {card.address}", "Everyone who uses it through Daimon uses this key.")
        return f"🔑 The shared key for {name}", facts, "🔐 Enter it privately"
    facts = (
        f"Address: {card.address}",
        _who(card, agent),
        *_admin(card, agent),
        *(() if card.account is None else (f"Account: {card.account}",)),
        *_tool_lines(card),
    )
    if card.needs == "key":
        button = "🔐 Enter the key privately"
    elif card.needs == "sign_in":
        button = "🔗 Sign in"
    else:
        asks = card.standing == "member" and card.conversation is None
        button = "Ask an admin" if asks else "Connect"
    return f"🔌 Connect {name} to {agent}", facts, button


def applied(
    kind: str, shown: Mapping[str, Any] | None, *, name: str, agent: str
) -> tuple[str, ...]:
    """The card after its press did what it says."""
    name = plain(name)
    result = None if shown is None else Shown.model_validate(shown).result
    if kind == "connection_sign_in":
        return (f"✅ {agent} can use {name} as you.",)
    if result == "key_saved":
        return (f"✅ The shared key for {name} is saved.",)
    if result == "admin_gives" and shown is not None and shown.get("conversation"):
        return (
            f"✅ {name} is connected.",
            "You can use it in this chat now.",
            f"An admin was asked to give it to {agent}.",
        )
    if result == "admin_gives":
        return (
            f"✅ An admin was asked to give {name} to {agent}.",
            f"{agent} can use it when they approve.",
        )
    after = {
        "everyone": f"Everyone who uses {agent} can use it.",
        "admin_asked": "You can use it now. An admin approves its tools for everyone else.",
        "approve_next": "You can use it now. Next, you approve its tools for everyone else.",
    }.get(result or "", "You can use it now.")
    return (f"✅ {name} is connected to {agent}.", after)


__all__ = [
    "CONNECT_KINDS",
    "Result",
    "Shown",
    "ShownTool",
    "Standing",
    "applied",
    "plain",
    "requested",
    "shown_of",
    "shown_tools",
]
