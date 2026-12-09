"""Who asks a person before a tool the owner's rule decides runs, on one path.

The server's stored card (`daimon.core.host_calls`) is the only proof that a person said
yes to such a call: a session's pause never is. `asker` reads a path's facts once. When a
call arrives, the server asks on its stored card where it can name the person who asked,
from a place it has authenticated, and refuses with the path's own `refusal` where it
cannot (`mcp_identity._owner_dispatch`). Apart from that, a session leaves off its pause
list the tools the server asks for whole (`server_asked`), so a call is asked once.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE

Asker = Literal["server", "today", "refuse"]
"""Who asks on a path: the server's stored card; nobody, as no person is there, so
today's rule decides the call; or nobody can, and the call is refused."""

NEW_CONVERSATION_TEXT: Final[str] = (
    "This needs a yes from the person who asked, and this conversation can't ask them for "
    "it, so nothing ran.\nAsk them to start a new conversation and send the request again."
)
"""To the agent, for a chat whose credential names no conversation: one from before the
server could tie a call to its conversation. A new conversation's credential names it."""

NO_TURN_TEXT: Final[str] = (
    "This needs a yes from the person who asked, and I can't tell which of their messages "
    "it is for, so nothing ran.\nAsk them to send the request again."
)
"""To the agent, for a chat whose credential names its conversation when no message is
being answered there and nothing proves nobody watches: a new message is one to ask on."""

HARNESS_TEXT: Final[str] = (
    "This needs a yes from the person who asked, and this agent can't ask for one yet, "
    "so nothing ran.\nTell them it can't be done with this agent yet, and that an admin "
    "or an owner can help."
)
"""To the agent, on the self-hosted harness, whose credential names no conversation."""


def owner_proxy_refusal(name: str) -> str:
    """To the agent, for a call the owner's rule decides sent through `call_tool`: the
    server asks for the tool by its own name, which the agent is shown."""
    return (
        "Nothing ran: this tool asks the person first, so it can't be called through "
        f"call_tool.\nCall {name} directly; it is listed under its own name."
    )


@dataclass(frozen=True, slots=True)
class AskPath:
    """The facts of one path that say who can ask a person."""

    attended: bool
    """A person may be waiting on this path. A path nobody watches, and a person's own
    client, where the person is the caller, are not asked. A chat credential's path is
    attended: the server takes a call on it as nobody's only where the credential or the
    turn it names proves so (`HostCallGate.nobody_watches`)."""
    session_pauses: bool = False
    """The session also holds tools until Daimon's in-turn card is answered, so a tool the
    server asks for is left off that list: one card."""
    refusal: str | None = None
    """Set only on an attended path whose calls the server cannot tie to the person who
    asked: the call is refused, and this is what the agent is told. Unset, the server
    asks on its stored card."""


def asker(path: AskPath) -> Asker:
    """Who asks on `path` for a call the owner's rule decides."""
    if not path.attended:
        return "today"
    return "server" if path.refusal is None else "refuse"


def chat_session_path(*, names_conversation: bool) -> AskPath:
    """A Managed Agents chat's path: the server asks only when its credential names its
    conversation, as it then knows whose conversation the call is from."""
    return AskPath(
        attended=True,
        session_pauses=True,
        refusal=None if names_conversation else NEW_CONVERSATION_TEXT,
    )


OWN_CLIENT: Final = AskPath(attended=False)
"""A person's own MCP client or the CLI: no chat agent, as the person is the caller."""
NOBODY_WATCHES: Final = AskPath(attended=False, session_pauses=True)
"""A routine, a workflow step or another run nobody watches: today's verdict decides."""
PROVIDER_HOST: Final = AskPath(attended=True)
"""A turn on OpenAI or Gemini: its credential names its conversation and has no card of
its own, so the server asks every call (`HostCallGate.ask`)."""
HARNESS: Final = AskPath(attended=True, session_pauses=True, refusal=HARNESS_TEXT)
"""The self-hosted harness: its credential names no conversation, so the server cannot
ask, and refuses."""


@dataclass(frozen=True, slots=True)
class OwnerTools:
    """The tools the owner's rule decides at one place: its feature is on there, and the
    tool, or a part of it, is marked."""

    tools: frozenset[str] = frozenset()
    whole: frozenset[str] = frozenset()
    """Of `tools`, those whose every part (or the tool, with no parts) is marked."""

    def __bool__(self) -> bool:
        return bool(self.tools)


NO_OWNER_TOOLS: Final = OwnerTools()


def owner_tools_on(on: frozenset[str], *, table: Mapping[str, Described] = TABLE) -> OwnerTools:
    """The tools of `table` the owner's rule decides where the features `on` are on.

    `table` is where Daimon's own tools are described; only a test passes its own."""
    marked = {
        name: [part.rule == "owner" for part in described.parts] or [described.rule == "owner"]
        for name, described in table.items()
        if described.owner_feature in on
    }
    return OwnerTools(
        tools=frozenset(name for name, marks in marked.items() if any(marks)),
        whole=frozenset(name for name, marks in marked.items() if all(marks)),
    )


OWNER_RULE_TOOLS: Final[frozenset[str]] = owner_tools_on(
    frozenset(key for described in TABLE.values() if (key := described.owner_feature))
).tools
"""Every tool with a part the owner's rule may decide, its feature on or not: each is
listed by its own name, as the server refuses it through `call_tool`."""


def server_asked(owner: OwnerTools, path: AskPath) -> frozenset[str]:
    """Of `owner`, the tools a session on `path` leaves off its pause list: those the
    server's stored card asks for whole, where the session also pauses, as a pause would
    only add a second card. Nothing is added: a pause is never proof of a yes.

    A tool only some of whose parts are marked stays on the pause list, so its other
    parts keep today's card; a call on its marked part goes on to the server without one
    (`approvals._server_asks_owner`)."""
    return owner.whole if path.session_pauses and asker(path) == "server" else frozenset()
