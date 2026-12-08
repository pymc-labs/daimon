"""Who asks a person before a tool the owner's rule decides runs, on one path.

A tool the owner's rule asks on, with its feature on and a person there, is asked by
exactly one of two: the server's stored card (`daimon.core.host_calls`), or the session's
own pause, which Daimon's in-turn card answers. A path that can do neither refuses the
call. `owner_asks` decides which, once; every builder of a session's tools, and the
server when a call arrives, reads its answer and none decides on its own.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE

Asker = Literal["server", "session", "today", "refuse"]
"""Who asks on a path: the server's stored card, the session's own pause, nobody (no
person is there, so today's rule decides the call), or nobody can and the call is refused."""

NO_ASK_TEXT: Final[str] = (
    "This needs a yes from the person who asked, and there is no way to ask them from "
    "here, so nothing ran. Tell them it can't be done from here."
)
"""To the agent, as the tool's error, on a path where neither can ask."""


def owner_proxy_refusal(name: str) -> str:
    """To the agent, for a call the owner's rule decides sent through `call_tool` where the
    session can pause: the pause is on the tool's own name, so the proxy would go round it."""
    return (
        f"Call {name} directly, not through call_tool: it is listed under its own name so "
        "the person can approve it. Nothing was done."
    )


@dataclass(frozen=True, slots=True)
class AskPath:
    """The facts of one path that say who can ask a person."""

    attended: bool
    """A person may be waiting on this path. A path nobody watches, and a person's own
    client, where the person is the caller, are not asked."""
    server_asks: bool
    """The server's stored card can tie this path's calls to the person who asked."""
    session_pauses: bool
    """The session can hold a tool until Daimon's in-turn card is answered."""


def asker(path: AskPath) -> Asker:
    """Who asks on `path` for a tool whose every part is on the owner's rule."""
    if not path.attended:
        return "today"
    if path.server_asks:
        return "server"
    return "session" if path.session_pauses else "refuse"


def chat_session_path(*, names_conversation: bool) -> AskPath:
    """A chat session's path on Managed Agents: the server asks only when its credential
    names its conversation; the session can always pause."""
    return AskPath(attended=True, server_asks=names_conversation, session_pauses=True)


NOBODY_WATCHES: Final = AskPath(attended=False, server_asks=False, session_pauses=True)
"""A routine, a workflow step or another run nobody watches: today's verdict decides."""
PROVIDER_HOST: Final = AskPath(attended=True, server_asks=True, session_pauses=False)
"""A turn on OpenAI or Gemini: its credential has no card of its own, so the server asks
every call (`HostCallGate.ask`)."""
HARNESS: Final = AskPath(attended=True, server_asks=False, session_pauses=True)
"""The self-hosted harness: the server never asks its credential; its host policy pauses
the tool for Daimon's in-turn card (`host_tool_policy`)."""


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


@dataclass(frozen=True, slots=True)
class OwnerAsks:
    """What one path does with each tool the owner's rule decides there: each is in at
    most one set, and with a person there, in exactly one."""

    server: frozenset[str] = frozenset()
    """Asked by the server's stored card; the session does not pause on them."""
    paused: frozenset[str] = frozenset()
    """On the session's pause list; Daimon's in-turn card asks."""
    refused: frozenset[str] = frozenset()
    """Neither can ask here: every call is refused with `NO_ASK_TEXT`."""

    def refusal(self, name: str) -> str | None:
        """What the agent is told for a call of `name` here; None when it may go on."""
        return NO_ASK_TEXT if name in self.refused else None


NO_OWNER_ASKS: Final = OwnerAsks()
"""A path where the owner's rule decides nothing: its lists are today's."""


def owner_asks(owner: OwnerTools, path: AskPath) -> OwnerAsks:
    """Who asks for each of `owner` on `path`: the one decision every site reads.

    A tool only some of whose parts are marked stays on the session's pause list where
    the session can pause, so today's part keeps its own card; the server, seeing that
    pause, does not ask again. Where the session cannot pause, the server asks each call
    on its part's rule."""
    who = asker(path)
    if not owner or who == "today":
        return OwnerAsks()
    if who == "server":
        server = owner.whole if path.session_pauses else owner.tools
        rest = owner.tools - server
        return OwnerAsks(server=server, paused=rest)
    if who == "session":
        return OwnerAsks(paused=owner.tools)
    return OwnerAsks(refused=owner.tools)
