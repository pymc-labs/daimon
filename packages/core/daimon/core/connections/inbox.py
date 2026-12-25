"""The read side of connection requests, shared by the web list, the chat tools and the cards.

One read gives a request with what a person needs to decide it (the connection, the share, its
Space, the tools or skills it names), `detail` says what it asks in a few words, and `told`
says what its requester hears once it is decided.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, Literal, cast

from daimon.core.connections import review
from daimon.core.connections.people import ONE_PERSON
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionSkillRow,
    ConnectionToolRow,
    Level,
    ShareRow,
)
from daimon.core.stores.spaces import space_ids
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The words for each level a tool can have, in a list and on a card.
LEVEL: Final[dict[Level, str]] = {"none": "No access", "ask": "Ask first", "full": "Full access"}
_TOOLS_WITH: Final[tuple[tuple[Level, str], ...]] = (
    ("full", "with full access"),
    ("ask", "that ask first"),
    ("none", "with no access"),
)
#: Before the tools a first share approves.
TOOLS_IT_APPROVES: Final = "Tools it approves"


@dataclass(frozen=True, slots=True)
class Asked:
    """A request with what a decision needs. `name` is the connection's name, or the agent's
    for an agent share. `space` names the Space a share is for. `first_share` is true while no
    tool of the connection was reviewed: approving also approves the tools it names. `tools` and
    `skills` are the waiting ones a `tools`, `skills` or first share request names, as it named
    them, each tool with the level an approval gives it."""

    request: ConnectionRequestRow
    connection: ConnectionRow | None
    share: ShareRow | None
    name: str
    space: str | None
    first_share: bool
    tools: tuple[ConnectionToolRow, ...]
    skills: tuple[ConnectionSkillRow, ...]


def named(request: ConnectionRequestRow, key: Literal["tools", "skills"]) -> dict[str, str]:
    """What a request names: each wording's digest with its tool's name, or
    each skill with the digest it showed."""
    held: object = request.payload.get(key)
    if not isinstance(held, dict):
        return {}
    return {str(name): str(digest) for name, digest in cast("dict[object, object]", held).items()}


def name_of(request: ConnectionRequestRow, connection: ConnectionRow | None) -> str:
    return connection.name if connection else str(request.payload.get("agent") or "The agent")


async def open_requests(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> list[Asked]:
    """The open requests of a workspace, oldest first."""
    async with sessions() as session:
        return await _asked(session, tenant_id, await queue.list_open(session, tenant_id=tenant_id))


async def asked(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, request_id: uuid.UUID
) -> Asked | None:
    """One request in any state, or None when it is gone."""
    async with sessions() as session:
        request = await queue.get_request(session, tenant_id=tenant_id, request_id=request_id)
        return None if request is None else (await _asked(session, tenant_id, [request]))[0]


async def _asked(
    session: AsyncSession, tenant_id: uuid.UUID, requests: list[ConnectionRequestRow]
) -> list[Asked]:
    connections = {c.id: c for c in await store.list_connections(session, tenant_id=tenant_id)}
    shares = await store.list_shares(session, tenant_id=tenant_id)
    by_id = {s.id: s for s in shares}
    space_names = (
        {id_: label for label, id_ in (await space_ids(session, tenant_id=tenant_id)).named.items()}
        if any(s.space_id for s in shares)
        else {}
    )
    out: list[Asked] = []
    for request in requests:
        conn = connections.get(request.connection_id) if request.connection_id else None
        share = by_id.get(request.share_id) if request.share_id else None
        first_share = (
            conn is not None
            and share is not None
            and share.state == "pending"
            and not conn.reviewed
        )
        tools: tuple[ConnectionToolRow, ...] = ()
        skills: tuple[ConnectionSkillRow, ...] = ()
        if conn is not None and (request.kind == "tools" or first_share):
            shown = named(request, "tools")
            rows = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
            tools = tuple(t for t in review.waiting(rows) if t.digest in shown)
        if conn is not None and request.kind == "skills":
            shown = named(request, "skills")
            skills = tuple(
                s
                for s in await store.list_skills(
                    session, tenant_id=tenant_id, connection_id=conn.id
                )
                if s.state == "waiting" and shown.get(s.uri) == s.digest
            )
        out.append(
            Asked(
                request=request,
                connection=conn,
                share=share,
                name=name_of(request, conn),
                space=space_names.get(share.space_id) if share and share.space_id else None,
                first_share=first_share,
                tools=tools,
                skills=skills,
            )
        )
    return out


def _groups(tools: Sequence[ConnectionToolRow]) -> list[tuple[Level, str, list[str]]]:
    """The tool names of each level that has any, a change that gets full access first."""
    groups: list[tuple[Level, str, list[str]]] = []
    for level, words in _TOOLS_WITH:
        mine = [t for t in tools if t.level == level]
        alone = [t.name for t in mine if level == "full" and t.kind == "change"]
        names = [f"{name} (changes things)" for name in alone]
        names += [t.name for t in mine if t.name not in alone]
        if names:
            groups.append((level, words, list(dict.fromkeys(names))))
    return groups


def tool_lines(label: str, tools: Sequence[ConnectionToolRow]) -> list[str]:
    """`label` with the tools of each level on a line of its own. A change that gets full access
    comes first and says so, so no cut or long list hides it."""
    return [f"{label} {words}: {', '.join(names)}" for _, words, names in _groups(tools)]


def whole_names(names: Sequence[str], room: int) -> list[list[str]]:
    """`names` in lines of at most `room` characters, none cut; a name too long stands alone."""
    lines: list[list[str]] = []
    size = 0
    for name in names:
        if not lines or size + len(name) + 2 > room:
            lines.append([])
            size = 0
        lines[-1].append(name)
        size += len(name) + 2
    return lines


@dataclass(frozen=True, slots=True)
class ToolsShown:
    """Tool lines cut to what a card carries: `more` tools are left out, `full_cut` when one of
    them would get full access."""

    lines: list[str]
    more: int
    full_cut: bool


def tools_shown(label: str, tools: Sequence[ConnectionToolRow], room: int) -> ToolsShown:
    """`tool_lines` with each line cut after the last whole name that fits in `room`."""
    lines: list[str] = []
    more, full_cut = 0, False
    for level, words, names in _groups(tools):
        head = f"{label} {words}: "
        (first, *_) = whole_names(names, room - len(head))
        lines.append(head + ", ".join(first))
        left = len(names) - len(first)
        more += left
        full_cut = full_cut or (left > 0 and level == "full")
    return ToolsShown(lines, more, full_cut)


def tool_line_parts(label: str, tools: Sequence[ConnectionToolRow], room: int) -> list[str]:
    """Every tool, in lines of at most `room` characters; a level longer than that goes on
    over several."""
    return [
        f"{label} {words}: {', '.join(part)}"
        for _, words, names in _groups(tools)
        for part in whole_names(names, room - len(label) - len(words) - 3)
    ]


def audience(entry: Asked, *, who: str | None = None) -> str:
    """Who a share is for. `who` is the adapter's name for the one person it names."""
    if entry.share is None:
        return "A share"
    match entry.share.audience:
        case "everyone":
            return "Everyone"
        case "space":
            return entry.space or "A Space"
        case "person":
            return who or ONE_PERSON


def detail(entry: Asked, *, who: str | None = None) -> str:
    """What the request asks, in a few words; a first share names the tools it approves
    on a second line."""
    request = entry.request
    match request.kind:
        case "share":
            return "\n".join(
                [audience(entry, who=who), *tool_lines(TOOLS_IT_APPROVES, entry.tools)]
            )
        case "tools":
            return "\n".join(tool_lines("New tools", entry.tools))
        case "skills":
            return ", ".join(s.name for s in entry.skills)
    return ""


def told(request: ConnectionRequestRow, name: str) -> str:
    """What the requester is told once the request is decided."""
    approved = request.state == "approved"
    match request.kind:
        case "share":
            if approved:
                return f"Your request to share {name} was approved."
            return f"Your request to share {name} was declined. Ask an admin."
        case "tools":
            if approved:
                return f"The new tools of {name} were approved."
            return f"The new tools of {name} stay off until an admin approves them."
        case "skills":
            if approved:
                return f"The new skills of {name} were approved."
            return f"The new skills of {name} stay hidden until an admin approves them."
    return ""


__all__ = [
    "LEVEL",
    "TOOLS_IT_APPROVES",
    "Asked",
    "asked",
    "audience",
    "detail",
    "name_of",
    "named",
    "open_requests",
    "told",
    "tool_lines",
]
