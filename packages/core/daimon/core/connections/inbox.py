"""The read side of connection requests, shared by the web list, the chat tools and the cards.

One read gives a request with what a person needs to decide it (the connection, the share, its
Space, the tools or skills it names), `detail` says what it asks in a few words, and `told`
says what its requester hears once it is decided.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Final, Literal, cast

from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connections import (
    Changes,
    ConnectionRow,
    ConnectionSkillRow,
    ConnectionToolRow,
    ShareRow,
)
from daimon.core.stores.spaces import space_ids
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The words for each changes setting, in a list and on a card.
CHANGES_LABEL: Final[dict[str, str]] = {
    "reads": "Reads only",
    "ask": "Changes ask first",
    "allowed": "Changes allowed",
}
#: Before the tools a first share approves.
TOOLS_IT_APPROVES: Final = "Tools it approves"
#: What a connection does under each setting, for "<name> can now ...".
CHANGES_WORDS: Final[dict[Changes, str]] = {
    "reads": "only read",
    "ask": "change things after asking",
    "allowed": "change things",
}


@dataclass(frozen=True, slots=True)
class Asked:
    """A request with what a decision needs. `name` is the connection's name, or the agent's
    for an agent share. `agent` names the agent a connection is asked for, `space` the Space a
    share is for. `first_share` is true while no tool of the connection was reviewed: approving
    also approves the tools it names. `tools`
    and `skills` are the waiting ones a `tools`, `skills`, `agent` or first share request names,
    as it named them."""

    request: ConnectionRequestRow
    connection: ConnectionRow | None
    share: ShareRow | None
    name: str
    space: str | None
    first_share: bool
    tools: tuple[ConnectionToolRow, ...]
    skills: tuple[ConnectionSkillRow, ...]

    @property
    def agent(self) -> str | None:
        """The agent an `agent` request is for, as its asker knew it."""
        return str(self.request.payload.get("agent")) if self.request.agent_id else None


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
        if conn is not None and (request.kind in ("tools", "agent") or first_share):
            shown = named(request, "tools")
            tools = tuple(
                t
                for t in await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
                if t.state == "waiting" and t.digest in shown
            )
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


def tool_list(tools: Iterable[ConnectionToolRow]) -> str:
    """Each tool with the kind an approval gives it; the server's instructions have none."""
    return ", ".join(
        t.name if t.name == INSTRUCTIONS else f"{t.name} ({t.kind or t.suggested})" for t in tools
    )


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
            return who or "One person"


def detail(entry: Asked, *, who: str | None = None) -> str:
    """What the request asks, in a few words; a first share names the tools it approves
    on a second line."""
    request = entry.request
    match request.kind:
        case "share":
            said = audience(entry, who=who)
            return f"{said}\n{TOOLS_IT_APPROVES}: {tool_list(entry.tools)}" if entry.tools else said
        case "changes":
            return CHANGES_LABEL.get(str(request.payload.get("changes")), "")
        case "tools":
            return tool_list(entry.tools)
        case "skills":
            return ", ".join(s.name for s in entry.skills)
        case "agent":
            said = f"{entry.agent}"
            return f"{said}\n{TOOLS_IT_APPROVES}: {tool_list(entry.tools)}" if entry.tools else said
    return ""


def told(request: ConnectionRequestRow, name: str) -> str:
    """What the requester is told once the request is decided."""
    approved = request.state == "approved"
    match request.kind:
        case "share":
            if approved:
                return f"Your request to share {name} was approved."
            return f"Your request to share {name} was declined. Ask an admin."
        case "changes":
            wanted = request.payload.get("changes")
            if approved and wanted in CHANGES_WORDS:
                return f"{name} can now {CHANGES_WORDS[wanted]}."
            return f"Your request to change {name} was declined. Ask an admin."
        case "tools":
            if approved:
                return f"The new tools of {name} were approved."
            return f"The new tools of {name} stay off until an admin approves them."
        case "skills":
            if approved:
                return f"The new skills of {name} were approved."
            return f"The new skills of {name} stay hidden until an admin approves them."
        case "agent":
            to = request.payload.get("agent")
            if approved:
                return f"{to} can use {name} now."
            return f"Your request to give {name} to {to} was declined. Ask an admin."
    return ""


__all__ = [
    "CHANGES_LABEL",
    "CHANGES_WORDS",
    "TOOLS_IT_APPROVES",
    "Asked",
    "asked",
    "audience",
    "detail",
    "name_of",
    "named",
    "open_requests",
    "told",
    "tool_list",
]
