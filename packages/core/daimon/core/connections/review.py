"""What a person is offered of a connection: its tools, skills and instructions, and the level of
each tool.

A tool may do what an admin set for its name, else the default: full access for a read, ask first
for a change. A new tool or a new wording asks nobody. The server's instructions (how to use its
tools) are one more name in the listing, `INSTRUCTIONS`, which an admin can turn off. Pure, but
for `note_listing`, which records what a server lists now, and of a server that lists tools per
person (`lists_per_person`) only the levels somebody set. The tools of a server agents already
had keep, once, what they could do (`connections.move`).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Final

from daimon.core.connections import moved
from daimon.core.connections.decide import decide_call, decide_read
from daimon.core.connections.model import Level, Offered, Reach, ToolKind, lists_per_person
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connections as store
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionToolRow,
    ToolNote,
)
from daimon.core.tool_safety import ToolAnnotations, ToolSafetyPolicy, classify_tool
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

ASK_FIRST: Final = "Ask the user before using this."
ASK_FIRST_CHANGE: Final = f"{ASK_FIRST} It may change things outside this app."
"""Put before the description of a tool that asks first, in a coding tool: nothing else
enforces it there."""
LEVELS: Final[tuple[Level, ...]] = ("none", "ask", "full")
"""Every level, the strictest first."""

#: A stand-in server name, so the shared name rules in `classify_tool` never see a
#: connection's own key (which could be the name of one of Daimon's own servers).
_SERVER: Final = "connection"
_NO_POLICY: Final = ToolSafetyPolicy()

INSTRUCTIONS: Final = "Server instructions"
"""The name the server's instructions are listed under, beside its tools. No tool takes it:
a tool name has no space, and a listed tool that has it is dropped."""
INSTRUCTIONS_LIMIT: Final = 4000
"""The most characters of a server's instructions kept; the rest is cut."""

Listed = Mapping[str, JsonValue]
"""One entry of the server's `tools/list`, as sent."""


def _name(tool: Listed) -> str | None:
    name = tool.get("name")
    return name if isinstance(name, str) and name else None


def with_instructions(
    listed: Sequence[dict[str, JsonValue]], instructions: object
) -> tuple[dict[str, JsonValue], ...]:
    """The listing with the server's instructions as one more entry, cut to
    `INSTRUCTIONS_LIMIT`, where the server sent any. Never offered as a tool."""
    if not isinstance(instructions, str) or not instructions.strip():
        return tuple(listed)
    return (*listed, {"name": INSTRUCTIONS, "description": instructions[:INSTRUCTIONS_LIMIT]})


def hints_of(tool: Listed) -> ToolAnnotations | None:
    """The two hints `classify_tool` reads. Read here, not through `mcp_tool_annotations`,
    which imports the turn pipeline and that imports it back."""
    raw = tool.get("annotations")
    if not isinstance(raw, dict):
        return None
    read_only, destructive = raw.get("readOnlyHint"), raw.get("destructiveHint")
    return ToolAnnotations(
        read_only_hint=read_only if isinstance(read_only, bool) else None,
        destructive_hint=destructive if isinstance(destructive, bool) else None,
    )


def tool_kind(tool: Listed) -> ToolKind:
    """What the server's own hints say, else what its name says; anything unclear is a
    change."""
    name = _name(tool) or ""
    if name == INSTRUCTIONS:
        return "read"
    effect = classify_tool(
        _NO_POLICY,
        server_name=_SERVER,
        tool_name=name,
        annotations=hints_of(tool),
    )
    return "read" if effect == "read" else "change"


def one_per_name[T: Listed](listed: Sequence[T]) -> tuple[T, ...]:
    """The listing with the first entry of each name; an entry with no usable name, or named
    `INSTRUCTIONS`, is dropped, so every reader sees one tool per name."""
    first: dict[str, T] = {}
    for tool in listed:
        if (name := _name(tool)) is not None and name != INSTRUCTIONS:
            first.setdefault(name, tool)
    return tuple(first.values())


def tool_notes(listed: Sequence[Listed]) -> list[ToolNote]:
    """The listing as `note_tools` stores it; an entry with no usable name is left out."""
    return [
        ToolNote(
            name=name,
            kind=tool_kind(tool),
            snapshot={
                key: tool[key]
                for key in ("name", "title", "description", "inputSchema", "annotations")
                if key in tool
            },
        )
        for tool in listed
        if (name := _name(tool)) is not None
    ]


def kept_notes(conn: ConnectionRow, listed: Sequence[Listed]) -> list[ToolNote]:
    """`tool_notes` of tools that get a level: for a server that lists tools per person
    (`lists_per_person`) without their words, which are no one else's to read."""
    notes = tool_notes(listed)
    return [replace(note, snapshot={}) for note in notes] if lists_per_person(conn) else notes


def level_of(row: ConnectionToolRow) -> Level:
    """What an admin set for the tool, else the default for what it does."""
    return row.level or ("full" if row.kind == "read" else "ask")


def first_listed(
    conn: ConnectionRow, rows: Sequence[ConnectionToolRow], listed: Sequence[Listed]
) -> list[ConnectionToolRow]:
    """What is `listed` and not among the stored `rows`, as it is before an admin gives it a
    level."""
    stored = {row.name for row in rows}
    return [
        ConnectionToolRow(
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            name=note.name,
            kind=note.kind,
            level=None,
            snapshot=note.snapshot,
            noted_at=conn.created_at,
        )
        for note in tool_notes(listed)
        if note.name not in stored
    ]


def as_listed(
    conn: ConnectionRow, rows: Sequence[ConnectionToolRow], listed: Sequence[Listed]
) -> list[ConnectionToolRow]:
    """The connection's tools for the reader of this listing: the stored ones, with the kind the
    server says they have here. Of a server that lists tools per person (`lists_per_person`),
    only what is `listed`, as listed, and a stored row gives nothing but its level."""
    if lists_per_person(conn):
        levels: dict[str, Level | None] = {row.name: row.level for row in rows}
        return [
            row.model_copy(update={"level": levels.get(row.name)})
            for row in sorted(first_listed(conn, (), listed), key=lambda row: row.name)
        ]
    kinds = {_name(tool): tool_kind(tool) for tool in listed}
    return [row.model_copy(update={"kind": kinds.get(row.name, row.kind)}) for row in rows]


def usable(reach: Reach, rows: Sequence[ConnectionToolRow]) -> list[ConnectionToolRow]:
    """The tools `reach` has ask first or full access to, for a reader that does not ask the
    server."""
    if decide_read(reach).verdict != "run":
        return []
    return [row for row in rows if row.name != INSTRUCTIONS and level_of(row) != "none"]


def strictest(levels: Iterable[Level]) -> Level:
    return min(levels, key=LEVELS.index)


def _standing(tool: Listed, rows: Sequence[ConnectionToolRow]) -> Offered:
    name = _name(tool)
    assert name is not None, "callers pass only named tools"
    row = next((row for row in rows if row.name == name), None)
    schema, description, hints = (
        tool.get(key) for key in ("inputSchema", "description", "annotations")
    )
    return Offered(
        name,
        description if isinstance(description, str) else "",
        schema if isinstance(schema, dict) else {"type": "object", "properties": {}},
        tool_kind(tool),
        "ask" if row is None else level_of(row),
        hints if isinstance(hints, dict) else {},
    )


def tool_standing(
    listed: Sequence[Listed], rows: Sequence[ConnectionToolRow], name: str
) -> Offered | None:
    """The tool the server lists under `name`, for `decide_call`;
    None when the server lists none. A hidden tool is found too, so a guessed name is
    refused by the gate and not only left out of a list."""
    for tool in listed:
        if _name(tool) == name and name != INSTRUCTIONS:
            return _standing(tool, rows)
    return None


def offered(
    reach: Reach, listed: Sequence[Listed], rows: Sequence[ConnectionToolRow], *, app: bool
) -> list[Offered]:
    """The tools `reach` may call now: those `decide_call` lets run for whoever is there to say
    yes. For a coding tool (`app`), where nothing else enforces it, one that asks first says so in
    its description."""
    found: list[Offered] = []
    for tool in listed:
        name = _name(tool)
        if name is None or name == INSTRUCTIONS:
            continue
        standing = _standing(tool, rows)
        if decide_call(reach, standing, "make_change", app=app).verdict != "run":
            continue
        if app and standing.level == "ask":
            note = ASK_FIRST if standing.reads else ASK_FIRST_CHANGE
            standing = replace(standing, description=f"{note} {standing.description}".rstrip())
        found.append(standing)
    return found


def instructions(
    reach: Reach, listed: Sequence[Listed], rows: Sequence[ConnectionToolRow]
) -> str | None:
    """The server's instructions where `reach` may read the connection and no admin turned
    them off; else None."""
    if decide_read(reach).verdict != "run":
        return None
    sent = next((tool for tool in listed if _name(tool) == INSTRUCTIONS), None)
    if sent is None:
        return None
    standing = _standing(sent, rows)
    return standing.description if standing.level == "full" else None


async def _keep_as_found(
    session: AsyncSession, conn: ConnectionRow, listed: Sequence[Listed], now: datetime
) -> None:
    """The first listing of a connection made from a server agents already had: until
    `approve_until` each tool keeps what it could do that day. After it, one that ran without a
    question takes the default."""
    until = await store.end_approve_until(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    rows = await moves.list_moves(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if until is None or not rows:
        return
    tools = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    chosen = {tool.name for tool in tools if tool.level is not None}
    for tool in listed:
        if (name := _name(tool)) is None or name in chosen:
            continue
        level = "full" if name == INSTRUCTIONS else moved.level(rows, name, hints_of(tool))
        if level != "full" or now < until:
            await store.note_tools(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                listed=kept_notes(conn, [tool]),
            )
            await store.set_level(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                name=name,
                level=level,
            )


async def note_listing(
    session: AsyncSession,
    conn: ConnectionRow,
    listed: Sequence[Listed],
    *,
    now: datetime | None = None,
) -> None:
    """Record what the server lists now. A listing for one person (`lists_per_person`) is not
    kept."""
    if not lists_per_person(conn):
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, listed=tool_notes(listed)
        )
    if conn.approve_until is not None:
        await _keep_as_found(session, conn, listed, now or datetime.now(UTC))


__all__ = [
    "ASK_FIRST",
    "ASK_FIRST_CHANGE",
    "INSTRUCTIONS",
    "INSTRUCTIONS_LIMIT",
    "LEVELS",
    "Listed",
    "as_listed",
    "first_listed",
    "instructions",
    "kept_notes",
    "level_of",
    "note_listing",
    "offered",
    "one_per_name",
    "strictest",
    "tool_kind",
    "tool_notes",
    "tool_standing",
    "usable",
    "with_instructions",
]
