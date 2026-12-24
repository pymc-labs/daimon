"""What a person is offered of a connection: its tools, skills and instructions after an
admin's review.

Pure, but for the two writers that record what a server lists now. A tool or skill is
named by a digest of what the server says it is, so one that changes after review waits
for review again and a changed description never runs on an old approval. A server may word
a tool differently for each person: each wording is reviewed once and kept apart. The
server's instructions (how to use its tools) are reviewed as one more tool, `INSTRUCTIONS`. Tools
of a server agents already had are approved as found, once (`connections.move`).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Final

import structlog
from daimon.core.connections import moved
from daimon.core.connections.access import list_shares
from daimon.core.connections.decide import decide_call, decide_read
from daimon.core.connections.model import Level, Offered, Reach, ToolKind
from daimon.core.mcp_skills.manifest import SkillEntry
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionSkillRow,
    ConnectionToolRow,
    SkillNote,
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

log = structlog.get_logger(__name__)

INSTRUCTIONS: Final = "Server instructions"
"""The name the server's instructions are reviewed under, beside its tools. No tool takes it:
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
    `INSTRUCTIONS_LIMIT`, where the server sent any. Reviewed like a tool, never offered as one."""
    if not isinstance(instructions, str) or not instructions.strip():
        return tuple(listed)
    return (*listed, {"name": INSTRUCTIONS, "description": instructions[:INSTRUCTIONS_LIMIT]})


def digest(tool: Listed) -> str:
    """Names the tool by what the person's client is told of it (name, description and input
    schema) and by whether it reads or changes: a read that turns into a change waits again. Any
    other changed hint or title is not a change a person acts on."""
    canonical = json.dumps(
        {
            "name": tool.get("name"),
            "description": tool.get("description"),
            "inputSchema": tool.get("inputSchema"),
            "kind": tool_kind(tool),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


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


def _marked(tool: Listed) -> bool:
    """Whether the server itself says the tool only reads, or it is the server's
    instructions, which nothing runs."""
    hints = hints_of(tool)
    said = hints is not None and hints.read_only_hint is True and not hints.destructive_hint
    return said or _name(tool) == INSTRUCTIONS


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
            digest=digest(tool),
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


def _found(
    reach: Reach, tool: Listed, worded: str, rows: Sequence[ConnectionToolRow]
) -> tuple[ToolKind, Level | None]:
    """What `reach` finds the wording `worded` (its digest) to be and to do; no level while it
    waits for an admin. No access holds for every wording of a tool. The tester, who is trying the
    connection out alone, has every waiting tool: with full access where its server marks it as a
    read, as tool safety takes an attached server's word, else as a change that asks first, since
    its name is only a guess."""
    mine = [row for row in rows if row.name == _name(tool)]
    if any(row.level == "none" for row in mine):
        return tool_kind(tool), "none"
    level: Level | None = next((row.level for row in mine if row.digest == worded), None)
    if level is not None or not reach.tester:
        return tool_kind(tool), level
    return ("read", "full") if _marked(tool) else ("change", "ask")


def usable(reach: Reach, rows: Sequence[ConnectionToolRow]) -> list[ConnectionToolRow]:
    """The tools `reach` has ask first or full access to, as `offered` finds them, for a reader
    that does not ask the server: each wording noted, with the kind and level it has for them."""
    found = [(row, *_found(reach, row.snapshot, row.digest, rows)) for row in rows]
    return [
        row.model_copy(update={"kind": kind, "level": level})
        for row, kind, level in found
        if row.name != INSTRUCTIONS and level in ("ask", "full")
    ]


def proposed(row: ConnectionToolRow, rows: Sequence[ConnectionToolRow]) -> Level:
    """The level an approval gives a waiting wording: the one the tool had before it was
    reworded, else full access for a read and ask first for a change. A read that turned into a
    change, or the other way round, takes the stricter of the two."""
    usual: Level = "full" if row.kind == "read" else "ask"
    had: list[tuple[ToolKind, Level]] = [
        (r.kind, r.level) for r in rows if r.name == row.name and r.level is not None
    ]
    same: list[Level] = [level for kind, level in had if kind == row.kind]
    return strictest(same or [usual, *(level for _, level in had)])


def waiting(rows: Sequence[ConnectionToolRow]) -> list[ConnectionToolRow]:
    """The wordings waiting for an admin, each with the level an approval gives it."""
    return [
        row.model_copy(update={"level": proposed(row, rows)}) for row in rows if row.level is None
    ]


def strictest(levels: Iterable[Level]) -> Level:
    return min(levels, key=LEVELS.index)


def _standing(reach: Reach, tool: Listed, rows: Sequence[ConnectionToolRow]) -> Offered:
    name = _name(tool)
    assert name is not None, "callers pass only named tools"
    worded = digest(tool)
    kind, level = _found(reach, tool, worded, rows)
    schema, description, hints = (
        tool.get(key) for key in ("inputSchema", "description", "annotations")
    )
    return Offered(
        name,
        description if isinstance(description, str) else "",
        schema if isinstance(schema, dict) else {"type": "object", "properties": {}},
        kind,
        level,
        worded,
        hints if isinstance(hints, dict) else {},
    )


def tool_standing(
    reach: Reach, listed: Sequence[Listed], rows: Sequence[ConnectionToolRow], name: str
) -> Offered | None:
    """The tool the server lists under `name`, as `reach` finds it, for `decide_call`;
    None when the server lists none. A hidden tool is found too, so a guessed name is
    refused by the gate and not only left out of a list."""
    for tool in listed:
        if _name(tool) == name and name != INSTRUCTIONS:
            return _standing(reach, tool, rows)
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
        standing = _standing(reach, tool, rows)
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
    """The server's instructions where `reach` may read the connection and they have full
    access as they are now worded (the tester gets them unreviewed); else None."""
    if decide_read(reach).verdict != "run":
        return None
    sent = next((tool for tool in listed if _name(tool) == INSTRUCTIONS), None)
    if sent is None:
        return None
    standing = _standing(reach, sent, rows)
    return standing.description if standing.level == "full" else None


async def _asks_admins(session: AsyncSession, conn: ConnectionRow) -> bool:
    """Whether admins are asked about what waits: once others rely on the connection by an
    approved share."""
    return any(
        share.connection_id == conn.id and share.state == "approved"
        for share in await list_shares(session, tenant_id=conn.tenant_id)
    )


async def _ask_admins(session: AsyncSession, conn: ConnectionRow) -> None:
    """Put every wording waiting for an admin's check into the connection's one open request."""
    waiting = {
        row.digest: row.name
        for row in await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        if row.level is None
    }
    if waiting:
        await requests.open_request(
            session,
            tenant_id=conn.tenant_id,
            kind="tools",
            connection_id=conn.id,
            payload={"tools": waiting},
            requested_by=None,
        )


async def _approve_as_found(
    session: AsyncSession, conn: ConnectionRow, listed: Sequence[Listed], now: datetime
) -> None:
    """The first listing of a connection made from a server agents already had: until
    `approve_until` each tool may do what it did that day. After it, only one that no agent could
    use is decided, and the rest waits for an admin."""
    until = await store.end_approve_until(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    rows = await moves.list_moves(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if until is None or not rows:
        return
    for tool in listed:
        if (name := _name(tool)) is None:
            continue
        level = "full" if name == INSTRUCTIONS else moved.level(rows, name, hints_of(tool))
        if level == "none" or now < until:
            await store.set_tool(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                name=name,
                level=level,
                by=None,
                now=now,
            )


async def note_listing(
    session: AsyncSession,
    conn: ConnectionRow,
    listed: Sequence[Listed],
    *,
    now: datetime | None = None,
) -> list[str]:
    """Record what the server lists now, and return the names with a new wording (it waits).
    When that brings a new wording and `_asks_admins`, every wording waiting for an admin's
    check goes into one open request (by digest), which Daimon raises itself. A listing of known
    wordings raises nothing, so a declined request is not asked again."""
    changed = await store.note_tools(
        session, tenant_id=conn.tenant_id, connection_id=conn.id, listed=tool_notes(listed)
    )
    if conn.approve_until is not None:
        await _approve_as_found(session, conn, listed, now or datetime.now(UTC))
    if changed and await _asks_admins(session, conn):
        await _ask_admins(session, conn)
    return changed


def skill_notes(entries: Sequence[SkillEntry]) -> list[SkillNote]:
    return [SkillNote(e.uri, e.name, e.manifest_digest) for e in entries]


def skills_visible(
    reach: Reach, entries: Sequence[SkillEntry], rows: Sequence[ConnectionSkillRow]
) -> list[SkillEntry]:
    """The skills `reach` may read: none where `decide_read` refuses the connection; all
    of them where it lets skills in without review, and for the tester; otherwise those
    approved as they are now."""
    if decide_read(reach).verdict != "run":
        return []
    if reach.connection.skills == "free" or reach.tester:
        return list(entries)
    approved = {row.uri: row.digest for row in rows if row.state == "approved"}
    return [e for e in entries if approved.get(e.uri) == e.manifest_digest]


async def note_skills(
    session: AsyncSession, conn: ConnectionRow, entries: Sequence[SkillEntry]
) -> None:
    """`note_listing` for skills, where the connection reviews them."""
    changed = await store.note_skills(
        session, tenant_id=conn.tenant_id, connection_id=conn.id, listed=skill_notes(entries)
    )
    if not changed or conn.skills != "review" or not await _asks_admins(session, conn):
        return
    waiting = {
        row.uri: row.digest
        for row in await store.list_skills(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        if row.state == "waiting"
    }
    await requests.open_request(
        session,
        tenant_id=conn.tenant_id,
        kind="skills",
        connection_id=conn.id,
        payload={"skills": waiting},
        requested_by=None,
    )


__all__ = [
    "ASK_FIRST",
    "ASK_FIRST_CHANGE",
    "INSTRUCTIONS",
    "INSTRUCTIONS_LIMIT",
    "LEVELS",
    "Listed",
    "digest",
    "instructions",
    "note_listing",
    "note_skills",
    "offered",
    "one_per_name",
    "proposed",
    "skill_notes",
    "skills_visible",
    "strictest",
    "tool_kind",
    "tool_notes",
    "tool_standing",
    "usable",
    "waiting",
    "with_instructions",
]
