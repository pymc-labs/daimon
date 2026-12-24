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
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Final

import structlog
from daimon.core.connections import moved
from daimon.core.connections.decide import decide_call, decide_read
from daimon.core.connections.model import Held, Offered, Reach, ToolKind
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
from daimon.core.web_roles_rules import is_admin, role_of_account
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

ASK_FIRST: Final = "Changes something: get the person's explicit OK first."
"""Put before a change tool's description under `ask`: nothing else enforces it."""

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
    """Names the tool by what the person's client is told of it: name, description and
    input schema. A changed hint or title alone is not a change a person acts on."""
    canonical = json.dumps(
        {
            "name": tool.get("name"),
            "description": tool.get("description"),
            "inputSchema": tool.get("inputSchema"),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def _hints(tool: Listed) -> ToolAnnotations | None:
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


def suggested_kind(tool: Listed) -> ToolKind:
    """What the server's own hints say, else what its name says; anything unclear is a
    change. Only a suggestion: an admin decides each tool's kind."""
    name = _name(tool) or ""
    effect = classify_tool(
        _NO_POLICY,
        server_name=_SERVER,
        tool_name=name,
        annotations=_hints(tool),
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
            suggested="read" if name == INSTRUCTIONS else suggested_kind(tool),
            snapshot={
                key: tool[key]
                for key in ("name", "description", "inputSchema", "annotations")
                if key in tool
            },
        )
        for tool in listed
        if (name := _name(tool)) is not None
    ]


def _standing(reach: Reach, tool: Listed, rows: Sequence[ConnectionToolRow]) -> Offered | Held:
    """One listed tool as `reach` finds it. An admin's `off` holds for everyone. Otherwise
    only a tool approved as it is now worded (same digest) is offered, as the admin typed it;
    the tester, who is trying the connection out alone, gets the rest typed by the suggestion,
    and takes the server's word for a read as tool safety does for an attached server."""
    name = _name(tool)
    assert name is not None, "callers pass only named tools"
    mine = [row for row in rows if row.name == name]
    if any(row.state == "off" for row in mine):
        return Held(name, "off")
    schema = tool.get("inputSchema")
    description = tool.get("description")
    worded = digest(tool)

    def of_kind(kind: ToolKind, *, known: bool = True) -> Offered:
        return Offered(
            name,
            description if isinstance(description, str) else "",
            schema if isinstance(schema, dict) else {"type": "object", "properties": {}},
            kind,
            worded,
            known,
        )

    row = next((row for row in mine if row.digest == worded), None)
    if row is not None and row.state == "approved" and row.kind:
        return of_kind(row.kind)
    if reach.tester:
        hints = _hints(tool)
        marked = hints is not None and hints.read_only_hint is True
        return of_kind(suggested_kind(tool), known=marked)
    return Held(name, "waiting")


def tool_standing(
    reach: Reach, listed: Sequence[Listed], rows: Sequence[ConnectionToolRow], name: str
) -> Offered | Held | None:
    """The tool the server lists under `name`, as `reach` finds it, for `decide_call`;
    None when the server lists none. A hidden tool is found too, so a guessed name is
    refused by the gate and not only left out of a list."""
    for tool in listed:
        if _name(tool) == name and name != INSTRUCTIONS:
            return _standing(reach, tool, rows)
    return None


def offered(
    reach: Reach, listed: Sequence[Listed], rows: Sequence[ConnectionToolRow]
) -> list[Offered]:
    """The tools `reach` may call now: exactly those `decide_call` lets run. Under `ask` a
    change tool says so in its description."""
    found: list[Offered] = []
    for tool in listed:
        name = _name(tool)
        if name is None or name == INSTRUCTIONS:
            continue
        standing = _standing(reach, tool, rows)
        if not isinstance(standing, Offered) or decide_call(reach, standing).verdict != "run":
            continue
        if standing.kind == "change" and reach.connection.changes == "ask":
            standing = replace(standing, description=f"{ASK_FIRST} {standing.description}")
        found.append(standing)
    return found


def instructions(
    reach: Reach, listed: Sequence[Listed], rows: Sequence[ConnectionToolRow]
) -> str | None:
    """The server's instructions where `reach` may read the connection and they are approved
    as they are now worded (the tester gets them unreviewed, as tools); else None."""
    if decide_read(reach).verdict != "run":
        return None
    sent = next((tool for tool in listed if _name(tool) == INSTRUCTIONS), None)
    if sent is None:
        return None
    standing = _standing(reach, sent, rows)
    return standing.description if isinstance(standing, Offered) else None


async def _asks_admins(session: AsyncSession, conn: ConnectionRow) -> bool:
    """Whether admins are asked about what waits: once others rely on the connection, by an
    approved share or because an agent was given it. While no tool or skill was ever decided, an
    admin who gave it to the agent themself still has the whole list in front of them, so
    another card is only for a giving by a member, or by a request that named no tools yet."""
    tenant_id = conn.tenant_id
    if any(
        share.connection_id == conn.id and share.state == "approved"
        for share in await store.list_shares(session, tenant_id=tenant_id)
    ):
        return True
    ids = {"tenant_id": tenant_id, "connection_id": conn.id}
    given = await store.list_agents(session, **ids)
    skills = await store.list_skills(session, **ids)
    if not given or conn.reviewed or any(skill.state != "waiting" for skill in skills):
        return bool(given)
    asked = await requests.approved_agents(session, **ids)
    for row in given:
        role = row.given_by and await role_of_account(
            session, tenant_id=tenant_id, account_id=row.given_by, chat_admin=False
        )
        if row.agent_id in asked or not role or not is_admin(role):
            return True
    return False


def kind_found(note: ToolNote, *, hints: bool) -> ToolKind:
    """What a tool agents already had is approved as. Tool safety took the server's word for a
    read only where the operator let it (`hints`), so only there do its hints count."""
    if note.name == INSTRUCTIONS:
        return "read"
    return suggested_kind(note.snapshot if hints else {"name": note.name})


async def _approve_as_found(
    session: AsyncSession, conn: ConnectionRow, listed: Sequence[Listed], now: datetime
) -> None:
    """The first listing of a connection made from a server agents already had
    (`connections.move`): what they had turned off is off, and until `approve_until` the rest is
    approved as it is worded now."""
    until = await store.end_approve_until(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if until is None:
        return
    rows = await moves.list_moves(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    entries = [row.entry for row in rows]
    hints = bool(entries) and all(moved.said(entry).trusted_hints for entry in entries)
    for note in tool_notes(listed):
        off = note.name != INSTRUCTIONS and moved.switched_off(entries, note.name)
        if not off and now >= until:
            continue
        await store.set_tool(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            name=note.name,
            state="off" if off else "approved",
            kind=kind_found(note, hints=hints),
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
    if not changed or not await _asks_admins(session, conn):
        return changed
    waiting = {
        row.digest: row.name
        for row in await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        if row.state == "waiting"
    }
    if not waiting:
        return changed
    await requests.open_request(
        session,
        tenant_id=conn.tenant_id,
        kind="tools",
        connection_id=conn.id,
        payload={"tools": waiting},
        requested_by=None,
    )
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
    "INSTRUCTIONS",
    "INSTRUCTIONS_LIMIT",
    "Listed",
    "digest",
    "instructions",
    "note_listing",
    "note_skills",
    "offered",
    "one_per_name",
    "skill_notes",
    "skills_visible",
    "suggested_kind",
    "tool_notes",
    "tool_standing",
    "with_instructions",
]
