"""Skills and knowledge of a connection, for a person or for an agent in its turn.

Each read goes through the same gate as a tool call (`calls.used`, `calls.let_in`): the reach is
decided first, the server's listing is read over plain http, and what a caller may see is what
`review` lets through. Each read ends in one record, never its content.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import AsyncExitStack
from typing import Final

from daimon.core.connections import review
from daimon.core.connections.calls import (
    CallDeps,
    Caller,
    Stop,
    let_in,
    reading,
    reading_channel,
    used,
)
from daimon.core.connections.decide import decide_read
from daimon.core.connections.model import Reach, Refused
from daimon.core.connections.upstream import Channel, NeedsSignIn
from daimon.core.mcp_skills.install import ServerSkill
from daimon.core.mcp_skills.manifest import (
    SkillEntry,
    SkillRejected,
    parse_entry,
    verify_file,
    verify_frontmatter,
)
from daimon.core.mcp_skills.protocol import (
    fetch_resource,
    fetch_resource_listing,
    fetch_serves_skills,
    fetch_skill_listing,
)
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow
from pydantic import JsonValue

#: The most of one piece of knowledge read at once.
KNOWLEDGE_MAX_BYTES: Final = 1024 * 1024
#: What the record names for a read of a skill or of knowledge, which have no tool.
READ_SKILL: Final = "read_skill"
READ_KNOWLEDGE: Final = "read_knowledge"


async def _shown[T](
    reach: Reach, work: Callable[[], Awaitable[list[T]]]
) -> list[T] | NeedsSignIn | Refused:
    """What a listing gives for `reach` when the gate lets it: `work`'s result, none where the
    server has only tools, or why not. Nothing is recorded."""
    try:
        let_in(reach)
        return await work()
    except Stop as stop:
        if stop.code == "no_such_tool":
            return []
        return NeedsSignIn(stop.sign_in) if stop.sign_in is not None else Refused(stop.text)


async def _skills_raw(channel: Channel, conn: ConnectionRow) -> tuple[JsonValue, ...]:
    """Every skill the server lists, as sent; none where it serves no skills."""
    if not await reading(conn, fetch_serves_skills(channel.http, channel.endpoint)):
        return ()
    return await reading(
        conn, fetch_skill_listing(channel.http, channel.endpoint, keep=lambda _: True)
    )


def _entries(raw: Sequence[JsonValue]) -> list[SkillEntry]:
    """The listing's checked, static entries, the first of each address; one that fails a
    check is not offered."""
    found: dict[str, SkillEntry] = {}
    for item in raw:
        try:
            entry = parse_entry(item)
        except SkillRejected:
            continue
        if entry is not None:
            found.setdefault(entry.uri, entry)
    return list(found.values())


def _skill_directories(raw: Sequence[JsonValue]) -> tuple[str, ...]:
    """Where each listed skill's files are, so knowledge never reads a skill that review holds
    back: a skill's files lie under the address of its `SKILL.md`."""
    uris = (item.get("uri") for item in raw if isinstance(item, dict))
    return tuple(uri.removesuffix("SKILL.md") for uri in uris if isinstance(uri, str))


async def _visible(deps: CallDeps, reach: Reach, entries: Sequence[SkillEntry]) -> list[SkillEntry]:
    """Note the listing for review, then the skills the caller may read."""
    conn = reach.connection
    async with deps.upstream.sessions.begin() as session:
        await review.note_skills(session, conn, entries)
    async with deps.upstream.sessions() as session:
        rows = await store.list_skills(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return review.skills_visible(reach, entries, rows)


async def list_skills(
    deps: CallDeps, caller: Caller, reach: Reach
) -> list[SkillEntry] | NeedsSignIn | Refused:
    """The skills of one connection the caller may read now."""

    async def work() -> list[SkillEntry]:
        async with AsyncExitStack() as stack:
            channel = await reading_channel(deps, caller, reach, stack)
            raw = await _skills_raw(channel, reach.connection)
        return await _visible(deps, reach, _entries(raw))

    return await _shown(reach, work)


async def _skill_of(deps: CallDeps, channel: Channel, reach: Reach, skill: str) -> SkillEntry:
    """The one approved skill `skill` names, by its name or address."""
    conn = reach.connection
    entries = _entries(await _skills_raw(channel, conn))
    found = [e for e in entries if skill in (e.uri, e.name)]
    if len(found) != 1:
        raise Stop(
            "no_such_tool",
            f"{conn.name} has no skill by that name."
            if not found
            else f"{conn.name} has more than one skill by that name. Use its address.",
        )
    visible = await _visible(deps, reach, entries)
    if (gate := decide_read(reach, skill_approved=found[0] in visible)).verdict == "refuse":
        raise Stop(gate.code, gate.text)
    return found[0]


async def _skill_file(channel: Channel, conn: ConnectionRow, entry: SkillEntry, path: str) -> bytes:
    file = next((f for f in entry.files if f.path == path), None)
    if file is None:
        files = ", ".join(f.path for f in entry.files)
        raise Stop("no_such_tool", f"That skill has no such file. Its files: {files}.")
    content = await reading(
        conn, fetch_resource(channel.http, channel.endpoint, file.uri, size=file.size)
    )
    try:
        verify_file(file, content)
        if path == "SKILL.md":
            await asyncio.to_thread(verify_frontmatter, entry, content)
    except SkillRejected as err:
        # The skill changed between the listing and the read: it waits for review again.
        raise Stop("skill_waiting", f"This skill on {conn.name} just changed. Try again.") from err
    return content


async def read_skill(
    deps: CallDeps, caller: Caller, connection_key: str, skill: str, path: str | None = None
) -> str | Refused:
    """One file of a skill (`SKILL.md` unless `path`), by the skill's name or address."""

    async def work(reach: Reach) -> str:
        async with AsyncExitStack() as stack:
            channel = await reading_channel(deps, caller, reach, stack)
            entry = await _skill_of(deps, channel, reach, skill)
            return _as_text(await _skill_file(channel, reach.connection, entry, path or "SKILL.md"))

    return await used(deps, caller, connection_key, READ_SKILL, work)


async def copy_skill(
    deps: CallDeps, caller: Caller, connection_key: str, skill: str
) -> ServerSkill | Refused:
    """A whole skill, every file as reviewed, for an agent to keep as its own."""

    async def work(reach: Reach) -> ServerSkill:
        async with AsyncExitStack() as stack:
            channel = await reading_channel(deps, caller, reach, stack)
            entry = await _skill_of(deps, channel, reach, skill)
            files = {
                file.path: await _skill_file(channel, reach.connection, entry, file.path)
                for file in entry.files
            }
        return ServerSkill(entry, files)

    return await used(deps, caller, connection_key, READ_SKILL, work)


def _as_text(content: bytes) -> str:
    try:
        return content.decode()
    except UnicodeDecodeError:
        return "This is not text, so it cannot be shown here."


async def list_knowledge(
    deps: CallDeps, caller: Caller, reach: Reach
) -> list[tuple[str, str]] | NeedsSignIn | Refused:
    """The knowledge of one connection, as (name, address) pairs, less its skills' files."""

    async def work() -> list[tuple[str, str]]:
        conn = reach.connection
        async with AsyncExitStack() as stack:
            channel = await reading_channel(deps, caller, reach, stack)
            skills = _skill_directories(await _skills_raw(channel, conn))
            listed = await reading(conn, fetch_resource_listing(channel.http, channel.endpoint))
        return [(name, uri) for name, uri in listed if not uri.startswith(skills)]

    return await _shown(reach, work)


async def read_knowledge(
    deps: CallDeps, caller: Caller, connection_key: str, uri: str
) -> str | Refused:
    """The text of one piece of a connection's knowledge, by its address."""

    async def work(reach: Reach) -> str:
        conn = reach.connection
        async with AsyncExitStack() as stack:
            channel = await reading_channel(deps, caller, reach, stack)
            skills = _skill_directories(await _skills_raw(channel, conn))
            if uri.startswith(skills):
                raise Stop("skill_waiting", "That is a skill. Read it with read_skill.")
            content = await reading(
                conn,
                fetch_resource(channel.http, channel.endpoint, uri, size=KNOWLEDGE_MAX_BYTES),
            )
        return _as_text(content)

    return await used(deps, caller, connection_key, READ_KNOWLEDGE, work)
