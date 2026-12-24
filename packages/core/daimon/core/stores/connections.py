"""Store for connections: outside servers of tools, skills and knowledge, reached through Daimon.

A connection has shares (who reaches it, or an agent), the tools and skills it lists with
their review state, and the agents it was given to. Every function runs in the caller's
session and transaction and takes the tenant, so one workspace never reads another's rows.

The vocabularies here are the one definition: the rules that read these rows import them.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal, cast

from daimon.core._models import (
    Connection,
    ConnectionAgent,
    ConnectionShare,
    ConnectionSkill,
    ConnectionTool,
    Tenant,
)
from daimon.core.errors import StoreError
from daimon.core.stores import connection_agent_people as people
from daimon.core.stores import locked_batch_ids
from daimon.core.stores.connection_requests import TELL_FOR, drop_for_agent
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import CursorResult, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_shares",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

SignIn = Literal["none", "key", "person", "signed"]
Changes = Literal["reads", "ask", "allowed"]
SkillsMode = Literal["review", "free"]
ToolKind = Literal["read", "change"]
ToolState = Literal["waiting", "approved", "off"]
SkillState = Literal["waiting", "approved"]
Audience = Literal["person", "everyone", "space"]
ShareState = Literal["pending", "approved"]

EVERY_TOOL: Final = "*"
"""First in `ConnectionAgentRow.asks`: every tool asks but those named after it (`asks_for`)."""

WORDINGS: Final = 8
"""The most wordings a tool keeps, so a server that words a tool anew each time cannot fill
the store."""


class ConnectionTaken(StoreError):
    """The workspace already has a connection with this key."""


class AgentNameTaken(StoreError):
    """The agent already uses this name for another connection."""


class ConnectionRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    key: str
    name: str
    url: str
    sign_in: SignIn
    signed_server: str | None
    key_ciphertext: bytes | None = Field(repr=False)
    changes: Changes
    skills: SkillsMode
    paused: bool
    reviewed: bool = False
    added_by: uuid.UUID | None
    for_agents: bool = False
    approve_until: datetime | None = None
    created_at: datetime


class ShareRow(BaseModel):
    """One share: of a connection (`connection_id`) or of an agent (`agent_id`, the hub's
    derived id), never both."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    connection_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    audience: Audience
    person_id: uuid.UUID | None
    space_id: uuid.UUID | None
    state: ShareState
    requested_by: uuid.UUID | None
    decided_by: uuid.UUID | None
    decided_at: datetime | None
    created_at: datetime


class ConnectionToolRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    connection_id: uuid.UUID
    name: str
    digest: str
    suggested: ToolKind
    kind: ToolKind | None
    state: ToolState
    snapshot: dict[str, Any]
    reviewed_by: uuid.UUID | None
    reviewed_at: datetime | None
    noted_at: datetime


class ConnectionSkillRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    connection_id: uuid.UUID
    uri: str
    name: str
    digest: str
    state: SkillState
    noted_at: datetime


class ConnectionAgentRow(BaseModel):
    """A connection an agent was given. `name` is what the agent calls it, `outside` whether it
    may be used where people from outside read. Of two with one name, `own_first` is for whoever
    lets the agent use their own sign-in to it, the other for everyone else (`answering`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    connection_id: uuid.UUID
    agent_id: str
    name: str
    outside: bool = False
    own_first: bool = False
    asks: tuple[str, ...] = ()
    given_by: uuid.UUID | None
    given_at: datetime


def asks_for(asks: Sequence[str], tool: str) -> bool:
    """Whether `tool` asks before each call, by `ConnectionAgentRow.asks`."""
    if EVERY_TOOL in asks[:1]:
        return tool not in asks[1:]
    return tool in asks


def answering(
    held: Sequence[tuple[ConnectionRow, ConnectionAgentRow]], signed_in: Collection[uuid.UUID] = ()
) -> list[tuple[ConnectionRow, ConnectionAgentRow]]:
    """One connection for each name the agent has: the `own_first` one where whoever the agent
    works for signed in to it (`signed_in`) or there is no other, else the other. The one place
    that decides it."""
    chosen: dict[str, tuple[ConnectionRow, ConnectionAgentRow]] = {}
    for conn, row in sorted(held, key=lambda pair: pair[1].own_first):
        if row.name not in chosen or conn.id in signed_in:
            chosen[row.name] = (conn, row)
    return [chosen[name] for name in sorted(chosen)]


@dataclass(frozen=True)
class ToolNote:
    """A tool as the server lists it now: what `note_tools` compares and stores."""

    name: str
    digest: str
    suggested: ToolKind
    snapshot: dict[str, Any]


@dataclass(frozen=True)
class SkillNote:
    """A skill as the server lists it now."""

    uri: str
    name: str
    digest: str


def _changed(result: object) -> bool:
    return cast(CursorResult[Any], result).rowcount > 0


async def create_connection(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    key: str,
    name: str,
    url: str,
    sign_in: SignIn,
    signed_server: str | None,
    changes: Changes = "reads",
    skills: SkillsMode = "review",
    added_by: uuid.UUID | None,
    for_agents: bool = False,
    approve_until: datetime | None = None,
) -> ConnectionRow:
    """Add a connection. Raises `ConnectionTaken` when the key is in use; an address may have
    any number of connections. `for_agents` and `approve_until` are the move's
    (`connections.move`)."""
    orm = Connection(
        tenant_id=tenant_id,
        key=key,
        name=name,
        url=url,
        sign_in=sign_in,
        signed_server=signed_server,
        changes=changes,
        skills=skills,
        added_by=added_by,
        for_agents=for_agents,
        approve_until=approve_until,
    )
    try:
        async with session.begin_nested():
            session.add(orm)
            await session.flush()
    except IntegrityError as exc:
        if "uq_connections_key" in str(exc.orig):
            raise ConnectionTaken("a connection with this key exists") from exc
        raise
    await session.refresh(orm)
    return ConnectionRow.model_validate(orm)


async def get_connection(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> ConnectionRow | None:
    orm = await session.scalar(
        select(Connection).where(Connection.tenant_id == tenant_id, Connection.id == connection_id)
    )
    return None if orm is None else ConnectionRow.model_validate(orm)


async def get_connection_by_key(
    session: AsyncSession, *, tenant_id: uuid.UUID, key: str
) -> ConnectionRow | None:
    orm = await session.scalar(
        select(Connection).where(Connection.tenant_id == tenant_id, Connection.key == key)
    )
    return None if orm is None else ConnectionRow.model_validate(orm)


async def list_connections(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[ConnectionRow]:
    rows = await session.scalars(
        select(Connection).where(Connection.tenant_id == tenant_id).order_by(Connection.key)
    )
    return [ConnectionRow.model_validate(r) for r in rows]


async def delete_connection(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> bool:
    """Remove a connection with its shares, tools, skills, agents and requests."""
    result = await session.execute(
        delete(Connection).where(Connection.tenant_id == tenant_id, Connection.id == connection_id)
    )
    return _changed(result)


async def _update_connection(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    **values: object,
) -> bool:
    result = await session.execute(
        update(Connection)
        .where(Connection.tenant_id == tenant_id, Connection.id == connection_id)
        .values(**values)
    )
    return _changed(result)


async def set_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    ciphertext: bytes | None,
) -> bool:
    """Store the connection's key, already encrypted (`encrypt_token`); None removes it."""
    return await _update_connection(session, tenant_id, connection_id, key_ciphertext=ciphertext)


async def set_sign_in(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, sign_in: SignIn
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, sign_in=sign_in)


async def end_approve_until(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> datetime | None:
    """Take a moved connection's `approve_until`, so one listing alone is approved by it. None
    when another took it."""
    until = await session.scalar(
        select(Connection.approve_until)
        .where(Connection.tenant_id == tenant_id, Connection.id == connection_id)
        .with_for_update()
    )
    if until is not None:
        await _update_connection(session, tenant_id, connection_id, approve_until=None)
    return until


async def set_changes(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, changes: Changes
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, changes=changes)


async def set_skills_mode(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, skills: SkillsMode
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, skills=skills)


async def set_paused(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, paused: bool
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, paused=paused)


async def mark_reviewed(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> bool:
    """An admin decided what the connection's tools do: a later share approves none."""
    return await _update_connection(session, tenant_id, connection_id, reviewed=True)


async def add_share(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID | None = None,
    agent_id: uuid.UUID | None = None,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
    state: ShareState,
    requested_by: uuid.UUID | None,
    decided_by: uuid.UUID | None = None,
    now: datetime | None = None,
) -> ShareRow:
    """Add a share of a connection or of an agent. The same share asked twice is one row:
    the existing one comes back, in whatever state it is."""
    stmt = (
        insert(ConnectionShare)
        .values(
            tenant_id=tenant_id,
            connection_id=connection_id,
            agent_id=agent_id,
            audience=audience,
            person_id=person_id,
            space_id=space_id,
            state=state,
            requested_by=requested_by,
            decided_by=decided_by,
            decided_at=now if state == "approved" else None,
        )
        .on_conflict_do_nothing(constraint="uq_connection_shares_target")
        .returning(ConnectionShare)
    )
    orm = await session.scalar(stmt)
    if orm is None:
        orm = await session.scalar(
            select(ConnectionShare).where(
                ConnectionShare.tenant_id == tenant_id,
                ConnectionShare.connection_id.is_not_distinct_from(connection_id),
                ConnectionShare.agent_id.is_not_distinct_from(agent_id),
                ConnectionShare.audience == audience,
                ConnectionShare.person_id.is_not_distinct_from(person_id),
                ConnectionShare.space_id.is_not_distinct_from(space_id),
            )
        )
    assert orm is not None, "the share was added or already exists"
    return ShareRow.model_validate(orm)


async def get_share(
    session: AsyncSession, *, tenant_id: uuid.UUID, share_id: uuid.UUID
) -> ShareRow | None:
    orm = await session.scalar(
        select(ConnectionShare).where(
            ConnectionShare.tenant_id == tenant_id, ConnectionShare.id == share_id
        )
    )
    return None if orm is None else ShareRow.model_validate(orm)


async def approve_share(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    share_id: uuid.UUID,
    by: uuid.UUID,
    now: datetime,
) -> ShareRow | None:
    """Approve a pending share. None when it is gone or was already decided."""
    orm = await session.scalar(
        update(ConnectionShare)
        .where(
            ConnectionShare.tenant_id == tenant_id,
            ConnectionShare.id == share_id,
            ConnectionShare.state == "pending",
        )
        .values(state="approved", decided_by=by, decided_at=now)
        .returning(ConnectionShare)
    )
    return None if orm is None else ShareRow.model_validate(orm)


async def drop_share(session: AsyncSession, *, tenant_id: uuid.UUID, share_id: uuid.UUID) -> bool:
    result = await session.execute(
        delete(ConnectionShare).where(
            ConnectionShare.tenant_id == tenant_id, ConnectionShare.id == share_id
        )
    )
    return _changed(result)


async def list_shares(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[ShareRow]:
    """Every share in the workspace, of connections and of agents, oldest first."""
    rows = await session.scalars(
        select(ConnectionShare)
        .where(ConnectionShare.tenant_id == tenant_id)
        .order_by(ConnectionShare.created_at, ConnectionShare.id)
    )
    return [ShareRow.model_validate(r) for r in rows]


async def count_shares_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    return (
        await session.scalar(
            select(func.count())
            .select_from(ConnectionShare)
            .where(ConnectionShare.person_id == account_id)
        )
        or 0
    )


async def delete_shares_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge: every share made to the person, or only those in `tenant_id` when they
    left that workspace. Requests about them go with them."""
    stmt = delete(ConnectionShare).where(ConnectionShare.person_id == account_id)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionShare.tenant_id == tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount


async def claim_untold_shares(
    session: AsyncSession, *, platform: str, now: datetime, limit: int = 20
) -> list[ShareRow]:
    """Shares to one person on `platform`, approved within `TELL_FOR` and not yet told to them,
    claimed (`told_at` set). The person who made or approved a share is never told it."""
    ids = locked_batch_ids(
        select(ConnectionShare.id)
        .where(
            ConnectionShare.state == "approved",
            ConnectionShare.audience == "person",
            ConnectionShare.told_at.is_(None),
            (ConnectionShare.retry_at.is_(None)) | (ConnectionShare.retry_at <= now),
            ConnectionShare.decided_at >= now - TELL_FOR,
            ConnectionShare.person_id.is_distinct_from(ConnectionShare.requested_by),
            ConnectionShare.person_id.is_distinct_from(ConnectionShare.decided_by),
            ConnectionShare.tenant_id.in_(select(Tenant.id).where(Tenant.platform == platform)),
        )
        .order_by(ConnectionShare.decided_at),
        limit,
    )
    rows = await session.scalars(
        update(ConnectionShare)
        .where(ConnectionShare.id.in_(ids))
        .values(told_at=now)
        .returning(ConnectionShare)
    )
    return [ShareRow.model_validate(r) for r in rows]


async def unclaim_share(
    session: AsyncSession, share_id: uuid.UUID, *, retry_at: datetime | None = None
) -> None:
    """Give back a share's claim, to be tried again from `retry_at` (the next round if None)."""
    await session.execute(
        update(ConnectionShare)
        .where(ConnectionShare.id == share_id)
        .values(told_at=None, retry_at=retry_at)
    )


async def note_tools(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    listed: Sequence[ToolNote],
) -> list[str]:
    """Record what the server lists now. Each wording (digest) of a tool is kept apart and
    reviewed once: a new one waits, or is off where an admin turned the tool off, and takes
    the tool's kind; one already kept stays as it is, so another person's wording never takes
    an approved one away. Returns the names with a new waiting wording. A tool keeps at most
    `WORDINGS` wordings: past that the oldest go, waiting ones first. A tool the server no
    longer lists keeps its rows."""
    rows = await list_tools(session, tenant_id=tenant_id, connection_id=connection_id)
    known = {(row.name, row.digest) for row in rows}
    new = [tool for tool in listed if (tool.name, tool.digest) not in known]
    if not new:
        return []
    by_name: dict[str, list[ConnectionToolRow]] = {}
    for row in rows:
        by_name.setdefault(row.name, []).append(row)

    def state(name: str) -> ToolState:
        return "off" if any(r.state == "off" for r in by_name.get(name, ())) else "waiting"

    stmt = (
        insert(ConnectionTool)
        .values(
            [
                {
                    "tenant_id": tenant_id,
                    "connection_id": connection_id,
                    "name": tool.name,
                    "digest": tool.digest,
                    "suggested": tool.suggested,
                    "kind": next((r.kind for r in by_name.get(tool.name, ()) if r.kind), None),
                    "state": state(tool.name),
                    "snapshot": tool.snapshot,
                }
                for tool in new
            ]
        )
        .on_conflict_do_nothing(index_elements=["connection_id", "name", "digest"])
        .returning(ConnectionTool.name, ConnectionTool.state)
    )
    added = list(await session.execute(stmt))
    for name, _ in added:
        kept = sorted(by_name.get(name, ()), key=lambda r: (r.state == "approved", r.noted_at))
        for row in kept[: max(0, len(kept) + 1 - WORDINGS)]:
            await session.execute(
                delete(ConnectionTool).where(
                    ConnectionTool.connection_id == connection_id,
                    ConnectionTool.name == name,
                    ConnectionTool.digest == row.digest,
                )
            )
    return list(dict.fromkeys(name for name, state in added if state == "waiting"))


async def set_tool(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    name: str,
    state: ToolState,
    kind: ToolKind | None,
    by: uuid.UUID | None,
    now: datetime,
    digest: str | None = None,
) -> bool:
    """A decision on a tool by an admin, or by the move (`by` None): for every wording, or `digest`
    (its kind still goes to every wording: a tool has one kind). `approved` needs a kind;
    `off` and `waiting` may keep or drop it. False when the tool is not listed."""
    named = (
        ConnectionTool.tenant_id == tenant_id,
        ConnectionTool.connection_id == connection_id,
        ConnectionTool.name == name,
    )
    if digest is not None:
        await session.execute(update(ConnectionTool).where(*named).values(kind=kind))
        named = (*named, ConnectionTool.digest == digest)
    result = await session.execute(
        update(ConnectionTool)
        .where(*named)
        .values(state=state, kind=kind, reviewed_by=by, reviewed_at=now)
    )
    if not _changed(result):
        return False
    return await mark_reviewed(session, tenant_id=tenant_id, connection_id=connection_id)


async def list_tools(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> list[ConnectionToolRow]:
    """Every wording of every tool, by name, oldest wording first."""
    rows = await session.scalars(
        select(ConnectionTool)
        .where(ConnectionTool.tenant_id == tenant_id, ConnectionTool.connection_id == connection_id)
        .order_by(ConnectionTool.name, ConnectionTool.noted_at, ConnectionTool.digest)
    )
    return [ConnectionToolRow.model_validate(r) for r in rows]


async def note_skills(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    listed: Sequence[SkillNote],
) -> list[str]:
    """Like `note_tools`, for skills: returns the uris that wait for approval."""
    if not listed:
        return []
    stmt = insert(ConnectionSkill).values(
        [
            {
                "tenant_id": tenant_id,
                "connection_id": connection_id,
                "uri": skill.uri,
                "name": skill.name,
                "digest": skill.digest,
            }
            for skill in listed
        ]
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=["connection_id", "uri"],
        set_={
            "name": stmt.excluded.name,
            "digest": stmt.excluded.digest,
            "state": "waiting",
            "noted_at": func.now(),
        },
        where=ConnectionSkill.digest != stmt.excluded.digest,
    ).returning(ConnectionSkill.uri)
    return list(await session.scalars(stmt))


async def set_skill(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    uri: str,
    state: SkillState,
) -> bool:
    result = await session.execute(
        update(ConnectionSkill)
        .where(
            ConnectionSkill.tenant_id == tenant_id,
            ConnectionSkill.connection_id == connection_id,
            ConnectionSkill.uri == uri,
        )
        .values(state=state)
    )
    return _changed(result)


async def list_skills(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> list[ConnectionSkillRow]:
    rows = await session.scalars(
        select(ConnectionSkill)
        .where(
            ConnectionSkill.tenant_id == tenant_id, ConnectionSkill.connection_id == connection_id
        )
        .order_by(ConnectionSkill.uri)
    )
    return [ConnectionSkillRow.model_validate(r) for r in rows]


async def give_agent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    agent_id: str,
    name: str,
    given_by: uuid.UUID | None,
    outside: bool = False,
    own_first: bool = False,
    asks: Sequence[str] = (),
) -> bool:
    """Record that the connection was given to a Managed Agents agent, which calls it `name`.
    False when it already was: nothing changes then. Raises `AgentNameTaken` when the agent calls
    another connection so."""
    stmt = (
        insert(ConnectionAgent)
        .values(
            tenant_id=tenant_id,
            connection_id=connection_id,
            agent_id=agent_id,
            name=name,
            given_by=given_by,
            outside=outside,
            own_first=own_first,
            asks=list(asks),
        )
        .on_conflict_do_nothing(index_elements=["connection_id", "agent_id"])
    )
    try:
        async with session.begin_nested():
            return _changed(await session.execute(stmt))
    except IntegrityError as exc:
        if "uq_connection_agents_name" in str(exc.orig):
            raise AgentNameTaken("the agent uses this name for another connection") from exc
        raise


async def set_agent_outside(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    agent_id: str,
    outside: bool,
) -> bool:
    """Whether the agent may use the connection where people from outside read. False when it was
    not given the connection."""
    result = await session.execute(
        update(ConnectionAgent)
        .where(
            ConnectionAgent.tenant_id == tenant_id,
            ConnectionAgent.connection_id == connection_id,
            ConnectionAgent.agent_id == agent_id,
        )
        .values(outside=outside)
    )
    return _changed(result)


async def set_agent_asks(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    agent_id: str,
    asks: Sequence[str],
) -> None:
    """What asks before each call for this agent (`ConnectionAgentRow.asks`)."""
    await session.execute(
        update(ConnectionAgent)
        .where(
            ConnectionAgent.tenant_id == tenant_id,
            ConnectionAgent.connection_id == connection_id,
            ConnectionAgent.agent_id == agent_id,
        )
        .values(asks=list(asks))
    )


async def ungive_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, agent_id: str
) -> bool:
    """Take the connection from the agent, with the yes of everyone who let it use theirs."""
    await people.end_for_agent(
        session, tenant_id=tenant_id, agent_id=agent_id, connection_id=connection_id
    )
    result = await session.execute(
        delete(ConnectionAgent).where(
            ConnectionAgent.tenant_id == tenant_id,
            ConnectionAgent.connection_id == connection_id,
            ConnectionAgent.agent_id == agent_id,
        )
    )
    return _changed(result)


async def forget_agent(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> None:
    """Drop every connection given to an agent that is archived, and what was asked for it."""
    await people.end_for_agent(session, tenant_id=tenant_id, agent_id=agent_id)
    await drop_for_agent(session, tenant_id=tenant_id, agent_id=agent_id)
    await session.execute(
        delete(ConnectionAgent).where(
            ConnectionAgent.tenant_id == tenant_id, ConnectionAgent.agent_id == agent_id
        )
    )


async def list_agents(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> list[ConnectionAgentRow]:
    rows = await session.scalars(
        select(ConnectionAgent)
        .where(
            ConnectionAgent.tenant_id == tenant_id, ConnectionAgent.connection_id == connection_id
        )
        .order_by(ConnectionAgent.agent_id)
    )
    return [ConnectionAgentRow.model_validate(r) for r in rows]


async def agent_connections(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> list[tuple[ConnectionRow, ConnectionAgentRow]]:
    """The connections given to a Managed Agents agent, by the agent's name for each."""
    rows = await session.execute(
        select(Connection, ConnectionAgent)
        .join(ConnectionAgent, ConnectionAgent.connection_id == Connection.id)
        .where(ConnectionAgent.tenant_id == tenant_id, ConnectionAgent.agent_id == agent_id)
        .order_by(ConnectionAgent.name, ConnectionAgent.own_first)
    )
    return [
        (ConnectionRow.model_validate(conn), ConnectionAgentRow.model_validate(held))
        for conn, held in rows
    ]
