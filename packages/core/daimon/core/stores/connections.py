"""Store for connections: outside servers of tools, skills and knowledge, reached through Daimon.

A connection has shares (who reaches it, or an agent) and the tools and skills it lists with
their review state. Every function runs in the caller's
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
    ConnectionShare,
    ConnectionSkill,
    ConnectionTool,
    Tenant,
)
from daimon.core.errors import StoreError
from daimon.core.stores import CLAIM_LAPSES, claimable, connection_consents, locked_batch_ids
from daimon.core.stores.connection_requests import TELL_FOR
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import CursorResult, delete, func, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_shares",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

SignIn = Literal["none", "key", "person", "signed"]
SkillsMode = Literal["review", "free"]
ToolKind = Literal["read", "change"]
Level = Literal["none", "ask", "full"]
"""What a tool may do: nothing, run after a person's yes, or run."""
SkillState = Literal["waiting", "approved"]
Audience = Literal["person", "everyone", "space"]
ShareState = Literal["pending", "approved"]

WORDINGS: Final = 8
"""The most wordings a tool keeps, so a server that words a tool anew each time cannot fill
the store."""


class ConnectionTaken(StoreError):
    """The workspace already has a connection with this key."""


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
    skills: SkillsMode
    paused: bool
    reviewed: bool = False
    outside: bool = False
    answers_per_person: bool = False
    kept_to_spaces: bool = False
    withdrawn: bool = False
    approve_until: datetime | None = None
    added_by: uuid.UUID | None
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
    kind: ToolKind
    level: Level | None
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


@dataclass(frozen=True)
class ToolNote:
    """A tool as the server lists it now: what `note_tools` compares and stores."""

    name: str
    digest: str
    kind: ToolKind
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
    added_by: uuid.UUID | None,
    approve_until: datetime | None = None,
) -> ConnectionRow:
    """Add a connection. Raises `ConnectionTaken` when the key is in use; an address may have
    any number of connections. `approve_until` is the move's (`connections.move`)."""
    orm = Connection(
        tenant_id=tenant_id,
        key=key,
        name=name,
        url=url,
        sign_in=sign_in,
        signed_server=signed_server,
        added_by=added_by,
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


async def rename_key(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, key: str
) -> bool:
    """Give the connection another key: the operator's settings need the one it has."""
    return await _update_connection(session, tenant_id, connection_id, key=key)


async def upsert_signed(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    server: str,
    url: str,
    answers_per_person: bool,
    kept_to_spaces: bool,
) -> None:
    """The connection of an operator's `server`, which nobody added: made, or put back as the
    settings say. What admins decided about it stays."""
    says = {
        "url": url,
        "answers_per_person": answers_per_person,
        "kept_to_spaces": kept_to_spaces,
        "withdrawn": False,
    }
    await session.execute(
        insert(Connection)
        .values(
            tenant_id=tenant_id, key=server, name=server, sign_in="signed", signed_server=server,
            **says,
        )
        .on_conflict_do_update(constraint="uq_connections_signed_server", set_=says)
    )  # fmt: skip


async def withdraw_signed(session: AsyncSession, *, declared: Collection[tuple[str, str]]) -> int:
    """Withdraw each signed connection, in every workspace, whose server is not `declared` for
    it: pairs of a workspace (`<platform>:<its id there>`) and a server. Returns how many."""
    result = await session.execute(
        update(Connection)
        .where(
            Connection.sign_in == "signed",
            Connection.withdrawn.is_(False),
            Connection.tenant_id == Tenant.id,
            tuple_(Tenant.platform + ":" + Tenant.external_id, Connection.signed_server).not_in(
                declared
            ),
        )
        .values(withdrawn=True)
    )
    return cast(CursorResult[Any], result).rowcount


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


async def leave_to_admins(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> bool:
    """Nobody but the admins manages the connection from now on."""
    return await _update_connection(session, tenant_id, connection_id, added_by=None)


async def set_approve_until(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, until: datetime
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, approve_until=until)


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


async def set_skills_mode(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, skills: SkillsMode
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, skills=skills)


async def set_paused(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, paused: bool
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, paused=paused)


async def set_outside(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, outside: bool
) -> bool:
    """Let people from outside the team use the connection (or not). Checks nothing: the
    admin's request does, and the move writes it for less. Off ends the channel yeses with no
    person."""
    if not outside:
        await connection_consents.end_for_outside(session, connection_id=connection_id)
    return await _update_connection(session, tenant_id, connection_id, outside=outside)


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
    """Delete a share. The yeses it let people give end with it, and the outside switch of a
    connection with no share to everyone is off."""
    dropped = (
        await session.execute(
            delete(ConnectionShare)
            .where(ConnectionShare.tenant_id == tenant_id, ConnectionShare.id == share_id)
            .returning(
                ConnectionShare.connection_id,
                ConnectionShare.audience,
                ConnectionShare.person_id,
                ConnectionShare.state,
            )
        )
    ).first()
    if dropped is None:
        return False
    connection_id, audience, person_id, state = dropped
    if connection_id is not None and state == "approved":
        await connection_consents.end_for_share(
            session,
            tenant_id=tenant_id,
            connection_id=connection_id,
            audience=audience,
            person_id=person_id,
        )
        if audience == "everyone":
            await set_outside(
                session, tenant_id=tenant_id, connection_id=connection_id, outside=False
            )
    return True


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
    claimed (`told_at` set; one not marked told by `share_sent` within `CLAIM_LAPSES` is claimed
    again). The person who made or approved a share is never told it."""
    ids = locked_batch_ids(
        select(ConnectionShare.id)
        .where(
            ConnectionShare.state == "approved",
            ConnectionShare.audience == "person",
            claimable(ConnectionShare.told_at, ConnectionShare.retry_at, now),
            ConnectionShare.decided_at >= now - TELL_FOR,
            ConnectionShare.person_id.is_distinct_from(ConnectionShare.requested_by),
            ConnectionShare.person_id.is_distinct_from(ConnectionShare.decided_by),
            ConnectionShare.tenant_id.in_(
                select(Tenant.id).where(Tenant.platform == platform, Tenant.archived_at.is_(None))
            ),
        )
        .order_by(ConnectionShare.decided_at),
        limit,
    )
    rows = await session.scalars(
        update(ConnectionShare)
        .where(ConnectionShare.id.in_(ids))
        .values(told_at=now, retry_at=now + CLAIM_LAPSES)
        .returning(ConnectionShare)
    )
    return [ShareRow.model_validate(r) for r in rows]


async def share_sent(session: AsyncSession, share_id: uuid.UUID) -> None:
    """A claimed share's message went out: the claim is not claimed again."""
    await session.execute(
        update(ConnectionShare).where(ConnectionShare.id == share_id).values(retry_at=None)
    )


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
    reviewed once: a new one waits, or has no access where an admin gave the tool none; one
    already kept stays as it is, so another person's wording never takes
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

    def level(name: str) -> Level | None:
        return "none" if any(r.level == "none" for r in by_name.get(name, ())) else None

    stmt = (
        insert(ConnectionTool)
        .values(
            [
                {
                    "tenant_id": tenant_id,
                    "connection_id": connection_id,
                    "name": tool.name,
                    "digest": tool.digest,
                    "kind": tool.kind,
                    "level": level(tool.name),
                    "snapshot": tool.snapshot,
                }
                for tool in new
            ]
        )
        .on_conflict_do_nothing(index_elements=["connection_id", "name", "digest"])
        .returning(ConnectionTool.name, ConnectionTool.level)
    )
    added = list(await session.execute(stmt))
    for name, _ in added:
        kept = sorted(by_name.get(name, ()), key=lambda r: (r.level is not None, r.noted_at))
        for row in kept[: max(0, len(kept) + 1 - WORDINGS)]:
            await session.execute(
                delete(ConnectionTool).where(
                    ConnectionTool.connection_id == connection_id,
                    ConnectionTool.name == name,
                    ConnectionTool.digest == row.digest,
                )
            )
    return list(dict.fromkeys(name for name, given in added if given is None))


async def set_tool(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    name: str,
    level: Level,
    by: uuid.UUID | None,
    now: datetime,
    digest: str | None = None,
) -> bool:
    """The decision of an admin, or of the move (`by` None), on a tool, for every wording of it, or
    only the wording `digest`; no access holds for every wording. False when the tool is not
    listed."""
    named = (
        ConnectionTool.tenant_id == tenant_id,
        ConnectionTool.connection_id == connection_id,
        ConnectionTool.name == name,
    )
    if digest is not None and level != "none":
        named = (*named, ConnectionTool.digest == digest)
    result = await session.execute(
        update(ConnectionTool).where(*named).values(level=level, reviewed_by=by, reviewed_at=now)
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


async def approved_titles(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_ids: Collection[uuid.UUID]
) -> list[tuple[uuid.UUID, str, str]]:
    """Connection, tool and title, for each approved wording its server gave a title."""
    said = ConnectionTool.snapshot
    title = func.coalesce(said["title"].astext, said["annotations"]["title"].astext)
    rows = await session.execute(
        select(ConnectionTool.connection_id, ConnectionTool.name, title)
        .where(
            ConnectionTool.tenant_id == tenant_id,
            ConnectionTool.connection_id.in_(connection_ids),
            ConnectionTool.level.in_(("ask", "full")),
            title.is_not(None),
        )
        .order_by(ConnectionTool.noted_at)
    )
    return [(found, name, text) for found, name, text in rows]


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
