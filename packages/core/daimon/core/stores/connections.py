"""Store for connections: outside servers of tools, skills and knowledge, reached through Daimon.

A connection has shares (who reaches it, or an agent) and the tools it lists, with the level an
admin set for each. Every function runs in the caller's session and transaction and takes the
tenant, so one workspace never reads another's rows.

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
    ConnectionTool,
    Tenant,
)
from daimon.core.errors import StoreError
from daimon.core.stores import connection_consents
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import CursorResult, delete, func, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_shares",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

SignIn = Literal["none", "key", "person", "signed"]
ToolKind = Literal["read", "change"]
Level = Literal["none", "ask", "full"]
"""What a tool may do: nothing, run after a person's yes, or run."""
Audience = Literal["person", "everyone", "space"]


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
    paused: bool
    paused_by: uuid.UUID | None = None
    preapproved: bool = False
    outside: bool = False
    only_in: tuple[str, ...] | None = None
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
    requested_by: uuid.UUID | None
    created_at: datetime


class ConnectionToolRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    connection_id: uuid.UUID
    name: str
    kind: ToolKind
    level: Level | None
    snapshot: dict[str, Any]
    noted_at: datetime


@dataclass(frozen=True)
class ToolNote:
    """A tool as the server lists it now: what `note_tools` compares and stores."""

    name: str
    kind: ToolKind
    snapshot: dict[str, Any]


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
    preapproved: bool = False,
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
        preapproved=preapproved,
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
    """Remove a connection with its shares, tools and approvals."""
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


async def rename(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, name: str
) -> bool:
    """Call the connection something else; its key stays."""
    return await _update_connection(session, tenant_id, connection_id, name=name)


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
            preapproved=True, **says,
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
    """Take a moved connection's `approve_until`, so one listing alone sets levels. None when
    another took it."""
    until = await session.scalar(
        select(Connection.approve_until)
        .where(Connection.tenant_id == tenant_id, Connection.id == connection_id)
        .with_for_update()
    )
    if until is not None:
        await _update_connection(session, tenant_id, connection_id, approve_until=None)
    return until


async def set_paused(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    paused: bool,
    by: uuid.UUID | None,
) -> bool:
    """Pause it (`by` whom), or let it go on."""
    values = {"paused": paused, "paused_by": by if paused else None}
    return await _update_connection(session, tenant_id, connection_id, **values)


async def set_preapproved(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, preapproved: bool
) -> bool:
    return await _update_connection(session, tenant_id, connection_id, preapproved=preapproved)


async def set_outside(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, outside: bool
) -> bool:
    """Let people from outside the team use the connection (or not). Checks nothing: the
    admin's request does, and the move writes it for less. Off ends the channel yeses with no
    person."""
    if not outside:
        await connection_consents.end_for_connection(
            session, connection_id=connection_id, outside=True
        )
    return await _update_connection(session, tenant_id, connection_id, outside=outside)


async def set_only_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    channels: Collection[str] | None,
) -> bool:
    """Keep the connection to these channels, or with None let it work anywhere again. An empty
    list is no channel, never anywhere. Checks nothing: the request does."""
    value = None if channels is None else sorted(set(channels))
    return await _update_connection(session, tenant_id, connection_id, only_in=value)


async def add_share(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID | None = None,
    agent_id: uuid.UUID | None = None,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
    requested_by: uuid.UUID | None,
) -> ShareRow:
    """Add a share of a connection or of an agent. The same share made twice is one row."""
    stmt = (
        insert(ConnectionShare)
        .values(
            tenant_id=tenant_id,
            connection_id=connection_id,
            agent_id=agent_id,
            audience=audience,
            person_id=person_id,
            space_id=space_id,
            requested_by=requested_by,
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


async def drop_share(session: AsyncSession, *, tenant_id: uuid.UUID, share_id: uuid.UUID) -> bool:
    """Delete a share. Dropping the share to everyone turns the outside switch off, so people from
    outside never keep a connection that nobody here shares any more."""
    dropped = (
        await session.execute(
            delete(ConnectionShare)
            .where(ConnectionShare.tenant_id == tenant_id, ConnectionShare.id == share_id)
            .returning(ConnectionShare.connection_id, ConnectionShare.audience)
        )
    ).first()
    if dropped is None:
        return False
    connection_id, audience = dropped
    if connection_id is not None and audience == "everyone":
        await set_outside(session, tenant_id=tenant_id, connection_id=connection_id, outside=False)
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
    left that workspace."""
    stmt = delete(ConnectionShare).where(ConnectionShare.person_id == account_id)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionShare.tenant_id == tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount


async def note_tools(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    listed: Sequence[ToolNote],
) -> None:
    """Record what the server lists now. A tool keeps its level whatever its wording says; one the
    server no longer lists keeps its row."""
    if not listed:
        return
    stmt = insert(ConnectionTool).values(
        [
            {
                "tenant_id": tenant_id,
                "connection_id": connection_id,
                "name": tool.name,
                "kind": tool.kind,
                "snapshot": tool.snapshot,
            }
            for tool in {tool.name: tool for tool in listed}.values()
        ]
    )
    await session.execute(
        stmt.on_conflict_do_update(
            constraint="pk_connection_tools",
            set_={"kind": stmt.excluded.kind, "snapshot": stmt.excluded.snapshot},
            where=or_(
                ConnectionTool.kind != stmt.excluded.kind,
                ConnectionTool.snapshot != stmt.excluded.snapshot,
            ),
        )
    )


async def forget_listed(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> None:
    """Drop what was stored of the server's tools but the levels an admin set."""
    held = (
        ConnectionTool.tenant_id == tenant_id,
        ConnectionTool.connection_id == connection_id,
    )
    await session.execute(delete(ConnectionTool).where(*held, ConnectionTool.level.is_(None)))
    await session.execute(update(ConnectionTool).where(*held).values(snapshot={}))


async def set_level(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    name: str,
    level: Level,
) -> bool:
    """What an admin, or the move, lets a tool do. False when the tool is not listed."""
    result = await session.execute(
        update(ConnectionTool)
        .where(
            ConnectionTool.tenant_id == tenant_id,
            ConnectionTool.connection_id == connection_id,
            ConnectionTool.name == name,
        )
        .values(level=level)
    )
    return _changed(result)


async def list_tools(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> list[ConnectionToolRow]:
    rows = await session.scalars(
        select(ConnectionTool)
        .where(ConnectionTool.tenant_id == tenant_id, ConnectionTool.connection_id == connection_id)
        .order_by(ConnectionTool.name)
    )
    return [ConnectionToolRow.model_validate(r) for r in rows]


async def titles(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_ids: Collection[uuid.UUID]
) -> list[tuple[uuid.UUID, str, str]]:
    """Connection, tool and title, for each tool an admin did not turn off that has a title."""
    said = ConnectionTool.snapshot
    title = func.coalesce(said["title"].astext, said["annotations"]["title"].astext)
    rows = await session.execute(
        select(ConnectionTool.connection_id, ConnectionTool.name, title).where(
            ConnectionTool.tenant_id == tenant_id,
            ConnectionTool.connection_id.in_(connection_ids),
            ConnectionTool.level.is_distinct_from("none"),
            title.is_not(None),
        )
    )
    return [(found, name, text) for found, name, text in rows]
