"""Openings: the channels where a connection may be used although people from outside read there.

A row covers the channel and its threads. An admin makes one and ends it, and so does the move,
which marks its own. Nothing here decides who may use the connection in that room
(`connections.agent_use`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.core._models import ConnectionOpening
from daimon.core.stores import connection_consents
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, order=True)
class Channel:
    """A chat channel by its id on `platform`, never a thread's."""

    platform: str
    channel_id: str


async def open_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    channel: Channel,
    by_move: bool = False,
) -> None:
    """Open the connection in the channel. What an admin opened stays theirs when the move opens
    it too. An admin's own answer replaces what the move kept there for people from outside."""
    stmt = insert(ConnectionOpening).values(
        tenant_id=tenant_id,
        connection_id=connection_id,
        platform=channel.platform,
        channel_id=channel.channel_id,
        by_move=by_move,
    )
    if by_move:
        await session.execute(stmt.on_conflict_do_nothing(constraint="pk_connection_openings"))
        return
    await session.execute(
        stmt.on_conflict_do_update(constraint="pk_connection_openings", set_={"by_move": False})
    )
    await _forget_guests(session, connection_id, channel)


async def close_in(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID, channel: Channel
) -> None:
    """Close it there again, for people from outside too."""
    await session.execute(
        delete(ConnectionOpening).filter_by(
            tenant_id=tenant_id,
            connection_id=connection_id,
            platform=channel.platform,
            channel_id=channel.channel_id,
        )
    )
    await _forget_guests(session, connection_id, channel)


async def close_moved(session: AsyncSession, *, connection_id: uuid.UUID) -> None:
    """The move is undone: what an admin opened stays open."""
    await session.execute(
        delete(ConnectionOpening).filter_by(connection_id=connection_id, by_move=True)
    )


async def list_open_in(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel: Channel
) -> frozenset[uuid.UUID]:
    """The connections open in the channel."""
    ids = await session.scalars(
        select(ConnectionOpening.connection_id).filter_by(
            tenant_id=tenant_id, platform=channel.platform, channel_id=channel.channel_id
        )
    )
    return frozenset(ids)


async def list_channels(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> list[Channel]:
    """Where the connection is open, oldest first."""
    rows = await session.scalars(
        select(ConnectionOpening)
        .filter_by(tenant_id=tenant_id, connection_id=connection_id)
        .order_by(ConnectionOpening.created_at, ConnectionOpening.channel_id)
    )
    return [Channel(row.platform, row.channel_id) for row in rows]


async def _forget_guests(session: AsyncSession, connection_id: uuid.UUID, channel: Channel) -> None:
    await connection_consents.end_for_guests(
        session, connection_id=connection_id, channel=(channel.platform, channel.channel_id)
    )
