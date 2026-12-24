"""Consents: a person's yes to an agent using their connections in one place.

A place is a conversation, a routine, a watch, a workflow or a channel. A conversation's yes
lasts 24 hours (and ends with the session it was given in); the others stand until taken back
(`stands`). A yes names one connection, or none for all that need only the question: a yes for
one connection never reads as a yes for another or for all, and one with no connection covers
every one. Only a channel's yes may have no person: it names its connection and is read only
for a person from outside, never as a team member's.

Each yes ends when the person, the agent, the connection, their share of it or the task goes,
when the agent is blocked, and for a channel's with no person when the connection's outside
switch goes off. Nothing here decides whether a yes is asked for or counts in a room.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import Connection, ConnectionConsent
from daimon.core.stores.thread_sessions import get_live_thread_session
from sqlalchemy import CursorResult, delete, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

PlaceKind = Literal["conversation", "routine", "watch", "workflow", "channel"]

LASTS: Final = timedelta(hours=24)
#: The kinds whose place is on a chat platform, which they name.
_ON_A_PLATFORM: Final = ("conversation", "channel")


@dataclass(frozen=True)
class ConsentKey:
    """Whose connections, for which agent (its Managed Agents id), in which place.
    All of it comes from the running turn or the task, never from what a tool was given.
    `place_id` is the turn's session thread, the id of a routine, watch or workflow, or a
    channel's id; `platform` is empty for a task. `connection_id` is empty for all."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: str
    platform: str
    place_id: str
    kind: PlaceKind = "conversation"
    connection_id: uuid.UUID | None = None

    def __post_init__(self) -> None:
        if not (self.agent_id and self.place_id) or (self.kind in _ON_A_PLATFORM) != bool(
            self.platform
        ):
            raise ValueError(
                "a consent names its agent and place, and a conversation or channel its platform"
            )
        if self.account_id is None and not (
            self.kind == "channel" and self.connection_id is not None
        ):
            raise ValueError("only a channel's consent has no person, and it names a connection")


@dataclass(frozen=True)
class Consent:
    """A yes that was given, and when."""

    key: ConsentKey
    allowed_at: datetime

    @property
    def stands(self) -> bool:
        """Whether it lasts until taken back, not a day."""
        return self.key.kind != "conversation"


async def allow(session: AsyncSession, key: ConsentKey) -> None:
    """The person said yes, now (or an admin's move wrote a channel's). The person's
    conversation yeses that ran out go."""
    if key.account_id is not None:
        await session.execute(
            delete(ConnectionConsent).where(
                ConnectionConsent.account_id == key.account_id,
                ConnectionConsent.kind == "conversation",
                ConnectionConsent.allowed_at < func.now() - LASTS,
            )
        )
    stmt = insert(ConnectionConsent).values(**asdict(key))
    await session.execute(
        stmt.on_conflict_do_update(
            constraint="uq_connection_consents_place", set_={"allowed_at": func.now()}
        )
    )


async def held(session: AsyncSession, key: ConsentKey) -> list[Consent]:
    """The yeses that cover `key`, valid or not: its own, and for a key naming a connection
    also the one for all. A yes of another person, agent, place or connection is never among
    them, and a key with no person finds only yeses with none."""
    covers = (
        or_(ConnectionConsent.connection_id == key.connection_id,
            ConnectionConsent.connection_id.is_(None))
        if key.connection_id is not None
        else ConnectionConsent.connection_id.is_(None)
    )  # fmt: skip
    rows = await session.scalars(
        select(ConnectionConsent).where(
            ConnectionConsent.tenant_id == key.tenant_id,
            ConnectionConsent.account_id.is_not_distinct_from(key.account_id),
            ConnectionConsent.agent_id == key.agent_id,
            ConnectionConsent.kind == key.kind,
            ConnectionConsent.platform == key.platform,
            ConnectionConsent.place_id == key.place_id,
            covers,
        )
    )
    return [
        Consent(
            ConsentKey(
                key.tenant_id,
                key.account_id,
                key.agent_id,
                key.platform,
                key.place_id,
                key.kind,
                row.connection_id,
            ),
            row.allowed_at,
        )
        for row in rows
    ]


async def is_allowed(session: AsyncSession, key: ConsentKey, *, now: datetime) -> bool:
    """Whether a yes covering `key` stands at `now`. A conversation with no live session keeps
    its yes until it runs out; one whose session began after it asks again."""
    for consent in await held(session, key):
        if consent.stands:
            return True
        if now >= consent.allowed_at + LASTS:
            continue
        assert key.account_id is not None, "a conversation's yes has a person"
        live = await get_live_thread_session(
            session,
            tenant_id=key.tenant_id,
            platform=key.platform,
            thread_id=key.place_id,
            account_id=key.account_id,
        )
        if live is None or live.created_at <= consent.allowed_at:
            return True
    return False


async def end_for_agent(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> None:
    """The agent is blocked or gone: everyone is asked again if it is let back in."""
    await session.execute(
        delete(ConnectionConsent).filter_by(tenant_id=tenant_id, agent_id=agent_id)
    )


async def end_for_place(session: AsyncSession, *, kind: PlaceKind, place_id: str) -> None:
    """The routine, watch, workflow or channel is gone. Ids of tasks are unique, so the
    place alone names its yeses."""
    await session.execute(delete(ConnectionConsent).filter_by(kind=kind, place_id=place_id))


async def end_for_person(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, connection_id: uuid.UUID
) -> None:
    """The person no longer reaches the connection: their yeses for it go, so a later share
    does not bring them back."""
    await session.execute(
        delete(ConnectionConsent).filter_by(
            tenant_id=tenant_id, account_id=account_id, connection_id=connection_id
        )
    )


async def end_for_share(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    audience: Literal["person", "everyone", "space"],
    person_id: uuid.UUID | None,
) -> None:
    """An approved share of the connection ended. Who loses their yeses for it: the named
    person; for a share to everyone or a Space, every person but whoever added the connection,
    who still reaches it. Someone who still reaches it another way is asked again, which a
    yes taken too far would not allow. A channel's yes with no person ends with the switch."""
    stmt = delete(ConnectionConsent).filter_by(tenant_id=tenant_id, connection_id=connection_id)
    if audience == "person":
        stmt = stmt.filter_by(account_id=person_id)
    else:
        adder = select(Connection.added_by).where(Connection.id == connection_id).scalar_subquery()
        stmt = stmt.where(
            ConnectionConsent.account_id.is_not(None),
            ConnectionConsent.account_id.is_distinct_from(adder),
        )
    await session.execute(stmt)


async def end_for_outside(session: AsyncSession, *, connection_id: uuid.UUID) -> None:
    """The connection's outside switch is off: the channel yeses with no person go."""
    await session.execute(
        delete(ConnectionConsent).where(
            ConnectionConsent.connection_id == connection_id, ConnectionConsent.account_id.is_(None)
        )
    )


async def list_people(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[uuid.UUID]:
    """Everyone with a yes in the workspace."""
    rows = await session.scalars(
        select(ConnectionConsent.account_id).where(
            ConnectionConsent.tenant_id == tenant_id, ConnectionConsent.account_id.is_not(None)
        )
    )
    return {account_id for account_id in rows if account_id is not None}


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    counted = select(func.count()).select_from(ConnectionConsent).filter_by(account_id=account_id)
    return await session.scalar(counted) or 0


async def delete_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge, or only `tenant_id`'s when the person left that workspace."""
    stmt = delete(ConnectionConsent).where(ConnectionConsent.account_id == account_id)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionConsent.tenant_id == tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount
