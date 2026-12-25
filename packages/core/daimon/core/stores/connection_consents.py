"""Consents: a person's yes to an agent using their connections in one place.

A place is a conversation, a routine, a watch, a workflow, a channel, or `private`: all of the
person's private chats with the agent, on any app. A conversation's yes lasts 24 hours (and ends
with the session it was given in); the others stand until taken back. A yes names one connection
and is never one for another. Only a channel's yes may have no person: it is read only for a
person from outside, never as a team member's.

Each yes ends when the person, the agent, the connection, their share of it or the task goes,
when the agent is blocked, and for a channel's with no person when the connection's outside
switch goes off. A `private` one also ends when another member changes the agent
(`end_for_change`). Nothing here decides whether a yes is asked for or counts in a room.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import Connection, ConnectionConsent, ConnectionRunAsk
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import connection_run_asks as asks
from daimon.core.stores.thread_sessions import get_live_thread_session
from sqlalchemy import CursorResult, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

PlaceKind = Literal["conversation", "routine", "watch", "workflow", "channel", "private"]

LASTS: Final = timedelta(hours=24)
#: The kinds whose place is on a chat platform, which they name.
_ON_A_PLATFORM: Final = ("conversation", "channel")


@dataclass(frozen=True)
class ConsentKey:
    """Whose connections, for which agent (its Managed Agents id), in which place.
    All of it comes from the running turn or the task, never from what a tool was given.
    `place_id` is the turn's session thread, the id of a routine, watch or workflow, or a
    channel's id, empty for `private`; `platform` is empty for a task and for `private`."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: str
    platform: str
    place_id: str
    kind: PlaceKind = "conversation"

    def __post_init__(self) -> None:
        if (
            not self.agent_id
            or bool(self.place_id) == (self.kind == "private")
            or (self.kind in _ON_A_PLATFORM) != bool(self.platform)
        ):
            raise ValueError(
                "a consent names its agent, its place unless it is for every private chat, "
                "and a conversation or channel its platform"
            )
        if self.account_id is None and self.kind != "channel":
            raise ValueError("only a channel's consent has no person")


def private_key(*, tenant_id: uuid.UUID, account_id: uuid.UUID, agent_id: str) -> ConsentKey:
    """Where the person's yes for all their private chats with one agent is kept."""
    return ConsentKey(tenant_id, account_id, agent_id, "", "", "private")


async def allow(session: AsyncSession, key: ConsentKey, connection_id: uuid.UUID) -> None:
    """The person said yes to one connection, now (or an admin's move wrote a channel's). The
    person's conversation yeses that ran out go."""
    if key.account_id is not None:
        await session.execute(
            delete(ConnectionConsent).where(
                ConnectionConsent.account_id == key.account_id,
                ConnectionConsent.kind == "conversation",
                ConnectionConsent.allowed_at < func.now() - LASTS,
            )
        )
    stmt = insert(ConnectionConsent).values(**asdict(key), connection_id=connection_id)
    await session.execute(
        stmt.on_conflict_do_update(
            constraint="uq_connection_consents_place", set_={"allowed_at": func.now()}
        )
    )


async def held(
    session: AsyncSession, key: ConsentKey, *, now: datetime
) -> dict[uuid.UUID, datetime]:
    """Every yes that stands at `now` for the person, agent and place of `key`, and when it was
    given, by the connection it names. A yes of another person, agent or place is never among
    them, and a key with no person finds only yeses with none. A conversation with no live
    session keeps its yes until it runs out; one whose session began after it asks again."""
    rows = await session.scalars(
        select(ConnectionConsent).where(
            ConnectionConsent.tenant_id == key.tenant_id,
            ConnectionConsent.account_id.is_not_distinct_from(key.account_id),
            ConnectionConsent.agent_id == key.agent_id,
            ConnectionConsent.kind == key.kind,
            ConnectionConsent.platform == key.platform,
            ConnectionConsent.place_id == key.place_id,
        )
    )
    found = {row.connection_id: row.allowed_at for row in rows}
    if key.kind != "conversation" or not found:
        return found
    assert key.account_id is not None, "a conversation's yes has a person"
    live = await get_live_thread_session(
        session,
        tenant_id=key.tenant_id,
        platform=key.platform,
        thread_id=key.place_id,
        account_id=key.account_id,
    )
    return {
        connection: at
        for connection, at in found.items()
        if now < at + LASTS and (live is None or live.created_at <= at)
    }


async def end_for_agent(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> None:
    """The agent is blocked or gone: everyone is asked again if it is let back in."""
    await session.execute(
        delete(ConnectionConsent).filter_by(tenant_id=tenant_id, agent_id=agent_id)
    )
    await session.execute(
        delete(ConnectionRunAsk).filter_by(tenant_id=tenant_id, agent_id=agent_id)
    )


async def end_for_change(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str | uuid.UUID, by: uuid.UUID | None
) -> None:
    """Somebody changes what the agent is told or can do (its Managed Agents id, or the id its
    own rows have): the yes others gave it for their private chats is no yes to what it is now.
    A change by an admin ends none; `by` is None where nobody can say who made it. Call it
    before the change is written, or in its transaction."""
    rows = await session.scalars(
        select(ConnectionConsent).filter_by(tenant_id=tenant_id, kind="private")
    )
    ended = [
        row.id
        for row in rows
        if row.account_id != by
        and agent_id
        in (row.agent_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id))
    ]
    if not ended:
        return
    if by is not None:
        # Imported here: the rules import stores that import this one.
        from daimon.core.web_roles_rules import is_admin, role_of_account

        role = await role_of_account(session, tenant_id=tenant_id, account_id=by, chat_admin=False)
        if role is not None and is_admin(role):
            return
    await session.execute(delete(ConnectionConsent).where(ConnectionConsent.id.in_(ended)))


async def end_for_place(session: AsyncSession, *, kind: PlaceKind, place_id: str) -> None:
    """The routine, watch, workflow or channel is gone. Ids of tasks are unique, so the
    place alone names its yeses."""
    await session.execute(delete(ConnectionConsent).filter_by(kind=kind, place_id=place_id))
    if kind in asks.TASKS:
        await asks.delete_for_task(session, kind=cast(asks.TaskKind, kind), place_id=place_id)


async def move_task_agent(
    session: AsyncSession, *, kind: PlaceKind, place_id: str, agent_id: str
) -> None:
    """The task's owner gave it another agent themselves: their yes goes on with it, with what
    the task asked."""
    await session.execute(
        update(ConnectionConsent).filter_by(kind=kind, place_id=place_id).values(agent_id=agent_id)
    )
    await session.execute(
        update(ConnectionRunAsk).filter_by(kind=kind, place_id=place_id).values(agent_id=agent_id)
    )


async def end_for_task_connection(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    kind: PlaceKind,
    place_id: str,
    connection_id: uuid.UUID,
) -> None:
    """The person took back their own yes of a task for one connection, and no one else's."""
    await session.execute(
        delete(ConnectionConsent).filter_by(
            account_id=account_id, kind=kind, place_id=place_id, connection_id=connection_id
        )
    )


async def private_agents(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, connection_id: uuid.UUID
) -> list[str]:
    """The agents (Managed Agents ids) the person let use the connection in every private chat,
    the newest yes first."""
    rows = await session.scalars(
        select(ConnectionConsent.agent_id)
        .filter_by(
            tenant_id=tenant_id, account_id=account_id, connection_id=connection_id, kind="private"
        )
        .order_by(ConnectionConsent.allowed_at.desc())
    )
    return list(rows)


async def end_private(session: AsyncSession, key: ConsentKey, connection_id: uuid.UUID) -> None:
    """The person stops one agent using one connection in their private chats with it."""
    if key.kind != "private":
        raise ValueError("only a yes for every private chat is stopped here")
    await session.execute(
        delete(ConnectionConsent).filter_by(**asdict(key), connection_id=connection_id)
    )


async def end_for_person(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, connection_id: uuid.UUID
) -> None:
    """The person no longer reaches the connection: their yeses for it go, so a later share
    does not bring them back. A task of theirs that held one cannot use it any more."""
    await asks.fail_allowed(
        session,
        ConnectionRunAsk.tenant_id == tenant_id,
        ConnectionRunAsk.account_id == account_id,
        ConnectionRunAsk.connection_id == connection_id,
    )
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
    yes taken too far would not allow. A channel's yes with no person ends with the switch. A
    task that held one of them cannot use the connection any more."""
    adder = select(Connection.added_by).where(Connection.id == connection_id).scalar_subquery()
    lost = [
        ConnectionRunAsk.tenant_id == tenant_id,
        ConnectionRunAsk.connection_id == connection_id,
    ]
    if audience == "person":
        lost.append(ConnectionRunAsk.account_id == person_id)
    else:
        lost.append(ConnectionRunAsk.account_id.is_distinct_from(adder))
    await asks.fail_allowed(session, *lost)
    stmt = delete(ConnectionConsent).filter_by(tenant_id=tenant_id, connection_id=connection_id)
    if audience == "person":
        stmt = stmt.filter_by(account_id=person_id)
    else:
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


async def list_for_place(
    session: AsyncSession, *, kind: PlaceKind, place_id: str
) -> list[ConnectionConsent]:
    """Who said yes, to which connection, in the routine, watch or workflow."""
    rows = await session.scalars(select(ConnectionConsent).filter_by(kind=kind, place_id=place_id))
    return list(rows)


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
    """A privacy purge, or only `tenant_id`'s when the person left that workspace. A task of
    theirs that held one cannot use its connection any more."""
    stmt = delete(ConnectionConsent).where(ConnectionConsent.account_id == account_id)
    lost = [ConnectionRunAsk.account_id == account_id]
    if tenant_id is not None:
        stmt = stmt.where(ConnectionConsent.tenant_id == tenant_id)
        lost.append(ConnectionRunAsk.tenant_id == tenant_id)
    await asks.fail_allowed(session, *lost)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount
