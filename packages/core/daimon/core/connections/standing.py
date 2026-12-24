"""A person's standing yes to a routine, watch or workflow using one of their connections.

The one place that writes it, asks for it and ends it. A yes names the task, its agent and one
connection, and nothing else: it opens no other connection, task or agent. It is written only
by the person's own press or act (the card of `use_my_connections`, creating a watch in their
own turn, publishing or accepting a workflow, or their press on the card a run sends) and ends
through `connection_consents` (the task, its room or agent changes, the person, agent,
connection or their share goes). `connection_run_asks` records what a task asked for, so the
owner is asked once and the page can list it.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal, cast

import structlog
from daimon.core._models import PlatformChannelName
from daimon.core.call_place import CallPlace
from daimon.core.config import Settings
from daimon.core.confirmation import card_words
from daimon.core.connections.access import Sessions, reachable
from daimon.core.connections.agent_use import (
    UNKNOWN,
    YOUR_OWN,
    AgentTurn,
    agent_use,
    pick,
    shown_in,
    turn_of,
)
from daimon.core.connections.model import Person, Reach, Refused
from daimon.core.cron_words import routine_phrase
from daimon.core.rule_views import routine_destination_channel
from daimon.core.stores import connection_consents, connection_run_asks
from daimon.core.stores import connections as store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connection_run_asks import AskState, RunAskRow, TaskKind
from daimon.core.stores.domain import RoutineRow, TurnOriginRow
from daimon.core.stores.routines import list_routines_for_tenant
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

#: What the run's agent reads where a connection is not usable: the same for one the owner has
#: not allowed, one they cannot use and one that does not exist, so it tells nothing.
LOST: Final = "The person this runs for cannot use {name} any more."

NOT_YOUR_OWN: Final = (
    "A watch can use a connection only when its owner asks for it in their own message. "
    "Ask for it yourself in this chat."
)

NOT_YOUR_YES: Final = (
    "Only the person a task runs for can take back its yes. Ask them, or an admin to stop the task."
)

NO_SUCH_USE: Final = "{task} does not use a connection called {name} with your yes."

NO_ROUTINE: Final = "You have no routine of that name with this agent. Check your routines."

UseState = Literal["allowed", "waiting", "declined", "lost"]
_STATE: Final[dict[AskState, UseState]] = {
    "allowed": "allowed",
    "pending": "waiting",
    "declined": "declined",
    "failed": "lost",
}


async def asked_by_owner(
    session: AsyncSession,
    origin: TurnOriginRow,
    place: CallPlace,
    *,
    owner: uuid.UUID,
    shared: bool,
    now: datetime,
) -> bool:
    """Whether `owner`'s own message, or their press on a card of such a turn, began this turn:
    not a task another agent handed over, a helper's turn or one on a hosted thread people share.
    Only then does making a watch or workflow count as their yes."""
    turn = await turn_of(session, origin, place, now=now, shared=shared)
    return turn.own and turn.person is not None and turn.person.account_id == owner


def key_of(
    *, tenant_id: uuid.UUID, account_id: uuid.UUID, agent_id: str, kind: TaskKind, place_id: str
) -> ConsentKey:
    """Where a task's yes is kept, for the person it runs for."""
    return ConsentKey(tenant_id, account_id, agent_id, "", place_id, kind)


async def allow(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: str,
    kind: TaskKind,
    place_id: str,
    connection_ids: Iterable[uuid.UUID],
) -> None:
    """The person's yes for each connection, for this task alone."""
    base = key_of(
        tenant_id=tenant_id, account_id=account_id, agent_id=agent_id, kind=kind, place_id=place_id
    )
    for connection_id in connection_ids:
        await connection_consents.allow(session, _with(base, connection_id))
        await connection_run_asks.settle(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            kind=kind,
            place_id=place_id,
            connection_id=connection_id,
            state="allowed",
        )


def _with(base: ConsentKey, connection_id: uuid.UUID) -> ConsentKey:
    return ConsentKey(
        base.tenant_id, base.account_id, base.agent_id, "", base.place_id, base.kind, connection_id
    )


async def stop(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: str,
    kind: TaskKind,
    place_id: str,
    connection_id: uuid.UUID,
) -> None:
    """The person takes the yes back. They are not asked again by a run; they can allow it
    again from the agent."""
    await connection_consents.end_for_task_connection(
        session, account_id=account_id, kind=kind, place_id=place_id, connection_id=connection_id
    )
    await connection_run_asks.settle(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        kind=kind,
        place_id=place_id,
        connection_id=connection_id,
        state="declined",
    )


async def stop_named(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    kind: TaskKind,
    place_id: str,
    name: str,
) -> bool:
    """The person takes back their own yes for the connection of the task that has this name.
    False when they have none by it."""
    wanted = name.strip().casefold()
    found = [
        use
        for use in await uses(
            session, tenant_id=tenant_id, kind=kind, place_id=place_id, account_id=account_id
        )
        if use.name.casefold() == wanted
    ]
    return len(found) == 1 and await stop_own(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        kind=kind,
        place_id=place_id,
        connection_id=found[0].connection_id,
    )


async def stop_own(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    kind: TaskKind,
    place_id: str,
    connection_id: uuid.UUID,
) -> bool:
    """The person takes back their own yes for one connection of the task. False when they
    have none there."""
    rows = await connection_run_asks.list_for_task(session, kind=kind, place_id=place_id)
    mine = [r for r in rows if r.account_id == account_id and r.connection_id == connection_id]
    for row in mine:
        await stop(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=row.agent_id,
            kind=kind,
            place_id=place_id,
            connection_id=connection_id,
        )
    return bool(mine)


async def ask(
    sessions: Sessions,
    *,
    person: Person,
    agent_id: str,
    task: tuple[str, str],
    connection_id: uuid.UUID,
) -> bool:
    """A run lacked the yes: note it, once. True the first time, when its owner is to be asked.
    Nothing here ever raises into the run."""
    kind, place_id = task
    if kind not in connection_run_asks.TASKS:
        return False
    try:
        async with sessions.begin() as session:
            return await connection_run_asks.open_ask(
                session,
                tenant_id=person.tenant_id,
                account_id=person.account_id,
                agent_id=agent_id,
                kind=cast(TaskKind, kind),
                place_id=place_id,
                connection_id=connection_id,
            )
    except Exception:  # named boundary: a note that cannot be written never fails the run
        log.warning("connections.run_ask_failed", exc_info=True)
        return False


async def owner_gone(
    sessions: Sessions, *, tenant_id: uuid.UUID, agent_id: str, task: tuple[str, str]
) -> None:
    """A run found nobody to run for: each connection it held a yes for is lost, and the
    admins are told once."""
    kind, place_id = task
    if kind not in connection_run_asks.TASKS:
        return
    try:
        async with sessions.begin() as session:
            await connection_run_asks.fail_task(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                kind=cast(TaskKind, kind),
                place_id=place_id,
            )
    except Exception:  # named boundary: as `ask`
        log.warning("connections.run_lost_failed", exc_info=True)


@dataclass(frozen=True)
class Use:
    """One connection a task uses, as its page shows it."""

    connection_id: uuid.UUID
    name: str
    state: UseState


async def uses(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    kind: TaskKind,
    place_id: str,
    account_id: uuid.UUID | None = None,
) -> list[Use]:
    """What the task uses and where each stands, by connection name. With `account_id`, only
    what that person said yes to or was asked."""
    rows: list[RunAskRow] = await connection_run_asks.list_for_task(
        session, kind=kind, place_id=place_id
    )
    found: list[Use] = []
    for row in rows:
        if account_id is not None and row.account_id != account_id:
            continue
        conn = await store.get_connection(
            session, tenant_id=tenant_id, connection_id=row.connection_id
        )
        if conn is not None:
            found.append(Use(conn.id, conn.name, _STATE[row.state]))
    return sorted(found, key=lambda use: use.name.casefold())


@dataclass(frozen=True)
class RoutineYes:
    """What the person is asked to let one of their routines use: the routine, the connection,
    and the words of the card."""

    routine: RoutineRow
    reach: Reach
    where: str

    @property
    def name(self) -> str:
        return routine_name(self.routine)


def routine_name(row: RoutineRow) -> str:
    """What people call the routine: its title, or when it runs."""
    return row.name or routine_phrase(row.cron_expr, row.timezone)


async def routine_yes(
    sessions: Sessions,
    settings: Settings,
    turn: AgentTurn,
    *,
    connection: str,
    routine: str,
    now: datetime,
) -> RoutineYes | Refused:
    """The routine and the connection a person's yes is asked for, from what the agent named.
    Only their own routine with this agent, and only a connection they may name where they
    ask; each is refused in the words any name that is not theirs gets."""
    person = turn.person
    if person is None or not turn.asks:
        return Refused(YOUR_OWN)
    use = await agent_use(sessions, settings, turn, now=now)
    if isinstance(use, Refused):
        return use
    shown, _ = await shown_in(sessions, person, turn.place, now=now)
    reaches = [
        reach
        for reach in await reachable(sessions, person, now=now)
        if shown is None or reach.connection.id in shown
    ]
    found = pick(reaches, connection, missing=UNKNOWN)
    if isinstance(found, Refused):
        return found
    async with sessions() as session:
        routines = [
            row
            for row in await list_routines_for_tenant(session, tenant_id=person.tenant_id)
            if row.created_by_user_id == person.platform_user_id and row.agent_id == turn.agent_id
        ]
        named = [row for row in routines if str(row.id) == routine or _is_called(row, routine)]
        if len(named) != 1:
            return Refused(NO_ROUTINE)
        where = await where_of(session, named[0], person.platform)
    return RoutineYes(named[0], found, where)


def _is_called(row: RoutineRow, wanted: str) -> bool:
    return bool(row.name) and row.name.casefold() == wanted.strip().casefold()


async def where_of(session: AsyncSession, row: RoutineRow, platform: str) -> str:
    """Where a routine's answers go, in a person's words."""
    channel = routine_destination_channel(row)
    if channel is None:
        return "you in a private message"
    name = await session.scalar(
        select(PlatformChannelName.name).where(
            PlatformChannelName.tenant_id == row.tenant_id,
            PlatformChannelName.platform == platform,
            PlatformChannelName.channel_id == channel,
            PlatformChannelName.status == "named",
        )
    )
    return f"#{card_words(name, limit=80)}" if name else "its channel"


__all__ = [
    "LOST",
    "NOT_YOUR_OWN",
    "NOT_YOUR_YES",
    "NO_ROUTINE",
    "NO_SUCH_USE",
    "RoutineYes",
    "Use",
    "UseState",
    "allow",
    "ask",
    "asked_by_owner",
    "key_of",
    "owner_gone",
    "routine_name",
    "routine_yes",
    "where_of",
    "stop",
    "stop_named",
    "stop_own",
    "uses",
]
