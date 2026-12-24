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
from typing import Final, Literal, cast

import structlog
from daimon.core.connections.access import Sessions
from daimon.core.connections.model import Person
from daimon.core.stores import connection_consents, connection_run_asks
from daimon.core.stores import connections as store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connection_run_asks import AskState, RunAskRow, TaskKind
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

#: What the run's agent reads where a connection is not usable: the same for one the owner has
#: not allowed, one they cannot use and one that does not exist, so it tells nothing.
LOST: Final = "The person this runs for cannot use {name} any more."

UseState = Literal["allowed", "waiting", "declined", "lost"]
_STATE: Final[dict[AskState, UseState]] = {
    "allowed": "allowed",
    "pending": "waiting",
    "declined": "declined",
    "failed": "lost",
}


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
        session, kind=kind, place_id=place_id, connection_id=connection_id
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
    session: AsyncSession, *, tenant_id: uuid.UUID, kind: TaskKind, place_id: str
) -> list[Use]:
    """What the task uses and where each stands, by connection name."""
    rows: list[RunAskRow] = await connection_run_asks.list_for_task(
        session, kind=kind, place_id=place_id
    )
    found: list[Use] = []
    for row in rows:
        conn = await store.get_connection(
            session, tenant_id=tenant_id, connection_id=row.connection_id
        )
        if conn is not None:
            found.append(Use(conn.id, conn.name, _STATE[row.state]))
    return sorted(found, key=lambda use: use.name.casefold())


__all__ = [
    "LOST",
    "Use",
    "UseState",
    "allow",
    "ask",
    "key_of",
    "owner_gone",
    "stop",
    "uses",
]
