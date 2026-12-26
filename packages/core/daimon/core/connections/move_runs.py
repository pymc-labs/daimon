"""The routines, watches and workflows that run on an agent, with the person each runs for: they
go on using the servers the agent had when those become connections (`connections.move`)."""

from __future__ import annotations

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.config import Settings
from daimon.core.connections import standing
from daimon.core.stores import connection_run_asks, identity, routines, watches, workflows
from daimon.core.stores.connection_run_asks import TaskKind
from daimon.core.stores.domain import TenantRow
from daimon.core.workflows.catalog import agent_key
from daimon.core.workflows.connection_yes import uses_agent
from daimon.core.workflows.preflight import default_agent_name
from daimon.core.workflows.spec import parse_spec, slug
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class Task:
    kind: TaskKind
    id: str
    name: str
    owner: uuid.UUID | None


async def tasks_of(
    session: AsyncSession,
    settings: Settings,
    tenant: TenantRow,
    agent: BetaManagedAgentsAgent,
    *,
    now: datetime,
) -> list[Task]:
    agent_id, tenant_id = str(agent.id), tenant.id
    found: list[Task] = []
    mine = [
        r
        for r in await routines.list_routines_for_tenant(session, tenant_id=tenant_id)
        if r.agent_id == agent_id
    ]
    owners = {
        each.external_id: each.account_id
        for each in await identity.list_principals_by_external_ids(
            session,
            tenant_id=tenant_id,
            external_ids={r.created_by_user_id for r in mine if r.created_by_user_id},
        )
        if each.platform == tenant.platform
    }
    for routine in mine:
        owner = owners.get(routine.created_by_user_id or "")
        found.append(Task("routine", str(routine.id), routine.name or routine.agent_name, owner))
    for each in await watches.list_tenant_watches(session, tenant_id=tenant_id, now=now):
        if each.watch.agent_id == agent_id:
            found.append(Task("watch", str(each.watch.id), "A watch", each.watch.owner_account_id))
    default = slug(default_agent_name(settings))
    for flow in await workflows.list_workflows(session, tenant_id=tenant_id):
        live = flow.live_version and await workflows.get_version(
            session, tenant_id=tenant_id, workflow_id=flow.id, number=flow.live_version
        )
        if live and _runs_on(live.spec, agent, default):
            found.append(Task("workflow", str(flow.id), flow.name, live.published_by_account_id))
    return found


def _runs_on(spec: dict[str, Any], agent: BetaManagedAgentsAgent, default: str) -> bool:
    try:
        return uses_agent(parse_spec(spec), agent_key(agent), default_agent=default)
    except ValidationError:
        return False


async def allow(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    agent_id: str,
    tasks: Collection[Task],
    connection_id: uuid.UUID,
    people: Collection[uuid.UUID] | None,
) -> None:
    """The standing yes of each task whose owner is one of `people` (None: anyone). The other
    owners are noted as asked, so no run ever asks them."""
    for task in tasks:
        if task.owner is None:
            continue
        if people is not None and task.owner not in people:
            await connection_run_asks.open_ask(
                session,
                tenant_id=tenant_id,
                account_id=task.owner,
                agent_id=agent_id,
                kind=task.kind,
                place_id=task.id,
                connection_id=connection_id,
                state="declined",
            )
        else:
            await standing.allow(
                session,
                tenant_id=tenant_id,
                account_id=task.owner,
                agent_id=agent_id,
                kind=task.kind,
                place_id=task.id,
                connection_ids=[connection_id],
            )


__all__ = ["Task", "allow", "tasks_of"]
