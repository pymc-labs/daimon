"""The workspace's agents, and which of them a person may chat with on the web."""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Set
from dataclasses import dataclass, field

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.web.access import Role, is_admin
from daimon.core.authz import Action, Place, Surface, authorize, build_agent_ref
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.stores import web_agent_grants, web_identities, web_invites
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import WebPersonRow
from daimon.core.turn_hold import TurnHold
from daimon.core.web_access import may_chat
from daimon.core.web_identity import WebPrincipal, place_of, principal_of
from daimon.core.web_roles_rules import roles_of
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: How long a workspace's agent list is reused before asking again.
AGENTS_TTL_S = 60.0


@dataclass
class AgentDirectory:
    """Each workspace's agents, listed at most once a minute."""

    _cache: dict[uuid.UUID, tuple[float, list[BetaManagedAgentsAgent]]] = field(
        default_factory=dict[uuid.UUID, tuple[float, list[BetaManagedAgentsAgent]]]
    )
    #: What a workspace was asked for and its newest list did not have.
    _missed: dict[uuid.UUID, set[str]] = field(default_factory=dict[uuid.UUID, set[str]])

    async def agents(
        self,
        anthropic: AsyncAnthropic,
        tenant_id: uuid.UUID,
        *,
        records: async_sessionmaker[AsyncSession],
    ) -> list[BetaManagedAgentsAgent]:
        """Every agent of the workspace: at Anthropic, and those Daimon keeps (`records`),
        such as a self-hosted agent."""
        cached = self._cache.get(tenant_id)
        if cached is None or time.monotonic() - cached[0] > AGENTS_TTL_S:
            listed = await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=records)
            cached = (time.monotonic(), listed)
            self._cache[tenant_id] = cached
            self._missed.pop(tenant_id, None)
        return cached[1]

    async def holding(
        self,
        anthropic: AsyncAnthropic,
        tenant_id: uuid.UUID,
        key: str,
        wanted: Callable[[BetaManagedAgentsAgent], bool],
        *,
        records: async_sessionmaker[AsyncSession],
    ) -> list[BetaManagedAgentsAgent]:
        """`agents`, asked again once when a kept list lacks the one `wanted`, which may be
        newer than the list. `key` names it, so one that is gone is asked for once a list."""
        before = self._cache.get(tenant_id)
        listed = await self.agents(anthropic, tenant_id, records=records)
        if any(wanted(agent) for agent in listed):
            return listed
        missed = self._missed.get(tenant_id, set[str]())
        kept = before is not None and self._cache.get(tenant_id) is before
        if kept and key not in missed:
            self.forget(tenant_id)
            listed = await self.agents(anthropic, tenant_id, records=records)
        self._missed[tenant_id] = {*missed, key}
        return listed

    def forget(self, tenant_id: uuid.UUID) -> None:
        """Drop a workspace's list, so an agent changed here shows on the next read."""
        self._cache.pop(tenant_id, None)

    def cached(self, tenant_id: uuid.UUID, agent_id: str) -> BetaManagedAgentsAgent | None:
        """An agent already listed, or None; never asks."""
        cached = self._cache.get(tenant_id)
        return next((a for a in cached[1] if a.id == agent_id), None) if cached else None


async def principal_now(db: AsyncSession, person: WebPersonRow) -> WebPrincipal:
    """Who the person's turns run as, with the role and groups they have at the time of asking."""
    role = (await roles_of(db, [person]))[person.id]
    identities = await web_identities.list_for_person(db, person_id=person.id)
    groups = frozenset(g for identity in identities for g in identity.groups)
    return await principal_of(db, person, role, groups=groups)


async def web_access(
    db: AsyncSession, *, person: WebPersonRow, admin: bool, groups: Set[str]
) -> Callable[[str], bool]:
    """Whether an agent's web grant, or the person's invitation, opens it to them, by its id."""
    tenant_id = person.tenant_id
    grants = await web_agent_grants.list_grants(db, tenant_id=tenant_id)
    invited = (
        await web_invites.invited_agent_ids(db, tenant_id=tenant_id, invite_id=person.invite_id)
        if person.invite_id is not None
        else frozenset[str]()
    )
    return lambda agent_id: may_chat(
        agent_id,
        grants.get(agent_id),
        is_visitor=person.kind == "visitor",
        is_admin=admin,
        groups=groups,
        invited_agent_ids=invited,
    )


async def chattable(
    db: AsyncSession,
    agents: list[BetaManagedAgentsAgent],
    *,
    person: WebPersonRow,
    role: Role,
    principal: WebPrincipal,
) -> list[BetaManagedAgentsAgent]:
    """The agents a person may chat with: allowed by the access policy, under a visitor's
    hold, and by each agent's web grant."""
    policy = await load_access_policy(db, tenant_id=person.tenant_id)
    allows = await web_access(db, person=person, admin=is_admin(role), groups=principal.groups)
    visitor = person.kind == "visitor"
    place = place_of(person.id)
    return [
        agent
        for agent in agents
        if allows(agent.id)
        and authorize(
            policy,
            subject=principal.subject,
            action=Action.RUN_AGENT,
            surface=Surface.WEB,
            agent=build_agent_ref(agent.name, agent.metadata),
            place=Place(channel_id=place, parent_channel_id=place),
            hold=TurnHold("web", place, client=True) if visitor else None,
        )
    ]
