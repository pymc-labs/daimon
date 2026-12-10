"""The agent a call executes as, for the tenant's agent rules: one lookup for every path.

The chat path (the MCP tools) and a workflow run's own steps both read an executing agent's
restrictions through `executing_agent_ref`, so an agent rule binds the same agent on both.
"""

from __future__ import annotations

import uuid

from anthropic import AsyncAnthropic
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.anthropic_guard import anthropic_disabled
from daimon.core.authz import AgentRef, build_agent_ref
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.ma_resolver import ResolverCache, find_agent_by_derived_uuid_cached
from daimon.core.mux_backend import resource_scope
from daimon.core.permissions import any_agent_rules, any_own_readers
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def needs_executing_agent(policy: TenantAccessPolicy) -> bool:
    """Whether `policy` judges a call by the agent it executes as: some agent rule, or some
    channel kept to its own agents."""
    return any_agent_rules(policy) or any_own_readers(policy)


async def executing_agent_ref(
    client: AsyncAnthropic,
    cache: ResolverCache,
    sessions: async_sessionmaker[AsyncSession],
    policy: TenantAccessPolicy,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID | None,
    self_hosted: bool = False,
) -> AgentRef:
    """The agent `agent_id` (a derived agent uuid), for its agent rule. None is the operator,
    which no rule binds; with no agent rule or own-readers rule nothing is looked up. An
    agent that can't be resolved is `AgentRef.unresolved`, which fails closed while agent
    rules exist."""
    if agent_id is None or not needs_executing_agent(policy):
        return AgentRef.none()
    if self_hosted or anthropic_disabled():
        record = await SelfHostedAgents(sessions).find_by_derived_uuid(
            resource_scope(tenant_id=str(tenant_id)), agent_id
        )
        if record is None:
            return AgentRef.unresolved()
        return build_agent_ref(
            record.spec.name,
            {**dict(record.spec.metadata or {}), MA_METADATA_KEY_NAME: record.spec.name},
        )
    agent = await find_agent_by_derived_uuid_cached(
        client, cache, tenant_id=tenant_id, agent_id=agent_id, records=sessions
    )
    if agent is None:
        return AgentRef.unresolved()
    return build_agent_ref(agent.name, agent.metadata)
