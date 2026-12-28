"""Resolve tenant-owned resources without provider I/O.

Admission still carries the historical SDK-shaped policy facts. These local
projections keep existing policy and billing callers working, with the record's
tools, skills, MCP servers and model; the self-hosted driver reads the full mux
records through its injected resource ports.
"""

from __future__ import annotations

from uuid import UUID

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from daimon.core.agent_record_facts import agent_facts, environment_facts
from daimon.core.channel_environments import has_unrestricted_network
from daimon.core.defaults.ma_index import find_environments_by_daimon_tag
from daimon.core.defaults.owned import reconcile_owned_environment
from daimon.core.ma_resolver import MAResolverMissError, named_record
from daimon.core.specs import EnvironmentSpec
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.turn.errors import AdmissionDenied
from mux.contracts.ids import ResourceRef, Scope
from mux.errors import ProviderError
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def resolve_records(
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: Scope,
    *,
    agent_name: str,
    environment_name: str,
    responder_id: str | None,
) -> tuple[BetaManagedAgentsAgent, BetaEnvironment]:
    try:
        agent = (
            await SelfHostedAgents(sessionmaker).retrieve(
                scope,
                ResourceRef(
                    id=responder_id,
                    kind="agent",
                    provider=LOOP.provider,
                    tenant_id=scope.tenant_id,
                    account_scope_id=scope.tenant_id,
                ),
            )
            if responder_id is not None
            else await named_record(sessionmaker, scope, "agent", agent_name)
        )
    except ProviderError as error:
        if error.category != "not_found":
            raise AdmissionDenied(reason="backend_unsupported") from None
        agent = None
    if agent is None:
        raise MAResolverMissError(
            kind="agent", tenant_id=UUID(scope.tenant_id), daimon_tag=agent_name
        )
    try:
        environment = await named_record(sessionmaker, scope, "environment", environment_name)
    except ProviderError:
        raise AdmissionDenied(reason="backend_unsupported") from None
    if environment is None:
        raise MAResolverMissError(
            kind="environment", tenant_id=UUID(scope.tenant_id), daimon_tag=environment_name
        )
    return (
        agent_facts(agent, tenant_id=scope.tenant_id),
        environment_facts(environment, tenant_id=scope.tenant_id),
    )


async def names_a_record(
    sessionmaker: async_sessionmaker[AsyncSession], scope: Scope, agent_name: str
) -> bool:
    """A Daimon record answers to `agent_name`, as one a convert moved off Managed Agents does."""
    return await named_record(sessionmaker, scope, "agent", agent_name) is not None


async def add_environment_record(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: UUID,
    name: str,
) -> bool:
    """The record of an environment that so far exists only at Anthropic, for the first of
    Daimon's own agents to run in it. False when there is none, or it limits the network: a
    record can't hold that rule."""
    at_anthropic = await find_environments_by_daimon_tag(client, tenant_id=tenant_id, name=name)
    if not at_anthropic or not has_unrestricted_network(at_anthropic[0]):
        return False
    try:
        await reconcile_owned_environment(
            sessionmaker,
            EnvironmentSpec(name=name),
            tenant_id=tenant_id,
            dry_run=False,
            account_id=None,
        )
    except ProviderError as error:
        if error.category != "conflict":  # another turn just made it
            raise
    return True
