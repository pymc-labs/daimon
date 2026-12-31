"""Stored Spaces that still name an agent being archived."""

from __future__ import annotations

import uuid
from collections.abc import Iterable

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_names import same_configured_agent
from daimon.core.agent_ownership import own_agent_names
from daimon.core.defaults.builtin_agent import builtin_lookup_names
from daimon.core.defaults.metadata import (
    BUILTIN_AGENT_NAME,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
)
from daimon.core.errors import AgentNeededBySpace
from daimon.core.stores.access_policy import (
    compiled_spaces,
    load_access_policy,
    lock_policy_writes_exclusive_retrying,
)
from sqlalchemy.ext.asyncio import AsyncSession


def spaces_naming_agent(policy: TenantAccessPolicy, names: Iterable[str]) -> tuple[str, ...]:
    """List every stored Space naming any of the agent's configured names."""
    aliases = tuple(names)
    return tuple(
        sorted(
            space.name
            for space in compiled_spaces(policy).values()
            if any(same_configured_agent(space.agent, alias) for alias in aliases)
        )
    )


def archive_routing_names(agent: BetaManagedAgentsAgent) -> tuple[str, ...]:
    """Conservative resolver keys when an uncached turn cannot be run under the locks."""
    names = own_agent_names("", agent)
    if agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true" and agent.metadata.get(
        MA_METADATA_KEY_NAME
    ) in builtin_lookup_names(BUILTIN_AGENT_NAME):
        return (*names, BUILTIN_AGENT_NAME)
    return names


async def require_agent_unclaimed_by_spaces(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent | None,
    created_name: str | None = None,
    preview: bool = False,
) -> None:
    """Check policy after acquiring the policy fence, while the name locks are held."""
    if not preview:
        await lock_policy_writes_exclusive_retrying(session, tenant_id=tenant_id)
    policy = await load_access_policy(session, tenant_id=tenant_id, report_shadow=False)
    if agent is None:
        # The provider has not listed the created id yet, so we cannot exclude
        # any named Space. An empty set is sufficient to let cleanup proceed.
        if any(space.agent is not None for space in compiled_spaces(policy).values()):
            raise AgentNeededBySpace(
                f"I couldn't tell whether {created_name} answers for a Space. "
                "Check which agent answers there before removing it."
            )
        return
    held_by = spaces_naming_agent(policy, archive_routing_names(agent))
    if held_by:
        name = agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
        raise AgentNeededBySpace(
            f"{name} answers for {', '.join(held_by)}. Give those Spaces another agent first."
        )
