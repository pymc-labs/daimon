"""Removed-YAML detection for each resource type.

Sweep reads the MA API directly (list-then-filter). The agent sweep also asks
whether an agent answers for a saved Space.
The YAML validation in apply.py is the guard against unsafe sweeps.

Per main-design 'Delete vs archive on MA':
- Agents: MA archive only (no hard delete).
- Environments: MA archive only (no hard delete).
- Skills: never swept. MA can only hard-delete one, and what pins it (an agent,
  a published workflow, a channel rule) is not all visible from here.
"""

from __future__ import annotations

import uuid

import structlog
from anthropic import AsyncAnthropic
from daimon.core.defaults.ma_index import (
    list_agents_by_tenant,
    list_environments_by_tenant,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    is_renamed_seeded_agent,
)
from daimon.core.defaults.report import Action, ResourceOutcome
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import archive_agent, archive_environment
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


def _is_defaults_managed(metadata: dict[str, str]) -> bool:
    """True when the resource was stamped by a defaults `reconcile_*` write.

    User forks (created via `daimon agents fork`, the chat `fork_agent` tool,
    etc.) leave this marker unset so the sweep ignores them. Without this filter the
    sweep would archive every user-created resource on the next `defaults
    apply` (which runs on every scheduler boot).
    """
    return metadata.get(MA_METADATA_KEY_MANAGED) == "true"


async def sweep_removed_agents(
    client: AsyncAnthropic,
    *,
    present_names: set[str],
    tenant_id: uuid.UUID,
    dry_run: bool,
    records: async_sessionmaker[AsyncSession],
) -> list[ResourceOutcome]:
    """Archive the seeded agents that left the tree. One that answers for a saved Space, or
    may, is kept and reported as deferred; the next apply asks again."""
    # Inline import: this module imports this package.
    from daimon.core.space_agents import run_defaults_again, why_cleanup_keeps_agent

    all_agents = await list_agents_by_tenant(client, tenant_id=tenant_id)
    outcomes: list[ResourceOutcome] = []
    for ag in all_agents:
        if not _is_defaults_managed(ag.metadata):
            continue
        name = ag.metadata.get(MA_METADATA_KEY_NAME, "")
        if name in present_names or is_renamed_seeded_agent(ag.metadata):
            # The renamed seeded agent is spared: see `LEGACY_BUILTIN_AGENT_NAME`.
            continue
        kept = await why_cleanup_keeps_agent(
            client,
            ag.id,
            tenant_id=tenant_id,
            records=records,
            kept=name,
            then=run_defaults_again(tenant_id),
        )
        if kept is not None:
            _log.warning(
                "defaults.sweep_agent_kept", tenant_id=str(tenant_id), name=name, reason=kept
            )
            outcomes.append(
                ResourceOutcome(
                    kind="agent",
                    name=name,
                    action=Action.DEFERRED,
                    anthropic_id=ag.id,
                    error=kept,
                )
            )
            continue
        if not dry_run:
            await archive_agent(client, ag.id, scope=resource_scope(tenant_id=str(tenant_id)))
        outcomes.append(
            ResourceOutcome(kind="agent", name=name, action=Action.ARCHIVED, anthropic_id=ag.id)
        )
    return outcomes


async def sweep_removed_environments(
    client: AsyncAnthropic,
    *,
    present_names: set[str],
    tenant_id: uuid.UUID,
    dry_run: bool,
) -> list[ResourceOutcome]:
    all_envs = await list_environments_by_tenant(client, tenant_id=tenant_id)
    outcomes: list[ResourceOutcome] = []
    for env in all_envs:
        if not _is_defaults_managed(env.metadata):
            continue
        name = env.metadata.get(MA_METADATA_KEY_NAME, "")
        if name in present_names:
            continue
        if dry_run:
            outcomes.append(
                ResourceOutcome(
                    kind="environment", name=name, action=Action.ARCHIVED, anthropic_id=env.id
                )
            )
            continue
        await archive_environment(client, env.id, scope=resource_scope(tenant_id=str(tenant_id)))
        outcomes.append(
            ResourceOutcome(
                kind="environment", name=name, action=Action.ARCHIVED, anthropic_id=env.id
            )
        )
    return outcomes
