"""Removed-YAML detection for each resource type.

Sweep reads the MA API directly (list-then-filter) with no DB reads; the one
DB fact the skill sweep needs, which skills a channel rule adds, is read by
the caller and passed in. The YAML validation in apply.py is the guard
against unsafe sweeps.

Per main-design 'Delete vs archive on MA':
- Agents: MA archive only (no hard delete).
- Environments: MA archive only (no hard delete).
- Skills: hard-delete only.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import SkillListResponse
from daimon.core.defaults.ma_index import (
    list_agents_by_tenant,
    list_environments_by_tenant,
    list_referenced_skill_ids,
    list_skills_strict,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    is_renamed_seeded_agent,
    strip_tenant_prefix,
)
from daimon.core.defaults.report import Action, ResourceOutcome
from daimon.core.errors import AgentNeededBySpace, DefaultsError
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import archive_agent, archive_environment
from daimon.core.stores.access_policy import AccessPolicyUnreadable, PolicyBusyError
from sqlalchemy.ext.asyncio import AsyncSession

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
    session: AsyncSession | None = None,
) -> list[ResourceOutcome]:
    all_agents = await list_agents_by_tenant(client, tenant_id=tenant_id)
    outcomes: list[ResourceOutcome] = []
    for ag in all_agents:
        if not _is_defaults_managed(ag.metadata):
            continue
        name = ag.metadata.get(MA_METADATA_KEY_NAME, "")
        if name in present_names or is_renamed_seeded_agent(ag.metadata):
            # The renamed seeded agent is spared: see `LEGACY_BUILTIN_AGENT_NAME`.
            continue
        try:
            if dry_run:
                # The archive guard reads ownership metadata from defaults.
                from daimon.core.agent_space_references import require_agent_unclaimed_by_spaces

                if session is None:
                    raise AccessPolicyUnreadable(tenant_id=tenant_id)
                await require_agent_unclaimed_by_spaces(
                    session, tenant_id=tenant_id, agent=ag, preview=True
                )
            else:
                await archive_agent(
                    client,
                    ag.id,
                    scope=resource_scope(tenant_id=str(tenant_id)),
                    session=session,
                    agent=ag,
                    wait_for_names=False,
                )
        except (AgentNeededBySpace, AccessPolicyUnreadable, PolicyBusyError) as exc:
            outcomes.append(
                ResourceOutcome(
                    kind="agent",
                    name=name,
                    action=Action.DEFERRED,
                    anthropic_id=ag.id,
                    error=f"Kept {name}. {exc}",
                )
            )
            continue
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


async def sweep_removed_skills(
    client: AsyncAnthropic,
    *,
    present_names: set[str],
    tenant_id: uuid.UUID,
    dry_run: bool,
    channel_skill_ids: Collection[str],
    session: AsyncSession | None,
    skills_view: list[SkillListResponse] | None = None,
) -> list[ResourceOutcome]:
    """Delete seeded skills that belong to this tenant and are no longer in the defaults tree.

    present_names carries canonical (tenant-prefixed) display titles — the caller
    must map bare skill names through tenant_scoped_display_title before passing them
    here. Passing bare names was a past bug, causing a mismatch against
    the prefixed titles on MA.

    Candidate filter (in order — all must pass):
      1. source == "custom"  (skip anthropic built-ins)
      2. display_title is not None
      3. strip_tenant_prefix returns non-None (only this tenant's own skills)
      4. "/" not in stripped body (seeded shape only — synced-shaped titles are NEVER
         sweep candidates; the sweep only manages seeded defaults)

    Skills passing all four filters are then spared if:
      - display_title is in present_names (still in the defaults tree), OR
      - skill id is in referenced_skill_ids (an agent still pins it), OR
      - skill id is in channel_skill_ids (a channel rule still adds it; a
        session in that channel resolves it, so deleting it fails every turn
        there)

    The agent and channel sets above are snapshots, a cheap first filter. A real
    delete is then decided again on `session` (required unless dry_run) just
    before it runs (`delete_skill_unless_attached`), so an agent or channel
    attached since the snapshot keeps its skill.

    A full skills.list page raises SkillsListTruncatedError BEFORE any delete
    decision; _run_sweep's existing except (APIError, DaimonError) boundary converts
    it to ResourceOutcome(FAILED, "<sweep>") with zero deletions.
    """
    # Imported here, as in `reconcile_skill`.
    from daimon.core.skills.attachments import delete_skill_unless_attached

    all_skills = skills_view if skills_view is not None else await list_skills_strict(client)
    # Skills carry no daimon_managed marker (MA skills have no metadata field),
    # so — unlike the agent/env sweeps — we cannot tell a defaults-created skill
    # from a user-synced one. Spare any skill an agent still pins so the sweep
    # never deletes a live agent's skill out from under it.
    referenced_skill_ids = await list_referenced_skill_ids(client)
    outcomes: list[ResourceOutcome] = []
    for sk in all_skills:
        if sk.source != "custom":
            continue
        display_title = sk.display_title
        if display_title is None:
            continue
        stripped = strip_tenant_prefix(tenant_id=tenant_id, display_title=display_title)
        if stripped is None:
            # Not this tenant's skill — structurally impossible to be our candidate.
            continue
        if "/" in stripped:
            # Synced-shaped title ({t8}-{agent}/{name}) — never a seeded-sweep candidate.
            continue
        # This skill belongs to this tenant (seeded shape). Check spare conditions.
        if display_title in present_names:
            continue
        if sk.id in referenced_skill_ids:
            _log.info("defaults.sweep_skip_referenced_skill", name=display_title, skill_id=sk.id)
            continue
        if sk.id in channel_skill_ids:
            _log.info("defaults.sweep_skip_channel_skill", name=display_title, skill_id=sk.id)
            continue
        if dry_run:
            outcomes.append(
                ResourceOutcome(
                    kind="skill", name=display_title, action=Action.DELETED, anthropic_id=sk.id
                )
            )
            continue
        if session is None:
            raise DefaultsError("the skill sweep needs a database session to delete")
        outcome = await delete_skill_unless_attached(
            client,
            session,
            skill_id=sk.id,
            detach=False,
            scope=resource_scope(tenant_id=str(tenant_id)),
        )
        if not outcome.deleted:
            _log.info("defaults.sweep_skip_attached_since", name=display_title, skill_id=sk.id)
            continue
        outcomes.append(
            ResourceOutcome(
                kind="skill", name=display_title, action=Action.DELETED, anthropic_id=sk.id
            )
        )
    return outcomes
