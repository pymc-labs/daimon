"""Client-side LIST filters for finding daimon-tagged resources on MA.

Agents and environments are matched by metadata (daimon_tenant +
daimon_name). Skills are matched by display_title — MA skill list items
do not expose metadata.

On multi-match, the most recently created resource is adopted; the
others are left alone and a warning is logged.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterable
from typing import Literal

import sentry_sdk
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaEnvironment,
    BetaManagedAgentsAgent,
    BetaManagedAgentsSkillParams,
    SkillListResponse,
)
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.defaults.metadata import (
    LEGACY_BUILTIN_AGENT_NAME,
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
    find_conflicting_skill_body,
    find_mount_collision,
    is_renamed_seeded_agent,
    strip_tenant_prefix,
)
from daimon.core.errors import DaimonError, SkillsListTruncatedError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import platform_scope, resource_scope
from daimon.core.mux_compat import (
    collect_skills,
    download_skill_version_id,
    list_agents,
    list_environments,
    list_native_skill_versions,
)
from mux.contracts.ids import Scope
from mux.drivers.anthropic import names_skill_version
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


class SkillVersionNotFoundError(DaimonError):
    """A skill has no version with the asked-for epoch string."""


# Anthropic documents a `page` / `next_page` cursor for skills. Older live
# responses omitted `next_page` even at a page boundary (verified 2026-06-10).
# Follow a cursor when present, but treat a full final page without one as
# potentially truncated so create/delete decisions remain safe.
#
# Raised 100 -> 1000 after production crossed 100 skills and locked itself out
# of every write path: the seeded-agent reconcile could not resolve a skill id,
# `defaults verify` reported every tenant unverifiable, the smoke turn could not
# resolve its agent, and a fresh install would have failed to provision at all.
# `skills.list` honours a larger limit — 103 rows came back with has_more=False
# at limit=200 against production, verified live 2026-08-08 — so the ceiling was
# ours, not the API's. The guard remains necessary if the API omits the cursor.
_SKILLS_PAGE_LIMIT = 1000


async def find_agents_by_daimon_tag(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    name: str,
    include_archived: bool = False,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> list[BetaManagedAgentsAgent]:
    """Return all MA agents tagged `(tenant_id, name)`, canonical first.

    The first element (max `created_at`) is the canonical match the resolver
    and reconcile should adopt; remaining elements are duplicates that
    reconcile is responsible for archiving. Empty list = no
    match.

    `include_archived=True` lifts the archived filter — useful for `daimon
    agents get --include-archived` when an operator needs to inspect an
    archived row. Defaults to False so reconcile + the resolver never adopt
    archived agents. `records` adds the tenant's Daimon-owned agents.
    """
    agents = [
        ag
        async for ag in list_agents(
            client,
            include_archived=include_archived,
            scope=resource_scope(tenant_id=str(tenant_id)),
            records=records,
        )
    ]
    return match_agents_by_daimon_tag(agents, tenant_id=tenant_id, name=name)


def match_agents_by_daimon_tag(
    agents: Iterable[BetaManagedAgentsAgent], *, tenant_id: uuid.UUID, name: str
) -> list[BetaManagedAgentsAgent]:
    """`find_agents_by_daimon_tag` over an already listed view: matches, canonical first."""
    matches = [
        ag
        for ag in agents
        if ag.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id)
        and ag.metadata.get(MA_METADATA_KEY_NAME) == name
    ]
    if len(matches) > 1:
        _log.warning("ma_index.multi_match", kind="agents", count=len(matches))
    matches.sort(key=lambda m: m.created_at, reverse=True)
    return matches


async def find_seeded_agents(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[list[BetaManagedAgentsAgent], BetaManagedAgentsAgent | None]:
    """From one live listing: the tenant's `daimon` matches (canonical first) and the
    seeded agent renamed to `default`, if any (`LEGACY_BUILTIN_AGENT_NAME`)."""
    agents = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
    matches = match_agents_by_daimon_tag(
        agents, tenant_id=tenant_id, name=LEGACY_BUILTIN_AGENT_NAME
    )
    return matches, pick_renamed_seeded_agent(agents)


async def find_agent_by_daimon_tag(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    name: str,
    include_archived: bool = False,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent | None:
    """Read-only adapter for the resolver: canonical match only, no side effects.

    A miss on the seeded name falls back to the tenant's seeded agent renamed in
    place (`LEGACY_BUILTIN_AGENT_NAME`); never to a workspace's own agent of that name.
    """
    renamed = None
    if name == LEGACY_BUILTIN_AGENT_NAME and not include_archived:
        matches, renamed = await find_seeded_agents(client, tenant_id=tenant_id, records=records)
    else:
        matches = await find_agents_by_daimon_tag(
            client,
            tenant_id=tenant_id,
            name=name,
            include_archived=include_archived,
            records=records,
        )
    if len(matches) > 1:
        # Account-aware tripwire. The ambiguous state is degraded but not
        # an outage — adoption still proceeds with the newest match. The warning
        # makes the cross-account collision diagnosable without causing downtime.
        _log.warning(
            "ma_index.resolver_ambiguous_name",
            tenant_id=str(tenant_id),
            name=name,
            count=len(matches),
            adopted_id=matches[0].id,
            adopted_account=matches[0].metadata.get(MA_METADATA_KEY_ACCOUNT),
            duplicate_accounts=[m.metadata.get(MA_METADATA_KEY_ACCOUNT) for m in matches[1:]],
        )
    return matches[0] if matches else renamed


def pick_renamed_seeded_agent(
    agents: Iterable[BetaManagedAgentsAgent],
) -> BetaManagedAgentsAgent | None:
    """The newest of one tenant's `agents` that is the seeded agent after its rename."""
    renamed = [ag for ag in agents if is_renamed_seeded_agent(ag.metadata)]
    return max(renamed, key=lambda ag: ag.created_at, default=None)


async def find_renamed_seeded_agent(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent | None:
    """The tenant's live seeded agent renamed to `default` (`LEGACY_BUILTIN_AGENT_NAME`), or None.

    `records` adds the Daimon-owned records, for an install with no Anthropic key.
    """
    return pick_renamed_seeded_agent(
        await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
    )


async def find_environments_by_daimon_tag(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    name: str,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> list[BetaEnvironment]:
    """Parity with `find_agents_by_daimon_tag` — canonical first, duplicates follow."""
    matches: list[BetaEnvironment] = []
    async for env in list_environments(
        client,
        include_archived=False,
        scope=resource_scope(tenant_id=str(tenant_id)),
        records=records,
    ):
        if (
            env.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id)
            and env.metadata.get(MA_METADATA_KEY_NAME) == name
        ):
            matches.append(env)
    if len(matches) > 1:
        _log.warning("ma_index.multi_match", kind="environments", count=len(matches))
    matches.sort(key=lambda m: m.created_at, reverse=True)
    return matches


def environment_records(
    client: AsyncAnthropic | None,
    records: async_sessionmaker[AsyncSession] | None,
    agent_id: str | None,
) -> async_sessionmaker[AsyncSession] | None:
    """The records an environment lookup for `agent_id` may take: none for an agent kept at
    Anthropic on a keyed install, which runs only in an Anthropic environment, never in a
    record that shares its name (as `daimon selfhosted init` makes one)."""
    if (
        agent_id is not None
        and not agent_id.startswith(DAIMON_ID_PREFIXES)
        and anthropic_configured(client)
    ):
        return None
    return records


async def find_environment_by_daimon_tag(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    name: str,
    agent_id: str | None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaEnvironment | None:
    """The environment `name` names for `agent_id` (`environment_records`), read-only.

    One of Daimon's own agents takes the record first, as `ma_resolver` does. With no
    agent (a person naming an environment), a keyed install takes Anthropic's first:
    a record sharing its name is `daimon selfhosted init`'s, kept by that command.
    """
    matches = await find_environments_by_daimon_tag(
        client,
        tenant_id=tenant_id,
        name=name,
        records=environment_records(client, records, agent_id),
    )
    record_first = agent_id is not None or not anthropic_configured(client)
    matches.sort(key=lambda m: m.id.startswith(DAIMON_ID_PREFIXES) != record_first)
    return matches[0] if matches else None


async def list_agents_by_tenant(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
    include_archived: bool = False,
) -> list[BetaManagedAgentsAgent]:
    """Return tenant agents; include old authors when reading recorded post history."""
    results: list[BetaManagedAgentsAgent] = []
    async for ag in list_agents(
        client,
        include_archived=include_archived,
        scope=resource_scope(tenant_id=str(tenant_id)),
        records=records,
    ):
        if ag.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id):
            results.append(ag)
    return results


async def agent_id_in_tenant(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    ref: str,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> str | None:
    """The id of the tenant's agent `ref` names (its id or its name), or None when it has none."""
    if ref.startswith(("agent_", *DAIMON_ID_PREFIXES)):
        known = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
        return ref if any(a.id == ref for a in known) else None
    agent = await find_agent_by_daimon_tag(client, tenant_id=tenant_id, name=ref, records=records)
    return None if agent is None else agent.id


async def list_agents_for_privacy_deletion(
    client: AsyncAnthropic, *, tenant_id: uuid.UUID
) -> list[BetaManagedAgentsAgent]:
    """Return the tenant's live and archived agents for transcript deletion."""
    results: list[BetaManagedAgentsAgent] = []
    async for agent in list_agents(
        client, include_archived=True, scope=resource_scope(tenant_id=str(tenant_id))
    ):
        if agent.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id):
            results.append(agent)
    return results


async def list_agents_by_tenants(
    client: AsyncAnthropic | None,
    *,
    tenant_ids: Collection[uuid.UUID],
    records: async_sessionmaker[AsyncSession] | None = None,
) -> dict[uuid.UUID, list[BetaManagedAgentsAgent]]:
    """Return non-archived MA agents for several tenants from one org listing;
    `records` adds each tenant's Daimon-owned agents (all there is with no Anthropic key).

    The org listing is paginated in full whichever way it is filtered, so a
    caller holding many tenants (a hub login spanning several workspaces)
    pays once here rather than once per tenant. Every requested tenant is a
    key in the result, empty when it has no agents.
    """
    wanted = {str(t): t for t in tenant_ids}
    results: dict[uuid.UUID, list[BetaManagedAgentsAgent]] = {t: [] for t in tenant_ids}
    if not wanted:
        return results
    if records is None or anthropic_configured(client):
        async for ag in list_agents(
            client, include_archived=False, scope=platform_scope("defaults.ma_index")
        ):
            tenant = wanted.get(ag.metadata.get(MA_METADATA_KEY_TENANT, ""))
            if tenant is not None:
                results[tenant].append(ag)
    if records is not None:
        for tenant in tenant_ids:
            # No client: the tenant's records alone, with no second Managed Agents listing.
            results[tenant] += await list_agents_by_tenant(None, tenant_id=tenant, records=records)
    return results


async def find_agent_by_derived_uuid(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent | None:
    """Return the tenant's MA agent whose derived uuid5 is ``agent_id``, or None.

    The inverse of ``derive_agent_uuid``, which is one-way — so this scans the
    tenant's agents and re-derives. Needed by callers that hold only daimon's
    derived id (rows in ``credential_requests`` and other daimon-side tables
    key on it, never on the MA id) but must act on the MA agent itself.
    """
    for agent in await list_agents_by_tenant(client, tenant_id=tenant_id, records=records):
        if derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)) == agent_id:
            return agent
    return None


async def list_referenced_skill_ids(client: AsyncAnthropic) -> set[str]:
    """Return the skill ids pinned by any non-archived agent (org-wide).

    Skills are org-wide on MA and carry no metadata field, so the skill sweep
    cannot distinguish a defaults-created skill from a user-synced one the way
    the agent/env sweeps use the `daimon_managed` marker. Sparing any skill an
    agent still references is the available proxy for "in use, don't delete"
    and prevents the sweep from deleting a live agent's skill out from under it.
    Not tenant-scoped: skills are org-wide, so a reference
    from an agent in any tenant counts.
    """
    referenced: set[str] = set()
    async for ag in list_agents(
        client, include_archived=False, scope=platform_scope("defaults.ma_index")
    ):
        for skill in ag.skills:
            referenced.add(skill.skill_id)
    return referenced


async def list_agents_referencing_skill(
    client: AsyncAnthropic, skill_id: str
) -> list[BetaManagedAgentsAgent]:
    """Every non-archived agent pinning `skill_id`, in any tenant (org-wide).

    The cross-tenant read is the point: skills are org-wide, so a delete must
    see every agent that would fail without the skill. Callers decide which of
    these agents a reader may see named.
    """
    return [
        ag
        async for ag in list_agents(
            client, include_archived=False, scope=platform_scope("defaults.ma_index")
        )
        if any(skill.skill_id == skill_id for skill in ag.skills)
    ]


async def list_environments_by_tenant(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> list[BetaEnvironment]:
    """Return all non-archived environments tagged with tenant_id."""
    results: list[BetaEnvironment] = []
    async for env in list_environments(
        client,
        include_archived=False,
        scope=resource_scope(tenant_id=str(tenant_id)),
        records=records,
    ):
        if env.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id):
            results.append(env)
    return results


async def _collect_skills_page(
    client: AsyncAnthropic,
) -> tuple[list[SkillListResponse], bool]:
    """Follow skill cursors and flag a full terminal page with no cursor."""
    return await collect_skills(
        client, limit=_SKILLS_PAGE_LIMIT, scope=platform_scope("defaults.ma_index")
    )


async def list_skills_strict(client: AsyncAnthropic) -> list[SkillListResponse]:
    """Return all MA skills, raising if the last full page has no cursor.

    Use in write contexts (create, delete, dedup) where making decisions on a
    truncated view is unsafe.
    """
    rows, page_full = await _collect_skills_page(client)
    if page_full:
        raise SkillsListTruncatedError(
            f"skills.list returned a full page of {_SKILLS_PAGE_LIMIT} rows — "
            "the org skill view may be "
            "truncated; create/delete decisions on this view are unsafe"
        )
    return rows


async def download_skill_version(
    client: AsyncAnthropic, *, skill_id: str, version: str, scope: Scope
) -> bytes:
    """Return the zip of `skill_id` at `version` (its epoch string or its id).

    The SDK's download sends `anthropic-beta: skills-2025-10-02`, which a
    workspace API key is refused with 403; without it the endpoint takes the
    version's id, not its epoch string (verified against production 2026-10-09).
    """
    version_id = None
    async for row in list_native_skill_versions(client, skill_id, scope=scope):
        if names_skill_version(version, row.version, row.id):
            version_id = row.id
            break
    if version_id is None:
        raise SkillVersionNotFoundError(f"{skill_id} has no version {version}.")
    return await download_skill_version_id(client, skill_id, version_id, scope=scope)


async def list_skills_lenient(client: AsyncAnthropic) -> tuple[list[SkillListResponse], bool]:
    """Return (rows, truncated) for the MA skills page.

    When truncated: emits a structlog warning and a Sentry capture. Use in read
    contexts where degraded results are acceptable but should be observable.
    """
    rows, page_full = await _collect_skills_page(client)
    if page_full:
        _log.warning("ma_index.skills_list_truncated", limit=_SKILLS_PAGE_LIMIT)
        sentry_sdk.capture_message("skills list truncated at MA API page limit", level="warning")
    return rows, page_full


async def find_skills_by_display_title(
    client: AsyncAnthropic,
    display_title: str,
    *,
    on_truncation: Literal["raise", "degrade"],
) -> list[SkillListResponse]:
    """Return all custom MA skills with `display_title`, canonical first.

    Parity with `find_agents_by_daimon_tag` — the first element (max
    `created_at`) is the canonical match the resolver and reconcile should
    adopt; remaining elements are duplicates that reconcile is responsible for
    cleaning up. Empty list = no match.

    Filters out ``source="anthropic"`` so built-in skills can never collide with
    a user-defined display_title.

    ``on_truncation="raise"`` raises SkillsListTruncatedError when the page is
    full REGARDLESS of whether a match was found — a match on a truncated view
    can still hide duplicates (write mode). ``on_truncation="degrade"``
    logs and captures to Sentry but returns matches (read mode). Callers
    must choose explicitly: write/create/delete contexts use "raise"; read
    contexts use "degrade".
    """
    rows, page_full = await _collect_skills_page(client)
    if page_full:
        if on_truncation == "raise":
            raise SkillsListTruncatedError(
                f"skills.list returned a full page of {_SKILLS_PAGE_LIMIT} rows — "
                "the org skill view may be "
                "truncated; create/delete decisions on this view are unsafe"
            )
        _log.warning("ma_index.skills_list_ceiling_hit", limit=_SKILLS_PAGE_LIMIT)
        sentry_sdk.capture_message("skills list truncated at MA API page limit", level="warning")
    return match_skills_by_display_title(rows, display_title)


def match_skills_by_display_title(
    rows: list[SkillListResponse], display_title: str
) -> list[SkillListResponse]:
    """Find canonical and duplicate custom skills in an already validated view."""
    matches = [sk for sk in rows if sk.source == "custom" and sk.display_title == display_title]
    if len(matches) > 1:
        _log.warning("ma_index.multi_match", kind="skills", count=len(matches))
    matches.sort(key=lambda m: m.created_at, reverse=True)
    return matches


async def find_conflicting_skill_mount(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    name: str,
    agent_name: str | None,
) -> SkillListResponse | None:
    """Return a tenant skill whose MA mount name would collide with creating
    ``name`` under the given shape (registry when ``agent_name`` is None,
    agent-scoped otherwise), else None.

    MA mounts by the skill's internal name at SESSION create, not at skill
    create — so a registry skill and an agent-scoped skill sharing a terminal
    name are both accepted on upload and only fail once attached to the same
    agent. Call this before ``skills.create`` in write contexts; collision
    rules live in :func:`~daimon.core.defaults.metadata.find_conflicting_skill_body`.

    Truncation always raises SkillsListTruncatedError — this is a create-guard,
    and a truncated view can hide the collider.
    """
    rows = await list_skills_strict(client)
    bodies_by_title: dict[str, SkillListResponse] = {}
    for sk in rows:
        if sk.source != "custom":
            continue
        body = strip_tenant_prefix(tenant_id=tenant_id, display_title=sk.display_title or "")
        if body is not None:
            bodies_by_title[body] = sk
    conflict = find_conflicting_skill_body(
        existing_bodies=list(bodies_by_title), name=name, agent_name=agent_name
    )
    return bodies_by_title[conflict] if conflict is not None else None


async def find_attach_mount_collision(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    skills: list[BetaManagedAgentsSkillParams],
) -> str | None:
    """Return a human-readable description of a mount-name collision in a
    proposed agent skill list, else None.

    Attach-side companion to :func:`find_conflicting_skill_mount`: the create
    guards stop NEW colliding skills, but attaching an EXISTING registry skill
    to an agent that owns a same-named agent-scoped skill would still brick
    session creation. Call this on the merged list before ``agents.update``.

    Truncation raises SkillsListTruncatedError — a truncated view can hide the
    collider, and attaching blind bricks the agent.
    """
    rows = await list_skills_strict(client)
    body_by_skill_id: dict[str, str] = {}
    for sk in rows:
        if sk.source != "custom":
            continue
        body = strip_tenant_prefix(tenant_id=tenant_id, display_title=sk.display_title or "")
        if body is not None:
            body_by_skill_id[sk.id] = body
    skill_ids = [s["skill_id"] for s in skills]
    collision = find_mount_collision(skill_ids=skill_ids, body_by_skill_id=body_by_skill_id)
    if collision is None:
        return None
    mount_name, bodies = collision
    return (
        f"skills {bodies!r} would all mount at {mount_name!r} on this agent — "
        f"rename one (e.g. {mount_name}-2) and re-sync before attaching"
    )


async def find_skill_by_display_title(
    client: AsyncAnthropic,
    display_title: str,
    *,
    on_truncation: Literal["raise", "degrade"],
) -> SkillListResponse | None:
    """Read-only adapter for callers that only need the canonical match."""
    matches = await find_skills_by_display_title(client, display_title, on_truncation=on_truncation)
    return matches[0] if matches else None
