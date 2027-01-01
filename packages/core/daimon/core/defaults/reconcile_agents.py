"""Per-resource reconciliation for agents.

Two-state decision tree: find on MA by daimon tag → update (found) or create
(not found). The spec hash and DB row are gone; MA is the source of truth for
whether the resource exists.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsSkillParams,
    SkillListResponse,
)
from daimon.core.agent_guidance import apply_credential_guidance, has_new_own_tools_in
from daimon.core.agent_names import normalize_agent_name
from daimon.core.anthropic_guard import AnthropicUnconfigured, anthropic_configured
from daimon.core.config import Settings
from daimon.core.defaults.ma_index import (
    find_agents_by_daimon_tag,
    find_seeded_agents,
    match_agents_by_daimon_tag,
    pick_renamed_seeded_agent,
)
from daimon.core.defaults.mcp_merge import (
    is_corrupted_daimon_mcp_entry,
    merge_default_mcp_server,
    merge_default_mcp_toolset,
)
from daimon.core.defaults.metadata import (
    BUILTIN_AGENT_NAME,
    LEGACY_BUILTIN_AGENT_NAME,
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_SPEC_HASH,
    agent_metadata_patch,
    build_metadata,
    compute_spec_fingerprint,
)
from daimon.core.defaults.owned import AgentNameTaken, reconcile_owned_agent
from daimon.core.defaults.rename_agents import AgentRenameBlocked
from daimon.core.defaults.report import Action, ResourceOutcome
from daimon.core.defaults.skills import resolve_refs
from daimon.core.defaults.spec_merge import (
    merge_mcp_servers_with_ma,
    merge_skills_with_ma,
    merge_tools_with_ma,
)
from daimon.core.errors import DaimonError, DefaultsError, SpecError
from daimon.core.features.model_input import guidance_applies
from daimon.core.features.snapshot import Sessions, resolve_agent_features
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.mcp_connection_names import definition_refusal, server_pairs
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import archive_agent, create_agent, update_agent
from daimon.core.specs import AgentSpec, dump_agent_spec
from daimon.core.tool_safety import DAIMON_SERVER_NAME

_log = structlog.get_logger(__name__)


class ReportReaderKept(DaimonError):
    """A file names a report reader, which only `reader_agent.ensure_reader_variant` writes."""

    def __init__(self, name: str, *, managed: bool) -> None:
        super().__init__(
            f"Kept {name}: it is a report reader that Daimon keeps itself."
            if managed
            else f"{name} is a report reader that Daimon keeps itself. "
            "It can't be updated from a file."
        )


def _refuse_a_reader(name: str, agent: BetaManagedAgentsAgent, *, managed: bool) -> None:
    """Refuse a file for a report reader: it would replace the reader's prompt, tools and mark."""
    if MA_METADATA_KEY_READER_OF in agent.metadata:
        raise ReportReaderKept(name, managed=managed)


async def reconcile_agent(
    client: AsyncAnthropic,
    spec: AgentSpec,
    *,
    tenant_id: uuid.UUID,
    dry_run: bool,
    account_id: uuid.UUID | None = None,
    public_url: str | None = None,
    managed: bool = True,
    skills_view: list[SkillListResponse] | None = None,
    references: object = None,
    create_only: bool = False,
    sessions: Sessions | None = None,
    held_reads: Sessions | None = None,
    on_duplicate_archived: Callable[[ResourceOutcome], None] | None = None,
    settings: Settings | None,
    agents: list[BetaManagedAgentsAgent] | None = None,
    on_provider_create: Callable[[str], None] | None = None,
) -> ResourceOutcome:
    """Reconcile a single agent against MA.

    `agents` is the tenant's live listing, read under the caller's reconcile
    lock, to match against instead of listing again.

    With `sessions`, the agent's features (the `guidance` the prompt carries) are read
    from the store and `spec.features` is saved as the agent's own level.

    `held_reads` reads on the connection of the transaction the caller holds, if any: the
    duplicate clean-up asks there whether a duplicate answers for a saved Space.

    `on_duplicate_archived` gets one `ARCHIVED` outcome for each duplicate that went, or on a
    dry run would go; the returned outcome is the kept agent's.

    `create_only` refuses with `AgentNameTaken` instead of updating an agent
    that already has the name, so creating an agent can never rewrite someone
    else's (a concurrent create of the same name).

    `references` is ignored; it is still accepted because some callers pass it.

    `on_provider_create` receives the remote ID before feature writes, so a caller
    with a database transaction can clean up the provider record if that write fails.

    `managed=True` (default) stamps `daimon_managed=true` in the agent's
    metadata so the sweep (defaults apply) can find and archive resources
    that have dropped out of the seeded spec. This is correct for callers
    in the defaults pipeline.

    `managed=False` is for user-owned agents (e.g. `create_blank_agent` in
    `core/agent_lifecycle.py`). Without this guard, every write re-stamps the
    user's agent as managed → next `defaults apply` sweeps it because it isn't
    in the seeded spec list.

    A report reader is never updated from a file: `ReportReaderKept` is raised before
    any write. `defaults apply` reports it as deferred and carries on.

    `spec.isolated` is a third mode alongside `managed=True/False`: an
    isolated spec never gains the default daimon-mcp server, the matching
    `mcp_toolset` tool, or the credential-guidance block. Its sessions are
    created via `create_isolated_session`, which carries no MCP vault, so
    there is nothing for either the MCP wiring or the guidance text to point
    the model at — attaching them would describe machinery the session does
    not have.
    """
    if managed:
        spec = _without_refused(spec, settings)
    # Gate both merges on `spec.isolated` by passing None instead of
    # public_url — reuses the existing `public_url is None` early return
    # already built into both mcp_merge functions rather than adding a new
    # branch inside mcp_merge.py itself.
    merged_mcp = merge_default_mcp_server(spec.mcp_servers, None if spec.isolated else public_url)
    merged_tools = merge_default_mcp_toolset(spec.tools, None if spec.isolated else public_url)
    update: dict[str, object] = {}
    if merged_mcp is not spec.mcp_servers:
        update["mcp_servers"] = merged_mcp
    if merged_tools is not spec.tools:
        update["tools"] = merged_tools
    if update:
        spec = spec.model_copy(update=update)
    own = (DAIMON_SERVER_NAME, public_url)
    asked = [pair for pair in server_pairs(spec.mcp_servers) if pair != own]
    if not anthropic_configured(client):
        return await _reconcile_owned(
            spec,
            tenant_id=tenant_id,
            dry_run=dry_run,
            account_id=account_id,
            managed=managed,
            create_only=create_only,
            sessions=sessions,
            settings=settings,
        )

    # A seeded agent's platform-limited skill stays off it: admission adds it
    # to the sessions of turns on its platforms, so every other platform's
    # agent, and the spec hash below, read as if it were not there. A user's
    # agent has no such path, so `resolve_refs` refuses the ref instead.
    resolved_skills = await resolve_refs(
        client,
        refs=[ref for ref in spec.skills if not (managed and ref.platforms is not None)],
        tenant_id=tenant_id,
        skills_view=skills_view if dry_run else None,
    )
    renamed = None
    seeded_name = (managed or create_only) and spec.name == LEGACY_BUILTIN_AGENT_NAME
    if agents is not None:
        matches = match_agents_by_daimon_tag(agents, tenant_id=tenant_id, name=spec.name)
        renamed = pick_renamed_seeded_agent(agents) if seeded_name else None
    elif seeded_name:
        matches, renamed = await find_seeded_agents(client, tenant_id=tenant_id)
    else:
        matches = await find_agents_by_daimon_tag(client, tenant_id=tenant_id, name=spec.name)
    if create_only and (matches or renamed is not None):
        raise AgentNameTaken(spec.name)  # the renamed seeded agent still answers `daimon`
    if create_only and normalize_agent_name(spec.name) == BUILTIN_AGENT_NAME:
        # The seeded `daimon` not yet renamed answers `default` and moves into it.
        legacy = (
            match_agents_by_daimon_tag(agents, tenant_id=tenant_id, name=LEGACY_BUILTIN_AGENT_NAME)
            if agents is not None
            else await find_agents_by_daimon_tag(
                client, tenant_id=tenant_id, name=LEGACY_BUILTIN_AGENT_NAME
            )
        )
        if any(m.metadata.get(MA_METADATA_KEY_MANAGED) == "true" for m in legacy):
            raise AgentNameTaken(spec.name)
    # Leave the seeded agent renamed in place alone: creating `daimon` would
    # fork it, updating it would rename it back, and adopting a workspace's
    # own `daimon` would overwrite that agent (see `LEGACY_BUILTIN_AGENT_NAME`).
    if renamed is not None and not any(
        m.metadata.get(MA_METADATA_KEY_MANAGED) == "true" for m in matches
    ):
        _log.info("reconcile.renamed_seeded_agent_skipped", agent_id=renamed.id)
        return ResourceOutcome(
            kind="agent", name=spec.name, action=Action.SKIPPED, anthropic_id=renamed.id
        )
    ma_match = matches[0] if matches else None
    if managed and ma_match is not None and normalize_agent_name(spec.name) == BUILTIN_AGENT_NAME:
        # Never adopt (and re-stamp as managed) a workspace's own agent that
        # holds the built-in's name: prefer the seeded one, else defer, which
        # never fails the apply (it runs at every boot).
        seeded = [m for m in matches if m.metadata.get(MA_METADATA_KEY_MANAGED) == "true"]
        if not seeded:
            _log.warning("reconcile.unmanaged_builtin_skipped", tenant_id=str(tenant_id))
            error = str(AgentRenameBlocked(old=LEGACY_BUILTIN_AGENT_NAME, new=spec.name))
            return ResourceOutcome(
                kind="agent", name=spec.name, action=Action.DEFERRED, error=error
            )
        if len(seeded) < len(matches):
            _log.warning("reconcile.unmanaged_builtin_skipped", tenant_id=str(tenant_id))
        matches, ma_match = seeded, seeded[0]
    if ma_match is not None:
        _refuse_a_reader(spec.name, ma_match, managed=managed)
    held = [(server.name, server.url) for server in ma_match.mcp_servers] if ma_match else []
    if (refusal := definition_refusal(held, asked, settings)) is not None:
        raise SpecError(refusal)
    # Dedup: when MA holds multiple agents with the same daimon_name (the
    # multi_match condition), keep the canonical one (max
    # created_at, returned first by find_agents_by_daimon_tag) and archive
    # the rest. Without this the duplicates accumulate forever. One that answers for a
    # saved Space is kept, and the outcome says so, on a dry run too.
    # Asked here, because the update can mark the canonical as Daimon's own and so take
    # over the built-in name from a duplicate that a Space reaches.
    duplicates, kept = await _duplicates_to_archive(
        client,
        spec.name,
        matches,
        tenant_id=tenant_id,
        records=held_reads or sessions,
        managed=managed,
    )
    # The safety preamble always, then the guidance unless it is Off or the agent is
    # isolated (no vault, no mounted env: the guidance would be wrong). Applied before
    # the hash, so a changed `guidance` updates the agent once, then stabilises.
    spec = await _with_guidance(
        spec, sessions, tenant_id=tenant_id, agent_id=ma_match.id if ma_match else None
    )
    outcome = await _write_agent(
        client,
        spec,
        ma_match,
        tenant_id=tenant_id,
        dry_run=dry_run,
        account_id=account_id,
        public_url=public_url,
        managed=managed,
        resolved_skills=resolved_skills,
        asked=asked,
        settings=settings,
    )
    if (
        on_provider_create is not None
        and outcome.action == Action.CREATED
        and outcome.anthropic_id is not None
    ):
        on_provider_create(outcome.anthropic_id)
    await _sync_features(sessions, spec, tenant_id=tenant_id, dry_run=dry_run, outcome=outcome)
    # Last, so that a refused or failed update archives nothing.
    for dup in duplicates:
        if not dry_run:
            # Inline import: this module imports this package.
            from daimon.core.space_agents import run_defaults_again, why_cleanup_keeps_agent

            reads = held_reads or sessions
            assert reads is not None  # `_duplicates_to_archive` found duplicates with it
            # Asked again right before the archive: the Spaces may have changed since, and the
            # update above can have changed which agent a Space's name reaches.
            why = await why_cleanup_keeps_agent(
                client,
                dup.id,
                tenant_id=tenant_id,
                records=reads,
                kept=f"a second agent named {spec.name}",
                then=run_defaults_again(tenant_id) if managed else f"update {spec.name} again",
            )
            if why is not None:
                _log.warning(
                    "reconcile.duplicate_kept",
                    tenant_id=str(tenant_id),
                    name=spec.name,
                    duplicate_id=dup.id,
                    reason=why,
                )
                kept.append(why)
                continue
            _log.info(
                "reconcile.archive_duplicate",
                kind="agent",
                name=spec.name,
                canonical_id=matches[0].id,
                duplicate_id=dup.id,
            )
            await archive_agent(client, dup.id, scope=resource_scope(tenant_id=str(tenant_id)))
        if on_duplicate_archived is not None:
            on_duplicate_archived(
                ResourceOutcome(
                    kind="agent", name=spec.name, action=Action.ARCHIVED, anthropic_id=dup.id
                )
            )
    if kept:
        outcome.error = " ".join(dict.fromkeys(kept))
    return outcome


async def _duplicates_to_archive(
    client: AsyncAnthropic,
    name: str,
    matches: list[BetaManagedAgentsAgent],
    *,
    tenant_id: uuid.UUID,
    records: Sessions | None,
    managed: bool,
) -> tuple[list[BetaManagedAgentsAgent], list[str]]:
    """The duplicates of `matches[0]` that may go now, and why the others must stay."""
    if len(matches) < 2:
        return [], []
    # Inline import: this module imports this package.
    from daimon.core.space_agents import run_defaults_again, why_cleanup_keeps_agent

    if records is None:
        raise DefaultsError("duplicate agents need a database to be cleaned up")
    canonical, *duplicates = matches
    canonical_account = canonical.metadata.get(MA_METADATA_KEY_ACCOUNT)
    going: list[BetaManagedAgentsAgent] = []
    kept: list[str] = []
    for dup in duplicates:
        dup_account = dup.metadata.get(MA_METADATA_KEY_ACCOUNT)
        if dup_account != canonical_account:
            # Defense in depth: never archive an agent whose
            # daimon_account differs from the canonical's — that would be
            # cross-owner data loss. Warn and skip; a human must investigate.
            # Compared on the listing read at the start: the kept agent's update can
            # change its account afterwards, and only the Space answer is asked again.
            _log.warning(
                "reconcile.skip_cross_account_duplicate",
                kind="agent",
                name=name,
                canonical_id=canonical.id,
                duplicate_id=dup.id,
                canonical_account=canonical_account,
                duplicate_account=dup_account,
            )
            continue
        why = await why_cleanup_keeps_agent(
            client,
            dup.id,
            tenant_id=tenant_id,
            records=records,
            kept=f"a second agent named {name}",
            then=run_defaults_again(tenant_id) if managed else f"update {name} again",
        )
        if why is None:
            going.append(dup)
            continue
        _log.warning(
            "reconcile.duplicate_kept",
            tenant_id=str(tenant_id),
            name=name,
            duplicate_id=dup.id,
            reason=why,
        )
        kept.append(why)
    return going, kept


async def _reconcile_owned(
    spec: AgentSpec,
    *,
    tenant_id: uuid.UUID,
    dry_run: bool,
    account_id: uuid.UUID | None,
    managed: bool,
    create_only: bool,
    sessions: Sessions | None,
    settings: Settings | None,
) -> ResourceOutcome:
    """No Anthropic key: the agent is a Daimon record on the keyed provider."""
    if sessions is None:
        raise AnthropicUnconfigured("No Anthropic key is configured on this Daimon install.")
    spec = await _with_guidance(spec, sessions, tenant_id=tenant_id, agent_id=None)
    outcome = await reconcile_owned_agent(
        sessions,
        spec,
        tenant_id=tenant_id,
        dry_run=dry_run,
        account_id=account_id,
        managed=managed,
        create_only=create_only,
        settings=settings,
    )
    await _sync_features(sessions, spec, tenant_id=tenant_id, dry_run=dry_run, outcome=outcome)
    return outcome


def _without_refused(spec: AgentSpec, settings: Settings | None) -> AgentSpec:
    """The seeded spec without the servers an agent's definition may not hold: a start never fails
    on one, and one that is a connection now does not come back into the definition."""
    gone = {
        name
        for name, url in server_pairs(spec.mcp_servers)
        if definition_refusal((), [(name, url)], settings) is not None
    }
    if not gone:
        return spec
    _log.warning("reconcile.servers_skipped", name=spec.name, servers=[*gone])
    return spec.model_copy(
        update={
            "mcp_servers": [s for s in spec.mcp_servers or () if s["name"] not in gone],
            "tools": [t for t in spec.tools or () if t.get("mcp_server_name") not in gone],
        }
    )


async def _with_guidance(
    spec: AgentSpec,
    sessions: Sessions | None,
    *,
    tenant_id: uuid.UUID,
    agent_id: str | None,
) -> AgentSpec:
    """Spec with the safety preamble and, unless Off or isolated, the credential guidance."""
    features = await resolve_agent_features(
        sessions,
        None,
        tenant_id=tenant_id,
        agent_id=agent_id,
        keys=("guidance",),
        spec_values=spec.features,
    )
    guidance = guidance_applies(isolated=spec.isolated, features=features)
    system = apply_credential_guidance(
        spec.system or "",
        guidance=guidance,
        isolated=spec.isolated,
        new_tools=has_new_own_tools_in([dict(tool) for tool in spec.tools or ()]),
    )
    return spec.model_copy(update={"system": system})


async def _sync_features(
    sessions: Sessions | None,
    spec: AgentSpec,
    *,
    tenant_id: uuid.UUID,
    dry_run: bool,
    outcome: ResourceOutcome,
) -> None:
    if sessions is not None and not dry_run and outcome.anthropic_id is not None:
        # Imported here: the feature service reaches `authz`, which imports `defaults`.
        from daimon.core.features.service import sync_agent_features

        await sync_agent_features(
            sessions, tenant_id=tenant_id, agent_id=outcome.anthropic_id, values=spec.features
        )


async def _write_agent(
    client: AsyncAnthropic,
    spec: AgentSpec,
    ma_match: BetaManagedAgentsAgent | None,
    *,
    tenant_id: uuid.UUID,
    dry_run: bool,
    account_id: uuid.UUID | None,
    public_url: str | None,
    managed: bool,
    resolved_skills: list[BetaManagedAgentsSkillParams],
    asked: list[tuple[str, str]],
    settings: Settings | None,
) -> ResourceOutcome:
    spec_dump = dump_agent_spec(spec, mode="json")
    spec_hash = compute_spec_fingerprint(
        {
            "spec": spec_dump,
            **({"features": spec.features} if spec.features else {}),
            "skills": resolved_skills,
            "account_id": str(account_id) if account_id else None,
        }
    )
    metadata = build_metadata(
        tenant_id=tenant_id,
        name=spec.name,
        account_id=account_id,
        managed=managed,
        spec_hash=spec_hash,
        isolated=spec.isolated,
    )

    if ma_match is not None:
        existing_hash = ma_match.metadata.get(MA_METADATA_KEY_SPEC_HASH)
        # Check if MA carries a corrupted daimon-mcp entry (name==daimon-mcp,
        # foreign URL). A chat-clobber (pre-guard) never updated daimon_spec_hash, so
        # the hash short-circuit below would skip the repair indefinitely. Bypass it
        # when corruption is present so merge_mcp_servers_with_ma (spec wins on name)
        # can land the canonical entry. After repair, MA stores the healed hash and
        # subsequent reconciles take SKIPPED normally — no perpetual churn.
        ma_has_corruption = public_url is not None and any(
            is_corrupted_daimon_mcp_entry(name=entry.name, url=entry.url, public_url=public_url)
            for entry in ma_match.mcp_servers
        )
        # The hash leaves `isolated` out, and the rest of the spec can be the same in both modes.
        isolation_changed = ma_match.metadata.get(MA_METADATA_KEY_ISOLATED) != metadata.get(
            MA_METADATA_KEY_ISOLATED
        )
        if existing_hash == spec_hash and not ma_has_corruption and not isolation_changed:
            # L13 idempotency: nothing changed since last reconcile. Skip the
            # MA update so agent.version stops climbing on every scheduler boot.
            return ResourceOutcome(
                kind="agent", name=spec.name, action=Action.SKIPPED, anthropic_id=ma_match.id
            )
        if dry_run:
            return ResourceOutcome(kind="agent", name=spec.name, action=Action.UPDATED)

        # Merge spec entries with MA's current state so user-attached MCPs and
        # skills (e.g. a context7 server pinned to the daimon agent via SDK)
        # survive `defaults apply`. Spec wins on name/skill_id collision.
        # These merges — and the update call itself — live inside `_apply` so
        # a version-conflict retry recomputes them against the freshly-
        # retrieved agent, never the stale `ma_match` read above:
        # a naive retry against `ma_match` would silently drop or duplicate a
        # concurrent writer's skills/MCP-server changes.
        async def _apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
            _refuse_a_reader(spec.name, fresh, managed=managed)
            local_spec = spec
            merged_servers = merge_mcp_servers_with_ma(local_spec.mcp_servers, fresh)
            held = [(server.name, server.url) for server in fresh.mcp_servers]
            if (refusal := definition_refusal(held, asked, settings)) is not None:
                raise SpecError(refusal)
            spec_mcp_names = {s.get("name") for s in (local_spec.mcp_servers or [])}
            preserved_mcp_names = {
                entry.name for entry in fresh.mcp_servers if entry.name not in spec_mcp_names
            }
            merged_tools = merge_tools_with_ma(
                local_spec.tools, fresh, preserved_mcp_names=preserved_mcp_names
            )
            if merged_servers is not local_spec.mcp_servers or merged_tools is not local_spec.tools:
                local_spec = local_spec.model_copy(
                    update={"mcp_servers": merged_servers, "tools": merged_tools}
                )
            merged_skills = merge_skills_with_ma(resolved_skills, fresh)
            return await update_agent(
                client,
                fresh.id,
                version=fresh.version,
                payload={
                    **dump_agent_spec(local_spec),
                    "skills": merged_skills,
                    "metadata": agent_metadata_patch(fresh.metadata, metadata),
                },
                scope=resource_scope(tenant_id=str(tenant_id)),
            )

        updated = await update_agent_with_version_retry(
            client, ma_match.id, _apply, scope=resource_scope(tenant_id=str(tenant_id))
        )
        return ResourceOutcome(
            kind="agent", name=spec.name, action=Action.UPDATED, anthropic_id=updated.id
        )

    if dry_run:
        return ResourceOutcome(kind="agent", name=spec.name, action=Action.CREATED)
    created = await create_agent(
        client,
        {**dump_agent_spec(spec), "skills": resolved_skills, "metadata": metadata},
        scope=resource_scope(tenant_id=str(tenant_id)),
    )
    return ResourceOutcome(
        kind="agent", name=spec.name, action=Action.CREATED, anthropic_id=created.id
    )
