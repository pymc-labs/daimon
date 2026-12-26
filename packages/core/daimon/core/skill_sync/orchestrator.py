"""Skill sync orchestrator.

NAMED ERROR BOUNDARY: per the architecture rule, this is the ONLY module in the
skill_sync package allowed to catch per-repo and per-skill exceptions. Fetcher,
bundler, and stores let exceptions propagate; the orchestrator records failures
in SyncReport and continues.

Concurrency: bounded by _UPLOAD_CONCURRENCY (=6). Per-skill timeout is
_PER_SKILL_TIMEOUT_S (=60.0). Both are module-level constants.

Display titles: produced exclusively by `tenant_scoped_display_title` from
`daimon.core.defaults.metadata`. Titles are tenant-prefixed
`{t8}-{agent_name}/{name}` so skills from two guilds syncing the same-named
skill produce two distinct MA skills with no cross-tenant collision.

Pagination: MA's skills.list never populates `next_page` at any page boundary
(verified live, 2026-06-10). Full page = truncated org view. The recovery branch uses
`find_skill_by_display_title(on_truncation="raise")` from `daimon.core.defaults.
ma_index` — truncation raises `SkillsListTruncatedError`, which the `_upload_all`
boundary records in `report.failed_uploads`.

Recovery namespace check: before pushing a version onto a recovered skill, we
verify the recovered skill's display_title carries this tenant's prefix. If it
does not, the push is refused with a `DefaultsError`.

Final step attaches uploaded skills (and any pre-existing user_skills rows)
onto the MA agent via `client.beta.agents.update(agent_id, skills=...)`.
"""

from __future__ import annotations

import asyncio
import hashlib
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import anthropic
import httpx
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsAnthropicSkill,
    BetaManagedAgentsCustomSkill,
    BetaManagedAgentsSkillParams,
)
from cryptography.fernet import MultiFernet
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.defaults.ma_index import (
    find_agent_by_daimon_tag,
    find_attach_mount_collision,
    find_conflicting_skill_mount,
    find_skill_by_display_title,
    list_agents_by_tenant,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_TENANT,
    strip_tenant_prefix,
    tenant_scoped_display_title,
)
from daimon.core.errors import DaimonError, DefaultsError
from daimon.core.github_rate_limit import GitHubRateLimitError
from daimon.core.github_repo_auth import mint_granted_skill_token
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import (
    create_skill,
    publish_skill_version,
    retrieve_agent,
    update_agent,
)
from daimon.core.skill_sync.bundler import (
    DEFAULT_MAX_TARBALL_DECOMPRESSED_BYTES,
    MAX_TARBALL_MEMBERS,
    SkillEntry,
    extract_and_bundle,
)
from daimon.core.skill_sync.fetcher import (
    GitHubAuthError,
    GitHubTarballFetcher,
    GitHubUnreachable,
    TarballTooLarge,
)
from daimon.core.skill_sync.selfhosted import SelfHostedSkillSync, sync_writer
from daimon.core.skill_zip import canonical_zip_bytes
from daimon.core.skills.attachments import delete_skill_unless_attached
from daimon.core.skills.plan import digest
from daimon.core.skills.selfhosted import is_selfhosted_agent
from daimon.core.specs import SkillRepo, merge_default_agent_toolset
from daimon.core.stores.connection_consents import end_for_change
from daimon.core.stores.user_skills import (
    delete_user_skill,
    list_user_skills_for_agent,
    load_user_skill,
    upsert_user_skill,
)
from mux.contracts.ids import SkillRef
from mux.errors import ScopeViolation
from pydantic import BaseModel, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

_UPLOAD_CONCURRENCY: int = 6
_PER_SKILL_TIMEOUT_S: float = 60.0


async def _get_sync_target_agent(
    *,
    anthropic_client: AsyncAnthropic,
    tenant_id: uuid.UUID,
    agent_name: str,
    target_ma_agent_id: str | None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent | None:
    """Resolve the sync target, pinning bound resyncs to their identity.

    With `records`, a self-hosted agent (a Daimon record) is a target too.
    """
    if target_ma_agent_id is None:
        return await find_agent_by_daimon_tag(
            anthropic_client, tenant_id=tenant_id, name=agent_name, records=records
        )

    try:
        agent = await retrieve_agent(
            anthropic_client,
            target_ma_agent_id,
            scope=resource_scope(tenant_id=str(tenant_id)),
            records=records,
        )
    except ScopeViolation:
        raise DaimonError(
            f"bound skill sync target {target_ma_agent_id} is archived or outside "
            f"tenant {tenant_id}"
        ) from None
    if agent.archived_at is not None or (agent.metadata or {}).get(MA_METADATA_KEY_TENANT) != str(
        tenant_id
    ):
        raise DaimonError(
            f"bound skill sync target {target_ma_agent_id} is archived or outside "
            f"tenant {tenant_id}"
        )
    tenant_agents = await list_agents_by_tenant(
        anthropic_client, tenant_id=tenant_id, records=records
    )
    target_is_active = any(str(candidate.id) == target_ma_agent_id for candidate in tenant_agents)
    same_name_ids = [
        str(candidate.id)
        for candidate in tenant_agents
        if ((candidate.metadata or {}).get("daimon_name") or candidate.name) == agent_name
    ]
    if not target_is_active or len(same_name_ids) != 1 or same_name_ids[0] != target_ma_agent_id:
        raise DaimonError(
            f"multiple or inactive MA sync targets for tenant {tenant_id} and name "
            f"{agent_name!r}; archive duplicate agents before resyncing this binding"
        )
    return agent


def _compute_skills_union_list(
    agent_skills: list[BetaManagedAgentsAnthropicSkill | BetaManagedAgentsCustomSkill],
    row_anthropic_ids: list[str],
) -> list[BetaManagedAgentsSkillParams] | None:
    """Compute the union of an agent's existing skills and the new row ids.

    Returns the sorted union list to pass to agents.update, or None if the union
    equals the existing set (no-op). Pure function — no I/O.

    `agent_skills` is the list from the freshly-retrieved agent (must be the fresh
    agent inside the retry closure, not an earlier read). `row_anthropic_ids` are
    the non-None anthropic_ids from user_skills DB rows (DB state; stays outside
    the closure).
    """
    existing_pairs: set[tuple[str, str]] = {(s.type, s.skill_id) for s in agent_skills}
    union_pairs: set[tuple[str, str]] = set(existing_pairs)
    for anthropic_id in row_anthropic_ids:
        union_pairs.add(("custom", anthropic_id))

    if union_pairs == existing_pairs:
        return None  # no-op

    result: list[BetaManagedAgentsSkillParams] = []
    for t, sid in sorted(union_pairs):
        if t == "custom":
            result.append({"type": "custom", "skill_id": sid})
        elif t == "anthropic":
            result.append({"type": "anthropic", "skill_id": sid})
        else:
            # Unknown skill type from MA — skip rather than send a value the
            # SDK's Literal won't accept. (Future-proofing only; MA today
            # returns "custom" | "anthropic".)
            continue
    return result


@dataclass
class SyncReport:
    synced: int = 0  # newly created skills on MA
    updated: int = 0  # new versions pushed to existing MA skills
    deleted: int = 0  # orphan-deleted from MA + local
    skipped_repos: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    failed_uploads: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    # (agent_name, reason) — attach step refused by MA (e.g. per-agent skill cap).
    # Uploads succeeded; only the agents.update binding failed.
    attach_failures: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    retryable_failure: bool = False
    #: A `gate` said no: nothing was uploaded, attached or deleted.
    declined: bool = False


@dataclass(frozen=True)
class SourcePlan:
    """What syncing one recorded source would do to an agent, read before it does anything."""

    repo_url: str
    branch: str
    path: str
    adds: tuple[str, ...]
    replaces: tuple[str, ...]
    removes: tuple[str, ...]
    #: A hash of the files themselves, so an approval names this content, not a moving branch.
    digest: str


#: Asked once per fetched source, before any upload or delete; False stops the sync there.
SyncGate = Callable[[SourcePlan], Awaitable[bool]]


def _is_retryable_error(err: Exception) -> bool:
    """Return whether a sync error may clear on a later provider attempt."""
    if isinstance(err, (httpx.TransportError, anthropic.APIConnectionError, TimeoutError)):
        return True
    if isinstance(err, GitHubRateLimitError):
        return True
    if isinstance(err, httpx.HTTPStatusError):
        status_code = err.response.status_code
        return status_code == 429 or status_code >= 500
    if isinstance(err, anthropic.APIStatusError):
        return err.status_code == 429 or err.status_code >= 500
    return False


class SyncRepoFailure(BaseModel):
    """Warning DTO for a repo or skill that failed during a sync run.

    Consumed by the MCP envelope and Discord toast.

    ``repo_url`` carries the repo URL for fetch-phase failures and the skill
    name for upload-phase failures (the repo URL is not cleanly derivable from
    the skill name).
    """

    repo_url: str
    reason: str
    phase: Literal["fetch", "upload", "attach"] | None = None


def sync_report_failures(report: SyncReport) -> list[SyncRepoFailure]:
    """Translate a SyncReport's error fields into a flat list of SyncRepoFailure DTOs.

    Pure function — no I/O, safe to call from any adapter.

    Mapping rules:
    - ``skipped_repos`` tuples ``(repo_url, reason)`` → phase="fetch"
    - ``failed_uploads`` tuples ``(skill_name, reason)`` → phase="upload",
      ``repo_url=skill_name`` (repo URL is not derivable)
    """
    failures: list[SyncRepoFailure] = []
    for repo_url, reason in report.skipped_repos:
        failures.append(SyncRepoFailure(repo_url=repo_url, reason=reason, phase="fetch"))
    for skill_name, reason in report.failed_uploads:
        failures.append(SyncRepoFailure(repo_url=skill_name, reason=reason, phase="upload"))
    for agent_name, reason in report.attach_failures:
        failures.append(SyncRepoFailure(repo_url=agent_name, reason=reason, phase="attach"))
    return failures


def _looks_like_duplicate_title(err: anthropic.APIStatusError) -> bool:
    """Heuristic: is this APIStatusError MA's duplicate-display_title rejection?

    Probed shape (verified live, 2026-05-09):
      - status_code: 400
      - message: "Skill cannot reuse an existing display_title: <title>"
      - body['error']['type']: 'invalid_request_error'

    Match the exact phrase. The earlier loose check ("display_title" in msg)
    matched false positives — e.g. `display_title must be at most 64
    characters long` — and steered length-rejection errors into the recovery
    branch where find_skill_by_display_title returned None (verified live
    2026-05-09).
    """
    if getattr(err, "status_code", None) != 400:
        return False
    msg = (err.message or "").lower()
    return "cannot reuse an existing display_title" in msg


def _looks_like_skill_cap(err: anthropic.APIStatusError) -> bool:
    """Heuristic: is this APIStatusError MA's per-agent skill-cap rejection?

    Observed shape (live 2026-06-16): status_code=400, message
    "Agent has invalid configuration: skills: 26 exceeds maximum of 20 for this
    organization". We match on the cap phrasing rather than a hardcoded number so
    the check tracks whatever the org limit is. The cap is enforced at
    agents.update, not at skills.create — uploads succeed; only the attach binding
    is rejected.
    """
    if getattr(err, "status_code", None) != 400:
        return False
    msg = (err.message or "").lower()
    return "skills:" in msg and "exceeds maximum of" in msg


@dataclass
class _PendingSkill:
    """Per-skill work item passed to _process_one."""

    name: str
    repo_url: str
    repo_branch: str
    repo_path: str
    skill_dir: Path
    prebuilt_zip: bytes | None


def _zip_of(pending: _PendingSkill) -> bytes:
    """The archive that is uploaded for `pending`."""
    if pending.prebuilt_zip is not None:
        return pending.prebuilt_zip
    return canonical_zip_bytes(pending.skill_dir, arcname_prefix=pending.name)


def _pending_digest(items: list[_PendingSkill]) -> str:
    """One hash over the archives that would be uploaded for `items`."""
    return digest((item.name, hashlib.sha256(_zip_of(item)).hexdigest()) for item in items)


async def _process_one(
    *,
    pending: _PendingSkill,
    principal_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_name: str,
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic_client: AsyncAnthropic,
    report: SyncReport,
    report_lock: asyncio.Lock,
    selfhosted: SelfHostedSkillSync | None = None,
) -> None:
    """Build canonical zip, dedup, upload (create or version), upsert store row.

    A self-hosted agent's skill is kept in Daimon's catalog instead of uploaded to MA.

    Raises on unexpected errors — the caller's wait_for+except block catches.
    """
    # 1. Build deterministic zip bytes (in to_thread for split-mode CPU work).
    zip_bytes = await asyncio.to_thread(_zip_of, pending)

    new_hash = hashlib.sha256(zip_bytes).hexdigest()
    display_title = tenant_scoped_display_title(
        tenant_id=tenant_id, name=pending.name, agent_name=agent_name
    )

    # 2. Dedup check.
    async with sessionmaker() as session, session.begin():
        existing = await load_user_skill(
            session,
            tenant_id=tenant_id,
            principal_id=principal_id,
            agent_name=agent_name,
            name=pending.name,
        )

    if existing is not None and existing.source == "upload":
        # Pushing this repo's copy would overwrite the skill someone added by
        # hand, and the next upload would overwrite it back.
        raise DefaultsError(
            f"skill name {pending.name!r} was added to this agent by hand; rename the "
            f"repo's copy (e.g. {pending.name}-2) or remove the added one, then re-sync."
        )
    if (
        existing is not None
        and existing.content_hash == new_hash
        and existing.anthropic_id is not None
        and (selfhosted is None or await selfhosted.holds(existing))
    ):
        # No change — short-circuit.
        _log.info("skill_sync.dedup_skip", name=pending.name, content_hash=new_hash)
        return

    # Whoever wrote to the repo changed the agent, and nobody here can say who that was.
    async with sessionmaker.begin() as session:
        await end_for_change(session, tenant_id=tenant_id, agent_id=principal_id, by=None)

    # 3. MA upload.
    anthropic_id: str
    latest_version: str | None
    if selfhosted is not None:
        anthropic_id, latest_version, created = await selfhosted.store(
            existing, name=pending.name, zip_bytes=zip_bytes
        )
        async with report_lock:
            report.synced += created
            report.updated += not created
    elif existing is None or existing.anthropic_id is None:
        # Mount-name guard: MA accepts two skills with the same internal name
        # and only fails at SESSION create when both are attached to one agent.
        # Refuse to create the collider here instead.
        conflict = await find_conflicting_skill_mount(
            anthropic_client, tenant_id=tenant_id, name=pending.name, agent_name=agent_name
        )
        if conflict is not None:
            raise DefaultsError(
                f"skill name {pending.name!r} is already taken by "
                f"{conflict.display_title!r} — the two would mount at the same path "
                f"on this agent. Rename the skill (e.g. {pending.name}-2) and re-sync."
            )
        try:
            created = await create_skill(
                anthropic_client,
                display_title=display_title,
                data=zip_bytes,
                filename="SKILL.zip",
                media_type="application/zip",
                scope=resource_scope(tenant_id=str(tenant_id)),
            )
            anthropic_id = created.id
            latest_version = created.latest_version
            async with report_lock:
                report.synced += 1
        except anthropic.APIStatusError as err:
            if not _looks_like_duplicate_title(err):
                raise
            # Recovery: a previous sync crashed between MA-create and store
            # upsert (or two concurrent syncs raced). Look up the existing
            # skill by display_title and push a new version onto it.
            # on_truncation="raise" ensures a truncated view raises
            # SkillsListTruncatedError rather than silently hiding the duplicate
            # The _upload_all except-Exception boundary records it in
            # report.failed_uploads.
            recovered = await find_skill_by_display_title(
                anthropic_client, display_title, on_truncation="raise"
            )
            if recovered is None:
                raise
            # Namespace check — refuse to push a version onto a
            # skill that doesn't belong to this tenant. Post-provision titles can't
            # collide cross-tenant, so this is defense in depth. A None
            # display_title (unprefixed MA skill) also fails the check.
            recovered_title: str = recovered.display_title or ""
            if strip_tenant_prefix(tenant_id=tenant_id, display_title=recovered_title) is None:
                raise DefaultsError(
                    f"duplicate-title collision resolved to a skill outside this tenant's "
                    f"namespace (tenant={str(tenant_id)[:8]}, recovered.display_title="
                    f"{recovered.display_title!r}); push refused"
                ) from err
            resp = await publish_skill_version(
                anthropic_client,
                recovered.id,
                data=zip_bytes,
                filename="SKILL.zip",
                media_type="application/zip",
                scope=resource_scope(tenant_id=str(tenant_id)),
            )
            anthropic_id = recovered.id
            latest_version = resp.version
            async with report_lock:
                report.updated += 1
    else:
        # Version-create path.
        resp = await publish_skill_version(
            anthropic_client,
            existing.anthropic_id,
            data=zip_bytes,
            filename="SKILL.zip",
            media_type="application/zip",
            scope=resource_scope(tenant_id=str(tenant_id)),
        )
        anthropic_id = existing.anthropic_id
        latest_version = resp.version
        async with report_lock:
            report.updated += 1

    # 4. Store upsert.
    async with sessionmaker() as session, session.begin():
        await upsert_user_skill(
            session,
            tenant_id=tenant_id,
            principal_id=principal_id,
            agent_name=agent_name,
            name=pending.name,
            source_repo_url=pending.repo_url,
            source_repo_branch=pending.repo_branch,
            source_path=pending.repo_path,
            content_hash=new_hash,
            anthropic_id=anthropic_id,
            anthropic_latest_version=latest_version,
            added_by_account_id=None if selfhosted is None else selfhosted.writer,
        )


async def _upload_all(
    *,
    pending_skills: list[_PendingSkill],
    principal_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_name: str,
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic_client: AsyncAnthropic,
    report: SyncReport,
    report_lock: asyncio.Lock,
    selfhosted: SelfHostedSkillSync | None = None,
) -> None:
    sem = asyncio.Semaphore(_UPLOAD_CONCURRENCY)

    async def _one(pending: _PendingSkill) -> None:
        async with sem:
            try:
                await asyncio.wait_for(
                    _process_one(
                        pending=pending,
                        principal_id=principal_id,
                        tenant_id=tenant_id,
                        agent_name=agent_name,
                        sessionmaker=sessionmaker,
                        anthropic_client=anthropic_client,
                        report=report,
                        report_lock=report_lock,
                        selfhosted=selfhosted,
                    ),
                    timeout=_PER_SKILL_TIMEOUT_S,
                )
            except TimeoutError:
                async with report_lock:
                    report.failed_uploads.append(
                        (pending.name, f"timeout after {_PER_SKILL_TIMEOUT_S:.0f}s")
                    )
                    report.retryable_failure = True
            except Exception as err:  # orchestrator IS the named boundary
                _log.warning("skill_sync.skill_failed", name=pending.name, error=str(err))
                async with report_lock:
                    report.failed_uploads.append((pending.name, str(err)))
                    report.retryable_failure |= _is_retryable_error(err)

    await asyncio.gather(*(_one(p) for p in pending_skills))


async def sync_agent_skills(
    *,
    principal_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_name: str,
    repos: list[SkillRepo],
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet | None,
    http_client: httpx.AsyncClient,
    anthropic_client: AsyncAnthropic,
    target_ma_agent_id: str | None = None,
    account_id: uuid.UUID | None = None,
    app_id: str | None = None,
    app_private_key: SecretStr | None = None,
    max_tarball_bytes: int = 50 * 1024 * 1024,
    max_tarball_decompressed_bytes: int = DEFAULT_MAX_TARBALL_DECOMPRESSED_BYTES,
    max_tarball_members: int = MAX_TARBALL_MEMBERS,
    gate: SyncGate | None = None,
    tarballs: dict[tuple[str, str], bytes] | None = None,
) -> SyncReport:
    """Sync an agent's skill repos using its active GitHub App grants.

    With a `gate`, each fetched source is shown to it first (what it would add, replace and
    remove, and a hash of its files); the first `False` ends the sync before anything changes.
    `tarballs` keeps each downloaded repository by (url, branch), so a second run that is given
    the same dict syncs the very files the first run showed, without downloading them again.

    A repo without a grant is fetched anonymously, allowing public skills.
    Private repos need a grant on this agent before their tarball can be read.

    A self-hosted agent (a Daimon record, by id or name) keeps its skills in Daimon's
    catalog and never reaches Managed Agents; `account_id` is the person its skills are
    written as when the agent has none synced yet.
    """
    report = SyncReport()
    report_lock = asyncio.Lock()

    # 1. Resolve PAT per-agent (never fall back to principal credential on the agent path).
    # Find the MA agent to derive its per-agent UUID, then call get_pat with that
    # agent_id. If the agent is not found on MA (shouldn't happen for a sync target),
    # fall back to agent_id=None so public repos still work — but only as an explicit
    # last resort, never silently using the principal credential for a resolved agent.
    # PAT-optional: public repos work when get_pat returns None (the fetcher returns
    # 404 for private repos, handled below as `skipped_repos`).
    ma_agent = await _get_sync_target_agent(
        anthropic_client=anthropic_client,
        tenant_id=tenant_id,
        agent_name=agent_name,
        target_ma_agent_id=target_ma_agent_id,
        records=sessionmaker,
    )
    resolved_agent_id: uuid.UUID | None
    if ma_agent is not None:
        resolved_agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(ma_agent.id))
    else:
        # Agent not found on MA — use agent_id=None (principal-default) only as
        # a safe fallback for public repos. Private repos will 404 as skipped_repos.
        resolved_agent_id = None
    # user_skills is a per-AGENT ledger, not a per-user one. Both the panel
    # sync (Discord-user account principal) and the webhook resync (synthetic webhook
    # principal) target the SAME (tenant, agent). Keying the ledger on the agent's
    # stable derived identity makes both paths share one ledger — so dedup and
    # orphan-delete operate on the same rowset. When the agent is not on MA
    # (resolved_agent_id is None, public-repo fallback), fall back to the caller's
    # principal_id so the ledger key stays non-null.
    ledger_principal_id = resolved_agent_id if resolved_agent_id is not None else principal_id
    selfhosted: SelfHostedSkillSync | None = None
    if ma_agent is not None and is_selfhosted_agent(ma_agent.id):
        async with sessionmaker() as session:
            ledger = await list_user_skills_for_agent(
                session,
                tenant_id=tenant_id,
                principal_id=ledger_principal_id,
                agent_name=agent_name,
            )
        selfhosted = SelfHostedSkillSync(
            sessionmaker,
            tenant_id=tenant_id,
            record_id=ma_agent.id,
            agent_name=agent_name,
            writer=sync_writer(ledger, account_id),
        )

    fetcher = GitHubTarballFetcher(http_client, max_tarball_bytes=max_tarball_bytes)

    # 2. Per-repo: fetch + bundle, accumulate pending skills.
    successfully_fetched: set[str] = set()
    pending: dict[str, _PendingSkill] = {}

    with tempfile.TemporaryDirectory(prefix="daimon-skill-sync-") as tmp_root:
        tmp_root_path = Path(tmp_root)
        for repo in repos:
            tarball = tarballs.get((repo.url, repo.branch)) if tarballs is not None else None
            if tarball is None:
                try:
                    async with sessionmaker() as session:
                        credential = await mint_granted_skill_token(
                            session,
                            http_client,
                            tenant_id=tenant_id,
                            agent_id=resolved_agent_id,
                            repo_url=repo.url,
                            app_id=app_id,
                            app_private_key=app_private_key,
                            now=int(time.time()),
                        )
                except DaimonError as err:
                    report.skipped_repos.append((repo.url, type(err).__name__))
                    continue

                try:
                    tarball = await fetcher.fetch_tarball(
                        credential=credential, url=repo.url, branch=repo.branch
                    )
                except (GitHubAuthError, GitHubUnreachable, TarballTooLarge) as err:
                    report.skipped_repos.append((repo.url, type(err).__name__))
                    continue
                except GitHubRateLimitError:
                    raise
                except Exception as err:  # boundary
                    _log.warning("skill_sync.repo_fetch_failed", url=repo.url, error=str(err))
                    report.skipped_repos.append((repo.url, str(err)))
                    report.retryable_failure |= _is_retryable_error(err)
                    continue
                if tarballs is not None:
                    tarballs[(repo.url, repo.branch)] = tarball

            extract_root = tmp_root_path / hashlib.sha256(repo.url.encode()).hexdigest()
            extract_root.mkdir(parents=True, exist_ok=True)
            # Owner-qualified bundled name: take the last two path segments so two
            # repos with the same trailing name (e.g. orgA/skills + orgB/skills) do
            # not collide on the same user_skills PK.  split=True names per-file and
            # is unaffected.  Example: github.com/orgA/skills → "orgA-skills".
            _stripped = repo.url.rstrip("/")
            _segments = _stripped.rsplit("/", 2)
            if len(_segments) >= 3:
                repo_name = _segments[-2] + "-" + _segments[-1].removesuffix(".git")
            else:
                repo_name = _segments[-1].removesuffix(".git")

            try:
                entries: list[SkillEntry] = await extract_and_bundle(
                    tarball_bytes=tarball,
                    extract_root=extract_root,
                    repo_name=repo_name,
                    split=repo.split,
                    max_tarball_decompressed_bytes=max_tarball_decompressed_bytes,
                    max_tarball_members=max_tarball_members,
                )
            except Exception as err:  # boundary
                _log.warning("skill_sync.repo_bundle_failed", url=repo.url, error=str(err))
                report.skipped_repos.append((repo.url, str(err)))
                continue

            successfully_fetched.add(repo.url)

            for entry in entries:
                if entry.skip_reason is not None:
                    report.failed_uploads.append((entry.name, entry.skip_reason))
                    continue
                if entry.name in pending:
                    # First repo in the list wins; the loser is reported like any
                    # other per-skill failure. Aborting here would discard every
                    # already-bundled skill from every repo, including this one's
                    # non-colliding siblings.
                    reason = (
                        f"skill name {entry.name!r} already provided by "
                        f"{pending[entry.name].repo_url}; skipped this copy from {repo.url}"
                    )
                    _log.warning(
                        "skill_sync.duplicate_name_across_repos",
                        name=entry.name,
                        kept_repo=pending[entry.name].repo_url,
                        skipped_repo=repo.url,
                    )
                    report.failed_uploads.append((entry.name, reason))
                    continue
                pending[entry.name] = _PendingSkill(
                    name=entry.name,
                    repo_url=repo.url,
                    repo_branch=repo.branch,
                    repo_path=repo.path,
                    skill_dir=entry.skill_dir,
                    prebuilt_zip=entry.prebuilt_zip,
                )

        if gate is not None:
            async with sessionmaker() as session:
                held = await list_user_skills_for_agent(
                    session,
                    tenant_id=tenant_id,
                    principal_id=ledger_principal_id,
                    agent_name=agent_name,
                )
            held_names = {row.name for row in held}
            for repo in repos:
                if repo.url not in successfully_fetched:
                    # A source nobody read cannot be approved; nothing may change for it.
                    report.declined = True
                    return report
                mine = sorted(
                    (item for item in pending.values() if item.repo_url == repo.url),
                    key=lambda item: item.name,
                )
                plan = SourcePlan(
                    repo_url=repo.url,
                    branch=repo.branch,
                    path=repo.path,
                    adds=tuple(item.name for item in mine if item.name not in held_names),
                    replaces=tuple(item.name for item in mine if item.name in held_names),
                    removes=tuple(
                        sorted(
                            row.name
                            for row in held
                            if row.source_repo_url == repo.url and row.name not in pending
                        )
                    ),
                    digest=_pending_digest(mine),
                )
                if not await gate(plan):
                    report.declined = True
                    return report

        # Recheck a bound target after any successful repo fetch and before
        # upload or orphan cleanup. Even an empty tarball can trigger orphan
        # deletion. A same-name replacement discovered here shares the registry
        # display-title namespace even though attach stays ID-pinned.
        # A duplicate created after this check can still race the MA title write:
        # MA offers no atomic title reservation tied to this agent ID.
        if successfully_fetched and target_ma_agent_id is not None:
            await _get_sync_target_agent(
                anthropic_client=anthropic_client,
                tenant_id=tenant_id,
                agent_name=agent_name,
                target_ma_agent_id=target_ma_agent_id,
                records=sessionmaker,
            )

        # 3. Bounded-concurrent upload (in deterministic name order for test stability).
        ordered = [pending[name] for name in sorted(pending.keys())]
        await _upload_all(
            pending_skills=ordered,
            principal_id=ledger_principal_id,
            tenant_id=tenant_id,
            agent_name=agent_name,
            sessionmaker=sessionmaker,
            anthropic_client=anthropic_client,
            report=report,
            report_lock=report_lock,
            selfhosted=selfhosted,
        )

    # 4. Orphan delete — only for rows whose source repo was successfully
    # fetched this run. Rows tied to a transient-outage repo are left alone.
    async with sessionmaker() as session, session.begin():
        existing_rows = await list_user_skills_for_agent(
            session,
            tenant_id=tenant_id,
            principal_id=ledger_principal_id,
            agent_name=agent_name,
        )
    orphans = [
        row
        for row in existing_rows
        if row.source_repo_url in successfully_fetched and row.name not in pending
    ]
    if selfhosted is not None:
        # Unpin before the ledger rows go, so a failed unpin is retried with them.
        try:
            await selfhosted.pin(
                add=[
                    SkillRef(id=row.anthropic_id, version=row.anthropic_latest_version)
                    for row in existing_rows
                    if row.anthropic_id is not None
                    and row.anthropic_latest_version is not None
                    and row.source != "upload"
                    and row not in orphans
                ],
                drop={row.anthropic_id for row in orphans if row.anthropic_id is not None},
            )
        except DaimonError as err:
            _log.warning("skill_sync.selfhosted_pin_failed", agent_name=agent_name, error=str(err))
            async with report_lock:
                report.attach_failures.append((agent_name, str(err)))
            return report
    own_agent_ids: tuple[str, ...] = ()
    if selfhosted is None and any(row.anthropic_id is not None for row in orphans):
        owner = await _get_sync_target_agent(
            anthropic_client=anthropic_client,
            tenant_id=tenant_id,
            agent_name=agent_name,
            target_ma_agent_id=target_ma_agent_id,
        )
        own_agent_ids = (owner.id,) if owner is not None else ()
    elif selfhosted is not None:
        own_agent_ids = (selfhosted.record_id,)
    for row in orphans:
        # MA delete must succeed before the local row is removed: the row
        # intentionally survives an MA-delete failure so it is re-selected as
        # an orphan on the next sync (convergent retry, no new state).
        # This agent's own pin goes with the skill, but another agent or a
        # channel rule still using it keeps it (and its row) so their turns
        # don't fail.
        # On self-hosted the team's records count as users too, and the catalog's
        # versions go with the skill.
        if row.anthropic_id is not None:
            try:
                async with sessionmaker() as session, session.begin():
                    outcome = await delete_skill_unless_attached(
                        anthropic_client,
                        session,
                        skill_id=row.anthropic_id,
                        detach=False,
                        own_agent_ids=own_agent_ids,
                        scope=resource_scope(tenant_id=str(tenant_id)),
                        records=None if selfhosted is None else sessionmaker,
                    )
            except anthropic.APIStatusError as err:
                if err.status_code == 404:
                    # Already gone upstream — converges exactly like a
                    # successful MA delete instead of retaining the row
                    # forever and poisoning the attach step's row_ids union.
                    _log.info(
                        "skill_sync.orphan_delete_already_gone",
                        name=row.name,
                        anthropic_id=row.anthropic_id,
                        causes=backend_refusal_causes(err),
                    )
                else:
                    _log.warning(
                        "skill_sync.orphan_delete_ma_failed",
                        name=row.name,
                        anthropic_id=row.anthropic_id,
                        error=str(err),
                        causes=backend_refusal_causes(err),
                    )
                    async with report_lock:
                        report.failed_uploads.append((row.name, str(err)))
                        report.retryable_failure |= _is_retryable_error(err)
                    continue
            else:
                if not outcome.deleted:
                    _log.info(
                        "skill_sync.orphan_kept_in_use",
                        name=row.name,
                        anthropic_id=row.anthropic_id,
                        agents=len(outcome.attachments.agents),
                        channels=len(outcome.attachments.channels),
                    )
                    continue
        async with sessionmaker() as session, session.begin():
            await delete_user_skill(
                session,
                tenant_id=tenant_id,
                principal_id=ledger_principal_id,
                agent_name=agent_name,
                name=row.name,
            )
        report.deleted += 1

    if selfhosted is not None:
        return report

    # 5. Attach step: patch agent.skills to (existing ∪ user_skill anthropic_ids).
    # Bind uploaded skills to the agent so they are available to its turns.
    #
    # Short-circuit when there are no tracked user_skills for this agent: the
    # union with [] equals on-MA state by construction, so neither the agent
    # lookup nor the agents.update call is needed.
    async with sessionmaker() as session, session.begin():
        current_rows = await list_user_skills_for_agent(
            session,
            tenant_id=tenant_id,
            principal_id=ledger_principal_id,
            agent_name=agent_name,
        )
    # A skill added by hand is attached by its add alone: once detached, by
    # whatever path, a sync must not bring it back.
    row_ids: list[str] = [
        row.anthropic_id
        for row in current_rows
        if row.anthropic_id is not None and row.source != "upload"
    ]
    if not row_ids:
        return report

    agent = await _get_sync_target_agent(
        anthropic_client=anthropic_client,
        tenant_id=tenant_id,
        agent_name=agent_name,
        target_ma_agent_id=target_ma_agent_id,
    )
    if agent is None:
        reason = "agent disappeared from Managed Agents before skills could be attached"
        _log.warning(
            "skill_sync.attach_skipped_no_agent",
            agent_name=agent_name,
            tenant_id=str(tenant_id),
            error=reason,
        )
        async with report_lock:
            report.attach_failures.append((agent_name, reason))
        return report

    # Pre-check using the initially-fetched agent for a cheap no-op early return.
    # A concurrent change is exactly what the retry below covers — if the initial
    # check passes, proceed; the closure will recompute from the fresh agent.
    if _compute_skills_union_list(agent.skills, row_ids) is None:
        _log.info(
            "skill_sync.attach_noop",
            agent_name=agent_name,
            skill_count=len(agent.skills),
        )
        return report

    async with sessionmaker.begin() as session:
        await end_for_change(session, tenant_id=tenant_id, agent_id=agent.id, by=None)

    # Retry closure: recomputes skills union from `fresh` so a concurrent update
    # doesn't cause us to clobber a skill added between our initial read and now.
    # `row_ids` (DB state) stays outside the closure — it doesn't change.
    async def _apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        if target_ma_agent_id is not None and (
            fresh.archived_at is not None
            or (fresh.metadata or {}).get(MA_METADATA_KEY_TENANT) != str(tenant_id)
        ):
            raise DaimonError(
                f"bound skill sync target {target_ma_agent_id} is archived or outside "
                f"tenant {tenant_id}"
            )
        union_list = _compute_skills_union_list(fresh.skills, row_ids)
        if union_list is None:
            # Race: another writer already attached all skills; return fresh agent
            # unchanged (version bump already happened; no update needed).
            return fresh

        # Mount-name guard, attach side: the union dedupes by skill_id, but MA
        # mounts by internal name at session create — a legacy registry skill
        # already on the agent plus a same-named scoped row would brick it.
        collision = await find_attach_mount_collision(
            anthropic_client, tenant_id=tenant_id, skills=union_list
        )
        if collision is not None:
            raise DefaultsError(collision)

        # If the agent lacks a base agent_toolset, attach it now so
        # skills remain usable. MA rejects session creation on an agent with skills
        # but no agent_toolset_20260401 entry providing the read tool.
        has_base_toolset = any(
            t.type == "agent_toolset_20260401"
            for t in fresh.tools  # type: ignore[union-attr]  # BetaManagedAgentsAgentToolset20260401 has .type; union members all have it
        )
        if not has_base_toolset:
            tools_arg = merge_default_agent_toolset(
                [t.model_dump(mode="json", exclude_none=True) for t in fresh.tools]  # type: ignore[arg-type]  # dumped dicts satisfy Tool TypedDict shape
            )
            return await update_agent(
                anthropic_client,
                fresh.id,
                version=fresh.version,
                payload={"skills": union_list, "tools": tools_arg},
                scope=resource_scope(tenant_id=str(tenant_id)),
            )
        return await update_agent(
            anthropic_client,
            fresh.id,
            version=fresh.version,
            payload={"skills": union_list},
            scope=resource_scope(tenant_id=str(tenant_id)),
        )

    try:
        updated = await update_agent_with_version_retry(
            anthropic_client,
            agent.id,
            _apply,
            scope=resource_scope(tenant_id=str(tenant_id)),
            records=sessionmaker,
        )
    except DefaultsError as err:
        # Mount-name collision (or truncated skills view) — uploads landed;
        # only the attach binding is refused. Same partial-failure surface as
        # the skill-cap branch below.
        _log.warning(
            "skill_sync.attach_mount_collision",
            agent_name=agent_name,
            agent_id=agent.id,
            error=str(err),
        )
        async with report_lock:
            report.attach_failures.append((agent_name, str(err)))
        return report
    except anthropic.APIStatusError as err:
        if not _looks_like_skill_cap(err):
            raise
        # Uploads already landed; only the agents.update binding was refused
        # because the union exceeds the org's per-agent skill cap. Surface an
        # actionable failure instead of letting the raw 400 abort the whole sync
        # (the user must remove a skill repo — see remove_agent_skill_repo).
        _log.warning(
            "skill_sync.attach_over_cap",
            agent_name=agent_name,
            agent_id=agent.id,
            requested=len(row_ids),
            error=err.message,
            causes=backend_refusal_causes(err),
        )
        async with report_lock:
            report.attach_failures.append((agent_name, err.message or "skill cap exceeded"))
        return report

    _log.info(
        "skill_sync.attach_done",
        agent_name=agent_name,
        agent_id=agent.id,
        skill_count=len(updated.skills),
    )

    return report
