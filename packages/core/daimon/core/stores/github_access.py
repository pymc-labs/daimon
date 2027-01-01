"""Tenant-scoped GitHub authorization records. Callers own transactions."""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import Enum
from typing import Literal, overload

from daimon.core._models import (
    Account,
    AgentGitHubGrant,
    AgentGitHubGrantDraft,
    AgentGitHubGrantRemoval,
    GitHubAccessRequest,
    GitHubAccountAccess,
    GitHubAppInstallation,
    GitHubRouterSession,
    Tenant,
    TenantGitHubRepo,
    ThreadSession,
)
from daimon.core.features.staged import github_person_mode
from daimon.core.github_app_auth import PermissionProfile
from daimon.core.github_person_decisions import PersonState
from daimon.core.github_requester_access import Access, person_level
from daimon.core.stores.github_app_installations import get as get_app_installation
from daimon.core.stores.github_installation_coverage import (
    installation_covers_repo,
    installation_covers_repo_sql,
)
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_person_identity import GitHubIdentity
from daimon.core.stores.github_person_identity import resolve as resolve_identity
from daimon.core.stores.github_user_access import fresh_held_answer, is_public, person_own_level
from daimon.core.stores.github_user_access import load as load_person_access
from daimon.core.stores.security_audit import append_event
from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, and_, delete, func, or_, select, text, true
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased


class AuthorizedRepo(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    tenant_id: uuid.UUID
    repo_id: int
    scope_agent_id: uuid.UUID | None = None
    owner_id: int
    installation_id: int
    repo_full_name: str
    max_access: Literal["read", "write"]
    authorized_by_github_user_id: int
    authorized_by_account_id: uuid.UUID | None
    authorized_permission: str | None = None
    authorized_at: datetime
    status: Literal["active", "suspended", "revoked"]
    status_reason: str | None
    version: int


class AgentGrant(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    repo_id: int
    baseline_access: Literal["none", "read", "write"]
    ceiling_access: Literal["read", "write"]
    mount_path: str | None
    is_working_repo: bool
    granted_by_account_id: uuid.UUID | None
    granted_at: datetime
    version: int


@dataclass(frozen=True)
class PersonRequestFacts:
    """Inputs observed together for one request decision."""

    mode: Literal["off", "shadow", "on"]
    identity_matches: bool
    person: PersonState
    connected: AuthorizedRepo | None
    grant: AgentGrant | None
    own_level: Literal["none", "read", "write"] | None


async def read_person_request_facts(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    repo_name: str,
    expected_mode: Literal["off", "shadow", "on"],
    expected_identity: GitHubIdentity | None,
) -> PersonRequestFacts:
    """Read mode, identity, limits, installation, grant and answer in one snapshot."""
    async with sessions() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        return await read_person_request_facts_in_session(
            session,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=account_id,
            repo_name=repo_name,
            expected_mode=expected_mode,
            expected_identity=expected_identity,
        )


async def read_person_request_facts_in_session(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    repo_name: str,
    expected_mode: Literal["off", "shadow", "on"],
    expected_identity: GitHubIdentity | None,
) -> PersonRequestFacts:
    """Read every decision fact in the caller's existing snapshot."""
    mode = await github_person_mode(session, tenant_id, agent_id)
    identity = await resolve_identity(session, account_id=account_id)
    if mode != expected_mode:
        return PersonRequestFacts(mode, False, "unsettled", None, None, None)
    if identity is None:
        return PersonRequestFacts(mode, identity == expected_identity, "no_tie", None, None, None)
    if identity.status == "broken":
        return PersonRequestFacts(
            mode, identity == expected_identity, "broken_sign_in", None, None, None
        )
    if identity != expected_identity:
        return PersonRequestFacts(mode, False, "unsettled", None, None, None)
    reach = await request_repositories(
        session, tenant_id=tenant_id, agent_id=agent_id, asker=account_id
    )
    if reach.state != "known" or not reach.settled:
        return PersonRequestFacts(mode, True, "unsettled", None, None, None)
    known_repos = await list_authorized_repos(session, tenant_id=tenant_id, agent_id=agent_id)
    known = next(
        (repo for repo in known_repos if repo.repo_full_name.casefold() == repo_name.casefold()),
        None,
    )
    connected = next(
        (
            repo
            for repo in known_repos
            if repo.status == "active" and repo.repo_full_name.casefold() == repo_name.casefold()
        ),
        None,
    )
    installation = (
        await get_app_installation(session, installation_id=known.installation_id)
        if known is not None and known.status == "active"
        else None
    )
    if connected is not None and not installation_covers_repo(
        installation, connected.repo_full_name
    ):
        connected = None
    grant = None
    own_level = None
    if connected is not None:
        grant = next(
            (
                row
                for row in await agent_repository_inventory(
                    session, tenant_id=tenant_id, agent_id=agent_id, raw_grants=True
                )
                if row.repo_id == connected.repo_id
            ),
            None,
        )
        if grant is not None:
            own_level = await person_own_level(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                github_user_id=identity.github_user_id,
                repo_id=connected.repo_id,
            )
    return PersonRequestFacts(mode, True, "settled", connected, grant, own_level)


type AdmissibleGrantRows = tuple[tuple[AgentGrant, AuthorizedRepo, PermissionProfile], ...]


MAX_AGENT_INSTALLATIONS = 12
MAX_SESSION_VAULT_CREDENTIALS = 15
REPOS_PER_INSTALLATION_TOKEN = 500
RESERVED_CHAT_MCP_CREDENTIALS = 1


class InstallationLimitError(ValueError):
    """A grant would exceed the agent's GitHub installation limit."""


class SessionVaultBudgetError(ValueError):
    """A grant would exceed the session vault's credential limit."""


class ReadOnlyMultiInstallationError(ValueError):
    """Multi-installation App grants require write access to every repo."""


def projected_session_credential_count(
    token_chunks: int,
    *,
    multi_installation: bool,
    include_alias: bool,
    other_credentials: int = RESERVED_CHAT_MCP_CREDENTIALS,
) -> int:
    """Count token variables, working alias, Copilot and other vault credentials."""
    if token_chunks < 0 or other_credentials < 0:
        raise ValueError("vault credential count cannot be negative")
    if multi_installation:
        return token_chunks + 2 * int(include_alias and token_chunks > 0) + other_credentials
    return int(token_chunks > 0) + int(include_alias and token_chunks > 0) + other_credentials


def installation_token_chunks(repo_ids_by_installation: dict[int, set[int]]) -> int:
    """Count GitHub's 500-repo exact-scope chunks after deduplication."""
    return sum(
        (len(repo_ids) + REPOS_PER_INSTALLATION_TOKEN - 1) // REPOS_PER_INSTALLATION_TOKEN
        for repo_ids in repo_ids_by_installation.values()
    )


def require_projected_grant_budget(
    repo_ids_by_installation: dict[int, set[int]],
    *,
    any_read_only: bool,
    has_working_repo: bool,
    agent_name: str,
) -> None:
    """Check the complete stored grant set before changing it or its alias."""
    if len(repo_ids_by_installation) > MAX_AGENT_INSTALLATIONS:
        raise InstallationLimitError(
            f"{agent_name} can use repos from up to {MAX_AGENT_INSTALLATIONS} GitHub "
            f"accounts or orgs, and this change would make it "
            f"{len(repo_ids_by_installation)}. Nothing was saved."
        )
    multi_installation = len(repo_ids_by_installation) > 1
    if multi_installation and any_read_only:
        raise ReadOnlyMultiInstallationError(
            f"{agent_name} has read-only GitHub repos. Make them read-write or "
            "remove them before adding repos from another account or org."
        )
    if (
        projected_session_credential_count(
            installation_token_chunks(repo_ids_by_installation),
            multi_installation=multi_installation,
            include_alias=has_working_repo or not multi_installation,
        )
        > MAX_SESSION_VAULT_CREDENTIALS
    ):
        raise SessionVaultBudgetError(
            f"{agent_name} can't take more GitHub repos: its session would need "
            "more than 15 credentials. Remove a repo or an account first."
        )


@dataclass(frozen=True)
class HeldRepo:
    """What one granted repo counts for toward its agent's limits."""

    installation_id: int
    writes: bool
    working: bool


async def held_repos(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> dict[int, HeldRepo]:
    """The repos an agent holds now, by repo id."""
    held: dict[int, HeldRepo] = {}
    for grant in await list_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id):
        repo = await repo_for_agent(
            session, tenant_id=tenant_id, repo_id=grant.repo_id, agent_id=agent_id
        )
        if repo is not None:
            writes = grant.ceiling_access == "write" and repo.max_access == "write"
            held[grant.repo_id] = HeldRepo(repo.installation_id, writes, grant.is_working_repo)
    return held


def with_held_repo(
    held: Mapping[int, HeldRepo], repo_id: int, repo: HeldRepo
) -> dict[int, HeldRepo]:
    """What the agent holds once it is given this repo. It has one working repo: the last chosen."""
    others = {
        other_id: replace(other, working=other.working and not repo.working)
        for other_id, other in held.items()
    }
    return {**others, repo_id: repo}


def require_held_repos_fit(held: Mapping[int, HeldRepo], *, agent_name: str) -> None:
    """Refuse a set of repos over an agent's limits, before it is saved or offered."""
    by_installation: dict[int, set[int]] = {}
    for repo_id, repo in held.items():
        by_installation.setdefault(repo.installation_id, set()).add(repo_id)
    require_projected_grant_budget(
        by_installation,
        any_read_only=not all(repo.writes for repo in held.values()),
        has_working_repo=any(repo.working for repo in held.values()),
        agent_name=agent_name,
    )


def admissible_grant_rows(
    rows: AdmissibleGrantRows,
) -> tuple[AdmissibleGrantRows, tuple[str, ...]]:
    """Select the same valid installation set for preparation and rotation."""
    by_installation: dict[int, list[tuple[AgentGrant, AuthorizedRepo, PermissionProfile]]] = {}
    for item in rows:
        by_installation.setdefault(item[1].installation_id, []).append(item)
    accepted: list[tuple[AgentGrant, AuthorizedRepo, PermissionProfile]] = []
    refused: list[str] = []
    ordered = sorted(
        by_installation,
        key=lambda installation_id: (
            max(repo.authorized_at for _, repo, _ in by_installation[installation_id]),
            installation_id,
        ),
    )
    for installation_id in ordered:
        candidate = accepted + by_installation[installation_id]
        repo_ids: dict[int, set[int]] = {}
        for _, repo, _ in candidate:
            repo_ids.setdefault(repo.installation_id, set()).add(repo.repo_id)
        try:
            require_projected_grant_budget(
                repo_ids,
                any_read_only=any(profile != "write" for _, _, profile in candidate),
                has_working_repo=any(grant.is_working_repo for grant, _, _ in candidate),
                agent_name="agent",
            )
        except (InstallationLimitError, SessionVaultBudgetError, ReadOnlyMultiInstallationError):
            refused.extend(
                f"https://github.com/{repo.repo_full_name}"
                for _, repo, _ in by_installation[installation_id]
            )
            continue
        accepted = candidate
    return tuple(accepted), tuple(sorted(refused))


def rows_given_a_token(
    accepted: AdmissibleGrantRows, refused_urls: Collection[str]
) -> AdmissibleGrantRows:
    """The accepted rows that get a token, each at its profile.

    A repo whose address was refused gets none, even when another row with that address was
    accepted: two GitHub accounts can each hold a repo of one name.
    """
    if not refused_urls:
        return accepted
    refused = frozenset(refused_urls)
    return tuple(
        row for row in accepted if f"https://github.com/{row[1].repo_full_name}" not in refused
    )


async def lock_agent_grants(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """Serialize grant creation even when the agent has no grant row yet."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"github-agent-grants:{tenant_id}:{agent_id}"},
    )


def assert_tenant_grants_locked(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Catch a grant writer that bypassed the tenant lock during development."""
    held = session.info.get("github_tenant_grant_lock")
    assert held == (session.get_transaction(), tenant_id), "tenant grant lock must be first"


def _visible_to(agent_id: uuid.UUID | None) -> ColumnElement[bool]:
    """Server-wide rows, plus the agent's own rows when an agent is named."""
    if agent_id is None:
        return TenantGitHubRepo.scope_agent_id.is_(None)
    return or_(
        TenantGitHubRepo.scope_agent_id.is_(None), TenantGitHubRepo.scope_agent_id == agent_id
    )


async def repo_for_agent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    repo_id: int,
    agent_id: uuid.UUID | None,
    for_update: bool = False,
) -> TenantGitHubRepo | None:
    """The confirmation `agent_id` may use for `repo_id`: its own row, else the server-wide one.

    A row owned by another agent is never returned. `agent_id=None` reads only
    the server-wide row.
    """
    query = (
        select(TenantGitHubRepo)
        .where(
            TenantGitHubRepo.tenant_id == tenant_id,
            TenantGitHubRepo.repo_id == repo_id,
            _visible_to(agent_id),
        )
        # False sorts first: the agent's own row wins over the server-wide one.
        .order_by(TenantGitHubRepo.scope_agent_id.is_(None))
        .limit(1)
    )
    if for_update:
        locked = await acquire_github_locks(
            session,
            tenant_id=tenant_id,
            repository_ids=frozenset((repo_id,)),
            repository_query=query,
        )
        return locked.repositories[0] if locked.repositories else None
    return await session.scalar(query)


async def list_authorized_repos(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID | None = None,
    repo_ids: set[int] | None = None,
) -> list[AuthorizedRepo]:
    """Server-wide repos, or with `agent_id` the ones that agent may use, one row per repo."""
    rows = await session.scalars(
        select(TenantGitHubRepo)
        .where(
            TenantGitHubRepo.tenant_id == tenant_id,
            _visible_to(agent_id),
            TenantGitHubRepo.repo_id.in_(repo_ids) if repo_ids is not None else true(),
        )
        .order_by(TenantGitHubRepo.repo_id, TenantGitHubRepo.scope_agent_id.is_(None))
    )
    picked: dict[int, AuthorizedRepo] = {}
    for row in rows:
        picked.setdefault(row.repo_id, AuthorizedRepo.model_validate(row))
    return list(picked.values())


async def list_agent_grants(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[AgentGrant]:
    rows = await session.scalars(
        select(AgentGitHubGrant).where(
            AgentGitHubGrant.tenant_id == tenant_id,
            AgentGitHubGrant.agent_id == agent_id,
            AgentGitHubGrant.app_visible.is_(True),
        )
    )
    return [AgentGrant.model_validate(row) for row in rows]


async def list_staged_grant_ids(session: AsyncSession) -> list[tuple[uuid.UUID, uuid.UUID, int]]:
    """Legacy retirement preview for staged grant rows."""
    rows = await session.execute(
        text("""
            SELECT tenant_id, agent_id, repo_id FROM agent_github_grants
            WHERE staged ORDER BY tenant_id, agent_id, repo_id
        """)
    )
    return [(row.tenant_id, row.agent_id, row.repo_id) for row in rows]


class NoPerson(Enum):
    """A request path that cannot identify its asker at this boundary yet."""

    SHARED_CONVERSATION = "shared conversation"
    NO_ACCOUNT = "no account"
    HEADLESS_SESSION = "shared conversation"
    DECLARED_REPOSITORIES = "no account"
    ROUTER_SESSION = "no account"
    SKILL_TOKEN = "no account"
    AGENT_DETAILS = "no account"
    REPOSITORY_MEMORY = "no account"


AskerNotKnown = NoPerson
type Asker = uuid.UUID | NoPerson


def asker_or_unknown(account_id: uuid.UUID | None, reason: NoPerson) -> Asker:
    return account_id if account_id is not None else reason


def _grant_profile(grant: AgentGrant, repo: AuthorizedRepo) -> PermissionProfile:
    """The level of a grant before the person's access is applied."""
    level = person_level(repo.max_access, grant.ceiling_access, "none", False, False, "off")
    assert level != "none"
    return level


@dataclass(frozen=True)
class RequestReach:
    rows: tuple[tuple[AgentGrant, AuthorizedRepo, PermissionProfile], ...]
    mode: Literal["off", "shadow", "on"]
    state: Literal["known", "no_tie", "broken_sign_in", "waiting"]
    settled: bool
    epoch: str | None
    identity: GitHubIdentity | None
    withheld: int
    would: tuple[tuple[AgentGrant, AuthorizedRepo, PermissionProfile], ...] | None = None
    # Repositories whose missing facts could still raise their level, at that level.
    undecided: tuple[tuple[AgentGrant, AuthorizedRepo, PermissionProfile], ...] = ()


async def warm_answer_candidates(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> tuple[set[uuid.UUID], dict[tuple[uuid.UUID, uuid.UUID | None], datetime]]:
    """Agents with live grants and the oldest held answer for each person."""
    agents = set(
        await session.scalars(
            select(AgentGitHubGrant.agent_id)
            .where(AgentGitHubGrant.tenant_id == tenant_id, AgentGitHubGrant.app_visible.is_(True))
            .distinct()
        )
    )
    oldest: dict[tuple[uuid.UUID, uuid.UUID | None], datetime] = {
        (agent_id, account_id): fresh_until
        for agent_id, account_id, fresh_until in await session.execute(
            select(
                AgentGitHubGrant.agent_id,
                GitHubAccountAccess.account_id,
                func.min(GitHubAccountAccess.fresh_until),
            )
            .join(
                GitHubAccountAccess,
                and_(
                    GitHubAccountAccess.tenant_id == AgentGitHubGrant.tenant_id,
                    GitHubAccountAccess.repo_id == AgentGitHubGrant.repo_id,
                ),
            )
            .where(AgentGitHubGrant.tenant_id == tenant_id, AgentGitHubGrant.app_visible.is_(True))
            .group_by(AgentGitHubGrant.agent_id, GitHubAccountAccess.account_id)
        )
    }
    return agents, oldest


async def installation_tenants(
    session: AsyncSession, *, installation_ids: set[int]
) -> set[uuid.UUID]:
    """Workspaces with repositories on these installation-wide rate limits."""
    if not installation_ids:
        return set()
    return set(
        await session.scalars(
            select(TenantGitHubRepo.tenant_id)
            .join(Tenant, Tenant.id == TenantGitHubRepo.tenant_id)
            .where(
                TenantGitHubRepo.installation_id.in_(installation_ids),
                Tenant.retired_at.is_(None),
            )
            .distinct()
        )
    )


async def warm_session_candidates(
    session: AsyncSession, *, tenant_id: uuid.UUID, since: datetime, now: datetime
) -> tuple[
    list[tuple[str, uuid.UUID | None, str]],
    list[tuple[uuid.UUID, uuid.UUID | None, uuid.UUID]],
    list[tuple[uuid.UUID, uuid.UUID | None]],
]:
    """Live threads, router sessions and open requests for a warm fill."""
    recent = [
        (agent_id, account_id, session_id)
        for agent_id, account_id, session_id in await session.execute(
            select(
                ThreadSession.ma_agent_id,
                ThreadSession.account_id,
                ThreadSession.ma_session_id,
            ).where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.status == "live",
                ThreadSession.last_turn_at >= since,
                ThreadSession.ma_agent_id.is_not(None),
            )
        )
        if agent_id is not None
    ]
    routers = [
        (agent_id, account_id, router_id)
        for agent_id, account_id, router_id in await session.execute(
            select(
                GitHubRouterSession.agent_id,
                GitHubRouterSession.account_id,
                GitHubRouterSession.id,
            ).where(
                GitHubRouterSession.tenant_id == tenant_id,
                GitHubRouterSession.closed_at.is_(None),
                GitHubRouterSession.expires_at > now,
            )
        )
    ]
    requests = [
        (agent_id, account_id)
        for agent_id, account_id in await session.execute(
            select(GitHubAccessRequest.agent_id, GitHubAccessRequest.requester_account_id).where(
                GitHubAccessRequest.tenant_id == tenant_id,
                GitHubAccessRequest.status.in_(("open", "waiting_github")),
            )
        )
    ]
    return recent, routers, requests


@overload
async def agent_repository_inventory(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    raw_grants: Literal[True],
) -> list[AgentGrant]: ...


@overload
async def agent_repository_inventory(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    raw_grants: Literal[False] = False,
    working_only: bool = False,
) -> list[tuple[AgentGrant, AuthorizedRepo]]: ...


async def agent_repository_inventory(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    raw_grants: bool = False,
    working_only: bool = False,
) -> list[AgentGrant] | list[tuple[AgentGrant, AuthorizedRepo]]:
    """The agent's grants, including unavailable rows when management needs them."""
    if raw_grants:
        return await list_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id)
    chosen = (
        select(TenantGitHubRepo)
        .where(
            TenantGitHubRepo.tenant_id == AgentGitHubGrant.tenant_id,
            TenantGitHubRepo.repo_id == AgentGitHubGrant.repo_id,
            _visible_to(agent_id),
        )
        .order_by(TenantGitHubRepo.scope_agent_id.is_(None))
        .limit(1)
        .lateral("chosen_repo")
    )
    repo = aliased(TenantGitHubRepo, chosen)
    rows = await session.execute(
        select(AgentGitHubGrant, repo)
        .join(chosen, true())
        .join(GitHubAppInstallation, GitHubAppInstallation.installation_id == repo.installation_id)
        .where(
            AgentGitHubGrant.tenant_id == tenant_id,
            AgentGitHubGrant.agent_id == agent_id,
            AgentGitHubGrant.app_visible.is_(True),
            AgentGitHubGrant.is_working_repo.is_(True) if working_only else true(),
            repo.status == "active",
            text(
                installation_covers_repo_sql(
                    "chosen_repo.repo_full_name", "github_app_installations"
                )
            ),
        )
        .order_by(AgentGitHubGrant.repo_id)
        .limit(1 if working_only else None)
    )
    return [
        (AgentGrant.model_validate(grant), AuthorizedRepo.model_validate(authorized))
        for grant, authorized in rows
    ]


@dataclass(frozen=True)
class AccessStart:
    """Since when an agent has the access it has to a repo, and who gave it then."""

    at: datetime
    by_account_id: uuid.UUID | None


def access_start(grant: AgentGrant, repo: AuthorizedRepo) -> AccessStart:
    """The later of the grant and the connection it uses: each can have been what was missing.

    So an admin who confirms the same connection again counts as one who gives access now. One
    whose account is erased does not hide the other's date."""
    starts = (
        AccessStart(grant.granted_at, grant.granted_by_account_id),
        AccessStart(repo.authorized_at, repo.authorized_by_account_id),
    )
    known = [start for start in starts if start.by_account_id is not None]
    return max(known or starts, key=lambda start: start.at)


async def granted_repositories(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    ability: Literal["read", "write"],
    mode: Literal["off", "shadow", "on"],
    granted_since: datetime | None = None,
) -> dict[str, AccessStart]:
    """The repos where this agent has `ability` now, by lower-case name, each with its start.

    Each level comes from the connection this agent uses (its own, else the server-wide one)
    and the grant's ceiling. No person's own access is looked up. With `mode` "on" the answer
    is for a person with write access everywhere: a read-only repo gives way when the agent
    has several installations, and the limits on installations and credentials are left to the
    person's own turn, because a person who can use fewer repos stays within them.
    """
    rows = await agent_repository_inventory(session, tenant_id=tenant_id, agent_id=agent_id)
    accepted: AdmissibleGrantRows
    refused: tuple[str, ...] = ()
    if mode == "on":
        multi = len({repo.installation_id for _, repo in rows}) > 1
        accepted = tuple(
            (grant, repo, level)
            for grant, repo in rows
            if (
                level := person_level(
                    repo.max_access, grant.ceiling_access, "write", False, multi, "on"
                )
            )
            != "none"
        )
    else:
        accepted, refused = admissible_grant_rows(
            tuple((grant, repo, _grant_profile(grant, repo)) for grant, repo in rows)
        )
    granted: dict[str, AccessStart] = {}
    for grant, repo, level in rows_given_a_token(accepted, refused):
        if ability == "write" and level != "write":
            continue
        start = access_start(grant, repo)
        if granted_since is not None and start.at < granted_since:
            continue
        # Two repos can share a name: access that names its approver goes first.
        name = repo.repo_full_name.casefold()
        if name not in granted or start.by_account_id is not None:
            granted[name] = start
    return granted


async def request_repositories(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    asker: Asker,
    working_only: bool = False,
    evaluate: Literal["live", "on"] = "live",
) -> RequestReach:
    """Read the request's repository levels from grants and held GitHub answers."""
    rows = await agent_repository_inventory(session, tenant_id=tenant_id, agent_id=agent_id)
    mode = await github_person_mode(session, tenant_id, agent_id)
    if mode == "off" and evaluate == "live":
        return RequestReach(
            tuple(
                (grant, repo, _grant_profile(grant, repo))
                for grant, repo in rows
                if not working_only or grant.is_working_repo
            ),
            mode,
            "known",
            True,
            None,
            None,
            0,
        )
    identity = None
    if isinstance(asker, uuid.UUID):
        identity = await resolve_identity(session, account_id=asker)
    active = identity is not None and identity.status == "active"
    accounts = (
        {asker: identity.github_user_id}
        if active and identity is not None and isinstance(asker, uuid.UUID)
        else {}
    )
    answers, facts = await load_person_access(
        session,
        tenant_id=tenant_id,
        accounts=accounts,
        repo_ids={repo.repo_id for _, repo in rows},
    )
    now = datetime.now(UTC)
    multi = len({repo.installation_id for _, repo in rows}) > 1
    settled = True
    missing_answer = False
    withheld = 0
    on_rows: list[tuple[AgentGrant, AuthorizedRepo, PermissionProfile]] = []
    undecided: list[tuple[AgentGrant, AuthorizedRepo, PermissionProfile]] = []
    for grant, repo in rows:
        fact = facts.get(repo.repo_id)
        fact_fresh = fresh_held_answer(fact, now=now)
        if not fact_fresh:
            settled = False
        public = fact_fresh and fact is not None and is_public(fact.visibility)
        answer = answers.get((asker, repo.repo_id)) if isinstance(asker, uuid.UUID) else None
        answer_fresh = fresh_held_answer(answer, now=now)
        if active and not answer_fresh:
            settled = False
            missing_answer = True
        person: Access = answer.level if active and answer_fresh and answer is not None else "none"
        level = person_level(repo.max_access, grant.ceiling_access, person, public, multi, "on")
        most = person_level(
            repo.max_access,
            grant.ceiling_access,
            "write" if active and not answer_fresh else person,
            public or not fact_fresh,
            multi,
            "on",
        )
        if most != level and most != "none" and (not working_only or grant.is_working_repo):
            undecided.append((grant, repo, most))
        if level == "none":
            withheld += 1
        if level in ("read", "write") and (not working_only or grant.is_working_repo):
            on_rows.append((grant, repo, level))
    state: Literal["known", "no_tie", "broken_sign_in", "waiting"] = "known"
    if identity is None:
        state = "no_tie"
    elif identity.status == "broken":
        state = "broken_sign_in"
    elif missing_answer:
        state = "waiting"
    current: tuple[tuple[AgentGrant, AuthorizedRepo, PermissionProfile], ...] = tuple(
        (grant, repo, _grant_profile(grant, repo))
        for grant, repo in rows
        if not working_only or grant.is_working_repo
    )
    on: tuple[tuple[AgentGrant, AuthorizedRepo, PermissionProfile], ...] = tuple(on_rows)
    return RequestReach(
        on if mode == "on" or evaluate == "on" else current,
        mode,
        state,
        settled,
        None,
        identity,
        withheld,
        on if mode == "shadow" else None,
        tuple(undecided),
    )


async def active_grant_for_repo(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, repo_name: str
) -> AuthorizedRepo | None:
    """Return an agent's usable App grant for one repository."""
    for _, repo in await agent_repository_inventory(
        session, tenant_id=tenant_id, agent_id=agent_id
    ):
        if repo.repo_full_name.casefold() == repo_name.casefold():
            return repo
    return None


class AgentRepo(BaseModel):
    """One repo an agent has, with the confirmation it rests on."""

    model_config = ConfigDict(frozen=True)
    repo_id: int
    full_name: str
    # "agent": connected for this agent only. "shared": a server-wide repo.
    scope: Literal["agent", "shared"]
    max_access: Literal["read", "write"]
    baseline_access: Literal["none", "read", "write"]
    ceiling_access: Literal["read", "write"]
    status: Literal["active", "suspended", "revoked"]
    added_by_account_id: uuid.UUID | None
    added_at: datetime
    granted_by_account_id: uuid.UUID | None
    granted_at: datetime
    is_working_repo: bool = False
    grant_version: int = 0
    authorization_version: int = 0
    # The App installation the repo's authorization rests on; the per-agent
    # account limit counts these, not owner names (an owner can be renamed).
    installation_id: int | None = None


async def list_agent_repos(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[AgentRepo]:
    """The agent's granted repos, each read from the row it may use."""
    grants = await agent_repository_inventory(
        session, tenant_id=tenant_id, agent_id=agent_id, raw_grants=True
    )
    if not grants:
        return []
    authorized = await list_authorized_repos(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        repo_ids={grant.repo_id for grant in grants},
    )
    by_id = {row.repo_id: row for row in authorized}
    result: list[AgentRepo] = []
    for grant in grants:
        row = by_id.get(grant.repo_id)
        if row is None:
            continue
        result.append(
            AgentRepo(
                repo_id=row.repo_id,
                full_name=row.repo_full_name,
                scope="shared" if row.scope_agent_id is None else "agent",
                max_access=row.max_access,
                baseline_access=grant.baseline_access,
                ceiling_access=grant.ceiling_access,
                status=row.status,
                added_by_account_id=row.authorized_by_account_id,
                added_at=row.authorized_at,
                granted_by_account_id=grant.granted_by_account_id,
                granted_at=grant.granted_at,
                is_working_repo=grant.is_working_repo,
                grant_version=grant.version,
                authorization_version=row.version,
                installation_id=row.installation_id,
            )
        )
    return sorted(result, key=lambda repo: repo.full_name.casefold())


async def repo_id_for_agent_removal(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, repo_name: str
) -> int | None:
    """Find a repo on this agent's grant or pending draft, including a revoked draft."""
    for repo in await list_agent_repos(session, tenant_id=tenant_id, agent_id=agent_id):
        if repo.full_name.casefold() == repo_name.casefold():
            return repo.repo_id
    drafts = await session.scalars(
        select(AgentGitHubGrantDraft).where(
            AgentGitHubGrantDraft.tenant_id == tenant_id,
            AgentGitHubGrantDraft.agent_id == agent_id,
        )
    )
    for draft in drafts:
        repo = await repo_for_agent(
            session, tenant_id=tenant_id, repo_id=draft.repo_id, agent_id=agent_id
        )
        if repo is not None and repo.repo_full_name.casefold() == repo_name.casefold():
            return draft.repo_id
    return None


async def set_working_repo(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    repo_name: str | None,
    account_id: uuid.UUID,
    agent_name: str | None = None,
) -> str | None:
    """Select one live grant as the filesystem repo, or clear the selection.

    The caller verifies that the account manages this agent. The per-agent
    grant lock serializes this selection with grant admission.
    """
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    assert_tenant_grants_locked(session, tenant_id=tenant_id)
    await lock_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id)
    rows = list(
        await session.scalars(
            select(AgentGitHubGrant)
            .where(
                AgentGitHubGrant.tenant_id == tenant_id,
                AgentGitHubGrant.agent_id == agent_id,
                AgentGitHubGrant.app_visible.is_(True),
            )
            .order_by(AgentGitHubGrant.repo_id)
            .with_for_update()
        )
    )
    selected: AgentGitHubGrant | None = None
    selected_name: str | None = None
    repo_ids_by_installation: dict[int, set[int]] = {}
    any_read_only = False
    if repo_name is not None:
        for grant in rows:
            repo = await repo_for_agent(
                session, tenant_id=tenant_id, repo_id=grant.repo_id, agent_id=agent_id
            )
            if repo is None:
                continue
            repo_ids_by_installation.setdefault(repo.installation_id, set()).add(grant.repo_id)
            any_read_only |= grant.ceiling_access != "write" or repo.max_access != "write"
            if repo.status != "active":
                continue
            installation = await session.get(GitHubAppInstallation, repo.installation_id)
            if not installation_covers_repo(installation, repo.repo_full_name):
                continue
            if repo.repo_full_name.casefold() == repo_name.casefold():
                selected, selected_name = grant, repo.repo_full_name
        if selected is None:
            raise ValueError("That repo is not on this agent's list. Offer Connect GitHub.")
        require_projected_grant_budget(
            repo_ids_by_installation,
            any_read_only=any_read_only,
            has_working_repo=True,
            agent_name=agent_name or str(agent_id),
        )
    changed_ids: list[int] = []
    for grant in rows:
        wanted = grant is selected
        if grant.is_working_repo != wanted:
            grant.is_working_repo = wanted
            grant.version += 1
            changed_ids.append(grant.repo_id)
    await session.flush()
    if changed_ids:
        await append_event(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            platform=None,
            platform_user_id=None,
            tool_name="set_working_repo",
            operation="github_grant",
            outcome="allowed",
            reason="working repo selected" if selected else "working repo cleared",
            github_repo_ids=changed_ids,
        )
    return selected_name


async def remove_agent_repo(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    repo_id: int,
    account_id: uuid.UUID | None,
) -> bool:
    """Take a repo away from one agent now. The caller checks they manage the agent.

    Removes the grant and any pending draft. A repo connected for this agent
    only is disconnected too, since no other agent may use it; adding it back
    needs a new Connect. A server-wide repo stays connected for other agents.
    """
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    assert_tenant_grants_locked(session, tenant_id=tenant_id)
    await lock_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id)
    removed = await remove_grant(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        repo_id=repo_id,
        changed_by_account_id=account_id,
    )
    draft = await session.get(AgentGitHubGrantDraft, (tenant_id, agent_id, repo_id))
    if draft is not None:
        await session.delete(draft)
        removed = True
    own_query = select(TenantGitHubRepo).where(
        TenantGitHubRepo.tenant_id == tenant_id,
        TenantGitHubRepo.repo_id == repo_id,
        TenantGitHubRepo.scope_agent_id == agent_id,
        TenantGitHubRepo.status == "active",
    )
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        repository_ids=frozenset((repo_id,)),
        repository_query=own_query,
    )
    own = locked.repositories[0] if locked.repositories else None
    if own is not None:
        own.status = "revoked"
        own.status_reason = "removed from the agent in Daimon"
        own.version += 1
        removed = True
        await append_event(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            platform=None,
            platform_user_id=None,
            tool_name="github_grants",
            operation="github_connect",
            outcome="allowed",
            reason="agent repo disconnected",
            github_repo_ids=[repo_id],
        )
    await session.flush()
    return removed


_ACCESS_RANK = {"none": 0, "read": 1, "write": 2}

SERVER_WIDE_GRANT_MESSAGE = "Only an admin can add a repo connected for everyone here."


async def require_may_grant(
    session: AsyncSession, *, repo: TenantGitHubRepo, account_id: uuid.UUID | None
) -> None:
    """A server-wide repo is a server admin's to grant; an agent's own repo, its manager's.

    `account_id=None` is the operator CLI. Whether the account manages the
    agent at all is the caller's check.
    """
    if repo.scope_agent_id is not None or account_id is None:
        return
    account = await session.get(Account, account_id)
    if account is None or account.role != "admin":
        raise ValueError(SERVER_WIDE_GRANT_MESSAGE)


async def stage_grant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    repo_id: int,
    baseline_access: Literal["none", "read", "write"],
    ceiling_access: Literal["read", "write"],
    granted_by_account_id: uuid.UUID | None,
    mount_path: str | None = None,
    is_working_repo: bool = False,
    agent_name: str | None = None,
    repo_lock_held: bool = False,
) -> AgentGrant:
    """Stage or update a grant. The caller owns the transaction and authorizes the actor."""
    if _ACCESS_RANK[baseline_access] > _ACCESS_RANK[ceiling_access]:
        raise ValueError("baseline access exceeds ceiling access")
    if mount_path is not None and (
        not mount_path.startswith("/workspace/") or ".." in mount_path.split("/")
    ):
        raise ValueError("mount path must be inside /workspace")
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    assert_tenant_grants_locked(session, tenant_id=tenant_id)
    if not repo_lock_held:
        await acquire_github_locks(
            session, tenant_id=tenant_id, repository_ids=frozenset((repo_id,))
        )
    await lock_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id)
    authorized = await repo_for_agent(
        session, tenant_id=tenant_id, repo_id=repo_id, agent_id=agent_id, for_update=True
    )
    if authorized is None or authorized.status != "active":
        raise ValueError("repository is not actively authorized for this workspace")
    await require_may_grant(session, repo=authorized, account_id=granted_by_account_id)
    installation = await session.get(GitHubAppInstallation, authorized.installation_id)
    if not installation_covers_repo(installation, authorized.repo_full_name):
        raise ValueError("GitHub App installation is not active")
    held = with_held_repo(
        await held_repos(session, tenant_id=tenant_id, agent_id=agent_id),
        repo_id,
        HeldRepo(
            authorized.installation_id,
            writes=ceiling_access == "write" and authorized.max_access == "write",
            working=is_working_repo,
        ),
    )
    require_held_repos_fit(held, agent_name=agent_name or str(agent_id))
    if is_working_repo:
        working = await session.scalars(
            select(AgentGitHubGrant)
            .where(
                AgentGitHubGrant.tenant_id == tenant_id,
                AgentGitHubGrant.agent_id == agent_id,
                AgentGitHubGrant.app_visible.is_(True),
                AgentGitHubGrant.is_working_repo.is_(True),
                AgentGitHubGrant.repo_id != repo_id,
            )
            .with_for_update()
        )
        for previous in working:
            previous.is_working_repo = False
            previous.version += 1
    # Granting a repo again is a decision too: an agent that follows its org may have it.
    await session.execute(
        delete(AgentGitHubGrantRemoval).where(
            AgentGitHubGrantRemoval.tenant_id == tenant_id,
            AgentGitHubGrantRemoval.agent_id == agent_id,
            AgentGitHubGrantRemoval.repo_id == repo_id,
        )
    )
    row = await session.get(AgentGitHubGrant, (tenant_id, agent_id, repo_id), with_for_update=True)
    if row is None:
        row = AgentGitHubGrant(
            tenant_id=tenant_id,
            agent_id=agent_id,
            repo_id=repo_id,
            version=1,
            granted_at=datetime.now().astimezone(),
        )
        session.add(row)
    elif (
        row.app_visible
        and row.baseline_access == baseline_access
        and row.ceiling_access == ceiling_access
        and row.mount_path == mount_path
        and row.is_working_repo == is_working_repo
    ):
        return AgentGrant.model_validate(row)
    else:
        if not row.app_visible or _ACCESS_RANK[ceiling_access] > _ACCESS_RANK[row.ceiling_access]:
            row.granted_at = datetime.now().astimezone()  # more than it had is granted now
        row.version += 1
    row.baseline_access = baseline_access
    row.ceiling_access = ceiling_access
    row.app_visible = True
    row.mount_path = mount_path
    row.is_working_repo = is_working_repo
    row.granted_by_account_id = granted_by_account_id
    await session.flush()
    await append_event(
        session,
        tenant_id=tenant_id,
        account_id=granted_by_account_id,
        agent_id=agent_id,
        platform=None,
        platform_user_id=None,
        tool_name="github_grants",
        operation="github_grant",
        outcome="allowed",
        reason="grant updated",
        github_repo_ids=[repo_id],
    )
    return AgentGrant.model_validate(row)


async def remove_grant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    repo_id: int,
    changed_by_account_id: uuid.UUID | None = None,
) -> bool:
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="key_share", grants=True)
    assert_tenant_grants_locked(session, tenant_id=tenant_id)
    await lock_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id)
    row = await session.get(AgentGitHubGrant, (tenant_id, agent_id, repo_id), with_for_update=True)
    if row is None or not row.app_visible:
        return False
    await session.delete(row)
    # Kept, so an agent that follows its org is not handed the repo back.
    await session.execute(
        pg_insert(AgentGitHubGrantRemoval)
        .values(tenant_id=tenant_id, agent_id=agent_id, repo_id=repo_id)
        .on_conflict_do_nothing()
    )
    await session.flush()
    await append_event(
        session,
        tenant_id=tenant_id,
        account_id=changed_by_account_id,
        agent_id=agent_id,
        platform=None,
        platform_user_id=None,
        tool_name="github_grants",
        operation="github_grant",
        outcome="allowed",
        reason="grant removed",
        github_repo_ids=[repo_id],
    )
    return True
