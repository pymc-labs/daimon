"""How a workspace's integrations stand, for the admin pages: the chat install and GitHub.

Server admins only (`authorize(MANAGE_INTEGRATIONS)`). Every view here is read only and
carries no credential: a token, a refresh token and an encrypted column are never read,
only whether one exists and, for a sign-in, when it lapses.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Action, Subject, authorize
from daimon.core.errors import UserFacingError
from daimon.core.features.staged import github_view_mode
from daimon.core.github_person_decisions import GitHubViewDecision, decide_view
from daimon.core.stores import github_access_requests as requests_store
from daimon.core.stores import integration_reads as reads
from daimon.core.stores import slack_bot_tokens as slack_store
from daimon.core.stores import teams_channel_subscriptions as subscriptions_store
from daimon.core.stores import teams_installations as teams_store
from daimon.core.stores import tenants as tenants_store
from daimon.core.stores.github_access_requests import AccessRequest
from daimon.core.stores.integration_reads import (
    GrantedRepoRow,
    InstallationUseRow,
    SyncTroubleRow,
)
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "AgentRepos",
    "GithubOverview",
    "IntegrationsRefused",
    "InstallStatus",
    "TeamInstall",
    "WorkspaceInstall",
    "load_github_overview",
    "github_view_for",
    "load_workspace_install",
]

_OPEN: Final = TenantAccessPolicy()


class IntegrationsRefused(UserFacingError):
    """The caller may not see or change integrations."""


def require_admin(subject: Subject) -> None:
    if not authorize(_OPEN, subject=subject, action=Action.MANAGE_INTEGRATIONS):
        raise IntegrationsRefused("Ask an admin or an owner.")


async def github_view_for(
    session: AsyncSession, *, tenant_id: uuid.UUID, subject: Subject
) -> GitHubViewDecision:
    """Authorize the web GitHub overview before any inventory is loaded."""
    mode = await github_view_mode(session, tenant_id=tenant_id)
    decision = decide_view(
        mode=mode,
        role="platform_admin" if subject.is_admin or subject.operator else "member",
    )
    if not decision.show_admin_inventory:
        raise IntegrationsRefused("Ask an admin or an owner.")
    require_admin(subject)
    return decision


@dataclass(frozen=True)
class TeamInstall:
    id: str
    name: str | None


InstallStatus = Literal["connected", "pending", "failed", "archived", "disconnected"]


@dataclass(frozen=True)
class WorkspaceInstall:
    """The chat workspace this one lives in, and whether Daimon is still installed there."""

    platform: str
    name: str
    status: InstallStatus
    problem: bool
    teams: tuple[TeamInstall, ...] = ()


async def load_workspace_install(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    subject: Subject,
    workspace_name: str,
    now: dt.datetime,
) -> WorkspaceInstall | None:
    """None when the workspace has no chat install (a web or CLI one)."""
    require_admin(subject)
    tenant = await tenants_store.get_tenant(session, tenant_id)
    if tenant is None or tenant.platform not in ("discord", "slack", "teams"):
        return None
    status: InstallStatus = "connected"
    if tenant.archived_at is not None:
        status = "archived"
    elif tenant.provision_status in ("pending", "failed"):
        status = "pending" if tenant.provision_status == "pending" else "failed"
    teams: tuple[TeamInstall, ...] = ()
    if tenant.platform == "slack":
        token = await slack_store.get_slack_bot_token(session, team_id=tenant.external_id)
        lapsed = (
            token is not None
            and token.expires_at is not None
            and token.expires_at <= now
            and token.refresh_token is None
        )
        if token is None or lapsed:
            status = "disconnected"
    elif tenant.platform == "teams":
        installed = await teams_store.list_teams_installations(session, tenant_id=tenant_id)
        seen = await subscriptions_store.list_teams_channel_subscriptions(
            session, tenant_id=tenant_id
        )
        #: A team the install never named keeps the name its channels reported.
        sighted = {s.team_id: s.team_name for s in seen if s.team_name}
        teams = tuple(
            TeamInstall(id=t.team_id, name=t.name or sighted.get(t.team_id)) for t in installed
        )
    return WorkspaceInstall(
        platform=tenant.platform,
        name=workspace_name,
        status=status,
        problem=tenant.last_reconcile_error is not None,
        teams=teams,
    )


@dataclass(frozen=True)
class AgentRepos:
    agent_id: uuid.UUID
    repos: tuple[GrantedRepoRow, ...]


@dataclass(frozen=True)
class GithubOverview:
    installations: tuple[InstallationUseRow, ...]
    agents: tuple[AgentRepos, ...]
    requests: tuple[AccessRequest, ...]
    trouble: tuple[SyncTroubleRow, ...]


async def load_github_overview(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    subject: Subject,
    agent_ids: Collection[uuid.UUID],
    now: dt.datetime,
) -> GithubOverview:
    """Installations, each agent's repos, requests waiting on an admin, and failed syncs."""
    await github_view_for(session, tenant_id=tenant_id, subject=subject)
    granted = await reads.list_granted_repos(session, tenant_id=tenant_id)
    by_agent: dict[uuid.UUID, list[GrantedRepoRow]] = {}
    for row in granted:
        by_agent.setdefault(row.agent_id, []).append(row)
    waiting = await requests_store.list_admin_waits(
        session, tenant_id=tenant_id, visible_agent_ids=frozenset(agent_ids), now=now
    )
    return GithubOverview(
        installations=tuple(await reads.installations_in_use(session, tenant_id=tenant_id)),
        agents=tuple(
            AgentRepos(agent_id=agent_id, repos=tuple(by_agent.get(agent_id, ())))
            for agent_id in agent_ids
        ),
        requests=tuple(waiting),
        trouble=tuple(await reads.list_sync_trouble(session, tenant_id=tenant_id)),
    )
