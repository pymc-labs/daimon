"""The integrations views: admin only, scoped to the workspace, and free of credentials."""

from __future__ import annotations

import datetime as dt
import uuid

import pytest
from daimon.core import integration_views as views
from daimon.core._models import (
    Account,
    AgentGitHubGrant,
    GitHubAccessRequest,
    GitHubInstallationReconciliation,
    GitHubPushResync,
    TeamsChannelSubscription,
    TenantGitHubRepo,
)
from daimon.core.authz import Subject
from daimon.core.integration_views import IntegrationsRefused
from daimon.core.stores import github_app_installations
from daimon.core.stores.teams_installations import record_teams_installation
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

NOW = dt.datetime(2026, 9, 1, tzinfo=dt.UTC)
ADMIN = Subject(is_admin=True, platform_user_id="U1")
MEMBER = Subject(is_admin=False, platform_user_id="U2")


async def _github(db: AsyncSession, tenant_id: uuid.UUID) -> tuple[uuid.UUID, uuid.UUID]:
    """One shared repo and one agent's own, a working repo, failed syncs and a request."""
    admin, asker, agent, other = (uuid.uuid4() for _ in range(4))
    db.add_all(
        [
            Account(id=admin, tenant_id=tenant_id, role="admin"),
            Account(id=asker, tenant_id=tenant_id),
        ]
    )
    await db.flush()
    await github_app_installations.upsert(
        db, installation_id=9, account_login="team-a", repo_full_names=["team-a/app", "team-a/docs"]
    )
    for repo_id, name, scope in ((1, "team-a/app", None), (2, "team-a/docs", agent)):
        db.add(
            TenantGitHubRepo(
                tenant_id=tenant_id,
                repo_id=repo_id,
                scope_agent_id=scope,
                owner_id=5,
                installation_id=9,
                repo_full_name=name,
                max_access="write",
                authorized_by_github_user_id=17,
                authorized_by_account_id=admin,
            )
        )
    await db.flush()
    db.add_all(
        [
            AgentGitHubGrant(
                tenant_id=tenant_id,
                agent_id=agent,
                repo_id=repo_id,
                baseline_access="read",
                ceiling_access="write",
                is_working_repo=repo_id == 2,
            )
            for repo_id in (1, 2)
        ]
    )
    db.add(
        GitHubPushResync(
            repo_full_name="team-a/app",
            ref="refs/heads/main",
            delivery_id="d1",
            attempts=3,
            last_error="2 binding sync(s) failed",
        )
    )
    db.add(
        GitHubPushResync(
            repo_full_name="elsewhere/repo", ref="refs/heads/main", delivery_id="d2", last_error="x"
        )
    )
    db.add(GitHubInstallationReconciliation(installation_id=9, last_error="HTTPError: secret"))
    db.add(
        GitHubAccessRequest(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            requester_account_id=asker,
            requester_platform_user_id="U9",
            platform="discord",
            parent_channel_id="c",
            thread_id="t",
            agent_id=other,
            ma_agent_id="ag_other",
            agent_name="Other",
            repo_names=["team-a/docs"],
            expires_at=NOW + dt.timedelta(days=1),
        )
    )
    db.add(
        GitHubAccessRequest(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            requester_account_id=asker,
            requester_platform_user_id="U9",
            platform="discord",
            parent_channel_id="c",
            thread_id="personal",
            agent_id=agent,
            ma_agent_id="ag_agent",
            agent_name="Helper",
            repo_names=["team-a/app"],
            waits_for="person",
            expires_at=NOW + dt.timedelta(days=1),
        )
    )
    await db.flush()
    return agent, other


async def test_github_overview_lists_repos_per_agent_requests_and_failed_syncs(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    agent, other = await _github(db_session, tenant.id)

    overview = await views.load_github_overview(
        db_session, tenant_id=tenant.id, subject=ADMIN, agent_ids=[agent, other], now=NOW
    )

    (installation,) = overview.installations
    assert (installation.account_login, installation.repos) == ("team-a", 2)
    by_agent = {a.agent_id: a.repos for a in overview.agents}
    assert [(r.full_name, r.scope, r.working) for r in by_agent[agent]] == [
        ("team-a/app", "shared", False),
        ("team-a/docs", "agent", True),
    ]
    assert by_agent[other] == ()
    assert [r.agent_id for r in overview.requests] == [other]
    assert sorted((t.kind, t.subject) for t in overview.trouble) == [
        ("installation", "team-a"),
        ("push", "team-a/app main"),
    ], "another workspace's repo sync is not listed"


async def test_a_member_or_an_agent_key_is_refused_every_view(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    keyed = Subject(is_admin=True, platform_user_id="U1", via_agent_key=True)
    for subject in (MEMBER, keyed):
        with pytest.raises(IntegrationsRefused):
            await views.load_github_overview(
                db_session, tenant_id=tenant.id, subject=subject, agent_ids=[], now=NOW
            )
        with pytest.raises(IntegrationsRefused):
            await views.load_workspace_install(
                db_session, tenant_id=tenant.id, subject=subject, workspace_name="Acme", now=NOW
            )


async def test_the_chat_install_reads_the_tenant(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    install = await views.load_workspace_install(
        db_session, tenant_id=tenant.id, subject=ADMIN, workspace_name="Acme", now=NOW
    )
    assert install is not None
    assert (install.platform, install.name, install.status) == ("discord", "Acme", "connected")
    assert install.problem is False


async def test_a_team_without_a_name_takes_the_one_its_channels_reported(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="teams")
    for team_id, name in (("t1", None), ("t2", "Sales")):
        await record_teams_installation(
            db_session, tenant_id=tenant.id, team_id=team_id, group_id=f"g-{team_id}", name=name
        )
    db_session.add(
        TeamsChannelSubscription(
            tenant_id=tenant.id,
            channel_id="c1",
            team_id="t1",
            group_id="g-t1",
            channel_type="private",
            team_name="Platform",
            subscription_id="s1",
            client_state_sha256=b"x",
            expires_at=NOW,
        )
    )
    await db_session.flush()
    install = await views.load_workspace_install(
        db_session, tenant_id=tenant.id, subject=ADMIN, workspace_name="Acme", now=NOW
    )
    assert install is not None
    assert {t.id: t.name for t in install.teams} == {"t1": "Platform", "t2": "Sales"}
