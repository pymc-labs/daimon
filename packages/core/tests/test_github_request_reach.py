"""A request reads held GitHub access for its own asker."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from daimon.core._models import (
    AccountGitHubLink,
    AgentGitHubGrant,
    GitHubAccountAccess,
    GitHubRepoFacts,
    GitHubUserLink,
    TenantGitHubRepo,
)
from daimon.core.features.staged import github_person_mode, personal_link_enabled
from daimon.core.github_panel import load_request_grants_panel
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access import NoPerson, RequestReach, request_repositories
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_person_identity import pair
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def _repos(db: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID) -> None:
    await upsert(
        db,
        installation_id=71,
        account_login="sample",
        repo_full_names=["sample/write", "sample/read", "sample/public"],
    )
    for repo_id, name, cap in (
        (101, "sample/write", "write"),
        (102, "sample/read", "read"),
        (103, "sample/public", "write"),
    ):
        await make_tenant_github_repo(
            db, tenant_id=tenant_id, repo_id=repo_id, full_name=name, installation_id=71
        )
        repository = await db.scalar(
            select(TenantGitHubRepo).where(
                TenantGitHubRepo.tenant_id == tenant_id, TenantGitHubRepo.repo_id == repo_id
            )
        )
        assert repository is not None
        repository.max_access = cap
        db.add(
            AgentGitHubGrant(
                tenant_id=tenant_id,
                agent_id=agent_id,
                repo_id=repo_id,
                baseline_access="none",
                ceiling_access="write",
                is_working_repo=False,
            )
        )
    await db.flush()


def _levels(reach: RequestReach) -> dict[int, str]:
    return {repo.repo_id: level for _, repo, level in reach.rows}


async def test_personal_link_button_follows_agent_switch(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    assert not await personal_link_enabled(db_session, tenant_id=tenant.id)
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id="agent-example"),
        key="github_user_access",
        value="shadow",
        set_by=None,
        surface="cli",
    )
    assert await personal_link_enabled(db_session, tenant_id=tenant.id)
    workspace = await make_tenant(db_session)
    await set_feature_value(
        db_session,
        tenant_id=workspace.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    assert await personal_link_enabled(db_session, tenant_id=workspace.id)


async def test_switch_off_keeps_grant_levels_without_person_answers(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    agent = uuid.uuid4()
    await _repos(db_session, tenant.id, agent)
    reach = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=NoPerson.NO_ACCOUNT
    )
    assert reach.mode == "off"
    assert reach.settled
    assert _levels(reach) == {101: "write", 102: "read", 103: "write"}
    panel = await load_request_grants_panel(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=NoPerson.NO_ACCOUNT
    )
    read_choice = next(repo for repo in panel.repos if repo.repo_id == 102)
    assert read_choice.max_access == "read" and read_choice.ceiling == "write"


async def test_on_uses_asking_account_and_public_visibility(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent = uuid.uuid4()
    await _repos(db_session, tenant.id, agent)
    await pair(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform=None,
        platform_user_id=None,
        github_user_id=42,
        login="requester",
        made_by=account.id,
    )
    now = datetime.now(UTC)
    for repo_id, visibility in ((101, "private"), (102, "private"), (103, "public")):
        db_session.add(
            GitHubRepoFacts(
                tenant_id=tenant.id,
                repo_id=repo_id,
                visibility=visibility,
                checked_at=now,
                fresh_until=now + timedelta(minutes=75),
            )
        )
    for repo_id, level in ((101, "write"), (102, "read"), (103, "none")):
        db_session.add(
            GitHubAccountAccess(
                tenant_id=tenant.id,
                account_id=account.id,
                repo_id=repo_id,
                github_user_id=42,
                login="requester",
                level=level,
                checked_at=now,
                fresh_until=now + timedelta(minutes=75),
            )
        )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    reach = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert reach.mode == "on" and reach.state == "known" and reach.settled
    assert _levels(reach) == {101: "write", 102: "read", 103: "read"}
    panel = await load_request_grants_panel(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert {repo.repo_id: repo.max_access for repo in panel.repos} == {
        101: "write",
        102: "read",
        103: "read",
    }
    read_answer = await db_session.get(GitHubAccountAccess, (tenant.id, account.id, 102))
    assert read_answer is not None
    read_answer.level = "none"
    denied = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert denied.settled and denied.state == "known"
    assert denied.withheld == 1 and _levels(denied) == {101: "write", 103: "read"}
    read_answer.level = "read"
    nobody = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=NoPerson.NO_ACCOUNT
    )
    assert nobody.state == "no_tie"
    assert _levels(nobody) == {103: "read"}

    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="shadow",
        set_by=None,
        surface="cli",
    )
    preview = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert _levels(preview) == {101: "write", 102: "read", 103: "write"}
    assert {repo.repo_id: level for _, repo, level in preview.would or ()} == {
        101: "write",
        102: "read",
        103: "read",
    }
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="off",
        set_by=None,
        surface="cli",
    )
    evaluated = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id, evaluate="on"
    )
    assert evaluated.mode == "off"
    assert _levels(evaluated) == {101: "write", 102: "read", 103: "read"}

    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    answer = await db_session.get(GitHubAccountAccess, (tenant.id, account.id, 101))
    assert answer is not None
    answer.fresh_until = now - timedelta(seconds=1)
    lapsed = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert lapsed.state == "waiting" and not lapsed.settled
    assert _levels(lapsed) == {102: "read", 103: "read"}
    answer.fresh_until = now + timedelta(minutes=75)
    answer.github_user_id = 43
    wrong_number = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert wrong_number.state == "waiting"
    assert _levels(wrong_number) == {102: "read", 103: "read"}
    answer.github_user_id = 42
    answer.checked_at = now - timedelta(minutes=76)
    answer.fresh_until = now + timedelta(minutes=10)
    old_answer = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert old_answer.state == "waiting" and not old_answer.settled
    assert _levels(old_answer) == {102: "read", 103: "read"}
    fact = await db_session.get(GitHubRepoFacts, (tenant.id, 103))
    assert fact is not None
    fact.checked_at = now - timedelta(minutes=76)
    old_visibility = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=NoPerson.NO_ACCOUNT
    )
    assert not old_visibility.settled and _levels(old_visibility) == {}


async def test_agent_off_stays_off_under_workspace_on(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    agent_name = "agent_example"
    agent = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_name)
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    assert await github_person_mode(db_session, tenant.id, uuid.uuid4()) == "on"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id=agent_name),
        key="github_user_access",
        value="off",
        set_by=None,
        surface="cli",
    )
    assert await github_person_mode(db_session, tenant.id, agent) == "off"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="off",
        set_by=None,
        surface="cli",
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id=agent_name),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    assert await github_person_mode(db_session, tenant.id, agent) == "off"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        locked=True,
        set_by=None,
        surface="cli",
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id=agent_name),
        key="github_user_access",
        value="off",
        set_by=None,
        surface="cli",
    )
    assert await github_person_mode(db_session, tenant.id, agent) == "on"
    other_tenant = await make_tenant(db_session)
    other_agent_name = "agent_other"
    other_agent = derive_agent_uuid(tenant_id=other_tenant.id, ma_agent_id=other_agent_name)
    await set_feature_value(
        db_session,
        tenant_id=other_tenant.id,
        target=FeatureTarget("agent", agent_id=other_agent_name),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    assert await github_person_mode(db_session, other_tenant.id, other_agent) == "on"


async def test_two_installations_keep_writes_and_drop_reads(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent = uuid.uuid4()
    await _repos(db_session, tenant.id, agent)
    await upsert(
        db_session, installation_id=72, account_login="other", repo_full_names=["other/write"]
    )
    await make_tenant_github_repo(
        db_session, tenant_id=tenant.id, repo_id=104, full_name="other/write", installation_id=72
    )
    db_session.add(
        AgentGitHubGrant(
            tenant_id=tenant.id,
            agent_id=agent,
            repo_id=104,
            baseline_access="none",
            ceiling_access="write",
            is_working_repo=False,
        )
    )
    await pair(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform=None,
        platform_user_id=None,
        github_user_id=42,
        login="requester",
        made_by=account.id,
    )
    now = datetime.now(UTC)
    for repo_id, visibility, level in (
        (101, "private", "write"),
        (102, "private", "read"),
        (103, "public", "none"),
        (104, "private", "write"),
    ):
        db_session.add(
            GitHubRepoFacts(
                tenant_id=tenant.id,
                repo_id=repo_id,
                visibility=visibility,
                checked_at=now,
                fresh_until=now + timedelta(minutes=75),
            )
        )
        db_session.add(
            GitHubAccountAccess(
                tenant_id=tenant.id,
                account_id=account.id,
                repo_id=repo_id,
                github_user_id=42,
                login="requester",
                level=level,
                checked_at=now,
                fresh_until=now + timedelta(minutes=75),
            )
        )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    person = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert _levels(person) == {101: "write", 104: "write"}
    working_grant = await db_session.get(AgentGitHubGrant, (tenant.id, agent, 102))
    assert working_grant is not None
    working_grant.is_working_repo = True
    working = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id, working_only=True
    )
    assert _levels(working) == {}, "working-only reads still see the second installation"
    nobody = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=NoPerson.NO_ACCOUNT
    )
    assert _levels(nobody) == {}


async def test_broken_sign_in_gets_public_repositories_only(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent = uuid.uuid4()
    await _repos(db_session, tenant.id, agent)
    now = datetime.now(UTC)
    db_session.add(
        GitHubUserLink(
            github_user_id=42,
            login="requester",
            encrypted_access_token=b"encrypted",
            access_expires_at=now + timedelta(hours=1),
            status="broken",
        )
    )
    await db_session.flush()
    db_session.add(
        AccountGitHubLink(
            account_id=account.id,
            github_user_id=42,
            platform="discord",
            platform_user_id="requester",
            verified_via="discord_oauth",
        )
    )
    db_session.add(
        GitHubRepoFacts(
            tenant_id=tenant.id,
            repo_id=103,
            visibility="public",
            checked_at=now,
            fresh_until=now + timedelta(minutes=75),
        )
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    reach = await request_repositories(
        db_session, tenant_id=tenant.id, agent_id=agent, asker=account.id
    )
    assert reach.state == "broken_sign_in"
    assert not reach.settled
    assert _levels(reach) == {103: "read"}
