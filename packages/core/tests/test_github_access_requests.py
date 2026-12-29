"""One pending GitHub access request per asker, agent and thread."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.core._models import (
    Account,
    AgentGitHubGrant,
    CredentialRequest,
    GitHubAccessRequest,
    GitHubAccountAccess,
    GitHubConnectInvitation,
    GitHubRepoFacts,
    Tenant,
    TenantGitHubRepo,
)
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.credential_requests import mint_request_token
from daimon.core.github_app_session import effective_repo_state
from daimon.core.github_request_cards import requester_card
from daimon.core.github_request_decisions import ConnectOrigin, approve_with_connect
from daimon.core.github_request_expiry import (
    poll_expired_requests_once,
    retire_expired_forms_once,
)
from daimon.core.stores import github_access, github_app_installations, github_panel_grants
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import CredentialRequestRow, FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    cancel_request,
    claim_due_expiry_group,
    dismiss_delivery,
    get_delivery,
    get_request,
    list_admin_waits,
    list_linked_admin_waits,
    list_person_waits,
    mark_expiry_notice_sent,
    ready_and_continue,
    record_delivery,
    record_reposted_requester_card,
    record_shared_card,
    request_access,
    resume_settled,
    set_status,
    shared_card_mention_allowed,
    tenants_with_open_requests,
)
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    finish_confirmed_requests,
    lock_confirmed_request_repos,
)
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from pydantic import PostgresDsn
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest.mark.asyncio
async def test_personal_request_does_not_use_admin_request_limit(
    db_session: AsyncSession,
) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    for index in range(3):
        request = await request_access(
            db_session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id=str(index),
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
        assert request.waits_for == "person"
    admin = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="admin",
        agent_id=agent_id,
        ma_agent_id="agent",
        agent_name="Helper",
        repo_name="two/repo",
        requested_work="Continue task",
        is_admin=False,
    )
    assert admin.waits_for is None


@pytest.mark.asyncio
async def test_personal_request_reuses_its_row_but_replaces_an_admin_wait(
    db_session: AsyncSession,
) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    details: dict[str, Any] = dict(
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="agent",
        agent_name="Helper",
        repo_name="one/repo",
        requested_work="Continue task",
        required_ability="read",
        is_admin=False,
    )
    admin = await request_access(db_session, **details)
    personal = await request_access(db_session, waits_for="person", **details)
    assert personal.id != admin.id
    former = await get_request(db_session, tenant_id=tenant_id, request_id=admin.id)
    assert former is not None and former.status == "cancelled"
    repeated = await request_access(db_session, waits_for="person", **details)
    assert repeated.id == personal.id


@pytest.mark.asyncio
async def test_default_request_keeps_admin_wait_and_limit(db_session: AsyncSession) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    for index in range(3):
        request = await request_access(
            db_session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id=str(index),
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
        )
        assert request.waits_for is None
    with pytest.raises(ValueError, match="Your admins already have requests"):
        await request_access(
            db_session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="fourth",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
        )


@pytest.mark.asyncio
async def test_scheduler_ignores_admin_requests_when_switch_off(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    await request_access(
        db_session,
        tenant_id=tenant.id,
        requester_account_id=asker.id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=uuid.uuid4(),
        ma_agent_id="agent",
        agent_name="Helper",
        repo_name="one/repo",
        requested_work="Continue task",
        is_admin=False,
    )
    assert tenant.id not in await tenants_with_open_requests(db_session)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_scheduler_never_replays_an_admin_wait_after_a_grant(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str
) -> None:
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        agent_id = uuid.uuid4()
        await github_app_installations.upsert(
            session, installation_id=71, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
        )
        session.add(
            AgentGitHubGrant(
                tenant_id=tenant.id,
                agent_id=agent_id,
                repo_id=101,
                baseline_access="write",
                ceiling_access="write",
                is_working_repo=False,
            )
        )
        if mode != "off":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=mode,
                set_by=None,
                surface="cli",
            )
        await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
        )
    pending, resumed = await resume_settled(committing_sessionmaker, settings, fernet, tenant.id)
    assert pending == [] and resumed == set()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_legacy_admin_wait_continues_after_person_pairs(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str
) -> None:
    settings = Settings.model_validate(
        {"database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d"))}
    )
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        await session.execute(update(Account).where(Account.id == admin.id).values(role="admin"))
        agent_id = uuid.uuid4()
        await github_app_installations.upsert(
            session, installation_id=71, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
        )
        session.add(
            AgentGitHubGrant(
                tenant_id=tenant.id,
                agent_id=agent_id,
                repo_id=101,
                baseline_access="write",
                ceiling_access="write",
                is_working_repo=False,
            )
        )
        if mode == "shadow":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value="shadow",
                set_by=None,
                surface="cli",
            )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
        )
        assert await approve_connection_request(
            session, tenant_id=tenant.id, request_id=request.id, account_id=admin.id
        )
    async with committing_sessionmaker() as session:
        assert [
            row.id
            for row in await list_linked_admin_waits(
                session, tenant_id=tenant.id, account_id=asker.id
            )
        ] == [request.id]
    async with committing_sessionmaker.begin() as session:
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=asker.id,
            platform=None,
            platform_user_id=None,
            github_user_id=42,
            login="requester",
            made_by=asker.id,
        )
    state = await effective_repo_state(
        committing_sessionmaker,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=asker.id,
        config=settings.github_app,
        fernet=fernet,
    )
    assert state.urls == ("https://github.com/sample/repo",)
    pending, resumed = await resume_settled(
        committing_sessionmaker, settings, fernet, tenant.id, asker.id
    )
    assert [row.id for row in pending] == [request.id]
    assert resumed == {request.id}
    async with committing_sessionmaker() as session:
        wake = await get_continuation(session, idempotency_key=request.id)
        assert wake is not None and wake.reason == "github_access_ready"


@pytest.mark.asyncio
async def test_scheduler_ignores_cancelled_and_expired_personal_requests(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    requests = [
        await request_access(
            db_session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id=f"thread-{index}",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
        for index in range(2)
    ]
    await set_status(
        db_session,
        tenant_id=tenant.id,
        request_id=requests[0].id,
        kind="person",
        expected="open",
        status="cancelled",
    )
    await db_session.execute(
        update(GitHubAccessRequest)
        .where(GitHubAccessRequest.id == requests[1].id)
        .values(expires_at=datetime.now(UTC) - timedelta(seconds=1))
    )
    assert tenant.id not in await tenants_with_open_requests(db_session)


@pytest.mark.asyncio
async def test_personal_request_continues_once_when_reach_settles(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    agent_id = uuid.uuid4()
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await github_app_installations.upsert(
            session,
            installation_id=71,
            account_login="sample",
            repo_full_names=["sample/repo"],
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=101, full_name="sample/repo", installation_id=71
        )
        session.add(
            AgentGitHubGrant(
                tenant_id=tenant.id,
                agent_id=agent_id,
                repo_id=101,
                baseline_access="none",
                ceiling_access="write",
                is_working_repo=False,
            )
        )
        session.add(
            GitHubRepoFacts(
                tenant_id=tenant.id,
                repo_id=101,
                visibility="private",
                checked_at=now,
                fresh_until=now + timedelta(minutes=75),
            )
        )
        session.add(
            GitHubAccountAccess(
                tenant_id=tenant.id,
                account_id=account.id,
                repo_id=101,
                github_user_id=42,
                login="requester",
                level="none",
                checked_at=now,
                fresh_until=now - timedelta(seconds=1),
            )
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            required_ability="write",
            is_admin=False,
            waits_for="person",
        )
        admin_request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="admin-thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/other",
            requested_work="Continue task",
            required_ability="write",
            is_admin=False,
        )
    async with committing_sessionmaker() as session:
        waiting_on_admin = await list_admin_waits(
            session, tenant_id=tenant.id, visible_agent_ids=frozenset({agent_id})
        )
    assert [row.id for row in waiting_on_admin] == [admin_request.id]
    async with committing_sessionmaker() as session:
        waiting_on_person = await list_person_waits(
            session, tenant_id=tenant.id, account_id=account.id
        )
    assert [row.id for row in waiting_on_person] == [request.id]
    pending, resumed = await resume_settled(
        committing_sessionmaker, settings, fernet, tenant.id, account.id
    )
    assert {row.id for row in pending} == {request.id}
    assert resumed == set(), "a missing GitHub tie leaves the personal request waiting"
    async with committing_sessionmaker.begin() as session:
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform=None,
            platform_user_id=None,
            github_user_id=42,
            login="requester",
            made_by=account.id,
        )
    pending, resumed = await resume_settled(
        committing_sessionmaker, settings, fernet, tenant.id, account.id
    )
    assert {row.id for row in pending} == {request.id}
    assert resumed == set(), "a linked person still waits for the GitHub answer"
    async with committing_sessionmaker.begin() as session:
        await session.execute(
            update(GitHubAccountAccess)
            .where(
                GitHubAccountAccess.tenant_id == tenant.id,
                GitHubAccountAccess.account_id == account.id,
                GitHubAccountAccess.repo_id == 101,
            )
            .values(fresh_until=now + timedelta(minutes=75))
        )
    pending, resumed = await resume_settled(
        committing_sessionmaker, settings, fernet, tenant.id, account.id
    )
    assert {row.id for row in pending} == {request.id}
    assert resumed == {request.id}, "a settled denial continues so the agent can explain it"
    pending, resumed = await resume_settled(
        committing_sessionmaker, settings, fernet, tenant.id, account.id
    )
    assert not pending and not resumed
    async with committing_sessionmaker.begin() as session:
        late_request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="late-thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            required_ability="write",
            is_admin=False,
            waits_for="person",
        )
    _, resumed = await resume_settled(
        committing_sessionmaker, settings, fernet, tenant.id, account.id
    )
    assert resumed == {late_request.id}, "a completed fill also settles a request saved later"


@pytest.mark.asyncio
async def test_late_draft_waits_for_nested_request_completion(
    db_engine: AsyncEngine, db_clean: None
) -> None:
    factory = async_sessionmaker(db_engine, expire_on_commit=False)
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    async with factory.begin() as session:
        session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
        await session.flush()
        session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
        session.add(Account(id=admin_id, tenant_id=tenant_id, role="admin"))
        await session.flush()
        for repo_id, name in ((101, "one/x"), (102, "two/y")):
            await github_app_installations.upsert(
                session,
                installation_id=repo_id,
                account_login=name.split("/", 1)[0],
                repo_full_names=[name],
            )
            session.add(
                TenantGitHubRepo(
                    tenant_id=tenant_id,
                    repo_id=repo_id,
                    owner_id=repo_id,
                    installation_id=repo_id,
                    repo_full_name=name,
                    max_access="write",
                    authorized_by_github_user_id=7,
                    status="active",
                    version=1,
                )
            )
        await session.flush()
        request = await request_access(
            session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="ag_helper",
            agent_name="Helper",
            repo_name="one/x",
            requested_work="Continue",
            required_ability="write",
            is_admin=False,
        )
        assert await approve_connection_request(
            session, tenant_id=tenant_id, request_id=request.id, account_id=admin_id
        )
    snapshot_taken, release_completion = asyncio.Event(), asyncio.Event()

    async def complete() -> None:
        async with factory.begin() as session:
            request_ids = await lock_confirmed_request_repos(
                session, tenant_id=tenant_id, approved_by_account_id=admin_id
            )
            snapshot_taken.set()
            await release_completion.wait()
            assert (
                await finish_confirmed_requests(
                    session,
                    tenant_id=tenant_id,
                    approved_by_account_id=admin_id,
                    prelocked_request_ids=request_ids,
                )
                == 1
            )

    async def stage_late_draft() -> None:
        async with factory.begin() as session:
            await github_panel_grants.stage_panel_grant(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                repo_id=102,
                baseline_access="write",
                ceiling_access="write",
                account_id=admin_id,
                is_working_repo=False,
            )

    completion = asyncio.create_task(complete())
    try:
        await asyncio.wait_for(snapshot_taken.wait(), timeout=5)
        draft = asyncio.create_task(stage_late_draft())
        await asyncio.sleep(0.05)
        assert not draft.done()
    finally:
        release_completion.set()
    await asyncio.wait_for(asyncio.gather(completion, draft), timeout=10)
    async with factory() as session:
        assert {
            grant.repo_id
            for grant in await github_access.list_agent_grants(
                session, tenant_id=tenant_id, agent_id=agent_id
            )
        } == {101}
        panel = await github_panel_grants.load_grants_panel(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        assert any(repo.repo_id == 102 and repo.staged for repo in panel.repos)


@pytest.mark.asyncio
async def test_shared_request_cards_cap_mentions_per_thread(db_session: AsyncSession) -> None:
    tenant_id, agent_id = uuid.uuid4(), uuid.uuid4()
    db_session.add(Tenant(id=tenant_id, platform="slack", external_id="T1"))
    await db_session.flush()
    requests = []
    for index in range(4):
        account_id = uuid.uuid4()
        db_session.add(Account(id=account_id, tenant_id=tenant_id, role="user"))
        await db_session.flush()
        requests.append(
            await request_access(
                db_session,
                tenant_id=tenant_id,
                requester_account_id=account_id,
                requester_platform_user_id=f"U{index}",
                platform="slack",
                parent_channel_id="C1",
                thread_id="123.456",
                agent_id=agent_id,
                ma_agent_id="ma-agent",
                agent_name="Helper",
                repo_name="private/repo",
                requested_work="Continue this task",
                is_admin=False,
            )
        )
    for request in requests[:3]:
        assert await shared_card_mention_allowed(db_session, request=request)
        await record_shared_card(
            db_session, request=request, message_id=str(request.id), mentioned=True
        )
        await db_session.flush()
    assert not await shared_card_mention_allowed(db_session, request=requests[3])
    await record_shared_card(db_session, request=requests[0], message_id="updated", mentioned=False)
    await db_session.flush()
    assert not await shared_card_mention_allowed(db_session, request=requests[3])


@pytest.mark.asyncio
async def test_declined_slack_requester_repost_rebinds_buttons(db_session: AsyncSession) -> None:
    tenant_id, account_id = uuid.uuid4(), uuid.uuid4()
    db_session.add(Tenant(id=tenant_id, platform="slack", external_id="T2"))
    await db_session.flush()
    db_session.add(Account(id=account_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    request = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=account_id,
        requester_platform_user_id="U2",
        platform="slack",
        parent_channel_id="C2",
        thread_id="123.1",
        agent_id=uuid.uuid4(),
        ma_agent_id="agent",
        agent_name="Helper",
        repo_name="private/repo",
        requested_work="Continue task",
        is_admin=False,
    )
    assert await record_delivery(
        db_session,
        tenant_id=tenant_id,
        request_id=request.id,
        recipient_account_id=account_id,
        platform_user_id="U2",
        message_id="123.2",
    )
    assert await set_status(
        db_session,
        tenant_id=tenant_id,
        request_id=request.id,
        kind="admin",
        expected="open",
        status="declined",
    )
    assert await record_reposted_requester_card(
        db_session,
        tenant_id=tenant_id,
        request_id=request.id,
        recipient_account_id=account_id,
        message_id="123.3",
    )
    delivery = await get_delivery(
        db_session,
        tenant_id=tenant_id,
        request_id=request.id,
        recipient_account_id=account_id,
    )
    assert delivery is not None and delivery.message_id == "123.3"


@pytest.mark.asyncio
async def test_request_collects_repos_and_is_asker_bound(db_session: AsyncSession) -> None:
    tenant_id, asker_id, other_id, agent_id = (uuid.uuid4() for _ in range(4))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    db_session.add(Account(id=other_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    now = datetime.now(UTC)
    arguments: dict[str, Any] = dict(
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        requested_work="Continue the report",
        is_admin=False,
        now=now,
    )
    first = await request_access(
        db_session, repo_name="example/first", required_ability="write", **arguments
    )
    second = await request_access(db_session, repo_name="example/second", **arguments)
    repeated = await request_access(db_session, repo_name="example/first", **arguments)
    assert len({first.id, second.id, repeated.id}) == 3
    assert second.repo_names == ["example/second"]
    assert second.required_ability == "read"
    assert repeated.repo_names == ["example/first"]
    assert second.expires_at == now + timedelta(days=7)
    private = requester_card(
        second,
        connected_names=(),
        asker_is_admin=True,
        ability="write",
    )
    assert private.primary == "Connect and add"
    assert not private.names_repos
    assert "example/second" not in private.text
    connected = requester_card(
        second,
        connected_names=("example/second",),
        asker_is_admin=True,
        ability="write",
    )
    assert connected.primary == "Add repo"
    assert connected.names_repos
    assert "example/second" in connected.text
    assert (
        requester_card(
            second,
            connected_names=(),
            asker_is_admin=False,
            ability="read",
            admin_status="unseen",
        ).text
        == "No admin can see this channel. Ask an admin to run /github."
    )
    assert (
        requester_card(
            second,
            connected_names=(),
            asker_is_admin=False,
            ability="read",
            admin_status="recent",
        ).text
        == "An admin was already asked. You'll see it here when it's done."
    )
    assert await record_delivery(
        db_session,
        tenant_id=tenant_id,
        request_id=repeated.id,
        recipient_account_id=other_id,
        platform_user_id="admin",
        message_id="dm-1",
    )
    delivered = await get_delivery(
        db_session, tenant_id=tenant_id, request_id=repeated.id, recipient_account_id=other_id
    )
    assert delivered is not None and delivered.message_id == "dm-1"
    assert not await record_delivery(
        db_session,
        tenant_id=tenant_id,
        request_id=repeated.id,
        recipient_account_id=other_id,
        platform_user_id="admin",
        message_id="dm-2",
    )
    request_row = await db_session.get(GitHubAccessRequest, repeated.id)
    assert request_row is not None
    request_row.platform = "slack"
    assert await record_delivery(
        db_session,
        tenant_id=tenant_id,
        request_id=repeated.id,
        recipient_account_id=other_id,
        platform_user_id="admin",
        message_id="ephemeral-2",
    )
    delivered = await get_delivery(
        db_session, tenant_id=tenant_id, request_id=repeated.id, recipient_account_id=other_id
    )
    assert delivered is not None and delivered.message_id == "ephemeral-2"
    assert await dismiss_delivery(
        db_session, tenant_id=tenant_id, request_id=repeated.id, account_id=other_id
    )
    assert not await record_delivery(
        db_session,
        tenant_id=tenant_id,
        request_id=repeated.id,
        recipient_account_id=other_id,
        platform_user_id="admin",
        message_id="dm-1",
    )
    assert (
        len(
            await list_admin_waits(
                db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id}), now=now
            )
        )
        == 1
    )
    assert (
        await list_admin_waits(
            db_session, tenant_id=tenant_id, visible_agent_ids=frozenset(), now=now
        )
        == []
    )
    assert (
        len(
            await list_admin_waits(
                db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id})
            )
        )
        == 1
    )
    assert not await cancel_request(
        db_session,
        tenant_id=tenant_id,
        request_id=first.id,
        account_id=other_id,
        kind="admin",
    )
    assert not await cancel_request(
        db_session,
        tenant_id=tenant_id,
        request_id=repeated.id,
        account_id=asker_id,
        kind="person",
    )
    assert await cancel_request(
        db_session,
        tenant_id=tenant_id,
        request_id=repeated.id,
        account_id=asker_id,
        kind="admin",
    )
    assert not await set_status(
        db_session,
        tenant_id=tenant_id,
        request_id=first.id,
        expected="open",
        status="ready",
        kind="admin",
    )
    assert (
        await list_admin_waits(
            db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id}), now=now
        )
        == []
    )
    # Cancelled requests still count against the 24-hour cap.
    with pytest.raises(ValueError, match="already have requests"):
        await request_access(db_session, repo_name="example/third", **arguments)
    assert not await cancel_request(
        db_session,
        tenant_id=tenant_id,
        request_id=first.id,
        account_id=asker_id,
        kind="admin",
    )


@pytest.mark.asyncio
async def test_ability_change_replaces_waiting_request_without_promoting_old_one(
    db_session: AsyncSession,
) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add_all(
        [
            Account(id=asker_id, tenant_id=tenant_id, role="user"),
            Account(id=admin_id, tenant_id=tenant_id, role="admin"),
        ]
    )
    await db_session.flush()
    args: dict[str, Any] = dict(
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Continue",
        is_admin=False,
    )
    old = await request_access(db_session, required_ability="read", **args)
    assert await approve_connection_request(
        db_session, tenant_id=tenant_id, request_id=old.id, account_id=admin_id
    )
    fresh = await request_access(db_session, required_ability="write", **args)
    assert fresh.id != old.id and fresh.required_ability == "write"
    old_row = await get_request(db_session, tenant_id=tenant_id, request_id=old.id)
    assert old_row is not None
    assert old_row.status == "cancelled" and old_row.required_ability == "read"


@pytest.mark.asyncio
async def test_expiry_groups_one_thread_and_records_one_notice(db_session: AsyncSession) -> None:
    tenant_id, asker_id, first_agent, second_agent = (uuid.uuid4() for _ in range(4))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    now = datetime.now(UTC)
    requests = []
    for agent_id in (first_agent, second_agent):
        requests.append(
            await request_access(
                db_session,
                tenant_id=tenant_id,
                requester_account_id=asker_id,
                requester_platform_user_id="person",
                platform="discord",
                parent_channel_id="channel",
                thread_id="one-thread",
                agent_id=agent_id,
                ma_agent_id=f"ag_{agent_id}",
                agent_name="Helper",
                repo_name="example/repo",
                requested_work="Continue the report",
                is_admin=True,
                now=now - timedelta(days=8),
            )
        )
    group = await claim_due_expiry_group(db_session, platform="discord", now=now)
    assert {row.id for row in group} == {row.id for row in requests}
    assert all(row.status == "expired" for row in group)
    await mark_expiry_notice_sent(db_session, request_ids=tuple(row.id for row in group), now=now)
    assert await claim_due_expiry_group(db_session, platform="discord", now=now) == []


@pytest.mark.asyncio
async def test_expiry_poller_posts_once_for_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    now = datetime.now(UTC)
    await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Continue the report",
        is_admin=True,
        now=now - timedelta(days=8),
    )
    posted: list[str] = []

    async def post(request: Any) -> bool:
        posted.append(request.thread_id)
        return True

    assert (
        await poll_expired_requests_once(db_session_factory, platform="discord", post=post, now=now)
        == 1
    )
    assert (
        await poll_expired_requests_once(db_session_factory, platform="discord", post=post, now=now)
        == 0
    )
    assert posted == ["thread"]


@pytest.mark.asyncio
async def test_ready_request_enqueues_one_unfinished_turn(db_session: AsyncSession) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    request = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Finish the remaining report steps",
        is_admin=False,
    )
    assert not await ready_and_continue(
        db_session, tenant_id=tenant_id, request_id=request.id, kind="person"
    )
    assert await ready_and_continue(
        db_session, tenant_id=tenant_id, request_id=request.id, kind="admin"
    )
    assert not await ready_and_continue(
        db_session, tenant_id=tenant_id, request_id=request.id, kind="admin"
    )
    wake = await get_continuation(db_session, idempotency_key=request.id)
    assert wake is not None
    assert wake.reason == "github_access_ready"
    assert wake.target_ma_agent_id == "ag_helper"
    assert wake.requested_work == "Finish the remaining report steps"


@pytest.mark.asyncio
async def test_confirmed_connection_applies_one_admin_decision(db_session: AsyncSession) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    db_session.add(Account(id=admin_id, tenant_id=tenant_id, role="admin"))
    await db_session.flush()
    await github_app_installations.upsert(
        db_session,
        installation_id=700,
        account_login="first",
        repo_full_names=["first/repo"],
    )
    db_session.add(
        TenantGitHubRepo(
            tenant_id=tenant_id,
            repo_id=700,
            owner_id=7,
            installation_id=700,
            repo_full_name="first/repo",
            max_access="write",
            authorized_by_github_user_id=7,
            status="active",
            version=1,
        )
    )
    await db_session.flush()
    await github_access.stage_grant(
        db_session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        repo_id=700,
        baseline_access="write",
        ceiling_access="write",
        granted_by_account_id=None,
    )
    request = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Finish the remaining report steps",
        required_ability="write",
        is_admin=False,
    )
    assert await approve_connection_request(
        db_session, tenant_id=tenant_id, request_id=request.id, account_id=admin_id
    )
    await github_app_installations.upsert(
        db_session,
        installation_id=701,
        account_login="example",
        repo_full_names=["example/repo"],
    )
    db_session.add(
        TenantGitHubRepo(
            tenant_id=tenant_id,
            repo_id=701,
            owner_id=7,
            installation_id=701,
            repo_full_name="example/repo",
            max_access="write",
            authorized_by_github_user_id=7,
            status="active",
            version=1,
        )
    )
    await db_session.flush()
    assert (
        await finish_confirmed_requests(
            db_session, tenant_id=tenant_id, approved_by_account_id=admin_id
        )
        == 1
    )
    assert (
        await finish_confirmed_requests(
            db_session, tenant_id=tenant_id, approved_by_account_id=admin_id
        )
        == 0
    )
    grants = await github_access.list_agent_grants(
        db_session, tenant_id=tenant_id, agent_id=agent_id
    )
    assert {grant.repo_id for grant in grants} == {700, 701}
    assert all(grant.baseline_access == "write" for grant in grants)
    assert await get_continuation(db_session, idempotency_key=request.id) is None
    grant_wake = await get_continuation(
        db_session, idempotency_key=uuid.uuid5(request.id, "agent-grant")
    )
    assert grant_wake is not None and grant_wake.reason == "github_access_ready"
    assert (
        await list_admin_waits(
            db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id})
        )
        == []
    )
    assert [
        row.id
        for row in await list_linked_admin_waits(
            db_session, tenant_id=tenant_id, account_id=asker_id
        )
    ] == [request.id]
    assert await ready_and_continue(
        db_session, tenant_id=tenant_id, request_id=request.id, kind="admin"
    )
    wake = await get_continuation(db_session, idempotency_key=request.id)
    assert wake is not None and wake.reason == "github_access_ready"


@pytest.mark.asyncio
async def test_confirmed_connection_preserves_grant_limit_error_for_oauth_page(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    db_session.add(Account(id=admin_id, tenant_id=tenant_id, role="admin"))
    await db_session.flush()
    request = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="second/repo",
        requested_work="Continue",
        required_ability="write",
        is_admin=False,
    )
    assert await approve_connection_request(
        db_session, tenant_id=tenant_id, request_id=request.id, account_id=admin_id
    )
    monkeypatch.setattr(
        "daimon.core.stores.github_request_actions.approve_connected_request",
        AsyncMock(side_effect=github_access.InstallationLimitError("Remove one first.")),
    )
    with pytest.raises(github_access.InstallationLimitError, match="Remove one first"):
        await finish_confirmed_requests(
            db_session, tenant_id=tenant_id, approved_by_account_id=admin_id
        )
    assert (await db_session.get(GitHubAccessRequest, request.id)).status == "open"


@pytest.mark.asyncio
async def test_request_cap(db_session: AsyncSession) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="slack", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    args: dict[str, Any] = dict(
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="U",
        platform="slack",
        parent_channel_id="C",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Continue the report",
        is_admin=False,
    )
    for index in range(3):
        await request_access(db_session, thread_id=f"thread-{index}", **args)
    with pytest.raises(ValueError, match="already have requests"):
        await request_access(db_session, thread_id="thread-4", **args)


@pytest.mark.asyncio
async def test_expired_card_cannot_decide_new_request(db_session: AsyncSession) -> None:
    tenant_id, asker_id, agent_id = (uuid.uuid4() for _ in range(3))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
    await db_session.flush()
    now = datetime.now(UTC)
    args: dict[str, Any] = dict(
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work=None,
        is_admin=False,
    )
    old = await request_access(db_session, now=now, **args)
    later = now + timedelta(days=8)
    fresh = await request_access(db_session, now=later, **args)
    assert old.id != fresh.id
    assert not await set_status(
        db_session,
        tenant_id=tenant_id,
        request_id=old.id,
        kind="admin",
        expected="open",
        status="ready",
        now=later,
    )
    assert await set_status(
        db_session,
        tenant_id=tenant_id,
        request_id=fresh.id,
        kind="admin",
        expected="open",
        status="ready",
        now=later,
    )


@pytest.mark.asyncio
async def test_expiry_poller_retires_each_unclicked_form_card_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id, account_id = uuid.uuid4(), uuid.uuid4()
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    now = datetime.now(UTC)
    token = mint_request_token()
    await create_credential_request(
        db_session,
        token=token,
        kind="env",
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        account_id=account_id,
        target="ACME_API_KEY",
        mcp_server_url=None,
        requester_platform_user_id="person",
        channel_id="thread",
        expires_at=now - timedelta(minutes=1),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_helper",
        target_name="Helper",
        requested_work=None,
        platform="discord",
        origin_thread_id="thread",
    )
    await db_session.execute(
        update(CredentialRequest)
        .where(CredentialRequest.token == token)
        .values(posted_message_id="card")
    )
    retired: list[tuple[str | None, str | None]] = []

    async def retire(row: CredentialRequestRow) -> None:
        retired.append((row.posted_message_id, row.outcome))

    for _ in range(2):
        await retire_expired_forms_once(
            db_session_factory, platform="discord", retire=retire, now=now
        )

    assert retired == [("card", "expired")]


@pytest.mark.asyncio
async def test_only_tenant_admin_can_approve_connected_request(db_session: AsyncSession) -> None:
    tenant_id, asker_id, member_id, admin_id, agent_id = (uuid.uuid4() for _ in range(5))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add_all(
        [
            Account(id=asker_id, tenant_id=tenant_id, role="user"),
            Account(id=member_id, tenant_id=tenant_id, role="user"),
            Account(id=admin_id, tenant_id=tenant_id, role="admin"),
        ]
    )
    await db_session.flush()
    request = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Continue",
        is_admin=False,
    )
    with pytest.raises(ValueError, match="Only an admin"):
        await approve_connected_request(
            db_session,
            tenant_id=tenant_id,
            request_id=request.id,
            account_id=member_id,
        )
    assert (
        await get_request(db_session, tenant_id=tenant_id, request_id=request.id)
    ).status == "open"
    personal = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="personal",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Continue",
        is_admin=False,
        waits_for="person",
    )
    assert not await approve_connected_request(
        db_session, tenant_id=tenant_id, request_id=personal.id, account_id=admin_id
    )
    assert not await approve_connection_request(
        db_session, tenant_id=tenant_id, request_id=personal.id, account_id=admin_id
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", ["person", "expired", "decided"])
async def test_refused_connection_approval_creates_no_link(
    committing_sessionmaker: async_sessionmaker[AsyncSession], refusal: str
) -> None:
    settings = Settings.model_validate(
        {"database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d"))}
    )
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        admin_id = uuid.uuid4()
        session.add(Account(id=admin_id, tenant_id=tenant.id, role="admin"))
        await session.flush()
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=uuid.uuid4(),
            ma_agent_id="ag_helper",
            agent_name="Helper",
            repo_name="example/repo",
            requested_work="Continue the request",
            is_admin=False,
            waits_for="person" if refusal == "person" else None,
            now=datetime.now(UTC) - timedelta(days=8) if refusal == "expired" else None,
        )
        if refusal == "decided":
            assert await approve_connection_request(
                session, tenant_id=tenant.id, request_id=request.id, account_id=admin_id
            )
    url, changed = await approve_with_connect(
        committing_sessionmaker,
        settings=settings,
        tenant_id=tenant.id,
        platform="discord",
        admin_user_id="admin",
        is_admin=True,
        request_id=request.id,
        account_id=admin_id,
        origin=ConnectOrigin(None, None, None, None, None, None),
    )
    assert (url, changed) == ("", False)
    async with committing_sessionmaker() as session:
        assert not await session.scalar(
            select(func.count(GitHubConnectInvitation.token_hash)).where(
                GitHubConnectInvitation.tenant_id == tenant.id
            )
        )


@pytest.mark.asyncio
async def test_an_archived_workspace_gets_no_expiry_notice_until_it_is_back(
    db_session: AsyncSession,
) -> None:
    """The row stays unsent and is not picked while archived; it is claimed once restored."""
    from sqlalchemy import update

    archived_id, live_id, asker_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    for tenant_id in (archived_id, live_id):
        db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add(Account(id=asker_id, tenant_id=archived_id, role="user"))
    live_asker = uuid.uuid4()
    db_session.add(Account(id=live_asker, tenant_id=live_id, role="user"))
    await db_session.flush()
    for tenant_id, who, thread in ((archived_id, asker_id, "t-a"), (live_id, live_asker, "t-l")):
        await request_access(
            db_session,
            tenant_id=tenant_id,
            requester_account_id=who,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id=thread,
            agent_id=uuid.uuid4(),
            ma_agent_id="ag_x",
            agent_name="Helper",
            repo_name="example/repo",
            requested_work="Continue",
            is_admin=True,
            now=now - timedelta(days=8),
        )
    await db_session.execute(update(Tenant).where(Tenant.id == archived_id).values(archived_at=now))
    group = await claim_due_expiry_group(db_session, platform="discord", now=now)
    assert {row.tenant_id for row in group} == {live_id}, "the live one is not blocked"
    await mark_expiry_notice_sent(db_session, request_ids=tuple(r.id for r in group), now=now)
    assert await claim_due_expiry_group(db_session, platform="discord", now=now) == []
    await db_session.execute(
        update(Tenant).where(Tenant.id == archived_id).values(archived_at=None)
    )
    back = await claim_due_expiry_group(db_session, platform="discord", now=now)
    assert {row.tenant_id for row in back} == {archived_id}
