"""One pending GitHub access request per asker, agent and thread."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet
from daimon.core._models import (
    Account,
    AgentGitHubGrant,
    CredentialRequest,
    GitHubAccessRequest,
    GitHubConnectInvitation,
    TaskContinuation,
    Tenant,
    TenantGitHubRepo,
)
from daimon.core.config import Settings
from daimon.core.credential_requests import mint_request_token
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
    AccessRequest,
    cancel_request,
    claim_due_expiry_group,
    dismiss_delivery,
    get_delivery,
    get_request,
    grant_wake_key,
    list_asker_requests,
    list_waiting,
    mark_expiry_notice_sent,
    ready_and_continue,
    record_delivery,
    record_reposted_requester_card,
    record_shared_card,
    request_access,
    set_status,
    shared_card_mention_allowed,
)
from daimon.core.stores.github_panel_grants import RepoChoice
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    finish_confirmed_requests,
    go_on_with_granted_dms,
    lock_confirmed_request_repos,
)
from daimon.core.stores.github_request_choices import AdminChoices
from daimon.core.stores.task_continuations import get_continuation, record_continuation
from daimon.testing.factories import (
    make_account,
    make_github_account_access,
    make_github_repo_facts,
    make_tenant,
    make_tenant_github_repo,
)
from pydantic import SecretStr
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


def _connect_settings(*, configured: bool = True) -> Settings:
    return cast(
        Settings,
        SimpleNamespace(
            github_app=SimpleNamespace(
                app_id="app" if configured else None,
                app_slug="app",
                private_key="key",
                client_id="client",
                client_secret="secret",
            ),
            mcp=SimpleNamespace(app_root_url="https://example.invalid"),
            web=None,
            crypto=SimpleNamespace(keys=(SecretStr(Fernet.generate_key().decode()),)),
        ),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["expired", "declined"])
async def test_refused_connect_approval_creates_no_invitation(
    committing_sessionmaker: async_sessionmaker[AsyncSession], status: str
) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    async with committing_sessionmaker.begin() as session:
        session.add(Tenant(id=tenant_id, platform="discord", external_id="123"))
        await session.flush()
        session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
        session.add(Account(id=admin_id, tenant_id=tenant_id, role="admin"))
        await session.flush()
        request = await request_access(
            session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="requester",
            platform="discord",
            parent_channel_id="100",
            thread_id="200",
            agent_id=agent_id,
            ma_agent_id="ag_helper",
            agent_name="Helper",
            repo_name="example/repo",
            requested_work="Continue",
            is_admin=False,
        )
        row = await session.get(GitHubAccessRequest, request.id)
        assert row is not None
        if status == "expired":
            row.expires_at = datetime.now(UTC) - timedelta(seconds=1)
        else:
            row.status = status
    url, changed = await approve_with_connect(
        committing_sessionmaker,
        settings=_connect_settings(),
        tenant_id=tenant_id,
        platform="discord",
        admin_user_id="admin",
        is_admin=True,
        request_id=request.id,
        account_id=admin_id,
        origin=ConnectOrigin(None, None, None, None, None, None),
        agent="unknown",
    )
    assert (url, changed) == ("", False)
    async with committing_sessionmaker() as session:
        assert await session.scalar(select(func.count()).select_from(GitHubConnectInvitation)) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", [True, False])
async def test_connect_approval_commits_link_or_rolls_back(
    committing_sessionmaker: async_sessionmaker[AsyncSession], configured: bool
) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    async with committing_sessionmaker.begin() as session:
        session.add(Tenant(id=tenant_id, platform="discord", external_id="123"))
        await session.flush()
        session.add(Account(id=asker_id, tenant_id=tenant_id, role="user"))
        session.add(Account(id=admin_id, tenant_id=tenant_id, role="admin"))
        await session.flush()
        request = await request_access(
            session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="requester",
            platform="discord",
            parent_channel_id="100",
            thread_id="200",
            agent_id=agent_id,
            ma_agent_id="ag_helper",
            agent_name="Helper",
            repo_name="example/repo",
            requested_work="Continue",
            is_admin=False,
        )
    args = dict(
        settings=_connect_settings(configured=configured),
        tenant_id=tenant_id,
        platform="discord",
        admin_user_id="admin",
        is_admin=True,
        request_id=request.id,
        account_id=admin_id,
        origin=ConnectOrigin(None, None, None, None, None, None),
        agent="unknown",
    )
    if configured:
        url, changed = await approve_with_connect(committing_sessionmaker, **args)
        assert changed and url.startswith("https://example.invalid/oauth/github/connect/")
    else:
        with pytest.raises(ValueError, match="GitHub connection is not configured"):
            await approve_with_connect(committing_sessionmaker, **args)
    async with committing_sessionmaker() as session:
        row = await session.get(GitHubAccessRequest, request.id)
        assert row is not None
        assert row.status == ("waiting_github" if configured else "open")
        assert await session.scalar(select(func.count()).select_from(GitHubConnectInvitation)) == (
            1 if configured else 0
        )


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
        choices=AdminChoices(second, unconnected=1),
    )
    assert private.primary == "Connect and add"
    assert not private.names_repos
    assert "example/second" not in private.text
    connected = requester_card(
        second,
        choices=AdminChoices(
            second,
            addable=(RepoChoice(1, "example/second", "write", None, None, False, False),),
            names=("example/second",),
        ),
    )
    assert connected.primary == "Add repo"
    assert connected.names_repos
    assert "example/second" in connected.text
    assert (
        requester_card(
            second,
            choices=None,
            admin_status="unseen",
        ).text
        == "No admin can see this channel. Ask an admin to run /github."
    )
    assert (
        requester_card(
            second,
            choices=None,
            admin_status="recent",
        ).text
        == "The request was posted without notifying an admin."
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
            await list_waiting(
                db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id}), now=now
            )
        )
        == 1
    )
    assert (
        await list_waiting(db_session, tenant_id=tenant_id, visible_agent_ids=frozenset(), now=now)
        == []
    )
    assert len(await list_asker_requests(db_session, tenant_id=tenant_id, account_id=asker_id)) == 1
    assert not await cancel_request(
        db_session, tenant_id=tenant_id, request_id=first.id, account_id=other_id
    )
    assert await cancel_request(
        db_session, tenant_id=tenant_id, request_id=repeated.id, account_id=asker_id
    )
    assert not await set_status(
        db_session, tenant_id=tenant_id, request_id=first.id, expected="open", status="ready"
    )
    assert (
        await list_waiting(
            db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id}), now=now
        )
        == []
    )
    # Cancelled requests still count against the 24-hour cap.
    with pytest.raises(ValueError, match="already have requests"):
        await request_access(db_session, repo_name="example/third", **arguments)
    assert not await cancel_request(
        db_session, tenant_id=tenant_id, request_id=first.id, account_id=asker_id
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


@pytest.mark.parametrize("failure", ["refused", "raises"])
async def test_a_thread_that_cannot_be_told_holds_up_no_other(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], failure: str
) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    for days, thread in ((10, "broken"), (9, "next"), (8, "last")):
        await request_access(
            db_session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id=thread,
            agent_id=uuid.uuid4(),
            ma_agent_id="ag_helper",
            agent_name="Helper",
            repo_name="example/repo",
            requested_work="Continue the report",
            is_admin=True,
            now=now - timedelta(days=days),
        )
    broken, told = True, list[str]()

    async def post(request: Any) -> bool:
        if request.thread_id == "broken" and broken:
            if failure == "raises":
                raise RuntimeError("no connection")
            return False
        told.append(request.thread_id)
        return True

    async def poll() -> int:
        return await poll_expired_requests_once(
            db_session_factory, platform="discord", post=post, now=now
        )

    assert await poll() == 2
    assert told == ["next", "last"]
    broken = False
    assert await poll() == 1
    assert told == ["next", "last", "broken"], "it is tried again"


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
    assert await ready_and_continue(db_session, tenant_id=tenant_id, request_id=request.id)
    assert not await ready_and_continue(db_session, tenant_id=tenant_id, request_id=request.id)
    wake = await get_continuation(db_session, idempotency_key=request.id)
    assert wake is not None
    assert wake.reason == "github_access_ready"
    assert wake.target_ma_agent_id == "ag_helper"
    assert wake.requested_work == "Finish the remaining report steps"


@pytest.mark.asyncio
async def test_confirmed_connection_applies_one_admin_decision(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_clean: None
) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    async with committing_sessionmaker.begin() as db_session:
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
    async with committing_sessionmaker.begin() as db_session:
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
    async with committing_sessionmaker.begin() as db_session:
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
        wake = await get_continuation(db_session, idempotency_key=request.id)
        assert wake is not None
        assert (wake.reason, wake.status) == ("github_access_ready", "pending")
        assert await db_session.scalar(text("SELECT count(*) FROM task_continuations")) == 1
        saved = await get_request(db_session, tenant_id=tenant_id, request_id=request.id)
        assert saved is not None
        assert (saved.status, saved.approved_by_account_id) == ("ready", admin_id)
        assert (
            await list_waiting(
                db_session, tenant_id=tenant_id, visible_agent_ids=frozenset({agent_id})
            )
            == []
        )
        assert await list_asker_requests(db_session, tenant_id=tenant_id, account_id=asker_id) == []
        assert not await ready_and_continue(db_session, tenant_id=tenant_id, request_id=request.id)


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
        expected="open",
        status="ready",
        now=later,
    )
    assert await set_status(
        db_session,
        tenant_id=tenant_id,
        request_id=fresh.id,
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
    tenant_id, asker_id, member_id, agent_id = (uuid.uuid4() for _ in range(4))
    db_session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
    await db_session.flush()
    db_session.add_all(
        [
            Account(id=asker_id, tenant_id=tenant_id, role="user"),
            Account(id=member_id, tenant_id=tenant_id, role="user"),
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


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_an_approval_queues_its_work_once_whatever_the_mode(
    db_session: AsyncSession,
    mode: str,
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
    if mode != "off":
        await set_feature_value(
            db_session,
            tenant_id=tenant_id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
    await github_app_installations.upsert(
        db_session,
        installation_id=71,
        account_login="sample",
        repo_full_names=["sample/repo"],
    )
    db_session.add(
        TenantGitHubRepo(
            tenant_id=tenant_id,
            repo_id=101,
            owner_id=55,
            installation_id=71,
            repo_full_name="sample/repo",
            max_access="write",
            authorized_by_github_user_id=17,
        )
    )
    await db_session.flush()
    request = await request_access(
        db_session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="room",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="agent",
        agent_name="Daimon",
        repo_name="sample/repo",
        requested_work="Continue the task",
        required_ability="write",
        is_admin=False,
    )
    assert await approve_connected_request(
        db_session, tenant_id=tenant_id, request_id=request.id, account_id=admin_id
    )
    decided = await get_request(db_session, tenant_id=tenant_id, request_id=request.id)
    assert decided is not None and decided.status == "ready"
    assert await get_continuation(db_session, idempotency_key=request.id) is not None
    assert await db_session.scalar(text("SELECT count(*) FROM task_continuations")) == 1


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


@pytest.mark.parametrize("before", ["none", "read", "hidden"])
async def test_a_direct_message_goes_on_once_its_agent_may_write(
    db_session: AsyncSession, before: str
) -> None:
    """An admin adds the repo in the server, or gives more of one the agent already had."""
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
    db_session.add(admin)
    agent_id = uuid.uuid4()
    await github_app_installations.upsert(
        db_session, installation_id=7, account_login="example", repo_full_names=["example/repo"]
    )
    await make_tenant_github_repo(
        db_session, tenant_id=tenant.id, repo_id=70, full_name="example/repo", installation_id=7
    )

    async def grant(level: Literal["read", "write"]) -> None:
        await github_access.stage_grant(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            repo_id=70,
            baseline_access=level,
            ceiling_access=level,
            granted_by_account_id=admin.id,
        )

    if before != "none":
        await grant("read" if before == "read" else "write")
    if before == "hidden":
        await db_session.execute(update(AgentGitHubGrant).values(app_visible=False))

    request = await request_access(
        db_session,
        tenant_id=tenant.id,
        requester_account_id=asker.id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id="dm:1b4e",
        agent_id=agent_id,
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_name="example/repo",
        requested_work="Fix the footer",
        is_admin=False,
        required_ability="write",
    )
    assert await go_on_with_granted_dms(db_session, tenant_id=tenant.id) == 0, "nobody gave it yet"
    await grant("write")
    assert await go_on_with_granted_dms(db_session, tenant_id=tenant.id) == 1

    work = await get_continuation(db_session, idempotency_key=request.id)
    assert work is not None and work.status == "pending", "whether or not GitHub is linked"
    saved = await get_request(db_session, tenant_id=tenant.id, request_id=request.id)
    assert saved is not None
    assert (saved.status, saved.approved_by_account_id) == ("ready", admin.id)


@pytest.mark.parametrize("ended", ["cancelled", "replaced"])
@pytest.mark.parametrize("started", [False, True], ids=["not started", "done"])
async def test_ending_a_request_withdraws_work_the_release_before_queued_for_it(
    db_session: AsyncSession, ended: str, started: bool
) -> None:
    """That release left an approved request open and queued its work under a key of its own."""
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    place: dict[str, Any] = {
        "tenant_id": tenant.id, "requester_account_id": asker.id, "platform": "discord",
        "parent_channel_id": "channel", "thread_id": "dm:1b4e",
    }  # fmt: skip
    agent_id = uuid.uuid4()

    async def ask(repo_name: str) -> AccessRequest:
        return await request_access(
            db_session, **place, requester_platform_user_id="person", agent_id=agent_id,
            ma_agent_id="ag_helper", agent_name="Helper", repo_name=repo_name,
            requested_work="Fix the footer", is_admin=False, required_ability="write",
        )  # fmt: skip

    request = await ask("example/repo")
    key = grant_wake_key(request.id)
    await record_continuation(
        db_session, **place, requester_external_user_id="person", target_ma_agent_id="ag_helper",
        target_name="Helper", reason="github_access_ready", idempotency_key=key,
        requested_work="Fix the footer",
    )  # fmt: skip
    if started:
        await db_session.execute(
            update(TaskContinuation)
            .where(TaskContinuation.idempotency_key == key)
            .values(status="delivered")
        )
    if ended == "replaced":
        await ask("example/other")
    else:
        assert await cancel_request(
            db_session, tenant_id=tenant.id, request_id=request.id, account_id=asker.id
        )
    work = await get_continuation(db_session, idempotency_key=key)
    assert work is not None and work.status == ("delivered" if started else "cancelled")


@pytest.mark.parametrize("own_level", ["write", "read"])
async def test_a_granted_direct_message_goes_on_whatever_the_askers_own_level(
    db_session: AsyncSession, own_level: str
) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
    db_session.add(admin)
    await db_session.flush()
    agent_id = uuid.uuid4()
    now = datetime.now(UTC)
    await set_feature_value(
        db_session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
        key="github_user_access", value="on", set_by=None, surface="cli",
    )  # fmt: skip
    await github_app_installations.upsert(
        db_session, installation_id=7001, account_login="sample", repo_full_names=["sample/repo"]
    )
    await make_tenant_github_repo(
        db_session, tenant_id=tenant.id, repo_id=7001,
        full_name="sample/repo", installation_id=7001,
    )  # fmt: skip
    await pair(
        db_session, tenant_id=tenant.id, account_id=asker.id, platform=None,
        platform_user_id=None, github_user_id=42, login="person", made_by=asker.id,
    )  # fmt: skip
    await make_github_repo_facts(db_session, tenant_id=tenant.id, repo_id=7001, checked_at=now)
    await make_github_account_access(
        db_session, tenant_id=tenant.id, account_id=asker.id, repo_id=7001,
        level=own_level, checked_at=now,
    )  # fmt: skip
    request = await request_access(
        db_session, tenant_id=tenant.id, requester_account_id=asker.id,
        requester_platform_user_id="person", platform="discord",
        parent_channel_id="channel", thread_id="dm:own-access", agent_id=agent_id,
        ma_agent_id="ag_helper", agent_name="Helper", repo_name="sample/repo",
        requested_work="Fix the footer", is_admin=False, required_ability="write",
    )  # fmt: skip
    await github_access.stage_grant(
        db_session, tenant_id=tenant.id, agent_id=agent_id, repo_id=7001,
        baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
    )  # fmt: skip
    assert await go_on_with_granted_dms(db_session, tenant_id=tenant.id) == 1
    saved = await get_request(db_session, tenant_id=tenant.id, request_id=request.id)
    assert saved is not None and saved.status == "ready"
    continuation = await get_continuation(db_session, idempotency_key=request.id)
    assert continuation is not None
