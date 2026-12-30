"""The scheduler continues GitHub requests that settled away from their card."""

from __future__ import annotations

import uuid

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.scheduler.github_requests_resume import resume_github_requests
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    grant_wake_key,
    request_access,
)
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from daimon.testing.github_api import GitHubUsers
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SETTINGS = Settings.model_validate(
    {
        "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
        "github_app": GithubAppSettings(),
    }
)


async def test_scheduler_continues_settled_wait_with_no_fernet(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=asker.id,
            platform=None,
            platform_user_id=None,
            github_user_id=2211,
            login="member",
            made_by=asker.id,
        )
        request = await request_access(
            session,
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
            waits_for="person",
        )
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "ready"
        assert await get_continuation(session, idempotency_key=request.id) is not None


@pytest.mark.parametrize(("thread_id", "goes_on"), [("dm:1b4e", True), ("thread", False)])
async def test_a_repo_an_admin_added_lets_a_direct_message_go_on(
    committing_sessionmaker: async_sessionmaker[AsyncSession], thread_id: str, goes_on: bool
) -> None:
    """No admin has a card to press there; in a thread one does, and that press goes on."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id=thread_id, agent_id=uuid.uuid4(),
            ma_agent_id="agent", agent_name="Helper", repo_name="one/repo",
            requested_work="Continue task", is_admin=False,
        )  # fmt: skip
    async with committing_sessionmaker.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session, tenant_id=tenant.id, agent_id=request.agent_id, repo_id=70,
            baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
        )  # fmt: skip

    async def goes_on_now() -> bool:
        await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
        # The asker has not linked GitHub: the agent goes on to show them the link.
        key = grant_wake_key(request.id)
        async with committing_sessionmaker() as session:
            return await get_continuation(session, idempotency_key=key) is not None

    await set_provision_status(committing_sessionmaker, tenant_id=tenant.id, archive=True)
    assert not await goes_on_now(), "nothing goes on in an archived workspace"
    await set_provision_status(committing_sessionmaker, tenant_id=tenant.id, clear_archive=True)
    assert await goes_on_now() is goes_on


async def test_newly_granted_dm_starts_the_missing_person_check(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    app = GithubAppSettings(
        app_id="1001",
        private_key=SecretStr(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            ).decode()
        ),
    )
    settings = _SETTINGS.model_copy(update={"github_app": app})
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=asker.id,
            platform=None,
            platform_user_id=None,
            github_user_id=9001,
            login="account-one",
            made_by=asker.id,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="dm:new-repo",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
        )
    async with committing_sessionmaker.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session,
            tenant_id=tenant.id,
            agent_id=request.agent_id,
            repo_id=70,
            baseline_access="none",
            ceiling_access="write",
            granted_by_account_id=admin.id,
        )
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={7: {70: "private"}},
        permissions={(70, 9001): "read"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await resume_github_requests(committing_sessionmaker, settings, None, http=http)

        async def checked() -> bool:
            return any("/collaborators/account-one/permission" in path for _, path, _ in api.seen)

        assert await eventually(checked)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
    assert saved is not None and saved.status == "open", "the later pass decides from the answer"
