"""The operator's GitHub person target and listing use the shared store."""

from __future__ import annotations

import getpass
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.cli.commands import github as github_command
from daimon.adapters.cli.commands.github import _pair_target, _pairing_line
from daimon.core.config import CryptoSettings, DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores import github_person_identity
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_cli_principal,
    make_github_account_access,
    make_github_app_installation,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
    mark_principal_foreign,
)
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ("on", "shadow", "off"))
async def test_cli_pair_continues_a_saved_personal_request(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str,
) -> None:
    fresh = datetime.now(UTC) + timedelta(seconds=2)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        admin = await make_account(session, tenant=tenant)
        person = await make_account(session, tenant=tenant)
        await set_role(session, admin.id, Role.ADMIN)
        await make_cli_principal(
            session,
            os_user=getpass.getuser(),
            tenant=tenant,
            account=admin,
        )
        await make_platform_principal(
            session,
            tenant=tenant,
            account=person,
            platform="discord",
            external_id="member",
        )
        agent_id = uuid.uuid4()
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
        await make_github_app_installation(
            session,
            installation_id=71,
            account_login="sample",
            repo_full_names=["sample/repo"],
            github_repo_full_names=["sample/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
        )
        await make_agent_github_grant(
            session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            repo_id=101,
        )
        await make_github_repo_facts(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            checked_at=fresh,
        )
        await make_github_account_access(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            repo_id=101,
            checked_at=fresh,
            github_user_id=42,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=person.id,
            requester_platform_user_id="member",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            is_admin=False,
            waits_for="person",
        )
        admin_request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=person.id,
            requester_platform_user_id="member",
            platform="discord",
            parent_channel_id="channel",
            thread_id="admin-thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the admin request",
            is_admin=False,
            waits_for=None,
        )
    key = Fernet.generate_key().decode()
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
            "crypto": CryptoSettings(keys=(SecretStr(key),)),
        }
    )
    await github_command._pair_verified_person(
        committing_sessionmaker,
        settings,
        tenant=tenant.id,
        account=None,
        platform="discord",
        user="member",
        github_id=42,
        login="member-gh",
    )
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == ("ready" if mode == "on" else "open")
        admin_wait = await get_request(session, tenant_id=tenant.id, request_id=admin_request.id)
        assert admin_wait is not None and admin_wait.status == "open"


async def test_cli_pair_list_and_unpair_show_a_number_without_a_missing_name(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        tenant=tenant,
        account=person,
        platform="discord",
        external_id="member",
    )
    target = await _pair_target(
        db_session,
        tenant_id=tenant.id,
        account_id=None,
        platform="discord",
        user_id="member",
    )
    assert target == person.id
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=target,
        platform="discord",
        platform_user_id="member",
        github_user_id=801,
        login="member-gh",
        made_by=admin.id,
    )
    rows = await github_person_identity.list_pairings(db_session, tenant_id=tenant.id)
    assert len(rows) == 1 and "@member-gh (801)" in _pairing_line(rows[0])
    assert _pairing_line(
        github_person_identity.Pairing(
            person.id, "discord", "member", 801, None, admin.id, datetime.now(UTC)
        )
    ).endswith(" (801)")
    assert await github_person_identity.unpair_person(
        db_session,
        tenant_id=tenant.id,
        account_id=target,
        platform="discord",
        platform_user_id="member",
    )
    assert await github_person_identity.list_pairings(db_session, tenant_id=tenant.id) == []


async def test_cli_refuses_wrong_platform_and_foreign_person(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        tenant=tenant,
        account=person,
        platform="discord",
        external_id="member",
    )
    with pytest.raises(ValueError, match="chat platform"):
        await _pair_target(
            db_session,
            tenant_id=tenant.id,
            account_id=None,
            platform="Discord",
            user_id="member",
        )
    await mark_principal_foreign(db_session, account_id=person.id)
    with pytest.raises(ValueError, match="another organisation"):
        await _pair_target(
            db_session,
            tenant_id=tenant.id,
            account_id=person.id,
            platform=None,
            user_id=None,
        )


async def test_cli_duplicate_pairing_refusal_names_the_resolution(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=admin.id,
        platform="discord",
        platform_user_id="admin",
        github_user_id=802,
        login="admin-gh",
        made_by=admin.id,
    )
    with pytest.raises(github_person_identity.GitHubNumberHeld) as error:
        await github_person_identity.pair(
            db_session,
            tenant_id=tenant.id,
            account_id=other.id,
            platform="discord",
            platform_user_id="other",
            github_user_id=802,
            login="admin-gh",
            made_by=admin.id,
        )
    assert str(error.value) == (
        "This GitHub account is already held by another person here. "
        "List GitHub pairings or ask them to unlink it first."
    )
