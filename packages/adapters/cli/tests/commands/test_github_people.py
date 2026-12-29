"""The operator's GitHub person target and listing use the shared store."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.adapters.cli.commands.github import _pair_target, _pairing_line
from daimon.core.config import DatabaseSettings, GithubAppSettings, McpSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_person_identity
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access, resume_settled
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
    mark_principal_foreign,
)
from pydantic import HttpUrl, PostgresDsn
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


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


async def test_cli_pairing_wakes_settled_person_wait_once(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
            "mcp": McpSettings(public_url=HttpUrl("https://mcp.test/mcp")),
        }
    )
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        admin = await make_account(session, tenant=tenant)
        person = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=person, platform="discord", external_id="member"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await upsert(
            session, installation_id=71, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=101, full_name="sample/repo", installation_id=71
        )
        await make_agent_github_grant(session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101)
        await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=101, checked_at=now)
        await make_github_account_access(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            repo_id=101,
            github_user_id=801,
            checked_at=now,
            level="write",
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=person.id,
            requester_platform_user_id="member",
            platform="discord",
            parent_channel_id="room",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            required_ability="write",
            is_admin=False,
            waits_for="person",
        )
    async with committing_sessionmaker.begin() as session:
        target = await _pair_target(
            session, tenant_id=tenant.id, account_id=None, platform="discord", user_id="member"
        )
        assert target == person.id
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=target,
            platform="discord",
            platform_user_id="member",
            github_user_id=801,
            login="member-gh",
            made_by=admin.id,
        )
    _, first = await resume_settled(committing_sessionmaker, settings, None, tenant.id, target)
    _, second = await resume_settled(committing_sessionmaker, settings, None, tenant.id, target)
    assert first == {request.id} and second == set()
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "ready"
        assert await get_continuation(session, idempotency_key=request.id) is not None


def test_cli_pair_command_calls_the_same_resumer() -> None:
    source = Path(__file__).resolve().parents[2] / "daimon/adapters/cli/commands/github.py"
    tree = ast.parse(source.read_text())
    command = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_run_people_command"
    )
    calls = [
        node
        for node in ast.walk(command)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "resume_settled"
    ]
    assert len(calls) == 1
    guards = [
        node
        for node in ast.walk(command)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and isinstance(node.test.left, ast.Name)
        and node.test.left.id == "target"
        and any(isinstance(item, ast.IsNot) for item in node.test.ops)
    ]
    assert len(guards) == 1 and calls[0] in list(ast.walk(guards[0]))
