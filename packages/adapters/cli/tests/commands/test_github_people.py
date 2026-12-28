"""The operator's GitHub person target and listing use the shared store."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from daimon.adapters.cli.commands.github import _pair_target, _pairing_line, github_app
from daimon.adapters.cli.commands.github_people_report import report_agent
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.github_person_answers import reach_for_request
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_person_identity
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_user_access import DueAnswer, put_answer, put_visibility
from daimon.testing.builders import new_agent_file
from daimon.testing.factories import (
    make_account,
    make_github_app_installation,
    make_mcp_token,
    make_platform_principal,
    make_routine,
    make_tenant,
    make_tenant_github_repo,
    mark_principal_foreign,
)
from pydantic import PostgresDsn
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner


def test_people_report_command_accepts_tenant_agent_and_json() -> None:
    result = CliRunner().invoke(github_app, ["people", "report", "--help"])
    assert result.exit_code == 0
    assert "--tenant" in result.output
    assert "--agent" in result.output
    assert "--json" in result.output


async def test_report_lists_unseen_person_and_withheld_key_without_secret(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        unchecked = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            platform="discord",
            platform_user_id="unseen",
            github_user_id=801,
            login="unseen-gh",
            made_by=admin.id,
        )
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=unchecked.id,
            platform="discord",
            platform_user_id="unchecked",
            github_user_id=802,
            login="unchecked-gh",
            made_by=admin.id,
        )
        await make_platform_principal(
            session,
            tenant=tenant,
            account=person,
            platform="discord",
            external_id="unseen",
        )
        routine = await make_routine(
            session,
            tenant=tenant,
            created_by_user_id="unseen",
            agent_id="agent-example",
            agent_name="Example",
        )
        token = await make_mcp_token(
            session,
            tenant=tenant,
            account=person,
            agent_id=str(agent_id),
        )
        await make_github_app_installation(
            session,
            installation_id=4401,
            account_login="example",
            repo_full_names=["example/repo"],
            github_repo_full_names=["example/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6101,
            full_name="example/repo",
            installation_id=4401,
        )
        await session.execute(
            text("""
            INSERT INTO agent_github_grants
                (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
            VALUES (:tenant, :agent, 6101, 'write', 'write')
        """),
            {"tenant": tenant.id, "agent": agent_id},
        )
        await new_agent_file(
            session, tenant, agent_id=agent_id, key="GH_ENTERPRISE_TOKEN", content="ghs_" + "a" * 20
        )
        await put_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 801, "unseen-gh", None, 4401),
            login="unseen-gh",
            level="read",
            etag=None,
            now=now,
            fresh_until=now + timedelta(minutes=75),
        )
        await put_visibility(
            session,
            tenant_id=tenant.id,
            visibility={6101: "private"},
            now=now,
            fresh_until=now + timedelta(minutes=75),
        )
    config = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    result = await report_agent(
        committing_sessionmaker, config, None, tenant.id, agent_id, "Example", "agent-example"
    )
    by_person = {row["account_id"]: row for row in result["people"]}
    assert by_person[str(person.id)]["on"]["read"] == 1
    assert by_person[str(person.id)]["losses"] == ["example/repo: write to read"]
    assert str(unchecked.id) in result["not_checked_yet"]
    assert by_person[str(unchecked.id)]["on"] is None
    assert by_person[str(unchecked.id)]["losses"] == []
    assert result["withheld_keys"] == ["GH_ENTERPRISE_TOKEN"]
    assert result["routines"] == [{"id": str(routine.id), "name": None, "owner": str(person.id)}]
    assert result["agent_keys"] == [{"id": str(token.jti), "maker": str(person.id)}]
    assert result["workflow_run_as_scope"] == (
        "Workflow run-as accounts cover the workspace because runs do not record which agent answered."
    )
    assert "ghs_" not in str(result)
    async with committing_sessionmaker.begin() as session:
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
    live = await reach_for_request(
        committing_sessionmaker,
        config,
        None,
        tenant.id,
        agent_id,
        person.id,
    )
    assert by_person[str(person.id)]["on"] == {
        "read": sum(level == "read" for _, _, level in live.rows),
        "write": sum(level == "write" for _, _, level in live.rows),
    }
    async with committing_sessionmaker.begin() as session:
        await make_github_app_installation(
            session,
            installation_id=4402,
            account_login="other",
            repo_full_names=["other/repo"],
            github_repo_full_names=["other/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6102,
            full_name="other/repo",
            installation_id=4402,
        )
        await session.execute(
            text("""
            INSERT INTO agent_github_grants
                (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
            VALUES (:tenant, :agent, 6102, 'write', 'write')
        """),
            {"tenant": tenant.id, "agent": agent_id},
        )
        await put_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6102, 801, "unseen-gh", None, 4402),
            login="unseen-gh",
            level="write",
            etag=None,
            now=now,
            fresh_until=now + timedelta(minutes=75),
        )
        await put_visibility(
            session,
            tenant_id=tenant.id,
            visibility={6102: "private"},
            now=now,
            fresh_until=now + timedelta(minutes=75),
        )
    multiple = await report_agent(
        committing_sessionmaker,
        config,
        None,
        tenant.id,
        agent_id,
        "Example",
        "agent-example",
    )
    assert multiple["multiple_installations"] is True
    assert next(row for row in multiple["people"] if row["account_id"] == str(person.id))["on"] == {
        "read": 0,
        "write": 1,
    }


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
