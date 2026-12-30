"""The operator's GitHub person target and listing use the shared store."""

from __future__ import annotations

import ast
import json
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet, MultiFernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.cli.commands.github import (
    _pair_target,
    _pairing_line,
    _report_agents,
    github_app,
    render_people_reports,
)
from daimon.adapters.cli.commands.github_people_report import report_agent
from daimon.core import github_person_answers
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    GithubAppSettings,
    McpSettings,
    Settings,
)
from daimon.core.db import read_only_snapshot
from daimon.core.defaults.metadata import build_metadata
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.github_app_session import effective_app_grant_view
from daimon.core.github_person_answers import reach_for_request
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.shared_threads import shared_owner, shared_slot
from daimon.core.stores import (
    github_person_identity,
    github_router_sessions,
    mux_state,
    user_skills,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access, resume_settled
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_user_access import DueAnswer, put_answer, put_visibility
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.builders import new_agent_file, new_thread_session
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_github_account_access,
    make_github_app_installation,
    make_github_repo_facts,
    make_mcp_token,
    make_platform_principal,
    make_routine,
    make_tenant,
    make_tenant_github_repo,
    mark_principal_foreign,
)
from daimon.testing.github_api import GitHubUsers
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, ProviderBinding
from mux.profiles import MANAGED_AGENTS
from pydantic import HttpUrl, PostgresDsn, SecretStr
from rich.console import Console
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner


def test_people_report_command_accepts_tenant_agent_and_json() -> None:
    result = CliRunner().invoke(github_app, ["people", "report", "--help"])
    assert result.exit_code == 0
    assert "--tenant" in result.output
    assert "--agent" in result.output
    assert "--json" in result.output


async def test_keyless_report_lists_a_product_owned_agent(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
    name = "Owned helper"
    created = await create_owned_record(
        committing_sessionmaker,
        AgentSpec(
            name=name,
            model=ModelRef(provider="openai", id="gpt-6-luna"),
            metadata=build_metadata(tenant_id=tenant.id, name=name),
        ),
        scope=owned_scope(tenant.id, None),
        tenant_id=tenant.id,
    )
    key = AnthropicSettings(api_key=None).resolved_api_key()
    assert key
    agents = await _report_agents(
        committing_sessionmaker, tenant_id=tenant.id, key=key, base_url="https://unused.invalid"
    )
    assert [(item.id, item.name) for item in agents] == [(created.id, name)]
    report = await report_agent(
        committing_sessionmaker,
        Settings.model_validate(
            {
                "database": DatabaseSettings(
                    url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")
                ),
                "github_app": GithubAppSettings(),
            }
        ),
        None,
        tenant.id,
        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=created.id),
        agents[0].name,
        created.id,
    )
    assert report["agent"] == name


def test_people_report_json_and_text_survive_narrow_terminal_and_markup() -> None:
    report = {
        "agent": "[prod]",
        "agent_id": "agent",
        "people": [{"person_ref": "[member]", "today": {}, "on": {}, "losses": []}],
        "not_checked_yet": [],
        "load": {"over_warm_capacity": True},
    }
    report.update(
        dict.fromkeys(
            (
                "no_github_account",
                "routines",
                "agent_keys",
                "workspace_workflow_run_as_accounts",
                "workflow_run_as_scope",
                "shared_threads_last_30_days",
                "withheld_keys",
                "private_repository_skills",
                "private_repository_skills_not_checked",
                "multiple_installations",
                "github_reported_hour_limits",
                "report_elapsed_seconds",
            ),
            [],
        )
    )
    output = StringIO()
    console = Console(file=output, width=30, color_system=None)
    render_people_reports(console, [report], as_json=True)
    assert json.loads(output.getvalue()) == [report]
    output = StringIO()
    render_people_reports(
        Console(file=output, width=30, color_system=None), [report], as_json=False
    )
    assert "[prod]" in output.getvalue() and "[member]" in output.getvalue()
    assert "over what this installation can keep warm" in " ".join(output.getvalue().split())
    assert "step L" not in output.getvalue()
    report["load"] = {"over_warm_capacity": "not measured"}
    output = StringIO()
    render_people_reports(
        Console(file=output, width=30, color_system=None), [report], as_json=False
    )
    assert "warm capacity and rollout comparison: not measured" in " ".join(
        output.getvalue().split()
    )
    assert "over what this installation can keep warm" not in output.getvalue()


async def test_first_people_report_reads_facts_its_check_just_fetched(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            platform="discord",
            platform_user_id="member",
            github_user_id=9001,
            login="member-gh",
            made_by=person.id,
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
                VALUES (:tenant, :agent, 6101, 'read', 'read')
            """),
            {"tenant": tenant.id, "agent": agent_id},
        )
        await user_skills.upsert_user_skill(
            session,
            tenant_id=tenant.id,
            principal_id=person.id,
            agent_name="Example",
            name="repo-skill",
            source_repo_url="https://github.com/example/repo",
            source_repo_branch="main",
            source_path="SKILL.md",
            content_hash="sample-hash",
            anthropic_id=None,
            anthropic_latest_version=None,
        )
        await user_skills.upsert_user_skill(
            session,
            tenant_id=tenant.id,
            principal_id=person.id,
            agent_name="Example",
            name="unchecked-skill",
            source_repo_url="https://github.com/example/unseen",
            source_repo_branch="main",
            source_path="SKILL.md",
            content_hash="sample-hash-2",
            anthropic_id=None,
            anthropic_latest_version=None,
        )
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
    config = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": app,
        }
    )
    api = GitHubUsers(
        logins={9001: "member-gh"},
        installations={4401: {6101: "private"}},
        permissions={(6101, 9001): "read"},
        hour_limit=12500,
        remaining=12500,
        hour_reset_at=datetime.now(UTC) + timedelta(hours=1),
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        result = await report_agent(
            committing_sessionmaker,
            config,
            None,
            tenant.id,
            agent_id,
            "Example",
            "agent-example",
            http=http,
        )
        sent = len(api.seen)
        # A fresh CLI invocation has no process-local pairing pause. Reach the
        # fill again so this assertion covers cached database answers.
        monkeypatch.setattr(github_person_answers, "_PAIR_PAUSE", timedelta(0))
        cached = await report_agent(
            committing_sessionmaker,
            config,
            None,
            tenant.id,
            agent_id,
            "Example",
            "agent-example",
            http=http,
        )
    assert len(api.seen) == sent
    assert result["github_reported_hour_limits"] == {4401: 12500}
    assert result["report_elapsed_seconds"] >= 0
    assert result["load"]["measured_cold_fill_answers_fetched"] == 1
    assert result["load"]["measured_cold_fill_seconds"] >= 0
    assert result["load"]["cold_arithmetic_ceiling_per_hour"] == {4401: 6250}
    assert cached["load"]["measured_cold_fill_answers_fetched"] == "not measured"
    assert cached["load"]["measured_cold_fill_seconds"] == "not measured"
    async with committing_sessionmaker.begin() as session:
        await session.execute(
            text(
                "UPDATE github_account_access SET fresh_until = :fresh_until "
                "WHERE tenant_id = :tenant_id"
            ),
            {
                "fresh_until": datetime.now(UTC) + timedelta(minutes=20),
                "tenant_id": tenant.id,
            },
        )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        conditional = await report_agent(
            committing_sessionmaker,
            config,
            None,
            tenant.id,
            agent_id,
            "Example",
            "agent-example",
            http=http,
        )
    assert conditional["load"]["measured_cold_fill_answers_fetched"] == "not measured"
    assert conditional["load"]["measured_cold_fill_seconds"] == "not measured"
    assert conditional["load"]["measured_warm_answer_refreshes"] == 1
    assert result["private_repository_skills"] == ["https://github.com/example/repo"]
    assert result["private_repository_skills_not_checked"] == ["https://github.com/example/unseen"]


async def test_incomplete_cold_fill_is_not_reported_as_measured(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            platform="discord",
            platform_user_id="member",
            github_user_id=9001,
            login="member-gh",
            made_by=person.id,
        )
        await make_github_app_installation(
            session,
            installation_id=4401,
            account_login="example",
            repo_full_names=["example/repo", "example/other"],
            github_repo_full_names=["example/repo", "example/other"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6101,
            full_name="example/repo",
            installation_id=4401,
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6102,
            full_name="example/other",
            installation_id=4401,
        )
        await session.execute(
            text("""
            INSERT INTO agent_github_grants
                (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
            VALUES (:tenant, :agent, 6101, 'read', 'read'),
                   (:tenant, :agent, 6102, 'read', 'read')
        """),
            {"tenant": tenant.id, "agent": agent_id},
        )
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    config = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(
                app_id="1001",
                private_key=SecretStr(
                    key.private_bytes(
                        serialization.Encoding.PEM,
                        serialization.PrivateFormat.PKCS8,
                        serialization.NoEncryption(),
                    ).decode()
                ),
            ),
        }
    )
    api = GitHubUsers(
        logins={9001: "member-gh"},
        installations={4401: {6101: "private", 6102: "private"}},
        permissions={(6101, 9001): "read", (6102, 9001): "read"},
        failed_paths={"/repositories/6102/collaborators/member-gh/permission"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        result = await report_agent(
            committing_sessionmaker,
            config,
            None,
            tenant.id,
            agent_id,
            "Example",
            "agent-example",
            http=http,
        )
    assert any("/repositories/6101/collaborators/" in url for _, url, _ in api.seen)
    assert any("/repositories/6102/collaborators/" in url for _, url, _ in api.seen)
    async with committing_sessionmaker() as session:
        completed = await session.scalar(
            text("""
            SELECT count(*) FROM github_account_access
            WHERE tenant_id=:tenant AND account_id=:account AND repo_id=6101
        """),
            {"tenant": tenant.id, "account": person.id},
        )
    assert completed == 1, "one answer completed before the other failed"
    assert result["load"]["measured_cold_fill_answers_fetched"] == "not measured"
    assert result["load"]["measured_cold_fill_seconds"] == "not measured"
    assert result["report_elapsed_seconds"] >= 0


async def test_report_without_app_configuration_does_not_claim_a_cold_fill(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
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
                VALUES (:tenant, :agent, 6101, 'read', 'read')
            """),
            {"tenant": tenant.id, "agent": agent_id},
        )
    config = Settings.model_validate(
        {"database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d"))}
    )
    result = await report_agent(
        committing_sessionmaker, config, None, tenant.id, agent_id, "Example", "agent-example"
    )
    assert result["load"]["measured_cold_fill_seconds"] == "not measured"
    assert result["load"]["measured_cold_fill_answers_fetched"] == "not measured"
    assert result["report_elapsed_seconds"] >= 0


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
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=None,
            platform="discord",
            platform_user_id="before-first-message",
            github_user_id=803,
            login="pending-gh",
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
        internal = await make_mcp_token(
            session, tenant=tenant, account=person, agent_id=str(agent_id)
        )
        await session.execute(
            text("UPDATE mcp_tokens SET purpose='internal' WHERE jti=:jti"),
            {"jti": internal.jti},
        )
        provider_turn = await make_mcp_token(
            session, tenant=tenant, account=person, agent_id=str(agent_id)
        )
        await session.execute(
            text("UPDATE mcp_tokens SET surface='provider_turn' WHERE jti=:jti"),
            {"jti": provider_turn.jti},
        )
        slot = shared_slot(tenant.id, "discord", "shared-room", "shared-thread")
        owner = shared_owner(slot)
        await mux_state.put_binding(
            session,
            ProviderBinding(
                id=str(owner),
                thread=slot.thread,
                provider=MANAGED_AGENTS.provider,
                profile=MANAGED_AGENTS.profile_id,
                native_refs={"session": "shared-session"},
                generation=1,
                config_revision=1,
            ),
            expected_generation=0,
        )
        shared = await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="shared-thread",
            ma_session_id="shared-session",
            ma_agent_id="agent-example",
            channel_id="shared-room",
            account_id=owner,
        )
        await session.execute(
            text("UPDATE thread_sessions SET last_turn_at=:now WHERE id=:id"),
            {"now": now, "id": shared.id},
        )
        replaced_shared = await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="shared-thread",
            ma_session_id="shared-session-replacement",
            ma_agent_id="agent-example",
            channel_id="shared-room",
            account_id=owner,
        )
        await session.execute(
            text("UPDATE thread_sessions SET last_turn_at=:now WHERE id=:id"),
            {"now": now, "id": replaced_shared.id},
        )
        await github_router_sessions.create(
            session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=unchecked.id,
            expires_at=now + timedelta(hours=2),
        )
        await make_github_app_installation(
            session,
            installation_id=4401,
            account_login="example",
            repo_full_names=["example/repo", "example/other"],
            github_repo_full_names=["example/repo", "example/other"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6101,
            full_name="example/repo",
            installation_id=4401,
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6103,
            full_name="example/other",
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
        other_agent = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-other")
        await session.execute(
            text("""
                INSERT INTO agent_github_grants
                    (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
                VALUES (:tenant, :agent, 6103, 'read', 'read')
            """),
            {"tenant": tenant.id, "agent": other_agent},
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id="agent-other"),
            key="github_user_access",
            value="shadow",
            set_by=None,
            surface="cli",
        )
        for ma_agent_id in ("agent-example", "agent-other"):
            active_thread = await new_thread_session(
                session,
                tenant_id=tenant.id,
                thread_id=f"active-{ma_agent_id}",
                ma_session_id=f"session-{ma_agent_id}",
                ma_agent_id=ma_agent_id,
                account_id=person.id,
            )
            await session.execute(
                text("UPDATE thread_sessions SET last_turn_at=:now WHERE id=:id"),
                {"now": now, "id": active_thread.id},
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
            visibility={6101: "internal"},
            now=now,
            fresh_until=now + timedelta(minutes=75),
        )
        await user_skills.upsert_user_skill(
            session,
            tenant_id=tenant.id,
            principal_id=person.id,
            agent_name="Example",
            name="repo-skill",
            source_repo_url="https://github.com/example/repo",
            source_repo_branch="main",
            source_path="SKILL.md",
            content_hash="sample-hash",
            anthropic_id=None,
            anthropic_latest_version=None,
        )
        await session.execute(
            text("""
                INSERT INTO github_installation_budget
                    (installation_id, minute_start, minute_sent, hour_limit, refusals)
                VALUES (4401, :now, 0, 12500, 0)
            """),
            {"now": now},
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
    assert "discord:before-first-message" in result["not_checked_yet"]
    assert (
        next(
            row for row in result["people"] if row["person_ref"] == "discord:before-first-message"
        )["losses"]
        == []
    )
    assert by_person[str(unchecked.id)]["on"] is None
    assert by_person[str(unchecked.id)]["losses"] == []
    assert result["withheld_keys"] == ["GH_ENTERPRISE_TOKEN"]
    assert result["routines"] == [{"id": str(routine.id), "name": None, "owner": str(person.id)}]
    assert result["agent_keys"] == [{"id": str(token.jti), "maker": str(person.id)}]
    assert result["shared_threads_last_30_days"] == 1
    assert result["load"]["active_people_last_day"] == 2
    assert result["load"]["answers_to_keep_warm_by_installation"] == {4401: 3}
    assert result["load"]["warm_arithmetic_ceiling_45_minutes"] == 13500
    assert result["load"]["measured_warm_capacity_45_minutes"] == "not measured"
    assert result["load"]["over_warm_capacity"] == "not measured"
    assert result["github_reported_hour_limits"] == {4401: 12500}
    assert result["load"]["cold_arithmetic_ceiling_per_hour"] == {4401: 6250}
    assert result["load"]["measured_cold_fill_seconds"] == "not measured"
    assert result["load"]["measured_cold_fill_answers_fetched"] == "not measured"
    assert result["private_repository_skills"] == ["https://github.com/example/repo"]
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
    async with committing_sessionmaker.begin() as session:
        other_workspace = await make_tenant(session)
        remote = await make_account(session, tenant=other_workspace)
        remote_agent = derive_agent_uuid(tenant_id=other_workspace.id, ma_agent_id="agent-remote")
        await make_tenant_github_repo(
            session,
            tenant_id=other_workspace.id,
            repo_id=6103,
            full_name="example/other",
            installation_id=4401,
        )
        await session.execute(
            text("""
            INSERT INTO agent_github_grants
                (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
            VALUES (:tenant, :agent, 6103, 'read', 'read')
        """),
            {"tenant": other_workspace.id, "agent": remote_agent},
        )
        await set_feature_value(
            session,
            tenant_id=other_workspace.id,
            target=FeatureTarget("agent", agent_id="agent-remote"),
            key="github_user_access",
            value="shadow",
            set_by=None,
            surface="cli",
        )
        remote_thread = await new_thread_session(
            session,
            tenant_id=other_workspace.id,
            thread_id="remote-active",
            ma_session_id="remote-session",
            ma_agent_id="agent-remote",
            account_id=remote.id,
        )
        await session.execute(
            text("UPDATE thread_sessions SET last_turn_at=:now WHERE id=:id"),
            {"now": now, "id": remote_thread.id},
        )
    cross_workspace = await report_agent(
        committing_sessionmaker,
        config,
        None,
        tenant.id,
        agent_id,
        "Example",
        "agent-example",
    )
    assert cross_workspace["load"]["answers_to_keep_warm_by_installation"][4401] == 4
    async with committing_sessionmaker.begin() as session:
        await session.execute(
            text("UPDATE tenants SET retired_at=:now WHERE id=:tenant"),
            {"now": now, "tenant": other_workspace.id},
        )
    after_retirement = await report_agent(
        committing_sessionmaker, config, None, tenant.id, agent_id, "Example", "agent-example"
    )
    assert after_retirement["load"]["answers_to_keep_warm_by_installation"][4401] == 3


async def test_report_levels_match_session_admission_across_installations(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        await github_person_identity.pair(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            platform="discord",
            platform_user_id="person",
            github_user_id=801,
            login="person-gh",
            made_by=person.id,
        )
        for installation, repo_id, name, level in (
            (4401, 6101, "older/read", "read"),
            (4402, 6102, "newer/write", "write"),
        ):
            await make_github_app_installation(
                session,
                installation_id=installation,
                account_login=name.split("/")[0],
                repo_full_names=[name],
                github_repo_full_names=[name],
            )
            await make_tenant_github_repo(
                session,
                tenant_id=tenant.id,
                repo_id=repo_id,
                full_name=name,
                installation_id=installation,
            )
            await session.execute(
                text("""
                INSERT INTO agent_github_grants
                    (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
                VALUES (:tenant, :agent, :repo, :level, :level)
            """),
                {
                    "tenant": tenant.id,
                    "agent": agent_id,
                    "repo": repo_id,
                    "level": level,
                },
            )
            await session.execute(
                text("""
                UPDATE tenant_github_repos SET authorized_at=:authorized
                WHERE tenant_id=:tenant AND repo_id=:repo
            """),
                {
                    "authorized": now - timedelta(days=1) if installation == 4401 else now,
                    "tenant": tenant.id,
                    "repo": repo_id,
                },
            )
            await put_answer(
                session,
                tenant_id=tenant.id,
                due=DueAnswer(person.id, repo_id, 801, "person-gh", None, installation),
                login="person-gh",
                level="none" if installation == 4401 else "write",
                etag=None,
                now=now,
                fresh_until=now + timedelta(minutes=75),
            )
            await put_visibility(
                session,
                tenant_id=tenant.id,
                visibility={repo_id: "private"},
                now=now,
                fresh_until=now + timedelta(minutes=75),
            )
    config = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    report = await report_agent(
        committing_sessionmaker,
        config,
        None,
        tenant.id,
        agent_id,
        "Example",
        "agent-example",
    )
    person_row = next(row for row in report["people"] if row["account_id"] == str(person.id))
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    admitted_today, _, _, _ = await effective_app_grant_view(
        committing_sessionmaker,
        tenant_id=tenant.id,
        agent_id=agent_id,
        fernet=fernet,
        asker=person.id,
    )
    assert (
        person_row["today"]
        == {
            "read": sum(level == "read" for _, _, level in admitted_today),
            "write": sum(level == "write" for _, _, level in admitted_today),
        }
        == {"read": 1, "write": 0}
    )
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
    admitted_on, _, _, _ = await effective_app_grant_view(
        committing_sessionmaker,
        tenant_id=tenant.id,
        agent_id=agent_id,
        fernet=fernet,
        asker=person.id,
    )
    assert (
        person_row["on"]
        == {
            "read": sum(level == "read" for _, _, level in admitted_on),
            "write": sum(level == "write" for _, _, level in admitted_on),
        }
        == {"read": 0, "write": 1}
    )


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


async def _all_database_rows(session: AsyncSession) -> dict[str, str]:
    """Keep every stored row byte-for-byte comparable across a report call."""
    tables = await session.scalars(
        text("SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename")
    )
    return {
        table: str(
            await session.scalar(
                text(
                    "SELECT COALESCE(jsonb_agg(to_jsonb(row) ORDER BY to_jsonb(row)::text)::text, "
                    f"'[]') FROM \"{table}\" row"
                )
            )
        )
        for table in tables
    }


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_report_read_phase_preserves_every_database_row(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id="agent-example"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
        if mode != "on":
            await session.execute(
                text("""
                    INSERT INTO github_person_switch (tenant_id, agent_id, on_since)
                    VALUES (:tenant, :agent, :at)
                """),
                {"tenant": tenant.id, "agent": agent_id, "at": datetime.now(UTC)},
            )
    config = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    async with committing_sessionmaker() as session:
        before = await _all_database_rows(session)
    await report_agent(
        committing_sessionmaker, config, None, tenant.id, agent_id, "Example", "agent-example"
    )
    async with committing_sessionmaker() as session:
        assert await _all_database_rows(session) == before


async def test_report_snapshot_rejects_a_write(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    async with read_only_snapshot(committing_sessionmaker) as session:
        with pytest.raises(DBAPIError, match="read-only transaction"):
            await session.execute(
                text("UPDATE accounts SET role = role WHERE id = :account"),
                {"account": account.id},
            )


async def test_report_reads_one_snapshot_after_its_fill(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await make_account(session, tenant=tenant)
        await make_account(session, tenant=tenant)
    config = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    engine = committing_sessionmaker.kw["bind"]
    snapshots = 0

    def observe_statement(_conn: object, _cursor: object, statement: str, *_args: object) -> None:
        nonlocal snapshots
        if statement.startswith("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"):
            snapshots += 1

    event.listen(engine.sync_engine, "before_cursor_execute", observe_statement)
    try:
        await report_agent(
            committing_sessionmaker,
            config,
            None,
            tenant.id,
            derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example"),
            "Example",
            "agent-example",
        )
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", observe_statement)
    assert snapshots == 2  # one account list for fill, then one complete report snapshot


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
