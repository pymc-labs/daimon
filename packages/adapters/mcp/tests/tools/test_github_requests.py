"""GitHub access requests: where they are offered."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Literal
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.mcp.tools import github_requests as requests_module
from daimon.core.config import DatabaseSettings, GithubAppSettings, McpSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import list_admin_waits, list_person_waits
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_person_identity import pair
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
)
from fastmcp.exceptions import ToolError
from pydantic import HttpUrl, PostgresDsn
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity, discord_turn_origin


def _settings() -> Settings:
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
            "mcp": McpSettings(public_url=HttpUrl("https://mcp.test/mcp")),
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_cli_pair_is_ready_on_the_legacy_request_path(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
        await upsert(
            session, installation_id=71, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
        )
        await make_agent_github_grant(session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101)
        await session.execute(
            text(
                "UPDATE agent_github_grants SET baseline_access = 'write' "
                "WHERE tenant_id = :tenant_id AND agent_id = :agent_id"
            ),
            {"tenant_id": tenant.id, "agent_id": agent_id},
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
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker,
        settings=_settings(),
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        unlinked = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
        assert unlinked.message == "I've asked an admin."
        async with committing_sessionmaker() as session:
            assert (
                len(
                    await list_admin_waits(
                        session, tenant_id=tenant.id, visible_agent_ids=frozenset({agent_id})
                    )
                )
                == 1
            )
            assert (
                await list_person_waits(session, tenant_id=tenant.id, account_id=account.id) == []
            )
        async with committing_sessionmaker.begin() as session:
            await pair(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform=None,
                platform_user_id=None,
                github_user_id=42,
                login="person",
                made_by=account.id,
            )
        result = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
    assert result.status == "ready"


@pytest.mark.asyncio
async def test_personal_denial_hides_repo_and_workspace_cap_names_its_own_limit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    fresh = datetime.now(UTC) + timedelta(seconds=2)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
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
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
            scope_agent_id=agent_id,
        )
        await make_agent_github_grant(session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101)
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            platform_user_id="person",
            github_user_id=42,
            login="person",
            made_by=account.id,
        )
        await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=101, checked_at=fresh)
        await make_github_account_access(
            session, tenant_id=tenant.id, account_id=account.id, repo_id=101, checked_at=fresh
        )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        results = [
            await requests_module.request_github_access_impl(
                runtime,  # type: ignore[arg-type]
                auth,
                origin_context_id=str(origin.id),
                repo_name=repo,
                required_ability="write",
                remaining_work="Continue the task",
            )
            for repo in ("sample/repo", "sample/not-connected", "other/absent")
        ]
        async with committing_sessionmaker.begin() as session:
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = 'read' WHERE tenant_id = :tenant_id AND repo_id = 101"
                ),
                {"tenant_id": tenant.id},
            )
        hidden_cap = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
        async with committing_sessionmaker.begin() as session:
            await session.execute(
                text(
                    "UPDATE github_account_access SET level = 'write' WHERE tenant_id = :tenant_id AND account_id = :account_id AND repo_id = 101"
                ),
                {"tenant_id": tenant.id, "account_id": account.id},
            )
        capped = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
        async with committing_sessionmaker.begin() as session:
            await session.execute(
                text(
                    "UPDATE agent_github_grants SET ceiling_access = 'read' WHERE tenant_id = :tenant_id AND agent_id = :agent_id AND repo_id = 101"
                ),
                {"tenant_id": tenant.id, "agent_id": agent_id},
            )
        capped_with_read_grant = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
        async with committing_sessionmaker.begin() as session:
            await session.execute(
                text(
                    "UPDATE github_account_access SET level = 'read' WHERE tenant_id = :tenant_id AND account_id = :account_id AND repo_id = 101"
                ),
                {"tenant_id": tenant.id, "account_id": account.id},
            )
        readable = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="read",
            remaining_work="Continue the task",
        )
    assert results[0] == results[1] == results[2] == hidden_cap
    assert results[0].message == "Their GitHub account cannot reach it."
    assert capped.message == (
        "This team allows you to read that repository, but not change it. "
        "Ask an admin to change the team's limit."
    )
    assert capped_with_read_grant.message == capped.message
    assert readable.status == "ready"
    async with committing_sessionmaker() as session:
        assert not await list_person_waits(session, tenant_id=tenant.id, account_id=account.id)
    async with committing_sessionmaker.begin() as session:
        await session.execute(
            text(
                "UPDATE github_repo_facts SET fresh_until = :past WHERE tenant_id = :tenant_id AND repo_id = 101"
            ),
            {"past": datetime.now(UTC) - timedelta(seconds=1), "tenant_id": tenant.id},
        )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        unsettled = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="read",
            remaining_work="Continue the task",
        )
    assert unsettled.status == "waiting"
    assert unsettled.message.startswith("Still checking their GitHub access.")
    async with committing_sessionmaker() as session:
        rows = await list_person_waits(session, tenant_id=tenant.id, account_id=account.id)
        assert len(rows) == 1 and rows[0].waits_for == "person"


@pytest.mark.asyncio
async def test_switch_off_keeps_write_request_and_on_links_without_a_known_repo(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
        await upsert(
            session, installation_id=71, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
        )
        await make_agent_github_grant(
            session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101, ceiling_access="read"
        )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        off = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="read",
            remaining_work="Continue the task",
        )
        assert off.message == "I've asked an admin."
        async with committing_sessionmaker() as session:
            (saved,) = await list_admin_waits(
                session, tenant_id=tenant.id, visible_agent_ids=frozenset({agent_id})
            )
            assert saved.waits_for is None and saved.required_ability == "write"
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
        on = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/unknown",
            required_ability="read",
            remaining_work="Continue the task",
        )
    assert on.message == "I've asked them to link GitHub. The request continues when they have."
    async with committing_sessionmaker() as session:
        rows = await list_person_waits(session, tenant_id=tenant.id, account_id=account.id)
        assert any(row.waits_for == "person" for row in rows)
    fresh = datetime.now(UTC) + timedelta(seconds=2)
    async with committing_sessionmaker.begin() as session:
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            platform_user_id="person",
            github_user_id=42,
            login="person",
            made_by=account.id,
        )
        await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=101, checked_at=fresh)
        await make_github_account_access(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            repo_id=101,
            checked_at=fresh,
            level="read",
        )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        readable = await requests_module.request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="read",
            remaining_work="Continue the task",
        )
    assert readable.status == "ready"


@pytest.mark.parametrize("platform", ("teams", "web"))
@pytest.mark.parametrize("mode", ("off", "on"))
async def test_without_link_button_points_to_an_admin(
    monkeypatch: pytest.MonkeyPatch,
    platform: Literal["teams", "web"],
    mode: Literal["off", "on"],
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Teams and web have no personal GitHub link button yet."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="teams" if platform == "teams" else "discord")
        account = await make_account(session, tenant=tenant)
        if mode == "on":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value="on",
                set_by=None,
                surface="cli",
            )
    origin = SimpleNamespace(
        platform=platform,
        helper_of=None,
        tenant_id=tenant.id,
        responder_ma_agent_id="agent",
    )
    monkeypatch.setattr(requests_module, "require_turn_origin", AsyncMock(return_value=origin))
    auth = auth_identity(
        account.id, tenant.id, role=Role.USER, platform=platform, platform_user_id="member"
    )
    runtime = SimpleNamespace(session_factory=committing_sessionmaker)
    if mode == "off" and platform == "web":
        with pytest.raises(ToolError, match="GitHub requests aren't available here"):
            await requests_module.request_github_access_impl(
                runtime,  # type: ignore[arg-type]
                auth,
                origin_context_id=str(uuid.uuid4()),
                repo_name="owner/repo",
                required_ability="write",
                remaining_work="Review the open pull request",
            )
        return
    result = await requests_module.request_github_access_impl(
        runtime,  # type: ignore[arg-type]
        auth,
        origin_context_id=str(uuid.uuid4()),
        repo_name="owner/repo",
        required_ability="write",
        remaining_work="Review the open pull request",
    )
    assert result.status == "unavailable", "this path should not queue an admin request"
    assert result.message == (
        "Ask an admin to connect your GitHub username."
        if mode == "on"
        else "GitHub access requests aren't available here yet. "
        "An admin for this agent can ask me to connect GitHub here."
    )
    assert "Discord" not in result.message and "Slack" not in result.message, (
        "a Teams user should not be sent to another platform"
    )
