"""An admin approval wakes one turn, which applies the person's current answer."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.discord.agent_setup import github_requests as discord_requests
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools.github_requests import request_github_access_impl
from daimon.core.config import DatabaseSettings, GithubAppSettings, McpSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    list_asker_requests,
    request_access,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.turn_origin import turn_origin
from daimon.testing.factories import (
    make_account,
    make_broken_github_sign_in,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
)
from pydantic import HttpUrl, PostgresDsn
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _settings() -> Settings:
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
            "mcp": McpSettings(public_url=HttpUrl("https://mcp.test/mcp")),
        }
    )


@pytest.mark.parametrize(
    ("case", "expected_status", "expected_wait"),
    [
        ("ready", "ready", None),
        ("unsettled", "waiting", "person"),
        ("limit", "unavailable", None),
        ("refused", "unavailable", None),
        ("no_tie", "waiting", "person"),
        ("broken", "waiting", "person"),
    ],
)
async def test_real_approval_handler_wakes_once_then_person_rule_decides(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    expected_status: str,
    expected_wait: str | None,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        asker = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        await set_role(session, admin.id, Role.ADMIN)
        await make_platform_principal(
            session, platform="discord", external_id="88", tenant=tenant, account=asker
        )
        await make_platform_principal(
            session, platform="discord", external_id="99", tenant=tenant, account=admin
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
            session,
            installation_id=71,
            account_login="sample",
            repo_full_names=["sample/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="88",
            platform="discord",
            parent_channel_id="100",
            thread_id="200",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            required_ability="write",
            is_admin=False,
        )
        await session.execute(
            text("UPDATE github_access_requests SET admin_card_message_id = '42' WHERE id = :id"),
            {"id": request.id},
        )
    # The agent catalogue is an external read; approval and request decisions use real rows.
    monkeypatch.setattr(  # patch-ok: stand in for the external agent catalogue
        discord_requests,
        "find_agent_by_derived_uuid",
        AsyncMock(return_value=SimpleNamespace(id="agent", metadata={}, name="Helper")),
    )
    member = SimpleNamespace(
        id=99,
        guild_permissions=SimpleNamespace(administrator=True, manage_guild=True),
    )
    guild = SimpleNamespace(owner_id=99, get_member=lambda _id: member)
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request.id}:approve:42"}
    interaction.message.id = 42
    interaction.channel_id = 200
    interaction.user.id = 99
    interaction.client.get_guild.return_value = guild
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    interaction.followup.send = AsyncMock()
    runtime = SimpleNamespace(
        sessionmaker=committing_sessionmaker,
        session_factory=committing_sessionmaker,
        settings=_settings(),
        fernet=None,
        anthropic=None,
    )
    assert await discord_requests.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    interaction.edit_original_response.assert_awaited_once()
    async with committing_sessionmaker() as session:
        approved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert approved is not None and approved.status == "ready"
        assert await get_continuation(session, idempotency_key=request.id) is not None
        assert (
            await get_continuation(session, idempotency_key=uuid.uuid5(request.id, "agent-grant"))
            is None
        )
    now = datetime.now(UTC)
    async with committing_sessionmaker.begin() as session:
        if case in ("ready", "unsettled", "limit", "refused"):
            await pair(
                session,
                tenant_id=tenant.id,
                account_id=asker.id,
                platform=None,
                platform_user_id=None,
                github_user_id=42,
                login="person",
                made_by=admin.id,
            )
            await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=101, checked_at=now)
            if case != "unsettled":
                await make_github_account_access(
                    session,
                    tenant_id=tenant.id,
                    account_id=asker.id,
                    repo_id=101,
                    level="read" if case == "refused" else "write",
                    checked_at=now,
                    fresh_until=now + timedelta(hours=1),
                )
        elif case == "broken":
            await make_broken_github_sign_in(
                session, account_id=asker.id, platform="discord", platform_user_id="88"
            )
        if case == "limit":
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = 'read' "
                    "WHERE tenant_id = :tenant_id AND repo_id = 101"
                ),
                {"tenant_id": tenant.id},
            )
    auth = AuthIdentity(
        account_id=asker.id,
        tenant_id=tenant.id,
        role=Role.USER,
        platform="discord",
        external_id=tenant.external_id,
        platform_user_id="88",
        chat_session_id="test-session",
        audience_mode="off",
    )
    async with turn_origin(
        committing_sessionmaker,
        tenant_id=tenant.id,
        account_id=asker.id,
        platform="discord",
        parent_channel_id="100",
        thread_id="200",
        responder_ma_agent_id="agent",
        responder_name="Helper",
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
        chat_session_id="test-session",
    ) as origin:
        result = await request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
    assert result.status == expected_status
    async with committing_sessionmaker() as session:
        open_rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=asker.id)
        if expected_wait is None:
            assert open_rows == []
        else:
            assert len(open_rows) == 1 and open_rows[0].waits_for == expected_wait
            assert open_rows[0].admin_card_message_id is None
        assert await get_continuation(session, idempotency_key=request.id) is not None
