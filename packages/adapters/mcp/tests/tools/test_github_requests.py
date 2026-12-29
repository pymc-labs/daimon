"""GitHub requests on Teams give a platform-specific next step."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from daimon.adapters.mcp.tools.github_requests import request_github_access_impl
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.turn_origin import turn_origin
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
@pytest.mark.parametrize("remaining_work", ["Review the open pull request", "short"])
async def test_teams_request_points_to_connect_github_not_another_platform(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str,
    remaining_work: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="teams")
        account = await make_account(session, tenant=tenant)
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
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="teams",
        platform_user_id="aad-member",
        chat_session_id="test-session",
    )
    async with turn_origin(
        committing_sessionmaker,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="teams",
        parent_channel_id="room",
        thread_id="thread",
        responder_ma_agent_id="agent",
        responder_name="Daimon",
        role=Role.USER,
        chat_session_id="test-session",
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        result = await request_github_access_impl(
            SimpleNamespace(session_factory=committing_sessionmaker),  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="owner/repo",
            required_ability="write",
            remaining_work=remaining_work,
        )
    assert result.status == "unavailable"
    expected = "connect your GitHub username" if mode == "on" else "connect GitHub"
    assert expected in result.message
    assert "Discord" not in result.message and "Slack" not in result.message
