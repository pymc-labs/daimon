"""An admin cannot act on a saved request waiting for the person."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.discord.agent_setup import github_requests as module
from daimon.core.discord_card import component_text
from daimon.core.stores.github_access_requests import get_request, record_delivery, request_access
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _said(kwargs: Mapping[str, Any]) -> str:
    return "\n".join(component_text(kwargs["view"].to_components()))


@pytest.mark.parametrize("action", ["approve", "connect", "decline"])
@pytest.mark.parametrize("surface", ["shared", "requester"])
async def test_person_wait_admin_action_acknowledges_without_editing_card(
    committing_sessionmaker: async_sessionmaker[AsyncSession], action: str, surface: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        asker = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        await session.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": admin.id}
        )
        await make_platform_principal(
            session, platform="discord", external_id="99", tenant=tenant, account=admin
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=admin.id if surface == "requester" else asker.id,
            requester_platform_user_id="99" if surface == "requester" else "88",
            platform="discord",
            parent_channel_id="100",
            thread_id="200",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=surface == "requester",
            waits_for="person",
        )
        assert await record_delivery(
            session,
            tenant_id=tenant.id,
            request_id=request.id,
            recipient_account_id=admin.id,
            platform_user_id="99",
            message_id="999",
        )
        await session.execute(
            text("UPDATE github_access_requests SET admin_card_message_id = '42' WHERE id = :id"),
            {"id": request.id},
        )
    member = SimpleNamespace(
        id=99,
        display_name="Admin",
        guild_permissions=SimpleNamespace(administrator=True, manage_guild=True),
    )

    def get_member(_id: int) -> SimpleNamespace:
        return member

    guild = SimpleNamespace(name="Team", owner_id=1, get_member=get_member)
    interaction = MagicMock()
    interaction.data = {
        "custom_id": f"github_request:{request.id}:{action}"
        + (":42" if surface == "shared" else "")
    }
    interaction.message.id = 42 if surface == "shared" else 999
    interaction.channel_id = 200
    interaction.user.id = 99
    interaction.client.get_guild.return_value = guild
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    interaction.followup.send = AsyncMock()
    runtime = SimpleNamespace(sessionmaker=committing_sessionmaker, settings=None, anthropic=None)
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    if surface == "shared":
        interaction.response.defer.assert_awaited_once()
        assert interaction.edit_original_response.await_args is not None
        assert "This request isn't waiting for an admin." in _said(
            interaction.edit_original_response.await_args.kwargs
        )
        interaction.followup.send.assert_not_awaited()
    elif action == "connect":
        # The requester's Connect press is deferred first, so the answer is a private follow-up.
        interaction.response.defer.assert_awaited_once()
        interaction.response.send_message.assert_not_awaited()
        assert interaction.followup.send.await_args is not None
        assert interaction.followup.send.await_args.kwargs["ephemeral"] is True
        assert "This request isn't waiting for an admin." in _said(
            interaction.followup.send.await_args.kwargs
        )
    else:
        interaction.response.defer.assert_not_awaited()
        interaction.followup.send.assert_not_awaited()
        assert interaction.response.send_message.await_args is not None
        assert "This request isn't waiting for an admin." in _said(
            interaction.response.send_message.await_args.kwargs
        )
    interaction.response.edit_message.assert_not_awaited()
    if surface == "requester":
        interaction.edit_original_response.assert_not_awaited()
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "open"
        assert not await session.scalar(
            text("SELECT count(*) FROM github_connect_invitations WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant.id},
        )


async def test_person_wait_link_press_opens_only_the_personal_link(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        asker = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="99", tenant=tenant, account=asker
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="99",
            platform="discord",
            parent_channel_id="100",
            thread_id="200",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
        assert await record_delivery(
            session,
            tenant_id=tenant.id,
            request_id=request.id,
            recipient_account_id=asker.id,
            platform_user_id="99",
            message_id="999",
        )
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request.id}:link"}
    interaction.guild_id = 123
    interaction.channel_id = 200
    interaction.message.id = 999
    interaction.user.id = 99
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.followup.send = AsyncMock()
    runtime = SimpleNamespace(
        sessionmaker=committing_sessionmaker,
        settings=SimpleNamespace(mcp=SimpleNamespace(app_root_url="https://mcp.test")),
    )
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    interaction.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    interaction.response.send_message.assert_not_awaited()
    assert interaction.followup.send.await_args.kwargs["ephemeral"] is True
    words = _said(interaction.followup.send.await_args.kwargs)
    assert "Link GitHub" in words and "check that you have access" in words
    assert "Connect repos" not in words and "Approve" not in words


@pytest.mark.parametrize("presser", ["99", "88"])
async def test_personal_denial_link_press_is_bound_to_the_account(
    committing_sessionmaker: async_sessionmaker[AsyncSession], presser: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        asker = await make_account(session, tenant=tenant)
        stranger = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="99", tenant=tenant, account=asker
        )
        await make_platform_principal(
            session, platform="discord", external_id="88", tenant=tenant, account=stranger
        )
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_person_link:{asker.id}"}
    interaction.guild_id = 123
    interaction.user.id = int(presser)
    interaction.response.send_message = AsyncMock()
    runtime = SimpleNamespace(
        sessionmaker=committing_sessionmaker,
        settings=SimpleNamespace(mcp=SimpleNamespace(app_root_url="https://mcp.test")),
    )
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    assert interaction.response.send_message.await_args.kwargs["ephemeral"] is True
    words = _said(interaction.response.send_message.await_args.kwargs)
    assert ("Link GitHub" in words) is (presser == "99")
    assert ("This link is unavailable" in words) is (presser == "88")
