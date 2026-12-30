"""Shared Discord GitHub requests reveal repo details only to live admins."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.discord.agent_setup import github_requests as module
from daimon.core import github_request_decisions as decisions
from daimon.core.config import Settings
from daimon.core.discord_card import component_text
from daimon.core.github_connect_cards import build_connect_card
from daimon.core.github_request_decisions import RETRY_TEXT
from daimon.core.stores.github_access import InstallationLimitError
from daimon.core.stores.github_access_requests import record_delivery, request_access
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _said(kwargs: Mapping[str, Any]) -> str:
    """The words of the card an edit or send carried; a card edit clears any embed."""
    assert kwargs.get("embeds", []) == [] and "embed" not in kwargs
    return "\n".join(component_text(kwargs["view"].to_components()))


class _Sessions:
    @asynccontextmanager
    async def __call__(self):  # type: ignore[no-untyped-def]
        yield object()

    @asynccontextmanager
    async def begin(self):  # type: ignore[no-untyped-def]
        yield object()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["expired", "declined", "serialization"])
async def test_refused_connect_decision_acknowledges_without_changing_cards(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    status: str,
) -> None:
    tenant_id, asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(4))
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, id=tenant_id, workspace_id="123")
        await make_account(session, tenant=tenant, id=asker_id)
        admin = await make_account(session, tenant=tenant, id=admin_id)
        await session.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": admin.id}
        )
        await make_platform_principal(
            session, platform="discord", external_id="99", tenant=tenant, account=admin
        )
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
        assert await record_delivery(
            session,
            tenant_id=tenant_id,
            request_id=request.id,
            recipient_account_id=asker_id,
            platform_user_id="requester",
            message_id="999",
        )
        await session.execute(
            text("""UPDATE github_access_requests
                    SET admin_card_message_id = '42', status = :status, expires_at = :expires
                    WHERE id = :id"""),
            {
                "id": request.id,
                "status": "open" if status in ("expired", "serialization") else status,
                "expires": datetime.now(UTC) - timedelta(seconds=1)
                if status == "expired"
                else request.expires_at,
            },
        )
    # The agent catalogue is the external read; approval and request reads use real rows.
    monkeypatch.setattr(  # patch-ok: stand in for the external agent catalogue
        module,
        "find_agent_by_derived_uuid",
        AsyncMock(return_value=SimpleNamespace(id="ag_helper", metadata={}, name="Helper")),
    )
    if status == "serialization":
        monkeypatch.setattr(  # patch-ok: inject a database abort; replacement only raises
            module, "approve_with_connect", AsyncMock(side_effect=ValueError(RETRY_TEXT))
        )
    member = SimpleNamespace(
        id=99,
        display_name="Admin",
        guild_permissions=SimpleNamespace(administrator=True, manage_guild=True),
    )
    guild = SimpleNamespace(
        id=123,
        name="Team",
        owner_id=99,
        get_member=lambda _id: member,
    )
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request.id}:connect:42"}
    interaction.message.id = 42
    interaction.channel_id = 200
    interaction.user.id = 99
    interaction.client.get_guild.return_value = guild
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.client.fetch_channel = AsyncMock()
    settings = cast(
        Settings,
        SimpleNamespace(
            github_app=SimpleNamespace(
                app_id="app",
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
    runtime = SimpleNamespace(
        sessionmaker=committing_sessionmaker,
        settings=settings,
        anthropic=None,
    )
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    interaction.response.defer.assert_awaited_once()
    expected = RETRY_TEXT if status == "serialization" else "This request is unavailable."
    assert expected in _said(interaction.edit_original_response.await_args.kwargs)
    interaction.response.edit_message.assert_not_awaited()
    interaction.followup.send.assert_not_awaited()
    interaction.client.fetch_channel.assert_not_awaited()
    async with committing_sessionmaker() as session:
        assert await session.scalar(text("SELECT count(*) FROM github_connect_invitations")) == 0


@pytest.mark.asyncio
async def test_shared_review_requires_live_admin_and_returns_ephemeral_detail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_id, tenant_id, account_id = (uuid.uuid4() for _ in range(3))
    request = SimpleNamespace(
        id=request_id,
        tenant_id=tenant_id,
        thread_id="200",
        admin_card_message_id="42",
        status="open",
        agent_name="Helper",
        repo_names=["private/connected", "private/unconnected"],
        required_ability="write",
    )
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(
        module, "get_tenant", AsyncMock(return_value=SimpleNamespace(external_id="123"))
    )
    principal = SimpleNamespace(account_id=account_id)
    monkeypatch.setattr(module, "find_platform_principal", AsyncMock(return_value=principal))
    monkeypatch.setattr(module, "get_delivery", AsyncMock(return_value=None))
    monkeypatch.setattr(
        module,
        "list_authorized_repos",
        AsyncMock(
            return_value=[
                SimpleNamespace(
                    repo_full_name="private/connected", status="active", installation_id=7
                ),
            ]
        ),
    )
    monkeypatch.setattr(
        module,
        "get_app_installation",
        AsyncMock(
            return_value=SimpleNamespace(
                repo_full_names=["private/connected"],
                github_repo_full_names=None,
                github_removed_at=None,
                suspended_at=None,
            )
        ),
    )
    admin = MagicMock(return_value=False)
    monkeypatch.setattr(module, "is_member_guild_admin", admin)
    sync = AsyncMock()
    monkeypatch.setattr(module, "sync_connect_admin", sync)
    guild = SimpleNamespace(owner_id=1, get_member=lambda _id: object())
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request_id}:review"}
    interaction.message.id = 42
    interaction.channel_id = 200
    interaction.user.id = 99
    interaction.client.get_guild.return_value = guild
    interaction.response.send_message = AsyncMock()
    interaction.response.defer = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    runtime = SimpleNamespace(sessionmaker=_Sessions())
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    assert "Only a server admin" in _said(interaction.edit_original_response.await_args.kwargs)
    sync.assert_not_awaited()
    admin.return_value = True
    interaction.edit_original_response.reset_mock()
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    interaction.response.defer.assert_awaited()
    sent = interaction.edit_original_response.await_args.kwargs
    assert "private/connected" in _said(sent)
    assert "private/unconnected" not in _said(sent)
    assert "1 other repo(s) not connected yet" in _said(sent)
    labels = {
        item.label for item in sent["view"].walk_children() if isinstance(item, discord.ui.Button)
    }
    assert labels >= {"Approve", "Decline", "Connect and add"}, (
        "the decisions ride inside the private card"
    )
    sync.assert_awaited_once()


@pytest.mark.asyncio
async def test_review_defers_before_fetch_member(monkeypatch: pytest.MonkeyPatch) -> None:
    request_id, tenant_id = uuid.uuid4(), uuid.uuid4()
    request = SimpleNamespace(
        id=request_id,
        tenant_id=tenant_id,
        thread_id="200",
        admin_card_message_id="42",
        status="open",
        agent_name="Helper",
        repo_names=[],
        required_ability="read",
    )
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(
        module, "get_tenant", AsyncMock(return_value=SimpleNamespace(external_id="123"))
    )
    monkeypatch.setattr(module, "find_platform_principal", AsyncMock(return_value=None))
    monkeypatch.setattr(module, "get_delivery", AsyncMock(return_value=None))
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request_id}:review"}
    interaction.message.id = 42
    interaction.channel_id = 200
    interaction.user.id = 99
    deferred = False

    async def defer(**_kw: object) -> None:
        nonlocal deferred
        deferred = True

    async def fetch_member(_id: int) -> object:
        assert deferred
        raise module.discord.NotFound(MagicMock(status=404, reason="Not Found"), {"code": 10007})

    interaction.response.defer = AsyncMock(side_effect=defer)
    interaction.edit_original_response = AsyncMock()
    interaction.client.get_guild.return_value = SimpleNamespace(
        owner_id=1,
        get_member=lambda _id: None,
        fetch_member=fetch_member,
    )
    assert await module.handle_request_card(interaction, SimpleNamespace(sessionmaker=_Sessions()))  # type: ignore[arg-type]
    interaction.edit_original_response.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("action", "cap_error"), [("hide", False), ("approve", False), ("approve", True)]
)
async def test_uncached_member_decision_edits_requester_thread_card(
    monkeypatch: pytest.MonkeyPatch, action: str, cap_error: bool
) -> None:
    request_id, tenant_id, account_id, agent_id = (uuid.uuid4() for _ in range(4))
    request = SimpleNamespace(
        id=request_id,
        tenant_id=tenant_id,
        thread_id="200",
        status="open",
        requester_account_id=account_id,
        agent_id=agent_id,
        ma_agent_id="ma_agent",
        agent_name="Helper",
    )
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(
        module, "get_tenant", AsyncMock(return_value=SimpleNamespace(external_id="123"))
    )
    monkeypatch.setattr(
        module,
        "find_platform_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=account_id)),
    )
    monkeypatch.setattr(
        module,
        "get_delivery",
        AsyncMock(
            return_value=SimpleNamespace(
                message_id="42",
                dismissed_at=None,
            )
        ),
    )
    monkeypatch.setattr(module, "is_member_guild_admin", MagicMock(return_value=True))
    monkeypatch.setattr(module, "dismiss_delivery", AsyncMock(return_value=True))
    monkeypatch.setattr(
        decisions,
        "approve_connected_request",
        AsyncMock(
            side_effect=InstallationLimitError(
                "Helper already uses repos from 12 GitHub accounts or orgs, "
                "the most one agent can hold. Remove one first."
            )
            if cap_error
            else None,
            return_value=True,
        ),
    )
    monkeypatch.setattr(module, "update_requester_card", AsyncMock())
    monkeypatch.setattr(
        module,
        "find_agent_by_derived_uuid",
        AsyncMock(
            return_value=SimpleNamespace(
                id="ma_agent",
                metadata={},
                name="Helper",
            )
        ),
    )
    monkeypatch.setattr(module, "decide_operation", MagicMock(return_value="allow"))
    member = SimpleNamespace(id=99)
    fetched = AsyncMock(return_value=member)
    guild = SimpleNamespace(owner_id=1, get_member=lambda _id: None, fetch_member=fetched)
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request_id}:{action}"}
    interaction.message.id = 42
    interaction.channel_id = 200
    interaction.user.id = 99
    interaction.client.get_guild.return_value = guild
    interaction.response.defer = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    interaction.followup.send = AsyncMock()
    runtime = SimpleNamespace(sessionmaker=_Sessions(), anthropic=object())
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    interaction.response.defer.assert_awaited_once_with(thinking=False)
    interaction.response.edit_message.assert_not_awaited()
    if cap_error:
        assert "Remove one first." in _said(interaction.followup.send.await_args.kwargs)
        interaction.edit_original_response.assert_not_awaited()
    else:
        assert _said(interaction.edit_original_response.await_args.kwargs)
        if action == "approve":
            assert "✓ Added. Helper is continuing." in _said(
                interaction.edit_original_response.await_args.kwargs
            )


@pytest.mark.asyncio
async def test_requester_link_defers_before_mint_and_card_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_id, tenant_id, account_id = (uuid.uuid4() for _ in range(3))
    request = SimpleNamespace(
        tenant_id=tenant_id,
        thread_id="200",
        requester_account_id=account_id,
        agent_name="ResearchBot",
        ma_agent_id="ma_agent",
    )
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(
        module, "get_tenant", AsyncMock(return_value=SimpleNamespace(external_id="123"))
    )
    monkeypatch.setattr(
        module,
        "find_platform_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=account_id)),
    )
    monkeypatch.setattr(
        module,
        "get_delivery",
        AsyncMock(return_value=SimpleNamespace(message_id="42", dismissed_at=None)),
    )
    events: list[str] = []

    async def defer(**kwargs: object) -> None:
        assert kwargs == {"ephemeral": True, "thinking": True}
        events.append("defer")

    async def mint(*_args: object, **_kwargs: object) -> str:
        events.append("mint")
        return "https://mcp.test/connect"

    async def resolve(*_args: object, **_kwargs: object):  # type: ignore[no-untyped-def]
        events.append("resolve")
        return build_connect_card(
            agent_name="ResearchBot",
            identity_enabled=True,
            avatar_url=None,
            public_base_url="https://mcp.test",
        )

    async def followup(**kwargs: object) -> None:
        assert kwargs["ephemeral"] is True
        events.append("followup")

    monkeypatch.setattr(module, "mint_link", mint)
    monkeypatch.setattr(module, "resolve_connect_card", resolve)
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_request:{request_id}:link"}
    interaction.message.id = 42
    interaction.channel_id = 200
    interaction.guild_id = 123
    interaction.user.id = 99
    interaction.response.defer = AsyncMock(side_effect=defer)
    interaction.response.send_message = AsyncMock()
    interaction.followup.send = AsyncMock(side_effect=followup)
    runtime = SimpleNamespace(
        sessionmaker=_Sessions(),
        settings=SimpleNamespace(mcp=SimpleNamespace(app_root_url="https://mcp.test")),
    )
    assert await module.handle_request_card(interaction, runtime)  # type: ignore[arg-type]
    assert events == ["defer", "mint", "resolve", "followup"]
    interaction.response.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_requester_thread_card_is_edited_into_a_card_with_its_buttons_inside(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The asker's thread card (an embed before cards) becomes a card on its next edit."""
    request_id, account_id = uuid.uuid4(), uuid.uuid4()
    request = SimpleNamespace(
        id=request_id, tenant_id=uuid.uuid4(), thread_id="200", requester_account_id=account_id
    )
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(
        module, "get_delivery", AsyncMock(return_value=SimpleNamespace(message_id="42"))
    )
    thread = MagicMock(spec=discord.Thread)
    card = thread.get_partial_message.return_value
    card.edit = AsyncMock()
    client = MagicMock()
    client.fetch_channel = AsyncMock(return_value=thread)

    await module.update_requester_card(
        client,
        SimpleNamespace(sessionmaker=_Sessions()),  # type: ignore[arg-type]
        request_id,
        text=decisions.WAITING.text,
        can_cancel=True,
    )

    thread.get_partial_message.assert_called_once_with(42)
    kwargs = card.edit.await_args.kwargs
    assert decisions.WAITING.text.partition("\n")[0] in _said(kwargs)
    (container,) = kwargs["view"].to_components()
    assert container.get("accent_color") is None, "no stripe"
    buttons = [i for i in kwargs["view"].walk_children() if isinstance(i, discord.ui.Button)]
    assert [b.custom_id for b in buttons] == [f"github_request:{request_id}:cancel"], (
        "the persistent button rides inside the card"
    )
