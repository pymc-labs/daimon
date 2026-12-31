"""Shared GitHub request cards disclose details only in a verified modal."""

from __future__ import annotations

import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.tools.github_request_delivery import _slack_blocks
from daimon.adapters.slack.agent_setup import github_requests as module
from daimon.core import github_request_decisions as decisions
from daimon.core.config import Settings
from daimon.core.github_connect_cards import build_connect_card
from daimon.core.github_request_cards import RequestCard
from daimon.core.github_request_decisions import RETRY_TEXT
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.github_access import InstallationLimitError
from daimon.core.stores.github_access_requests import record_delivery, request_access
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class _Sessions:
    @asynccontextmanager
    async def __call__(self):  # type: ignore[no-untyped-def]
        yield object()

    @asynccontextmanager
    async def begin(self):  # type: ignore[no-untyped-def]
        yield object()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["expired", "declined", "serialization"])
@pytest.mark.parametrize("surface", ["modal", "ephemeral"])
async def test_refused_connect_decision_answers_without_link_or_requester_edit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    surface: str,
) -> None:
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id="T1")
    asker_id, admin_id, agent_id = (uuid.uuid4() for _ in range(3))
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, id=tenant_id, platform="slack", workspace_id="T1")
        await make_account(session, tenant=tenant, id=asker_id)
        admin = await make_account(session, tenant=tenant, id=admin_id)
        await session.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": admin.id}
        )
        await make_platform_principal(
            session, platform="slack", external_id="U1", tenant=tenant, account=admin
        )
        request = await request_access(
            session,
            tenant_id=tenant_id,
            requester_account_id=asker_id,
            requester_platform_user_id="requester",
            platform="slack",
            parent_channel_id="C1",
            thread_id="123.0",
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
        assert await record_delivery(
            session,
            tenant_id=tenant_id,
            request_id=request.id,
            recipient_account_id=admin_id,
            platform_user_id="U1",
            message_id="123.456",
        )
        await session.execute(
            text("""UPDATE github_access_requests
                    SET admin_card_message_id = '123.456', status = :status, expires_at = :expires
                    WHERE id = :id"""),
            {
                "id": request.id,
                "status": "open" if status in ("expired", "serialization") else status,
                "expires": datetime.now(UTC) - timedelta(seconds=1)
                if status == "expired"
                else request.expires_at,
            },
        )
    client = SimpleNamespace(
        views_update=AsyncMock(),
        chat_postEphemeral=AsyncMock(return_value={"message_ts": "123.789"}),
        chat_postMessage=AsyncMock(),
    )
    monkeypatch.setattr(  # patch-ok: substitute the Slack network client
        module,
        "resolve_web_client",
        AsyncMock(return_value=client),
    )
    monkeypatch.setattr(  # patch-ok: substitute Slack's live platform role read
        module,
        "resolve_is_platform_admin",
        AsyncMock(return_value=True),
    )
    if status == "serialization":
        monkeypatch.setattr(  # patch-ok: inject a database abort; replacement only raises
            module, "approve_with_connect", AsyncMock(side_effect=ValueError(RETRY_TEXT))
        )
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
    runtime = SimpleNamespace(sessionmaker=committing_sessionmaker, settings=settings)
    payload = {
        "team": {"id": "T1", "name": "Team"},
        "user": {"id": "U1", "name": "Admin"},
        "actions": [{"action_id": "github_request__decision", "value": f"{request.id}:connect"}],
    }
    if surface == "modal":
        payload["view"] = {
            "id": "V1",
            "private_metadata": json.dumps(
                {"request_id": str(request.id), "channel_id": "C1", "message_id": "123.456"}
            ),
        }
    else:
        payload["channel"] = {"id": "C1"}
        payload["container"] = {"message_ts": "123.456"}
    await module.handle_action(runtime, payload)  # type: ignore[arg-type]
    if surface == "modal":
        client.views_update.assert_awaited_once()
        view = client.views_update.await_args.kwargs["view"]
        expected = RETRY_TEXT if status == "serialization" else "This request is unavailable."
        assert expected in str(view["blocks"])
        assert not any(block["type"] == "actions" for block in view["blocks"])
        client.chat_postEphemeral.assert_not_awaited()
    else:
        client.views_update.assert_not_awaited()
        client.chat_postEphemeral.assert_awaited_once()
        assert client.chat_postEphemeral.await_args.kwargs["user"] == "U1"
        expected = RETRY_TEXT if status == "serialization" else "This request is unavailable."
        assert expected in str(client.chat_postEphemeral.await_args.kwargs)
    client.chat_postMessage.assert_not_awaited()
    async with committing_sessionmaker() as session:
        assert await session.scalar(text("SELECT count(*) FROM github_connect_invitations")) == 0


@pytest.mark.asyncio
async def test_review_requires_card_ts_and_live_admin(monkeypatch: pytest.MonkeyPatch) -> None:
    request_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    request = SimpleNamespace(
        id=request_id,
        tenant_id=tenant_id,
        parent_channel_id="C1",
        thread_id="123.0",
        requester_account_id=uuid.uuid4(),
        admin_card_message_id="123.456",
        status="open",
        agent_name="Helper",
        repo_names=["private/connected", "private/unconnected"],
        required_ability="write",
    )
    client = SimpleNamespace(views_open=AsyncMock())
    ephemeral = AsyncMock()
    admin = AsyncMock(return_value=False)
    monkeypatch.setattr(module, "derive_tenant_uuid", lambda **_kw: tenant_id)
    monkeypatch.setattr(module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(module, "find_platform_principal", AsyncMock(return_value=None))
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
    monkeypatch.setattr(module, "resolve_is_platform_admin", admin)
    monkeypatch.setattr(module, "post_ephemeral", ephemeral)
    payload = {
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "channel": {"id": "C1"},
        "message": {"ts": "wrong"},
        "trigger_id": "trigger",
        "actions": [{"action_id": "github_request__review", "value": str(request_id)}],
    }
    runtime = SimpleNamespace(sessionmaker=_Sessions())
    await module.handle_action(runtime, payload)  # type: ignore[arg-type]
    admin.assert_not_awaited()
    client.views_open.assert_not_awaited()
    payload["message"] = {"ts": "123.456"}
    await module.handle_action(runtime, payload)  # type: ignore[arg-type]
    client.views_open.assert_not_awaited()
    assert "Only a workspace admin" in ephemeral.await_args.kwargs["text"]
    admin.return_value = True
    await module.handle_action(runtime, payload)  # type: ignore[arg-type]
    client.views_open.assert_awaited_once()
    view = client.views_open.await_args.kwargs["view"]
    assert "private/connected" in str(view["blocks"])
    assert "private/unconnected" not in str(view["blocks"])
    assert "1 other repo(s) not connected yet" in str(view["blocks"])
    assert {
        element["text"]["text"]
        for block in view["blocks"]
        if block["type"] == "actions"
        for element in block["elements"]
    } == {"Approve", "Decline", "Connect and add"}
    assert view["private_metadata"]
    assert "private/connected" not in str(payload)
    client.views_update = AsyncMock()
    modal_payload = {
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "view": {
            "id": "V1",
            "private_metadata": json.dumps(
                {
                    "request_id": str(request_id),
                    "channel_id": "C1",
                    "message_id": "wrong",
                }
            ),
        },
        "actions": [{"action_id": "github_request__decision", "value": f"{request_id}:approve"}],
    }
    await module.handle_action(runtime, modal_payload)  # type: ignore[arg-type]
    client.views_update.assert_awaited_once()
    assert "unavailable" in str(client.views_update.await_args.kwargs["view"])

    client.views_update.reset_mock()
    monkeypatch.setattr(
        module,
        "find_platform_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=uuid.uuid4())),
    )
    monkeypatch.setattr(module, "get_delivery", AsyncMock(return_value=None))
    monkeypatch.setattr(
        decisions,
        "approve_connected_request",
        AsyncMock(
            side_effect=InstallationLimitError(
                "Helper already uses repos from 12 GitHub accounts or orgs, "
                "the most one agent can hold. Remove one first."
            )
        ),
    )
    modal_payload["view"]["private_metadata"] = json.dumps(  # type: ignore[index]
        {"request_id": str(request_id), "channel_id": "C1", "message_id": "123.456"}
    )
    await module.handle_action(runtime, modal_payload)  # type: ignore[arg-type]
    assert "Remove one first." in str(client.views_update.await_args.kwargs["view"])


@pytest.mark.asyncio
@pytest.mark.parametrize("decision", ["cancel", "approve"])
async def test_ephemeral_requester_buttons_use_container_ts(
    monkeypatch: pytest.MonkeyPatch, decision: str
) -> None:
    request_id, tenant_id, account_id = (uuid.uuid4() for _ in range(3))
    request = SimpleNamespace(
        id=request_id,
        tenant_id=tenant_id,
        parent_channel_id="C1",
        thread_id="123.0",
        requester_account_id=account_id,
        requester_platform_user_id="U1",
        status="open",
        agent_name="Helper",
    )
    delivery = SimpleNamespace(message_id="123.456", dismissed_at=None)
    client = SimpleNamespace(chat_postEphemeral=AsyncMock(return_value={"message_ts": "123.789"}))
    monkeypatch.setattr(module, "derive_tenant_uuid", lambda **_kw: tenant_id)
    monkeypatch.setattr(module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(module, "lookup_request", AsyncMock(return_value=request))
    monkeypatch.setattr(
        module,
        "find_platform_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=account_id)),
    )
    monkeypatch.setattr(module, "get_delivery", AsyncMock(return_value=delivery))
    monkeypatch.setattr(module, "resolve_is_platform_admin", AsyncMock(return_value=True))
    monkeypatch.setattr(module, "cancel_request", AsyncMock(return_value=True))
    monkeypatch.setattr(decisions, "approve_connected_request", AsyncMock(return_value=True))
    monkeypatch.setattr(module, "lock_delivery_slot", AsyncMock())
    record = AsyncMock(return_value=True)
    monkeypatch.setattr(module, "record_reposted_requester_card", record)
    runtime = SimpleNamespace(sessionmaker=_Sessions())
    payload = {
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "channel": {"id": "C1"},
        "container": {"message_ts": "123.456"},
        "actions": [{"action_id": "github_request__decision", "value": f"{request_id}:{decision}"}],
    }
    await module.handle_action(runtime, payload)  # type: ignore[arg-type]
    if decision == "cancel":
        module.cancel_request.assert_awaited_once()  # type: ignore[attr-defined]
    else:
        decisions.approve_connected_request.assert_awaited_once()  # type: ignore[attr-defined]
        assert "✓ Added. Helper is continuing." in str(client.chat_postEphemeral.await_args.kwargs)
    # Re-posting the requester card replaces the bound timestamp.
    await module.update_requester_card(
        runtime,
        client,
        tenant_id=tenant_id,
        request_id=request_id,
        text="Your GitHub link stopped working. Link again?",
        can_cancel=True,
        link_url="https://example.test/link",
    )  # type: ignore[arg-type]
    assert record.await_args.kwargs["message_id"] == "123.789"
    blocks = client.chat_postEphemeral.await_args.kwargs["blocks"]
    assert "Get a new link" in str(blocks)
    assert "Cancel request" in str(blocks)


def test_slack_review_modal_escapes_only_mrkdwn_control_characters() -> None:
    view = module._review_modal(  # type: ignore[attr-defined]
        uuid.uuid4(),
        channel_id="C1",
        message_id="1",
        agent_name='A" & <B>',
        repo_names=["owner/repo"],
        other_repo_count=1,
        ability="Read only",
    )
    text = view["blocks"][0]["text"]["text"]
    assert 'A" &amp; &lt;B&gt;' in text


@pytest.mark.asyncio
async def test_slack_review_modal_connect_button_has_link_emoji() -> None:
    client = SimpleNamespace(views_update=AsyncMock())
    await module._replace_modal(  # type: ignore[attr-defined]
        client,
        {"view": {"id": "V1", "private_metadata": "{}"}},
        "Ready.",
        url="https://example.test/link",
        card=build_connect_card(
            agent_name="ResearchBot",
            identity_enabled=False,
            avatar_url=None,
            public_base_url="https://mcp.test",
        ),
    )
    view = client.views_update.await_args.kwargs["view"]
    assert next(block for block in view["blocks"] if block["type"] == "actions")["elements"][0][
        "text"
    ] == {
        "type": "plain_text",
        "text": "🔗 Connect GitHub",
        "emoji": True,
    }


@pytest.mark.asyncio
async def test_ephemeral_try_again_is_a_link_button_without_message_payload() -> None:
    request_id = uuid.uuid4()
    blocks = _slack_blocks(
        RequestCard("Your GitHub link expired.", "Try again"),
        request_id=request_id,
        link_url="https://example.test/link",
    )
    assert "Try again" in str(blocks)
    assert "https://example.test/link" in str(blocks)
    payload = {
        "container": {"message_ts": "123.456"},
        "actions": [{"action_id": "github_request__link"}],
    }
    # Slack opens the URL itself; this callback has no state mutation.
    await module.handle_action(SimpleNamespace(), payload)  # type: ignore[arg-type]
