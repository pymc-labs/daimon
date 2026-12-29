"""An admin cannot act on a saved request waiting for the person."""

from __future__ import annotations

import json
import re
import uuid

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.slack.agent_setup import github_requests as module
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores.github_access_requests import get_request, record_delivery, request_access
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.adapters.slack.tests.conftest import FakeSlackWebClient
from packages.adapters.slack.tests.harness import build_slack_runtime


@pytest.mark.parametrize("decision", ["approve", "connect", "decline"])
@pytest.mark.parametrize("surface", ["modal", "requester", "new_admin"])
async def test_person_wait_admin_action_uses_existing_private_refusal(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: FakeSlackWebClient,
    decision: str,
    surface: str,
) -> None:
    runtime = build_slack_runtime(Fernet.generate_key().decode(), committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T1")
        asker = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        await session.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": admin.id}
        )
        if surface != "new_admin":
            await make_platform_principal(
                session, platform="slack", external_id="U1", tenant=tenant, account=admin
            )
        await upsert_slack_bot_token(
            session,
            team_id="T1",
            encrypted_token=encrypt_token(runtime.fernet, "xoxb-test"),
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=admin.id if surface == "requester" else asker.id,
            requester_platform_user_id="U1" if surface == "requester" else "U2",
            platform="slack",
            parent_channel_id="C1",
            thread_id="123.0",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=surface == "requester",
            waits_for="person",
        )
        if surface == "requester":
            assert await record_delivery(
                session,
                tenant_id=tenant.id,
                request_id=request.id,
                recipient_account_id=admin.id,
                platform_user_id="U1",
                message_id="999",
            )
        await session.execute(
            text(
                "UPDATE github_access_requests SET admin_card_message_id = '123.456' WHERE id = :id"
            ),
            {"id": request.id},
        )
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        re.compile(r"https://slack\.com/api/users\.info.*"),
        payload={
            "ok": True,
            "user": {
                "id": "U1",
                "team_id": "T1",
                "deleted": False,
                "is_bot": False,
                "is_admin": True,
            },
        },
        repeat=True,
    )
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        "https://slack.com/api/chat.postEphemeral",
        payload={"ok": True, "message_ts": "123.789"},
        repeat=True,
    )
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        "https://slack.com/api/views.update",
        payload={"ok": True, "view": {"id": "V1"}},
        repeat=True,
    )
    payload = {
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "channel": {"id": "C1"},
        "actions": [{"action_id": "github_request__decision", "value": f"{request.id}:{decision}"}],
    }
    if surface == "requester":
        payload["container"] = {"message_ts": "999"}
    else:
        payload["view"] = {
            "id": "V1",
            "private_metadata": json.dumps({"channel_id": "C1", "message_id": "123.456"}),
        }
    await module.handle_action(runtime, payload)
    calls = fake_slack_web_client.mock.requests
    posted = [
        call
        for (method, url), attempts in calls.items()
        if method == "POST" and url.path.endswith("/chat.postEphemeral")
        for call in attempts
    ]
    updated = [
        call
        for (method, url), attempts in calls.items()
        if method == "POST" and url.path.endswith("/views.update")
        for call in attempts
    ]
    if surface == "requester":
        assert len(posted) == 1 and not updated
        assert "This request isn't waiting for an admin." in str(posted[0])
        assert "123.0" in str(posted[0])
    else:
        assert len(updated) == 1 and not posted
        assert "This request isn't waiting for an admin." in str(updated[0])
    assert all(not url.path.endswith("/chat.postMessage") for _, url in calls)
    assert all(not url.path.endswith("/chat.update") for _, url in calls)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "open"
        if surface == "new_admin":
            assert not await session.scalar(
                text(
                    "SELECT count(*) FROM platform_principals WHERE tenant_id = :tenant_id AND external_id = 'U1'"
                ),
                {"tenant_id": tenant.id},
            )
        assert not await session.scalar(
            text("SELECT count(*) FROM github_connect_invitations WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant.id},
        )
