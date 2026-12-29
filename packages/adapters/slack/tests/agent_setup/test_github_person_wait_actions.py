"""An admin cannot act on a saved request waiting for the person."""

from __future__ import annotations

import json
import re
import uuid

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.slack.agent_setup import github_requests as module
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores.github_access_requests import get_request, request_access
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import text

from packages.adapters.slack.tests.harness import build_slack_runtime


@pytest.mark.parametrize("decision", ["approve", "connect", "decline"])
async def test_person_wait_admin_action_keeps_review_modal(
    committing_sessionmaker, fake_slack_web_client, decision: str
) -> None:
    runtime = build_slack_runtime(Fernet.generate_key().decode(), committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T1")
        asker = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        await session.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": admin.id}
        )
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
            requester_account_id=asker.id,
            requester_platform_user_id="U2",
            platform="slack",
            parent_channel_id="C1",
            thread_id="123.0",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
        await session.execute(
            text(
                "UPDATE github_access_requests SET admin_card_message_id = '123.456' WHERE id = :id"
            ),
            {"id": request.id},
        )
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.get(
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
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postEphemeral",
        payload={"ok": True, "message_ts": "123.789"},
        repeat=True,
    )
    payload = {
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "channel": {"id": "C1"},
        "view": {
            "id": "V1",
            "private_metadata": json.dumps({"channel_id": "C1", "message_id": "123.456"}),
        },
        "actions": [{"action_id": "github_request__decision", "value": f"{request.id}:{decision}"}],
    }
    await module.handle_action(runtime, payload)
    calls = fake_slack_web_client.mock.requests
    posted = [
        call
        for (method, url), attempts in calls.items()
        if method == "POST" and url.path.endswith("/chat.postEphemeral")
        for call in attempts
    ]
    assert len(posted) == 1
    assert "This request isn't waiting for an admin." in str(posted[0].kwargs)
    assert all(not url.path.endswith("/views.update") for _, url in calls)
    assert all(not url.path.endswith("/chat.postMessage") for _, url in calls)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "open"
        assert not await session.scalar(
            text("SELECT count(*) FROM github_connect_invitations WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant.id},
        )
