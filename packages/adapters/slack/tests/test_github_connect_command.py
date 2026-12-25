"""Private Slack GitHub connect command presentation."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.slack import github_connect as github_command
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.testing.shared_helpers import Sessions as _Sessions
from pydantic import SecretStr


@pytest.mark.asyncio
@pytest.mark.parametrize("pool_timeout", [False, True])
async def test_connect_returns_ephemeral_url_button(
    monkeypatch: pytest.MonkeyPatch, pool_timeout: bool
) -> None:
    from daimon.testing.db import fail_agent_checkout
    from daimon.testing.slack_notices import shown_text
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    client = SimpleNamespace(
        users_info=AsyncMock(return_value={"user": {"team_id": "T1"}}),
        chat_postEphemeral=AsyncMock(),
    )
    runtime = SimpleNamespace(
        settings=SimpleNamespace(
            mcp=SimpleNamespace(app_root_url="https://mcp.test"),
            web=None,
            github_app=SimpleNamespace(
                app_id="1",
                app_slug="app",
                private_key="key",
                client_id="client",
                client_secret="secret",
            ),
            crypto=SimpleNamespace(keys=[SecretStr(Fernet.generate_key().decode())]),
        ),
        anthropic=object(),
        sessionmaker=_Sessions(),
    )
    monkeypatch.setattr(github_command, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(github_command, "resolve_is_platform_admin", AsyncMock(return_value=True))
    checkouts: list[str] = []
    if pool_timeout:
        runtime.anthropic = None
        checkouts = fail_agent_checkout(monkeypatch, "list", PoolTimeoutError())
    else:
        monkeypatch.setattr(
            github_command,
            "list_agents_by_tenant",
            AsyncMock(return_value=[SimpleNamespace(name="ResearchBot", id="ma-agent")]),
        )
    monkeypatch.setattr(github_command, "require_app_eligible_agent", AsyncMock())
    monkeypatch.setattr(
        github_command,
        "get_or_create_platform_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=uuid.uuid4())),
    )
    monkeypatch.setattr(github_command, "set_role", AsyncMock())
    monkeypatch.setattr(github_command, "mint_invitation", AsyncMock(return_value="private-token"))
    audit = AsyncMock()
    monkeypatch.setattr(github_command, "append_event", audit)
    await github_command.handle_github_command(
        cast(SlackRuntime, runtime),
        {
            "team_id": "T1",
            "user_id": "U1",
            "channel_id": "C1",
            "text": "connect ResearchBot",
            "response_url": "https://hooks.slack.com/services/test",
        },
    )
    client.chat_postEphemeral.assert_awaited_once()
    kwargs = client.chat_postEphemeral.await_args.kwargs
    assert kwargs["channel"] == "C1" and kwargs["user"] == "U1"
    if pool_timeout:
        assert checkouts == ["list"]
        assert shown_text(kwargs) == "GitHub setup is unavailable. Try again."
        github_command.mint_invitation.assert_not_awaited()
        audit.assert_not_awaited()
        return
    assert "https://" not in kwargs["text"]
    assert kwargs["attachments"][0]["color"] == "#0C1F40"
    button = next(
        block for block in kwargs["attachments"][0]["blocks"] if block["type"] == "actions"
    )["elements"][0]
    assert button["text"] == {"type": "plain_text", "text": "🔗 Connect GitHub", "emoji": True}
    assert button["url"] == "https://mcp.test/oauth/github/connect/private-token"
    assert audit.await_args.kwargs["reason"] == "admin link minted"
    assert audit.await_args.kwargs["platform"] == "slack"
    assert github_command.mint_invitation.await_args.kwargs["encrypted_origin_followup"]
