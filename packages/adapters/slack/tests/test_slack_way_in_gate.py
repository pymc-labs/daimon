"""One gate at the way in: nothing from a Slack workspace that the allowed list refuses is handled."""

from __future__ import annotations

import dataclasses
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.builders import provision_workspace
from daimon.testing.shared_helpers import drain as _drain
from daimon.testing.turn_fakes import deps_for
from pydantic import SecretStr
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_LISTED = "TLISTED1"
_RETIRED = "TRETIRED"
_LIVE = "TLIVE001"


@dataclasses.dataclass
class _Socket:
    sent: list[SocketModeResponse] = dataclasses.field(default_factory=list[SocketModeResponse])

    async def send_socket_mode_response(self, response: SocketModeResponse) -> None:
        self.sent.append(response)


def _app(sm: async_sessionmaker[AsyncSession], listed: tuple[str, ...] | None) -> SlackApp:
    settings = MagicMock()
    settings.crypto.keys = (SecretStr("dummykey"),)
    settings.slack.max_concurrent_turns_per_tenant = 3
    settings.allowed_workspaces = AllowedWorkspacesSettings(slack=listed)
    return SlackApp(
        runtime=SlackRuntime(
            settings=settings,
            anthropic=MagicMock(spec=AsyncAnthropic),
            sessionmaker=sm,
            billing_config=None,
            http_client=MagicMock(spec=httpx.AsyncClient),
            resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]
            turn_deps=deps_for(),
        )
    )


async def _world(sm: async_sessionmaker[AsyncSession]) -> None:
    retired = await provision_workspace(sm, _RETIRED, platform="slack")
    # `daimon tenants retire` keeps the install and its token; only the tenant is archived.
    await set_provision_status(sm, tenant_id=retired.tenant_id, archive=True)
    await provision_workspace(sm, _LIVE, platform="slack")


def _mention(team: str) -> tuple[str, dict[str, Any]]:
    return "events_api", {
        "team_id": team,
        "event": {"type": "app_mention", "user": "U1", "channel": "C1", "ts": "1.1", "text": "hi"},
    }


def _slash(team: str) -> tuple[str, dict[str, Any]]:
    return "slash_commands", {"team_id": team, "command": "/billing", "user_id": "U1"}


def _button(team: str) -> tuple[str, dict[str, Any]]:
    return "interactive", {
        "type": "block_actions",
        "team": {"id": team},
        "user": {"id": "U1"},
        "actions": [{"action_id": "billing_redeem_open", "type": "button"}],
    }


def _submission(team: str) -> tuple[str, dict[str, Any]]:
    return "interactive", {
        "type": "view_submission",
        "team": {"id": team},
        "user": {"id": "U1"},
        "view": {"callback_id": "billing_redeem", "id": "V", "private_metadata": "{}"},
    }


_KINDS = {"mention": _mention, "slash": _slash, "button": _button, "form": _submission}


@pytest.mark.parametrize("kind", sorted(_KINDS))
async def test_a_retired_workspace_with_a_token_is_handled_by_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], kind: str
) -> None:
    await _world(db_session_factory)
    app, socket = _app(db_session_factory, (_LISTED,)), _Socket()
    handled = AsyncMock()
    names = MagicMock()
    with (
        patch("daimon.adapters.slack.app.remember_payload_names", new=names),
        patch.object(SlackApp, "_handle_app_mention", new=handled),
        patch.object(SlackApp, "_submitter_check", new=AsyncMock(side_effect=handled)),
        patch("daimon.adapters.slack.app.handle_billing_command", new=handled),
        patch("daimon.adapters.slack.app.handle_redeem_open", new=handled),
        patch("daimon.adapters.slack.app.run_redeem_submission", new=handled),
        patch("daimon.adapters.slack.app.resolve_web_client", new=handled),
    ):
        for team, expected in ((_RETIRED, False), (_LIVE, True)):
            handled.reset_mock()
            names.reset_mock()
            req_type, payload = _KINDS[kind](team)
            await app.on_request(socket, SocketModeRequest(req_type, "env", payload))  # type: ignore[arg-type]
            await _drain(app)
            assert (names.called or handled.called) is expected, (team, kind)
    assert len(socket.sent) == 2, "both are acked, so Slack does not retry"


async def test_with_no_list_nothing_is_read(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    app = _app(db_session_factory, None)
    with patch("daimon.adapters.slack.app.get_tenant_liveness", new=AsyncMock()) as read:
        assert not await app._workspace_refused(_mention("TANY")[1])  # pyright: ignore[reportPrivateUsage]
    read.assert_not_called()


async def test_an_unreadable_row_refuses_an_unlisted_workspace_and_never_a_listed_one(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    app = _app(db_session_factory, (_LISTED,))
    broken = AsyncMock(side_effect=ConnectionError("pool gone"))
    with patch("daimon.adapters.slack.app.get_tenant_liveness", new=broken):
        assert await app._workspace_refused(_mention(_LIVE)[1])  # pyright: ignore[reportPrivateUsage]
        assert not await app._workspace_refused(_mention(_LISTED)[1])  # pyright: ignore[reportPrivateUsage]
