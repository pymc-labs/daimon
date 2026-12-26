"""One gate at the way in: nothing from a Slack workspace that the allowed list refuses is handled."""

from __future__ import annotations

import asyncio
import dataclasses
import time
import uuid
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
from sqlalchemy import text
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


def _removal(kind: str, team: str) -> tuple[str, dict[str, Any]]:
    event: dict[str, Any] = {"type": kind}
    if kind == "tokens_revoked":
        event["tokens"] = {"bot": ["U1"]}
    return "events_api", {"team_id": team, "event": event, "event_time": int(time.time()) + 60}


async def _store_token(sm: async_sessionmaker[AsyncSession], team: str) -> None:
    from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token

    async with sm.begin() as session:
        await upsert_slack_bot_token(
            session, team_id=team, encrypted_token=b"x", expires_at=None, refresh_token=None
        )


async def _tokens(sm: async_sessionmaker[AsyncSession]) -> int:
    from daimon.core.stores.slack_bot_tokens import count_slack_bot_tokens

    async with sm() as session:
        return await count_slack_bot_tokens(session)


@pytest.mark.parametrize("kind", ["app_uninstalled", "tokens_revoked"])
async def test_a_removal_cleans_up_a_retired_workspace_without_restarting_its_clock(
    db_session_factory: async_sessionmaker[AsyncSession], kind: str
) -> None:
    from daimon.core.ma_identity import derive_tenant_uuid
    from daimon.core.stores.tenants import get_tenant

    await _world(db_session_factory)
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=_RETIRED)
    await _mark_retired(db_session_factory, tenant_id)
    await _store_token(db_session_factory, _RETIRED)
    async with db_session_factory() as session:
        before = await get_tenant(session, tenant_id)
    app, socket = _app(db_session_factory, (_LISTED,)), _Socket()
    req_type, payload = _removal(kind, _RETIRED)
    await app.on_request(socket, SocketModeRequest(req_type, "env", payload))  # type: ignore[arg-type]
    await _drain(app)
    assert await _tokens(db_session_factory) == 0, "the token is cleaned up"
    async with db_session_factory() as session:
        after = await get_tenant(session, tenant_id)
    assert before is not None and after is not None
    assert (after.archived_at, after.retired_at) == (before.archived_at, before.retired_at)


async def test_a_removal_works_for_a_live_unlisted_workspace_when_the_read_fails(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.ma_identity import derive_tenant_uuid
    from daimon.core.stores.tenants import get_tenant

    await _world(db_session_factory)
    await _store_token(db_session_factory, _LIVE)
    app, socket = _app(db_session_factory, (_LISTED,)), _Socket()
    req_type, payload = _removal("app_uninstalled", _LIVE)
    broken = AsyncMock(side_effect=ConnectionError("pool gone"))
    with patch("daimon.adapters.slack.app.get_tenant_liveness", new=broken):
        await app.on_request(socket, SocketModeRequest(req_type, "env", payload))  # type: ignore[arg-type]
        await _drain(app)
    assert await _tokens(db_session_factory) == 0
    async with db_session_factory() as session:
        row = await get_tenant(session, derive_tenant_uuid(platform="slack", workspace_id=_LIVE))
    assert row is not None and row.archived_at is not None


async def test_a_member_revoking_their_own_token_is_still_dropped_for_a_refused_workspace(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory)
    await _store_token(db_session_factory, _RETIRED)
    app, socket = _app(db_session_factory, (_LISTED,)), _Socket()
    payload = {
        "team_id": _RETIRED,
        "event": {"type": "tokens_revoked", "tokens": {"oauth": ["U1"]}},
    }
    await app.on_request(socket, SocketModeRequest("events_api", "env", payload))  # type: ignore[arg-type]
    await _drain(app)
    assert await _tokens(db_session_factory) == 1


async def test_a_string_user_does_not_break_the_gate(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    app = _app(db_session_factory, (_LISTED,))
    assert await app._workspace_refused({"user": "U1"}) in {True, False}  # pyright: ignore[reportPrivateUsage]


async def _mark_retired(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> None:
    """Mark an archived workspace retired, as `daimon tenants retire` does when it finishes."""
    async with sessionmaker.begin() as session:
        await session.execute(
            text("UPDATE tenants SET retired_at = now() WHERE id = :id"), {"id": tenant_id}
        )


async def test_a_mention_is_still_counted_while_the_gate_reads(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A shutdown while the gate reads must wait for the mention, which Slack will not resend."""
    app, socket = _app(db_session_factory, (_LISTED,)), _Socket()
    reading, release = asyncio.Event(), asyncio.Event()

    async def slow_gate(_payload: dict[str, Any]) -> bool:
        reading.set()
        await release.wait()
        return False

    handled = AsyncMock()
    req_type, payload = _mention(_LIVE)
    with (
        patch.object(app, "_workspace_refused", new=slow_gate),
        patch.object(SlackApp, "_handle_app_mention", new=handled),
        patch("daimon.adapters.slack.app.remember_payload_names", new=MagicMock()),
    ):
        task = asyncio.create_task(
            app.on_request(socket, SocketModeRequest(req_type, "env", payload))  # type: ignore[arg-type]
        )
        await reading.wait()
        assert app._mention_acks_pending == 1, "a drain now sees the mention"  # pyright: ignore[reportPrivateUsage]
        release.set()
        await task
        await _drain(app)
    assert app._mention_acks_pending == 0  # pyright: ignore[reportPrivateUsage]
    handled.assert_called_once()
