"""Tests for SlackApp.

Covers:
- Task 1: ack-first dispatch, teardown routing, drain_and_close
- Task 2: dedup gate, per-event token resolve, Slack Connect rejection,
          structural per_event_client assertion
- Task 3 (Plan 06): orchestration — session continuity, watermark, ⌛/coalesce,
          tenant cap
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import pathlib
import re
import uuid
from collections.abc import Callable, Coroutine, Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import anthropic
import httpx
import pytest
import structlog.testing
from aioresponses import CallbackResult, aioresponses
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from cryptography.fernet import Fernet
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack.admin import SlackRequester
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.boot_sweep import retire_orphaned_turns
from daimon.adapters.slack.lifecycle import SlackTurnLifecycle
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core import allowance_limits
from daimon.core.config import OutboundSettings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import DaimonError, TurnError
from daimon.core.features.service import set_workspace_feature
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.scope import DeploymentDefault
from daimon.core.session_snapshot import (
    SessionSnapshot,
    desired_snapshot,
    fingerprint_identity,
    fingerprint_mutable,
)
from daimon.core.stores import tenant_ledger, usage_events
from daimon.core.stores.domain import FeatureTarget, Role, ThreadSessionRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.slack_bot_tokens import get_slack_bot_token, upsert_slack_bot_token
from daimon.core.stores.tenants import get_tenant, set_turn_cap
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    get_live_thread_session,
    list_orphaned_turns,
)
from daimon.core.stores.turn_card_intents import list_recoverable_turn_card_intents
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.ceiling import TURN_CEILING_S, ceiling_error
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.output import OutputAuthorization
from daimon.core.turn.posture import Billed, BillingPosture
from daimon.core.turn.prepare import ContinuityOutcome
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState
from daimon.testing.builders import provision_workspace
from daimon.testing.db_faults import database_refuses
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from daimon.testing.settings_mock import mock_settings
from daimon.testing.shared_helpers import FakeSocketClient as _FakeSocketClient
from daimon.testing.turn_fakes import deps_for
from daimon.testing.turn_router import (
    AGENT_ID,
    AGENT_TEXT,
    ENV_ID,
    act_before_answer,
    build_turn_router,
)
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    json_body,
    list_response,
    make_fake_memory_store_handler,
    send_events_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_usage, ma_session, ma_session_agent
from pydantic import SecretStr
from slack_sdk.errors import SlackApiError
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from yarl import URL

from .conftest import CHAT_OK_PAYLOAD, register_slack_defaults, shown_text
from .harness import make_orchestrate_app, register_thread, streaming_that_never_ends

_DRAINED_THREAD = "9000000047.000001"

_tool_use_block = partial(ToolUseBlock, kind="tool_use", type="agent.tool_use", name="bash")


async def _seed_thread_session(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    thread_id: str,
    external_user_id: str,
    ma_session_id: str,
) -> ThreadSessionRow:
    """A real live mapping row for `external_user_id`'s account.

    The mux path re-reads the mapping from the database before it binds the turn, so a
    mocked-out store must hand back a row that exists, not a free-standing one.
    """
    from daimon.core.stores.identity import get_or_create_platform_principal

    async with db_session_factory.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id=external_user_id
        )
        return await create_thread_session(
            session,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_id,
            account_id=principal.account_id,
            ma_session_id=ma_session_id,
        )


@pytest.mark.parametrize("other_team,other_channel", [("T_A", "C_B"), ("T_B", "C_A")])
async def test_same_thread_timestamp_in_two_channels_keeps_turns_separate(
    fake_slack_web_client: Any,
    other_team: str,
    other_channel: str,
) -> None:
    """Slack message timestamps identify messages only within a conversation."""
    app = _make_app()
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    calls: list[tuple[str, str, str]] = []
    shared_ts = "1900000000.000001"

    async def run_turn(event: dict[str, Any], **kwargs: Any) -> None:
        calls.append((event["user"], kwargs["channel"], kwargs["team_id"]))
        if event["user"] == "U_A":
            first_started.set()
            await release_first.wait()

    async def allowed(*args: Any, **kwargs: Any) -> bool:
        return False

    async def cap(*args: Any, **kwargs: Any) -> int:
        return 3

    with (
        patch("daimon.adapters.slack.app.get_turn_cap", side_effect=cap),
        patch("daimon.adapters.slack.app.turn_target_protected", side_effect=allowed),
        patch.object(app, "_run_thread_turn", side_effect=run_turn),
    ):
        first = asyncio.create_task(
            app._orchestrate(
                {"ts": shared_ts, "user": "U_A", "text": "A"},
                team_id="T_A",
                channel="C_A",
                event_ts=shared_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=derive_tenant_uuid(platform="slack", workspace_id="T_A"),
            )
        )
        await asyncio.wait_for(first_started.wait(), 2)
        await app._orchestrate(
            {"ts": shared_ts, "user": "U_B", "text": "B", "channel": other_channel},
            team_id=other_team,
            channel=other_channel,
            event_ts=shared_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id=other_team),
        )
        release_first.set()
        await asyncio.wait_for(first, 2)

    assert calls == [("U_A", "C_A", "T_A"), ("U_B", other_channel, other_team)]


async def test_cancel_status_timestamp_is_scoped_to_its_conversation() -> None:
    app = _make_app()
    first, second = asyncio.Event(), asyncio.Event()
    status_ts = "1900000000.000001"
    app._register_cancel(status_ts, first, "U_A", team_id="T_A", channel="C_A")
    app._register_cancel(status_ts, second, "U_B", team_id="T_B", channel="C_B")

    await app._handle_block_action(
        _make_block_actions_payload(
            message_ts=status_ts, user_id="U_A", team_id="T_A", channel_id="C_A"
        )
    )
    assert first.is_set() and not second.is_set()
    app._deregister_cancel(status_ts, team_id="T_A", channel="C_A")
    await app._handle_block_action(
        _make_block_actions_payload(
            message_ts=status_ts, user_id="U_B", team_id="T_B", channel_id="C_B"
        )
    )
    assert second.is_set()


async def test_continuation_defers_and_releases_only_its_conversation() -> None:
    app = _make_app()
    thread_ts = "1900000000.000001"
    held = ("T_A", "C_A", thread_ts)
    other = ("T_B", "C_B", thread_ts)
    app._processing.add(held)
    resumed: list[Any] = []
    with (
        patch.object(app, "_wait_for_orphan_recovery", new_callable=AsyncMock),
        patch.object(app, "_dispatch_continuations", new_callable=AsyncMock),
        patch.object(app, "_drain_pending_mentions", new_callable=AsyncMock),
        patch.object(app, "_spawn", side_effect=resumed.append),
    ):
        await app.dispatch_continuations_in_thread(
            web_client=MagicMock(),
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id="T_A"),
            channel="C_A",
            thread_id=thread_ts,
            account_id=uuid.uuid4(),
            team_id="T_A",
        )
        assert held in app._deferred_dispatch
        app._processing.add(other)
        app._release_thread(held)
        assert held not in app._processing and other in app._processing
        assert held not in app._deferred_dispatch
        assert len(resumed) == 1
        await resumed[0]
    assert other in app._processing


async def test_failed_continuation_releases_only_its_conversation() -> None:
    app = _make_app()
    thread_ts = "1900000000.000001"
    other = ("T_B", "C_B", thread_ts)
    app._processing.add(other)

    async def fail_dispatch(**kwargs: Any) -> None:
        assert ("T_A", "C_A", thread_ts) in app._processing
        assert other in app._processing
        raise RuntimeError("boom")

    with (
        patch.object(app, "_wait_for_orphan_recovery", new_callable=AsyncMock),
        patch.object(app, "_dispatch_continuations", side_effect=fail_dispatch),
        pytest.raises(RuntimeError, match="boom"),
    ):
        await app.dispatch_continuations_in_thread(
            web_client=MagicMock(),
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id="T_A"),
            channel="C_A",
            thread_id=thread_ts,
            account_id=uuid.uuid4(),
            team_id="T_A",
        )
    assert app._processing == {other}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_APP_PY_PATH = pathlib.Path(__file__).parent.parent / "daimon/adapters/slack/app.py"


def _seeded_snapshot(*, agent_id: str, environment_id: str) -> SessionSnapshot:
    """The configuration a session created for this agent and environment froze.

    A mapping row seeded without one reads as pre-continuity: the bind reads the
    session from MA, finds a configuration belonging to nobody in particular,
    and replaces the session instead of reusing it. Seeding what the session
    would actually have frozen keeps these tests about what they test.
    """
    agent = ma_agent(id=agent_id)
    return desired_snapshot(
        agent,
        hidden_mcp_server_names=frozenset(),
        environment_id=environment_id,
        env_sha256=None,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY,
    )


def _make_events_api_request(
    *,
    event_type: str,
    team_id: str = "T_TEST",
    channel: str = "C_TEST",
    event_ts: str = "1000000000.000001",
    user: str = "U_TEST",
    user_team: str | None = None,
    extra_event: dict[str, Any] | None = None,
    event_time: int | None = None,
) -> SocketModeRequest:
    """Build a minimal events_api SocketModeRequest."""
    event: dict[str, Any] = {
        "type": event_type,
        "channel": channel,
        "event_ts": event_ts,
        "ts": event_ts,
        "user": user,
        "text": "<@U_BOT> hello",
    }
    if user_team is not None:
        event["user_team"] = user_team
    if extra_event:
        event.update(extra_event)
    payload: dict[str, Any] = {"team_id": team_id, "event": event}
    if event_time is not None:
        payload["event_time"] = event_time
    return SocketModeRequest(type="events_api", envelope_id="env_test_001", payload=payload)


async def _pings_off(factory: async_sessionmaker[AsyncSession], tenant_id: Any) -> None:
    async with factory.begin() as session:
        await set_workspace_feature(
            session,
            None,
            tenant_id=tenant_id,
            platform="slack",
            key="completion_pings",
            value="off",
            account_id=None,
            surface="cli",
        )


def _make_app(
    sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    *,
    crypto_key: str | None = None,
) -> SlackApp:
    """Build a SlackApp with injected dependencies for testing."""
    settings = mock_settings()
    settings.completion_pings = {}  # a MagicMock map would read as On for every workspace
    settings.outbound = OutboundSettings()
    if crypto_key is not None:
        settings.crypto.keys = (SecretStr(crypto_key),)
    else:
        settings.crypto.keys = ()
    settings.slack.max_concurrent_turns_per_tenant = 3
    settings.slack.history_page_limit = 100

    if sessionmaker is None:
        # Provide a factory that returns an AsyncMock context manager when
        # no real DB is needed (ack-order / drain tests).
        sessionmaker = MagicMock()

    runtime = SlackRuntime(
        settings=settings,
        anthropic=MagicMock(spec=AsyncAnthropic),
        sessionmaker=sessionmaker,
        billing_config=None,
        http_client=MagicMock(spec=httpx.AsyncClient),
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]  # stub, turn path not exercised
        turn_deps=deps_for(),
    )
    return SlackApp(runtime=runtime)


# ---------------------------------------------------------------------------
# Task 1 — ack-first, teardown, drain
# ---------------------------------------------------------------------------


async def test_on_request_ack_first_when_events_api_request_sends_ack_before_spawn() -> None:
    """send_socket_mode_response must be the first awaited call in on_request.

    The ack deadline is 3 s; any I/O before ack triggers a Slack retry and
    produces duplicate turns (STURN-01 Pitfall 1).
    """
    fake_client = _FakeSocketClient()
    app = _make_app()

    # Replace _handle_app_mention with a sentinel that records when it STARTS.
    handle_started: list[str] = []

    async def _sentinel_handle(
        event: dict[str, Any], *, team_id: str, received_before_drain: bool = False
    ) -> None:
        handle_started.append("handle_app_mention_started")

    app._handle_app_mention = _sentinel_handle  # type: ignore[method-assign]

    req = _make_events_api_request(event_type="app_mention")
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    # The call log must have the ack first — before the background task ran.
    assert "send_socket_mode_response" in fake_client.call_log, (
        "on_request must call send_socket_mode_response"
    )
    assert fake_client.call_log[0] == "send_socket_mode_response", (
        "send_socket_mode_response must be the FIRST entry in call_log"
    )

    # Drain spawned tasks so the test loop is clean.
    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


async def test_on_request_malformed_event_payload_when_events_api_still_acks() -> None:
    """Malformed event shape must not break the ack path before validation."""
    fake_client = _FakeSocketClient()
    app = _make_app()
    req = SocketModeRequest(
        type="events_api",
        envelope_id="env_malformed_event",
        payload={"event": "not-an-object"},
    )

    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    assert len(fake_client.sent_responses) == 1, "malformed Events API payloads must still be acked"
    assert not app._bg_tasks, "malformed Events API payloads must not spawn handlers"  # pyright: ignore[reportPrivateUsage]


async def test_on_request_ignores_non_events_api_type_when_hello_arrives() -> None:
    """on_request returns immediately for non events_api types (e.g. hello)."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    spawned: list[str] = []
    original_spawn = app._spawn  # pyright: ignore[reportPrivateUsage]

    def _spy_spawn(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        spawned.append("spawned")
        return original_spawn(coro)

    app._spawn = _spy_spawn  # type: ignore[method-assign]

    req = SocketModeRequest(
        type="hello",
        envelope_id="env_hello",
        payload={"type": "hello"},
    )
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    assert not spawned, "non events_api request must not spawn any background task"


async def test_handle_teardown_when_app_uninstalled_archives_tenant_and_deletes_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """_handle_teardown routes to teardown_slack_install, which archives the
    tenant and deletes the bot-token row."""
    team_id = "T_APP_80_TEARDOWN"

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=b"fake-encrypted-token",
    )
    await db_session.flush()

    # Verify precondition: token row exists.
    pre_token = await get_slack_bot_token(db_session, team_id=team_id)
    assert pre_token is not None, "token row must exist before teardown"

    app = _make_app(db_session_factory)
    await app._handle_teardown(team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    # Token row must be gone.
    post_token = await get_slack_bot_token(db_session, team_id=team_id)
    assert post_token is None, (
        "_handle_teardown must delete the slack_bot_tokens row via teardown_slack_install"
    )

    # Tenant must be soft-archived.
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    tenant_row = await get_tenant(db_session, tenant_id)
    assert tenant_row is not None and tenant_row.archived_at is not None, (
        "_handle_teardown must archive the tenant via teardown_slack_install"
    )


async def test_on_request_when_tokens_revoked_carries_only_oauth_does_not_tear_down() -> None:
    """A member revoking their own user token must not uninstall the workspace.

    Slack sends tokens_revoked with {"tokens": {"oauth": [...], "bot": [...]}}.
    The oauth list fires per-member — and daimon triggers it itself from
    /privacy -> Disconnect, which calls auth_revoke on that member's user
    token. Routing the whole event to teardown let one Disconnect click delete
    the bot token and archive the tenant for everyone in the workspace.
    """
    fake_client = _FakeSocketClient()
    app = _make_app()

    torn_down: list[str] = []

    async def _spy_teardown(*, team_id: str, event_time: datetime | None = None) -> None:
        torn_down.append(team_id)

    app._handle_teardown = _spy_teardown  # type: ignore[method-assign]

    req = _make_events_api_request(
        event_type="tokens_revoked",
        extra_event={"tokens": {"oauth": ["U_TEST"]}},
    )
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    assert torn_down == [], (
        "an oauth-only tokens_revoked is one member's user token, not the "
        f"install — teardown must not run, got {torn_down}"
    )


async def test_on_request_when_tokens_revoked_carries_bot_tears_down() -> None:
    """A tokens_revoked naming the bot token IS the install going away."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    torn_down: list[str] = []

    async def _spy_teardown(*, team_id: str, event_time: datetime | None = None) -> None:
        torn_down.append(team_id)

    app._handle_teardown = _spy_teardown  # type: ignore[method-assign]

    req = _make_events_api_request(
        event_type="tokens_revoked",
        team_id="T_REVOKED_BOT",
        extra_event={"tokens": {"oauth": ["U_TEST"], "bot": ["B_TEST"]}},
    )
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    assert torn_down == ["T_REVOKED_BOT"], (
        f"a bot-token revocation must reach teardown, got {torn_down}"
    )


async def test_on_request_passes_the_envelope_event_time_to_teardown() -> None:
    """Teardown gets Slack's event_time so a stale delivery cannot undo a reinstall."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    seen: list[datetime | None] = []

    async def _spy_teardown(*, team_id: str, event_time: datetime | None = None) -> None:
        seen.append(event_time)

    app._handle_teardown = _spy_teardown  # type: ignore[method-assign]

    req = _make_events_api_request(
        event_type="app_uninstalled", team_id="T_UNINSTALLED", event_time=1_790_000_000
    )
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    assert seen == [datetime.fromtimestamp(1_790_000_000, tz=UTC)]


async def test_on_request_when_app_uninstalled_tears_down() -> None:
    """The uninstall path is unchanged by the tokens_revoked split."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    torn_down: list[str] = []

    async def _spy_teardown(*, team_id: str, event_time: datetime | None = None) -> None:
        torn_down.append(team_id)

    app._handle_teardown = _spy_teardown  # type: ignore[method-assign]

    req = _make_events_api_request(event_type="app_uninstalled", team_id="T_UNINSTALLED")
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    assert torn_down == ["T_UNINSTALLED"], (
        f"app_uninstalled must still reach teardown unconditionally, got {torn_down}"
    )


async def test_drain_and_close_flips_draining_and_calls_client_close() -> None:
    """drain_and_close sets draining=True and awaits client.close()."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    assert app.draining is False, "draining must start False"

    await app.drain_and_close(fake_client)  # type: ignore[arg-type]

    assert app.draining is True, "drain_and_close must set draining=True"
    assert "close" in fake_client.call_log, "drain_and_close must await client.close()"


async def test_drain_and_close_ends_a_waiting_dm_burst_at_once() -> None:
    """A direct message burst is answered at the drain, not after its whole wait."""
    app = _make_app()
    burst = app.runtime.dm_bursts.open(("T1", "D1", "U1"), {"ts": "1.1"})
    groups: list[list[dict[str, str]]] = []

    async def react(event: dict[str, str], on: bool) -> None:
        pass

    async def answer(group: list[dict[str, str]]) -> None:
        groups.append(group)

    answering = asyncio.create_task(burst.answer(5.0, react, answer))
    await asyncio.sleep(0.05)

    await app.drain_and_close(_FakeSocketClient())  # type: ignore[arg-type]

    await asyncio.wait_for(answering, 1.0)
    assert groups == [[{"ts": "1.1"}]], "the wait ends at the drain and the burst is answered"


async def test_drain_and_close_waits_for_in_flight_tasks_before_closing() -> None:
    """drain_and_close polls _processing until empty, then closes."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    thread_ts = "1000000000.000002"
    thread_key = ("T_DRAIN", "C_DRAIN", thread_ts)
    app._processing.add(thread_key)  # pyright: ignore[reportPrivateUsage]

    # Release the in-flight slot after a short delay so drain can proceed.
    async def _release() -> None:
        await asyncio.sleep(0.05)
        app._processing.discard(thread_key)  # pyright: ignore[reportPrivateUsage]

    asyncio.create_task(_release())
    await app.drain_and_close(fake_client)  # type: ignore[arg-type]

    assert not app._processing, "drain must poll until _processing is empty"  # pyright: ignore[reportPrivateUsage]
    assert "close" in fake_client.call_log, "drain_and_close must call client.close() after drain"


async def test_drain_and_close_waits_for_acked_mention_before_thread_registration() -> None:
    """An acked mention still in admission must finish before the socket closes."""
    fake_client = _FakeSocketClient()
    app = _make_app()
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()

    async def _paused_handle(
        event: dict[str, Any], *, team_id: str, received_before_drain: bool = False
    ) -> None:
        handler_started.set()
        await release_handler.wait()

    app._handle_app_mention = _paused_handle  # type: ignore[method-assign]

    await app.on_request(
        fake_client,
        _make_events_api_request(event_type="app_mention"),
    )  # type: ignore[arg-type]
    await handler_started.wait()

    drain = asyncio.create_task(app.drain_and_close(fake_client))  # type: ignore[arg-type]
    await asyncio.sleep(0.01)
    assert "close" not in fake_client.call_log, (
        "drain must wait for an acked mention before it acquires _processing"
    )

    release_handler.set()
    await drain
    assert "close" in fake_client.call_log, "client must close after the mention handler exits"


async def test_drain_and_close_waits_for_mention_ack_to_handler_handoff() -> None:
    """Drain covers the interval after an ack is sent but before task creation."""
    fake_client = _FakeSocketClient()
    app = _make_app()
    ack_started = asyncio.Event()
    release_ack = asyncio.Event()

    async def _paused_ack(response: SocketModeResponse) -> None:
        fake_client.call_log.append("send_socket_mode_response")
        fake_client.sent_responses.append(response)
        ack_started.set()
        await release_ack.wait()

    fake_client.send_socket_mode_response = _paused_ack  # type: ignore[method-assign]

    request = asyncio.create_task(
        app.on_request(fake_client, _make_events_api_request(event_type="app_mention"))  # type: ignore[arg-type]
    )
    await ack_started.wait()
    drain = asyncio.create_task(app.drain_and_close(fake_client))  # type: ignore[arg-type]
    await asyncio.sleep(0)
    assert app.draining
    assert "close" not in fake_client.call_log, "drain must account for an in-flight mention ack"

    release_ack.set()
    await request
    await drain
    assert "close" in fake_client.call_log, "client must close after ack dispatch completes"


async def test_drain_started_during_ack_keeps_pre_drain_mention_admitted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A pre-drain mention must survive a drain that starts during its ack."""
    team_id = "T_DRAIN_ACK_OWNER"
    crypto_key = Fernet.generate_key().decode()
    fernet = build_multifernet((crypto_key,))
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-drain-ack-test"),
    )
    await db_session.flush()
    await db_session.commit()

    app = _make_app(db_session_factory, crypto_key=crypto_key)
    app._bot_user_ids[team_id] = "U_BOT"  # pyright: ignore[reportPrivateUsage]
    fake_client = _FakeSocketClient()
    ack_started = asyncio.Event()
    release_ack = asyncio.Event()
    orchestration_started = asyncio.Event()
    release_orchestration = asyncio.Event()
    orchestrated_events: list[str] = []

    async def _paused_ack(response: SocketModeResponse) -> None:
        fake_client.call_log.append("send_socket_mode_response")
        fake_client.sent_responses.append(response)
        ack_started.set()
        await release_ack.wait()

    async def _record_orchestrate(
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: Any,
        tenant_id: uuid.UUID,
        failure: Any = None,
    ) -> None:
        orchestrated_events.append(event_ts)
        orchestration_started.set()
        await release_orchestration.wait()

    fake_client.send_socket_mode_response = _paused_ack  # type: ignore[method-assign]
    app._orchestrate = _record_orchestrate  # type: ignore[method-assign]
    request = asyncio.create_task(
        app.on_request(
            fake_client,
            _make_events_api_request(event_type="app_mention", team_id=team_id),
        )  # type: ignore[arg-type]
    )
    await ack_started.wait()
    drain = asyncio.create_task(app.drain_and_close(fake_client))  # type: ignore[arg-type]
    await asyncio.sleep(0)
    assert app.draining
    release_ack.set()

    await request
    await asyncio.wait_for(orchestration_started.wait(), timeout=1)

    await app.on_request(
        fake_client,
        _make_events_api_request(
            event_type="app_mention",
            team_id=team_id,
            event_ts="1000000000.000002",
        ),
    )  # type: ignore[arg-type]
    await asyncio.sleep(0)
    assert orchestrated_events == ["1000000000.000001"], (
        "a mention first received during drain must not reach orchestration"
    )

    release_orchestration.set()
    await drain

    assert orchestrated_events == ["1000000000.000001"], (
        "a mention whose ack began before drain must continue to orchestration"
    )


# ---------------------------------------------------------------------------
# Task 2 — dedup, per-event token, Slack Connect
# ---------------------------------------------------------------------------


async def test_handle_app_mention_dedup_when_same_event_ts_drops_second_invocation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Second invocation with the same (team_id, channel, event_ts) must be
    dropped by the dedup gate without reaching the orchestration seam."""
    team_id = "T_APP_80_DEDUP"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-dedup-test"),
    )
    await db_session.flush()

    app = _make_app(db_session_factory, crypto_key=fernet_key)
    # Pre-seed the bot-user-id cache so the mention gate needs no auth.test call.
    app._bot_user_ids[team_id] = "U_BOT"  # pyright: ignore[reportPrivateUsage]

    orchestrate_calls: list[dict[str, Any]] = []

    async def _spy_orchestrate(
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: Any,
        tenant_id: uuid.UUID,
        failure: Any = None,
    ) -> None:
        orchestrate_calls.append({"event_ts": event_ts})

    app._orchestrate = _spy_orchestrate  # type: ignore[method-assign]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000001.000001",
        "ts": "1000000001.000001",
        "user": "U_TEST",
        "text": "<@U_BOT> hello",
    }

    # First invocation — must reach orchestrate.
    await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]
    assert len(orchestrate_calls) == 1, "first invocation must reach the orchestration seam"

    # Second invocation — dedup gate must drop it.
    await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]
    assert len(orchestrate_calls) == 1, (
        "second invocation with the same event_ts must be dropped by the dedup gate"
    )


async def test_handle_app_mention_no_token_when_no_token_row_drops(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """When no slack_bot_tokens row exists for the team, the event is dropped
    without reaching the orchestration seam."""
    team_id = "T_APP_80_NO_TOKEN"

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    # Intentionally no upsert_slack_bot_token.

    app = _make_app(db_session_factory)

    orchestrate_calls: list[dict[str, Any]] = []

    async def _spy_orchestrate(
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: Any,
        tenant_id: uuid.UUID,
        failure: Any = None,
    ) -> None:
        orchestrate_calls.append({"team_id": team_id})

    app._orchestrate = _spy_orchestrate  # type: ignore[method-assign]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000002.000001",
        "ts": "1000000002.000001",
        "user": "U_TEST",
        "text": "<@U_BOT> hello",
    }

    with structlog.testing.capture_logs() as captured:
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    assert len(orchestrate_calls) == 0, (
        "event must be dropped when no token row exists — token-existence is the "
        "tenant liveness signal (STURN-03)"
    )

    # The drop is the operator-visible failure surface — an app_mention
    # carries no response_url and there is no client to post with, so the log
    # line at error level is the only place this is visible.
    dropped_logs = [c for c in captured if c.get("event") == "slack.event_dropped.no_token"]
    assert len(dropped_logs) == 1, "exactly one slack.event_dropped.no_token log entry expected"
    assert dropped_logs[0]["log_level"] == "error", (
        "a tokenless-workspace drop must log at error, not warning"
    )
    assert dropped_logs[0]["team_id"] == team_id, "the dropped log must bind the team_id"


async def _bot_mention_run(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    *,
    team_id: str,
    author: str,
    listed: tuple[str, ...],
    users_info: dict[str, Any] | None = None,
) -> tuple[list[str], list[dict[str, Any]], list[dict[str, Any]]]:
    """Run a bot-authored mention through `_handle_app_mention`.

    Returns (orchestrated event_ts list, captured logs, chat.postMessage bodies).
    `_orchestrate` is real up to the requester lookup, then stops at `admit`.
    """
    from yarl import URL

    fernet_key = Fernet.generate_key().decode()
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(build_multifernet((fernet_key,)), "xoxb-bot-author"),
    )
    await db_session.flush()
    app = _make_app(db_session_factory, crypto_key=fernet_key)
    app.runtime.settings.slack.qa_bot_user_ids = listed  # pyright: ignore[reportAttributeAccessIssue]
    app._bot_user_ids[team_id] = "U_BOT"  # pyright: ignore[reportPrivateUsage]
    if users_info is not None:
        fake_slack_web_client.mock.get(
            re.compile(r"https://slack\.com/api/users\.info.*"),
            payload={"ok": True, "user": users_info},
            repeat=True,
        )
    reached: list[str] = []

    async def _spy_admit(*args: Any, **kwargs: Any) -> Any:
        reached.append(str(kwargs.get("role")))
        raise DaimonError("stop after the requester lookup")

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000040.000001",
        "ts": "1000000040.000001",
        "user": author,
        "bot_id": "B_QA",
        "text": "<@U_BOT> hello",
    }
    with (
        structlog.testing.capture_logs() as captured,
        patch("daimon.adapters.slack.app.admit", new=_spy_admit),
    ):
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]
    posts = [
        req.kwargs["json"]
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postMessage")
        for req in reqs
    ]
    return reached, captured, posts


@pytest.mark.parametrize(
    ("author", "listed"),
    [
        pytest.param("U_QA", (), id="unlisted"),
        pytest.param("U_QA", ("U_OTHER",), id="not-in-list"),
        pytest.param("U_BOT", ("U_BOT",), id="daimons-own-id-listed"),
    ],
)
async def test_handle_app_mention_bot_author_not_allowed_drops_silently(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    author: str,
    listed: tuple[str, ...],
) -> None:
    """An unlisted bot, or Daimon's own id even when listed, posts nothing and runs no turn."""
    reached, captured, posts = await _bot_mention_run(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        team_id=f"T_BOT_DROP_{author}_{len(listed)}",
        author=author,
        listed=listed,
    )
    assert reached == [], "a refused bot must never reach turn admission"
    assert posts == [], "a refused bot must get no reply or notice"
    assert [c for c in captured if c.get("event") == "slack.event_dropped.bot_author"], (
        "the drop must log slack.event_dropped.bot_author"
    )
    assert len(fake_slack_web_client.mock.requests) == 0, "no Slack call before the drop"


async def test_handle_app_mention_listed_bot_reaches_the_turn_as_a_member(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A listed bot passes the requester lookup and is admitted as a user, not an admin."""
    team_id = "T_BOT_LISTED"
    reached, captured, posts = await _bot_mention_run(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        team_id=team_id,
        author="U_QA",
        listed=("U_QA",),
        users_info={
            "id": "U_QA",
            "deleted": False,
            "is_bot": True,
            "is_admin": True,
            "team_id": team_id,
            "name": "qa",
        },
    )
    assert not [c for c in captured if c.get("event") == "slack.event_dropped.bot_author"], (
        "a listed bot must not be dropped"
    )
    assert reached == [str(Role.USER)], "a listed bot reaches admission as a plain user"
    assert not any("Couldn't check your workspace role" in shown_text(p) for p in posts), (
        "a listed bot must pass the workspace-role lookup"
    )


async def test_handle_app_mention_failure_posts_error_into_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """When the turn body raises at the listener boundary, the thread gets a
    plain error with a short ref instead of nothing."""
    team_id = "T_APP_MENTION_ERR"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-mention-err"),
    )
    await db_session.flush()

    app = _make_app(db_session_factory, crypto_key=fernet_key)

    async def _failing_orchestrate(
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: Any,
        tenant_id: uuid.UUID,
        failure: Any = None,
    ) -> None:
        raise DaimonError("agent config is broken")

    app._orchestrate = _failing_orchestrate  # type: ignore[method-assign]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000004.000001",
        "ts": "1000000004.000001",
        "thread_ts": "1000000000.000001",
        "user": "U_AUTHOR",
        "text": "<@U_BOT> hello",
    }

    await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    posts = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postMessage")
        for req in reqs
    ]
    assert len(posts) == 1, "a failed turn must post exactly one error message"
    body = posts[0].kwargs["json"]
    assert body["channel"] == "C_TEST"
    assert body["thread_ts"] == "1000000000.000001", "the error must land in the mention's thread"
    assert "agent config is broken" not in shown_text(body), "exception text stays in the logs"
    assert shown_text(body).startswith(
        "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
    )
    card = body["attachments"][0]["blocks"]
    assert card[-1]["type"] == "context", "the ref is drawn small"
    assert card[-1]["elements"][0]["text"].startswith("Ref ")


async def test_handle_app_mention_failure_uses_event_ts_as_thread_for_root_mention(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A channel-root mention has no thread_ts; the error starts a thread under it."""
    team_id = "T_APP_MENTION_ERR_ROOT"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-mention-err"),
    )
    await db_session.flush()

    app = _make_app(db_session_factory, crypto_key=fernet_key)

    async def _failing_orchestrate(*args: Any, **kwargs: Any) -> None:
        raise DaimonError("boom")

    app._orchestrate = _failing_orchestrate  # type: ignore[method-assign]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000005.000001",
        "ts": "1000000005.000001",
        "user": "U_AUTHOR",
        "text": "<@U_BOT> hello",
    }

    await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    posts = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postMessage")
        for req in reqs
    ]
    assert len(posts) == 1
    assert posts[0].kwargs["json"]["thread_ts"] == "1000000005.000001"


def test_per_event_client_never_assigned_to_self_or_runtime() -> None:
    """AsyncWebClient must only be constructed inside handler functions, never
    cached on self, runtime, or at module level.

    Caching a client across events causes cross-workspace token leakage (T-80-01).
    This structural test parses app.py and asserts the assignment pattern is absent.
    """
    source = _APP_PY_PATH.read_text()

    # Detect any assignment of AsyncWebClient to self.* or class-level attributes.
    bad_pattern = re.compile(r"(?:self\.\w+|runtime\.\w+)\s*=\s*AsyncWebClient\b")
    matches = bad_pattern.findall(source)
    assert not matches, f"AsyncWebClient must not be cached on self or runtime: {matches}"

    # Confirm at least one per-event construction exists (sanity check).
    assert "AsyncWebClient(" in source, (
        "app.py must contain at least one AsyncWebClient( construction"
    )


# ---------------------------------------------------------------------------
# Task 3 (Plan 06) — orchestration: session continuity, watermark, ⌛/coalesce, cap
# ---------------------------------------------------------------------------


async def test_orchestrate_first_turn_when_new_thread_creates_session_row_and_writes_watermark(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """first_turn_session: a thread_sessions row (platform="slack") exists after
    the turn and its watermark_message_id equals lifecycle.final_ts.

    Verifies STURN-05: session persistence + watermark.
    """
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_ORCH_80_FIRST"
    channel = "C_TEST"
    thread_ts = "9000000001.000001"
    event_ts = thread_ts
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    # Pre-create the principal so account_id is known for the row verification query.
    # _orchestrate uses external_id=str(event["user"]) = "U_TEST_FIRST".
    async with db_session_factory() as s:
        pre_principal = await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_FIRST"
        )
        await s.commit()

    await _pings_off(db_session_factory, tenant_id)
    app, _ = make_orchestrate_app(db_session_factory)
    app.runtime.settings.completion_pings = {}

    async def inspect_committed_intent_before_response(url: URL, **kwargs: Any) -> CallbackResult:
        del url
        async with db_session_factory() as s:
            intents = await list_recoverable_turn_card_intents(s, platform="slack")
        assert len(intents) == 1
        assert intents[0].status == "prepared"
        blocks = kwargs["json"]["blocks"]
        button = _stop_button(blocks)
        assert button["value"] == intents[0].id.hex
        return CallbackResult(payload={"ok": True, "ts": "1000000000.000001", "channel": channel})

    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage",
        callback=inspect_committed_intent_before_response,
    )

    # fake_run_turn calls lifecycle.on_terminal_success so final_ts is set.
    # The ToolUseBlock matters: the post-turn output sweep is gated on the
    # turn having used a tool — a text-only TurnState would (correctly) skip
    # the sweep and the delivery assertions below would fail for the wrong reason.
    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        # A separate connection must see the committed intent before the
        # first MA turn work begins.
        async with db_session_factory() as s:
            intents = await list_recoverable_turn_card_intents(s, platform="slack")
        assert len(intents) == 1
        assert intents[0].status == "posted"
        assert intents[0].message_id == "1000000000.000001"
        post_body = fake_slack_web_client.mock.requests[
            ("POST", URL("https://slack.com/api/chat.postMessage"))
        ][0].kwargs["json"]
        cancel_button = _stop_button(post_body["blocks"])
        assert cancel_button["value"] == intents[0].id.hex

        state = TurnState(
            content=[
                _tool_use_block(id="tu_first", input={}),
                TextBlock(kind="text", text="Hello!"),
            ]
        )
        from daimon.core.turn.lifecycle import acknowledge

        await acknowledge(lifecycle, "accepted")
        await lifecycle.on_terminal_success(state)
        await acknowledge(lifecycle, "done")
        posts = fake_slack_web_client.mock.requests[
            ("POST", URL("https://slack.com/api/chat.postMessage"))
        ]
        assert len(posts) == 1, "missing tenant policy keeps the answer on its original card"
        reactions = [
            str(url)
            for method, url in fake_slack_web_client.mock.requests
            if "reactions." in str(url)
        ]
        assert len(reactions) == 2
        assert "reactions.add" in reactions[0] and "name=eyes" in reactions[0]
        assert "reactions.remove" in reactions[1] and "name=eyes" in reactions[1]

        return state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_TEST_FIRST",
        "text": "<@U_BOT> hello",
    }

    _fake_session = ma_session(
        id="sess-first-001",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch(
            "daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock
        ) as mock_deliver_outputs,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_create_session.return_value = _fake_session
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        # The environment must resolve the seeded "default" tag (defaults/config.yaml),
        # not "production" — the latter has no matching resource on a fresh tenant, so
        # the turn dies with MAResolverMissError and the user gets no reply.
        assert mock_resolve_env.await_args is not None, "resolve_environment must be called"
        assert mock_resolve_env.await_args.kwargs["daimon_tag"] == "default", (
            "first turn must resolve the seeded 'default' environment tag"
        )

        # create_session must receive mcp_settings + agent_uuid so the per-agent
        # daimon-mcp vault credential is provisioned. Without them the MA session
        # has no MCP credential and every tool call fails with
        # "no credential is stored for this server URL".
        assert mock_create_session.await_args is not None, "create_session must be called"
        cs_kwargs = mock_create_session.await_args.kwargs
        assert cs_kwargs.get("mcp_settings") is not None, (
            "create_session must receive mcp_settings to bootstrap the MCP vault credential"
        )
        assert cs_kwargs.get("agent_uuid") is not None, (
            "create_session must receive agent_uuid (per-agent vault key)"
        )
        # The sweep is detached — drain background tasks before asserting on it.
        # Terminates because _spawn's done-callback discards finished tasks, and
        # also picks up a chained successor spawned during the gather.
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)
        mock_deliver_outputs.assert_awaited_once()
        delivery_kwargs = mock_deliver_outputs.await_args.kwargs
        assert mock_deliver_outputs.await_args.args[0].session_id == "sess-first-001"
        assert delivery_kwargs["channel_id"] == channel
        assert delivery_kwargs["thread_ts"] == thread_ts
        assert delivery_kwargs["requester_user_id"] == event["user"], (
            "the files name the person whose turn made them (#788)"
        )

    # Assert thread_sessions row was created with platform="slack".
    async with db_session_factory() as s:
        row = await get_live_thread_session(
            s,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_ts,
            account_id=pre_principal.account_id,
        )

    assert row is not None, "thread_sessions row must exist after first turn"
    assert row.platform == "slack", "platform must be 'slack'"
    assert row.ma_session_id == "sess-first-001", (
        "ma_session_id must match the session created by create_session"
    )
    # The watermark comes from lifecycle.final_ts which is the ts from chat.postMessage.
    # fake_slack_web_client registers chat.postMessage → {"ts": "1000000000.000001"}.
    assert row.watermark_message_id == "1000000000.000001", (
        "watermark must equal lifecycle.final_ts from chat.postMessage (STURN-05)"
    )
    async with db_session_factory() as s:
        remaining_intents = await list_recoverable_turn_card_intents(s, platform="slack")
    assert remaining_intents == [], "a completed turn retires its matching card intent"


async def test_initial_card_post_failure_keeps_prepared_intent(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A rejected or ambiguous post leaves the committed intent available for recovery."""
    team_id = "T_CARD_POST_FAILURE"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    thread_ts = "9000000001.000099"
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    app, _ = make_orchestrate_app(db_session_factory)
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(
        "https://slack.com/api/auth.test", payload={"ok": True, "user_id": "U_BOT"}
    )
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage",
        payload={"ok": False, "error": "channel_not_found"},
    )
    event = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": "C_TEST",
        "user": "U_CARD_POST_FAILURE",
        "text": "<@U_BOT> hello",
    }
    admission = MagicMock()
    # What the turn controls read: on the default provider, no move (M03).
    admission.backend_revision = None
    admission.backend_follow = None
    admission.turn_ceiling_s = TURN_CEILING_S
    admission.agent.model.id = "claude-haiku-5-5"
    admission.agent.name = "test-agent"
    admission.agent.model.id = "claude-sonnet-4-6"

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_host_requester(team_id),
        ),
        patch("daimon.adapters.slack.app.admit", new_callable=AsyncMock, return_value=admission),
        pytest.raises(SlackApiError),
    ):
        await app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
            event,
            channel="C_TEST",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
            thread_id=thread_ts,
            team_id=team_id,
        )

    async with db_session_factory() as s:
        intents = await list_recoverable_turn_card_intents(s, platform="slack")
    assert len(intents) == 1
    assert intents[0].status == "prepared"
    assert intents[0].message_id is None
    assert app._cancel_registry == {}  # pyright: ignore[reportPrivateUsage]


async def test_initial_card_timestamp_write_failure_prevents_turn_and_preserves_intent(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A visible card whose timestamp is not durable must not start MA work."""
    from sqlalchemy.exc import SQLAlchemyError

    team_id = "T_CARD_TS_WRITE_FAILURE"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    thread_ts = "9000000001.000098"
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    app, _ = make_orchestrate_app(db_session_factory)
    event = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": "C_TEST",
        "user": "U_CARD_TS_WRITE_FAILURE",
        "text": "<@U_BOT> hello",
    }
    admission = MagicMock()
    # What the turn controls read: on the default provider, no move (M03).
    admission.backend_revision = None
    admission.backend_follow = None
    admission.turn_ceiling_s = TURN_CEILING_S
    admission.agent.model.id = "claude-haiku-5-5"
    admission.agent.name = "test-agent"
    admission.agent.model.id = "claude-sonnet-4-6"
    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_host_requester(team_id),
        ),
        patch("daimon.adapters.slack.app.admit", new_callable=AsyncMock, return_value=admission),
        patch(
            "daimon.adapters.slack.app.record_turn_card_message",
            side_effect=SQLAlchemyError("simulated persistence outage"),
        ),
        patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock) as bind_session,
        pytest.raises(SQLAlchemyError, match="simulated persistence outage"),
    ):
        await app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
            event,
            channel="C_TEST",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
            thread_id=thread_ts,
            team_id=team_id,
        )

    bind_session.assert_not_awaited()
    assert app._cancel_registry == {}  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as s:
        intents = await list_recoverable_turn_card_intents(s, platform="slack")
    assert len(intents) == 1
    assert intents[0].status == "prepared"
    assert intents[0].message_id is None


async def test_terminal_render_followed_by_raise_still_retires_card_intent(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The card is terminal even if later work raises before the turn returns."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    team_id = "T_CARD_TERMINAL_THEN_RAISE"
    tenant = await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    thread_ts = "9000000001.000090"
    app, _ = make_orchestrate_app(db_session_factory)
    event = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": "C_TEST",
        "user": "U_CARD_TERMINAL_THEN_RAISE",
        "text": "<@U_BOT> hello",
    }
    admission = MagicMock()
    # What the turn controls read: on the default provider, no move (M03).
    admission.backend_revision = None
    admission.backend_follow = None
    # A real admission names the channel it was admitted in; the pin card reads it.
    admission.origin_channel_id = "C_TEST"
    admission.turn_ceiling_s = TURN_CEILING_S
    admission.agent.model.id = "claude-haiku-5-5"
    admission.account_id = tenant.account_id
    admission.agent.id = "agent_test_id"
    admission.agent.name = "test-agent"
    admission.display_name = lambda fallback: fallback
    admission.agent.model.id = "claude-sonnet-4-6"
    admission.config.thread_binding_kind = "standard"
    admission.config.agent_name = "test-agent"
    admission.config.configuration_target_ma_agent_id = None
    admission.config.configuration_target_name = None
    # Hand-built admission: no grant to decide a channel read on.
    admission.grant = None
    prepared = SimpleNamespace(
        ma_session_id="session-terminal-then-raise",
        mapping_id=None,
        watermark=None,
        reused=False,
        continuity=ContinuityOutcome(),
        session_ref=None,
        admission=admission,
    )

    @asynccontextmanager
    async def fake_origin(*_args: Any, **_kwargs: Any) -> Any:
        yield None

    async def terminal_then_raise(*_args: Any, lifecycle: Any, **_kwargs: Any) -> None:
        await lifecycle.on_terminal_success(
            TurnState(content=[TextBlock(kind="text", text="finished before exception")])
        )
        raise RuntimeError("failure after terminal card render")

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_host_requester(team_id),
        ),
        patch("daimon.adapters.slack.app.admit", new_callable=AsyncMock, return_value=admission),
        patch(
            "daimon.adapters.slack.app.bind_session", new_callable=AsyncMock, return_value=prepared
        ),
        patch("daimon.adapters.slack.app.turn_origin", new=fake_origin),
        patch("daimon.adapters.slack.app.render_turn_origin", return_value=""),
        patch(
            "daimon.adapters.slack.app.build_context_xml",
            new_callable=AsyncMock,
            return_value="hello",
        ),
        patch(
            "daimon.adapters.slack.attachments.download_as_image_blocks",
            new_callable=AsyncMock,
            return_value=([], []),
        ),
        patch(
            "daimon.adapters.slack.app.run_prepared_turn",
            new_callable=AsyncMock,
            side_effect=terminal_then_raise,
        ),
        pytest.raises(RuntimeError, match="after terminal card render"),
    ):
        await app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
            event,
            channel="C_TEST",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.tenant_id,
            thread_id=thread_ts,
            team_id=team_id,
        )

    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert intents == [], "a successfully rendered terminal card must retire its intent"


async def test_a_card_repaired_after_a_failure_retires_its_intent_when_the_turn_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A failure before the terminal flush is repaired to the error notice; the notice is the
    card's last words, so the intent is retired when the turn then raises."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    team_id = "T_CARD_REPAIRED_THEN_RAISE"
    tenant = await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    thread_ts = "9000000001.000091"
    app, _ = make_orchestrate_app(db_session_factory)
    event = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": "C_TEST",
        "user": "U_CARD_REPAIRED_THEN_RAISE",
        "text": "<@U_BOT> hello",
    }
    admission = MagicMock()
    # What the turn controls read: on the default provider, no move (M03).
    admission.backend_revision = None
    admission.backend_follow = None
    # A real admission names the channel it was admitted in; the pin card reads it.
    admission.origin_channel_id = "C_TEST"
    admission.turn_ceiling_s = TURN_CEILING_S
    admission.account_id = tenant.account_id
    admission.agent.id = "agent_test_id"
    admission.agent.name = "test-agent"
    admission.display_name = lambda fallback: fallback
    admission.agent.model.id = "claude-sonnet-4-6"
    admission.config.thread_binding_kind = "standard"
    admission.config.agent_name = "test-agent"
    admission.config.configuration_target_ma_agent_id = None
    admission.config.configuration_target_name = None
    # Hand-built admission: no grant to decide a channel read on.
    admission.grant = None
    prepared = SimpleNamespace(
        ma_session_id="session-repaired-then-raise",
        mapping_id=None,
        watermark=None,
        reused=False,
        continuity=ContinuityOutcome(),
        session_ref=None,
        admission=admission,
    )

    @asynccontextmanager
    async def fake_origin(*_args: Any, **_kwargs: Any) -> Any:
        yield None

    async def terminal_then_raise(*_args: Any, lifecycle: Any, **_kwargs: Any) -> None:
        # Usage totals that cannot be priced: fails before the terminal flush, so the card
        # is repaired to the error notice instead.
        await lifecycle.on_terminal_failure(
            TurnState(usage_totals=None),  # type: ignore[arg-type]
            RuntimeError("upstream blew up"),
        )
        raise TurnError(kind="upstream", message="the turn failed after its card was repaired")

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_host_requester(team_id),
        ),
        patch(
            "daimon.adapters.slack.app.admit",  # patch-ok: card-intent retirement, not admission
            new_callable=AsyncMock,
            return_value=admission,
        ),
        patch(
            "daimon.adapters.slack.app.bind_session", new_callable=AsyncMock, return_value=prepared
        ),
        patch("daimon.adapters.slack.app.turn_origin", new=fake_origin),
        patch("daimon.adapters.slack.app.render_turn_origin", return_value=""),
        patch(
            "daimon.adapters.slack.app.build_context_xml",
            new_callable=AsyncMock,
            return_value="hello",
        ),
        patch(
            "daimon.adapters.slack.attachments.download_as_image_blocks",
            new_callable=AsyncMock,
            return_value=([], []),
        ),
        patch(
            "daimon.adapters.slack.app.run_prepared_turn",
            new_callable=AsyncMock,
            side_effect=terminal_then_raise,
        ),
        pytest.raises(TurnError, match="after its card was repaired"),
    ):
        await app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
            event,
            channel="C_TEST",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.tenant_id,
            thread_id=thread_ts,
            team_id=team_id,
        )

    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert intents == [], "a card repaired to its notice must retire its intent"


async def test_cancelled_initial_card_post_keeps_prepared_intent(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Cancellation during post can follow Slack acceptance, so keep the intent."""
    team_id = "T_CARD_POST_CANCEL"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    thread_ts = "9000000001.000097"
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    app, _ = make_orchestrate_app(db_session_factory)
    post_started = asyncio.Event()

    async def hold_post(url: URL, **kwargs: Any) -> CallbackResult:
        del url, kwargs
        post_started.set()
        await asyncio.Event().wait()
        return CallbackResult(payload={"ok": True, "ts": "1000000000.000001"})

    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(
        "https://slack.com/api/auth.test", payload={"ok": True, "user_id": "U_BOT"}
    )
    fake_slack_web_client.mock.post("https://slack.com/api/chat.postMessage", callback=hold_post)
    event = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": "C_TEST",
        "user": "U_CARD_POST_CANCEL",
        "text": "<@U_BOT> hello",
    }
    admission = MagicMock()
    # What the turn controls read: on the default provider, no move (M03).
    admission.backend_revision = None
    admission.backend_follow = None
    admission.turn_ceiling_s = TURN_CEILING_S
    admission.agent.model.id = "claude-haiku-5-5"
    admission.agent.name = "test-agent"
    admission.agent.model.id = "claude-sonnet-4-6"
    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_host_requester(team_id),
        ),
        patch("daimon.adapters.slack.app.admit", new_callable=AsyncMock, return_value=admission),
    ):
        task = asyncio.create_task(
            app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
                event,
                channel="C_TEST",
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
                thread_id=thread_ts,
                team_id=team_id,
            )
        )
        await asyncio.wait_for(post_started.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert app._cancel_registry == {}  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as s:
        intents = await list_recoverable_turn_card_intents(s, platform="slack")
    assert len(intents) == 1
    assert intents[0].status == "prepared"
    assert intents[0].message_id is None


async def test_orchestrate_queue_coalesce_when_thread_in_flight_adds_hourglass_and_drains_to_one_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """queue_coalesce: a second mention while a turn is in flight adds a ⌛
    reaction and the queued mention drains into exactly one follow-up turn.

    Verifies cancel registry parity.
    """
    team_id = "T_ORCH_80_COALESCE"
    channel = "C_TEST"
    thread_ts = "9000000003.000001"
    event_ts1 = "9000000003.000001"
    event_ts2 = "9000000003.000002"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )

    app, _ = make_orchestrate_app(db_session_factory)

    turn_count = 0
    # Gate that pauses the first run_turn call so event2 can arrive while task1
    # is in-flight.  The test sets this after sending event2.
    first_turn_gate = asyncio.Event()

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        nonlocal turn_count
        turn_count += 1
        if turn_count == 1:
            await first_turn_gate.wait()  # guaranteed suspension — event2 arrives here
        # ToolUseBlock so the tool-use-gated output sweep runs for both turns.
        state = TurnState(
            content=[
                _tool_use_block(id="tu_coal", input={}),
                TextBlock(kind="text", text="Coalesce response"),
            ]
        )
        await lifecycle.on_terminal_success(state)
        return state

    event1: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts1,
        "event_ts": event_ts1,
        "channel": channel,
        "user": "U_TEST_A",
        "text": "<@U_BOT> first",
    }
    event2: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts2,
        "thread_ts": thread_ts,
        "event_ts": event_ts2,
        "channel": channel,
        "user": "U_TEST_B",
        "text": "<@U_BOT> second",
    }

    # Patch all store functions so concurrent tasks don't share the single test connection.
    # The coalesce test verifies queue/drain logic, not DB correctness (that is tested
    # in test_orchestrate_first_turn_*).
    from daimon.core.stores.identity import get_or_create_platform_principal

    async with db_session_factory.begin() as session:
        fake_principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id="U_TEST_A"
        )
    # The patched store returns the same validated Pydantic type the real
    # store returns, so a field the production code reads is a real value
    # or a loud failure, never an auto-generated mock attribute.
    fake_thread_session_row = await _seed_thread_session(
        db_session_factory,
        tenant_id=tenant_id,
        thread_id=thread_ts,
        external_user_id="U_TEST_A",
        ma_session_id="sess-coalesce-001",
    )

    with (
        patch(
            "daimon.core.turn.admission.get_or_create_platform_principal", new_callable=AsyncMock
        ) as mock_principal,
        patch(
            "daimon.core.turn.prepare.get_live_thread_session", new_callable=AsyncMock
        ) as mock_get_session,
        patch(
            "daimon.core.turn.prepare.create_thread_session", new_callable=AsyncMock
        ) as mock_create_ts,
        patch("daimon.adapters.slack.app.update_watermark", new_callable=AsyncMock),
        patch("daimon.core.turn.admission.reconcile_tenant_defaults", new_callable=AsyncMock),
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch("daimon.adapters.slack.app.get_turn_cap", new_callable=AsyncMock, return_value=3),
        patch(
            "daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock
        ) as mock_deliver_outputs,
    ):
        mock_principal.return_value = fake_principal
        mock_get_session.return_value = None  # simulate new thread each time
        mock_create_ts.return_value = fake_thread_session_row
        mock_resolve_agent.return_value = "agent_coalesce_id"
        mock_resolve_env.return_value = "env_coalesce_id"
        mock_create_session.return_value = ma_session(
            id="sess-coalesce-001",
            agent=ma_session_agent(id="agent_coalesce_id"),
            environment_id="env_coalesce_id",
        )
        mock_run_turn.side_effect = _fake_run_turn
        mock_deliver_outputs.side_effect = [RuntimeError("delivery exploded"), None]

        # Start the first orchestrate as a background task.
        task1 = asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event1,
                team_id=team_id,
                channel=channel,
                event_ts=event_ts1,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        )
        # Yield to the event loop so task1 runs past _processing.add(thread_id)
        # and suspends inside run_turn at first_turn_gate.wait().
        await asyncio.sleep(0)

        # Second mention arrives while the first turn is in flight (task1 is
        # paused at first_turn_gate — thread_id is in _processing).
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event2,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts2,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        # Release task1 to complete the first turn and drain event2.
        first_turn_gate.set()

        # Wait for task1 to complete (it also drains the queue).
        await task1

        # Drain the detached output sweeps before asserting on delivery calls.
        # The sleep(0) yields so the tasks' call_soon-scheduled done-callbacks
        # (the _bg_tasks discards) actually run — gather over already-done
        # tasks completes without ever yielding to the event loop.
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)

    # Assert ⌛ reaction was added.
    # reactions.add sends params as query string (url.path == "/api/reactions.add"),
    # so compare on path only — not the full URL which includes query params.
    reactions_calls = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "POST" and url.path == "/api/reactions.add"
        for req in reqs
    ]
    assert len(reactions_calls) >= 1, (
        "reactions_add must be called with 'hourglass_flowing_sand' for the queued mention"
    )

    # Assert exactly 2 turns ran: one for event1, one drain for event2.
    assert turn_count == 2, f"exactly 2 turns must run (1 initial + 1 drain), got {turn_count}"
    assert mock_deliver_outputs.await_count == 2, (
        "a delivery failure is isolated inside a detached sweep task, so the "
        "queued turn never waited for it and both turns still swept"
    )


async def test_second_event_during_cap_read_queues_on_one_thread(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    app, _ = make_orchestrate_app(db_session_factory)
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id="T_CAP_READ_RACE")
    thread_id = "9000000010.000001"
    cap_read = asyncio.Event()
    release_cap = asyncio.Event()
    turn_started = asyncio.Event()
    release_turn = asyncio.Event()
    cap_calls = 0
    active = 0
    max_active = 0
    turns = 0

    async def delayed_cap(*args: Any, **kwargs: Any) -> int:
        nonlocal cap_calls
        cap_calls += 1
        if cap_calls == 1:
            cap_read.set()
            await release_cap.wait()
        return 3

    async def turn(*args: Any, **kwargs: Any) -> None:
        nonlocal active, max_active, turns
        active += 1
        max_active = max(max_active, active)
        turns += 1
        try:
            if turns == 1:
                turn_started.set()
                await release_turn.wait()
        finally:
            active -= 1

    def event(ts: str) -> dict[str, Any]:
        return {"ts": ts, "thread_ts": thread_id, "user": "U_TEST", "text": "hi"}

    async def orchestrate(ts: str) -> None:
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event(ts),
            team_id="T_CAP_READ_RACE",
            channel="C_TEST",
            event_ts=ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

    with (
        patch("daimon.adapters.slack.app.get_turn_cap", side_effect=delayed_cap),
        patch.object(app, "_run_thread_turn", side_effect=turn),
    ):
        first = asyncio.create_task(orchestrate("9000000010.000001"))
        await asyncio.wait_for(cap_read.wait(), timeout=2)
        second = asyncio.create_task(orchestrate("9000000010.000002"))
        try:
            await asyncio.wait_for(turn_started.wait(), timeout=2)
            release_cap.set()
            await asyncio.wait_for(first, timeout=2)
            assert app._pending[("T_CAP_READ_RACE", "C_TEST", thread_id)] == [
                event("9000000010.000001")
            ]  # pyright: ignore[reportPrivateUsage]
        finally:
            release_cap.set()
            release_turn.set()
            await asyncio.gather(first, second)

    assert turns == 2
    assert max_active == 1


async def test_drain_partitions_queued_mentions_by_author_when_two_users_queue_in_one_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Two users queueing behind one in-flight turn drain as TWO turns, one
    per author — never one composite turn under the first author's identity.

    Coalescing distinct authors would run B's instructions inside A's session,
    under A's vault token and Slack visibility, billed to A. The assertion is
    on the sequence of ``external_id`` values reaching principal resolution:
    each turn must resolve its own author.
    """
    team_id = "T_DRAIN_PARTITION"
    channel = "C_TEST"
    thread_ts = "9000000009.000001"
    event_ts1 = "9000000009.000001"
    event_ts2 = "9000000009.000002"
    event_ts3 = "9000000009.000003"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )

    app, _ = make_orchestrate_app(db_session_factory)

    turn_count = 0
    # Gate that pauses the first run_turn call so event2 can arrive while task1
    # is in-flight.  The test sets this after sending event2.
    first_turn_gate = asyncio.Event()

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        nonlocal turn_count
        turn_count += 1
        if turn_count == 1:
            await first_turn_gate.wait()  # guaranteed suspension — event2 arrives here
        # ToolUseBlock so the tool-use-gated output sweep runs for both turns.
        state = TurnState(
            content=[
                _tool_use_block(id="tu_part", input={}),
                TextBlock(kind="text", text="Partitioned response"),
            ]
        )
        await lifecycle.on_terminal_success(state)
        return state

    event1: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts1,
        "event_ts": event_ts1,
        "channel": channel,
        "user": "U_TEST_A",
        "text": "<@U_BOT> first",
    }
    event2: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts2,
        "thread_ts": thread_ts,
        "event_ts": event_ts2,
        "channel": channel,
        "user": "U_TEST_B",
        "text": "<@U_BOT> second",
    }
    event3: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts3,
        "thread_ts": thread_ts,
        "event_ts": event_ts3,
        "channel": channel,
        "user": "U_TEST_A",
        "text": "<@U_BOT> third",
    }

    # Patch all store functions so concurrent tasks don't share the single test connection.
    # The coalesce test verifies queue/drain logic, not DB correctness (that is tested
    # in test_orchestrate_first_turn_*).
    from daimon.core.stores.identity import get_or_create_platform_principal

    async with db_session_factory.begin() as session:
        fake_principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id="U_TEST_A"
        )
    resolved_authors: list[str] = []
    fake_row = await _seed_thread_session(
        db_session_factory,
        tenant_id=tenant_id,
        thread_id=thread_ts,
        external_user_id="U_TEST_A",
        ma_session_id="sess-partition-001",
    )

    with (
        patch(
            "daimon.core.turn.admission.get_or_create_platform_principal", new_callable=AsyncMock
        ) as mock_principal,
        patch(
            "daimon.core.turn.prepare.get_live_thread_session", new_callable=AsyncMock
        ) as mock_get_session,
        patch(
            "daimon.core.turn.prepare.create_thread_session", new_callable=AsyncMock
        ) as mock_create_ts,
        patch("daimon.adapters.slack.app.update_watermark", new_callable=AsyncMock),
        patch("daimon.core.turn.admission.reconcile_tenant_defaults", new_callable=AsyncMock),
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch("daimon.adapters.slack.app.get_turn_cap", new_callable=AsyncMock, return_value=3),
        patch(
            "daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock
        ) as mock_deliver_outputs,
    ):

        async def _capture_principal(*_args: Any, **kwargs: Any) -> Any:
            resolved_authors.append(str(kwargs["external_id"]))
            return fake_principal

        mock_principal.side_effect = _capture_principal
        mock_get_session.return_value = None  # simulate new thread each time
        mock_create_ts.return_value = fake_row
        mock_resolve_agent.return_value = "agent_partition_id"
        mock_resolve_env.return_value = "env_partition_id"
        mock_create_session.return_value = ma_session(
            id="sess-partition-001",
            agent=ma_session_agent(id="agent_partition_id"),
            environment_id="env_partition_id",
        )
        mock_run_turn.side_effect = _fake_run_turn
        mock_deliver_outputs.side_effect = [RuntimeError("delivery exploded"), None, None]

        # Start the first orchestrate as a background task.
        task1 = asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event1,
                team_id=team_id,
                channel=channel,
                event_ts=event_ts1,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        )
        # Yield to the event loop so task1 runs past _processing.add(thread_id)
        # and suspends inside run_turn at first_turn_gate.wait().
        await asyncio.sleep(0)

        # Second mention arrives while the first turn is in flight (task1 is
        # paused at first_turn_gate — thread_id is in _processing).
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event2,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts2,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event3,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts3,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        # Release task1 to complete the first turn and drain the queue.
        first_turn_gate.set()

        # Wait for task1 to complete (it also drains the queue).
        await task1

        # Drain the detached output sweeps before asserting on delivery calls.
        # The sleep(0) yields so the tasks' call_soon-scheduled done-callbacks
        # (the _bg_tasks discards) actually run — gather over already-done
        # tasks completes without ever yielding to the event loop.
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)

    # Assert ⌛ reactions were added for both queued mentions.
    reactions_calls = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "POST" and url.path == "/api/reactions.add"
        for req in reqs
    ]
    assert len(reactions_calls) >= 2, (
        "reactions_add must be called with 'hourglass_flowing_sand' for each queued mention"
    )

    assert turn_count == 3, (
        "three turns must run — the initial A turn plus one drain turn per "
        f"distinct queued author, got {turn_count}"
    )
    assert resolved_authors == ["U_TEST_A", "U_TEST_B", "U_TEST_A"], (
        "each drained turn must resolve its OWN author's principal; a composite "
        "turn would resolve U_TEST_A twice and never resolve U_TEST_B "
        f"(confused deputy), got {resolved_authors}"
    )


async def _drive_drain(
    app: Any,
    *,
    team_id: str,
    channel: str,
    thread_ts: str,
    tenant_id: uuid.UUID,
    web_client: Any,
    root_event: dict[str, Any],
    queued_events: list[dict[str, Any]],
    turn_side_effect: Any = None,
) -> list[dict[str, Any]]:
    """Run one _orchestrate whose first turn is held open while `queued_events`
    arrive, then release it so the drain loop runs.

    Returns one record per _run_thread_turn call: the author, the composed
    content override, and the files that reached that turn. _run_thread_turn is
    the drain loop's only output, so it is the honest observable for "which
    turns ran, for whom, with what" — the question this whole partition exists
    to answer.
    """
    calls: list[dict[str, Any]] = []
    first_turn_gate = asyncio.Event()

    async def _spy_turn(event: dict[str, Any], **kwargs: Any) -> None:
        calls.append(
            {
                "user": event.get("user"),
                "content_override": kwargs.get("content_override"),
                "files": kwargs.get("files") or [],
            }
        )
        if len(calls) == 1:
            await first_turn_gate.wait()
        elif turn_side_effect is not None:
            turn_side_effect(event)

    app._run_thread_turn = _spy_turn  # type: ignore[method-assign]

    # These queue tests use one test connection; cap lookup is covered separately.
    with patch("daimon.adapters.slack.app.get_turn_cap", new=AsyncMock(return_value=3)):
        task = asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                root_event,
                team_id=team_id,
                channel=channel,
                event_ts=str(root_event["event_ts"]),
                web_client=web_client,
                tenant_id=tenant_id,
            )
        )
        await asyncio.sleep(0)  # let task reach the gate inside the first turn

        for ev in queued_events:
            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                ev,
                team_id=team_id,
                channel=channel,
                event_ts=str(ev["event_ts"]),
                web_client=web_client,
                tenant_id=tenant_id,
            )

        first_turn_gate.set()
        await task
    return calls


def _mention(
    *,
    ts: str,
    user: str | None,
    text: str,
    channel: str,
    thread_ts: str | None = None,
    files: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    ev: dict[str, Any] = {
        "type": "app_mention",
        "ts": ts,
        "event_ts": ts,
        "channel": channel,
        "text": text,
    }
    if user is not None:
        ev["user"] = user
    if thread_ts is not None:
        ev["thread_ts"] = thread_ts
    if files is not None:
        ev["files"] = files
    return ev


async def test_drain_merges_each_authors_files_and_never_crosses_them_between_authors(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Files must follow their author into that author's turn, and only there.

    The partition merges files across all of one author's queued events; a
    regression that used only user_events[0] would silently drop files on their
    later mentions, and one that kept the old flat _collect_files(queued) would
    hand A's upload to B's session.
    """
    team_id, channel = "T_DRAIN_FILES", "C_TEST"
    thread_ts = "9100000001.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)

    calls = await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_A", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(
                ts="9100000001.000002",
                user="U_A",
                text="<@U_BOT> a1",
                channel=channel,
                thread_ts=thread_ts,
                files=[{"id": "F_A1"}],
            ),
            _mention(
                ts="9100000001.000003",
                user="U_B",
                text="<@U_BOT> b1",
                channel=channel,
                thread_ts=thread_ts,
                files=[{"id": "F_B1"}],
            ),
            _mention(
                ts="9100000001.000004",
                user="U_A",
                text="<@U_BOT> a2",
                channel=channel,
                thread_ts=thread_ts,
                files=[{"id": "F_A2"}],
            ),
        ],
    )

    drained = calls[1:]
    by_user = {c["user"]: c for c in drained}
    assert set(by_user) == {"U_A", "U_B"}, (
        f"exactly one drained turn per distinct author, got {[c['user'] for c in drained]}"
    )
    assert [f["id"] for f in by_user["U_A"]["files"]] == ["F_A1", "F_A2"], (
        "U_A's turn must carry files from BOTH of their queued mentions, in "
        f"arrival order, got {by_user['U_A']['files']}"
    )
    assert [f["id"] for f in by_user["U_B"]["files"]] == ["F_B1"], (
        f"U_B's turn must carry only their own file, got {by_user['U_B']['files']}"
    )


async def test_drain_runs_remaining_authors_when_one_authors_turn_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """One author's failure must not consume the others' mentions.

    Their events are already popped from _pending, so the finally-block notice
    cannot reach them — without per-author isolation they vanish with no turn
    and no message at all.
    """
    team_id, channel = "T_DRAIN_ISOLATE", "C_TEST"
    thread_ts = "9100000002.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)

    def _explode_for_a(event: dict[str, Any]) -> None:
        if event.get("user") == "U_A":
            raise SlackApiError("boom", response={"ok": False, "error": "internal_error"})

    calls = await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(
                ts="9100000002.000002",
                user="U_A",
                text="<@U_BOT> a",
                channel=channel,
                thread_ts=thread_ts,
            ),
            _mention(
                ts="9100000002.000003",
                user="U_B",
                text="<@U_BOT> b",
                channel=channel,
                thread_ts=thread_ts,
            ),
        ],
        turn_side_effect=_explode_for_a,
    )

    attempted = [c["user"] for c in calls[1:]]
    assert attempted == ["U_A", "U_B"], (
        "U_B's turn must still be attempted after U_A's raised; a bare await "
        f"would abandon the rest of the queue, got {attempted}"
    )
    posts = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "POST" and url.path == "/api/chat.postMessage"
        for req in reqs
    ]

    assert any("Slack didn't accept that." in str(r.kwargs) for r in posts), (
        "the author whose turn raised must be told, not silently dropped"
    )


async def test_drain_skips_an_event_with_no_author_and_still_runs_the_real_ones(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """An event with no `user` must not form its own turn.

    Partitioning on a defaulted "" would resolve a principal for the empty
    string and bill a phantom account. Discord cannot reach this state because
    a Message always has an author.
    """
    team_id, channel = "T_DRAIN_NOAUTHOR", "C_TEST"
    thread_ts = "9100000003.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)

    calls = await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(
                ts="9100000003.000002",
                user=None,
                text="<@U_BOT> ghost",
                channel=channel,
                thread_ts=thread_ts,
            ),
            _mention(
                ts="9100000003.000003",
                user="U_REAL",
                text="<@U_BOT> real",
                channel=channel,
                thread_ts=thread_ts,
            ),
        ],
    )

    drained = [c["user"] for c in calls[1:]]
    assert drained == ["U_REAL"], (
        f"the authorless event must run no turn at all, got authors {drained}"
    )


_REACTIONS_REMOVE_PATTERN = re.compile(r"https://slack\.com/api/reactions\.remove.*")


def _cleared_pending_reactions(fake: Any) -> list[str]:
    """Message timestamps whose ⌛ the app asked Slack to remove, in call order."""
    return [
        url.query["timestamp"]
        for (method, url), reqs in fake.mock.requests.items()
        if method == "POST"
        and url.path == "/api/reactions.remove"
        and url.query.get("name") == "hourglass_flowing_sand"
        for _ in reqs
    ]


async def _provisioned_drain_app(
    db_session_factory: async_sessionmaker[AsyncSession], team_id: str
) -> tuple[Any, uuid.UUID]:
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)
    return app, derive_tenant_uuid(platform="slack", workspace_id=team_id)


async def test_coalesced_drain_clears_the_pending_reaction_from_every_original_request(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    team_id, channel, thread_ts = "T_HOURGLASS_COALESCE", "C_TEST", "9100000010.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, payload={"ok": True}, repeat=True)
    queued = ["9100000010.000002", "9100000010.000003"]

    calls = await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_A", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(ts=ts, user="U_A", text=f"<@U_BOT> {ts}", channel=channel, thread_ts=thread_ts)
            for ts in queued
        ],
    )

    assert len(calls) == 2, f"both queued requests must coalesce into one turn, got {calls}"
    assert sorted(_cleared_pending_reactions(fake_slack_web_client)) == queued, (
        "each request answered by the coalesced turn must lose its ⌛"
    )


async def test_drain_clears_the_pending_reaction_for_each_author(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    team_id, channel, thread_ts = "T_HOURGLASS_AUTHORS", "C_TEST", "9100000011.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, payload={"ok": True}, repeat=True)

    calls = await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(
                ts="9100000011.000002",
                user="U_A",
                text="<@U_BOT> a1",
                channel=channel,
                thread_ts=thread_ts,
            ),
            _mention(
                ts="9100000011.000003",
                user="U_B",
                text="<@U_BOT> b",
                channel=channel,
                thread_ts=thread_ts,
            ),
            _mention(
                ts="9100000011.000004",
                user="U_A",
                text="<@U_BOT> a2",
                channel=channel,
                thread_ts=thread_ts,
            ),
        ],
    )

    assert [c["user"] for c in calls[1:]] == ["U_A", "U_B"]
    assert sorted(_cleared_pending_reactions(fake_slack_web_client)) == [
        "9100000011.000002",
        "9100000011.000003",
        "9100000011.000004",
    ]


async def test_drain_clears_the_pending_reaction_when_a_drained_turn_fails(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    team_id, channel, thread_ts = "T_HOURGLASS_FAIL", "C_TEST", "9100000012.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, payload={"ok": True}, repeat=True)

    def _explode(event: dict[str, Any]) -> None:
        raise SlackApiError("boom", response={"ok": False, "error": "internal_error"})

    await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(
                ts="9100000012.000002",
                user="U_A",
                text="<@U_BOT> a",
                channel=channel,
                thread_ts=thread_ts,
            ),
        ],
        turn_side_effect=_explode,
    )

    assert _cleared_pending_reactions(fake_slack_web_client) == ["9100000012.000002"]


async def test_cancelled_drain_clears_the_pending_reaction_of_every_popped_request(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Cancelling U_A's drained turn also abandons U_B's batch, popped alongside it."""
    team_id, channel, thread_ts = "T_HOURGLASS_CANCEL", "C_TEST", "9100000013.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, payload={"ok": True}, repeat=True)
    root_gate = asyncio.Event()
    drained_turn_started = asyncio.Event()

    async def _spy_turn(event: dict[str, Any], **kwargs: Any) -> None:
        if event["ts"] == thread_ts:
            await root_gate.wait()
            return
        drained_turn_started.set()
        await asyncio.Event().wait()

    app._run_thread_turn = _spy_turn  # type: ignore[method-assign]
    root = _mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel)
    queued = [
        _mention(
            ts="9100000013.000002",
            user="U_A",
            text="<@U_BOT> a",
            channel=channel,
            thread_ts=thread_ts,
        ),
        _mention(
            ts="9100000013.000003",
            user="U_B",
            text="<@U_BOT> b",
            channel=channel,
            thread_ts=thread_ts,
        ),
    ]
    with patch("daimon.adapters.slack.app.get_turn_cap", new=AsyncMock(return_value=3)):
        task = asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                root,
                team_id=team_id,
                channel=channel,
                event_ts=thread_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        )
        await asyncio.sleep(0)
        for ev in queued:
            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                ev,
                team_id=team_id,
                channel=channel,
                event_ts=ev["ts"],
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        root_gate.set()
        await drained_turn_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert sorted(_cleared_pending_reactions(fake_slack_web_client)) == [
        "9100000013.000002",
        "9100000013.000003",
    ]


@pytest.mark.parametrize(
    ("owner_exit", "words"),
    [
        ("raises", ("Something went wrong handling that.", "Try again.")),
        ("busy", ("Daimon's AI service is busy.", "Try again in a minute.", "Ref ")),
        ("cancelled", ("Something went wrong handling that.", "Try again.")),
    ],
)
async def test_undrained_requests_lose_their_pending_reaction(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    owner_exit: str,
    words: tuple[str, ...],
) -> None:
    """Requests still pending when the owning turn ends abnormally are never drained. Each is
    told why: the cause of a known failure, else that something went wrong."""
    team_id, channel, thread_ts = (
        f"T_HOURGLASS_UNDRAINED_{owner_exit}",
        "C_TEST",
        "9100000014.000001",
    )
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, payload={"ok": True}, repeat=True)
    root_gate = asyncio.Event()
    escaped = (
        ProviderError("overloaded", retryable=True)
        if owner_exit == "busy"
        else RuntimeError("owner turn escaped")
    )

    async def _spy_turn(event: dict[str, Any], **kwargs: Any) -> None:
        await root_gate.wait()
        raise escaped

    app._run_thread_turn = _spy_turn  # type: ignore[method-assign]
    root = _mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel)
    queued = [
        _mention(
            ts="9100000014.000002",
            user="U_A",
            text="<@U_BOT> a",
            channel=channel,
            thread_ts=thread_ts,
        ),
        _mention(
            ts="9100000014.000003",
            user=None,
            text="<@U_BOT> ghost",
            channel=channel,
            thread_ts=thread_ts,
        ),
    ]
    with patch("daimon.adapters.slack.app.get_turn_cap", new=AsyncMock(return_value=3)):
        task = asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                root,
                team_id=team_id,
                channel=channel,
                event_ts=thread_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        )
        await asyncio.sleep(0)
        for ev in queued:
            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                ev,
                team_id=team_id,
                channel=channel,
                event_ts=ev["ts"],
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        if owner_exit != "cancelled":
            root_gate.set()
            with pytest.raises(type(escaped)):
                await task
        else:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    assert sorted(_cleared_pending_reactions(fake_slack_web_client)) == [
        "9100000014.000002",
        "9100000014.000003",
    ]
    notices = _sent(fake_slack_web_client, "chat.postMessage")
    assert [notice["thread_ts"] for notice in notices] == [thread_ts, thread_ts]
    for notice in notices:
        for line in words:
            assert line in shown_text(notice)


async def test_a_mention_queued_behind_a_failed_follow_up_check_reads_the_cause(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    team_id, channel, thread_ts = "T_UNDRAINED_FOLLOW_UP", "C_TEST", "9100000015.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    refused = SlackApiError("refused", {"ok": False, "error": "ratelimited"})
    app._dispatch_continuations = AsyncMock(side_effect=refused)  # type: ignore[method-assign]
    app._pending[(team_id, channel, thread_ts)] = [
        _mention(ts="9100000015.000002", user="U_A", text="<@U_BOT> a", channel=channel)
    ]

    with pytest.raises(SlackApiError):
        await app.dispatch_continuations_in_thread(
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
            channel=channel,
            thread_id=thread_ts,
            account_id=uuid.uuid4(),
            team_id=team_id,
        )

    [notice] = _sent(fake_slack_web_client, "chat.postMessage")
    assert "Slack didn't accept that." in shown_text(notice)


async def test_drain_clears_the_pending_reaction_of_an_authorless_request(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    team_id, channel, thread_ts = "T_HOURGLASS_NOAUTHOR", "C_TEST", "9100000015.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, payload={"ok": True}, repeat=True)

    await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(
                ts="9100000015.000002",
                user=None,
                text="<@U_BOT> ghost",
                channel=channel,
                thread_ts=thread_ts,
            ),
        ],
    )

    assert _cleared_pending_reactions(fake_slack_web_client) == ["9100000015.000002"]


@pytest.mark.parametrize(
    "removal",
    [
        {"payload": {"ok": False, "error": "no_reaction"}},
        {"payload": {"ok": False, "error": "message_not_found"}},
        {"payload": {"ok": False, "error": "ratelimited"}},
        {"exception": aiohttp.ClientConnectionError("reset")},
    ],
    ids=["no_reaction", "message_not_found", "ratelimited", "transport"],
)
async def test_failed_pending_reaction_removal_leaves_the_drained_turn_intact(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    removal: dict[str, Any],
) -> None:
    team_id, channel, thread_ts = "T_HOURGLASS_REMOVE_ERR", "C_TEST", "9100000016.000001"
    app, tenant_id = await _provisioned_drain_app(db_session_factory, team_id)
    fake_slack_web_client.mock.post(_REACTIONS_REMOVE_PATTERN, repeat=True, **removal)

    calls = await _drive_drain(
        app,
        team_id=team_id,
        channel=channel,
        thread_ts=thread_ts,
        tenant_id=tenant_id,
        web_client=fake_slack_web_client.client,
        root_event=_mention(ts=thread_ts, user="U_ROOT", text="<@U_BOT> root", channel=channel),
        queued_events=[
            _mention(ts=ts, user=user, text=f"<@U_BOT> {ts}", channel=channel, thread_ts=thread_ts)
            for ts, user in [("9100000016.000002", "U_A"), ("9100000016.000003", "U_B")]
        ],
    )

    assert [c["user"] for c in calls[1:]] == ["U_A", "U_B"], (
        "a failed reaction removal must not abandon or replay the remaining drain"
    )
    assert sorted(_cleared_pending_reactions(fake_slack_web_client)) == [
        "9100000016.000002",
        "9100000016.000003",
    ]
    posts = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "POST" and url.path == "/api/chat.postMessage"
        for req in reqs
    ]
    assert not any("Something went wrong" in str(r.kwargs) for r in posts), (
        "a cosmetic cleanup failure must not surface as a turn failure"
    )


async def test_on_request_when_tokens_revoked_carries_an_empty_bot_list_does_not_tear_down() -> (
    None
):
    """`{"bot": []}` is the payload that separates truthiness from key-presence.

    A discriminator written as `"bot" in tokens` would tear the workspace down
    on an empty list; the guard tests non-emptiness.
    """
    fake_client = _FakeSocketClient()
    app = _make_app()

    torn_down: list[str] = []

    async def _spy_teardown(*, team_id: str, event_time: datetime | None = None) -> None:
        torn_down.append(team_id)

    app._handle_teardown = _spy_teardown  # type: ignore[method-assign]

    req = _make_events_api_request(
        event_type="tokens_revoked",
        extra_event={"tokens": {"oauth": ["U_TEST"], "bot": []}},
    )
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    assert torn_down == [], (
        f"an empty bot list revokes no bot token — teardown must not run, got {torn_down}"
    )


async def test_run_thread_turn_text_only_turn_spawns_no_output_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A turn whose TurnState carries no ToolUseBlock spawns no sweep at all —
    a text-only turn cannot have written a file."""
    team_id = "T_SWEEP_GATE"
    channel = "C_TEST"
    thread_ts = "9000000020.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        state = TurnState(content=[TextBlock(kind="text", text="Just words.")])
        await lifecycle.on_terminal_success(state)
        return state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_GATE",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch(
            "daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock
        ) as mock_deliver_outputs,
    ):
        mock_resolve_agent.return_value = "agent_sweep_id"
        mock_resolve_env.return_value = "env_sweep_id"
        mock_create_session.return_value = ma_session(
            id="sess-gate-001",
            agent=ma_session_agent(id="agent_sweep_id"),
            environment_id="env_sweep_id",
        )
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        assert app._output_sweeps == {}, (  # pyright: ignore[reportPrivateUsage]
            "a text-only turn must not register any output sweep"
        )
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)
        mock_deliver_outputs.assert_not_awaited()


async def test_run_thread_turn_output_sweep_is_detached_from_turn_path(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The turn path returns while the sweep is still running — the sweep is a
    detached background task, not an inline await."""
    team_id = "T_SWEEP_DETACH"
    channel = "C_TEST"
    thread_ts = "9000000021.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        state = TurnState(
            content=[
                _tool_use_block(id="tu_det", input={}),
                TextBlock(kind="text", text="Done."),
            ]
        )
        await lifecycle.on_terminal_success(state)
        return state

    gate = asyncio.Event()

    async def _blocked_delivery(*args: Any, **kwargs: Any) -> None:
        await gate.wait()

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_DETACH",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch(
            "daimon.adapters.slack.app.deliver_session_outputs",
            new_callable=AsyncMock,
        ) as mock_deliver_outputs,
    ):
        mock_resolve_agent.return_value = "agent_sweep_id"
        mock_resolve_env.return_value = "env_sweep_id"
        mock_create_session.return_value = ma_session(
            id="sess-detach-001",
            agent=ma_session_agent(id="agent_sweep_id"),
            environment_id="env_sweep_id",
        )
        mock_run_turn.side_effect = _fake_run_turn
        mock_deliver_outputs.side_effect = _blocked_delivery

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        # _orchestrate returned while the sweep is still blocked on the gate.
        assert not gate.is_set(), "the gate must still be unset when the turn path returns"
        sweeps = list(app._output_sweeps.values())  # pyright: ignore[reportPrivateUsage]
        assert len(sweeps) == 1 and not sweeps[0].done(), (
            "the sweep must still be running after _orchestrate returned — it is detached"
        )

        gate.set()
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)
        mock_deliver_outputs.assert_awaited_once()


async def test_run_thread_turn_two_turns_same_session_chain_sweeps_serially(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Two turns on the same MA session never sweep concurrently — the second
    sweep awaits the first, preserving the serial invariant post-then-delete
    requires."""
    team_id = "T_SWEEP_CHAIN"
    channel = "C_TEST"
    thread_ts = "9000000022.000001"
    event_ts2 = "9000000022.000002"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        state = TurnState(
            content=[
                _tool_use_block(id="tu_chain", input={}),
                TextBlock(kind="text", text="Chained."),
            ]
        )
        await lifecycle.on_terminal_success(state)
        return state

    order: list[str] = []
    release_events = [asyncio.Event(), asyncio.Event()]
    delivery_calls = 0

    async def _recording_delivery(*args: Any, **kwargs: Any) -> None:
        nonlocal delivery_calls
        delivery_calls += 1
        call_number = delivery_calls
        order.append(f"start:{call_number}")
        await release_events[call_number - 1].wait()
        order.append(f"end:{call_number}")

    event1: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_CHAIN",
        "text": "<@U_BOT> first",
    }
    event2: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts2,
        "thread_ts": thread_ts,
        "event_ts": event_ts2,
        "channel": channel,
        "user": "U_TEST_CHAIN",
        "text": "<@U_BOT> second",
    }

    with (
        patch(
            "daimon.core.turn.prepare.get_live_thread_session", new_callable=AsyncMock
        ) as mock_get_session,
        patch(
            "daimon.core.turn.prepare.create_thread_session", new_callable=AsyncMock
        ) as mock_create_ts,
        patch("daimon.adapters.slack.app.update_watermark", new_callable=AsyncMock),
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch(
            "daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock
        ) as mock_deliver_outputs,
    ):
        mock_get_session.return_value = None
        # The patched store returns the same validated Pydantic type the real
        # store returns, so a field the production code reads is a real value
        # or a loud failure, never an auto-generated mock attribute.
        fake_thread_session_row = await _seed_thread_session(
            db_session_factory,
            tenant_id=tenant_id,
            thread_id=thread_ts,
            external_user_id="U_TEST_CHAIN",
            ma_session_id="sess-chain-001",
        )
        mock_create_ts.return_value = fake_thread_session_row
        mock_resolve_agent.return_value = "agent_sweep_id"
        mock_resolve_env.return_value = "env_sweep_id"
        # Both turns land on the SAME MA session id — the chain key.
        mock_create_session.return_value = ma_session(
            id="sess-chain-001",
            agent=ma_session_agent(id="agent_sweep_id"),
            environment_id="env_sweep_id",
        )
        mock_run_turn.side_effect = _fake_run_turn
        mock_deliver_outputs.side_effect = _recording_delivery

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event1,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )
        await asyncio.sleep(0)  # let sweep 1 reach its release-event wait
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event2,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts2,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )
        await asyncio.sleep(0)

        release_events[0].set()
        release_events[1].set()
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)

    assert order == ["start:1", "end:1", "start:2", "end:2"], (
        f"the second sweep must never start before the first finished, got {order}"
    )


async def test_orchestrate_eyes_reaction_transport_error_does_not_leak_thread_slot(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A transport error (not a SlackApiError) on the 👀 ack must not leak state.

    The eyes reactions_add call now sits inside the try/finally that releases
    _processing and the tenant in-flight slot. A network blip on that call
    (aiohttp.ClientError / asyncio.TimeoutError, not just SlackApiError) must
    not leave the thread stuck in _processing forever.
    """
    team_id = "T_ORCH_80_EYES_XPORT"
    channel = "C_TEST"
    thread_ts = "9000000006.000001"
    event_ts = thread_ts
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )

    app, _ = make_orchestrate_app(db_session_factory)

    # Override the shared fixture's repeat=True 200-OK reactions.add matcher:
    # aioresponses matches in registration order, so the fixture's default
    # (registered first) would otherwise always win. Clear and re-register
    # with the transport-error matcher first (consumed once, since it isn't
    # ``repeat``), then restore the rest of the defaults for any subsequent
    # calls the turn makes.
    reactions_add_pattern = re.compile(r"https://slack\.com/api/reactions\.add.*")
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        reactions_add_pattern,
        exception=aiohttp.ClientOSError("connection reset"),
    )
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        reactions_add_pattern,
        payload={"ok": True},
        repeat=True,
    )
    for method in ("auth.test", "chat.postMessage", "chat.update", "chat.postEphemeral"):
        fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
            f"https://slack.com/api/{method}",
            payload={"ok": True, "ts": "1000000000.000001", "channel": "C_TEST"},
            repeat=True,
        )
    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        re.compile(r"https://slack\.com/api/users\.info.*"),
        payload={
            "ok": True,
            "user": {
                "deleted": False,
                "is_bot": False,
                "id": "U_TEST_EYES_XPORT",
                "name": "tester",
                "team_id": team_id,
            },
        },
        repeat=True,
    )
    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        re.compile(r"https://slack\.com/api/conversations\.replies.*"),
        payload={"ok": True, "messages": [], "has_more": False},
        repeat=True,
    )
    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        re.compile(r"https://slack\.com/api/users\.info.*"),
        payload={
            "ok": True,
            "user": {
                "deleted": False,
                "is_bot": False,
                "id": "U_TEST_EYES_XPORT",
                "name": "tester",
                "is_admin": False,
                "is_owner": False,
                "is_primary_owner": False,
            },
        },
        repeat=True,
    )

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
        await lifecycle.on_terminal_success(state)
        return state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_TEST_EYES_XPORT",
        "text": "<@U_BOT> hello",
    }

    _fake_session = ma_session(
        id="sess-eyes-xport-001",
        agent=ma_session_agent(id="agent_eyes_xport_id"),
        environment_id="env_eyes_xport_id",
    )

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_eyes_xport_id"
        mock_resolve_env.return_value = "env_eyes_xport_id"
        mock_create_session.return_value = _fake_session
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

    assert mock_run_turn.await_count == 1, (
        "the turn must still run despite the eyes reaction transport error"
    )
    assert (team_id, channel, thread_ts) not in app._processing, (  # pyright: ignore[reportPrivateUsage]
        "thread slot must be released even when the eyes reaction raises a transport error"
    )
    assert app.turn_queue.in_flight(tenant_id) == 0, (
        "tenant in-flight slot must be released even when the eyes reaction raises a transport error"
    )


async def test_orchestrate_tenant_cap_when_exhausted_sends_ephemeral_and_skips_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """tenant_cap: when the per-tenant concurrency cap is exhausted, the adapter
    posts a chat_postEphemeral rejection and does NOT start a turn.

    Verifies STURN-06 / T-80-05.
    """
    team_id = "T_ORCH_80_CAP"
    channel = "C_TEST"
    event_ts = "9000000004.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    cap = 2

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)

    async with db_session_factory() as session, session.begin():
        await set_turn_cap(session, tenant_id=tenant_id, cap=cap)

    app, _ = make_orchestrate_app(db_session_factory, max_concurrent_turns_per_tenant=3)

    # Saturate the tenant's slots and leave no queue room: the plain refusal
    # is the last resort once the queue is full.
    app.turn_queue.max_queued_per_tenant = 0
    for _ in range(cap):
        app.turn_queue.claim(tenant_id)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_TEST_CAP",
        "text": "<@U_BOT> hello",
    }

    with (
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        structlog.testing.capture_logs() as captured,
    ):
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

    # Assert chat_postEphemeral was called.
    ephemeral_url = URL("https://slack.com/api/chat.postEphemeral")
    ephemeral_calls = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == ephemeral_url
        for req in reqs
    ]
    assert len(ephemeral_calls) >= 1, (
        "chat_postEphemeral must be called when the per-tenant cap is exhausted"
    )

    # Assert run_turn was NOT called.
    mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    # The ephemeral leaves no transcript or history trace, so this log line is
    # the only server-side evidence a shed happened — its absence made a shed
    # turn indistinguishable from a dropped event.
    shed_logs = [c for c in captured if c.get("event") == "turn.skipped.concurrency_shed"]
    assert len(shed_logs) == 1, "the concurrency shed must log exactly one skip event"
    assert shed_logs[0]["in_flight"] == cap and shed_logs[0]["cap"] == cap, (
        "the shed log must carry the in-flight count and cap for the operator"
    )


@pytest.mark.parametrize(
    ("refused", "event_name"),
    [
        (AdmissionDenied(reason="cap_exceeded"), "turn.skipped.over_cap"),
        (AdmissionDenied(reason="membership_unavailable"), "turn.skipped.membership_unavailable"),
        (
            AdmissionDenied(reason="backend_unsupported", cause="agent_backend", provider="openai"),
            "turn.skipped.backend_unsupported",
        ),
    ],
)
async def test_a_refusal_is_logged_as_its_own_reason(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    refused: AdmissionDenied,
    event_name: str,
) -> None:
    await provision_tenant(db_session_factory, platform="slack", workspace_id="T_REFUSED")
    app, _ = make_orchestrate_app(db_session_factory)
    event = {
        "type": "app_mention",
        "ts": "9.1",
        "event_ts": "9.1",
        "channel": "C_REFUSED",
        "user": "U_REFUSED",
        "text": "<@U_BOT> hi",
    }
    with (
        patch("daimon.adapters.slack.app.admit", new_callable=AsyncMock, side_effect=refused),
        structlog.testing.capture_logs() as captured,
    ):
        await app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
            event,
            channel="C_REFUSED",
            web_client=fake_slack_web_client.client,
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id="T_REFUSED"),
            thread_id="9.1",
            team_id="T_REFUSED",
        )
    skipped = [row for row in captured if row["event"].startswith("turn.skipped.")]
    assert [row["event"] for row in skipped] == [event_name]
    assert (skipped[0].get("cause"), skipped[0].get("provider")) == (
        refused.cause,
        refused.provider,
    ), "the cause says what to fix"


async def test_orchestrate_first_turn_when_no_agent_configured_posts_guidance_and_skips_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """With no scoped rows and an empty deployment default, the turn must not
    start; the user gets a message pointing at /agent-setup instead.
    """
    team_id = "T_ORCH_NO_CONFIG"
    channel = "C_NO_CONFIG"
    thread_ts = "9000000011.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)

    app, _ = make_orchestrate_app(db_session_factory, deployment_default=DeploymentDefault())

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_NO_CONFIG",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_resolve_agent.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    # A guidance message pointing at /agent-setup must have been posted.
    post_url = URL("https://slack.com/api/chat.postMessage")
    post_bodies = [
        req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}")
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    guidance = [b for b in post_bodies if "agent-setup" in shown_text(b)]
    assert guidance, (
        f"expected a chat.postMessage mentioning /agent-setup, got bodies: {post_bodies}"
    )


# ---------------------------------------------------------------------------
# Billing admission gates + billing posture wiring
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("display_name", ["daimon", "research-bot"])
async def test_run_thread_turn_when_over_balance_blocks_before_session_create(
    display_name: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Over-balance tenant: gate blocks BEFORE create_session, posts the exact
    D-10 balance copy in-thread (chat.postMessage, not ephemeral), and writes
    no usage_events row.
    """
    team_id = "T_ORCH_OVER_BALANCE"
    channel = "C_TEST"
    thread_ts = "9000000020.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)

    app, _ = make_orchestrate_app(db_session_factory)
    assert app.runtime.settings.slack is not None
    app.runtime.settings.slack.bot_display_name = display_name

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_OVER_BALANCE",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = True

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_over_balance.assert_awaited_once()
        assert mock_over_balance.call_args.kwargs["tenant_id"] == tenant_id, (
            "over-balance check must be keyed on tenant_id"
        )
        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    post_url = URL("https://slack.com/api/chat.postMessage")
    post_bodies = [
        req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}")
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    depleted = [
        b
        for b in post_bodies
        if shown_text(b)
        == "Your team has no Daimon credit yet.\n\nAn admin can add some with `/billing`."
    ]
    assert depleted, (
        f"expected the exact D-10 over-balance copy via chat.postMessage, got: {post_bodies}"
    )

    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant_id)
    assert rows == [], "over-balance turn must write zero usage_events rows"


async def test_run_thread_turn_when_over_monthly_limit_blocks_before_session_create(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A person past their monthly limit: the gate blocks BEFORE create_session,
    posts the monthly-limit copy in-thread, and writes no usage_events row.
    """
    team_id = "T_ORCH_OVER_CAP"
    channel = "C_TEST"
    thread_ts = "9000000021.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s, s.begin():
        await allowance_limits.set_default_limit(
            s, tenant_id=tenant_id, amount=Decimal(0), now=datetime.now(UTC)
        )

    app, _ = make_orchestrate_app(db_session_factory)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_OVER_CAP",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = False

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    post_url = URL("https://slack.com/api/chat.postMessage")
    post_bodies = [
        req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}")
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    cap_msgs = [
        b
        for b in post_bodies
        if shown_text(b)
        == "You've used your monthly limit.\n\nAsk the team running Daimon to raise it."
    ]
    assert cap_msgs, f"expected the monthly-limit copy via chat.postMessage, got: {post_bodies}"

    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant_id)
    assert rows == [], "a refused turn must write zero usage_events rows"


async def test_run_thread_turn_when_over_channel_budget_blocks_before_session_create(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A channel over its budget: the gate runs on the Slack channel and the
    mention gets the budget notice in-thread instead of a turn."""
    team_id = "T_ORCH_OVER_BUDGET"
    channel = "C_TEST"
    thread_ts = "9000000031.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    app, _ = make_orchestrate_app(db_session_factory)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_OVER_BUDGET",
        "text": "<@U_BOT> hello",
    }

    with (
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as agent,
        patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock) as env,
        patch("daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock) as balance,
        patch("daimon.core.spend_gate.is_over_channel_budget", new_callable=AsyncMock) as budget,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
    ):
        agent.return_value = "agent_test_id"
        env.return_value = "env_test_id"
        balance.return_value = False
        budget.return_value = True

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        assert budget.call_args.kwargs["platform"] == "slack"
        assert budget.call_args.kwargs["channel_id"] == channel
        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    post_url = URL("https://slack.com/api/chat.postMessage")
    texts = [
        shown_text(req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}"))
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    assert any("budget is used up" in text for text in texts), texts


async def test_run_thread_turn_when_unblocked_writes_usage_event_and_ledger_debit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Unblocked turn: a Billed posture is wired into run_turn; a
    span.model_request_end event drives exactly one usage_events row and one
    tenant_ledger debit via the real record_turn_usage writer.
    """
    from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
        BetaManagedAgentsSpanModelRequestEndEvent,
    )

    team_id = "T_ORCH_USAGE_BILLED"
    channel = "C_TEST"
    thread_ts = "9000000022.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)

    app, _ = make_orchestrate_app(db_session_factory)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_USAGE_BILLED",
        "text": "<@U_BOT> hello",
    }

    _now = datetime.now(UTC)
    _fake_session = ma_session(
        id="sess-usage-billed",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    model_request_end_event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_slack_usage_1",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(),
        processed_at=_now,
        type="span.model_request_end",
    )

    async def _fake_run_turn(
        *, lifecycle: Any, billing: BillingPosture, **kwargs: Any
    ) -> TurnState:
        assert isinstance(billing, Billed), "unblocked Slack turn must wire a Billed posture"
        await billing.record(event=model_request_end_event)
        state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
        await lifecycle.on_terminal_success(state)
        return state

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = False
        mock_create_session.return_value = _fake_session
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_run_turn.assert_called_once()
        call_kwargs = mock_run_turn.call_args.kwargs
        billing = call_kwargs["billing"]
        assert isinstance(billing, Billed), "billing must be wired as Billed into run_turn"

    usage_rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant_id)
    assert len(usage_rows) == 1, "unblocked turn must write exactly one usage_events row"
    assert usage_rows[0].event_id == "evt_slack_usage_1"
    assert usage_rows[0].managed_session_id == "sess-usage-billed"
    assert usage_rows[0].model == "claude-sonnet-4-6"

    ledger_rows = await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant_id)
    assert len(ledger_rows) == 1, "unblocked turn must write exactly one tenant_ledger debit"
    assert ledger_rows[0].delta_usd < 0, "the ledger row must be a debit (negative delta_usd)"


# ---------------------------------------------------------------------------
# Billing admission gates + billing posture wiring on a REUSED (already-live)
# thread session — a follow-up turn must be gated and billed identically to
# a first turn.
# ---------------------------------------------------------------------------


async def test_run_thread_turn_reused_session_over_balance_blocks_and_skips_run_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A follow-up turn on an already-live thread is blocked by the
    over-balance gate before run_turn, and writes no usage_events row.
    """
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_ORCH_REUSED_OVER_BALANCE"
    channel = "C_TEST"
    thread_ts = "9000000030.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        principal = await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_REUSED_BALANCE"
        )
        await s.commit()
    async with db_session_factory() as s:
        await create_thread_session(
            s,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_ts,
            account_id=principal.account_id,
            ma_session_id="sess-reused-over-balance",
            budget_channel_id=channel,
            watermark_message_id="9000000030.000000",
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": "9000000030.000002",
        "thread_ts": thread_ts,
        "event_ts": "9000000030.000002",
        "channel": channel,
        "user": "U_TEST_REUSED_BALANCE",
        "text": "<@U_BOT> follow-up",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = True

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts="9000000030.000002",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_over_balance.assert_awaited_once()
        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    post_url = URL("https://slack.com/api/chat.postMessage")
    post_bodies = [
        req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}")
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    depleted = [
        b
        for b in post_bodies
        if shown_text(b)
        == "Your team has no Daimon credit yet.\n\nAn admin can add some with `/billing`."
    ]
    assert depleted, (
        f"expected the exact over-balance copy via chat.postMessage, got: {post_bodies}"
    )

    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant_id)
    assert rows == [], "blocked reused-session turn must write zero usage_events rows"


async def test_run_thread_turn_reused_session_over_monthly_limit_blocks_and_skips_run_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A follow-up turn on an already-live thread by a person past their monthly limit
    is blocked by the gate before run_turn, and writes no usage_events row.
    """
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_ORCH_REUSED_OVER_CAP"
    channel = "C_TEST"
    thread_ts = "9000000031.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        principal = await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_REUSED_CAP"
        )
        await s.commit()
    async with db_session_factory() as s:
        await create_thread_session(
            s,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_ts,
            account_id=principal.account_id,
            ma_session_id="sess-reused-over-cap",
            budget_channel_id=channel,
            watermark_message_id="9000000031.000000",
        )
        await allowance_limits.set_default_limit(
            s, tenant_id=tenant_id, amount=Decimal(0), now=datetime.now(UTC)
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": "9000000031.000002",
        "thread_ts": thread_ts,
        "event_ts": "9000000031.000002",
        "channel": channel,
        "user": "U_TEST_REUSED_CAP",
        "text": "<@U_BOT> follow-up",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = False

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts="9000000031.000002",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    post_url = URL("https://slack.com/api/chat.postMessage")
    post_bodies = [
        req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}")
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    cap_msgs = [
        b
        for b in post_bodies
        if shown_text(b)
        == "You've used your monthly limit.\n\nAsk the team running Daimon to raise it."
    ]
    assert cap_msgs, f"expected the monthly-limit copy via chat.postMessage, got: {post_bodies}"

    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant_id)
    assert rows == [], "blocked reused-session turn must write zero usage_events rows"


async def test_run_thread_turn_reused_session_unblocked_writes_usage_event_and_ledger_debit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A non-blocked follow-up turn on an already-live thread writes exactly
    one usage_events row (keyed to the PRE-SEEDED session id, proving the
    reuse path was taken and billed) and one tenant_ledger debit.
    """
    from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
        BetaManagedAgentsSpanModelRequestEndEvent,
    )
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_ORCH_REUSED_USAGE_BILLED"
    channel = "C_TEST"
    thread_ts = "9000000032.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    seeded_session_id = "sess-reused-usage-billed"

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        principal = await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_REUSED_BILLED"
        )
        await s.commit()
    _billed_snapshot = _seeded_snapshot(agent_id="agent_test_id", environment_id="env_test_id")
    async with db_session_factory() as s:
        await create_thread_session(
            s,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_ts,
            account_id=principal.account_id,
            ma_session_id=seeded_session_id,
            budget_channel_id=channel,
            ma_agent_id="agent_test_id",
            watermark_message_id="9000000032.000000",
            effective_config=_billed_snapshot,
            identity_fingerprint=fingerprint_identity(_billed_snapshot),
            mutable_fingerprint=fingerprint_mutable(_billed_snapshot),
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": "9000000032.000002",
        "thread_ts": thread_ts,
        "event_ts": "9000000032.000002",
        "channel": channel,
        "user": "U_TEST_REUSED_BILLED",
        "text": "<@U_BOT> follow-up",
    }

    _now = datetime.now(UTC)
    model_request_end_event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_slack_reused_usage_1",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(),
        processed_at=_now,
        type="span.model_request_end",
    )

    async def _fake_run_turn(
        *, lifecycle: Any, billing: BillingPosture, **kwargs: Any
    ) -> TurnState:
        assert isinstance(billing, Billed), "reused-session Slack turn must wire a Billed posture"
        await billing.record(event=model_request_end_event)
        state = TurnState(content=[TextBlock(kind="text", text="Hello again!")])
        await lifecycle.on_terminal_success(state)
        return state

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = False
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts="9000000032.000002",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_run_turn.assert_called_once()
        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    usage_rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant_id)
    assert len(usage_rows) == 1, "unblocked reused-session turn must write exactly one usage row"
    assert usage_rows[0].managed_session_id == seeded_session_id, (
        "usage row must be keyed to the pre-seeded (reused) session id"
    )
    assert usage_rows[0].model == "claude-sonnet-4-6"

    ledger_rows = await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant_id)
    assert len(ledger_rows) == 1, "unblocked reused-session turn must write one tenant_ledger debit"
    assert ledger_rows[0].delta_usd < 0, "the ledger row must be a debit (negative delta_usd)"


# ---------------------------------------------------------------------------
# Plan 19-10: one shared turn ceiling deadline threaded through both core calls
# ---------------------------------------------------------------------------


async def test_run_thread_turn_passes_one_shared_deadline_to_bind_and_run(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """`_run_thread_turn` computes exactly ONE `turn_deadline_at` after
    admission and passes it as `deadline=` to BOTH `bind_session` and
    `run_prepared_turn` -- a Slack turn must share one ~45-minute ceiling
    window, not one per core call (T-19-10-A).

    Wraps (does not stub) the two real core functions with a recording
    side_effect that still delegates to the real implementation, so the
    assertion below cannot pass against a stubbed-out turn -- the real
    bind_session/run_prepared_turn bodies run exactly as they do in
    production, only the `deadline` kwarg each receives is intercepted.
    """
    from daimon.core.turn.prepare import bind_session as real_bind_session
    from daimon.core.turn.run import run_prepared_turn as real_run_prepared_turn
    from daimon.testing.turn_fakes import read_running_origin

    team_id = "T_ORCH_SHARED_DEADLINE"
    channel = "C_TEST"
    thread_ts = "9000000040.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)

    app, _ = make_orchestrate_app(db_session_factory)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_SHARED_DEADLINE",
        "text": "<@U_BOT> hello",
    }

    _fake_session = ma_session(
        id="sess-shared-deadline",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        row = await read_running_origin(db_session_factory, tenant_id, "slack")
        assert (row.direct_mention_message_id, row.lease_holder, row.door_release_revision) == (
            None,
            None,
            None,
        ), "a Slack app mention supplies no Discord gateway evidence"
        async with db_session_factory() as evidence_db:
            assert (
                await evidence_db.scalar(
                    text(
                        "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                        "FROM turn_origins WHERE id = :id"
                    ),
                    {"id": row.id},
                )
                is True
            )
        state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
        await lifecycle.on_terminal_success(state)
        return state

    captured_deadlines: dict[str, datetime | None] = {}
    render_tables: list[bool] = []

    async def _bind_session_wrapper(*args: Any, **kwargs: Any) -> Any:
        captured_deadlines["bind"] = kwargs.get("deadline")
        return await real_bind_session(*args, **kwargs)

    async def _run_prepared_turn_wrapper(*args: Any, **kwargs: Any) -> Any:
        captured_deadlines["run"] = kwargs.get("deadline")
        render_tables.append(kwargs["lifecycle"]._render_tables)
        return await real_run_prepared_turn(*args, **kwargs)

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
        ) as mock_over_balance,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch(
            "daimon.adapters.slack.app.bind_session", new_callable=AsyncMock
        ) as mock_bind_session,
        patch(
            "daimon.adapters.slack.app.run_prepared_turn", new_callable=AsyncMock
        ) as mock_run_prepared_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_over_balance.return_value = False
        mock_create_session.return_value = _fake_session
        mock_run_turn.side_effect = _fake_run_turn
        mock_bind_session.side_effect = _bind_session_wrapper
        mock_run_prepared_turn.side_effect = _run_prepared_turn_wrapper

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

    assert captured_deadlines.get("bind") is not None, (
        "bind_session must receive a non-None deadline"
    )
    assert render_tables == [False], "Slack tables stay plain text without a tenant entry"
    assert captured_deadlines.get("run") is not None, (
        "run_prepared_turn must receive a non-None deadline"
    )
    assert captured_deadlines["bind"] == captured_deadlines["run"], (
        "bind_session and run_prepared_turn must share ONE deadline value, "
        "not two independent ~45-minute windows"
    )
    assert captured_deadlines["bind"] is captured_deadlines["run"], (
        "the SAME deadline object must be threaded to both calls"
    )


@contextlib.contextmanager
def _bind_raises(error: Exception) -> Iterator[None]:
    """Admit every turn, then fail its `bind_session` with `error`."""
    with (
        patch("daimon.core.turn.admission.resolve_agent", AsyncMock(return_value="agent_test_id")),
        patch(
            "daimon.core.turn.admission.resolve_environment", AsyncMock(return_value="env_test_id")
        ),
        patch("daimon.core.spend_gate.is_over_balance", AsyncMock(return_value=False)),
        patch("daimon.adapters.slack.app.bind_session", AsyncMock(side_effect=error)),
    ):
        yield


def _sent(fake_slack_web_client: Any, method: str) -> list[dict[str, Any]]:
    return [
        req.kwargs["json"]
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL(f"https://slack.com/api/{method}")
        for req in reqs
    ]


def _refuse_card_edits(fake_slack_web_client: Any) -> None:
    """Slack refuses every `chat.update` from here on."""
    update_url = URL("https://slack.com/api/chat.update")
    matches = fake_slack_web_client.mock._matches
    for key in [k for k, m in matches.items() if m.url_or_pattern == update_url]:
        del matches[key]
    fake_slack_web_client.mock.post(
        update_url, payload={"ok": False, "error": "internal_error"}, repeat=True
    )


_BUSY = ("Daimon's AI service is busy.", "Try again in a minute.")
_NO_CREDIT = (
    "Daimon's account with its AI provider is out of credit.",
    "Ask whoever runs Daimon to top it up.",
)


async def _turn_with_failed_bind(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    error: Exception,
    *,
    queued: bool = False,
) -> Any:
    """Send one mention, or run one left in the thread's queue, whose bind raises `error`."""
    team_id, channel, thread_ts = "T_FAILED_BIND", "C_TEST", "9000000041.000001"
    fernet_key = Fernet.generate_key().decode()
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(build_multifernet((fernet_key,)), "xoxb-bind"),
    )
    await db_session.flush()
    app, _ = make_orchestrate_app(db_session_factory, crypto_key=fernet_key)
    text = "<@U_BOT> hello"
    event = _mention(ts=thread_ts, user="U_AUTHOR", text=text, channel=channel, thread_ts=thread_ts)
    with _bind_raises(error):
        if queued:
            app._pending[(team_id, channel, thread_ts)] = [event]
            await app.dispatch_continuations_in_thread(
                web_client=fake_slack_web_client.client,
                tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
                channel=channel,
                thread_id=thread_ts,
                account_id=uuid.uuid4(),
                team_id=team_id,
            )
        else:
            await app._handle_app_mention(event, team_id=team_id)
    return app


@pytest.mark.parametrize(
    ("error", "words"),
    [
        (ceiling_error(), ()),
        (ProviderError("overloaded", retryable=True), _BUSY),
        (
            ProviderError("rate_limited", retryable=True, native_error_code="insufficient_quota"),
            _NO_CREDIT,
        ),
    ],
    ids=["ceiling", "busy", "no credit"],
)
@pytest.mark.parametrize("queued", [False, True], ids=["mention", "queued"])
async def test_a_failed_bind_ends_the_status_card_with_its_notice(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    error: Exception,
    words: tuple[str, ...],
    queued: bool,
) -> None:
    """The status card is posted before `bind_session`. When the bind raises, nothing escapes
    the background task, and the card itself becomes the notice: no second post, no Stop
    button or cancel entry left behind, and nothing for the restart sweep to repair."""
    app = await _turn_with_failed_bind(
        db_session, db_session_factory, fake_slack_web_client, error, queued=queued
    )

    [post] = _sent(fake_slack_web_client, "chat.postMessage")
    assert (post["channel"], post["thread_ts"]) == ("C_TEST", "9000000041.000001")
    assert "Ref " not in shown_text(post), "the card goes up before the bind"
    card = _sent(fake_slack_web_client, "chat.update")[-1]
    for line in (*words, "Ref "):
        assert line in shown_text(card)
    assert "actions" not in {block["type"] for block in card["blocks"]}, "no Stop button is left"
    assert app._cancel_registry == {}
    async with db_session_factory() as session:
        assert await list_recoverable_turn_card_intents(session, platform="slack") == []


async def test_a_failed_bind_posts_its_notice_when_the_card_cannot_be_edited(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    _refuse_card_edits(fake_slack_web_client)

    app = await _turn_with_failed_bind(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        ProviderError("overloaded", retryable=True),
    )

    _, notice = _sent(fake_slack_web_client, "chat.postMessage")
    assert (notice["channel"], notice["thread_ts"]) == ("C_TEST", "9000000041.000001")
    for line in (*_BUSY, "Ref "):
        assert line in shown_text(notice)
    assert app._cancel_registry == {}
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert [intent.status for intent in intents] == ["posted"], "the restart sweep ends the card"


async def _turn_ending(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    end: Any,
    *,
    pings: bool = False,
) -> tuple[AsyncMock, list[str]]:
    """Send one mention whose turn runs `end` on its card, with the watermark write and the
    replacement of a dead session broken: the break, and the log events."""
    team_id, channel, thread_ts = "T_ENDED", "C_TEST", "9000000042.000001"
    fernet_key = Fernet.generate_key().decode()
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(build_multifernet((fernet_key,)), "xoxb-ended"),
    )
    await db_session.flush()
    if not pings:
        await _pings_off(
            db_session_factory, derive_tenant_uuid(platform="slack", workspace_id=team_id)
        )
    app, _ = make_orchestrate_app(db_session_factory, crypto_key=fernet_key)
    broken = AsyncMock(side_effect=OperationalError("UPDATE", {}, Exception("pool gone")))
    session = ma_session(
        id="sess-ended", agent=ma_session_agent(id="agent_test_id"), environment_id="env_test_id"
    )
    event = _mention(ts=thread_ts, user="U_ENDED", text="<@U_BOT> hello", channel=channel)
    with (
        patch("daimon.core.turn.admission.resolve_agent", AsyncMock(return_value="agent_test_id")),
        patch(
            "daimon.core.turn.admission.resolve_environment", AsyncMock(return_value="env_test_id")
        ),
        patch("daimon.core.turn.prepare.create_session", AsyncMock(return_value=session)),
        patch("daimon.core.turn.run.run_turn", end),
        patch("daimon.core.turn.run._replace_dead_session", broken),
        patch("daimon.adapters.slack.app.update_watermark", broken),
        structlog.testing.capture_logs() as logs,
    ):
        await app._handle_app_mention(event, team_id=team_id)
    return broken, [entry["event"] for entry in logs]


@pytest.mark.parametrize(
    ("ending", "card_edits", "posts"),
    [("answered", True, 1), ("failed", True, 1), ("failed", False, 2)],
    ids=["answered", "failed", "last-words-lost"],
)
async def test_a_failure_after_the_card_had_its_last_words_is_only_logged(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    ending: str,
    card_edits: bool,
    posts: int,
) -> None:
    """Bookkeeping that breaks after the answer, or a dead session that cannot be replaced, adds
    no second notice under a card that already told the person how the turn ended. A card Slack
    would not edit told them nothing, so then the notice is posted."""
    if not card_edits:
        _refuse_card_edits(fake_slack_web_client)
    gone = anthropic.APIStatusError(
        "Session not found",
        response=httpx.Response(404, request=httpx.Request("POST", "https://api.anthropic.com")),
        body={"type": "not_found_error"},
    )

    async def _end(*, lifecycle: Any, **_kwargs: Any) -> TurnState:
        if ending == "answered":
            state = TurnState(content=[TextBlock(kind="text", text="The answer.")])
            await lifecycle.on_terminal_success(state)
        else:
            state = TurnState(error=TurnError(kind="upstream", message="gone", cause=gone))
            await lifecycle.on_terminal_failure(state, gone)
        return state

    broken, logged = await _turn_ending(db_session, db_session_factory, fake_slack_web_client, _end)

    broken.assert_awaited_once()
    assert "slack.handle_app_mention_failed" in logged
    assert len(_sent(fake_slack_web_client, "chat.postMessage")) == posts
    if ending == "answered":
        card = _sent(fake_slack_web_client, "chat.update")[-1]
        assert "The answer." in json.dumps(card["blocks"]), "the answer stays on the card"


@pytest.mark.parametrize(
    ("pings", "answer", "edits"),
    [(True, "The answer.", 1), (False, "The answer. " * 2000, 1), (False, "The answer.", 0)],
    ids=["after-the-summary", "after-its-first-part", "at-once"],
)
async def test_an_answer_refused_on_its_way_out_is_followed_by_a_notice(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    pings: bool,
    answer: str,
    edits: int,
) -> None:
    """Access is taken away after `edits` of the card. With completion pings the card has by
    then shrunk to its summary, which tells the person nothing about the missing answer."""

    async def _may_write() -> None:
        if len(_sent(fake_slack_web_client, "chat.update")) >= edits:
            raise AdmissionDenied(reason="invoker_not_allowed")

    async def _end(*, lifecycle: Any, **_kwargs: Any) -> TurnState:
        lifecycle.inner.set_output_authorization(OutputAuthorization(_may_write))
        state = TurnState(content=[TextBlock(kind="text", text=answer)])
        await lifecycle.on_terminal_success(state)
        return state

    _, logged = await _turn_ending(
        db_session, db_session_factory, fake_slack_web_client, _end, pings=pings
    )

    assert "slack.handle_app_mention_failed" in logged
    assert len(_sent(fake_slack_web_client, "chat.update")) == edits
    _card, notice = _sent(fake_slack_web_client, "chat.postMessage")
    assert (notice["channel"], notice["thread_ts"]) == ("C_TEST", "9000000042.000001")
    assert "Ref " in shown_text(notice)


async def test_run_thread_turn_pump_phase_ceiling_renders_terminal_error_in_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A pump-phase ceiling breach -- a TimeoutError inside run_prepared_turn's
    own asyncio.wait_for, raised AFTER bind_session has already returned --
    does NOT raise out of run_prepared_turn. It marks the mapping row dead,
    calls lifecycle.on_terminal_failure directly (guarded by its own
    try/except so a broken render hook cannot mask the ceiling error), and
    returns a RunOutcome carrying state.error.kind == "ceiling". So this test
    asserts a rendered terminal error card in-thread, not a boundary catch --
    the bind-phase counterpart (raised from bind_session, unwinding through
    _handle_app_mention's boundary) is already pinned above at
    test_a_failed_bind_ends_the_status_card_with_its_notice.

    A globally-past deadline cannot be used to force this breach:
    _run_thread_turn threads ONE shared deadline into both bind_session and
    run_prepared_turn, and remaining_s clamps to a small positive floor, so a
    past deadline would breach at bind_session's own asyncio.wait_for before
    run_prepared_turn is ever reached -- that would silently re-test the
    bind-phase path instead of this one. Instead: turn_deadline is patched to
    return a near-future deadline (2s -- survivable by the mocked bind) and
    run_turn is patched to sleep past it (5s). The patch target is
    daimon.core.turn.run.run_turn -- the module that IMPORTS the name and is
    the one run_prepared_turn actually calls -- not the defining module
    (daimon.core.turn's driver submodule); patching that one would rebind a
    name nobody reads and the pump would never sleep.

    Two pre-existing Slack behaviours a reader will trip on here, left alone
    on purpose (not this plan's job to "fix"): Slack's watermark gate has no
    state.error branch (unlike Discord's), so this breach DOES write a
    watermark onto the row mark_dead just set to status='dead' -- functionally
    inert, since dead rows are excluded from get_live_thread_session; and
    on_terminal_failure sets final_ts to the status ts on its normal flush
    path, which is why that watermark write fires at all.
    """
    from daimon.core.turn.notices import render_termination_notice
    from daimon.core.turn.termination import TerminationReason

    team_id = "T_PUMP_CEILING"
    channel = "C_TEST"
    thread_ts = "9000000045.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )

    app, _ = make_orchestrate_app(db_session_factory)

    _fake_session = ma_session(
        id="sess-pump-ceiling-001",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_PUMP_CEILING",
        "text": "<@U_BOT> hello",
    }

    async def _sleepy_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        await asyncio.sleep(5.0)
        return TurnState(content=[TextBlock(kind="text", text="too late")])

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.adapters.slack.app.turn_deadline") as mock_turn_deadline,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_create_session.return_value = _fake_session
        mock_turn_deadline.side_effect = lambda *, now, **_: now + timedelta(seconds=2)
        mock_run_turn.side_effect = _sleepy_run_turn

        # No exception must escape -- the pump-phase breach returns a
        # RunOutcome rather than raising.
        await app._run_thread_turn(  # pyright: ignore[reportPrivateUsage]
            event,
            channel=channel,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
            thread_id=thread_ts,
            team_id=team_id,
        )

    update_calls = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.update")
        for req in reqs
    ]
    assert update_calls, (
        "the pump-phase breach must render through chat.update against the "
        "status card post_initial() already established -- not a new post"
    )
    last_blocks = update_calls[-1].kwargs["json"]["blocks"]
    rendered_text = " ".join(
        text if isinstance(text := element.get("text", ""), str) else text.get("text", "")
        for block in last_blocks
        for element in block.get("elements", [block])
        if isinstance(element, dict)
    )
    assert "This took too long, so Daimon stopped waiting." in rendered_text
    ceiling_notice = render_termination_notice(TerminationReason.CEILING)
    assert ceiling_notice is not None
    assert ceiling_notice.title in rendered_text, (
        "the rendered card must carry the core ceiling notice -- no new "
        "Slack-specific ceiling copy may be introduced"
    )

    async with db_session_factory() as s:
        orphaned = await list_orphaned_turns(s, platform="slack")
    assert orphaned == [], (
        "a ceilinged turn must not be swept as an orphan on the next boot -- the "
        "marker must be cleared even though run_prepared_turn returns rather than raises"
    )


# ---------------------------------------------------------------------------
# Turn marker + cancel-registry bookkeeping across the pre-bind stretch (20-02)
# ---------------------------------------------------------------------------


async def test_interstitial_failure_clears_the_marker_and_the_cancel_registry(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A failure AFTER bind_session succeeds (so the marker IS written) but
    BEFORE run_prepared_turn -- the stretch the inner finally cannot reach --
    must still clear both the marker and the cancel-registry entry. This is
    the path that fails if the outer try is placed too low (e.g. only around
    run_prepared_turn, matching the inner finally instead of opening at
    post_initial()). Drives through _handle_app_mention (not _orchestrate
    directly) so the assertion also proves no exception escapes the real
    listener boundary."""
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_INTERSTITIAL_FAIL"
    channel = "C_TEST"
    thread_ts = "9000000043.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-interstitial"),
    )
    await db_session.flush()
    async with db_session_factory() as s:
        await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_INTERSTITIAL"
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory, crypto_key=fernet_key)

    _fake_session = ma_session(
        id="sess-interstitial-001",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_INTERSTITIAL",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch(
            "daimon.adapters.slack.attachments.download_as_image_blocks", new_callable=AsyncMock
        ) as mock_download_images,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_create_session.return_value = _fake_session
        mock_download_images.side_effect = SlackApiError("down", MagicMock())

        # No exception must escape -- the real listener boundary in
        # _handle_app_mention handles it.
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
    assert app._cancel_registry == {}, (  # pyright: ignore[reportPrivateUsage]
        "an interstitial failure between bind_session and run_prepared_turn "
        "must still drop the cancel-registry entry"
    )
    async with db_session_factory() as s:
        orphaned = await list_orphaned_turns(s, platform="slack")
    assert orphaned == [], (
        "an interstitial failure between bind_session and run_prepared_turn must "
        "still clear the turn marker -- otherwise a boot sweep would find a wedged "
        "card for a turn that already unwound to the boundary catch"
    )


async def test_run_thread_turn_clears_the_active_turn_marker_on_success(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """On the success path, the outer finally clears the marker it wrote --
    no row is left behind for a boot sweep to (wrongly) treat as wedged."""
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_MARKER_CLEAR_SUCCESS"
    channel = "C_TEST"
    thread_ts = "9000000044.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    async with db_session_factory() as s:
        pre_principal = await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_MARKER_CLEAR"
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        state = TurnState(
            content=[
                _tool_use_block(id="tu_marker", input={}),
                TextBlock(kind="text", text="Done."),
            ]
        )
        await lifecycle.on_terminal_success(state)
        return state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_MARKER_CLEAR",
        "text": "<@U_BOT> hello",
    }

    _fake_session = ma_session(
        id="sess-marker-clear-001",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch("daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock),
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_create_session.return_value = _fake_session
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)

    async with db_session_factory() as s:
        orphaned = await list_orphaned_turns(s, platform="slack")
        row = await get_live_thread_session(
            s,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_ts,
            account_id=pre_principal.account_id,
        )

    assert orphaned == [], "the marker must be cleared on the success path"
    assert row is not None
    assert row.active_turn_channel_id is None, (
        "active_turn_channel_id must be nulled alongside the rest of the marker on success"
    )


async def test_marker_is_written_with_channel_before_the_turn_runs(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The turn marker (message ts + channel) is visible in the DB WHILE the
    turn is running -- inspected from inside the fake run_turn, patched at
    daimon.core.turn.run.run_turn (the name run_prepared_turn actually reads;
    patching daimon.core.turn.driver.run_turn would rebind a name nothing
    reads and the fake would never run)."""
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_MARKER_MID_TURN"
    channel = "C_TEST"
    thread_ts = "9000000045.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    async with db_session_factory() as s:
        pre_principal = await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_MARKER_MID"
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)

    observed: dict[str, Any] = {}

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        # Inspect DB state WHILE the turn is running -- before any terminal
        # hook has a chance to clear the marker.
        async with db_session_factory() as s:
            row = await get_live_thread_session(
                s,
                tenant_id=tenant_id,
                platform="slack",
                thread_id=thread_ts,
                account_id=pre_principal.account_id,
            )
        assert row is not None
        observed["active_turn_message_id"] = row.active_turn_message_id
        observed["active_turn_channel_id"] = row.active_turn_channel_id

        state = TurnState(
            content=[
                _tool_use_block(id="tu_mid", input={}),
                TextBlock(kind="text", text="Mid-turn."),
            ]
        )
        await lifecycle.on_terminal_success(state)
        return state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_MARKER_MID",
        "text": "<@U_BOT> hello",
    }

    _fake_session = ma_session(
        id="sess-marker-mid-001",
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch("daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock),
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_create_session.return_value = _fake_session
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)

    assert observed["active_turn_message_id"] == "1000000000.000001", (
        "the marker's message ts must equal the status card's ts while the turn runs"
    )
    assert observed["active_turn_channel_id"] == channel, (
        "the marker's channel must equal the mention's channel while the turn runs"
    )


async def test_a_recovered_turn_keeps_editing_the_card_the_marker_points_at(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A Slack turn that recovers from a dead session keeps rendering into the
    card it started with, instead of abandoning it for a second, untracked one.

    Drives one dead-session-recovery scenario through the real adapter
    boundary and pins four properties from a single set of observations taken
    mid-recovery (inside the second run_turn call), plus the post-turn loss
    notice (Issue 4, staging QA 2026-09-13):

    1. One card. Exactly one chat.postMessage happens DURING the turn -- the
       count observed mid-recovery is already 1, and it never grows before the
       terminal render. The unexpected-loss notice is a second, separate
       chat.postMessage sent only AFTER the turn settles (assertion 5), never
       a second status card.
    2. The marker addresses the live card. The one row list_orphaned_turns
       would return mid-recovery has active_turn_message_id/channel equal to
       the card the recovered turn is rendering into, not the abandoned first
       card -- this is what a restarted process would find and repair.
    3. The terminal render lands there. The recovered turn's answer is
       chat.update'd onto that same card.
    4. Cancel is rebound. The registry entry for that card's ts is bound to
       the SECOND run_turn call's cancel Event (identity, not equality), and
       the author id is unchanged, so a Cancel click during recovery stops
       the turn that is actually running and is still refused for anyone but
       the author.
    5. The loss notice posts exactly once, after the turn. The transcript
       rescue in this scenario fails closed (a real `APIError` from the fake
       transport), so it is the history variant.

    The Slack API fake returns a constant ts for every chat.postMessage, so a
    second card would be indistinguishable from the first by ts alone -- the
    postMessage COUNT observed mid-recovery is what proves adoption. Weakening
    assertion 1 to a ts comparison would make this test pass against the
    pre-adoption code.
    """
    import anthropic as _anthropic
    from daimon.core.errors import TurnError
    from daimon.core.stores.identity import get_or_create_platform_principal

    team_id = "T_RECOVERED_TURN"
    channel = "C_TEST"
    thread_ts = "9000000050.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    async with db_session_factory() as s:
        await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_TEST_RECOVER"
        )
        await s.commit()

    await _pings_off(db_session_factory, tenant_id)
    app, _ = make_orchestrate_app(db_session_factory)

    def _fake_session(session_id: str) -> BetaManagedAgentsSession:
        return ma_session(
            id=session_id,
            agent=ma_session_agent(id="agent_test_id"),
            environment_id="env_test_id",
        )

    first_session = _fake_session("sess-recover-first-001")
    recovered_session = _fake_session("sess-recover-second-002")

    # A real 404 APIStatusError behind a real httpx.Response -- the dead-session
    # signature the recovery cycle recognizes and recovers from.
    fake_request = MagicMock(spec=httpx.Request)
    fake_response = httpx.Response(404, json={"type": "not_found_error", "message": "gone"})
    fake_response.request = fake_request
    dead_cause = _anthropic.APIStatusError(
        "Session not found", response=fake_response, body={"type": "not_found_error"}
    )
    dead_state = TurnState(
        error=TurnError(kind="upstream", message="Session not found", cause=dead_cause)
    )
    _ANSWER = "Recovered turn answer, distinctive marker qzx91."
    success_state = TurnState(content=[TextBlock(kind="text", text=_ANSWER)])

    post_url = URL("https://slack.com/api/chat.postMessage")
    update_url = URL("https://slack.com/api/chat.update")

    def _post_count() -> int:
        return sum(
            len(reqs)
            for (_, url), reqs in fake_slack_web_client.mock.requests.items()
            if url == post_url
        )

    observed: dict[str, Any] = {}

    async def _fake_run_turn(
        *, lifecycle: Any, session_id: str, cancel: asyncio.Event, **kwargs: Any
    ) -> TurnState:
        if session_id == first_session.id:
            observed["first_lifecycle"] = lifecycle
            observed["first_cancel"] = cancel
            # The deferred wrapper withholds this -- it must not render yet.
            await lifecycle.on_terminal_failure(dead_state, dead_cause)
            return dead_state

        assert session_id == recovered_session.id, (
            f"run_turn must be called only for the two known sessions, got {session_id}"
        )
        # Observations taken BEFORE any hook on the recovery lifecycle, so they
        # reflect state while the recovered turn is actually in flight.
        observed["post_count_mid_recovery"] = _post_count()
        observed["status_ts"] = lifecycle.status_ts
        observed["registry"] = dict(app._cancel_registry)  # pyright: ignore[reportPrivateUsage]
        observed["second_cancel"] = cancel
        async with db_session_factory() as s:
            observed["orphans_mid_recovery"] = await list_orphaned_turns(s, platform="slack")
        await lifecycle.on_terminal_success(success_state)
        return success_state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_TEST_RECOVER",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_resolve_env,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        patch("daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock),
    ):
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env.return_value = "env_test_id"
        mock_create_session.side_effect = [first_session, recovered_session]
        mock_run_turn.side_effect = _fake_run_turn

        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )
        while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(
                *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                return_exceptions=True,
            )
            await asyncio.sleep(0)

    # Non-vacuity: recovery must actually have run.
    assert mock_run_turn.call_count == 2, "run_turn must be called twice: dead + recovered"
    second_call_kwargs = mock_run_turn.call_args_list[1].kwargs
    assert second_call_kwargs["session_id"] == recovered_session.id, (
        "the second run_turn call must run against the recovered session"
    )

    # 1. One card.
    assert observed["post_count_mid_recovery"] == 1, (
        "mid-recovery, exactly one status card must have been posted -- a "
        "recovered turn must not post a second card before anything else runs"
    )
    assert _post_count() == 1, (
        "a recovered turn must not post a second status card, and no "
        "loss notice is posted as its own message -- so the card is the only post"
    )

    # 2. The marker addresses the live card.
    orphans_mid_recovery = observed["orphans_mid_recovery"]
    assert len(orphans_mid_recovery) == 1, (
        "exactly one orphan-eligible row must exist while the recovered turn runs"
    )
    mid_row = orphans_mid_recovery[0]
    assert mid_row.active_turn_message_id == observed["status_ts"], (
        "the marker a restarted process would find must address the card the "
        "recovered turn is rendering into"
    )
    assert mid_row.active_turn_channel_id == channel, (
        "the marker's channel must equal the mention's channel"
    )

    # 3. The terminal render lands there.
    update_calls = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == update_url
        for req in reqs
    ]
    assert update_calls, "the recovered turn's terminal success must chat.update"
    last_update_body = update_calls[-1].kwargs["json"]
    assert last_update_body["ts"] == observed["status_ts"], (
        "the card the user has been watching is the one that ends up carrying "
        "the answer, so nothing is left showing a running turn"
    )
    rendered_text = json.dumps(last_update_body.get("blocks", []))
    assert _ANSWER in rendered_text, "the recovered turn's answer must land on the adopted card"

    # 4. Cancel is rebound.
    registry = observed["registry"]
    registry_key = (team_id, channel, observed["status_ts"])
    assert registry_key in registry, (
        "the adopted card's ts must have a cancel registry entry during recovery"
    )
    rebound_event, rebound_author = registry[registry_key]
    assert rebound_event is observed["second_cancel"], (
        "a Cancel click during a recovered turn must stop the turn that is "
        "actually running -- the registry entry must be the SECOND call's Event"
    )
    assert rebound_event is not observed["first_cancel"], (
        "the registry entry must no longer be bound to the first attempt's Event"
    )

    # 5. No system line is added: the answer card carries exactly the agent's
    # text (what was lost is the agent's to say), and nothing else is posted.
    answer_body = last_update_body["blocks"][0]["text"]
    assert answer_body == _ANSWER, (
        f"the recovered answer must be exactly the agent's text, got {answer_body!r}"
    )
    assert rebound_author == "U_TEST_RECOVER", "the rebind must not change who is allowed to cancel"

    # Final state: both mapping rows must end the turn unmarked.
    async with db_session_factory() as s:
        final_orphans = await list_orphaned_turns(s, platform="slack")
    assert final_orphans == [], (
        "both the dead pre-recovery row and the post-recovery row must end the turn unmarked"
    )


# ---------------------------------------------------------------------------
# Cancel registry: block_actions routing + author gate
# ---------------------------------------------------------------------------


def _stop_button(blocks: list[dict[str, Any]]) -> dict[str, Any]:
    """The working card's Stop button: beside the time and model, or alone in an actions block."""
    return next(
        element
        for block in blocks
        for element in [block.get("accessory"), *block.get("elements", [])]
        if element and element.get("action_id") == "cancel_turn"
    )


def _make_block_actions_payload(
    *,
    action_id: str = "cancel_turn",
    message_ts: str = "1000000000.000001",
    user_id: str = "U_AUTHOR",
    team_id: str = "T_TEST",
    channel_id: str = "C_TEST",
) -> dict[str, Any]:
    """Build a minimal block_actions interactive payload inline (docs-grounded shape)."""
    return {
        "type": "block_actions",
        "actions": [{"action_id": action_id}],
        "container": {"message_ts": message_ts},
        "user": {"id": user_id},
        "team": {"id": team_id},
        "channel": {"id": channel_id},
    }


async def test_handle_block_action_when_author_clicks_cancel_sets_event() -> None:
    """cancel click from the turn author sets the cancel Event."""
    app = _make_app()
    cancel = asyncio.Event()
    app._cancel_registry[("T_TEST", "C_TEST", "1000000000.000001")] = (cancel, "U_AUTHOR")  # pyright: ignore[reportPrivateUsage]

    payload = _make_block_actions_payload(
        action_id="cancel_turn",
        message_ts="1000000000.000001",
        user_id="U_AUTHOR",
    )
    await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]

    assert cancel.is_set(), "cancel Event must be set when the turn author clicks cancel"


async def test_cancel_is_registered_while_visible_card_post_response_is_pending(
    fake_slack_web_client: Any,
) -> None:
    """A cancel click delivered while Slack's post response is pending reaches its turn."""
    app = _make_app()
    cancel = asyncio.Event()
    visible_click_completed = asyncio.Event()
    status_ts = "1000000000.000001"
    observed_cancel_keys: list[str] = []

    async def hold_visible_post(url: URL, **kwargs: Any) -> CallbackResult:
        del url
        request_body: dict[str, Any] = kwargs["json"]
        action = _stop_button(request_body["blocks"])
        observed_cancel_keys.append(str(action.get("value") or ""))
        payload = _make_block_actions_payload(message_ts=status_ts)
        payload["actions"] = [action]
        assert action.get("value") in app._cancel_registry, (  # pyright: ignore[reportPrivateUsage]
            "the turn must be registered before the visible card's post response returns"
        )
        await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]
        visible_click_completed.set()
        return CallbackResult(payload={"ok": True, "ts": status_ts, "channel": "C_TEST"})

    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage",
        callback=hold_visible_post,
    )
    lifecycle = SlackTurnLifecycle(
        client=fake_slack_web_client.client,
        channel="C_TEST",
        thread_ts="1700000000.000000",
        cancel=cancel,
        author_id="U_AUTHOR",
        agent_name="test-agent",
        model_id="claude-sonnet-4-6",
        register=functools.partial(app._register_cancel, team_id="T_TEST", channel="C_TEST"),  # pyright: ignore[reportPrivateUsage]
        deregister=functools.partial(app._deregister_cancel, team_id="T_TEST", channel="C_TEST"),  # pyright: ignore[reportPrivateUsage]
        register_pending=functools.partial(
            app._register_cancel, team_id="T_TEST", channel="C_TEST"
        ),  # pyright: ignore[reportPrivateUsage]
        deregister_pending=functools.partial(
            app._deregister_cancel, team_id="T_TEST", channel="C_TEST"
        ),  # pyright: ignore[reportPrivateUsage]
    )

    await lifecycle.post_initial()

    assert visible_click_completed.is_set(), "the click must be delivered before the post response"
    assert cancel.is_set(), "the visible card's author click must cancel its in-flight turn"
    assert observed_cancel_keys[0] not in app._cancel_registry, (  # pyright: ignore[reportPrivateUsage]
        "once Slack returns the message ts, clicks must route through its current registry entry"
    )
    assert ("T_TEST", "C_TEST", status_ts) in app._cancel_registry, (
        "the returned status ts must remain registered"
    )
    await lifecycle.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="done")]))
    assert app._cancel_registry == {}, (  # pyright: ignore[reportPrivateUsage]
        "terminal cleanup must remove the status ts so a stale action cannot cancel later work"
    )


async def test_durable_intent_cancel_value_survives_updates_and_routes_by_status_ts(
    fake_slack_web_client: Any,
) -> None:
    """A durable card token survives edits while live cancellation keeps routing by ts."""
    app = _make_app()
    cancel = asyncio.Event()
    intent_id = uuid.UUID("12345678-1234-5678-1234-567812345678")
    status_ts = "1000000000.000001"
    clock_now = [100.0]

    async def hold_visible_post(url: URL, **kwargs: Any) -> CallbackResult:
        del url
        blocks = kwargs["json"]["blocks"]
        button = _stop_button(blocks)
        assert button["value"] == intent_id.hex
        assert intent_id.hex in app._cancel_registry  # pyright: ignore[reportPrivateUsage]
        payload = _make_block_actions_payload(message_ts=status_ts)
        payload["actions"] = [button]
        await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]
        return CallbackResult(payload={"ok": True, "ts": status_ts, "channel": "C_TEST"})

    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage", callback=hold_visible_post
    )
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.update", payload={"ok": True}, repeat=True
    )
    lifecycle = SlackTurnLifecycle(
        client=fake_slack_web_client.client,
        channel="C_TEST",
        thread_ts="1700000000.000000",
        cancel=cancel,
        author_id="U_AUTHOR",
        agent_name="test-agent",
        model_id="claude-sonnet-4-6",
        register=functools.partial(app._register_cancel, team_id="T_TEST", channel="C_TEST"),  # pyright: ignore[reportPrivateUsage]
        deregister=functools.partial(app._deregister_cancel, team_id="T_TEST", channel="C_TEST"),  # pyright: ignore[reportPrivateUsage]
        register_pending=functools.partial(
            app._register_cancel, team_id="T_TEST", channel="C_TEST"
        ),  # pyright: ignore[reportPrivateUsage]
        deregister_pending=functools.partial(
            app._deregister_cancel, team_id="T_TEST", channel="C_TEST"
        ),  # pyright: ignore[reportPrivateUsage]
        intent_id=intent_id,
        clock=lambda: clock_now[0],
    )

    await lifecycle.post_initial()
    assert cancel.is_set(), "the pre-response UUID value must route to its pending turn"
    assert intent_id.hex not in app._cancel_registry  # pyright: ignore[reportPrivateUsage]
    assert ("T_TEST", "C_TEST", status_ts) in app._cancel_registry  # pyright: ignore[reportPrivateUsage]

    cancel.clear()
    clock_now[0] += 6.0
    await lifecycle.on_render(TurnState())
    update_calls = fake_slack_web_client.mock.requests[
        ("POST", URL("https://slack.com/api/chat.update"))
    ]
    updated_blocks = update_calls[-1].kwargs["json"]["blocks"]
    updated_button = _stop_button(updated_blocks)
    assert updated_button["value"] == intent_id.hex, (
        "every nonterminal card edit must preserve the durable intent UUID"
    )

    later_click = _make_block_actions_payload(message_ts=status_ts)
    later_click["actions"] = [updated_button]
    await app._handle_block_action(later_click)  # pyright: ignore[reportPrivateUsage]
    assert cancel.is_set(), (
        "after pending UUID deregistration, the live click must route through registered status_ts"
    )

    await lifecycle.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="done")]))
    terminal_blocks = fake_slack_web_client.mock.requests[
        ("POST", URL("https://slack.com/api/chat.update"))
    ][-1].kwargs["json"]["blocks"]
    terminal_action_ids = [
        element.get("action_id")
        for block in terminal_blocks
        if block.get("type") == "actions"
        for element in block.get("elements", [])
    ]
    assert "cancel_turn" not in terminal_action_ids, (
        "terminal rendering must still remove the Cancel button"
    )
    assert app._cancel_registry == {}, "terminal cleanup must deregister the status timestamp"


async def test_failed_initial_post_cleans_pending_cancel_registration(
    fake_slack_web_client: Any,
) -> None:
    """A rejected first post must not leave its turn-scoped cancel key active."""
    app = _make_app()
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage",
        payload={"ok": False, "error": "channel_not_found"},
    )
    lifecycle = SlackTurnLifecycle(
        client=fake_slack_web_client.client,
        channel="C_TEST",
        thread_ts="1700000000.000000",
        cancel=asyncio.Event(),
        author_id="U_AUTHOR",
        agent_name="test-agent",
        model_id="claude-sonnet-4-6",
        register=functools.partial(app._register_cancel, team_id="T_TEST", channel="C_TEST"),  # pyright: ignore[reportPrivateUsage]
        deregister=functools.partial(app._deregister_cancel, team_id="T_TEST", channel="C_TEST"),  # pyright: ignore[reportPrivateUsage]
        register_pending=functools.partial(
            app._register_cancel, team_id="T_TEST", channel="C_TEST"
        ),  # pyright: ignore[reportPrivateUsage]
        deregister_pending=functools.partial(
            app._deregister_cancel, team_id="T_TEST", channel="C_TEST"
        ),  # pyright: ignore[reportPrivateUsage]
    )

    with pytest.raises(SlackApiError):
        await lifecycle.post_initial()

    assert app._cancel_registry == {}, (  # pyright: ignore[reportPrivateUsage]
        "a post that Slack rejected must deregister its pending action key"
    )


async def test_handle_block_action_when_non_author_clicks_cancel_event_unset(
    fake_slack_web_client: Any,
) -> None:
    """cancel click from a non-author leaves the cancel Event unset and tells
    the clicker why nothing happened."""
    app = _make_app()
    cancel = asyncio.Event()
    app._cancel_registry[("T_TEST", "C_TEST", "1000000000.000001")] = (cancel, "U_AUTHOR")  # pyright: ignore[reportPrivateUsage]

    payload = _make_block_actions_payload(
        action_id="cancel_turn",
        message_ts="1000000000.000001",
        user_id="U_OTHER",  # not the author
    )
    with patch(
        "daimon.adapters.slack.app.resolve_web_client",
        new_callable=AsyncMock,
        return_value=fake_slack_web_client.client,
    ):
        await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]

    assert not cancel.is_set(), "cancel Event must NOT be set for a non-author click (author gate)"
    notices = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postEphemeral")
        for req in reqs
    ]
    assert len(notices) == 1, "a refused cancel must be explained to the clicker"
    body = notices[0].kwargs["json"]
    assert body["channel"] == "C_TEST"
    assert body["user"] == "U_OTHER"
    assert "thread_ts" not in body
    assert (
        shown_text(body) == "Only the person who asked, or a workspace admin, can stop this reply."
    )


@pytest.mark.parametrize("lookup", ["admin", "failed"])
async def test_handle_block_action_when_another_person_clicks_cancel_checks_their_live_role(
    fake_slack_web_client: Any, lookup: str
) -> None:
    """A current workspace admin stops anyone's reply; a failed role lookup is not 'not admin'."""
    app = _make_app()
    cancel = asyncio.Event()
    app._cancel_registry[("T_TEST", "C_TEST", "1000000000.000001")] = (cancel, "U_AUTHOR")  # pyright: ignore[reportPrivateUsage]
    requester = (
        SlackRequester(
            is_admin=True,
            display_name="Admin",
            team_id="T_TEST",
            is_stranger=False,
            host_team_id="T_TEST",
        )
        if lookup == "admin"
        else None
    )
    payload = _make_block_actions_payload(user_id="U_ADMIN")
    with (
        patch(
            "daimon.adapters.slack.app.resolve_web_client",
            new_callable=AsyncMock,
            return_value=fake_slack_web_client.client,
        ),
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=requester,
        ) as resolve,
    ):
        await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]

    assert resolve.await_args is not None and resolve.await_args.kwargs == {
        "user_id": "U_ADMIN",
        "host_team_id": "T_TEST",
    }
    notices = [
        shown_text(req.kwargs["json"])
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postEphemeral")
        for req in reqs
    ]
    if lookup == "admin":
        assert cancel.is_set(), "a current workspace admin can stop anyone's reply"
        assert notices == []
    else:
        assert not cancel.is_set()
        assert notices == ["I couldn't check your role just now. Try again in a moment."]


async def test_handle_block_action_when_status_ts_not_in_registry_tells_clicker_turn_ended(
    fake_slack_web_client: Any,
) -> None:
    """A cancel click on a finished (or orphaned) turn is answered, so the
    user can tell 'already done' from 'bot is dead'."""
    app = _make_app()

    payload = _make_block_actions_payload(
        action_id="cancel_turn",
        message_ts="9999999999.000001",  # not in registry
        user_id="U_AUTHOR",
    )
    with patch(
        "daimon.adapters.slack.app.resolve_web_client",
        new_callable=AsyncMock,
        return_value=fake_slack_web_client.client,
    ):
        await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]

    notices = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postEphemeral")
        for req in reqs
    ]
    assert len(notices) == 1
    body = notices[0].kwargs["json"]
    assert body["user"] == "U_AUTHOR"
    assert "already finished" in shown_text(body)


async def test_finished_cancel_button_refusal_stays_in_its_parent_thread() -> None:
    app = _make_app()
    client = MagicMock()
    client.chat_postEphemeral = AsyncMock()
    payload = _make_block_actions_payload(message_ts="2.1")
    payload["message"] = {"ts": "2.1", "thread_ts": "1.1"}
    with patch("daimon.adapters.slack.app.resolve_web_client", new_callable=AsyncMock) as resolve:
        resolve.return_value = client
        await app._handle_block_action(payload)

    assert client.chat_postEphemeral.await_args.kwargs["thread_ts"] == "1.1"


async def test_handle_block_action_refusal_notice_failure_does_not_raise() -> None:
    """The refusal notice is best-effort: a workspace with no token must not
    turn a refused click into a background-task exception."""
    app = _make_app()

    payload = _make_block_actions_payload(
        action_id="cancel_turn",
        message_ts="9999999999.000001",
        user_id="U_AUTHOR",
    )
    with patch(
        "daimon.adapters.slack.app.resolve_web_client",
        new_callable=AsyncMock,
        return_value=None,
    ):
        await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]


async def test_handle_block_action_when_wrong_action_id_is_ignored() -> None:
    """block_actions with action_id != 'cancel_turn' is silently ignored."""
    app = _make_app()
    cancel = asyncio.Event()
    app._cancel_registry[("T_TEST", "C_TEST", "1000000000.000001")] = (cancel, "U_AUTHOR")  # pyright: ignore[reportPrivateUsage]

    payload = _make_block_actions_payload(
        action_id="some_other_action",  # not cancel_turn
        message_ts="1000000000.000001",
        user_id="U_AUTHOR",
    )
    await app._handle_block_action(payload)  # pyright: ignore[reportPrivateUsage]

    assert not cancel.is_set(), "cancel Event must NOT be set for an unrecognised action_id"


async def test_on_request_interactive_block_actions_acks_first_then_spawns() -> None:
    """on_request with type='interactive' sends ack before spawning the cancel handler
    (ack-first preserved for block_actions envelopes)."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    spawned: list[str] = []
    original_spawn = app._spawn  # pyright: ignore[reportPrivateUsage]

    def _spy_spawn(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        spawned.append("spawned")
        return original_spawn(coro)

    app._spawn = _spy_spawn  # type: ignore[method-assign]

    req = SocketModeRequest(
        type="interactive",
        envelope_id="env_interactive_001",
        payload=_make_block_actions_payload(
            action_id="cancel_turn",
            message_ts="1000000000.000001",
            user_id="U_AUTHOR",
        ),
    )
    await app.on_request(fake_client, req)  # type: ignore[arg-type]

    assert "send_socket_mode_response" in fake_client.call_log, (
        "on_request must call send_socket_mode_response for interactive events"
    )
    assert fake_client.call_log[0] == "send_socket_mode_response", (
        "send_socket_mode_response must be the FIRST entry in call_log (ack-first preserved)"
    )

    # Drain spawned tasks so the test loop is clean.
    pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


async def test_on_request_privacy_disconnect_block_action_spawns_privacy_handler() -> None:
    """privacy_slack_disconnect block_action must route to handle_privacy_block_action —
    the privacy panel's Disconnect Slack button is dead if the dispatcher drops it."""
    fake_client = _FakeSocketClient()
    app = _make_app()

    dispatched: list[str] = []

    async def _fake_handle_privacy(runtime: Any, payload: Any) -> None:
        dispatched.append(str(payload["actions"][0]["action_id"]))

    req = SocketModeRequest(
        type="interactive",
        envelope_id="env_privacy_disconnect_001",
        payload=_make_block_actions_payload(action_id="privacy_slack_disconnect"),
    )
    with patch(
        "daimon.adapters.slack.app.handle_privacy_block_action",
        new=_fake_handle_privacy,
    ):
        await app.on_request(fake_client, req)  # type: ignore[arg-type]
        pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    assert dispatched == ["privacy_slack_disconnect"], (
        "handle_privacy_block_action must be spawned for privacy_slack_disconnect"
    )


# ---------------------------------------------------------------------------
# slash_commands branch + view_submission ack-with-payload
# ---------------------------------------------------------------------------


async def test_on_request_slash_commands_acks_first_then_spawns_help_handler() -> None:
    """slash_commands envelope → ack first, then spawn handle_help_command (ack-first).

    Mirrors the events_api ack-first test (:160-184) for the new slash_commands branch.
    """
    fake_client = _FakeSocketClient()
    app = _make_app()

    spawned_cmds: list[str] = []

    async def _fake_help_command(runtime: Any, payload: Any) -> None:
        spawned_cmds.append("help")

    with patch("daimon.adapters.slack.app.handle_help_command", new=_fake_help_command):
        req = SocketModeRequest(
            type="slash_commands",
            envelope_id="env_slash_help_001",
            payload={
                "command": "/help",
                "team_id": "T_TEST",
                "user_id": "U_TEST",
                "channel_id": "C_TEST",
                "trigger_id": "trig_001",
            },
        )
        await app.on_request(fake_client, req)  # type: ignore[arg-type]

        # Drain spawned tasks.
        pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    assert fake_client.call_log[0] == "send_socket_mode_response", (
        "slash_commands must ack first — send_socket_mode_response before spawning the handler"
    )
    assert "help" in spawned_cmds, (
        "handle_help_command must be spawned for a /help slash_commands envelope"
    )


async def test_on_request_view_submission_mismatch_acks_errors_and_no_purge() -> None:
    """view_submission with wrong username acks response_action=errors; no purge spawned.

    Verifies ack-first + mismatch → re-display error, NO purge.
    The ack carries the error payload; the modal is NOT dismissed.
    """
    fake_client = _FakeSocketClient()
    app = _make_app()

    account_id = uuid.uuid4()
    payload: dict[str, Any] = {
        "type": "view_submission",
        "team": {"id": "T_TEST"},
        "user": {"id": "U_TEST"},
        "view": {
            "callback_id": "privacy_delete",
            "id": "V_TEST",
            "private_metadata": json.dumps(
                {
                    "account_id": str(account_id),
                    "user_name": "expected_user",
                    "view_id": "V_TEST",
                }
            ),
            "state": {
                "values": {
                    "confirm_name_block": {
                        "confirm_name": {"value": "wrong_user"},  # mismatch
                    }
                }
            },
        },
    }

    req = SocketModeRequest(
        type="interactive",
        envelope_id="env_vs_mismatch_001",
        payload=payload,
    )

    with patch(
        "daimon.adapters.slack.app.run_purge_and_update", new_callable=AsyncMock
    ) as mock_purge:
        await app.on_request(fake_client, req)  # type: ignore[arg-type]
        pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    assert fake_client.call_log[0] == "send_socket_mode_response", (
        "view_submission must ack first (send_socket_mode_response before any I/O)"
    )
    ack_payload: dict[str, Any] = fake_client.sent_responses[0].payload or {}  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]  # SocketModeResponse.payload untyped
    assert ack_payload.get("response_action") == "errors", (
        "mismatched username must ack with response_action=errors (no purge)"
    )
    mock_purge.assert_not_called()  # pyright: ignore[reportUnknownMemberType]


async def test_on_request_view_submission_match_acks_update_and_spawns_purge() -> None:
    """view_submission with correct username acks response_action=update and spawns purge.

    Verifies ack-first + match → Deleting… view, purge in background.
    The ack carries response_action=update; run_purge_and_update is spawned as a bg task.
    """
    fake_client = _FakeSocketClient()
    app = _make_app()

    account_id = uuid.uuid4()
    matching_name = "alice"
    payload: dict[str, Any] = {
        "type": "view_submission",
        "team": {"id": "T_TEST"},
        "user": {"id": "U_TEST"},
        "view": {
            "callback_id": "privacy_delete",
            "id": "V_TEST",
            "private_metadata": json.dumps(
                {
                    "account_id": str(account_id),
                    "user_name": matching_name,
                    "view_id": "V_TEST",
                }
            ),
            "state": {
                "values": {
                    "confirm_name_block": {
                        "confirm_name": {"value": matching_name},  # correct match
                    }
                }
            },
        },
    }

    req = SocketModeRequest(
        type="interactive",
        envelope_id="env_vs_match_001",
        payload=payload,
    )

    fake_wc = MagicMock()

    with (
        patch(
            "daimon.adapters.slack.app.resolve_web_client", new_callable=AsyncMock
        ) as mock_resolve,
        patch(
            "daimon.adapters.slack.app.run_purge_and_update", new_callable=AsyncMock
        ) as mock_purge,
    ):
        mock_resolve.return_value = fake_wc
        await app.on_request(fake_client, req)  # type: ignore[arg-type]
        # Drain the spawned _run_purge() background task.
        pending = list(app._bg_tasks)  # pyright: ignore[reportPrivateUsage]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    assert fake_client.call_log[0] == "send_socket_mode_response", (
        "view_submission must ack first (ack before any background I/O)"
    )
    ack_payload: dict[str, Any] = fake_client.sent_responses[0].payload or {}  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]  # SocketModeResponse.payload untyped
    assert ack_payload.get("response_action") == "update", (
        "matching username must ack with response_action=update (Deleting… view)"
    )
    mock_purge.assert_called_once()  # pyright: ignore[reportUnknownMemberType]


async def test_orchestrate_tenant_cap_when_in_thread_sheds_in_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """An in-thread over-cap load shed must carry the event's thread_ts.

    A shed turn posts nothing else, so a notice at channel root leaves the
    thread looking exactly like a dropped turn.
    """
    team_id = "T_ORCH_CAP_THREAD"
    channel = "C_TEST"
    event_ts = "9000000009.000002"
    parent_ts = "9000000009.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    cap = 1

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)

    app, _ = make_orchestrate_app(db_session_factory, max_concurrent_turns_per_tenant=cap)
    app.turn_queue.max_queued_per_tenant = 0
    for _ in range(cap):
        app.turn_queue.claim(tenant_id)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts,
        "event_ts": event_ts,
        "thread_ts": parent_ts,
        "channel": channel,
        "user": "U_TEST_CAP_THREAD",
        "text": "<@U_BOT> hello",
    }

    with patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn:
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

    ephemeral_calls = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postEphemeral")
        for req in reqs
    ]
    assert len(ephemeral_calls) == 1, "the load shed must be announced exactly once"
    assert ephemeral_calls[0].kwargs["json"]["thread_ts"] == parent_ts, (
        "an in-thread shed must be announced in that thread, not at channel root"
    )
    mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]


# ---------------------------------------------------------------------------
# Ceiling breach releases both concurrency slots
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("ceiling_phase", ["bind", "pump"])
async def test_ceiling_breach_releases_tenant_slot_and_thread_flag(
    ceiling_phase: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A ceiling breach must release BOTH concurrency slots -- the per-tenant
    in-flight count and the per-thread processing flag -- on both control-flow
    paths that reach _orchestrate's finally (app.py:1081-1084): the
    bind-phase raise (prepare.py:255-265, which unwinds through
    _orchestrate's try -- it has no except) and the pump-phase return
    (run.py:355-372, which falls out the bottom normally instead of raising).

    Reading the in-flight count alone is a weak assertion -- it would pass a
    release that never hands the slot on. The
    assertion that actually retires the design doc's "three wedged threads
    freeze the whole workspace" concern is behavioural: with
    max_concurrent_turns_per_tenant=1, a SECOND mention on the SAME tenant
    must be ADMITTED (not shed) once the first mention's ceilinged turn has
    unwound.

    Both mentions are driven through _handle_app_mention, not _orchestrate
    directly -- _orchestrate's finally has no except, so the bind-phase raise
    propagates straight out of it, making "after _orchestrate returns, assert
    ..." unreachable on that leg. _handle_app_mention's boundary catches
    DaimonError (TurnError is one), so both legs return normally from the
    same call shape and the assertions below are written once.

    Why the design doc's concern no longer holds: the cap is an in-process
    dict[uuid.UUID, int] (app.py:196) that a process crash resets to zero, so
    "three wedged threads freeze the whole workspace" was only ever true for
    an in-process wedge -- and the core turn ceiling (TURN_CEILING_S, 45
    minutes) now bounds an in-process wedge identically on both adapters.
    """
    team_id = f"T_CEILING_RELEASE_{ceiling_phase.upper()}"
    channel = "C_TEST"
    thread_ts_1 = "9000000046.000001"
    thread_ts_2 = "9000000046.000002"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-ceiling-release"),
    )
    await db_session.flush()

    app, _ = make_orchestrate_app(
        db_session_factory, max_concurrent_turns_per_tenant=1, crypto_key=fernet_key
    )

    def _make_event(thread_ts: str) -> dict[str, Any]:
        return {
            "type": "app_mention",
            "channel": channel,
            "event_ts": thread_ts,
            "ts": thread_ts,
            "thread_ts": thread_ts,
            "user": "U_CEILING_RELEASE",
            "text": "<@U_BOT> hello",
        }

    created_sessions = 0

    async def _create_session(*args: Any, **kwargs: Any) -> Any:
        # One session per mention: the mux path binds a session id to exactly one slot.
        nonlocal created_sessions
        created_sessions += 1
        return ma_session(
            id=f"sess-ceiling-release-{created_sessions:03d}",
            agent=ma_session_agent(id="agent_test_id"),
            environment_id="env_test_id",
        )

    async def _sleepy_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        await asyncio.sleep(5.0)
        return TurnState(content=[])

    with contextlib.ExitStack() as stack:
        mock_resolve_agent = stack.enter_context(
            patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
        )
        mock_resolve_agent.return_value = "agent_test_id"
        mock_resolve_env = stack.enter_context(
            patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
        )
        mock_resolve_env.return_value = "env_test_id"

        if ceiling_phase == "bind":
            mock_bind_session = stack.enter_context(
                patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock)
            )
            mock_bind_session.side_effect = ceiling_error()
        else:
            mock_create_session = stack.enter_context(
                patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
            )
            mock_create_session.side_effect = _create_session
            mock_turn_deadline = stack.enter_context(
                patch("daimon.adapters.slack.app.turn_deadline")
            )
            mock_turn_deadline.side_effect = lambda *, now, **_: now + timedelta(seconds=2)
            mock_run_turn = stack.enter_context(
                patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
            )
            mock_run_turn.side_effect = _sleepy_run_turn

        # First mention breaches the ceiling on the parametrized phase.
        await app._handle_app_mention(  # pyright: ignore[reportPrivateUsage]
            _make_event(thread_ts_1), team_id=team_id
        )

        assert app.turn_queue.in_flight(tenant_id) == 0, (
            "a ceiling breach must return the tenant's slot"
        )
        assert (team_id, channel, thread_ts_1) not in app._processing, (  # pyright: ignore[reportPrivateUsage]
            "a ceiling breach must discard the per-thread processing flag"
        )

        # Second mention on the SAME tenant -- the behavioural assertion that
        # actually retires the design doc's concern.
        with structlog.testing.capture_logs() as captured:
            await app._handle_app_mention(  # pyright: ignore[reportPrivateUsage]
                _make_event(thread_ts_2), team_id=team_id
            )

    shed_logs = [c for c in captured if c.get("event") == "turn.skipped.concurrency_shed"]
    assert shed_logs == [], (
        "a second mention on the same tenant must be ADMITTED after a ceiling "
        "breach releases the slot, not shed as if the tenant were still saturated"
    )
    shed_ephemeral = [
        req
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL("https://slack.com/api/chat.postEphemeral")
        for req in reqs
        if "too many chats at once" in req.kwargs["json"].get("text", "")
    ]
    assert shed_ephemeral == [], (
        "the second mention must not receive the concurrency-shed ephemeral notice"
    )
    assert app.turn_queue.in_flight(tenant_id) == 0
    assert (team_id, channel, thread_ts_2) not in app._processing  # pyright: ignore[reportPrivateUsage]


# ---------------------------------------------------------------------------
# Per-turn admin lookup and role upsert
# ---------------------------------------------------------------------------

_USERS_INFO_PATTERN = re.compile(r"https://slack\.com/api/users\.info.*")


def _fake_ma_session(session_id: str) -> BetaManagedAgentsSession:
    """The session a faked create returns for this test's thread."""
    return ma_session(
        id=session_id,
        agent=ma_session_agent(id="agent_test_id"),
        environment_id="env_test_id",
    )


def _users_info_request_count(fake_slack_web_client: Any) -> int:
    """Count GET requests to users.info recorded by the aioresponses mock."""
    return sum(
        len(reqs)
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "GET" and url.path == "/api/users.info"
    )


def _override_users_info(mock: Any, *, payload: dict[str, Any]) -> None:
    """Replace the conftest non-admin users.info stub with the given payload.

    aioresponses matches by insertion order and the conftest baseline is
    registered with repeat=True, so a plain append never wins — the existing
    users.info matchers have to be dropped first (mirrors
    test_credential_requests.py's ``_override_users_info_admin``).
    """
    to_remove = [
        k
        for k, v in mock._matches.items()  # pyright: ignore[reportUnknownMemberType, reportPrivateUsage]
        if getattr(v, "url_or_pattern", None) == _USERS_INFO_PATTERN
    ]
    for k in to_remove:
        del mock._matches[k]  # pyright: ignore[reportUnknownMemberType, reportPrivateUsage]
    mock.get(  # pyright: ignore[reportUnknownMemberType]
        _USERS_INFO_PATTERN,
        payload=payload,
        repeat=True,
    )


def _host_requester(team_id: str) -> SlackRequester:
    """A verified member of the host workspace ``team_id``."""
    return SlackRequester(
        is_admin=False,
        display_name=None,
        team_id=team_id,
        is_stranger=False,
        host_team_id=team_id,
    )


class TestPerTurnRoleUpsert:
    """Slack's per-turn account.role upsert from a live users.info admin lookup.

    Mirrors Discord's TestPerTurnRoleUpsert. A users.info failure leaves the
    stored role untouched rather than demoting a real admin.
    """

    async def test_admin_users_info_upserts_account_role_admin(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        fake_slack_web_client: Any,
    ) -> None:
        """users.info reporting admin -> account.role == Role.ADMIN after the turn,
        and users.info is called exactly once."""
        from daimon.core.stores.accounts import get_account
        from daimon.core.stores.domain import Role
        from daimon.core.stores.identity import get_or_create_platform_principal

        team_id = "T_ROLE_ADMIN"
        channel = "C_TEST"
        thread_ts = "9100000001.000001"
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

        await provision_workspace(
            db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
        )
        async with db_session_factory() as s:
            principal = await get_or_create_platform_principal(
                s, tenant_id=tenant_id, platform="slack", external_id="U_ROLE_ADMIN"
            )
            await s.commit()

        _override_users_info(
            fake_slack_web_client.mock,
            payload={
                "ok": True,
                "user": {
                    "id": "U_ROLE_ADMIN",
                    "team_id": team_id,
                    "deleted": False,
                    "is_bot": False,
                    "name": "admin_user",
                    "is_admin": True,
                    "is_owner": False,
                    "is_primary_owner": False,
                },
            },
        )

        app, _ = make_orchestrate_app(db_session_factory)

        async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
            state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
            await lifecycle.on_terminal_success(state)
            return state

        event: dict[str, Any] = {
            "type": "app_mention",
            "ts": thread_ts,
            "event_ts": thread_ts,
            "channel": channel,
            "user": "U_ROLE_ADMIN",
            "text": "<@U_BOT> hello",
        }

        with (
            patch(
                "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
            ) as mock_resolve_agent,
            patch(
                "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
            ) as mock_resolve_env,
            patch(
                "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
            ) as mock_create_session,
            patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
            patch("daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock),
        ):
            mock_resolve_agent.return_value = "agent_test_id"
            mock_resolve_env.return_value = "env_test_id"
            mock_create_session.return_value = _fake_ma_session("sess-role-admin")
            mock_run_turn.side_effect = _fake_run_turn

            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event,
                team_id=team_id,
                channel=channel,
                event_ts=thread_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )

            while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
                await asyncio.gather(
                    *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                    return_exceptions=True,
                )
                await asyncio.sleep(0)

        assert _users_info_request_count(fake_slack_web_client) == 1, (
            "exactly one users.info request must be issued per turn"
        )

        async with db_session_factory() as s:
            account = await get_account(s, principal.account_id)
        assert account is not None, "account must exist after turn"
        assert account.role == Role.ADMIN, (
            f"admin users.info signal must set account.role = Role.ADMIN; got: {account.role!r}"
        )

    async def test_member_users_info_upserts_account_role_user(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        fake_slack_web_client: Any,
    ) -> None:
        """users.info reporting a plain member -> account.role == Role.USER after the turn."""
        from daimon.core.stores.accounts import get_account
        from daimon.core.stores.domain import Role
        from daimon.core.stores.identity import get_or_create_platform_principal

        team_id = "T_ROLE_USER"
        channel = "C_TEST"
        thread_ts = "9100000002.000001"
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

        await provision_workspace(
            db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
        )
        async with db_session_factory() as s:
            principal = await get_or_create_platform_principal(
                s, tenant_id=tenant_id, platform="slack", external_id="U_ROLE_USER"
            )
            await s.commit()

        _override_users_info(
            fake_slack_web_client.mock,
            payload={
                "ok": True,
                "user": {
                    "id": "U_ROLE_USER",
                    "team_id": team_id,
                    "deleted": False,
                    "is_bot": False,
                    "is_admin": False,
                    "is_owner": False,
                    "is_primary_owner": False,
                },
            },
        )

        app, _ = make_orchestrate_app(db_session_factory)

        async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
            state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
            await lifecycle.on_terminal_success(state)
            return state

        event: dict[str, Any] = {
            "type": "app_mention",
            "ts": thread_ts,
            "event_ts": thread_ts,
            "channel": channel,
            "user": "U_ROLE_USER",
            "text": "<@U_BOT> hello",
        }

        with (
            patch(
                "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
            ) as mock_resolve_agent,
            patch(
                "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
            ) as mock_resolve_env,
            patch(
                "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
            ) as mock_create_session,
            patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
            patch("daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock),
        ):
            mock_resolve_agent.return_value = "agent_test_id"
            mock_resolve_env.return_value = "env_test_id"
            mock_create_session.return_value = _fake_ma_session("sess-role-user")
            mock_run_turn.side_effect = _fake_run_turn

            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event,
                team_id=team_id,
                channel=channel,
                event_ts=thread_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )

            while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
                await asyncio.gather(
                    *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                    return_exceptions=True,
                )
                await asyncio.sleep(0)

        async with db_session_factory() as s:
            account = await get_account(s, principal.account_id)
        assert account is not None, "account must exist after turn"
        assert account.role == Role.USER, (
            f"non-admin users.info signal must set account.role = Role.USER; got: {account.role!r}"
        )

    async def test_users_info_failure_leaves_role_unchanged(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        fake_slack_web_client: Any,
    ) -> None:
        """A users.info SlackApiError must leave a pre-existing ADMIN role
        untouched -- never demoted by a transient lookup failure."""
        from daimon.core.stores.accounts import get_account, set_role
        from daimon.core.stores.domain import Role
        from daimon.core.stores.identity import get_or_create_platform_principal

        team_id = "T_ROLE_LOOKUP_FAIL"
        channel = "C_TEST"
        thread_ts = "9100000003.000001"
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

        await provision_workspace(
            db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
        )
        async with db_session_factory() as s:
            principal = await get_or_create_platform_principal(
                s, tenant_id=tenant_id, platform="slack", external_id="U_ROLE_LOOKUP_FAIL"
            )
            await set_role(s, principal.account_id, Role.ADMIN)
            await s.commit()

        # Override users.info with an ok=False body so the SDK raises SlackApiError
        # (the SDK raises on ok=False regardless of HTTP status; see test_admin.py).
        _override_users_info(
            fake_slack_web_client.mock,
            payload={"ok": False, "error": "internal_error"},
        )

        app, _ = make_orchestrate_app(db_session_factory)

        async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
            state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
            await lifecycle.on_terminal_success(state)
            return state

        event: dict[str, Any] = {
            "type": "app_mention",
            "ts": thread_ts,
            "event_ts": thread_ts,
            "channel": channel,
            "user": "U_ROLE_LOOKUP_FAIL",
            "text": "<@U_BOT> hello",
        }

        with (
            patch(
                "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
            ) as mock_resolve_agent,
            patch(
                "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
            ) as mock_resolve_env,
            patch(
                "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
            ) as mock_create_session,
            patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
            patch("daimon.adapters.slack.app.deliver_session_outputs", new_callable=AsyncMock),
        ):
            mock_resolve_agent.return_value = "agent_test_id"
            mock_resolve_env.return_value = "env_test_id"
            mock_create_session.return_value = _fake_ma_session("sess-role-lookup-fail")
            mock_run_turn.side_effect = _fake_run_turn

            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event,
                team_id=team_id,
                channel=channel,
                event_ts=thread_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )

            while app._bg_tasks:  # pyright: ignore[reportPrivateUsage]
                await asyncio.gather(
                    *list(app._bg_tasks),  # pyright: ignore[reportPrivateUsage]
                    return_exceptions=True,
                )
                await asyncio.sleep(0)

        assert mock_run_turn.call_count == 0, "unverified role must stop before a billed turn"
        assert mock_create_session.call_count == 0, "unverified role must not create a session"
        assert _users_info_request_count(fake_slack_web_client) == 1, (
            "exactly one users.info request must be issued per turn, whatever the outcome"
        )

        async with db_session_factory() as s:
            account = await get_account(s, principal.account_id)
        assert account is not None, "account must exist after turn"
        assert account.role == Role.ADMIN, (
            "a users.info lookup failure must leave the pre-existing role unchanged, "
            f"not demote it; got: {account.role!r}"
        )

    async def test_admission_failure_persists_successfully_verified_role(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        fake_slack_web_client: Any,
    ) -> None:
        """Verified role changes persist even when the balance gate rejects a turn."""
        from daimon.core.stores.accounts import get_account, set_role
        from daimon.core.stores.domain import Role
        from daimon.core.stores.identity import get_or_create_platform_principal

        team_id = "T_ROLE_ADMISSION_DENIED"
        channel = "C_TEST"
        thread_ts = "9100000004.000001"
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)

        await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
        async with db_session_factory() as s:
            principal = await get_or_create_platform_principal(
                s, tenant_id=tenant_id, platform="slack", external_id="U_ROLE_ADMISSION_DENIED"
            )
            await set_role(s, principal.account_id, Role.ADMIN)
            await s.commit()

        _override_users_info(
            fake_slack_web_client.mock,
            payload={
                "ok": True,
                "user": {
                    "id": "U_ROLE_ADMISSION_DENIED",
                    "team_id": team_id,
                    "deleted": False,
                    "is_bot": False,
                    "name": "member",
                    "is_admin": False,
                    "is_owner": False,
                    "is_primary_owner": False,
                },
            },
        )

        app, _ = make_orchestrate_app(db_session_factory)

        event: dict[str, Any] = {
            "type": "app_mention",
            "ts": thread_ts,
            "event_ts": thread_ts,
            "channel": channel,
            "user": "U_ROLE_ADMISSION_DENIED",
            "text": "<@U_BOT> hello",
        }

        with (
            patch(
                "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
            ) as mock_resolve_agent,
            patch(
                "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
            ) as mock_resolve_env,
            patch(
                "daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock
            ) as mock_over_balance,
            patch(
                "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
            ) as mock_create_session,
            patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
        ):
            mock_resolve_agent.return_value = "agent_test_id"
            mock_resolve_env.return_value = "env_test_id"
            mock_over_balance.return_value = True

            await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event,
                team_id=team_id,
                channel=channel,
                event_ts=thread_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )

            mock_create_session.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
            mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

        async with db_session_factory() as s:
            account = await get_account(s, principal.account_id)
        assert account is not None, "account must exist (identity resolution runs before the gate)"
        assert account.role == Role.USER, "verified role must persist before the balance gate"


async def test_mention_from_a_user_outside_the_allowlist_is_refused_with_a_notice(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """SYS-047: the tenant's invoker allowlist refuses at admission, before any MA call."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    team_id = "T_INVOKER_REFUSED"
    channel = "C_TEST"
    thread_ts = "9000000030.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        await set_access_policy(
            s, tenant_id=tenant_id, policy=TenantAccessPolicy(invoker_user_ids=("U_STAFF",))
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": channel,
        "user": "U_GUEST",
        "text": "<@U_BOT> hello",
    }

    with (
        patch(
            "daimon.core.turn.admission.resolve_config", new_callable=AsyncMock
        ) as mock_resolve_config,
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_resolve_agent,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_resolve_config.assert_not_called()
        mock_resolve_agent.assert_not_called()
        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    post_url = URL("https://slack.com/api/chat.postMessage")
    post_bodies = [
        req.kwargs.get("json") or json.loads(req.kwargs.get("data") or "{}")
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == post_url
        for req in reqs
    ]
    refusals = [b for b in post_bodies if "can't accept your request here" in shown_text(b)]
    assert refusals, f"expected the invoker refusal notice in-thread, got: {post_bodies}"
    assert refusals[0].get("thread_ts") == thread_ts


async def test_thread_turn_boundary_persists_one_terminal_outcome(db_session, db_engine) -> None:
    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import current_outcome, drain_outcomes
    from daimon.core.turn.termination import TerminationReason
    from daimon.testing.factories import make_tenant
    from sqlalchemy.ext.asyncio import async_sessionmaker

    tenant = await make_tenant(db_session, platform="slack")
    await db_session.commit()
    sm = async_sessionmaker(db_engine)
    app, client = make_orchestrate_app(sm)

    async def pipeline(*args, **kwargs):
        observation = current_outcome.get()
        assert observation is not None
        observation.finish(reason=TerminationReason.UPSTREAM)

    with patch.object(app, "_run_thread_turn_observed", side_effect=pipeline):
        await app._run_thread_turn(
            {},
            channel="channel",
            web_client=AsyncMock(),
            tenant_id=tenant.id,
            thread_id="thread",
            team_id="team",
        )
    await drain_outcomes()
    await client.close()
    async with sm() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1
    assert rows[0].reason == TerminationReason.UPSTREAM
    assert rows[0].platform == "slack" and rows[0].channel_id == "channel"
    assert rows[0].thread_id == "thread"


@pytest.mark.parametrize("draining", [False, True])
async def test_direct_messages_ack_first_and_respect_drain(monkeypatch, draining):
    app = _make_app()
    app.draining = draining
    socket = _FakeSocketClient()

    async def handle(runtime, event, *, team_id):
        socket.call_log.append("dm")

    monkeypatch.setattr("daimon.adapters.slack.app.handle_direct_message", handle)
    request = _make_events_api_request(
        event_type="message", channel="D42", extra_event={"channel_type": "im"}
    )
    await app.on_request(socket, request)
    await asyncio.gather(*list(app._bg_tasks))
    assert socket.call_log == (
        ["send_socket_mode_response"] if draining else ["send_socket_mode_response", "dm"]
    )


async def test_dm_slash_command_dispatches_after_ack(monkeypatch):
    app = _make_app()
    socket = _FakeSocketClient()

    async def handle(runtime, payload):
        socket.call_log.append("dm-command")

    monkeypatch.setattr("daimon.adapters.slack.app.handle_dm_command", handle)
    request = SocketModeRequest(
        type="slash_commands", envelope_id="dm-envelope", payload={"command": "/dm-me"}
    )
    await app.on_request(socket, request)
    await asyncio.gather(*list(app._bg_tasks))
    assert socket.call_log == ["send_socket_mode_response", "dm-command"]


async def test_bare_dm_slash_command_is_not_routed(monkeypatch):
    app = _make_app()
    socket = _FakeSocketClient()

    async def handle(runtime, payload):
        socket.call_log.append("dm-command")

    monkeypatch.setattr("daimon.adapters.slack.app.handle_dm_command", handle)
    request = SocketModeRequest(
        type="slash_commands", envelope_id="dm-envelope", payload={"command": "/dm"}
    )
    await app.on_request(socket, request)
    await asyncio.gather(*list(app._bg_tasks))
    assert "dm-command" not in socket.call_log


@pytest.mark.parametrize(
    ("in_thread", "guest"),
    [(False, False), (True, False), (False, True)],
    ids=["channel", "thread-under-protected", "guest-outside-the-allowlist"],
)
async def test_mention_in_a_protected_channel_is_dropped_without_posting(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    in_thread: bool,
    guest: bool,
) -> None:
    """SYS-048: the reply is an agent write, so a protected channel gets no reply,
    no refusal notice and no upload -- the turn never starts."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    team_id = "T_PROTECTED"
    channel = "C_CLIENT"
    event_ts = "9000000040.000002"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        await set_access_policy(
            s,
            tenant_id=tenant_id,
            policy=TenantAccessPolicy(
                protected_channel_ids=(channel,),
                # A guest would otherwise get the invoker refusal notice.
                invoker_user_ids=("U_STAFF",) if guest else (),
            ),
        )
        await s.commit()

    app, _ = make_orchestrate_app(db_session_factory)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_ANY",
        "text": "<@U_BOT> hello",
    }
    if in_thread:
        event["thread_ts"] = "9000000040.000001"

    with (
        patch(
            "daimon.core.turn.admission.resolve_config", new_callable=AsyncMock
        ) as mock_resolve_config,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as mock_create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

        mock_resolve_config.assert_not_called()
        mock_create.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        mock_run_turn.assert_not_called()  # pyright: ignore[reportUnknownMemberType]

    writes = {
        URL("https://slack.com/api/chat.postMessage"),
        URL("https://slack.com/api/chat.postEphemeral"),
        URL("https://slack.com/api/files.uploadV2"),
        URL("https://slack.com/api/files.getUploadURLExternal"),
        URL("https://slack.com/api/files.completeUploadExternal"),
    }
    posted = [url for (_, url) in fake_slack_web_client.mock.requests if url in writes]
    assert posted == [], f"a protected channel must receive nothing; got {posted}"


async def test_the_shed_notice_is_not_posted_into_a_protected_channel(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Even the ephemeral capacity notice stays out of a protected channel."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    team_id = "T_PROTECTED_SHED"
    channel = "C_CLIENT"
    event_ts = "9000000050.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        await set_access_policy(
            s, tenant_id=tenant_id, policy=TenantAccessPolicy(protected_channel_ids=(channel,))
        )
        await s.commit()
    app, _ = make_orchestrate_app(db_session_factory, max_concurrent_turns_per_tenant=1)
    app.turn_queue.max_queued_per_tenant = 0  # saturate the cap, no queue room
    app.turn_queue.claim(tenant_id)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_ANY",
        "text": "<@U_BOT> hello",
    }

    await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
        event,
        team_id=team_id,
        channel=channel,
        event_ts=event_ts,
        web_client=fake_slack_web_client.client,
        tenant_id=tenant_id,
    )

    ephemeral = URL("https://slack.com/api/chat.postEphemeral")
    assert not any(url == ephemeral for (_, url) in fake_slack_web_client.mock.requests), (
        "no shed notice in a protected channel"
    )


@pytest.mark.parametrize(
    "failure",
    ["dedup_insert", "token_read", "policy_read", "external_sender", "turn_body"],
)
async def test_nothing_is_posted_into_a_protected_channel_whatever_fails(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    failure: str,
) -> None:
    """SYS-048: the may-post state is decided before anything else in the event
    handler. Whatever fails afterwards -- or while deciding it -- a protected
    channel gets no rejection, reply or error post."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy
    from sqlalchemy.exc import OperationalError

    team_id = "T_PROTECTED_FAILS"
    channel = "C_CLIENT"
    event_ts = "9000000060.000001"
    key = Fernet.generate_key().decode()
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        await set_access_policy(
            s, tenant_id=tenant_id, policy=TenantAccessPolicy(protected_channel_ids=(channel,))
        )
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(build_multifernet((key,)), "xoxb-x")
        )
        await s.commit()
    app, _ = make_orchestrate_app(db_session_factory, crypto_key=key)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_ANY",
        "text": "<@U_BOT> hello",
    }
    if failure == "external_sender":
        event["user_team"] = "T_SOMEONE_ELSE"
    db_error = OperationalError("SELECT", {}, Exception("pool gone"))
    targets = {
        "dedup_insert": "daimon.adapters.slack.app.insert_if_new",
        "token_read": "daimon.adapters.slack.app.get_slack_bot_token",
        "policy_read": "daimon.core.turn.protection.load_access_policy",
        "turn_body": "daimon.adapters.slack.app.SlackApp._orchestrate",
    }
    breakage = (
        contextlib.nullcontext()
        if failure == "external_sender"
        else patch(targets[failure], new=AsyncMock(side_effect=db_error))
    )

    with breakage:
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    posts = {
        URL("https://slack.com/api/chat.postMessage"),
        URL("https://slack.com/api/chat.postEphemeral"),
    }
    posted = [url for (_, url) in fake_slack_web_client.mock.requests if url in posts]
    assert posted == [], f"{failure}: a protected channel must receive nothing; got {posted}"


async def test_an_unprotected_channel_still_gets_the_error_post(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Control for the test above: the same failure outside a protected channel
    still reaches the user."""
    from sqlalchemy.exc import OperationalError

    team_id = "T_OPEN_FAILS"
    key = Fernet.generate_key().decode()
    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    async with db_session_factory() as s:
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(build_multifernet((key,)), "xoxb-x")
        )
        await s.commit()
    app, _ = make_orchestrate_app(db_session_factory, crypto_key=key)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": "9000000070.000001",
        "event_ts": "9000000070.000001",
        "channel": "C_OPEN",
        "user": "U_ANY",
        "text": "<@U_BOT> hello",
    }

    with patch(
        "daimon.adapters.slack.app.SlackApp._orchestrate",
        new=AsyncMock(side_effect=OperationalError("SELECT", {}, Exception("pool gone"))),
    ):
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    post = URL("https://slack.com/api/chat.postMessage")
    assert any(url == post for (_, url) in fake_slack_web_client.mock.requests), (
        "an unprotected channel still hears about the failure"
    )


async def test_handle_app_mention_without_explicit_mention_drops(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An app_mention event whose text does NOT contain <@bot_user_id> must be
    dropped before the orchestration seam (Discord parity: explicit-mention gate).

    Slack has been observed delivering app_mention for un-mentioned thread
    replies; without this gate every such reply runs a full billed turn.
    """
    team_id = "T_APP_MENTION_GATE"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-gate-test"),
    )
    await db_session.flush()

    app = _make_app(db_session_factory, crypto_key=fernet_key)
    # Pre-seed the bot-user-id cache so no auth.test call is needed.
    app._bot_user_ids[team_id] = "U_BOT"  # pyright: ignore[reportPrivateUsage]

    orchestrate_calls: list[dict[str, Any]] = []

    async def _spy_orchestrate(
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: Any,
        tenant_id: uuid.UUID,
        failure: Any = None,
    ) -> None:
        orchestrate_calls.append({"event_ts": event_ts})

    app._orchestrate = _spy_orchestrate  # type: ignore[method-assign]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000010.000001",
        "ts": "1000000010.000001",
        "user": "U_TEST",
        "text": "make a marimo notebook about our most recent fails",
    }

    await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    assert len(orchestrate_calls) == 0, (
        "an event without an explicit <@bot> mention token must be dropped by the "
        "mention gate and never reach orchestration"
    )


async def test_handle_app_mention_external_without_mention_gets_no_ephemeral(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An un-mentioned event from an external (Slack Connect) sender is dropped
    silently: the mention gate runs BEFORE the Connect rejection, so external
    users are not spammed with rejection ephemerals for messages that never
    addressed the bot."""
    team_id = "T_APP_GATE_BEFORE_CONNECT"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-gate-order-test"),
    )
    await db_session.flush()

    app = _make_app(db_session_factory, crypto_key=fernet_key)
    app._bot_user_ids[team_id] = "U_BOT"  # pyright: ignore[reportPrivateUsage]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000012.000001",
        "ts": "1000000012.000001",
        "user": "U_EXTERNAL",
        "user_team": "T_EXTERNAL",
        "text": "just chatting in the thread",
    }

    with aioresponses() as mock:
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]
        ephemeral_calls = [
            req
            for (_, url), reqs in mock.requests.items()
            if url == URL("https://slack.com/api/chat.postEphemeral")
            for req in reqs
        ]

    assert ephemeral_calls == [], (
        "an external sender who never mentioned the bot must not receive the "
        "Slack Connect rejection ephemeral"
    )


@pytest.mark.parametrize(
    "answer",
    [
        {"payload": {"ok": False, "error": "invalid_auth"}},
        {"exception": aiohttp.ClientConnectionError("gone")},
        {"exception": TimeoutError()},
    ],
    ids=["refused", "unreachable", "timeout"],
)
async def test_handle_app_mention_auth_test_failure_drops_without_raising(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    answer: dict[str, Any],
) -> None:
    """A failing auth.test on cold-cache resolution drops the event: nothing
    raises, no turn runs, and no error reply is posted, since whether the event
    addressed the bot is unknown. The handler acks first, so Slack does not
    retry; a second delivery of the same event still runs the turn, which shows
    the failed attempt claimed no dedup slot."""
    team_id = "T_APP_AUTH_FAIL"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(fernet, "xoxb-auth-fail-test"),
    )
    await db_session.flush()

    app = _make_app(db_session_factory, crypto_key=fernet_key)

    orchestrate_calls: list[dict[str, Any]] = []

    async def _spy_orchestrate(
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: Any,
        tenant_id: uuid.UUID,
        failure: Any = None,
    ) -> None:
        orchestrate_calls.append({"event_ts": event_ts})

    app._orchestrate = _spy_orchestrate  # type: ignore[method-assign]

    event: dict[str, Any] = {
        "type": "app_mention",
        "channel": "C_TEST",
        "event_ts": "1000000013.000001",
        "ts": "1000000013.000001",
        "user": "U_TEST",
        "text": "<@U_BOT> hello",
    }

    with aioresponses() as mock:
        mock.post("https://slack.com/api/auth.test", **answer, repeat=True)
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]

    assert orchestrate_calls == [], (
        "a failed auth.test must drop the event at the listener boundary, not run a turn"
    )
    assert team_id not in app._bot_user_ids, (  # pyright: ignore[reportPrivateUsage]
        "a failed resolution must not poison the bot-user-id cache"
    )
    posted = [url for (method, url) in mock.requests if str(url).endswith("chat.postMessage")]
    assert posted == [], (
        "a failed auth.test must not post an error reply into a thread that may "
        "never have mentioned the bot"
    )

    with aioresponses() as mock:
        mock.post("https://slack.com/api/auth.test", payload={"ok": True, "user_id": "U_BOT"})
        await app._handle_app_mention(event, team_id=team_id)  # pyright: ignore[reportPrivateUsage]
    assert orchestrate_calls == [{"event_ts": event["event_ts"]}], (
        "the same event must still run: the failed attempt claimed no dedup slot"
    )


# ---------------------------------------------------------------------------
# Over the cap a mention queues behind the ordinary card
# ---------------------------------------------------------------------------


def _slack_requests(fake_slack_web_client: Any, method: str) -> list[dict[str, Any]]:
    return [
        req.kwargs["json"]
        for (_, url), reqs in fake_slack_web_client.mock.requests.items()
        if url == URL(f"https://slack.com/api/{method}")
        for req in reqs
    ]


@pytest.mark.parametrize("stop", [False, True], ids=["starts-on-free-slot", "stopped-while-queued"])
async def test_orchestrate_over_the_tenant_cap_queues_behind_the_ordinary_card(
    stop: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    team_id = f"T_ORCH_QUEUE_{int(stop)}"
    channel = "C_TEST"
    event_ts = "9000000070.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory, max_concurrent_turns_per_tenant=1)
    held = app.turn_queue.claim(tenant_id)  # the workspace's one slot is taken

    async def _fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        state = TurnState(content=[TextBlock(kind="text", text="Hello!")])
        await lifecycle.on_terminal_success(state)
        return state

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": event_ts,
        "event_ts": event_ts,
        "channel": channel,
        "user": "U_TEST_QUEUE",
        "text": "<@U_BOT> hello",
    }
    with (
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as agent,
        patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock) as env,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as create,
        patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock) as mock_run_turn,
    ):
        agent.return_value = "agent_queue_id"
        env.return_value = "env_queue_id"
        create.return_value = ma_session(
            id="sess-queue-001",
            agent=ma_session_agent(id="agent_queue_id"),
            environment_id="env_queue_id",
        )
        mock_run_turn.side_effect = _fake_run_turn
        turn = asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event,
                team_id=team_id,
                channel=channel,
                event_ts=event_ts,
                web_client=fake_slack_web_client.client,
                tenant_id=tenant_id,
            )
        )
        for _ in range(300):
            if app._cancel_registry:  # pyright: ignore[reportPrivateUsage]
                break
            await asyncio.sleep(0.01)
        assert app._cancel_registry, "the card and its Stop are up while it waits"  # pyright: ignore[reportPrivateUsage]
        assert app.turn_queue.depth(tenant_id) == 1
        await asyncio.sleep(0.05)
        create.assert_not_called()
        assert _slack_requests(fake_slack_web_client, "chat.postEphemeral") == [], (
            "no capacity notice: the queue is backstage"
        )
        card = json.dumps(
            _slack_requests(fake_slack_web_client, "chat.postMessage"), ensure_ascii=False
        )
        assert "Thinking…" in card
        assert "slot" not in card.lower() and "queue" not in card.lower()

        if stop:
            ((cancel, _author),) = app._cancel_registry.values()  # pyright: ignore[reportPrivateUsage]
            cancel.set()
            await asyncio.wait_for(turn, 10)
            held.release()
            await asyncio.sleep(0.05)
            mock_run_turn.assert_not_called()
            updates = json.dumps(_slack_requests(fake_slack_web_client, "chat.update"))
            assert "Stopped." in updates
        else:
            held.release()
            await asyncio.wait_for(turn, 10)
            mock_run_turn.assert_awaited_once()
    assert app.turn_queue.in_flight() == 0
    assert app.turn_queue.depth() == 0


async def test_orchestrate_with_a_stale_setup_posts_the_out_of_date_notice(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A setup whose agent is gone gets the two plain lines, a blank line between."""
    team_id = "T_ORCH_STALE"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    app, _ = make_orchestrate_app(db_session_factory)
    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": "9000000077.000001",
        "event_ts": "9000000077.000001",
        "channel": "C_TEST",
        "user": "U_STALE",
        "text": "<@U_BOT> hello",
    }
    with patch(
        "daimon.core.turn.admission.resolve_agent",
        new_callable=AsyncMock,
        side_effect=MAResolverMissError(kind="agent", tenant_id=tenant_id, daimon_tag="gone"),
    ):
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel="C_TEST",
            event_ts="9000000077.000001",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )

    posts = fake_slack_web_client.mock.requests[
        ("POST", URL("https://slack.com/api/chat.postMessage"))
    ]
    assert shown_text(posts[-1].kwargs["json"]) == (
        "This channel's setup is out of date.\n\nAsk an admin to check `/agent-setup`."
    )


# ---------------------------------------------------------------------------
# Plain-text "@<bot name>" (the per-tenant switch)
# ---------------------------------------------------------------------------


def _named_message(event_ts: str, text: str = "@Daimon summarise this thread") -> dict[str, Any]:
    return {
        "type": "message",
        "channel_type": "channel",
        "channel": "C_TEST",
        "event_ts": event_ts,
        "ts": event_ts,
        "user": "U_TEST",
        "text": text,
    }


async def _plain_text_app(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    team_id: str,
    enabled: bool,
) -> tuple[SlackApp, list[str]]:
    """A ready workspace with a token, a cached bot id and the switch set; spies on turns."""
    fernet_key = Fernet.generate_key().decode()
    result = await provision_tenant(db_session_factory, platform="slack", workspace_id=team_id)
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(build_multifernet((fernet_key,)), "xoxb-plain-text"),
    )
    await set_feature_value(
        db_session,
        tenant_id=result.tenant_id,
        target=FeatureTarget("workspace"),
        key="plain_text_mentions",
        value="on" if enabled else "off",
        set_by=None,
        surface="cli",
    )
    await db_session.flush()
    app = _make_app(db_session_factory, crypto_key=fernet_key)
    app._bot_user_ids[team_id] = "U_BOT"  # pyright: ignore[reportPrivateUsage]
    turns: list[str] = []

    async def _spy_orchestrate(event: dict[str, Any], **kwargs: Any) -> None:
        turns.append(str(event["type"]))

    app._orchestrate = _spy_orchestrate  # type: ignore[method-assign]
    return app, turns


async def test_typed_bot_name_runs_one_turn_when_the_switch_is_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """With the switch on the message runs a turn; a Slack retry of it is deduplicated."""
    app, turns = await _plain_text_app(
        db_session, db_session_factory, team_id="T_PLAIN_ON", enabled=True
    )
    event = _named_message("1000000500.000001")

    await app._handle_app_mention(event, team_id="T_PLAIN_ON", by_name=True)  # pyright: ignore[reportPrivateUsage]
    await app._handle_app_mention(event, team_id="T_PLAIN_ON", by_name=True)  # pyright: ignore[reportPrivateUsage]

    assert turns == ["message"], "exactly one turn must run for the typed name"


async def test_typed_bot_name_is_dropped_without_claiming_the_event_when_off(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Off drops the message before dedup, so a real mention of the same ts still runs."""
    app, turns = await _plain_text_app(
        db_session, db_session_factory, team_id="T_PLAIN_OFF", enabled=False
    )
    ts = "1000000501.000001"

    await app._handle_app_mention(_named_message(ts), team_id="T_PLAIN_OFF", by_name=True)  # pyright: ignore[reportPrivateUsage]
    assert turns == [], "with the switch off the typed name must run nothing"

    mention = {**_named_message(ts, "<@U_BOT> @Daimon go"), "type": "app_mention"}
    await app._handle_app_mention(mention, team_id="T_PLAIN_OFF")  # pyright: ignore[reportPrivateUsage]
    assert turns == ["app_mention"], "the dropped message must not have consumed the dedup slot"


async def test_real_mention_and_typed_name_together_run_one_turn(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Both events for one message (message + app_mention) start a single turn."""
    app, turns = await _plain_text_app(
        db_session, db_session_factory, team_id="T_PLAIN_BOTH", enabled=True
    )
    message = _named_message("1000000502.000001", "<@U_BOT> and @Daimon, look")
    mention = {**message, "type": "app_mention"}

    await app._handle_app_mention(message, team_id="T_PLAIN_BOTH", by_name=True)  # pyright: ignore[reportPrivateUsage]
    await app._handle_app_mention(mention, team_id="T_PLAIN_BOTH")  # pyright: ignore[reportPrivateUsage]

    assert turns == ["app_mention"], "the real mention's event runs the only turn"


async def test_an_app_mention_without_the_bot_token_leaves_the_typed_name_its_turn(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """An app_mention lacking <@bot> is dropped before dedup, so its by-name twin still runs."""
    app, turns = await _plain_text_app(
        db_session, db_session_factory, team_id="T_PLAIN_STRAY", enabled=True
    )
    message = _named_message("1000000503.000001")
    stray = {**message, "type": "app_mention"}

    await app._handle_app_mention(stray, team_id="T_PLAIN_STRAY")  # pyright: ignore[reportPrivateUsage]
    await app._handle_app_mention(message, team_id="T_PLAIN_STRAY", by_name=True)  # pyright: ignore[reportPrivateUsage]

    assert turns == ["message"], "the stray app_mention must not take the message's dedup slot"


async def test_typed_bot_name_with_the_switch_off_reads_nothing_else(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Off, the switch is the only read: no protection lookup for an ordinary message."""
    app, turns = await _plain_text_app(
        db_session, db_session_factory, team_id="T_PLAIN_CHEAP", enabled=False
    )
    protection = AsyncMock()
    with patch("daimon.adapters.slack.app.protection_state", protection):
        await app._handle_app_mention(  # pyright: ignore[reportPrivateUsage]
            _named_message("1000000504.000001"), team_id="T_PLAIN_CHEAP", by_name=True
        )
    protection.assert_not_awaited()
    assert turns == [], "nothing must run with the switch off"


async def test_a_failed_switch_read_drops_the_typed_bot_name_quietly(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A failed read is logged and treated as off, never as the boundary's error post."""
    from sqlalchemy.exc import OperationalError

    app, turns = await _plain_text_app(
        db_session, db_session_factory, team_id="T_PLAIN_FAIL", enabled=True
    )
    failing = AsyncMock(side_effect=OperationalError("SELECT", {}, Exception("pool gone")))
    with (
        patch("daimon.core.features.snapshot.resolve_features", failing),
        structlog.testing.capture_logs() as logs,
    ):
        await app._handle_app_mention(  # pyright: ignore[reportPrivateUsage]
            _named_message("1000000505.000001"), team_id="T_PLAIN_FAIL", by_name=True
        )
    assert turns == [], "an unreadable switch must run nothing"
    assert "features.place_read_failed" in [entry["event"] for entry in logs], (
        "the failure must be logged"
    )


async def test_long_turn_queue_notice_posts_once() -> None:
    from daimon.core.turn.thread_queue import QUEUE_NOTICE, QUEUE_NOTICE_AFTER_S, HeldThreads

    app = _make_app()
    now = [0.0]
    app._processing = HeldThreads(clock=lambda: now[0])
    app._processing.add(("T1", "C1", "100"))
    client = MagicMock()
    client.reactions_add = AsyncMock()
    client.chat_postMessage = AsyncMock()
    with patch("daimon.adapters.slack.app.get_turn_cap", new=AsyncMock(return_value=3)):
        for ts, elapsed in [("101", 0.0), ("102", QUEUE_NOTICE_AFTER_S), ("103", 999.0)]:
            now[0] = elapsed
            await app._orchestrate(
                {"ts": ts, "thread_ts": "100", "user": "U1", "text": "next"},
                team_id="T1",
                channel="C1",
                event_ts=ts,
                web_client=client,
                tenant_id=uuid.uuid4(),
            )
            if ts == "101":
                client.chat_postMessage.assert_not_awaited()
    client.chat_postMessage.assert_awaited_once_with(
        channel="C1", thread_ts="100", text=QUEUE_NOTICE
    )
    assert client.reactions_add.await_count == 3


@pytest.mark.parametrize("transition", ["released", "next_turn"])
async def test_queue_notice_delayed_by_reaction_is_fenced_to_held_turn(transition: str) -> None:
    from daimon.core.turn.thread_queue import QUEUE_NOTICE_AFTER_S, HeldThreads

    app = _make_app()
    now = [0.0]
    app._processing = HeldThreads(clock=lambda: now[0])
    key = ("T1", "C1", "100")
    app._processing.add(key)
    now[0] = QUEUE_NOTICE_AFTER_S

    async def react(**_kwargs: object) -> None:
        await asyncio.sleep(0)
        if transition == "released":
            app._processing.discard(key)
        else:
            app._processing.start_turn(key)

    client = MagicMock()
    client.reactions_add = AsyncMock(side_effect=react)
    client.chat_postMessage = AsyncMock()
    with patch("daimon.adapters.slack.app.get_turn_cap", new=AsyncMock(return_value=3)):
        await app._orchestrate(
            {"ts": "101", "thread_ts": "100", "user": "U1", "text": "next"},
            team_id="T1",
            channel="C1",
            event_ts="101",
            web_client=client,
            tenant_id=uuid.uuid4(),
        )
    client.chat_postMessage.assert_not_awaited()
    client.reactions_add.assert_awaited_once()


async def _suggest(
    action_id: str, *, submitter: str = "member"
) -> tuple[dict[str, Any], AsyncMock, AsyncMock]:
    fake_client = _FakeSocketClient()
    app = _make_app()
    payload = {"type": "block_suggestion", "action_id": action_id, "value": "gpt"}
    thread, panel = (
        AsyncMock(return_value={"options": [1]}),
        AsyncMock(return_value={"options": [2]}),
    )
    with (
        patch.object(app, "_submitter_check", AsyncMock(return_value=submitter)),
        patch("daimon.adapters.slack.app.thread_model_suggestions", thread),
        patch("daimon.adapters.slack.app.model_suggestions", panel),
    ):
        req = SocketModeRequest(type="interactive", envelope_id="env_sugg_1", payload=payload)
        await app.on_request(fake_client, req)  # type: ignore[arg-type]
    assert fake_client.call_log == ["send_socket_mode_response"], "answered in the ack, once"
    answer: dict[str, Any] = fake_client.sent_responses[0].payload or {}  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    return answer, thread, panel


async def test_a_model_search_is_answered_in_the_ack_by_the_select_it_came_from() -> None:
    """Each model select's search goes to its own handler, for a verified host member."""
    answer, thread, panel = await _suggest("thread_model_pick")
    assert answer == {"options": [1]}
    thread.assert_awaited_once()
    panel.assert_not_awaited()
    answer, thread, panel = await _suggest("agent_setup__backend_select")
    assert answer == {"options": [2]}
    thread.assert_not_awaited()


@pytest.mark.parametrize(
    ("action_id", "submitter"),
    [
        ("thread_model_pick", "not_member"),
        ("agent_setup__backend_select", "unavailable"),
        ("other_select", "member"),
    ],
)
async def test_a_model_search_from_an_unverified_asker_or_another_select_lists_nothing(
    action_id: str, submitter: str
) -> None:
    """Only a host member's search of the model selects is answered."""
    answer, thread, panel = await _suggest(action_id, submitter=submitter)
    assert answer == {"options": []}
    thread.assert_not_awaited()
    panel.assert_not_awaited()


async def test_a_turn_still_running_after_the_drain_grace_keeps_its_marker(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """`drain_and_close` cancels it before the clients close; the next process finds it by its marker."""
    from daimon.core.stores.identity import get_or_create_platform_principal
    from daimon.testing.ma import resolved_agent_env_router
    from daimon.testing.ma_models import ma_environment
    from mux.testing.drivers.anthropic.ma import (
        json_body,
        list_response,
        make_fake_memory_store_handler,
        send_events_response,
    )

    team_id = "T_DRAIN_CANCEL"
    thread_ts = "9000000046.000001"
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(
        db_session_factory, team_id, platform="slack", signup_credit=Decimal("10")
    )
    async with db_session_factory() as s:
        await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id="U_DRAIN"
        )
        await s.commit()

    router = resolved_agent_env_router(
        ma_agent(id="agent_test_id", name="daimon", tenant_id=tenant_id),
        ma_environment(id="env_test_id", name="default", tenant_id=tenant_id),
    )
    router.add("POST", r"/v1/memory_stores", lambda r, _m: make_fake_memory_store_handler()(r))

    def session_row(request: httpx.Request, _m: object) -> httpx.Response:
        body = json_body(request)
        row = ma_session(
            id="sess-drain-001",
            agent=ma_session_agent(id=body["agent"], name="daimon"),
            environment_id=body["environment_id"],
            resources=body.get("resources", ()),
        )
        return httpx.Response(200, json=row.model_dump(mode="json"))

    streaming = asyncio.Event()

    router.add("POST", r"/v1/sessions", session_row)
    router.add("GET", r"/v1/sessions/sess-drain-001", session_row)
    router.add("POST", r"/v1/sessions/sess-drain-001/events", lambda _r, _m: send_events_response())
    router.add(
        "GET",
        r"/v1/sessions/sess-drain-001/events/stream",
        lambda _r, _m: streaming_that_never_ends(streaming),
    )
    router.add("GET", r"/v1/sessions/sess-drain-001/events", lambda _r, _m: list_response([]))
    app, _ = make_orchestrate_app(db_session_factory, provider=router.dispatch)
    monkeypatch.setattr(app_module, "_DRAIN_GRACE_S", 0.05)

    event: dict[str, Any] = {
        "type": "app_mention",
        "ts": thread_ts,
        "event_ts": thread_ts,
        "channel": "C_TEST",
        "user": "U_DRAIN",
        "text": "<@U_BOT> hello",
    }
    turn = asyncio.create_task(
        app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            event,
            team_id=team_id,
            channel="C_TEST",
            event_ts=thread_ts,
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
        )
    )
    await asyncio.wait_for(streaming.wait(), timeout=10)
    socket = MagicMock()
    socket.close = AsyncMock()
    await app.drain_and_close(socket)
    assert turn.cancelled()
    socket.close.assert_awaited_once()

    orphans = await list_orphaned_turns(db_session, platform="slack")
    assert [o.thread_id for o in orphans] == [thread_ts]


async def _answering_app(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    web: AsyncWebClient,
    *,
    team_id: str,
) -> tuple[SlackApp, MARouter, Callable[[], asyncio.Task[None]]]:
    """An app whose provider creates a session and answers in it, and one mention to start."""
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_workspace(factory, team_id, platform="slack", signup_credit=Decimal("10"))
    await _pings_off(factory, tenant_id)
    crypto_key = Fernet.generate_key().decode()
    await upsert_slack_bot_token(
        db_session,
        team_id=team_id,
        encrypted_token=encrypt_token(build_multifernet((crypto_key,)), "xoxb-test"),
    )
    await db_session.commit()
    router = build_turn_router(str(tenant_id))
    session = ma_session(id="sess-answered", agent_id=AGENT_ID, environment_id=ENV_ID)
    router.add_session(session)
    router.add(
        "POST",
        r"/v1/sessions",
        lambda r, _m: httpx.Response(
            200,
            json=session.model_dump(mode="json") | {"metadata": json_body(r).get("metadata", {})},
        ),
    )
    router.add("POST", r"/v1/memory_stores", lambda r, _m: make_fake_memory_store_handler()(r))
    router.add("GET", r"/v1/sessions/sess-answered/events", lambda _r, _m: list_response([]))
    app, _ = make_orchestrate_app(
        factory,
        provider=router.dispatch,
        crypto_key=crypto_key,
        deployment_default=DeploymentDefault(agent_name="test-agent", environment_name="test-env"),
    )

    def mention() -> asyncio.Task[None]:
        event = {
            "type": "app_mention",
            "ts": _DRAINED_THREAD,
            "event_ts": _DRAINED_THREAD,
            "channel": "C_TEST",
            "user": "U_DRAIN",
            "text": "<@U_BOT> hello",
        }
        return asyncio.create_task(
            app._orchestrate(  # pyright: ignore[reportPrivateUsage]
                event,
                team_id=team_id,
                channel="C_TEST",
                event_ts=_DRAINED_THREAD,
                web_client=web,
                tenant_id=tenant_id,
            )
        )

    return app, router, mention


@pytest.mark.parametrize("ending", [False, True], ids=["serving", "ending"])
async def test_only_a_turn_cancelled_as_the_process_ends_keeps_its_marker(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    ending: bool,
) -> None:
    """The drain has begun and cancelled nothing yet."""
    app, router, mention = await _answering_app(
        db_session, db_session_factory, fake_slack_web_client.client, team_id="T_ENDING"
    )
    running, never = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        running.set()
        await never.wait()

    act_before_answer(router, "/v1/sessions/sess-answered/events/stream", hold)
    turn = mention()
    async with hang_limit("the running turn"):
        await running.wait()
        if ending:
            stopping = asyncio.create_task(app.drain_and_close(MagicMock(close=AsyncMock())))
            await asyncio.sleep(0)
        turn.cancel()
        await asyncio.wait({turn})
        if ending:
            await stopping
    marked = await list_orphaned_turns(db_session, platform="slack")
    assert [row.ma_session_id for row in marked] == (["sess-answered"] if ending else [])


async def test_a_turn_the_drain_cuts_once_its_answer_shows_keeps_that_answer_at_the_next_start(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Slack has put the answer on the card, and its reply never reaches the turn."""
    app, _, mention = await _answering_app(
        db_session, db_session_factory, fake_slack_web_client.client, team_id="T_DRAIN_ANSWERED"
    )
    answered = asyncio.Event()
    edits: list[dict[str, Any]] = []

    async def update(_url: URL, **kwargs: Any) -> CallbackResult:
        edits.append(kwargs["json"])
        if AGENT_TEXT in json.dumps(edits[-1]["blocks"]):
            answered.set()
            await asyncio.Event().wait()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    mock = fake_slack_web_client.mock
    mock.clear()
    mock.post("https://slack.com/api/chat.update", callback=update, repeat=True)
    register_slack_defaults(mock)
    turn = mention()
    async with hang_limit("the answer on the card"):
        await answered.wait()
        with monkeypatch.context() as patch:
            patch.setattr(app_module, "_DRAIN_GRACE_S", 0.05)
            await app.drain_and_close(MagicMock(close=AsyncMock()))
    assert turn.cancelled()
    [left] = await list_orphaned_turns(db_session, platform="slack")
    card_ts = edits[-1]["ts"]
    assert left.active_turn_message_id == card_ts
    shown, count = edits[-1]["blocks"], len(edits)

    mock.clear()
    register_thread(
        mock,
        parent={"ts": _DRAINED_THREAD, "text": "hello"},
        replies=[{"ts": card_ts, "blocks": shown}],
    )
    mock.post("https://slack.com/api/chat.update", callback=update, repeat=True)
    await retire_orphaned_turns(app.runtime, now=datetime.now(UTC))

    assert len(edits) == count, "the answer stays"
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_a_finished_turn_the_drain_cuts_before_it_releases_leaves_no_marker(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The answer is on the card; the turn is still settling its usage with the provider."""
    app, router, mention = await _answering_app(
        db_session, db_session_factory, fake_slack_web_client.client, team_id="T_DRAIN_SETTLED"
    )
    settling, never = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        settling.set()
        await never.wait()

    act_before_answer(router, "/v1/sessions/sess-answered/events", hold)
    edits: list[str] = []

    async def update(_url: URL, **kwargs: Any) -> CallbackResult:
        edits.append(json.dumps(kwargs["json"]["blocks"]))
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    mock = fake_slack_web_client.mock
    mock.clear()
    mock.post("https://slack.com/api/chat.update", callback=update, repeat=True)
    register_slack_defaults(mock)
    turn = mention()
    async with hang_limit("the turn after its answer"):
        await settling.wait()
        with monkeypatch.context() as patch:
            patch.setattr(app_module, "_DRAIN_GRACE_S", 0.05)
            await app.drain_and_close(MagicMock(close=AsyncMock()))
    assert turn.cancelled()
    assert AGENT_TEXT in edits[-1]
    assert await list_orphaned_turns(db_session, platform="slack") == []

    shown = len(edits)
    await retire_orphaned_turns(app.runtime, now=datetime.now(UTC))
    assert len(edits) == shown, "the answer stays"


@pytest.mark.parametrize(
    ("drained", "retired"),
    [(True, True), (False, True), (True, False)],
    ids=["drain", "exit-without-drain", "retire-failed"],
)
async def test_the_next_start_stops_the_session_behind_a_time_limit_notice_and_leaves_the_notice(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    drained: bool,
    retired: bool,
) -> None:
    """The card's stored record says that it ended. Where that write failed, nothing does, and
    the notice is replaced."""
    app, router, mention = await _answering_app(
        db_session, db_session_factory, fake_slack_web_client.client, team_id="T_TIME_LIMIT"
    )
    monkeypatch.setattr(
        app_module, "turn_deadline", lambda **_: datetime.now(UTC) + timedelta(seconds=2)
    )
    path, never = "/v1/sessions/sess-answered", asyncio.Event()

    async def run_on() -> None:
        await never.wait()

    act_before_answer(router, f"{path}/events/stream", run_on)
    edits: list[str] = []
    told = asyncio.Event()

    async def update(_url: URL, **kwargs: Any) -> CallbackResult:
        edits.append(json.dumps(kwargs["json"]))
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def unreact(_url: URL, **_kwargs: Any) -> CallbackResult:
        told.set()
        await never.wait()
        raise AssertionError

    mock = fake_slack_web_client.mock
    mock.clear()
    mock.post("https://slack.com/api/chat.update", callback=update, repeat=True)
    mock.post(re.compile(r"https://slack\.com/api/reactions\.remove.*"), callback=unreact)
    register_slack_defaults(mock)
    turn = mention()
    async with hang_limit("the time limit's notice"):
        await told.wait()
        with contextlib.nullcontext() if retired else database_refuses("UPDATE turn_card_intents"):
            if drained:
                with monkeypatch.context() as patch:
                    patch.setattr(app_module, "_DRAIN_GRACE_S", 0.05)
                    await app.drain_and_close(MagicMock(close=AsyncMock()))
            else:
                await app.runtime.turn_deps.running_turns.close()
    assert turn.cancelled()
    [left] = await list_orphaned_turns(db_session, platform="slack")
    assert left.ma_session_id == "sess-answered"

    running = ma_session(
        id="sess-answered", agent_id=AGENT_ID, environment_id=ENV_ID, status="running"
    )
    sent: list[str] = []

    def take(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        sent.extend(e["type"] for e in json_body(request)["events"])
        return send_events_response()

    router.routes[:0] = [
        (
            "GET",
            re.compile(path),
            lambda _r, _m: httpx.Response(200, json=running.model_dump(mode="json")),
        ),
        ("POST", re.compile(f"{path}/events"), take),
    ]
    shown = len(edits)
    await retire_orphaned_turns(app.runtime, now=datetime.now(UTC))

    assert sent == ["user.interrupt"]
    assert ["restarted" in edit for edit in edits[shown:]] == ([] if retired else [True])
    assert await list_orphaned_turns(db_session, platform="slack") == []
