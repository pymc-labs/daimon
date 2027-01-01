"""The boot sweep that lays to rest turns whose process died mid-flight.

A turn's render loop lives in the process that started it, so a container
recreate freezes its embed on 'thinking' forever while MA completes the answer
server-side. These cover the sweep itself — an embed it can edit, one it
cannot, and the reconnect that must not trigger it. The marker's own semantics
live in the store tests.
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from secrets import randbits
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.embed import card_content, to_embed_data
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.discord.post_transport import DiscordPostTransport
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.turn_card_recovery import (
    OLD_WORKING_COLOUR,
    UnrecoverableTurnCardError,
)
from daimon.core.config import McpSettings
from daimon.core.discord_card import component_text
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.scope import DeploymentDefault
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores import write_proofs
from daimon.core.stores.discord_gateway_lease import GatewayLease
from daimon.core.stores.domain import TurnCardIntentRow
from daimon.core.stores.thread_session_lineage import mark_retired
from daimon.core.stores.thread_sessions import (
    get_thread_session_by_id,
    list_orphaned_turns,
    mark_turn_active,
)
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    list_recoverable_turn_card_intents,
    record_turn_card_message,
)
from daimon.core.turn.card_state import CardState, TurnPhase
from daimon.testing.builders import new_thread_session
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_tenant
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from packages.core.tests.test_session_compat import receiver_snapshot as receiver_snapshot


def _make_bot(
    sessionmaker: async_sessionmaker[AsyncSession], *, anthropic: AsyncAnthropic | None = None
) -> DaimonBot:
    # Startup recovery now runs several rows concurrently, like production.
    # The shared factory fixture intentionally binds one connection; give the
    # bot independent connections from that same isolated worker engine.
    bind = sessionmaker.kw.get("bind")
    if isinstance(bind, AsyncConnection):
        sessionmaker = async_sessionmaker(bind.engine, expire_on_commit=False)
    settings = MagicMock()
    settings.mcp = McpSettings()
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = 3
    discord_settings.thread_open_notice_after_s = 3.0
    discord_settings.turn_card_unrecoverable_after_s = 86400
    discord_settings.turn_card_unrecoverable_after_attempts = 3
    settings.discord = discord_settings
    if anthropic is None:
        anthropic = AsyncMock(max_retries=8)
        anthropic.with_options = MagicMock(return_value=anthropic)
        anthropic.with_middleware = MagicMock(return_value=anthropic)
    runtime = DiscordRuntime(
        settings=settings,
        anthropic=anthropic,
        sessionmaker=sessionmaker,
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),  # the sweep never runs a turn
    )
    intents = discord.Intents.default()
    intents.message_content = True
    return DaimonBot(runtime=runtime, intents=intents)


async def _make_orphan(
    session: AsyncSession,
    *,
    thread_id: str = "555",
    message_id: str = "777",
    ma_session_id: str = "sesn_test",
    mark_active: bool = True,
) -> uuid.UUID:
    tenant = await make_tenant(session)
    row = await new_thread_session(
        session, tenant_id=tenant.id, thread_id=thread_id, ma_session_id=ma_session_id
    )
    if mark_active:
        await mark_turn_active(
            session,
            id=row.id,
            active_turn_message_id=message_id,
            now=datetime.now(UTC),
        )
    await session.commit()
    return row.id


async def test_initial_card_without_marker_survives_restart_and_next_turn_posts_again(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A process loss before marker commit leaves the posted card undiscoverable."""
    await _make_orphan(db_session, mark_active=False)
    first_message = MagicMock(spec=discord.Message)
    first_message.edit = AsyncMock()
    second_message = MagicMock(spec=discord.Message)
    send = AsyncMock(side_effect=[first_message, second_message])

    def make_lifecycle() -> DiscordTurnLifecycle:
        return DiscordTurnLifecycle(
            send=send,
            edit=AsyncMock(),
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
        )

    await make_lifecycle().post_initial()
    restarted_bot = _make_bot(db_session_factory)
    restarted_thread = MagicMock(spec=discord.Thread)
    restarted_thread.fetch_message = AsyncMock(return_value=first_message)
    restarted_bot.get_channel = MagicMock(return_value=restarted_thread)  # pyright: ignore[reportAttributeAccessIssue]
    await restarted_bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]
    await make_lifecycle().post_initial()

    assert send.await_count == 2, "the retry posts a second initial card"
    restarted_thread.fetch_message.assert_not_awaited()
    assert await list_orphaned_turns(db_session, platform="discord") == [], (
        "the boot sweep cannot find a card whose id was never persisted"
    )


_EVENTS_PATH = re.compile(r"^/v1/sessions/(?P<sid>[^/]+)/events$")


class _InterruptRecorder:
    """An MA transport recording every event sent to a session; sessions in
    ``failing`` answer 404, as MA does for a session that no longer exists."""

    def __init__(self, *, failing: frozenset[str] = frozenset()) -> None:
        self.sent: list[tuple[str, str]] = []
        self._failing = failing

    def __call__(self, request: httpx.Request) -> httpx.Response:
        match = _EVENTS_PATH.match(request.url.path)
        not_found = {"type": "error", "error": {"type": "not_found_error", "message": "not found"}}
        if request.method != "POST" or match is None:
            return httpx.Response(404, json=not_found)
        sid = match["sid"]
        for event in json.loads(request.content)["events"]:
            self.sent.append((sid, event["type"]))
        if sid in self._failing:
            return httpx.Response(404, json=not_found)
        return httpx.Response(
            200,
            json={"data": [{"id": "sevt_1", "type": "user.interrupt", "processed_at": None}]},
        )


def _working_text() -> str:
    return card_content(
        to_embed_data(
            CardState(phase=TurnPhase.THINKING, agent_name="Atlas", started_at=100.0), now=165.0
        )
    )


def _as_card(message: MagicMock) -> None:
    """Make ``message`` today's working card: a card whose text is the working text."""
    message.embeds = []
    message.content = ""
    message.flags = discord.MessageFlags(components_v2=True)
    message.components = [{"type": 17, "components": [{"type": 10, "content": _working_text()}]}]


def _reachable_thread(*, card: bool = False) -> MagicMock:
    message = MagicMock(spec=discord.Message)
    message.embeds = [discord.Embed(title="Working on it…", color=OLD_WORKING_COLOUR)]
    if card:
        _as_card(message)
    message.edit = AsyncMock()
    thread = MagicMock(spec=discord.Thread)
    thread.fetch_message = AsyncMock(return_value=message)
    return thread


async def test_sweep_interrupts_the_orphaned_turns_ma_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The embed says the turn was interrupted; the MA session must stop too.

    Left running, the dead turn keeps billing, and the next mention reuses the
    session and sends its user.message into a still-running session, which MA
    answers with 200 and ignores.
    """
    await _make_orphan(db_session, ma_session_id="sesn_orphan")
    recorder = _InterruptRecorder()
    bot = _make_bot(db_session_factory, anthropic=build_fake_anthropic(recorder))
    bot.get_channel = MagicMock(return_value=_reachable_thread())  # pyright: ignore[reportAttributeAccessIssue]

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    assert recorder.sent == [("sesn_orphan", "user.interrupt")], (
        "the orphaned turn's MA session must be interrupted exactly once"
    )
    assert await list_orphaned_turns(db_session, platform="discord") == []


async def test_a_failed_interrupt_does_not_stop_the_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    failed_id = await _make_orphan(
        db_session, thread_id="555", message_id="777", ma_session_id="sesn_gone"
    )
    interrupted_id = await _make_orphan(
        db_session, thread_id="556", message_id="778", ma_session_id="sesn_alive"
    )
    recorder = _InterruptRecorder(failing=frozenset({"sesn_gone"}))
    bot = _make_bot(db_session_factory, anthropic=build_fake_anthropic(recorder))
    bot.get_channel = MagicMock(return_value=_reachable_thread())  # pyright: ignore[reportAttributeAccessIssue]

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]  # must not raise

    assert sorted(recorder.sent) == [
        ("sesn_alive", "user.interrupt"),
        ("sesn_gone", "user.interrupt"),
    ], "one session's failed interrupt must not skip the other's"
    assert await list_orphaned_turns(db_session, platform="discord") == []
    async with db_session_factory() as session:
        failed = await get_thread_session_by_id(session, id=failed_id)
        interrupted = await get_thread_session_by_id(session, id=interrupted_id)
    assert failed is not None and failed.status == "dead"
    assert interrupted is not None and interrupted.status == "live"


@pytest.mark.parametrize("shape", ["old-embed-card", "plain-text-card", "card"])
async def test_sweep_marks_the_working_card_interrupted_and_clears_the_row(
    shape: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _make_orphan(db_session)
    bot = _make_bot(db_session_factory)
    log = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.bot.log", log)
    message = MagicMock(spec=discord.Message)
    if shape == "plain-text-card":
        message.embeds = []
        message.content = _working_text()
    elif shape == "card":
        _as_card(message)
    else:
        message.embeds = [discord.Embed(title="Working on it…", color=OLD_WORKING_COLOUR)]
    message.edit = AsyncMock()
    thread = MagicMock(spec=discord.Thread)
    thread.fetch_message = AsyncMock(return_value=message)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    thread.fetch_message.assert_awaited_once_with(777)
    kwargs = message.edit.await_args.kwargs  # pyright: ignore[reportAny]
    assert kwargs["content"] is None and kwargs["embeds"] == [], "a card holds no text or embed"
    (container,) = kwargs["view"].to_components()
    assert container.get("accent_color") is None, "the interrupted card draws no stripe"
    words = "\n".join(component_text([container]))
    assert "### Daimon restarted before this request finished." in words and "try again" in words, (
        "the user must be told the turn is dead, not left on a frozen spinner"
    )
    assert await list_orphaned_turns(db_session, platform="discord") == [], (
        "a retired turn must not be retired again on the next boot"
    )
    retired = [call for call in log.info.call_args_list if call.args[0] == "turn.orphan_retired"]
    completed = [
        call
        for call in log.info.call_args_list
        if call.args[0] == "turn.card_orphan_retirement_completed"
    ]
    assert len(retired) == len(completed) == 1
    assert retired[0].kwargs["message_id"] == "777"


async def test_sweep_clears_the_row_even_when_the_embed_is_unreachable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deleted message or lost permission must not make the sweep retry forever."""
    await _make_orphan(db_session)
    bot = _make_bot(db_session_factory)
    log = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.bot.log", log)
    thread = MagicMock(spec=discord.Thread)
    thread.fetch_message = AsyncMock(
        side_effect=discord.NotFound(
            MagicMock(status=404), {"code": 10008, "message": "Unknown Message"}
        )
    )
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    assert await list_orphaned_turns(db_session, platform="discord") == [], (
        "an unreachable embed must still clear its marker"
    )
    assert not any(call.args[0] == "turn.orphan_retired" for call in log.info.call_args_list)
    dropped = [
        call
        for call in log.warning.call_args_list
        if call.args[0] == "turn.card_orphan_retirement_dropped"
    ]
    assert len(dropped) == 1
    assert dropped[0].kwargs["message_id"] == "777"
    assert dropped[0].kwargs["reason"] == "message_missing"


@pytest.mark.parametrize("failure", ["missing_token", "unknown_webhook", "unavailable_path"])
async def test_sweep_uneditable_webhook_does_not_post_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    await _make_orphan(db_session)
    bot = _make_bot(db_session_factory)
    log = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.bot.log", log)
    message = MagicMock(spec=discord.Message)
    message.embeds = [discord.Embed(title="Working on it…", color=OLD_WORKING_COLOUR)]
    message.webhook_id = 42
    message.application_id = 10
    thread = MagicMock(spec=discord.Thread)
    thread.parent = MagicMock(spec=discord.TextChannel)
    thread.parent.id = 123
    thread.fetch_message = AsyncMock(return_value=message)
    thread.send = AsyncMock(return_value=MagicMock(spec=discord.Message))
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    monkeypatch.setattr(DiscordPostTransport, "_ours", lambda *_: True)
    if failure == "unavailable_path":
        monkeypatch.setattr(DiscordPostTransport, "_destination", lambda *_: None)
    elif failure == "missing_token":
        monkeypatch.setattr(DiscordPostTransport, "_webhook", AsyncMock(return_value=None))
    else:
        webhook = MagicMock(spec=discord.Webhook)
        webhook.edit_message = AsyncMock(
            side_effect=discord.NotFound(
                MagicMock(status=404, reason="Not Found"),
                {"code": 10015, "message": "Unknown Webhook"},
            )
        )
        monkeypatch.setattr(DiscordPostTransport, "_webhook", AsyncMock(return_value=webhook))

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]
    await bot._wait_for_orphan_recovery()  # pyright: ignore[reportPrivateUsage]

    thread.send.assert_not_awaited()
    message.edit.assert_not_awaited()
    assert await list_orphaned_turns(db_session, platform="discord") == []
    assert not any(call.args[0] == "turn.orphan_retired" for call in log.info.call_args_list)
    dropped = [
        call
        for call in log.warning.call_args_list
        if call.args[0] == "turn.card_orphan_retirement_dropped"
    ]
    assert len(dropped) == 1
    assert dropped[0].kwargs["message_id"] == "777"
    assert dropped[0].kwargs["reason"] == (
        "webhook_path_unavailable" if failure == "unavailable_path" else "edit_failed"
    )


async def test_sweep_runs_once_per_process_not_once_per_reconnect(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """on_ready re-fires on a full gateway reconnect; a live turn is not an orphan."""
    await _make_orphan(db_session)
    bot = _make_bot(db_session_factory)
    message = MagicMock(spec=discord.Message)
    message.embeds = [discord.Embed(title="Working on it…", color=OLD_WORKING_COLOUR)]
    message.edit = AsyncMock()
    thread = MagicMock(spec=discord.Thread)
    thread.fetch_message = AsyncMock(return_value=message)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]
    # A turn started after the sweep — its marker belongs to THIS process.
    mapping_id = await _make_orphan(db_session, thread_id="556", message_id="778")
    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    assert [row.id for row in await list_orphaned_turns(db_session, platform="discord")] == [
        mapping_id
    ], "a reconnect must not reap the turns this process is still rendering"


async def test_sweep_does_not_clear_a_marker_rewritten_during_message_edit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A turn that starts while the old card is being retired owns its new marker."""
    mapping_id = await _make_orphan(db_session)
    recorder = _InterruptRecorder()
    bot = _make_bot(db_session_factory, anthropic=build_fake_anthropic(recorder))
    message = MagicMock(spec=discord.Message)
    message.embeds = [discord.Embed(title="Working on it…", color=OLD_WORKING_COLOUR)]

    async def _start_new_turn(**_kwargs: object) -> None:
        await mark_turn_active(
            db_session,
            id=mapping_id,
            active_turn_message_id="778",
            now=datetime.now(UTC),
        )
        await db_session.commit()

    message.edit = AsyncMock(side_effect=_start_new_turn)
    thread = MagicMock(spec=discord.Thread)
    thread.fetch_message = AsyncMock(return_value=message)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    assert recorder.sent == [], (
        "a session whose marker moved is running a live turn and must not be interrupted"
    )

    orphans = await list_orphaned_turns(db_session, platform="discord")
    assert [row.id for row in orphans] == [mapping_id], (
        "the boot sweep must not clear a marker written after its orphan snapshot"
    )
    assert orphans[0].active_turn_message_id == "778", (
        "the marker that belongs to the live turn must survive the old-card edit"
    )


async def test_ceiling_outcome_still_clears_the_active_turn_marker(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A `run_prepared_turn` outcome carrying a `"ceiling"` error takes the
    same `finally`-block path as any other outcome (T-19-04-A): the
    active-turn marker is cleared and no watermark is written. Core already
    marks the session mapping dead and renders the terminal-failure embed on
    a ceiling breach (19-03) -- the adapter no longer does any of that
    itself, it only owns clearing the marker.
    """
    from decimal import Decimal
    from unittest.mock import patch

    from daimon.core.errors import TurnError
    from daimon.core.stores import tenant_ledger
    from daimon.core.stores.thread_sessions import get_latest_thread_session
    from daimon.core.turn.run import RunOutcome
    from daimon.core.turn.state import TurnState
    from daimon.testing.factories import make_tenant

    from .harness import make_bot
    from .test_orchestration import (
        _make_channel_message,  # pyright: ignore[reportPrivateUsage]
        _make_runtime,  # pyright: ignore[reportPrivateUsage]
        _stub_resolved_config,  # pyright: ignore[reportPrivateUsage]
    )

    tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.flush()
    await db_session.commit()

    runtime = _make_runtime(tenant.id, db_session_factory)
    bot = make_bot(runtime)
    message = _make_channel_message()
    mock_thread = MagicMock(spec=discord.Thread)
    mock_thread.id = 9999
    mock_thread.send = AsyncMock()
    message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

    ceiling_outcome = RunOutcome(
        state=TurnState(error=TurnError(kind="ceiling", message="this turn stopped responding")),
        ma_session_id="sess-ceiling",
        mapping_id=None,
        recovered=False,
    )

    with (
        patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock) as mock_resolve,
        patch(
            "daimon.core.turn.prepare.create_session", new_callable=AsyncMock
        ) as mock_create_session,
        patch(
            "daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock
        ) as mock_find_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as mock_find_env,
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock
        ) as mock_run_prepared_turn,
    ):
        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-ceiling")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        mock_run_prepared_turn.return_value = ceiling_outcome

        await bot.on_message(message)

    mock_run_prepared_turn.assert_called_once()
    call_kwargs = mock_run_prepared_turn.call_args.kwargs
    assert "deadline" in call_kwargs, "run_prepared_turn must be given the shared core deadline"

    async with db_session_factory() as session:
        mapping = await get_latest_thread_session(
            session, tenant_id=tenant.id, platform="discord", thread_id="9999"
        )
    assert mapping is not None, "bind_session must still have created the mapping row"
    assert mapping.active_turn_message_id is None, (
        "a ceiling outcome must still clear the active-turn marker via the finally block"
    )
    assert mapping.watermark_message_id is None, (
        "a ceiling outcome carries state.error is not None, so the watermark must never be written"
    )


async def test_a_turn_started_before_on_ready_is_not_interrupted_by_the_boot_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """discord.py dispatches messages before on_ready (which waits for every
    guild to stream in). A mention in that window must pass the sweep barrier
    too; otherwise it writes its marker first, and on_ready's sweep takes the
    live turn for an orphan, retires its card and interrupts it on MA.

    Only the previous process's orphan may be interrupted.
    """
    from decimal import Decimal
    from unittest.mock import patch

    from daimon.core.stores import tenant_ledger
    from daimon.core.turn.run import RunOutcome
    from daimon.core.turn.state import TurnState

    from .harness import make_bot
    from .test_orchestration import (
        _make_channel_message,  # pyright: ignore[reportPrivateUsage]
        _make_runtime,  # pyright: ignore[reportPrivateUsage]
        _stub_resolved_config,  # pyright: ignore[reportPrivateUsage]
    )

    # The previous process died mid-turn in another thread.
    await _make_orphan(db_session, thread_id="555", message_id="777", ma_session_id="sesn_dead")
    tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.commit()

    runtime = _make_runtime(tenant.id, db_session_factory)
    bot = make_bot(runtime)
    bot.get_channel = MagicMock(return_value=_reachable_thread())  # pyright: ignore[reportAttributeAccessIssue]
    # The periodic card recovery is unrelated to this admission-barrier test.
    # The pytest event loop is session-scoped, so letting it run would reuse
    # this test's connection during later tests and their schema wipes.
    bot._start_turn_card_recovery = MagicMock()  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    # What start_orphan_recovery (setup_hook) does, minus spawning the sweep:
    # the mention arrives before the spawned sweep has run, so the barrier in
    # the turn itself must run it (the test DB shares one connection, so the
    # spawned task is not started here).
    bot._orphan_recovery_armed = True  # pyright: ignore[reportPrivateUsage]
    assert not bot.is_ready(), "the scenario is a turn that arrives before on_ready"

    message = _make_channel_message()
    mock_thread = MagicMock(spec=discord.Thread)
    mock_thread.id = 9999
    mock_thread.send = AsyncMock()
    message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

    live_markers_after_on_ready: list[str] = []

    async def _turn_during_which_on_ready_fires(*_args: object, **_kwargs: object) -> RunOutcome:
        await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]  # on_ready's sweep
        async with db_session_factory() as session:
            live_markers_after_on_ready.extend(
                row.thread_id for row in await list_orphaned_turns(session, platform="discord")
            )
        return RunOutcome(
            state=TurnState(), ma_session_id="sesn_live", mapping_id=None, recovered=False
        )

    with (
        patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock) as resolve,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as create,
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as agent,
        patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock) as env,
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new=AsyncMock(side_effect=_turn_during_which_on_ready_fires),
        ),
    ):
        resolve.return_value = _stub_resolved_config()
        create.return_value = ma_session(id="sesn_live")
        agent.return_value = "ag_test"
        env.return_value = "env_test"

        await bot.on_message(message)

    interrupted = [
        call.args[0]
        for call in runtime.anthropic.beta.sessions.events.send.await_args_list  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
    ]
    assert interrupted == ["sesn_dead"], (
        "only the previous process's orphan may be interrupted, never this process's live turn"
    )
    assert live_markers_after_on_ready == ["9999"], (
        "on_ready's sweep must leave the live turn's marker in place"
    )


@pytest.mark.parametrize("lease_held", [False, True])
async def test_setup_hook_arms_the_orphan_barrier_before_the_gateway_connects(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    lease_held: bool,
) -> None:
    bot = _make_bot(db_session_factory)
    lease = MagicMock(spec=GatewayLease, held=lease_held)
    bot.runtime = replace(bot.runtime, gateway_lease=lease)
    bot.runtime.settings.environment.name = "test"  # pyright: ignore[reportAttributeAccessIssue]
    bot.runtime.settings.discord.command_guild_ids = (123, 456)  # pyright: ignore[reportOptionalMemberAccess, reportAttributeAccessIssue]
    read_cards = AsyncMock(return_value=[])
    monkeypatch.setattr(write_proofs, "recent_posted_cards", read_cards)
    bot.add_cog = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]  # cogs are not under test
    bot.add_dynamic_items = MagicMock()  # pyright: ignore[reportAttributeAccessIssue]
    bot.start_orphan_recovery = MagicMock()  # pyright: ignore[reportAttributeAccessIssue]

    await bot.setup_hook()

    bot.start_orphan_recovery.assert_called_once_with()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
    await bot._start_room_write_card_recovery()  # pyright: ignore[reportPrivateUsage]
    assert read_cards.await_count == int(lease_held)
    if lease_held:
        assert read_cards.await_args is not None
        assert read_cards.await_args.kwargs == {"guild_ids": ("123", "456")}


async def test_timed_out_card_startup_read_can_be_retried(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    bot = _make_bot(db_session_factory)
    bot.runtime = replace(bot.runtime, gateway_lease=MagicMock(spec=GatewayLease, held=True))
    read_cards = write_proofs.recent_posted_cards
    fail = AsyncMock(side_effect=TimeoutError)
    spawn = MagicMock()
    monkeypatch.setattr(bot, "_spawn", spawn)
    with monkeypatch.context() as first_read:
        first_read.setattr(write_proofs, "recent_posted_cards", fail)
        await bot._start_room_write_card_recovery()  # pyright: ignore[reportPrivateUsage]
    fail.assert_awaited_once()
    spawn.assert_not_called()

    # Count the retry and the subsequent skip while running the real query.
    retry = AsyncMock(wraps=read_cards)
    monkeypatch.setattr(write_proofs, "recent_posted_cards", retry)
    await bot._start_room_write_card_recovery()  # pyright: ignore[reportPrivateUsage]
    await bot._start_room_write_card_recovery()  # pyright: ignore[reportPrivateUsage]
    retry.assert_awaited_once()


async def test_a_hung_interrupt_does_not_hold_the_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every turn waits on the sweep, so an MA call that never answers must be
    cut off after the interrupt's own timeout, not the client's retry budget."""
    import asyncio

    from daimon.core import ma
    from daimon.core.constants import MA_MAX_RETRIES

    monkeypatch.setattr(ma, "ORPHAN_INTERRUPT_TIMEOUT_S", 0.05, raising=False)
    monkeypatch.setattr("daimon.core.turn.orphan_card.ORPHAN_RESULT_READ_TIMEOUT_S", 0.05)
    hung_id = await _make_orphan(db_session, ma_session_id="sesn_hung")

    calls: list[str] = []

    async def _never_answers(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        await asyncio.Event().wait()
        raise AssertionError("unreachable")  # pragma: no cover

    anthropic = AsyncAnthropic(
        api_key="test",
        max_retries=MA_MAX_RETRIES,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(_never_answers), base_url="https://api.anthropic.com"
        ),
    )
    bot = _make_bot(db_session_factory, anthropic=anthropic)
    bot.get_channel = MagicMock(return_value=_reachable_thread())  # pyright: ignore[reportAttributeAccessIssue]

    async with asyncio.timeout(5):
        await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    assert calls == ["/v1/sessions/sesn_hung", "/v1/sessions/sesn_hung/events"], (
        "both the result read and interrupt must be bounded"
    )
    assert await list_orphaned_turns(db_session, platform="discord") == []
    async with db_session_factory() as session:
        hung = await get_thread_session_by_id(session, id=hung_id)
    assert hung is not None and hung.status == "dead"


async def test_boot_card_recovery_bounds_worker_fanout(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _make_bot(db_session_factory)
    bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    active = 0
    peak_active = 0

    async def reconcile(_intent: TurnCardIntentRow, *, restarted: bool = True) -> None:
        assert restarted
        nonlocal active, peak_active
        active += 1
        peak_active = max(peak_active, active)
        await asyncio.sleep(0)
        active -= 1

    bot._reconcile_turn_card_intent = AsyncMock(side_effect=reconcile)  # pyright: ignore[reportAttributeAccessIssue]
    intents = [
        TurnCardIntentRow(
            id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            platform="discord",
            thread_id=str(index),
            turn_token=uuid.uuid4(),
            channel_id=None,
            message_id=None,
            status="prepared",
            created_at=datetime.now(UTC),
            updated_at=datetime.now(UTC),
        )
        for index in range(12)
    ]

    await bot._reconcile_boot_turn_cards(intents)  # pyright: ignore[reportPrivateUsage]

    assert bot._reconcile_turn_card_intent.await_count == len(intents), (  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
        "the bounded worker pool must eventually process every snapshotted intent"
    )
    assert peak_active == 4, "only the configured fixed worker count may reconcile concurrently"


async def test_definite_recovery_failure_reaches_age_out(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bot = _make_bot(db_session_factory)
    bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    thread = MagicMock(spec=discord.Thread)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    intent = TurnCardIntentRow(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        platform="discord",
        thread_id="456",
        turn_token=uuid.uuid4(),
        channel_id=None,
        message_id=None,
        status="prepared",
        created_at=datetime.now(UTC) - timedelta(days=2),
        updated_at=datetime.now(UTC),
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.bot.reconcile_turn_card_intent",
        AsyncMock(
            side_effect=UnrecoverableTurnCardError("own webhook no longer exists", {123, 124})
        ),
    )
    expire = AsyncMock(return_value=True)
    monkeypatch.setattr("daimon.adapters.discord.bot.expire_unrecoverable_turn_card", expire)

    await bot._reconcile_turn_card_intent(intent)  # pyright: ignore[reportPrivateUsage]

    expire.assert_awaited_once()
    assert expire.await_args.kwargs["candidate_message_ids"] == {123, 124}
    assert expire.await_args.kwargs["thread"] is thread


async def test_single_transient_recovery_failure_and_cancellation_do_not_age_out(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bot = _make_bot(db_session_factory)
    bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    thread = MagicMock(spec=discord.Thread)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    intent = TurnCardIntentRow(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        platform="discord",
        thread_id="456",
        turn_token=uuid.uuid4(),
        channel_id=None,
        message_id="123",
        status="posted",
        created_at=datetime.now(UTC) - timedelta(days=2),
        updated_at=datetime.now(UTC),
    )
    reconcile = AsyncMock(side_effect=discord.HTTPException(MagicMock(status=503), "temporary"))
    monkeypatch.setattr("daimon.adapters.discord.bot.reconcile_turn_card_intent", reconcile)
    expire = AsyncMock()
    monkeypatch.setattr("daimon.adapters.discord.bot.expire_unrecoverable_turn_card", expire)
    sleep = AsyncMock()

    await bot._reconcile_turn_card_intent(intent, sleep=sleep)  # pyright: ignore[reportPrivateUsage]
    assert reconcile.await_count == 3
    expire.assert_not_awaited()

    reconcile.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await bot._reconcile_turn_card_intent(intent, sleep=sleep)  # pyright: ignore[reportPrivateUsage]
    expire.assert_not_awaited()


async def test_periodic_recovery_revisits_aged_intents(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    old = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=uuid.uuid4(),
    )
    await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="457",
        turn_token=uuid.uuid4(),
    )
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
        {"at": datetime.now(UTC) - timedelta(days=2), "id": old.id},
    )
    await db_session.commit()
    bot = _make_bot(db_session_factory)
    bot._reconcile_boot_turn_cards = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]

    await bot._sweep_aged_turn_cards()  # pyright: ignore[reportPrivateUsage]

    recovered = bot._reconcile_boot_turn_cards.await_args.args[0]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
    assert [intent.id for intent in recovered] == [old.id]
    assert bot._reconcile_boot_turn_cards.await_args.kwargs == {"restarted": False}  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]

    bot._live_turn_card_intent_ids.add(old.id)  # pyright: ignore[reportPrivateUsage]
    await bot._sweep_aged_turn_cards()  # pyright: ignore[reportPrivateUsage]
    assert bot._reconcile_boot_turn_cards.await_args.args[0] == []  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]


async def test_periodic_recovery_skips_while_boot_recovery_holds_lock(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _make_bot(db_session_factory)
    bot._reconcile_boot_turn_cards = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    async with bot._turn_card_recovery_lock:  # pyright: ignore[reportPrivateUsage]
        await bot._sweep_aged_turn_cards()  # pyright: ignore[reportPrivateUsage]
    bot._reconcile_boot_turn_cards.assert_not_awaited()  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]


async def test_periodic_recovery_skips_while_boot_task_is_pending(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _make_bot(db_session_factory)
    bot._reconcile_boot_turn_cards = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    boot_task = asyncio.create_task(asyncio.Event().wait())
    bot._boot_card_recovery_task = boot_task  # pyright: ignore[reportPrivateUsage]
    try:
        await bot._sweep_aged_turn_cards()  # pyright: ignore[reportPrivateUsage]
        bot._reconcile_boot_turn_cards.assert_not_awaited()  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
    finally:
        boot_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await boot_task


async def test_repeated_incomplete_recovery_passes_retire_an_aged_intent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=uuid.uuid4(),
    )
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
        {"at": datetime.now(UTC) - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(update={"created_at": datetime.now(UTC) - timedelta(days=2)})
    # An exhausted history budget returns without retiring. Each new bot
    # instance represents another recovery run against the same stored row.
    monkeypatch.setattr("daimon.adapters.discord.bot.reconcile_turn_card_intent", AsyncMock())
    for attempt in range(1, 4):
        bot = _make_bot(db_session_factory)
        bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        thread = MagicMock(spec=discord.Thread)
        thread.guild.me = MagicMock()
        thread.permissions_for.return_value.manage_messages = False
        bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
        await bot._reconcile_turn_card_intent(aged)  # pyright: ignore[reportPrivateUsage]
        async with db_session_factory() as session:
            rows = await list_recoverable_turn_card_intents(session, platform="discord")
        assert len(rows) == (1 if attempt < 3 else 0)


async def test_exhausted_recovery_uses_found_candidates_and_refreshed_message_id(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=uuid.uuid4(),
    )
    old_at = datetime.now(UTC) - timedelta(days=2)
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
        {"at": old_at, "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(update={"created_at": old_at})
    bot = _make_bot(db_session_factory)
    bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = MagicMock()
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    found = 0

    async def incomplete(*_args: object, **kwargs: Any) -> None:
        nonlocal found
        found += 1
        kwargs["candidate_message_ids"].add(124)
        if found == 1:
            async with db_session_factory.begin() as session:
                await record_turn_card_message(session, id=intent.id, message_id="123")

    monkeypatch.setattr("daimon.adapters.discord.bot.reconcile_turn_card_intent", incomplete)
    expire = AsyncMock(return_value=True)
    monkeypatch.setattr("daimon.adapters.discord.bot.expire_unrecoverable_turn_card", expire)
    for _ in range(3):
        await bot._reconcile_turn_card_intent(aged)  # pyright: ignore[reportPrivateUsage]
    assert found == 3
    assert expire.await_args.kwargs["candidate_message_ids"] == {124}
    assert expire.await_args.kwargs["intent"].message_id == "123"


@pytest.mark.parametrize("error", [TimeoutError(), SQLAlchemyError("temporary")])
async def test_database_or_timeout_recovery_failures_count_even_without_guild_member(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=uuid.uuid4(),
    )
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
        {"at": datetime.now(UTC) - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(update={"created_at": datetime.now(UTC) - timedelta(days=2)})
    monkeypatch.setattr(
        "daimon.adapters.discord.bot.reconcile_turn_card_intent", AsyncMock(side_effect=error)
    )
    bot = _make_bot(db_session_factory)
    bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = None
    thread.fetch_message = AsyncMock()
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    for attempt in range(3):
        await bot._reconcile_turn_card_intent(aged, sleep=AsyncMock())  # pyright: ignore[reportPrivateUsage]
        async with db_session_factory() as session:
            active = await list_recoverable_turn_card_intents(session, platform="discord")
        assert len(active) == (1 if attempt < 2 else 0)
    thread.fetch_message.assert_not_awaited()


async def test_boot_card_snapshot_excludes_intents_created_after_the_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="card-snapshot-tenant")
    old_intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="7101",
        turn_token=uuid.uuid4(),
    )
    await db_session.commit()

    bot = _make_bot(db_session_factory)
    bot._orphan_recovery_armed = True  # pyright: ignore[reportPrivateUsage]
    bot._start_turn_card_recovery = MagicMock()  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]

    await bot._retire_orphaned_turns_once()  # pyright: ignore[reportPrivateUsage]
    assert bot._boot_turn_card_intents == [old_intent], (  # pyright: ignore[reportPrivateUsage]
        "the pre-admission sweep must snapshot the existing intent"
    )

    new_intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="7102",
        turn_token=uuid.uuid4(),
    )
    await db_session.commit()

    monkeypatch.setattr(
        "daimon.adapters.discord.bot.list_tenants_by_platform",
        AsyncMock(return_value=[]),
    )
    bot.tree.sync = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    await bot.on_ready()
    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]

    assert new_intent.id != old_intent.id, "the post-snapshot intent is a distinct new turn"
    assert bot._boot_turn_card_intents == [old_intent], (  # pyright: ignore[reportPrivateUsage]
        "on_ready and repeated sweeps must not absorb new-process intents into boot recovery"
    )


async def test_two_workers_close_an_orphan_card_once(
    db_session: AsyncSession,
    db_nullpool_engine: AsyncEngine,
) -> None:
    db_session_factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    await _make_orphan(db_session)
    thread = _reachable_thread()
    first = _make_bot(db_session_factory)
    second = _make_bot(db_session_factory)
    first.get_channel = MagicMock(return_value=thread)
    second.get_channel = MagicMock(return_value=thread)
    await asyncio.gather(first._retire_orphaned_turns(), second._retire_orphaned_turns())
    thread.fetch_message.return_value.edit.assert_awaited_once()
    thread.send.assert_not_called()
    assert await list_orphaned_turns(db_session, platform="discord") == []


@pytest.mark.parametrize(
    ("case", "card"),
    [
        ("ordinary", False),
        ("ordinary", True),
        ("other-thread", True),
        ("other-tenant", False),
        ("own", False),
        ("retired", True),
        ("other-account", False),
        ("unreadable", True),
        ("retired-without-mount", True),
    ],
)
async def test_restart_delivers_a_completed_current_turn_in_the_existing_card(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    receiver_snapshot: dict[str, Any],
    case: str,
    card: bool,
) -> None:
    """An answer comes back unless a session of its thread had a signed receiver."""
    from daimon.testing.turn_router import turn_events
    from mux.testing.drivers.anthropic.ma import MARouter, list_response

    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    account_id = uuid.uuid4()
    signed = SessionSnapshot.model_validate(receiver_snapshot)
    if case not in ("ordinary", "own"):
        elsewhere = await make_tenant(db_session) if case == "other-tenant" else tenant
        earlier_config = signed
        if case == "retired-without-mount":
            earlier_config = signed.model_copy(
                update={"door_mount": None, "has_declared_receiver": True}
            )
        earlier = await new_thread_session(
            db_session,
            tenant_id=elsewhere.id,
            account_id=uuid.uuid4() if case == "other-account" else account_id,
            thread_id="556" if case == "other-thread" else "555",
            ma_session_id="sesn_earlier",
            effective_config=earlier_config,
            created_at=now - timedelta(seconds=3),
        )
        if case in ("retired", "retired-without-mount"):
            await mark_retired(db_session, id=earlier.id)
    if case == "unreadable":
        await db_session.execute(
            text(
                "UPDATE thread_sessions SET effective_config = "
                "jsonb_set(effective_config, '{schema_version}', '2')"
            )
        )
    current = await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        account_id=account_id,
        thread_id="555",
        ma_session_id="sesn_completed",
        # An ordinary session's stored JSON may spell out that it has no receiver.
        effective_config=signed
        if case == "own"
        else signed.model_copy(update={"door_mount": None}),
        created_at=now - timedelta(seconds=1),
    )
    if case != "own":
        await db_session.execute(
            text(
                "UPDATE thread_sessions SET effective_config = "
                "effective_config || '{\"door_mount\": null}' WHERE id = :id"
            ),
            {"id": current.id},
        )
    await mark_turn_active(db_session, id=current.id, active_turn_message_id="777", now=now)
    await db_session.commit()

    router = MARouter()
    router.add_session(ma_session(id="sesn_completed", status="idle"))
    events = [
        {
            "id": "evt_user",
            "type": "user.message",
            "processed_at": now.isoformat(),
            "content": [{"type": "text", "text": "question"}],
        }
    ]
    ordinary = case in ("ordinary", "other-thread", "other-tenant")
    answer = "Recovered current answer" if ordinary else "private answer " * 2000
    events.extend(turn_events(agent_text=answer, now=now))
    router.add("GET", r"/v1/sessions/sesn_completed/events", lambda _r, _m: list_response(events))
    reads: list[str] = []
    interrupts = _InterruptRecorder()

    def provider(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return interrupts(request)
        reads.append(request.url.path)
        return router.dispatch(request)

    async with build_fake_anthropic(provider) as anthropic:
        bot = _make_bot(db_session_factory, anthropic=anthropic)
        thread = _reachable_thread(card=card)
        bot.get_channel = MagicMock(return_value=thread)
        await bot._retire_orphaned_turns()
    thread.send.assert_not_called()
    assert await list_orphaned_turns(db_session, platform="discord") == []
    message = thread.fetch_message.return_value
    message.edit.assert_awaited_once()
    kwargs = message.edit.await_args.kwargs
    if not ordinary:
        assert reads == []
        assert kwargs["content"] is None and kwargs["embeds"] == []
        assert not kwargs.get("attachments")
        words = "\n".join(component_text(kwargs["view"].to_components()))
        assert "Daimon restarted before this request finished." in words
        assert "private answer" not in words
        assert interrupts.sent == [("sesn_completed", "user.interrupt")]
        return
    assert interrupts.sent == []
    if card:
        assert kwargs["content"] is None and kwargs["embeds"] == []
        assert component_text(kwargs["view"].to_components()) == ["Recovered current answer"]
    else:
        assert kwargs["content"] == "Recovered current answer"
        assert kwargs["embeds"] == [] and kwargs["view"] is None


async def test_recovery_leaves_another_workers_live_turn_and_card_alone(
    db_session: AsyncSession,
    db_nullpool_engine: AsyncEngine,
) -> None:
    db_session_factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    mapping_id = await _make_orphan(db_session)
    owner_key = randbits(30)
    owner_factory = _make_bot(db_session_factory).runtime.sessionmaker
    async with owner_factory() as owner:
        await owner.execute(text("SELECT pg_advisory_lock(:key)"), {"key": owner_key})
        try:
            await mark_turn_active(
                db_session,
                id=mapping_id,
                active_turn_message_id="777",
                owner_key=owner_key,
                now=datetime.now(UTC),
            )
            await create_turn_card_intent(
                db_session,
                tenant_id=(await list_orphaned_turns(db_session, platform="discord"))[0].tenant_id,
                platform="discord",
                thread_id="555",
                turn_token=uuid.uuid4(),
                owner_key=owner_key,
            )
            await db_session.commit()
            bot = _make_bot(db_session_factory)
            thread = _reachable_thread()
            bot.get_channel = MagicMock(return_value=thread)
            await bot._retire_orphaned_turns()
            thread.fetch_message.assert_not_awaited()
            assert len(await list_orphaned_turns(db_session, platform="discord")) == 1
            assert bot._boot_turn_card_intents == []
        finally:
            await owner.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": owner_key})


@pytest.mark.parametrize("age_s", [0.1, 600])
async def test_completed_previous_turn_is_not_delivered_for_an_unsent_orphan(
    age_s: float,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.testing.turn_router import turn_events
    from mux.testing.drivers.anthropic.ma import MARouter, list_response

    await _make_orphan(db_session, ma_session_id="sesn_old_answer")
    router = MARouter()
    router.add_session(ma_session(id="sesn_old_answer", status="idle"))
    marker = (await list_orphaned_turns(db_session, platform="discord"))[0].active_turn_started_at
    assert marker is not None
    old = marker - timedelta(seconds=age_s)
    events = [
        {
            "id": "evt_old_user",
            "type": "user.message",
            "processed_at": old.isoformat(),
            "content": [{"type": "text", "text": "old question"}],
        }
    ]
    events.extend(turn_events(agent_text="Old answer", now=old))
    router.add("GET", r"/v1/sessions/sesn_old_answer/events", lambda _r, _m: list_response(events))
    bot = _make_bot(db_session_factory, anthropic=build_fake_anthropic(router.dispatch))
    thread = _reachable_thread()
    bot.get_channel = MagicMock(return_value=thread)
    await bot._retire_orphaned_turns()
    kwargs = thread.fetch_message.return_value.edit.await_args.kwargs
    assert kwargs["content"] is None and kwargs["embeds"] == []
    assert "restart" in "\n".join(component_text(kwargs["view"].to_components()))


@pytest.mark.parametrize("plain_answer", [False, True])
@pytest.mark.parametrize("session", ["idle", "running", "unreadable"])
async def test_orphan_sweep_leaves_an_ended_card_and_stops_the_session_behind_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    plain_answer: bool,
    session: Literal["idle", "running", "unreadable"],
) -> None:
    """The card shows an answer, or a failure notice whose session still runs."""
    from mux.testing.drivers.anthropic.ma import MARouter, list_response

    row_id = await _make_orphan(db_session, ma_session_id="sesn_ended")
    router = MARouter()
    if session != "unreadable":
        router.add_session(ma_session(id="sesn_ended", status=session))
        router.add("GET", r"/v1/sessions/sesn_ended/events", lambda _r, _m: list_response([]))
    interrupts = _InterruptRecorder()

    def provider(request: httpx.Request) -> httpx.Response:
        return interrupts(request) if request.method == "POST" else router.dispatch(request)

    async with build_fake_anthropic(provider) as anthropic:
        bot = _make_bot(db_session_factory, anthropic=anthropic)
        thread = _reachable_thread()
        message = thread.fetch_message.return_value
        message.embeds = (
            [] if plain_answer else [discord.Embed(description="Already delivered", color=0x57F287)]
        )
        message.content = "Formatted final answer"
        message.components = ["feedback buttons"]
        bot.get_channel = MagicMock(return_value=thread)
        await bot._retire_orphaned_turns()

    message.edit.assert_not_awaited()
    assert message.content == "Formatted final answer"
    assert message.components == ["feedback buttons"]
    assert interrupts.sent == ([("sesn_ended", "user.interrupt")] if session == "running" else [])
    assert await list_orphaned_turns(db_session, platform="discord") == []
    async with db_session_factory() as check:
        row = await get_thread_session_by_id(check, id=row_id)
    assert row is not None and row.status == "live", "the next message continues the conversation"


@pytest.mark.parametrize("failure", ["timeout", "server_error"])
async def test_transient_orphan_edit_failure_keeps_marker_for_periodic_retry(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    failure: str,
) -> None:
    await _make_orphan(db_session)
    recorder = _InterruptRecorder()
    bot = _make_bot(db_session_factory, anthropic=build_fake_anthropic(recorder))
    thread = _reachable_thread()
    message = thread.fetch_message.return_value
    message.edit.side_effect = (
        TimeoutError()
        if failure == "timeout"
        else discord.HTTPException(MagicMock(status=503, reason="Unavailable"), "Unavailable")
    )
    bot.get_channel = MagicMock(return_value=thread)
    await bot._retire_orphaned_turns()
    assert len(await list_orphaned_turns(db_session, platform="discord")) == 1
    assert recorder.sent == []
    message.edit.side_effect = None
    await bot._retire_orphaned_turns(retry=True)
    await bot._retire_orphaned_turns(retry=True)
    assert message.edit.await_count == 2
    assert await list_orphaned_turns(db_session, platform="discord") == []
    assert recorder.sent == [("sesn_test", "user.interrupt")]
