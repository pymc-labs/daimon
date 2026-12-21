"""Behavioral tests for DaimonBot graceful shutdown drain (Plan 55-03).

Tests cover:
- on_message rejects new mentions while draining (drain gate)
- _drain_and_close awaits in-flight turns and then calls close()
- _drain_and_close sets draining=True then calls close() exactly once
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch

import discord
import pytest
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord import signed_gateway as gateway_module
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.signed_events import GatewayState
from daimon.adapters.discord.signed_gateway import SignedGateway
from daimon.adapters.discord.signed_worker import WorkerConfig
from daimon.adapters.discord.tool_confirmation import discord_confirmation_hook
from daimon.core.config import McpSettings
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.discord_gateway_lease import GatewayLease
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.running import RunningTurns
from daimon.testing.turn_fakes import deps_for
from sqlalchemy.ext.asyncio import async_sessionmaker

from .harness import make_bot


@pytest.fixture
def drain_poll(monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()
    clock = SimpleNamespace(entered=entered, release=release, now=0.0)

    async def sleep(delay):
        assert delay == 0.5, "only the ordinary drain poll uses this scheduler"
        entered.set()
        await release.wait()

    loop = SimpleNamespace(time=lambda: clock.now)
    monkeypatch.setattr(
        bot_module,
        "asyncio",
        SimpleNamespace(**(vars(asyncio) | {"get_running_loop": lambda: loop, "sleep": sleep})),
    )
    return clock


def _make_runtime() -> DiscordRuntime:
    settings = MagicMock()
    settings.mcp = McpSettings()
    settings.defaults_root = MagicMock()
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = 3
    discord_settings.thread_open_notice_after_s = 3.0
    settings.discord = discord_settings
    anthropic = AsyncMock()
    return DiscordRuntime(
        settings=settings,
        anthropic=anthropic,
        sessionmaker=MagicMock(spec=async_sessionmaker),
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),  # shutdown tests never run a turn
    )


def _make_mention_message(
    *,
    guild_id: int = 123456,
    channel_id: int = 789,
) -> discord.Message:
    message = MagicMock(spec=discord.Message)
    message.content = "<@999> hello"
    message.author = MagicMock()
    message.author.bot = False
    message.author.id = 111
    message.guild = MagicMock(spec=discord.Guild)
    message.guild.id = guild_id
    message.channel = MagicMock()
    message.channel.__class__ = discord.TextChannel
    message.channel.id = channel_id
    message.channel.send = AsyncMock()
    message.add_reaction = AsyncMock()
    message.mentions = [SimpleNamespace(id=999)]
    return message


@pytest.mark.asyncio
async def test_on_message_rejects_when_draining() -> None:
    """on_message returns early without starting a turn when bot.draining is True.

    The drain gate must prevent new mentions from being admitted to _processing
    and must not invoke _handle_mention.
    """
    bot = make_bot(_make_runtime())
    bot.draining = True
    message = _make_mention_message()

    with patch.object(bot, "_handle_mention", new_callable=AsyncMock) as mock_handle:
        await bot.on_message(message)

    assert len(bot._processing) == 0, "no thread should be added to _processing when draining"  # pyright: ignore[reportPrivateUsage]
    mock_handle.assert_not_called(), "draining bot must not invoke _handle_mention"  # pyright: ignore[reportUnusedExpression]


@pytest.mark.asyncio
async def test_drain_sets_flag_then_closes() -> None:
    """_drain_and_close sets draining=True before awaiting and calls close() exactly once."""
    bot = make_bot(_make_runtime())
    bot.close = AsyncMock()  # type: ignore[method-assign]

    assert bot.draining is False, "draining must start False"
    await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]

    assert bot.draining is True, "_drain_and_close must set draining=True"
    bot.close.assert_called_once(), "close() must be called exactly once"  # pyright: ignore[reportUnusedExpression]


@pytest.mark.asyncio
async def test_drain_tells_the_cogs_to_answer_what_they_hold() -> None:
    """Held direct messages are answered inside the grace window, not dropped."""
    bot = make_bot(_make_runtime())
    bot.close = AsyncMock()  # type: ignore[method-assign]
    bot.dispatch = MagicMock()  # type: ignore[method-assign]
    await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
    assert call("drain") in bot.dispatch.call_args_list, "the DM cog's on_drain must fire"


async def test_drain_entry_retires_a_live_production_producer(monkeypatch) -> None:
    runtime = _make_runtime()
    observer = SignedGateway(WorkerConfig("", (), False, runtime.owner_key))
    stops = []

    class Worker:
        started = failed = exited = False

        def __init__(self, _config, inbox, *, runner):
            self.inbox = inbox

        def start(self):
            self.started = self.inbox.started = True

        def stop(self):
            stops.append("stop")
            self.inbox.stop()

    monkeypatch.setattr(gateway_module, "SignedWorker", Worker)
    bot = make_bot(replace(runtime, signed_observer=observer))
    bot.close = AsyncMock()  # type: ignore[method-assign]
    observer.ownership_restored()
    connected = GatewayState(frozenset({123456}), True, "999", True, True, True, 1)
    observer.start(state=lambda: connected)
    inbox = observer._inbox
    assert inbox is not None and inbox.started and observer.gateway_state.connected
    at_drain = []

    def dispatch(name, *args):
        if name == "drain":
            issued = observer.issued
            observer.frame('{"op":11}')
            at_drain.append(
                (
                    observer._retired(),
                    observer.gateway_state.connected,
                    observer.issued == issued + 1 and observer.lost_through == 0,
                    inbox.stopped,
                    bot.close.await_count,
                )
            )

    bot.dispatch = MagicMock(side_effect=dispatch)  # type: ignore[method-assign]
    try:
        await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
        assert at_drain == [(True, False, True, False, 0)], (
            "drain entry retires and disconnects while the live inbox still accepts receipt"
        )
        assert not observer.stopped and stops == [], "drain alone never requests final stop"
    finally:
        observer.stop()


async def test_drain_before_binding_permanently_retires(monkeypatch):
    from daimon.adapters.discord.__main__ import start_when_leased

    runtime = _make_runtime()
    handle = SignedGateway(WorkerConfig("", (), False, runtime.owner_key))
    lease = MagicMock(spec=GatewayLease)
    lease.held = False

    async def acquire(_lost):
        lease.held = True
        return 0

    lease.acquire = acquire
    bot = make_bot(replace(runtime, signed_observer=handle, gateway_lease=lease))
    monkeypatch.setattr(bot, "close", AsyncMock())
    connect = AsyncMock()
    monkeypatch.setattr(bot, "start", connect)
    monkeypatch.setattr(bot, "is_closed", lambda: False)
    sampled = []
    launches = []

    def worker(*args, **kwargs):
        launches.append("constructed")
        raise RuntimeError("unexpected worker")

    monkeypatch.setattr(gateway_module, "SignedWorker", worker)

    def state():
        sampled.append("sampled")
        return GatewayState(frozenset(), False, None, False, True, False, 0)

    monkeypatch.setattr(bot, "_signed_state", state)
    try:
        await bot._drain_and_close()
        await start_when_leased(bot, "example", stop=asyncio.Event(), started=asyncio.Event())
        connect.assert_awaited_once_with("example")
        assert handle._retired(), "direct drain closes the installation before binding"
        assert sampled == [] and handle._inbox is None, "later startup cannot sample or bind"
        assert handle._timer is None and launches == [], "no service was launched"
    finally:
        handle.stop()


@pytest.mark.parametrize("phase", ["running", "standby", "acquisition_race"])
async def test_signal_retires_before_scheduling_drain(monkeypatch, phase):
    from daimon.adapters.discord import __main__ as entry

    events = []
    callbacks = {}
    acquisition, connected, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    runtime = _make_runtime()
    runtime.sessionmaker.kw = {"bind": MagicMock()}
    observer = SignedGateway(WorkerConfig("", (), False, runtime.owner_key))
    lease = MagicMock(spec=GatewayLease)
    lease.held = False

    class Worker:
        started = failed = exited = False

        def __init__(self, _config, inbox, *, runner):
            self.inbox = inbox

        def start(self):
            self.started = self.inbox.started = True
            events.append("launch")

        def stop(self):
            events.append("stop")
            self.inbox.stop()

    class Bot(DaimonBot):
        async def start(self, _token):
            connected.set()
            await closed.wait()

        async def close(self):
            closed.set()

        def is_closed(self):
            return closed.is_set()

        async def _drain_and_close(self):
            events.append("drain entry")
            await super()._drain_and_close()

    async def acquire(_lost):
        acquisition.set()
        if phase == "standby":
            await asyncio.Event().wait()
        lease.held = True
        if phase == "acquisition_race":
            callbacks[signal.SIGTERM]()
        return 0

    async def release():
        events.append("release")
        lease.held = False

    lease.acquire = acquire
    lease.release = release
    runtime = replace(runtime, signed_observer=observer, gateway_lease=lease)

    @contextlib.asynccontextmanager
    async def installed(_settings):
        yield runtime

    @contextlib.asynccontextmanager
    async def health(*args):
        yield

    def create_task(coro, **kwargs):
        if coro.__name__ == "_drain_and_close":
            assert (
                observer._retired()
                and observer._inbox.started
                and not observer.stopped
                and not observer._inbox.stopped
                and "stop" not in events
            ), "signal retirement precedes task creation while receipt stays live"
            events.append("schedule drain")
        return asyncio.create_task(coro, **kwargs)

    monkeypatch.setattr(gateway_module, "SignedWorker", Worker)
    monkeypatch.setattr(entry, "DaimonBot", Bot)
    monkeypatch.setattr(
        entry, "asyncio", SimpleNamespace(**(vars(asyncio) | {"create_task": create_task}))
    )
    monkeypatch.setattr(entry, "load_settings", lambda: runtime.settings)
    monkeypatch.setattr(entry, "build_runtime", installed)
    monkeypatch.setattr(entry, "runtime_health", health)
    monkeypatch.setattr(entry, "configure_logging", MagicMock())
    monkeypatch.setattr(entry, "init_sentry", MagicMock())
    monkeypatch.setattr(entry, "mark_shutting_down", MagicMock())
    monkeypatch.setattr(
        entry,
        "start_liveness_responder",
        AsyncMock(return_value=MagicMock(wait_closed=AsyncMock())),
    )
    monkeypatch.setattr(entry, "start_confirm_click_server", AsyncMock(return_value=None))
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", callbacks.__setitem__)
    main = asyncio.create_task(entry.main())
    try:
        await asyncio.wait_for(acquisition.wait(), 5)
        if phase == "running":
            await asyncio.wait_for(connected.wait(), 5)
            callbacks[signal.SIGTERM]()
            assert events == ["launch", "schedule drain"], "no drain instruction has run"
            assert observer._inbox is not None and not observer._inbox.stopped
        if phase == "standby":
            callbacks[signal.SIGTERM]()
            assert not connected.is_set()
        await asyncio.wait_for(main, 5)
        if phase == "running":
            assert events == ["launch", "schedule drain", "drain entry", "release", "stop"]
        else:
            assert observer._retired() and observer.stopped and not connected.is_set()
            assert observer._inbox is None and observer._timer is None
            assert events == (["release"] if phase == "acquisition_race" else [])
    finally:
        closed.set()
        if not main.done():
            main.cancel()
            await asyncio.gather(main, return_exceptions=True)
        observer.stop()


@pytest.mark.asyncio
async def test_drain_awaits_inflight_then_closes(drain_poll) -> None:
    """_drain_and_close polls _processing until empty, then calls close().

    When a thread id is in _processing it stays there until a background coroutine
    removes it (simulating the in-flight turn completing). The drain must wait
    for the set to empty (within a short test grace window), then call close().
    """
    bot = make_bot(_make_runtime())
    bot.close = AsyncMock()  # type: ignore[method-assign]

    thread_id = 789
    bot._processing.add(thread_id)  # pyright: ignore[reportPrivateUsage]

    task = asyncio.create_task(bot._drain_and_close())
    try:
        await asyncio.wait_for(drain_poll.entered.wait(), 5)
        bot.close.assert_not_called()
    finally:
        bot._processing.discard(thread_id)  # pyright: ignore[reportPrivateUsage]
        drain_poll.release.set()
    await asyncio.wait_for(task, 5)

    assert bot.draining is True, "_drain_and_close must set draining=True"
    assert len(bot._processing) == 0, "drain should wait until _processing is empty"  # pyright: ignore[reportPrivateUsage]
    bot.close.assert_called_once(), "close() must be called after drain completes"  # pyright: ignore[reportUnusedExpression]


@pytest.mark.asyncio
async def test_drain_proceeds_to_close_on_grace_window_expiry(drain_poll) -> None:
    """_drain_and_close calls close() even when _processing is still non-empty after the grace window.

    A cut turn is acceptable (retryable); the process must not hang past the grace window.
    """
    bot = make_bot(_make_runtime())
    bot.close = AsyncMock()  # type: ignore[method-assign]

    thread_id = 789
    bot._processing.add(  # pyright: ignore[reportPrivateUsage]
        thread_id
    )  # never removed — simulates a hung turn  # pyright: ignore[reportPrivateUsage]

    task = asyncio.create_task(bot._drain_and_close())
    try:
        await asyncio.wait_for(drain_poll.entered.wait(), 5)
        assert not task.done(), "the grace has not elapsed"
    finally:
        drain_poll.now = bot_module._DRAIN_GRACE_S
        drain_poll.release.set()
    await asyncio.wait_for(task, 5)

    assert bot.draining is True, "_drain_and_close must set draining=True"
    bot.close.assert_called_once(), "close() must be called even if drain timed out"  # pyright: ignore[reportUnusedExpression]


async def test_drain_waits_for_budget_notices_before_closing() -> None:
    """close() shuts the HTTP session a pending budget notice still needs for its DMs."""
    bot = make_bot(_make_runtime())
    order: list[str] = []

    async def closing() -> None:
        order.append("close")

    async def draining() -> None:
        order.append("notices")

    bot.close = closing  # type: ignore[method-assign]
    with patch("daimon.adapters.discord.bot.drain_budget_notices", draining):
        await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]

    assert order == ["notices", "close"], "pending notices finish while the client is open"


async def test_drain_retires_live_confirmation_before_client_close(drain_poll) -> None:
    bot = make_bot(_make_runtime())
    edit_started = asyncio.Event()
    finish_edit = asyncio.Event()
    sent = asyncio.Event()
    closed = False
    message = MagicMock()

    async def edit_card(**_kwargs: object) -> None:
        assert not closed
        edit_started.set()
        await finish_edit.wait()
        assert not closed

    message.edit = AsyncMock(side_effect=edit_card)

    async def send_card(*args, **kwargs):
        sent.set()
        return message

    channel = MagicMock(send=AsyncMock(side_effect=send_card))
    prompt = prompt_for_tool_call(
        ToolCall(tool_use_id="tu_1", server_name="linear", tool_name="create_issue", input={}),
        requester_platform_user_id="111",
        now=datetime.now(UTC),
    )

    async def turn() -> None:
        bot._processing.add(789)  # pyright: ignore[reportPrivateUsage]
        bot._track_processing_task(789)  # pyright: ignore[reportPrivateUsage]
        try:
            await discord_confirmation_hook(channel)(prompt)
        finally:
            bot._release_thread(789)  # pyright: ignore[reportPrivateUsage]

    async def close() -> None:
        nonlocal closed
        assert edit_started.is_set()
        assert finish_edit.is_set()
        assert message.edit.await_count == 1
        closed = True

    bot.close = close  # type: ignore[method-assign]
    turn_task = asyncio.create_task(turn())
    try:
        await asyncio.wait_for(sent.wait(), 5)
        drain = asyncio.create_task(bot._drain_and_close())  # pyright: ignore[reportPrivateUsage]
        await asyncio.wait_for(drain_poll.entered.wait(), 5)
        drain_poll.now = bot_module._DRAIN_GRACE_S
        drain_poll.release.set()
        await asyncio.wait_for(edit_started.wait(), 5)
        assert not closed
    finally:
        finish_edit.set()
        drain_poll.now = bot_module._DRAIN_GRACE_S
        drain_poll.release.set()
    await asyncio.wait_for(drain, 5)
    await asyncio.wait_for(asyncio.gather(turn_task, return_exceptions=True), 5)
    assert closed


def _bot_with_running_turns() -> tuple[DaimonBot, RunningTurns, AsyncMock]:
    runtime = _make_runtime()
    running = RunningTurns()
    runtime = replace(runtime, turn_deps=replace(runtime.turn_deps, running_turns=running))
    bot = make_bot(runtime)
    close = AsyncMock()
    bot.close = close  # type: ignore[method-assign]
    return bot, running, close


async def test_drain_waits_for_a_turn_that_claims_no_thread(drain_poll) -> None:
    """A turn started outside the mention path (a wizard submit, a DM) holds no
    `_processing` claim; the drain must still count it and wait for it (#16)."""
    bot, running, close = _bot_with_running_turns()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def turn() -> None:
        with running.track():
            entered.set()
            await release.wait()

    turn_task = asyncio.create_task(turn())
    await asyncio.wait_for(entered.wait(), 5)
    assert not bot._processing  # pyright: ignore[reportPrivateUsage]
    assert bot.turn_queue.in_flight() == 0

    with patch("daimon.adapters.discord.bot.log") as log:
        drain = asyncio.create_task(bot._drain_and_close())  # pyright: ignore[reportPrivateUsage]
        try:
            await asyncio.wait_for(drain_poll.entered.wait(), 5)
            assert not drain.done(), "the drain must wait for the running turn"
            close.assert_not_called()
        finally:
            release.set()
            try:
                await asyncio.wait_for(turn_task, 5)
            finally:
                drain_poll.now = bot_module._DRAIN_GRACE_S
                drain_poll.release.set()
        await asyncio.wait_for(drain, timeout=3.0)

    draining = next(c for c in log.info.call_args_list if c.args == ("discord.draining",))
    assert draining.kwargs["running_turns"] == 1
    assert draining.kwargs["inflight_threads"] == 0
    assert turn_task.done() and not turn_task.cancelled(), "the turn finished on its own"
    close.assert_called_once()


async def test_drain_cancels_a_registered_turn_left_after_the_grace_window(drain_poll) -> None:
    bot, running, close = _bot_with_running_turns()
    entered = asyncio.Event()
    cleaned_up = asyncio.Event()

    async def turn() -> None:
        with running.track():
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned_up.set()

    turn_task = asyncio.create_task(turn())
    await asyncio.wait_for(entered.wait(), 5)
    drain = asyncio.create_task(bot._drain_and_close())
    try:
        await asyncio.wait_for(drain_poll.entered.wait(), 5)
    finally:
        drain_poll.now = bot_module._DRAIN_GRACE_S
        drain_poll.release.set()
    await asyncio.wait_for(drain, 5)

    assert turn_task.cancelled(), "a turn still running after the grace is cancelled"
    assert cleaned_up.is_set(), "its cleanup ran before the client closed"
    assert running.count() == 0
    close.assert_called_once()


@pytest.mark.parametrize("by_drain", [True, False], ids=["drain", "other-cancel"])
async def test_only_the_drains_cancel_keeps_a_turns_marker_for_recovery(
    by_drain: bool, drain_poll
) -> None:
    """A turn's cleanup keeps its thread marker only while unwinding from the
    drain's cancel; any other end of a turn clears it as before."""
    bot, running, _close = _bot_with_running_turns()
    entered = asyncio.Event()
    seen: list[bool] = []

    async def turn() -> None:
        with running.track():
            try:
                entered.set()
                await asyncio.Event().wait()
            finally:
                seen.append(running.is_drain_cancel())

    task = asyncio.create_task(turn())
    await asyncio.wait_for(entered.wait(), 5)
    assert not running.is_drain_cancel()
    if by_drain:
        drain = asyncio.create_task(bot._drain_and_close())
        try:
            await asyncio.wait_for(drain_poll.entered.wait(), 5)
        finally:
            drain_poll.now = bot_module._DRAIN_GRACE_S
            drain_poll.release.set()
        await asyncio.wait_for(drain, 5)
    else:
        task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert seen == [by_drain]
