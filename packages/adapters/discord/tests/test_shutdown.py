"""Behavioral tests for DaimonBot graceful shutdown drain (Plan 55-03).

Tests cover:
- on_message rejects new mentions while draining (drain gate)
- _drain_and_close awaits in-flight turns and then calls close()
- _drain_and_close sets draining=True then calls close() exactly once
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from itertools import count
from pathlib import Path
from secrets import randbits
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call, patch

import discord
import pytest
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.tool_confirmation import discord_confirmation_hook
from daimon.core.config import McpSettings
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.errors import DefaultsError
from daimon.core.logging_setup import is_shutting_down
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.process_owner import HardExit
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.discord_gateway_lease import GatewayLease
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.running import RunningTurns
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.silent_engines import ends_without_its_engines
from daimon.testing.turn_fakes import deps_for
from discord.ext import commands
from sqlalchemy import Engine, text
from sqlalchemy import event as sa_event
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker

from .harness import make_bot
from .test_room_write_approval import RunningCard, _buttons, _text
from .test_room_write_approval import card_case as card_case


@pytest.fixture
def drain_poll(monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()
    clock = SimpleNamespace(entered=entered, release=release, now=0.0)

    async def sleep(delay):
        if delay == 0:  # the drain listeners get to start
            return await asyncio.sleep(0)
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


@pytest.fixture
async def process_environment(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> AsyncIterator[int]:
    """What a real `main()` reads from outside: its environment, and a database whose every
    new connection is on this worker's schema. Yields the gateway lock key it will use."""
    for name, value in {
        "DATABASE__URL": db_nullpool_engine.url.render_as_string(hide_password=False),
        "ANTHROPIC__API_KEY": "offline-test-key",
        "ANTHROPIC__BASE_URL": "http://127.0.0.1:9",
        "CRYPTO__ALLOW_PLAINTEXT": "true",
        "DISCORD__BOT_TOKEN": "offline-test-token",
        "DISCORD__HEALTH_PORT": "0",
        "OBSERVABILITY__HEALTH_INTERVAL_S": "0",
        "DEFAULTS_ROOT": str(Path("defaults").resolve()),
    }.items():
        monkeypatch.setenv(f"DAIMON_{name}", value)
    monkeypatch.chdir(tmp_path)  # no `.env` of the checkout is read
    # Advisory locks are database-wide: other test workers must not hold this one.
    lock_key = randbits(30)
    defaults = GatewayLease.__init__.__kwdefaults__
    assert defaults is not None
    monkeypatch.setitem(defaults, "lock_key", lock_key)

    def on_schema(_dialect: Any, _record: Any, _args: Any, params: dict[str, Any]) -> None:
        params.setdefault("server_settings", {"search_path": f"{db_schema}, public"})

    sa_event.listen(Engine, "do_connect", on_schema)
    try:
        yield lock_key
    finally:
        sa_event.remove(Engine, "do_connect", on_schema)
        for sig in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().remove_signal_handler(sig)


@pytest.mark.parametrize("phase", ["running", "standby", "acquisition_race"])
async def test_a_signal_drains_a_running_bot_and_ends_a_waiting_one(
    db_nullpool_engine: AsyncEngine,
    process_environment: int,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    """Before the gateway connection there is nothing to drain: the process just ends, giving
    back a lease it had only then taken. Only discord.py's connection is a stand-in."""
    from daimon.adapters.discord import __main__ as entry

    events: list[str] = []
    waiting, connected, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    real_close, real_commit = discord.Client.close, AsyncConnection.commit
    taken: list[AsyncConnection] = []

    async def connect(bot: DaimonBot, _token: str, *, reconnect: bool = True) -> None:
        async def on_drain() -> None:
            events.append("drain entry")

        await bot._async_setup_hook()  # as discord.py's own login does first
        bot.add_listener(on_drain, "on_drain")
        connected.set()
        await closed.wait()

    async def close(bot: DaimonBot) -> None:
        await real_close(bot)
        closed.set()

    def on_statement(conn: Any, _cursor: Any, statement: str, params: Any, *_rest: Any) -> None:
        if "pg_try_advisory_lock" in statement and process_environment in params:
            waiting.set()
        if "INSERT INTO discord_gateway_lease" in statement:
            taken.append(conn)
        if "SET released_at" in statement:
            events.append("release")

    async def commit(connection: AsyncConnection) -> None:
        await real_commit(connection)
        if phase == "acquisition_race" and taken and taken[0] is connection.sync_connection:
            taken.clear()
            # The stop arrives between taking the lease and opening the gateway.
            os.kill(os.getpid(), signal.SIGTERM)
            while not is_shutting_down():
                await asyncio.sleep(0)

    monkeypatch.setattr(discord.Client, "start", connect)
    monkeypatch.setattr(discord.Client, "close", close)
    monkeypatch.setattr(AsyncConnection, "commit", commit)
    sa_event.listen(Engine, "before_cursor_execute", on_statement)
    async with db_nullpool_engine.connect() as holder:
        if phase == "standby":
            await holder.execute(
                text("SELECT pg_advisory_lock(:key)"), {"key": process_environment}
            )
            await holder.commit()
        main = asyncio.create_task(entry.main())
        try:
            if phase == "running":
                await asyncio.wait_for(connected.wait(), 10)
                os.kill(os.getpid(), signal.SIGTERM)
            if phase == "standby":
                await asyncio.wait_for(waiting.wait(), 10)
                assert not connected.is_set()
                os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.wait_for(main, 10)
        finally:
            closed.set()
            if not main.done():
                main.cancel()
                await asyncio.gather(main, return_exceptions=True)
            sa_event.remove(Engine, "before_cursor_execute", on_statement)
    if phase == "running":
        assert events == ["drain entry", "release"]
    else:
        assert not connected.is_set(), "a stopped process never opens the gateway"
        assert events == (["release"] if phase == "acquisition_race" else [])


@pytest.mark.parametrize("switch", ["off", "on"])
@pytest.mark.parametrize("way_out", ["an error", "a signal", "two signals"])
async def test_the_message_record_is_closed_before_the_owner_key_goes_back(
    db_nullpool_engine: AsyncEngine,
    process_environment: int,
    monkeypatch: pytest.MonkeyPatch,
    way_out: str,
    switch: str,
) -> None:
    """Also with the switch off: its pass finishes what a dead process left. Most errors reach
    `main()` with the client still open, and no signal ever comes. The second signal arrives
    while the pass closes."""
    from daimon.adapters.discord import __main__ as entry

    monkeypatch.setenv("DAIMON_FEATURES__DISCORD_MESSAGE_LIFECYCLE", switch)
    bots: list[DaimonBot] = []
    at_release: list[tuple[bool, bool]] = []
    closed, real_close = asyncio.Event(), discord.Client.close

    def signalled() -> None:
        os.kill(os.getpid(), signal.SIGINT)

    async def starts(bot: DaimonBot, _token: str, *, reconnect: bool = True) -> None:
        bots.append(bot)
        bot._messages.start_pass()
        await asyncio.sleep(0)  # the loop runs from here on
        if way_out == "an error":
            raise RuntimeError("the gateway broke")
        if way_out == "two signals":
            message_pass = bot._messages.message_pass
            real = message_pass.close

            async def close_pass(*, within_s: float) -> Any:
                stop_intake, seen = bot.stop_intake, asyncio.Event()

                def second() -> None:
                    stop_intake()
                    seen.set()

                bot.stop_intake = second  # type: ignore[method-assign]
                signalled()
                await seen.wait()
                await asyncio.sleep(0)  # its drain has begun too
                return await real(within_s=within_s)

            message_pass.close = close_pass  # type: ignore[method-assign]
        signalled()
        await closed.wait()

    async def close(bot: DaimonBot) -> None:
        await real_close(bot)
        closed.set()

    def on_statement(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        if "pg_advisory_unlock" in statement and bots:
            messages = bots[0]._messages
            at_release.append((messages.message_pass.closed, not messages.loops()))

    monkeypatch.setattr(discord.Client, "start", starts)
    monkeypatch.setattr(discord.Client, "close", close)
    sa_event.listen(Engine, "before_cursor_execute", on_statement)
    try:
        ends = (
            pytest.raises(RuntimeError, match="the gateway broke")
            if way_out == "an error"
            else contextlib.nullcontext()
        )
        with ends:
            await asyncio.wait_for(entry.main(), 10)
    finally:
        sa_event.remove(Engine, "before_cursor_execute", on_statement)
    (bot,) = bots
    assert bot._messages.mode == ("writer" if switch == "on" else "reader")
    assert at_release and set(at_release) == {(True, True)}
    assert bot.runtime.turn_deps.running_turns.shutting_down and bot.draining


@pytest.mark.parametrize(
    "why", ["a signal", "a lost key", "a taken port", "no owner key", "no defaults"]
)
async def test_a_process_whose_engines_never_close_still_ends(
    process_environment: int, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, why: str
) -> None:
    """It ends by itself and for its own reason. The last resort counts from the first sign of
    the stop, also in a start that fails. After a loss the process exits before it gets here."""
    from daimon.adapters.discord import __main__ as entry

    stops: list[float] = []
    exits: list[int] = []
    closed = asyncio.Event()
    connections = count(1)
    real_close = discord.Client.close

    async def starts(bot: DaimonBot, _token: str, *, reconnect: bool = True) -> None:
        if why == "a lost key":
            bot.runtime.ownership_lost.set()
        else:
            os.kill(os.getpid(), signal.SIGTERM)
        async with hang_limit("the stop to close the gateway"):
            await closed.wait()
        assert stops == [100], "from the signal on, not from the end of the drain"

    async def close(bot: DaimonBot) -> None:
        await real_close(bot)
        closed.set()

    def no_second_connection(*_: Any) -> None:
        if next(connections) > 1:  # the first one reads the schema's version
            raise ConnectionRefusedError("no owner key")

    monkeypatch.setattr(discord.Client, "start", starts)
    monkeypatch.setattr(discord.Client, "close", close)
    hard_exit = HardExit(exits.append, later=lambda after, _: stops.append(after))
    with contextlib.ExitStack() as stack:
        ends: Any = contextlib.nullcontext()
        if why == "a taken port":
            taken = stack.enter_context(socket.create_server(("0.0.0.0", 0)))
            monkeypatch.setenv("DAIMON_DISCORD__HEALTH_PORT", str(taken.getsockname()[1]))
            ends = pytest.raises(OSError, match="address already in use")
        elif why == "no owner key":
            sa_event.listen(Engine, "do_connect", no_second_connection)
            stack.callback(sa_event.remove, Engine, "do_connect", no_second_connection)
            ends = pytest.raises(ConnectionRefusedError, match="no owner key")
        elif why == "no defaults":  # before anything is there to close
            (tmp_path / "config.yaml").write_text("no: defaults")
            monkeypatch.setenv("DAIMON_DEFAULTS_ROOT", str(tmp_path))
            ends = pytest.raises(DefaultsError)
        engines = 0 if why == "no defaults" else 2
        with ends:
            async with hang_limit("the process to end"):
                await ends_without_its_engines(
                    entry.main(hard_exit=hard_exit), engines=engines, limits=stops
                )
    assert stops == [100]
    assert exits == ([1] if why == "a lost key" else []), "a loss ends it at once, after the drain"


async def test_a_stop_that_hangs_ends_the_process(
    process_environment: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Here on a health check that never ends: closing its port waits for it without a limit."""
    from daimon.adapters.discord import __main__ as entry

    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    monkeypatch.setenv("DAIMON_DISCORD__HEALTH_PORT", str(port))
    checks: list[asyncio.StreamWriter] = []
    exits: list[int] = []

    async def breaks(_bot: DaimonBot, _token: str, *, reconnect: bool = True) -> None:
        _, check = await asyncio.open_connection("127.0.0.1", port)
        checks.append(check)
        raise RuntimeError("the gateway broke")

    async def forced() -> bool:
        return exits == [1]

    monkeypatch.setattr(discord.Client, "start", breaks)
    running = asyncio.create_task(entry.main(hard_exit=HardExit(exits.append, limit_s=0.05)))
    try:
        assert await eventually(forced), "the process would hang for ever"
        assert not running.done()
    finally:
        for check in checks:
            check.close()
        async with hang_limit("the process to end"):
            await asyncio.wait({running})
    with pytest.raises(RuntimeError, match="the gateway broke"):
        running.result()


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


async def test_drain_keeps_live_approval_edits_until_close(drain_poll, card_case) -> None:
    bot = make_bot(replace(_make_runtime(), gateway_lease=MagicMock(spec=GatewayLease, held=True)))
    card = RunningCard(card_case)
    card.cards = bot._room_write_cards
    unloading, finish = asyncio.Event(), asyncio.Event()

    class ClosingCog(commands.Cog):
        async def cog_unload(self) -> None:
            unloading.set()
            await finish.wait()

    await bot.add_cog(ClosingCog())
    bot._processing.add(789)
    try:
        async with hang_limit("Discord shutdown"), asyncio.TaskGroup() as tasks:
            running = tasks.create_task(card.run())
            await card.ack.wait()
            button = _buttons(card.transport.edits[0])[1]
            drain = tasks.create_task(bot._drain_and_close())
            await drain_poll.entered.wait()
            assert bot.draining
            assert bot._may_edit_write_cards()
            assert bot._room_write_cards._may_edit()
            click = await card.press(button)
            click.response.defer.assert_awaited_once()
            assert not (await running).allow
            assert (await card.stored()).status == "denied"
            assert _text(card.transport.edits[-1]).endswith("\n-# Asked by <@55>\n**Cancelled**")
            assert not _buttons(card.transport.edits[-1])
            bot._processing.clear()
            drain_poll.release.set()
            await unloading.wait()
            assert not bot.is_closed()  # The Discord client closes after unloading its cogs.
            assert not bot._may_edit_write_cards()
            assert not bot._room_write_cards._may_edit()
            late_click = await card.press(button)
            late_click.response.defer.assert_not_awaited()
            late_click.response.send_message.assert_not_awaited()
            finish.set()
            await drain
    finally:
        bot._processing.clear()
        drain_poll.release.set()
        finish.set()
    assert bot.is_closed()


async def test_drain_cancels_running_approval_recovery(drain_poll) -> None:
    bot = make_bot(replace(_make_runtime(), gateway_lease=MagicMock(spec=GatewayLease, held=True)))
    started = asyncio.Event()

    async def recover():
        started.set()
        await asyncio.Event().wait()

    async with hang_limit("Discord shutdown"):
        recovery = bot._spawn(recover())
        bot._room_write_recovery_task = recovery
        await started.wait()
        bot._processing.add(789)
        drain = asyncio.create_task(bot._drain_and_close())
        try:
            await drain_poll.entered.wait()
            assert recovery.cancelling()
        finally:
            bot._processing.clear()
            drain_poll.release.set()
            recovery.cancel()
            await asyncio.gather(drain, recovery, return_exceptions=True)
    assert recovery.cancelled()
    assert bot.is_closed()


async def test_draining_skips_approval_recovery(db_committing_engine, db_clean) -> None:
    bot = make_bot(
        replace(
            _make_runtime(),
            gateway_lease=MagicMock(spec=GatewayLease, held=True),
            sessionmaker=async_sessionmaker(db_committing_engine),
        )
    )
    try:
        assert bot._may_edit_write_cards()
        bot.draining = True
        await bot._start_room_write_card_recovery()
        assert not bot._room_write_recovery_started
        assert bot._room_write_recovery_task is None
    finally:
        await bot.close()


@pytest.mark.parametrize("hangs", [False, True])
@pytest.mark.parametrize("how", ["a signal", "a cancel"])
async def test_without_a_bot_token_the_process_stays_up_until_it_is_stopped(
    how: str, hangs: bool
) -> None:
    """A health check that never ends would keep it for ever: then the last resort ends it."""
    from daimon.adapters.discord.__main__ import idle

    exits: list[int] = []
    checks: list[asyncio.StreamWriter] = []
    unhandled = signal.getsignal(signal.SIGTERM)
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]

    async def check() -> asyncio.StreamReader:
        answer, asks = await asyncio.open_connection("127.0.0.1", port)
        checks.append(asks)
        return answer

    async def forced() -> bool:
        return exits == [1]

    running = asyncio.create_task(idle(HardExit(exits.append, limit_s=0.05), health_port=port))
    try:
        async with hang_limit("Discord shutdown"):
            while signal.getsignal(signal.SIGTERM) is unhandled:
                assert not running.done()
                await asyncio.sleep(0)
            assert not running.done()
            if hangs:
                await check()
                answered = await check()
                checks[1].write(b"GET /")
                assert await answered.read(), "so the one before it is connected too"
            if how == "a signal":
                signal.raise_signal(signal.SIGTERM)
            else:
                running.cancel()  # as Ctrl+C does
            if hangs:
                assert await eventually(forced) and not running.done()
                checks[0].close()
            await asyncio.wait({running})
        assert running.cancelled() is (how == "a cancel")
    finally:
        for asks in checks:
            asks.close()
        asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM)


@pytest.mark.parametrize("pause_at_send", [False, True])
async def test_named_hold_drain_wait_bound_leaves_claim_owner_to_finish(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    pause_at_send: bool,
) -> None:
    from datetime import timedelta
    from uuid import uuid4

    from cryptography.fernet import Fernet
    from daimon.adapters.discord.lead_notice import discord_named_hold_notifier
    from daimon.core.github_credentials import build_multifernet
    from daimon.core.lead_intake import IntakeConfig, IntakePolicy, LeadSource, LeadSourceKind
    from daimon.core.lead_named_hold_notices import run_named_hold_poller
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.core.stores.lead_intake import IntakeStore
    from daimon.core.stores.lead_named_holds import claim
    from daimon.testing.factories import make_tenant

    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = IntakeConfig(
        agent_id=uuid4(),
        mode="active",
        guild_id="1",
        channel_id="2",
        gmail_mailbox="owner@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("sales@example.test",),
        notifier_user_ids=("7",),
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="drain-1"
    )
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(config, source, "legal")
    entered, release = asyncio.Event(), asyncio.Event()

    async def open_dm(_guild: int, _user: int) -> Any:
        if not pause_at_send:
            entered.set()
            await release.wait()

        class Channel:
            async def send(self, **_: object) -> None:
                if not pause_at_send:
                    pytest.fail("a stopping worker must not send a card")
                entered.set()
                await release.wait()

        return Channel()

    bot = make_bot(_make_runtime())
    if not pause_at_send:
        monkeypatch.setattr(bot_module, "_DRAIN_NOTICES_S", 0.01)
    bot._named_hold_poller_task = asyncio.create_task(
        run_named_hold_poller(
            sessions,
            fernet,
            discord_named_hold_notifier(open_dm, lambda: bot.draining, {}),
            should_stop=lambda: bot.draining,
            stop_event=bot._named_hold_stop,  # pyright: ignore[reportPrivateUsage]
            interval_s=3600,
        )
    )  # pyright: ignore[reportPrivateUsage]
    async with hang_limit("named hold channel opens"):
        await entered.wait()
        if pause_at_send:
            draining = asyncio.create_task(bot._drain_and_close())
            await bot._named_hold_stop.wait()  # pyright: ignore[reportPrivateUsage]
            assert not draining.done()
            release.set()
            await draining
        else:
            await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
    assert bot._named_hold_poller_task is not None  # pyright: ignore[reportPrivateUsage]
    assert bot._named_hold_poller_task.done() is pause_at_send  # pyright: ignore[reportPrivateUsage]
    release.set()
    await bot._named_hold_poller_task  # pyright: ignore[reportPrivateUsage]
    if pause_at_send:
        async with sessions() as session:
            state = await session.scalar(
                text("SELECT deliveries->'8'->>'state' FROM lead_named_holds")
            )
            assert state == "sent"
    else:
        async with sessions() as session:
            state = await session.execute(
                text(
                    "SELECT deliveries->'8'->>'state', deliveries->'8'->>'attempts' FROM lead_named_holds"
                )
            )
            assert state.one() == ("retry", "1")
        item = await claim(
            sessions, tenant.id, store.digest_of(source), "8", datetime.now(UTC), timedelta(hours=1)
        )
        assert item is not None
        async with sessions() as session:
            state = await session.execute(
                text(
                    "SELECT deliveries->'8'->>'state', deliveries->'8'->>'attempts' FROM lead_named_holds"
                )
            )
            assert state.one() == ("sending", "2")


async def test_idle_named_hold_poller_wakes_without_spending_notice_drain_budget(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    import structlog.testing
    from cryptography.fernet import Fernet
    from daimon.adapters.discord.lead_notice import discord_named_hold_notifier
    from daimon.core.github_credentials import build_multifernet
    from daimon.core.lead_named_hold_notices import run_named_hold_poller

    class ObservedStop(asyncio.Event):
        def __init__(self) -> None:
            super().__init__()
            self.waiting = asyncio.Event()

        async def wait(self) -> bool:
            self.waiting.set()
            return await super().wait()

    bot = make_bot(_make_runtime())
    stop = ObservedStop()
    bot._named_hold_stop = stop  # pyright: ignore[reportPrivateUsage]
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    fernet = build_multifernet((Fernet.generate_key().decode(),))

    async def open_dm(_guild: int, _user: int) -> Any:
        pytest.fail("no held mail was due")

    bot._named_hold_poller_task = asyncio.create_task(
        run_named_hold_poller(
            sessions,
            fernet,
            discord_named_hold_notifier(open_dm, lambda: bot.draining, {}),
            should_stop=lambda: bot.draining,
            stop_event=stop,
            interval_s=3600,
        )
    )  # pyright: ignore[reportPrivateUsage]
    try:
        async with hang_limit("named hold poller reaches its idle wait"):
            await stop.waiting.wait()
            with structlog.testing.capture_logs() as logs:
                await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
        assert bot._named_hold_poller_task.done()  # pyright: ignore[reportPrivateUsage]
        assert not any(entry["event"] == "discord.drain_named_holds_pending" for entry in logs)
    finally:
        # A broken idle poller must not strand the test after its assertion fails.
        if not bot._named_hold_poller_task.done():  # pyright: ignore[reportPrivateUsage]
            bot._named_hold_poller_task.cancel()  # pyright: ignore[reportPrivateUsage]
            with contextlib.suppress(asyncio.CancelledError):
                await bot._named_hold_poller_task  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("connection_raises", [False, True])
async def test_shutdown_cut_hold_recovers_with_the_same_nonce(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    connection_raises: bool,
) -> None:
    import json
    from datetime import timedelta
    from uuid import uuid4

    from aiohttp import ClientConnectionError
    from cryptography.fernet import Fernet
    from daimon.adapters.discord.lead_notice import discord_named_hold_notifier
    from daimon.core.github_credentials import build_multifernet
    from daimon.core.lead_intake import IntakeConfig, IntakePolicy, LeadSource, LeadSourceKind
    from daimon.core.lead_named_hold_notices import poll_named_holds_once, run_named_hold_poller
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.core.stores.lead_intake import IntakeStore
    from daimon.core.stores.lead_named_holds import issues
    from daimon.testing.factories import make_tenant
    from discord.http import HTTPClient, Route

    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = IntakeConfig(
        agent_id=uuid4(),
        mode="active",
        guild_id="1",
        channel_id="2",
        gmail_mailbox="owner@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("sales@example.test",),
        notifier_user_ids=("7",),
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(
        config,
        LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="cut-1"),
        "legal",
    )
    now = datetime.now(UTC)
    if connection_raises:
        async with sessions() as session, session.begin():
            await session.execute(
                text("UPDATE lead_named_holds SET deliveries = CAST(:delivery AS jsonb)"),
                {
                    "delivery": json.dumps(
                        {
                            "8": {
                                "state": "retry",
                                "at": (now - timedelta(minutes=5)).isoformat(),
                                "attempts": 4,
                                "nonce": "42",
                            }
                        }
                    )
                },
            )
    gate_cleared = asyncio.Event()
    request_entered = asyncio.Event()

    class ObservedGate(asyncio.Event):
        def clear(self) -> None:
            super().clear()
            gate_cleared.set()

    class Response:
        def __init__(self, status: int, closed: asyncio.Event) -> None:
            self.status = status
            self.closed = closed
            self.reason = "rate limited" if status == 429 else "OK"
            self.headers = {"content-type": "application/json", "Via": "fake-discord"}

        async def __aenter__(self) -> Response:
            if self.status == 599:
                request_entered.set()
                await self.closed.wait()
                raise ClientConnectionError("connection closed during shutdown")
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def text(self, **kwargs: Any) -> str:
            return json.dumps({"global": True, "retry_after": 3600}) if self.status == 429 else "{}"

    class Session:
        def __init__(self, status: int) -> None:
            self.status = status
            self.nonces: list[str] = []
            self.closed = False
            self.closed_event = asyncio.Event()

        def request(self, *args: Any, **kwargs: Any) -> Response:
            self.nonces.append(json.loads(kwargs["data"])["nonce"])
            return Response(self.status, self.closed_event)

        async def close(self) -> None:
            self.closed = True
            self.closed_event.set()

    bot = make_bot(_make_runtime())
    waiting_session = Session(599 if connection_raises else 429)
    bot.http._HTTPClient__session = waiting_session  # pyright: ignore[reportPrivateUsage]
    observed_gate = ObservedGate()
    observed_gate.set()
    bot.http._global_over = observed_gate  # pyright: ignore[reportPrivateUsage]
    route = Route("POST", "/channels/{channel_id}/messages", channel_id=108)

    def notifier(client: HTTPClient, is_closed):
        class Channel:
            async def send(self, **kwargs: Any) -> None:
                await client.request(
                    route, json={"content": "A mail needs you", "nonce": kwargs["nonce"]}
                )

        async def open_dm(_guild: int, _user: int) -> Any:
            return Channel()

        return discord_named_hold_notifier(open_dm, is_closed, {})

    monkeypatch.setattr(bot_module, "_DRAIN_NOTICES_S", 0.0)
    bot._named_hold_poller_task = asyncio.create_task(  # pyright: ignore[reportPrivateUsage]
        run_named_hold_poller(
            sessions,
            fernet,
            notifier(bot.http, lambda: bot.draining),
            should_stop=lambda: bot.draining,
            stop_event=bot._named_hold_stop,  # pyright: ignore[reportPrivateUsage]
            interval_s=3600,
        )
    )
    async with hang_limit("Discord HTTP request is pending at shutdown"):
        if connection_raises:
            await request_entered.wait()
        else:
            await gate_cleared.wait()
        async with sessions() as session:
            spent = await session.scalar(
                text("SELECT deliveries->'8'->>'attempts' FROM lead_named_holds")
            )
            assert spent == ("5" if connection_raises else "1")
        await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
    assert waiting_session.closed
    # Shutdown does not wait again after close. Cancellation here represents
    # process exit, not a control signal used by the bot.
    if not bot._named_hold_poller_task.done():  # pyright: ignore[reportPrivateUsage]
        bot._named_hold_poller_task.cancel()  # pyright: ignore[reportPrivateUsage]
    async with sessions() as session:
        state = await session.execute(
            text(
                "SELECT deliveries->'8'->>'state', deliveries->'8'->>'attempts' "
                "FROM lead_named_holds"
            )
        )
        if connection_raises:
            assert state.one() in (("sending", "5"), ("refused", "5"))
        else:
            assert state.one() == ("sending", "1")
            nonce = await session.scalar(
                text("SELECT deliveries->'8'->>'nonce' FROM lead_named_holds")
            )
            assert nonce == waiting_session.nonces[0]
    recovered_client = HTTPClient(asyncio.get_running_loop())
    recovered_client._global_over = asyncio.Event()  # pyright: ignore[reportPrivateUsage]
    recovered_client._global_over.set()  # pyright: ignore[reportPrivateUsage]
    recovered_session = Session(200)
    recovered_client._HTTPClient__session = recovered_session  # pyright: ignore[reportPrivateUsage]
    try:
        if not connection_raises:
            assert (
                await poll_named_holds_once(
                    sessions,
                    fernet,
                    notifier(recovered_client, lambda: False),
                    clock=lambda: now + timedelta(minutes=1),
                )
                == 0
            )
            assert recovered_session.nonces == []
        recovered = await poll_named_holds_once(
            sessions,
            fernet,
            notifier(recovered_client, lambda: False),
            clock=lambda: now + timedelta(minutes=3),
        )
        assert recovered == (0 if connection_raises else 1)
    finally:
        await recovered_client.close()
    if connection_raises:
        assert waiting_session.nonces == ["42"]
        assert recovered_session.nonces == []
    else:
        assert waiting_session.nonces == recovered_session.nonces
    async with sessions() as session:
        state = await session.scalar(text("SELECT deliveries->'8'->>'state' FROM lead_named_holds"))
        assert state == ("refused" if connection_raises else "sent")
    if connection_raises:
        listed = await issues(sessions, tenant.id)
        assert len(listed) == 1
        kind, _, person, reason = listed[0]
        assert (kind, person) == ("legal", "8")
        assert reason in {
            "Private message did not arrive after five tries",
            "Private message delivery could not be confirmed",
        }
