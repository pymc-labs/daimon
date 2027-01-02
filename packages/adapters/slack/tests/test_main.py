"""``__main__``: however a Slack process ends, it drains once and gives its owner key back.

The process is the real one: runtime, owner key, app and pollers on the test database. Only the
connection to Slack is replaced, and the thread that imports the provider runtimes.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import os
import signal
import socket
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from itertools import count
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from aioresponses import aioresponses
from daimon.adapters.slack import __main__ as entrypoint
from daimon.adapters.slack.__main__ import main, open_socket
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.message_lifecycle import SlackMessages
from daimon.adapters.slack.runtime import SlackRuntime, StopClock, build_runtime
from daimon.core.channel_budget_notice import spawn_budget_notice
from daimon.core.config import Settings, SlackSettings
from daimon.core.process_owner import HardExit, hold_owner_key
from daimon.core.turn.runtimes import import_channel_runtimes
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.silent_engines import ends_without_its_engines
from slack_sdk.socket_mode.aiohttp import SocketModeClient
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from .recorded_slack import mention, open_room

RECOVERY = {"SlackApp._recover_orphaned_turns"}
POLLERS = {
    "run_wake_poller",
    "run_request_expiry_poller",
    "run_connect_notice_poller",
    "run_channel_listing",
    "run_budget_alert_poller",
    "run_delivery_poller",
}
SWEEPS = {"run_boot_sweep", "SlackMemberSync.keep_loaded"}

Hook = Callable[[], Awaitable[object]]


async def _nothing() -> None:
    pass


class _Socket(SocketModeClient):
    """The vendor's client, except that `connect` reaches nobody."""

    process: _Process

    async def connect(self) -> None:
        await self.process.step("connect")

    async def close(self) -> None:
        await super().close()
        await self.process.step("close")


class _Process:
    """One run of `main`, and what it did."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        # What happens in a step: "responder", "preload", "connect", "health" or "close".
        self.hooks: dict[str, Hook] = {}
        # After the last step, right before the clients close and the owner key goes back.
        self.at_release: Hook = _nothing
        self.reached: list[str] = []
        self.cancelled: list[str] = []
        self.started: Counter[str] = Counter()
        self.refused_task: str | None = None
        self.exits: list[int] = []
        # How long a loss leaves it. Here it is ended at once, where a test wants to see that.
        self.loss_s = 0.0
        # The last resort of a stop, whenever it was set.
        self.limits: list[float] = []
        self.tasks: list[asyncio.Task[Any]] = []
        self.servers: list[asyncio.Server] = []
        self.runtime: SlackRuntime | None = None
        self.client: _Socket | None = None
        self.stop_clock = StopClock()
        self.database_up = True

    @property
    def app(self) -> SlackApp:
        assert self.client is not None
        listener = cast(Any, self.client.socket_mode_request_listeners[0])
        return cast(SlackApp, listener.__self__)

    @property
    def lost(self) -> asyncio.Event:
        assert self.runtime is not None
        return self.runtime.heartbeat.lost

    async def step(self, name: str) -> None:
        self.reached.append(name)
        try:
            await self.hooks.get(name, _nothing)()
        except asyncio.CancelledError:
            self.cancelled.append(name)
            raise

    def task_factory(
        self, loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, Any], **kwargs: Any
    ) -> asyncio.Task[Any]:
        name = getattr(coro, "__qualname__", "")
        if name == self.refused_task:
            coro.close()
            raise RuntimeError(f"{name} does not start")
        self.started[name] += 1
        self.tasks.append(asyncio.Task(coro, loop=loop, **kwargs))
        return self.tasks[-1]

    @property
    def drains(self) -> int:
        """How many drains were begun, whether or not one came to close the socket."""
        return self.started["SlackApp.drain_and_close"]

    @property
    def work(self) -> set[str]:
        """Which of the process's own jobs were started."""
        return self.started.keys() & (RECOVERY | POLLERS | SWEEPS)

    def make_engine(self, *_: object, role: str, **__: object) -> AsyncEngine:
        made = sibling_nullpool_engine(self.engine)
        if role == "advisory_lock" and not self.database_up:

            def refuse(*_: object) -> None:
                raise ConnectionRefusedError("no database")

            event.listen(made.sync_engine, "do_connect", refuse)
        return made

    @asynccontextmanager
    async def build(self, settings: Settings, **given: Any) -> AsyncIterator[SlackRuntime]:
        async with build_runtime(
            settings,
            make_engine=self.make_engine,
            hold_key=functools.partial(hold_owner_key, interval_s=0.01, hard_exit_s=self.loss_s),
            stop_clock=self.stop_clock,
            **given,
        ) as self.runtime:
            try:
                yield self.runtime
            finally:
                await self.at_release()

    def open(self, settings: SlackSettings, runtime: SlackRuntime) -> SocketModeClient:
        self.client = _Socket(app_token="xapp-test-token")
        self.client.process = self
        return self.client

    async def run(self) -> None:
        asyncio.get_running_loop().set_task_factory(self.task_factory)
        try:
            async with hang_limit("the process to end"):
                await main(
                    build=self.build,
                    open_client=self.open,
                    hard_exit=HardExit(self.exits.append, later=self.limited),
                )
        finally:
            asyncio.get_running_loop().set_task_factory(None)
            # What `asyncio.run` does for a real process: its loop ends with it, this one goes on.
            left = {task for task in self.tasks if not task.done()}
            for task in left:
                # A cancelled session closes in a task of its own; cut too, it would leave its
                # transaction open.
                if "sqlalchemy" not in cast(Any, task.get_coro()).cr_code.co_filename:
                    task.cancel()
            if left:
                async with hang_limit("what the process left"):
                    await asyncio.wait(left)

    def limited(self, after_s: float, end: Callable[[], object]) -> None:
        self.limits.append(after_s)
        if after_s == 0:
            end()

    async def lose(self) -> None:
        """The real loss: the database has heard nothing for longer than the limit."""
        async with self.engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE message_workers "
                    "SET last_seen_at = clock_timestamp() - interval '141 seconds'"
                )
            )

    async def forced_out(self) -> bool:
        return self.exits == [1]

    async def stopped_and_released(self) -> bool:
        """What the next process reads: a clean stop, and nobody holds the key."""
        assert self.runtime is not None
        async with self.engine.begin() as connection:
            row = await connection.execute(
                text(
                    "SELECT last_seen_at IS NULL, pg_try_advisory_xact_lock(owner_key) "
                    "FROM message_workers WHERE owner_key = :key"
                ),
                {"key": self.runtime.owner_key},
            )
            return tuple(row.one()) == (True, True)


@pytest.fixture
def process(
    slack_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> Iterator[_Process]:
    monkeypatch.chdir(tmp_path)  # no .env
    monkeypatch.setattr(entrypoint, "configure_logging", MagicMock())  # global to the test run
    made = _Process(db_nullpool_engine)
    to_thread, start_server = asyncio.to_thread, asyncio.start_server

    async def thread(work: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if work is not import_channel_runtimes:
            return await to_thread(work, *args, **kwargs)
        # Once before anything runs, and once more as the health log starts.
        await made.step("health" if "preload" in made.reached else "preload")

    async def server(*args: Any, **kwargs: Any) -> asyncio.Server:
        await made.step("responder")
        made.servers.append(await start_server(*args, **kwargs))
        return made.servers[-1]

    monkeypatch.setattr(asyncio, "to_thread", thread)
    monkeypatch.setattr(asyncio, "start_server", server)
    before = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    yield made
    for sig, handler in before.items():
        signal.signal(sig, handler)


def _terminate() -> None:
    os.kill(os.getpid(), signal.SIGTERM)


async def test_a_lost_owner_key_drains_once_and_exits_with_an_error(process: _Process) -> None:
    process.hooks["health"] = process.lose
    with capture_logs() as logs, pytest.raises(SystemExit) as ended:
        await process.run()
    assert ended.value.code == 1
    assert process.drains == 1
    assert process.exits == [1], "the forced exit is set from the moment of the loss"
    assert process.work == RECOVERY | POLLERS | SWEEPS, "it was running"
    ours = {"slack.owner_key.expired", "slack.draining", "slack.drain_complete"}
    assert [line["event"] for line in logs if line["event"] in ours] == [
        "slack.owner_key.expired",
        "slack.draining",
        "slack.drain_complete",
    ]


async def test_a_signal_drains_once_and_ends_without_an_error(process: _Process) -> None:
    health: list[bool] = []

    def health_runs() -> bool:
        return any(task.get_name() == "slack.health" for task in asyncio.all_tasks())

    async def closing() -> None:
        for _ in range(50):  # long enough for `main` to come to its wait for the drain
            await asyncio.sleep(0)
        health.append(health_runs())

    async def signalled() -> None:
        _terminate()

    process.hooks |= {"health": signalled, "close": closing}
    await process.run()
    assert process.drains == 1
    assert process.exits == []
    assert await process.stopped_and_released()
    assert health == [True], "the health log goes on during the drain, and no longer"
    assert not health_runs()
    assert all(task.done() for task in process.tasks), "the member sync ends with its process"


async def test_a_signal_and_a_loss_together_drain_once(process: _Process) -> None:
    async def both() -> None:
        process.lost.set()
        _terminate()

    process.hooks["health"] = both
    with pytest.raises(SystemExit) as ended:
        await process.run()
    assert ended.value.code == 1
    assert process.drains == 1


@pytest.mark.parametrize("why", ["signal", "loss"])
@pytest.mark.parametrize(
    ("step", "work"),
    [
        ("preload", set[str]()),
        ("connect", RECOVERY),
        ("health", RECOVERY | POLLERS | SWEEPS),
    ],
)
async def test_a_stop_ends_a_start_that_hangs(
    process: _Process, step: str, work: set[str], why: str
) -> None:
    async def hang() -> None:
        if why == "signal":
            _terminate()
        else:
            process.lost.set()
        await asyncio.Event().wait()

    process.hooks[step] = hang
    if why == "signal":
        await process.run()
    else:
        with pytest.raises(SystemExit) as ended:
            await process.run()
        assert ended.value.code == 1
    assert process.reached[-2:] == [step, "close"], "nothing starts behind the stop"
    assert process.cancelled == [step]
    assert process.work == work
    assert process.drains == 1
    assert await process.stopped_and_released()


async def test_an_error_of_a_start_that_was_given_up_is_logged(process: _Process) -> None:
    async def fail_late() -> None:
        _terminate()
        try:
            await asyncio.Event().wait()
        finally:
            raise OSError("late failure")

    process.hooks["connect"] = fail_late
    with capture_logs() as logs:
        await process.run()
    late = [line for line in logs if line["event"] == "slack.start.late_error"]
    assert [line["error_type"] for line in late] == ["OSError"]


@pytest.mark.parametrize("why", ["signal", "loss"])
@pytest.mark.parametrize(
    ("step", "work"),
    [("responder", set[str]()), ("preload", set[str]()), ("connect", RECOVERY)],
)
async def test_a_stop_in_the_step_in_which_a_start_returns_starts_nothing_more(
    process: _Process, step: str, work: set[str], why: str
) -> None:
    """A loss is not yet a stop there: the task that makes it one has not run."""

    async def stop_and_return() -> None:
        if why == "loss":
            if step == "responder":  # `main` itself waits for that one
                process.lost.set()
                return
            start = asyncio.current_task()
            assert start is not None
            # After `main` was told that the start returned, and before it goes on.
            start.add_done_callback(lambda _: process.lost.set())
            return
        _terminate()
        while not process.app.draining:
            await asyncio.sleep(0)

    process.hooks[step] = stop_and_return
    if why == "signal":
        await process.run()
    else:
        with pytest.raises(SystemExit) as ended:
            await process.run()
        assert ended.value.code == 1
    assert process.reached[-2:] == [step, "close"]
    assert process.work == work
    assert process.drains == 1


async def test_intake_ends_with_the_signal_itself(process: _Process) -> None:
    """Not when the drain first runs: a mention in between would still start a turn."""
    draining: list[tuple[bool, int]] = []

    def entered() -> int:
        return [line["event"] for line in logs].count("slack.draining")

    async def signalled() -> None:
        handler = cast(Any, asyncio.get_running_loop())._signal_handlers[signal.SIGTERM]
        handler._callback(*handler._args)
        draining.append((process.app.draining, entered()))

    process.hooks["health"] = signalled
    with capture_logs() as logs:
        await process.run()
    assert draining == [(True, 0)]
    assert entered() == 1


@pytest.mark.parametrize("turns", range(8))
async def test_a_stop_while_the_responder_opens_leaves_its_port_closed(
    process: _Process, monkeypatch: pytest.MonkeyPatch, turns: int
) -> None:
    """The port listens one turn of the loop before `main` gets what it can close."""
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    monkeypatch.setenv("DAIMON_SLACK__HEALTH_PORT", str(port))

    def lose_after(left: int) -> None:
        if left == 0:
            process.lost.set()
        else:
            asyncio.get_running_loop().call_soon(lose_after, left - 1)

    async def lose_soon() -> None:
        lose_after(turns)

    process.hooks["responder"] = lose_soon
    with pytest.raises(SystemExit) as ended:
        await process.run()
    assert ended.value.code == 1
    assert process.drains == 1
    with pytest.raises(ConnectionRefusedError):
        await asyncio.open_connection("127.0.0.1", port)


@pytest.mark.parametrize("step", ["responder", "preload", "connect", "poller"])
async def test_an_error_in_a_start_leaves_after_the_drain(process: _Process, step: str) -> None:
    error = RuntimeError(f"{step} failed")

    async def fail() -> None:
        raise error

    if step == "poller":
        process.refused_task = "run_delivery_poller"
    else:
        process.hooks[step] = fail
    with pytest.raises(RuntimeError) as failed:
        await process.run()
    if step == "poller":
        assert str(failed.value) == "run_delivery_poller does not start"
    else:
        assert failed.value is error
    assert process.drains == 1
    assert [server.is_serving() for server in process.servers] == (
        [] if step == "responder" else [False]
    )
    assert "slack.owner-loss" not in {task.get_name() for task in asyncio.all_tasks()}
    assert await process.stopped_and_released()


@pytest.mark.parametrize("earlier", [None, RuntimeError("no connection")])
async def test_an_error_of_the_drain_ends_the_process(
    process: _Process, earlier: RuntimeError | None
) -> None:
    async def connect() -> None:
        if earlier is not None:
            raise earlier
        _terminate()

    async def close() -> None:
        raise ConnectionError("the socket broke")

    process.hooks |= {"connect": connect, "close": close}
    with capture_logs() as logs, pytest.raises(Exception) as failed:
        await process.run()
    if earlier is None:
        assert str(failed.value) == "the socket broke"
    else:
        assert failed.value is earlier
    assert [line["event"] for line in logs].count("slack.drain_failed") == 1
    assert process.drains == 1
    assert await process.stopped_and_released()


async def test_a_drain_that_never_ends_is_cut_off(process: _Process) -> None:
    """Nothing is written or told from that step on: the clients close next."""
    process.stop_clock = StopClock(limit_s=0.3, close_s=0.1)

    shut: list[bool] = []

    async def deaf() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.Event().wait()
        await asyncio.sleep(0)  # The drain was given up: its step is over, this one goes on.
        shut.append(process.app._messages._shut)  # pyright: ignore[reportPrivateUsage]

    async def signalled() -> None:
        _terminate()

    process.hooks |= {"health": signalled, "close": deaf}
    with capture_logs() as logs:
        await process.run()
    assert [line["event"] for line in logs].count("slack.drain_abandoned") == 1
    assert shut == [True]
    assert await process.stopped_and_released()


@pytest.mark.parametrize("mode", ["reader", "writer"])
@pytest.mark.parametrize(
    "way",
    [
        "a signal",
        "a lost key",
        "an error",
        "two cancels",
        "a drain that is cut off",
        "a drain that is cut off as the close starts",
    ],
)
async def test_the_pass_is_closed_before_the_owner_key_goes_back(
    process: _Process, monkeypatch: pytest.MonkeyPatch, way: str, mode: str
) -> None:
    """Whatever ends the process, and while the pass is at a message that is owed a notice."""
    if mode == "writer":
        monkeypatch.setenv("DAIMON_FEATURES__SLACK_MESSAGE_LIFECYCLE", "on")
    visited, visits, at_release = asyncio.Event(), list[str](), list[object]()

    async def slow(messages: SlackMessages, _: object) -> str:
        visits.append("begun")
        visited.set()
        try:
            await messages.message_pass._freeze.wait()  # pyright: ignore[reportPrivateUsage]
            await asyncio.sleep(0.05)  # sleep-ok: the notice under way when the stop comes
        finally:
            visits.append("ended")
        return "unknown"

    async def connect() -> None:
        await visited.wait()
        if way == "a signal":
            _terminate()
        elif way == "a lost key":
            await process.lose()
        elif way == "an error":
            raise RuntimeError("no connection")
        elif way == "a drain that is cut off as the close starts":
            _terminate()
        else:
            # A handler that is under way keeps the drain waiting.
            process.app._mention_acks_pending = 1  # pyright: ignore[reportPrivateUsage]
            running.cancel() if way == "two cancels" else _terminate()
        await asyncio.Event().wait()

    async def release() -> None:
        messages = process.app._messages  # pyright: ignore[reportPrivateUsage]
        loop = messages._loop  # pyright: ignore[reportPrivateUsage]
        at_release.append((loop is not None and loop.done(), messages.message_pass._closed))  # pyright: ignore[reportPrivateUsage]
        assert (messages.queue is None) is (mode == "reader")
        assert messages.queue is None or messages.queue._closing  # pyright: ignore[reportPrivateUsage]
        with pytest.raises(RuntimeError, match="stopped writing"):
            async with messages.transaction():
                pass
        at_release.append(list(visits))

    real_close, closes = SlackMessages.close, count()

    async def cut(messages: SlackMessages) -> None:
        if next(closes):
            return await real_close(messages)
        closing = asyncio.create_task(real_close(messages))
        await asyncio.sleep(0)  # The close has a task by now, which took no step yet.
        messages.give_up()
        await closing

    if way == "a drain that is cut off as the close starts":
        monkeypatch.setattr(SlackMessages, "close", cut)  # patch-ok: one step of the loop
    monkeypatch.setattr(SlackMessages, "may_post", slow)
    process.hooks["connect"], process.at_release = connect, release
    if way == "a drain that is cut off":
        process.stop_clock = StopClock(limit_s=2.3, close_s=2.0)

    async def drains() -> bool:
        return process.drains > 0

    async def runs() -> None:
        with contextlib.suppress(SystemExit):  # What a lost key ends with.
            await process.run()

    async with open_room(process.engine) as room:
        await room.left_by("writer", mention())
        running = asyncio.create_task(runs())
        if way == "two cancels":
            assert await eventually(drains), "no drain began"
            running.cancel()
        await asyncio.wait({running})
    assert at_release == [(True, True), ["begun", "ended"]]
    assert running.cancelled() is (way == "two cancels")


async def test_a_health_check_left_open_does_not_hold_up_the_stop(process: _Process) -> None:
    process.stop_clock = StopClock(limit_s=0.3, close_s=0.1)
    writers: list[asyncio.StreamWriter] = []

    async def ask_and_stop() -> None:
        port = process.servers[0].sockets[0].getsockname()[1]
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        writers.append(writer)  # it says nothing, so the responder waits for it
        await asyncio.sleep(0)
        _terminate()

    process.hooks["health"] = ask_and_stop
    try:
        await process.run()
        assert await process.stopped_and_released()
    finally:
        writers[0].close()


@pytest.mark.parametrize("hangs", ["the drain", "the cleanup"])
async def test_a_stop_that_hangs_after_a_loss_is_forced(process: _Process, hangs: str) -> None:
    """The exit is set by the loss itself, until the owner key is given back."""
    forced: list[bool] = []

    async def until_forced() -> None:
        forced.append(await eventually(process.forced_out))

    @asynccontextmanager
    async def last_work() -> AsyncIterator[None]:
        await process.lose()
        await until_forced()
        raise ConnectionError("nothing more to see")
        yield

    async def notice_and_stop() -> None:
        # A notice still being sent: the runtime's cleanup waits for it.
        spawn_budget_notice(
            sessionmaker=cast(Any, last_work),
            notifier=AsyncMock(),
            tenant_id=uuid.uuid4(),
            platform="slack",
            channel_id="C1",
            now=datetime.now(UTC),
        )
        _terminate()

    if hangs == "the drain":
        process.hooks |= {"health": process.lose, "close": until_forced}
    else:
        process.hooks["health"] = notice_and_stop
    with pytest.raises(SystemExit) as ended:
        await process.run()
    assert ended.value.code == 1
    assert forced == [True]


async def test_without_its_owner_key_a_process_never_connects(process: _Process) -> None:
    process.database_up = False
    with pytest.raises(ConnectionRefusedError):
        await process.run()
    assert process.client is None
    assert process.limits == [100], "what the failed start leaves running cannot keep it"
    assert process.reached == []
    assert process.work == set()


async def test_a_port_in_use_ends_the_start(
    process: _Process, monkeypatch: pytest.MonkeyPatch
) -> None:
    with socket.create_server(("0.0.0.0", 0)) as taken:
        monkeypatch.setenv("DAIMON_SLACK__HEALTH_PORT", str(taken.getsockname()[1]))
        with pytest.raises(OSError, match="address already in use"):
            await process.run()
    assert process.drains == 1, "the client is closed though it never connected"


@pytest.mark.parametrize(
    "why", ["a signal", "a taken port", "no client", "a lost key", "a lost key early"]
)
async def test_a_process_whose_engines_never_close_still_ends(
    process: _Process, monkeypatch: pytest.MonkeyPatch, why: str
) -> None:
    """It ends by itself, with the exit code or the error that it was ending with. The last
    resort counts from the first sign of the stop. A start that fails before there is a
    process to drain has its own test, with the runtime's."""
    process.stop_clock = StopClock(engine_s=0.01)
    process.loss_s = 90  # not the stop's own, to tell who began it: the guard does, at once
    limits = [90 if "lost key" in why else 100]

    async def lost_early() -> None:  # the providers load, and nothing has started yet
        await process.lose()
        async with hang_limit("the loss"):
            await process.lost.wait()
        assert process.limits == limits

    async def signalled() -> None:
        _terminate()

    async def closing() -> None:
        assert process.limits == limits, "from the first sign on, not from the end of the drain"

    process.hooks |= {"health": process.lose if why == "a lost key" else signalled}
    process.hooks["close"] = closing
    if why == "a lost key early":
        process.hooks["preload"] = lost_early
    ends: Any = contextlib.nullcontext()
    with socket.create_server(("0.0.0.0", 0)) as taken:
        if why == "a taken port":
            monkeypatch.setenv("DAIMON_SLACK__HEALTH_PORT", str(taken.getsockname()[1]))
            ends = pytest.raises(OSError, match="address already in use")
        elif why == "no client":
            monkeypatch.setattr(process, "open", MagicMock(side_effect=RuntimeError("no client")))
            ends = pytest.raises(RuntimeError, match="no client")
        elif "lost key" in why:
            ends = pytest.raises(SystemExit, match="1")
        with ends:
            await ends_without_its_engines(process.run(), engines=2, limits=process.limits)
    assert process.limits == limits


async def test_the_vendor_client_ends_what_an_open_connection_runs() -> None:
    """Its receiver and its monitor, which would open the connection again."""
    settings = SlackSettings.model_validate({"signing_secret": "s", "app_token": "xapp-test-token"})
    client = open_socket(settings, MagicMock(slack_http=None))
    hung_up = asyncio.Event()

    async def accept(request: web.Request) -> web.WebSocketResponse:
        socket_ = web.WebSocketResponse()
        await socket_.prepare(request)
        async for _ in socket_:
            pass
        hung_up.set()
        return socket_

    service = web.Application()
    service.router.add_get("/", accept)
    async with TestServer(service) as server:
        client.wss_uri = str(server.make_url("/").with_scheme("ws"))
        async with hang_limit("the client"):
            await client.connect()
            assert await client.is_connected()
            running = {client.message_receiver, client.current_session_monitor}
            assert not any(task is None or task.done() for task in running)
            await client.close()
            await hung_up.wait()
            await asyncio.wait({task for task in running if task is not None})
            await client.connect()
        assert not await client.is_connected(), "closed for good"


async def test_the_vendor_client_does_not_connect_once_it_is_closed() -> None:
    """What a stop during the start rests on, in the pinned `slack_sdk`."""
    settings = SlackSettings.model_validate({"signing_secret": "s", "app_token": "xapp-test-token"})
    client = open_socket(settings, MagicMock(slack_http=None))
    with aioresponses() as slack:
        async with hang_limit("the client"):
            await client.close()
            await client.connect()
        assert slack.requests == {}
