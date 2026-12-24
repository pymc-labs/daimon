"""The opt-in idle status check: a silent stream never hides a turn's end (J4 acb5cd66).

OpenAI's event stream replays nothing and keeps a connection alive with
keep-alive frames, so a turn whose end it missed would wait out its deadline. An
IO with `idle_check_s` makes the driver ask for the session status after that much
silence: still running keeps waiting on the same fetch, a transient failure is
no verdict, and idle finishes through the replay. The fake here is mux turn I/O over
the fake Managed Agents client, opted in.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import cast

import anthropic
import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta.sessions import (
    BetaManagedAgentsEventParams,
    BetaManagedAgentsSessionEvent,
)
from daimon.core.turn import driver
from daimon.core.turn.io import TurnEvent, TurnStream, turn_io
from daimon.core.turn.posture import BillingExempt
from daimon.core.turn.state import TurnState
from daimon.testing.turn_fakes import (
    BlockForever,
    DelayThenYield,
    FakeAnthropic,
    RecordingLifecycle,
    YieldEvent,
    run_turn_on_leg,
)
from daimon.testing.turn_leg import LEG_SCOPE
from mux.contracts.receipts import StopObservation
from mux.errors import ProviderError

from .conftest import (
    TurnCancelProbe,
    future_deadline,
    make_agent_message,
    make_end_turn,
    make_status_idle,
)


class IdleChecked:
    """Mux turn I/O, opted into the idle status check (as OpenAITurnIO is)."""

    idle_check_s = 0.05

    def __init__(self, fake: FakeAnthropic, *, first_error: Exception | None = None):
        self.source = turn_io(cast(AsyncAnthropic, fake), "sess_1", scope=LEG_SCOPE)
        self.first_error = first_error
        self.checks = 0
        self.replays = 0

    async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
        return await self.source.open_stream(read_timeout_s=read_timeout_s)

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        await self.source.send(events)

    async def status(self) -> str:
        self.checks += 1
        if self.first_error is not None and self.checks == 1:
            raise self.first_error
        return await self.source.status()

    async def replay(self, *, timeout_s: float = 30) -> list[BetaManagedAgentsSessionEvent]:
        self.replays += 1
        return await self.source.replay(timeout_s=timeout_s)

    async def interrupt(self, *, timeout_s: float) -> StopObservation | None:
        return await self.source.interrupt(timeout_s=timeout_s)

    async def archive(self) -> None:
        await self.source.archive()


def _install(monkeypatch: pytest.MonkeyPatch, io: IdleChecked) -> None:
    def factory(*args: object, **kwargs: object) -> IdleChecked:
        return io

    monkeypatch.setattr(driver, "turn_io", factory)


async def _run(fake: FakeAnthropic, lifecycle: RecordingLifecycle) -> TurnState:
    async with asyncio.timeout(10):  # never the turn's deadline
        return await driver.run_turn(
            anthropic=cast(AsyncAnthropic, fake),
            session_id="sess_1",
            user_message="hi",
            lifecycle=lifecycle,
            cancel=asyncio.Event(),
            render_interval_s=0.001,
            billing=BillingExempt(reason="cli-operator-run"),
        )


def _answered_but_silent(fake: FakeAnthropic) -> None:
    """The answer arrives, then only keep-alives: the turn's end lands in the history."""
    answer = make_agent_message(event_id="answer", text="ok")
    done = make_status_idle(event_id="done", stop_reason=make_end_turn())
    fake.beta.sessions.events.stream_scripts = [[YieldEvent(answer), BlockForever()]]
    fake.beta.sessions.events.replay_events = [answer, done]


async def test_ceiling_during_idle_read_cleanup(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    probe = turn_cancel_probe
    fake = FakeAnthropic()
    events = fake.beta.sessions.events
    events.stream_scripts = [[BlockForever()]]
    events.replay_events = [make_status_idle(event_id="idle", stop_reason=make_end_turn())]
    fake.beta.sessions.retrieve_statuses = ["idle", "idle"]
    io = IdleChecked(fake)
    io.idle_check_s = 0
    _install(monkeypatch, io)
    lifecycle = RecordingLifecycle()

    def select(name, task):
        if name == "turn.stream_next" and len(probe.tasks[name]) == 1:
            probe.arm(task, mode="driver")

    probe.install_timers()
    probe.install_streams()
    probe.install_tasks(select)
    async with asyncio.timeout(5):
        state = await run_turn_on_leg(
            fake, lifecycle=lifecycle, deadline=future_deadline(), render_interval_s=3600
        )
    assert (io.checks, io.replays) == (1, 0)
    probe.assert_ceiling(state, lifecycle)
    assert events.stream_calls == 1
    assert lifecycle.reconnects == []
    assert probe.close_started == probe.close_finished == [0]
    probe.assert_join()
    await probe.assert_clean()


async def test_a_running_session_keeps_waiting_until_it_reports_idle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeAnthropic()
    _answered_but_silent(fake)
    # The eventless path re-reads the status before it replays: the last "idle".
    fake.beta.sessions.retrieve_statuses = ["running", "running", "idle", "idle"]
    io = IdleChecked(fake)
    _install(monkeypatch, io)
    lifecycle = RecordingLifecycle()
    final = await _run(fake, lifecycle)
    assert io.checks == 4, "running twice kept it waiting; idle finished it"
    assert final.stop_reason is not None and final.stop_reason.type == "end_turn"
    assert [block.text for block in final.content if block.kind == "text"] == ["ok"]
    assert len(lifecycle.terminal_success) == 1
    assert fake.beta.sessions.events.stream_calls == 1, "idle finishes without reopening"


@pytest.mark.parametrize(
    "error",
    [
        anthropic.APIStatusError(
            "rate limited",
            response=httpx.Response(
                429, request=httpx.Request("GET", "https://api.openai.invalid")
            ),
            body=None,
        ),
        ProviderError("auth", retryable=True),
        ProviderError("upstream", retryable=False),
    ],
)
async def test_an_inconclusive_status_check_keeps_waiting(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    fake = FakeAnthropic()
    _answered_but_silent(fake)
    fake.beta.sessions.retrieve_statuses = ["idle", "idle"]
    io = IdleChecked(fake, first_error=error)
    _install(monkeypatch, io)
    lifecycle = RecordingLifecycle()
    final = await _run(fake, lifecycle)
    assert io.checks == 3
    assert final.error is None
    assert final.stop_reason is not None and final.stop_reason.type == "end_turn"
    assert len(lifecycle.terminal_success) == 1


@pytest.mark.parametrize(
    "error",
    [None, ProviderError("auth", retryable=False), ProviderError("permission", retryable=False)],
)
async def test_an_event_arriving_during_the_check_is_folded_not_lost(
    monkeypatch: pytest.MonkeyPatch, error: ProviderError | None
) -> None:
    """The answer arrives while the status read is still in flight."""
    fake = FakeAnthropic()
    answer = make_agent_message(event_id="answer", text="ok")
    done = make_status_idle(event_id="done", stop_reason=make_end_turn())
    fake.beta.sessions.events.stream_scripts = [[YieldEvent(answer), YieldEvent(done)]]
    fake.beta.sessions.retrieve_statuses = ["running"]
    checking, fetched = asyncio.Event(), asyncio.Event()

    class DuringCheck(IdleChecked):
        async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
            self.stream = await super().open_stream(read_timeout_s=read_timeout_s)
            return self

        def __aiter__(self) -> DuringCheck:
            return self

        async def __anext__(self) -> TurnEvent:
            await checking.wait()
            event = await anext(self.stream)
            fetched.set()
            return event

        async def close(self) -> None:
            await self.stream.close()

        async def status(self) -> str:
            checking.set()
            await fetched.wait()
            return await super().status()

    io = DuringCheck(fake, first_error=error)
    _install(monkeypatch, io)
    lifecycle = RecordingLifecycle()
    final = await _run(fake, lifecycle)
    assert io.checks >= 1 and io.replays == 0, "the stream's own terminal ended it"
    assert final.stop_reason is not None and final.stop_reason.type == "end_turn"
    assert [block.text for block in final.content if block.kind == "text"] == ["ok"]


async def test_an_io_without_the_opt_in_is_never_polled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Managed Agents: no `idle_check_s`, so a silent stream is not status-checked."""

    class NotOptedIn(IdleChecked):
        idle_check_s = None  # pyright: ignore[reportAssignmentType]

    fake = FakeAnthropic()
    answer = make_agent_message(event_id="answer", text="ok")
    done = make_status_idle(event_id="done", stop_reason=make_end_turn())
    fake.beta.sessions.events.stream_scripts = [
        [YieldEvent(answer), DelayThenYield(seconds=0.2, event=done)]
    ]
    fake.beta.sessions.retrieve_statuses = []  # any check would fail the fake
    io = NotOptedIn(fake)
    _install(monkeypatch, io)
    final = await _run(fake, RecordingLifecycle())
    assert io.checks == 0 and fake.beta.sessions.retrieve_calls == []
    assert final.stop_reason is not None and final.stop_reason.type == "end_turn"
