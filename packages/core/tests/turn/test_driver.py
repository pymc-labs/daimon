from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Literal, cast

import pytest
from anthropic import APIConnectionError, AsyncAnthropic
from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.core.errors import TurnError
from daimon.core.turn import driver
from daimon.core.turn.io import MuxTurnIO, _MuxStream
from daimon.core.turn.posture import BillingExempt
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.testing.turn_fakes import (
    BlockForever,
    DelayThenYield,
    FakeAnthropic,
    RecordingLifecycle,
    StreamAction,
    YieldEvent,
    run_turn_on_leg,
)
from structlog.testing import capture_logs

from .conftest import (
    TurnCancelProbe,
    future_deadline,
    make_agent_message,
    make_end_turn,
    make_requires_action,
    make_retries_exhausted,
    make_status_idle,
    make_status_terminated,
    make_tool_use,
)

_FROZEN_NOW = datetime(2026, 4, 21, 12, 0, 0, tzinfo=UTC)
_EXEMPT = BillingExempt(reason="cli-operator-run")


def _now() -> datetime:
    return _FROZEN_NOW


def _cast(fa: FakeAnthropic) -> AsyncAnthropic:
    return cast(AsyncAnthropic, fa)


async def test_progress_generation_stops_before_render_cancellation_and_final_render() -> None:
    order: list[str] = []

    class Lifecycle(RecordingLifecycle):
        stopped = False

        def on_render_stopped(self) -> None:
            self.stopped = True
            order.append("stopped")

        async def on_render(self, state: TurnState) -> None:
            if self.stopped:
                order.append("final_render")
                return
            order.append("progress")
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                assert self.stopped, "progress must close before its waiter is cancelled"
                order.append("cancelled")
                raise

    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="message", text="answer")),
            DelayThenYield(0.05, make_status_idle(event_id="idle", stop_reason=make_end_turn())),
        ]
    ]
    lc = Lifecycle()
    await asyncio.wait_for(
        run_turn_on_leg(fa, lifecycle=lc, now=_now),
        2,
    )
    assert order == ["progress", "stopped", "cancelled", "final_render"]
    assert len(lc.terminal_success) == 1


@pytest.mark.parametrize("phase", ["stream_open", "send_initial"])
@pytest.mark.parametrize("mode", ["parent", "driver"])
async def test_parent_cancel_during_setup_stop_join(
    monkeypatch: pytest.MonkeyPatch,
    turn_cancel_probe: TurnCancelProbe,
    phase: str,
    mode: Literal["parent", "driver"],
) -> None:
    probe = turn_cancel_probe
    fake = FakeAnthropic()
    events = fake.beta.sessions.events
    events.stream_scripts = [[]]
    lifecycle = RecordingLifecycle()
    stop = asyncio.Event()
    entered: list[str] = []
    cancelled: list[str] = []

    async def hold(*_args, **_kwargs) -> None:
        entered.append(phase)
        stop.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(phase)

    def select(name, task):
        if name == f"turn.{phase}":
            probe.arm(task, mode=mode)

    if phase == "stream_open":
        monkeypatch.setattr(MuxTurnIO, "open_stream", hold)
    else:
        probe.install_streams()
        monkeypatch.setattr(MuxTurnIO, "send", hold)
    probe.install_timers()
    probe.install_tasks(select)
    attempt = run_turn_on_leg(
        fake,
        lifecycle=lifecycle,
        cancel=stop,
        deadline=future_deadline() if mode == "driver" else None,
    )
    with monkeypatch.context() as patched:
        # A Stop gives a message no time to be answered, so it cancels the send at once.
        patched.setattr(driver, "ORPHAN_INTERRUPT_TIMEOUT_S", 0.0)
        if mode == "parent":
            await probe.assert_outside_cancel(attempt, lifecycle)
        else:
            async with asyncio.timeout(5):
                probe.assert_ceiling(await attempt, lifecycle)
    assert entered == cancelled == [phase]
    assert events.sent_events == []
    if phase == "stream_open":
        assert probe.opened == []
    else:
        assert len(probe.opened) == 1
        assert probe.close_started == probe.close_finished == [0]
        assert events.streams[0].closed
    probe.assert_join(mode=mode)
    await probe.assert_clean()


def _terminal_render_stream(fake: FakeAnthropic) -> None:
    fake.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="message", text="answer")),
            YieldEvent(make_status_idle(event_id="idle", stop_reason=make_end_turn())),
        ]
    ]


def _gate_stream_read(monkeypatch: pytest.MonkeyPatch, started: asyncio.Event) -> None:
    read = _MuxStream.__anext__

    async def read_after_start(stream: _MuxStream):
        await started.wait()
        return await read(stream)

    monkeypatch.setattr(_MuxStream, "__anext__", read_after_start)


async def test_ceiling_during_render_join(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    probe = turn_cancel_probe
    order: list[str] = []
    render_entered = asyncio.Event()

    class Lifecycle(RecordingLifecycle):
        stopped = False

        def on_render_stopped(self) -> None:
            self.stopped = True
            order.append("stopped")

        async def on_render(self, state: TurnState) -> None:
            if self.stopped:
                order.append("final_render")
                return
            order.append("progress")
            render_entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                order.append("cancelled")
                raise

    def select(name, task):
        if name == "turn.render_loop":
            probe.arm(task, mode="driver")

    fake = FakeAnthropic()
    _terminal_render_stream(fake)
    lifecycle = Lifecycle()
    _gate_stream_read(monkeypatch, render_entered)
    probe.install_timers()
    probe.install_tasks(select)
    async with asyncio.timeout(5):
        state = await run_turn_on_leg(
            fake, lifecycle=lifecycle, deadline=future_deadline(), render_interval_s=0
        )
    assert order == ["progress", "stopped", "cancelled"]
    probe.assert_ceiling(state, lifecycle)
    probe.assert_join()
    await probe.assert_clean()


async def test_ceiling_during_silence_join(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    probe = turn_cancel_probe
    watcher_started = asyncio.Event()
    never = asyncio.Event()
    release = asyncio.Event()
    cleanup_finished = asyncio.Event()
    render_done: list[bool] = []

    async def held_watch(silence, state_cell, *, session_id):
        loop = asyncio.get_running_loop()
        watcher_started.set()
        try:
            await never.wait()
        finally:
            watcher = asyncio.current_task()
            assert watcher is not None

            def expire_after_render():
                render_done.append(probe.tasks["turn.render_loop"][0].done())
                probe.fire(watcher, mode="driver")
                loop.call_soon(release.set)

            loop.call_soon(expire_after_render)
            await release.wait()
            cleanup_finished.set()

    fake = FakeAnthropic()
    _terminal_render_stream(fake)
    lifecycle = RecordingLifecycle()
    monkeypatch.setattr(driver, "_watch_silence", held_watch)
    _gate_stream_read(monkeypatch, watcher_started)
    probe.install_timers()
    probe.install_tasks()
    async with asyncio.timeout(5):
        state = await run_turn_on_leg(
            fake, lifecycle=lifecycle, deadline=future_deadline(), render_interval_s=3600
        )
    assert (
        render_done,
        cleanup_finished.is_set(),
        probe.tasks["turn.silence_watch"][0].cancelling(),
    ) == ([True], True, 1)
    probe.assert_ceiling(state, lifecycle)
    probe.assert_join()
    await probe.assert_clean()


async def test_ceiling_during_stopped_stream_read_cleanup(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    probe = turn_cancel_probe
    fake = FakeAnthropic()
    events = fake.beta.sessions.events
    events.stream_scripts = [
        [BlockForever()],
        [YieldEvent(make_status_idle(event_id="ack", stop_reason=make_end_turn()))],
    ]
    stop = asyncio.Event()
    lifecycle = RecordingLifecycle()
    read_order: list[str] = []
    read = _MuxStream.__anext__

    async def stop_during_read(stream: _MuxStream):
        if read_order:
            return await read(stream)
        read_order.append("blocked")
        stop.set()
        try:
            await asyncio.Event().wait()
        finally:
            read_order.append("cancelled")

    def select(name, task):
        if name == "turn.stream_next" and len(probe.tasks[name]) == 1:
            probe.arm(task, mode="driver")

    monkeypatch.setattr(_MuxStream, "__anext__", stop_during_read)
    probe.install_streams()
    probe.install_tasks(select)
    probe.install_timers()
    async with asyncio.timeout(5):
        state = await run_turn_on_leg(
            fake, lifecycle=lifecycle, cancel=stop, deadline=future_deadline()
        )
    assert read_order == ["blocked", "cancelled"]
    assert [event["type"] for _, batch in events.sent_events for event in batch] == ["user.message"]
    probe.assert_ceiling(state, lifecycle)
    assert probe.close_started == probe.close_finished == [0]
    assert len(events.streams) == 1 and events.streams[0].closed
    probe.assert_join()
    await probe.assert_clean()


async def test_ceiling_during_terminal_waiter_cleanup(turn_cancel_probe: TurnCancelProbe) -> None:
    probe = turn_cancel_probe
    fake = FakeAnthropic()
    terminal = make_status_idle(event_id="idle", stop_reason=make_end_turn())
    fake.beta.sessions.events.stream_scripts = [[YieldEvent(terminal)]]
    lifecycle = RecordingLifecycle()

    def select(name, task):
        if name == "turn.cancel_waiter":
            probe.arm(task, mode="driver")

    probe.install_streams()
    probe.install_tasks(select)
    probe.install_timers()
    async with asyncio.timeout(5):
        state = await run_turn_on_leg(fake, lifecycle=lifecycle, deadline=future_deadline())
    assert lifecycle.sse_events == [terminal]
    probe.assert_ceiling(state, lifecycle)
    assert state == TurnState(error=state.error, termination=TerminationReason.CEILING)
    assert probe.close_started == probe.close_finished == [0]
    assert lifecycle.reconnects == []
    probe.assert_join()
    await probe.assert_clean()


async def _check_pending_open_cleanup(
    monkeypatch: pytest.MonkeyPatch, probe: TurnCancelProbe, *, second_cancel: bool
) -> None:
    work: list[asyncio.Task[object]] = []
    cleanup: list[str] = []
    release = asyncio.Event()
    lifecycle = RecordingLifecycle()

    async def blocked_open(_io, *, read_timeout_s):
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        parent = probe.parent
        assert task is not None and parent is not None
        work.append(task)
        loop.call_soon(parent.cancel, "first")
        try:
            await asyncio.Event().wait()
        finally:
            if second_cancel:
                loop.call_soon(parent.cancel, "second")
                loop.call_soon(release.set)
                await release.wait()
            cleanup.append("finished")

    monkeypatch.setattr(MuxTurnIO, "open_stream", blocked_open)
    try:
        await probe.assert_outside_cancel(
            run_turn_on_leg(FakeAnthropic(), lifecycle=lifecycle, deadline=None),
            lifecycle,
            message="second" if second_cancel else "first",
        )
        assert cleanup == ["finished"]
        (child,) = work
        assert child.done() and child.cancelling() == 1
        assert probe.parent is not None
        assert probe.parent.cancelling() == (2 if second_cancel else 1)
        assert probe.opened == []
        await probe.assert_clean()
    finally:
        # Keep the failing control from leaving a blocked child in the event loop.
        for child in work:
            if not child.done():
                child.cancel()
                await asyncio.wait([child])


async def test_parent_cancel_during_pending_open(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    await _check_pending_open_cleanup(monkeypatch, turn_cancel_probe, second_cancel=False)


async def test_second_parent_cancel_during_open_cleanup(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    await _check_pending_open_cleanup(monkeypatch, turn_cancel_probe, second_cancel=True)


@pytest.mark.parametrize("close_behavior", ["normal", "error", "second_cancel"])
async def test_parent_cancel_after_open_before_handoff(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe, close_behavior: str
) -> None:
    probe = turn_cancel_probe
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [[]]
    lifecycle = RecordingLifecycle()
    open_stream = MuxTurnIO.open_stream

    async def open_and_cancel(io: MuxTurnIO, *, read_timeout_s: float):
        stream = probe.track_stream(await open_stream(io, read_timeout_s=read_timeout_s))
        close = stream.close
        parent = probe.parent
        assert parent is not None

        async def close_before_unwind() -> None:
            await close()
            if close_behavior == "error":
                raise OSError("close failed")
            if close_behavior == "second_cancel":
                asyncio.get_running_loop().call_soon(parent.cancel, "second")
                await asyncio.Event().wait()

        monkeypatch.setattr(stream, "close", close_before_unwind)
        parent.cancel("first")
        return stream

    monkeypatch.setattr(MuxTurnIO, "open_stream", open_and_cancel)
    await probe.assert_outside_cancel(
        run_turn_on_leg(fake, lifecycle=lifecycle, deadline=None),
        lifecycle,
        message="second" if close_behavior == "second_cancel" else "first",
    )
    assert probe.close_started == probe.close_finished == [0]
    assert fake.beta.sessions.events.streams[0].closed
    await probe.assert_clean()


class CleanupFatal(BaseException):
    pass


def _record_exception_inspection(
    monkeypatch: pytest.MonkeyPatch, task: asyncio.Task[object], inspected: list[int]
) -> None:
    exception = task.exception

    def record():
        inspected.append(id(task))
        return exception()

    monkeypatch.setattr(task, "exception", record)


async def test_cancel_and_drain_empty_and_finished(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    drain = driver.cancel_and_drain
    await drain()

    async def succeeds() -> bool:
        return True

    async def fails() -> None:
        raise ValueError("abandoned work")

    tasks = [asyncio.create_task(succeeds()), asyncio.create_task(fails())]
    await asyncio.wait(tasks)
    inspected: list[int] = []
    for task in tasks:
        _record_exception_inspection(monkeypatch, task, inspected)
    try:
        await drain(*tasks)
        assert inspected == [id(task) for task in tasks]
        assert [task.cancelling() for task in tasks] == [0, 0]
        await turn_cancel_probe.assert_clean()
    finally:
        tasks[1].exception()


async def test_cancel_and_drain_mixed_children(
    monkeypatch: pytest.MonkeyPatch, turn_cancel_probe: TurnCancelProbe
) -> None:
    drain = driver.cancel_and_drain
    started: set[int] = set()
    cancelled: set[int] = set()
    finished: set[int] = set()
    ready = asyncio.Event()

    async def completed() -> int:
        return 7

    async def pending(outcome: str) -> str:
        task = asyncio.current_task()
        assert task is not None
        identity = id(task)
        started.add(identity)
        if len(started) == 3:
            ready.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.add(identity)
            if outcome == "raise":
                raise
            if outcome == "ordinary":
                raise StopAsyncIteration from None
        finally:
            finished.add(identity)
        return "finished"

    done = asyncio.create_task(completed())
    await asyncio.wait([done])
    children = [
        asyncio.create_task(pending(outcome)) for outcome in ("raise", "ordinary", "return")
    ]
    inspected: list[int] = []
    _record_exception_inspection(monkeypatch, children[1], inspected)
    try:
        async with asyncio.timeout(5):
            await ready.wait()
            await drain(done, *children)
        assert all(child.done() for child in children)
        assert started == cancelled == finished == {id(child) for child in children}
        assert [child.cancelling() for child in children] == [1, 1, 1]
        assert children[0].cancelled()
        assert children[2].result() == "finished"
        assert inspected == [id(children[1])]
        await turn_cancel_probe.assert_clean()
    finally:
        if children[1].done() and not children[1].cancelled():
            children[1].exception()


async def _check_parent_cancel_during_drain(
    probe: TurnCancelProbe, *, fatal: CleanupFatal | None = None
) -> None:
    drain = driver.cancel_and_drain
    started = asyncio.Event()
    cleaning = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def child_work() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            finished.set()
            if fatal is not None:
                raise fatal

    child = asyncio.create_task(child_work())
    async with asyncio.timeout(5):
        await started.wait()
        parent = asyncio.create_task(drain(child))
        await cleaning.wait()
        parent.cancel("first")
        loop = asyncio.get_running_loop()
        if fatal is None:
            loop.call_soon(parent.cancel, "second")
        loop.call_soon(release.set)
        try:
            if fatal is None:
                with pytest.raises(asyncio.CancelledError) as caught:
                    await parent
                assert caught.value.args == ("second",)
                assert parent.cancelling() == 2
            else:
                with pytest.raises(CleanupFatal) as caught_fatal:
                    await parent
                assert caught_fatal.value is fatal
                assert parent.cancelling() == 1
            assert finished.is_set()
            assert child.done() and child.cancelling() == 1
        finally:
            await asyncio.wait([child])
            if not child.cancelled():
                child.exception()
    await probe.assert_clean()


async def test_cancel_and_drain_preserves_repeated_parent_cancel(
    turn_cancel_probe: TurnCancelProbe,
) -> None:
    await _check_parent_cancel_during_drain(turn_cancel_probe)


@pytest.mark.parametrize("count", [1, 2])
async def test_cancel_and_drain_propagates_fatal_children(
    turn_cancel_probe: TurnCancelProbe, count: int
) -> None:
    drain = driver.cancel_and_drain
    errors = [CleanupFatal(f"child {index}") for index in range(count)]
    ready = asyncio.Event()
    started = 0

    async def fails_in_cleanup(error: CleanupFatal) -> None:
        nonlocal started
        started += 1
        if started == count:
            ready.set()
        try:
            await asyncio.Event().wait()
        finally:
            raise error

    children = [asyncio.create_task(fails_in_cleanup(error)) for error in errors]
    async with asyncio.timeout(5):
        await ready.wait()
        try:
            if count == 1:
                with pytest.raises(CleanupFatal) as caught:
                    await drain(*children)
                assert caught.value is errors[0]
            else:
                with pytest.raises(BaseExceptionGroup) as group:
                    await drain(*children)
                assert group.value.message == "turn cleanup"
                assert group.value.exceptions == tuple(errors)
        finally:
            for child in children:
                if child.done() and not child.cancelled():
                    child.exception()
    await turn_cancel_probe.assert_clean()


async def test_cancel_and_drain_fatal_during_parent_cancel(
    turn_cancel_probe: TurnCancelProbe,
) -> None:
    await _check_parent_cancel_during_drain(turn_cancel_probe, fatal=CleanupFatal("cleanup"))


async def test_run_turn_folds_full_stream_and_returns_terminal_state() -> None:
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="sevt_1", text="hello ")),
            YieldEvent(make_agent_message(event_id="sevt_2", text="world")),
            YieldEvent(make_status_idle(event_id="sevt_3", stop_reason=make_end_turn())),
        ]
    ]
    lc = RecordingLifecycle()
    cancel = asyncio.Event()

    final = await run_turn_on_leg(fa, lifecycle=lc, cancel=cancel, now=_now)

    assert final.content == [TextBlock(kind="text", text="hello world")]
    assert final.stop_reason is not None
    assert final.stop_reason.type == "end_turn"
    assert len(lc.terminal_success) == 1
    assert lc.terminal_failures == []


async def test_run_turn_finalizes_session_status_terminated_as_terminal_failure() -> None:
    """`session.status_terminated` has no SDK stop_reason -- pre-fix, the
    consume loop's `terminal_stop_reason(event)` check never matches it, so
    the loop keeps waiting for another event on a stream that emits nothing
    further (bounded here by BlockForever + a wait_for so the RED failure is
    a timeout, not a hang). Post-fix, the driver exits the consume loop
    immediately on the terminated event and finalizes via on_terminal_failure
    with kind='upstream'."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="sevt_1", text="hello")),
            YieldEvent(make_status_terminated(event_id="sevt_2")),
            BlockForever(),
        ]
    ]
    lc = RecordingLifecycle()

    final = await asyncio.wait_for(
        run_turn_on_leg(fa, lifecycle=lc, now=_now),
        timeout=2.0,
    )

    assert final.error is not None
    assert final.error.kind == "upstream"
    assert len(lc.terminal_failures) == 1
    assert lc.terminal_success == []


async def test_run_turn_finalizes_refusal_idle_as_refused_failure() -> None:
    """A refused turn idles as `end_turn` with no answer. Without reading
    `stop_details` it finalized as an empty success, which the chat card
    showed as "Stopped." instead of saying the request was declined."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(
                make_status_idle(
                    event_id="sevt_1",
                    stop_details={"type": "refusal", "category": "reasoning_extraction"},
                )
            ),
        ]
    ]
    lc = RecordingLifecycle()

    final = await asyncio.wait_for(
        run_turn_on_leg(fa, lifecycle=lc, now=_now),
        timeout=2.0,
    )

    assert final.termination is TerminationReason.REFUSED, f"got {final.termination}"
    assert len(lc.terminal_failures) == 1, "a refusal must finalize as a failure"
    err = lc.terminal_failures[0][1]
    assert isinstance(err, TurnError) and err.kind == "refused", f"got {err!r}"
    assert lc.terminal_success == [], "a refusal is not an empty success"


async def test_run_turn_finalizes_requires_action_idle_as_actionable_failure() -> None:
    """`requires_action` idle means the agent is paused on a tool needing
    approval. The interactive driver has no approval/resume UX -- pre-fix
    this finalizes as a blank on_terminal_success; post-fix it must finalize
    via on_terminal_failure with an actionable TurnError."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(
                make_status_idle(
                    event_id="sevt_1",
                    stop_reason=make_requires_action(event_ids=["tu_1"]),
                )
            ),
        ]
    ]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None
    assert final.error.kind == "requires_action"
    assert final.error.message == "Approvals aren't available here yet."
    assert len(lc.terminal_failures) == 1
    assert lc.terminal_success == []


async def test_run_turn_posts_user_message_after_opening_stream() -> None:
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="sevt_1", stop_reason=make_end_turn()))]
    ]
    lc = RecordingLifecycle()

    await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert fa.beta.sessions.events.stream_calls == 1
    assert len(fa.beta.sessions.events.sent_events) == 1
    sid, payload = fa.beta.sessions.events.sent_events[0]
    assert sid == "sess_1"
    assert payload == [
        {
            "type": "user.message",
            "content": [{"type": "text", "text": "hi"}],
        }
    ], "run_turn must send user.message with a text-block array"


async def test_run_turn_prepends_image_blocks_before_text_block() -> None:
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="sevt_1", stop_reason=make_end_turn()))]
    ]
    lc = RecordingLifecycle()
    image_block: BetaManagedAgentsImageBlockParam = {
        "type": "image",
        "source": {"type": "base64", "media_type": "image/png", "data": "aGk="},
    }

    await run_turn_on_leg(
        fa, user_message="what's in this image?", lifecycle=lc, now=_now, image_blocks=[image_block]
    )

    assert len(fa.beta.sessions.events.sent_events) == 1
    _, payload = fa.beta.sessions.events.sent_events[0]
    assert payload == [
        {
            "type": "user.message",
            "content": [
                image_block,
                {"type": "text", "text": "what's in this image?"},
            ],
        }
    ], "image blocks must precede the text block in the user.message content array"


async def test_run_turn_always_fires_final_render_before_terminal_success() -> None:
    """_render_once(state) must fire synchronously after the terminal event
    folds, before on_terminal_success."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="sevt_1", text="final content")),
            YieldEvent(make_status_idle(event_id="sevt_2", stop_reason=make_end_turn())),
        ]
    ]
    lc = RecordingLifecycle()

    await run_turn_on_leg(
        anthropic=_cast(fa),
        session_id="sess_1",
        user_message="hi",
        lifecycle=lc,
        cancel=asyncio.Event(),
        # Large tick interval -> no tick will fire during the turn. Only the
        # synchronous final-render guarantee can surface "final content".
        render_interval_s=60.0,
        now=_now,
        billing=_EXEMPT,
    )

    assert lc.renders, "on_render was never called; final-render guarantee violated"
    last_render = lc.renders[-1]
    assert last_render.content == [TextBlock(kind="text", text="final content")]
    assert last_render.stop_reason is not None
    assert len(lc.terminal_success) == 1


async def test_render_loop_rerenders_unchanged_state_during_a_long_tool_call() -> None:
    """A running tool call changes nothing for a long time; the render loop
    must still hand the unchanged state to on_render so the card's elapsed
    time moves, instead of leaving the card frozen until the tool returns."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_tool_use(event_id="tool", name="bash")),
            DelayThenYield(0.1, make_status_idle(event_id="idle", stop_reason=make_end_turn())),
        ]
    ]
    lc = RecordingLifecycle()

    await asyncio.wait_for(
        run_turn_on_leg(fa, lifecycle=lc, render_interval_s=0.005, now=_now),
        2,
    )

    running = [s for s in lc.renders if s.stop_reason is None and s.content]
    assert len(running) >= 3, "the unchanged running state must keep being rendered"
    assert all(s.content == running[0].content for s in running)
    assert lc.renders[-1].stop_reason is not None, "the terminal state is still rendered last"


async def test_reconnect_refolds_from_empty_and_continues_the_turn() -> None:
    """On APIConnectionError the driver replays full history, re-folds from
    empty, and reattaches. State is bit-identical to a live-only run."""
    fa = FakeAnthropic()

    pre = make_agent_message(event_id="sevt_1", text="hello ")
    mid = make_agent_message(event_id="sevt_2", text="world")
    done = make_status_idle(event_id="sevt_3", stop_reason=make_end_turn())

    # First stream yields `pre`, then raises APIConnectionError.
    # replay_events returns [pre, mid] (server has it all).
    # Second stream yields `mid` (redelivered, dedup) and `done`.
    from daimon.testing.turn_fakes import RaiseConnection

    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(pre), RaiseConnection()],
        [YieldEvent(mid), YieldEvent(done)],
    ]
    fa.beta.sessions.events.replay_events = [pre, mid]

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)
    assert final.content == [TextBlock(kind="text", text="hello world")]
    assert final.stop_reason is not None
    assert final.stop_reason.type == "end_turn"
    assert len(lc.terminal_success) == 1


async def test_reconnect_does_not_re_emit_pre_reconnect_content() -> None:
    """`prev` is NOT reset on reconnect. The diff machinery masks the
    re-delivered events."""
    fa = FakeAnthropic()
    pre = make_agent_message(event_id="sevt_1", text="before ")
    mid = make_agent_message(event_id="sevt_2", text="after")
    done = make_status_idle(event_id="sevt_3", stop_reason=make_end_turn())
    from daimon.testing.turn_fakes import RaiseConnection

    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(pre), RaiseConnection()],
        [YieldEvent(pre), YieldEvent(mid), YieldEvent(done)],  # MA redelivers pre
    ]
    fa.beta.sessions.events.replay_events = [pre]

    lc = RecordingLifecycle()
    await run_turn_on_leg(
        anthropic=_cast(fa),
        session_id="sess_1",
        user_message="hi",
        lifecycle=lc,
        cancel=asyncio.Event(),
        # Fast ticks to force renders around reconnect.
        render_interval_s=0.001,
        now=_now,
        billing=_EXEMPT,
    )

    # No render state should show text shrinking or non-monotonic content.
    prev_text_len = 0
    for rs in lc.renders:
        if rs.content and isinstance(rs.content[0], TextBlock):
            assert len(rs.content[0].text) >= prev_text_len, (
                "content went backwards; diff anchor was reset on reconnect"
            )
            prev_text_len = len(rs.content[0].text)


async def test_double_connection_error_surfaces_connection_lost() -> None:
    """Second APIConnectionError (tenacity retry exhausted) →
    TurnError(kind="connection_lost")."""
    fa = FakeAnthropic()
    from daimon.testing.turn_fakes import RaiseConnection

    fa.beta.sessions.events.stream_scripts = [
        [RaiseConnection()],
        [RaiseConnection()],
    ]
    fa.beta.sessions.events.replay_events = []

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None
    assert final.error.kind == "connection_lost"
    assert len(lc.terminal_failures) == 1
    assert isinstance(lc.terminal_failures[0][1], TurnError)


async def test_non_retryable_status_error_surfaces_upstream() -> None:
    """APIStatusError (non-429) does not retry; converts to
    TurnError(kind="upstream")."""
    fa = FakeAnthropic()
    from daimon.testing.turn_fakes import RaiseStatus

    fa.beta.sessions.events.stream_scripts = [[RaiseStatus(status_code=500)]]
    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None
    assert final.error.kind == "upstream"
    assert fa.beta.sessions.events.stream_calls == 1, "status error must not retry"


async def test_upstream_error_clears_stop_reason() -> None:
    """_finalize_upstream must clear stop_reason so callers don't loop on stale state."""
    from daimon.testing.turn_fakes import RaiseStatus

    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [[RaiseStatus(status_code=400)]]

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None
    assert final.error.kind == "upstream"
    assert final.stop_reason is None, (
        "stop_reason must be cleared on error to prevent infinite loops"
    )


async def test_rate_limit_error_populates_rate_limit_until_from_retry_after() -> None:
    from datetime import timedelta

    from daimon.testing.turn_fakes import RaiseRateLimit

    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [[RaiseRateLimit(retry_after_seconds=30.0)]]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None
    assert final.error.kind == "upstream"
    assert final.rate_limit_until == _FROZEN_NOW + timedelta(seconds=30)


async def test_inband_rate_limited_session_error_wraps_but_rate_limit_until_stays_none() -> None:
    """SDK's RateLimitedError event variant carries no retry-after. The
    reducer wraps it as TurnError(upstream); rate_limit_until remains None
    (populated only from the exception path)."""
    from .conftest import make_session_error

    fa = FakeAnthropic()
    err_event = make_session_error(event_id="e_1", message="too many")
    idle = make_status_idle(event_id="s_1", stop_reason=make_end_turn())
    fa.beta.sessions.events.stream_scripts = [[YieldEvent(err_event), YieldEvent(idle)]]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None
    assert final.error.kind == "upstream"
    assert final.rate_limit_until is None


async def test_stop_during_replay_interrupts_the_session() -> None:
    """The message was sent before the connection dropped, so the session still works on it."""
    from daimon.testing.turn_fakes import RaiseConnection

    fa = FakeAnthropic()
    # Stream 1 raises APIConnectionError; tenacity will retry.
    fa.beta.sessions.events.stream_scripts = [
        [RaiseConnection()],
        # The interrupt's own stream: the session went idle.
        [YieldEvent(make_status_idle(event_id="s", stop_reason=make_end_turn()))],
    ]
    cancel = asyncio.Event()

    # Replay is called on retry. Intercept it to set cancel before the
    # replay iterator is consumed. Note: events.list is a sync function
    # that returns an async iterator, so the replacement must also be a
    # plain `def` (not `async def`).
    original_list = fa.beta.sessions.events.list

    def _list_triggering_cancel(*, session_id: str, limit: int):
        cancel.set()
        return original_list(session_id=session_id, limit=limit)

    fa.beta.sessions.events.list = _list_triggering_cancel  # type: ignore[assignment]

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, cancel=cancel, now=_now)

    assert final.termination is TerminationReason.INTERRUPTED, "the Stop was taken"
    assert final.error is None, "a confirmed Stop is not a failure"
    sent = [ev["type"] for _sid, batch in fa.beta.sessions.events.sent_events for ev in batch]
    assert sent == ["user.message", "user.interrupt"], "the session is told to stop, once"


async def test_stop_during_a_reconnects_stream_open_interrupts_the_session() -> None:
    """Cancel observed exactly as a RECONNECT attempt's stream re-open
    resolves is now caught by the stream-open race itself (19-05), not the
    older post-open `reattach` fast-check -- a cancel arriving mid-open on a
    retry attempt is no longer silently ignored until the open resolves.
    The session is interrupted, as its message was sent before the drop, and the
    stream that opened anyway on the losing side of the race is closed."""
    from daimon.testing.turn_fakes import RaiseConnection

    fa = FakeAnthropic()
    # Attempt 1 raises APIConnectionError to enter retry. Attempt 2 opens a
    # fresh stream after replay -- intercept that open to set cancel exactly
    # as it resolves, racing the driver's own stream-open race.
    fa.beta.sessions.events.stream_scripts = [
        [RaiseConnection()],
        [YieldEvent(make_status_idle(event_id="s", stop_reason=make_end_turn()))],
        [YieldEvent(make_status_idle(event_id="ack", stop_reason=make_end_turn()))],
    ]
    cancel = asyncio.Event()
    original_stream = fa.beta.sessions.events.stream

    async def _stream_triggering_cancel(
        *, session_id: str, timeout: object = None, **kwargs: object
    ):
        result = await original_stream(session_id=session_id, timeout=timeout, **kwargs)
        # Second stream call is the reconnect attempt's re-open.
        if fa.beta.sessions.events.stream_calls == 2:
            cancel.set()
        return result

    fa.beta.sessions.events.stream = _stream_triggering_cancel  # type: ignore[assignment]

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, cancel=cancel, now=_now)

    assert final.termination is TerminationReason.INTERRUPTED, "the Stop was taken"
    assert final.error is None, "a confirmed Stop is not a failure"
    assert fa.beta.sessions.events.streams[1].closed is True, (
        "the reconnect stream opened on the losing side of the race must be closed"
    )
    sent = [ev["type"] for _sid, batch in fa.beta.sessions.events.sent_events for ev in batch]
    assert sent == ["user.message", "user.interrupt"], "the session is told to stop, once"


async def test_interrupt_before_stream_open_raises_interrupted_with_pre_stream_phase() -> None:
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="s", stop_reason=make_end_turn()))]
    ]
    cancel = asyncio.Event()
    cancel.set()  # interrupt before any work

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, cancel=cancel, now=_now)

    assert final.error is not None
    assert final.error.kind == "interrupted"
    assert fa.beta.sessions.events.stream_calls == 0


@pytest.mark.parametrize("refused", [True, False], ids=["refused", "connection_lost"])
async def test_a_send_that_fails_after_the_stop(refused: bool) -> None:
    """A refused message leaves nothing to stop; a lost reply may be a message that arrived."""
    from daimon.testing.turn_fakes import _make_request, _make_status_error

    fa = FakeAnthropic()
    events = fa.beta.sessions.events
    events.stream_scripts = [
        [BlockForever()],
        [YieldEvent(make_status_idle(event_id="ack", stop_reason=make_end_turn()))],
    ]
    cancel = asyncio.Event()
    send = events.send

    async def failing(session_id: str, *, events: list[dict[str, object]]) -> object:
        if events[0]["type"] == "user.interrupt":
            return await send(session_id, events=events)
        cancel.set()
        for _ in range(5):
            await asyncio.sleep(0)
        if refused:
            raise _make_status_error(404, "no such session")
        raise APIConnectionError(request=_make_request())

    events.send = failing  # type: ignore[method-assign]
    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, cancel=cancel, now=_now)

    assert final.termination is TerminationReason.INTERRUPTED
    sent = [ev["type"] for _sid, batch in events.sent_events for ev in batch]
    assert sent == ([] if refused else ["user.interrupt"])
    assert len(lc.terminal_failures) == (1 if refused else 0)


async def test_interrupt_mid_consume_posts_user_interrupt_and_ends_clean_on_ack() -> None:
    from daimon.testing.turn_fakes import BlockForever

    fa = FakeAnthropic()
    pre = make_agent_message(event_id="sevt_1", text="partial")
    # First stream: yield pre, then block (never terminate) so we can cancel.
    # Second stream: ack-waiter stream -- yield terminal idle.
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(pre), BlockForever()],
        [YieldEvent(make_status_idle(event_id="ack", stop_reason=make_end_turn()))],
    ]
    cancel = asyncio.Event()
    partial_consumed = asyncio.Event()

    class ConsumingLifecycle(RecordingLifecycle):
        async def on_sse_event(self, event) -> None:
            await super().on_sse_event(event)
            partial_consumed.set()

    lc = ConsumingLifecycle()

    async def _cancel_soon() -> None:
        # The case is cancellation during consumption, so wait for evidence
        # of consumption instead of racing initial send on a loaded host.
        await asyncio.wait_for(partial_consumed.wait(), timeout=5)
        cancel.set()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_cancel_soon())
        final = await run_turn_on_leg(
            fa, lifecycle=lc, cancel=cancel, interrupt_timeout_s=5.0, now=_now
        )

    # user.interrupt was posted.
    types = [ev["type"] for _sid, payload in fa.beta.sessions.events.sent_events for ev in payload]
    assert "user.interrupt" in types
    # Clean ack -> on_terminal_success.
    assert len(lc.terminal_success) == 1
    assert final.content == [TextBlock(kind="text", text="partial")]


async def test_interrupt_mid_consume_timeout_surfaces_interrupt_timeout() -> None:
    from daimon.testing.turn_fakes import BlockForever

    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [BlockForever()],
        [BlockForever()],  # ack-waiter never sees terminal idle
    ]
    cancel = asyncio.Event()
    lc = RecordingLifecycle()

    async def _cancel_soon() -> None:
        await asyncio.sleep(0.02)
        cancel.set()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_cancel_soon())
        final = await run_turn_on_leg(
            fa, lifecycle=lc, cancel=cancel, interrupt_timeout_s=0.05, now=_now
        )

    assert final.error is not None
    assert final.error.kind == "interrupt_timeout"
    assert len(lc.terminal_failures) == 1


async def test_structlog_emits_turn_started_completed_on_happy_path() -> None:
    import structlog.testing

    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="s", stop_reason=make_end_turn()))]
    ]
    lc = RecordingLifecycle()

    with structlog.testing.capture_logs() as logs:
        await run_turn_on_leg(fa, session_id="sess_42", lifecycle=lc, now=_now)

    names = [e["event"] for e in logs]
    assert "turn.started" in names
    assert "turn.completed" in names
    started = next(e for e in logs if e["event"] == "turn.started")
    assert started["session_id"] == "sess_42"
    assert started["entry"] == "run"


async def test_structlog_emits_reconnect_events_on_retry() -> None:
    import structlog.testing
    from daimon.testing.turn_fakes import RaiseConnection

    fa = FakeAnthropic()
    pre = make_agent_message(event_id="sevt_1", text="a")
    done = make_status_idle(event_id="sevt_2", stop_reason=make_end_turn())
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(pre), RaiseConnection()],
        [YieldEvent(done)],
    ]
    fa.beta.sessions.events.replay_events = [pre]
    lc = RecordingLifecycle()

    with structlog.testing.capture_logs() as logs:
        await run_turn_on_leg(fa, session_id="sess_42", lifecycle=lc, now=_now)

    names = [e["event"] for e in logs]
    assert "turn.reconnect.started" in names
    assert "turn.reconnect.completed" in names
    completed = next(e for e in logs if e["event"] == "turn.reconnect.completed")
    assert completed["replayed"] == 1


async def test_structlog_turn_rate_limited_carries_retry_after_s_and_until() -> None:
    """`turn.rate_limited` kwargs include `session_id`, `retry_after_s`,
    `until`. `retry_after_s` is the raw header value to avoid clock round-trip."""
    import structlog.testing
    from daimon.testing.turn_fakes import RaiseRateLimit

    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [[RaiseRateLimit(retry_after_seconds=30.0)]]
    lc = RecordingLifecycle()

    with structlog.testing.capture_logs() as logs:
        await run_turn_on_leg(fa, session_id="sess_42", lifecycle=lc, now=_now)

    rate_limited = next(e for e in logs if e["event"] == "turn.rate_limited")
    assert rate_limited["session_id"] == "sess_42", "session_id must be logged"
    assert rate_limited["retry_after_s"] == 30.0, (
        "retry_after_s must be the raw header value, not derived from until-now"
    )
    assert "until" in rate_limited, "until must be logged as ISO-format absolute"


async def test_reconnect_on_reused_session_two_turn_log_renders_only_current_turn() -> None:
    """Reconnect on a reused (multi-turn) session must not leak prior-turn text.

    The replay event log contains both turn-1 events (ending with status_idle)
    and the in-progress turn-2 events. The driver must scope the fold to events
    AFTER the last session.status_idle boundary so the render state only shows
    turn-2 content.
    """
    from daimon.testing.turn_fakes import RaiseConnection

    fa = FakeAnthropic()

    # Turn 1 events (prior turn — the 'reused session' history)
    t1_msg = make_agent_message(event_id="sevt_t1", text="FIRST_TURN_REPLY")
    t1_idle = make_status_idle(event_id="idle_t1", stop_reason=make_end_turn())

    # Turn 2 events (current turn — in progress when reconnect happens)
    t2_msg_partial = make_agent_message(event_id="sevt_t2a", text="SECOND_")
    t2_msg_rest = make_agent_message(event_id="sevt_t2b", text="TURN_REPLY")
    t2_idle = make_status_idle(event_id="idle_t2", stop_reason=make_end_turn())

    # First stream: yields t2_msg_partial, then drops
    # replay_events returns full session log: t1_msg + t1_idle + t2_msg_partial
    # Second stream: redelivers t2_msg_partial (dedup) + t2_msg_rest + t2_idle
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(t2_msg_partial), RaiseConnection()],
        [YieldEvent(t2_msg_partial), YieldEvent(t2_msg_rest), YieldEvent(t2_idle)],
    ]
    fa.beta.sessions.events.replay_events = [t1_msg, t1_idle, t2_msg_partial]

    lc = RecordingLifecycle()
    final = await run_turn_on_leg(
        fa, session_id="sess_reused", user_message="hi turn 2", lifecycle=lc, now=_now
    )

    from daimon.core.turn.state import TextBlock

    final_text = "".join(
        b.text
        for b in final.content
        if isinstance(b, TextBlock)  # type: ignore[union-attr]
    )
    assert "SECOND_TURN_REPLY" in final_text, "current turn content must appear in final state"
    assert "FIRST_TURN_REPLY" not in final_text, (
        "reused-session reconnect must not leak prior turn text into current turn render"
    )


async def test_run_turn_sends_system_message_after_user_message_when_blocks_given() -> None:
    """Handoff framing rides a `system.message` on the FIRST send only, and the
    live API rejects the whole batch unless it is last and directly follows the
    `user.message` — so order here is a wire contract, not a preference."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="sevt_1", stop_reason=make_end_turn()))]
    ]

    await run_turn_on_leg(
        fa,
        user_message="continue the task",
        now=_now,
        system_blocks=({"type": "text", "text": "you inherited a workspace"},),
    )

    assert len(fa.beta.sessions.events.sent_events) == 1, "one initial batch, not two sends"
    session_id, sent = fa.beta.sessions.events.sent_events[0]
    assert session_id == "sess_1"
    assert [event["type"] for event in sent] == ["user.message", "system.message"], (
        "system.message must be the final event of the batch"
    )
    assert sent[1]["content"] == [{"type": "text", "text": "you inherited a workspace"}]


async def test_run_turn_sends_only_the_user_message_when_system_blocks_are_empty() -> None:
    """The default is byte-identical to the pre-handoff single-event send."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="sevt_1", stop_reason=make_end_turn()))]
    ]

    await run_turn_on_leg(fa, now=_now)

    _, sent = fa.beta.sessions.events.sent_events[0]
    assert [event["type"] for event in sent] == ["user.message"], (
        "no system.message when no blocks were supplied"
    )


# --- #79: an MCP server failing mid-turn degrades the turn, never discards the reply ---


def _mcp_failure_event(event_id: str):  # SDK union member, inlined per guideline:testing
    from anthropic.types.beta.sessions.beta_managed_agents_mcp_authentication_failed_error import (
        BetaManagedAgentsMCPAuthenticationFailedError,
    )
    from anthropic.types.beta.sessions.beta_managed_agents_retry_status_exhausted import (
        BetaManagedAgentsRetryStatusExhausted,
    )

    from .conftest import make_session_error

    return make_session_error(
        event_id=event_id,
        error=BetaManagedAgentsMCPAuthenticationFailedError(
            type="mcp_authentication_failed_error",
            mcp_server_name="notion",
            message="MCP server 'notion' initialize failed: access forbidden",
            retry_status=BetaManagedAgentsRetryStatusExhausted(type="exhausted"),
        ),
    )


async def test_mcp_failure_then_reply_finalizes_as_success_carrying_the_failure() -> None:
    """The observed #79 sequence: MCP error at turn start, model answers with
    its other tools, clean idle. The reply must reach the lifecycle's success
    hook with the failed server named on the state."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(_mcp_failure_event("e_1")),
            YieldEvent(make_agent_message(event_id="m_1", text="done without notion")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    ]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is None, "a reply produced after an MCP failure is not a failed turn"
    assert len(lc.terminal_success) == 1, "the reply must reach on_terminal_success"
    assert lc.terminal_failures == [], "on_terminal_failure must not fire"
    assert [f.server_name for f in final.mcp_failures] == ["notion"]


async def test_mcp_failure_with_no_output_finalizes_as_failure_naming_the_server() -> None:
    """MA's `exhausted` means this turn is dead. With nothing produced the
    turn is a failure, and the error names the server instead of a bare
    upstream message."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(_mcp_failure_event("e_1")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    ]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None and final.error.kind == "upstream"
    assert "'notion'" in final.error.message, "the failure must name the MCP server"
    assert "access forbidden" in final.error.message, "MA's detail must survive"
    assert len(lc.terminal_failures) == 1, "an empty turn after MCP failure is a failure"


def _retrying_overloaded_event(event_id: str):  # SDK union member, inlined per guideline:testing
    from anthropic.types.beta.sessions.beta_managed_agents_model_overloaded_error import (
        BetaManagedAgentsModelOverloadedError,
    )
    from anthropic.types.beta.sessions.beta_managed_agents_retry_status_retrying import (
        BetaManagedAgentsRetryStatusRetrying,
    )

    from .conftest import make_session_error

    return make_session_error(
        event_id=event_id,
        error=BetaManagedAgentsModelOverloadedError(
            type="model_overloaded_error",
            message="overloaded",
            retry_status=BetaManagedAgentsRetryStatusRetrying(type="retrying"),
        ),
    )


async def test_retrying_error_that_never_settles_and_produces_nothing_is_a_failure() -> None:
    """MA said `retrying`, then went idle without a settled copy or any
    output. The kept-aside error is surfaced instead of a blank success."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(_retrying_overloaded_event("e_1")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    ]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None and "overloaded" in final.error.message
    assert len(lc.terminal_failures) == 1, "an empty turn after a retrying error is a failure"


async def test_retrying_error_behind_a_partial_answer_fails_when_ma_says_retries_exhausted() -> (
    None
):
    """A partial paragraph, a `retrying` error, then idle with MA's own
    `retries_exhausted`: the truncated text must not pass as a finished answer."""
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="m_1", text="Here is the first half")),
            YieldEvent(_retrying_overloaded_event("e_1")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_retries_exhausted())),
        ]
    ]
    lc = RecordingLifecycle()

    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)

    assert final.error is not None and "overloaded" in final.error.message
    assert len(lc.terminal_failures) == 1, "retries ran out behind the partial text"


# --- 2026-10-26: a sandbox package install timeout the session survives ---

_PACKAGE_MESSAGE = (
    "Package installation failed: pip ran out of time before installing typst, duckdb, pyarrow."
)


def _unknown_error_event(event_id: str, message: str, *, retry: str = "exhausted"):
    from anthropic.types.beta.sessions.beta_managed_agents_retry_status_exhausted import (
        BetaManagedAgentsRetryStatusExhausted,
    )
    from anthropic.types.beta.sessions.beta_managed_agents_retry_status_terminal import (
        BetaManagedAgentsRetryStatusTerminal,
    )
    from anthropic.types.beta.sessions.beta_managed_agents_unknown_error import (
        BetaManagedAgentsUnknownError,
    )

    from .conftest import make_session_error

    status = (
        BetaManagedAgentsRetryStatusTerminal(type="terminal")
        if retry == "terminal"
        else BetaManagedAgentsRetryStatusExhausted(type="exhausted")
    )
    return make_session_error(
        event_id=event_id,
        error=BetaManagedAgentsUnknownError(
            type="unknown_error", message=message, retry_status=status
        ),
    )


async def _run_scripted_turn(events: list[StreamAction]) -> tuple[TurnState, RecordingLifecycle]:
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [events]
    lc = RecordingLifecycle()
    final = await run_turn_on_leg(fa, lifecycle=lc, now=_now)
    return final, lc


async def test_package_install_failure_then_answer_completes_and_warns() -> None:
    """The session kept running and answered: the turn is not failed, and the
    operator still sees the degraded environment in the log."""
    with capture_logs() as logs:
        final, lc = await _run_scripted_turn(
            [
                YieldEvent(_unknown_error_event("e_1", _PACKAGE_MESSAGE)),
                YieldEvent(make_agent_message(event_id="m_1", text="here is the answer")),
                YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
            ]
        )

    assert final.error is None
    assert final.termination == TerminationReason.COMPLETED
    assert len(lc.terminal_success) == 1 and lc.terminal_failures == []
    degraded = [entry for entry in logs if entry["event"] == "turn.environment_degraded"]
    assert [(entry["session_id"], entry["message"]) for entry in degraded] == [
        ("sess_1", _PACKAGE_MESSAGE)
    ]
    assert degraded[0]["log_level"] == "warning"
    assert not [entry for entry in logs if entry["event"] == "turn.failed"]


async def test_package_install_failure_with_no_content_fails_with_the_package_message() -> None:
    final, lc = await _run_scripted_turn(
        [
            YieldEvent(_unknown_error_event("e_1", _PACKAGE_MESSAGE)),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    )

    assert final.error is not None and final.error.kind == "upstream"
    assert final.error.message == _PACKAGE_MESSAGE
    assert final.termination == TerminationReason.UPSTREAM
    assert len(lc.terminal_failures) == 1 and lc.terminal_success == []


async def test_package_install_failure_with_only_tool_use_fails_with_the_package_message() -> None:
    """A tool call is not an answer: without text the package error stays the turn's."""
    final, lc = await _run_scripted_turn(
        [
            YieldEvent(_unknown_error_event("e_1", _PACKAGE_MESSAGE)),
            YieldEvent(make_tool_use(event_id="t_1", name="bash")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    )

    assert final.error is not None and final.error.message == _PACKAGE_MESSAGE
    assert len(lc.terminal_failures) == 1 and lc.terminal_success == []


async def test_package_install_failure_behind_retries_exhausted_fails() -> None:
    final, lc = await _run_scripted_turn(
        [
            YieldEvent(_unknown_error_event("e_1", _PACKAGE_MESSAGE)),
            YieldEvent(make_agent_message(event_id="m_1", text="partial")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_retries_exhausted())),
        ]
    )

    assert final.error is not None and final.error.message == _PACKAGE_MESSAGE
    assert len(lc.terminal_failures) == 1


async def test_terminal_package_install_failure_stays_fatal_despite_an_answer() -> None:
    final, lc = await _run_scripted_turn(
        [
            YieldEvent(_unknown_error_event("e_1", _PACKAGE_MESSAGE, retry="terminal")),
            YieldEvent(make_agent_message(event_id="m_1", text="answer")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    )

    assert final.error is not None and final.error.message == _PACKAGE_MESSAGE
    assert len(lc.terminal_failures) == 1


async def test_other_exhausted_unknown_error_still_fails_a_turn_that_answers() -> None:
    """No broad suppression: only the package-install message is set aside."""
    other = "Sandbox crashed"
    final, lc = await _run_scripted_turn(
        [
            YieldEvent(_unknown_error_event("e_1", other)),
            YieldEvent(make_agent_message(event_id="m_1", text="answer")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    )

    assert final.error is not None and final.error.message == other
    assert len(lc.terminal_failures) == 1


async def test_another_error_after_a_package_install_failure_keeps_the_turn_failed() -> None:
    final, lc = await _run_scripted_turn(
        [
            YieldEvent(_unknown_error_event("e_1", _PACKAGE_MESSAGE)),
            YieldEvent(make_agent_message(event_id="m_1", text="answer")),
            YieldEvent(_unknown_error_event("e_2", "Sandbox crashed")),
            YieldEvent(make_status_idle(event_id="s_1", stop_reason=make_end_turn())),
        ]
    )

    assert final.error is not None and final.error.message == "Sandbox crashed"
    assert len(lc.terminal_failures) == 1


async def test_driver_acknowledges_only_after_final_delivery():
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="sevt_1", text="answer")),
            YieldEvent(make_status_idle(event_id="sevt_2", stop_reason=make_end_turn())),
        ]
    ]
    phases = []

    class SignalingLifecycle(RecordingLifecycle):
        async def on_acknowledgment(self, phase):
            if phase == "done":
                assert len(self.terminal_success) == 1
            else:
                assert not self.terminal_success
                assert len(fa.beta.sessions.events.sent_events) == 1
            phases.append(phase)

    await run_turn_on_leg(fa, lifecycle=SignalingLifecycle(), render_interval_s=0.05)
    assert phases == ["accepted", "done"]
