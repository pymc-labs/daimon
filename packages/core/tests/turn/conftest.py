"""Factories for building SDK Managed Agents events in turn tests.

Kept test-only and minimal — promoting these to a package-level helper
would re-introduce a translation shim between test and production code.
Only the shapes the reducer tests actually need.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from types import CodeType
from typing import Literal

import pytest
from anthropic.types.beta.sessions.beta_managed_agents_agent_custom_tool_use_event import (
    BetaManagedAgentsAgentCustomToolUseEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_mcp_tool_result_event import (
    BetaManagedAgentsAgentMCPToolResultEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_mcp_tool_use_event import (
    BetaManagedAgentsAgentMCPToolUseEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_message_event import (
    BetaManagedAgentsAgentMessageEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_tool_result_event import (
    BetaManagedAgentsAgentToolResultEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_tool_result_event import (
    Content as ToolResultContent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_tool_use_event import (
    BetaManagedAgentsAgentToolUseEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_model_overloaded_error import (
    BetaManagedAgentsModelOverloadedError,
)
from anthropic.types.beta.sessions.beta_managed_agents_model_rate_limited_error import (
    BetaManagedAgentsModelRateLimitedError,
)
from anthropic.types.beta.sessions.beta_managed_agents_retry_status_terminal import (
    BetaManagedAgentsRetryStatusTerminal,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_end_turn import (
    BetaManagedAgentsSessionEndTurn,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_error_event import (
    BetaManagedAgentsSessionErrorEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_error_event import (
    Error as SessionError,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_requires_action import (
    BetaManagedAgentsSessionRequiresAction,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_retries_exhausted import (
    BetaManagedAgentsSessionRetriesExhausted,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import (
    BetaManagedAgentsSessionStatusIdleEvent,
    StopReason,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_status_terminated_event import (
    BetaManagedAgentsSessionStatusTerminatedEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_text_block import (
    BetaManagedAgentsTextBlock,
)
from anthropic.types.beta.sessions.beta_managed_agents_user_custom_tool_result_event import (
    BetaManagedAgentsUserCustomToolResultEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_user_tool_confirmation_event import (
    BetaManagedAgentsUserToolConfirmationEvent,
)
from daimon.core.turn import driver, run
from daimon.core.turn.io import MuxTurnIO, TurnStream
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.state import TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.testing.db import statements
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.ids import ThreadRef
from mux.state.lease import Slot
from mux.state.store import released_successor

_T = datetime(2026, 1, 1, tzinfo=UTC)


def make_agent_message(*, event_id: str, text: str) -> BetaManagedAgentsAgentMessageEvent:
    return BetaManagedAgentsAgentMessageEvent(
        id=event_id,
        type="agent.message",
        content=[BetaManagedAgentsTextBlock(type="text", text=text)],
        processed_at=_T,
    )


def make_tool_use(
    *,
    event_id: str,
    name: str,
    input: dict[str, object] | None = None,
    evaluated_permission: Literal["allow", "ask", "deny"] | None = None,
) -> BetaManagedAgentsAgentToolUseEvent:
    return BetaManagedAgentsAgentToolUseEvent(
        id=event_id,
        type="agent.tool_use",
        name=name,
        input=input or {},
        evaluated_permission=evaluated_permission,
        processed_at=_T,
    )


def make_custom_tool_use(
    *, event_id: str, name: str, input: dict[str, object] | None = None
) -> BetaManagedAgentsAgentCustomToolUseEvent:
    return BetaManagedAgentsAgentCustomToolUseEvent(
        id=event_id,
        type="agent.custom_tool_use",
        name=name,
        input=input or {},
        processed_at=_T,
    )


def make_mcp_tool_use(
    *,
    event_id: str,
    name: str,
    mcp_server_name: str,
    input: dict[str, object] | None = None,
    evaluated_permission: Literal["allow", "ask", "deny"] | None = None,
) -> BetaManagedAgentsAgentMCPToolUseEvent:
    return BetaManagedAgentsAgentMCPToolUseEvent(
        id=event_id,
        type="agent.mcp_tool_use",
        name=name,
        input=input or {},
        mcp_server_name=mcp_server_name,
        evaluated_permission=evaluated_permission,
        processed_at=_T,
    )


def make_tool_result(
    *,
    event_id: str,
    tool_use_id: str,
    text: str | None = None,
    content: list[ToolResultContent] | None = None,
    is_error: bool | None = False,
) -> BetaManagedAgentsAgentToolResultEvent:
    if content is None:
        content = [BetaManagedAgentsTextBlock(type="text", text=text or "")]
    return BetaManagedAgentsAgentToolResultEvent(
        id=event_id,
        type="agent.tool_result",
        tool_use_id=tool_use_id,
        content=content,
        is_error=is_error,
        processed_at=_T,
    )


def make_mcp_tool_result(
    *,
    event_id: str,
    mcp_tool_use_id: str,
    text: str | None = None,
    content: list[ToolResultContent] | None = None,
    is_error: bool | None = False,
) -> BetaManagedAgentsAgentMCPToolResultEvent:
    if content is None:
        content = [BetaManagedAgentsTextBlock(type="text", text=text or "")]
    return BetaManagedAgentsAgentMCPToolResultEvent(
        id=event_id,
        type="agent.mcp_tool_result",
        mcp_tool_use_id=mcp_tool_use_id,
        content=content,
        is_error=is_error,
        processed_at=_T,
    )


def make_custom_tool_result(
    *,
    event_id: str,
    custom_tool_use_id: str,
    text: str | None = None,
    content: list[ToolResultContent] | None = None,
    is_error: bool | None = False,
) -> BetaManagedAgentsUserCustomToolResultEvent:
    if content is None:
        content = [BetaManagedAgentsTextBlock(type="text", text=text or "")]
    return BetaManagedAgentsUserCustomToolResultEvent(
        id=event_id,
        type="user.custom_tool_result",
        custom_tool_use_id=custom_tool_use_id,
        content=content,
        is_error=is_error,
        processed_at=_T,
    )


def make_status_idle(
    *,
    event_id: str,
    stop_reason: StopReason | None = None,
    stop_details: object = None,
) -> BetaManagedAgentsSessionStatusIdleEvent:
    """`stop_details` is not modelled by the pinned SDK; it validates as an extra field."""
    if stop_reason is None:
        stop_reason = BetaManagedAgentsSessionEndTurn(type="end_turn")
    raw: dict[str, object] = {
        "id": event_id,
        "type": "session.status_idle",
        "stop_reason": stop_reason.model_dump(mode="json"),
        "processed_at": _T,
    }
    if stop_details is not None:
        raw["stop_details"] = stop_details
    return BetaManagedAgentsSessionStatusIdleEvent.model_validate(raw)


def make_tool_confirmation(
    *, event_id: str, tool_use_id: str, result: Literal["allow", "deny"] = "allow"
) -> BetaManagedAgentsUserToolConfirmationEvent:
    """MA's echo of a `user.tool_confirmation` it has taken."""
    return BetaManagedAgentsUserToolConfirmationEvent(
        id=event_id,
        type="user.tool_confirmation",
        tool_use_id=tool_use_id,
        result=result,
        processed_at=_T,
    )


def make_requires_action(*, event_ids: list[str]) -> BetaManagedAgentsSessionRequiresAction:
    return BetaManagedAgentsSessionRequiresAction(type="requires_action", event_ids=event_ids)


def make_retries_exhausted() -> BetaManagedAgentsSessionRetriesExhausted:
    return BetaManagedAgentsSessionRetriesExhausted(type="retries_exhausted")


def make_end_turn() -> BetaManagedAgentsSessionEndTurn:
    return BetaManagedAgentsSessionEndTurn(type="end_turn")


def make_status_terminated(*, event_id: str) -> BetaManagedAgentsSessionStatusTerminatedEvent:
    return BetaManagedAgentsSessionStatusTerminatedEvent(
        id=event_id, type="session.status_terminated", processed_at=_T
    )


def make_session_error(
    *, event_id: str, error: SessionError | None = None, message: str = "rate limited"
) -> BetaManagedAgentsSessionErrorEvent:
    if error is None:
        error = BetaManagedAgentsModelRateLimitedError(
            type="model_rate_limited_error",
            message=message,
            retry_status=BetaManagedAgentsRetryStatusTerminal(type="terminal"),
        )
    return BetaManagedAgentsSessionErrorEvent(
        id=event_id, type="session.error", error=error, processed_at=_T
    )


def make_overloaded_error(*, message: str = "overloaded") -> BetaManagedAgentsModelOverloadedError:
    return BetaManagedAgentsModelOverloadedError(
        type="model_overloaded_error",
        message=message,
        retry_status=BetaManagedAgentsRetryStatusTerminal(type="terminal"),
    )


CancelMode = Literal["driver", "prepared", "parent"]


class TurnCancelProbe:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.monkeypatch = monkeypatch
        self.driver_timeout: asyncio.Timeout | None = None
        self.prepared_timeout: asyncio.Timeout | None = None
        self.guard: asyncio.Timeout | None = None
        self.parent: asyncio.Task[object] | None = None
        self.tasks: dict[str, list[asyncio.Task[object]]] = {}
        self.target: asyncio.Task[object] | None = None
        self.fires = 0
        self.samples: list[tuple[bool, int, bool, int]] = []
        self.loop_errors: list[dict[str, object]] = []
        self.opened: list[TurnStream] = []
        self.close_started: list[int] = []
        self.close_finished: list[int] = []

    def install_timers(self, *, guard_code: CodeType | None = None) -> None:
        enter = asyncio.Timeout.__aenter__

        async def capture(timer: asyncio.Timeout) -> asyncio.Timeout:
            entered = await enter(timer)
            caller = sys._getframe(1)
            if caller.f_code is guard_code:
                assert self.guard is None, "only one contract guard should enter"
                self.guard = timer
            code = caller.f_code
            if code is asyncio.wait_for.__code__:
                assert caller.f_back is not None, "wait_for should have a caller"
                code = caller.f_back.f_code
            if code is driver.run_turn.__code__:
                assert self.driver_timeout is None, "only one driver deadline should enter"
                self.driver_timeout = timer
            elif (
                code.co_filename == run.run_prepared_turn_impl.__code__.co_filename
                and code.co_qualname == "run_prepared_turn_impl.<locals>._run_within_ceiling"
            ):
                assert self.prepared_timeout is None, "only one prepared deadline should enter"
                self.prepared_timeout = timer
            else:
                return entered
            self.parent = asyncio.current_task()
            assert self.parent is not None, "the deadline should own the turn task"
            timer.reschedule(None)
            return entered

        self.monkeypatch.setattr(asyncio.Timeout, "__aenter__", capture)

    def install_tasks(
        self, select: Callable[[str, asyncio.Task[object]], None] | None = None
    ) -> None:
        create_task = asyncio.create_task

        def record(coro, *, name=None, **kwargs):
            task = create_task(coro, name=name, **kwargs)
            if name is not None and name.startswith("turn."):
                self.tasks.setdefault(name, []).append(task)
                if select is not None:
                    select(name, task)
            return task

        self.monkeypatch.setattr(asyncio, "create_task", record)

    def arm(self, task: asyncio.Task[object], *, mode: CancelMode) -> None:
        cancel = task.cancel

        def one_shot(*args, **kwargs):
            self.monkeypatch.setattr(task, "cancel", cancel)
            self.fire(task, mode=mode)
            return cancel(*args, **kwargs)

        self.monkeypatch.setattr(task, "cancel", one_shot)

    def fire(self, task: asyncio.Task[object], *, mode: CancelMode) -> None:
        self.target = task
        self.fires += 1
        assert not task.done(), "the selected child must still be pending"
        parent = self.parent
        assert parent is not None, "the selected turn must have started"
        loop = asyncio.get_running_loop()
        timer = None
        if mode == "parent":
            loop.call_soon(parent.cancel, "outside")
        else:
            timer = self.driver_timeout if mode == "driver" else self.prepared_timeout
            assert timer is not None, "the selected deadline must have entered"
            timer.reschedule(loop.time() - 1)

        def sample() -> None:
            self.samples.append(
                (
                    timer is not None and timer.expired(),
                    parent.cancelling(),
                    task.done(),
                    task.cancelling(),
                )
            )

        loop.call_soon(sample)

    def track_stream(self, stream: TurnStream) -> TurnStream:
        index = len(self.opened)
        self.opened.append(stream)
        close = stream.close

        async def record_close() -> None:
            self.close_started.append(index)
            await close()
            self.close_finished.append(index)

        self.monkeypatch.setattr(stream, "close", record_close)
        return stream

    def install_streams(self) -> None:
        open_stream = MuxTurnIO.open_stream

        async def record_open(io: MuxTurnIO, *, read_timeout_s: float) -> TurnStream:
            return self.track_stream(await open_stream(io, read_timeout_s=read_timeout_s))

        self.monkeypatch.setattr(MuxTurnIO, "open_stream", record_open)

    async def checkpoint(self) -> None:
        event = asyncio.Event()
        asyncio.get_running_loop().call_soon(event.set)
        await event.wait()

    async def assert_clean(self) -> None:
        await self.checkpoint()
        pending = [name for name, tasks in self.tasks.items() for task in tasks if not task.done()]
        assert pending == [], "owned tasks should be done"
        assert not self.loop_errors, self.loop_errors

    def assert_join(self, *, mode: CancelMode = "driver") -> None:
        assert self.fires == 1, "the cancellation should fire once"
        assert self.samples == [(mode != "parent", 1, False, 1)]
        assert self.target is not None and self.target.done(), "the selected child should finish"

    def assert_ceiling(self, state: TurnState, lifecycle: RecordingLifecycle) -> None:
        assert state.termination is TerminationReason.CEILING, state
        assert state.error is not None and state.error.kind == "ceiling", state.error
        assert lifecycle.terminal_failures == [(state, state.error)]
        assert lifecycle.terminal_failures[0][0] is state
        assert lifecycle.terminal_success == []
        assert lifecycle.interrupts == []
        assert self.driver_timeout is not None and self.driver_timeout.expired()

    async def assert_outside_cancel(
        self, turn: Awaitable[TurnState], lifecycle: RecordingLifecycle, *, message: str = "outside"
    ) -> None:
        async def run_turn() -> TurnState:
            return await turn

        async with asyncio.timeout(5):
            self.parent = asyncio.create_task(run_turn())
            with pytest.raises(asyncio.CancelledError) as caught:
                await self.parent
        assert caught.value.args == (message,)
        assert lifecycle.terminal_success == []
        assert lifecycle.terminal_failures == []
        assert lifecycle.interrupts == []


def future_deadline() -> datetime:
    return datetime.now(UTC) + timedelta(seconds=30)


@pytest.fixture
async def turn_cancel_probe(monkeypatch: pytest.MonkeyPatch):
    probe = TurnCancelProbe(monkeypatch)
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: probe.loop_errors.append(context))
    try:
        yield probe
    finally:
        loop.set_exception_handler(previous)


async def statement_counts(
    request: ProviderPreparationRequest, prepare: Callable[[], Awaitable[object]]
) -> dict[str, tuple[int, int]]:
    """The reads and the writes of one ordinary preparation: in a free slot, of the
    conversation it then goes on with, and after that one was released."""
    revision, store = request.admission.backend_revision, request.deps.state_store
    assert revision is not None and store is not None
    thread = ThreadRef(channel=revision.channel, thread_id=request.thread_id)
    slot = Slot(thread=thread, account_id=request.scope.account_id)
    counts: dict[str, tuple[int, int]] = {}
    for state in ("fresh", "reused", "released"):
        if state == "released":
            live = await store.get_binding(slot)
            assert live is not None
            await store.put_binding(
                released_successor(live, released_at=datetime.now(UTC)),
                expected_generation=live.generation,
            )
        with statements(request.deps.sessionmaker.kw["bind"]) as sent:
            await prepare()
        reads = sum(statement.lstrip().startswith("SELECT") for statement in sent)
        counts[state] = (reads, len(sent) - reads)
    return counts
