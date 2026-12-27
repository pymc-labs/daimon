"""A signed-in app gets an answer, with the handle, before it gives up on the request."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from time import monotonic
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.tools import _agent_chat_safety as safety
from daimon.adapters.mcp.tools import _hub_budget, agent_chat, hub
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.requests import Request
from starlette.types import Receive, Scope, Send

from packages.adapters.mcp.tests.harness import QuietFeed

from .test_hub_tool_safety import (
    _SESSION as _PAUSED_HANDLE,
)
from .test_hub_tool_safety import (
    _drain,
    _hub,
    _payload,
)
from .test_tool_wrappers import _TOKEN, _hub_app
from .test_turn_parity import _call_tool


@pytest.fixture
def short_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 50 and 5 seconds, as 1.5 and 0.2."""
    monkeypatch.setattr(hub, "HUB_REQUEST_S", 1.5, raising=False)
    monkeypatch.setattr(hub, "HUB_FINISH_S", 0.2, raising=False)


@pytest.fixture
async def time_up(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[asyncio.Event]:
    """Set it and the request is out of time. Until then the full 50 seconds stand, so a busy
    machine cannot run out before the work begins, and no test waits for the clock."""
    up = asyncio.Event()
    in_time, ask = hub.in_time, hub._ask_impl
    expiring: list[asyncio.Task[None]] = []

    async def in_time_until_up(task: asyncio.Task[Any], budget: _hub_budget.Budget) -> bool:
        assert 0 < budget.left() <= hub.HUB_REQUEST_S
        waiting = asyncio.create_task(up.wait())
        try:
            async with hang_limit("the request to finish or run out of time"):
                await asyncio.wait({task, waiting}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            waiting.cancel()
        return await in_time(task, _hub_budget.Budget(wait_until=0.0, answer_by=0.0))

    async def ask_briefly(*args: Any, deadline: float, **kwargs: Any) -> agent_chat.AskResult:
        assert 0 < deadline - monotonic() <= hub.HUB_WAIT_S
        return await ask(*args, deadline=monotonic() + 0.1, **kwargs)

    def timeout_when_up(delay: float) -> asyncio.Timeout:
        assert 0 < delay <= hub.HUB_REQUEST_S
        cut = asyncio.timeout(delay)

        async def expire() -> None:
            await up.wait()
            cut.reschedule(asyncio.get_running_loop().time())

        expiring.append(asyncio.create_task(expire()))
        return cut

    monkeypatch.setattr(hub, "in_time", in_time_until_up)
    monkeypatch.setattr(hub, "_ask_impl", ask_briefly)
    monkeypatch.setattr(hub, "asyncio", SimpleNamespace(timeout=timeout_when_up))
    yield up
    for task in expiring:
        task.cancel()


async def test_time_up_waits_for_the_signal_after_ten_seconds_of_loop_time(
    time_up: asyncio.Event,
) -> None:
    blocked = asyncio.Event()
    task = asyncio.create_task(blocked.wait())
    budget = _hub_budget.Budget(
        wait_until=monotonic() + hub.HUB_REQUEST_S,
        answer_by=monotonic() + hub.HUB_REQUEST_S,
    )
    try:
        with stopped_clock() as clock:
            waiting = asyncio.create_task(hub.in_time(task, budget))
            await clock.advance(11)
            assert not waiting.done(), "the fixture invented a timeout before the signal"
            time_up.set()
            assert await clock.finish(waiting) is False
    finally:
        time_up.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_ask_hands_back_the_handle_before_the_app_gives_up(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    time_up: asyncio.Event,
) -> None:
    async def started(*_args: Any, **_kwargs: Any) -> dict[str, str]:
        return {
            "handle": "ses_slow",
            "turn_event_id": "evt",
            "turn_started_at": datetime.now(UTC).isoformat(),
        }

    async def still_running(*_args: Any, **_kwargs: Any) -> SimpleNamespace:
        return SimpleNamespace(status="running", hint=None)

    monkeypatch.setattr(agent_chat, "_start_turn_impl", started)
    monkeypatch.setattr(agent_chat, "_get_session_impl", still_running)
    monkeypatch.setattr(agent_chat, "TurnFeed", lambda *_: QuietFeed(lambda: asyncio.sleep(0.01)))
    mcp, daimon_id, _ = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    app.add_middleware(_hub_budget.StampArrival)

    answer = await asyncio.wait_for(
        _call_tool(
            app, "/mcp", _TOKEN, name="ask", arguments={"daimon_id": daimon_id, "message": "hi"}
        ),
        timeout=5,
    )

    result = answer["result"]
    assert not result.get("isError"), result
    said = result["structuredContent"]
    assert (said["handle"], said["status"]) == ("ses_slow", "running"), said
    assert "await_turn" in result["content"][0]["text"], "it says what to call next"


@pytest.fixture
async def tool_call(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> Callable[..., Awaitable[dict[str, Any]]]:
    mcp, daimon_id, _ = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)
    app.add_middleware(_hub_budget.StampArrival)

    async def call(name: str, **arguments: Any) -> dict[str, Any]:
        answer = await _call_tool(
            app, "/mcp", _TOKEN, name=name, arguments={"daimon_id": daimon_id, **arguments}
        )
        result = answer["result"]
        assert not result.get("isError"), result
        return result["structuredContent"]

    return call


@pytest.mark.parametrize(
    ("tool", "handle", "impl"),
    [
        ("ask", None, "_start_turn_impl"),
        ("start_turn", None, "_start_turn_impl"),
        ("ask", "ses_slow", "_continue_turn_impl"),
        ("continue_turn", "ses_slow", "_continue_turn_impl"),
    ],
)
async def test_a_slow_start_or_send_outlives_the_response(
    tool_call: Callable[..., Awaitable[dict[str, Any]]],
    monkeypatch: pytest.MonkeyPatch,
    time_up: asyncio.Event,
    tool: str,
    handle: str | None,
    impl: str,
) -> None:
    release = asyncio.Event()
    work: list[asyncio.Task[Any]] = []

    async def send(*_args: Any, **_kwargs: Any) -> dict[str, str]:
        task = asyncio.current_task()
        assert task is not None
        work.append(task)
        time_up.set()
        await release.wait()
        return {
            "handle": handle or "ses_new",
            "turn_event_id": "evt",
            "turn_started_at": datetime.now(UTC).isoformat(),
        }

    monkeypatch.setattr(agent_chat if tool == "ask" else hub, impl, send)
    if tool == "ask":
        monkeypatch.setattr(
            agent_chat,
            "_get_session_impl",
            AsyncMock(return_value=SimpleNamespace(status="running")),
        )
        monkeypatch.setattr(agent_chat, "TurnFeed", lambda *_: QuietFeed())

    try:
        extra = {} if handle is None else {"handle": handle}
        result = await tool_call(tool, message="hi", **extra)
        assert result["status"] == ("starting" if handle is None else "running"), result
        assert result.get("handle") == handle, result
        hint = result["message"] if tool == "ask" else result["hint"]
        assert ("list_my_sessions" if handle is None else "still taking your message") in hint
        if handle is not None:
            assert "Wait a moment" in hint
            assert "list_events" in hint
            assert "send it again only if your message isn't there" in hint
        assert len(work) == 1
        assert not work[0].done()
    finally:
        release.set()
        if work:
            async with hang_limit("the slow send to finish after release"):
                await asyncio.gather(*work)
    assert len(work) == 1


async def test_a_finished_ask_keeps_its_reply_shape(
    tool_call: Callable[..., Awaitable[dict[str, Any]]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        hub,
        "_ask_impl",
        AsyncMock(return_value=agent_chat.AskResult(handle="ses_done", message="hi")),
    )
    assert await tool_call("ask", message="hi") == {
        "handle": "ses_done",
        "message": "hi",
        "chart_urls": [],
    }


async def test_ask_on_another_provider_uses_the_absolute_deadline(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    from packages.adapters.mcp.tests.tools.test_agent_chat import _chat_world

    gate = asyncio.Event()
    runtime, auth, _ = await _chat_world(db_session_factory, monkeypatch, gate=gate)
    engine = runtime.agent_chats
    assert engine is not None
    try:
        with pytest.raises(agent_chat.AskStillRunning) as error:
            await agent_chat._ask_impl(runtime, auth, "hi", deadline=monotonic() - 0.01)
        assert error.value.handle.startswith("chat_")
    finally:
        gate.set()
        await engine.wait()


@pytest.mark.parametrize("provider", ["claude", "other"])
@pytest.mark.parametrize("hanging_read", [False, True])
async def test_await_turn_keeps_the_callers_cursor(
    tool_call: Callable[..., Awaitable[dict[str, Any]]],
    monkeypatch: pytest.MonkeyPatch,
    short_request: None,
    provider: str,
    hanging_read: bool,
) -> None:
    after = "caller_cursor"
    if provider == "claude":
        handle = "ses_slow"
        monkeypatch.setattr(
            agent_chat, "TurnFeed", lambda *_: QuietFeed(lambda: asyncio.sleep(0.01))
        )
        monkeypatch.setattr(
            agent_chat, "_newest_turn", AsyncMock(return_value=agent_chat._NOT_LISTED)
        )
        module_read = "_get_session_impl"
        running = SimpleNamespace(status="running")
    else:
        handle = "chat_00000000-0000-0000-0000-000000000001"
        monkeypatch.setattr(hub, "_verify_account_owns_session", AsyncMock())
        module_read = "_chat_news"
        running = agent_chat.TurnNews(handle=handle, status="running", cursor=after)

    async def read(*_args: Any, **_kwargs: Any) -> object:
        if hanging_read:
            await asyncio.Event().wait()
        return running

    monkeypatch.setattr(agent_chat, module_read, read)
    result = await tool_call("await_turn", handle=handle, after=after)
    assert (result["status"], result["cursor"], result["messages"]) == ("running", after, [])


@pytest.mark.parametrize("wait_seconds", [0.0, 45.0], ids=["read-only", "resume"])
async def test_await_turn_preserves_only_a_requested_resume(
    db_session: AsyncSession,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    time_up: asyncio.Event,
    wait_seconds: float,
) -> None:
    monkeypatch.setattr(safety, "_REOPEN_S", 0.01)
    monkeypatch.setattr(safety, "_CATCH_UP_GAP_S", 0.001)
    # The fixture has no live stream for the waiting caller.
    monkeypatch.setattr(agent_chat, "TurnFeed", lambda *_: QuietFeed())
    app, daimon_id, paused, _ = await _hub(
        db_session, db_nullpool_engine, owner_is_caller=True, recorded=True
    )
    release = asyncio.Event()
    resumes: list[asyncio.Task[Any]] = []
    original = hub._continue_turn_impl

    async def resume(*args: Any, **kwargs: Any) -> dict[str, str]:
        task = asyncio.current_task()
        assert task is not None
        resumes.append(task)
        time_up.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(hub, "_continue_turn_impl", resume)
    after = "caller_cursor"
    try:
        result = _payload(
            await call_mcp_tool(
                app,
                token=_TOKEN,
                name="await_turn",
                arguments={
                    "daimon_id": daimon_id,
                    "handle": _PAUSED_HANDLE,
                    "wait_seconds": wait_seconds,
                    "after": after,
                },
            )
        )
        assert not result.get("isError"), result
        news = result["structuredContent"]
        assert paused.sent == []
        if wait_seconds == 0:
            assert news["status"] == "paused"
            assert resumes == []
        else:
            assert (news["status"], news["cursor"]) == ("running", after)
            assert len(resumes) == 1
            assert not resumes[0].done()
    finally:
        release.set()
        if resumes:
            await asyncio.wait_for(asyncio.gather(*resumes), timeout=2)
            await _drain()

    assert [(e["type"], e.get("result")) for e in paused.sent] == (
        [] if wait_seconds == 0 else [("user.tool_confirmation", "deny")]
    )


async def test_budget_counts_time_before_the_tool_runs(
    monkeypatch: pytest.MonkeyPatch, short_request: None
) -> None:
    async def app(scope: Scope, _receive: Receive, _send: Send) -> None:
        assert before <= scope[_hub_budget.ARRIVED] <= monotonic()
        # Age the stamp before asking for the same budget a tool sees.
        scope[_hub_budget.ARRIVED] = monotonic() - 1.4
        monkeypatch.setattr(_hub_budget, "get_http_request", lambda: Request(scope))
        budget = _hub_budget.request_budget(hub.HUB_REQUEST_S, hub.HUB_FINISH_S)
        assert budget.wait_left() == 0.0
        assert 0 < budget.left() <= 0.1

    before = monotonic()
    await _hub_budget.StampArrival(app)({"type": "http"}, AsyncMock(), AsyncMock())
