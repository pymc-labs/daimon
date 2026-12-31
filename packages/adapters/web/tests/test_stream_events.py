"""The web reply view of a turn state, and the events between two views."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock

from daimon.adapters.web.lifecycle import CHECKPOINT_S, WebTurnLifecycle
from daimon.adapters.web.stream import TurnStream
from daimon.adapters.web.stream_events import ReplyView, events_between, view_of
from daimon.core.stores.domain import WebApprovalCard, WebMessageBlocks, WebMessageRow, WebStep
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.outcomes import HelperLine, TurnObservation
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState
from sqlalchemy.ext.asyncio import async_sessionmaker


def _tool(status: str = "pending") -> ToolUseBlock:
    return ToolUseBlock(
        kind="tool_use",
        id="t1",
        type="agent.mcp_tool_use",
        name="search_issues",
        input={},
        mcp_server_name="linear",
        status=status,  # pyright: ignore[reportArgumentType]
    )


def test_text_after_the_last_tool_is_the_answer() -> None:
    view = view_of(
        [
            TextBlock(kind="text", text="Looking."),
            _tool("complete"),
            TextBlock(kind="text", text="Found it."),
        ],
        durations_ms={"t1": 900},
    )
    assert view.text == "Found it."
    assert view.steps == (
        WebStep(
            id="t1",
            label="Search issues",
            detail="linear",
            status="done",
            ms=900,
            tool="search_issues",
        ),
    )


def test_a_running_step_has_no_duration() -> None:
    [step] = view_of([_tool()], durations_ms={"t1": 5}).steps
    assert (step.status, step.ms) == ("running", None)


async def test_growing_text_is_a_delta_and_a_rewrite_is_text() -> None:
    assert events_between(ReplyView(text="Hel"), ReplyView(text="Hello")) == [
        {"type": "delta", "text": "lo"}
    ]
    assert events_between(ReplyView(text="Looking."), ReplyView(text="Found")) == [
        {"type": "text", "text": "Found"}
    ]
    assert events_between(ReplyView(text="same"), ReplyView(text="same")) == []

    stream = TurnStream(uuid.uuid4())
    lifecycle = WebTurnLifecycle(stream, AsyncMock(), clock=lambda: 0.0)
    partial = "Created [report](/workspace/outputs/report.txt"
    await lifecycle.on_render(TurnState(content=[TextBlock(kind="text", text=partial)]))
    await lifecycle.on_render(TurnState(content=[TextBlock(kind="text", text=partial + ").")]))
    lifecycle.next_segment()
    await lifecycle.on_render(
        TurnState(content=[TextBlock(kind="text", text=partial + "). More follows.")])
    )
    await stream.close()

    assert [event async for _, event in stream.segment(0)] == [
        {"type": "delta", "text": partial},
        {"type": "text", "text": "Created report."},
        {"type": "delta", "text": "More follows."},
    ]


async def test_later_segment_shows_a_different_file_with_the_same_label() -> None:
    stream = TurnStream(uuid.uuid4())
    lifecycle = WebTurnLifecycle(stream, AsyncMock(), clock=lambda: 0.0)
    jan = TextBlock(kind="text", text="Created [Report](/workspace/outputs/jan.pdf).")
    feb = TextBlock(kind="text", text="Created [Report](/workspace/outputs/feb.pdf).")
    await lifecycle.on_render(TurnState(content=[jan]))
    lifecycle.next_segment()
    await lifecycle.on_render(TurnState(content=[jan, _tool("complete"), feb]))
    await stream.close()

    events = [event async for _, event in stream.segment(0)]
    assert [event for event in events if event["type"] in ("text", "delta")] == [
        {"type": "delta", "text": "Created Report."},
        {"type": "delta", "text": "Created Report."},
    ]


def _row() -> WebMessageRow:
    return WebMessageRow(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        thread_id=uuid.uuid4(),
        role="assistant",
        content="",
        blocks=WebMessageBlocks(),
        turn_id=None,
        status="done",
        cost_usd=None,
        duration_ms=None,
        feedback=None,
        seq=0,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


async def test_an_answer_after_approval_keeps_its_opening_text() -> None:
    stream = TurnStream(uuid.uuid4())
    row = _row()
    save = AsyncMock(
        side_effect=lambda reply_id, view, *_: row.model_copy(
            update={"id": reply_id, "content": view.text}
        )
    )
    lifecycle = WebTurnLifecycle(stream, save, clock=lambda: 0.0)
    before = TextBlock(kind="text", text="Total: 1")
    await lifecycle.on_render(TurnState(content=[before]))
    first = await lifecycle.end_segment(
        WebApprovalCard(id="approval", state="pending", title="Update the total?")
    )
    after_approval = stream.last_id
    lifecycle.next_segment()
    await lifecycle.on_render(TurnState(content=[before, _tool()]))
    after = TextBlock(kind="text", text="Total: 100")
    await lifecycle.on_render(TurnState(content=[before, _tool("complete"), after]))
    second = await lifecycle.finish("done")
    await stream.close()

    assert first.content == "Total: 1"
    assert second.content == "Total: 100"
    assert [
        event["text"]
        async for _, event in stream.segment(after_approval)
        if event["type"] in ("text", "delta")
    ] == ["Total: 100"]


def test_only_new_or_changed_steps_are_sent() -> None:
    running = WebStep(id="a", label="A", status="running")
    done = running.model_copy(update={"status": "done", "ms": 10})
    events = events_between(ReplyView(steps=(running,)), ReplyView(steps=(done,)))
    assert events == [
        {"type": "step", "step": {"id": "a", "label": "A", "status": "done", "ms": 10}}
    ]
    assert events_between(ReplyView(steps=(done,)), ReplyView(steps=(done,))) == []


def test_a_later_segment_shows_only_what_follows() -> None:
    content = [_tool("complete"), TextBlock(kind="text", text="Before. After.")]
    view = view_of(content, durations_ms={}, hidden={"t1"}, shown_text="Before.")
    assert (view.text, view.steps) == ("After.", ())


async def test_the_helpers_change_while_the_agent_only_waits_and_drop_the_asking_steps() -> None:
    def call(name: str, status: str) -> ToolUseBlock:
        return ToolUseBlock(
            kind="tool_use",
            id=name,
            type="agent.mcp_tool_use",
            name=name,
            input={},
            mcp_server_name=DAIMON_SERVER_NAME,
            status=status,  # pyright: ignore[reportArgumentType]
        )

    stream = TurnStream(uuid.uuid4())
    lifecycle = WebTurnLifecycle(stream, AsyncMock(), clock=lambda: 0.0)
    waiting = TurnState(content=[call("ask_helper", "pending")])
    observation = TurnObservation(async_sessionmaker(), None, "web")
    with observation.activate():
        await lifecycle.on_render(waiting)  # the asking call runs: a step, as for any tool
        observation.helpers = (HelperLine("Astra", "pricing", "running"),)
        await lifecycle.on_render(waiting)
        await lifecycle.on_render(waiting)  # nothing changed: nothing sent
        observation.helpers = (HelperLine("Astra", "pricing", "done"),)
        await lifecycle.on_render(waiting)  # no provider event, and the line changes
        snapshot = stream.snapshot()
    await stream.close()

    rows = {"name": "Astra", "title": "pricing"}
    assert [event async for _, event in stream.segment(0) if event["type"] != "step"] == [
        {"type": "drop", "ids": ["ask_helper"]},
        {"type": "helpers", "helpers": [{**rows, "status": "running"}], "more": 0},
        {"type": "helpers", "helpers": [{**rows, "status": "done"}], "more": 0},
    ]
    assert [event["type"] for event in snapshot] == ["helpers", "text"], "a reader that joins late"


async def test_the_saved_reply_keeps_the_helper_steps_the_browser_does_not_show() -> None:
    def call(name: str) -> ToolUseBlock:
        return ToolUseBlock(
            kind="tool_use",
            id=name,
            type="agent.mcp_tool_use",
            name=name,
            input={},
            mcp_server_name=DAIMON_SERVER_NAME,
            status="complete",
        )

    saved: list[tuple[str, ReplyView]] = []

    async def save(reply_id, view, status, card, took, files, cost):
        saved.append((status, view))
        return _row()

    now = [0.0]
    stream = TurnStream(uuid.uuid4())
    lifecycle = WebTurnLifecycle(stream, save, clock=lambda: now[0])
    state = TurnState(content=[call("ask_helper"), call("wait_for_helpers")])
    observation = TurnObservation(async_sessionmaker(), None, "web")
    observation.helpers = (HelperLine("Astra", "pricing", "done"),)
    with observation.activate():
        await lifecycle.on_render(state)
        assert lifecycle._view.steps == ()  # the browser shows the section instead
        now[0] = CHECKPOINT_S
        await lifecycle.on_render(state)
        await lifecycle.notice("chart.png is too large to send.")
        await lifecycle.end_segment(WebApprovalCard(id="a", state="pending", title="Update?"))
        lifecycle.next_segment()
        await lifecycle.on_render(TurnState(content=[*state.content, call("stop_helper")]))
        await lifecycle.finish("done")
    await stream.close()

    asked = ["ask_helper", "wait_for_helpers"]
    assert [(status, [s.id for s in view.steps]) for status, view in saved] == [
        ("running", asked),
        ("running", asked),
        ("done", asked),
        ("done", ["stop_helper"]),
    ]
    assert all(view.helpers == () for _, view in saved)
