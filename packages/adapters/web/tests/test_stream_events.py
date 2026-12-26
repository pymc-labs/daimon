"""The web reply view of a turn state, and the events between two views."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

from daimon.adapters.web.cards import WebCards
from daimon.adapters.web.lifecycle import WebTurnLifecycle
from daimon.adapters.web.stream import TurnStream
from daimon.adapters.web.stream_events import ReplyView, events_between, view_of
from daimon.core.authz import Subject
from daimon.core.confirmation import ConfirmationPrompt
from daimon.core.stores.domain import WebApprovalCard, WebMessageBlocks, WebMessageRow, WebStep
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState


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


async def test_an_answer_after_approval_keeps_its_opening_text() -> None:
    stream = TurnStream(uuid.uuid4())
    row = WebMessageRow(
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


class _SlowSave:
    """A web card whose save is held until `held` is set."""

    def __init__(self, post_wait_s: float) -> None:
        self.stream = TurnStream(uuid.uuid4())
        self.held, self.saving = asyncio.Event(), asyncio.Event()
        row = WebMessageRow(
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

        async def save(reply_id: uuid.UUID, *_: object) -> WebMessageRow:
            self.saving.set()
            await self.held.wait()
            return row.model_copy(update={"id": reply_id})

        self.thread_id = uuid.uuid4()
        self.lifecycle = WebTurnLifecycle(self.stream, save, clock=lambda: 0.0)  # pyright: ignore[reportArgumentType]
        self.cards = WebCards(sessionmaker=MagicMock(), post_wait_s=post_wait_s)
        hook = self.cards.hook(
            thread_id=self.thread_id, lifecycle=lambda: self.lifecycle, subject=Subject()
        )
        prompt = ConfirmationPrompt(
            title="Post it?",
            consequence="It will be visible.",
            detail_lines=(),
            requester_platform_user_id="U1",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        self.asking = asyncio.create_task(hook(prompt))

    async def card_id(self) -> str:
        await asyncio.wait_for(self.saving.wait(), 1)
        return next(e["card"]["id"] for _, e in self.stream._events if e["type"] == "card")  # pyright: ignore[reportPrivateUsage]

    async def deny(self, card_id: str) -> str | None:
        return await self.cards.answer(
            thread_id=self.thread_id, card_id=card_id, clicker="U1", choice="deny"
        )


async def test_a_press_while_the_card_is_being_saved_streams_what_follows_the_card() -> None:
    """The card shows before its save ends; an answer then must not stream the card's own
    `done` as if it were the reply."""
    web = _SlowSave(post_wait_s=5)
    card_id = await web.card_id()
    ready = asyncio.create_task(web.cards.ready(card_id))
    await asyncio.sleep(0)
    assert not ready.done(), "the press waits for the card's save"
    web.held.set()
    assert await asyncio.wait_for(ready, 1) is True
    after = web.stream.last_id
    assert await web.deny(card_id) is None
    assert await asyncio.wait_for(web.asking, 1) == "denied"
    await web.stream.publish({"type": "done", "message": {"content": "reply"}})  # pyright: ignore[reportArgumentType]
    assert [e["message"]["content"] async for _, e in web.stream.segment(after)] == ["reply"]


async def test_a_press_that_outwaits_a_slow_save_is_refused_at_once_and_the_card_stays() -> None:
    """The save ends after one wait but before two: the press is refused after one wait,
    and the next press answers."""
    web = _SlowSave(post_wait_s=0.05)
    card_id = await web.card_id()
    assert await web.cards.ready(card_id) is False
    assert "press" in web.cards.missing_message(card_id).lower()
    web.held.set()
    assert await asyncio.wait_for(web.cards.ready(card_id), 1) is True
    assert await web.deny(card_id) is None
    assert await asyncio.wait_for(web.asking, 1) == "denied"
